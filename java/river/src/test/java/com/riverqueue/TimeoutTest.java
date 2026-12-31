package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class TimeoutTest {
  private static final JobType<String> TYPE = JobType.of("timeout_test", String.class);
  @RegisterExtension final TestDatabase databases = new TestDatabase();
  @TempDir Path directory;

  /** As in Go, the timeout starts after middleware and work-begin hooks, and covers the handler. */
  @ParameterizedTest
  @ValueSource(strings = {"middleware before", "hook", "handler", "middleware after"})
  void onlyTheHandlerIsLimited(String slow) throws Exception {
    var pause = new AtomicReference<WorkContext.Step>();
    var cancellation = new CompletableFuture<WorkContext.Cancellation>();
    var client =
        new Client(databases.open(directory.resolve("river.db")))
            .withMiddleware(
                (WorkerMiddleware)
                    (context, next) -> {
                      if (slow.equals("middleware before")) pause.get().run();
                      next.run();
                      if (slow.equals("middleware after")) pause.get().run();
                      cancellation.complete(context.cancellation());
                    })
            .withHooks(
                (HookWorkBegin)
                    context -> {
                      if (slow.equals("hook")) pause.get().run();
                    });
    pause.set(() -> TimeUnit.MILLISECONDS.sleep(400));
    var workers =
        client.toBuilder()
            .queue("default", 1)
            .pollOnly(true)
            .leadership(false)
            .jobTimeout(Duration.ofMillis(200))
            .stopTimeout(Duration.ofSeconds(5))
            .worker(
                TYPE,
                context -> {
                  if (slow.equals("handler")) context.awaitCancellation(Duration.ofSeconds(5));
                })
            .build()
            .start();
    try {
      client.insert(TYPE, "job");
      assertEquals(
          slow.equals("handler") ? WorkContext.Cancellation.TIMEOUT : null,
          cancellation.get(10, TimeUnit.SECONDS));
    } finally {
      workers.stopAndCancel();
    }
  }

  /** The handler may return between being found stuck and being interrupted for it. */
  @Test
  void aTimeoutThatEndedDoesNotInterrupt() {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var context = new WorkContext<>(client, client.insert(TYPE, "job").job());
    context.workedBy(Thread.currentThread());
    context.startTimeout(Duration.ZERO);
    context.cancelIfTimedOut();
    assertTrue(context.forceIfStuck(Duration.ZERO));
    context.stopTimeout();
    context.interrupt();
    assertFalse(Thread.interrupted());
    // Stopping still can.
    context.requestCancellation(WorkContext.Cancellation.SHUTDOWN);
    assertTrue(context.forceIfStuck(Duration.ZERO));
    context.interrupt();
    assertTrue(Thread.interrupted());
  }

  @ParameterizedTest
  @ValueSource(strings = {"finish", "finish peer", "stop timeout"})
  void anInterruptionOnItsWayArrivesBeforeTheAttemptGoesOn(String end) throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var parent = new WorkContext<>(client, client.insert(TYPE, "parent").job());
    var context = new WorkContext<>(client, client.insert(TYPE, "job").job());
    var worker = Thread.currentThread();
    var delivering = new CountDownLatch(1);
    context.workedBy(
        new Thread() {
          @Override
          public void interrupt() {
            delivering.countDown();
            try {
              TimeUnit.MILLISECONDS.sleep(200);
            } catch (InterruptedException error) {
              throw new IllegalStateException(error);
            }
            worker.interrupt();
          }
        });
    context.startTimeout(Duration.ZERO);
    context.cancelIfTimedOut();
    assertTrue(context.forceIfStuck(Duration.ZERO));
    var supervisor = Thread.startVirtualThread(context::interrupt);
    assertTrue(delivering.await(10, TimeUnit.SECONDS));
    switch (end) {
      case "finish" -> {
        context.finish(null);
        assertTrue(Thread.interrupted());
      }
      case "finish peer" -> {
        parent.finishPeer(context, null);
        parent.stopTimeout();
      }
      default -> context.stopTimeout();
    }
    assertFalse(Thread.interrupted());
    supervisor.join();
    assertFalse(Thread.interrupted());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aPeersCancellationOutlastsAnothersTimeout(boolean cancelled) {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var parent = new WorkContext<>(client, client.insert(TYPE, "parent").job());
    var timedOut = new WorkContext<>(client, client.insert(TYPE, "timed out").job());
    var other = new WorkContext<>(client, client.insert(TYPE, "other").job());
    for (var context : List.of(timedOut, other)) {
      parent.peers.put(
          context.identity(), new WorkContext.Peer(context.job(), context, null, null));
      context.workedBy(Thread.currentThread());
    }
    timedOut.startTimeout(Duration.ZERO);
    timedOut.cancelIfTimedOut();
    other.requestCancellation(WorkContext.Cancellation.REMOTE);
    for (var context : List.of(timedOut, other))
      if (context.forceIfStuck(Duration.ZERO)) context.interrupt();
    // A finished peer has no more use for its interruption, even if it's still being stored.
    if (!cancelled) parent.finishPeer(other, null);
    parent.stopTimeout();
    assertEquals(cancelled, Thread.interrupted());
  }

  /** Stopping while a handler ignores its timeout must still interrupt what runs after it. */
  @Test
  void stoppingInterruptsMiddlewareAfterTheHandlerTimedOut() throws Exception {
    var timedOut = new CompletableFuture<Void>();
    var release = new CountDownLatch(1);
    var interrupted = new CompletableFuture<Void>();
    var client =
        new Client(databases.open(directory.resolve("river.db")))
            .withMiddleware(
                (WorkerMiddleware)
                    (context, next) -> {
                      next.run();
                      try {
                        TimeUnit.SECONDS.sleep(10);
                      } catch (InterruptedException error) {
                        interrupted.complete(null);
                        throw error;
                      }
                    });
    var workers =
        client.toBuilder()
            .queue("default", 1)
            .leadership(false)
            .jobTimeout(Duration.ofMillis(50))
            .stuckThreshold(Duration.ofSeconds(1))
            .stopTimeout(Duration.ofSeconds(5))
            .worker(
                TYPE,
                context -> {
                  context.awaitCancellation();
                  timedOut.complete(null);
                  release.await();
                })
            .build()
            .start();
    var stopping = new CompletableFuture<Void>();
    try {
      client.insert(TYPE, "job");
      timedOut.get(10, TimeUnit.SECONDS);
      Thread.startVirtualThread(
          () -> {
            workers.stopAndCancel();
            stopping.complete(null);
          });
      TimeUnit.MILLISECONDS.sleep(200);
      release.countDown();
      interrupted.get(5, TimeUnit.SECONDS);
      stopping.get(5, TimeUnit.SECONDS);
    } finally {
      release.countDown();
      workers.stopAndCancel();
    }
  }

  /** A batch's peers share its thread, so their timeouts end with its handler too. */
  @ParameterizedTest
  @CsvSource({
    "false,false,false",
    "false,true,false",
    "false,true,true",
    "true,false,false",
    "true,true,false"
  })
  void peersDoNotInterruptMiddleware(
      boolean parentTimesOut, boolean ignoresTimeout, boolean completesPeer) throws Exception {
    var outcome = new CompletableFuture<Boolean>();
    var client =
        new Client(databases.open(directory.resolve("river.db")))
            .withMiddleware(
                (WorkerMiddleware)
                    (context, next) -> {
                      next.run();
                      try {
                        TimeUnit.MILLISECONDS.sleep(600);
                        outcome.complete(true);
                      } catch (InterruptedException error) {
                        outcome.complete(false);
                      }
                    });
    var workers =
        client.toBuilder()
            .queue("default", 1)
            .leadership(false)
            .jobTimeout(Duration.ofMillis(100))
            .stuckThreshold(Duration.ofMillis(200))
            .stopTimeout(Duration.ofSeconds(5))
            .errorHandler(error -> {})
            .worker(
                TYPE,
                new Workers.Handler<String>() {
                  @Override
                  public Duration timeout(Job<String> job) {
                    return Duration.ofMillis(job.args().equals("peer") == parentTimesOut ? -1 : 0);
                  }

                  @Override
                  public void work(WorkContext<String> context) throws Exception {
                    var peers =
                        context.claimPeers(
                            TYPE,
                            connection -> {
                              client.insert(
                                  connection,
                                  TYPE,
                                  "peer",
                                  InsertOptions.builder().queue("peers").build());
                              return claimPeer(client, connection);
                            });
                    if (parentTimesOut) context.awaitCancellation();
                    else peers.peers().getFirst().awaitCancellation();
                    // Return with the thread still interrupted, as a handler might.
                    if (ignoresTimeout)
                      try {
                        TimeUnit.SECONDS.sleep(5);
                        outcome.completeExceptionally(new AssertionError("Not interrupted"));
                      } catch (InterruptedException error) {
                        if (completesPeer) context.completePeer(peers.peers().getFirst(), null);
                        Thread.currentThread().interrupt();
                      }
                  }
                })
            .build()
            .start();
    try {
      client.insert(TYPE, "parent");
      assertTrue(outcome.get(10, TimeUnit.SECONDS), "Middleware was interrupted");
    } finally {
      workers.stopAndCancel();
    }
  }

  private static List<Client.Decoded> claimPeer(Client client, Connection connection)
      throws SQLException {
    try (var statement =
            TestDatabase.claim(connection, client.database(), null, "batch", "peers", 1);
        var rows = statement.executeQuery()) {
      assertTrue(rows.next());
      return List.of(client.readPartial(rows));
    }
  }

  @Test
  void middlewareIsNotInterruptedAfterTheHandlerTimedOut() throws Exception {
    var outcome = new CompletableFuture<Client.EventKind>();
    var client =
        new Client(databases.open(directory.resolve("river.db")))
            .withMiddleware(
                (WorkerMiddleware)
                    (context, next) -> {
                      next.run();
                      assertEquals(WorkContext.Cancellation.TIMEOUT, context.cancellation());
                      TimeUnit.MILLISECONDS.sleep(500);
                    });
    var workers =
        client.toBuilder()
            .queue("default", 1)
            .pollOnly(true)
            .leadership(false)
            .jobTimeout(Duration.ofMillis(50))
            .stuckThreshold(Duration.ofMillis(200))
            .stopTimeout(Duration.ofSeconds(5))
            .worker(TYPE, context -> context.awaitCancellation())
            .build()
            .start();
    try (var subscription = workers.client().subscribe(event -> outcome.complete(event.kind()))) {
      assertNotNull(subscription);
      client.insert(TYPE, "job");
      assertEquals(Client.EventKind.JOB_COMPLETED, outcome.get(10, TimeUnit.SECONDS));
    } finally {
      workers.stopAndCancel();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"inherit", "override", "disabled", "longer", "zero", "overflow", "throw"})
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void handlerTimeoutControlsTheAttempt(String mode) throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var calls = new AtomicInteger();
    var worked = new AtomicInteger();
    var result = new CompletableFuture<Client.Event>();
    var errors = new LinkedBlockingQueue<Throwable>();
    boolean invalid = java.util.Set.of("overflow", "throw").contains(mode);
    boolean completes = mode.equals("disabled") || mode.equals("longer");
    try (var workers =
            client.toBuilder()
                .queue("default", 1)
                .pollOnly(true)
                .leadership(false)
                .jobTimeout(mode.equals("override") ? Duration.ofHours(1) : Duration.ofNanos(1))
                .stopTimeout(Duration.ofSeconds(5))
                .errorHandler(errors::add)
                .worker(
                    TYPE,
                    new Workers.Handler<>() {
                      @Override
                      public Duration timeout(Job<String> job) {
                        assertEquals(mode, job.args());
                        calls.incrementAndGet();
                        return switch (job.args()) {
                          case "disabled" -> Duration.ofNanos(-1);
                          case "longer" -> Duration.ofHours(1);
                          case "override" -> Duration.ofNanos(1);
                          case "zero" -> Duration.ZERO;
                          case "overflow" -> Duration.ofSeconds(Long.MAX_VALUE);
                          case "throw" -> throw new IllegalStateException("bad timeout");
                          default -> null;
                        };
                      }

                      @Override
                      public void work(WorkContext<String> context) throws Exception {
                        worked.incrementAndGet();
                        if (completes)
                          assertFalse(context.awaitCancellation(Duration.ofMillis(100)));
                        else {
                          assertTrue(context.awaitCancellation(Duration.ofSeconds(5)));
                          assertEquals(WorkContext.Cancellation.TIMEOUT, context.cancellation());
                          context.checkCancelled();
                        }
                      }
                    })
                .build()
                .start();
        var subscription = workers.client().subscribe(result::complete)) {
      client.insert(TYPE, mode, InsertOptions.builder().maxAttempts(1).build());
      var event = result.get(5, TimeUnit.SECONDS);
      assertEquals(
          completes ? Client.EventKind.JOB_COMPLETED : Client.EventKind.JOB_FAILED, event.kind());
      assertEquals(completes ? Job.State.COMPLETED : Job.State.DISCARDED, event.job().state());
      assertEquals(1, calls.get());
      assertEquals(invalid ? 0 : 1, worked.get());
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }
}
