package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

class DispatcherIsolationTest {
  @RegisterExtension final TestDatabase databases = new TestDatabase();
  @TempDir Path directory;

  @Test
  void blockedClaimDoesNotDelayAnotherQueue() throws Exception {
    var type = JobType.of("isolated", String.class);
    var blocked = new CompletableFuture<String>();
    var release = new CompletableFuture<Void>();
    var heartbeat = new CompletableFuture<String>();
    var started = new LinkedBlockingQueue<WorkContext<String>>();
    var client =
        Client.builder(databases.open(directory.resolve("river.db")))
            .queue("first", 1)
            .queue("second", 1)
            .pollOnly(true)
            .pollInterval(Duration.ofHours(1))
            .serviceInterval(Duration.ofMillis(50))
            .leadership(false)
            .worker(
                type,
                context -> {
                  started.add(context);
                  context.awaitCancellation();
                })
            .build()
            .withPilot(
                new Pilot() {
                  @Override
                  public List<Client.Decoded> claim(
                      Connection connection,
                      Client.Driver driver,
                      Claim claim,
                      Client.Transaction<List<Client.Decoded>> next)
                      throws Exception {
                    // Stall before taking a write lock, even on SQLite.
                    if (blocked.complete(claim.queue())) release.get();
                    return next.run(connection);
                  }

                  @Override
                  public void producer(
                      Connection connection, Client.Driver driver, Producer producer) {
                    if (blocked.isDone() && !producer.queue().equals(blocked.join()))
                      heartbeat.complete(producer.queue());
                  }
                });
    var run = client.start();
    try {
      String healthy = blocked.get(5, TimeUnit.SECONDS).equals("first") ? "second" : "first";
      assertEquals(healthy, heartbeat.get(5, TimeUnit.SECONDS));
      for (int i = 0; i < 2; i++) {
        var job = client.insert(type, "job", InsertOptions.builder().queue(healthy).build()).job();
        var context = started.poll(5, TimeUnit.SECONDS);
        assertNotNull(context);
        assertEquals(job.id(), context.job().id());
        client.jobs().cancel(job.id());
        assertTrue(context.awaitCancellation(Duration.ofSeconds(5)));
        assertEquals(WorkContext.Cancellation.REMOTE, context.cancellation());
      }
      run.removeQueue(healthy);
      run.addQueue(healthy, 2);
    } finally {
      release.complete(null);
      run.stopAndCancel();
    }
  }

  @Test
  void completionWakesOtherQueuesDuringABlockedClaim() throws Exception {
    var type = JobType.of("dependency", String.class);
    var blocked = new CompletableFuture<Void>();
    var release = new CompletableFuture<Void>();
    var ready = new CompletableFuture<Void>();
    var finished = new CompletableFuture<Void>();
    var database = databases.open(directory.resolve("river.db"));
    var client =
        Client.builder(database)
            .queue("first", 2)
            .queue("second", 1)
            .pollOnly(true)
            .pollInterval(Duration.ofHours(1))
            .leadership(false)
            .worker(
                type,
                context -> {
                  if (context.job().queue().equals("second")) {
                    finished.complete(null);
                    return;
                  }
                  ready.get(5, TimeUnit.SECONDS);
                  context
                      .client()
                      .insert(type, "next", InsertOptions.builder().queue("first").build());
                  blocked.get(5, TimeUnit.SECONDS);
                  // A different client sends no local insert wakeup to this poll-only run.
                  new Client(database)
                      .insert(type, "dependent", InsertOptions.builder().queue("second").build());
                })
            .build()
            .withPilot(
                new Pilot() {
                  private boolean firstClaim = true;

                  @Override
                  public List<Client.Decoded> claim(
                      Connection connection,
                      Client.Driver driver,
                      Claim claim,
                      Client.Transaction<List<Client.Decoded>> next)
                      throws Exception {
                    if (claim.queue().equals("second")) {
                      var jobs = next.run(connection);
                      ready.complete(null);
                      return jobs;
                    }
                    if (!firstClaim) {
                      blocked.complete(null);
                      release.get();
                      return List.of();
                    }
                    firstClaim = false;
                    return next.run(connection);
                  }
                });
    client.insert(type, "parent", InsertOptions.builder().queue("first").build());
    var run = client.start();
    try {
      finished.get(5, TimeUnit.SECONDS);
    } finally {
      release.complete(null);
      run.stopAndCancel();
    }
  }

  @Test
  @SuppressWarnings("try") // The handle scopes the running client.
  void completionsCoalesceChecksOfIdleQueues() throws Exception {
    var type = JobType.of("burst", String.class);
    var idleClaims = new AtomicInteger();
    var remaining = new AtomicInteger(64);
    var fetched = new CompletableFuture<Integer>();
    var database = databases.open(directory.resolve("river.db"));
    var client =
        Client.builder(database)
            .queue("busy", 1)
            .queue("idle", 1)
            .pollOnly(true)
            .pollInterval(Duration.ofHours(1))
            .leadership(false)
            .worker(
                type,
                context -> {
                  if (context.job().queue().equals("idle")) {
                    fetched.complete(idleClaims.get());
                  } else if (remaining.decrementAndGet() == 0) {
                    // A separate client doesn't send a local insert wakeup.
                    // The last completion must still prompt another check.
                    new Client(database)
                        .insert(type, "last", InsertOptions.builder().queue("idle").build());
                  }
                })
            .build()
            .withPilot(
                new Pilot() {
                  @Override
                  public List<Client.Decoded> claim(
                      Connection connection,
                      Client.Driver driver,
                      Claim claim,
                      Client.Transaction<List<Client.Decoded>> next)
                      throws Exception {
                    if (claim.queue().equals("idle")) idleClaims.incrementAndGet();
                    return next.run(connection);
                  }
                });
    client.insertMany(
        type,
        java.util.Collections.nCopies(remaining.get(), "job"),
        InsertOptions.builder().queue("busy").build());
    long start = System.nanoTime();
    try (var run = client.start()) {
      int checks = fetched.get(15, TimeUnit.SECONDS);
      // Allow one initial claim and a first wake, then at most one per interval.
      long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
      assertTrue(checks <= 2 + elapsed / 100, () -> "Idle claims: " + checks);
    }
  }

  @Test
  void failedQueueDoesNotBlockClaimsHeartbeatsOrCancellation() throws Exception {
    var type = JobType.of("dispatch", String.class);
    var broken = new AtomicReference<String>();
    var failing = new AtomicBoolean(true);
    var claimError = new IllegalArgumentException("claim failed");
    var heartbeatError = new IllegalArgumentException("heartbeat failed");
    var errors = new LinkedBlockingQueue<Throwable>();
    var heartbeat = new CompletableFuture<String>();
    var started = new LinkedBlockingQueue<WorkContext<String>>();
    var client =
        new Client(databases.open(directory.resolve("river.db")))
            .toBuilder()
                .queue("first", 1)
                .queue("second", 1)
                .pollOnly(true)
                .pollInterval(Duration.ofHours(1))
                .serviceInterval(Duration.ofMillis(50))
                .leadership(false)
                .errorHandler(errors::add)
                .worker(
                    type,
                    context -> {
                      started.add(context);
                      if (!context.job().queue().equals(broken.get())) context.awaitCancellation();
                    })
                .build()
                .withPilot(
                    new Pilot() {
                      @Override
                      public List<Client.Decoded> claim(
                          Connection connection,
                          Client.Driver driver,
                          Claim claim,
                          Client.Transaction<List<Client.Decoded>> next)
                          throws Exception {
                        // Fail the first queue visited, independent of map iteration order.
                        broken.compareAndSet(null, claim.queue());
                        if (failing.get() && claim.queue().equals(broken.get())) throw claimError;
                        return next.run(connection);
                      }

                      @Override
                      public void producer(
                          Connection connection, Client.Driver driver, Producer producer) {
                        if (broken.get() == null || producer.paused()) return;
                        if (failing.get() && producer.queue().equals(broken.get()))
                          throw heartbeatError;
                        heartbeat.complete(producer.queue());
                      }
                    });
    for (String queue : List.of("first", "second"))
      client.insert(type, queue, InsertOptions.builder().queue(queue).build());

    var run = client.start();
    try {
      var healthy = started.poll(5, TimeUnit.SECONDS);
      assertNotNull(healthy);
      assertNotEquals(broken.get(), healthy.job().queue());
      assertEquals(healthy.job().queue(), heartbeat.get(5, TimeUnit.SECONDS));
      client.jobs().cancel(healthy.job().id());
      assertTrue(healthy.awaitCancellation(Duration.ofSeconds(5)));
      assertEquals(WorkContext.Cancellation.REMOTE, healthy.cancellation());

      var causes = new java.util.HashSet<>(List.of(claimError, heartbeatError));
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (!causes.isEmpty()) {
        var error = errors.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
        assertNotNull(error);
        causes.remove(error.getCause());
        assertTrue(error.getMessage().contains(broken.get()));
      }
      failing.set(false);
      var recovered = started.poll(5, TimeUnit.SECONDS);
      assertNotNull(recovered);
      assertEquals(broken.get(), recovered.job().queue());
    } finally {
      run.stopAndCancel();
    }
  }

  @Test
  void failedStartupDoesNotStartAnyProducer() {
    var registered = new AtomicBoolean();
    var claimed = new AtomicBoolean();
    var client =
        Client.builder(databases.open(directory.resolve("river.db")))
            .queue("first", 1)
            .queue("second", 1)
            .worker(JobType.of("startup", String.class), context -> {})
            .build()
            .withPilot(
                new Pilot() {
                  @Override
                  public void producer(
                      Connection connection, Client.Driver driver, Producer producer) {
                    if (registered.getAndSet(true))
                      throw new IllegalStateException("registration failed");
                  }

                  @Override
                  public int workerLimit(String name, int configured) {
                    claimed.set(true);
                    return configured;
                  }
                });
    assertEquals(
        "registration failed",
        assertThrows(IllegalStateException.class, client::start).getMessage());
    assertFalse(claimed.get());
  }

  @Test
  void stopWaitsForAnInFlightRegistration() throws Exception {
    var registering = new CompletableFuture<Void>();
    var release = new CompletableFuture<Void>();
    var paused = new AtomicBoolean();
    var client =
        Client.builder(databases.open(directory.resolve("river.db")))
            .queue("first", 1)
            .pollOnly(true)
            .leadership(false)
            .stopTimeout(Duration.ofMillis(500))
            .worker(JobType.of("shutdown", String.class), context -> {})
            .build()
            .withPilot(
                new Pilot() {
                  @Override
                  public void producer(
                      Connection connection, Client.Driver driver, Producer producer)
                      throws Exception {
                    if (!producer.queue().equals("extra")) return;
                    paused.set(producer.paused());
                    if (registering.complete(null)) release.get();
                  }
                });
    var run = client.start();
    // Isolate the registration race from SQLite's single writer: no other queue
    // should need a final write while the registration transaction is open.
    run.removeQueue("first");
    var add = CompletableFuture.runAsync(() -> run.addQueue("extra", 1));
    try {
      registering.get(5, TimeUnit.SECONDS);
      assertThrows(RiverException.class, run::stop);
      assertThrows(IllegalStateException.class, client::start);
    } finally {
      release.complete(null);
      run.stop();
    }
    var failure =
        assertThrows(
            java.util.concurrent.ExecutionException.class, () -> add.get(5, TimeUnit.SECONDS));
    assertInstanceOf(RejectedExecutionException.class, failure.getCause());
    assertTrue(paused.get());
  }
}
