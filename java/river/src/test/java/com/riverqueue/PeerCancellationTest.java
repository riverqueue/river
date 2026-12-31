package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;

class PeerCancellationTest {
  private static final JobType<String> TYPE = JobType.of("peer_cancellation", String.class);
  @RegisterExtension final TestDatabase databases = new TestDatabase();
  @TempDir Path directory;

  @Test
  @Tag("postgres")
  void cancellationBeforeRegistrationReachesThePeer() throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    Assumptions.assumeTrue(database.dialect() == Database.Dialect.POSTGRES);
    var notifier = new Client(database);
    var errors = new LinkedBlockingQueue<Throwable>();
    var client =
        notifier.withPilot(
            new Pilot() {
              @Override
              public void afterPeerClaim(
                  Connection connection, Client.Driver driver, List<Client.Decoded> claimed)
                  throws Exception {
                var job = claimed.getFirst().job();
                notifier.transaction(
                    other -> {
                      notifier.notify(other, Protocol.cancel(job.id(), job.queue()));
                      // Reported once the cancellation before it was delivered.
                      notifier.notify(other, Protocol.TOPIC_CONTROL, "{");
                      return null;
                    });
                assertNotNull(errors.poll(5, TimeUnit.SECONDS));
              }
            });
    client.insert(TYPE, "peer", InsertOptions.builder().queue("peers").build());
    var listening = new CompletableFuture<Void>();
    var cancellation = new CompletableFuture<WorkContext.Cancellation>();
    var workers =
        client.toBuilder()
            .queue("default", 1)
            .leadership(false)
            .stopTimeout(Duration.ofSeconds(5))
            .errorHandler(errors::add)
            .observe(
                event -> {
                  if (event.equals("listen_ready")) listening.complete(null);
                })
            .worker(
                TYPE,
                context -> {
                  var peers = context.claimPeers(TYPE, connection -> claimPeer(client, connection));
                  var peer = peers.peers().getFirst();
                  peer.awaitCancellation(Duration.ofSeconds(5));
                  cancellation.complete(peer.cancellation());
                })
            .build()
            .start();
    try {
      listening.get(5, TimeUnit.SECONDS);
      client.insert(TYPE, "parent");
      assertEquals(WorkContext.Cancellation.REMOTE, cancellation.get(10, TimeUnit.SECONDS));
    } finally {
      workers.stopAndCancel();
    }
  }

  @Test
  void aCancellationRecordedInAPeersRowReachesThePeer() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var peerOptions = InsertOptions.builder().queue("peers");
    peerOptions.metadata(Json.object().put("cancel_attempted_at", "2020-01-01T00:00:00Z"));
    client.insert(TYPE, "peer", peerOptions.build());
    var cancellation = new CompletableFuture<WorkContext.Cancellation>();
    var workers =
        client.toBuilder()
            .queue("default", 1)
            .leadership(false)
            .stopTimeout(Duration.ofSeconds(5))
            .worker(
                TYPE,
                context -> {
                  var peers = context.claimPeers(TYPE, connection -> claimPeer(client, connection));
                  cancellation.complete(peers.peers().getFirst().cancellation());
                })
            .build()
            .start();
    try {
      client.insert(TYPE, "parent");
      assertEquals(WorkContext.Cancellation.REMOTE, cancellation.get(10, TimeUnit.SECONDS));
    } finally {
      workers.stopAndCancel();
    }
  }

  @Test
  void anOutcomeThatCannotBeStoredDoesNotHoldUpTheBatch() throws Exception {
    var reject = new AtomicBoolean(true);
    var client =
        new Client(databases.open(directory.resolve("river.db")))
            .withPilot(
                new Pilot() {
                  @Override
                  public void afterAttempt(
                      Connection connection, Client.Driver driver, Job<JsonNode> original) {
                    if (original.args().asString().equals("rejected") && reject.get())
                      throw new IllegalStateException("outcome rejected");
                  }
                });
    var peerOptions = InsertOptions.builder().maxAttempts(1).queue("peers").build();
    var rejected = client.insert(TYPE, "rejected", peerOptions).job();
    var other = client.insert(TYPE, "other", peerOptions).job();
    var completed = new LinkedBlockingQueue<Long>();
    var errors = new LinkedBlockingQueue<Throwable>();
    var workers =
        client.toBuilder()
            .queue("default", 1)
            .leadership(false)
            .stopTimeout(Duration.ofSeconds(10))
            .errorHandler(errors::add)
            .worker(
                TYPE,
                context -> {
                  if (context.args().equals("next")) return;
                  var peers =
                      context.claimPeers(TYPE, connection -> claimPeers(client, connection, 2));
                  assertEquals(2, peers.count());
                  // Without outcomes, the peers fail with their parent.
                  throw new IllegalStateException("batch failed");
                })
            .build()
            .start();
    try (var subscription = workers.client().subscribe(event -> completed.add(event.job().id()))) {
      assertNotNull(subscription);
      var once = InsertOptions.builder().maxAttempts(1).build();
      var parent = workers.client().insert(TYPE, "parent", once).job();
      assertEquals(other.id(), completed.poll(10, TimeUnit.SECONDS));
      assertEquals(parent.id(), completed.poll(10, TimeUnit.SECONDS));
      // The parent's slot is free again.
      var next = workers.client().insert(TYPE, "next").job();
      assertEquals(next.id(), completed.poll(10, TimeUnit.SECONDS));
      assertEquals(Job.State.RUNNING, client.jobs().get(rejected.id()).state());
      reject.set(false);
      assertEquals(rejected.id(), completed.poll(10, TimeUnit.SECONDS));
      // Each attempt is only stored once.
      assertNull(completed.poll(300, TimeUnit.MILLISECONDS));
    } finally {
      reject.set(false);
      workers.stop();
    }
    assertFalse(errors.isEmpty());
    assertTrue(
        errors.stream().allMatch(error -> error.toString().contains("outcome rejected")),
        errors::toString);
  }

  @Test
  void aBatchCanWorkTwoAttemptsOfAPeer() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var peer = client.insert(TYPE, "peer", InsertOptions.builder().queue("peers").build()).job();
    var errors = new LinkedBlockingQueue<Throwable>();
    var finished = new CompletableFuture<Void>();
    var workers =
        client.toBuilder()
            .queue("default", 1)
            .leadership(false)
            .stopTimeout(Duration.ofSeconds(5))
            .errorHandler(errors::add)
            .worker(
                TYPE,
                context -> {
                  if (context.args().equals("next")) {
                    finished.complete(null);
                    return;
                  }
                  var first = context.claimPeers(TYPE, connection -> claimPeer(client, connection));
                  client.transaction(first.peers().getFirst()::complete);
                  client.jobs().retry(peer.id());
                  var second =
                      context.claimPeers(TYPE, connection -> claimPeer(client, connection));
                  context.completePeer(second.peers().getFirst(), null);
                  context.completePeer(first.peers().getFirst(), null);
                })
            .build()
            .start();
    Job<?> parent;
    try {
      parent = workers.client().insert(TYPE, "parent").job();
      workers.client().insert(TYPE, "next");
      finished.get(10, TimeUnit.SECONDS);
    } finally {
      workers.stop();
    }
    assertTrue(errors.isEmpty(), errors::toString);
    assertEquals(Job.State.COMPLETED, client.jobs().get(peer.id()).state());
    assertEquals(2, client.jobs().get(peer.id()).attempt());
    var worked = client.jobs().get(parent.id());
    assertEquals(Job.State.COMPLETED, worked.state(), () -> "Parent's errors: " + worked.errors());
  }

  /** Storing one peer may take longer than a cancelled attempt has before it's interrupted. */
  @Test
  void peersOfAStoppedBatchAreRequeuedWhileStoringIsSlow() throws Exception {
    var slow = new AtomicBoolean(true);
    var client =
        new Client(databases.open(directory.resolve("river.db")))
            .withPilot(
                new Pilot() {
                  @Override
                  public void afterAttempt(
                      Connection connection, Client.Driver driver, Job<JsonNode> original) {
                    if (original.args().asString().startsWith("peer") && slow.getAndSet(false))
                      try {
                        TimeUnit.MILLISECONDS.sleep(700);
                      } catch (InterruptedException error) {
                        throw new IllegalStateException(error);
                      }
                  }
                });
    var options = InsertOptions.builder().maxAttempts(1).queue("peers").build();
    var peers = new ArrayList<Long>();
    for (int i = 0; i < 2; i++) peers.add(client.insert(TYPE, "peer" + i, options).job().id());
    var claimed = new CompletableFuture<Integer>();
    var workers =
        client.toBuilder()
            .queue("default", 1)
            .leadership(false)
            .stuckThreshold(Duration.ofMillis(300))
            .stopTimeout(Duration.ofSeconds(10))
            .worker(
                TYPE,
                context -> {
                  var batch =
                      context.claimPeers(TYPE, connection -> claimPeers(client, connection, 2));
                  claimed.complete(batch.peers().size());
                  context.awaitCancellation();
                  throw new InterruptedException("stopping");
                })
            .build()
            .start();
    try {
      workers.client().insert(TYPE, "parent");
      assertEquals(2, claimed.get(10, TimeUnit.SECONDS));
    } finally {
      workers.stopAndCancel();
    }
    assertFalse(slow.get());
    for (var id : peers) {
      var job = client.jobs().get(id);
      assertEquals(Job.State.AVAILABLE, job.state(), () -> "Errors: " + job.errors());
      assertEquals(0, job.attempt());
    }
  }

  @Test
  void aPeerThatFinishesAfterItsBatchFreesItsSlot() throws Exception {
    var reject = new AtomicBoolean(true);
    var client =
        new Client(databases.open(directory.resolve("river.db")))
            .withPilot(
                new Pilot() {
                  @Override
                  public void afterAttempt(
                      Connection connection, Client.Driver driver, Job<JsonNode> original) {
                    if (original.args().asString().equals("peer") && reject.get())
                      throw new IllegalStateException("outcome rejected");
                  }
                });
    // With another attempt, the peer's own retry would wake its queue.
    var peers = InsertOptions.builder().maxAttempts(1).queue("peers").build();
    var next = new CompletableFuture<Void>();
    var stored = new CompletableFuture<Void>();
    var workers =
        client.toBuilder()
            .queue("default", 1)
            .queue("peers", 1)
            .leadership(false)
            .pollInterval(Duration.ofMinutes(1))
            .stopTimeout(Duration.ofSeconds(10))
            .errorHandler(error -> {})
            .worker(
                TYPE,
                context -> {
                  if (context.args().equals("next")) next.complete(null);
                  else
                    context.claimPeers(
                        TYPE,
                        connection -> {
                          client.insert(connection, TYPE, "peer", peers);
                          return claimPeer(client, connection);
                        });
                })
            .build()
            .start();
    try (var subscription =
        workers
            .client()
            .subscribe(
                event -> {
                  if (event.job().queue().equals("default")) stored.complete(null);
                })) {
      assertNotNull(subscription);
      workers.client().insert(TYPE, "parent");
      stored.get(10, TimeUnit.SECONDS);
      workers.client().insert(TYPE, "next", peers);
      TimeUnit.MILLISECONDS.sleep(300);
      assertFalse(next.isDone(), "The peer holds the only slot");
      reject.set(false);
      next.get(10, TimeUnit.SECONDS);
    } finally {
      reject.set(false);
      workers.stop();
    }
  }

  private static List<Client.Decoded> claimPeer(Client client, Connection connection)
      throws java.sql.SQLException {
    return claimPeers(client, connection, 1);
  }

  private static List<Client.Decoded> claimPeers(Client client, Connection connection, int limit)
      throws java.sql.SQLException {
    var jobs = new ArrayList<Client.Decoded>();
    try (var statement =
            TestDatabase.claim(connection, client.database(), null, "batch", "peers", limit);
        var rows = statement.executeQuery()) {
      while (rows.next()) jobs.add(client.readPartial(rows));
    }
    jobs.sort(java.util.Comparator.comparing(decoded -> decoded.job().id()));
    return jobs;
  }

  @ParameterizedTest
  @CsvSource({
    "REMOTE,before_decode",
    "REMOTE,after_decode",
    "SHUTDOWN,before_decode",
    "SHUTDOWN,after_decode",
    "SHUTDOWN,forced",
    "TIMEOUT,before_decode",
    "TIMEOUT,after_decode"
  })
  void cancellationDuringArgumentDecodingReachesTheTypedPeer(
      WorkContext.Cancellation cause, String when) throws Exception {
    var decoding = new CompletableFuture<Void>();
    var decode = new CompletableFuture<Void>();
    var decodes = new AtomicInteger();
    var database = databases.open(directory.resolve("river.db"));
    var client =
        new Client(database)
            .withPilot(
                new Pilot() {
                  @Override
                  public JsonNode decode(Job<JsonNode> job) {
                    if (job.queue().equals("peers")) {
                      decodes.incrementAndGet();
                      decoding.complete(null);
                      decode.join();
                    }
                    return job.args();
                  }
                });
    var inserted =
        client.insert(TYPE, "peer", InsertOptions.builder().queue("peers").build()).job();
    var parent = new CompletableFuture<WorkContext<String>>();
    var typed = new CompletableFuture<WorkContext<String>>();
    var finish = new CompletableFuture<Void>();
    var completed = new CompletableFuture<Void>();
    var errors = new LinkedBlockingQueue<Throwable>();
    var workers =
        client.toBuilder()
            .queue("default", 1)
            .leadership(false)
            .pollOnly(true)
            .stopTimeout(Duration.ofSeconds(5))
            .errorHandler(errors::add)
            .worker(
                TYPE,
                context -> {
                  parent.complete(context);
                  var peers =
                      context.claimPeers(
                          TYPE,
                          connection -> {
                            var jobs = new ArrayList<Client.Decoded>();
                            var now = database.timestamp(Instant.now());
                            try (var statement =
                                    TestDatabase.claim(
                                        connection, database, now, "batch", "peers", 1);
                                var rows = statement.executeQuery()) {
                              while (rows.next()) jobs.add(client.readPartial(rows));
                            }
                            return jobs;
                          });
                  var peer = peers.peers().getFirst();
                  typed.complete(peer);
                  finish.join();
                  context.completePeer(peer, new InterruptedException("peer interrupted"));
                  completed.complete(null);
                })
            .build()
            .start();
    try {
      client.insert(TYPE, "parent");
      decoding.get(5, TimeUnit.SECONDS);
      var provisional = parent.get(5, TimeUnit.SECONDS).peers.values().iterator().next().context();
      if (!when.equals("after_decode")) provisional.requestCancellation(cause);
      if (when.equals("forced")) assertTrue(provisional.forceIfStuck(Duration.ZERO));
      decode.complete(null);
      var context = typed.get(5, TimeUnit.SECONDS);
      assertEquals(1, decodes.get(), "Peer arguments must only be decoded once");
      if (when.equals("after_decode")) provisional.requestCancellation(cause);
      assertEquals(cause, context.cancellation());
      assertTrue(context.awaitCancellation(Duration.ZERO));
      finish.complete(null);
      completed.get(5, TimeUnit.SECONDS);
      assertFalse(
          provisional.forceIfStuck(Duration.ZERO), "Finished attempts must stop being supervised");
      workers.stop();
      var job = client.jobs().get(inserted.id());
      if (when.equals("forced")) {
        assertEquals(1, job.attempt());
        assertEquals(1, job.errors().size());
        assertTrue(job.errors().getFirst().error().contains("ignored cancellation"));
      } else if (cause == WorkContext.Cancellation.REMOTE)
        assertEquals(Job.State.CANCELLED, job.state());
      else if (cause == WorkContext.Cancellation.SHUTDOWN) {
        assertEquals(Job.State.AVAILABLE, job.state());
        assertEquals(0, job.attempt());
        assertTrue(job.errors().isEmpty());
      } else assertEquals(1, job.errors().size());
    } finally {
      decode.complete(null);
      finish.complete(null);
      workers.stopAndCancel();
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @ParameterizedTest
  @ValueSource(strings = {"decode", "work"})
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void peerTimeoutInterruptsTheOwningWorker(String phase) throws Exception {
    var entered = new CompletableFuture<Void>();
    var interrupted = new CompletableFuture<Void>();
    var release = new CountDownLatch(1);
    var events = new LinkedBlockingQueue<Client.Event>();
    var errors = new LinkedBlockingQueue<Throwable>();
    var database = databases.open(directory.resolve("river.db"));
    var client =
        new Client(database)
            .withPilot(
                new Pilot() {
                  @Override
                  public JsonNode decode(Job<JsonNode> job) {
                    if (phase.equals("decode") && job.queue().equals("peers")) {
                      entered.complete(null);
                      try {
                        release.await();
                      } catch (InterruptedException error) {
                        interrupted.complete(null);
                        throw new IllegalStateException("Peer decoding interrupted", error);
                      }
                    }
                    return job.args();
                  }
                });
    var peerJob =
        client
            .insert(TYPE, "peer", InsertOptions.builder().queue("peers").maxAttempts(1).build())
            .job();
    var workers =
        client.toBuilder()
            .queue("default", 1)
            .leadership(false)
            .pollOnly(true)
            .jobTimeout(phase.equals("decode") ? Duration.ofNanos(1) : Duration.ofHours(1))
            .stuckThreshold(Duration.ofMillis(20))
            .stopTimeout(Duration.ofSeconds(5))
            .errorHandler(errors::add)
            .worker(
                TYPE,
                new Workers.Handler<>() {
                  @Override
                  public Duration timeout(Job<String> job) {
                    return job.args().equals("parent") ? Duration.ofNanos(-1) : Duration.ofNanos(1);
                  }

                  @Override
                  public void work(WorkContext<String> context) throws Exception {
                    var peers =
                        context.claimPeers(
                            TYPE,
                            connection -> {
                              var jobs = new ArrayList<Client.Decoded>();
                              var now = database.timestamp(Instant.now());
                              try (var statement =
                                      TestDatabase.claim(
                                          connection, database, now, "batch", "peers", 1);
                                  var rows = statement.executeQuery()) {
                                while (rows.next()) jobs.add(client.readPartial(rows));
                              }
                              return jobs;
                            });
                    assertEquals(1, peers.count());
                    entered.complete(null);
                    try {
                      release.await();
                    } catch (InterruptedException error) {
                      assertEquals(
                          WorkContext.Cancellation.TIMEOUT,
                          peers.peers().getFirst().cancellation());
                      assertNull(context.cancellation(), "The parent's timeout is disabled");
                      interrupted.complete(null);
                      throw error;
                    }
                  }
                })
            .build()
            .start();
    try (var subscription = workers.client().subscribe(events::add)) {
      client.insert(TYPE, "parent", InsertOptions.builder().maxAttempts(1).build());
      entered.get(5, TimeUnit.SECONDS);
      interrupted.get(5, TimeUnit.SECONDS);
      for (int i = 0; i < 2; i++) {
        var event = events.poll(5, TimeUnit.SECONDS);
        assertNotNull(event);
        assertEquals(Client.EventKind.JOB_FAILED, event.kind());
      }
      assertEquals(Job.State.DISCARDED, client.jobs().get(peerJob.id()).state());
    } finally {
      release.countDown();
      workers.stopAndCancel();
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @Test
  void aPeerInterruptedWhileAnotherIsDecodedFailsTheBatch() throws Exception {
    var client =
        new Client(databases.open(directory.resolve("river.db")))
            .withPilot(
                new Pilot() {
                  @Override
                  public JsonNode decode(Job<JsonNode> job) {
                    if (job.args().asString().equals("second"))
                      try {
                        Thread.sleep(10_000);
                      } catch (InterruptedException error) {
                        throw new IllegalStateException("Peer decoding interrupted", error);
                      }
                    return job.args();
                  }
                });
    var options = InsertOptions.builder().queue("peers").build();
    client.insert(TYPE, "first", options);
    client.insert(TYPE, "second", options);
    var claimed = new CompletableFuture<Integer>();
    var workers =
        client.toBuilder()
            .queue("default", 1)
            .leadership(false)
            .pollOnly(true)
            .stuckThreshold(Duration.ofMillis(20))
            .stopTimeout(Duration.ofSeconds(5))
            .worker(
                TYPE,
                new Workers.Handler<>() {
                  @Override
                  public Duration timeout(Job<String> job) {
                    return Duration.ofNanos(job.args().equals("first") ? 1 : -1);
                  }

                  @Override
                  public void work(WorkContext<String> context) {
                    try {
                      var peers =
                          context.claimPeers(TYPE, connection -> claimPeers(client, connection, 2));
                      claimed.complete(peers.count());
                    } catch (RuntimeException error) {
                      claimed.completeExceptionally(error);
                      throw error;
                    }
                  }
                })
            .build()
            .start();
    try {
      client.insert(TYPE, "parent");
      var error =
          assertThrows(
              java.util.concurrent.ExecutionException.class,
              () -> claimed.get(8, TimeUnit.SECONDS));
      assertEquals("Peer decoding interrupted", error.getCause().getMessage());
    } finally {
      workers.stopAndCancel();
    }
  }
}
