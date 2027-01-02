package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class LeadershipTest {
  private static final JobType<String> TYPE = JobType.of("leadership_test", String.class);
  @TempDir Path directory;
  @RegisterExtension final TestDatabase databases = new TestDatabase();

  private static Database failLeadershipCommit(Database database, AtomicBoolean fail) {
    var source =
        (DataSource)
            Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[] {DataSource.class},
                (proxy, method, args) -> {
                  if (!method.getName().equals("getConnection"))
                    throw new UnsupportedOperationException();
                  var connection = database.connection();
                  var election = new AtomicBoolean();
                  return Proxy.newProxyInstance(
                      Connection.class.getClassLoader(),
                      new Class<?>[] {Connection.class},
                      (ignored, operation, arguments) -> {
                        if (operation.getName().equals("prepareStatement")
                            && ((String) arguments[0]).contains("river_leader")) election.set(true);
                        if (operation.getName().equals("commit")
                            && election.get()
                            && fail.compareAndSet(true, false))
                          throw new SQLException("leadership commit failed");
                        try {
                          return operation.invoke(connection, arguments);
                        } catch (InvocationTargetException error) {
                          throw error.getCause();
                        }
                      });
                });
    return new Database(source, database.dialect()).withSchema(database.schema());
  }

  @Test
  void failedElectionCommitDoesNotPublishLeadership() throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    var failCommit = new AtomicBoolean(true);
    var errors = new LinkedBlockingQueue<Throwable>();
    var started = new CountDownLatch(1);
    var reported = new CompletableFuture<Void>();
    var client =
        new Client(failLeadershipCommit(database, failCommit))
            .withHooks(
                new HookPeriodicJobsStart() {
                  @Override
                  public void start() {
                    started.countDown();
                  }
                });
    try (var workers =
        client.toBuilder()
            .queue("default", 1)
            .pollOnly(true)
            .serviceInterval(Duration.ofHours(1))
            .stopTimeout(Duration.ofSeconds(5))
            .errorHandler(
                error -> {
                  errors.add(error);
                  reported.join();
                })
            .worker(TYPE, context -> {})
            .build()
            .start()) {
      try {
        assertNotNull(errors.poll(5, TimeUnit.SECONDS));
        assertFalse(failCommit.get());
        assertFalse(workers.isLeader());
        assertEquals(1, started.getCount());
        assertEquals(0, leaderCount(new Client(database)));
      } finally {
        reported.complete(null);
      }
    }
  }

  @ParameterizedTest
  @Tag("postgres")
  @ValueSource(longs = {-3600, 3600})
  void leasesFollowTheDatabaseClock(long offsetSeconds) throws Exception {
    // The client's clock is an hour ahead of the database's, then an hour behind it.
    var database =
        TestDatabase.shiftClock(
            databases.open(directory.resolve("river.db")), Duration.ofSeconds(offsetSeconds));
    var client = new Client(database);
    execute(
        client,
        "INSERT INTO "
            + database.prefix()
            + "river_leader (elected_at, expires_at, leader_id)"
            + " VALUES (now(), now() + interval '30 seconds', 'peer')");
    var checks = new LinkedBlockingQueue<String>();
    var errors = new LinkedBlockingQueue<Throwable>();
    try (var workers =
        client.toBuilder()
            .queue("default", 1)
            .pollOnly(true)
            .serviceInterval(Duration.ofMillis(20))
            .stopTimeout(Duration.ofSeconds(5))
            .errorHandler(errors::add)
            .observe(
                event -> {
                  if (event.equals("leadership_check")) checks.add(event);
                })
            .worker(TYPE, context -> {})
            .build()
            .start()) {
      for (int i = 0; i < 3; i++) assertNotNull(checks.poll(5, TimeUnit.SECONDS));
      assertFalse(workers.isLeader(), "A peer's current lease must not be taken over");
      assertEquals(1, leaderCount(client));

      execute(
          client,
          "UPDATE "
              + database.prefix()
              + "river_leader SET expires_at = now() - interval '1 second'");
      checks.clear();
      for (int i = 0; i < 3; i++) assertNotNull(checks.poll(5, TimeUnit.SECONDS));
      assertTrue(workers.isLeader(), "An expired lease must be replaced");
      var elected = lease(client);
      checks.clear();
      for (int i = 0; i < 3; i++) assertNotNull(checks.poll(5, TimeUnit.SECONDS));
      var renewed = lease(client);
      assertEquals(elected.electedAt(), renewed.electedAt());
      assertTrue(renewed.expiresAt().isAfter(elected.expiresAt()));
      var expected = Instant.now().plusSeconds(offsetSeconds);
      for (var time :
          List.of(
              renewed.electedAt(),
              renewed.expiresAt(),
              client.queues().get("default").createdAt(),
              client.queues().get("default").updatedAt()))
        assertTrue(Duration.between(expected, time).abs().compareTo(Duration.ofMinutes(1)) < 0);
    }
    assertEquals(0, leaderCount(client), "Stopping must release the lease");
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @Test
  void aLostTermEndsEvenIfTheNextElectionFails() throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    var client = new Client(database);
    var failing = new AtomicBoolean();
    var observed =
        TestDatabase.observeQueries(
            database,
            sql -> {
              if (failing.get() && sql.contains("DELETE FROM") && sql.contains("river_leader"))
                throw new IllegalStateException("election failed");
            });
    var checks = new LinkedBlockingQueue<String>();
    var errors = new LinkedBlockingQueue<Throwable>();
    try (var workers =
        new Client(observed)
            .toBuilder()
                .queue("default", 1)
                .pollOnly(true)
                .serviceInterval(Duration.ofMillis(20))
                .stopTimeout(Duration.ofSeconds(5))
                .errorHandler(errors::add)
                .observe(
                    event -> {
                      if (event.equals("leadership_check")) checks.add(event);
                    })
                .worker(TYPE, context -> {})
                .build()
                .start()) {
      assertNotNull(checks.poll(5, TimeUnit.SECONDS));
      assertTrue(workers.isLeader());
      failing.set(true);
      execute(client, "UPDATE " + database.prefix() + "river_leader SET leader_id = 'peer'");
      assertNotNull(errors.poll(5, TimeUnit.SECONDS));
      assertFalse(workers.isLeader());
      failing.set(false);
    }
  }

  private static void execute(Client client, String sql) {
    client.transaction(
        connection -> {
          try (var statement = connection.createStatement()) {
            assertEquals(1, statement.executeUpdate(sql));
          }
          return null;
        });
  }

  private static int leaderCount(Client client) {
    return client.transaction(
        connection -> {
          try (var statement = connection.createStatement();
              var rows =
                  statement.executeQuery(
                      "SELECT count(*) FROM " + client.database().prefix() + "river_leader")) {
            rows.next();
            return rows.getInt(1);
          }
        });
  }

  private static Lease lease(Client client) {
    return client.transaction(
        connection -> {
          try (var statement = connection.createStatement();
              var rows =
                  statement.executeQuery(
                      "SELECT elected_at, expires_at FROM "
                          + client.database().prefix()
                          + "river_leader")) {
            assertTrue(rows.next());
            return new Lease(
                Database.instant(rows.getString(1)), Database.instant(rows.getString(2)));
          }
        });
  }

  @ParameterizedTest
  @ValueSource(longs = {10, 3600, 86399})
  void leaseCoversTheRenewalInterval(long seconds) throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var database = client.database();
    var checked = new LinkedBlockingQueue<String>();
    var errors = new LinkedBlockingQueue<Throwable>();
    var ready = new CountDownLatch(1);
    var interval = Duration.ofSeconds(seconds);
    try (var workers =
        client.toBuilder()
            .queue("default", 1)
            .serviceInterval(interval)
            .stopTimeout(Duration.ofSeconds(5))
            .errorHandler(errors::add)
            .observe(
                event -> {
                  if (event.equals("listen_ready")) ready.countDown();
                  if (event.equals("leadership_check")) checked.add(event);
                })
            .worker(TYPE, context -> {})
            .build()
            .start()) {
      assertTrue(ready.await(5, TimeUnit.SECONDS));
      assertNotNull(checked.poll(5, TimeUnit.SECONDS));
      assertTrue(workers.isLeader());
      var original = lease(client);
      assertEquals(
          interval.plusSeconds(10), Duration.between(original.electedAt(), original.expiresAt()));
      assertFalse(
          workers.isLeader(System.nanoTime() + interval.plusSeconds(10).toNanos()),
          "A lease must not be trusted indefinitely when renewal stalls");

      client.transaction(
          connection -> {
            // Shorten the persisted lease to distinguish renewal from the original acquisition.
            try (var statement =
                Sql.prepare(
                    connection,
                    "UPDATE " + database.prefix() + "river_leader SET expires_at=?",
                    database.timestamp(Instant.now().plusSeconds(5)))) {
              assertEquals(1, statement.executeUpdate());
            }
            client.notify(connection, Protocol.resigned("peer"));
            return null;
          });
      assertNotNull(checked.poll(5, TimeUnit.SECONDS));
      var renewed = lease(client);
      assertEquals(original.electedAt(), renewed.electedAt());
      assertFalse(renewed.expiresAt().isBefore(original.expiresAt()));
      assertTrue(workers.isLeader());
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @Test
  void reacquisitionStartsANewTerm() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var starts = new LinkedBlockingQueue<Boolean>();
    var errors = new LinkedBlockingQueue<Throwable>();
    client =
        client.withHooks(
            new HookPeriodicJobsStart() {
              @Override
              public void start() {
                starts.add(true);
              }
            });
    try (var workers =
        client.toBuilder()
            .queue("default", 1)
            .pollOnly(true)
            .serviceInterval(Duration.ofMillis(20))
            .stopTimeout(Duration.ofSeconds(5))
            .errorHandler(errors::add)
            .worker(TYPE, context -> {})
            .build()
            .start()) {
      assertNotNull(starts.poll(5, TimeUnit.SECONDS));
      var original = lease(client);
      var database = client.database();
      client.transaction(
          connection -> {
            try (var statement =
                Sql.prepare(connection, "DELETE FROM " + database.prefix() + "river_leader")) {
              assertEquals(1, statement.executeUpdate());
            }
            return null;
          });
      assertNotNull(
          starts.poll(5, TimeUnit.SECONDS), "A newly acquired term must rerun leadership hooks");
      assertNotEquals(original.electedAt(), lease(client).electedAt());
      assertTrue(workers.isLeader());
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @Test
  void resignationWakesPeersOnBothDatabases() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var ready = new CountDownLatch(2);
    var elected = new CountDownLatch(1);
    var firstCheck = new CountDownLatch(1);
    var secondCheck = new CountDownLatch(1);
    var errors = new LinkedBlockingQueue<Throwable>();
    var first =
        client.toBuilder()
            .queue("default", 1)
            .id("first")
            .serviceInterval(Duration.ofHours(1))
            .stopTimeout(Duration.ofSeconds(5))
            .errorHandler(errors::add)
            .observe(
                event -> {
                  if (event.equals("listen_ready")) ready.countDown();
                  if (event.equals("leadership_check")) firstCheck.countDown();
                })
            .worker(TYPE, context -> {})
            .build()
            .start();
    try (first) {
      assertTrue(firstCheck.await(5, TimeUnit.SECONDS));
      var follower =
          client.withHooks(
              new HookPeriodicJobsStart() {
                @Override
                public void start() {
                  elected.countDown();
                }
              });
      try (var second =
          follower.toBuilder()
              .queue("default", 1)
              .id("second")
              .serviceInterval(Duration.ofHours(1))
              .stopTimeout(Duration.ofSeconds(5))
              .errorHandler(errors::add)
              .observe(
                  event -> {
                    if (event.equals("listen_ready")) ready.countDown();
                    if (event.equals("leadership_check")) secondCheck.countDown();
                  })
              .worker(TYPE, context -> {})
              .build()
              .start()) {
        assertTrue(ready.await(5, TimeUnit.SECONDS));
        assertTrue(secondCheck.await(5, TimeUnit.SECONDS));
        assertTrue(first.isLeader());
        assertFalse(second.isLeader());
        client.requestResign();
        assertTrue(
            elected.await(5, TimeUnit.SECONDS), "Resignation must wake the follower immediately");
        assertFalse(first.isLeader());
        assertTrue(second.isLeader());
      }
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @Test
  void aBlockedPeriodicJobNeitherDelaysOtherServicesNorOutlivesItsTerm() throws Exception {
    var base = new Client(databases.open(directory.resolve("river.db")));
    var entered = new CountDownLatch(1);
    var ready = new CountDownLatch(1);
    var release = new CompletableFuture<Void>();
    var cleaned = new CompletableFuture<Void>();
    var extended = new CompletableFuture<Void>();
    var rescued = new CompletableFuture<Void>();
    var continued = new AtomicBoolean();
    var errors = new LinkedBlockingQueue<Throwable>();
    var blocked =
        base.withPilot(
            new Pilot() {
              @Override
              public boolean clean(Client client, Instant now) {
                cleaned.complete(null);
                return true;
              }

              @Override
              public void maintain(Client client, Instant now) {
                extended.complete(null);
              }

              @Override
              public boolean rescue(Client client, Rescue request) {
                rescued.complete(null);
                return true;
              }
            });
    var first =
        blocked.toBuilder()
            .queue("default", 1)
            .id("old-leader")
            .serviceInterval(Duration.ofHours(1))
            .stopTimeout(Duration.ofSeconds(5))
            .errorHandler(errors::add)
            .observe(
                event -> {
                  if (event.equals("listen_ready")) ready.countDown();
                })
            .worker(TYPE, context -> {})
            .periodic(
                "blocked",
                after -> {
                  entered.countDown();
                  release.join();
                  return Optional.empty();
                },
                TYPE,
                "args",
                InsertOptions.defaults(),
                false)
            .periodic(
                "next",
                after -> {
                  continued.set(true);
                  return Optional.empty();
                },
                TYPE,
                "args",
                InsertOptions.defaults(),
                false)
            .build()
            .start();
    try {
      assertTrue(ready.await(5, TimeUnit.SECONDS));
      assertTrue(entered.await(5, TimeUnit.SECONDS));
      CompletableFuture.allOf(cleaned, extended, rescued).get(5, TimeUnit.SECONDS);
      var elected = new CountDownLatch(1);
      var peer =
          base.withHooks(
              new HookPeriodicJobsStart() {
                @Override
                public void start() {
                  elected.countDown();
                }
              });
      try (var second =
          peer.toBuilder()
              .queue("default", 1)
              .id("new-leader")
              .pollOnly(true)
              .serviceInterval(Duration.ofMillis(20))
              .stopTimeout(Duration.ofSeconds(5))
              .errorHandler(errors::add)
              .worker(TYPE, context -> {})
              .build()
              .start()) {
        base.requestResign();
        assertTrue(elected.await(5, TimeUnit.SECONDS));
        assertFalse(first.isLeader());
        assertTrue(second.isLeader());
        release.complete(null);
        first.stop();
        assertFalse(continued.get(), "A resigned term must not go on to another periodic job");
      }
    } finally {
      release.complete(null);
      first.stop();
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @Test
  void startupHooksAreRetriedAfterFailure() throws Exception {
    var attempts = new AtomicInteger();
    var started = new CountDownLatch(1);
    var errors = new LinkedBlockingQueue<Throwable>();
    var client =
        new Client(databases.open(directory.resolve("river.db")))
            .withHooks(
                new HookPeriodicJobsStart() {
                  @Override
                  public void start() {
                    if (attempts.incrementAndGet() == 1)
                      throw new IllegalStateException("startup failed");
                    started.countDown();
                  }
                });
    try (var workers =
        client.toBuilder()
            .queue("default", 1)
            .pollOnly(true)
            .serviceInterval(Duration.ofMillis(20))
            .stopTimeout(Duration.ofSeconds(5))
            .errorHandler(errors::add)
            .worker(TYPE, context -> {})
            .build()
            .start()) {
      assertTrue(started.await(5, TimeUnit.SECONDS));
      assertTrue(workers.isLeader());
      assertEquals(2, attempts.get());
      assertEquals("startup failed", errors.remove().getMessage());
      assertTrue(errors.isEmpty());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"heartbeat", "resign"})
  void stopRetriesFailedFinalization(String failure) throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    var failCommit = new AtomicBoolean();
    var failHeartbeat = new AtomicBoolean(failure.equals("heartbeat"));
    var stoppingThread = Thread.currentThread();
    var checked = new CountDownLatch(1);
    var client =
        new Client(failLeadershipCommit(database, failCommit))
            .withPilot(
                new Pilot() {
                  @Override
                  public void producer(
                      Connection connection, Client.Driver driver, Producer producer)
                      throws SQLException {
                    if (producer.paused()
                        && Thread.currentThread() == stoppingThread
                        && failHeartbeat.compareAndSet(true, false))
                      throw new SQLException("final heartbeat failed");
                  }
                });
    var workers =
        client.toBuilder()
            .queue("default", 1)
            .pollOnly(true)
            .serviceInterval(Duration.ofHours(1))
            .stopTimeout(Duration.ofSeconds(5))
            .observe(
                event -> {
                  if (event.equals("leadership_check")) checked.countDown();
                })
            .worker(TYPE, context -> {})
            .build()
            .start();
    try {
      assertTrue(checked.await(5, TimeUnit.SECONDS));
      failCommit.set(failure.equals("resign"));
      assertThrows(RiverException.class, workers::stop);
      workers.stop();
      assertFalse(workers.isLeader());
      assertEquals(
          0, leaderCount(new Client(database)), "Repeated stop must finish releasing leadership");
    } finally {
      workers.stop();
    }
  }

  private record Lease(Instant electedAt, Instant expiresAt) {}
}
