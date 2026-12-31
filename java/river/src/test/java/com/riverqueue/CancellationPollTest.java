package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;

class CancellationPollTest {
  private static final JobType<String> TYPE = JobType.of("cancellation_poll", String.class);
  @TempDir Path directory;
  @RegisterExtension final TestDatabase databases = new TestDatabase();
  private final LinkedBlockingQueue<Throwable> errors = new LinkedBlockingQueue<>();

  private Client.Builder workers(Client client, CompletableFuture<WorkContext<String>> started) {
    return client.toBuilder()
        .queue("default", 1)
        .errorHandler(errors::add)
        .leadership(false)
        .stopTimeout(Duration.ofSeconds(10))
        .worker(
            TYPE,
            context -> {
              started.complete(context);
              context.awaitCancellation();
              context.checkCancelled();
            });
  }

  /** Only sends the notification of a cancellation, so that polling can't find it. */
  private static void notifyCancellation(Client client, Job<?> job) {
    client.transaction(
        connection -> {
          client.notify(connection, Protocol.cancel(job.id(), job.queue()));
          return null;
        });
  }

  /** Requests cancellation without a notification, as if the client had missed it. */
  private static void cancelSilently(Client client, long id) {
    boolean postgres = client.database().dialect() == Database.Dialect.POSTGRES;
    client.transaction(
        connection -> {
          try (var statement =
              Sql.prepare(
                  connection,
                  "UPDATE "
                      + client.database().prefix()
                      + "river_job SET metadata = "
                      + (postgres
                          ? "metadata || '{\"cancel_attempted_at\":\"2020-01-01T00:00:00Z\"}'"
                          : "jsonb_set(metadata, '$.cancel_attempted_at', '2020-01-01T00:00:00Z')")
                      + " WHERE id = ?",
                  id)) {
            assertEquals(1, statement.executeUpdate());
          }
          return null;
        });
  }

  @Test
  @Tag("postgres")
  void aBlockedResignationDoesNotHoldUpCancellations() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    Assumptions.assumeTrue(client.database().dialect() == Database.Dialect.POSTGRES);
    var started = new CompletableFuture<WorkContext<String>>();
    var listening = new CompletableFuture<Void>();
    var workers =
        workers(client, started)
            .leadership(true)
            .serviceInterval(Duration.ofHours(1)) // Don't renew the lease meanwhile.
            .observe(
                event -> {
                  if (event.equals("listen_ready")) listening.complete(null);
                })
            .build()
            .start();
    try {
      listening.get(5, TimeUnit.SECONDS);
      var job = client.insert(TYPE, "own").job();
      var context = started.get(5, TimeUnit.SECONDS);
      var deadline = Instant.now().plusSeconds(5);
      while (!workers.isLeader() && Instant.now().isBefore(deadline)) Thread.sleep(5);
      assertTrue(workers.isLeader());
      client.transaction(
          connection -> {
            try (var statement = connection.createStatement()) {
              statement.execute(
                  "SELECT * FROM " + client.database().prefix() + "river_leader FOR UPDATE");
            }
            client.requestResign();
            awaitBlockedResignation(client);
            Thread.sleep(200); // Let the poll that follows a new connection pass.
            notifyCancellation(client, job);
            assertTrue(context.awaitCancellation(Duration.ofSeconds(5)));
            return null;
          });
    } finally {
      workers.stop();
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @Test
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void slowQueueEventsDoNotHoldUpCancellations() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var started = new CompletableFuture<WorkContext<String>>();
    var listening = new CompletableFuture<Void>();
    var paused = new CompletableFuture<Void>();
    var release = new CompletableFuture<Void>();
    var kinds = new LinkedBlockingQueue<Client.EventKind>();
    var workers =
        workers(client, started)
            .observe(
                event -> {
                  if (event.equals("listen_ready")) listening.complete(null);
                })
            .build()
            .start();
    try (var subscription =
        workers
            .client()
            .subscribe(
                event -> {
                  if (event.job() != null) return;
                  paused.complete(null);
                  release.join();
                  kinds.add(event.kind());
                })) {
      listening.get(5, TimeUnit.SECONDS);
      var job = client.insert(TYPE, "own").job();
      var context = started.get(5, TimeUnit.SECONDS);
      client.queues().pause("default");
      paused.get(5, TimeUnit.SECONDS);
      Thread.sleep(200); // Let the poll that follows a new connection pass.
      client.queues().resume("default");
      notifyCancellation(client, job);
      assertTrue(context.awaitCancellation(Duration.ofSeconds(5)));
      var stopped = CompletableFuture.runAsync(workers::stop);
      assertThrows(
          java.util.concurrent.TimeoutException.class,
          () -> stopped.get(300, TimeUnit.MILLISECONDS),
          "Stopping waits for the subscriber");
      release.complete(null);
      stopped.get(5, TimeUnit.SECONDS);
      assertEquals(Client.EventKind.QUEUE_PAUSED, kinds.poll(5, TimeUnit.SECONDS));
      assertEquals(Client.EventKind.QUEUE_RESUMED, kinds.poll(5, TimeUnit.SECONDS));
    } finally {
      release.complete(null);
      workers.stop();
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void cancellationsArePolledOftenWhileTheListenerIsStuck(boolean connected) throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var started = new CompletableFuture<WorkContext<String>>();
    var listening = new CompletableFuture<Void>();
    var failed = new CompletableFuture<Void>();
    var release = new CompletableFuture<Void>();
    var workers =
        workers(client, started)
            .errorHandler(
                error -> {
                  // The listener can't recover until its error was handled.
                  failed.complete(null);
                  release.join();
                })
            .observe(
                event -> {
                  if (event.equals("listen_ready")) listening.complete(null);
                })
            .build()
            .start();
    try {
      listening.get(5, TimeUnit.SECONDS);
      var job = client.insert(TYPE, "own").job();
      var context = started.get(5, TimeUnit.SECONDS);
      Thread.sleep(200); // Let the poll that follows a new connection pass.
      if (connected)
        client.transaction(
            connection -> {
              client.notify(connection, Protocol.TOPIC_CONTROL, "malformed");
              return null;
            });
      else if (client.database().dialect() == Database.Dialect.POSTGRES) disconnectListener(client);
      else
        client.transaction(
            connection -> {
              try (var statement = connection.createStatement()) {
                return statement.execute("ALTER TABLE river_notification RENAME TO hidden");
              }
            });
      failed.get(5, TimeUnit.SECONDS);
      cancelSilently(client, job.id());
      assertTrue(context.awaitCancellation(Duration.ofSeconds(10)));
    } finally {
      release.complete(null);
      workers.stopAndCancel();
    }
  }

  private static void awaitBlockedResignation(Client client) throws Exception {
    var deadline = Instant.now().plusSeconds(5);
    try (var connection = client.database().connection();
        var statement = connection.createStatement()) {
      while (Instant.now().isBefore(deadline)) {
        try (var rows =
            statement.executeQuery(
                "SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%"
                    + client.database().schema()
                    + "%currently_held_leaders%'")) {
          if (rows.next()) return;
        }
        Thread.sleep(5);
      }
    }
    fail("The resignation wasn't blocked");
  }

  @Test
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void anInterruptedSubscriberDoesNotEndQueueEvents() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var listening = new CompletableFuture<Void>();
    var kinds = new LinkedBlockingQueue<Client.EventKind>();
    try (var workers =
            workers(client, new CompletableFuture<>())
                .observe(
                    event -> {
                      if (event.equals("listen_ready")) listening.complete(null);
                    })
                .build()
                .start();
        var subscription =
            workers
                .client()
                .subscribe(
                    event -> {
                      kinds.add(event.kind());
                      Thread.currentThread().interrupt();
                    })) {
      listening.get(5, TimeUnit.SECONDS);
      client.queues().pause("default");
      assertEquals(Client.EventKind.QUEUE_PAUSED, kinds.poll(5, TimeUnit.SECONDS));
      client.queues().resume("default");
      assertEquals(Client.EventKind.QUEUE_RESUMED, kinds.poll(5, TimeUnit.SECONDS));
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  /** The replaced attempt may have finished, or may keep running after completing its job. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aPollDoesNotCancelTheWrongAttempt(boolean overlapping) throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var polls = new AtomicInteger();
    var polled = List.of(new CompletableFuture<Void>(), new CompletableFuture<Void>());
    var release = List.of(new CompletableFuture<Void>(), new CompletableFuture<Void>());
    var observed =
        new Client(
            TestDatabase.observeQueries(
                client.database(),
                sql -> {
                  // Storing an attempt's outcome also looks at the marker.
                  if (!sql.contains("cancel_attempted_at") || sql.contains("UPDATE")) return;
                  int poll = polls.getAndIncrement();
                  if (poll >= polled.size()) return;
                  polled.get(poll).complete(null);
                  release.get(poll).join();
                }));
    var started = new LinkedBlockingQueue<WorkContext<String>>();
    var finish = new CompletableFuture<Void>();
    var workers =
        observed.toBuilder()
            .queue("default", 2)
            .errorHandler(errors::add)
            .leadership(false)
            .pollOnly(true)
            .pollInterval(Duration.ofMillis(20))
            .worker(
                TYPE,
                context -> {
                  started.add(context);
                  if (context.job().attempt() == 1) {
                    finish.join();
                    if (!overlapping) return;
                    client.transaction(context::complete);
                  }
                  context.awaitCancellation();
                })
            .build()
            .start();
    try {
      var job = client.insert(TYPE, "retried").job();
      var first = started.poll(5, TimeUnit.SECONDS);
      assertNotNull(first);
      polled.get(0).get(5, TimeUnit.SECONDS);
      // The poll already knows which attempts it's for. Replace the attempt before it finds that
      // the job was cancelled.
      finish.complete(null);
      var deadline = Instant.now().plusSeconds(5);
      while (client.jobs().get(job.id()).state() != Job.State.COMPLETED) {
        assertTrue(Instant.now().isBefore(deadline), "The first attempt didn't complete");
        Thread.sleep(10);
      }
      client.jobs().retry(job.id());
      var retried = started.poll(5, TimeUnit.SECONDS);
      assertNotNull(retried);
      cancelSilently(client, job.id());
      release.get(0).complete(null);
      // The next poll only starts once the results of this one were used.
      polled.get(1).get(5, TimeUnit.SECONDS);
      assertFalse(first.isCancelled());
      assertFalse(retried.isCancelled());
      release.get(1).complete(null);
      assertTrue(retried.awaitCancellation(Duration.ofSeconds(5)));
      assertFalse(first.isCancelled());
    } finally {
      finish.complete(null);
      for (var future : release) future.complete(null);
      workers.stopAndCancel();
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @Test
  void onlyAttemptsStillRunningAreCancelled() throws Exception {
    var polls = new LinkedBlockingQueue<String>();
    var database =
        TestDatabase.observeQueries(
            databases.open(directory.resolve("river.db")),
            sql -> {
              if (sql.contains("cancel_attempted_at")) polls.add(sql);
            });
    var client = new Client(database);
    var started = new CompletableFuture<WorkContext<String>>();
    var workers = workers(client, started).pollOnly(true).build().start();
    try {
      // Another client's job, whose cancellation must not affect this client's.
      var other =
          client.insert(TYPE, "other", InsertOptions.builder().queue("other").build()).job();
      var job = client.insert(TYPE, "own").job();
      var context = started.get(5, TimeUnit.SECONDS);
      client.transaction(
          connection -> {
            try (var statement =
                Sql.prepare(
                    connection,
                    "UPDATE " + database.prefix() + "river_job SET state='running' WHERE id=?",
                    other.id())) {
              return statement.executeUpdate();
            }
          });
      cancelSilently(client, other.id());
      polls.clear();
      var poll = polls.poll(5, TimeUnit.SECONDS);
      assertNotNull(poll);
      assertTrue(poll.contains("WHERE id "), "Only this client's jobs are looked up");
      assertFalse(context.awaitCancellation(Duration.ofMillis(100)));
      cancelSilently(client, job.id());
      assertTrue(context.awaitCancellation(Duration.ofSeconds(5)));
      assertEquals(WorkContext.Cancellation.REMOTE, context.cancellation());
      workers.stop();
      assertEquals(Job.State.CANCELLED, client.jobs().get(job.id()).state());
      assertEquals(Job.State.RUNNING, client.jobs().get(other.id()).state());
    } finally {
      workers.stopAndCancel();
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void pollsOnlyWithoutNotificationsAndWithActiveJobs(boolean pollOnly) throws Exception {
    var queries = new LinkedBlockingQueue<String>();
    var database =
        TestDatabase.observeQueries(
            databases.open(directory.resolve("river.db")),
            sql -> {
              if (sql.contains("cancel_attempted_at")) queries.add(sql);
            });
    var client = new Client(database);
    var started = new CompletableFuture<WorkContext<String>>();
    var listening = new CompletableFuture<Void>();
    var workers =
        workers(client, started)
            .pollOnly(pollOnly)
            .observe(
                event -> {
                  if (event.equals("listen_ready")) listening.complete(null);
                })
            .build()
            .start();
    try {
      if (!pollOnly) listening.get(5, TimeUnit.SECONDS);
      assertNull(queries.poll(2500, TimeUnit.MILLISECONDS), "Idle clients have nothing to look up");
      client.insert(TYPE, "active");
      started.get(5, TimeUnit.SECONDS);
      if (pollOnly) assertNotNull(queries.poll(5, TimeUnit.SECONDS));
      else
        assertNull(
            queries.poll(2500, TimeUnit.MILLISECONDS), "Notifications replace frequent polling");
    } finally {
      workers.stopAndCancel();
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @Test
  void cancellingDoesNotAffectALaterRetry() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var listening = new CompletableFuture<Void>();
    var worked = new CompletableFuture<Boolean>();
    var workers =
        client.toBuilder()
            .queue("default", 1)
            .pollInterval(Duration.ofHours(1))
            .errorHandler(errors::add)
            .leadership(false)
            .observe(
                event -> {
                  if (event.equals("listen_ready")) listening.complete(null);
                })
            .worker(TYPE, context -> worked.complete(context.awaitCancellation(Duration.ZERO)))
            .build()
            .start();
    try {
      listening.get(5, TimeUnit.SECONDS);
      Thread.sleep(200); // Let the fetch that follows the connection finish.
      var options =
          InsertOptions.builder().scheduledAt(Instant.now().plus(Duration.ofHours(1))).build();
      var job = client.insert(TYPE, "retried", options).job();
      client.jobs().cancel(job.id());
      // The notification that wakes the worker follows the one about the cancellation.
      client.jobs().retry(job.id());
      assertFalse(worked.get(5, TimeUnit.SECONDS), "The new attempt must not be cancelled");
    } finally {
      workers.stopAndCancel();
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @Test
  void cancellingBeforeAnOngoingClaimDoesNotAffectARetry() throws Exception {
    var block = new AtomicBoolean();
    var blocked = new CompletableFuture<Void>();
    var release = new CompletableFuture<Void>();
    var pilot =
        new Pilot() {
          @Override
          public List<Client.Decoded> claim(
              Connection connection,
              Client.Driver driver,
              Claim claim,
              Client.Transaction<List<Client.Decoded>> next)
              throws Exception {
            if (block.get()) {
              blocked.complete(null);
              release.join();
            }
            return next.run(connection);
          }
        };
    var client = new Client(databases.open(directory.resolve("river.db")));
    var listening = new CompletableFuture<Void>();
    var worked = new CompletableFuture<Boolean>();
    var workers =
        client.withPilot(pilot).toBuilder()
            .queue("default", 1)
            .errorHandler(errors::add)
            .leadership(false)
            .observe(
                event -> {
                  if (event.equals("listen_ready")) listening.complete(null);
                })
            .worker(TYPE, context -> worked.complete(context.awaitCancellation(Duration.ZERO)))
            .build()
            .start();
    try {
      listening.get(5, TimeUnit.SECONDS);
      var options =
          InsertOptions.builder().scheduledAt(Instant.now().plus(Duration.ofHours(1))).build();
      var job = client.insert(TYPE, "retried", options).job();
      block.set(true);
      blocked.get(5, TimeUnit.SECONDS);
      client.jobs().cancel(job.id());
      client.jobs().retry(job.id());
      client.transaction(
          connection -> {
            client.notify(connection, Protocol.TOPIC_CONTROL, "{");
            return null;
          });
      // Reported once the cancellation before it was delivered.
      assertNotNull(errors.poll(5, TimeUnit.SECONDS));
      release.complete(null);
      assertFalse(worked.get(5, TimeUnit.SECONDS), "The new attempt must not be cancelled");
    } finally {
      release.complete(null);
      workers.stopAndCancel();
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @Test
  void pollsWhileAGracefulStopWaitsForActiveJobs() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var started = new CompletableFuture<WorkContext<String>>();
    var workers = workers(client, started).build().start();
    try {
      var job = client.insert(TYPE, "draining").job();
      started.get(5, TimeUnit.SECONDS);
      var stopped = CompletableFuture.runAsync(workers::stop);
      Thread.sleep(100);
      cancelSilently(client, job.id());
      stopped.get(8, TimeUnit.SECONDS);
      assertEquals(Job.State.CANCELLED, client.jobs().get(job.id()).state());
    } finally {
      workers.stopAndCancel();
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @Test
  @Tag("postgres")
  void notificationsArriveWithoutAutoCommitByDefault() throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    Assumptions.assumeTrue(database.dialect() == Database.Dialect.POSTGRES);
    var source =
        (DataSource)
            Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[] {DataSource.class},
                (proxy, method, args) -> {
                  if (!method.getName().equals("getConnection"))
                    throw new UnsupportedOperationException();
                  var connection = database.connection();
                  connection.setAutoCommit(false);
                  return connection;
                });
    var client = new Client(new Database(source, database.dialect()).withSchema(database.schema()));
    var started = new CompletableFuture<WorkContext<String>>();
    var listening = new CompletableFuture<Void>();
    var workers =
        workers(client, started)
            .observe(
                event -> {
                  if (event.equals("listen_ready")) listening.complete(null);
                })
            .build()
            .start();
    try {
      listening.get(5, TimeUnit.SECONDS);
      var job = client.insert(TYPE, "notified").job();
      var context = started.get(5, TimeUnit.SECONDS);
      Thread.sleep(500); // Let the poll that follows the connection finish.
      client.jobs().cancel(job.id());
      assertTrue(context.awaitCancellation(Duration.ofSeconds(5)));
    } finally {
      workers.stopAndCancel();
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @Test
  @Tag("postgres")
  void aListenerThatLostItsConnectionReconnects() throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    Assumptions.assumeTrue(database.dialect() == Database.Dialect.POSTGRES);
    var checked = new AtomicBoolean();
    var source =
        (DataSource)
            Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[] {DataSource.class},
                (proxy, method, args) -> {
                  var connection = database.connection();
                  return Proxy.newProxyInstance(
                      Connection.class.getClassLoader(),
                      new Class<?>[] {Connection.class},
                      (ignored, operation, arguments) -> {
                        if (operation.getName().equals("isValid") && !checked.getAndSet(true))
                          return false;
                        try {
                          return operation.invoke(connection, arguments);
                        } catch (InvocationTargetException error) {
                          throw error.getCause();
                        }
                      });
                });
    var client = new Client(new Database(source, database.dialect()).withSchema(database.schema()));
    var listening = new LinkedBlockingQueue<String>();
    var workers =
        workers(client, new CompletableFuture<>())
            .observe(
                event -> {
                  if (event.equals("listen_ready")) listening.add(event);
                })
            .build()
            .start();
    try {
      assertNotNull(listening.poll(5, TimeUnit.SECONDS));
      assertNotNull(listening.poll(10, TimeUnit.SECONDS));
    } finally {
      workers.stopAndCancel();
    }
    assertEquals(1, errors.size(), errors::toString);
  }

  private static void disconnectListener(Client client) {
    int terminated =
        client.transaction(
            connection -> {
              try (var statement =
                      Sql.prepare(
                          connection,
                          "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity"
                              + " WHERE query LIKE ?",
                          "LISTEN \"" + client.database().schema() + ".%");
                  var rows = statement.executeQuery()) {
                rows.next();
                return rows.getInt(1);
              }
            });
    assertEquals(1, terminated);
  }

  @Test
  @Tag("postgres")
  void reconnectingFindsCancellationsOfJobsStillBeingDecoded() throws Exception {
    var decoding = new CompletableFuture<Void>();
    var decode = new CompletableFuture<Void>();
    var client =
        new Client(databases.open(directory.resolve("river.db")))
            .withPilot(
                new Pilot() {
                  @Override
                  public JsonNode decode(Job<JsonNode> job) {
                    decoding.complete(null);
                    decode.join();
                    return job.args();
                  }
                });
    Assumptions.assumeTrue(client.database().dialect() == Database.Dialect.POSTGRES);
    var started = new CompletableFuture<WorkContext<String>>();
    var listening = new LinkedBlockingQueue<String>();
    var workers =
        workers(client, started)
            .observe(
                event -> {
                  if (event.equals("listen_ready")) listening.add(event);
                })
            .build()
            .start();
    try {
      assertNotNull(listening.poll(5, TimeUnit.SECONDS));
      var job = new Client(client.database()).insert(TYPE, "decoding").job();
      decoding.get(5, TimeUnit.SECONDS);
      cancelSilently(client, job.id());
      disconnectListener(client);
      assertNotNull(listening.poll(5, TimeUnit.SECONDS));
      Thread.sleep(500); // Let the poll that follows the connection miss the job.
      decode.complete(null);
      assertTrue(started.get(5, TimeUnit.SECONDS).awaitCancellation(Duration.ofSeconds(5)));
    } finally {
      decode.complete(null);
      workers.stopAndCancel();
    }
    assertEquals(1, errors.size(), () -> "Only the lost connection is reported: " + errors);
  }

  @Test
  @Tag("postgres")
  void aFailedPollAfterReconnectingIsRepeated() throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    Assumptions.assumeTrue(database.dialect() == Database.Dialect.POSTGRES);
    var failNext = new AtomicBoolean();
    var client =
        new Client(
            TestDatabase.observeQueries(
                database,
                sql -> {
                  if (sql.contains("metadata ?? 'cancel_attempted_at'")
                      && failNext.getAndSet(false)) throw new IllegalStateException("poll failed");
                }));
    var started = new CompletableFuture<WorkContext<String>>();
    var listening = new LinkedBlockingQueue<String>();
    var workers =
        workers(client, started)
            .observe(
                event -> {
                  if (event.equals("listen_ready")) listening.add(event);
                })
            .build()
            .start();
    try {
      assertNotNull(listening.poll(5, TimeUnit.SECONDS));
      var job = client.insert(TYPE, "missed").job();
      var context = started.get(5, TimeUnit.SECONDS);
      Thread.sleep(500); // Let the poll that follows the first connection finish.
      cancelSilently(client, job.id());
      failNext.set(true);
      disconnectListener(client);
      assertNotNull(listening.poll(5, TimeUnit.SECONDS));
      assertTrue(context.awaitCancellation(Duration.ofSeconds(10)));
      assertFalse(failNext.get());
    } finally {
      workers.stopAndCancel();
    }
    assertEquals(
        2, errors.size(), () -> "The lost connection and the failed poll are reported: " + errors);
  }

  @Test
  @Tag("postgres")
  void reconnectingFindsCancellationsMissedWhileNotListening() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    Assumptions.assumeTrue(client.database().dialect() == Database.Dialect.POSTGRES);
    var started = new CompletableFuture<WorkContext<String>>();
    var listening = new LinkedBlockingQueue<String>();
    var workers =
        workers(client, started)
            .observe(
                event -> {
                  if (event.equals("listen_ready")) listening.add(event);
                })
            .build()
            .start();
    try {
      assertNotNull(listening.poll(5, TimeUnit.SECONDS));
      var job = client.insert(TYPE, "missed").job();
      var context = started.get(5, TimeUnit.SECONDS);
      Thread.sleep(500); // Let the poll that follows the first connection finish.
      cancelSilently(client, job.id());
      assertFalse(context.awaitCancellation(Duration.ofMillis(200)));
      disconnectListener(client);
      assertNotNull(listening.poll(5, TimeUnit.SECONDS));
      assertTrue(context.awaitCancellation(Duration.ofSeconds(1)));
      assertEquals(WorkContext.Cancellation.REMOTE, context.cancellation());
    } finally {
      workers.stopAndCancel();
    }
    assertEquals(1, errors.size(), () -> "Only the lost connection is reported: " + errors);
  }
}
