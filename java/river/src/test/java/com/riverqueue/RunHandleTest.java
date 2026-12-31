package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

class RunHandleTest {
  private static final JobType<String> TYPE = JobType.of("runtime_test", String.class);
  @TempDir Path directory;
  @RegisterExtension final TestDatabase databases = new TestDatabase();

  private Client client() {
    var database = databases.open(directory.resolve("river.db"));
    return new Client(database);
  }

  private Client.Builder workers(Client client) {
    return client.toBuilder()
        .queue("default", 1)
        .leadership(false)
        .pollOnly(true)
        .stopTimeout(Duration.ofSeconds(1));
  }

  @Test
  void builderGeneratesAnIdForEachClient() {
    var builder = workers(client()).worker(TYPE, context -> {});
    try (var first = builder.build().start();
        var second = builder.build().start()) {
      assertNotEquals(first.id(), second.id());
    }
    try (var explicit = builder.id("chosen-id").build().start()) {
      assertEquals("chosen-id", explicit.id());
    }
  }

  @ParameterizedTest
  @CsvSource({
    "PT0.000000001S,true",
    "PT1H,true",
    "PT23H59M59.999999999S,true",
    "PT24H,false",
    "PT24H0.000000001S,false",
    "PT48H,false"
  })
  void builderRequiresServiceIntervalsBelowQueueRetention(String value, boolean valid) {
    var builder = new Client(Database.connect("jdbc:postgresql://127.0.0.1:1/unused")).toBuilder();
    var interval = Duration.parse(value);
    if (valid) assertSame(builder, builder.serviceInterval(interval));
    else
      assertEquals(
          "serviceInterval must be shorter than the queue retention period of one day",
          assertThrows(IllegalArgumentException.class, () -> builder.serviceInterval(interval))
              .getMessage());
  }

  @ParameterizedTest
  @CsvSource({"REMOTE,false", "REMOTE,true", "TIMEOUT,false", "TIMEOUT,true"})
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void cancellationRespectsTheHandlersOutcome(WorkContext.Cancellation cause, boolean interrupted)
      throws Exception {
    var client = client();
    var entered = new CompletableFuture<WorkContext<String>>();
    var outcome = new CompletableFuture<Client.Event>();
    var reported = new LinkedBlockingQueue<Throwable>();
    try (var workers =
            workers(client)
                .stopTimeout(Duration.ofSeconds(5))
                .errorHandler(reported::add)
                .worker(
                    TYPE,
                    context -> {
                      entered.complete(context);
                      context.awaitCancellation();
                      if (interrupted) context.checkCancelled();
                    })
                .build()
                .start();
        var subscription = workers.client().subscribe(outcome::complete)) {
      var inserted =
          client.insert(TYPE, "cancel", InsertOptions.builder().maxAttempts(1).build()).job();
      var context = entered.get(5, TimeUnit.SECONDS);
      if (cause == WorkContext.Cancellation.REMOTE) client.jobs().cancel(inserted.id());
      else context.requestCancellation(cause);
      var event = outcome.get(5, TimeUnit.SECONDS);
      var expected =
          !interrupted
              ? Job.State.COMPLETED
              : cause == WorkContext.Cancellation.REMOTE
                  ? Job.State.CANCELLED
                  : Job.State.DISCARDED;
      assertEquals(cause, context.cancellation());
      assertEquals(expected, event.job().state());
      var job = client.jobs().get(inserted.id());
      assertEquals(expected, job.state());
      assertEquals(interrupted ? 1 : 0, job.errors().size());
      assertEquals(1, job.attempt());
      assertNotNull(job.finalizedAt());
    }
    assertTrue(reported.isEmpty(), () -> "Unexpected worker errors: " + reported);
  }

  @ParameterizedTest
  @EnumSource(
      value = Job.State.class,
      names = {"AVAILABLE", "PENDING", "RETRYABLE", "RUNNING", "SCHEDULED"})
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void completionEventsReflectPersistedState(Job.State state) throws Exception {
    var client = client();
    var database = client.database();
    var changed = new CompletableFuture<Void>();
    var events = new LinkedBlockingQueue<Client.Event>();
    var reported = new LinkedBlockingQueue<Throwable>();
    try (var workers =
            workers(client)
                .stopTimeout(Duration.ofSeconds(5))
                .errorHandler(reported::add)
                .worker(
                    TYPE,
                    context -> {
                      context.transaction(
                          connection -> {
                            // A rescuer or another attempt changed this row before the old handler
                            // returned.
                            try (var statement =
                                Sql.prepare(
                                    connection,
                                    "UPDATE "
                                        + database.prefix()
                                        + "river_job SET state='"
                                        + state.value()
                                        + "', scheduled_at=?, attempt=? WHERE id=?",
                                    database.timestamp(Instant.now().plusSeconds(3600)),
                                    state == Job.State.RUNNING ? 2 : 1,
                                    context.job().id())) {
                              assertEquals(1, statement.executeUpdate());
                            }
                            return null;
                          });
                      changed.complete(null);
                    })
                .build()
                .start();
        var subscription = workers.client().subscribe(events::add)) {
      var job = client.insert(TYPE, "changed").job();
      changed.get(5, TimeUnit.SECONDS);
      workers.stop();
      assertEquals(state, client.jobs().get(job.id()).state());
      var expected =
          switch (state) {
            case AVAILABLE, RETRYABLE -> Client.EventKind.JOB_FAILED;
            case SCHEDULED -> Client.EventKind.JOB_SNOOZED;
            default -> null;
          };
      if (expected == null) assertTrue(events.isEmpty());
      else {
        assertEquals(1, events.size());
        assertEquals(expected, events.element().kind());
        assertEquals(state, events.element().job().state());
      }
    }
    assertTrue(reported.isEmpty(), () -> "Unexpected worker errors: " + reported);
  }

  @Test
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void completionRetriesSurviveAnInterruptedHandler() throws Exception {
    var attempts = new AtomicInteger();
    var client =
        client()
            .withPilot(
                new Pilot() {
                  @Override
                  public void afterAttempt(
                      Connection connection,
                      Client.Driver driver,
                      Job<tools.jackson.databind.JsonNode> job)
                      throws SQLException {
                    if (attempts.getAndIncrement() == 0)
                      throw new SQLException("transient completion failure");
                  }
                });
    var completed = new LinkedBlockingQueue<Client.Event>();
    var reported = new LinkedBlockingQueue<Throwable>();
    try (var workers =
            workers(client)
                .errorHandler(reported::add)
                .worker(TYPE, context -> Thread.currentThread().interrupt())
                .build()
                .start();
        var subscription =
            workers.client().subscribe(completed::add, Client.EventKind.JOB_COMPLETED)) {
      for (int i = 0; i < 2; i++) {
        var job = client.insert(TYPE, "job " + i).job();
        var event = completed.poll(5, TimeUnit.SECONDS);
        assertNotNull(
            event, "An interrupted handler must not strand completion or its worker slot");
        assertEquals(job.id(), event.job().id());
        assertEquals(Job.State.COMPLETED, client.jobs().get(job.id()).state());
      }
      assertEquals(3, attempts.get());
      assertEquals(1, reported.size());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"args", "kind", "row"})
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void completionRetriesSurviveInvalidJobs(String invalid) throws Exception {
    var attempts = new AtomicInteger();
    var client =
        client()
            .withPilot(
                new Pilot() {
                  @Override
                  public void afterAttempt(
                      Connection connection,
                      Client.Driver driver,
                      Job<tools.jackson.databind.JsonNode> job)
                      throws SQLException {
                    if (job.args().isObject() && attempts.getAndIncrement() == 0)
                      throw new SQLException("transient completion failure");
                  }

                  @Override
                  public java.util.List<Client.Decoded> claim(
                      Connection connection,
                      Client.Driver driver,
                      Pilot.Claim claim,
                      Client.Transaction<java.util.List<Client.Decoded>> next)
                      throws Exception {
                    var rows = next.run(connection);
                    return rows.stream()
                        .map(
                            row ->
                                invalid.equals("row") && row.job().args().isObject()
                                    ? new Client.Decoded(
                                        row.job(), new IllegalArgumentException("invalid row"))
                                    : row)
                        .toList();
                  }
                });
    var type =
        JobType.of(
            invalid.equals("kind") ? "unknown_kind" : TYPE.kind(),
            tools.jackson.databind.JsonNode.class);
    var handled = new LinkedBlockingQueue<Long>();
    var reported = new LinkedBlockingQueue<Throwable>();
    var finalized = new LinkedBlockingQueue<Client.Event>();
    try (var workers =
            workers(client)
                .queue("default", 2)
                .stopTimeout(Duration.ofSeconds(5))
                .errorHandler(reported::add)
                .worker(TYPE, context -> handled.add(context.job().id()))
                .build()
                .start();
        var subscription = workers.client().subscribe(finalized::add)) {
      var jobs =
          client.insertMany(
              java.util.List.of(
                  type.submission(Json.object(), InsertOptions.builder().maxAttempts(1).build()),
                  TYPE.submission("valid")));
      var bad = jobs.getFirst().job();
      var good = jobs.getLast().job();
      assertNotNull(finalized.poll(5, TimeUnit.SECONDS), "The first claimed job must settle");
      assertNotNull(finalized.poll(5, TimeUnit.SECONDS), "Every committed claim must settle");
      workers.stop();
      assertEquals(java.util.List.of(good.id()), java.util.List.copyOf(handled));
      assertEquals(Job.State.DISCARDED, client.jobs().get(bad.id()).state());
      assertEquals(Job.State.COMPLETED, client.jobs().get(good.id()).state());
      assertEquals(1, client.jobs().get(bad.id()).errors().size());
      assertEquals(2, attempts.get());
      // Nothing is reported if both claims shared a batch, because its halves are retried at once.
      assertTrue(
          reported.stream()
              .allMatch(error -> error.toString().contains("transient completion failure")));
    }
  }

  @Test
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void completedHandlerIsNotCancelledWhileAcknowledging() throws Exception {
    var acknowledging = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var context = new CompletableFuture<WorkContext<String>>();
    var client =
        client()
            .withPilot(
                new Pilot() {
                  @Override
                  public void afterAttempt(
                      Connection connection,
                      Client.Driver driver,
                      Job<tools.jackson.databind.JsonNode> job)
                      throws InterruptedException {
                    acknowledging.countDown();
                    release.await();
                  }
                });
    var completed = new CompletableFuture<Client.Event>();
    var workers = workers(client).worker(TYPE, context::complete).build().start();
    try (var subscription = workers.client().subscribe(completed::complete)) {
      var job = client.insert(TYPE, "acknowledge").job();
      assertTrue(acknowledging.await(5, TimeUnit.SECONDS));
      // Stop requests cancellation while the handler's successful outcome is awaiting commit.
      assertThrows(RiverException.class, workers::stopAndCancel);
      assertNull(context.get(5, TimeUnit.SECONDS).cancellation());
      release.countDown();
      assertEquals(Client.EventKind.JOB_COMPLETED, completed.get(5, TimeUnit.SECONDS).kind());
      assertEquals(Job.State.COMPLETED, client.jobs().get(job.id()).state());
    } finally {
      release.countDown();
      workers.stopAndCancel();
    }
  }

  @Test
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void jobTimeoutDoesNotDependOnTheDispatcher() throws Exception {
    var blocked = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var client =
        client()
            .withPilot(
                new Pilot() {
                  @Override
                  public void producer(
                      Connection connection, Client.Driver driver, Producer producer)
                      throws InterruptedException {
                    if (!producer.active().isEmpty()) {
                      blocked.countDown();
                      release.await();
                    }
                  }
                });
    var cancelled = new CompletableFuture<WorkContext.Cancellation>();
    var failed = new CompletableFuture<Client.Event>();
    var workers =
        workers(client)
            .jobTimeout(Duration.ofNanos(1))
            .serviceInterval(Duration.ofNanos(1))
            .stuckThreshold(Duration.ofMinutes(1))
            .worker(
                TYPE,
                context -> {
                  context.awaitCancellation();
                  cancelled.complete(context.cancellation());
                  release.await();
                  context.checkCancelled();
                })
            .build()
            .start();
    try (var subscription = workers.client().subscribe(failed::complete)) {
      client.insert(TYPE, "timeout", InsertOptions.builder().maxAttempts(1).build());
      assertTrue(blocked.await(5, TimeUnit.SECONDS));
      assertEquals(WorkContext.Cancellation.TIMEOUT, cancelled.get(5, TimeUnit.SECONDS));
      release.countDown();
      assertEquals(Job.State.DISCARDED, failed.get(5, TimeUnit.SECONDS).job().state());
    } finally {
      release.countDown();
      workers.stopAndCancel();
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "job",
        "poll",
        "service",
        "stop",
        "stuck",
        "rescue",
        "maintenance",
        "reindex",
        "retention"
      })
  void oversizedDurationsFailDuringConfiguration(String option) {
    var builder = new Client(Database.connect("jdbc:postgresql://127.0.0.1:1/unused")).toBuilder();
    var oversized = Duration.ofSeconds(Long.MAX_VALUE);
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          switch (option) {
            case "job" -> builder.jobTimeout(oversized);
            case "poll" -> builder.pollInterval(oversized);
            case "service" -> builder.serviceInterval(oversized);
            case "stop" -> builder.stopTimeout(oversized);
            case "stuck" -> builder.stuckThreshold(oversized);
            case "rescue" -> builder.rescueAfter(oversized);
            case "maintenance" -> builder.maintenanceInterval(oversized);
            case "reindex" -> builder.reindex(java.util.List.of(), oversized);
            case "retention" -> builder.retention(oversized, Duration.ZERO, Duration.ZERO);
            default -> throw new AssertionError(option);
          }
        });
  }

  @ParameterizedTest
  @ValueSource(strings = {"error", "shutdown", "snooze"})
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void firstStepCursorSurvivesIncompleteAttempt(String outcome) throws Exception {
    var client = client();
    var entered = new CountDownLatch(1);
    var finished = new CompletableFuture<Client.Event>();
    try (var workers =
            workers(client)
                .worker(
                    TYPE,
                    context -> {
                      context.stepWithCursor(
                          "loop",
                          cursor -> {
                            context.cursor(7);
                            entered.countDown();
                            if (outcome.equals("snooze")) context.snooze(Duration.ofSeconds(60));
                            if (outcome.equals("shutdown")) {
                              context.awaitCancellation();
                              context.checkCancelled();
                            }
                            throw new Exception("retry");
                          });
                    })
                .build()
                .start();
        var subscription = workers.client().subscribe(finished::complete)) {
      var job = client.insert(TYPE, "cursor", InsertOptions.builder().maxAttempts(1).build()).job();
      assertTrue(entered.await(5, TimeUnit.SECONDS));
      if (outcome.equals("shutdown")) workers.stopAndCancel();
      var event = finished.get(5, TimeUnit.SECONDS);
      assertEquals(job.id(), event.job().id());
      assertFalse(event.job().metadata().has(Protocol.METADATA_RESUMABLE_STEP));
      assertEquals(
          Json.tree(java.util.Map.of("loop", 7)),
          event.job().metadata().path(Protocol.METADATA_RESUMABLE_CURSOR));
    }
  }

  @Test
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void oversizedSnoozeFailsTheAttemptInsteadOfStrandingIt() throws Exception {
    var client = client();
    var failed = new CompletableFuture<Client.Event>();
    try (var workers =
            workers(client)
                .worker(TYPE, context -> context.snooze(Duration.ofSeconds(Long.MAX_VALUE)))
                .build()
                .start();
        var subscription = workers.client().subscribe(failed::complete)) {
      var job = client.insert(TYPE, "snooze", InsertOptions.builder().maxAttempts(1).build()).job();
      var event = failed.get(5, TimeUnit.SECONDS);
      assertEquals(job.id(), event.job().id());
      assertEquals(Job.State.DISCARDED, event.job().state());
      assertTrue(event.job().errors().getFirst().error().contains("Snooze duration"));
    }
  }

  // The subscription is intentionally held open until the worker completes.
  @SuppressWarnings("try")
  @Test
  void resumableCursorUpdatesReplaceStoredCursors() throws Exception {
    var client = client();
    var steps = new LinkedBlockingQueue<String>();
    var completed = new CompletableFuture<Client.Event>();
    try (var workers =
            workers(client)
                .retryPolicy(job -> Duration.ZERO)
                .worker(
                    TYPE,
                    context -> {
                      int attempt = context.job().attempt();
                      context.step("a", () -> steps.add(attempt + ":a"));
                      context.stepWithCursor(
                          "c",
                          cursor -> {
                            steps.add(attempt + ":c");
                            if (attempt > 1) return;
                            context.cursor(1);
                            throw new IllegalStateException("retry c");
                          });
                      context.stepWithCursor(
                          "d",
                          cursor -> {
                            steps.add(attempt + ":d:" + cursor.asInt(0));
                            if (attempt > 2) return;
                            context.cursor(7);
                            throw new IllegalStateException("retry d");
                          });
                    })
                .build()
                .start();
        var subscription =
            workers.client().subscribe(completed::complete, Client.EventKind.JOB_COMPLETED)) {
      client.insert(TYPE, "resumable");
      assertEquals(3, completed.get(10, TimeUnit.SECONDS).job().attempt());
    }
    // The third attempt resumes after "c"; a cursor left over from attempt one must not rerun it.
    assertEquals(
        java.util.List.of("1:a", "1:c", "2:c", "2:d:0", "3:d:7"), java.util.List.copyOf(steps));
  }

  @Test
  void rescueCannotPreemptAConfiguredTimeout() {
    var builder =
        new Client(Database.connect("jdbc:postgresql://127.0.0.1:1/unused"))
            .toBuilder()
                .queue("default", 1)
                .worker(TYPE, context -> {})
                .jobTimeout(Duration.ofHours(2))
                .rescueAfter(Duration.ofHours(1));
    assertEquals(
        "rescueAfter must not be less than jobTimeout",
        assertThrows(IllegalArgumentException.class, () -> builder.build().start()).getMessage());
  }

  @ParameterizedTest
  @ValueSource(ints = {-1, 0, 120})
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void rescueDefaultAccountsForTheJobTimeout(int timeoutMinutes) throws Exception {
    var rescue = new CompletableFuture<Pilot.Rescue>();
    var client =
        client()
            .withPilot(
                new Pilot() {
                  @Override
                  public boolean rescue(Client client, Rescue request) {
                    rescue.complete(request);
                    return true;
                  }
                });
    var builder = workers(client).leadership(true).worker(TYPE, context -> {});
    if (timeoutMinutes != 0) builder.jobTimeout(Duration.ofMinutes(timeoutMinutes));
    try (var workers = builder.build().start()) {
      var request = rescue.get(5, TimeUnit.SECONDS);
      assertEquals(
          Duration.ofMinutes(60 + Math.max(0, timeoutMinutes)),
          Duration.between(request.horizon(), request.now()));
    }
  }

  /** Stopping while a producer reads its queue's controls keeps it from starting another job. */
  @Test
  @Tag("postgres") // On SQLite, reads never wait.
  void doesNotClaimIfStoppedDuringControlPoll() throws Exception {
    var client = client();
    var inserted = new AtomicLong();
    try (var workers =
        workers(client)
            .leadership(false)
            .pollOnly(true)
            .pollInterval(Duration.ofMillis(10))
            .serviceInterval(Duration.ofMinutes(1)) // Keep heartbeats from blocking first.
            .stopTimeout(Duration.ofSeconds(10))
            .worker(TYPE, context -> {})
            .build()
            .start()) {
      client.transaction(
          connection -> {
            try (var statement = connection.createStatement()) {
              statement.execute(
                  "LOCK TABLE "
                      + client.database().prefix()
                      + "river_queue IN ACCESS EXCLUSIVE MODE");
            }
            awaitBlockedControlPoll(client);
            inserted.set(client.insert(TYPE, "waiting").job().id());
            var stopping = Thread.startVirtualThread(workers::stop);
            // It has stopped fetching once it waits for the producer.
            while (stopping.getState() != Thread.State.TIMED_WAITING) {
              assertTrue(stopping.isAlive());
              Thread.sleep(5);
            }
            return null;
          });
    }
    assertEquals(Job.State.AVAILABLE, client.jobs().get(inserted.get()).state());
  }

  private static void awaitBlockedControlPoll(Client client) throws Exception {
    var deadline = Instant.now().plusSeconds(10);
    try (var connection = client.database().connection();
        var statement = connection.createStatement()) {
      while (Instant.now().isBefore(deadline)) {
        try (var rows =
            statement.executeQuery(
                "SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%"
                    + client.database().schema()
                    + "%river_queue%'")) {
          if (rows.next()) return;
        }
        Thread.sleep(5);
      }
    }
    fail("Reading the queue's controls wasn't blocked");
  }

  /** Changes a queue's row without a notification, as if the listener had missed it. */
  private static void setPausedSilently(Client client, boolean paused) {
    client.transaction(
        connection -> {
          try (var statement =
              Sql.prepareNamed(
                  connection,
                  Sql.query(client.database(), paused ? "QueuePause" : "QueueResume"),
                  Sql.param("name", "default"),
                  Sql.param("now", null))) {
            assertEquals(1, statement.executeUpdate());
          }
          return null;
        });
  }

  /** Whether missed controls are found by polling or once the listener recovers. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void findsLostQueueControls(boolean pollOnly) throws Exception {
    var client = client();
    var errors = new LinkedBlockingQueue<Throwable>();
    var events = new LinkedBlockingQueue<Client.EventKind>();
    var listening = new LinkedBlockingQueue<String>();
    var worked = new LinkedBlockingQueue<Job<String>>();
    try (var workers =
            workers(client)
                .leadership(false)
                .pollOnly(pollOnly)
                .pollInterval(Duration.ofMillis(10))
                .stopTimeout(Duration.ofSeconds(5))
                .errorHandler(errors::add)
                .observe(
                    event -> {
                      if (event.equals("listen_ready")) listening.add(event);
                    })
                .worker(TYPE, context -> worked.add(context.job()))
                .build()
                .start();
        var subscription =
            workers
                .client()
                .subscribe(
                    event -> events.add(event.kind()),
                    Client.EventKind.QUEUE_PAUSED,
                    Client.EventKind.QUEUE_RESUMED)) {
      if (!pollOnly) assertNotNull(listening.poll(5, TimeUnit.SECONDS));

      interruptListener(client, pollOnly, errors, () -> setPausedSilently(client, true));
      assertEquals(Client.EventKind.QUEUE_PAUSED, events.poll(10, TimeUnit.SECONDS));
      var inserted = client.insert(TYPE, "lost controls").job();
      assertNull(worked.poll(200, TimeUnit.MILLISECONDS));
      assertEquals(Job.State.AVAILABLE, client.jobs().get(inserted.id()).state());

      interruptListener(client, pollOnly, errors, () -> setPausedSilently(client, false));
      assertEquals(Client.EventKind.QUEUE_RESUMED, events.poll(10, TimeUnit.SECONDS));
      var completed = worked.poll(5, TimeUnit.SECONDS);
      assertNotNull(completed);
      assertEquals(inserted.id(), completed.id());
      assertTrue(events.isEmpty());
      // Only losing the listener is reported.
      if (pollOnly) assertTrue(errors.isEmpty(), errors::toString);
    }
  }

  // Changes something while the listener can't receive notifications, unless there's none.
  private static void interruptListener(
      Client client, boolean pollOnly, LinkedBlockingQueue<Throwable> errors, Runnable change)
      throws Exception {
    boolean postgres = client.database().dialect() == Database.Dialect.POSTGRES;
    if (pollOnly || postgres) change.run();
    if (pollOnly) return;
    if (postgres) CancellationPollTest.disconnectListener(client);
    else {
      errors.clear();
      renameTable(client, "river_notification", "hidden_notification");
      try {
        // The listener fails to read.
        assertNotNull(errors.poll(10, TimeUnit.SECONDS));
        change.run();
      } finally {
        renameTable(client, "hidden_notification", "river_notification");
      }
    }
  }

  private static void renameTable(Client client, String from, String to) {
    client.transaction(
        connection -> {
          try (var statement = connection.createStatement()) {
            return statement.execute("ALTER TABLE " + from + " RENAME TO " + to);
          }
        });
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void aQueuePausedBeforeStartingIsNotFetched(boolean addedLater) throws Exception {
    var client = client();
    client.transaction(
        connection -> {
          try (var statement =
              Sql.prepareNamed(
                  connection,
                  Sql.query(client.database(), "QueueCreateOrSetUpdatedAt"),
                  Sql.param("metadata", "{}"),
                  Sql.param("name", "default"),
                  Sql.param("now", null),
                  Sql.param("paused_at", null),
                  Sql.param("updated_at", null))) {
            statement.execute();
          }
          return null;
        });
    client.queues().pause("default");
    var inserted = client.insert(TYPE, "paused").job();
    var events = new LinkedBlockingQueue<Client.EventKind>();
    var listening = new CountDownLatch(1);
    var worked = new LinkedBlockingQueue<Job<String>>();
    try (var workers =
            client.toBuilder()
                .queue(addedLater ? "other" : "default", 1)
                .leadership(false)
                .pollInterval(Duration.ofHours(1)) // Only resuming fetches again.
                .observe(
                    event -> {
                      if (event.equals("listen_ready")) listening.countDown();
                    })
                .worker(TYPE, context -> worked.add(context.job()))
                .build()
                .start();
        var subscription =
            workers
                .client()
                .subscribe(
                    event -> events.add(event.kind()),
                    Client.EventKind.QUEUE_PAUSED,
                    Client.EventKind.QUEUE_RESUMED)) {
      assertTrue(listening.await(5, TimeUnit.SECONDS));
      if (addedLater) workers.addQueue("default", 1);
      assertNull(worked.poll(200, TimeUnit.MILLISECONDS));

      client.queues().resume("default");
      var completed = worked.poll(5, TimeUnit.SECONDS);
      assertNotNull(completed);
      assertEquals(inserted.id(), completed.id());
      assertEquals(Client.EventKind.QUEUE_RESUMED, events.poll(5, TimeUnit.SECONDS));
      assertTrue(events.isEmpty(), "Starting with a paused queue isn't an event");
    }
  }

  @Test
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void goQueueNotificationsRespectTopicsAndSurviveMalformedPayloads() throws Exception {
    var client = client();
    var ready = new CountDownLatch(1);
    var errors = new LinkedBlockingQueue<Throwable>();
    var events = new LinkedBlockingQueue<Client.Event>();
    var pause = notification("pause");
    var resume = notification("resume");
    String insertTopic = notification("insert").required("topic").asString();
    try (var workers =
            client.toBuilder()
                .queue("priority", 1)
                .leadership(false)
                .errorHandler(errors::add)
                .observe(
                    event -> {
                      if (event.equals("listen_ready")) ready.countDown();
                    })
                .worker(TYPE, context -> {})
                .build()
                .start();
        var subscription =
            workers
                .client()
                .subscribe(
                    events::add, Client.EventKind.QUEUE_PAUSED, Client.EventKind.QUEUE_RESUMED)) {
      assertTrue(ready.await(5, TimeUnit.SECONDS));
      client.transaction(
          connection -> {
            client.driver().notify(connection, insertTopic, Json.encode(pause.required("payload")));
            // The later malformed notification acts as a barrier: the preceding one was dispatched.
            client.driver().notify(connection, pause.required("topic").asString(), "{");
            return null;
          });
      assertNotNull(errors.poll(5, TimeUnit.SECONDS));
      assertTrue(events.isEmpty(), "A control payload on the insert topic must not pause a queue");

      for (var fixture : java.util.List.of(pause, resume)) {
        client.transaction(
            connection -> {
              client
                  .driver()
                  .notify(
                      connection,
                      fixture.required("topic").asString(),
                      Json.encode(fixture.required("payload")));
              return null;
            });
        var event = events.poll(5, TimeUnit.SECONDS);
        assertNotNull(event, "Malformed JSON must not stop later notification delivery");
        assertEquals(
            fixture == pause ? Client.EventKind.QUEUE_PAUSED : Client.EventKind.QUEUE_RESUMED,
            event.kind());
        assertEquals("priority", event.queue().name());
      }
      assertTrue(events.isEmpty());
      assertTrue(errors.isEmpty());
    }
  }

  @Test
  void goResignationWakesLeadershipBeforeNextPoll() throws Exception {
    var client = client();
    var ready = new CountDownLatch(1);
    var checked = new CountDownLatch(1);
    var elected = new CountDownLatch(1);
    var errors = new LinkedBlockingQueue<Throwable>();
    var fixture = notification("resigned");
    var leaderId = fixture.required("payload").required("leader_id").asString();
    Instant previousTerm =
        client.transaction(
            connection -> {
              try (var statement =
                      Sql.prepareNamed(
                          connection,
                          Sql.query(client.database(), "LeaderAttemptElect"),
                          Sql.param("leader_id", leaderId),
                          Sql.param("now", null),
                          Sql.param("ttl", client.database().interval(Duration.ofHours(1))));
                  var rows = statement.executeQuery()) {
                assertTrue(rows.next());
                return Database.instant(rows.getString("elected_at"));
              }
            });
    var observer =
        client.withHooks(
            new HookPeriodicJobsStart() {
              @Override
              public void start() {
                elected.countDown();
              }
            });
    try (var workers =
        observer.toBuilder()
            .id("observer")
            .queue("priority", 1)
            .serviceInterval(Duration.ofHours(1))
            .stopTimeout(Duration.ofSeconds(5))
            .errorHandler(errors::add)
            .observe(
                event -> {
                  if (event.equals("listen_ready")) ready.countDown();
                  if (event.equals("leadership_check")) checked.countDown();
                })
            .worker(TYPE, context -> {})
            .build()
            .start()) {
      assertTrue(ready.await(5, TimeUnit.SECONDS));
      assertTrue(checked.await(5, TimeUnit.SECONDS));
      assertFalse(workers.isLeader());
      client.transaction(
          connection -> {
            try (var statement =
                Sql.prepareNamed(
                    connection,
                    Sql.query(client.database(), "LeaderResign"),
                    Sql.param("elected_at", client.database().timestamp(previousTerm)),
                    Sql.param("leader_id", leaderId),
                    Sql.param("leadership_topic", Protocol.TOPIC_LEADERSHIP),
                    Sql.param("notify", false),
                    Sql.param("schema", client.database().schemaParam()))) {
              assertEquals(1, statement.executeUpdate());
            }
            client
                .driver()
                .notify(
                    connection,
                    fixture.required("topic").asString(),
                    Json.encode(fixture.required("payload")));
            return null;
          });
      assertTrue(
          elected.await(5, TimeUnit.SECONDS),
          "Peer resignation must wake election without waiting for its poll interval");
      assertTrue(workers.isLeader());
      assertTrue(errors.isEmpty(), () -> errors.toString());
    }
  }

  private static tools.jackson.databind.JsonNode notification(String name) throws Exception {
    for (var fixture : Conformance.fixture("protocol_values.json").required("notifications"))
      if (fixture.required("name").asString().equals(name)) return fixture;
    throw new AssertionError("Missing Go notification fixture: " + name);
  }

  @ParameterizedTest
  @ValueSource(strings = {"observer", "subscriber", "errorHandler"})
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void callbackFailuresDoNotLoseWorkerSlots(String callback) throws Exception {
    var client = client();
    var completed = new LinkedBlockingQueue<Client.Event>();
    var reported = new LinkedBlockingQueue<Throwable>();
    var handled = new AtomicInteger();
    var observedEnds = new AtomicInteger();
    try (var workers =
            workers(client)
                .errorHandler(
                    error -> {
                      reported.add(error);
                      if (callback.equals("errorHandler"))
                        throw new IllegalStateException("error handler");
                    })
                .observe(
                    event -> {
                      if (callback.equals("observer") && event.equals("work_end"))
                        throw new AssertionError("observer");
                    })
                .observe(
                    event -> {
                      if (event.equals("work_end")) observedEnds.incrementAndGet();
                    })
                .worker(TYPE, context -> handled.incrementAndGet())
                .build()
                .start();
        var broken =
            workers
                .client()
                .subscribe(
                    event -> {
                      if (callback.equals("subscriber")) throw new AssertionError("subscriber");
                      if (callback.equals("errorHandler"))
                        throw new IllegalArgumentException("subscriber");
                    });
        var subscription =
            workers.client().subscribe(completed::add, Client.EventKind.JOB_COMPLETED)) {
      for (int i = 0; i < 2; i++) {
        var inserted = client.insert(TYPE, "job " + i);
        var event = completed.poll(5, TimeUnit.SECONDS);
        assertNotNull(event, "Callback failure must not strand the attempt or its worker slot");
        assertEquals(inserted.job().id(), event.job().id());
        assertEquals(Job.State.COMPLETED, client.jobs().get(event.job().id()).state());
      }
    }
    assertEquals(2, handled.get());
    assertEquals(2, observedEnds.get());
    assertEquals(2, reported.size());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "throw",
        "null",
        "negative",
        "overflow",
        "nanosecond_overflow",
        "timestamp_overflow"
      })
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void invalidRetryPoliciesFallBack(String policy) throws Exception {
    var client = client();
    var failed = new LinkedBlockingQueue<Client.Event>();
    var reported = new LinkedBlockingQueue<Throwable>();
    try (var workers =
            workers(client)
                .errorHandler(reported::add)
                .maintenanceInterval(Duration.ofMillis(1))
                .serviceInterval(Duration.ofMillis(1))
                .retryPolicy(
                    job ->
                        switch (policy) {
                          case "throw" -> throw new IllegalStateException("retry policy");
                          case "null" -> null;
                          case "negative" -> Duration.ofSeconds(-1);
                          case "nanosecond_overflow" ->
                              Duration.ofNanos(Long.MAX_VALUE).plusNanos(1);
                          case "timestamp_overflow" -> Duration.ofDays(365_000_000);
                          default -> Duration.ofSeconds(Long.MAX_VALUE);
                        })
                .worker(
                    TYPE,
                    context -> {
                      throw new IllegalStateException("worker failed");
                    })
                .build()
                .start();
        var subscription = workers.client().subscribe(failed::add, Client.EventKind.JOB_FAILED)) {
      client.insert(TYPE, "retry");
      var event = failed.poll(5, TimeUnit.SECONDS);
      assertNotNull(event, "A broken retry policy must not strand the attempt");
      assertEquals(Job.State.RETRYABLE, event.job().state());
      assertTrue(event.job().scheduledAt().isAfter(event.job().attemptedAt()));
      assertEquals("worker failed", event.job().errors().getFirst().error());
      assertEquals(1, reported.size());
    }
  }

  @ParameterizedTest
  @CsvSource({"false,1,5000", "true,1,5000", "false,3600,1", "true,3600,1"})
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void shortDelaysSkipTheScheduler(boolean snooze, long serviceSeconds, long maintenanceMillis)
      throws Exception {
    var client = client();
    var attempts = new AtomicInteger();
    var deferred = new CompletableFuture<Client.Event>();
    var completed = new CompletableFuture<Client.Event>();
    var reported = new LinkedBlockingQueue<Throwable>();
    var delay = Duration.ofSeconds(1);
    var runningClient =
        workers(client)
            .pollInterval(Duration.ofMillis(100))
            .maintenanceInterval(Duration.ofMillis(maintenanceMillis))
            .serviceInterval(Duration.ofSeconds(serviceSeconds))
            .retryPolicy(job -> delay)
            .errorHandler(reported::add)
            .worker(
                TYPE,
                context -> {
                  if (attempts.incrementAndGet() == 1) {
                    if (snooze) context.snooze(delay);
                    throw new IllegalStateException("retry");
                  }
                })
            .build();
    try (var subscription =
            runningClient.subscribe(
                event -> {
                  if (event.kind() == Client.EventKind.JOB_COMPLETED) completed.complete(event);
                  else deferred.complete(event);
                });
        var run = runningClient.start()) {
      var inserted = runningClient.insert(TYPE, "short delay").job();
      var pending = deferred.get(5, TimeUnit.SECONDS);
      assertEquals(
          snooze ? Client.EventKind.JOB_SNOOZED : Client.EventKind.JOB_FAILED, pending.kind());
      assertEquals(Job.State.AVAILABLE, pending.job().state());
      var done = completed.get(10, TimeUnit.SECONDS).job();
      assertEquals(inserted.id(), done.id());
      assertFalse(done.attemptedAt().isBefore(pending.job().scheduledAt()));
      assertEquals(snooze ? 1 : 2, done.attempt());
      assertEquals(2, attempts.get());
    }
    assertTrue(reported.isEmpty(), () -> "Unexpected worker errors: " + reported);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void shutdownRespectsTheHandlersOutcome(boolean interrupted) throws Exception {
    var client = client();
    var entered = new CompletableFuture<WorkContext<String>>();
    var outcome = new CompletableFuture<Client.Event>();
    var reported = new LinkedBlockingQueue<Throwable>();
    var workers =
        workers(client)
            .stopTimeout(Duration.ofSeconds(5))
            .errorHandler(reported::add)
            .worker(
                TYPE,
                context -> {
                  entered.complete(context);
                  context.awaitCancellation();
                  if (interrupted) context.checkCancelled();
                })
            .build()
            .start();
    try (var subscription = workers.client().subscribe(outcome::complete)) {
      var inserted =
          client.insert(TYPE, "stop", InsertOptions.builder().maxAttempts(1).build()).job();
      var context = entered.get(5, TimeUnit.SECONDS);
      workers.stopAndCancel();
      assertEquals(WorkContext.Cancellation.SHUTDOWN, context.cancellation());
      var event = outcome.get(5, TimeUnit.SECONDS);
      assertEquals(
          interrupted ? Client.EventKind.JOB_INTERRUPTED : Client.EventKind.JOB_COMPLETED,
          event.kind());
      var job = client.jobs().get(inserted.id());
      assertEquals(interrupted ? Job.State.AVAILABLE : Job.State.COMPLETED, job.state());
      assertEquals(interrupted ? 0 : 1, job.attempt());
      assertTrue(job.errors().isEmpty());
      if (interrupted) assertNull(job.finalizedAt());
      else assertNotNull(job.finalizedAt());
    } finally {
      workers.stopAndCancel();
    }
    assertTrue(reported.isEmpty(), () -> "Unexpected worker errors: " + reported);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void stoppingDuringAClaimPreservesCancellation(boolean cancel) throws Exception {
    var claimed = new CountDownLatch(1);
    var commit = new CountDownLatch(1);
    var client =
        client()
            .withPilot(
                new Pilot() {
                  @Override
                  public java.util.List<Client.Decoded> claim(
                      Connection connection,
                      Client.Driver driver,
                      Claim claim,
                      Client.Transaction<java.util.List<Client.Decoded>> next)
                      throws Exception {
                    var rows = next.run(connection);
                    if (!rows.isEmpty()) {
                      claimed.countDown();
                      commit.await();
                    }
                    return rows;
                  }
                });
    var entered = new CompletableFuture<WorkContext<String>>();
    var outcome = new CompletableFuture<Client.Event>();
    var reported = new LinkedBlockingQueue<Throwable>();
    var workers =
        workers(client)
            .errorHandler(reported::add)
            .worker(
                TYPE,
                context -> {
                  entered.complete(context);
                  context.checkCancelled();
                })
            .build()
            .start();
    try (var subscription = workers.client().subscribe(outcome::complete)) {
      var inserted = client.insert(TYPE, "late claim").job();
      assertTrue(claimed.await(5, TimeUnit.SECONDS));
      // Let the active-map scan finish while the claim is still uncommitted and unregistered.
      var error =
          assertThrows(
              RiverException.class,
              () -> {
                if (cancel) workers.stopAndCancel();
                else workers.stop();
              });
      assertTrue(error.getMessage().contains("Dispatcher did not stop"));
      commit.countDown();
      var context = entered.get(5, TimeUnit.SECONDS);
      assertEquals(cancel ? WorkContext.Cancellation.SHUTDOWN : null, context.cancellation());
      var event = outcome.get(5, TimeUnit.SECONDS);
      assertEquals(
          cancel ? Client.EventKind.JOB_INTERRUPTED : Client.EventKind.JOB_COMPLETED, event.kind());
      workers.stop();
      var job = client.jobs().get(inserted.id());
      assertEquals(cancel ? Job.State.AVAILABLE : Job.State.COMPLETED, job.state());
      assertEquals(cancel ? 0 : 1, job.attempt());
      assertTrue(job.errors().isEmpty());
    } finally {
      commit.countDown();
      workers.stopAndCancel();
    }
    assertTrue(reported.isEmpty(), () -> "Unexpected worker errors: " + reported);
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2})
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void supersededAttemptsPublishNoEvents(int laterAttempt) throws Exception {
    var client = client();
    var database = client.database();
    var changed = new CompletableFuture<Void>();
    var events = new LinkedBlockingQueue<Client.Event>();
    var reported = new LinkedBlockingQueue<Throwable>();
    try (var workers =
            workers(client)
                .stopTimeout(Duration.ofSeconds(5))
                .errorHandler(reported::add)
                .worker(
                    TYPE,
                    context -> {
                      context.output("earlier");
                      context.transaction(
                          connection -> {
                            // A later attempt finished before this one returned. It can have the
                            // same number, because snoozes and interruptions give theirs back.
                            try (var statement =
                                Sql.prepare(
                                    connection,
                                    "UPDATE "
                                        + database.prefix()
                                        + "river_job SET state='completed', finalized_at=?,"
                                        + " attempted_at=?, attempt=? WHERE id=?",
                                    database.timestamp(Instant.now()),
                                    database.timestamp(context.job().attemptedAt().plusSeconds(1)),
                                    laterAttempt,
                                    context.job().id())) {
                              assertEquals(1, statement.executeUpdate());
                            }
                            return null;
                          });
                      changed.complete(null);
                    })
                .build()
                .start();
        var subscription = workers.client().subscribe(events::add)) {
      var job = client.insert(TYPE, "superseded").job();
      changed.get(5, TimeUnit.SECONDS);
      workers.stop();
      assertTrue(events.isEmpty(), () -> "Unexpected events: " + events);
      var row = client.jobs().get(job.id());
      assertEquals(Job.State.COMPLETED, row.state());
      assertEquals(laterAttempt, row.attempt());
      assertFalse(row.metadata().has("output"));
    }
    assertTrue(reported.isEmpty(), () -> "Unexpected worker errors: " + reported);
  }

  /**
   * A result can arrive while the job is being claimed again. It waits for the claim, and must then
   * see that the job has moved on, and not the row as it was before the wait.
   *
   * <p>After the claim, it doesn't matter that the result, or the step of a checkpoint that failed,
   * has a NUL character, which Postgres can't store.
   */
  @ParameterizedTest
  @ValueSource(strings = {"during claim", "unstorable result", "unstorable step"})
  @Tag("postgres")
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void supersededResultsAreDropped(String name) throws Exception {
    var client = client();
    var database = client.database();
    assumeTrue(database.dialect() == Database.Dialect.POSTGRES);
    var events = new LinkedBlockingQueue<Client.Event>();
    var duringClaim = name.equals("during claim");
    var text = name.equals("unstorable result") ? "\0" : "earlier";
    var step = name.equals("unstorable step") ? "\0" : "step";
    var release = new CountDownLatch(1);
    var reported = new LinkedBlockingQueue<Throwable>();
    var started = new CompletableFuture<Void>();
    try (var workers =
            workers(client)
                .stopTimeout(Duration.ofSeconds(5))
                .errorHandler(reported::add)
                .worker(
                    TYPE,
                    context -> {
                      context.output(text);
                      context.step(
                          step,
                          () -> {
                            if (name.equals("unstorable step"))
                              assertThrows(
                                  Exception.class, () -> context.transaction(context::checkpoint));
                            started.complete(null);
                            assertTrue(release.await(10, TimeUnit.SECONDS));
                            throw new IllegalStateException(text);
                          });
                    })
                .build()
                .start();
        var subscription = workers.client().subscribe(events::add);
        var connection = database.connection()) {
      var id = client.insert(TYPE, "superseded").job().id();
      started.get(5, TimeUnit.SECONDS);
      connection.setAutoCommit(false);
      int pid;
      try (var statement =
              Sql.prepare(
                  connection,
                  "UPDATE "
                      + database.prefix()
                      + "river_job SET attempt=attempt+1, attempted_at=now() WHERE id=?"
                      + " RETURNING pg_backend_pid()",
                  id);
          var rows = statement.executeQuery()) {
        assertTrue(rows.next());
        pid = rows.getInt(1);
      }
      if (duringClaim) {
        release.countDown();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!blocksAnother(database, pid)) {
          assertTrue(System.nanoTime() < deadline, "The result never waited for the claim");
          Thread.sleep(10);
        }
      }
      connection.commit();
      release.countDown();
      var claimed = client.jobs().get(id);
      workers.stop();
      assertTrue(events.isEmpty(), () -> "Unexpected events: " + events);
      assertEquals(2, claimed.attempt());
      assertEquals(Job.State.RUNNING, claimed.state());
      assertEquals(claimed, client.jobs().get(id));
    }
    assertTrue(reported.isEmpty(), () -> "Unexpected worker errors: " + reported);
  }

  /** Whether another connection is waiting for a lock held by this one. */
  static boolean blocksAnother(Database database, int pid) throws SQLException {
    try (var connection = database.connection();
        var statement =
            Sql.prepare(
                connection,
                "SELECT 1 FROM pg_stat_activity WHERE ?::int = ANY(pg_blocking_pids(pid))",
                pid);
        var rows = statement.executeQuery()) {
      return rows.next();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void terminalFailuresDoNotConsultRetryPolicy(boolean cancel) throws Exception {
    var client = client();
    var failed = new LinkedBlockingQueue<Client.Event>();
    var policyCalls = new AtomicInteger();
    try (var workers =
            workers(client)
                .cancelOnError(cancel)
                .retryPolicy(
                    job -> {
                      policyCalls.incrementAndGet();
                      return Duration.ofDays(1);
                    })
                .worker(
                    TYPE,
                    context -> {
                      throw new IllegalStateException("worker failed");
                    })
                .build()
                .start();
        var subscription = workers.client().subscribe(failed::add)) {
      client.insert(TYPE, "terminal", InsertOptions.builder().maxAttempts(1).build());
      var event = failed.poll(5, TimeUnit.SECONDS);
      assertNotNull(event);
      assertEquals(cancel ? Job.State.CANCELLED : Job.State.DISCARDED, event.job().state());
      assertEquals(0, policyCalls.get());
    }
  }
}
