package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;

class ClaimCompletionTest {
  private static final int JOBS = 20;
  private static final JobType<String> TYPE = JobType.of("claim_completion", String.class);
  @TempDir Path directory;
  @RegisterExtension final TestDatabase databases = new TestDatabase();
  private final LinkedBlockingQueue<Throwable> errors = new LinkedBlockingQueue<>();

  /** A time to claim just inserted jobs at, whichever clock is ahead. */
  private static Object later(Client client) {
    return client.database().timestamp(Instant.now().plusSeconds(60));
  }

  private static void execute(Client client, String sql, Object... params) {
    client.transaction(
        connection -> {
          try (var statement =
              Sql.prepare(
                  connection, sql.replace("{schema}", client.database().prefix()), params)) {
            return statement.executeUpdate();
          }
        });
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void completionsAreBatchedWithoutBlockingEachOther(boolean locked) throws Exception {
    var queries = new LinkedBlockingQueue<String>();
    var firstCompleting = new CompletableFuture<Void>();
    var started = new CountDownLatch(JOBS);
    var finished = new CountDownLatch(JOBS - 1);
    var completed = new CountDownLatch(JOBS);
    var database =
        TestDatabase.observeQueries(
            databases.open(directory.resolve("river.db")),
            sql -> {
              if (sql.contains("SET") && sql.contains("scheduled_at_do_update")) queries.add(sql);
            });
    var client =
        new Client(database)
            .withPilot(
                new Pilot() {
                  @Override
                  public void afterAttempt(
                      Connection connection, Client.Driver driver, Job<JsonNode> job)
                      throws Exception {
                    // Hold the first completion until the rest are waiting to form one batch.
                    if (job.args().asString().equals("first")) {
                      firstCompleting.complete(null);
                      assertTrue(finished.await(5, TimeUnit.SECONDS));
                      Thread.sleep(200);
                    }
                    if (job.args().asString().equals("locked") && completed.getCount() > 0)
                      throw new SQLException("statement timeout", "57014");
                  }
                });
    try (var workers =
            client.toBuilder()
                .queue("default", JOBS + 2)
                .leadership(false)
                .pollOnly(true)
                .pollInterval(Duration.ofMillis(20))
                .stopTimeout(Duration.ofSeconds(10))
                .errorHandler(errors::add)
                .worker(
                    TYPE,
                    context -> {
                      started.countDown();
                      if (context.args().equals("first"))
                        assertTrue(started.await(5, TimeUnit.SECONDS));
                      else {
                        firstCompleting.get(5, TimeUnit.SECONDS);
                        finished.countDown();
                      }
                    })
                .build()
                .start();
        var subscription =
            workers
                .client()
                .subscribe(event -> completed.countDown(), Client.EventKind.JOB_COMPLETED)) {
      var submissions = new ArrayList<Client.Submission<?>>();
      submissions.add(TYPE.submission("first"));
      for (int i = 1; i < JOBS; i++) submissions.add(TYPE.submission("job " + i));
      if (locked) submissions.set(7, TYPE.submission("locked"));
      client.insertMany(submissions);
      if (locked) {
        // Everything else completes while this outcome keeps failing.
        var others = JOBS - 1;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while ((completed.getCount() > JOBS - others || errors.isEmpty())
            && System.nanoTime() < deadline) Thread.sleep(10);
        assertEquals(JOBS - others, completed.getCount());
        completed.countDown();
      }
      assertTrue(completed.await(5, TimeUnit.SECONDS));
      if (!locked && database.dialect() == Database.Dialect.POSTGRES)
        assertTrue(
            !queries.isEmpty() && queries.size() < JOBS / 2,
            () -> queries.size() + " completion statements");
    }
    assertTrue(errors.size() < 10, () -> "Only the failing outcome is reported: " + errors);
    assertEquals(
        locked,
        errors.stream().anyMatch(error -> error.toString().contains("statement timeout")),
        errors::toString);
    var states =
        client.jobs().list(JobQuery.builder().build()).jobs().stream().map(Job::state).distinct();
    assertEquals(List.of(Job.State.COMPLETED), states.toList());
  }

  /** A pilot that calls back before each stored outcome commits. */
  private static Pilot afterAttempt(Consumer<Job<JsonNode>> callback) {
    return new Pilot() {
      @Override
      public void afterAttempt(Connection connection, Client.Driver driver, Job<JsonNode> job) {
        callback.accept(job);
      }
    };
  }

  @Test
  void stoppingGivesUpOnAnOutcomeThatKeepsTimingOut() throws Exception {
    var client =
        new Client(databases.open(directory.resolve("river.db")))
            .withPilot(
                new Pilot() {
                  @Override
                  public void afterAttempt(
                      Connection connection, Client.Driver driver, Job<JsonNode> job)
                      throws Exception {
                    throw new SQLException("lock timeout", "55P03");
                  }
                });
    var workers =
        client.toBuilder()
            .queue("default", 1)
            .leadership(false)
            .pollOnly(true)
            .stopTimeout(Duration.ofSeconds(10))
            .errorHandler(errors::add)
            .worker(TYPE, context -> {})
            .build()
            .start();
    Job<JsonNode> job;
    try {
      job = client.insert(TYPE, "locked").job();
      // It's tried more often than a rejected outcome while the client runs.
      for (int i = 0; i < 5; i++) {
        var error = errors.poll(5, TimeUnit.SECONDS);
        assertNotNull(error);
        assertFalse(String.valueOf(error.getMessage()).contains("until it's rescued"));
      }
    } finally {
      workers.stop();
    }
    assertTrue(
        errors.stream()
            .anyMatch(
                error ->
                    String.valueOf(error.getMessage())
                        .equals(
                            "Timed out storing the outcome of job "
                                + job.id()
                                + ", which stays running until it's rescued")),
        errors::toString);
    assertEquals(Job.State.RUNNING, client.jobs().get(job.id()).state());
  }

  @Test
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void storingAnOutcomeAgainDoesNotChangeIt() throws Exception {
    var stored = new AtomicInteger();
    var retries = new AtomicInteger();
    var client =
        new Client(databases.open(directory.resolve("river.db")))
            .withPilot(
                afterAttempt(
                    job -> {
                      if (stored.incrementAndGet() == 1)
                        throw new IllegalStateException("completion failed once");
                    }));
    var failed = new CompletableFuture<Client.Event>();
    try (var workers =
            client.toBuilder()
                .queue("default", 1)
                .leadership(false)
                .pollOnly(true)
                .errorHandler(errors::add)
                .retryPolicy(job -> Duration.ofDays(retries.incrementAndGet()))
                .worker(
                    TYPE,
                    context -> {
                      throw new IllegalStateException("retry");
                    })
                .build()
                .start();
        var subscription = workers.client().subscribe(failed::complete)) {
      client.insert(TYPE, "retried");
      failed.get(5, TimeUnit.SECONDS);
    }
    assertEquals(2, stored.get());
    assertEquals(1, retries.get());
  }

  @ParameterizedTest
  @CsvSource({"false,false", "true,false", "true,true"})
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void onlyTheAttemptThatCompletesAJobPublishesAnEvent(
      boolean staleFirst, boolean completedElsewhere) throws Exception {
    var held = new CompletableFuture<Void>();
    var release = new CompletableFuture<Void>();
    var working = List.of(new CompletableFuture<Void>(), new CompletableFuture<Void>());
    var finish = List.of(new CompletableFuture<Void>(), new CompletableFuture<Void>());
    var ended = new LinkedBlockingQueue<String>();
    var client =
        new Client(databases.open(directory.resolve("river.db")))
            .withPilot(
                afterAttempt(
                    job -> {
                      // Hold this completion so that both attempts wait for the same batch.
                      if (job.args().asString().equals("held")) {
                        held.complete(null);
                        release.join();
                      }
                    }));
    var events = new LinkedBlockingQueue<Client.Event>();
    try (var workers =
            client.toBuilder()
                .queue("default", 3)
                .leadership(false)
                .pollOnly(true)
                .pollInterval(Duration.ofMillis(20))
                .errorHandler(errors::add)
                .observe(
                    event -> {
                      if (event.equals("work_end")) ended.add(event);
                    })
                .worker(
                    TYPE,
                    context -> {
                      if (context.args().equals("held")) return;
                      working.get(context.job().attempt() - 1).complete(null);
                      finish.get(context.job().attempt() - 1).join();
                    })
                .build()
                .start();
        var subscription = workers.client().subscribe(events::add)) {
      try {
        var job = client.insert(TYPE, "overlapping").job();
        working.get(0).get(5, TimeUnit.SECONDS);
        execute(client, "UPDATE {schema}river_job SET state='available' WHERE id=?", job.id());
        working.get(1).get(5, TimeUnit.SECONDS);
        if (completedElsewhere)
          execute(
              client,
              "UPDATE {schema}river_job SET state='completed', attempt=3, finalized_at=?"
                  + " WHERE id=?",
              client.database().timestamp(Instant.now()),
              job.id());
        client.insert(TYPE, "held");
        held.get(5, TimeUnit.SECONDS);
        ended.clear();
        for (int attempt : staleFirst ? List.of(0, 1) : List.of(1, 0)) {
          finish.get(attempt).complete(null);
          assertNotNull(ended.poll(5, TimeUnit.SECONDS));
          Thread.sleep(100); // Let it queue its outcome.
        }
      } finally {
        for (var future : finish) future.complete(null);
        release.complete(null);
      }
      // One is for the held job. Neither attempt completed the other job if it was done elsewhere.
      for (int i = 0; i < (completedElsewhere ? 1 : 2); i++)
        assertNotNull(events.poll(5, TimeUnit.SECONDS));
      assertNull(events.poll(300, TimeUnit.MILLISECONDS), "At most one attempt completed the job");
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @ParameterizedTest
  @Tag("postgres")
  @ValueSource(longs = {-2, 2})
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void shortRetriesWakeTheirQueueByTheDatabasesClock(long offset) throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    var client = new Client(TestDatabase.shiftClock(database, Duration.ofSeconds(offset)));
    client.insert(TYPE, "job");
    // Due already, whichever clock is ahead.
    execute(
        client,
        "UPDATE {schema}river_job SET scheduled_at = ?",
        client.database().timestamp(Instant.now().minusSeconds(60)));
    var attempts = new LinkedBlockingQueue<Job<String>>();
    try (var workers =
        client.toBuilder()
            .queue("default", 1)
            .leadership(false)
            .pollInterval(Duration.ofMinutes(1))
            .retryPolicy(job -> Duration.ofSeconds(3))
            .errorHandler(errors::add)
            .worker(
                TYPE,
                context -> {
                  attempts.add(context.job());
                  if (context.job().attempt() == 1) throw new IllegalStateException("retry");
                })
            .build()
            .start()) {
      assertNotNull(attempts.poll(5, TimeUnit.SECONDS));
      var retried = attempts.poll(15, TimeUnit.SECONDS);
      assertNotNull(retried, "The retry waited for the next poll");
      assertFalse(retried.attemptedAt().isBefore(retried.scheduledAt()));
      var late = Duration.between(retried.scheduledAt(), retried.attemptedAt());
      assertTrue(late.compareTo(Duration.ofSeconds(1)) < 0, late::toString);
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @ParameterizedTest
  @Tag("postgres")
  @ValueSource(longs = {-3600, 3600})
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void claimsAndTimeoutsIgnoreTheClientsClock(long offset) throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    var client = new Client(TestDatabase.shiftClock(database, Duration.ofSeconds(offset)));
    var databaseNow = Instant.now().plusSeconds(offset);
    var due = client.insert(TYPE, "due").job();
    var future = client.insert(TYPE, "future").job();
    execute(
        client,
        "UPDATE {schema}river_job SET scheduled_at = ? WHERE id = ?",
        client.database().timestamp(databaseNow.minusSeconds(60)),
        due.id());
    execute(
        client,
        "UPDATE {schema}river_job SET scheduled_at = ? WHERE id = ?",
        client.database().timestamp(databaseNow.plusSeconds(60)),
        future.id());
    var worked = new LinkedBlockingQueue<Job<String>>();
    var cancelled = new LinkedBlockingQueue<Boolean>();
    try (var workers =
        client.toBuilder()
            .queue("default", 2)
            .jobTimeout(Duration.ofMinutes(10))
            .leadership(false)
            .pollOnly(true)
            .pollInterval(Duration.ofMillis(20))
            .stopTimeout(Duration.ofSeconds(10))
            .errorHandler(errors::add)
            .worker(
                TYPE,
                context -> {
                  worked.add(context.job());
                  cancelled.add(context.awaitCancellation(Duration.ofMillis(300)));
                })
            .build()
            .start()) {
      var job = worked.poll(5, TimeUnit.SECONDS);
      assertNotNull(job);
      assertEquals(due.id(), job.id());
      assertTrue(
          Duration.between(databaseNow, job.attemptedAt()).abs().compareTo(Duration.ofSeconds(60))
              < 0);
      assertEquals(false, cancelled.poll(5, TimeUnit.SECONDS));
      assertNull(worked.poll());
    }
    assertEquals(Job.State.COMPLETED, client.jobs().get(due.id()).state());
    assertEquals(Job.State.AVAILABLE, client.jobs().get(future.id()).state());
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @Test
  @Tag("postgres")
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void anErrorIsNotLaterThanItsJobsFinalization() throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    var client = new Client(TestDatabase.shiftClock(database, Duration.ofHours(1)));
    var failed = new CompletableFuture<Client.Event>();
    try (var workers =
            client.toBuilder()
                .queue("default", 1)
                .leadership(false)
                .pollOnly(true)
                .worker(
                    TYPE,
                    context -> {
                      throw new IllegalStateException("failed");
                    })
                .build()
                .start();
        var subscription = workers.client().subscribe(failed::complete)) {
      client.insert(TYPE, "failing", InsertOptions.builder().maxAttempts(1).build());
      var job = failed.get(5, TimeUnit.SECONDS).job();
      assertEquals(Job.State.DISCARDED, job.state());
      assertFalse(job.errors().getFirst().at().isAfter(job.finalizedAt()));
    }
  }

  @Test
  void claimingLimitsTheAttemptHistory() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var job = client.insert(TYPE, "history").job();
    boolean postgres = client.database().dialect() == Database.Dialect.POSTGRES;
    execute(
        client,
        "WITH RECURSIVE numbers(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM numbers WHERE n < 150)"
            + " UPDATE {schema}river_job SET attempted_by = (SELECT "
            + (postgres
                ? "array_agg('client ' || n ORDER BY n)"
                : "jsonb_group_array('client ' || n ORDER BY n)")
            + " FROM numbers) WHERE id = ?",
        job.id());
    var attemptedBy =
        client.transaction(
            connection -> {
              try (var statement =
                      TestDatabase.claim(
                          connection, client.database(), later(client), "latest", "default", 1);
                  var rows = statement.executeQuery()) {
                assertTrue(rows.next());
                return client.read(rows).attemptedBy();
              }
            });
    assertEquals(100, attemptedBy.size());
    assertEquals("client 52", attemptedBy.getFirst());
    assertEquals(List.of("client 150", "latest"), attemptedBy.subList(98, 100));
  }

  @Test
  @Tag("postgres")
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void nullArrayElementsDoNotBlockTheQueue() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    Assumptions.assumeTrue(client.database().dialect() == Database.Dialect.POSTGRES);
    var damaged = client.insert(TYPE, "damaged").job();
    var intact = client.insert(TYPE, "intact").job();
    execute(
        client,
        "UPDATE {schema}river_job SET errors = ARRAY[NULL]::jsonb[],"
            + " attempted_by = ARRAY[NULL]::text[] WHERE id = ?",
        damaged.id());
    try (var workers =
        client.toBuilder()
            .queue("default", 2)
            .leadership(false)
            .pollOnly(true)
            .errorHandler(errors::add)
            .worker(TYPE, context -> {})
            .build()
            .start()) {
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      for (var job : List.of(damaged, intact))
        while (client.jobs().get(job.id()).state() != Job.State.COMPLETED) {
          assertTrue(System.nanoTime() < deadline, errors::toString);
          Thread.sleep(10);
        }
    }
  }

  @Test
  @Tag("postgres")
  void undecodableArraysDoNotAbortAClaim() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    Assumptions.assumeTrue(client.database().dialect() == Database.Dialect.POSTGRES);
    var damaged = client.insert(TYPE, "damaged").job();
    client.insert(TYPE, "intact");
    execute(
        client,
        "UPDATE {schema}river_job SET errors = ARRAY[ARRAY['{}'::jsonb]] WHERE id = ?",
        damaged.id());
    var claimed =
        client.transaction(
            connection -> {
              var result = new ArrayList<Client.Decoded>();
              try (var statement =
                      TestDatabase.claim(
                          connection, client.database(), later(client), "id", "default", 2);
                  var rows = statement.executeQuery()) {
                while (rows.next()) result.add(client.readPartial(rows));
              }
              return result;
            });
    assertEquals(2, claimed.size());
    for (var job : claimed) assertEquals(job.job().id() == damaged.id(), job.failure() != null);
  }

  @Test
  void updatesAreAppendedToMetadataThatIsNotAnObject() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    client.insert(TYPE, "metadata");
    execute(
        client,
        "UPDATE {schema}river_job SET metadata = "
            + (client.database().dialect() == Database.Dialect.POSTGRES
                ? "'[1]'::jsonb"
                : "jsonb('[1]')"));
    var completed =
        client.transaction(
            connection -> {
              Job<JsonNode> job;
              try (var statement =
                      TestDatabase.claim(
                          connection, client.database(), later(client), "id", "default", 1);
                  var rows = statement.executeQuery()) {
                assertTrue(rows.next());
                job = client.read(rows);
              }
              return client.jobs().complete(connection, job, Map.of("new", true));
            });
    assertEquals(Json.parse("[1,{\"new\":true}]"), completed.metadata());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void onlyTheLastAttemptsOutcomeIsStored(boolean lastFirst) {
    var other = completion(2, 1, 100, Json.object());
    // Snoozing lowers the attempt, so the next one can have the same number or even a lower one.
    for (int attempt : List.of(1, 2, 3)) {
      var earlier = completion(1, 2, 100, Json.object());
      var last = completion(1, attempt, 200, Json.object());
      RunHandle.markSuperseded(
          lastFirst ? List.of(last, other, earlier) : List.of(earlier, other, last));
      assertTrue(earlier.outcome().superseded().get());
      assertFalse(last.outcome().superseded().get());
      RunHandle.markSuperseded(List.of(earlier));
      assertTrue(earlier.outcome().superseded().get(), "Trying again must not store it either");
    }
    assertFalse(other.outcome().superseded().get());
  }

  @Test
  void largeOutcomesAreStoredSeparately() {
    var small = completion(1, 1, 1, Json.object());
    var large = completion(2, 1, 1, Json.object().put("output", "x".repeat(60)));
    var next = completion(3, 1, 1, Json.object().put("output", "x".repeat(60)));
    var batch = List.of(small, large, next, small);
    assertEquals(List.of(batch), RunHandle.partition(batch, 1000));
    assertEquals(
        List.of(List.of(small, large), List.of(next, small)), RunHandle.partition(batch, 100));
    assertEquals(
        List.of(List.of(small), List.of(large), List.of(next), List.of(small)),
        RunHandle.partition(batch, 10));
  }

  @Test
  @Tag("postgres")
  void storingABatchDoesNotCompareEveryJobWithEveryOther() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    Assumptions.assumeTrue(client.database().dialect() == Database.Dialect.POSTGRES);
    var updates = new ArrayList<JobSetState>();
    for (int id = 1; id <= 5000; id++)
      updates.add(
          JobSetState.completed(attempt(id, 1, Instant.now()), Instant.now(), Json.object()));
    String plan =
        client.transaction(
            connection -> {
              var lines = new StringBuilder();
              try (var statement =
                      Sql.prepareNamed(
                          connection,
                          "EXPLAIN " + Sql.query(client.database(), "JobSetStateIfRunningMany"),
                          JobSetState.parametersMany(client.database(), updates, null));
                  var rows = statement.executeQuery()) {
                while (rows.next()) lines.append(rows.getString(1)).append('\n');
              }
              return lines.toString();
            });
    // Jobs that weren't updated must be found with a hash table, not a nested loop.
    assertTrue(plan.contains("hashed SubPlan"), plan);
  }

  @Test
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void anOutcomeThatCannotBeEncodedOnlyAffectsItsJob() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var failed = new CompletableFuture<Throwable>();
    var worked = new CompletableFuture<Void>();
    var unencodable =
        new tools.jackson.databind.node.POJONode(
            new Object() {
              @com.fasterxml.jackson.annotation.JsonValue
              public String value() {
                throw new IllegalStateException("can't be encoded");
              }
            });
    var events = new LinkedBlockingQueue<Client.Event>();
    try (var workers =
            client.toBuilder()
                .queue("default", 2)
                .leadership(false)
                .pollOnly(true)
                .pollInterval(Duration.ofMillis(20))
                .errorHandler(failed::complete)
                .worker(
                    TYPE,
                    context -> {
                      if (context.args().equals("bad")) {
                        // The public methods encode values immediately, which hides later errors.
                        var metadata = WorkContext.class.getDeclaredField("metadata");
                        metadata.setAccessible(true);
                        ((tools.jackson.databind.node.ObjectNode) metadata.get(context))
                            .set("value", unencodable);
                      } else worked.complete(null);
                    })
                .build()
                .start();
        var subscription = workers.client().subscribe(events::add)) {
      var bad = client.insert(TYPE, "bad").job();
      var error = failed.get(5, TimeUnit.SECONDS);
      assertTrue(error.getMessage().contains("rejected the outcome"), error::toString);
      var good = client.insert(TYPE, "good").job();
      worked.get(5, TimeUnit.SECONDS);
      var event = events.poll(5, TimeUnit.SECONDS);
      assertNotNull(event, "Other jobs still complete");
      assertEquals(good.id(), event.job().id());
      assertEquals(Job.State.RUNNING, client.jobs().get(bad.id()).state());
    }
  }

  @Test
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void stoppingWaitsForAnOverlappingAttemptsCompletion() throws Exception {
    var working = List.of(new CompletableFuture<Void>(), new CompletableFuture<Void>());
    var finish = List.of(new CompletableFuture<Void>(), new CompletableFuture<Void>());
    var failed = new CompletableFuture<Throwable>();
    var fail = new AtomicBoolean(true);
    var acknowledged = new CompletableFuture<Void>();
    var client =
        new Client(databases.open(directory.resolve("river.db")))
            .withPilot(
                afterAttempt(
                    job -> {
                      if (job.attempt() != 1) return;
                      if (fail.get()) throw new IllegalStateException("not yet");
                      acknowledged.complete(null);
                    }));
    var events = new LinkedBlockingQueue<Client.Event>();
    var workers =
        client.toBuilder()
            .queue("default", 2)
            .leadership(false)
            .pollOnly(true)
            .pollInterval(Duration.ofMillis(20))
            .stopTimeout(Duration.ofSeconds(1))
            .errorHandler(failed::complete)
            .worker(
                TYPE,
                context -> {
                  working.get(context.job().attempt() - 1).complete(null);
                  finish.get(context.job().attempt() - 1).join();
                })
            .build()
            .start();
    try (var subscription = workers.client().subscribe(events::add)) {
      var job = client.insert(TYPE, "overlapping").job();
      working.get(0).get(5, TimeUnit.SECONDS);
      execute(client, "UPDATE {schema}river_job SET state='available' WHERE id=?", job.id());
      working.get(1).get(5, TimeUnit.SECONDS);
      finish.get(1).complete(null);
      assertNotNull(events.poll(5, TimeUnit.SECONDS));
      finish.get(0).complete(null);
      failed.get(5, TimeUnit.SECONDS);
      assertThrows(RiverException.class, workers::stop, "The attempt can't finish yet");
      fail.set(false);
      acknowledged.get(5, TimeUnit.SECONDS);
    } finally {
      fail.set(false);
      for (var future : finish) future.complete(null);
      workers.stopAndCancel();
    }
  }

  private static RunHandle.Completion completion(
      long id, int attempt, long claimed, tools.jackson.databind.node.ObjectNode metadata) {
    var time = Instant.parse("2026-01-02T03:04:05.678Z");
    var job = attempt(id, attempt, time);
    var state = JobSetState.completed(job, time, metadata);
    return new RunHandle.Completion(
        new RunHandle.Outcome(
            job, claimed, state, Client.EventKind.JOB_COMPLETED, new AtomicBoolean()),
        state.encodedLength(),
        new CompletableFuture<>());
  }

  @ParameterizedTest
  @ValueSource(strings = {"running", "completed"})
  void completingAReplacedAttemptInATransactionFails(String state) throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var database = client.database();
    long id = client.insert(TYPE, "work").job().id();
    var time = Instant.now();
    execute(
        client,
        "UPDATE {schema}river_job SET state='running', attempt=1, attempted_at=?",
        database.timestamp(time));
    var stale = client.jobs().get(id, TYPE);
    execute(
        client,
        "UPDATE {schema}river_job SET state='"
            + state
            + "', attempt=2, attempted_at=?, finalized_at="
            + (state.equals("completed") ? "attempted_at" : "NULL"),
        database.timestamp(time.plusSeconds(60)));
    var error =
        assertThrows(
            RiverException.class,
            () ->
                client.transaction(
                    connection -> {
                      client.insert(connection, TYPE, "application write");
                      return client.jobs().complete(connection, stale, Map.of("stale", true));
                    }));
    assertEquals(RiverException.Code.REJECTED, error.code());
    assertEquals(1, client.jobs().list(JobQuery.all()).jobs().size());
    var current = client.jobs().get(id);
    assertEquals(state, current.state().value());
    assertFalse(current.metadata().has("stale"));
  }

  @Test
  void anOutcomeIsOnlyForItsAttempt() {
    var time = Instant.parse("2026-01-02T03:04:05.678Z");
    var outcome = JobSetState.completed(attempt(1, 2, time), time, Json.object());
    assertFalse(outcome.isSuperseded(attempt(1, 2, time)));
    assertTrue(outcome.isSuperseded(attempt(1, 3, time)));
    assertTrue(outcome.isSuperseded(attempt(1, 2, time.plusMillis(1))));
    assertTrue(outcome.isSuperseded(attempt(1, 2, null)));
    // A snooze lowers the attempt.
    var snoozed =
        new JobSetState(
            attempt(1, 2, time), 1, null, null, Json.object(), time, Job.State.SCHEDULED);
    assertFalse(snoozed.isSuperseded(attempt(1, 1, time)));
    // Databases store less precise times.
    var precise =
        JobSetState.completed(attempt(1, 2, time.plusNanos(600_700)), time, Json.object());
    for (long nanos : List.of(600_000L, 601_000L, 1_000_000L))
      assertFalse(precise.isSuperseded(attempt(1, 2, time.plusNanos(nanos))));
    assertTrue(precise.isSuperseded(attempt(1, 2, time)), "No database stores it as this time");
    // Times from a database aren't rounded. Postgres can store two claims this close together.
    var stored = JobSetState.completed(attempt(1, 2, time.plusNanos(600_000)), time, Json.object());
    assertTrue(stored.isSuperseded(attempt(1, 2, time.plusNanos(601_000))));
    assertTrue(stored.isSuperseded(attempt(1, 2, time.plusNanos(1_000_000))));
    // A job that doesn't say which attempt it's on applies to any.
    var unspecified = JobSetState.completed(attempt(1, 0, null), time, Json.object());
    assertFalse(unspecified.isSuperseded(attempt(1, 2, time)));
  }

  /** The statement waits for the claim, and then returns the job as it was left by it. */
  @Test
  @Tag("postgres")
  void anOutcomeThatWaitsForAClaimReturnsTheLaterAttempt() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var database = client.database();
    Assumptions.assumeTrue(database.dialect() == Database.Dialect.POSTGRES);
    long id = client.insert(TYPE, "work").job().id();
    execute(
        client,
        "UPDATE {schema}river_job SET state='running', attempt=1, attempted_at=now() WHERE id=?",
        id);
    var outcome = JobSetState.completed(client.jobs().get(id), Instant.now(), Json.object());
    try (var connection = database.connection()) {
      connection.setAutoCommit(false);
      int pid;
      try (var statement =
              Sql.prepare(
                  connection,
                  "UPDATE "
                      + database.prefix()
                      + "river_job SET attempt=2, attempted_at=clock_timestamp() WHERE id=?"
                      + " RETURNING pg_backend_pid()",
                  id);
          var rows = statement.executeQuery()) {
        assertTrue(rows.next());
        pid = rows.getInt(1);
      }
      var storing =
          CompletableFuture.supplyAsync(
              () ->
                  client.transaction(
                      c -> JobSetState.applyMany(client, c, List.of(outcome), null, null)));
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (!RunHandleTest.blocksAnother(database, pid)) {
        assertTrue(System.nanoTime() < deadline, "The outcome never waited for the claim");
        Thread.sleep(10);
      }
      connection.commit();
      var row = storing.get(10, TimeUnit.SECONDS).get(id).job();
      assertEquals(2, row.attempt());
      assertEquals(Job.State.RUNNING, row.state());
      assertTrue(outcome.isSuperseded(row));
      assertEquals(row, client.jobs().get(id));
    }
  }

  @Test
  void completingAnUndecodableJobInATransactionFails() throws Exception {
    // Only SQLite can store text that isn't valid JSON.
    var client = new Client(TestDatabase.sqlite(directory.resolve("river.db")));
    client.insert(TYPE, "malformed");
    execute(
        client,
        "UPDATE {schema}river_job SET state='running', attempt=1, attempted_at=?",
        client.database().timestamp(Instant.now()));
    var job = client.jobs().get(1, TYPE);
    execute(client, "UPDATE {schema}river_job SET args='not json'");
    assertThrows(
        RuntimeException.class,
        () -> client.transaction(connection -> client.jobs().complete(connection, job, null)));
    execute(client, "UPDATE {schema}river_job SET args='{}'");
    assertEquals(Job.State.RUNNING, client.jobs().get(1).state());
  }

  private static Job<JsonNode> attempt(long id, int attempt, Instant attemptedAt) {
    return new Job<>(
        id,
        Json.object(),
        attempt,
        attemptedAt,
        List.of("fixture"),
        attemptedAt,
        List.of(),
        null,
        "fixture",
        25,
        Json.object(),
        1,
        "default",
        attemptedAt,
        Job.State.RUNNING,
        List.of(),
        null,
        null);
  }

  @Test
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void anOutcomeThatTheDatabaseRejectsIsDropped() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    boolean postgres = client.database().dialect() == Database.Dialect.POSTGRES;
    // Postgres can't store a null character.
    if (!postgres)
      client.transaction(
          connection -> {
            try (var statement = connection.createStatement()) {
              statement.execute(
                  "CREATE TRIGGER reject_outcome BEFORE UPDATE ON river_job"
                      + " WHEN NEW.state = 'completed' AND json(NEW.args) = '\"rejected\"'"
                      + " BEGIN SELECT RAISE(ABORT, 'no such customer'); END");
            }
            return null;
          });
    var completed = new LinkedBlockingQueue<Long>();
    try (var workers =
            client.toBuilder()
                .queue("default", 1)
                .leadership(false)
                .pollOnly(true)
                .pollInterval(Duration.ofMillis(20))
                .stopTimeout(Duration.ofSeconds(10))
                .errorHandler(errors::add)
                .worker(
                    TYPE,
                    context -> {
                      if (context.args().equals("rejected")) context.output("\0");
                    })
                .build()
                .start();
        var subscription =
            workers
                .client()
                .subscribe(
                    event -> completed.add(event.job().id()), Client.EventKind.JOB_COMPLETED)) {
      var rejected = client.insert(TYPE, "rejected").job();
      // The only slot is free again for this one.
      var next = client.insert(TYPE, "next").job();
      assertEquals(next.id(), completed.poll(10, TimeUnit.SECONDS));
      assertEquals(Job.State.RUNNING, client.jobs().get(rejected.id()).state());
    }
    assertEquals(1, errors.size(), errors::toString);
    assertTrue(errors.peek().getMessage().contains("rejected the outcome"), errors::toString);
  }

  @Test
  void onlyFailuresThatOneOutcomeCanCauseCountAsRejections() {
    for (var error :
        List.of(
            new SQLException("invalid byte sequence", "22021"),
            new SQLException("unique violation", "23505"),
            new SQLException("nested too deeply", "54001"),
            new SQLException("raised by a trigger", "P0001"),
            new SQLException("malformed JSON", null, 1),
            new SQLException("string or blob too big", null, 18),
            new SQLException("no such customer", null, 1811), // SQLITE_CONSTRAINT_TRIGGER
            new SQLException("datatype mismatch", null, 20))) {
      var wrapped = new RiverException(RiverException.Code.DATABASE, "wrapped", error);
      assertTrue(RunHandle.outcomeRejected(wrapped), error::getMessage);
      assertFalse(RunHandle.outcomeTimedOut(wrapped), error::getMessage);
    }
    for (var error :
        List.of(
            new SQLException("lost", "08006"),
            new SQLException("shutting down", "57P01"),
            new SQLException("too many connections", "53300"),
            new SQLException("read-only transaction", "25006"),
            new SQLException("missing prepared statement", "26000"),
            new SQLException("deadlock", "40P01"),
            new SQLException("unknown table", "42P01"),
            new SQLException("empty state", ""),
            new SQLException("SQLite is busy", null, 5),
            new SQLException("out of memory", null, 7),
            new SQLException("interrupted", null, 9),
            new SQLException("no such table: river_job", null, 1),
            new SQLException("no code"),
            new SQLTransientConnectionException("pool exhausted"),
            new IllegalStateException("pilot"))) {
      assertFalse(RunHandle.outcomeRejected(error), error::getMessage);
      assertFalse(RunHandle.outcomeTimedOut(error), error::getMessage);
    }
    for (var state : List.of("57014", "55P03")) {
      var error = new SQLException("timeout", state);
      assertFalse(RunHandle.outcomeRejected(error));
      assertTrue(RunHandle.outcomeTimedOut(error));
    }
  }
}
