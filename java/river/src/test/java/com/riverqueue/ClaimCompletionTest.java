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
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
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
