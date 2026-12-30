package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;

class ClaimCompletionTest {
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

  /** Configures workers with a single slot. */
  private Client.Builder workers(Client client) {
    return client.toBuilder()
        .queue("default", 1)
        .leadership(false)
        .pollOnly(true)
        .pollInterval(Duration.ofMillis(20))
        .stopTimeout(Duration.ofSeconds(10))
        .errorHandler(errors::add);
  }

  @Test
  @Tag("postgres")
  void stoppingGivesUpOnAnOutcomeThatKeepsTimingOut() throws Exception {
    var client =
        new Client(databases.open(directory.resolve("river.db")))
            .withPilot(
                new Pilot() {
                  @Override
                  public void afterAttempt(
                      Connection connection, Client.Driver driver, Job<JsonNode> job)
                      throws SQLException {
                    try (var statement = connection.createStatement()) {
                      statement.execute("SET LOCAL statement_timeout = '10ms'");
                      statement.execute("SELECT pg_sleep(10)");
                    }
                  }
                });
    var workers = workers(client).worker(TYPE, context -> {}).build().start();
    Job<JsonNode> job;
    try {
      job = client.insert(TYPE, "slow").job();
      // It's only given up once the client stops.
      for (int i = 0; i < 5; i++)
        assertInstanceOf(Completer.StoreException.class, errors.poll(5, TimeUnit.SECONDS));
    } finally {
      workers.stop();
    }
    assertTrue(
        errors.stream().anyMatch(error -> error.getMessage().startsWith("Timed out storing")),
        errors::toString);
    assertEquals(Job.State.RUNNING, client.jobs().get(job.id()).state());
  }

  @Test
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void aRejectedOutcomeFreesItsWorker() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    execute(
        client,
        "CREATE UNIQUE INDEX one_completed ON {schema}river_job (priority)"
            + " WHERE state = 'completed'");
    var completed = new LinkedBlockingQueue<Long>();
    try (var workers = workers(client).worker(TYPE, context -> {}).build().start();
        var subscription =
            workers
                .client()
                .subscribe(
                    event -> completed.add(event.job().id()), Client.EventKind.JOB_COMPLETED)) {
      var first = client.insert(TYPE, "first").job();
      assertEquals(first.id(), completed.poll(10, TimeUnit.SECONDS));
      var rejected = client.insert(TYPE, "same priority").job();
      var next = client.insert(TYPE, "next", InsertOptions.builder().priority(2).build()).job();
      assertEquals(next.id(), completed.poll(10, TimeUnit.SECONDS));
      assertEquals(Job.State.RUNNING, client.jobs().get(rejected.id()).state());
    }
    assertEquals(1, errors.size(), errors::toString);
    assertTrue(errors.peek().getMessage().contains("rejected the outcome"), errors::toString);
  }

  @ParameterizedTest
  @Tag("postgres")
  @ValueSource(longs = {-3600, 3600})
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void jobsAreClaimedByTheDatabasesClock(long offset) throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    var client = new Client(TestDatabase.shiftClock(database, Duration.ofSeconds(offset)));
    var databaseNow = Instant.now().plusSeconds(offset);
    var due = client.insert(TYPE, "due").job();
    var future = client.insert(TYPE, "future").job();
    String reschedule = "UPDATE {schema}river_job SET scheduled_at = ? WHERE id = ?";
    execute(client, reschedule, database.timestamp(databaseNow.minusSeconds(60)), due.id());
    execute(client, reschedule, database.timestamp(databaseNow.plusSeconds(60)), future.id());
    var worked = new LinkedBlockingQueue<Job<String>>();
    try (var workers =
        workers(client)
            .queue("default", 2)
            .worker(TYPE, context -> worked.add(context.job()))
            .build()
            .start()) {
      var job = worked.poll(5, TimeUnit.SECONDS);
      assertNotNull(job);
      assertEquals(due.id(), job.id());
      var difference = Duration.between(databaseNow, job.attemptedAt()).abs();
      assertTrue(difference.toSeconds() < 60, difference::toString);
    }
    assertEquals(Job.State.AVAILABLE, client.jobs().get(future.id()).state());
  }

  @Test
  @Tag("postgres")
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void aFastClientClockDoesNotTimeOutJobs() throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    var client = new Client(TestDatabase.shiftClock(database, Duration.ofHours(-1)));
    client.insert(TYPE, "work");
    execute(
        client,
        "UPDATE {schema}river_job SET scheduled_at = ?",
        database.timestamp(Instant.now().minus(Duration.ofHours(2))));
    var cancelled = new LinkedBlockingQueue<Boolean>();
    try (var workers =
        workers(client)
            .jobTimeout(Duration.ofMinutes(10))
            .worker(
                TYPE, context -> cancelled.add(context.awaitCancellation(Duration.ofMillis(300))))
            .build()
            .start()) {
      assertEquals(false, cancelled.poll(5, TimeUnit.SECONDS));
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
}
