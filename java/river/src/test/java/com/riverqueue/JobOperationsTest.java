package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.LongFunction;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;

class JobOperationsTest {
  private static final JobType<String> TYPE = JobType.of("job_operations", String.class);
  @TempDir Path directory;
  @RegisterExtension final TestDatabase databases = new TestDatabase();

  private static List<String> plan(Client client, JobQuery query) {
    return client.transaction(
        connection -> {
          var params = new ArrayList<Sql.Param>();
          String sql = query.sql(client.database(), "JobList", params);
          // Tables this small are otherwise always scanned.
          try (var statement = connection.createStatement()) {
            statement.execute("SET LOCAL enable_seqscan = off");
            statement.execute("SET LOCAL enable_incremental_sort = on");
            // Without rows, sorting everything costs as little as only sorting ties.
            statement.execute("SET LOCAL enable_sort = off");
          }
          try (var statement =
                  Sql.prepareNamed(
                      connection, "EXPLAIN (COSTS OFF) " + sql, params.toArray(Sql.Param[]::new));
              var rows = statement.executeQuery()) {
            var lines = new ArrayList<String>();
            while (rows.next()) lines.add(rows.getString(1).strip());
            return lines;
          }
        });
  }

  @Test
  @Tag("postgres")
  void filtersUseIndexes() {
    var client = new Client(databases.open(directory.resolve("river.db")));
    Assumptions.assumeTrue(client.database().dialect() == Database.Dialect.POSTGRES);
    var states =
        plan(
            client,
            JobQuery.builder()
                .states(Job.State.COMPLETED)
                .order(JobQuery.Order.TIME)
                .descending(true)
                .build());
    assertTrue(
        states.stream().anyMatch(line -> line.contains("river_job_state_and_finalized_at_index")),
        states::toString);
    // Postgres only sorts jobs that finished at the same time, and stops at the limit.
    assertTrue(states.contains("Presorted Key: finalized_at"), states::toString);
    var builder = JobQuery.builder().order(JobQuery.Order.SCHEDULED_AT);
    assertIndexCondition(client, builder.ids(1, 2).build(), "id = ANY");
    builder = JobQuery.builder().order(JobQuery.Order.SCHEDULED_AT);
    assertIndexCondition(client, builder.kinds("one", "two").build(), "kind = ANY");
    builder = JobQuery.builder().order(JobQuery.Order.SCHEDULED_AT);
    assertIndexCondition(
        client,
        builder.states(Job.State.AVAILABLE, Job.State.RETRYABLE).queues("one", "two").build(),
        "state = ANY",
        "queue = ANY");
  }

  private static void assertIndexCondition(Client client, JobQuery query, String... conditions) {
    var plan = plan(client, query);
    assertTrue(
        plan.stream()
            .anyMatch(
                line ->
                    line.startsWith("Index Cond:")
                        && java.util.Arrays.stream(conditions).allMatch(line::contains)),
        plan::toString);
  }

  @Test
  void operationsOnMissingJobsReportNotFound() {
    var jobs = new Client(databases.open(directory.resolve("river.db"))).jobs();
    for (var operation :
        List.<org.junit.jupiter.api.function.Executable>of(
            () -> jobs.cancel(1), () -> jobs.delete(1), () -> jobs.retry(1)))
      assertEquals(
          RiverException.Code.NOT_FOUND, assertThrows(RiverException.class, operation).code());
  }

  @Test
  void repeatedCancellationKeepsTheFirst() {
    var statements = Collections.synchronizedList(new ArrayList<String>());
    var changes = new ArrayList<Job.State>();
    var client =
        new Client(
                TestDatabase.observeQueries(
                    databases.open(directory.resolve("river.db")), statements::add))
            .withPilot(
                new Pilot() {
                  @Override
                  public void afterStateChange(
                      java.sql.Connection connection,
                      Client.Driver driver,
                      Job<tools.jackson.databind.JsonNode> job) {
                    changes.add(job.state());
                  }
                });
    var job = client.insert(TYPE, "cancel").job();
    var cancelled = client.jobs().cancel(job.id());
    assertEquals(Job.State.CANCELLED, cancelled.state());
    assertNotNull(Instant.parse(cancelled.metadata().path("cancel_attempted_at").asString()));
    statements.clear();
    assertEquals(cancelled, client.jobs().cancel(job.id()));
    assertEquals(List.of(Job.State.CANCELLED), changes);
    // SQLite reads the job with a second query, because its CTEs can't change rows.
    int expected = client.database().dialect() == Database.Dialect.POSTGRES ? 1 : 2;
    assertEquals(expected, statements.size(), statements::toString);
  }

  @ParameterizedTest
  @Tag("postgres")
  @ValueSource(longs = {-3600, 3600})
  void cancellationAndRetryUseTheDatabasesClock(long offset) throws Exception {
    var client =
        new Client(
            TestDatabase.shiftClock(
                databases.open(directory.resolve("river.db")), Duration.ofSeconds(offset)));
    var job = client.insert(TYPE, "clock").job();
    var expected = Instant.now().plusSeconds(offset);
    for (var time :
        List.of(
            client.jobs().cancel(job.id()).finalizedAt(),
            client.jobs().retry(job.id()).scheduledAt()))
      assertTrue(Duration.between(expected, time).abs().compareTo(Duration.ofMinutes(1)) < 0);
  }

  @Test
  void cancellationTimeIsEncodedLikeOtherTimes() {
    var client =
        new Client(
            databases.open(directory.resolve("river.db")),
            Clock.fixed(Instant.parse("2026-01-02T03:04:05.120Z"), ZoneOffset.UTC));
    var job = client.jobs().cancel(client.insert(TYPE, "encoding").job().id());
    assertEquals("2026-01-02T03:04:05.12Z", job.metadata().path("cancel_attempted_at").asString());
  }

  @Test
  void prioritiesOutsideTheColumnsRangeAreRejected() {
    assertThrows(
        IllegalArgumentException.class, () -> JobQuery.builder().priorities(1, 40000).build());
  }

  private static final String CLAIM = "SET state='running', attempt=1, attempted_at=now()";
  private static final String COMPLETE = "SET state='completed', finalized_at=now()";

  private interface Operation {
    Object run(Jobs jobs, long id);
  }

  /**
   * Runs an operation while a peer's change to the job isn't committed yet, and returns the
   * resulting job or the code of the error.
   */
  private Object race(String before, String change, Operation operation) throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    Assumptions.assumeTrue(client.database().dialect() == Database.Dialect.POSTGRES);
    var job = client.insert(TYPE, "raced").job();
    String table = client.database().prefix() + "river_job ";
    try (var peer = client.database().connection();
        var statement = peer.createStatement()) {
      if (before != null) statement.executeUpdate("UPDATE " + table + before);
      peer.setAutoCommit(false);
      assertEquals(
          1,
          statement.executeUpdate(
              change == null ? "DELETE FROM " + table : "UPDATE " + table + change));
      var result =
          CompletableFuture.supplyAsync(
              () -> {
                try {
                  return operation.run(client.jobs(), job.id());
                } catch (RiverException error) {
                  return error.code();
                }
              });
      awaitLockWaiter(client);
      peer.commit();
      return result.get(5, TimeUnit.SECONDS);
    }
  }

  @Test
  @Tag("postgres")
  void deletingAJobThatIsBeingClaimedIsRejected() throws Exception {
    assertEquals(RiverException.Code.REJECTED, race(null, CLAIM, Jobs::delete));
  }

  @Test
  @Tag("postgres")
  void deletingAJobThatIsBeingDeletedReportsNotFound() throws Exception {
    assertEquals(RiverException.Code.NOT_FOUND, race(null, null, Jobs::delete));
  }

  @Test
  @Tag("postgres")
  void deletingAJobThatIsFinishingSucceeds() throws Exception {
    var deleted = assertInstanceOf(Job.class, race(CLAIM, COMPLETE, Jobs::delete));
    assertEquals(Job.State.COMPLETED, deleted.state());
  }

  @Test
  @Tag("postgres")
  void retryingAJobThatIsFinishingMakesItAvailable() throws Exception {
    var retried = assertInstanceOf(Job.class, race(CLAIM, COMPLETE, Jobs::retry));
    assertEquals(Job.State.AVAILABLE, retried.state());
  }

  @Test
  @Tag("postgres")
  void bulkDeletionReturnsJobsAsTheyWereDeleted() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    Assumptions.assumeTrue(client.database().dialect() == Database.Dialect.POSTGRES);
    var job = client.insert(TYPE, "raced").job();
    String schema = client.database().prefix();
    try (var peer = client.database().connection();
        var statement = peer.createStatement()) {
      statement.executeUpdate("UPDATE " + schema + "river_job " + COMPLETE);
      // Pauses a deletion that has started, but hasn't read any jobs yet.
      statement.execute("CREATE TABLE " + schema + "gate ()");
      statement.execute(
          "CREATE FUNCTION "
              + schema
              + "wait_for_gate() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN LOCK TABLE "
              + schema
              + "gate; RETURN NULL; END $$");
      statement.execute(
          "CREATE TRIGGER wait_for_gate BEFORE DELETE ON "
              + schema
              + "river_job EXECUTE FUNCTION "
              + schema
              + "wait_for_gate()");
      peer.setAutoCommit(false);
      statement.execute("LOCK TABLE " + schema + "gate");
      var deleted =
          CompletableFuture.supplyAsync(
              () -> client.jobs().deleteMany(JobQuery.builder().ids(job.id()).build(), false));
      awaitLockWaiter(client);
      client.jobs().retry(job.id());
      peer.commit();
      assertEquals(
          List.of(Job.State.AVAILABLE),
          deleted.get(5, TimeUnit.SECONDS).stream().map(Job::state).toList());
    }
  }

  private static void awaitLockWaiter(Client client) throws Exception {
    // Each test has its own schema, so its name identifies the waiting query.
    String sql =
        "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE ?";
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (System.nanoTime() < deadline) {
      long waiting =
          client.transaction(
              connection -> {
                try (var statement =
                        Sql.prepare(connection, sql, "%" + client.database().schema() + "%");
                    var rows = statement.executeQuery()) {
                  rows.next();
                  return rows.getLong(1);
                }
              });
      if (waiting > 0) return;
      Thread.sleep(10);
    }
    fail("The operation never waited for the peer");
  }

  @Test
  void missingJobsAreNotLookedUpAgain() throws Exception {
    var queries = new ArrayList<String>();
    var database = databases.open(directory.resolve("river.db"));
    var client = new Client(TestDatabase.observeQueries(database, queries::add));
    List<LongFunction<Job<JsonNode>>> operations =
        List.of(client.jobs()::cancel, client.jobs()::delete, client.jobs()::retry);
    for (var operation : operations) {
      queries.clear();
      var error = assertThrows(RiverException.class, () -> operation.apply(1));
      assertEquals(RiverException.Code.NOT_FOUND, error.code());
      // A peer could insert the job in between, which would make the operation look successful.
      if (database.dialect() == Database.Dialect.POSTGRES)
        assertEquals(
            1,
            queries.stream().filter(sql -> sql.contains("river_job")).count(),
            queries::toString);
    }
  }
}
