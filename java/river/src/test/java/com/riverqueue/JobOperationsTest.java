package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.postgresql.PGConnection;
import tools.jackson.databind.JsonNode;

class JobOperationsTest {
  private static final JobType<String> TYPE = JobType.of("job_operations", String.class);
  private static final String COMPLETED = "state = 'completed', finalized_at = CURRENT_TIMESTAMP";
  private static final String RUNNING = "state = 'running'";
  @TempDir Path directory;
  @RegisterExtension final TestDatabase databases = new TestDatabase();

  private Client client() {
    return new Client(databases.open(directory.resolve("river.db")));
  }

  /** Checks that the plan for listing jobs has a line that matches the pattern. */
  private void assertPlan(String pattern, JobQuery.Builder query) throws Exception {
    var database = client().database();
    assumeTrue(database.dialect() == Database.Dialect.POSTGRES);
    var params = new ArrayList<Sql.Param>();
    String sql = "EXPLAIN " + query.build().sql(database, "JobList", params);
    var plan = new StringBuilder();
    try (var connection = database.connection();
        var settings = connection.createStatement();
        var statement = Sql.prepareNamed(connection, sql, params.toArray(Sql.Param[]::new))) {
      // Without rows, scanning and sorting the whole table would be cheapest.
      settings.execute("SET enable_seqscan = off");
      settings.execute("SET enable_sort = off");
      try (var rows = statement.executeQuery()) {
        while (rows.next()) plan.append(rows.getString(1)).append('\n');
      }
    }
    assertTrue(Pattern.compile(pattern).matcher(plan).find(), plan::toString);
  }

  @Test
  @Tag("postgres")
  void filtersUseIndexes() throws Exception {
    assertPlan(
        "Index Cond: .*id = ANY", JobQuery.builder().order(JobQuery.Order.SCHEDULED_AT).ids(1, 2));
    assertPlan(
        "Index Cond: .*kind = ANY",
        JobQuery.builder().order(JobQuery.Order.SCHEDULED_AT).kinds("one", "two"));
    assertPlan(
        "Index Cond: .*state = ANY.*queue = ANY",
        JobQuery.builder()
            .order(JobQuery.Order.SCHEDULED_AT)
            .states(Job.State.AVAILABLE, Job.State.RETRYABLE)
            .queues("one", "two"));
  }

  @Test
  @Tag("postgres")
  void finalizedJobsAreReadInTheOrderOfTheirIndex() throws Exception {
    // Postgres only sorts jobs that finished at the same time, and stops at the limit.
    assertPlan(
        "Presorted Key: finalized_at\n.*river_job_state_and_finalized_at_index",
        JobQuery.builder().states(Job.State.COMPLETED).order(JobQuery.Order.TIME).descending(true));
  }

  @Test
  void operationsOnMissingJobsReportNotFound() {
    var jobs = client().jobs();
    for (var operation :
        List.<BiFunction<Jobs, Long, ?>>of(Jobs::cancel, Jobs::delete, Jobs::retry)) {
      var error = assertThrows(RiverException.class, () -> operation.apply(jobs, 1L));
      assertEquals(RiverException.Code.NOT_FOUND, error.code());
    }
  }

  @Test
  void repeatedCancellationKeepsTheFirst() {
    var changes = new ArrayList<Job.State>();
    var client =
        client()
            .withPilot(
                new Pilot() {
                  @Override
                  public void afterStateChange(
                      Connection connection, Client.Driver driver, Job<JsonNode> job) {
                    changes.add(job.state());
                  }
                });
    var job = client.insert(TYPE, "cancel").job();
    var cancelled = client.jobs().cancel(job.id());
    assertEquals(Job.State.CANCELLED, cancelled.state());
    assertNotNull(Instant.parse(cancelled.metadata().path("cancel_attempted_at").asString()));
    assertEquals(cancelled, client.jobs().cancel(job.id()));
    assertEquals(List.of(Job.State.CANCELLED), changes);
  }

  @Test
  void deletingARunningJobIsRejected() throws Exception {
    var client = client();
    var job = client.insert(TYPE, "running").job();
    TestDatabase.updateJob(client, job.id(), RUNNING);
    var error = assertThrows(RiverException.class, () -> client.jobs().delete(job.id()));
    assertEquals(RiverException.Code.REJECTED, error.code());
    assertEquals(Job.State.RUNNING, client.jobs().get(job.id()).state());
  }

  @Test
  @Tag("postgres")
  void cancellationAndRetryUseTheDatabasesClock() throws Exception {
    var client = new Client(TestDatabase.shiftClock(client().database(), Duration.ofHours(-1)));
    var job = client.insert(TYPE, "clock").job();
    var cancelled = client.jobs().cancel(job.id()).finalizedAt();
    var retried = client.jobs().retry(job.id()).scheduledAt();
    var latest = Instant.now().minus(Duration.ofMinutes(59));
    assertTrue(cancelled.isBefore(latest), cancelled::toString);
    assertTrue(retried.isBefore(latest), retried::toString);
  }

  @Test
  @Tag("postgres")
  void deletingAJobThatIsBeingClaimedIsRejected() throws Exception {
    assertEquals("REJECTED", race("state = 'available'", RUNNING, Jobs::delete));
  }

  @Test
  @Tag("postgres")
  void deletingAJobThatIsFinishingSucceeds() throws Exception {
    assertEquals("COMPLETED", race(RUNNING, COMPLETED, Jobs::delete));
  }

  @Test
  @Tag("postgres")
  void retryingAJobThatIsFinishingMakesItAvailable() throws Exception {
    assertEquals("AVAILABLE", race(RUNNING, COMPLETED, Jobs::retry));
  }

  /**
   * Starts an operation while a peer's change to the job isn't committed yet. Returns the state of
   * the resulting job or the code of the error.
   */
  private String race(String before, String change, BiFunction<Jobs, Long, Job<?>> operation)
      throws Exception {
    var client = client();
    assumeTrue(client.database().dialect() == Database.Dialect.POSTGRES);
    long id = client.insert(TYPE, "raced").job().id();
    TestDatabase.updateJob(client, id, before);
    try (var peer = TestDatabase.changeJob(client, id, change)) {
      var result =
          CompletableFuture.supplyAsync(() -> operation.apply(client.jobs(), id).state().name())
              .exceptionally(error -> ((RiverException) error.getCause()).code().name());
      awaitBlockedBy(peer, client.database());
      peer.commit();
      return result.get(10, TimeUnit.SECONDS);
    }
  }

  private static void awaitBlockedBy(Connection peer, Database database) throws Exception {
    int pid = peer.unwrap(PGConnection.class).getBackendPID();
    String sql = "SELECT 1 FROM pg_stat_activity WHERE " + pid + " = ANY(pg_blocking_pids(pid))";
    try (var connection = database.connection();
        var statement = connection.createStatement()) {
      assertTimeoutPreemptively(
          Duration.ofSeconds(10),
          () -> {
            while (!statement.executeQuery(sql).next()) Thread.sleep(10);
          });
    }
  }
}
