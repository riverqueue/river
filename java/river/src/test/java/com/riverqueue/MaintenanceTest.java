package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;
import javax.sql.DataSource;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;

class MaintenanceTest {
  private static final JobType<String> TYPE = JobType.of("maintenance_test", String.class);
  @TempDir Path directory;
  @RegisterExtension final TestDatabase databases = new TestDatabase();
  private final LinkedBlockingQueue<Throwable> errors = new LinkedBlockingQueue<>();

  private Client.Builder workers(Client client) {
    return client.toBuilder()
        .queue("default", 1)
        .errorHandler(errors::add)
        .pollOnly(true)
        .stopTimeout(Duration.ofSeconds(20))
        .worker(TYPE, context -> {});
  }

  private static void eventually(Callable<Boolean> condition) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!condition.call()) {
      assertTrue(System.nanoTime() < deadline, "Condition not met in time");
      Thread.sleep(20);
    }
  }

  private static int execute(Client client, String sql, Object... params) {
    return client.transaction(
        connection -> {
          try (var statement =
              Sql.prepare(
                  connection, sql.replace("{schema}", client.database().prefix()), params)) {
            return statement.executeUpdate();
          }
        });
  }

  private static List<String> select(Client client, String sql, Object... params) {
    return client.transaction(
        connection -> {
          var result = new ArrayList<String>();
          try (var statement =
                  Sql.prepare(
                      connection, sql.replace("{schema}", client.database().prefix()), params);
              var rows = statement.executeQuery()) {
            while (rows.next()) result.add(rows.getString(1));
          }
          return result;
        });
  }

  private static void insertFinalized(Client client, String state, int count) {
    execute(
        client,
        "WITH RECURSIVE numbers(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM numbers WHERE n < ?)"
            + " INSERT INTO {schema}river_job (args, finalized_at, kind, max_attempts, state)"
            + " SELECT "
            + (client.database().dialect() == Database.Dialect.POSTGRES
                ? "'{}', ?, 'finalized', 1, '" + state + "'::{schema}river_job_state"
                : "jsonb('{}'), ?, 'finalized', 1, '" + state + "'")
            + " FROM numbers",
        count,
        client.database().timestamp(Instant.now().minus(Duration.ofDays(30))));
  }

  @Test
  @Tag("postgres")
  void cleaningKeepsRowsChangedInTheMeantime() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    Assumptions.assumeTrue(client.database().dialect() == Database.Dialect.POSTGRES);
    insertFinalized(client, "completed", 2);
    var jobs = select(client, "SELECT id FROM {schema}river_job ORDER BY id");
    var retried = Long.parseLong(jobs.getLast());
    for (var name : List.of("expired", "updated"))
      execute(
          client,
          "INSERT INTO {schema}river_queue (name, updated_at) VALUES (?, ?)",
          name,
          client.database().timestamp(Instant.EPOCH));
    var workers = workers(client).serviceInterval(Duration.ofMillis(50)).build();
    RunHandle run = null;
    try {
      try (var changing = client.database().connection()) {
        changing.setAutoCommit(false);
        client.jobs().retry(changing, retried);
        try (var statement = changing.createStatement()) {
          statement.executeUpdate(
              "UPDATE "
                  + client.database().prefix()
                  + "river_queue SET updated_at = now() WHERE name = 'updated'");
        }
        run = workers.start();
        // Both are cleaned without waiting for the rows that are changing.
        eventually(
            () ->
                select(client, "SELECT id FROM {schema}river_job").size() == 1
                    && select(client, "SELECT name FROM {schema}river_queue WHERE name = 'expired'")
                        .isEmpty());
        changing.commit();
      }
    } finally {
      if (run != null) run.stop();
    }
    assertEquals(
        List.of("" + retried), select(client, "SELECT id FROM {schema}river_job ORDER BY id"));
    assertEquals(
        List.of("updated"),
        select(client, "SELECT name FROM {schema}river_queue WHERE name = 'updated'"));
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @Test
  void rescuingContinuesDuringALongCleanup() throws Exception {
    var cleaning = new AtomicBoolean();
    var rescues = new CountDownLatch(3);
    var client =
        new Client(databases.open(directory.resolve("river.db")))
            .withPilot(
                new Pilot() {
                  @Override
                  public boolean clean(Client client, Instant now) {
                    cleaning.set(true);
                    try {
                      assertTrue(rescues.await(5, TimeUnit.SECONDS), "Cleaning delays rescuing");
                    } catch (InterruptedException error) {
                      throw new IllegalStateException(error);
                    }
                    return true;
                  }

                  @Override
                  public boolean rescue(Client client, Rescue rescue) {
                    if (cleaning.get()) rescues.countDown();
                    return true;
                  }
                });
    var workers = workers(client).serviceInterval(Duration.ofMillis(20)).build().start();
    try {
      assertTrue(rescues.await(10, TimeUnit.SECONDS));
    } finally {
      workers.stop();
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @Test
  void rescuingContinuesWhenAnExtensionsMaintenanceFailsOrIsSlow() throws Exception {
    var runs = new AtomicInteger();
    var rescues = new AtomicInteger();
    var release = new CompletableFuture<Void>();
    var client =
        new Client(databases.open(directory.resolve("river.db")))
            .withPilot(
                new Pilot() {
                  @Override
                  public void maintain(Client client, Instant now) {
                    if (runs.incrementAndGet() == 1) throw new IllegalStateException("first run");
                    release.join();
                  }

                  @Override
                  public boolean rescue(Client client, Rescue rescue) {
                    rescues.incrementAndGet();
                    return true;
                  }
                });
    var workers = workers(client).serviceInterval(Duration.ofMillis(20)).build().start();
    try {
      eventually(() -> runs.get() == 2);
      int before = rescues.get();
      eventually(() -> rescues.get() >= before + 3);
    } finally {
      release.complete(null);
      workers.stop();
    }
    assertEquals(1, errors.size(), errors::toString);
  }

  @Test
  void maintenanceRunsDoNotOverlap() throws Exception {
    var running = new AtomicInteger();
    var overlapped = new AtomicBoolean();
    var reporting = new AtomicBoolean();
    var runs = new AtomicInteger();
    var client =
        new Client(databases.open(directory.resolve("river.db")))
            .withPilot(
                new Pilot() {
                  @Override
                  public void maintain(Client client, Instant now) {
                    if (runs.incrementAndGet() == 1) throw new IllegalStateException("first run");
                    if (running.incrementAndGet() > 1 || reporting.get()) overlapped.set(true);
                    try {
                      Thread.sleep(500);
                    } catch (InterruptedException error) {
                      throw new IllegalStateException(error);
                    } finally {
                      running.decrementAndGet();
                    }
                  }
                });
    var workers =
        workers(client)
            .serviceInterval(Duration.ofMillis(20))
            // The first run is still being wound up when the next one could start.
            .errorHandler(
                error -> {
                  errors.add(error);
                  reporting.set(true);
                  try {
                    Thread.sleep(200);
                  } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                  } finally {
                    reporting.set(false);
                  }
                })
            .build()
            .start();
    try {
      eventually(() -> runs.get() >= 4);
    } finally {
      workers.stop();
    }
    assertFalse(overlapped.get());
    assertEquals(1, errors.size(), errors::toString);
  }

  @Test
  void cleaningContinuesUntilNothingIsLeft() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    insertFinalized(client, "completed", BatchSize.DEFAULT + 1);
    insertFinalized(client, "discarded", 1);
    execute(
        client,
        "INSERT INTO {schema}river_queue (created_at, metadata, name, updated_at) VALUES (?, "
            + (client.database().dialect() == Database.Dialect.POSTGRES ? "'{}'" : "jsonb('{}')")
            + ", 'inactive', ?)",
        client.database().timestamp(Instant.EPOCH),
        client.database().timestamp(Instant.EPOCH));
    // Only one maintenance run happens during the test.
    var workers =
        workers(client)
            .retention(Duration.ofDays(1), Duration.ofDays(1), Duration.ofDays(-1))
            .serviceInterval(Duration.ofHours(1))
            .build()
            .start();
    try {
      eventually(
          () ->
              select(client, "SELECT name FROM {schema}river_queue").equals(List.of("default"))
                  && select(client, "SELECT state FROM {schema}river_job")
                      .equals(List.of("discarded")));
    } finally {
      workers.stop();
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @Test
  void indefiniteRetentionSkipsTheQuery() throws Exception {
    var queries = new LinkedBlockingQueue<String>();
    var client =
        new Client(
            TestDatabase.observeQueries(
                databases.open(directory.resolve("river.db")), queries::add));
    insertFinalized(client, "completed", 1);
    var workers =
        workers(client)
            .retention(Duration.ofDays(-1), Duration.ofDays(-1), Duration.ofDays(-1))
            .build()
            .start();
    try {
      eventually(
          () ->
              queries.stream()
                  .anyMatch(
                      sql -> sql.contains("DELETE") && sql.contains("river_queue.updated_at")));
      assertTrue(
          queries.stream().noneMatch(sql -> sql.contains("DELETE") && sql.contains("river_job")));
    } finally {
      workers.stop();
    }
    assertEquals(1, select(client, "SELECT id FROM {schema}river_job").size());
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @Test
  void slowCleaningDoesNotDelayScheduling() throws Exception {
    var cleaning = new CompletableFuture<Void>();
    var release = new CompletableFuture<Void>();
    var client =
        new Client(databases.open(directory.resolve("river.db")))
            .withPilot(
                new Pilot() {
                  @Override
                  public boolean clean(Client river, Instant now) {
                    cleaning.complete(null);
                    release.join();
                    return true;
                  }
                });
    var workers = workers(client).serviceInterval(Duration.ofMillis(50)).build().start();
    try {
      cleaning.get(5, TimeUnit.SECONDS);
      var job =
          client
              .insert(
                  TYPE,
                  "scheduled",
                  InsertOptions.builder()
                      .queue("other")
                      .scheduledAt(Instant.now().plusMillis(200))
                      .build())
              .job();
      assertEquals(Job.State.SCHEDULED, job.state());
      eventually(() -> client.jobs().get(job.id()).state() == Job.State.AVAILABLE);
    } finally {
      release.complete(null);
      workers.stop();
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  private static List<String> files(Client client, String index) {
    return select(
        client,
        "SELECT relfilenode FROM pg_class WHERE relname = ? AND relnamespace = ?::regnamespace",
        index,
        client.database().schema());
  }

  @Test
  @Tag("postgres")
  void reindexingSkipsLeftoverAndMissingIndexes() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    Assumptions.assumeTrue(client.database().dialect() == Database.Dialect.POSTGRES);
    execute(client, "CREATE INDEX river_job_kind_ccnew ON {schema}river_job (kind)");
    var skipped = files(client, "river_job_kind");
    var rebuilt = files(client, "river_job_args_index");
    var workers =
        workers(client)
            .reindex(
                List.of("missing_index", "river_job_kind", "river_job_args_index"),
                Duration.ofMillis(1))
            .serviceInterval(Duration.ofMillis(50))
            .build()
            .start();
    try {
      eventually(() -> !files(client, "river_job_args_index").equals(rebuilt));
      assertEquals(skipped, files(client, "river_job_kind"));
    } finally {
      workers.stop();
    }
    assertEquals(1, files(client, "river_job_kind_ccnew").size());
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @Test
  @Tag("postgres")
  void stoppingCancelsAnIndexBuildAndRemovesItsLeftovers() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    Assumptions.assumeTrue(client.database().dialect() == Database.Dialect.POSTGRES);
    var workers =
        workers(client)
            .reindex(List.of("river_job_kind"), Duration.ofMillis(1))
            .serviceInterval(Duration.ofMillis(50))
            .build();
    try (var blocker = client.database().connection()) {
      // A concurrent build waits for writers of the table once its new index exists.
      blocker.setAutoCommit(false);
      try (var statement = blocker.createStatement()) {
        statement.execute(
            "LOCK TABLE " + client.database().prefix() + "river_job IN ROW EXCLUSIVE MODE");
      }
      var run = workers.start();
      try {
        eventually(() -> !files(client, "river_job_kind_ccnew").isEmpty());
        eventually(() -> building(client));
        var stopped = CompletableFuture.runAsync(run::stop);
        eventually(() -> !building(client));
        blocker.rollback();
        stopped.get(10, TimeUnit.SECONDS);
      } finally {
        blocker.rollback();
        run.stopAndCancel();
      }
    }
    assertEquals(List.of(), files(client, "river_job_kind_ccnew"));
    assertEquals(1, files(client, "river_job_kind").size());
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @Test
  @Tag("postgres")
  void indexBuildsTimeOut() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    Assumptions.assumeTrue(client.database().dialect() == Database.Dialect.POSTGRES);
    var failed = new CompletableFuture<Throwable>();
    var workers =
        workers(client)
            .reindex(List.of("river_job_kind"), Duration.ofMillis(1))
            .reindexTimeout(Duration.ofMillis(500))
            .serviceInterval(Duration.ofMillis(50))
            .errorHandler(failed::complete)
            .build();
    try (var blocker = client.database().connection()) {
      // A concurrent build waits for writers of the table once its new index exists.
      blocker.setAutoCommit(false);
      try (var statement = blocker.createStatement()) {
        statement.execute(
            "LOCK TABLE " + client.database().prefix() + "river_job IN ROW EXCLUSIVE MODE");
      }
      var run = workers.start();
      try {
        var error = failed.get(10, TimeUnit.SECONDS);
        assertEquals("Reindexing river_job_kind failed", error.getMessage());
        assertEquals("57014", ((SQLException) error.getCause()).getSQLState());
        assertTrue(!building(client));
      } finally {
        blocker.rollback();
        run.stopAndCancel();
      }
    }
    // Kept so that later runs skip an index that can't be built in time.
    assertEquals(1, files(client, "river_job_kind_ccnew").size());
  }

  @Test
  void rebuildsConfiguredIndexes() throws Exception {
    var queries = new LinkedBlockingQueue<String>();
    var client =
        new Client(
            TestDatabase.observeQueries(
                databases.open(directory.resolve("river.db")), queries::add));
    var workers =
        workers(client)
            .reindex(List.of("missing_index", "river_job_kind"), Duration.ofMillis(1))
            .serviceInterval(Duration.ofMillis(50))
            .build()
            .start();
    try {
      eventually(() -> queries.stream().filter(sql -> sql.startsWith("REINDEX")).count() >= 2);
    } finally {
      workers.stop();
    }
    assertTrue(
        queries.stream()
            .filter(sql -> sql.startsWith("REINDEX"))
            .allMatch(sql -> sql.endsWith("\"river_job_kind\"")),
        queries::toString);
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @Test
  void anIndexBuildOnSqliteHasATimeLimit() throws Exception {
    var client = new Client(TestDatabase.sqlite(directory.resolve("river.db")));
    execute(
        client,
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 300000)"
            + " INSERT INTO {schema}river_job (args, kind, max_attempts, state)"
            + " SELECT '{}', 'pending' || i, 1, 'pending' FROM n");
    var workers =
        workers(client)
            .reindex(List.of("river_job_kind"), Duration.ofMillis(1))
            .reindexTimeout(Duration.ofNanos(1))
            .serviceInterval(Duration.ofMillis(50))
            .build();
    var run = workers.start();
    try {
      eventually(() -> !errors.isEmpty());
      assertEquals("Reindexing river_job_kind failed", errors.peek().getMessage());
    } finally {
      run.stop();
    }
  }

  @Test
  void reindexTimeoutDefaultsToOneMinuteAndCanBeRemoved() {
    var builder = workers(new Client(databases.open(directory.resolve("river.db"))));
    assertEquals(Duration.ofMinutes(1), builder.reindexTimeout);
    assertEquals(null, builder.reindexTimeout(null).reindexTimeout);
    assertThrows(IllegalArgumentException.class, () -> builder.reindexTimeout(Duration.ZERO));
  }

  private static boolean building(Client client) throws Exception {
    return !select(
            client,
            "SELECT pid FROM pg_stat_activity WHERE state = 'active' AND query LIKE ?",
            "REINDEX INDEX CONCURRENTLY%" + client.database().schema() + "%")
        .isEmpty();
  }

  @Test
  @Tag("postgres")
  void indexFailuresAreReportedAfterReleasingTheConnection() throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    Assumptions.assumeTrue(database.dialect() == Database.Dialect.POSTGRES);
    var latest = new ThreadLocal<Connection>();
    var source =
        (DataSource)
            Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[] {DataSource.class},
                (proxy, method, args) -> {
                  if (!method.getName().equals("getConnection"))
                    throw new UnsupportedOperationException();
                  var connection = database.connection();
                  latest.set(connection);
                  return connection;
                });
    var client = new Client(new Database(source, database.dialect()).withSchema(database.schema()));
    // Postgres can't rebuild this kind of index concurrently.
    execute(
        client,
        "ALTER TABLE {schema}river_job ADD CONSTRAINT river_job_excluded EXCLUDE (id WITH =)");
    var released = new CompletableFuture<Boolean>();
    var workers =
        workers(client)
            .reindex(List.of("river_job_excluded"), Duration.ofMillis(1))
            .serviceInterval(Duration.ofMillis(50))
            .errorHandler(
                error -> {
                  try {
                    if (error.getMessage().startsWith("Reindexing"))
                      released.complete(latest.get().isClosed());
                  } catch (SQLException failure) {
                    released.completeExceptionally(failure);
                  }
                })
            .build()
            .start();
    try {
      assertTrue(released.get(10, TimeUnit.SECONDS));
    } finally {
      workers.stop();
    }
  }

  @Test
  void gainingLeadershipDoesNotReindexForTimesThatPassedBefore() throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    var interval = Duration.ofMillis(1500);
    var leading = new AtomicLong();
    var reindexed = new CompletableFuture<Long>();
    var client =
        new Client(
                TestDatabase.observeQueries(
                    database,
                    sql -> {
                      if (sql.contains("REINDEX")) reindexed.complete(System.nanoTime());
                    }))
            .withPilot(
                new Pilot() {
                  @Override
                  public void leadershipStarted() {
                    leading.set(System.nanoTime());
                  }
                });
    var leaderStarted = new CountDownLatch(1);
    var leader =
        workers(
                new Client(database)
                    .withPilot(
                        new Pilot() {
                          @Override
                          public void leadershipStarted() {
                            leaderStarted.countDown();
                          }
                        }))
            .build()
            .start();
    try {
      assertTrue(leaderStarted.await(5, TimeUnit.SECONDS));
      var follower =
          workers(client)
              .reindex(List.of("river_job_kind"), interval)
              .serviceInterval(Duration.ofMillis(50))
              .build()
              .start();
      try {
        Thread.sleep(interval.plusMillis(100));
        assertEquals(0, leading.get());
        leader.stop();
        long waited = reindexed.get(10, TimeUnit.SECONDS) - leading.get();
        assertTrue(waited >= interval.minusMillis(50).toNanos(), () -> "Reindexed after " + waited);
      } finally {
        follower.stop();
      }
    } finally {
      leader.stop();
    }
  }

  /** A database that fails the statements prepared from matching SQL. */
  private static Database failing(Database database, Predicate<String> matches, String state) {
    return TestDatabase.observeQueries(
        database,
        sql -> {
          if (matches.test(sql))
            throw new RiverException(
                RiverException.Code.DATABASE, "failed", new SQLException("failed", state));
        });
  }

  @Test
  void failingToCleanJobsDoesNotKeepExpiredQueues() throws Exception {
    var client =
        new Client(
            failing(
                databases.open(directory.resolve("river.db")),
                sql -> sql.contains("DELETE") && sql.contains("river_job"),
                "XX000"));
    execute(
        client,
        "INSERT INTO {schema}river_queue (created_at, metadata, name, updated_at) VALUES (?, "
            + (client.database().dialect() == Database.Dialect.POSTGRES ? "'{}'" : "jsonb('{}')")
            + ", 'inactive', ?)",
        client.database().timestamp(Instant.EPOCH),
        client.database().timestamp(Instant.EPOCH));
    var workers = workers(client).serviceInterval(Duration.ofHours(1)).build().start();
    try {
      eventually(
          () -> select(client, "SELECT name FROM {schema}river_queue").equals(List.of("default")));
    } finally {
      workers.stop();
    }
    assertEquals(1, errors.size(), errors::toString);
  }

  @Test
  @Tag("postgres")
  void rescuesFewerJobsAfterTimeouts() throws Exception {
    var searches = new AtomicInteger();
    var updates = new AtomicInteger();
    var client =
        new Client(
            failing(
                databases.open(directory.resolve("river.db")),
                sql -> {
                  // Finding jobs times out once, and then updating them twice.
                  if (sql.contains("'river:rescue_count',")) return updates.incrementAndGet() <= 2;
                  return sql.contains("AND attempted_at <")
                      && sql.contains("LIMIT")
                      && searches.incrementAndGet() == 1;
                },
                "57014"));
    Assumptions.assumeTrue(client.database().dialect() == Database.Dialect.POSTGRES);
    insertFinalized(client, "completed", BatchSize.REDUCED + 1);
    execute(
        client,
        "UPDATE {schema}river_job SET state='running', attempt=1, finalized_at=null, attempted_at=?",
        client.database().timestamp(Instant.EPOCH));
    var workers = workers(client).serviceInterval(Duration.ofMillis(50)).build().start();
    try {
      eventually(
          () -> select(client, "SELECT id FROM {schema}river_job WHERE state='running'").isEmpty());
    } finally {
      workers.stop();
    }
    assertEquals(4, updates.get(), "The jobs should take two smaller batches after three timeouts");
    assertEquals(3, errors.size(), errors::toString);
  }

  @Test
  void aJobThatCannotBeDecodedDoesNotStopRescues() throws Exception {
    // Only SQLite can store text that isn't valid JSON.
    var client = new Client(TestDatabase.sqlite(directory.resolve("river.db")));
    for (int i = 1; i <= 10; i++)
      client.insert(TYPE, "stuck", InsertOptions.builder().maxAttempts(1).build());
    execute(
        client,
        "UPDATE {schema}river_job SET state='running', attempt=1, attempted_at=?",
        client.database().timestamp(Instant.EPOCH));
    execute(client, "UPDATE {schema}river_job SET errors='not json' WHERE id=2");
    execute(client, "UPDATE {schema}river_job SET args='not json' WHERE id=3");
    execute(client, "UPDATE {schema}river_job SET args=' ' WHERE id=10");
    // This worker's timeout never ends an attempt, but it only applies if the arguments decode.
    execute(
        client, "UPDATE {schema}river_job SET kind='without_timeout' WHERE id IN (3, 4, 5, 9, 10)");
    execute(client, "UPDATE {schema}river_job SET errors='not json' WHERE id=5");
    execute(client, "UPDATE {schema}river_job SET unique_states='invalid' WHERE id=6");
    execute(client, "UPDATE {schema}river_job SET unique_states=10000000000 WHERE id=7");
    execute(client, "UPDATE {schema}river_job SET created_at='x', scheduled_at='x' WHERE id=1");
    execute(client, "UPDATE {schema}river_job SET attempted_at='0000-00-00' WHERE id=9");
    var workers =
        workers(client)
            .serviceInterval(Duration.ofHours(1))
            .worker(
                JobType.of("without_timeout", JsonNode.class),
                new Workers.Handler<>() {
                  @Override
                  public Duration timeout(Job<JsonNode> job) {
                    return Duration.ofNanos(-1);
                  }

                  @Override
                  public void work(WorkContext<JsonNode> context) {}
                })
            .build()
            .start();
    try {
      eventually(
          () ->
              select(client, "SELECT id FROM {schema}river_job WHERE state='discarded'").size()
                  == 7);
    } finally {
      workers.stop();
    }
    assertEquals(
        List.of("4", "5", "9"),
        select(client, "SELECT id FROM {schema}river_job WHERE state='running' ORDER BY id"));
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @Test
  void stoppingEndsARescueBetweenJobs() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    for (int i = 1; i <= 3; i++) client.insert(TYPE, "stuck");
    execute(
        client,
        "UPDATE {schema}river_job SET state='running', attempt=1, attempted_at=?",
        client.database().timestamp(Instant.EPOCH));
    var calls = new AtomicInteger();
    var called = new CompletableFuture<Void>();
    var resume = new CompletableFuture<Void>();
    var workers =
        workers(client)
            .queue("other", 1)
            .retryPolicy(
                ignored -> {
                  calls.incrementAndGet();
                  called.complete(null);
                  resume.join();
                  return Duration.ofDays(1);
                })
            .build()
            .start();
    try {
      called.get(5, TimeUnit.SECONDS);
      var stopped = CompletableFuture.runAsync(workers::stop);
      eventually(() -> !workers.isLeader());
      resume.complete(null);
      stopped.get(10, TimeUnit.SECONDS);
    } finally {
      resume.complete(null);
      workers.stop();
    }
    assertEquals(1, calls.get());
    assertEquals(
        3, select(client, "SELECT id FROM {schema}river_job WHERE state='running'").size());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aPilotThatCleansJobsDoesNotKeepExpiredQueues(boolean fails) throws Exception {
    var client =
        new Client(databases.open(directory.resolve("river.db")))
            .withPilot(
                new Pilot() {
                  @Override
                  public boolean clean(Client river, Instant now) {
                    if (fails) throw new IllegalStateException("Cleaning failed");
                    return true;
                  }
                });
    execute(
        client,
        "INSERT INTO {schema}river_queue (created_at, metadata, name, updated_at) VALUES (?, "
            + (client.database().dialect() == Database.Dialect.POSTGRES ? "'{}'" : "jsonb('{}')")
            + ", 'inactive', ?)",
        client.database().timestamp(Instant.EPOCH),
        client.database().timestamp(Instant.EPOCH));
    var workers = workers(client).build().start();
    try {
      eventually(
          () -> select(client, "SELECT name FROM {schema}river_queue").equals(List.of("default")));
    } finally {
      workers.stop();
    }
    assertEquals(fails, !errors.isEmpty(), errors::toString);
  }

  @Test
  void aClaimedJobThatCannotBeDecodedFreesItsWorker() throws Exception {
    // Only SQLite can store text that isn't a timestamp.
    var client = new Client(TestDatabase.sqlite(directory.resolve("river.db")));
    var malformed =
        client.insert(TYPE, "malformed", InsertOptions.builder().maxAttempts(1).build()).job();
    var healthy = client.insert(TYPE, "healthy").job();
    execute(client, "UPDATE {schema}river_job SET scheduled_at='0000-00-00' WHERE id=1");
    var run = workers(client).queue("default", 1).build().start();
    try {
      eventually(() -> client.jobs().get(healthy.id()).state() == Job.State.COMPLETED);
    } finally {
      run.stop();
    }
    assertEquals(1, malformed.id());
    execute(client, "UPDATE {schema}river_job SET scheduled_at=created_at WHERE id=1");
    assertEquals(Job.State.DISCARDED, client.jobs().get(malformed.id()).state());
  }

  @Test
  void rescuesABatchTogether() throws Exception {
    var queries = new LinkedBlockingQueue<String>();
    var client =
        new Client(
            TestDatabase.observeQueries(
                databases.open(directory.resolve("river.db")), queries::add));
    for (int i = 1; i <= 3; i++)
      client.insert(TYPE, "stuck", InsertOptions.builder().maxAttempts(i).build());
    execute(
        client,
        "UPDATE {schema}river_job SET state='running', attempt=1, attempted_at=?",
        client.database().timestamp(Instant.EPOCH));
    execute(
        client,
        "UPDATE {schema}river_job SET metadata="
            + (client.database().dialect() == Database.Dialect.POSTGRES
                ? "'{\"river:rescue_count\":4}'"
                : "jsonb('{\"river:rescue_count\":4}')")
            + " WHERE max_attempts=3");
    // A count that Go can't have stored must not prevent any rescue.
    if (client.database().dialect() == Database.Dialect.POSTGRES)
      execute(
          client,
          "UPDATE {schema}river_job SET metadata='{\"river:rescue_count\":1e20}'"
              + " WHERE max_attempts=2");
    var workers =
        workers(client)
            .queue("other", 1)
            .retention(Duration.ofDays(-1), Duration.ofDays(-1), Duration.ofDays(-1))
            .retryPolicy(ignored -> Duration.ofDays(1))
            .build();
    var run = workers.start();
    try {
      eventually(
          () -> select(client, "SELECT id FROM {schema}river_job WHERE state='running'").isEmpty());
    } finally {
      run.stop();
    }
    var jobs = client.jobs().list(JobQuery.builder().build()).jobs();
    assertEquals(3, jobs.size());
    for (var job : jobs) {
      boolean exhausted = job.maxAttempts() == 1;
      assertEquals(exhausted ? Job.State.DISCARDED : Job.State.RETRYABLE, job.state());
      assertEquals(exhausted, job.finalizedAt() != null);
      assertEquals(1, job.errors().size());
      assertEquals("Stuck job rescued by JobRescuer", job.errors().getFirst().error());
      assertEquals(
          job.maxAttempts() == 3 ? 5 : 1, job.metadata().path("river:rescue_count").asInt());
    }
    if (client.database().dialect() == Database.Dialect.POSTGRES)
      assertEquals(
          1, queries.stream().filter(sql -> sql.contains("'river:rescue_count',")).count());
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }
}
