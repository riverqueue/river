package com.riverqueue;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ClaimTest {
  private static final JobType<String> TYPE = JobType.of("kind", String.class);
  @RegisterExtension final TestDatabase databases = new TestDatabase();
  @TempDir Path directory;

  @Test
  void claimsDueJobsInPriorityOrder() {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var now = Instant.parse("2026-01-02T03:04:05Z");
    // More urgent than every other job, but not due yet.
    insert(client, 1, now.plusSeconds(60));
    insert(client, 1, now.plusSeconds(120));
    long priority4 = insert(client, 4, now.minusSeconds(600));
    long priority3Later = insert(client, 3, now.minusSeconds(60));
    long priority3Earlier1 = insert(client, 3, now.minusSeconds(120));
    long priority3Earlier2 = insert(client, 3, now.minusSeconds(120));
    long priority2 = insert(client, 2, now.minusSeconds(1));

    for (long expected :
        List.of(priority2, priority3Earlier1, priority3Earlier2, priority3Later, priority4))
      assertEquals(List.of(expected), claim(client, "worker", 1, now));
    assertEquals(List.of(), claim(client, "worker", 10, now));
  }

  @Test
  void claimsNothingFromAPausedQueue() {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var now = Instant.parse("2026-01-02T03:04:05Z");
    long id = insert(client, 1, now.minusSeconds(1));
    execute(
        client.database(),
        "INSERT INTO "
            + client.database().prefix()
            + "river_queue (name,updated_at,paused_at) VALUES ('default',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)");
    assertEquals(List.of(), claim(client, "worker", 1, now));

    execute(
        client.database(),
        "UPDATE " + client.database().prefix() + "river_queue SET paused_at=NULL");
    assertEquals(List.of(id), claim(client, "worker", 1, now));
  }

  @Test
  void concurrentClientsClaimEachJobOnce() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var now = Instant.parse("2026-01-02T03:04:05Z");
    var expected = new HashSet<Long>();
    for (int i = 0; i < 100; i++) expected.add(insert(client, 1, now.minusSeconds(1)));

    var claimed = new ArrayList<Long>();
    try (var executor = Executors.newFixedThreadPool(4)) {
      var clients = new ArrayList<Callable<List<Long>>>();
      for (int i = 0; i < 4; i++) {
        String id = "client" + i;
        clients.add(
            () -> {
              var ids = new ArrayList<Long>();
              while (true) {
                var batch = claim(client, id, 3, now);
                if (batch.isEmpty()) return ids;
                ids.addAll(batch);
              }
            });
      }
      for (var result : executor.invokeAll(clients)) claimed.addAll(result.get());
    }
    assertEquals(expected.size(), claimed.size());
    assertEquals(expected, new HashSet<>(claimed));
  }

  // SQLite chooses plans using statistics from ANALYZE, so check without them, with current ones,
  // and with ones from before the table grew.
  @ParameterizedTest
  @ValueSource(strings = {"current", "none", "outdated"})
  void sqliteReadsABoundedNumberOfJobs(String statistics) {
    var database = TestDatabase.sqlite(directory.resolve("river.db"));
    if (statistics.equals("outdated")) {
      execute(
          database,
          """
          INSERT INTO river_job (finalized_at,kind,scheduled_at,state)
          SELECT datetime('now'),'kind',datetime('now','-' || value || ' seconds'),'completed'
          FROM json_each('[1,2,3,4,5]')""");
      execute(database, "ANALYZE");
    }
    // Completed jobs, more urgent jobs that aren't due yet, and due jobs.
    execute(
        database,
        """
        WITH RECURSIVE numbers(number) AS (SELECT 1 UNION ALL SELECT number+1 FROM numbers WHERE number<1000)
        INSERT INTO river_job (finalized_at,kind,priority,scheduled_at,state)
        SELECT datetime('now'),'kind',1,datetime('now','-1 hour'),'completed' FROM numbers
        UNION ALL SELECT NULL,'kind',1,datetime('now','+1 hour'),'available' FROM numbers
        UNION ALL SELECT NULL,'kind',2,datetime('now','-1 hour'),'available' FROM numbers""");
    if (statistics.equals("current")) execute(database, "ANALYZE");

    for (String name : List.of("claim", "claim_known")) {
      var plan = new ArrayList<String>();
      try (var connection = database.connection();
          var statement =
              prepare(
                  database,
                  connection,
                  "EXPLAIN QUERY PLAN " + Sql.query(database, name),
                  "worker",
                  10,
                  Instant.now());
          var rows = statement.executeQuery()) {
        while (rows.next()) {
          String detail = rows.getString("detail");
          // Ignores sorts within subqueries, which only read one job's own values.
          if (detail.contains("river_job")
              || (rows.getInt("parent") == 0 && detail.contains("TEMP B-TREE"))) plan.add(detail);
        }
      } catch (Exception e) {
        throw new AssertionError(e);
      }
      assertEquals(
          List.of(
              "SEARCH river_job USING INDEX river_job_prioritized_fetching_index "
                  + "(state=? AND queue=? AND priority=? AND scheduled_at<?)"),
          plan);
    }
  }

  private static List<Long> claim(Client client, String clientId, int max, Instant now) {
    return client.transaction(
        connection -> {
          var ids = new ArrayList<Long>();
          try (var statement =
                  prepare(
                      client.database(),
                      connection,
                      Sql.query(client.database(), "claim"),
                      clientId,
                      max,
                      now);
              var rows = statement.executeQuery()) {
            while (rows.next()) {
              var job = client.read(rows);
              assertEquals(1, job.attempt());
              assertEquals(List.of(clientId), job.attemptedBy());
              assertTrue(job.state() == Job.State.RUNNING);
              ids.add(job.id());
            }
          }
          return ids;
        });
  }

  private static void execute(Database database, String sql) {
    try (var connection = database.connection();
        var statement = connection.createStatement()) {
      statement.execute(sql);
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  private static long insert(Client client, int priority, Instant scheduledAt) {
    long id =
        client.insert(TYPE, "args", InsertOptions.builder().priority(priority).build()).job().id();
    client.transaction(
        connection -> {
          try (var statement =
              Sql.prepare(
                  connection,
                  "UPDATE "
                      + client.database().prefix()
                      + "river_job SET scheduled_at=? WHERE id=?",
                  client.database().timestamp(scheduledAt),
                  id)) {
            assertEquals(1, statement.executeUpdate());
          }
          return null;
        });
    return id;
  }

  private static PreparedStatement prepare(
      Database database, Connection connection, String sql, String clientId, int max, Instant now)
      throws Exception {
    return Sql.prepareNamed(
        connection,
        sql,
        Sql.param("client_id", clientId),
        Sql.param("kinds", "[\"kind\"]"),
        Sql.param("max", max),
        Sql.param("now", database.timestamp(now)),
        Sql.param("queue", "default"));
  }
}
