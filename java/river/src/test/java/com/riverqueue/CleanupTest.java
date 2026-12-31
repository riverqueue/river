package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

class CleanupTest {
  private static final JobType<String> TYPE = JobType.of("cleanup_test", String.class);
  @TempDir Path directory;
  @RegisterExtension final TestDatabase databases = new TestDatabase();

  @Test
  @Tag("postgres")
  void driverKeepsJobRetriedDuringDelete() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    assumeTrue(client.database().dialect() == Database.Dialect.POSTGRES);
    var expired = insertExpired(client);
    var retried = insertExpired(client);
    try (var connection = client.database().connection()) {
      connection.setAutoCommit(false);
      client.jobs().retry(connection, retried);
      var deleting =
          CompletableFuture.supplyAsync(
              () ->
                  client.transaction(
                      c ->
                          client.driver().deleteFinalized(c, Instant.now(), 100, List.of(), null)));
      // The delete skips the locked job instead of waiting for the retry to commit.
      assertEquals(1, deleting.get(10, TimeUnit.SECONDS));
      connection.commit();
    }
    assertFalse(exists(client, "job", "id", expired));
    assertEquals(Job.State.AVAILABLE, client.jobs().get(retried).state());
  }

  @Test
  @Tag("postgres")
  @SuppressWarnings("try") // The workers only run maintenance in the background.
  void maintenanceKeepsJobRetriedDuringDelete() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    assumeTrue(client.database().dialect() == Database.Dialect.POSTGRES);
    var expired = insertExpired(client);
    var retried = insertExpired(client);
    try (var connection = client.database().connection()) {
      connection.setAutoCommit(false);
      client.jobs().retry(connection, retried);
      try (var workers = startMaintenance(client)) {
        // The delete skips the locked job instead of waiting for the retry to commit.
        waitUntil(() -> !exists(client, "job", "id", expired));
        connection.commit();
      }
    }
    assertEquals(Job.State.AVAILABLE, client.jobs().get(retried).state());
  }

  @Test
  @Tag("postgres")
  @SuppressWarnings("try") // The workers only run maintenance in the background.
  void maintenanceKeepsQueueUpdatedDuringDelete() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    assumeTrue(client.database().dialect() == Database.Dialect.POSTGRES);
    var twoDaysAgo = client.database().timestamp(Instant.now().minus(Duration.ofDays(2)));
    for (var name : List.of("expired", "updated"))
      execute(
          client,
          "INSERT INTO {schema}river_queue (name, updated_at) VALUES (?, ?)",
          name,
          twoDaysAgo);
    try (var connection = client.database().connection()) {
      connection.setAutoCommit(false);
      update(
          connection,
          client,
          "UPDATE {schema}river_queue SET updated_at = now() WHERE name = 'updated'");
      try (var workers = startMaintenance(client)) {
        // A delete that waits for the update must see it commit partway through.
        waitUntil(() -> !exists(client, "queue", "name", "expired") || blocks(client, connection));
        connection.commit();
        waitUntil(() -> !exists(client, "queue", "name", "expired"));
      }
    }
    assertTrue(exists(client, "queue", "name", "updated"));
  }

  private static RunHandle startMaintenance(Client client) {
    return client.toBuilder()
        .queue("other", 1)
        .pollOnly(true)
        .serviceInterval(Duration.ofMillis(50))
        .stopTimeout(Duration.ofSeconds(5))
        .worker(TYPE, context -> fail("Wrong queue"))
        .build()
        .start();
  }

  private static long insertExpired(Client client) {
    var id = client.insert(TYPE, "expired").job().id();
    execute(
        client,
        "UPDATE {schema}river_job SET state = 'completed', finalized_at = ? WHERE id = ?",
        client.database().timestamp(Instant.now().minus(Duration.ofDays(2))),
        id);
    return id;
  }

  /** Whether another connection is waiting for a lock held by this one. */
  private static boolean blocks(Client client, Connection connection) throws SQLException {
    int pid;
    try (var statement = connection.createStatement();
        var rows = statement.executeQuery("SELECT pg_backend_pid()")) {
      assertTrue(rows.next());
      pid = rows.getInt(1);
    }
    return any(
        client, "SELECT 1 FROM pg_stat_activity WHERE ?::int = ANY(pg_blocking_pids(pid))", pid);
  }

  private static boolean exists(Client client, String table, String column, Object value)
      throws SQLException {
    return any(client, "SELECT 1 FROM {schema}river_" + table + " WHERE " + column + " = ?", value);
  }

  private static boolean any(Client client, String sql, Object... params) throws SQLException {
    try (var connection = client.database().connection();
        var statement =
            Sql.prepare(connection, sql.replace("{schema}", client.database().prefix()), params);
        var rows = statement.executeQuery()) {
      return rows.next();
    }
  }

  private static void execute(Client client, String sql, Object... params) {
    client.transaction(
        connection -> {
          update(connection, client, sql, params);
          return null;
        });
  }

  private static void update(Connection connection, Client client, String sql, Object... params)
      throws SQLException {
    try (var statement =
        Sql.prepare(connection, sql.replace("{schema}", client.database().prefix()), params)) {
      assertEquals(1, statement.executeUpdate());
    }
  }

  private interface Condition {
    boolean met() throws Exception;
  }

  private static void waitUntil(Condition condition) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!condition.met()) {
      assertTrue(System.nanoTime() < deadline, "Condition not met in time");
      Thread.sleep(10);
    }
  }
}
