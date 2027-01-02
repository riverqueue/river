package com.riverqueue;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.Consumer;
import javax.sql.DataSource;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/** Isolates each test in a SQLite file or a Postgres schema owned by that test. */
final class TestDatabase implements AfterEachCallback {
  private final List<Database> databases = new ArrayList<>();

  @Override
  public void afterEach(ExtensionContext context) throws Exception {
    for (var database : databases)
      try (var connection = database.connection();
          var statement = connection.createStatement()) {
        statement.execute("DROP SCHEMA IF EXISTS \"" + database.schema() + "\" CASCADE");
      }
  }

  Database open(Path file) {
    String url = System.getenv("RIVER_TEST_DATABASE_URL");
    String backend = System.getProperty("river.test.database", url == null ? "sqlite" : "postgres");
    if (backend.equals("sqlite")) return sqlite(file);
    if (!backend.equals("postgres"))
      throw new IllegalArgumentException("Unknown test backend: " + backend);
    if (url == null || url.isBlank())
      throw new IllegalStateException("RIVER_TEST_DATABASE_URL is required for Postgres tests");
    var database =
        Database.connect(url).withSchema("java_" + UUID.randomUUID().toString().replace("-", ""));
    if (database.dialect() != Database.Dialect.POSTGRES)
      throw new IllegalArgumentException("RIVER_TEST_DATABASE_URL must select Postgres");
    databases.add(database);
    new Migrator(database).migrate();
    return database;
  }

  /**
   * Shifts the database's {@code now()} without affecting this process, as when a client runs on a
   * machine whose clock is wrong. A negative offset makes the client's clock look fast. This is
   * only possible on Postgres; a SQLite database always shares its clients' clock.
   */
  static Database shiftClock(Database database, Duration offset) throws Exception {
    Assumptions.assumeTrue(database.dialect() == Database.Dialect.POSTGRES);
    String schema = database.prefix();
    try (var connection = database.connection();
        var statement = connection.createStatement()) {
      statement.execute(
          "CREATE FUNCTION "
              + schema
              + "now() RETURNS timestamptz LANGUAGE sql STABLE AS 'SELECT pg_catalog.now() + "
              + "make_interval(secs => "
              + offset.toSeconds()
              + ")'");
    }
    var source =
        (DataSource)
            Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[] {DataSource.class},
                (proxy, method, args) -> {
                  if (!method.getName().equals("getConnection"))
                    throw new UnsupportedOperationException();
                  var connection = database.connection();
                  // Postgres searches pg_catalog first unless the path names it explicitly.
                  try (var statement = connection.createStatement()) {
                    statement.execute(
                        "SET search_path TO \"" + database.schema() + "\", pg_catalog");
                  } catch (Exception error) {
                    connection.close();
                    throw error;
                  }
                  return connection;
                });
    return new Database(source, database.dialect()).withSchema(database.schema());
  }

  /** Reports the SQL of every statement prepared through the returned database. */
  static Database observeQueries(Database database, Consumer<String> observer) {
    var source =
        (DataSource)
            Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[] {DataSource.class},
                (proxy, method, args) -> {
                  if (!method.getName().equals("getConnection"))
                    throw new UnsupportedOperationException();
                  var connection = database.connection();
                  return Proxy.newProxyInstance(
                      Connection.class.getClassLoader(),
                      new Class<?>[] {Connection.class},
                      (ignored, operation, arguments) -> {
                        if (operation.getName().equals("prepareStatement"))
                          observer.accept((String) arguments[0]);
                        try {
                          return operation.invoke(connection, arguments);
                        } catch (InvocationTargetException error) {
                          throw error.getCause();
                        }
                      });
                });
    return new Database(source, database.dialect()).withSchema(database.schema());
  }

  /**
   * Changes a job with SQL such as {@code state = 'running'}. The transaction is left open, which
   * keeps the job locked until the caller commits it.
   */
  static Connection changeJob(Client client, long id, String assignments) throws SQLException {
    var connection = client.database().connection();
    connection.setAutoCommit(false);
    try (var statement = connection.createStatement()) {
      String table = client.database().prefix() + "river_job";
      String sql = "UPDATE " + table + " SET " + assignments + " WHERE id = " + id;
      Assertions.assertEquals(1, statement.executeUpdate(sql));
    }
    return connection;
  }

  /** Changes a job with SQL and commits it. */
  static void updateJob(Client client, long id, String assignments) throws SQLException {
    try (var connection = changeJob(client, id, assignments)) {
      connection.commit();
    }
  }

  /** Prepares a query that claims jobs as another client would. */
  static PreparedStatement claim(
      Connection connection, Database database, Object now, String clientId, String queue, int max)
      throws SQLException {
    return Sql.prepareNamed(
        connection,
        Sql.query(database, "JobGetAvailable"),
        Sql.param("attempted_by", clientId),
        Sql.param("kind", null),
        Sql.param("kind_filter", false),
        Sql.param("max_attempted_by", 100),
        Sql.param("max_to_lock", max),
        Sql.param("now", now),
        Sql.param("queue", queue));
  }

  static Database sqlite(Path file) {
    var database = Database.connect("jdbc:sqlite:" + file);
    new Migrator(database).migrate();
    return database;
  }
}
