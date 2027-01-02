package com.riverqueue;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.Collection;
import java.util.Properties;
import java.util.stream.Stream;
import javax.sql.DataSource;

/** JDBC integration; applications may supply their existing connection pool. */
public final class Database {
  private final Connector connector;
  private final Dialect dialect;
  private final String schema;
  private volatile Capabilities capabilities;

  public Database(DataSource source, Dialect dialect) {
    this(source::getConnection, dialect, "");
  }

  private Database(Connector connector, Dialect dialect, String schema) {
    this.connector = connector;
    this.dialect = dialect;
    this.schema = schema;
    if (!schema.isEmpty() && !schema.matches("[a-zA-Z_][a-zA-Z0-9_]{0,45}"))
      throw new IllegalArgumentException("Invalid schema name");
    if (dialect == Dialect.SQLITE && !schema.isEmpty())
      throw new IllegalArgumentException("SQLite does not support custom schemas");
  }

  public static Database connect(String url) {
    return connect(url, "river-java");
  }

  public static Database connect(String url, String applicationName) {
    if (url.startsWith("sqlite:") || url.startsWith("jdbc:sqlite:")) {
      String jdbc;
      if (url.startsWith("jdbc:")) jdbc = url;
      else {
        String path = url.substring("sqlite:".length());
        jdbc = "jdbc:sqlite:" + (path.startsWith("//") ? path.substring(2) : path);
      }
      return new Database(() -> DriverManager.getConnection(jdbc), Dialect.SQLITE, "");
    }
    String jdbc;
    var properties = new Properties();
    properties.setProperty("ApplicationName", applicationName);
    properties.setProperty("user", System.getProperty("user.name"));
    if (url.startsWith("jdbc:")) jdbc = url;
    else {
      URI uri = URI.create(url);
      if (uri.getRawUserInfo() != null) {
        // URI credentials use percent encoding; URLDecoder otherwise turns literal '+' into spaces.
        String[] auth = uri.getRawUserInfo().replace("+", "%2B").split(":", 2);
        properties.setProperty("user", URLDecoder.decode(auth[0], StandardCharsets.UTF_8));
        if (auth.length > 1)
          properties.setProperty("password", URLDecoder.decode(auth[1], StandardCharsets.UTF_8));
      }
      jdbc =
          "jdbc:postgresql://"
              + uri.getHost()
              + (uri.getPort() < 0 ? "" : ":" + uri.getPort())
              + uri.getRawPath()
              + (uri.getRawQuery() == null ? "" : "?" + uri.getRawQuery());
    }
    String target = jdbc;
    return new Database(
        () -> DriverManager.getConnection(target, properties), Dialect.POSTGRES, "");
  }

  public Connection connection() throws SQLException {
    var connection = connector.open();
    try {
      if (dialect == Dialect.SQLITE) {
        try (var statement = connection.createStatement()) {
          statement.execute("PRAGMA busy_timeout=5000");
          statement.execute("PRAGMA foreign_keys=ON");
          // Changing journal mode can return BUSY immediately despite busy_timeout when two
          // processes open a fresh database. Retry initialization within the same five-second
          // limit.
          long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(5);
          while (true) {
            try {
              try (var rows = statement.executeQuery("PRAGMA journal_mode")) {
                if (rows.next() && rows.getString(1).equalsIgnoreCase("wal")) break;
              }
              statement.execute("PRAGMA journal_mode=WAL");
              break;
            } catch (SQLException error) {
              if ((error.getErrorCode() != 5 && error.getErrorCode() != 6)
                  || System.nanoTime() >= deadline) throw error;
              try {
                Thread.sleep(25);
              } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new SQLException("Interrupted configuring SQLite journal mode", interrupted);
              }
            }
          }
        }
      }
      return connection;
    } catch (SQLException error) {
      connection.close();
      throw error;
    }
  }

  public Dialect dialect() {
    return dialect;
  }

  public String schema() {
    return schema;
  }

  boolean supportsNotifications(Connection connection) throws SQLException {
    return dialect == Dialect.SQLITE || capabilities(connection).notifications();
  }

  boolean usesUniqueNonce(Connection connection) throws SQLException {
    return dialect == Dialect.SQLITE || capabilities(connection).uniqueNonce();
  }

  private Capabilities capabilities(Connection connection) throws SQLException {
    var detected = capabilities;
    if (detected == null)
      try (var statement = Sql.prepare(connection, Sql.query(this, "database_version"));
          var rows = statement.executeQuery()) {
        rows.next();
        String version = rows.getString(1).toLowerCase(java.util.Locale.ROOT);
        boolean yugabyte = version.contains("yugabyte") || version.contains("-yb");
        detected = new Capabilities(!yugabyte || rows.getBoolean(2), yugabyte);
        capabilities = detected;
      }
    return detected;
  }

  public Database withSchema(String name) {
    return new Database(connector, dialect, name);
  }

  /** The schema as queries expect it: null selects the connection's current schema. */
  String schemaParam() {
    return schema.isEmpty() ? null : schema;
  }

  String prefix() {
    return schema.isEmpty() ? "" : '"' + schema + "\".";
  }

  /**
   * Formats a list parameter the way each dialect's queries expect it: a native array of the given
   * element type on Postgres, or a JSON array on SQLite. Values may include nulls and instants.
   */
  Object array(String type, Collection<?> values) {
    var elements =
        values.stream()
            .map(value -> value instanceof Instant instant ? timestamp(instant) : value)
            .toArray();
    return dialect == Dialect.POSTGRES
        ? new Sql.PostgresArray(type, elements)
        : Json.encode(elements);
  }

  /**
   * Cancels a statement that runs longer than the timeout, or never if it's null. SQLite has no
   * equivalent: its driver would change how long the connection waits for locks instead.
   */
  void limit(Statement statement, Duration timeout) throws SQLException {
    if (timeout != null && dialect == Dialect.POSTGRES)
      statement.setQueryTimeout((int) timeout.toSeconds());
  }

  /** Classifies the error of a failed statement, which may be wrapped in others. */
  Failure failure(Throwable error) {
    for (; error != null; error = error.getCause())
      if (error instanceof SQLException sql)
        return dialect == Dialect.POSTGRES ? postgresFailure(sql) : sqliteFailure(sql);
    return Failure.OTHER;
  }

  private static Failure postgresFailure(SQLException error) {
    String state = error.getSQLState();
    if (state == null) return Failure.OTHER;
    // Lock not available, and query canceled.
    if (state.equals("55P03") || state.equals("57014")) return Failure.TIMED_OUT;
    // Classes for data, constraints, check options, program limits such as the depth of JSON, and
    // errors that a trigger or function raised.
    return Stream.of("22", "23", "44", "54", "P0").anyMatch(state::startsWith)
        ? Failure.REJECTED
        : Failure.OTHER;
  }

  private static Failure sqliteFailure(SQLException error) {
    return switch (error.getErrorCode() & 0xff) {
      // ERROR is the code for malformed JSON, but also for a missing table or column.
      case 1 ->
          error.getMessage() != null && error.getMessage().contains("no such ")
              ? Failure.OTHER
              : Failure.REJECTED;
      case 18, 19, 20 -> Failure.REJECTED; // TOOBIG, CONSTRAINT, and MISMATCH.
      default -> Failure.OTHER;
    };
  }

  /** Formats a duration the way each dialect's queries expect it. */
  Object interval(Duration value) {
    double seconds = value.toNanos() / 1e9;
    return dialect == Dialect.POSTGRES
        ? seconds
        : String.format(java.util.Locale.ROOT, "%.3f seconds", seconds);
  }

  Object timestamp(Instant value) {
    if (value == null) return null;
    if (dialect == Dialect.POSTGRES)
      return OffsetDateTime.ofInstant(value.truncatedTo(ChronoUnit.MICROS), ZoneOffset.UTC);
    value = value.plusNanos(500000).truncatedTo(ChronoUnit.MILLIS);
    return DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSS")
        .withZone(ZoneOffset.UTC)
        .format(value);
  }

  public static Instant instant(String value) {
    if (value == null) return null;
    String normalized = value.replace(' ', 'T');
    if (!normalized.endsWith("Z")
        && !normalized.substring(10).contains("+")
        && !normalized.substring(10).contains("-")) normalized += "Z";
    if (normalized.matches(".*[+-][0-9]{2}$")) normalized += ":00";
    return OffsetDateTime.parse(normalized).toInstant();
  }

  private record Capabilities(boolean notifications, boolean uniqueNonce) {}

  @FunctionalInterface
  private interface Connector {
    Connection open() throws SQLException;
  }

  public enum Dialect {
    POSTGRES,
    SQLITE
  }

  /** What made a statement fail. */
  enum Failure {
    /** The database rejected a value, such as a null character, and would do so again. */
    REJECTED,
    /** A statement or lock timeout, which may be due to one locked row, and is temporary. */
    TIMED_OUT,
    /** Anything else would affect other statements too, such as a lost connection. */
    OTHER
  }
}
