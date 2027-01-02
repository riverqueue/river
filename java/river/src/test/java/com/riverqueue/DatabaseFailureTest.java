package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import com.riverqueue.Database.Failure;
import java.nio.file.Path;
import java.sql.SQLException;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class DatabaseFailureTest {
  @TempDir Path directory;
  @RegisterExtension final TestDatabase databases = new TestDatabase();

  /** Returns how the database classifies the failure of a query. */
  private static Failure failure(Database database, String sql, Object... params) {
    var client = new Client(database);
    return database.failure(
        assertThrows(
            RiverException.class,
            () ->
                client.transaction(
                    connection -> {
                      try (var statement = Sql.prepare(connection, sql, params)) {
                        return statement.execute();
                      }
                    })));
  }

  @Test
  void malformedJsonIsRejected() {
    var database = databases.open(directory.resolve("river.db"));
    boolean postgres = database.dialect() == Database.Dialect.POSTGRES;
    assertEquals(
        Failure.REJECTED,
        failure(database, postgres ? "SELECT CAST(? AS jsonb)" : "SELECT json(?)", "{"));
  }

  @Test
  @Tag("postgres")
  void aNullCharacterIsRejected() {
    var database = databases.open(directory.resolve("river.db"));
    assertEquals(Failure.REJECTED, failure(database, "SELECT CAST(? AS jsonb)", "\"\\u0000\""));
  }

  @Test
  void aMissingTableIsNotAValuesFault() {
    var database = databases.open(directory.resolve("river.db"));
    assertEquals(Failure.OTHER, failure(database, "SELECT * FROM river_missing"));
  }

  @Test
  @Tag("postgres")
  void waitingTooLongForALockTimesOut() throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    String lock = "LOCK TABLE " + database.prefix() + "river_job";
    try (var connection = database.connection();
        var statement = connection.createStatement()) {
      connection.setAutoCommit(false);
      statement.execute(lock);
      assertEquals(
          Failure.TIMED_OUT, failure(database, "SET LOCAL lock_timeout = '10ms'; " + lock));
    }
  }

  @ParameterizedTest
  @CsvSource({
    "08006, OTHER", // connection failure
    "22021, REJECTED", // invalid byte sequence
    "23505, REJECTED", // unique violation
    "25006, OTHER", // read-only transaction
    "40P01, OTHER", // deadlock
    "42P01, OTHER", // undefined table
    "44000, REJECTED", // check option violation
    "53300, OTHER", // too many connections
    "54001, REJECTED", // JSON that's too deep
    "55P03, TIMED_OUT", // lock timeout
    "57014, TIMED_OUT", // statement timeout
    "57P01, OTHER", // server shutting down
    "P0001, REJECTED", // raised by a trigger
    ", OTHER" // the driver's own error
  })
  void postgresStatesAreClassified(String state, Failure expected) {
    var database = Database.connect("postgres://localhost/unused");
    assertEquals(expected, database.failure(new SQLException("failed", state)));
  }

  @ParameterizedTest
  @CsvSource({
    "1, malformed JSON, REJECTED",
    "1, no such table: river_job, OTHER",
    "5, database is locked, OTHER",
    "7, out of memory, OTHER",
    "18, string or blob too big, REJECTED",
    "1811, no such customer, REJECTED", // raised by a trigger
    "20, datatype mismatch, REJECTED"
  })
  void sqliteCodesAreClassified(int code, String message, Failure expected) {
    var database = Database.connect("sqlite:unused");
    assertEquals(expected, database.failure(new SQLException(message, null, code)));
  }

  @Test
  void anErrorFromElsewhereIsNotAValuesFault() {
    var database = Database.connect("sqlite:unused");
    assertEquals(Failure.OTHER, database.failure(new IllegalStateException("pilot")));
  }
}
