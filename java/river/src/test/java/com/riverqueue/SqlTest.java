package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

class SqlTest {
  @TempDir Path directory;
  @RegisterExtension final TestDatabase databases = new TestDatabase();

  @Test
  void bindsNamedParametersAtEveryPosition() throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    try (var connection = database.connection();
        var statement =
            Sql.prepareNamed(
                connection,
                """
                -- A comment's @second and ? are not parameters.
                /* Nor are @third
                   and ? here. */
                SELECT cast(@first AS text), 'it''s @second', cast(@second AS text),
                  cast(@first AS text)
                """,
                Sql.param("first", "a"),
                Sql.param("second", null),
                Sql.param("unused", "c"));
        var rows = statement.executeQuery()) {
      assertTrue(rows.next());
      assertEquals("a", rows.getString(1));
      assertEquals("it's @second", rows.getString(2));
      assertNull(rows.getString(3));
      assertEquals("a", rows.getString(4));
    }
  }

  @Test
  void rejectsMissingNamedParameters() throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    try (var connection = database.connection()) {
      var error =
          assertThrows(
              IllegalArgumentException.class,
              () -> Sql.prepareNamed(connection, "SELECT @first", Sql.param("second", 1)));
      assertEquals("Missing query parameter: first", error.getMessage());
    }
  }
}
