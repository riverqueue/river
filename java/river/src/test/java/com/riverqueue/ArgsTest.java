package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.core.JsonGenerator;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.SerializationContext;
import tools.jackson.databind.ValueSerializer;
import tools.jackson.databind.annotation.JsonSerialize;

class ArgsTest {
  private static final JobType<JsonNode> TYPE = JobType.of("any_json", JsonNode.class);

  /**
   * Args of every JSON type, including values that are easily stored as a different one. Every
   * River implementation tests the same list in the same order, so keep it matching the others.
   */
  private static final List<JsonNode> VALUES =
      Stream.of(
              "{\"id\":1}",
              "{}",
              "[1,\"2\"]",
              "[]",
              "3333",
              "1.5",
              "\"hello\"",
              "\"\"",
              "\"5\"",
              "\"[1]\"",
              "\"null\"",
              "\"<a> & \\u2028\"",
              "true",
              "false",
              "null",
              "{\"a\":[{\"b\":9007199254740993},null]}",
              "9007199254740993")
          .map(Json::parse)
          .toList();

  @RegisterExtension final TestDatabase databases = new TestDatabase();
  @TempDir Path directory;

  @Test
  void keepsAnyJsonValueWhenInsertingReadingAndUpdating() throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    var client = new Client(database);
    var ids = new ArrayList<Long>();
    for (var value : VALUES) {
      var job = client.insert(TYPE, value).job();
      assertEquals(value, job.args());
      ids.add(job.id());
    }
    client.insertMany(TYPE, VALUES).forEach(result -> ids.add(result.job().id()));
    // An empty list is a duplicate of an empty object, so leave it out here.
    var uniqueValues = VALUES.stream().filter(value -> !value.equals(Json.parse("[]"))).toList();
    var unique = InsertOptions.builder().unique(Unique.args()).build();
    var inserted = client.insertMany(TYPE, uniqueValues, unique);
    var duplicates = client.insertMany(TYPE, uniqueValues, unique);
    for (int i = 0; i < uniqueValues.size(); i++) {
      assertFalse(inserted.get(i).uniqueSkippedAsDuplicate());
      assertTrue(duplicates.get(i).uniqueSkippedAsDuplicate());
      assertEquals(inserted.get(i).job().id(), duplicates.get(i).job().id());
      assertEquals(uniqueValues.get(i), inserted.get(i).job().args());
      assertEquals(uniqueValues.get(i), duplicates.get(i).job().args());
      ids.add(inserted.get(i).job().id());
    }

    var expected = Stream.of(VALUES, VALUES, uniqueValues).flatMap(List::stream).toList();
    assertEquals(expected, storedArgs(database));
    var update = JobUpdateOptions.builder().output("done").build();
    for (int i = 0; i < ids.size(); i++) {
      long id = ids.get(i);
      assertEquals(expected.get(i), client.jobs().get(id).args());
      assertEquals(expected.get(i), client.jobs().update(id, update).args());
      assertEquals(expected.get(i), client.jobs().cancel(id).args());
      assertEquals(expected.get(i), client.jobs().retry(id).args());
    }
    assertEquals(
        expected, client.jobs().list(JobQuery.all()).jobs().stream().map(Job::args).toList());
    assertEquals(expected, storedArgs(database));
  }

  private static List<JsonNode> storedArgs(Database database) throws Exception {
    String args = database.dialect() == Database.Dialect.SQLITE ? "json(args)" : "args::text";
    try (var connection = database.connection();
        var statement = connection.createStatement();
        var rows =
            statement.executeQuery(
                "SELECT " + args + " FROM " + database.prefix() + "river_job ORDER BY id")) {
      var stored = new ArrayList<JsonNode>();
      while (rows.next()) stored.add(Json.parse(rows.getString(1)));
      return stored;
    }
  }

  @Test
  @SuppressWarnings("try") // Resources scope the background runtime.
  void worksAnyJsonValueIncludingOnARetryAndFromAPeriodicJob() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var worked = new LinkedBlockingQueue<JsonNode>();
    try (var workers =
        client.toBuilder()
            .queue("default", 100)
            .pollInterval(Duration.ofMillis(10))
            .retryPolicy(job -> Duration.ZERO)
            .errorHandler(error -> {})
            .worker(
                TYPE,
                context -> {
                  worked.add(context.job().args());
                  if (context.job().attempt() == 1)
                    throw new IllegalStateException("temporary failure");
                })
            .periodic(
                new PeriodicJob<>(
                    "any_json",
                    Schedule.every(Duration.ofDays(1)),
                    TYPE,
                    Json.parse("[\"periodic\"]"),
                    InsertOptions.defaults(),
                    true))
            .build()
            .start()) {
      client.insertMany(TYPE, VALUES);
      var expected = new ArrayList<String>();
      for (int attempt = 0; attempt < 2; attempt++) {
        VALUES.forEach(value -> expected.add(value.toString()));
        expected.add("[\"periodic\"]");
      }
      var actual = new ArrayList<String>();
      while (actual.size() < expected.size()) {
        var args = worked.poll(10, TimeUnit.SECONDS);
        assertNotNull(args, () -> "Worked only " + actual);
        actual.add(args.toString());
      }
      assertEquals(expected.stream().sorted().toList(), actual.stream().sorted().toList());
    }
  }

  @Test
  void hashesRawJsonAsGoEncodesIt() {
    var unique = Unique.args();
    assertEquals(
        unique.key("raw", "[1,\"a  \\u0026\"]", List.of(), Instant.EPOCH, "default", null),
        unique.key("raw", "[ 1, \"a  &\" ]", List.of(), Instant.EPOCH, "default", null));
    // Only escapes that Jackson writes are changed to match Go's.
    String raw = "\"\\u00E9\\u001F\"";
    assertEquals(
        "[" + raw + ",\"\\u001f\"]",
        Json.encodeArgs(List.of(new tools.jackson.databind.util.RawValue(raw), "\u001f")));
    assertEquals(
        "[\"\\u001f\",{\"\\u001f\":1}]",
        Json.encodeArgs(List.of(Delimiter.UNIT_SEPARATOR, new Named(1))));
  }

  enum Delimiter {
    @JsonProperty("\u001f")
    UNIT_SEPARATOR
  }

  record Named(@JsonProperty("\u001f") int value) {}

  @Test
  void serializesArgsOnceWhenInserting() throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    var client = new Client(database);
    var type = JobType.of("one_shot", Object.class);
    var unique = InsertOptions.builder().unique(Unique.args()).build();
    var expected = Json.parse("[\"a & \\u001f\",[1,2]]");
    // An iterator or a stream has nothing left to serialize the second time.
    var inserted =
        List.of(
            client.insert(type, List.of("a & \u001f", List.of(1, 2).iterator()), unique),
            client.insert(type, Stream.of("a & \u001f", Stream.of(1, 2)), unique),
            client.insertMany(type, List.of(Stream.of("b & \u001f")), unique).get(0),
            client.insertMany(type, List.of(List.of("b & \u001f").iterator()), unique).get(0));
    assertEquals(
        List.of(false, true, false, true),
        inserted.stream().map(Job.InsertResult::uniqueSkippedAsDuplicate).toList());
    assertEquals(List.of(expected, Json.parse("[\"b & \\u001f\"]")), storedArgs(database));
  }

  @Test
  void keepsTheEncodingOfObjects() {
    var raw = new tools.jackson.databind.util.RawValue("\"\\u00e9\\u001f\\u001F\"");
    for (Object args :
        List.of(
            new Spaced("\u0001"),
            new Named(1),
            Map.of("a\u001f", List.of("<\b\t\n\f\r\u000b\u001f\u007f\u2028é😀", 1.5, raw))))
      assertEquals(Json.encode(args), Json.encodeArgs(args));
  }

  record Spaced(@JsonSerialize(using = SpacedSerializer.class) String value) {}

  /** Writes text that Jackson can't represent as a tree or buffer. */
  static class SpacedSerializer extends ValueSerializer<String> {
    @Override
    public void serialize(String value, JsonGenerator generator, SerializationContext context) {
      generator.writeString(value);
      generator.writeRaw(" ");
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"plain", "5", "<a href=\"x\">&\u2028\u2029é\\\b\n\u0001\u001f\u007f\\u00AF"})
  void hashesStringsAsGoEncodesThem(String value) throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var type = JobType.of("strings", String.class);
    var job =
        client.insert(type, value, InsertOptions.builder().unique(Unique.args()).build()).job();
    String encoded =
        value.startsWith("<")
            ? "\"\\u003ca href=\\\"x\\\"\\u003e\\u0026\\u2028\\u2029é\\\\\\b\\n\\u0001\\u001f\u007f\\\\u00AF\""
            : '"' + value + '"';
    assertEquals(value, client.jobs().get(job.id(), type).args());
    assertEquals(
        HexFormat.of()
            .formatHex(
                MessageDigest.getInstance("SHA-256")
                    .digest(("&kind=strings&args=" + encoded).getBytes(StandardCharsets.UTF_8))),
        job.uniqueKey());
  }
}
