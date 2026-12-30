package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;

class BulkInsertTest {
  private static final JobType<JsonNode> TYPE = JobType.of("bulk_insert", JsonNode.class);
  @TempDir Path directory;
  @RegisterExtension final TestDatabase databases = new TestDatabase();

  private static Client.Submission<JsonNode> submission(Object args, InsertOptions options) {
    return TYPE.submission(Json.tree(args), options);
  }

  private static InsertOptions unique() {
    return InsertOptions.builder().unique(Unique.args()).build();
  }

  private static InsertOptions unique(String queue) {
    return InsertOptions.builder().queue(queue).unique(Unique.args()).build();
  }

  @Test
  void largeBatchesUseOneStatementAndKeepTheirOrder() throws Exception {
    var statements = Collections.synchronizedList(new ArrayList<String>());
    var client =
        new Client(
            TestDatabase.observeQueries(
                databases.open(directory.resolve("river.db")),
                sql -> {
                  if (sql.contains("INSERT INTO") || sql.contains("pg_notify")) statements.add(sql);
                }));
    int jobs = 2000;
    var existing =
        client.insertMany(
            IntStream.range(0, 10)
                .mapToObj(i -> submission(Map.of("n", i * 7), unique()))
                .toList());
    statements.clear();
    var results =
        client.insertMany(
            IntStream.range(0, jobs)
                .mapToObj(
                    i ->
                        submission(
                            Map.of("n", i),
                            i % 2 == 0 || i < 64
                                ? unique()
                                : InsertOptions.builder().queue("odd").build()))
                .toList());
    assertEquals(2, statements.size(), () -> String.join("\n\n", statements));
    assertEquals(jobs, results.size());
    for (int i = 0; i < jobs; i++) {
      var result = results.get(i);
      assertEquals(i, result.job().args().path("n").asInt());
      assertEquals(i < 64 && i % 7 == 0, result.uniqueSkippedAsDuplicate(), "job " + i);
      if (result.uniqueSkippedAsDuplicate())
        assertEquals(existing.get(i / 7).job().id(), result.job().id());
    }
    assertEquals(jobs, results.stream().map(result -> result.job().id()).distinct().count());
    if (client.database().dialect() == Database.Dialect.SQLITE)
      assertEquals(
          jobs,
          results.stream()
              .map(result -> result.job().metadata().path(Protocol.METADATA_UNIQUE_NONCE))
              .distinct()
              .count());
  }

  @Test
  void everyColumnIsStored() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var scheduled = Instant.parse("2040-01-02T03:04:05.678Z");
    var metadata = Json.object().put("quote\"\\", "value, {with} 'quotes'").putNull("nothing");
    var exact =
        Json.parse("{\"number\":12345678901234567890.123456789,\"text\":\"a\\\\b\\\"c,{}\"}");
    var values = new ArrayList<Object>(List.of("text", 1.5, true, List.of(1, "two"), exact));
    values.add(null);
    var options =
        InsertOptions.builder()
            .maxAttempts(3)
            .metadata(metadata)
            .priority(4)
            .queue("other")
            .scheduledAt(scheduled)
            .tags("first", "second_tag")
            .build();
    var submissions = new ArrayList<Client.Submission<?>>();
    for (var value : values) submissions.add(submission(value, options));
    submissions.add(submission(Map.of(), InsertOptions.builder().pending(true).build()));
    var inserted = client.insertMany(submissions);
    for (int i = 0; i < values.size(); i++) {
      var job = client.jobs().get(inserted.get(i).job().id());
      assertEquals(Json.parse(Json.encode(values.get(i))), job.args());
      assertEquals(3, job.maxAttempts());
      assertEquals("value, {with} 'quotes'", job.metadata().path("quote\"\\").asString());
      assertTrue(job.metadata().path("nothing").isNull());
      assertEquals(4, job.priority());
      assertEquals("other", job.queue());
      assertEquals(scheduled, job.scheduledAt());
      assertEquals(Job.State.SCHEDULED, job.state());
      assertEquals(List.of("first", "second_tag"), job.tags());
      assertNull(job.uniqueKey());
    }
    var pending = client.jobs().get(inserted.getLast().job().id());
    assertEquals(Job.State.PENDING, pending.state());
    assertEquals(List.of(), pending.tags());
  }

  @Test
  void repeatedUniqueKeysRejectTheWholeBatch() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var error =
        assertThrows(
            RiverException.class,
            () ->
                client.insertMany(
                    List.of(submission(Map.of(), unique()), submission(Map.of(), unique()))));
    assertEquals(RiverException.Code.REJECTED, error.code());
    assertTrue(client.jobs().list(JobQuery.all()).jobs().isEmpty());
  }

  @Test
  void invalidJobsAreRejectedBeforeAnyHookRuns() throws Exception {
    var called = new ArrayList<Object>();
    HookInsertBegin hook = (connection, type, args, options) -> called.add(args);
    JobInsertMiddleware middleware =
        (connection, submissions, next) -> {
          called.add(submissions);
          return next.call();
        };
    var client =
        Client.builder(databases.open(directory.resolve("river.db")))
            .hooks(hook)
            .middleware(middleware)
            .build();
    var priority = InsertOptions.builder().priority(5).build();
    // Array indexes can't be used as unique fields.
    var path = TYPE.uniqueBy("0").submission(Json.object(), unique());
    for (var invalid : List.of(submission(Map.of(), priority), path)) {
      assertThrows(
          RuntimeException.class,
          () ->
              client.insertMany(List.of(submission(Map.of(), InsertOptions.defaults()), invalid)));
      assertThrows(
          RuntimeException.class,
          () -> client.insert(invalid.type(), invalid.args(), invalid.options()));
    }
    var unserializable =
        JobType.of("bulk_insert", Object.class)
            .submission(
                new Object() {
                  @SuppressWarnings("unused")
                  public String getValue() {
                    throw new IllegalStateException("Can't be encoded");
                  }
                },
                InsertOptions.defaults());
    assertThrows(
        RuntimeException.class,
        () ->
            client.insertMany(
                List.of(submission(Map.of(), InsertOptions.defaults()), unserializable)));
    assertTrue(called.isEmpty());
    assertTrue(client.jobs().list(JobQuery.all()).jobs().isEmpty());
  }

  @Test
  void eachQueueWithAvailableJobsIsNotifiedOnce() throws Exception {
    // Postgres itself drops repeated notifications of a transaction, so this only shows on SQLite.
    var database = TestDatabase.sqlite(directory.resolve("outbox.db"));
    var client = new Client(database);
    client.insert(TYPE, Json.object(), unique("duplicate"));
    client.transaction(
        connection -> {
          try (var statement = connection.createStatement()) {
            return statement.executeUpdate("DELETE FROM river_notification");
          }
        });
    var later = Instant.now().plus(Duration.ofHours(1));
    client.insertMany(
        List.of(
            submission(Map.of(), InsertOptions.builder().queue("one").build()),
            submission(Map.of(), InsertOptions.builder().queue("two").build()),
            submission(Map.of(), InsertOptions.builder().queue("one").build()),
            submission(Map.of(), unique("duplicate")),
            submission(Map.of(), InsertOptions.builder().queue("pending").pending(true).build()),
            submission(
                Map.of(), InsertOptions.builder().queue("scheduled").scheduledAt(later).build())));
    var queues =
        client.transaction(
            connection -> {
              var result = new ArrayList<String>();
              try (var statement = connection.createStatement();
                  var rows = statement.executeQuery("SELECT payload FROM river_notification")) {
                while (rows.next())
                  result.add(Json.parse(rows.getString(1)).path("queue").asString());
              }
              return result;
            });
    Collections.sort(queues);
    assertEquals(List.of("one", "two"), queues);
  }

  @ParameterizedTest
  @Tag("postgres")
  @ValueSource(longs = {-3600, 3600})
  void insertedJobsUseTheDatabasesClock(long offset) throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    var client = new Client(TestDatabase.shiftClock(database, Duration.ofSeconds(offset)));
    var job = client.insert(TYPE, Json.object()).job();
    var expected = Instant.now().plusSeconds(offset);
    for (var time : List.of(job.createdAt(), job.scheduledAt()))
      assertTrue(Duration.between(expected, time).abs().compareTo(Duration.ofMinutes(1)) < 0);
  }
}
