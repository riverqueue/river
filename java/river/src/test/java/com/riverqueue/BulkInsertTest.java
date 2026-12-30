package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

class BulkInsertTest {
  private static final JobType<JsonNode> TYPE = JobType.of("bulk_insert", JsonNode.class);
  @TempDir Path directory;
  @RegisterExtension final TestDatabase databases = new TestDatabase();

  private Database database() {
    return databases.open(directory.resolve("river.db"));
  }

  private static InsertOptions.Builder queue(String name) {
    return InsertOptions.builder().queue(name);
  }

  @Test
  void aBatchUsesOneStatementAndKeepsItsOrder() {
    var statements = Collections.synchronizedList(new ArrayList<String>());
    var client = new Client(TestDatabase.observeQueries(database(), statements::add));
    var args = IntStream.range(0, 2000).mapToObj(Json::tree).toList();
    client.insert(
        TYPE, Json.object()); // The first insertion also looks up what the database can do.
    statements.clear();
    var inserted = client.insertMany(TYPE, args);
    assertEquals(args, inserted.stream().map(result -> result.job().args()).toList());
    assertEquals(2, statements.size(), "Expected an insertion and a notification: " + statements);
  }

  @Test
  void onlyExistingJobsAreDuplicates() {
    var client = new Client(database());
    var unique = InsertOptions.builder().unique(Unique.args()).build();
    var existing = client.insert(TYPE, Json.tree(2), unique).job();
    var args = Stream.of(1, 2, 3).map(Json::tree).toList();
    var results = client.insertMany(TYPE, args, unique);
    assertEquals(
        List.of(false, true, false),
        results.stream().map(Job.InsertResult::uniqueSkippedAsDuplicate).toList());
    assertEquals(existing.id(), results.get(1).job().id());
  }

  @Test
  void everyColumnIsStored() {
    var client = new Client(database());
    var args =
        Json.parse("{\"number\":12345678901234567890.123456789,\"text\":\"a\\\\b\\\"c,{}\"}");
    var metadata = Json.object().put("quote\"\\", "value, {with} 'quotes'").putNull("nothing");
    var scheduled = Instant.parse("2040-01-02T03:04:05.678Z");
    var options =
        queue("other")
            .maxAttempts(3)
            .metadata(metadata)
            .priority(4)
            .scheduledAt(scheduled)
            .tags("first", "second_tag")
            .build();
    var job = client.insertMany(TYPE, List.of(args), options).getFirst().job();
    assertEquals(args, job.args());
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

  @Test
  void repeatedUniqueKeysRejectTheWholeBatch() {
    var client = new Client(database());
    var args = List.<JsonNode>of(Json.object(), Json.object());
    var unique = InsertOptions.builder().unique(Unique.args()).build();
    var error = assertThrows(RiverException.class, () -> client.insertMany(TYPE, args, unique));
    assertEquals(RiverException.Code.REJECTED, error.code());
    assertTrue(client.jobs().list(JobQuery.all()).jobs().isEmpty());
  }

  @Test
  void invalidJobsAreRejectedBeforeMiddlewareAndHooksRun() {
    var called = new ArrayList<String>();
    HookInsertBegin hook = (connection, type, args, options) -> called.add("hook");
    JobInsertMiddleware middleware =
        (connection, submissions, next) -> {
          called.add("middleware");
          return next.call();
        };
    var client = Client.builder(database()).hooks(hook).middleware(middleware).build();
    var valid = TYPE.submission(Json.object(), InsertOptions.defaults());
    var priority = TYPE.submission(Json.object(), InsertOptions.builder().priority(5).build());
    // Array indexes can't be used as unique fields.
    var unique = InsertOptions.builder().unique(Unique.args()).build();
    var path = TYPE.uniqueBy("0").submission(Json.object(), unique);
    for (var invalid : List.of(priority, path))
      assertThrows(
          IllegalArgumentException.class, () -> client.insertMany(List.of(valid, invalid)));
    assertEquals(List.of(), called);
  }

  @Test
  void eachQueueWithAvailableJobsIsNotifiedOnce() throws Exception {
    // Postgres itself drops repeated notifications of a transaction, so this only shows on SQLite.
    var client = new Client(TestDatabase.sqlite(directory.resolve("outbox.db")));
    var later = Instant.now().plus(Duration.ofHours(1));
    client.insertMany(
        Stream.of(
                queue("one"),
                queue("two"),
                queue("one"),
                queue("pending").pending(true),
                queue("scheduled").scheduledAt(later))
            .map(options -> TYPE.submission(Json.object(), options.build()))
            .toList());
    assertEquals(List.of("one", "two"), notifiedQueues(client));
  }

  @Test
  void duplicatesDoNotNotifyTheirQueue() throws Exception {
    var client = new Client(TestDatabase.sqlite(directory.resolve("outbox.db")));
    var unique = queue("duplicate").unique(Unique.args()).build();
    client.insertMany(TYPE, List.of(Json.object()), unique);
    client.insertMany(TYPE, List.of(Json.object()), unique);
    assertEquals(List.of("duplicate"), notifiedQueues(client));
  }

  private static List<String> notifiedQueues(Client client) throws Exception {
    try (var connection = client.database().connection();
        var statement = connection.createStatement();
        var rows = statement.executeQuery("SELECT payload FROM river_notification ORDER BY id")) {
      var queues = new ArrayList<String>();
      while (rows.next()) queues.add(Json.parse(rows.getString(1)).path("queue").asString());
      return queues;
    }
  }

  @Test
  @Tag("postgres")
  void insertedJobsUseTheDatabasesClock() throws Exception {
    var client = new Client(TestDatabase.shiftClock(database(), Duration.ofHours(-1)));
    var job = client.insert(TYPE, Json.object()).job();
    var latest = Instant.now().minus(Duration.ofMinutes(59));
    assertTrue(job.createdAt().isBefore(latest), job.createdAt()::toString);
    assertTrue(job.scheduledAt().isBefore(latest), job.scheduledAt()::toString);
  }
}
