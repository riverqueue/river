package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.PGConnection;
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

  @Test
  void hooksCannotChangeReinsertedArguments() throws Exception {
    HookInsertBegin hook =
        (connection, type, args, options) ->
            ((tools.jackson.databind.node.ObjectNode) args).put("changed", true);
    var client = Client.builder(databases.open(directory.resolve("river.db"))).hooks(hook).build();
    var original = new Client(client.database()).insert(TYPE, Json.object(), unique()).job();
    var reinserted =
        client.transaction(
            connection -> {
              try (var statement =
                  Sql.prepare(
                      connection,
                      "DELETE FROM " + client.database().prefix() + "river_job WHERE id=?",
                      original.id())) {
                statement.executeUpdate();
              }
              return client.driver().reinsert(connection, original).job();
            });
    assertEquals(Json.object(), reinserted.args());
    assertEquals(original.uniqueKey(), reinserted.uniqueKey());
  }

  @Test
  void argumentsAreEncodedOnce() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var type = JobType.of("bulk_insert", Object.class);
    for (boolean batch : List.of(false, true)) {
      var encoded = new AtomicInteger();
      var args =
          new Object() {
            @SuppressWarnings("unused")
            public int getEncoded() {
              return encoded.incrementAndGet();
            }

            @SuppressWarnings("unused")
            public boolean isBatch() {
              return batch;
            }
          };
      var result =
          batch
              ? client.insertMany(List.of(type.submission(args, unique()))).getFirst()
              : client.insert(type, args, unique());
      assertEquals(1, encoded.get());
      assertEquals(1, client.jobs().get(result.job().id()).args().path("encoded").asInt());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"insert", "insertMany", "reinsert"})
  void aFailureWhileEncodingIsRolledBack(String method) throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var type = JobType.of("bulk_insert", Object.class);
    var original = client.insert(TYPE, Json.object()).job();
    var inserted = new AtomicInteger();
    client.transaction(
        connection -> {
          var args =
              new Object() {
                @SuppressWarnings("unused")
                public int getInvalid() throws Exception {
                  client.insert(connection, TYPE, Json.object());
                  inserted.incrementAndGet();
                  try (var statement = connection.createStatement()) {
                    return statement.executeUpdate("SELECT * FROM missing_table");
                  }
                }
              };
          assertThrows(
              RuntimeException.class,
              () -> {
                switch (method) {
                  case "insert" -> client.insert(connection, type, args);
                  case "insertMany" ->
                      client.insertMany(
                          connection, List.of(type.submission(args, InsertOptions.defaults())));
                  default ->
                      client
                          .driver()
                          .reinsert(
                              connection,
                              original.mapArgs(ignored -> Json.object().putPOJO("value", args)));
                }
              });
          assertEquals(1, inserted.get());
          return client.insert(connection, TYPE, Json.object());
        });
    assertEquals(2, client.jobs().list(JobQuery.all()).jobs().size());
  }

  @Test
  void middlewareSeesDatabaseErrorsFromHooks() throws Exception {
    var seen = new ArrayList<RiverException>();
    JobInsertMiddleware middleware =
        (connection, submissions, next) -> {
          try {
            return next.call();
          } catch (RiverException error) {
            seen.add(error);
            throw error;
          }
        };
    var cause = new java.sql.SQLException("failed");
    HookInsertBegin hook =
        (connection, type, args, options) -> {
          throw cause;
        };
    var client =
        Client.builder(databases.open(directory.resolve("river.db")))
            .hooks(hook)
            .middleware(middleware)
            .build();
    assertThrows(RiverException.class, () -> client.insert(TYPE, Json.object()));
    assertThrows(
        RiverException.class,
        () -> client.insertMany(List.of(submission(Map.of(), InsertOptions.defaults()))));
    assertEquals(2, seen.size());
    for (var error : seen) {
      assertEquals(RiverException.Code.DATABASE, error.code());
      assertSame(cause, error.getCause());
    }
  }

  @Test
  void slowHooksDoNotMoveJobsToALaterPeriod() throws Exception {
    var now = new java.util.concurrent.atomic.AtomicReference<Instant>();
    var clock =
        new Clock() {
          @Override
          public ZoneId getZone() {
            return ZoneOffset.UTC;
          }

          @Override
          public Clock withZone(ZoneId zone) {
            return this;
          }

          @Override
          public Instant instant() {
            return now.get();
          }
        };
    HookInsertBegin hook =
        (connection, type, args, options) -> now.set(now.get().plus(Duration.ofHours(1)));
    var client =
        Client.builder(databases.open(directory.resolve("river.db")))
            .clock(clock)
            .hooks(hook)
            .build();
    var hourly = InsertOptions.builder().unique(Unique.args().per(Duration.ofHours(1))).build();
    var start = Instant.parse("2026-01-01T11:59:00Z");
    now.set(start);
    var withoutHook = client.toBuilder().hooks().build();
    assertFalse(withoutHook.insert(TYPE, Json.object(), hourly).uniqueSkippedAsDuplicate());
    assertTrue(client.insert(TYPE, Json.object(), hourly).uniqueSkippedAsDuplicate());
    now.set(start);
    assertTrue(
        client
            .insertMany(List.of(submission(Map.of(), hourly)))
            .getFirst()
            .uniqueSkippedAsDuplicate());
    now.set(start.plus(Duration.ofHours(1)));
    assertFalse(withoutHook.insert(TYPE, Json.object(), hourly).uniqueSkippedAsDuplicate());
  }

  @Test
  void slowEncodingUsesThePeriodAfterwards() throws Exception {
    var now = new java.util.concurrent.atomic.AtomicReference<Instant>();
    var clock =
        new Clock() {
          @Override
          public ZoneId getZone() {
            return ZoneOffset.UTC;
          }

          @Override
          public Clock withZone(ZoneId zone) {
            return this;
          }

          @Override
          public Instant instant() {
            return now.get();
          }
        };
    now.set(Instant.parse("2026-01-01T11:59:00Z"));
    var encoded = new AtomicInteger();
    var args =
        new Object() {
          @SuppressWarnings("unused")
          public int getValue() {
            if (encoded.incrementAndGet() == 2) now.set(now.get().plus(Duration.ofMinutes(2)));
            return 1;
          }
        };
    var client = new Client(databases.open(directory.resolve("river.db")), clock);
    var type = JobType.of("bulk_insert", Object.class);
    var hourly = InsertOptions.builder().unique(Unique.args().per(Duration.ofHours(1))).build();
    var results =
        client.insertMany(List.of(type.submission(args, hourly), type.submission(args, hourly)));
    assertEquals(2, encoded.get());
    assertNotEquals(results.get(0).job().uniqueKey(), results.get(1).job().uniqueKey());
  }

  @Test
  void middlewareSeesDatabaseErrors() throws Exception {
    var seen = new ArrayList<RiverException.Code>();
    JobInsertMiddleware middleware =
        (connection, submissions, next) -> {
          try {
            return next.call();
          } catch (RiverException error) {
            seen.add(error.code());
            throw error;
          }
        };
    var database = databases.open(directory.resolve("river.db"));
    var client = Client.builder(database).middleware(middleware).build();
    client.transaction(
        connection -> {
          try (var statement = connection.createStatement()) {
            statement.execute("ALTER TABLE " + database.prefix() + "river_job RENAME TO hidden");
          }
          return null;
        });
    assertThrows(RiverException.class, () -> client.insert(TYPE, Json.object()));
    assertEquals(List.of(RiverException.Code.DATABASE), seen);
  }

  @Test
  void aConfiguredClockIsReadOncePerJob() throws Exception {
    var reads = new AtomicInteger();
    var clock =
        new Clock() {
          @Override
          public ZoneId getZone() {
            return ZoneOffset.UTC;
          }

          @Override
          public Clock withZone(ZoneId zone) {
            return this;
          }

          @Override
          public Instant instant() {
            return Instant.parse("2026-01-01T00:00:00Z")
                .plusSeconds(3600L * reads.getAndIncrement());
          }
        };
    var client = new Client(databases.open(directory.resolve("river.db")), clock);
    var job = client.insert(TYPE, Json.object()).job();
    assertEquals(1, reads.get());
    assertEquals(job.createdAt(), job.scheduledAt());
  }

  @Test
  @Tag("postgres")
  void everyQueueIsNotifiedWhenRowsAreFetchedOneByOne() throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    Assumptions.assumeTrue(database.dialect() == Database.Dialect.POSTGRES);
    String url = System.getenv("RIVER_TEST_DATABASE_URL");
    var client =
        new Client(
            Database.connect(url + (url.contains("?") ? "&" : "?") + "defaultRowFetchSize=1")
                .withSchema(database.schema()));
    try (var listener = database.connection();
        var statement = listener.createStatement()) {
      statement.execute("LISTEN \"" + database.schema() + "." + Protocol.TOPIC_INSERT + "\"");
      client.insertMany(
          Stream.of("one", "two", "three")
              .map(queue -> submission(Map.of(), InsertOptions.builder().queue(queue).build()))
              .toList());
      var queues = new TreeSet<String>();
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (queues.size() < 3 && System.nanoTime() < deadline) {
        var notifications = listener.unwrap(PGConnection.class).getNotifications(100);
        if (notifications != null)
          for (var notification : notifications)
            queues.add(Json.parse(notification.getParameter()).path("queue").asString());
      }
      assertEquals(Set.of("one", "two", "three"), queues);
    }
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
