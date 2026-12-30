package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.file.Path;
import java.sql.Connection;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;

class BulkDeleteTest {
  private static final JobType<String> TYPE = JobType.of("bulk_delete", String.class);
  @TempDir Path directory;
  @RegisterExtension final TestDatabase databases = new TestDatabase();

  private Client client() {
    return new Client(databases.open(directory.resolve("river.db")));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "ids",
        "kinds",
        "metadata",
        "priorities",
        "queues",
        "states",
        "tagsAll",
        "tagsAny"
      })
  void acceptsEachFilter(String filter) {
    var client = client();
    var matching =
        client
            .insert(
                TYPE,
                "matching",
                InsertOptions.builder()
                    .metadata(Map.of("tenant", "chosen"))
                    .pending(true)
                    .priority(1)
                    .queue("chosen")
                    .tags("chosen")
                    .build())
            .job();
    var other =
        client
            .insert(
                JobType.of("other", String.class),
                "other",
                InsertOptions.builder()
                    .metadata(Map.of("tenant", "other"))
                    .priority(4)
                    .tags("other")
                    .build())
            .job();
    var query = JobQuery.builder();
    switch (filter) {
      case "ids" -> query.ids(matching.id());
      case "kinds" -> query.kinds(TYPE.kind());
      case "metadata" -> query.metadata(Map.of("tenant", "chosen"));
      case "priorities" -> query.priorities(1);
      case "queues" -> query.queues("chosen");
      case "states" -> query.states(Job.State.PENDING);
      case "tagsAll" -> query.tagsAll("chosen");
      case "tagsAny" -> query.tagsAny("chosen");
      default -> throw new AssertionError(filter);
    }
    assertEquals(
        List.of(matching.id()),
        client.jobs().deleteMany(query.build(), false).stream().map(Job::id).toList());
    assertEquals(
        List.of(other.id()),
        client.jobs().list(JobQuery.all()).jobs().stream().map(Job::id).toList());
  }

  @Test
  void callerRollbackRestoresDeletedJobs() throws Exception {
    var client = client();
    var job = client.insert(TYPE, "rollback").job();
    try (var connection = client.database().connection()) {
      connection.setAutoCommit(false);
      assertEquals(
          1,
          client
              .jobs()
              .deleteMany(connection, JobQuery.builder().ids(job.id()).build(), false)
              .size());
      assertTrue(client.jobs().list(connection, JobQuery.all()).jobs().isEmpty());
      connection.rollback();
      assertEquals(job.id(), client.jobs().get(job.id()).id());
    }
  }

  @Test
  void hookFailureRollsBackWholeBatch() throws Exception {
    var base = client();
    var first = base.insert(TYPE, "first").job();
    var second = base.insert(TYPE, "second").job();
    var client =
        base.withPilot(
            new Pilot() {
              @Override
              public void afterDelete(
                  Connection connection, Client.Driver driver, Job<JsonNode> job) {
                if (job.id() == second.id()) throw new IllegalStateException("reject deletion");
              }
            });
    try (var connection = client.database().connection()) {
      connection.setAutoCommit(false);
      assertThrows(
          IllegalStateException.class,
          () ->
              client
                  .jobs()
                  .deleteMany(connection, JobQuery.builder().kinds(TYPE.kind()).build(), false));
      assertEquals(
          List.of(first.id(), second.id()),
          client.jobs().list(connection, JobQuery.all()).jobs().stream().map(Job::id).toList());
      connection.commit();
    }
    assertEquals(2, base.jobs().list(JobQuery.all()).jobs().size());
  }

  @ParameterizedTest
  @Tag("postgres")
  @ValueSource(
      strings = {
        "DELETE FROM {schema}river_job WHERE id=?",
        "UPDATE {schema}river_job SET queue='other' WHERE id=?",
        "UPDATE {schema}river_job SET state='running', attempt=1, attempted_at=now() WHERE id=?"
      })
  void skipsJobsThatAnotherTransactionIsChanging(String change) throws Exception {
    var client = client();
    assumeTrue(client.database().dialect() == Database.Dialect.POSTGRES);
    var first = client.insert(TYPE, "first").job();
    var locked = client.insert(TYPE, "locked").job();
    var last = client.insert(TYPE, "last").job();
    var extra = client.insert(TYPE, "extra").job();
    try (var peer = client.database().connection()) {
      peer.setAutoCommit(false);
      try (var statement =
          Sql.prepare(peer, change.replace("{schema}", client.database().prefix()), locked.id())) {
        assertEquals(1, statement.executeUpdate());
      }
      // The locked job neither blocks the deletion nor counts toward its limit.
      var deleted =
          CompletableFuture.supplyAsync(
                  () ->
                      client
                          .jobs()
                          .deleteMany(JobQuery.builder().queues("default").limit(2).build(), false))
              .get(5, TimeUnit.SECONDS);
      assertEquals(List.of(first.id(), last.id()), deleted.stream().map(Job::id).toList());
      peer.commit();
    }
    assertEquals(
        change.startsWith("DELETE") ? List.of(extra.id()) : List.of(locked.id(), extra.id()),
        client.jobs().list(JobQuery.all()).jobs().stream().map(Job::id).toList());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void deletesOneStatementInQueryOrder(boolean descending) {
    var statements = Collections.synchronizedList(new ArrayList<String>());
    var client =
        new Client(
            TestDatabase.observeQueries(
                databases.open(directory.resolve("river.db")),
                sql -> {
                  if (sql.contains("river_job")) statements.add(sql);
                }));
    var ids = new ArrayList<Long>();
    for (int day : List.of(3, 1, 2, 1))
      ids.add(
          client
              .insert(
                  TYPE,
                  "day " + day,
                  InsertOptions.builder()
                      .scheduledAt(Instant.parse("2040-01-0" + day + "T00:00:00Z"))
                      .build())
              .job()
              .id());
    statements.clear();
    var deleted =
        client
            .jobs()
            .deleteMany(
                JobQuery.builder()
                    .descending(descending)
                    .kinds(TYPE.kind())
                    .limit(3)
                    .order(JobQuery.Order.SCHEDULED_AT)
                    .build(),
                false);
    assertEquals(1, statements.size(), () -> String.join("\n\n", statements));
    var expected =
        descending
            ? List.of(ids.get(0), ids.get(2), ids.get(3))
            : List.of(ids.get(1), ids.get(3), ids.get(2));
    if (client.database().dialect() == Database.Dialect.SQLITE)
      expected = expected.stream().sorted().toList();
    assertEquals(expected, deleted.stream().map(Job::id).toList());
  }

  @Test
  void rejectsUnfilteredDeletionUnlessExplicit() {
    var client = client();
    var job = client.insert(TYPE, "kept").job();
    assertThrows(
        IllegalArgumentException.class, () -> client.jobs().deleteMany(JobQuery.all(), false));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            client
                .jobs()
                .deleteMany(
                    JobQuery.builder()
                        .metadata(Map.of())
                        .tagsAll()
                        .tagsAny()
                        .priorities()
                        .limit(1)
                        .descending(true)
                        .build(),
                    false));
    assertEquals(job.id(), client.jobs().get(job.id()).id());
    assertEquals(1, client.jobs().deleteMany(JobQuery.all(), true).size());
  }

  @Test
  void skipsRunningJobsAndPreservesSingleDeleteRejection() {
    var client = client();
    var running = client.insert(TYPE, "running").job();
    var available = client.insert(TYPE, "available").job();
    client.transaction(
        connection -> {
          try (var statement =
              Sql.prepare(
                  connection,
                  "UPDATE "
                      + client.database().prefix()
                      + "river_job SET state='running', attempt=1, attempted_at=? WHERE id=?",
                  client.database().timestamp(Instant.now()),
                  running.id())) {
            statement.executeUpdate();
          }
          return null;
        });
    assertEquals(
        RiverException.Code.REJECTED,
        assertThrows(RiverException.class, () -> client.jobs().delete(running.id())).code());
    assertEquals(
        List.of(available.id()),
        client
            .jobs()
            .deleteMany(JobQuery.builder().kinds(TYPE.kind()).limit(1).build(), false)
            .stream()
            .map(Job::id)
            .toList());
    assertEquals(Job.State.RUNNING, client.jobs().get(running.id()).state());
  }
}
