package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import tools.jackson.databind.JsonNode;

class BulkDeleteTest {
  private static final JobType<String> TYPE = JobType.of("bulk_delete", String.class);
  private static final JobQuery ALL_OF_TYPE = JobQuery.builder().kinds(TYPE.kind()).build();
  @TempDir Path directory;
  @RegisterExtension final TestDatabase databases = new TestDatabase();

  private Client client() {
    return new Client(databases.open(directory.resolve("river.db")));
  }

  private static List<Long> ids(List<Job<JsonNode>> jobs) {
    return jobs.stream().map(Job::id).toList();
  }

  private static List<Long> remaining(Client client) {
    return ids(client.jobs().list(JobQuery.all()).jobs());
  }

  private static Stream<JobQuery.Builder> filters() {
    return Stream.of(
        JobQuery.builder().ids(1),
        JobQuery.builder().kinds(TYPE.kind()),
        JobQuery.builder().metadata(Map.of("tenant", "chosen")),
        JobQuery.builder().priorities(1),
        JobQuery.builder().queues("chosen"),
        JobQuery.builder().states(Job.State.PENDING),
        JobQuery.builder().tagsAll("chosen"),
        JobQuery.builder().tagsAny("chosen"));
  }

  @ParameterizedTest
  @MethodSource("filters")
  void acceptsEachFilter(JobQuery.Builder filter) {
    var client = client();
    var matching =
        InsertOptions.builder()
            .metadata(Map.of("tenant", "chosen"))
            .pending(true)
            .priority(1)
            .queue("chosen")
            .tags("chosen")
            .build();
    var other =
        InsertOptions.builder()
            .metadata(Map.of("tenant", "other"))
            .priority(4)
            .tags("other")
            .build();
    client.insert(TYPE, "matching", matching);
    client.insert(JobType.of("other", String.class), "other", other);
    assertEquals(List.of(1L), ids(client.jobs().deleteMany(filter.build(), false)));
    assertEquals(List.of(2L), remaining(client));
  }

  @Test
  void callerRollbackRestoresDeletedJobs() throws Exception {
    var client = client();
    var job = client.insert(TYPE, "rollback").job();
    try (var connection = client.database().connection()) {
      connection.setAutoCommit(false);
      assertEquals(1, client.jobs().deleteMany(connection, ALL_OF_TYPE, false).size());
      assertTrue(client.jobs().list(connection, JobQuery.all()).jobs().isEmpty());
      connection.rollback();
    }
    assertEquals(List.of(job.id()), remaining(client));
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
          () -> client.jobs().deleteMany(connection, ALL_OF_TYPE, false));
      connection.commit();
    }
    assertEquals(List.of(first.id(), second.id()), remaining(base));
  }

  @Test
  @Tag("postgres")
  void skipsJobsThatAnotherTransactionIsChanging() throws Exception {
    var client = client();
    assumeTrue(client.database().dialect() == Database.Dialect.POSTGRES);
    var args = List.of("first", "locked", "last", "extra");
    var ids = client.insertMany(TYPE, args).stream().map(result -> result.job().id()).toList();
    var query = JobQuery.builder().kinds(TYPE.kind()).limit(2).build();
    try (var peer = TestDatabase.changeJob(client, ids.get(1), "state = 'running'")) {
      // The locked job neither blocks the deletion nor counts toward its limit.
      var deleted =
          assertTimeoutPreemptively(
              Duration.ofSeconds(10), () -> client.jobs().deleteMany(query, false));
      assertEquals(List.of(ids.get(0), ids.get(2)), ids(deleted));
      peer.commit();
    }
    assertEquals(List.of(ids.get(1), ids.get(3)), remaining(client));
  }

  @Test
  void deletesAllJobsWithOneStatement() {
    var statements = Collections.synchronizedList(new ArrayList<String>());
    var client = new Client(TestDatabase.observeQueries(client().database(), statements::add));
    client.insertMany(TYPE, List.of("one", "two"));
    statements.clear();
    assertEquals(2, client.jobs().deleteMany(ALL_OF_TYPE, false).size());
    assertEquals(1, statements.size(), statements::toString);
  }

  @Test
  void deletesInQueryOrderUpToTheLimit() {
    var client = client();
    var ids = new ArrayList<Long>();
    for (int day : List.of(2, 1, 3)) {
      var scheduled = Instant.parse("2040-01-0" + day + "T00:00:00Z");
      var options = InsertOptions.builder().scheduledAt(scheduled).build();
      ids.add(client.insert(TYPE, "day " + day, options).job().id());
    }
    var query =
        JobQuery.builder()
            .descending(true)
            .kinds(TYPE.kind())
            .limit(2)
            .order(JobQuery.Order.SCHEDULED_AT)
            .build();
    boolean postgres = client.database().dialect() == Database.Dialect.POSTGRES;
    assertEquals(
        // SQLite's are sorted by ID.
        postgres ? List.of(ids.get(2), ids.get(0)) : List.of(ids.get(0), ids.get(2)),
        ids(client.jobs().deleteMany(query, false)));
  }

  @Test
  void rejectsUnfilteredDeletionUnlessExplicit() {
    var client = client();
    client.insert(TYPE, "kept");
    var emptyFilters =
        JobQuery.builder()
            .metadata(Map.of())
            .tagsAll()
            .tagsAny()
            .priorities()
            .limit(1)
            .descending(true)
            .build();
    for (var query : List.of(JobQuery.all(), emptyFilters))
      assertThrows(IllegalArgumentException.class, () -> client.jobs().deleteMany(query, false));
    assertEquals(1, client.jobs().deleteMany(JobQuery.all(), true).size());
  }

  @Test
  void skipsRunningJobs() throws Exception {
    var client = client();
    var running = client.insert(TYPE, "running").job();
    var available = client.insert(TYPE, "available").job();
    TestDatabase.updateJob(client, running.id(), "state = 'running'");
    var query = JobQuery.builder().kinds(TYPE.kind()).limit(1).build();
    assertEquals(List.of(available.id()), ids(client.jobs().deleteMany(query, false)));
    assertEquals(List.of(running.id()), remaining(client));
  }
}
