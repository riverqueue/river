package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

class JobSetStateTest {
  private static final Instant TIME = Instant.parse("2026-01-02T03:04:05.678Z");
  @TempDir Path directory;
  @RegisterExtension final TestDatabase databases = new TestDatabase();

  static Job<JsonNode> job(long id, int attempt, Instant attemptedAt) {
    return new Job<>(
        id,
        Json.object(),
        attempt,
        attemptedAt,
        List.of("fixture"),
        TIME,
        List.of(),
        null,
        "fixture",
        25,
        Json.object(),
        1,
        "default",
        TIME,
        Job.State.RUNNING,
        List.of(),
        null,
        null);
  }

  private static JobSetState completed(int attempt, Instant attemptedAt) {
    return JobSetState.completed(job(1, attempt, attemptedAt), TIME, Json.object());
  }

  @Test
  void anotherAttemptSupersedesAnOutcome() {
    var outcome = completed(2, TIME);
    assertFalse(outcome.isSuperseded(job(1, 2, TIME)));
    assertTrue(outcome.isSuperseded(job(1, 3, TIME)));
    // Postgres can store two claims that are this close together.
    assertTrue(outcome.isSuperseded(job(1, 2, TIME.plusNanos(1_000))));
    assertTrue(outcome.isSuperseded(job(1, 2, null)));
  }

  @Test
  void loweringTheAttemptDoesNotSupersedeASnooze() {
    var snoozed =
        new JobSetState(job(1, 2, TIME), 1, null, null, Json.object(), TIME, Job.State.SCHEDULED);
    assertFalse(snoozed.isSuperseded(job(1, 1, TIME)));
  }

  @Test
  void anOutcomeWithoutAnAttemptAppliesToAny() {
    assertFalse(completed(0, null).isSuperseded(job(1, 2, TIME)));
  }

  @Test
  void severalOutcomesAreStoredTogether() {
    var statements = new ArrayList<String>();
    var database =
        TestDatabase.observeQueries(databases.open(directory.resolve("river.db")), statements::add);
    var client = new Client(database);
    client.insertMany(JobType.of("fixture", String.class), List.of("one", "two", "three"));
    var states =
        client.transaction(
            connection -> {
              var outcomes = new ArrayList<JobSetState>();
              var later = database.timestamp(Instant.now().plusSeconds(60));
              try (var claim =
                      TestDatabase.claim(connection, database, later, "test", "default", 3);
                  var rows = claim.executeQuery()) {
                while (rows.next())
                  outcomes.add(JobSetState.completed(client.read(rows), TIME, Json.object()));
              }
              statements.clear();
              return JobSetState.applyMany(client, connection, outcomes, null, null)
                  .values()
                  .stream()
                  .map(row -> row.job().state())
                  .toList();
            });
    assertEquals(Collections.nCopies(3, Job.State.COMPLETED), states);
    // SQLite has no arrays to pass several outcomes in.
    assertEquals(database.dialect() == Database.Dialect.POSTGRES ? 1 : 3, statements.size());
  }

  @Test
  void anEarlierAttemptInTheSameBatchIsNotStored() {
    var database = databases.open(directory.resolve("river.db"));
    var client = new Client(database);
    long id = client.insert(JobType.of("fixture", String.class), "job").job().id();
    // They have the same number if a snooze gave it back.
    var earlier = job(id, 1, TIME.minusSeconds(60));
    var last = job(id, 1, TIME);
    var outcomes =
        List.of(
            JobSetState.completed(last, TIME, Json.object().put("output", "last")),
            JobSetState.completed(earlier, TIME, Json.object().put("output", "earlier")));
    client.transaction(
        connection -> {
          var claim = "river_job SET state='running', attempt=1, attempted_at=?";
          try (var statement =
              Sql.prepare(
                  connection, "UPDATE " + database.prefix() + claim, database.timestamp(TIME))) {
            statement.executeUpdate();
          }
          return JobSetState.applyMany(client, connection, outcomes, null, null);
        });
    assertEquals("last", client.jobs().get(id).metadata().path("output").asString());
  }
}
