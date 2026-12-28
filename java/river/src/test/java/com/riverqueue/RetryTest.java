package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.sql.Connection;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;

class RetryTest {
  private static final Instant NOW = Instant.parse("2026-01-02T03:04:05Z");
  private static final JobType<String> TYPE = JobType.of("retry_test", String.class);
  @RegisterExtension final TestDatabase databases = new TestDatabase();
  @TempDir Path directory;

  @ParameterizedTest
  @EnumSource(Job.State.class)
  void retryNotifiesOnlyWhenTheRowChanges(Job.State state) {
    var database = databases.open(directory.resolve("river.db"));
    var client = new Client(database, Clock.fixed(NOW, ZoneOffset.UTC));
    var inserted = client.insert(TYPE, "retry").job();
    client.transaction(
        connection -> {
          try (var statement =
              Sql.prepare(
                  connection,
                  "UPDATE "
                      + database.prefix()
                      + "river_job SET state='"
                      + state.value()
                      + "', attempt=1, max_attempts=1, finalized_at=?, scheduled_at=? WHERE id=?",
                  database.timestamp(state.isFinalized() ? NOW : null),
                  database.timestamp(
                      state == Job.State.AVAILABLE ? NOW.minusSeconds(1) : NOW.plusSeconds(3600)),
                  inserted.id())) {
            assertEquals(1, statement.executeUpdate());
          }
          return null;
        });
    var before = client.jobs().get(inserted.id());
    var notifications = new AtomicInteger();
    client.onInsertCommit(queue -> notifications.incrementAndGet());
    var retried = client.jobs().retry(inserted.id());
    if (state == Job.State.AVAILABLE || state == Job.State.RUNNING) {
      assertEquals(before, retried);
      assertEquals(0, notifications.get());
    } else {
      assertEquals(Job.State.AVAILABLE, retried.state());
      assertEquals(NOW, retried.scheduledAt());
      assertNull(retried.finalizedAt());
      assertEquals(2, retried.maxAttempts());
      assertEquals(1, notifications.get());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"local", "peer", "transaction"})
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void retryWakesWorkersAfterCommit(String mode) throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    var warmed = new CompletableFuture<Void>();
    var idle = new CompletableFuture<Void>();
    var client =
        new Client(database)
            .withPilot(
                new Pilot() {
                  @Override
                  public void afterAttempt(
                      Connection connection, Client.Driver driver, Job<JsonNode> original) {
                    if (original.args().asString().equals("warmup")) warmed.complete(null);
                  }

                  @Override
                  public List<Client.Decoded> claim(
                      Connection connection,
                      Client.Driver driver,
                      Claim claim,
                      Client.Transaction<List<Client.Decoded>> next)
                      throws Exception {
                    var rows = next.run(connection);
                    if (warmed.isDone() && rows.isEmpty()) idle.complete(null);
                    return rows;
                  }
                });
    var inserted =
        client
            .insert(
                TYPE,
                "retry",
                InsertOptions.builder()
                    .queue("urgent")
                    .scheduledAt(Instant.now().plusSeconds(3600))
                    .build())
            .job();
    client.insert(TYPE, "warmup", InsertOptions.builder().queue("urgent").build());
    var listening = new CompletableFuture<Void>();
    if (mode.equals("local")) listening.complete(null);
    var worked = new CompletableFuture<Job<String>>();
    var errors = new LinkedBlockingQueue<Throwable>();
    try (var workers =
        client.toBuilder()
            .queue("urgent", 1)
            .leadership(false)
            .pollOnly(mode.equals("local"))
            .pollInterval(Duration.ofHours(1))
            .serviceInterval(Duration.ofHours(1))
            .stopTimeout(Duration.ofSeconds(5))
            .observe(
                event -> {
                  if (event.equals("listen_ready")) listening.complete(null);
                })
            .errorHandler(errors::add)
            .worker(
                TYPE,
                context -> {
                  listening.get(5, TimeUnit.SECONDS);
                  if (context.args().equals("retry")) worked.complete(context.job());
                })
            .build()
            .start()) {
      // Completing the warmup drains startup wake-ups before testing retry's notification.
      idle.get(5, TimeUnit.SECONDS);
      var actor = mode.equals("local") ? workers.client() : new Client(database);
      if (mode.equals("transaction")) {
        try (var connection = database.connection()) {
          connection.setAutoCommit(false);
          assertEquals(Job.State.AVAILABLE, actor.jobs().retry(connection, inserted.id()).state());
          assertEquals(Job.State.SCHEDULED, client.jobs().get(inserted.id()).state());
          assertFalse(worked.isDone());
          connection.rollback();
          assertEquals(Job.State.SCHEDULED, client.jobs().get(inserted.id()).state());
          actor.jobs().retry(connection, inserted.id());
          connection.commit();
        }
      } else actor.jobs().retry(inserted.id());
      assertEquals(inserted.id(), worked.get(5, TimeUnit.SECONDS).id());
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  // Like Go, a retry clears a cancellation requested during an earlier attempt
  // so that it can't cancel the retried one. Other metadata is preserved.
  @Test
  void retryClearsAnEarlierCancellationRequest() {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var inserted =
        client
            .insert(
                TYPE, "retry", InsertOptions.builder().metadata(Map.of("preserved", true)).build())
            .job();
    assertTrue(client.jobs().cancel(inserted.id()).metadata().has("cancel_attempted_at"));

    var retried = client.jobs().retry(inserted.id());
    assertEquals(Job.State.AVAILABLE, retried.state());
    assertFalse(retried.metadata().has("cancel_attempted_at"));
    assertTrue(retried.metadata().path("preserved").asBoolean());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void rolledBackRetriesPreserveEarlierCommittedNotifications(boolean earlierInsert) {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var inserted =
        client
            .insert(
                TYPE,
                "retry",
                InsertOptions.builder().scheduledAt(Instant.now().plusSeconds(3600)).build())
            .job();
    var notifications = new java.util.ArrayList<String>();
    client.onInsertCommit(notifications::add);
    client.transaction(
        connection -> {
          if (earlierInsert)
            client.insert(connection, TYPE, "kept", InsertOptions.builder().queue("kept").build());
          assertThrows(
              IllegalStateException.class,
              () ->
                  client.transaction(
                      connection,
                      nested -> {
                        client.jobs().retry(nested, inserted.id());
                        throw new IllegalStateException("roll back retry");
                      }));
          assertEquals(inserted, client.jobs().get(connection, inserted.id()));
          assertTrue(notifications.isEmpty(), "Callbacks must wait for the outer commit");
          return null;
        });
    assertEquals(inserted, client.jobs().get(inserted.id()));
    assertEquals(earlierInsert ? List.of("kept") : List.of(), notifications);
  }

  @Test
  void sqliteNotificationFailureRollsBackTheRetry() {
    var database = TestDatabase.sqlite(directory.resolve("river.db"));
    var client = new Client(database);
    var inserted =
        client
            .insert(
                TYPE,
                "retry",
                InsertOptions.builder().scheduledAt(Instant.now().plusSeconds(3600)).build())
            .job();
    var notifications = new AtomicInteger();
    client.onInsertCommit(queue -> notifications.incrementAndGet());
    client.transaction(
        connection -> {
          try (var statement = connection.createStatement()) {
            statement.execute(
                "CREATE TRIGGER reject_insert BEFORE INSERT ON river_notification "
                    + "WHEN NEW.topic = 'river_insert' BEGIN SELECT RAISE(ABORT, 'reject insert'); END");
          }
          assertThrows(RiverException.class, () -> client.jobs().retry(connection, inserted.id()));
          assertEquals(inserted, client.jobs().get(connection, inserted.id()));
          client
              .jobs()
              .update(
                  connection,
                  inserted.id(),
                  JobUpdateOptions.builder().output("outer transaction remains usable").build());
          return null;
        });
    var job = client.jobs().get(inserted.id());
    assertEquals(Job.State.SCHEDULED, job.state());
    assertEquals(
        "outer transaction remains usable",
        job.metadata().path(Protocol.METADATA_OUTPUT).asString());
    assertEquals(0, notifications.get());
  }
}
