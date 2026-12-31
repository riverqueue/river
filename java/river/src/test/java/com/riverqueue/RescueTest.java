package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;

class RescueTest {
  private static final JobType<String> TYPE = JobType.of("rescue_test", String.class);
  @RegisterExtension final TestDatabase databases = new TestDatabase();
  @TempDir Path directory;

  @ParameterizedTest
  @ValueSource(strings = {"default", "disabled", "error", "override", "throw", "zero"})
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void pilotReceivesWorkerTimeoutCallback(String mode) throws Exception {
    var request = new CompletableFuture<Pilot.Rescue>();
    var errors = new LinkedBlockingQueue<Throwable>();
    var client =
        new Client(databases.open(directory.resolve("river.db")))
            .withPilot(
                new Pilot() {
                  @Override
                  public boolean rescue(Client client, Rescue rescue) {
                    request.complete(rescue);
                    return true;
                  }
                });
    var job = client.insert(TYPE, mode).job();
    try (var workers =
        client.toBuilder()
            .queue("other", 1)
            .pollOnly(true)
            .jobTimeout(Duration.ofMinutes(5))
            .stopTimeout(Duration.ofSeconds(5))
            .errorHandler(errors::add)
            .worker(
                TYPE,
                new Workers.Handler<>() {
                  @Override
                  public Duration timeout(Job<String> job) {
                    assertEquals(mode, job.args());
                    return switch (mode) {
                      case "disabled" -> Duration.ofNanos(-1);
                      case "error" -> throw new AssertionError("timeout error");
                      case "override" -> Duration.ofMinutes(2);
                      case "throw" -> throw new IllegalStateException("bad timeout");
                      case "zero" -> Duration.ZERO;
                      default -> null;
                    };
                  }

                  @Override
                  public void work(WorkContext<String> context) {
                    fail("Wrong queue");
                  }
                })
            .build()
            .start()) {
      var rescue = request.get(5, TimeUnit.SECONDS);
      var expected =
          switch (mode) {
            case "disabled" -> Duration.ofNanos(-1);
            case "override" -> Duration.ofMinutes(2);
            default -> Duration.ofMinutes(5);
          };
      assertEquals(expected, rescue.timeout().apply(job));
    }
    if (mode.equals("error")) assertInstanceOf(AssertionError.class, errors.remove());
    if (mode.equals("throw")) assertInstanceOf(IllegalStateException.class, errors.remove());
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @ParameterizedTest
  @ValueSource(strings = {"decode", "retry", "timeout"})
  void rescueCallbacksReleaseDatabaseLocksAndRejectStaleAttempts(String mode) throws Exception {
    var entered = new CompletableFuture<Void>();
    var release = new CompletableFuture<Void>();
    var maintained = new CompletableFuture<Void>();
    var errors = new LinkedBlockingQueue<Throwable>();
    var database = databases.open(directory.resolve("river.db"));
    var client =
        new Client(database)
            .withPilot(
                new Pilot() {
                  @Override
                  public JsonNode decode(Job<JsonNode> job) {
                    if (mode.equals("decode")) {
                      entered.complete(null);
                      release.join();
                    }
                    return job.args();
                  }
                });
    var job = client.insert(TYPE, "stuck").job();
    client.transaction(
        connection -> {
          try (var statement =
              Sql.prepare(
                  connection,
                  "UPDATE "
                      + database.prefix()
                      + "river_job SET state='running',attempt=1,attempted_at=? WHERE id=?",
                  database.timestamp(Instant.EPOCH),
                  job.id())) {
            statement.executeUpdate();
          }
          return null;
        });
    var workers =
        client.toBuilder()
            .queue("other", 1)
            .pollOnly(true)
            .serviceInterval(Duration.ofHours(1))
            .stopTimeout(Duration.ofSeconds(5))
            .observe(
                event -> {
                  if (event.equals("rescue_check")) maintained.complete(null);
                })
            .errorHandler(errors::add)
            .retryPolicy(
                ignored -> {
                  if (mode.equals("retry")) {
                    entered.complete(null);
                    release.join();
                  }
                  return Duration.ofDays(1);
                })
            .worker(
                TYPE,
                new Workers.Handler<>() {
                  @Override
                  public Duration timeout(Job<String> job) {
                    if (mode.equals("timeout")) {
                      entered.complete(null);
                      release.join();
                    }
                    return Duration.ofNanos(1);
                  }

                  @Override
                  public void work(WorkContext<String> context) {
                    fail("Wrong queue");
                  }
                })
            .build()
            .start();
    try {
      entered.get(5, TimeUnit.SECONDS);
      var write =
          CompletableFuture.runAsync(
              () ->
                  client.transaction(
                      connection -> {
                        try (var statement =
                            Sql.prepare(
                                connection,
                                "UPDATE "
                                    + database.prefix()
                                    + "river_job SET attempt=2,attempted_at=? WHERE id=?",
                                database.timestamp(Instant.now()),
                                job.id())) {
                          statement.executeUpdate();
                        }
                        return null;
                      }));
      write.get(2, TimeUnit.SECONDS);
      release.complete(null);
      maintained.get(5, TimeUnit.SECONDS);
      var updated = client.jobs().get(job.id());
      assertEquals(Job.State.RUNNING, updated.state());
      assertEquals(2, updated.attempt());
      assertTrue(updated.errors().isEmpty());
    } finally {
      release.complete(null);
      workers.stop();
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void rescueHonorsWorkerTimeouts(boolean defaultDisabled) throws Exception {
    var maintained = new CompletableFuture<Void>();
    var errors = new LinkedBlockingQueue<Throwable>();
    var client = new Client(databases.open(directory.resolve("river.db")));
    var jobs = new java.util.LinkedHashMap<String, Long>();
    for (var args :
        List.of("cancelled", "default", "disabled", "error", "invalid", "long", "short", "zero")) {
      var job =
          client
              .insert(
                  TYPE,
                  args,
                  InsertOptions.builder()
                      .maxAttempts(1)
                      .metadata(
                          args.equals("cancelled")
                              ? java.util.Map.of("cancel_attempted_at", Instant.now().toString())
                              : java.util.Map.of())
                      .build())
              .job();
      jobs.put(args, job.id());
      client.transaction(
          connection -> {
            try (var statement =
                Sql.prepare(
                    connection,
                    "UPDATE "
                        + client.database().prefix()
                        + "river_job SET state='running',attempt=1,attempted_at=? WHERE id=?",
                    client.database().timestamp(Instant.now().minus(Duration.ofHours(2))),
                    job.id())) {
              statement.executeUpdate();
            }
            return null;
          });
    }
    try (var workers =
        client.toBuilder()
            .queue("other", 1)
            .pollOnly(true)
            .jobTimeout(Duration.ofNanos(defaultDisabled ? -1 : 1))
            .rescueAfter(Duration.ofHours(1))
            .stopTimeout(Duration.ofSeconds(5))
            .observe(
                event -> {
                  if (event.equals("rescue_check")) maintained.complete(null);
                })
            .errorHandler(errors::add)
            .worker(
                TYPE,
                new Workers.Handler<>() {
                  @Override
                  public Duration timeout(Job<String> job) {
                    return switch (job.args()) {
                      case "cancelled", "disabled" -> Duration.ofNanos(-1);
                      case "error" -> throw new AssertionError("timeout error");
                      case "invalid" -> throw new IllegalStateException("bad timeout");
                      case "zero" -> Duration.ZERO;
                      case "long" -> Duration.ofHours(3);
                      case "short" -> Duration.ofMinutes(1);
                      default -> null;
                    };
                  }

                  @Override
                  public void work(WorkContext<String> context) {
                    fail("Wrong queue");
                  }
                })
            .build()
            .start()) {
      maintained.get(5, TimeUnit.SECONDS);
      for (var entry : jobs.entrySet()) {
        var expected =
            switch (entry.getKey()) {
              case "cancelled" -> Job.State.CANCELLED;
              case "default", "error", "invalid", "zero" ->
                  defaultDisabled ? Job.State.RUNNING : Job.State.DISCARDED;
              case "disabled", "long" -> Job.State.RUNNING;
              default -> Job.State.DISCARDED;
            };
        assertEquals(expected, client.jobs().get(entry.getValue()).state(), entry.getKey());
      }
    }
    assertEquals("timeout error", errors.remove().getMessage());
    assertEquals("bad timeout", errors.remove().getMessage());
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  /** The scheduler makes rescued jobs available, no matter how soon they're due. */
  @Test
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void rescuedJobsAreRetriedByTheScheduler() throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    var client = new Client(database);
    var inserted = client.insert(TYPE, "abandoned").job();
    client.transaction(
        connection -> {
          try (var statement =
              Sql.prepare(
                  connection,
                  "UPDATE "
                      + database.prefix()
                      + "river_job SET state='running', attempt=1, attempted_at=? WHERE id=?",
                  database.timestamp(Instant.EPOCH),
                  inserted.id())) {
            assertEquals(1, statement.executeUpdate());
          }
          return null;
        });
    var rescued = new CompletableFuture<Job<?>>();
    var worked = new CompletableFuture<Job<String>>();
    var errors = new LinkedBlockingQueue<Throwable>();
    try (var workers =
        client.toBuilder()
            .queue("default", 1)
            .stopTimeout(Duration.ofSeconds(5))
            // Not due yet when the rescuer finishes, but before the next maintenance run.
            .maintenanceInterval(Duration.ofMillis(1))
            .serviceInterval(Duration.ofSeconds(2))
            .retryPolicy(job -> Duration.ofMillis(1500))
            .observe(
                event -> {
                  if (event.equals("rescue_check"))
                    rescued.complete(client.jobs().get(inserted.id()));
                })
            .errorHandler(errors::add)
            .worker(TYPE, context -> worked.complete(context.job()))
            .build()
            .start()) {
      var job = rescued.get(5, TimeUnit.SECONDS);
      assertEquals(Job.State.RETRYABLE, job.state());
      assertNull(job.finalizedAt());
      var attempt = worked.get(10, TimeUnit.SECONDS);
      assertEquals(inserted.id(), attempt.id());
      assertEquals(2, attempt.attempt());
      assertFalse(attempt.attemptedAt().isBefore(job.scheduledAt()));
      assertEquals(1, attempt.metadata().path(Protocol.METADATA_RESCUE_COUNT).asInt());
      assertEquals(1, attempt.errors().size());
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }
}
