package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class SchedulerTest {
  private static final JobType<String> TYPE = JobType.of("scheduler_test", String.class);
  private static final int WITH_RETRYABLE = 0b1111_0001;
  private static final int WITHOUT_RETRYABLE = 0b1101_0001;
  // Also includes discarded, so discarding a job without releasing its key would conflict with the
  // job that holds the key's unique slot.
  private static final int WITH_DISCARDED = 0b1101_1001;
  @RegisterExtension final TestDatabase databases = new TestDatabase();
  @TempDir Path directory;

  /** A job with a unique key that others share, and its expected state after scheduling. */
  private record SharedKeyJob(String state, int uniqueStates, String expected, int uniqueKey) {
    SharedKeyJob(String state, int uniqueStates, String expected) {
      this(state, uniqueStates, expected, 1);
    }
  }

  // When several due jobs share a unique key, exactly one is made available unless a job outside
  // the batch holds the key's unique slot. If one of the due jobs holds it, that's the one that's
  // kept.
  @ParameterizedTest(name = "{0}")
  @MethodSource("sharedKeyJobs")
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void keepsOneJobPerUniqueKey(String name, List<SharedKeyJob> jobs) throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    boolean postgres = database.dialect() == Database.Dialect.POSTGRES;
    var scheduled = new CompletableFuture<Void>();
    var client =
        new Client(database)
            .withPilot(
                new Pilot() {
                  // Runs after the scheduler in each maintenance pass.
                  @Override
                  public void maintain(Client client, Instant now) {
                    scheduled.complete(null);
                  }
                });
    var ids = new ArrayList<Long>();
    for (int i = 0; i < jobs.size(); i++) {
      var options =
          InsertOptions.builder()
              .scheduledAt(Instant.now().minus(Duration.ofMinutes(jobs.size() - i)))
              .build();
      ids.add(client.insert(TYPE, "args", options).job().id());
    }
    client.transaction(
        connection -> {
          for (int i = 0; i < jobs.size(); i++) {
            int mask = jobs.get(i).uniqueStates();
            try (var statement =
                Sql.prepare(
                    connection,
                    "UPDATE "
                        + database.prefix()
                        + "river_job SET state = "
                        + (postgres ? "?::" + database.prefix() + "river_job_state" : "?")
                        + ", unique_key = ?, unique_states = "
                        + (postgres ? "?::bit(8)" : "?")
                        + " WHERE id = ?",
                    jobs.get(i).state(),
                    new byte[] {(byte) jobs.get(i).uniqueKey()},
                    postgres ? Integer.toBinaryString(mask) : mask,
                    ids.get(i))) {
              assertEquals(1, statement.executeUpdate());
            }
          }
          return null;
        });

    var errors = new LinkedBlockingQueue<Throwable>();
    try (var workers =
        client.toBuilder()
            .queue("other", 1)
            .pollOnly(true)
            .serviceInterval(Duration.ofHours(1))
            .stopTimeout(Duration.ofSeconds(5))
            .errorHandler(errors::add)
            .worker(TYPE, context -> {})
            .build()
            .start()) {
      scheduled.get(5, TimeUnit.SECONDS);
    }

    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
    var states = new ArrayList<String>();
    for (long id : ids) {
      var job = client.jobs().get(id);
      states.add(job.state().value());
      assertEquals(
          job.state() == Job.State.DISCARDED ? "scheduler_discarded" : null,
          job.metadata().path("unique_key_conflict").asString(null));
      // A discarded job gives up its claim on the key while it's discarded, but keeps its key and
      // other unique states.
      var inserted = jobs.get(ids.indexOf(id));
      int uniqueStates = inserted.uniqueStates();
      if (job.state() == Job.State.DISCARDED) uniqueStates &= ~Job.State.DISCARDED.bit();
      assertEquals("%02x".formatted(inserted.uniqueKey()), job.uniqueKey());
      assertEquals(
          uniqueStates,
          job.uniqueStates().stream().mapToInt(Job.State::bit).reduce(0, (a, b) -> a | b));
    }
    assertEquals(jobs.stream().map(SharedKeyJob::expected).toList(), states);
  }

  private static Stream<Arguments> sharedKeyJobs() {
    return Stream.of(
        Arguments.of(
            "differentUniqueStates",
            List.of(
                new SharedKeyJob("retryable", WITHOUT_RETRYABLE, "discarded"),
                new SharedKeyJob("retryable", WITH_RETRYABLE, "available"))),
        Arguments.of(
            "discardedInUniqueStatesDifferentUniqueStates",
            List.of(
                new SharedKeyJob("retryable", WITH_DISCARDED, "discarded"),
                new SharedKeyJob("retryable", WITHOUT_RETRYABLE, "discarded"),
                new SharedKeyJob("retryable", WITH_RETRYABLE, "available"))),
        Arguments.of(
            "discardedInUniqueStatesHolderLast",
            List.of(
                new SharedKeyJob("retryable", WITH_DISCARDED, "discarded"),
                new SharedKeyJob("scheduled", WITH_DISCARDED, "available"))),
        Arguments.of(
            "discardedInUniqueStatesHolderPending",
            List.of(
                new SharedKeyJob("retryable", WITH_DISCARDED, "discarded"),
                new SharedKeyJob("retryable", WITH_DISCARDED, "discarded"),
                new SharedKeyJob("pending", WITH_DISCARDED, "pending"))),
        Arguments.of(
            "discardedInUniqueStatesNoHolder",
            List.of(
                new SharedKeyJob("retryable", WITH_DISCARDED, "available"),
                new SharedKeyJob("retryable", WITH_DISCARDED, "discarded"),
                new SharedKeyJob("retryable", WITH_DISCARDED, "discarded"))),
        Arguments.of(
            "holderBetweenOthers",
            List.of(
                new SharedKeyJob("retryable", WITHOUT_RETRYABLE, "discarded"),
                new SharedKeyJob("scheduled", WITHOUT_RETRYABLE, "available"),
                new SharedKeyJob("retryable", WITHOUT_RETRYABLE, "discarded"))),
        Arguments.of(
            "holderFirst",
            List.of(
                new SharedKeyJob("scheduled", WITHOUT_RETRYABLE, "available"),
                new SharedKeyJob("retryable", WITHOUT_RETRYABLE, "discarded"))),
        Arguments.of(
            "holderLast",
            List.of(
                new SharedKeyJob("retryable", WITHOUT_RETRYABLE, "discarded"),
                new SharedKeyJob("scheduled", WITHOUT_RETRYABLE, "available"))),
        Arguments.of(
            "holderPending",
            List.of(
                new SharedKeyJob("retryable", WITHOUT_RETRYABLE, "discarded"),
                new SharedKeyJob("retryable", WITHOUT_RETRYABLE, "discarded"),
                new SharedKeyJob("pending", WITHOUT_RETRYABLE, "pending"))),
        Arguments.of(
            "noHolder",
            List.of(
                new SharedKeyJob("retryable", WITHOUT_RETRYABLE, "available"),
                new SharedKeyJob("retryable", WITHOUT_RETRYABLE, "discarded"),
                new SharedKeyJob("retryable", WITHOUT_RETRYABLE, "discarded"))),
        Arguments.of(
            "twoKeys",
            List.of(
                new SharedKeyJob("retryable", WITHOUT_RETRYABLE, "discarded"),
                new SharedKeyJob("scheduled", WITHOUT_RETRYABLE, "available", 2),
                new SharedKeyJob("scheduled", WITHOUT_RETRYABLE, "available"),
                new SharedKeyJob("retryable", WITHOUT_RETRYABLE, "discarded", 2))));
  }
}
