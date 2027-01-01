package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.sql.Connection;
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

class CancellationPollTest {
  private static final JobType<String> TYPE = JobType.of("cancellation_poll", String.class);
  @TempDir Path directory;
  @RegisterExtension final TestDatabase databases = new TestDatabase();
  private final LinkedBlockingQueue<Throwable> errors = new LinkedBlockingQueue<>();

  private Client.Builder workers(Client client, CompletableFuture<WorkContext<String>> started) {
    return workers(client, started, "default");
  }

  private Client.Builder workers(
      Client client, CompletableFuture<WorkContext<String>> started, String queue) {
    return client.toBuilder()
        .queue(queue, 1)
        .errorHandler(errors::add)
        .leadership(false)
        .stopTimeout(Duration.ofSeconds(10))
        .worker(
            TYPE,
            context -> {
              started.complete(context);
              context.awaitCancellation();
              context.checkCancelled();
            });
  }

  /** Requests cancellation without a notification, as if the client had missed it. */
  private static void cancelSilently(Client client, long id) {
    boolean postgres = client.database().dialect() == Database.Dialect.POSTGRES;
    client.transaction(
        connection -> {
          try (var statement =
              Sql.prepare(
                  connection,
                  "UPDATE "
                      + client.database().prefix()
                      + "river_job SET metadata = "
                      + (postgres
                          ? "metadata || '{\"cancel_attempted_at\":\"2020-01-01T00:00:00Z\"}'"
                          : "jsonb_set(metadata, '$.cancel_attempted_at', '2020-01-01T00:00:00Z')")
                      + " WHERE id = ?",
                  id)) {
            assertEquals(1, statement.executeUpdate());
          }
          return null;
        });
  }

  @Test
  void pollsOnceWhenListeningStarts() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var started = new CompletableFuture<WorkContext<String>>();
    var listening = new CompletableFuture<Void>();
    var release = new CompletableFuture<Void>();
    var workers =
        workers(client, started)
            .observe(
                event -> {
                  if (!event.equals("listen_ready")) return;
                  listening.complete(null);
                  release.join();
                })
            .build()
            .start();
    try {
      listening.get(5, TimeUnit.SECONDS);
      var job = client.insert(TYPE, "missed").job();
      var context = started.get(5, TimeUnit.SECONDS);
      cancelSilently(client, job.id());
      assertFalse(
          context.awaitCancellation(Duration.ofMillis(200)), "Polled too often while listening");
      release.complete(null);
      assertTrue(context.awaitCancellation(Duration.ofSeconds(5)));
    } finally {
      release.complete(null);
      workers.stopAndCancel();
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @Test
  void pollsWhileAGracefulStopWaitsForActiveJobs() throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var started = new CompletableFuture<WorkContext<String>>();
    var workers = workers(client, started).stopTimeout(Duration.ofSeconds(1)).build().start();
    try {
      var job = client.insert(TYPE, "draining").job();
      var context = started.get(5, TimeUnit.SECONDS);
      // By the time it gives up waiting for the job, everything else has stopped.
      assertThrows(RiverException.class, workers::stop);
      cancelSilently(client, job.id());
      assertTrue(context.awaitCancellation(Duration.ofSeconds(10)));
      workers.stop();
      assertEquals(Job.State.CANCELLED, client.jobs().get(job.id()).state());
    } finally {
      workers.stopAndCancel();
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @SuppressWarnings("try") // Resources intentionally scope background activity.
  void onlyACancellationDuringTheClaimCancelsTheAttempt(boolean duringClaim) throws Exception {
    var client = new Client(databases.open(directory.resolve("river.db")));
    var job =
        client
            .insert(
                TYPE,
                "retried",
                InsertOptions.builder().scheduledAt(Instant.now().plusSeconds(3600)).build())
            .job();
    var changes = new LinkedBlockingQueue<Client.Event>();
    var listening = new CompletableFuture<Void>();
    var started = new CompletableFuture<WorkContext<String>>();
    var pilot =
        new Pilot() {
          @Override
          public List<Client.Decoded> claim(
              Connection connection,
              Client.Driver driver,
              Claim claim,
              Client.Transaction<List<Client.Decoded>> next)
              throws Exception {
            if (duringClaim && claim.queue().equals("default")) {
              client.transaction(
                  other -> {
                    client.notify(other, Protocol.cancel(job.id(), job.queue()));
                    return null;
                  });
              awaitNotifications(client, changes);
            }
            return next.run(connection);
          }
        };
    var workers =
        workers(client.withPilot(pilot), started, "other")
            .observe(
                event -> {
                  if (event.equals("listen_ready")) listening.complete(null);
                })
            .build()
            .start();
    try (var ignored =
        workers
            .client()
            .subscribe(
                changes::add, Client.EventKind.QUEUE_PAUSED, Client.EventKind.QUEUE_RESUMED)) {
      listening.get(10, TimeUnit.SECONDS);
      client.jobs().cancel(job.id());
      if (!duringClaim) awaitNotifications(client, changes);
      client.jobs().retry(job.id());
      // Only now, so that no claim can have begun before the cancellation.
      workers.addQueue("default", 1);
      var context = started.get(10, TimeUnit.SECONDS);
      assertEquals(duringClaim ? WorkContext.Cancellation.REMOTE : null, context.cancellation());
    } finally {
      workers.stopAndCancel();
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  /** Waits until the client has received the notifications sent before this. */
  private static void awaitNotifications(Client client, LinkedBlockingQueue<Client.Event> changes)
      throws Exception {
    if (client.queues().get("other").pausedAt() == null) client.queues().pause("other");
    else client.queues().resume("other");
    assertNotNull(changes.poll(10, TimeUnit.SECONDS), "The client didn't receive a notification");
  }
}
