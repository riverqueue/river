package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

class CancellationPollTest {
  private static final JobType<String> TYPE = JobType.of("cancellation_poll", String.class);
  @TempDir Path directory;
  @RegisterExtension final TestDatabase databases = new TestDatabase();
  private final LinkedBlockingQueue<Throwable> errors = new LinkedBlockingQueue<>();
  private final CompletableFuture<Void> listening = new CompletableFuture<>();
  private final CompletableFuture<WorkContext<String>> started = new CompletableFuture<>();
  private Client client;
  private RunHandle workers;

  @BeforeEach
  void open() {
    client = new Client(databases.open(directory.resolve("river.db")));
  }

  @AfterEach
  void stop() {
    workers.stopAndCancel();
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  /** Configures workers that only look for jobs when they start or are notified. */
  private Client.Builder workers() {
    return client.toBuilder()
        .queue("default", 1)
        .errorHandler(errors::add)
        .leadership(false)
        .observe(
            event -> {
              if (event.equals("listen_ready")) listening.complete(null);
            })
        .pollInterval(Duration.ofHours(1))
        .worker(
            TYPE,
            context -> {
              started.complete(context);
              context.awaitCancellation();
              context.checkCancelled();
            });
  }

  /** Requests cancellation without a notification, as if the client had missed it. */
  private void cancelSilently(long id) {
    var metadata = Map.of("cancel_attempted_at", "2020-01-01T00:00:00Z");
    client.jobs().update(id, JobUpdateOptions.builder().metadata(metadata).build());
  }

  @Test
  void pollsOnceWhenListeningStarts() throws Exception {
    var job = client.insert(TYPE, "missed").job();
    var release = new CompletableFuture<Void>().completeOnTimeout(null, 20, TimeUnit.SECONDS);
    workers =
        workers()
            .observe(
                event -> {
                  if (!event.equals("listen_ready")) return;
                  listening.complete(null);
                  release.join();
                })
            .build()
            .start();
    listening.get(10, TimeUnit.SECONDS);
    var context = started.get(10, TimeUnit.SECONDS);
    cancelSilently(job.id());
    assertFalse(context.awaitCancellation(Duration.ofMillis(200)), "Polled too often");
    release.complete(null);
    assertTrue(context.awaitCancellation(Duration.ofSeconds(10)));
  }

  @Test
  void pollsWhileAGracefulStopWaitsForActiveJobs() throws Exception {
    var job = client.insert(TYPE, "draining").job();
    workers = workers().stopTimeout(Duration.ofSeconds(1)).build().start();
    var context = started.get(10, TimeUnit.SECONDS);
    // By the time it gives up waiting for the job, everything else has stopped.
    assertThrows(RiverException.class, workers::stop);
    cancelSilently(job.id());
    assertTrue(context.awaitCancellation(Duration.ofSeconds(10)));
    workers.stop();
    assertEquals(Job.State.CANCELLED, client.jobs().get(job.id()).state());
  }

  @Test
  void aRetriedJobIsNotCancelledAgain() throws Exception {
    workers = workers().build().start();
    listening.get(10, TimeUnit.SECONDS);
    var later = InsertOptions.builder().scheduledAt(Instant.now().plusSeconds(3600)).build();
    var job = client.insert(TYPE, "retried", later).job();
    client.jobs().cancel(job.id());
    client.jobs().retry(job.id());
    // The notification that starts the job arrives after the one that cancelled it.
    assertNull(started.get(10, TimeUnit.SECONDS).cancellation());
  }
}
