package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

/** Two attempts of a job can overlap in one client, such as when a job is rescued and restarted. */
class AttemptSupervisionTest {
  private static final JobType<String> TYPE = JobType.of("attempt_supervision", String.class);
  private static final int WAIT = 10;
  @RegisterExtension final TestDatabase databases = new TestDatabase();
  @TempDir Path directory;
  private final LinkedBlockingQueue<Throwable> errors = new LinkedBlockingQueue<>();

  private Client client() {
    return new Client(databases.open(directory.resolve("river.db")));
  }

  private Client.Builder workers(Client client, Workers.Handler<String> handler) {
    return client.toBuilder()
        .queue("default", 2)
        .pollOnly(true)
        .pollInterval(Duration.ofMillis(10))
        .leadership(false)
        .stopTimeout(Duration.ofSeconds(WAIT))
        .errorHandler(errors::add)
        .worker(TYPE, handler);
  }

  /** Makes the job available again while this attempt of it keeps running. */
  private static void replace(WorkContext<String> context) {
    var client = context.client();
    client.transaction(context::complete);
    client.jobs().retry(context.job().id());
  }

  @Test
  void aReplacedAttemptStillTimesOut() throws Exception {
    var cause = new CompletableFuture<WorkContext.Cancellation>();
    var replaced = new CountDownLatch(1);
    var client = client();
    var workers =
        workers(
                client,
                new Workers.Handler<>() {
                  @Override
                  public Duration timeout(Job<String> job) {
                    return job.attempt() == 1 ? Duration.ofSeconds(1) : Duration.ofHours(1);
                  }

                  @Override
                  public void work(WorkContext<String> context) throws Exception {
                    if (context.job().attempt() > 1) {
                      replaced.countDown();
                      context.awaitCancellation();
                      return;
                    }
                    replace(context);
                    assertTrue(replaced.await(WAIT, TimeUnit.SECONDS));
                    context.awaitCancellation(Duration.ofSeconds(WAIT));
                    cause.complete(context.cancellation());
                  }
                })
            .build()
            .start();
    try {
      client.insert(TYPE, "job");
      assertEquals(WorkContext.Cancellation.TIMEOUT, cause.get(2 * WAIT, TimeUnit.SECONDS));
    } finally {
      workers.stopAndCancel();
    }
    assertTrue(errors.isEmpty(), errors::toString);
  }

  @Test
  void stoppingCancelsEveryAttempt() throws Exception {
    var causes = new LinkedBlockingQueue<String>();
    var replaced = new CountDownLatch(1);
    var client = client();
    var workers =
        workers(
                client,
                context -> {
                  if (context.job().attempt() == 1) replace(context);
                  else replaced.countDown();
                  context.awaitCancellation(Duration.ofSeconds(WAIT));
                  causes.add(context.job().attempt() + " " + context.cancellation());
                })
            .build()
            .start();
    try {
      client.insert(TYPE, "job");
      assertTrue(replaced.await(WAIT, TimeUnit.SECONDS));
    } finally {
      workers.stopAndCancel();
    }
    assertEquals(java.util.Set.of("1 SHUTDOWN", "2 SHUTDOWN"), java.util.Set.copyOf(causes));
    assertTrue(errors.isEmpty(), errors::toString);
  }

  @Test
  void aCancellationReachesAnAttemptThatIsStillStarting() throws Exception {
    var cancelled = new LinkedBlockingQueue<Integer>();
    var claimed = new CompletableFuture<Void>();
    var listening = new CompletableFuture<Void>();
    var release = new CompletableFuture<Void>();
    var replace = new CompletableFuture<Void>();
    var client =
        client()
            .withPilot(
                new Pilot() {
                  @Override
                  public JsonNode decode(Job<JsonNode> job) {
                    if (job.attempt() == 2 && job.state() == Job.State.RUNNING) {
                      claimed.complete(null);
                      release.join();
                    }
                    return job.args();
                  }
                });
    var workers =
        workers(
                client,
                context -> {
                  if (context.job().attempt() == 1) {
                    replace.join();
                    replace(context);
                  }
                  context.awaitCancellation(Duration.ofSeconds(WAIT));
                  if (context.isCancelled()) cancelled.add(context.job().attempt());
                })
            .pollOnly(false)
            .observe(
                event -> {
                  if (event.equals("listen_ready")) listening.complete(null);
                })
            .build()
            .start();
    try {
      listening.get(WAIT, TimeUnit.SECONDS);
      var job = client.insert(TYPE, "job").job();
      replace.complete(null);
      claimed.get(WAIT, TimeUnit.SECONDS);
      new Client(client.database()).jobs().cancel(job.id());
      assertEquals(1, cancelled.poll(WAIT, TimeUnit.SECONDS));
      release.complete(null);
      assertEquals(2, cancelled.poll(WAIT / 2, TimeUnit.SECONDS));
    } finally {
      replace.complete(null);
      release.complete(null);
      workers.stopAndCancel();
    }
    assertTrue(errors.isEmpty(), errors::toString);
  }

  @Test
  void anAttemptIsInterruptedAfterAnotherFinishes() throws Exception {
    var finish = new CountDownLatch(1);
    var finished = new CountDownLatch(1);
    var interrupted = new CompletableFuture<Boolean>();
    var replaced = new CountDownLatch(1);
    var client =
        client()
            .withPilot(
                new Pilot() {
                  @Override
                  public void afterAttempt(
                      Connection connection, Client.Driver driver, Job<JsonNode> original) {
                    if (original.attempt() == 1) finished.countDown();
                  }
                });
    var workers =
        workers(
                client,
                context -> {
                  if (context.job().attempt() == 1) {
                    replace(context);
                    assertTrue(finish.await(WAIT, TimeUnit.SECONDS));
                    return;
                  }
                  replaced.countDown();
                  try {
                    // Ignores its cancellation.
                    TimeUnit.SECONDS.sleep(WAIT);
                    interrupted.complete(false);
                  } catch (InterruptedException error) {
                    interrupted.complete(true);
                    throw error;
                  }
                })
            .stuckThreshold(Duration.ofMillis(50))
            .build()
            .start();
    try {
      client.insert(TYPE, "job");
      assertTrue(replaced.await(WAIT, TimeUnit.SECONDS));
      finish.countDown();
      assertTrue(finished.await(WAIT, TimeUnit.SECONDS));
    } finally {
      workers.stopAndCancel();
    }
    assertTrue(interrupted.get(WAIT, TimeUnit.SECONDS));
  }

  @Test
  void interruptingAStuckAttemptSparesItsReplacement() throws Exception {
    var interrupted = new LinkedBlockingQueue<Integer>();
    var replace = new CountDownLatch(1);
    var replaced = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var client = client();
    var workers =
        workers(
                client,
                new Workers.Handler<>() {
                  @Override
                  public Duration timeout(Job<String> job) {
                    return job.attempt() == 1 ? Duration.ofMillis(1) : Duration.ofHours(1);
                  }

                  @Override
                  public void work(WorkContext<String> context) throws Exception {
                    try {
                      if (context.job().attempt() == 1) {
                        assertTrue(replace.await(WAIT, TimeUnit.SECONDS));
                        replace(context);
                      } else replaced.countDown();
                      release.await(WAIT, TimeUnit.SECONDS);
                    } catch (InterruptedException error) {
                      interrupted.add(context.job().attempt());
                      throw error;
                    }
                  }
                })
            .observe(
                event -> {
                  if (!event.equals("stuck_job")) return;
                  // Start the replacement between finding the stuck attempt and interrupting it.
                  replace.countDown();
                  try {
                    assertTrue(replaced.await(WAIT, TimeUnit.SECONDS));
                  } catch (InterruptedException error) {
                    throw new AssertionError(error);
                  }
                })
            .stuckThreshold(Duration.ofMillis(1))
            .build()
            .start();
    try {
      client.insert(TYPE, "job");
      assertEquals(1, interrupted.poll(2 * WAIT, TimeUnit.SECONDS));
    } finally {
      release.countDown();
      workers.stop();
    }
    assertTrue(interrupted.isEmpty(), interrupted::toString);
    assertTrue(errors.isEmpty(), errors::toString);
  }

  @Test
  void everyAttemptCountsTowardTheWorkerLimit() throws Exception {
    var polls = new AtomicInteger();
    var release = new CountDownLatch(1);
    var replaced = new CountDownLatch(1);
    var others = new AtomicInteger();
    var client =
        client()
            .withPilot(
                new Pilot() {
                  @Override
                  public int workerLimit(String queue, int configured) {
                    polls.incrementAndGet();
                    return configured;
                  }
                });
    var workers =
        workers(
                client,
                context -> {
                  if (context.args().equals("other")) {
                    others.incrementAndGet();
                    return;
                  }
                  if (context.job().attempt() == 1) replace(context);
                  else replaced.countDown();
                  assertTrue(release.await(WAIT, TimeUnit.SECONDS));
                })
            .build()
            .start();
    try {
      client.insert(TYPE, "job");
      assertTrue(replaced.await(WAIT, TimeUnit.SECONDS));
      client.insert(TYPE, "other");
      int seen = polls.get();
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT);
      while (polls.get() < seen + 10 && System.nanoTime() - deadline < 0) Thread.sleep(5);
      assertTrue(polls.get() >= seen + 10);
      assertEquals(0, others.get());
      release.countDown();
      while (others.get() == 0 && System.nanoTime() - deadline < 0) Thread.sleep(5);
      assertEquals(1, others.get());
    } finally {
      release.countDown();
      workers.stopAndCancel();
    }
    assertTrue(errors.isEmpty(), errors::toString);
  }
}
