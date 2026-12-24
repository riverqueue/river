package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

class DispatcherIsolationTest {
  @RegisterExtension final TestDatabase databases = new TestDatabase();
  @TempDir Path directory;

  @Test
  void failedQueueDoesNotBlockClaimsHeartbeatsOrCancellation() throws Exception {
    var type = JobType.of("dispatch", String.class);
    var broken = new AtomicReference<String>();
    var failing = new AtomicBoolean(true);
    var claimError = new IllegalArgumentException("claim failed");
    var heartbeatError = new IllegalArgumentException("heartbeat failed");
    var errors = new LinkedBlockingQueue<Throwable>();
    var heartbeat = new CompletableFuture<String>();
    var started = new LinkedBlockingQueue<WorkContext<String>>();
    var client =
        new Client(databases.open(directory.resolve("river.db")))
            .toBuilder()
                .queue("first", 1)
                .queue("second", 1)
                .pollOnly(true)
                .pollInterval(Duration.ofHours(1))
                .serviceInterval(Duration.ofMillis(50))
                .leadership(false)
                .errorHandler(errors::add)
                .worker(
                    type,
                    context -> {
                      started.add(context);
                      if (!context.job().queue().equals(broken.get())) context.awaitCancellation();
                    })
                .build()
                .withPilot(
                    new Pilot() {
                      @Override
                      public List<Client.Decoded> claim(
                          Connection connection,
                          Client.Driver driver,
                          Claim claim,
                          Client.Transaction<List<Client.Decoded>> next)
                          throws Exception {
                        // Fail the first queue visited, independent of map iteration order.
                        broken.compareAndSet(null, claim.queue());
                        if (failing.get() && claim.queue().equals(broken.get())) throw claimError;
                        return next.run(connection);
                      }

                      @Override
                      public void producer(
                          Connection connection, Client.Driver driver, Producer producer) {
                        if (broken.get() == null || producer.paused()) return;
                        if (failing.get() && producer.queue().equals(broken.get()))
                          throw heartbeatError;
                        heartbeat.complete(producer.queue());
                      }
                    });
    for (String queue : List.of("first", "second"))
      client.insert(type, queue, InsertOptions.builder().queue(queue).build());

    var run = client.start();
    try {
      for (var cause : List.of(claimError, heartbeatError)) {
        var error = errors.poll(5, TimeUnit.SECONDS);
        assertNotNull(error);
        assertSame(cause, error.getCause());
        assertTrue(error.getMessage().contains(broken.get()));
      }
      var healthy = started.poll(5, TimeUnit.SECONDS);
      assertNotNull(healthy);
      assertNotEquals(broken.get(), healthy.job().queue());
      assertEquals(healthy.job().queue(), heartbeat.get(5, TimeUnit.SECONDS));
      client.jobs().cancel(healthy.job().id());
      assertTrue(healthy.awaitCancellation(Duration.ofSeconds(5)));
      assertEquals(WorkContext.Cancellation.REMOTE, healthy.cancellation());

      failing.set(false);
      var recovered = started.poll(5, TimeUnit.SECONDS);
      assertNotNull(recovered);
      assertEquals(broken.get(), recovered.job().queue());
    } finally {
      run.stopAndCancel();
    }
  }
}
