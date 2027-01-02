package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

@SuppressWarnings("try")
class PilotServicesTest {
  private static final JobType<String> TYPE = JobType.of("pilot_services_test", String.class);
  @TempDir Path directory;
  @RegisterExtension final TestDatabase databases = new TestDatabase();
  private final LinkedBlockingQueue<Throwable> errors = new LinkedBlockingQueue<>();

  private interface Body {
    void run(Pilot.Term term) throws Exception;
  }

  private record Service(String name, Body body) implements Pilot.MaintenanceService {
    @Override
    public void run(Pilot.Term term) throws Exception {
      body.run(term);
    }
  }

  private Client client(Service... services) {
    return new Client(databases.open(directory.resolve("river.db")))
            .withPilot(
                new Pilot() {
                  @Override
                  public List<MaintenanceService> maintenanceServices(Client river) {
                    return List.of(services);
                  }
                })
            .toBuilder()
            .queue("default", 1)
            .errorHandler(errors::add)
            .pollOnly(true)
            .serviceInterval(Duration.ofMillis(100))
            .stopTimeout(Duration.ofSeconds(20))
            .worker(TYPE, context -> {})
            .build();
  }

  @Test
  void blockedServiceDoesNotDelayOthersOrScheduling() throws Exception {
    var blocked = new CountDownLatch(1);
    var release = new CompletableFuture<Void>();
    var passes = new CountDownLatch(3);
    var client =
        client(
            new Service(
                "blocked",
                term -> {
                  blocked.countDown();
                  release.join();
                  while (term.sleep(Duration.ofMinutes(1))) {}
                }),
            new Service(
                "healthy",
                term -> {
                  blocked.await();
                  while (term.sleep(Duration.ofMillis(10))) passes.countDown();
                }));
    try (var run = client.start()) {
      try {
        assertTrue(passes.await(10, TimeUnit.SECONDS));
        var scheduled = InsertOptions.builder().scheduledAt(Instant.now().plusMillis(200)).build();
        long id = client.insert(TYPE, "scheduled", scheduled).job().id();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (client.jobs().get(id).state() != Job.State.COMPLETED) {
          assertTrue(System.nanoTime() < deadline, "Scheduled job didn't run in time");
          Thread.sleep(20);
        }
      } finally {
        // Closing the handle waits for the blocked service.
        release.complete(null);
      }
    }
    assertTrue(errors.isEmpty(), errors::toString);
  }

  @Test
  void failedServiceIsReportedAndStartsAgain() throws Exception {
    var runs = new LinkedBlockingQueue<Pilot.Term>();
    var client =
        client(
            new Service(
                "flaky",
                term -> {
                  runs.add(term);
                  throw new IllegalStateException("unavailable");
                }));
    try (var run = client.start()) {
      assertNotNull(runs.poll(10, TimeUnit.SECONDS));
      assertNotNull(runs.poll(10, TimeUnit.SECONDS));
    }
    var error = errors.remove();
    assertEquals("Maintenance service flaky stopped before its term ended", error.getMessage());
    assertEquals("unavailable", error.getCause().getMessage());
  }

  @Test
  void newTermWaitsForEveryServiceOfTheLastOne() throws Exception {
    var prompt = new LinkedBlockingQueue<Pilot.Term>();
    var slow = new LinkedBlockingQueue<Pilot.Term>();
    var release = new CompletableFuture<Void>();
    var client =
        client(
            new Service(
                "prompt",
                term -> {
                  prompt.add(term);
                  while (term.sleep(Duration.ofMinutes(1))) {}
                }),
            new Service(
                "slow to stop",
                term -> {
                  slow.add(term);
                  while (term.sleep(Duration.ofMinutes(1))) {}
                  release.join();
                  throw new IllegalStateException("failures after the term are expected");
                }));
    try (var run = client.start()) {
      try {
        var first = slow.poll(10, TimeUnit.SECONDS);
        assertNotNull(first);
        assertNotNull(prompt.poll(10, TimeUnit.SECONDS));
        // Ends the term, as an expired lease that another client deleted would.
        client.transaction(
            connection -> {
              try (var statement = connection.createStatement()) {
                return statement.executeUpdate(
                    "DELETE FROM " + client.database().prefix() + "river_leader");
              }
            });
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (first.active() || !run.isLeader()) {
          assertTrue(System.nanoTime() < deadline, "No new term in time");
          Thread.sleep(5);
        }
        assertNull(prompt.poll(300, TimeUnit.MILLISECONDS), "Services of two terms overlap");
        release.complete(null);
        assertNotNull(prompt.poll(10, TimeUnit.SECONDS));
        assertNotNull(slow.poll(10, TimeUnit.SECONDS));
        assertFalse(first.active());
      } finally {
        // Closing the handle waits for the slow service.
        release.complete(null);
      }
    }
    assertTrue(errors.isEmpty(), errors::toString);
  }

  @Test
  void stoppingEndsTheTermAndWaitsForServices() throws Exception {
    var started = new CountDownLatch(1);
    var finished = new CompletableFuture<Boolean>();
    var client =
        client(
            new Service(
                "sleeping",
                term -> {
                  started.countDown();
                  boolean active = term.sleep(Duration.ofMinutes(1));
                  Thread.sleep(200);
                  finished.complete(active);
                }));
    try (var run = client.start()) {
      assertTrue(started.await(10, TimeUnit.SECONDS));
    }
    assertFalse(finished.getNow(true), "Stop must wait for a service whose sleep it ended");
    assertTrue(errors.isEmpty(), errors::toString);
  }
}
