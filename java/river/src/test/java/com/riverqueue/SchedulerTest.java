package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import javax.sql.DataSource;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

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
    var client = new Client(database);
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
            .observe(
                event -> {
                  if (event.equals("schedule_check")) scheduled.complete(null);
                })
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

  @Test
  void schedulesEveryDueJobInBatches() throws Exception {
    var queries = Collections.synchronizedList(new ArrayList<String>());
    var database = databases.open(directory.resolve("river.db"));
    var client = new Client(TestDatabase.observeQueries(database, queries::add));
    int jobs = BatchSize.DEFAULT + 1;
    var due = Instant.now().minus(Duration.ofMinutes(1));
    client.insertMany(
        IntStream.range(0, jobs)
            .mapToObj(
                i ->
                    TYPE.submission(
                        "args",
                        InsertOptions.builder().queue("queue" + i % 2).scheduledAt(due).build()))
            .toList());
    queries.clear();
    var errors = new LinkedBlockingQueue<Throwable>();
    var scheduled = new CompletableFuture<Void>();
    var workers =
        client.toBuilder()
            .queue("other", 1)
            .pollOnly(true)
            .serviceInterval(Duration.ofHours(1)) // Only one run happens during the test.
            .errorHandler(errors::add)
            .observe(
                event -> {
                  if (event.equals("schedule_check")) scheduled.complete(null);
                })
            .worker(TYPE, context -> {})
            .build()
            .start();
    try {
      scheduled.get(20, TimeUnit.SECONDS);
    } finally {
      workers.stop();
    }
    var query = JobQuery.builder().states(Job.State.SCHEDULED).build();
    assertTrue(client.jobs().list(query).jobs().isEmpty());
    long updates =
        queries.stream()
            .filter(
                sql ->
                    sql.contains("jobs_to_schedule") // Postgres
                        || sql.contains("state = 'available'\nWHERE id IN")) // SQLite
            .count();
    assertEquals(2, updates, "Each batch should take one statement");
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void jobsMadeAvailableEarlyRunOnceDue(boolean peer) throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    var client = new Client(database);
    var errors = new LinkedBlockingQueue<Throwable>();
    var worked = new CompletableFuture<Job<String>>();
    // The leader's own workers must not depend on the notification that it sends to others.
    var leading =
        peer
            ? client
            : new Client(
                beforeConnecting(
                    database,
                    "notifyDueQueues",
                    () -> worked.orTimeout(15, TimeUnit.SECONDS).join()));
    var listening = new CompletableFuture<Void>();
    var follower =
        client.toBuilder()
            .queue(peer ? "default" : "unused", 1)
            .leadership(false)
            .pollInterval(Duration.ofHours(1))
            .errorHandler(errors::add)
            .observe(
                event -> {
                  if (event.equals("listen_ready")) listening.complete(null);
                })
            .worker(TYPE, context -> worked.complete(context.job()))
            .build()
            .start();
    try {
      listening.get(5, TimeUnit.SECONDS);
      var due = Instant.now().plusSeconds(5);
      var options = InsertOptions.builder().scheduledAt(due).build();
      var job = client.insert(TYPE, "early", options).job();
      assertEquals(Job.State.SCHEDULED, job.state());
      var scheduled = new CompletableFuture<Void>();
      var leader =
          leading.toBuilder()
              .queue(peer ? "unused" : "default", 1)
              .pollInterval(Duration.ofHours(1))
              .pollOnly(!peer) // Its own workers don't need a notification.
              .maintenanceInterval(Duration.ofSeconds(10))
              .serviceInterval(Duration.ofHours(1)) // Only one run happens during the test.
              .errorHandler(errors::add)
              .observe(
                  event -> {
                    if (event.equals("schedule_check")) scheduled.complete(null);
                  })
              .worker(TYPE, context -> worked.complete(context.job()))
              .build()
              .start();
      try {
        scheduled.get(5, TimeUnit.SECONDS);
        assertEquals(Job.State.AVAILABLE, client.jobs().get(job.id()).state());
        assertTrue(Instant.now().isBefore(due), "The job must be scheduled before it's due");
        var attempt = worked.get(10, TimeUnit.SECONDS);
        assertFalse(attempt.attemptedAt().isBefore(attempt.scheduledAt()));
      } finally {
        leader.stop();
      }
    } finally {
      follower.stop();
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  /** The job is due in two seconds, though the client's clock says that it's overdue or later. */
  @ParameterizedTest
  @Tag("postgres")
  @ValueSource(longs = {-3, 15})
  void jobsRunOnceDueByTheDatabasesClock(long offset) throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    var client = new Client(TestDatabase.shiftClock(database, Duration.ofSeconds(offset)));
    var errors = new LinkedBlockingQueue<Throwable>();
    var worked = new CompletableFuture<Job<String>>();
    var due = Instant.now().plusSeconds(offset + 2);
    client.insert(TYPE, "early", InsertOptions.builder().scheduledAt(due).build());
    var workers =
        client.toBuilder()
            .queue("default", 1)
            .pollInterval(Duration.ofHours(1))
            .maintenanceInterval(Duration.ofSeconds(10))
            .errorHandler(errors::add)
            .worker(TYPE, context -> worked.complete(context.job()))
            .build()
            .start();
    try {
      var attempt = worked.get(10, TimeUnit.SECONDS);
      assertFalse(attempt.attemptedAt().isBefore(attempt.scheduledAt()));
      var late = Duration.between(attempt.scheduledAt(), attempt.attemptedAt());
      assertTrue(late.compareTo(Duration.ofSeconds(2)) < 0, late::toString);
    } finally {
      workers.stop();
    }
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  @Test
  void jobsInsertedDuringARunAreScheduledAfterIt() throws Exception {
    var runs = new AtomicInteger();
    var running = new CompletableFuture<Void>();
    var finish = new CompletableFuture<Void>();
    var scheduled = new CompletableFuture<Void>();
    var passes = new AtomicInteger();
    var client = new Client(databases.open(directory.resolve("river.db")));
    var workers =
        client
            .withPilot(
                new Pilot() {
                  // Runs after a pass has requested scheduling.
                  @Override
                  public void maintain(Client client, Instant now) {
                    // A third pass would request scheduling again.
                    if (passes.incrementAndGet() == 2) scheduled.join();
                  }
                })
            .toBuilder()
            .queue("other", 1)
            .pollOnly(true)
            .serviceInterval(Duration.ofHours(1))
            .observe(
                event -> {
                  // The first run has looked for jobs, but hasn't ended.
                  if (event.equals("schedule_check") && runs.incrementAndGet() == 1) {
                    running.complete(null);
                    finish.join();
                  }
                })
            .worker(TYPE, context -> {})
            .build()
            .start();
    try {
      running.get(5, TimeUnit.SECONDS);
      eventually(() -> passes.get() == 1);
      var past = InsertOptions.builder().scheduledAt(Instant.now().minusSeconds(60)).build();
      var hourly = Schedule.every(Duration.ofHours(1));
      workers.periodicJobs().add("periodic", hourly, TYPE, "args", past, true);
      eventually(() -> passes.get() == 2);
      var job = client.jobs().list(JobQuery.all()).jobs().getFirst();
      assertEquals(Job.State.SCHEDULED, job.state());
      finish.complete(null);
      eventually(() -> client.jobs().get(job.id()).state() == Job.State.AVAILABLE);
    } finally {
      finish.complete(null);
      scheduled.complete(null);
      workers.stop();
    }
  }

  @Test
  void aMalformedTimeDoesNotBlockOtherJobs() throws Exception {
    // Only SQLite can store text that isn't a time.
    var client = new Client(TestDatabase.sqlite(directory.resolve("river.db")));
    var past = InsertOptions.builder().scheduledAt(Instant.now().minusSeconds(60)).build();
    var malformed = client.insert(TYPE, "malformed", past).job();
    var healthy = client.insert(TYPE, "healthy", past).job();
    String table = client.database().prefix() + "river_job";
    execute(client, "UPDATE " + table + " SET scheduled_at='0000-00-00' WHERE id=?", malformed);
    var workers = client.toBuilder().queue("other", 1).worker(TYPE, context -> {}).build().start();
    try {
      eventually(() -> client.jobs().get(healthy.id()).state() == Job.State.AVAILABLE);
    } finally {
      workers.stop();
    }
    execute(client, "UPDATE " + table + " SET scheduled_at=created_at WHERE id=?", malformed);
    assertEquals(Job.State.AVAILABLE, client.jobs().get(malformed.id()).state());
  }

  private static void execute(Client client, String sql, Job<?> job) {
    client.transaction(
        connection -> {
          try (var statement = Sql.prepare(connection, sql, job.id())) {
            return statement.executeUpdate();
          }
        });
  }

  private static void eventually(java.util.function.BooleanSupplier condition) throws Exception {
    var deadline = Instant.now().plusSeconds(5);
    while (!condition.getAsBoolean() && Instant.now().isBefore(deadline)) Thread.sleep(5);
    assertTrue(condition.getAsBoolean());
  }

  @Test
  void jobsThatBecomeDueWhileSchedulingAreNotMissed() throws Exception {
    var due = new AtomicReference<Instant>();
    var waited = new AtomicBoolean();
    var database =
        TestDatabase.observeQueries(
            databases.open(directory.resolve("river.db")),
            sql -> {
              if (due.get() == null
                  || !(sql.contains("pg_notify") || sql.contains("INTO river_notification")))
                return;
              // The notification about the first job is being sent, and the second becomes due.
              while (!Instant.now().isAfter(due.get())) {
                waited.set(true);
                LockSupport.parkNanos(1_000_000);
              }
            });
    var client = new Client(database);
    var past = InsertOptions.builder().scheduledAt(Instant.now().minusSeconds(60)).build();
    client.insert(TYPE, "due", past);
    var fetched = new CompletableFuture<Void>();
    var worked = new LinkedBlockingQueue<String>();
    var workers =
        client
            .withPilot(
                new Pilot() {
                  @Override
                  public List<Client.Decoded> claim(
                      Connection connection,
                      Client.Driver driver,
                      Claim claim,
                      Client.Transaction<List<Client.Decoded>> next)
                      throws Exception {
                    var jobs = next.run(connection);
                    fetched.complete(null);
                    return jobs;
                  }

                  // Runs before the scheduler.
                  @Override
                  public void leadershipStarted() {
                    fetched.join();
                    var soon = Instant.now().plusSeconds(2);
                    var options = InsertOptions.builder().queue("early").scheduledAt(soon).build();
                    new Client(database).insert(TYPE, "early", options);
                    due.set(soon);
                  }
                })
            .toBuilder()
            .queue("early", 1)
            .pollInterval(Duration.ofHours(1))
            .pollOnly(true)
            .serviceInterval(Duration.ofHours(1)) // Only one run happens during the test.
            .worker(TYPE, context -> worked.add(context.job().args()))
            .build()
            .start();
    try {
      assertEquals("early", worked.poll(10, TimeUnit.SECONDS));
      assertTrue(waited.get(), "The job must have become due after it was scheduled");
    } finally {
      workers.stop();
    }
  }

  @Test
  void aFormerLeaderDoesNotSchedule() throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    var client = new Client(database);
    var past = InsertOptions.builder().scheduledAt(Instant.now().minusSeconds(60)).build();
    var job = client.insert(TYPE, "due", past).job();
    var connecting = new CompletableFuture<Void>();
    var connect = new CompletableFuture<Void>();
    var errors = new LinkedBlockingQueue<Throwable>();
    var blocked =
        beforeConnecting(
            database,
            "schedule",
            () -> {
              connecting.complete(null);
              connect.join();
            });
    var workers =
        new Client(blocked)
            .toBuilder()
                .queue("other", 1)
                .pollOnly(true)
                .errorHandler(errors::add)
                .worker(TYPE, context -> {})
                .build()
                .start();
    try {
      connecting.get(5, TimeUnit.SECONDS);
      var stopped = CompletableFuture.runAsync(workers::stop);
      eventually(() -> !workers.isLeader());
      connect.complete(null);
      stopped.get(10, TimeUnit.SECONDS);
    } finally {
      connect.complete(null);
      workers.stop();
    }
    assertEquals(Job.State.SCHEDULED, client.jobs().get(job.id()).state());
    assertTrue(errors.isEmpty(), () -> "Unexpected worker errors: " + errors);
  }

  /** Runs the action before a method of the worker runtime gets a connection. */
  private static Database beforeConnecting(
      Database database, String runtimeMethod, Runnable action) {
    var source =
        (DataSource)
            Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[] {DataSource.class},
                (proxy, method, args) -> {
                  if (!method.getName().equals("getConnection"))
                    throw new UnsupportedOperationException();
                  boolean matches =
                      StackWalker.getInstance()
                          .walk(
                              frames ->
                                  frames.anyMatch(
                                      frame ->
                                          frame.getClassName().endsWith("RunHandle")
                                              && frame.getMethodName().equals(runtimeMethod)));
                  if (matches) action.run();
                  return database.connection();
                });
    return new Database(source, database.dialect()).withSchema(database.schema());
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
