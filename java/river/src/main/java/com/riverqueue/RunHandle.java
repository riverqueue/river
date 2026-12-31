package com.riverqueue;

import com.riverqueue.Client.Event;
import com.riverqueue.Client.EventKind;
import com.riverqueue.Workers.Handler;
import com.riverqueue.Workers.Registration;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Stream;
import org.postgresql.PGConnection;
import tools.jackson.databind.JsonNode;

/**
 * One execution of a client's worker runtime. Close this handle to stop fetching and drain active
 * jobs. Stopping this handle never stops a later run of the same client.
 */
public final class RunHandle implements AutoCloseable {
  private static final int CANCEL_POLL_BATCH_SIZE = 1000;
  private static final Duration PENDING_CANCELLATION_RETENTION = Duration.ofMinutes(1);
  // Like Go's queue and notification poll intervals.
  private static final Duration CONTROL_POLL_INTERVAL = Duration.ofSeconds(2);
  private static final Duration CONTROL_POLL_INTERVAL_LISTENING = Duration.ofMinutes(1);
  private static final Duration LISTENER_STALLED_AFTER = Duration.ofSeconds(1);
  private static final int QUEUE_EVENT_LIMIT = 1000;
  private static final Duration LISTENER_CHECK_INTERVAL = Duration.ofSeconds(5);
  private static final Duration LISTENER_CHECK_TIMEOUT = Duration.ofSeconds(10);
  private static final int COMPLETE_BATCH_SIZE = 5000;
  private static final long COMPLETE_BATCH_LENGTH = 64L * 1024 * 1024;
  private static final int COMPLETE_TRIES = 3;
  private static final Duration COMPLETE_TIMEOUT = Duration.ofSeconds(10);
  private static final Duration DATABASE_CLOCK_INTERVAL = Duration.ofSeconds(10);
  private static final int MAX_ATTEMPTED_BY = 100;
  static final Duration QUEUE_RETENTION = Duration.ofDays(1);

  // Every attempt being worked, by its identity. Attempts of one job overlap if it's rescued or
  // retried while an earlier attempt's handler still runs, and each needs its own supervision.
  private final Map<Object, WorkContext<?>> attempts = new ConcurrentHashMap<>();
  // The latest attempt of each job, for finding the one that a cancellation is meant for.
  private final Map<Long, WorkContext<?>> latest = new ConcurrentHashMap<>();
  private final Map<Long, Long> pendingCancellation = new ConcurrentHashMap<>();
  private final BatchSize cleanJobsBatch = new BatchSize();
  private final BatchSize cleanNotificationsBatch = new BatchSize();
  private final BatchSize cleanQueuesBatch = new BatchSize();
  private final BatchSize rescueBatch = new BatchSize();
  private final BatchSize scheduleBatch = new BatchSize();
  private final AtomicBoolean cleanupBusy = new AtomicBoolean();
  private final AtomicBoolean extensionBusy = new AtomicBoolean();
  private final AtomicBoolean rescueBusy = new AtomicBoolean();
  private final AtomicBoolean maintenanceBusy = new AtomicBoolean();
  private final AtomicBoolean reindexBusy = new AtomicBoolean();
  private final AtomicBoolean scheduleBusy = new AtomicBoolean();
  private final AtomicReference<Instant> scheduleRequest = new AtomicReference<>();
  private volatile Instant nextReindex = Instant.MAX;
  private final Client.Builder config;
  private final AtomicBoolean cancelPollDue = new AtomicBoolean();
  private final AtomicBoolean pendingCompletionWake = new AtomicBoolean();
  private final RetryPolicy defaultRetryPolicy = RetryPolicy.defaults();
  private final java.util.concurrent.BlockingQueue<Completion> completions =
      new java.util.concurrent.LinkedBlockingQueue<>();
  // Producers must finish handing off committed claims before the worker executor closes.
  private final ExecutorService producerExecutor = Executors.newVirtualThreadPerTaskExecutor();
  // Claims may commit after stop's active-map scan; launch must see the cancellation request.
  private volatile boolean cancelOnStop;
  private boolean stopFinalized;
  private final ReentrantLock stopLock = new ReentrantLock();
  private final ReentrantLock sqliteWriteHint = new ReentrantLock(true);
  private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
  private final PriorityBlockingQueue<FetchWakeup> fetchWakeups = new PriorityBlockingQueue<>();
  private volatile DatabaseTime databaseTime;
  private final String id;
  private final Protocol.Dispatcher notifications;
  // Blocking under monitor locks pins virtual threads on Java 21; use locks that allow yielding.
  private final ReentrantLock leadershipLock = new ReentrantLock();
  private volatile LeadershipTerm leaderTerm;
  private Instant initializedTerm;
  private Instant resigningTerm;
  private final AtomicBoolean resignRequested = new AtomicBoolean();
  // Reading a queue and running subscribers can take long, which must not hold up the listener.
  private final BlockingQueue<Protocol.QueueNotice> queueEvents =
      new LinkedBlockingQueue<>(QUEUE_EVENT_LIMIT);
  private volatile boolean listenerEnded;
  private long leaderEligibleAt = System.nanoTime();
  // When the listener last read notifications. It can stop for a while without failing, such as
  // when an application's error handler or observer is slow.
  private volatile long listenedAt = System.nanoTime() - LISTENER_STALLED_AFTER.toNanos();
  private volatile long listeningSince = System.nanoTime();
  private final Map<String, QueueProducer> producers = new ConcurrentHashMap<>();
  private final PeriodicJobBundle periodic;
  private final AtomicBoolean periodicChanged = new AtomicBoolean();
  private final Semaphore leadershipWake = new Semaphore(0);
  private final Client river;
  private Runnable unsubscribeInsert = () -> {};
  private final AtomicBoolean running = new AtomicBoolean(true);

  RunHandle(Client river, Client.Builder config) {
    this.config = config;
    this.river = river;
    id = river.id();
    notifications =
        new Protocol.Dispatcher(
            id, latest, pendingCancellation, this::queueNotification, this::leadershipNotification);
    periodic =
        new PeriodicJobBundle(
            config.periodic,
            config.leadership,
            running::get,
            () -> {
              if (periodicChanged.compareAndSet(false, true) && isLeader())
                leadershipWake.release();
            });
    if (config.queues.isEmpty() || config.handlers.isEmpty())
      throw new IllegalArgumentException("Client.start requires queues and handlers");
  }

  void abortStart() {
    running.set(false);
    cancelOnStop = true;
    unsubscribeInsert.run();
    producerExecutor.shutdownNow();
    leadershipWake.release();
    executor.shutdownNow();
    try {
      if (!producerExecutor.awaitTermination(config.stopTimeout.toNanos(), TimeUnit.NANOSECONDS)
          || !executor.awaitTermination(config.stopTimeout.toNanos(), TimeUnit.NANOSECONDS))
        throw new RiverException(RiverException.Code.REJECTED, "Failed startup did not stop");
    } catch (InterruptedException error) {
      Thread.currentThread().interrupt();
      throw new RiverException(
          RiverException.Code.REJECTED, "Interrupted stopping failed startup", error);
    }
    river.stopped(this);
  }

  /** Adds or updates a queue in this run without changing client configuration. */
  public void addQueue(String name, int maxWorkers) {
    validateQueue(name, maxWorkers);
    while (running.get()) {
      var producer = producers.computeIfAbsent(name, QueueProducer::new);
      if (producer.configure(maxWorkers)) return;
    }
    throw new IllegalStateException("Run is stopping");
  }

  /** Returns the client whose runtime this handle controls. */
  public Client client() {
    return river;
  }

  /** Stops this run gracefully; equivalent to {@link #stop()}. */
  @Override
  public void close() {
    stop();
  }

  /** Returns the owning client's ID. */
  public String id() {
    return id;
  }

  /** Reports whether this runtime still trusts its committed leadership lease. */
  public boolean isLeader() {
    return isLeader(System.nanoTime());
  }

  boolean isLeader(long now) {
    var term = leaderTerm;
    return running.get() && term != null && term.active(now);
  }

  void launch() {
    // Validate all registrations before any queue can claim work.
    config.queues.forEach(
        (name, workers) -> {
          var producer = new QueueProducer(name);
          producer.paused = heartbeat(name, workers, false);
          producer.maxWorkers = workers;
          producers.put(name, producer);
        });
    unsubscribeInsert = river.onInsertCommit(this::wakeQueue);
    if (config.pollOnly) listenerEnded = true;
    else
      executor.submit(
          () -> {
            try {
              listen();
            } finally {
              listenerEnded = true;
            }
          });
    executor.submit(this::publishQueueEvents);
    executor.submit(this::completeBatches);
    executor.submit(this::supervise);
    executor.submit(this::pollCancellations);
    executor.submit(this::scheduledWakeups);
    if (config.leadership) executor.submit(this::elect);
    producers.values().forEach(producerExecutor::execute);
  }

  /** Returns this runtime's live, thread-safe periodic job bundle. */
  public PeriodicJobBundle periodicJobs() {
    return periodic;
  }

  /** Drains and removes a queue from this run without changing client configuration. */
  public void removeQueue(String name) {
    var producer = producers.get(name);
    if (producer == null || !producer.remove())
      throw new RiverException(RiverException.Code.NOT_FOUND, "Queue not configured: " + name);
  }

  /**
   * Stops fetching jobs and waits for active attempts to finish. A timeout leaves attempts running;
   * call again to continue waiting, or use {@link #stopAndCancel()} to request cancellation.
   */
  public void stop() {
    stop(false);
  }

  private void stop(boolean cancel) {
    if (running.getAndSet(false)) {
      unsubscribeInsert.run();
      leadershipWake.release();
    }
    if (cancel) cancelOnStop = true;
    long deadline = System.nanoTime() + config.stopTimeout.toNanos();
    if (cancel)
      attempts.values().forEach(c -> c.requestCancellation(WorkContext.Cancellation.SHUTDOWN));
    producerExecutor.shutdown();
    wakeAll();
    try {
      if (!producerExecutor.awaitTermination(
          Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS))
        throw new RiverException(
            RiverException.Code.REJECTED, "Dispatcher did not stop within the stop deadline");
      executor.shutdown();
      if (!executor.awaitTermination(
          Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS))
        throw new RiverException(
            RiverException.Code.REJECTED, "Workers have not stopped within the stop deadline");
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RiverException(RiverException.Code.REJECTED, "Interrupted waiting for workers", e);
    }
    stopLock.lock();
    try {
      if (!stopFinalized) {
        RuntimeException failure = null;
        for (var producer : producers.values()) {
          try {
            producer.pause(deadline);
          } catch (RuntimeException error) {
            if (failure == null) failure = error;
            else failure.addSuppressed(error);
          }
        }
        try {
          resign();
        } catch (RuntimeException error) {
          if (failure == null) failure = error;
          else failure.addSuppressed(error);
        }
        if (failure != null) throw failure;
        stopFinalized = true;
      }
    } finally {
      stopLock.unlock();
    }
    river.stopped(this);
  }

  /** Stops fetching, requests cancellation of active attempts, and waits for them to finish. */
  public void stopAndCancel() {
    stop(true);
  }

  private void wakeAll() {
    producers.values().forEach(QueueProducer::wake);
  }

  private void wakeQueue(String name) {
    if (name.equals("*")) wakeAll();
    else {
      var producer = producers.get(name);
      if (producer != null) producer.wake();
    }
  }

  // A queue serializes its own claims, registration changes and heartbeats. Never
  // wait for its lock to notify it: the listener serves every queue.
  private final class QueueProducer implements Runnable {
    private final String name;
    private final ReentrantLock lock = new ReentrantLock(true);
    private final Condition drainWait = lock.newCondition();
    private final Semaphore wake = new Semaphore(0);
    private boolean draining;
    private int maxWorkers;
    // Read again whether the queue is paused, because a notification may have been lost.
    private volatile boolean controlPollDue;
    // Guards the fields below, without waiting for a claim.
    private final ReentrantLock pauseLock = new ReentrantLock();
    private boolean paused;
    private long pauseRevision;

    QueueProducer(String name) {
      this.name = name;
    }

    private long activeCount() {
      return attempts.values().stream().filter(c -> c.job().queue().equals(name)).count();
    }

    // A concurrent removal or failed registration may have retired this producer.
    boolean configure(int workers) {
      lock.lock();
      try {
        if (producers.get(name) != this) return false;
        if (!running.get()) throw new IllegalStateException("Run is stopping");
        if (draining) throw new IllegalStateException("Queue is draining: " + name);
        boolean starting = maxWorkers == 0;
        long revision = pauseRevision();
        try {
          boolean stored = heartbeat(name, workers, false);
          if (starting) initializePaused(stored, revision);
        } catch (RuntimeException | Error error) {
          if (starting) producers.remove(name, this);
          throw error;
        }
        maxWorkers = workers;
        // If shutdown wins the race to submit, leave the registration for its final heartbeat.
        if (starting) producerExecutor.execute(this);
        else wake();
        return true;
      } finally {
        lock.unlock();
      }
    }

    // Starting with a paused queue isn't an event. A notification that arrived meanwhile is newer.
    private void initializePaused(boolean value, long revision) {
      pauseLock.lock();
      try {
        if (pauseRevision == revision) paused = value;
        else controlPollDue = true;
      } finally {
        pauseLock.unlock();
      }
    }

    private boolean isPaused() {
      pauseLock.lock();
      try {
        return paused;
      } finally {
        pauseLock.unlock();
      }
    }

    private void lockUntil(long deadline) throws InterruptedException {
      if (!lock.tryLock(deadline - System.nanoTime(), TimeUnit.NANOSECONDS))
        throw new RiverException(RiverException.Code.REJECTED, "Queue did not drain: " + name);
    }

    void pause(long deadline) {
      try {
        lockUntil(deadline);
        try {
          if (maxWorkers > 0 && producers.get(name) == this) heartbeat(name, maxWorkers, true);
        } finally {
          lock.unlock();
        }
      } catch (InterruptedException error) {
        Thread.currentThread().interrupt();
        throw new RiverException(
            RiverException.Code.REJECTED, "Interrupted pausing queue: " + name, error);
      }
    }

    private long pauseRevision() {
      pauseLock.lock();
      try {
        return pauseRevision;
      } finally {
        pauseLock.unlock();
      }
    }

    // Read again if a notification arrived meanwhile, since either may be newer.
    private void pollPaused() {
      long revision = pauseRevision();
      boolean stored = readPaused(name);
      if (!setPaused(stored, revision)) controlPollDue = true;
    }

    /** Applies a pause or resume that the queue's row or a notification reports. */
    void setPaused(boolean value) {
      setPaused(value, null);
    }

    private boolean setPaused(boolean value, Long expectedRevision) {
      boolean dropped;
      pauseLock.lock();
      try {
        if (expectedRevision != null && pauseRevision != expectedRevision) return false;
        pauseRevision++;
        if (paused == value) return true;
        paused = value;
        // Like Go, don't wait if too many events are left. The queue is paused or resumed anyway.
        dropped = !queueEvents.offer(new Protocol.QueueNotice(name, value ? "pause" : "resume"));
      } finally {
        pauseLock.unlock();
      }
      // Jobs may have been waiting for the queue to resume.
      if (!value) wake();
      if (dropped)
        report(
            new RiverException(
                RiverException.Code.REJECTED,
                "Dropped the "
                    + (value ? "pause" : "resume")
                    + " event of queue "
                    + name
                    + ": too many are waiting"));
      return true;
    }

    boolean remove() {
      long deadline = System.nanoTime() + config.stopTimeout.toNanos();
      try {
        lockUntil(deadline);
        try {
          if (!running.get() || producers.get(name) != this || maxWorkers == 0 || draining)
            return false;
          draining = true;
          try {
            // Keep reporting this queue while committed claims finish.
            while (activeCount() > 0) {
              long left = deadline - System.nanoTime();
              if (left <= 0)
                throw new RiverException(
                    RiverException.Code.REJECTED, "Queue did not drain: " + name);
              // Completions never wait on a lock held across a claim. Release it
              // between checks so the producer can still send heartbeats.
              drainWait.awaitNanos(Math.min(left, TimeUnit.MILLISECONDS.toNanos(10)));
            }
            if (!running.get()) throw new IllegalStateException("Run is stopping");
            heartbeat(name, maxWorkers, true);
            producers.remove(name, this);
            return true;
          } finally {
            draining = false;
            // Exit if removed, or recheck work that arrived during a failed drain.
            wake();
          }
        } finally {
          lock.unlock();
        }
      } catch (InterruptedException error) {
        Thread.currentThread().interrupt();
        throw new RiverException(
            RiverException.Code.REJECTED, "Interrupted draining queue: " + name, error);
      }
    }

    @Override
    public void run() {
      long nextPoll = System.nanoTime();
      long nextReport = nextPoll + config.serviceInterval.toNanos();
      long lastControlPoll = nextPoll;
      boolean controlPollFailed = false;
      boolean notified = false;
      while (running.get()) {
        RuntimeException claimFailure = null;
        RuntimeException controlFailure = null;
        RuntimeException reportFailure = null;
        lock.lock();
        try {
          if (!running.get() || producers.get(name) != this) return;
          long now = System.nanoTime();
          // Without notifications, polling is the only way to learn that the queue was paused or
          // resumed. With them, it's a slower fallback for those lost while not listening.
          long controlInterval =
              (listening(now) && !controlPollFailed
                      ? CONTROL_POLL_INTERVAL_LISTENING
                      : CONTROL_POLL_INTERVAL)
                  .toNanos();
          if (controlPollDue || now - lastControlPoll >= controlInterval) {
            controlPollDue = false;
            lastControlPoll = now;
            try {
              pollPaused();
              controlPollFailed = false;
            } catch (Throwable error) {
              controlPollFailed = true;
              controlFailure =
                  new IllegalStateException(
                      "Polling whether queue " + name + " is paused failed", error);
            }
          }
          if (draining) {
            nextPoll = nextReport;
          } else if (notified || now - nextPoll >= 0) {
            nextPoll = now + config.pollInterval.toNanos();
            try {
              int available = river.pilot().workerLimit(name, maxWorkers) - (int) activeCount();
              // Reading the queue's controls can take a while.
              if (available > 0 && running.get() && !isPaused()) claim(name, available);
            } catch (Throwable error) {
              nextPoll = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(100);
              claimFailure =
                  new IllegalStateException(
                      "Claim failed for queue " + name + ": " + error.getMessage(), error);
            }
          }
          if (running.get() && System.nanoTime() - nextReport >= 0) {
            try {
              heartbeat(name, maxWorkers, false);
            } catch (Throwable error) {
              reportFailure =
                  new IllegalStateException("Heartbeat failed for queue " + name, error);
            }
            nextReport = System.nanoTime() + config.serviceInterval.toNanos();
          }
        } finally {
          lock.unlock();
        }
        if (claimFailure != null) report(claimFailure);
        if (controlFailure != null) report(controlFailure);
        if (reportFailure != null) report(reportFailure);
        long now = System.nanoTime();
        // Wake up often enough to notice when the listener stops hearing about pauses.
        long wait =
            Math.min(CONTROL_POLL_INTERVAL.toNanos(), Math.min(nextPoll - now, nextReport - now));
        try {
          notified =
              wake.tryAcquire(
                  Math.max(TimeUnit.MILLISECONDS.toNanos(10), wait), TimeUnit.NANOSECONDS);
          if (wake.drainPermits() > 0) notified = true;
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          return;
        }
      }
    }

    void wake() {
      wake.release();
    }
  }

  // Listening stops as soon as the runtime does.
  private boolean listening(long now) {
    return running.get() && now - listenedAt < LISTENER_STALLED_AFTER.toNanos();
  }

  // Without notifications, polling is the only way to learn about cancellations. With them, it's a
  // slower fallback for notifications lost while not listening. Like Go, keep polling while a
  // graceful stop waits for active jobs.
  private void pollCancellations() {
    long lastPoll = System.nanoTime();
    long lastFallback = lastPoll;
    boolean failed = false;
    while (running.get() || !producerExecutor.isTerminated() || !attempts.isEmpty()) {
      try {
        Thread.sleep(50);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        return;
      }
      long now = System.nanoTime();
      pendingCancellation
          .entrySet()
          .removeIf(entry -> now - entry.getValue() > PENDING_CANCELLATION_RETENTION.toNanos());
      // The fallback keeps its own time, so that other polls that fail can't postpone it.
      boolean fallback = now - lastFallback >= CONTROL_POLL_INTERVAL_LISTENING.toNanos();
      // A failed poll may have been the one that catches up after listening began, so it's
      // repeated.
      boolean frequent =
          (failed || !listening(now)) && now - lastPoll >= CONTROL_POLL_INTERVAL.toNanos();
      if (!cancelPollDue.getAndSet(false) && !fallback && !frequent) continue;
      if (fallback) lastFallback = now;
      if (frequent) lastPoll = now;
      try {
        pollCancellationsOnce();
        failed = false;
      } catch (Throwable error) {
        failed = true;
        lastPoll = now;
        report(new IllegalStateException("Polling for job cancellations failed", error));
      }
    }
  }

  private void pollCancellationsOnce() {
    // Snapshot attempts rather than IDs. By the time the query returns, a job may have finished and
    // been retried, with a new attempt running under the same ID that must not be cancelled.
    var polled = Map.copyOf(latest);
    var ids = List.copyOf(polled.keySet());
    for (int start = 0; start < ids.size(); start += CANCEL_POLL_BATCH_SIZE) {
      var batch = ids.subList(start, Math.min(ids.size(), start + CANCEL_POLL_BATCH_SIZE));
      var cancelled =
          river.transaction(
              c -> {
                var result = new ArrayList<Long>();
                try (var statement =
                    Sql.prepareNamed(
                        c,
                        Sql.query(river.database(), "JobGetCancelRequested"),
                        Sql.param("id", river.database().array("bigint", batch)))) {
                  if (river.database().dialect() == Database.Dialect.POSTGRES)
                    statement.setQueryTimeout(10);
                  try (var rows = statement.executeQuery()) {
                    while (rows.next()) result.add(rows.getLong(1));
                  }
                }
                return result;
              });
      for (long id : cancelled) {
        var context = polled.get(id);
        var current = latest.get(id);
        if (current == null) continue;
        if (current.identity() == context.identity())
          context.requestCancellation(WorkContext.Cancellation.REMOTE);
        // The request may be for the attempt that started meanwhile, so ask again about that one.
        else cancelPollDue.set(true);
      }
    }
  }

  private void scheduledWakeups() {
    while (running.get()) {
      long delay = 10;
      try {
        wakeDueFetches();
      } catch (Throwable error) {
        report(error);
        delay = 100;
      }
      try {
        Thread.sleep(delay);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }

  private record FetchWakeup(Instant scheduledAt, String queue, boolean notifyPeers)
      implements Comparable<FetchWakeup> {
    @Override
    public int compareTo(FetchWakeup other) {
      return scheduledAt.compareTo(other.scheduledAt);
    }
  }

  /** A time by the database's clock, and when it was read by this process's monotonic clock. */
  private record DatabaseTime(Instant time, long read) {}

  /**
   * The time by the database's clock, which decides whether a job is due. Waking a queue even
   * slightly before that would leave the job waiting for the next periodic poll. This may be behind
   * by as long as a query takes, but not ahead unless the database's clock changes.
   */
  private Instant databaseNow() {
    if (river.database().dialect() == Database.Dialect.SQLITE) return Instant.now();
    var known = databaseTime;
    if (known == null || System.nanoTime() - known.read() >= DATABASE_CLOCK_INTERVAL.toNanos()) {
      known =
          river.transaction(
              connection -> {
                try (var statement = connection.prepareStatement("SELECT now()");
                    var rows = statement.executeQuery()) {
                  rows.next();
                  return new DatabaseTime(Database.instant(rows.getString(1)), System.nanoTime());
                }
              });
      databaseTime = known;
    }
    return known.time().plusNanos(System.nanoTime() - known.read());
  }

  private void wakeDueFetches() {
    if (fetchWakeups.isEmpty()) return;
    Instant now = databaseNow();
    var ready = new ArrayList<FetchWakeup>();
    FetchWakeup due;
    while ((due = fetchWakeups.peek()) != null && !due.scheduledAt().isAfter(now))
      ready.add(fetchWakeups.poll());
    var notifyQueues = new java.util.HashSet<String>();
    for (var wakeup : ready) {
      var producer = producers.get(wakeup.queue());
      if (producer != null) producer.wake();
      if (wakeup.notifyPeers()) notifyQueues.add(wakeup.queue());
    }
    if (!notifyQueues.isEmpty()) {
      try {
        notifyDueQueues(notifyQueues);
      } catch (RuntimeException error) {
        for (var queue : notifyQueues) fetchWakeups.add(new FetchWakeup(now, queue, true));
        throw error;
      }
    }
  }

  /**
   * Jobs may belong to queues consumed only by peers. Notify them once due so a peer doesn't fetch
   * too early and then wait for its next periodic poll.
   */
  private void notifyDueQueues(java.util.Set<String> queues) {
    river.transaction(
        connection -> {
          river.notifyInsert(connection, queues);
          return null;
        });
  }

  // SQLite has one writer. Let short claims and completion batches take
  // turns locally instead of making JDBC connections sleep in busy waits.
  // This is only a scheduling hint: if a pilot stalls before writing, let
  // other queues proceed and rely on SQLite for actual mutual exclusion.
  private <T> T workerTransaction(Client.Transaction<T> operation) {
    if (river.database().dialect() != Database.Dialect.SQLITE) return river.transaction(operation);
    boolean acquired;
    try {
      acquired = sqliteWriteHint.tryLock(10, TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Interrupted waiting for SQLite writer", e);
    }
    try {
      return river.transaction(operation);
    } finally {
      if (acquired) sqliteWriteHint.unlock();
    }
  }

  private void claim(String queue, int count) {
    long started = System.nanoTime();
    var finished = new java.util.concurrent.atomic.AtomicLong();
    List<Client.Decoded> jobs =
        workerTransaction(
            c -> {
              var claimed =
                  river
                      .pilot()
                      .claim(
                          c,
                          river.driver(),
                          new Pilot.Claim(
                              id,
                              queue,
                              count,
                              Instant.now(),
                              java.util.Set.copyOf(config.handlers.keySet()),
                              config.fetchOnlyKnownKinds),
                          ignored -> {
                            var result = new ArrayList<Client.Decoded>();
                            var database = river.database();
                            try (var statement =
                                    Sql.prepareNamed(
                                        c,
                                        Sql.query(database, "JobGetAvailable"),
                                        Sql.param("attempted_by", id),
                                        Sql.param(
                                            "kind",
                                            config.fetchOnlyKnownKinds
                                                ? database.array("text", config.handlers.keySet())
                                                : null),
                                        Sql.param("kind_filter", config.fetchOnlyKnownKinds),
                                        Sql.param("max_attempted_by", MAX_ATTEMPTED_BY),
                                        Sql.param("max_to_lock", count),
                                        Sql.param("now", null),
                                        Sql.param("queue", queue));
                                var rows = statement.executeQuery()) {
                              while (rows.next()) result.add(river.readPartial(rows));
                            }
                            return result;
                          });
              finished.set(System.nanoTime());
              return claimed;
            });
    var claim = new ClaimTimes(started, finished.get());
    for (var decoded : jobs) launch(decoded, config.handlers.get(decoded.job().kind()), claim);
  }

  /**
   * When a claim began, and when it had selected its jobs but not committed. A cancellation of one
   * of those jobs that isn't part of its row can only have been sent after that.
   */
  private record ClaimTimes(long started, long finished) {}

  private <A> void launch(Client.Decoded decoded, Registration<A> registration, ClaimTimes claim) {
    var row = decoded.job();
    WorkContext<A> context;
    try {
      if (decoded.failure() != null) throw decoded.failure();
      if (registration == null)
        throw new IllegalArgumentException(
            "job kind is not registered in the client's Workers bundle: " + row.kind());
      context = new WorkContext<>(river, river.typed(row, registration.type()));
    } catch (Exception e) {
      // Invalid jobs own committed claims too: retain their slots and retry acknowledgement.
      launch(
          row,
          new WorkContext<>(river, row, false),
          claim,
          () -> {
            throw e;
          });
      return;
    }
    launch(
        row,
        context,
        claim,
        () -> {
          workMiddleware(
              context,
              0,
              () -> {
                for (var hook : river.hooks())
                  if (hook instanceof HookWorkBegin workHook) workHook.workBegin(context);
                Throwable workFailure = null;
                // As in Go, the timeout covers work-end hooks, but not what runs around them.
                context.startTimeout(timeout(registration.handler(), context.job()));
                try {
                  try {
                    registration.handler().work(context);
                  } catch (Exception | Error e) {
                    workFailure = e;
                  }
                  for (var hook : river.hooks())
                    if (hook instanceof HookWorkEnd workHook)
                      workFailure = workHook.workEnd(context, workFailure);
                } finally {
                  context.stopTimeout();
                }
                if (workFailure instanceof Exception exception) throw exception;
                if (workFailure instanceof Error error) throw error;
                if (workFailure != null) throw new RuntimeException(workFailure);
              });
        });
  }

  /** Applies a cancellation requested before a claimed job was registered. */
  private void cancelIfRequested(Job<JsonNode> row, WorkContext<?> context, ClaimTimes claim) {
    if (row.metadata().has("cancel_attempted_at"))
      context.requestCancellation(WorkContext.Cancellation.REMOTE);
    Long received = pendingCancellation.remove(row.id());
    if (received != null) context.requestRemoteCancellation(received);
    // The poll that follows a new connection may have run before this job was registered. If
    // decoding took very long, a notification received since may have expired.
    if (claim.started() - listeningSince < 0
        || System.nanoTime() - claim.finished() > PENDING_CANCELLATION_RETENTION.toNanos())
      cancelPollDue.set(true);
  }

  private void launch(
      Job<JsonNode> row, WorkContext<?> context, ClaimTimes claim, WorkContext.Step work) {
    context.attach(this, null);
    context.claimed(claim.finished());
    register(context);
    cancelIfRequested(row, context, claim);
    if (cancelOnStop) context.requestCancellation(WorkContext.Cancellation.SHUTDOWN);
    executor.submit(
        () -> {
          context.workedBy(Thread.currentThread());
          Exception failure = null;
          try {
            observe("work_begin");
            work.run();
          } catch (Exception e) {
            failure = e;
          } catch (Throwable e) {
            failure = new RuntimeException("Worker threw " + e, e);
          } finally {
            observe("work_end");
          }
          // Interruption belongs to the handler, not to the durable acknowledgement that follows.
          // Stop supervising its thread while retaining the slot until completion is committed.
          failure = context.finish(failure);
          finishPeers(context, failure);
          Thread.interrupted();
          // A claimed job keeps its slot until its outcome is stored, or dropped after a rejection.
          Outcome outcome = null;
          boolean stored = false;
          while (true) {
            try {
              for (var peer : List.copyOf(context.peers.values()))
                try {
                  completePeer(context, peer.context(), peerFailure(failure));
                } catch (Exception e) {
                  // A peer that can't be stored must not hold up the rest of the batch.
                  report(e);
                }
              // Decide it once. Storing it again must not change the outcome or its times.
              if (outcome == null) outcome = outcome(row, context, failure);
              if (!stored) {
                storeOrDrop(outcome);
                stored = true;
                unregister(context);
              }
              if (context.peers.isEmpty()) break;
            } catch (Exception e) {
              report(e);
            }
            try {
              TimeUnit.MILLISECONDS.sleep(100);
            } catch (InterruptedException interrupted) {
              // A cancellation already in flight must not abandon this claimed job.
            }
          }
        });
  }

  private void workMiddleware(WorkContext<?> context, int index, WorkContext.Step next)
      throws Exception {
    if (index == river.workerMiddleware().size()) next.run();
    else
      river
          .workerMiddleware()
          .get(index)
          .work(context, () -> workMiddleware(context, index + 1, next));
  }

  <A> WorkContext.PeerClaims<A> claimPeers(
      WorkContext<?> parent, JobType<A> type, Client.Transaction<List<Client.Decoded>> operation) {
    parent.checkRuntimeCancellation();
    long started = System.nanoTime();
    var finished = new java.util.concurrent.atomic.AtomicLong();
    var rows =
        river.transaction(
            connection -> {
              var claimed = operation.run(connection);
              finished.set(System.nanoTime());
              river.pilot().afterPeerClaim(connection, river.driver(), claimed);
              return claimed;
            });
    var claim = new ClaimTimes(started, finished.get());
    // Register every committed claim before decoding so failures cannot orphan running peers.
    var registered = new ArrayList<WorkContext<?>>();
    for (var decoded : rows) {
      var context = new WorkContext<>(river, decoded.job(), false);
      context.setTimeout(config.jobTimeout);
      context.claimed(claim.finished());
      parent.peers.put(
          context.identity(), new WorkContext.Peer(decoded.job(), context, null, null));
      registered.add(context);
      context.workedBy(Thread.currentThread());
      register(context);
      // Publish before checking the parent so a concurrent cancellation cannot miss both.
      context.attach(this, parent);
      cancelIfRequested(decoded.job(), context, claim);
    }
    var contexts = new ArrayList<WorkContext<A>>();
    for (int i = 0; i < rows.size(); i++) {
      var decoded = rows.get(i);
      var provisional = registered.get(i);
      try {
        if (decoded.failure() != null) throw decoded.failure();
        // Decode the pilot's wire representation once, including when evaluating the timeout.
        var job = decoded.job().mapArgs(ignored -> river.pilot().decode(decoded.job()));
        var context =
            provisional.withDecodedJob(job.mapArgs(args -> Json.decode(args, type.argsType())));
        var registration = config.handlers.get(job.kind());
        context.setTimeout(registration == null ? config.jobTimeout : timeout(registration, job));
        parent.peers.put(
            context.identity(), new WorkContext.Peer(decoded.job(), context, null, null));
        // Replace the provisional context, unless a later attempt has taken its place meanwhile.
        attempts.put(context.identity(), context);
        latest.replace(context.job().id(), provisional, context);
        contexts.add(context);
      } catch (Exception failure) {
        // Interrupting the shared thread, for any of its peers, affects the whole batch rather than
        // becoming a decode error. A cancellation of this peer alone doesn't.
        if (parent.isCancelled()
            || parent.peers.values().stream().anyMatch(peer -> peer.context().isForced())
            || Thread.currentThread().isInterrupted()) throw failure;
        parent.peers.put(
            provisional.identity(),
            new WorkContext.Peer(decoded.job(), provisional, provisional.finish(failure), null));
      }
    }
    return new WorkContext.PeerClaims<>(rows.size(), contexts);
  }

  /** Why a peer failed that its batch's handler didn't complete. */
  private static Exception peerFailure(Exception failure) {
    return failure == null
        ? new IllegalStateException("Batch worker did not provide a peer outcome")
        : failure;
  }

  /**
   * Stops supervising the peers that the handler left. Storing their outcomes can take a while, in
   * which those still waiting would otherwise seem to be ignoring their cancellation.
   */
  private void finishPeers(WorkContext<?> parent, Exception failure) {
    for (var peer : List.copyOf(parent.peers.values()))
      if (peer.outcome() == null) finishPeer(parent, peer, peerFailure(failure));
  }

  private WorkContext.Peer finishPeer(
      WorkContext<?> parent, WorkContext.Peer peer, Exception failure) {
    var context = peer.context();
    if (parent.cancellation() != null) context.requestCancellation(parent.cancellation());
    // Preserve decode errors across handler failures.
    failure = parent.finishPeer(context, peer.failure() == null ? failure : peer.failure());
    var finished = new WorkContext.Peer(peer.row(), context, failure, null);
    parent.peers.put(context.identity(), finished);
    return finished;
  }

  void completePeer(WorkContext<?> parent, WorkContext<?> context, Exception failure) {
    var peer = parent.peers.get(context.identity());
    if (peer == null || peer.context() != context)
      throw new IllegalArgumentException("Peer is not owned by this batch attempt");
    if (peer.outcome() == null) {
      peer = finishPeer(parent, peer, failure);
      // Keep the outcome in case it can't be stored and the parent has to try again.
      peer =
          new WorkContext.Peer(
              peer.row(), context, peer.failure(), outcome(peer.row(), context, peer.failure()));
      parent.peers.put(context.identity(), peer);
    }
    storeOrDrop(peer.outcome());
    parent.peers.remove(context.identity(), peer);
    unregister(context);
  }

  private void register(WorkContext<?> context) {
    attempts.put(context.identity(), context);
    // An earlier attempt may only be registered after a later one.
    latest.merge(
        context.job().id(),
        context,
        (current, added) -> added.claimedAt() - current.claimedAt() >= 0 ? added : current);
  }

  private void unregister(WorkContext<?> context) {
    latest.remove(context.job().id(), context);
    attempts.remove(context.identity());
    // Refill the freed slot immediately, without waiting for the next tick.
    wakeQueue(context.job().queue());
    if (producers.size() > 1) pendingCompletionWake.set(true);
  }

  /**
   * What to store for a finished attempt.
   *
   * @param claimed when the attempt was claimed, by this process's monotonic clock
   * @param event the event to publish if the outcome is stored as is
   * @param superseded whether a later attempt of the job has an outcome, so that this one must not
   *     be stored, even if it's tried again
   */
  record Outcome(
      Job<JsonNode> original,
      long claimed,
      JobSetState state,
      EventKind event,
      AtomicBoolean superseded) {}

  private Outcome outcome(Job<JsonNode> original, WorkContext<?> context, Exception failure) {
    Instant now = Instant.now();
    var updates = context == null ? Json.object() : context.metadataUpdates();
    Job.State state = Job.State.COMPLETED;
    Instant scheduled = null;
    Integer attempt = null;
    EventKind event = EventKind.JOB_COMPLETED;
    String error = null;
    if (failure != null
        && context != null
        && context.cancellation() == WorkContext.Cancellation.REMOTE) {
      state = Job.State.CANCELLED;
      error = "JobCancelError: job cancelled remotely";
      event = EventKind.JOB_CANCELLED;
    } else if (failure instanceof WorkContext.Control control) {
      if (control.delay != null) {
        scheduled = now.plus(control.delay);
        state = bypassScheduler(control.delay) ? Job.State.AVAILABLE : Job.State.SCHEDULED;
        attempt = original.attempt() - 1;
        updates.put("snoozes", nextSnoozeCount(original.metadata()));
        event = EventKind.JOB_SNOOZED;
      } else {
        state = control.state;
        error = control.getMessage();
        event = state == Job.State.CANCELLED ? EventKind.JOB_CANCELLED : EventKind.JOB_FAILED;
      }
    } else if (failure instanceof InterruptedException
        && context != null
        && context.cancellation() == WorkContext.Cancellation.SHUTDOWN) {
      state = Job.State.AVAILABLE;
      scheduled = now;
      attempt = original.attempt() - 1;
      event = EventKind.JOB_INTERRUPTED;
    } else if (failure != null) {
      error = failure.getMessage() == null ? failure.toString() : failure.getMessage();
      boolean cancelled = config.cancelOnError;
      state =
          cancelled
              ? Job.State.CANCELLED
              : original.attempt() >= original.maxAttempts()
                  ? Job.State.DISCARDED
                  : Job.State.RETRYABLE;
      if (state == Job.State.RETRYABLE) {
        Duration delay = retryDelay(original, now);
        scheduled = now.plus(delay);
        if (bypassScheduler(delay)) state = Job.State.AVAILABLE;
      }
      event = cancelled ? EventKind.JOB_CANCELLED : EventKind.JOB_FAILED;
    }
    String trace = "";
    if (failure != null && failure.getCause() instanceof Error) {
      var text = new java.io.StringWriter();
      failure.printStackTrace(new java.io.PrintWriter(text));
      trace = text.toString();
    }
    String errors =
        error == null
            ? null
            : Json.encode(
                new Job.AttemptError(
                    context == null ? now : context.attemptStarted(),
                    original.attempt(),
                    error,
                    trace));
    return new Outcome(
        original,
        context == null ? System.nanoTime() : context.claimedAt(),
        new JobSetState(
            original, attempt, errors, state.isFinalized() ? now : null, updates, scheduled, state),
        event,
        new AtomicBoolean());
  }

  /**
   * Stores an outcome, or drops it if the database keeps rejecting it. Trying that forever would
   * occupy the worker's slot, so the job is left to the rescuer, like in Go. An outcome that keeps
   * timing out, such as because its row is locked, is dropped only while the client stops.
   */
  private void storeOrDrop(Outcome outcome) {
    for (int tries = 1; ; tries++)
      try {
        store(outcome);
        return;
      } catch (RuntimeException error) {
        boolean rejected = outcomeRejected(error);
        if (!rejected && (running.get() || !outcomeTimedOut(error))) throw error;
        if (tries < COMPLETE_TRIES) continue;
        report(
            new IllegalStateException(
                (rejected ? "The database rejected" : "Timed out storing")
                    + " the outcome of job "
                    + outcome.original().id()
                    + ", which stays running until it's rescued",
                error));
        return;
      }
  }

  private void store(Outcome outcome) {
    var done = new java.util.concurrent.CompletableFuture<Job<JsonNode>>();
    // Encoding can fail, which must not affect the workers that share a batch with this one.
    long length;
    try {
      length = outcome.state().encodedLength();
    } catch (RuntimeException e) {
      throw new UnencodableException(e);
    }
    completions.add(new Completion(outcome, length, done));
    var updated = done.join();
    // An ephemeral job may already have been completed and deleted in the application's
    // transaction, or a later attempt reports the job.
    if (updated == null) return;
    // Short retries and snoozes bypass the scheduler. The immediate completion wake-up may
    // precede scheduled_at, so also wake fetching when the persisted timestamp becomes due.
    if (updated.state() == Job.State.AVAILABLE)
      fetchWakeups.add(new FetchWakeup(updated.scheduledAt(), updated.queue(), false));
    // Another process may have changed the attempt. Match Go's events to the persisted state.
    var event =
        switch (updated.state()) {
          case AVAILABLE ->
              switch (outcome.event()) {
                case JOB_INTERRUPTED, JOB_SNOOZED -> outcome.event();
                default -> EventKind.JOB_FAILED;
              };
          case CANCELLED -> EventKind.JOB_CANCELLED;
          case COMPLETED -> EventKind.JOB_COMPLETED;
          case DISCARDED, RETRYABLE -> EventKind.JOB_FAILED;
          case SCHEDULED -> EventKind.JOB_SNOOZED;
          case PENDING, RUNNING -> null;
        };
    if (event != null) publish(new Event(event, updated));
  }

  private boolean bypassScheduler(Duration delay) {
    // Maintenance runs from election ticks. Longer service intervals must not strand short
    // delays in states that only the scheduler can make available.
    return delay.compareTo(config.maintenanceInterval) <= 0
        || delay.compareTo(config.serviceInterval) <= 0;
  }

  private void completeBatches() {
    while (running.get()
        || !producerExecutor.isTerminated()
        || !attempts.isEmpty()
        || !completions.isEmpty()) {
      try {
        var first = completions.poll(20, TimeUnit.MILLISECONDS);
        if (first == null) continue;
        var batch = new ArrayList<Completion>();
        batch.add(first);
        completions.drainTo(batch, COMPLETE_BATCH_SIZE - 1);
        markSuperseded(batch);
        for (var part : partition(batch, COMPLETE_BATCH_LENGTH)) completeBatch(part);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }

  /**
   * Leaves only one outcome to store for each job. Another client may have rescued a job that then
   * started again here, so that several attempts finish in one batch. Only the one claimed last is
   * stored and reported. The others can't apply to the job anymore, except by mistake: a snooze
   * lowers the attempt, so an earlier one claimed at the same time would match afterwards. For the
   * same reason, attempt numbers don't tell which one is the last.
   */
  static void markSuperseded(List<Completion> batch) {
    var last = new HashMap<Long, Outcome>();
    for (var completion : batch)
      last.merge(
          completion.outcome().original().id(),
          completion.outcome(),
          (one, other) -> {
            boolean later = other.claimed() - one.claimed() >= 0;
            (later ? one : other).superseded().set(true);
            return later ? other : one;
          });
  }

  /**
   * Splits a batch whose metadata and errors are too long for one statement. Workers can record
   * outputs of many megabytes, and Postgres limits the size of a message.
   */
  static List<List<Completion>> partition(List<Completion> batch, long maxLength) {
    var parts = new ArrayList<List<Completion>>();
    int start = 0;
    long length = 0;
    for (int i = 0; i < batch.size(); i++) {
      long next = batch.get(i).length();
      if (i > start && length + next > maxLength) {
        parts.add(batch.subList(start, i));
        start = i;
        length = 0;
      }
      length += next;
    }
    parts.add(batch.subList(start, batch.size()));
    return parts;
  }

  private void completeBatch(List<Completion> batch) {
    Map<Long, Client.Decoded> rows;
    var outcomes =
        batch.stream()
            .map(Completion::outcome)
            .filter(outcome -> !outcome.superseded().get())
            .map(Outcome::state)
            .toList();
    var connected = new AtomicBoolean();
    try {
      rows =
          workerTransaction(
              c -> {
                connected.set(true);
                var updated =
                    outcomes.isEmpty()
                        ? Map.<Long, Client.Decoded>of()
                        : new HashMap<>(
                            JobSetState.applyMany(river, c, outcomes, null, COMPLETE_TIMEOUT));
                // The job is on another attempt, which reports it.
                for (var outcome : outcomes)
                  updated.computeIfPresent(
                      outcome.job().id(),
                      (id, row) -> outcome.isSuperseded(row.job()) ? null : row);
                for (var row : updated.values())
                  river.pilot().afterStateChange(c, river.driver(), row.job());
                for (var completion : batch)
                  river.pilot().afterAttempt(c, river.driver(), completion.outcome().original());
                return updated;
              });
    } catch (Throwable error) {
      // Workers wait for their outcomes, so not even an error may end this task.
      if (batch.size() > 1
          && connected.get()
          && (outcomeRejected(error) || outcomeTimedOut(error))) {
        // One outcome that the database rejects would otherwise fail every batch that it's in, and
        // the other jobs could never finish. Halving finds it without a transaction for each job.
        int middle = batch.size() / 2;
        completeBatch(batch.subList(0, middle));
        completeBatch(batch.subList(middle, batch.size()));
      } else {
        var failure = connected.get() ? error : new NoConnectionException(error);
        for (var completion : batch) completion.done().completeExceptionally(failure);
      }
      return;
    }
    // As in Go, a row that can't be fully decoded still counts as stored.
    for (var completion : batch) {
      var outcome = completion.outcome();
      var row = outcome.superseded().get() ? null : rows.get(outcome.original().id());
      completion.done().complete(row == null ? null : row.job());
    }
  }

  /** An outcome couldn't be stored because there was no connection to store it with. */
  private static final class NoConnectionException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    NoConnectionException(Throwable cause) {
      super(cause);
    }
  }

  /** An outcome has a value that can't be encoded. */
  private static final class UnencodableException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    UnencodableException(Throwable cause) {
      super(cause);
    }
  }

  /**
   * Whether the database rejected a job's outcome, such as for a null character in its output. Only
   * errors that one outcome can cause count. Any other, including one without a code from the
   * database, would affect other jobs too, such as a lost connection.
   */
  static boolean outcomeRejected(Throwable error) {
    for (; error != null; error = error.getCause())
      if (error instanceof UnencodableException) return true;
      else if (error instanceof NoConnectionException) return false;
      else if (error instanceof SQLException sql) {
        String state = sql.getSQLState();
        if (state != null)
          // Classes for data, constraints, check options, program limits such as the depth of JSON,
          // and errors that a trigger or function raised.
          return Stream.of("22", "23", "44", "54", "P0").anyMatch(state::startsWith);
        // SQLite has no states.
        return switch (sql.getErrorCode() & 0xff) {
          // ERROR is also the code for a missing table or column.
          case 1 -> sql.getMessage() == null || !sql.getMessage().contains("no such ");
          case 18, 19, 20 -> true; // TOOBIG, CONSTRAINT, and MISMATCH.
          default -> false;
        };
      }
    return false;
  }

  /**
   * Whether a statement or lock timeout failed a job's outcome. It can be the fault of one job
   * whose row is locked, so a batch is split, but it's temporary, so an outcome isn't dropped for
   * it.
   */
  static boolean outcomeTimedOut(Throwable error) {
    for (; error != null; error = error.getCause())
      if (error instanceof NoConnectionException) return false;
      else if (error instanceof SQLException sql)
        return "57014".equals(sql.getSQLState()) || "55P03".equals(sql.getSQLState());
    return false;
  }

  /** Keeps the queue's row and producer current, and returns whether the queue is paused. */
  private boolean heartbeat(String queue, int maxWorkers, boolean removed) {
    return river.transaction(
        c -> {
          boolean paused;
          try (var statement =
                  Sql.prepareNamed(
                      c,
                      Sql.query(river.database(), "QueueCreateOrSetUpdatedAt"),
                      Sql.param("metadata", "{}"),
                      Sql.param("name", queue),
                      Sql.param("now", null),
                      Sql.param("paused_at", null),
                      Sql.param("updated_at", null));
              var rows = statement.executeQuery()) {
            rows.next();
            paused = rows.getObject("paused_at") != null;
          }
          river
              .pilot()
              .producer(
                  c,
                  river.driver(),
                  new Pilot.Producer(
                      id,
                      queue,
                      maxWorkers,
                      latest.values().stream().<Job<?>>map(WorkContext::job).toList(),
                      !running.get() || removed,
                      Instant.now()));
          return paused;
        });
  }

  private boolean readPaused(String queue) {
    return river.transaction(
        c -> {
          try (var statement = Sql.prepare(c, Sql.query(river.database(), "queue_get"), queue)) {
            if (river.database().dialect() == Database.Dialect.POSTGRES)
              statement.setQueryTimeout(10);
            try (var rows = statement.executeQuery()) {
              if (!rows.next())
                throw new RiverException(
                    RiverException.Code.NOT_FOUND, "Queue not found: " + queue);
              return rows.getObject("paused_at") != null;
            }
          }
        });
  }

  private void listen() {
    if (river.database().dialect() == Database.Dialect.SQLITE) {
      listenSqlite();
      return;
    }
    while (running.get()) {
      try (var connection = river.database().connection()) {
        if (!river.database().supportsNotifications(connection)) return;
        // LISTEN takes effect on commit, and an application's data source can disable auto-commit.
        connection.setAutoCommit(true);
        String schema = river.database().schema();
        if (schema.isEmpty())
          try (var statement = connection.createStatement();
              var rows = statement.executeQuery("SELECT current_schema()")) {
            rows.next();
            schema = rows.getString(1);
          }
        var postgres = connection.unwrap(PGConnection.class);
        try {
          for (String topic :
              List.of(Protocol.TOPIC_INSERT, Protocol.TOPIC_CONTROL, Protocol.TOPIC_LEADERSHIP))
            try (var statement = connection.createStatement()) {
              statement.execute("LISTEN \"" + schema.replace("\"", "\"\"") + "." + topic + "\"");
            }
          listeningStarted();
          long lastHeard = System.nanoTime();
          while (running.get()) {
            var notifications = postgres.getNotifications(25);
            long now = System.nanoTime();
            listenedAt = now;
            if (notifications != null && notifications.length > 0) lastHeard = now;
            else if (now - lastHeard >= LISTENER_CHECK_INTERVAL.toNanos()) {
              // Waiting for notifications doesn't reveal a connection that was lost silently.
              if (!connection.isValid((int) LISTENER_CHECK_TIMEOUT.toSeconds()))
                throw new SQLException("The notification listener lost its connection", "08006");
              lastHeard = now;
            }
            if (notifications != null)
              for (var notification : notifications)
                if (notification.getName().startsWith(schema + "."))
                  deliver(
                      notification.getName().substring(schema.length() + 1),
                      notification.getParameter());
          }
        } finally {
          try (var statement = connection.createStatement()) {
            statement.execute("UNLISTEN *");
          }
        }
      } catch (Exception e) {
        if (running.get()) {
          report(e);
          try {
            TimeUnit.MILLISECONDS.sleep(100);
          } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return;
          }
        }
      }
    }
  }

  private void listeningStarted() {
    listeningSince = System.nanoTime();
    listenedAt = listeningSince;
    // Notifications sent before listening started, or while reconnecting, are lost.
    pollControls();
    wakeAll();
    observe("listen_ready");
  }

  private void deliver(String topic, String payload) {
    // An unrelated publisher must not discard the remaining notifications in this batch.
    try {
      notifications.dispatch(topic, payload);
    } catch (RuntimeException error) {
      report(error);
    }
  }

  private void listenSqlite() {
    long after = 0;
    boolean initialized = false;
    boolean failed = false;
    while (running.get()) {
      try {
        if (!initialized) {
          after =
              river.transaction(
                  c -> {
                    try (var statement =
                            Sql.prepare(c, Sql.query(river.database(), "notification_cursor"));
                        var rows = statement.executeQuery()) {
                      rows.next();
                      return rows.getLong(1);
                    }
                  });
          initialized = true;
          // The initial cursor skips earlier notifications, including inserts since the first
          // fetch. Poll again once listening starts, as the Postgres listener does.
          listeningStarted();
        }
        final long cursor = after;
        var messages =
            river.transaction(
                c -> {
                  var result = new ArrayList<Notification>();
                  try (var statement =
                          Sql.prepare(c, Sql.query(river.database(), "notifications"), cursor);
                      var rows = statement.executeQuery()) {
                    while (rows.next())
                      result.add(
                          new Notification(
                              rows.getLong("id"),
                              rows.getString("topic"),
                              rows.getString("payload")));
                  }
                  return result;
                });
        listenedAt = System.nanoTime();
        // Notifications may have expired while they couldn't be read.
        if (failed) {
          pollControls();
          wakeAll();
        }
        failed = false;
        // Release the read snapshot before a control message starts a write transaction.
        for (var message : messages) {
          after = message.id();
          deliver(message.topic(), message.payload());
        }
      } catch (Exception e) {
        failed = true;
        report(e);
      }
      try {
        TimeUnit.MILLISECONDS.sleep(25);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }

  private record Notification(long id, String topic, String payload) {}

  private void leadershipNotification(Protocol.LeadershipNotice notice) {
    if (notice == Protocol.LeadershipNotice.REQUEST_RESIGN) {
      // Resigning can wait for a lock, which must not hold up other notifications.
      if (isLeader()) resignRequested.set(true);
    }
    leadershipWake.release();
  }

  // Asks again for what notifications may have reported while they couldn't be received.
  private void pollControls() {
    cancelPollDue.set(true);
    producers.values().forEach(producer -> producer.controlPollDue = true);
  }

  private void queueNotification(Protocol.QueueNotice notice) {
    String action = notice.action();
    if (!action.equals("pause") && !action.equals("resume")) {
      wakeQueue(notice.queue());
      return;
    }
    producers.forEach(
        (name, producer) -> {
          if (notice.queue().equals("*") || notice.queue().equals(name))
            producer.setPaused(action.equals("pause"));
        });
  }

  /** Publishes the listener's queue events in order, and the remaining ones once it has ended. */
  private void publishQueueEvents() {
    while (true) {
      try {
        // A subscriber may leave its interruption behind.
        Thread.interrupted();
        // Check for the last event only after everything that can add one ended.
        boolean ended = listenerEnded && producerExecutor.isTerminated();
        var notice = queueEvents.poll(ended ? 0 : 50, TimeUnit.MILLISECONDS);
        if (notice == null) {
          if (ended) return;
          continue;
        }
        publish(
            new Event(
                notice.action().equals("pause") ? EventKind.QUEUE_PAUSED : EventKind.QUEUE_RESUMED,
                null,
                river.queues().get(notice.queue())));
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        return;
      } catch (RuntimeException error) {
        report(error);
      }
    }
  }

  private void elect() {
    while (running.get()) {
      leadershipWake.drainPermits();
      long delay = config.serviceInterval.toNanos();
      try {
        maintain();
        observe("leadership_check");
      } catch (Exception error) {
        report(error);
        delay = Math.min(delay, TimeUnit.SECONDS.toNanos(1));
      }
      if (!running.get()) return;
      try {
        leadershipWake.tryAcquire(delay, TimeUnit.NANOSECONDS);
      } catch (InterruptedException error) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }

  private void maintain() throws Exception {
    leadershipLock.lock();
    try {
      if (resigningTerm != null || resignRequested.getAndSet(false) && isLeader()) resign();
      if (System.nanoTime() - leaderEligibleAt < 0) return;
      long attemptStarted = System.nanoTime();
      Instant now = Instant.now();
      Object ttl = river.database().interval(config.serviceInterval.plusSeconds(10));
      var previousTerm = leaderTerm;
      if (previousTerm != null && !previousTerm.active(attemptStarted)) {
        resign();
        return;
      }
      Instant elected =
          river.transaction(
              c -> {
                // Leases are only compared with the database's clock. A client whose own clock runs
                // fast would otherwise see a peer's current lease as expired and delete it.
                if (previousTerm != null)
                  try (var statement =
                          Sql.prepareNamed(
                              c,
                              Sql.query(river.database(), "LeaderAttemptReelect"),
                              Sql.param(
                                  "elected_at",
                                  river.database().timestamp(previousTerm.electedAt())),
                              Sql.param("leader_id", id),
                              Sql.param("now", null),
                              Sql.param("ttl", ttl));
                      var rows = statement.executeQuery()) {
                    if (rows.next()) return Database.instant(rows.getString("elected_at"));
                    // The term is over even if the statements below fail.
                    leaderTerm = null;
                  }
                try (var statement =
                    Sql.prepareNamed(
                        c,
                        Sql.query(river.database(), "LeaderDeleteExpired"),
                        Sql.param("now", null))) {
                  statement.executeUpdate();
                }
                try (var statement =
                        Sql.prepareNamed(
                            c,
                            Sql.query(river.database(), "LeaderAttemptElect"),
                            Sql.param("leader_id", id),
                            Sql.param("now", null),
                            Sql.param("ttl", ttl));
                    var rows = statement.executeQuery()) {
                  return rows.next() ? Database.instant(rows.getString("elected_at")) : null;
                }
              });
      // A lease is ours only after commit, including when regaining an expired term.
      // Like Go, stop trusting it one second before its database expiry, measuring elapsed
      // time from before the transaction so pool waits and slow commits consume the lease.
      leaderTerm =
          elected == null
              ? null
              : new LeadershipTerm(
                  elected, attemptStarted + config.serviceInterval.plusSeconds(9).toNanos());
      if (elected == null) return;
      long committedAt = System.nanoTime();
      if (!leaderTerm.active(committedAt)
          || (previousTerm != null && !previousTerm.active(committedAt))) {
        resign();
        return;
      }
      if (!running.get()) return;
      if (!elected.equals(initializedTerm)) {
        river.pilot().leadershipStarted();
        for (var hook : river.hooks())
          if (hook instanceof HookPeriodicJobsStart periodicHook) periodicHook.start();
        // A previous leader may have just reindexed, so wait for the next time, as in Go.
        nextReindex = nextReindex(Instant.now());
        initializedTerm = elected;
      }
      Instant term = elected;
      background(maintenanceBusy, () -> services(now, term));
    } finally {
      leadershipLock.unlock();
    }
  }

  private interface Service {
    void run() throws Exception;
  }

  /** Runs a maintenance service unless its previous run is still in progress. */
  private void background(AtomicBoolean busy, Service service) {
    background(busy, service, () -> {});
  }

  private void background(AtomicBoolean busy, Service service, Runnable afterwards) {
    if (!running.get() || !busy.compareAndSet(false, true)) return;
    try {
      executor.submit(
          () -> {
            try {
              service.run();
            } catch (Throwable error) {
              report(error);
            } finally {
              busy.set(false);
              // The periodic jobs may have changed after this run read them.
              if (periodicChanged.get()) leadershipWake.release();
              afterwards.run();
            }
          });
    } catch (java.util.concurrent.RejectedExecutionException error) {
      busy.set(false);
      // Stop can close the executor after the running check while election is finishing.
      if (running.get()) throw error;
    }
  }

  /**
   * Schedules jobs for the last request. One that arrives during a run starts another, because that
   * run may have missed a job that was just inserted, and the next service interval can be far
   * away.
   */
  private void startScheduling() {
    background(
        scheduleBusy,
        () -> {
          var term = scheduleRequest.getAndSet(null);
          if (term == null) return;
          schedule(term);
          observe("schedule_check");
        },
        () -> {
          if (scheduleRequest.get() != null) startScheduling();
        });
  }

  private void services(Instant now, Instant term) {
    periodicChanged.set(false);
    for (var state : periodic.snapshot()) {
      var job = state.job;
      if (!ownsTerm(term)) return;
      if (!periodic.contains(state)) continue;
      try {
        Instant next = term.equals(state.term) ? state.next : null;
        if (next == null)
          next =
              job.runOnStart()
                  ? now
                  : job.schedule()
                      .next(now.atZone(java.time.ZoneId.systemDefault()))
                      .map(java.time.ZonedDateTime::toInstant)
                      .orElse(Instant.MAX);
        if (!next.isAfter(now)) {
          Instant following =
              job.schedule()
                  .next(next.atZone(java.time.ZoneId.systemDefault()))
                  .map(java.time.ZonedDateTime::toInstant)
                  .orElse(Instant.MAX);
          if (!ownsTerm(term)) return;
          if (!periodic.contains(state)) continue;
          job.insert(river, next);
          next = following;
        }
        if (!ownsTerm(term)) return;
        state.next = next;
        state.term = term;
      } catch (Exception error) {
        // One failing schedule or insertion must not block other jobs or leader maintenance.
        report(error);
      }
    }
    if (!ownsTerm(term)) return;
    scheduleRequest.set(term);
    startScheduling();
    // These can take minutes or fail. Keep them from delaying the services above and each other.
    background(extensionBusy, () -> river.pilot().maintain(river, now));
    background(
        rescueBusy,
        () -> {
          rescue(term);
          observe("rescue_check");
        });
    background(
        cleanupBusy,
        () -> {
          cleanNotifications(term);
          clean(term);
        });
    if (!now.isBefore(nextReindex)) background(reindexBusy, () -> reindex(now, term));
  }

  private boolean ownsTerm(Instant term) {
    var current = leaderTerm;
    return running.get()
        && current != null
        && term.equals(current.electedAt())
        && current.active(System.nanoTime());
  }

  private record LeadershipTerm(Instant electedAt, long trustedUntil) {
    boolean active(long now) {
      return trustedUntil - now > 0;
    }
  }

  private void clean(Instant term) {
    if (!ownsTerm(term)) return;
    // A pilot that cleans jobs itself doesn't replace the cleaning of queues.
    boolean jobsCleaned = true;
    try {
      jobsCleaned =
          river
              .pilot()
              .clean(
                  river,
                  Instant.now(),
                  config.cancelledRetention,
                  config.completedRetention,
                  config.discardedRetention);
    } catch (RuntimeException error) {
      report(error);
    }
    if (!jobsCleaned
        && (!config.cancelledRetention.isNegative()
            || !config.completedRetention.isNegative()
            || !config.discardedRetention.isNegative())) {
      deleteBatches(
          term,
          cleanJobsBatch,
          (connection, limit) ->
              river.deleteBefore(
                  connection,
                  horizon(config.cancelledRetention),
                  horizon(config.completedRetention),
                  horizon(config.discardedRetention),
                  limit,
                  List.of(),
                  null,
                  BatchSize.QUERY_TIMEOUT));
    }
    var queueRetention = river.database().interval(QUEUE_RETENTION);
    deleteBatches(
        term,
        cleanQueuesBatch,
        (connection, limit) -> {
          try (var statement =
              Sql.prepareNamed(
                  connection,
                  Sql.query(river.database(), "QueueDeleteExpired"),
                  Sql.param("max", limit),
                  Sql.param("now", null),
                  Sql.param("retention_period", queueRetention))) {
            river.database().limit(statement, BatchSize.QUERY_TIMEOUT);
            int deleted = 0;
            try (var rows = statement.executeQuery()) {
              while (rows.next()) deleted++;
            }
            return deleted;
          }
        });
  }

  private void cleanNotifications(Instant term) {
    if (river.database().dialect() != Database.Dialect.SQLITE) return;
    deleteBatches(
        term,
        cleanNotificationsBatch,
        (connection, limit) -> {
          try (var statement =
              Sql.prepareNamed(
                  connection,
                  Sql.query(river.database(), "NotificationDeleteBefore"),
                  Sql.param(
                      "created_at_horizon",
                      river.database().timestamp(horizon(Duration.ofMinutes(5)))),
                  Sql.param("max", limit))) {
            return statement.executeUpdate();
          }
        });
  }

  private static Instant horizon(Duration retention) {
    return retention.isNegative() ? null : Instant.now().minus(retention);
  }

  private interface BatchDelete {
    int run(Connection connection, int limit) throws SQLException;
  }

  /**
   * Repeats a delete until a batch comes back short, which means that nothing is left but rows in
   * use. Reports a failure instead of throwing it, so that the cleaning of other tables still runs.
   */
  private void deleteBatches(Instant term, BatchSize batch, BatchDelete operation) {
    while (ownsTerm(term)) {
      int limit = batch.size();
      int deleted;
      try {
        deleted = river.transaction(connection -> operation.run(connection, limit));
        batch.succeeded();
      } catch (RuntimeException error) {
        batch.failed(error, System.nanoTime());
        report(error);
        return;
      }
      if (deleted < limit) return;
      pauseBetweenBatches(term);
    }
  }

  // Give other queries room between batches, but let a stop or lost term end the wait.
  private void pauseBetweenBatches(Instant term) {
    long until =
        System.nanoTime()
            + TimeUnit.MILLISECONDS.toNanos(
                java.util.concurrent.ThreadLocalRandom.current().nextLong(50, 1000));
    while (ownsTerm(term) && System.nanoTime() - until < 0)
      java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
  }

  /** Returns when to reindex next, which is at midnight UTC unless an interval is configured. */
  private Instant nextReindex(Instant now) {
    if (config.reindexInterval != null) return now.plus(config.reindexInterval);
    return now.atOffset(java.time.ZoneOffset.UTC)
        .toLocalDate()
        .plusDays(1)
        .atStartOfDay()
        .toInstant(java.time.ZoneOffset.UTC);
  }

  private void reindex(Instant now, Instant term) throws SQLException {
    nextReindex = nextReindex(now);
    if (config.reindexNames.isEmpty()) return;
    // An error handler may need a connection, so report failures after closing this one.
    var failures = new java.util.concurrent.ConcurrentLinkedQueue<Exception>();
    try {
      reindex(term, failures);
    } finally {
      failures.forEach(this::report);
    }
  }

  private void reindex(Instant term, java.util.Queue<Exception> failures) throws SQLException {
    var logger = System.getLogger("com.riverqueue");
    boolean postgres = river.database().dialect() == Database.Dialect.POSTGRES;
    try (var c = river.database().connection()) {
      // Postgres can't build an index concurrently within a transaction.
      c.setAutoCommit(true);
      var existing = new java.util.HashSet<String>();
      try (var statement =
          Sql.prepareNamed(
              c,
              Sql.query(river.database(), "IndexesExist"),
              Sql.param("index_names", river.database().array("text", config.reindexNames)),
              Sql.param("schema", river.database().schemaParam()))) {
        if (postgres) statement.setQueryTimeout(15);
        try (var rows = statement.executeQuery()) {
          while (rows.next()) if (rows.getBoolean("exists")) existing.add(rows.getString(1));
        }
      }
      var missing = config.reindexNames.stream().filter(name -> !existing.contains(name)).toList();
      if (!missing.isEmpty())
        logger.log(
            System.Logger.Level.WARNING,
            "Configured reindex indexes do not exist; run migrations or update the configured"
                + " names: "
                + missing);
      for (String index : config.reindexNames) {
        if (!existing.contains(index)) continue;
        if (!ownsTerm(term)) return;
        try {
          // Leftovers mean that an earlier build failed, most likely by timing out. Another one
          // would probably fail too and leave more of them, so wait for an operator like Go does.
          // SQLite rebuilds an index in place, and leaves nothing behind.
          var artifacts = postgres ? reindexArtifacts(c, index) : List.<String>of();
          if (!ownsTerm(term)) return;
          if (artifacts.isEmpty()) reindexOne(c, index, term, failures);
          else
            logger.log(
                System.Logger.Level.WARNING,
                "Skipping reindex of "
                    + index
                    + " because an earlier attempt left indexes behind: "
                    + artifacts);
        } catch (SQLException error) {
          if (!ownsTerm(term)) return;
          failures.add(new IllegalStateException("Reindexing " + index + " failed", error));
        }
      }
    }
  }

  private List<String> reindexArtifacts(Connection connection, String index) throws SQLException {
    try (var statement =
        Sql.prepareNamed(
            connection,
            Sql.query(river.database(), "IndexReindexArtifacts"),
            Sql.param("index", index),
            Sql.param("schema", river.database().schemaParam()))) {
      statement.setQueryTimeout(15);
      var result = new ArrayList<String>();
      try (var rows = statement.executeQuery()) {
        while (rows.next()) result.add(rows.getString(1));
      }
      return result;
    }
  }

  private void reindexOne(
      Connection connection, String index, Instant term, java.util.Queue<Exception> failures)
      throws SQLException {
    var finished = new AtomicBoolean();
    boolean postgres = river.database().dialect() == Database.Dialect.POSTGRES;
    long started = System.nanoTime();
    try (var statement =
        connection.prepareStatement(
            (postgres ? "REINDEX INDEX CONCURRENTLY " : "REINDEX ")
                + river.database().prefix()
                + identifier(index))) {
      // JDBC only takes whole seconds, and treats zero as no limit. SQLite's driver would change
      // how long it waits for locks instead.
      if (postgres)
        statement.setQueryTimeout(
            config.reindexTimeout == null
                ? 0
                : (int)
                    Math.min(
                        Integer.MAX_VALUE,
                        config.reindexTimeout.plusNanos(999_999_999).toSeconds()));
      // A build can take minutes, so stopping or losing leadership has to interrupt it.
      // SQLite's driver occupies a virtual thread's carrier, which may be the only one.
      var canceller =
          Thread.ofPlatform()
              .daemon()
              .start(
                  () -> {
                    while (!finished.get()) {
                      boolean expired =
                          !postgres
                              && config.reindexTimeout != null
                              && Duration.ofNanos(System.nanoTime() - started)
                                      .compareTo(config.reindexTimeout)
                                  > 0;
                      if (expired || !ownsTerm(term))
                        try {
                          statement.cancel();
                        } catch (SQLException error) {
                          failures.add(error);
                        }
                      java.util.concurrent.locks.LockSupport.parkNanos(
                          TimeUnit.MILLISECONDS.toNanos(50));
                    }
                  });
      try {
        statement.execute();
      } finally {
        finished.set(true);
        try {
          canceller.join();
        } catch (InterruptedException error) {
          Thread.currentThread().interrupt();
        }
      }
    } catch (SQLException error) {
      // The interrupted build leaves an index behind that would block future runs. Other failures
      // keep theirs, so that an index that can't be built in time isn't attempted forever.
      if (postgres && !ownsTerm(term)) dropReindexArtifacts(connection, index, failures);
      throw error;
    }
  }

  private void dropReindexArtifacts(
      Connection connection, String index, java.util.Queue<Exception> failures) {
    try (var statement = connection.createStatement()) {
      statement.setQueryTimeout(15);
      for (String artifact : reindexArtifacts(connection, index))
        statement.execute(
            "DROP INDEX CONCURRENTLY IF EXISTS "
                + river.database().prefix()
                + identifier(artifact));
    } catch (SQLException error) {
      failures.add(new IllegalStateException("Dropping an unfinished index build failed", error));
    }
  }

  private static String identifier(String name) {
    return '"' + name.replace("\"", "\"\"") + '"';
  }

  /** Makes jobs available that are due before the next few runs, until none are left. */
  private void schedule(Instant term) {
    while (ownsTerm(term)) {
      int limit = scheduleBatch.size();
      ScheduledBatch scheduled;
      // Before the transaction, because this may need a connection too. Jobs that become due in the
      // meantime are treated as early, so that they still wake their queue afterward.
      var current = databaseNow();
      long read = System.nanoTime();
      try {
        scheduled =
            river.transaction(
                connection -> {
                  if (river.database().dialect() == Database.Dialect.SQLITE)
                    try (var statement =
                        Sql.prepare(connection, Sql.query(river.database(), "writer_lock"))) {
                      statement.executeUpdate();
                    }
                  // The term may have ended while waiting for the connection or the lock.
                  if (!ownsTerm(term)) return new ScheduledBatch(0, List.of());
                  var elapsed = Duration.ofNanos(System.nanoTime() - read);
                  var now =
                      river
                          .database()
                          .timestamp(current.plus(elapsed).plus(config.maintenanceInterval));
                  var jobs =
                      river.database().dialect() == Database.Dialect.POSTGRES
                          ? schedulePostgres(connection, now, limit)
                          : scheduleSqlite(connection, now, limit);
                  var due =
                      jobs.stream()
                          .collect(
                              java.util.stream.Collectors.partitioningBy(
                                  job -> !job.scheduledAt().isAfter(current)));
                  river.notifyInsert(
                      connection,
                      due.get(true).stream()
                          .map(FetchWakeup::queue)
                          .collect(java.util.stream.Collectors.toSet()));
                  return new ScheduledBatch(jobs.size(), due.get(false));
                });
      } catch (RuntimeException error) {
        scheduleBatch.failed(error, System.nanoTime());
        throw error;
      }
      scheduleBatch.succeeded();
      // Workers can't claim the other jobs yet, so wake them when the jobs are due. Rounding the
      // times up keeps a large batch from waking each queue thousands of times.
      scheduled.early().stream()
          .map(
              job ->
                  new FetchWakeup(
                      Instant.ofEpochMilli((job.scheduledAt().toEpochMilli() / 100 + 1) * 100),
                      job.queue(),
                      true))
          .distinct()
          .forEach(fetchWakeups::add);
      if (scheduled.size() < limit) return;
      pauseBetweenBatches(term);
    }
  }

  /** The number of jobs in a batch, and those that weren't due yet when it was notified. */
  private record ScheduledBatch(int size, List<FetchWakeup> early) {}

  private List<FetchWakeup> schedulePostgres(Connection connection, Object now, int limit)
      throws SQLException {
    try (var statement =
        Sql.prepareNamed(
            connection,
            Sql.query(river.database(), "JobSchedule"),
            Sql.param("max", limit),
            Sql.param("now", now))) {
      river.database().limit(statement, BatchSize.QUERY_TIMEOUT);
      return scheduled(statement);
    }
  }

  // SQLite can't update rows in a CTE, so like Go, it needs several smaller queries.
  private List<FetchWakeup> scheduleSqlite(Connection connection, Object now, int limit)
      throws SQLException {
    var database = river.database();
    var available = new ArrayList<Long>();
    var discarded = new ArrayList<Long>();
    var unique = new java.util.LinkedHashMap<Long, byte[]>();
    try (var statement =
            Sql.prepareNamed(
                connection,
                Sql.query(database, "JobScheduleGetEligible"),
                Sql.param("max", limit),
                Sql.param("now", now));
        var rows = statement.executeQuery()) {
      while (rows.next()) {
        byte[] key = rows.getBytes("unique_key");
        if (key == null) available.add(rows.getLong("id"));
        else unique.put(rows.getLong("id"), key);
      }
    }
    var result = new ArrayList<FetchWakeup>();
    for (var job : unique.entrySet()) {
      boolean collision;
      try (var statement =
              Sql.prepareNamed(
                  connection,
                  Sql.query(database, "JobScheduleGetCollision"),
                  Sql.param("id", job.getKey()),
                  Sql.param("unique_key", job.getValue()));
          var rows = statement.executeQuery()) {
        collision = rows.next();
      }
      // Jobs of one batch can conflict with each other, so update each before checking the next.
      if (collision) discarded.add(job.getKey());
      else result.addAll(setAvailable(connection, List.of(job.getKey())));
    }
    if (!discarded.isEmpty())
      try (var statement =
          Sql.prepareNamed(
              connection,
              Sql.query(database, "JobScheduleSetDiscarded"),
              Sql.param("id", database.array("bigint", discarded)),
              Sql.param("now", now))) {
        result.addAll(scheduled(statement));
      }
    if (!available.isEmpty()) result.addAll(setAvailable(connection, available));
    return result;
  }

  private List<FetchWakeup> setAvailable(Connection connection, List<Long> ids)
      throws SQLException {
    try (var statement =
        Sql.prepareNamed(
            connection,
            Sql.query(river.database(), "JobScheduleSetAvailable"),
            Sql.param("id", river.database().array("bigint", ids)))) {
      return scheduled(statement);
    }
  }

  private static List<FetchWakeup> scheduled(java.sql.PreparedStatement statement)
      throws SQLException {
    var result = new ArrayList<FetchWakeup>();
    try (var rows = statement.executeQuery()) {
      while (rows.next())
        result.add(
            new FetchWakeup(
                scheduledAt(rows.getString("scheduled_at")), rows.getString("queue"), true));
    }
    return result;
  }

  private static Instant scheduledAt(String value) {
    try {
      return Database.instant(value);
    } catch (java.time.DateTimeException | IndexOutOfBoundsException error) {
      // SQLite can store text that isn't a time. The query found it due, so a worker can claim the
      // job and report the problem. Failing here would keep every other job from being scheduled.
      return Instant.EPOCH;
    }
  }

  private void rescue(Instant term) {
    if (!ownsTerm(term)) return;
    Instant started = Instant.now();
    Instant horizon = started.minus(config.rescueAfter);
    if (river
        .pilot()
        .rescue(
            river,
            new Pilot.Rescue(
                started,
                horizon,
                java.util.Set.copyOf(latest.keySet()),
                java.util.Set.copyOf(config.handlers.keySet()),
                this::rescueTimeout,
                config.retryPolicy))) return;
    long after = 0;
    while (ownsTerm(term)) {
      final long cursor = after;
      int limit = rescueBatch.size();
      List<Client.Decoded> batch;
      try {
        batch =
            river.transaction(
                c -> {
                  var stuck = new ArrayList<Client.Decoded>();
                  try (var statement =
                      Sql.prepareNamed(
                          c,
                          Sql.query(river.database(), "JobGetStuck"),
                          Sql.param("after_id", cursor),
                          Sql.param("max", limit),
                          Sql.param("stuck_horizon", river.database().timestamp(horizon)))) {
                    river.database().limit(statement, BatchSize.QUERY_TIMEOUT);
                    try (var rows = statement.executeQuery()) {
                      // One job that can't be decoded must not stop others from being rescued.
                      while (rows.next()) stuck.add(river.readPartial(rows));
                    }
                  }
                  return stuck;
                });
      } catch (RuntimeException error) {
        rescueBatch.failed(error, System.nanoTime());
        throw error;
      }
      Instant now = Instant.now();
      var rescues = new ArrayList<Rescue>();
      for (var decoded : batch) {
        // Timeouts and retry policies may be slow, and their results are useless after the term.
        if (!ownsTerm(term)) return;
        var job = decoded.job();
        if (latest.containsKey(job.id())) continue;
        boolean cancel = false;
        if (job.metadata().path("cancel_attempted_at").isString())
          try {
            cancel =
                !Instant.parse(job.metadata().path("cancel_attempted_at").asString())
                    .equals(Instant.parse("0001-01-01T00:00:00Z"));
          } catch (RuntimeException ignored) {
          }
        // A worker can't choose a timeout for a job whose arguments can't be decoded.
        if (!cancel && decoded.argsDecoded() && config.handlers.containsKey(job.kind())) {
          var timeout = rescueTimeout(job);
          if (timeout.isNegative()
              || job.attemptedAt() != null
                  && Duration.between(job.attemptedAt(), now).compareTo(timeout) < 0) continue;
        }
        Job.State state =
            cancel
                ? Job.State.CANCELLED
                : !config.handlers.containsKey(job.kind()) || job.attempt() >= job.maxAttempts()
                    ? Job.State.DISCARDED
                    : Job.State.RETRYABLE;
        Instant scheduled = job.scheduledAt();
        if (!state.isFinalized()) {
          Duration delay = retryDelay(job, now);
          scheduled = now.plus(delay);
          if (bypassScheduler(delay)) state = Job.State.AVAILABLE;
        }
        String error =
            Json.encode(
                new Job.AttemptError(now, job.attempt(), "Stuck job rescued by JobRescuer", ""));
        rescues.add(new Rescue(error, job.id(), scheduled, state));
      }
      if (!ownsTerm(term)) return;
      try {
        if (!rescues.isEmpty()) {
          var ready =
              river.transaction(
                  c -> {
                    // Attempts may have started here since, including while waiting to connect.
                    rescues.removeIf(rescue -> latest.containsKey(rescue.id()));
                    return rescueMany(c, rescues, now, horizon);
                  });
          // Only committed rescues may wake fetching; use the database's timestamp precision.
          fetchWakeups.addAll(ready);
        }
      } catch (RuntimeException error) {
        rescueBatch.failed(error, System.nanoTime());
        throw error;
      }
      // Finding jobs must not reset the count by itself, or a batch that's too large to update in
      // time would never get smaller.
      rescueBatch.succeeded();
      if (batch.size() < limit) break;
      after = batch.getLast().job().id();
      pauseBetweenBatches(term);
    }
  }

  /** Returns wake-ups for the rescued jobs that skip the scheduler. */
  private List<FetchWakeup> rescueMany(
      Connection connection, List<Rescue> rescues, Instant now, Instant horizon)
      throws SQLException {
    var database = river.database();
    var available =
        rescues.stream()
            .filter(rescue -> rescue.state() == Job.State.AVAILABLE)
            .map(Rescue::id)
            .collect(java.util.stream.Collectors.toSet());
    var ready = new ArrayList<FetchWakeup>();
    java.util.function.Function<Rescue, Instant> finalizedAt =
        rescue -> rescue.state().isFinalized() ? now : null;
    if (database.dialect() == Database.Dialect.POSTGRES)
      try (var statement =
          Sql.prepareNamed(
              connection,
              Sql.query(database, "JobRescueMany"),
              Sql.param("error", database.array("text", map(rescues, Rescue::error))),
              Sql.param("finalized_at", database.array("timestamptz", map(rescues, finalizedAt))),
              Sql.param("id", database.array("bigint", map(rescues, Rescue::id))),
              Sql.param(
                  "scheduled_at", database.array("timestamptz", map(rescues, Rescue::scheduled))),
              Sql.param(
                  "state", database.array("text", map(rescues, rescue -> rescue.state().value()))),
              Sql.param("stuck_horizon", database.timestamp(horizon)))) {
        database.limit(statement, BatchSize.QUERY_TIMEOUT);
        try (var rows = statement.executeQuery()) {
          while (rows.next()) wakeRescued(rows, available, ready);
        }
      }
    else
      for (var rescue : rescues)
        try (var statement =
                Sql.prepareNamed(
                    connection,
                    Sql.query(database, "JobRescue"),
                    Sql.param("error", rescue.error()),
                    Sql.param("finalized_at", database.timestamp(finalizedAt.apply(rescue))),
                    Sql.param("id", rescue.id()),
                    Sql.param("scheduled_at", database.timestamp(rescue.scheduled())),
                    Sql.param("state", rescue.state().value()),
                    Sql.param("stuck_horizon", database.timestamp(horizon)));
            var rows = statement.executeQuery()) {
          while (rows.next()) wakeRescued(rows, available, ready);
        }
    return ready;
  }

  private static void wakeRescued(
      java.sql.ResultSet rows, java.util.Set<Long> available, List<FetchWakeup> ready)
      throws SQLException {
    if (available.contains(rows.getLong("id")))
      ready.add(
          new FetchWakeup(
              Database.instant(rows.getString("scheduled_at")), rows.getString("queue"), true));
  }

  private static <A, B> List<B> map(List<A> values, java.util.function.Function<A, B> operation) {
    return values.stream().map(operation).toList();
  }

  private record Rescue(String error, long id, Instant scheduled, Job.State state) {}

  private Duration rescueTimeout(Job<JsonNode> job) {
    var registration = config.handlers.get(job.kind());
    return registration == null ? config.jobTimeout : rescueTimeout(registration, job);
  }

  private <A> Duration rescueTimeout(Registration<A> registration, Job<JsonNode> job) {
    Job<A> decoded;
    try {
      var args = Json.decode(river.pilot().decode(job), registration.type().argsType());
      decoded = job.mapArgs(ignored -> args);
    } catch (Throwable error) {
      report(error);
      return Duration.ZERO; // Like Go, a job with malformed arguments doesn't wait for a timeout.
    }
    try {
      return timeout(registration.handler(), decoded);
    } catch (Throwable error) {
      report(error);
      return config.jobTimeout;
    }
  }

  private void supervise() {
    long nextCompletionWake = System.nanoTime();
    while (running.get() || !producerExecutor.isTerminated() || !attempts.isEmpty()) {
      // A completion may unblock work in another queue. Coalesce these
      // checks so one busy queue doesn't make every idle queue poll per job.
      long now = System.nanoTime();
      if (now - nextCompletionWake >= 0 && pendingCompletionWake.getAndSet(false)) {
        wakeAll();
        nextCompletionWake = now + TimeUnit.MILLISECONDS.toNanos(100);
      }
      for (var context : attempts.values()) {
        // Attempts retain their deadlines while fetching is blocked or gracefully stopping.
        context.cancelIfTimedOut();
        if (context.forceIfStuck(config.stuckThreshold)) {
          observe("stuck_job");
          context.interrupt();
        }
      }
      try {
        TimeUnit.MILLISECONDS.sleep(10);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }

  private <A> Duration timeout(Registration<A> registration, Job<JsonNode> decoded) {
    return timeout(
        registration.handler(),
        decoded.mapArgs(args -> Json.decode(args, registration.type().argsType())));
  }

  private <A> Duration timeout(Handler<A> handler, Job<A> job) {
    var timeout = handler.timeout(job);
    if (timeout == null || timeout.isZero()) return config.jobTimeout;
    Client.Builder.duration(timeout, "Worker timeout");
    return timeout;
  }

  private void observe(String event) {
    for (var observer : config.observers)
      try {
        observer.accept(event);
      } catch (Throwable error) {
        report(error);
      }
  }

  private void publish(Event event) {
    for (var subscriber : river.subscribers())
      try {
        subscriber.accept(event);
      } catch (Throwable e) {
        report(e);
      }
  }

  private void report(Throwable error) {
    try {
      config.errorHandler.accept(error);
    } catch (Throwable handlerFailure) {
      // Reporting failures must not strand claimed jobs or terminate a background service.
      var logger = System.getLogger("com.riverqueue");
      logger.log(System.Logger.Level.WARNING, "River runtime failure", error);
      logger.log(System.Logger.Level.WARNING, "River error handler failed", handlerFailure);
    }
  }

  private Duration retryDelay(Job<?> job, Instant now) {
    try {
      var delay = Objects.requireNonNull(config.retryPolicy.delay(job), "Retry delay");
      if (delay.isNegative())
        throw new IllegalArgumentException("Retry delay must not be negative");
      delay.toNanos();
      now.plus(delay);
      return delay;
    } catch (Throwable error) {
      report(new IllegalArgumentException("Retry policy failed; using the default delay", error));
      return defaultRetryPolicy.delay(job);
    }
  }

  private void resign() {
    leadershipLock.lock();
    try {
      if (leaderTerm != null) {
        resigningTerm = leaderTerm.electedAt();
        leaderTerm = null;
        initializedTerm = null;
        leaderEligibleAt = System.nanoTime() + config.serviceInterval.toNanos();
      }
      // Stop local services immediately, but retain the identity until deletion commits so a
      // failed resignation can be retried without waiting for the lease to expire.
      Instant elected = resigningTerm;
      if (elected == null) return;
      river.transaction(
          c -> {
            boolean postgres = river.database().dialect() == Database.Dialect.POSTGRES;
            try (var statement =
                Sql.prepareNamed(
                    c,
                    Sql.query(river.database(), "LeaderResign"),
                    Sql.param("elected_at", river.database().timestamp(elected)),
                    Sql.param("leader_id", id),
                    Sql.param("leadership_topic", Protocol.TOPIC_LEADERSHIP),
                    Sql.param("notify", river.database().supportsNotifications(c)),
                    Sql.param("schema", river.database().schemaParam()))) {
              // Postgres notifies peers in the same statement.
              if (statement.executeUpdate() > 0 && !postgres)
                river.notify(c, Protocol.resigned(id));
            }
            return null;
          });
      resigningTerm = null;
    } finally {
      leadershipLock.unlock();
    }
  }

  static long nextSnoozeCount(JsonNode metadata) {
    var value = metadata.path("snoozes");
    // Go's gjson treats true as one; Jackson's numeric coercion does not.
    return (value.isBoolean() ? (value.asBoolean() ? 1 : 0) : value.asLong(0)) + 1;
  }

  static void validateQueue(String name, int workers) {
    if (workers < 1) throw new IllegalArgumentException("maxWorkers must be positive");
    Client.validate(InsertOptions.builder().queue(name).build().resolve(InsertOptions.defaults()));
  }

  record Completion(
      Outcome outcome, long length, java.util.concurrent.CompletableFuture<Job<JsonNode>> done) {}
}
