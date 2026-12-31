package com.riverqueue;

import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/** Per-attempt arguments, cancellation, output, and resumable checkpoints. */
public final class WorkContext<A> {
  private final CancellationState cancellation;
  private boolean checkpointed;
  private String completedStep;
  private String currentStep;
  private final ObjectNode cursors;
  private boolean cursorsChanged;
  private Exception stepFailure;
  private final Job<A> job;
  private final ObjectNode metadata = Json.object();
  private final Client client;
  private RunHandle runtime;
  final java.util.Map<Object, Peer> peers;
  private final SortedSet<String> pendingCursorSteps = new TreeSet<>();
  private final Set<String> steps = new HashSet<>();
  private boolean resumeMatched;

  WorkContext(Client client, Job<A> job) {
    this(client, job, true);
  }

  WorkContext(Client client, Job<A> job, boolean validate) {
    this(client, job, validate, new CancellationState());
  }

  private WorkContext(Client client, Job<A> job, boolean validate, CancellationState cancellation) {
    this.cancellation = cancellation;
    this.client = client;
    this.job = job;
    peers = cancellation.peers;
    JsonNode saved = job.metadata().path(Protocol.METADATA_RESUMABLE_STEP);
    if (validate && !saved.isMissingNode() && !saved.isString())
      throw new IllegalArgumentException("Invalid resumable step metadata");
    resumeMatched = saved.asString("").isEmpty();
    var cursors = job.metadata().path(Protocol.METADATA_RESUMABLE_CURSOR);
    if (validate && cursors.isArray())
      throw new IllegalArgumentException("Invalid resumable cursor metadata");
    this.cursors = cursors.isObject() ? (ObjectNode) cursors.deepCopy() : Json.object();
    // Step markers may accompany stale cursors written by older clients.
    if (resumeMatched) this.cursors.propertyNames().forEach(pendingCursorSteps::add);
  }

  public A args() {
    return job.args();
  }

  /**
   * Internal companion-attempt seam used by River Pro's batch worker. Peers use the runtime timeout
   * during decoding, then their worker override. A peer that ignores cancellation beyond the stuck
   * threshold interrupts the thread claiming and working the batch. Decoding failures are omitted
   * from the returned peers and fail only their own attempts when the parent finishes.
   */
  public <T> PeerClaims<T> claimPeers(
      JobType<T> type, Client.Transaction<java.util.List<Client.Decoded>> claim) {
    if (runtime == null) throw new IllegalStateException("No worker runtime");
    return runtime.claimPeers(this, type, claim);
  }

  /** Internal companion-attempt seam used by River Pro's batch worker. */
  public void completePeer(WorkContext<?> peer, Exception failure) {
    if (runtime == null) throw new IllegalStateException("No worker runtime");
    runtime.completePeer(this, peer, failure);
  }

  void attach(RunHandle runtime, WorkContext<?> parent) {
    this.runtime = runtime;
    if (parent != null && parent.cancellation() != null) requestCancellation(parent.cancellation());
  }

  Instant attemptStarted() {
    return cancellation.attemptStarted;
  }

  <T> WorkContext<T> withDecodedJob(Job<T> decoded) {
    // Notifications and supervision may still hold the provisional context during decoding.
    var context = new WorkContext<>(client, decoded, true, cancellation);
    context.runtime = runtime;
    return context;
  }

  /**
   * A claimed peer.
   *
   * @param failure why the job couldn't be decoded, or null
   * @param outcome what to store for the attempt once it has finished, or null until then
   */
  record Peer(
      Job<JsonNode> row, WorkContext<?> context, Exception failure, RunHandle.Outcome outcome) {}

  /** Internal claim result; count includes undecodable peers retained for completion. */
  public record PeerClaims<T>(int count, java.util.List<WorkContext<T>> peers) {
    public PeerClaims {
      peers = java.util.List.copyOf(peers);
    }
  }

  /**
   * Waits for the cancellation signal. Call {@link #checkCancelled()} afterward if leaving work
   * unfinished; returning normally from a handler during shutdown reports success.
   */
  public void awaitCancellation() throws InterruptedException {
    cancellation.signal.await();
  }

  /**
   * Waits for cancellation for at most the given duration. As with {@link #awaitCancellation()},
   * the signal alone does not throw; call {@link #checkCancelled()} if leaving work unfinished.
   */
  public boolean awaitCancellation(Duration duration) throws InterruptedException {
    return cancellation.signal.await(duration.toNanos(), java.util.concurrent.TimeUnit.NANOSECONDS);
  }

  public void cancel(String reason) {
    throw new Control(Job.State.CANCELLED, null, reason);
  }

  public Cancellation cancellation() {
    return cancellation.cause.get();
  }

  /**
   * Throws if cancellation was requested. Propagating this interruption from a handler during
   * shutdown requeues the job without consuming an attempt.
   */
  public void checkCancelled() throws InterruptedException {
    if (isCancelled()) throw new InterruptedException("Job cancellation requested");
  }

  void checkRuntimeCancellation() {
    if (isCancelled()) throw new IllegalStateException("Batch attempt cancelled");
  }

  /**
   * Persists the current resumable step in the caller's transaction. Call inside a step, after its
   * application writes. Let transaction failures escape the step so retries use committed progress.
   * The connection must have auto-commit disabled.
   *
   * <p>If the transaction rolls back, so does the checkpoint, and earlier progress that wasn't
   * already persisted may be repeated.
   *
   * <p>Commit the transaction before the step callback returns successfully, and propagate
   * transaction and commit errors from that callback. A successful callback marks the step complete
   * even if an enclosing transaction later rolls back.
   */
  public Job<A> checkpoint(Connection transaction) {
    return persistCheckpoint(transaction, cursors.deepCopy());
  }

  /**
   * Persists the current resumable step and JSON cursor alongside application writes.
   *
   * <p>If the transaction rolls back, so does the checkpoint, and earlier progress that wasn't
   * already persisted may be repeated.
   *
   * <p>Commit the transaction before the step callback returns successfully, and propagate
   * transaction and commit errors from that callback. A successful callback marks the step complete
   * even if an enclosing transaction later rolls back.
   */
  public Job<A> checkpoint(Connection transaction, Object cursor) {
    var updates = cursors.deepCopy();
    if (currentStep == null)
      throw new IllegalStateException("Checkpoint requires an active resumable step");
    updates.set(currentStep, Json.tree(cursor));
    return persistCheckpoint(transaction, updates);
  }

  /** Completes this attempt atomically with application writes in the supplied transaction. */
  public Job<A> complete(Connection transaction) {
    return client.jobs().complete(transaction, job, metadataUpdates());
  }

  public void discard(String reason) {
    throw new Control(Job.State.DISCARDED, null, reason);
  }

  public boolean isCancelled() {
    return cancellation.cause.get() != null;
  }

  public Job<A> job() {
    return job;
  }

  public synchronized void metadata(String key, Object value) {
    metadata.set(key, Json.tree(value));
  }

  synchronized ObjectNode metadataUpdates() {
    return metadata.deepCopy();
  }

  synchronized Exception finish(Exception failure) {
    synchronized (cancellation) {
      cancellation.finished = true;
      cancellation.thread = null;
      if (cancellation.forced)
        failure =
            new IllegalStateException("Worker ignored cancellation beyond the stuck threshold");
    }
    awaitInterruption();
    if (stepFailure != null) failure = stepFailure;
    if (failure == null && !resumeMatched)
      failure = new IllegalArgumentException("Saved resumable step was not found");
    if (!pendingCursorSteps.isEmpty()) {
      // Do not move the checkpoint past an unmatched cursor-only step.
      return failure != null
          ? failure
          : new IllegalArgumentException(
              "resumable cursor step "
                  + Json.encode(pendingCursorSteps.first())
                  + " not found in worker");
    }
    if (failure != null && (completedStep != null || cursorsChanged))
      metadata.setAll(resumableMetadata(completedStep, cursors));
    return failure;
  }

  /**
   * Buffers output until the attempt finishes. Throws {@link IllegalArgumentException} if its
   * encoded UTF-8 JSON exceeds 32 MiB, preserving any previously buffered output.
   */
  public synchronized void output(Object value) {
    var output = Json.tree(value).deepCopy();
    RecordedOutput.checkSize(output);
    metadata.set(Protocol.METADATA_OUTPUT, output);
  }

  private Job<A> persistCheckpoint(Connection transaction, ObjectNode updates) {
    if (currentStep == null)
      throw new IllegalStateException("Checkpoint requires an active resumable step");
    if (job.state() != Job.State.RUNNING) throw new IllegalStateException("Job must be running");
    if (!pendingCursorSteps.isEmpty())
      throw new IllegalStateException(
          "resumable checkpoint cannot precede saved cursor step "
              + Json.encode(pendingCursorSteps.first()));
    var updated =
        client.transaction(
            transaction,
            connection -> {
              try (var statement =
                      Sql.prepare(
                          connection,
                          Sql.query(client.database(), "checkpoint"),
                          currentStep,
                          Json.encode(updates.isEmpty() ? null : updates),
                          job.id(),
                          job.attempt(),
                          client.database().timestamp(job.attemptedAt()));
                  var rows = statement.executeQuery()) {
                if (!rows.next())
                  throw new RiverException(
                      RiverException.Code.REJECTED, "Job attempt is no longer running");
                return client.read(rows).mapArgs(ignored -> job.args());
              }
            });
    // As in Go, the caller's transaction owns this progress, including its rollback. Only progress
    // made after this is stored with the attempt's outcome.
    checkpointed = true;
    completedStep = null;
    cursorsChanged = false;
    cursors.removeAll();
    cursors.setAll(updates);
    return updated;
  }

  private ObjectNode resumableMetadata(String step, ObjectNode cursors) {
    var updates = Json.object();
    if (step != null) updates.put(Protocol.METADATA_RESUMABLE_STEP, step);
    if (!cursors.isEmpty()
        || checkpointed
        || job.metadata().has(Protocol.METADATA_RESUMABLE_CURSOR))
      updates.set(
          Protocol.METADATA_RESUMABLE_CURSOR,
          cursors.isEmpty() ? Json.tree(null) : cursors.deepCopy());
    return updates;
  }

  public Client client() {
    return client;
  }

  void requestCancellation(Cancellation value) {
    synchronized (cancellation) {
      if (cancellation.finished) return;
      // Track these separately. The timeout ends with the handler, but other requests don't.
      if (value == Cancellation.TIMEOUT) {
        if (cancellation.timedOut == null) cancellation.timedOut = new Request();
      } else if (cancellation.requested == null) cancellation.requested = new Request();
      if (cancellation.cause.compareAndSet(null, value)) {
        cancellation.signal.countDown();
        peers.values().forEach(peer -> peer.context.requestCancellation(value));
      }
    }
  }

  /** Records when the job's claim had selected it, before notifications can reach the attempt. */
  void claimed(long nanoTime) {
    cancellation.claimed = nanoTime;
  }

  /** When the job's claim had selected it, comparable among all claims of this process. */
  long claimedAt() {
    return cancellation.claimed;
  }

  /** Applies a cancellation unless it came before the claim, for an attempt since retried. */
  void requestRemoteCancellation(long receivedNanoTime) {
    Long claimed = cancellation.claimed;
    if (claimed == null || receivedNanoTime - claimed >= 0)
      requestCancellation(Cancellation.REMOTE);
  }

  /** Identifies the attempt, including after {@link #withDecodedJob} replaces its context. */
  Object identity() {
    return cancellation;
  }

  /** Sets the thread to interrupt if the attempt ignores its cancellation. */
  void workedBy(Thread thread) {
    synchronized (cancellation) {
      cancellation.thread = thread;
    }
  }

  /** Interrupts the thread working the attempt, unless what it ignored has ended since. */
  void interrupt() {
    Thread thread;
    synchronized (cancellation) {
      if (cancellation.thread == null || !cancellation.interrupting()) return;
      thread = cancellation.thread;
      cancellation.delivering = true;
    }
    try {
      // This may close a channel that the thread is blocked on, so don't hold the lock.
      thread.interrupt();
    } finally {
      cancellation.delivering = false;
    }
  }

  /** Waits for an interruption that has already been decided on, so that it can't arrive later. */
  private void awaitInterruption() {
    while (cancellation.delivering) Thread.yield();
  }

  /** Whether the attempt's thread was interrupted after ignoring its cancellation. */
  boolean isForced() {
    synchronized (cancellation) {
      return cancellation.forced;
    }
  }

  /** Starts measuring the timeout, unless it's null or negative. */
  void startTimeout(Duration limit) {
    synchronized (cancellation) {
      cancellation.startedAt = System.nanoTime();
      cancellation.timeout = limit;
    }
  }

  /** Changes the timeout, which is still measured from when it started. */
  void setTimeout(Duration limit) {
    synchronized (cancellation) {
      cancellation.timeout = limit;
    }
  }

  /**
   * Ends the timeout, so that it can't cancel or interrupt what runs after the handler. That goes
   * for unfinished peers too, because they share the handler's thread, which has to call this.
   */
  void stopTimeout() {
    synchronized (cancellation) {
      boolean interrupted = endTimeout() | cancellation.peerTimeoutInterrupted;
      awaitInterruption();
      for (var peer : peers.values()) {
        interrupted |= peer.context.endTimeout();
        peer.context.awaitInterruption();
      }
      // A handler may have returned without clearing the interruption. Check for other reasons
      // after
      // clearing it, because one that arrives in the meantime must not be lost.
      if (interrupted
          && Thread.interrupted()
          && (interrupting()
              || peers.values().stream().anyMatch(peer -> peer.context.interrupting())))
        Thread.currentThread().interrupt();
    }
  }

  private boolean interrupting() {
    synchronized (cancellation) {
      return !cancellation.finished && cancellation.interrupting();
    }
  }

  /** Finishes a peer. If its timeout interrupted the shared thread, that ends with the handler. */
  Exception finishPeer(WorkContext<?> peer, Exception failure) {
    synchronized (cancellation) {
      failure = peer.finish(failure);
      cancellation.peerTimeoutInterrupted |= peer.endTimeout();
      return failure;
    }
  }

  private boolean endTimeout() {
    synchronized (cancellation) {
      boolean interrupted = cancellation.timedOut != null && cancellation.timedOut.forced;
      cancellation.timeout = null;
      cancellation.timedOut = null;
      return interrupted;
    }
  }

  void cancelIfTimedOut() {
    synchronized (cancellation) {
      var limit = cancellation.timeout;
      if (limit != null
          && !limit.isNegative()
          && System.nanoTime() - cancellation.startedAt >= limit.toNanos())
        requestCancellation(Cancellation.TIMEOUT);
    }
  }

  boolean forceIfStuck(Duration threshold) {
    synchronized (cancellation) {
      if (cancellation.finished
          || cancellation.thread == null // It hasn't started, so there's nothing to interrupt yet.
          || cancellation.interrupting()) return false;
      boolean stuck = false;
      for (var request : new Request[] {cancellation.requested, cancellation.timedOut})
        if (request != null && System.nanoTime() - request.since >= threshold.toNanos())
          stuck = request.forced = true;
      if (stuck) cancellation.forced = true;
      return stuck;
    }
  }

  public void snooze(Duration duration) {
    if (duration.isNegative())
      throw new IllegalArgumentException("Snooze duration cannot be negative");
    try {
      duration.toNanos();
    } catch (ArithmeticException error) {
      throw new IllegalArgumentException(
          "Snooze duration must fit in signed 64-bit nanoseconds", error);
    }
    throw new Control(null, duration, "snoozed");
  }

  public void step(String name, Step action) throws Exception {
    executeStep(name, false, ignored -> action.run());
  }

  public void stepWithCursor(String name, CursorStep action) throws Exception {
    executeStep(name, true, action);
  }

  public void cursor(Object value) {
    if (currentStep == null)
      throw new IllegalStateException("Cursor requires an active resumable step");
    cursors.set(currentStep, Json.tree(value));
    cursorsChanged = true;
  }

  private void executeStep(String name, boolean withCursor, CursorStep action) throws Exception {
    if (stepFailure != null) throw stepFailure;
    if (currentStep != null) throw new IllegalStateException("Resumable steps cannot be nested");
    if (!withCursor && pendingCursorSteps.contains(name)) {
      stepFailure =
          new IllegalArgumentException(
              "resumable cursor step " + Json.encode(name) + " requires a cursor step");
      throw stepFailure;
    }
    if (name.isEmpty() || !steps.add(name)) {
      stepFailure = new IllegalArgumentException("duplicate resumable step or empty name: " + name);
      throw stepFailure;
    }
    if (!resumeMatched) {
      if (job.metadata().path(Protocol.METADATA_RESUMABLE_STEP).asString().equals(name)) {
        resumeMatched = true;
        completedStep = name;
      }
      if (!resumeMatched || !withCursor || !cursors.has(name)) return;
    }
    currentStep = name;
    try {
      if (withCursor) pendingCursorSteps.remove(name);
      // Only `cursor` and `checkpoint` change what's stored, not changes to this value.
      action.run(cursors.path(name).deepCopy());
      completedStep = name;
      cursors.remove(name);
    } catch (Exception failure) {
      stepFailure = failure;
      throw failure;
    } finally {
      currentStep = null;
    }
  }

  public <T> T transaction(Client.Transaction<T> action) {
    return client.transaction(action);
  }

  public enum Cancellation {
    REMOTE,
    SHUTDOWN,
    TIMEOUT
  }

  private static final class CancellationState {
    // When the attempt started, by the same clock as its outcome.
    final Instant attemptStarted = Instant.now();
    volatile Long claimed;
    volatile boolean delivering;
    final AtomicReference<Cancellation> cause = new AtomicReference<>();
    boolean finished;
    boolean forced;
    boolean peerTimeoutInterrupted;
    final java.util.Map<Object, Peer> peers = new java.util.concurrent.ConcurrentHashMap<>();
    final CountDownLatch signal = new CountDownLatch(1);
    Request requested;
    Thread thread;
    Request timedOut;
    Duration timeout;
    // The database's clock sets attemptedAt, so elapsed time can't be measured from that.
    long startedAt = System.nanoTime();

    /** Whether the thread is being interrupted for a request that still applies. */
    boolean interrupting() {
      return (requested != null && requested.forced) || (timedOut != null && timedOut.forced);
    }
  }

  /** A reason for the attempt to stop, and whether its thread is interrupted for ignoring it. */
  private static final class Request {
    boolean forced;
    final long since = System.nanoTime();
  }

  static final class Control extends RuntimeException {
    private static final long serialVersionUID = 1L;
    final Duration delay;
    final Job.State state;

    Control(Job.State state, Duration delay, String reason) {
      super(reason);
      this.state = state;
      this.delay = delay;
    }
  }

  @FunctionalInterface
  public interface Step {
    void run() throws Exception;
  }

  @FunctionalInterface
  public interface CursorStep {
    void run(JsonNode cursor) throws Exception;
  }
}
