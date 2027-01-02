package com.riverqueue;

import java.sql.Connection;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import tools.jackson.databind.JsonNode;

/**
 * Internal transactional storage seam for River Pro. This interface is released in lockstep with
 * River Pro and is not a stable application extension API; applications should use {@link Plugin}.
 */
public interface Pilot {
  default void afterInsert(Connection connection, Client.Driver driver, Job<JsonNode> job)
      throws Exception {}

  default void afterDelete(Connection connection, Client.Driver driver, Job<JsonNode> job)
      throws Exception {}

  default void afterStateChange(Connection connection, Client.Driver driver, Job<JsonNode> job)
      throws Exception {}

  default void afterAttempt(Connection connection, Client.Driver driver, Job<JsonNode> original)
      throws Exception {}

  default void afterPeerClaim(
      Connection connection, Client.Driver driver, List<Client.Decoded> jobs) throws Exception {}

  default List<Client.Decoded> claim(
      Connection connection,
      Client.Driver driver,
      Claim claim,
      Client.Transaction<List<Client.Decoded>> next)
      throws Exception {
    return next.run(connection);
  }

  default boolean clean(Client river, Instant now) {
    return false;
  }

  default boolean clean(
      Client river,
      Instant now,
      java.time.Duration cancelled,
      java.time.Duration completed,
      java.time.Duration discarded) {
    return clean(river, now);
  }

  default JsonNode decode(Job<JsonNode> job) {
    return job.args();
  }

  default void maintain(Client river, Instant now) {}

  default Insert prepare(Connection connection, Client.Driver driver, Insert insert)
      throws Exception {
    return insert;
  }

  /**
   * Returns services that River runs while this client leads, each on its own thread, so that a
   * slow one doesn't delay the others. Called once when the client starts, unless its leadership is
   * disabled.
   */
  default List<MaintenanceService> maintenanceServices(Client river) {
    return List.of();
  }

  default void producer(Connection connection, Client.Driver driver, Producer producer)
      throws Exception {}

  default void leadershipStarted() {}

  default int workerLimit(String queue, int configured) {
    return configured;
  }

  default void starting(boolean leadership) {}

  default void starting(
      boolean leadership,
      java.time.Duration cancelled,
      java.time.Duration completed,
      java.time.Duration discarded) {
    starting(leadership);
  }

  default boolean rescue(Client river, Rescue rescue) {
    return false;
  }

  /**
   * Rescue parameters. Evaluate timeout for each known job: negative disables rescue, zero permits
   * it immediately, and positive durations protect attempts until their deadline. Cancellation and
   * unknown-kind handling take precedence over the timeout. Evaluate the callback outside database
   * transactions: it decodes arguments and invokes the worker's timeout method.
   */
  record Rescue(
      Instant now,
      Instant horizon,
      Set<Long> activeIds,
      Set<String> kinds,
      java.util.function.Function<Job<JsonNode>, java.time.Duration> timeout,
      RetryPolicy retryPolicy) {}

  /** A service that runs for as long as its client leads. */
  interface MaintenanceService {
    /** Identifies the service in reported errors. */
    String name();

    /**
     * Runs until the term ends. River reports a service that fails or returns before then, and
     * starts it again at the next leadership check.
     *
     * <p>When the client leads again, none of its leader's work starts until all of the last term's
     * services have returned. {@link RunHandle#stop()} waits for them too, so a service must return
     * soon after its term ends.
     */
    void run(Term term) throws Exception;
  }

  /** One continuous period in which a client leads. */
  interface Term {
    /** Returns false for good once the client loses leadership or starts to stop. */
    boolean active();

    /** Waits for the duration or until the term ends, and returns whether it's still active. */
    boolean sleep(java.time.Duration duration) throws InterruptedException;
  }

  record Claim(
      String clientId,
      String queue,
      int limit,
      Instant now,
      Set<String> kinds,
      boolean fetchOnlyKnownKinds) {}

  record Insert(JobType<?> type, String args, InsertOptions options) {}

  record Producer(
      String clientId,
      String queue,
      int maxWorkers,
      List<Job<?>> active,
      boolean paused,
      Instant now) {}
}
