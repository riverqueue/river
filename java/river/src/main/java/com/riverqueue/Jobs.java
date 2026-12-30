package com.riverqueue;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Job operations obtained from {@link Client#jobs()}. Connection-first overloads use the caller's
 * transaction and never commit or close it; other overloads own a transaction. Insert jobs through
 * {@link Client#insert(JobType, Object)} or {@link Client#insertMany(List)}.
 */
public final class Jobs {
  private final Clock clock;
  private final Client river;

  Jobs(Client river, Clock clock) {
    this.clock = clock;
    this.river = river;
  }

  /** Cancels a job, signalling a running attempt to stop. */
  public Job<JsonNode> cancel(long id) {
    return river.transaction(c -> cancel(c, id));
  }

  /** Cancels a job, signalling a running attempt to stop. Uses the caller's transaction. */
  public Job<JsonNode> cancel(Connection connection, long id) {
    return river.transaction(
        connection,
        c -> {
          var now = clock.instant();
          var database = river.database();
          boolean postgres = database.dialect() == Database.Dialect.POSTGRES;
          var updated =
              change(
                  c,
                  "JobCancel",
                  id,
                  // Postgres stores JSON. SQLite stores the string itself.
                  Sql.param(
                      "cancel_attempted_at",
                      postgres ? Json.encode(now) : Json.tree(now).asString()),
                  Sql.param("control_topic", Protocol.TOPIC_CONTROL),
                  Sql.param("notify", postgres && database.supportsNotifications(c)),
                  Sql.param("now", river.queryTime()),
                  Sql.param("schema", database.schemaParam()));
          if (!updated.changed()) return updated.job();
          river.pilot().afterStateChange(c, river.driver(), updated.job());
          if (!postgres)
            try (var statement =
                Sql.prepareNamed(
                    c,
                    Sql.query(database, "NotificationInsertJobCancel"),
                    Sql.param("job_id", id),
                    Sql.param("queue", updated.job().queue()),
                    Sql.param("topic", Protocol.TOPIC_CONTROL))) {
              statement.executeUpdate();
            }
          return updated.job();
        });
  }

  /**
   * Completes a running attempt in the caller's transaction, preserving its argument type. Throws
   * {@link RiverException} with code {@code REJECTED} if another attempt has started since.
   */
  public <A> Job<A> complete(Connection connection, Job<A> job) {
    return complete(connection, job, java.util.Map.of());
  }

  /**
   * Completes a running attempt and merges metadata in the caller's transaction. Throws {@link
   * RiverException} with code {@code REJECTED} if another attempt has started since.
   */
  public <A> Job<A> complete(Connection connection, Job<A> job, Object metadata) {
    Objects.requireNonNull(job, "job");
    if (job.state() != Job.State.RUNNING) throw new IllegalArgumentException("Job must be running");
    var tree = metadata == null ? Json.object() : Json.tree(metadata);
    if (!(tree instanceof ObjectNode updates))
      throw new IllegalArgumentException("Metadata must be a JSON object");
    return river.transaction(
        connection,
        c -> {
          var outcome = JobSetState.completed(job, clock.instant(), updates);
          var updated =
              JobSetState.applyMany(river, c, List.of(outcome), river.queryTime(), null)
                  .get(job.id());
          if (updated == null)
            throw new RiverException(
                RiverException.Code.NOT_FOUND, "Job " + job.id() + " not found");
          if (updated.failure() != null) throw updated.failure();
          // A job on the expected attempt can't still be running. One that was never claimed isn't
          // on another attempt either, and is returned like any other job that isn't running.
          boolean superseded = outcome.isSuperseded(updated.job());
          boolean claimed = updated.job().attempt() > 0 || updated.job().attemptedAt() != null;
          if (updated.job().state() == Job.State.RUNNING || claimed && superseded)
            throw new RiverException(
                RiverException.Code.REJECTED, "Job attempt is no longer current");
          if (!superseded) river.pilot().afterStateChange(c, river.driver(), updated.job());
          return updated.job().mapArgs(ignored -> job.args());
        });
  }

  /** Deletes a job, rejecting running jobs. */
  public Job<JsonNode> delete(long id) {
    return river.transaction(c -> delete(c, id));
  }

  /** Deletes a job, rejecting running jobs. Uses the caller's transaction. */
  public Job<JsonNode> delete(Connection connection, long id) {
    return river.transaction(
        connection,
        c -> {
          var deleted = change(c, "JobDelete", id);
          if (!deleted.changed())
            throw new RiverException(RiverException.Code.REJECTED, "Cannot delete a running job");
          river.pilot().afterDelete(c, river.driver(), deleted.job());
          return deleted.job();
        });
  }

  /**
   * Deletes a page of matching jobs and returns them, in query order on Postgres and by ID on
   * SQLite. Running jobs, and on Postgres jobs that another transaction is changing, are skipped
   * and don't count toward the limit. Unfiltered deletion requires {@code all=true}.
   */
  public List<Job<JsonNode>> deleteMany(JobQuery query, boolean all) {
    return river.transaction(connection -> deleteMany(connection, query, all));
  }

  /** Deletes matching non-running jobs atomically within the caller's transaction. */
  public List<Job<JsonNode>> deleteMany(Connection connection, JobQuery query, boolean all) {
    if (!all && !query.hasFilters())
      throw new IllegalArgumentException("Bulk deletion requires filters or explicit all=true");
    return river.transaction(
        connection,
        c -> {
          var params = new ArrayList<Sql.Param>();
          String sql = query.sql(river.database(), "JobDeleteMany", params);
          var deleted = new ArrayList<Job<JsonNode>>();
          try (var statement = Sql.prepareNamed(c, sql, params.toArray(Sql.Param[]::new));
              var rows = statement.executeQuery()) {
            while (rows.next()) deleted.add(river.read(rows));
          }
          if (river.database().dialect() == Database.Dialect.SQLITE)
            // SQLite returns deleted rows in any order, so like Go, sort them here.
            deleted.sort(java.util.Comparator.comparingLong(Job::id));
          for (var job : deleted) river.pilot().afterDelete(c, river.driver(), job);
          return List.copyOf(deleted);
        });
  }

  /** Loads a job with its arguments as JSON. */
  public Job<JsonNode> get(long id) {
    return river.transaction(c -> get(c, id));
  }

  /** Loads and decodes a job, rejecting a kind that does not match the supplied type. */
  public <A> Job<A> get(long id, JobType<A> type) {
    return river.transaction(connection -> get(connection, id, type));
  }

  /** Loads and decodes a job using the caller's connection. */
  public <A> Job<A> get(Connection connection, long id, JobType<A> type) {
    var job = get(connection, id);
    if (!job.kind().equals(type.kind()))
      throw new IllegalArgumentException(
          "Expected job kind " + type.kind() + ", got " + job.kind());
    return river.typed(job, type);
  }

  /** Loads a job with its arguments as JSON. Uses the caller's transaction. */
  public Job<JsonNode> get(Connection connection, long id) {
    return river.transaction(
        connection,
        transaction -> {
          try (var statement =
                  Sql.prepareNamed(
                      transaction, Sql.query(river.database(), "JobGetByID"), Sql.param("id", id));
              var rows = statement.executeQuery()) {
            if (!rows.next())
              throw new RiverException(RiverException.Code.NOT_FOUND, "Job " + id + " not found");
            return river.read(rows);
          } catch (SQLException e) {
            throw Client.databaseError("Get job", e);
          }
        });
  }

  /** Lists a page of jobs matching the query. */
  public JobQuery.Page list(JobQuery query) {
    return river.transaction(c -> list(c, query));
  }

  /** Lists a page of jobs matching the query. Uses the caller's transaction. */
  public JobQuery.Page list(Connection connection, JobQuery query) {
    return river.transaction(
        connection,
        transaction -> {
          var params = new ArrayList<Sql.Param>();
          String sql = query.sql(river.database(), "JobList", params);
          try (var statement =
                  Sql.prepareNamed(transaction, sql, params.toArray(Sql.Param[]::new));
              var rows = statement.executeQuery()) {
            var jobs = new ArrayList<Job<JsonNode>>();
            while (rows.next()) jobs.add(river.read(rows));
            return new JobQuery.Page(
                jobs.isEmpty() ? null : query.cursor(jobs.getLast()), List.copyOf(jobs));
          } catch (SQLException e) {
            throw Client.databaseError("List jobs", e);
          }
        });
  }

  private record Change(Job<JsonNode> job, boolean changed) {}

  /**
   * Runs a query that changes one job, and returns the job whether or not it changed. Postgres does
   * that in one statement. SQLite needs a second one because its CTEs can't change rows.
   */
  private Change change(Connection connection, String name, long id, Sql.Param... params)
      throws SQLException {
    var all = java.util.Arrays.copyOf(params, params.length + 1);
    all[params.length] = Sql.param("id", id);
    boolean postgres = river.database().dialect() == Database.Dialect.POSTGRES;
    String sql = Sql.query(river.database(), name);
    try (var statement = Sql.prepareNamed(connection, sql, all);
        var rows = statement.executeQuery()) {
      if (rows.next()) return new Change(river.read(rows), !postgres || rows.getBoolean("changed"));
      // Looking again could find a job that a peer inserted since, which nothing was done to.
      if (postgres)
        throw new RiverException(RiverException.Code.NOT_FOUND, "Job " + id + " not found");
    }
    return new Change(get(connection, id), false);
  }

  /** Makes a job available for another attempt. */
  public Job<JsonNode> retry(long id) {
    return river.transaction(c -> retry(c, id));
  }

  /** Makes a job available for another attempt. Uses the caller's transaction. */
  public Job<JsonNode> retry(Connection connection, long id) {
    return river.transaction(
        connection,
        c -> {
          var retried = change(c, "JobRetry", id, Sql.param("now", river.queryTime()));
          river.pilot().afterStateChange(c, river.driver(), retried.job());
          if (retried.changed()) river.notifyInsert(c, retried.job().queue());
          return retried.job();
        });
  }

  /**
   * Merges job metadata and sets recorded output immediately, returning the updated job. Unlike
   * {@link WorkContext#output(Object)}, this writes before the attempt finishes. Other metadata
   * keys are preserved. Throws {@link RiverException} with code {@code NOT_FOUND} for a missing
   * job.
   */
  public Job<JsonNode> update(long id, JobUpdateOptions options) {
    return river.transaction(connection -> update(connection, id, options));
  }

  /**
   * Applies job updates in a caller-owned transaction using a savepoint. The connection must have
   * auto-commit disabled; the caller owns commit or rollback. Empty options leave the job
   * unchanged. Throws {@link RiverException} with code {@code NOT_FOUND} for a missing job.
   */
  public Job<JsonNode> update(Connection connection, long id, JobUpdateOptions options) {
    var updates = Objects.requireNonNull(options, "options").metadataUpdates();
    if (updates.isEmpty()) return get(connection, id);
    String encoded = Json.encode(updates);
    return river.transaction(
        connection,
        c -> {
          try (var statement =
                  Sql.prepareNamed(
                      c,
                      Sql.query(river.database(), "JobUpdate"),
                      Sql.param("expected_attempt", null),
                      Sql.param("expected_attempt_do_check", false),
                      Sql.param("expected_attempted_at", null),
                      Sql.param("expected_attempted_at_do_check", false),
                      Sql.param("id", id),
                      Sql.param("metadata", encoded),
                      Sql.param("metadata_do_merge", true),
                      Sql.param("metadata_updates", encoded));
              var rows = statement.executeQuery()) {
            if (!rows.next())
              throw new RiverException(RiverException.Code.NOT_FOUND, "Job " + id + " not found");
            return river.read(rows);
          }
        });
  }
}
