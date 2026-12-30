package com.riverqueue;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import tools.jackson.databind.node.ObjectNode;

/**
 * The outcome of one attempt. Null values leave their columns unchanged.
 *
 * @param job the job as it was claimed; the state only applies while the same attempt is running,
 *     and metadata is also merged once it no longer is, unless another attempt has started
 */
record JobSetState(
    Job<?> job,
    Integer attempt,
    String error,
    Instant finalizedAt,
    ObjectNode metadataUpdates,
    Instant scheduledAt,
    Job.State state) {

  static JobSetState completed(Job<?> job, Instant finalizedAt, ObjectNode metadataUpdates) {
    return new JobSetState(
        job, null, null, finalizedAt, metadataUpdates, null, Job.State.COMPLETED);
  }

  /**
   * Reports whether a returned row shows that the job is no longer on the attempt that this outcome
   * is for, so the outcome wasn't applied and the row's state isn't its result.
   */
  boolean isSuperseded(Job<?> row) {
    if (job.attemptedAt() != null
        && (row.attemptedAt() == null || !isStoredTime(row.attemptedAt(), job.attemptedAt())))
      return true;
    // The attempt may also be the one that this outcome sets.
    return checksAttempt()
        && row.attempt() != job.attempt()
        && (attempt == null || row.attempt() != attempt);
  }

  /**
   * Reports whether a time read from a database is what it stores for another time. That's the same
   * time if the other came from the database too, as it does for every claimed job.
   *
   * <p>A more precise time than databases store must have been set by hand, like in a test.
   * Postgres stores microseconds, which clients truncate or round to, and SQLite rounded
   * milliseconds. Other times aren't rounded because Postgres can store two attempts that are less
   * than a millisecond apart.
   */
  private static boolean isStoredTime(Instant stored, Instant original) {
    if (stored.equals(original)) return true;
    if (original.equals(original.truncatedTo(ChronoUnit.MICROS))) return false;
    return stored.equals(original.truncatedTo(ChronoUnit.MICROS))
        || stored.equals(original.plusNanos(500).truncatedTo(ChronoUnit.MICROS))
        || stored.equals(original.plusNanos(500_000).truncatedTo(ChronoUnit.MILLIS));
  }

  /** As in Go, a job that wasn't loaded from the database may not say which attempt it's on. */
  private boolean checksAttempt() {
    return job.attempt() > 0;
  }

  /** The length of the values that an application can make large, as they're stored. */
  long encodedLength() {
    long length = error == null ? 0 : error.length();
    if (!metadataUpdates.isEmpty()) length += Json.encode(metadataUpdates).length();
    return length;
  }

  private boolean mergesMetadata() {
    return !metadataUpdates.isEmpty();
  }

  /**
   * Stores one outcome for each job and returns the current rows by ID, whether or not they
   * changed. Jobs that were deleted are missing from the result.
   */
  static Map<Long, Client.Decoded> applyMany(
      Client river, Connection connection, List<JobSetState> updates, Object now, Duration timeout)
      throws SQLException {
    var result = new LinkedHashMap<Long, Client.Decoded>();
    if (river.database().dialect() == Database.Dialect.SQLITE) {
      for (var update : updates) {
        var row = update.applySqlite(river, connection, now);
        if (row != null) result.put(row.job().id(), row);
      }
      return result;
    }
    var database = river.database();
    try (var statement =
        Sql.prepareNamed(
            connection,
            Sql.query(database, "JobSetStateIfRunningMany"),
            parametersMany(database, updates, now))) {
      database.limit(statement, timeout);
      try (var rows = statement.executeQuery()) {
        // As in Go, a row that can't be fully decoded must not undo the rest of the batch.
        while (rows.next()) {
          var row = river.readPartial(rows);
          result.put(row.job().id(), row);
        }
      }
    }
    return result;
  }

  /** The parameters of {@code JobSetStateIfRunningMany}. */
  static Sql.Param[] parametersMany(Database database, List<JobSetState> updates, Object now) {
    return new Sql.Param[] {
      array(database, "attempt", "int", updates, JobSetState::attempt),
      array(database, "attempt_do_update", "boolean", updates, u -> u.attempt() != null),
      array(database, "errors", "text", updates, JobSetState::error),
      array(database, "errors_do_update", "boolean", updates, u -> u.error() != null),
      array(database, "expected_attempt", "int", updates, u -> u.job().attempt()),
      array(database, "expected_attempt_do_check", "boolean", updates, JobSetState::checksAttempt),
      array(database, "expected_attempted_at", "timestamptz", updates, u -> u.job().attemptedAt()),
      array(
          database,
          "expected_attempted_at_do_check",
          "boolean",
          updates,
          u -> u.job().attemptedAt() != null),
      array(database, "finalized_at", "timestamptz", updates, JobSetState::finalizedAt),
      array(database, "finalized_at_do_update", "boolean", updates, u -> u.finalizedAt() != null),
      array(database, "ids", "bigint", updates, u -> u.job().id()),
      array(database, "metadata_do_merge", "boolean", updates, JobSetState::mergesMetadata),
      array(database, "metadata_updates", "text", updates, u -> Json.encode(u.metadataUpdates())),
      Sql.param("now", now),
      array(database, "scheduled_at", "timestamptz", updates, JobSetState::scheduledAt),
      array(database, "scheduled_at_do_update", "boolean", updates, u -> u.scheduledAt() != null),
      array(database, "state", "text", updates, u -> u.state().value())
    };
  }

  private Client.Decoded applySqlite(Client river, Connection connection, Object now)
      throws SQLException {
    var database = river.database();
    var params =
        new Sql.Param[] {
          Sql.param("attempt", attempt),
          Sql.param("attempt_do_update", attempt != null),
          Sql.param("error", error == null ? "{}" : error),
          Sql.param("errors_do_update", error != null),
          Sql.param("expected_attempt", job.attempt()),
          Sql.param("expected_attempt_do_check", checksAttempt()),
          Sql.param("expected_attempted_at", database.timestamp(job.attemptedAt())),
          Sql.param("expected_attempted_at_do_check", job.attemptedAt() != null),
          Sql.param("finalized_at", database.timestamp(finalizedAt)),
          Sql.param("finalized_at_do_update", finalizedAt != null),
          Sql.param("id", job.id()),
          Sql.param("metadata_do_merge", mergesMetadata()),
          Sql.param("metadata_updates", Json.encode(metadataUpdates)),
          Sql.param("now", now),
          Sql.param("scheduled_at", database.timestamp(scheduledAt)),
          Sql.param("scheduled_at_do_update", scheduledAt != null),
          Sql.param("state", state.value())
        };
    for (var query : List.of("JobSetStateIfRunning", "JobSetMetadataIfNotRunning"))
      try (var statement = Sql.prepareNamed(connection, Sql.query(database, query), params);
          var rows = statement.executeQuery()) {
        if (rows.next()) return river.readPartial(rows);
      }
    return null;
  }

  private static Sql.Param array(
      Database database,
      String name,
      String type,
      List<JobSetState> updates,
      Function<JobSetState, Object> value) {
    var values = new ArrayList<Object>(updates.size());
    for (var update : updates) values.add(value.apply(update));
    return Sql.param(name, database.array(type, values));
  }
}
