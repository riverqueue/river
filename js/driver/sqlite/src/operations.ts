import type { DatabaseSync, StatementSync } from "node:sqlite";
import type {
  JobClaimParams,
  JobClaimResult,
  JobCompletionCommand,
  JobCompletionResult,
  JobDeleteManyParams,
  JobListParams,
  JobUpdateParams,
  RuntimeLog,
} from "riverqueue/unstable-driver";
import type { JobListCursorValue } from "riverqueue/unstable-driver";
import {
  jobCompletionKey,
  jobListCursorValue,
  jobListKeyset,
  jobListKeysetSql,
} from "riverqueue/unstable-driver";
import type { JsonObject, JsonValue, RiverError } from "riverqueue";
import { isExactJsonNumber } from "riverqueue";

import {
  JOB_COLUMNS,
  invalidJsonSql,
  nullableBytes,
  decodeJobRow,
  decodeJobRowPartial,
  encodeJson,
  parseSqliteTimestamp,
  sqliteTimestamp,
  sqliteTimestampOrNull,
  validateInt64,
  validateName,
  validateSmallInteger,
} from "./codecs.js";
import { invalidInputError, invalidRowError } from "./errors.js";
import type {
  SqliteCleanupJobsParams,
  SqliteJobRow,
  SqliteJobState,
  SqliteLeader,
  SqliteNotification,
  SqliteRescueJobParams,
  SqliteScheduleResult,
} from "./types.js";

const JOB_STATES: readonly SqliteJobState[] = [
  "available",
  "cancelled",
  "completed",
  "discarded",
  "pending",
  "retryable",
  "running",
  "scheduled",
];

/** `attempted_by` keeps at most this many client IDs, like Go. */
const MAX_ATTEMPTED_BY = 100;

/**
 * SQL that appends the attempt error bound as `parameter` to `errors` like
 * Go's statements: SQL `NULL` starts a new array, and any other value that
 * isn't an array (another tool may have written one) is kept, wrapped in an
 * array, as a string when it isn't valid JSON (in hex if it's a blob).
 */
function appendErrorSql(parameter: string): string {
  return `CASE
  WHEN ${invalidJsonSql("errors")}
  THEN jsonb(json_array(
    CASE typeof(errors) WHEN 'blob' THEN hex(errors) ELSE errors END,
    json(${parameter})
  ))
  WHEN coalesce(json_type(errors), 'array') <> 'array'
  THEN jsonb(json_array(json(errors), json(${parameter})))
  ELSE jsonb(json_insert(json(coalesce(errors, jsonb('[]'))), '$[#]', json(${parameter})))
END`;
}

/**
 * `metadata` for metadata filters: SQL `NULL`, which matches no filter, when
 * it isn't valid JSON.
 */
const PREFILTER_METADATA_SQL = `(CASE WHEN ${invalidJsonSql("metadata")} THEN NULL ELSE metadata END)`;

/** SQL that is true when `metadata` can be read as JSON. */
const VALID_METADATA_SQL = `NOT ${invalidJsonSql("metadata")}`;

/**
 * Replace whole top-level values, including JSON null, like Postgres's `||`:
 * Go's `metadata_merge.sql`. The updates are bound as
 * `@metadata_merge_updates`, whose JSON never passes through JavaScript again,
 * so booleans and numeric tokens are kept.
 */
const MERGE_METADATA_SQL = `(WITH RECURSIVE
    original(doc) AS (
        SELECT CASE WHEN typeof(metadata) = 'text' AND NOT json_valid(metadata)
                    THEN '{}' ELSE metadata END
    ),
    updates AS MATERIALIZED (
        SELECT row_number() OVER () AS num, fullkey AS path,
               @metadata_merge_updates -> fullkey AS value
        FROM json_each(@metadata_merge_updates)
    ),
    merged(num, doc) AS (
        SELECT 0, doc FROM original
        UNION ALL
        SELECT updates.num, jsonb_set(merged.doc, updates.path, jsonb(updates.value))
        FROM merged JOIN updates ON updates.num = merged.num + 1
    )
    SELECT CASE json_type(original.doc)
        WHEN 'object' THEN merged.doc
        WHEN 'array' THEN jsonb(json_insert(json(original.doc), '$[#]', json(@metadata_merge_updates)))
        ELSE jsonb_array(json(original.doc), jsonb(@metadata_merge_updates))
    END
    FROM original, merged WHERE num = (SELECT count(*) FROM updates))`;

/**
 * SQL that is true when a retried, snoozed, or interrupted job was cancelled
 * while it ran, so that it's cancelled instead. As in Go, a present
 * `cancel_attempted_at` key counts even when its value is JSON null (`->`
 * yields the text 'null', not SQL NULL), and metadata that isn't valid JSON
 * counts as not having one.
 */
const SHOULD_CANCEL_SQL = `((@state = 'available' OR @state = 'retryable' OR @state = 'scheduled')
  AND (CASE WHEN ${VALID_METADATA_SQL} THEN metadata -> 'cancel_attempted_at' END) IS NOT NULL)`;

/**
 * SQL that is true while a job is still on the attempt a completion is for,
 * so that a job that's since been claimed again is left alone.
 */
const EXPECTED_ATTEMPT_SQL = `(NOT cast(@expected_attempt_do_check AS boolean) OR attempt = @expected_attempt)
  AND (NOT cast(@expected_attempted_at_do_check AS boolean) OR attempted_at = cast(@expected_attempted_at AS text))`;

/** Go's `JobSetStateIfRunning`. */
const JOB_SET_STATE_IF_RUNNING_SQL = `
UPDATE river_job
SET
  attempt = CASE WHEN NOT ${SHOULD_CANCEL_SQL} AND cast(@attempt_do_update AS boolean)
    THEN @attempt
    ELSE attempt END,
  errors = CASE WHEN cast(@errors_do_update AS boolean)
    THEN ${appendErrorSql("@error")}
    ELSE errors END,
  finalized_at = CASE WHEN ${SHOULD_CANCEL_SQL}
    THEN datetime('now', 'subsec')
    WHEN cast(@finalized_at_do_update AS boolean)
    THEN cast(@finalized_at AS text)
    ELSE finalized_at END,
  metadata = CASE WHEN cast(@metadata_do_merge AS boolean) AND ${VALID_METADATA_SQL}
    THEN ${MERGE_METADATA_SQL}
    ELSE metadata END,
  scheduled_at = CASE WHEN NOT ${SHOULD_CANCEL_SQL} AND cast(@scheduled_at_do_update AS boolean)
    THEN cast(@scheduled_at AS text)
    ELSE scheduled_at END,
  state = CASE WHEN ${SHOULD_CANCEL_SQL}
    THEN 'cancelled'
    ELSE @state END
WHERE id = @id
  AND state = 'running'
  AND ${EXPECTED_ATTEMPT_SQL}
RETURNING ${JOB_COLUMNS}`;

/**
 * Go's `JobSetMetadataIfNotRunning`, which returns the job even if unchanged.
 * It also checks `@metadata_do_merge`, because merging an empty object would
 * still add it to metadata that isn't an object.
 */
const JOB_SET_METADATA_IF_NOT_RUNNING_SQL = `
UPDATE river_job
SET metadata = CASE WHEN state != 'running'
    AND cast(@metadata_do_merge AS boolean)
    AND ${EXPECTED_ATTEMPT_SQL}
    AND ${VALID_METADATA_SQL}
  THEN ${MERGE_METADATA_SQL}
  ELSE metadata END
WHERE id = @id
RETURNING ${JOB_COLUMNS}`;

/**
 * Append the bound client ID to `attempted_by`, keeping the newest
 * `MAX_ATTEMPTED_BY - 1` (bound first) existing entries. Matches Go's
 * statement, except that a non-array value (Go may write JSON `null`) starts a
 * fresh array instead of producing `[null, id]`. A value that isn't valid JSON
 * is left in place, as Go does with text.
 */
const ATTEMPTED_BY_APPEND_SQL = `CASE WHEN ${invalidJsonSql("attempted_by")}
THEN attempted_by
ELSE jsonb(json_insert(
  coalesce((
    SELECT jsonb_group_array(value)
    FROM (
      SELECT value FROM (
        SELECT key, value
        FROM json_each(
          CASE WHEN ${invalidJsonSql("attempted_by")} THEN jsonb('[]')
            WHEN json_type(attempted_by) IS 'array' THEN attempted_by
            ELSE jsonb('[]') END
        )
        ORDER BY key DESC
        LIMIT ?
      ) ORDER BY key ASC
    )
  ), jsonb('[]')),
  '$[#]', ?
)) END`;

/** Atomically claim due work in River priority order. */
export function claimJobs(
  database: DatabaseSync,
  params: JobClaimParams
): JobClaimResult {
  validateName(params.attemptedBy, "attemptedBy");
  for (const kind of params.kinds) validateName(kind, "kinds");
  const jobs: SqliteJobRow[] = [];
  const decodeErrors = new Map<bigint, Error>();
  const queueNames = new Set<string>();
  for (const queue of params.queues) {
    validateName(queue.name, "queues.name");
    if (queueNames.has(queue.name)) {
      throw invalidInput("queues", "must contain each queue once");
    }
    queueNames.add(queue.name);
    const limit = validateSmallInteger(queue.limit, "queues.limit", 0, 10_000);
    if (limit === 0) continue;
    const values: (number | string)[] = [
      MAX_ATTEMPTED_BY - 1,
      params.attemptedBy,
      queue.name,
    ];
    let kindFilter = "";
    if (params.kinds.length > 0) {
      kindFilter = ` AND kind IN (${placeholders(params.kinds.length)})`;
      values.push(...params.kinds);
    }
    values.push(limit);
    const rows = resultStatement(
      database,
      `
      UPDATE river_job
      SET
        attempt = attempt + 1,
        attempted_at = datetime('now', 'subsec'),
        attempted_by = ${ATTEMPTED_BY_APPEND_SQL},
        state = 'running'
      WHERE id IN (
        SELECT river_job.id
        FROM river_job
        WHERE queue = ?
          AND scheduled_at <= datetime('now', 'subsec')
          AND state = 'available'
          ${kindFilter}
          AND NOT EXISTS (
            SELECT 1 FROM river_queue
            WHERE river_queue.name = river_job.queue
              AND river_queue.paused_at IS NOT NULL
          )
        ORDER BY priority ASC, scheduled_at ASC, id ASC
        LIMIT ?
      )
      RETURNING ${JOB_COLUMNS}
      `
    ).all(...values);
    // The claim has moved every row to `running`, so a row that can't be
    // decoded is returned with its error, in its place in claim order, for
    // the runtime to fail rather than failing, and rolling back, the whole
    // claim.
    const decoded = rows.map(decodeJobRowPartial);
    jobs.push(...decoded.map(({ job }) => job).sort(compareClaimedJobs));
    for (const { error, job } of decoded) {
      if (error !== undefined) decodeErrors.set(job.id, error);
    }
  }
  return decodeErrors.size === 0 ? { jobs } : { decodeErrors, jobs };
}

/**
 * Read claimed jobs by ID, in the order of `ids`, decoding each as a claim
 * does. Rejects when an ID repeats or has no row.
 */
export function loadClaimedJobs(
  database: DatabaseSync,
  ids: readonly bigint[]
): JobClaimResult {
  const unique = new Set<bigint>();
  for (const id of ids) {
    validateInt64(id, "ids");
    if (id <= 0n) throw invalidInput("ids", "must be positive");
    if (unique.has(id)) throw invalidInput("ids", `repeat job ${id}`);
    unique.add(id);
  }
  const jobs: SqliteJobRow[] = [];
  const decodeErrors = new Map<bigint, Error>();
  if (ids.length === 0) return { jobs };
  const rows = resultStatement(
    database,
    `SELECT ${JOB_COLUMNS} FROM river_job
     WHERE id IN (SELECT value FROM json_each(?))`
  ).all(`[${ids.map((id) => id.toString(10)).join(",")}]`);
  const byId = new Map<bigint, ReturnType<typeof decodeJobRowPartial>>();
  for (const row of rows) {
    const decoded = decodeJobRowPartial(row);
    byId.set(decoded.job.id, decoded);
  }
  for (const id of ids) {
    const decoded = byId.get(id);
    if (decoded === undefined) {
      throw invalidRowError("load_claimed", `claimed job ${id} has no row`);
    }
    jobs.push(decoded.job);
    if (decoded.error !== undefined) decodeErrors.set(id, decoded.error);
  }
  return decodeErrors.size === 0 ? { jobs } : { decodeErrors, jobs };
}

/**
 * Persist worker outcomes, one job at a time: Go's `JobSetStateIfRunningMany`
 * for SQLite. Every job that still exists is returned, whether or not it was
 * updated. A job that has left `running` only has metadata merged, and a job
 * on another attempt isn't changed.
 */
export function completeJobs(
  database: DatabaseSync,
  items: readonly JobCompletionCommand[]
): readonly JobCompletionResult[] {
  const setState = resultStatement(database, JOB_SET_STATE_IF_RUNNING_SQL);
  const setMetadata = resultStatement(
    database,
    JOB_SET_METADATA_IF_NOT_RUNNING_SQL
  );
  return items.map((item) => {
    validateInt64(item.id, "id");
    // SQLite stores attempts as unbounded integers; accept whatever a claim
    // could have produced.
    validateSmallInteger(item.attempt, "attempt", 1, Number.MAX_SAFE_INTEGER);
    validateName(item.attemptedBy, "attemptedBy");
    validateCompletionTiming(item);
    const transition = completionTransition(item);
    const metadataUpdates = {
      ...(item.metadata ?? {}),
      ...(item.outputSet ? { output: item.output } : {}),
    };
    const attemptedAt = sqliteTimestampOrNull(item.attemptedAt);
    // Names keep their prefix because a caller's connection may not allow bare
    // ones.
    const target = {
      "@expected_attempt": item.attempt,
      "@expected_attempt_do_check": 1,
      "@expected_attempted_at": attemptedAt,
      "@expected_attempted_at_do_check": attemptedAt === null ? 0 : 1,
      "@id": item.id,
      "@metadata_do_merge": Object.keys(metadataUpdates).length === 0 ? 0 : 1,
      "@metadata_merge_updates": encodeJson(metadataUpdates, "metadata"),
    };
    const raw =
      setState.get({
        ...target,
        "@attempt": transition.nextAttempt,
        "@attempt_do_update": transition.nextAttempt === null ? 0 : 1,
        "@error":
          item.error === null
            ? "{}"
            : encodeJson(
                {
                  at: item.error.at.toString(),
                  attempt: item.attempt,
                  error: item.error.error,
                  trace: item.error.trace,
                },
                "error"
              ),
        "@errors_do_update": item.error === null ? 0 : 1,
        "@finalized_at": sqliteTimestampOrNull(transition.finalizedAt),
        "@finalized_at_do_update": transition.finalizedAt === null ? 0 : 1,
        "@scheduled_at": sqliteTimestampOrNull(transition.scheduledAt),
        "@scheduled_at_do_update": transition.scheduledAt === null ? 0 : 1,
        "@state": transition.state,
      }) ?? setMetadata.get(target);
    return {
      // A row that can't be fully decoded is still returned, with those
      // fields empty, so it can't roll back the rest of the batch.
      job: raw === undefined ? null : decodeJobRowPartial(raw).job,
      key: jobCompletionKey(item),
    };
  });
}

/**
 * List jobs with safe filters and stable keyset ordering. A metadata filter
 * scans in pages with {@link listJobsMetadataPage} instead, so the event
 * loop runs between them.
 */
export function listJobs(
  database: DatabaseSync,
  params: JobListParams & { readonly metadata: null }
): readonly SqliteJobRow[] {
  const limit = validateSmallInteger(params.limit, "limit", 0, 10_000);
  if (limit === 0) return [];
  return listJobPage(database, params);
}

/** Rows scanned per page of a metadata-filtered job list. */
const METADATA_LIST_PAGE_SIZE = 1_000;

/**
 * Scan one bounded page of a metadata-filtered job list.
 *
 * SQLite has no JSON containment operator, so metadata filtering happens in
 * JavaScript after a conservative SQL prefilter. Returns up to `params.limit`
 * matches from at most one page of candidates, and the cursor to continue
 * from, or `null` when the scan is complete. Callers yield to the event
 * loop between pages so a sparse match never blocks it for a whole scan.
 */
export function listJobsMetadataPage(
  database: DatabaseSync,
  params: JobListParams
): {
  readonly jobs: readonly SqliteJobRow[];
  readonly next: JobListCursorValue | null;
} {
  const limit = validateSmallInteger(params.limit, "limit", 0, 10_000);
  const metadata = params.metadata;
  if (limit === 0 || metadata === null) {
    return {
      jobs: limit === 0 ? [] : listJobPage(database, params),
      next: null,
    };
  }
  // The prefilter is selected as a flag rather than filtered on, so the
  // statement reads at most one page of rows however sparse the matches are.
  const prefilter = metadataPrefilter(metadata);
  const query = jobListQuery(
    { ...params, limit: METADATA_LIST_PAGE_SIZE, metadata: null },
    {
      sql: `, CASE WHEN true${prefilter.sql} THEN 1 ELSE 0 END AS river_metadata_prefilter`,
      values: prefilter.values,
    }
  );
  const rows = resultStatement(database, query.sql).all(...query.values);
  const jobs: SqliteJobRow[] = [];
  for (const raw of rows) {
    if (raw.river_metadata_prefilter !== 1n) continue;
    const row = decodeJobRowPartial(raw).job;
    if (!jsonContains(row.metadata, metadata)) continue;
    jobs.push(row);
    if (jobs.length === limit) {
      return { jobs, next: jobListCursorValue(row, params) };
    }
  }
  const last = rows.at(-1);
  return {
    jobs,
    next:
      rows.length < METADATA_LIST_PAGE_SIZE || last === undefined
        ? null
        : jobListCursorValue(decodeJobRowPartial(last).job, params),
  };
}

function listJobPage(
  database: DatabaseSync,
  params: JobListParams
): readonly SqliteJobRow[] {
  const query = jobListQuery(params);
  // Like Go, list rows another engine wrote that River can't fully read,
  // with the fields it can't decode left empty.
  return resultStatement(database, query.sql)
    .all(...query.values)
    .map((raw) => decodeJobRowPartial(raw).job);
}

/**
 * Build a job list statement. `select` adds columns after the job's own,
 * with their parameters bound first.
 */
function jobListQuery(
  params: JobListParams,
  select: {
    readonly sql: string;
    readonly values: readonly (bigint | string)[];
  } = {
    sql: "",
    values: [],
  }
): {
  readonly sql: string;
  readonly values: readonly (bigint | number | string | Uint8Array | null)[];
} {
  const limit = params.limit;
  const direction = params.sortDirection;
  const orderBy = params.sortField;
  const states = params.states;
  if (!["asc", "desc"].includes(direction)) {
    throw invalidInput("direction", "must be asc or desc");
  }
  if (!["finalizedAt", "id", "scheduledAt", "time"].includes(orderBy)) {
    throw invalidInput("orderBy", "unknown ordering field");
  }
  if (
    orderBy === "finalizedAt" &&
    (states.length === 0 ||
      states.some(
        (state) =>
          state !== "cancelled" &&
          state !== "completed" &&
          state !== "discarded"
      ))
  ) {
    throw invalidInput(
      "orderBy",
      "finalized_at requires only terminal state filters"
    );
  }
  if (params.after !== null) validateInt64(params.after.id, "after.id");
  const values: (bigint | number | string | Uint8Array | null)[] = [
    ...select.values,
  ];
  const keyset = jobListKeysetSql(jobListKeyset(params), (value) => {
    values.push(typeof value === "bigint" ? value : sqliteTimestamp(value));
    return "?";
  });
  let sql = `SELECT ${JOB_COLUMNS}${select.sql} FROM river_job WHERE true`;
  if (keyset.after !== null) sql += ` AND ${keyset.after}`;
  sql = addJobFilters(sql, values, params);
  for (const tag of params.tagsAll) {
    sql += " AND EXISTS (SELECT 1 FROM json_each(json(tags)) WHERE value = ?)";
    values.push(tag);
  }
  if (params.tagsAny.length > 0) {
    sql += ` AND EXISTS (SELECT 1 FROM json_each(json(tags)) WHERE value IN (${placeholders(
      params.tagsAny.length
    )}))`;
    values.push(...params.tagsAny);
  }
  sql += ` ORDER BY ${keyset.orderBy} LIMIT ?`;
  values.push(limit);
  return { sql, values };
}

/** The filters that a list and a bulk delete have in common. */
function addJobFilters(
  sql: string,
  values: (bigint | number | string | Uint8Array | null)[],
  params: Pick<
    JobListParams,
    "ids" | "kinds" | "priorities" | "queues" | "states"
  >
): string {
  sql = addInFilter(sql, values, "id", params.ids, (value) =>
    validateInt64(value, "ids")
  );
  sql = addInFilter(sql, values, "kind", params.kinds, (value) =>
    validateName(value, "kinds")
  );
  sql = addInFilter(sql, values, "priority", params.priorities, (value) =>
    validateSmallInteger(value, "priorities", 1, 4)
  );
  sql = addInFilter(sql, values, "queue", params.queues, (value) =>
    validateName(value, "queues")
  );
  return addInFilter(sql, values, "state", params.states, (value) =>
    validateState(value, "states")
  );
}

/** Delete up to `params.limit` jobs that aren't running, by ID. */
export function deleteJobs(
  database: DatabaseSync,
  params: JobDeleteManyParams
): readonly SqliteJobRow[] {
  const values: (bigint | number | string | Uint8Array | null)[] = [];
  const sql = addJobFilters(
    "SELECT id FROM river_job WHERE state != 'running'",
    values,
    params
  );
  // `RETURNING` has no order of its own.
  return resultStatement(
    database,
    `DELETE FROM river_job
     WHERE id IN (${sql} ORDER BY id ASC LIMIT ?)
     RETURNING ${JOB_COLUMNS}`
  )
    .all(...values, params.limit)
    .map((raw) => decodeJobRowPartial(raw).job)
    .sort((left, right) => (left.id < right.id ? -1 : 1));
}

function jsonContains(actual: JsonValue, expected: JsonValue): boolean {
  if (expected === null || typeof expected !== "object") {
    return actual === expected;
  }
  if (Array.isArray(expected)) {
    if (!Array.isArray(actual)) return false;
    return expected.every((expectedItem) =>
      actual.some((actualItem) => jsonContains(actualItem, expectedItem))
    );
  }
  if (actual === null || typeof actual !== "object" || Array.isArray(actual)) {
    return false;
  }
  return Object.entries(expected as JsonObject).every(
    ([key, value]) =>
      Object.hasOwn(actual, key) &&
      jsonContains((actual as JsonObject)[key] as JsonValue, value)
  );
}

/**
 * Merge metadata and set output on a job, replacing whole top-level values
 * like the Postgres driver.
 */
export function updateJob(
  database: DatabaseSync,
  id: bigint,
  params: JobUpdateParams
): SqliteJobRow | null {
  validateInt64(id, "id");
  const metadataPatch = Object.create(null) as JsonObject;
  for (const [key, value] of Object.entries(params.metadata ?? {})) {
    metadataPatch[key] = value;
  }
  if (Object.hasOwn(params, "output")) {
    metadataPatch.output = params.output as JsonValue;
  }
  const hasMetadataPatch = Object.keys(metadataPatch).length > 0;
  const attempt = params.expectedAttempt?.attempt ?? null;
  const attemptedAt = sqliteTimestampOrNull(
    params.expectedAttempt?.attemptedAt
  );
  const raw = resultStatement(
    database,
    `UPDATE river_job SET
       metadata = CASE
         WHEN ? THEN ${MERGE_METADATA_SQL} ELSE metadata END
     WHERE id = ?
       AND (? IS NULL OR attempt = ?)
       AND (? IS NULL OR attempted_at = ?)
     RETURNING ${JOB_COLUMNS}`
  ).get(
    { "@metadata_merge_updates": encodeJson(metadataPatch, "metadata") },
    hasMetadataPatch ? 1 : 0,
    id,
    attempt,
    attempt,
    attemptedAt,
    attemptedAt
  );
  return raw === undefined ? null : decodeJobRow(raw);
}

/** The names among `names` of indexes that exist. */
export function existingIndexes(
  database: DatabaseSync,
  names: readonly string[]
): ReadonlySet<unknown> {
  const rows = resultStatement(
    database,
    `SELECT name FROM sqlite_master
     WHERE type = 'index' AND name IN (SELECT value FROM json_each(?))`
  ).all(JSON.stringify(names));
  return new Set(rows.map((row) => row.name));
}

/**
 * Fetch stuck running jobs in deterministic rescue order. Jobs that can't be
 * read are logged to `log` and left out, so that they can't keep the rescuer
 * from recovering the others.
 */
export function stuckJobs(
  database: DatabaseSync,
  params: {
    afterId?: bigint;
    attemptedBefore: Temporal.Instant;
    limit?: number;
  },
  log?: RuntimeLog
): readonly SqliteJobRow[] {
  let afterId = validateInt64(params.afterId ?? 0n, "afterId");
  const limit = validateSmallInteger(params.limit ?? 100, "limit", 0, 10_000);
  const statement = resultStatement(
    database,
    `SELECT ${JOB_COLUMNS} FROM river_job
     WHERE state = 'running' AND id > ? AND attempted_at < ?
     ORDER BY id ASC LIMIT ?`
  );
  const horizon = sqliteTimestamp(params.attemptedBefore);
  const jobs: SqliteJobRow[] = [];
  // Skipped jobs are made up for with later ones, because the rescuer takes a
  // page with fewer jobs than the limit for the last one.
  while (jobs.length < limit) {
    const wanted = limit - jobs.length;
    const rows = statement.all(afterId, horizon, wanted);
    for (const raw of rows) {
      afterId = raw.id as bigint;
      try {
        // Fields that can't be decoded are left empty.
        jobs.push(decodeJobRowPartial(raw).job);
      } catch (error: unknown) {
        log?.error("River skipped a stuck job that it can't read", {
          error: error instanceof Error ? error.message : String(error),
          jobId: String(raw.id),
        });
      }
    }
    if (rows.length < wanted) break;
  }
  return jobs;
}

/**
 * Rescue selected stuck jobs with the same semantics as Go and Rust.
 *
 * Only jobs that are still `running` with `attempted_at` strictly before the
 * horizon the rescuer selected them with are updated. A job that completed,
 * was released, or was claimed again after the rescuer read it is left
 * untouched, including its errors, metadata, and timestamps.
 */
export function rescueJobs(
  database: DatabaseSync,
  items: readonly SqliteRescueJobParams[],
  attemptedBefore: Temporal.Instant
): readonly SqliteJobRow[] {
  const horizon = sqliteTimestamp(attemptedBefore);
  const statement = resultStatement(
    database,
    `
    UPDATE river_job SET
      errors = ${appendErrorSql("?")},
      finalized_at = ?,
      scheduled_at = ?,
      metadata = CASE WHEN NOT ${VALID_METADATA_SQL} THEN metadata ELSE jsonb_set(
        metadata, '$."river:rescue_count"',
        coalesce(
          CASE json_type(metadata, '$."river:rescue_count"')
            WHEN 'integer' THEN json_extract(metadata, '$."river:rescue_count"')
            WHEN 'real' THEN json_extract(metadata, '$."river:rescue_count"')
          END, 0
        ) + 1
      ) END,
      state = ?
    WHERE id = ?
      AND state = 'running'
      AND attempted_at < ?
    RETURNING ${JOB_COLUMNS}
    `
  );
  const rows: SqliteJobRow[] = [];
  for (const item of items) {
    validateInt64(item.id, "id");
    const error = encodeJson(
      {
        at: item.error.at.toString(),
        attempt: item.error.attempt,
        error: item.error.error,
        trace: item.error.trace,
      },
      "error"
    );
    const raw = statement.get(
      error,
      error,
      error,
      sqliteTimestampOrNull(item.finalizedAt),
      sqliteTimestamp(item.scheduledAt),
      item.state,
      item.id,
      horizon
    );
    if (raw !== undefined) rows.push(decodeJobRowPartial(raw).job);
  }
  return rows;
}

/** Delete a bounded set of terminal jobs past their retention horizons. */
export function cleanupJobs(
  database: DatabaseSync,
  params: SqliteCleanupJobsParams
): number {
  const limit = validateSmallInteger(params.limit ?? 1_000, "limit", 0, 10_000);
  const queuesExcluded = (params.queuesExcluded ?? []).map((queue) =>
    validateName(queue, "queuesExcluded")
  );
  const queuesIncluded =
    params.queuesIncluded === undefined || params.queuesIncluded === null
      ? null
      : params.queuesIncluded.map((queue) =>
          validateName(queue, "queuesIncluded")
        );
  // An empty inclusion list matches no queues, unlike an absent one.
  if (limit === 0 || queuesIncluded?.length === 0) return 0;
  const cancelledBefore = sqliteTimestampOrNull(params.cancelledBefore);
  const completedBefore = sqliteTimestampOrNull(params.completedBefore);
  const discardedBefore = sqliteTimestampOrNull(params.discardedBefore);
  const values: (null | number | string)[] = [
    cancelledBefore,
    cancelledBefore,
    completedBefore,
    completedBefore,
    discardedBefore,
    discardedBefore,
  ];
  let sql = `
    DELETE FROM river_job WHERE id IN (
      SELECT id FROM river_job WHERE (
        (? IS NOT NULL AND state = 'cancelled' AND finalized_at < ?)
        OR (? IS NOT NULL AND state = 'completed' AND finalized_at < ?)
        OR (? IS NOT NULL AND state = 'discarded' AND finalized_at < ?)
      )`;
  // Queue filters apply inside the limited subquery, so retained jobs never
  // use up a batch.
  if (queuesExcluded.length > 0) {
    sql += ` AND queue NOT IN (${placeholders(queuesExcluded.length)})`;
    values.push(...queuesExcluded);
  }
  if (queuesIncluded !== null) {
    sql += ` AND queue IN (${placeholders(queuesIncluded.length)})`;
    values.push(...queuesIncluded);
  }
  for (const key of params.metadataExclusions ?? []) {
    sql += " AND json_extract(metadata, ?) IS NULL";
    values.push(jsonPathForKey(key));
  }
  sql += " ORDER BY id ASC LIMIT ?)";
  values.push(limit);
  return Number(resultStatement(database, sql).run(...values).changes);
}

/** Make due retryable/scheduled jobs available, discarding unique collisions. */
export function scheduleJobs(
  database: DatabaseSync,
  params: {
    limit?: number;
    now?: Temporal.Instant;
    scheduledAtHorizon?: Temporal.Instant;
  }
): readonly SqliteScheduleResult[] {
  const limit = validateSmallInteger(params.limit ?? 1_000, "limit", 0, 10_000);
  if (limit === 0) return [];
  const now = sqliteTimestampOrNull(params.now);
  const scheduledAtHorizon =
    sqliteTimestampOrNull(params.scheduledAtHorizon) ?? now;
  const candidates = resultStatement(
    database,
    // Only the columns scheduling needs, so a job with a JSON column that
    // isn't valid JSON can't fail the scheduler, as in Go.
    `SELECT id, unique_key FROM river_job
     WHERE state IN ('retryable', 'scheduled') AND scheduled_at <= coalesce(?, datetime('now', 'subsec'))
     ORDER BY priority ASC, scheduled_at ASC, id ASC LIMIT ?`
  )
    .all(scheduledAtHorizon, limit)
    .map((raw) => ({
      id: validateInt64(raw.id as bigint, "id"),
      uniqueKey: nullableBytes(raw.unique_key, "unique_key"),
    }));
  const available: bigint[] = [];
  const discarded: bigint[] = [];
  const results = new Map<bigint, SqliteScheduleResult>();
  // A row that can't be fully decoded is still scheduled and returned with
  // those fields empty.
  const add = (
    raw: Record<string, unknown>,
    conflictDiscarded: boolean
  ): void => {
    const { job } = decodeJobRowPartial(raw);
    results.set(job.id, { conflictDiscarded, job });
  };
  const setAvailable = (ids: readonly bigint[]): void => {
    for (const raw of resultStatement(
      database,
      `UPDATE river_job SET state = 'available'
       WHERE id IN (SELECT value FROM json_each(?))
       RETURNING ${JOB_COLUMNS}`
    ).all(`[${ids.join(",")}]`)) {
      add(raw, false);
    }
  };
  for (const { id, uniqueKey } of candidates) {
    if (uniqueKey === null) {
      available.push(id);
      continue;
    }
    const collision = resultStatement(
      database,
      `SELECT id FROM river_job
       WHERE id != ? AND unique_key = ? AND unique_states IS NOT NULL
         AND CASE state
           WHEN 'available' THEN unique_states & (1 << 0)
           WHEN 'cancelled' THEN unique_states & (1 << 1)
           WHEN 'completed' THEN unique_states & (1 << 2)
           WHEN 'discarded' THEN unique_states & (1 << 3)
           WHEN 'pending' THEN unique_states & (1 << 4)
           WHEN 'retryable' THEN unique_states & (1 << 5)
           WHEN 'running' THEN unique_states & (1 << 6)
           WHEN 'scheduled' THEN unique_states & (1 << 7)
           ELSE 0 END >= 1`
    ).get(id, uniqueKey);
    if (collision !== undefined) {
      discarded.push(id);
    } else {
      // Immediately, so that a later job with the same key collides with it.
      setAvailable([id]);
    }
  }
  if (discarded.length > 0) {
    // Clear the discarded bit of unique_states, which would otherwise make a
    // discarded job claim its key again and conflict with the job that holds the
    // unique slot. The key and its other states are kept so that the job is still
    // unique if it's retried.
    for (const raw of resultStatement(
      database,
      `UPDATE river_job SET
         metadata = CASE WHEN ${VALID_METADATA_SQL}
           THEN jsonb_patch(
             json(metadata),
             json('{"unique_key_conflict":"scheduler_discarded"}')
           )
           ELSE metadata END,
         finalized_at = coalesce(?, datetime('now', 'subsec')), state = 'discarded',
         unique_states = unique_states & ~(1 << 3)
       WHERE id IN (SELECT value FROM json_each(?))
       RETURNING ${JOB_COLUMNS}`
    ).all(now, `[${discarded.join(",")}]`)) {
      add(raw, true);
    }
  }
  if (available.length > 0) setAvailable(available);
  return candidates.flatMap(({ id }) => results.get(id) ?? []);
}

/** A number of milliseconds as a SQLite date modifier. */
function ttlModifier(ttlMs: number): string {
  return `${(ttlMs / 1_000).toFixed(3)} seconds`;
}

/** Attempt to acquire the portable singleton leader after expiring old terms. */
export function leaderAttemptElect(
  database: DatabaseSync,
  params: { leaderId: string; now?: Temporal.Instant | null; ttlMs: number }
): SqliteLeader | null {
  validateName(params.leaderId, "leaderId");
  const ttlMs = validateSmallInteger(params.ttlMs, "ttlMs", 1, 2_147_483_647);
  const now = sqliteTimestampOrNull(params.now);
  resultStatement(
    database,
    `DELETE FROM river_leader
     WHERE expires_at < coalesce(?, datetime('now', 'subsec'))`
  ).run(now);
  const raw = resultStatement(
    database,
    `INSERT INTO river_leader (leader_id, elected_at, expires_at)
     VALUES (
       ?,
       coalesce(?, datetime('now', 'subsec')),
       datetime(coalesce(?, datetime('now', 'subsec')), 'subsec', ?)
     ) ON CONFLICT (name) DO NOTHING
     RETURNING elected_at, expires_at, leader_id`
  ).get(params.leaderId, now, now, ttlModifier(ttlMs));
  return raw === undefined ? null : decodeLeader(raw);
}

/** Renew exactly the still-current, unexpired leadership term. */
export function leaderAttemptReelect(
  database: DatabaseSync,
  leader: SqliteLeader,
  params: { now?: Temporal.Instant | null; ttlMs: number }
): SqliteLeader | null {
  validateName(leader.leaderId, "leaderId");
  const ttlMs = validateSmallInteger(params.ttlMs, "ttlMs", 1, 2_147_483_647);
  const now = sqliteTimestampOrNull(params.now);
  const raw = resultStatement(
    database,
    // Compare terms as instants, like Go, so equal times written in another
    // engine's text format (for example without milliseconds) still match.
    `UPDATE river_leader SET expires_at = datetime(coalesce(?, datetime('now', 'subsec')), 'subsec', ?)
     WHERE unixepoch(elected_at, 'subsec') = unixepoch(?, 'subsec')
       AND expires_at >= coalesce(?, datetime('now', 'subsec')) AND leader_id = ?
     RETURNING elected_at, expires_at, leader_id`
  ).get(
    now,
    ttlModifier(ttlMs),
    sqliteTimestamp(leader.electedAt),
    now,
    leader.leaderId
  );
  return raw === undefined ? null : decodeLeader(raw);
}

/** Read the singleton elected leader, including an expired term for diagnostics. */
export function leaderGet(database: DatabaseSync): SqliteLeader | null {
  const raw = resultStatement(
    database,
    "SELECT elected_at, expires_at, leader_id FROM river_leader LIMIT 1"
  ).get();
  return raw === undefined ? null : decodeLeader(raw);
}

/** Resign only the exact fenced leadership term. */
export function leaderResign(
  database: DatabaseSync,
  leader: Pick<SqliteLeader, "electedAt" | "leaderId">
): boolean {
  const result = resultStatement(
    database,
    `DELETE FROM river_leader
     WHERE unixepoch(elected_at, 'subsec') = unixepoch(?, 'subsec')
       AND leader_id = ?`
  ).run(sqliteTimestamp(leader.electedAt), leader.leaderId);
  return Number(result.changes) > 0;
}

/**
 * Read durable notifications after an exact outbox ID, in ID order. Like Go's
 * `NotificationGetAfter`, topics are bound as one JSON array.
 */
export function notificationPoll(
  database: DatabaseSync,
  params: { afterId?: bigint; limit?: number; topics?: readonly string[] } = {}
): readonly SqliteNotification[] {
  const afterId = validateInt64(params.afterId ?? 0n, "afterId");
  const limit = validateSmallInteger(params.limit ?? 1_000, "limit", 0, 10_000);
  if (limit === 0) return [];
  const values: (bigint | number | string)[] = [afterId];
  let sql = `SELECT created_at, id, payload, topic
             FROM river_notification WHERE id > ?`;
  const topics = params.topics ?? [];
  if (topics.length > 0) {
    sql += " AND topic IN (SELECT value FROM json_each(?))";
    values.push(
      JSON.stringify(topics.map((topic) => validateName(topic, "topics")))
    );
  }
  sql += " ORDER BY id ASC LIMIT ?";
  values.push(limit);
  return resultStatement(database, sql)
    .all(...values)
    .map(decodeNotification);
}

/** Return the current durable outbox high-water ID. */
export function notificationLastId(database: DatabaseSync): bigint {
  const raw = resultStatement(
    database,
    "SELECT coalesce(max(id), 0) AS id FROM river_notification"
  ).get();
  return raw?.id as bigint;
}

/**
 * Delete up to `limit` notifications created before a horizon, oldest first,
 * like Go's `NotificationDeleteBefore`.
 */
export function notificationCleanup(
  database: DatabaseSync,
  params: { createdBefore: Temporal.Instant; limit?: number }
): number {
  const limit = validateSmallInteger(params.limit ?? 1_000, "limit", 0, 10_000);
  if (limit === 0) return 0;
  return Number(
    resultStatement(
      database,
      `DELETE FROM river_notification WHERE id IN (
         SELECT id FROM river_notification WHERE created_at < ?
         ORDER BY created_at, id
         LIMIT ?
       )`
    ).run(sqliteTimestamp(params.createdBefore), limit).changes
  );
}

/** Delete inactive queues in bounded deterministic order. */
export function queueDeleteExpired(
  database: DatabaseSync,
  params: { limit?: number; now?: Temporal.Instant | null; retentionMs: number }
): readonly string[] {
  const limit = validateSmallInteger(params.limit ?? 1_000, "limit", 0, 10_000);
  if (limit === 0) return [];
  return resultStatement(
    database,
    `DELETE FROM river_queue WHERE name IN (
       SELECT name FROM river_queue
       WHERE updated_at < datetime(
         coalesce(?, datetime('now', 'subsec')), 'subsec', '-' || ?
       )
       ORDER BY name ASC LIMIT ?
     ) RETURNING name`
  )
    .all(
      sqliteTimestampOrNull(params.now),
      `${(params.retentionMs / 1_000).toFixed(3)} seconds`,
      limit
    )
    .map((row) => row.name as string);
}

function addInFilter<T extends bigint | number | string>(
  sql: string,
  values: (bigint | number | string | Uint8Array | null)[],
  column: string,
  filter: readonly T[] | undefined,
  validate: (value: T) => bigint | number | string
): string {
  if (filter === undefined || filter.length === 0) return sql;
  sql += ` AND ${column} IN (${placeholders(filter.length)})`;
  for (const value of filter) values.push(validate(value));
  return sql;
}

function compareClaimedJobs(left: SqliteJobRow, right: SqliteJobRow): number {
  return (
    left.priority - right.priority ||
    Temporal.Instant.compare(left.scheduledAt, right.scheduledAt) ||
    (left.id < right.id ? -1 : left.id > right.id ? 1 : 0)
  );
}

/**
 * The row changes for one completion. A snooze or interruption refunds its
 * attempt like Go's `Attempt - 1` parameters; an error never does, even when
 * the near-future fast path persists it as `available`.
 */
function completionTransition(item: JobCompletionCommand): {
  finalizedAt: Temporal.Instant | null;
  nextAttempt: number | null;
  scheduledAt: Temporal.Instant | null;
  state: SqliteJobState;
} {
  switch (item.kind) {
    case "cancel":
      return {
        finalizedAt: item.finalizedAt,
        nextAttempt: null,
        scheduledAt: null,
        state: "cancelled",
      };
    case "complete":
      return {
        finalizedAt: item.finalizedAt,
        nextAttempt: null,
        scheduledAt: null,
        state: "completed",
      };
    case "discard":
      return {
        finalizedAt: item.finalizedAt,
        nextAttempt: null,
        scheduledAt: null,
        state: "discarded",
      };
    case "interrupt":
      if (item.scheduledAt === null) {
        throw invalidInput("scheduledAt", "is required for interrupt");
      }
      return {
        finalizedAt: null,
        nextAttempt: Math.max(item.attempt - 1, 0),
        scheduledAt: item.scheduledAt,
        state: "available",
      };
    case "retry":
      if (item.scheduledAt === null) {
        throw invalidInput("scheduledAt", "is required for retry");
      }
      return {
        finalizedAt: null,
        nextAttempt: null,
        scheduledAt: item.scheduledAt,
        state: item.available === true ? "available" : "retryable",
      };
    case "snooze":
      if (item.scheduledAt === null) {
        throw invalidInput("scheduledAt", "is required for snooze");
      }
      return {
        finalizedAt: null,
        nextAttempt: Math.max(item.attempt - 1, 0),
        scheduledAt: item.scheduledAt,
        state: item.available === true ? "available" : "scheduled",
      };
  }
}

function validateCompletionTiming(item: JobCompletionCommand): void {
  const terminal =
    item.kind === "cancel" ||
    item.kind === "complete" ||
    item.kind === "discard";
  if (terminal !== (item.finalizedAt !== null)) {
    throw invalidInput(
      "finalizedAt",
      terminal
        ? `is required for ${item.kind}`
        : `must be null for ${item.kind}`
    );
  }
  if (
    item.available === true &&
    item.kind !== "retry" &&
    item.kind !== "snooze"
  ) {
    throw invalidInput(
      "available",
      `the near-future fast path does not apply to ${item.kind}`
    );
  }
}

function decodeLeader(raw: Record<string, unknown>): SqliteLeader {
  if (typeof raw.leader_id !== "string") {
    throw invalidRow("leader_id", "is not text");
  }
  return {
    electedAt: parseSqliteTimestamp(raw.elected_at, "elected_at"),
    expiresAt: parseSqliteTimestamp(raw.expires_at, "expires_at"),
    leaderId: raw.leader_id,
  };
}

function decodeNotification(raw: Record<string, unknown>): SqliteNotification {
  if (
    typeof raw.id !== "bigint" ||
    typeof raw.payload !== "string" ||
    typeof raw.topic !== "string"
  ) {
    throw invalidRow("notification", "has an invalid column type");
  }
  return {
    createdAt: parseSqliteTimestamp(raw.created_at, "created_at"),
    id: raw.id,
    payload: raw.payload,
    topic: raw.topic,
  };
}

function invalidInput(field: string, message: string): RiverError {
  return invalidInputError(
    "runtime",
    `invalid SQLite River input ${field}: ${message}`
  );
}

function invalidRow(field: string, message: string): RiverError {
  return invalidRowError(
    "runtime",
    `invalid SQLite River row ${field}: ${message}`
  );
}

function jsonPathForKey(key: string): string {
  if (key.length === 0) throw invalidInput("metadataExclusions", "empty key");
  return `$.${JSON.stringify(key)}`;
}

/**
 * SQL that narrows a metadata filter to rows that can possibly match it.
 *
 * The exact comparison still happens in JavaScript (River JSON numbers are
 * arbitrary precision), so this only has to be necessary, never sufficient:
 * every top-level key must be present with a compatible JSON type, and string,
 * boolean, and `null` values must match exactly. It keeps metadata-filtered
 * scans from decoding and comparing every row in the table.
 */
function metadataPrefilter(expected: JsonObject): {
  readonly sql: string;
  readonly values: readonly (bigint | string)[];
} {
  let sql = "";
  const values: (bigint | string)[] = [];
  for (const [key, value] of Object.entries(expected)) {
    // SQLite JSON paths cannot escape a double quote inside a label.
    if (key.includes('"') || key.includes("\\")) continue;
    const path = `$."${key}"`;
    if (typeof value === "string") {
      sql += ` AND json_type(${PREFILTER_METADATA_SQL}, ?) = 'text' AND json_extract(${PREFILTER_METADATA_SQL}, ?) = ?`;
      values.push(path, path, value);
    } else if (typeof value === "boolean") {
      sql += ` AND json_type(${PREFILTER_METADATA_SQL}, ?) = '${value ? "true" : "false"}'`;
      values.push(path);
    } else if (value === null) {
      sql += ` AND json_type(${PREFILTER_METADATA_SQL}, ?) = 'null'`;
      values.push(path);
    } else if (Array.isArray(value)) {
      sql += ` AND json_type(${PREFILTER_METADATA_SQL}, ?) = 'array'`;
      values.push(path);
    } else if (Number.isSafeInteger(value)) {
      // Any JSON spelling of this integer (`5`, `5.0`, `5e0`) reads as a
      // number equal to it, so comparing numerically never drops a match.
      sql += ` AND json_type(${PREFILTER_METADATA_SQL}, ?) IN ('integer', 'real') AND json_extract(${PREFILTER_METADATA_SQL}, ?) = ?`;
      values.push(path, path, BigInt(value as number));
    } else if (typeof value === "number" || isExactJsonNumber(value)) {
      sql += ` AND json_type(${PREFILTER_METADATA_SQL}, ?) IN ('integer', 'real')`;
      values.push(path);
    } else {
      sql += ` AND json_type(${PREFILTER_METADATA_SQL}, ?) = 'object'`;
      values.push(path);
    }
  }
  return { sql, values };
}

function placeholders(length: number): string {
  return Array.from({ length }, () => "?").join(", ");
}

const STATEMENT_CACHE_LIMIT = 256;
const statementCaches = new WeakMap<DatabaseSync, Map<string, StatementSync>>();

/**
 * Return a prepared statement for `sql`, reusing one per database handle.
 *
 * Every statement reads integers as `bigint`. The cache is a small LRU keyed
 * by SQL text; statements whose text varies with input length (for example
 * `IN (?, ?)` lists) share the bound instead of growing without limit.
 */
export function resultStatement(
  database: DatabaseSync,
  sql: string
): StatementSync {
  let cache = statementCaches.get(database);
  if (cache === undefined) {
    cache = new Map();
    statementCaches.set(database, cache);
  }
  const cached = cache.get(sql);
  if (cached !== undefined) {
    if (statementIsLive(cached)) {
      // Refresh recency.
      cache.delete(sql);
      cache.set(sql, cached);
      return cached;
    }
    // The handle was closed and opened again, which finalized every
    // statement prepared on it.
    cache.clear();
  }
  const statement = database.prepare(sql);
  statement.setReadBigInts(true);
  cache.set(sql, statement);
  if (cache.size > STATEMENT_CACHE_LIMIT) {
    const oldest = cache.keys().next();
    if (oldest.done !== true) cache.delete(oldest.value);
  }
  return statement;
}

/** Whether `statement` can still run: closing its database finalizes it. */
function statementIsLive(statement: StatementSync): boolean {
  try {
    void statement.sourceSQL;
    return true;
  } catch {
    return false;
  }
}

function validateState(state: SqliteJobState, field: string): SqliteJobState {
  if (!JOB_STATES.includes(state)) {
    throw invalidInput(field, `unknown state ${JSON.stringify(state)}`);
  }
  return state;
}
