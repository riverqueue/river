import { Buffer } from "node:buffer";
import { randomBytes } from "node:crypto";
import type { JobRow } from "../job.js";
import { parseJson, parseJsonObject } from "../json.js";
import type {
  DriverInsertResult,
  InsertDriver,
  InsertDriverOptions,
  JobInsertParams,
} from "../driver.js";
import { decodeAttemptError, decodeJobState } from "../driver-codecs.js";
import {
  POSTGRES_CAPABILITIES_SQL,
  postgresCapabilitiesFromRow,
  UNIQUE_INSERT_NONCE_KEY,
  uniqueInsertConflictSql,
  type PostgresCapabilities,
} from "./postgres-capabilities.js";
import { postgresTimestamp } from "./timestamp.js";
import { quoteIdentifier } from "./sql.js";
import {
  uniqueBitmaskFromStates,
  uniqueBitmaskToStates,
} from "../unique-bitmask.js";

const RIVER_SCHEMA_MAX_BYTES = 46;
const RIVER_SCHEMA_RE = /^[A-Za-z_][A-Za-z0-9_]*$/;

/** Shared insertion SQL and exact row decoding for Postgres ORM adapters. */
export class PostgresInserter<
  Transaction,
> implements InsertDriver<Transaction> {
  declare readonly "~river"?: {
    readonly capability: "insert";
    readonly transaction: Transaction;
  };

  readonly backend: string;
  #capabilities: PostgresCapabilities | undefined;
  readonly #options: PostgresInserterOptions<Transaction>;
  readonly #schemaName: string | null;
  readonly #schemaPrefix: string;

  constructor(options: PostgresInserterOptions<Transaction>) {
    if (options.schema !== undefined) validateSchema(options.schema);
    this.backend = options.backend;
    this.#options = options;
    this.#schemaName = options.schema ?? null;
    this.#schemaPrefix =
      options.schema === undefined ? "" : `${quoteIdentifier(options.schema)}.`;
  }

  /**
   * Insert one job, or return the existing job that holds its unique key.
   *
   * Part of River's unstable driver interface, which `Client` calls;
   * applications insert through the client instead. Its parameter and result
   * types come from `riverqueue/unstable-driver` and may change in any
   * release.
   */
  async jobInsert(
    params: JobInsertParams,
    options?: InsertDriverOptions<Transaction>
  ): Promise<DriverInsertResult> {
    const results = await this.jobInsertMany([params], options);
    const result = results[0];
    if (result === undefined) {
      throw new Error(
        `${this.#options.name} returned no row for an inserted River job`
      );
    }
    return result;
  }

  /**
   * Insert an ordered batch of jobs atomically.
   *
   * Part of River's unstable driver interface, which `Client` calls;
   * applications insert through the client instead. Its parameter and result
   * types come from `riverqueue/unstable-driver` and may change in any
   * release.
   */
  async jobInsertMany(
    params: readonly JobInsertParams[],
    options?: InsertDriverOptions<Transaction>
  ): Promise<readonly DriverInsertResult[]> {
    if (params.length === 0) return [];

    const queryable = options?.tx;
    // Without `xmax`, as on YugabyteDB, each row carries a nonce like
    // SQLite's, and a returned row without its own nonce already existed.
    const { uniqueInsertMode } = await this.#detect(queryable);
    const nonces =
      uniqueInsertMode === "metadata_nonce"
        ? params.map(() => randomBytes(8).toString("hex"))
        : null;
    // Like Go's JobInsertFastMany. Each input returns one row, in the order of
    // the input, because the client rejects a unique key that appears twice in a
    // batch.
    const sql = `
      WITH raw_job_data AS (
        SELECT
          unnest($1::text[])::jsonb AS args,
          unnest($2::timestamptz[]) AS created_at,
          unnest($3::text[]) AS kind,
          unnest($4::smallint[]) AS max_attempts,
          unnest($5::text[])::jsonb AS metadata,
          unnest($6::smallint[]) AS priority,
          unnest($7::text[]) AS queue,
          unnest($8::timestamptz[]) AS scheduled_at,
          unnest($9::text[]) AS state,
          unnest($10::text[]) AS tags,
          unnest($11::text[]) AS unique_key,
          unnest($12::text[]) AS unique_states
      )
      INSERT INTO ${this.#name("river_job")} (
        args, created_at, kind, max_attempts, metadata, priority, queue,
        scheduled_at, state, tags, unique_key, unique_states
      )
      SELECT
        args,
        coalesce(created_at, now()) AS created_at,
        kind,
        max_attempts,
        metadata,
        priority,
        queue,
        coalesce(scheduled_at, now()) AS scheduled_at,
        state::${this.#name("river_job_state")},
        string_to_array(tags, ',')::varchar(255)[],
        decode(unique_key, 'hex'),
        unique_states::bit(8)
      FROM raw_job_data
      ON CONFLICT (unique_key)
        WHERE unique_key IS NOT NULL
          AND unique_states IS NOT NULL
          AND ${this.#name("river_job_state_in_bitmask")}(unique_states, state)
        DO UPDATE SET kind = river_job.kind
      RETURNING
        id::text AS id,
        args::text AS args,
        attempt,
        ${utcText("attempted_at")} AS attempted_at,
        attempted_by,
        ${utcText("created_at")} AS created_at,
        errors::text[] AS errors,
        ${utcText("finalized_at")} AS finalized_at,
        kind,
        max_attempts,
        metadata::text AS metadata,
        priority,
        queue,
        ${utcText("scheduled_at")} AS scheduled_at,
        state::text AS state,
        tags,
        encode(unique_key, 'hex') AS unique_key,
        unique_states::text AS unique_states,
        ${uniqueInsertConflictSql(uniqueInsertMode)} AS unique_skipped_as_duplicate
    `;

    const rows = await this.#options.query<PostgresInsertRow[]>(
      queryable,
      sql,
      params.map(({ encodedArgs }) => encodedArgs),
      params.map(({ createdAt }) =>
        createdAt === undefined ? null : postgresTimestamp(createdAt)
      ),
      params.map(({ kind }) => kind),
      params.map(({ maxAttempts }) => clampSmallint(maxAttempts)),
      params.map(({ metadata }, index) =>
        JSON.stringify(
          nonces === null
            ? metadata
            : { ...metadata, [UNIQUE_INSERT_NONCE_KEY]: nonces[index] }
        )
      ),
      params.map(({ priority }) => clampSmallint(priority)),
      params.map(({ queue }) => queue),
      params.map(({ scheduledAt }) =>
        scheduledAt === undefined ? null : postgresTimestamp(scheduledAt)
      ),
      params.map(({ state }) => state),
      params.map(({ tags }) => tags.join(",")),
      params.map(({ uniqueKey }) =>
        uniqueKey === null ? null : Buffer.from(uniqueKey).toString("hex")
      ),
      params.map(({ uniqueStates }) =>
        uniqueStates === null ? null : uniqueBitmaskFromStates(uniqueStates)
      )
    );
    if (rows.length !== params.length) {
      throw new Error(
        `${this.#options.name} returned ${rows.length} rows for ${params.length} River inserts`
      );
    }
    return rows.map((row, index) => {
      const job = toJobRow(row);
      const duplicate =
        nonces === null
          ? row.unique_skipped_as_duplicate
          : job.metadata[UNIQUE_INSERT_NONCE_KEY] !== nonces[index];
      return { job, status: duplicate ? "duplicate" : "inserted" };
    });
  }

  /**
   * Notify producers of new jobs in each of `queues`. NOTIFY is
   * transactional, so in a caller-owned transaction it's delivered only on
   * commit.
   *
   * Part of River's unstable driver interface, which `Client` calls after
   * inserting jobs. Its parameter types come from
   * `riverqueue/unstable-driver` and may change in any release.
   */
  async notifyInsert(
    queues: readonly string[],
    options?: InsertDriverOptions<Transaction>
  ): Promise<void> {
    if (queues.length === 0) return;
    const queryable = options?.tx;
    // A server without LISTEN/NOTIFY, like YugabyteDB by default, gets none.
    if (!(await this.#detect(queryable)).supportsListenNotify) return;
    // Counting the notifications' rows makes Postgres send each one while
    // returning no `void` column for the adapter to decode.
    await this.#options.query(
      queryable,
      `
      WITH notifications AS (
        SELECT pg_notify(
          concat(coalesce($1::text, current_schema()), '.', 'river_insert'),
          concat('{"queue": ', to_json(queue)::text, '}')
        )
        FROM unnest($2::text[]) AS queue
      )
      SELECT count(*)::int AS notified FROM notifications
      `,
      this.#schemaName,
      queues
    );
  }

  /** Run the operation in the adapter's transaction scope. */
  async operationScope<T>(
    tx: Transaction | undefined,
    callback: (tx: Transaction) => Promise<T>
  ): Promise<T> {
    return this.#options.operationScope(tx, callback);
  }

  /**
   * The server's capabilities, detected with `queryable` the first time.
   * Concurrent first callers may each detect; the first result stored wins.
   */
  async #detect(
    queryable: Transaction | undefined
  ): Promise<PostgresCapabilities> {
    if (this.#capabilities !== undefined) return this.#capabilities;
    const [row] = await this.#options.query<
      {
        product: unknown;
        version_num: unknown;
        yb_listen_notify_enabled: unknown;
      }[]
    >(queryable, POSTGRES_CAPABILITIES_SQL);
    if (row === undefined) {
      throw new Error("Postgres returned no server capabilities");
    }
    this.#capabilities ??= postgresCapabilitiesFromRow(row);
    return this.#capabilities;
  }

  #name(value: string): string {
    return `${this.#schemaPrefix}${quoteIdentifier(value)}`;
  }
}

/** Transport and transaction callbacks for Postgres insertion adapters. */
export interface PostgresInserterOptions<Transaction> {
  backend: string;
  name: string;
  operationScope<T>(
    tx: Transaction | undefined,
    callback: (tx: Transaction) => Promise<T>
  ): Promise<T>;
  query<T>(
    tx: Transaction | undefined,
    sql: string,
    ...values: unknown[]
  ): Promise<T>;
  schema?: string;
}

/**
 * Row shape returned by the insert query. JSON, timestamps, IDs, and bytes
 * are selected as text so values are decoded exactly by River rather than
 * by a database adapter that may parse JSON numbers as doubles.
 */
interface PostgresInsertRow extends Record<string, unknown> {
  args: string;
  attempt: number;
  attempted_at: string | null;
  attempted_by: string[] | null;
  created_at: string;
  errors: string[] | null;
  finalized_at: string | null;
  id: string;
  kind: string;
  max_attempts: number;
  metadata: string;
  priority: number;
  queue: string;
  scheduled_at: string;
  state: string;
  tags: string[] | null;
  unique_key: string | null;
  unique_skipped_as_duplicate: boolean;
  unique_states: string | null;
}

/** Parse a timestamp selected through {@link utcText}. */
function parseUtcInstant(value: string): Temporal.Instant {
  return Temporal.Instant.from(value);
}

/**
 * Decode an inserted row exactly. Every value arrives as text chosen by the
 * query, so decoding cannot lose precision: an integer beyond 2^53 in args,
 * metadata, or errors stays exact instead of making a committed insert
 * throw.
 */
function toJobRow(row: PostgresInsertRow): JobRow {
  const state = decodeJobState(row.state);
  if (!/^-?(0|[1-9]\d*)$/.test(row.id)) {
    throw new TypeError(`invalid River job ID: ${JSON.stringify(row.id)}`);
  }

  return {
    args: parseJson(row.args),
    attempt: row.attempt,
    attemptedAt:
      row.attempted_at === null ? null : parseUtcInstant(row.attempted_at),
    attemptedBy: row.attempted_by ?? [],
    createdAt: parseUtcInstant(row.created_at),
    errors: (row.errors ?? []).map(decodeAttemptError),
    finalizedAt:
      row.finalized_at === null ? null : parseUtcInstant(row.finalized_at),
    id: BigInt(row.id),
    kind: row.kind,
    maxAttempts: row.max_attempts,
    metadata: parseJsonObject(row.metadata),
    priority: row.priority,
    queue: row.queue,
    scheduledAt: parseUtcInstant(row.scheduled_at),
    state,
    tags: row.tags ?? [],
    uniqueKey:
      row.unique_key === null
        ? null
        : new Uint8Array(Buffer.from(row.unique_key, "hex")),
    uniqueStates:
      row.unique_states === null
        ? null
        : uniqueBitmaskToStates(Number.parseInt(row.unique_states, 2)),
  };
}

/**
 * Select a timestamptz as UTC ISO 8601 text with microseconds, independent of
 * the session's `DateStyle` and `TimeZone`.
 */
function utcText(column: string): string {
  return `to_char(${column} AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')`;
}

function validateSchema(value: string): void {
  if (!RIVER_SCHEMA_RE.test(value)) {
    throw new TypeError(
      "Postgres schema must start with a letter or underscore and contain only letters, numbers, and underscores"
    );
  }
  if (Buffer.byteLength(value, "utf8") > RIVER_SCHEMA_MAX_BYTES) {
    throw new TypeError(
      `Postgres schema must not exceed ${RIVER_SCHEMA_MAX_BYTES} bytes so River notification topics remain valid`
    );
  }
}

/**
 * Clamps an integer to Postgres's 16-bit `smallint` columns. Like River
 * for Go's Postgres drivers, an insert stores a wider `max_attempts` or
 * `priority` as 32767 instead of failing; SQLite stores the full value.
 */
function clampSmallint(value: number): number {
  return Math.min(value, 32_767);
}
