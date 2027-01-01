/**
 * Schema-qualified naming and query execution for one caller-owned
 * node-postgres pool or client. The SQL modules under `sql/` run every
 * statement through a {@link PgDatabase}.
 */
import {
  POSTGRES_CAPABILITIES_SQL,
  postgresCapabilitiesFromRow,
  quoteIdentifier,
  type PostgresCapabilities,
  type PostgresTransactionAdapter,
  type PostgresTransactionResult,
  type PostgresTransactionTextQuery,
} from "riverqueue/unstable-driver";
import type {
  Client as PgClient,
  Pool,
  PoolClient,
  QueryConfig,
  QueryResultRow,
} from "pg";
import { RiverError } from "riverqueue";
import type { InsertDriverOptions } from "riverqueue/unstable-driver";
import {
  backendMismatchError,
  configurationError,
  connectionError,
  databaseError,
} from "./errors.js";
import { PG_EXACT_TYPES } from "./exact-types.js";
import { abortablePromise, PgClientLease } from "./lease.js";
import {
  postgresQueryText,
  postgresTextQuery,
  type PgStatement,
} from "./text-query.js";
import type { PgOperationOptions } from "./types.js";

/** Postgres's maximum identifier length (`NAMEDATALEN - 1`). */
export const POSTGRES_IDENTIFIER_MAX_BYTES = 63;

/** How long an abort waits for a pooled connection to cancel its statement. */
const CANCEL_CONNECT_TIMEOUT_MS = 2_000;

/** Anything River can send a query through: a pool, client, or pool client. */
export type PgQueryable = Pick<PgClient, "query">;

/** A caller-owned pool or client together with River's schema naming. */
export class PgDatabase {
  /** The caller-owned pool, or null for a single client. */
  readonly pool: Pool | null;
  /** The sequence backing `river_job.id`, schema-qualified when configured. */
  readonly qualifiedJobSequence: string;
  /** The configured schema, or null to use the connection's `search_path`. */
  readonly schemaName: string | null;
  /** A quoted `schema.` prefix, or the empty string without a schema. */
  readonly schemaPrefix: string;

  /**
   * The server's capabilities once detected. Like River for Go's drivers,
   * River caches them for this database's lifetime.
   */
  #capabilities: PostgresCapabilities | undefined;
  readonly #client: PgQueryable;
  readonly #transactionAdapters: readonly PostgresTransactionAdapter[];

  /** Wrap a validated pool or client; `schema` is already validated. */
  constructor(
    client: Pool | PoolClient | PgClient,
    schema: string | null,
    transactionAdapters: readonly PostgresTransactionAdapter[] = []
  ) {
    this.#transactionAdapters = [...transactionAdapters];
    this.#client = client;
    this.pool = isPool(client) ? client : null;
    this.schemaName = schema;
    this.schemaPrefix = schema === null ? "" : `${quoteIdentifier(schema)}.`;
    this.qualifiedJobSequence = `${this.schemaPrefix}${quoteIdentifier("river_job_id_seq")}`;
  }

  /**
   * The server's capabilities, such as whether it delivers notifications
   * and how a unique insert detects a conflict, detected on `options`'
   * connection the first time. Concurrent first callers may each detect;
   * the first result stored wins, and nothing is cached after a failure.
   */
  async capabilities(
    options?: PgOperationOptions | InsertDriverOptions
  ): Promise<PostgresCapabilities> {
    if (this.#capabilities !== undefined) return this.#capabilities;
    const result = await this.query<{
      date_style: unknown;
      product: unknown;
      version_num: unknown;
      yb_listen_notify_enabled: unknown;
    }>("detectCapabilities", POSTGRES_CAPABILITIES_SQL, [], options);
    const row = result.rows[0];
    if (row === undefined) {
      throw databaseError(
        "detectCapabilities",
        "Postgres returned no server capabilities"
      );
    }
    // node-postgres reads timestamps as text, which River parses in the ISO
    // format only; River for Go reads them in binary, whatever the style.
    if (typeof row.date_style !== "string" || !/^ISO\b/.test(row.date_style)) {
      throw configurationError(
        "detectCapabilities",
        `River needs Postgres's DateStyle to be ISO, not ${JSON.stringify(row.date_style)}; ` +
          "set it for River's connections, for example with the Pool option " +
          "options: \"-c DateStyle=ISO\", or with ALTER ROLE ... SET DateStyle = 'ISO'"
      );
    }
    this.#capabilities ??= postgresCapabilitiesFromRow(row);
    return this.#capabilities;
  }

  /**
   * Best-effort server-side cancellation of the statement an abandoned leased
   * connection is running. The request runs on another pooled connection
   * and only signals a backend that is still active and is the one meant,
   * since Postgres reuses process IDs: by its statement's `statementPrefix`,
   * or by when it and its transaction started, as a proxy such as PgBouncer
   * can give the backend to another client in between. Failures are ignored: the leased socket is
   * destroyed regardless, and River's attempt identity guard keeps a
   * statement that commits anyway from overwriting newer work.
   *
   * `processID` should come from `pg_backend_pid()` where it can be read first:
   * node-postgres's own is made up behind such a proxy.
   */
  cancelBackend(
    processID: unknown,
    backend:
      | { readonly backendStart: string; readonly transactionStart: string }
      | { readonly statementPrefix: string }
  ): void {
    const pool = this.pool;
    if (
      pool === null ||
      typeof processID !== "number" ||
      !Number.isSafeInteger(processID) ||
      processID <= 0
    ) {
      return;
    }
    void (async () => {
      const acquiring = pool.connect();
      const timeout = AbortSignal.timeout(CANCEL_CONNECT_TIMEOUT_MS);
      let canceller: PoolClient;
      try {
        canceller = await abortablePromise(acquiring, timeout);
      } catch {
        void acquiring.then((late) => late.release()).catch(() => undefined);
        return;
      }
      const lease = new PgClientLease(canceller);
      try {
        await lease.race(
          lease.client.query({
            text: `
              SELECT pg_cancel_backend(pid)
              FROM pg_catalog.pg_stat_activity
              WHERE pid = $1::int
                AND state = 'active'
                AND ($2::text IS NULL OR left(query, length($2::text)) = $2::text)
                AND ($3::timestamptz IS NULL OR backend_start = $3::timestamptz)
                AND ($4::timestamptz IS NULL OR xact_start = $4::timestamptz)
            `,
            types: PG_EXACT_TYPES,
            values: [
              processID,
              "statementPrefix" in backend ? backend.statementPrefix : null,
              "backendStart" in backend ? backend.backendStart : null,
              "transactionStart" in backend ? backend.transactionStart : null,
            ],
          })
        );
        lease.release();
      } catch {
        lease.destroy();
      }
    })();
  }

  /** Schema-qualify and quote a River SQL function name. */
  function(name: string): string {
    return `${this.schemaPrefix}${quoteIdentifier(name)}`;
  }

  /**
   * Run one parameterized statement with River's exact type parsers, on
   * `options.tx` when given. Driver failures become {@link databaseError}s
   * naming `operation`; River's own errors pass through unchanged.
   */
  async query<Row extends QueryResultRow = QueryResultRow>(
    operation: string,
    text: PgStatement,
    values: unknown[],
    options?: PgOperationOptions | InsertDriverOptions
  ): Promise<PostgresTransactionResult<Row>> {
    const queryable = this.resolveQueryable(operation, options, () =>
      postgresTextQuery(text)
    );
    const config: QueryConfig<unknown[]> = {
      text: postgresQueryText(text),
      types: PG_EXACT_TYPES,
      values,
    };

    try {
      return await queryable.query<Row>(config);
    } catch (cause) {
      if (cause instanceof RiverError) throw cause;
      throw databaseError(
        operation,
        `Postgres operation ${operation} failed`,
        cause
      );
    }
  }

  /**
   * Like {@link PgDatabase.query}, but stop waiting for a pool connection when
   * `signal` aborts. Once a connection is leased the statement always runs to
   * completion, so work such as a claim is never abandoned half done.
   */
  async queryAfterAcquire<Row extends QueryResultRow = QueryResultRow>(
    signal: AbortSignal | undefined,
    operation: string,
    text: PgStatement,
    values: unknown[]
  ): Promise<PostgresTransactionResult<Row>> {
    return this.withConnection(signal, (options) =>
      this.query<Row>(operation, text, values, options)
    );
  }

  /**
   * Run `run` on a pool connection leased for it, stopping only the wait for
   * that connection when `signal` aborts. Once leased, `run`'s statements
   * always finish, so writes such as a claim or heartbeat are never abandoned
   * half done. Without a pool or signal, `run` uses the configured client.
   */
  async withConnection<T>(
    signal: AbortSignal | undefined,
    run: (options: { readonly tx?: unknown }) => Promise<T>
  ): Promise<T> {
    if (signal === undefined || this.pool === null) return run({});
    const acquiring = this.pool.connect();
    let lease: PgClientLease;
    try {
      lease = new PgClientLease(await abortablePromise(acquiring, signal));
    } catch (error: unknown) {
      void acquiring.then((lateClient) => lateClient.release()).catch(() => {});
      throw error;
    }
    try {
      return await lease.race(run({ tx: lease.client }));
    } finally {
      lease.release();
    }
  }

  /**
   * Like {@link PgDatabase.query}, but stop waiting when `options.signal`
   * aborts. Without a caller transaction the statement runs on its own
   * leased pool connection, which an abort destroys, first asking Postgres
   * to cancel a statement that starts with `cancelPrefix`.
   */
  async queryAbortable<Row extends QueryResultRow = QueryResultRow>(
    operation: string,
    text: PgStatement,
    values: unknown[],
    options: { readonly signal?: AbortSignal; readonly tx?: unknown } = {},
    cancelPrefix?: string
  ): Promise<PostgresTransactionResult<Row>> {
    const signal = options.signal;
    if (signal === undefined) {
      return this.query(
        operation,
        text,
        values,
        options.tx === undefined ? undefined : { tx: options.tx }
      );
    }
    if (options.tx !== undefined || this.pool === null) {
      // River cannot destroy a caller-owned connection. Cancellation still
      // bounds the caller's wait; pool-backed runtime queries below also end
      // their Postgres session so blocked work cannot continue in the pool.
      return abortablePromise(
        this.query(
          operation,
          text,
          values,
          options.tx === undefined ? undefined : { tx: options.tx }
        ),
        signal
      );
    }

    const acquiring = this.pool.connect();
    let lease: PgClientLease;
    try {
      lease = new PgClientLease(await abortablePromise(acquiring, signal));
    } catch (error: unknown) {
      void acquiring.then((lateClient) => lateClient.release()).catch(() => {});
      if (signal.aborted) throw error;
      throw connectionError(operation, this.pool, error);
    }
    if (signal.aborted) {
      lease.release();
      throw signal.reason;
    }

    const client = lease.client;
    let queryActive = true;
    const abort = (): void => {
      if (!queryActive) return;
      // Ask Postgres to stop the statement as well: a destroyed socket is
      // only noticed once the statement finishes, so a lock wait would keep
      // running and could still commit.
      if (cancelPrefix !== undefined) {
        const { processID } = client as { readonly processID?: unknown };
        this.cancelBackend(processID, { statementPrefix: cancelPrefix });
      }
      lease.destroy();
    };
    signal.addEventListener("abort", abort, { once: true });
    try {
      return await lease.race(
        abortablePromise(
          this.query(operation, text, values, { tx: client }),
          signal
        )
      );
    } catch (error: unknown) {
      // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- the signal can abort while awaiting
      if (signal.aborted || !lease.failed) throw error;
      throw connectionError(operation, this.pool, error);
    } finally {
      queryActive = false;
      signal.removeEventListener("abort", abort);
      lease.release();
    }
  }

  /**
   * Run `callback` in a transaction on a pool connection leased for it:
   * `BEGIN`, then `COMMIT` once `callback` resolves, or `ROLLBACK` when it
   * rejects. `signal` stops the wait for a connection, and once it has
   * aborted when `callback` resolves the transaction rolls back instead of
   * committing. `callback` runs at most once. A failed `COMMIT` rejects
   * without claiming the transaction rolled back.
   */
  async transaction<T>(
    operation: string,
    pool: Pool,
    signal: AbortSignal | undefined,
    callback: (client: PoolClient) => PromiseLike<T> | T
  ): Promise<T> {
    const acquiring = pool.connect();
    let lease: PgClientLease;
    try {
      lease = new PgClientLease(await abortablePromise(acquiring, signal));
    } catch (error: unknown) {
      void acquiring.then((late) => late.release()).catch(() => undefined);
      throw error;
    }
    const client = lease.client;
    let transactionStarted = false;
    try {
      signal?.throwIfAborted();
      await lease.race(
        this.query(`${operation}Begin`, "BEGIN", [], { tx: client })
      );
      transactionStarted = true;
      const result = await lease.race(callback(client));
      signal?.throwIfAborted();
      await lease.race(
        this.query(`${operation}Commit`, "COMMIT", [], { tx: client })
      );
      transactionStarted = false;
      return result;
    } catch (cause: unknown) {
      if (transactionStarted && !lease.failed) {
        try {
          await lease.race(client.query("ROLLBACK"));
        } catch {
          lease.destroy();
        }
      }
      throw cause;
    } finally {
      lease.release();
    }
  }

  /** The caller's transaction client when given, else the configured pool or client. */
  resolveQueryable(
    operation: string,
    options?: PgOperationOptions | InsertDriverOptions,
    textResult?: () => PostgresTransactionTextQuery
  ): {
    query<Row extends QueryResultRow>(
      config: QueryConfig<unknown[]>
    ): Promise<PostgresTransactionResult<Row>>;
  } {
    if (options?.tx === undefined) return this.#client;
    const tx = options.tx;
    for (const adapter of this.#transactionAdapters) {
      if (!adapter.matches(tx)) continue;
      adapter.validate(tx);
      return {
        query: (config) =>
          adapter.query(tx, {
            text: config.text,
            ...(textResult === undefined ? {} : { textResult }),
            types: config.types,
            values: config.values ?? [],
          }),
      };
    }
    if (!isQueryable(options.tx)) {
      throw backendMismatchError(
        operation,
        "the transaction is not a node-postgres client or a configured transaction adapter"
      );
    }
    return options.tx;
  }

  /** Schema-qualify and quote a River table name. */
  table(name: string): string {
    return `${this.schemaPrefix}${quoteIdentifier(name)}`;
  }

  /** Schema-qualify and quote a River type name. */
  type(name: string): string {
    return `${this.schemaPrefix}${quoteIdentifier(name)}`;
  }
}

/** Whether a node-postgres queryable is a `Pool` rather than a client. */
function isPool(value: Pool | PoolClient | PgClient): value is Pool {
  return "totalCount" in value && "idleCount" in value;
}

/** Whether a value can run node-postgres queries. */
export function isQueryable(value: unknown): value is PgQueryable {
  return (
    typeof value === "object" &&
    value !== null &&
    "query" in value &&
    typeof value.query === "function"
  );
}
