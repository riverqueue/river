import {
  BackendMismatchError,
  ConfigurationError,
  DatabaseOperationError,
  LifecycleError,
  UnsupportedCapabilityError,
} from "riverqueue";
import type { DatabaseFailure } from "riverqueue/unstable-driver";
import type { Pool } from "pg";

/** Backend name recorded on Postgres errors. */
const POSTGRES_BACKEND = "postgres";

/** A failed Postgres operation, retryable when the cause is transient. */
export function databaseError(
  operation: string,
  message: string,
  cause?: unknown
): DatabaseOperationError {
  return new DatabaseOperationError(message, {
    backend: POSTGRES_BACKEND,
    ...(cause === undefined ? {} : { cause }),
    operation,
    retryable: cause !== undefined && isRetryablePostgresError(cause),
  });
}

/**
 * A failure to get a connection from `pool` for an operation, or to keep it: a
 * {@link LifecycleError} once the application has closed the pool, and
 * otherwise retryable, whatever the connection failed with.
 */
export function connectionError(
  operation: string,
  pool: Pick<Pool, "ending">,
  cause: unknown
): DatabaseOperationError | LifecycleError {
  const details = { backend: POSTGRES_BACKEND, operation };
  return pool.ending
    ? new LifecycleError(`the pool was closed while ${operation} ran`, {
        cause,
        details,
      })
    : new DatabaseOperationError(
        `Postgres operation ${operation} could not reach the database`,
        { ...details, cause, retryable: true }
      );
}

/** What went wrong, as Postgres described it when it did. */
export function errorReason(error: unknown): string {
  const cause = error instanceof DatabaseOperationError ? error.cause : error;
  return cause instanceof Error ? cause.message : String(error);
}

/** Invalid Postgres driver configuration or input. */
export function configurationError(
  operation: string,
  message: string
): ConfigurationError {
  return new ConfigurationError(message, {
    details: { backend: POSTGRES_BACKEND, operation },
  });
}

/** A Postgres operation unavailable for the configured connection. */
export function unsupportedError(
  capability: string,
  message: string
): UnsupportedCapabilityError {
  return new UnsupportedCapabilityError(POSTGRES_BACKEND, capability, {
    message,
  });
}

/** A transaction value that does not belong to node-postgres. */
export function backendMismatchError(
  operation: string,
  message: string
): BackendMismatchError {
  return new BackendMismatchError(POSTGRES_BACKEND, message, {
    details: { operation },
  });
}

/**
 * Network error codes reported by Node's socket layer that describe a
 * connection-level failure rather than a rejected statement.
 */
const TRANSIENT_NETWORK_CODES: ReadonlySet<string> = new Set([
  "EAI_AGAIN",
  "ECONNABORTED",
  "ECONNREFUSED",
  "ECONNRESET",
  "EHOSTUNREACH",
  "ENETDOWN",
  "ENETUNREACH",
  "ENOTFOUND",
  "EPIPE",
  "ETIMEDOUT",
]);

/**
 * SQLSTATE codes whose failures are transient: the statement was rejected
 * because of contention, resource pressure, or a server-side timeout, so the
 * same River operation can safely be attempted again.
 */
const TRANSIENT_SQLSTATES: ReadonlySet<string> = new Set([
  // idle_in_transaction_session_timeout ends the session.
  "25P03",
  // serialization_failure and deadlock_detected.
  "40001",
  "40P01",
  // lock_not_available, including `lock_timeout`.
  "55P03",
  // query_canceled, including `statement_timeout`.
  "57014",
  // Administrator, crash, startup, and idle-session shutdowns.
  "57P01",
  "57P02",
  "57P03",
  "57P05",
]);

/**
 * Whether Postgres itself reported a failure, which means that the statement
 * has ended. Otherwise it may still be running, such as after node-postgres's
 * `query_timeout`, which ends only the client's wait.
 */
export function isServerError(value: unknown): boolean {
  return sqlState(value) !== undefined;
}

/**
 * The SQLSTATE that Postgres reported a failure with. Socket errors have codes
 * such as `EPIPE`, and no SQLSTATE starts with an E.
 */
function sqlState(value: unknown): string | undefined {
  for (const error of causeChain(value)) {
    const { code } = error as { readonly code?: unknown };
    if (typeof code === "string" && /^(?!E)[0-9A-Z]{5}$/.test(code)) {
      return code;
    }
  }
  return undefined;
}

/** An error and its causes, outermost first. */
function causeChain(value: unknown): Error[] {
  const errors: Error[] = [];
  let current = value;
  while (errors.length < 8 && current instanceof Error) {
    errors.push(current);
    current = current.cause;
  }
  return errors;
}

/**
 * SQLSTATE classes of errors that can be the fault of one value: 22 (data
 * exception), 23 (constraint violation), 44 (check option violation), 54
 * (program limit, such as JSON that's too deep), and P0 (raised by a trigger
 * or function).
 */
const REJECTED_VALUE_SQLSTATE = /^(?:22|23|44|54|P0)/;

/** SQLSTATEs of `lock_timeout` and `statement_timeout`. */
const TIMED_OUT_SQLSTATE = /^(?:55P03|57014)$/;

/** What Postgres's error, if there's one in `error`, says about its statement. */
export function databaseFailure(error: unknown): DatabaseFailure | undefined {
  const code = sqlState(error);
  if (code === undefined) {
    // node-postgres joins an array parameter's values to one string, which V8
    // limits to about 512 MB.
    const tooLong = causeChain(error).some(
      (cause) =>
        cause instanceof RangeError && cause.message === "Invalid string length"
    );
    return tooLong ? "rejected_value" : undefined;
  }
  if (REJECTED_VALUE_SQLSTATE.test(code)) return "rejected_value";
  return TIMED_OUT_SQLSTATE.test(code) ? "timed_out" : undefined;
}

/**
 * Message fragments node-postgres and pg-pool use for code-less connection
 * failures, such as a pool `connectionTimeoutMillis` expiring.
 */
const TRANSIENT_MESSAGE =
  /connection (?:ended|terminated)(?: unexpectedly)?|timeout exceeded when trying to connect/i;

/**
 * Whether a node-postgres failure is transient, so retrying the whole River
 * operation is safe.
 *
 * Transient failures are connection exceptions (SQLSTATE class 08),
 * insufficient resources (class 53), serialization failures and deadlocks,
 * lock and statement timeouts, server shutdowns, socket and DNS errors, and
 * pg-pool connection timeouts. The error and its `cause` chain are inspected.
 */
function isRetryablePostgresError(value: unknown): boolean {
  const seen = new Set<unknown>();
  let current = value;
  for (let depth = 0; depth < 8 && current !== null; depth++) {
    if (
      (typeof current !== "object" && typeof current !== "function") ||
      seen.has(current)
    ) {
      return false;
    }
    seen.add(current);
    const error = current as {
      readonly cause?: unknown;
      readonly code?: unknown;
      readonly message?: unknown;
    };
    if (typeof error.code === "string") {
      if (
        error.code.startsWith("08") ||
        error.code.startsWith("53") ||
        TRANSIENT_SQLSTATES.has(error.code) ||
        TRANSIENT_NETWORK_CODES.has(error.code)
      ) {
        return true;
      }
    }
    if (
      typeof error.message === "string" &&
      TRANSIENT_MESSAGE.test(error.message)
    ) {
      return true;
    }
    current = error.cause;
  }
  return false;
}
