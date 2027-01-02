import {
  BackendMismatchError,
  ConfigurationError,
  DatabaseOperationError,
  ValidationError,
} from "riverqueue";
import type { DatabaseFailure } from "riverqueue/unstable-driver";

/** Backend name recorded on SQLite errors. */
export const SQLITE_BACKEND = "sqlite";

/** SQLite result codes that mean another connection holds a lock. */
const SQLITE_BUSY = 5;
const SQLITE_LOCKED = 6;

/** The result code of most errors in a statement, such as malformed JSON. */
const SQLITE_ERROR = 1;

/**
 * SQLite result codes of errors that can be the fault of one value: ERROR,
 * TOOBIG, CONSTRAINT, and MISMATCH.
 */
const REJECTED_VALUE_CODES: ReadonlySet<number> = new Set([
  SQLITE_ERROR,
  18,
  19,
  20,
]);

/** A failed SQLite operation, retryable when the database is busy. */
export function databaseError(
  operation: string,
  message: string,
  options: { cause?: unknown; reason?: string; retryable?: boolean } = {}
): DatabaseOperationError {
  const { cause, reason } = options;
  return new DatabaseOperationError(message, {
    backend: SQLITE_BACKEND,
    ...(cause === undefined ? {} : { cause }),
    ...(reason === undefined ? {} : { details: { reason } }),
    operation,
    retryable: options.retryable ?? isRetryableSqliteError(cause),
  });
}

/** A persisted row River cannot decode. */
export function invalidRowError(
  operation: string,
  message: string,
  cause?: unknown
): DatabaseOperationError {
  return databaseError(operation, message, {
    ...(cause === undefined ? {} : { cause }),
    reason: "invalid_row",
    retryable: false,
  });
}

/** Input rejected before it reached SQLite. */
export function invalidInputError(
  operation: string,
  message: string,
  cause?: unknown
): ValidationError {
  return new ValidationError(message, {
    ...(cause === undefined ? {} : { cause }),
    details: { backend: SQLITE_BACKEND, operation },
  });
}

/** Invalid SQLite driver configuration or misuse of its transactions. */
export function configurationError(
  operation: string,
  message: string
): ConfigurationError {
  return new ConfigurationError(message, {
    details: { backend: SQLITE_BACKEND, operation },
  });
}

/** A transaction token that belongs to another driver or transaction. */
export function backendMismatchError(
  operation: string,
  message: string
): BackendMismatchError {
  return new BackendMismatchError(SQLITE_BACKEND, message, {
    details: { operation },
  });
}

/** Whether an error was raised by `node:sqlite` itself. */
export function isSqliteError(value: unknown): value is Error & {
  readonly code: string;
  readonly errcode?: number;
  readonly errstr?: string;
} {
  return (
    value instanceof Error &&
    "code" in value &&
    value.code === "ERR_SQLITE_ERROR"
  );
}

/** Whether a SQLite failure is a transient busy or locked database. */
export function isRetryableSqliteError(value: unknown): boolean {
  const code = primaryResultCode(value);
  return code === SQLITE_BUSY || code === SQLITE_LOCKED;
}

/** What SQLite's error, if there's one in `error`, says about its statement. */
export function databaseFailure(error: unknown): DatabaseFailure | undefined {
  let current = error;
  for (let depth = 0; depth < 8 && current instanceof Error; depth++) {
    const code = primaryResultCode(current);
    if (code !== undefined) {
      // A missing table or column has the same code as malformed JSON.
      const missing =
        code === SQLITE_ERROR && current.message.startsWith("no such ");
      return REJECTED_VALUE_CODES.has(code) && !missing
        ? "rejected_value"
        : undefined;
    }
    current = current.cause;
  }
  return undefined;
}

/** The result code of a SQLite failure, without what extends it. */
function primaryResultCode(value: unknown): number | undefined {
  return isSqliteError(value) && value.errcode !== undefined
    ? value.errcode & 0xff
    : undefined;
}
