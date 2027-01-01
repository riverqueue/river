/**
 * Encoding and classification of errors raised while running jobs.
 */
import {
  BackendMismatchError,
  ConfigurationError,
  DatabaseOperationError,
  ExtensionError,
  RiverError,
  UnsupportedCapabilityError,
  ValidationError,
} from "../errors.js";

/**
 * Encode a thrown value as River's attempt error record.
 *
 * Go records a stack trace only for panics, never for returned errors. The
 * JavaScript analog of a panic is a runtime fault surfaced as one of the
 * native error classes, such as the `TypeError` from reading a property of
 * `undefined` or a `RangeError`; those keep their (bounded) stack. Errors a
 * handler throws deliberately, including subclasses of `Error`, are ordinary
 * failures and record an empty trace, which also keeps rows small.
 */
export function canonicalError(
  thrown: unknown,
  at: Temporal.Instant
): { at: Temporal.Instant; error: string; trace: string } {
  if (thrown instanceof Error) {
    return {
      at,
      error: truncate(thrown.message || thrown.name, 32_768),
      trace: isRuntimeFault(thrown)
        ? truncate(thrown.stack ?? thrown.name, 32_768)
        : "",
    };
  }
  let value: string;
  try {
    value = typeof thrown === "string" ? thrown : String(thrown);
  } catch {
    value = "non-Error value";
  }
  return { at, error: truncate(value, 32_768), trace: "" };
}

/** Native error classes whose instances signal a JavaScript runtime fault. */
const RUNTIME_FAULT_PROTOTYPES: readonly object[] = [
  EvalError.prototype,
  RangeError.prototype,
  ReferenceError.prototype,
  SyntaxError.prototype,
  TypeError.prototype,
  URIError.prototype,
];

/** Whether an error is a JavaScript runtime fault, River's panic analog. */
export function isRuntimeFault(error: unknown): boolean {
  if (typeof error !== "object" || error === null) return false;
  const prototype: unknown = Object.getPrototypeOf(error);
  return (
    prototype !== null &&
    typeof prototype === "object" &&
    RUNTIME_FAULT_PROTOTYPES.includes(prototype)
  );
}

/**
 * Whether a background failure cannot be fixed by retrying: the backend is
 * misconfigured or lacks a required capability. Everything else a backend
 * throws is operational and retried with backoff.
 */
export function isPermanentRuntimeError(error: unknown): boolean {
  return (
    error instanceof ConfigurationError ||
    error instanceof UnsupportedCapabilityError ||
    error instanceof BackendMismatchError
  );
}

/**
 * A Postgres SQLSTATE. Node's own five-letter codes, such as `EPIPE`, start
 * with an E, which no SQLSTATE class does.
 */
const SQLSTATE = /^(?!E)[0-9A-Z]{5}$/;

/**
 * SQLSTATE classes of errors that can be the fault of one value: 22 (data
 * exception), 23 (constraint violation), 44 (check option violation), 54
 * (program limit, such as JSON that's too deep), and P0 (raised by a trigger
 * or function).
 */
const REJECTED_SQLSTATE = /^(?:22|23|44|54|P0)/;

/** SQLSTATEs of `lock_timeout` and `statement_timeout`. */
const TIMED_OUT_SQLSTATE = /^(?:55P03|57014)$/;

/**
 * SQLite result codes of errors that can be the fault of one value: ERROR,
 * such as for malformed JSON but not for a missing table, TOOBIG, CONSTRAINT, and MISMATCH.
 */
const REJECTED_SQLITE_CODES: ReadonlySet<number> = new Set([1, 18, 19, 20]);

/**
 * Why a statement that stores values failed:
 *
 * - `rejected`: the database or client can't store one of the values.
 * - `timed_out`: Postgres gave up on it, which can be because one row is locked.
 * - `unavailable`: anything else, which would fail any statement.
 */
export type PersistenceFailure = "rejected" | "timed_out" | "unavailable";

/**
 * Classify a failure to store values, by the list that all of River's clients
 * share. The database's own code decides. An error without one is only about a
 * value if the client couldn't encode it.
 */
export function persistenceFailure(error: unknown): PersistenceFailure {
  const seen = new Set<unknown>();
  let current = error;
  while (current instanceof Error && !seen.has(current)) {
    seen.add(current);
    const { code, errcode } = current as {
      readonly code?: unknown;
      readonly errcode?: unknown;
    };
    if (typeof errcode === "number") {
      const primary = errcode & 0xff;
      return REJECTED_SQLITE_CODES.has(primary) &&
        !(primary === 1 && current.message.startsWith("no such "))
        ? "rejected"
        : "unavailable";
    }
    if (typeof code === "string" && SQLSTATE.test(code)) {
      if (REJECTED_SQLSTATE.test(code)) return "rejected";
      return TIMED_OUT_SQLSTATE.test(code) ? "timed_out" : "unavailable";
    }
    if (isEncodingError(current)) return "rejected";
    // A row that River can't read may have such an error as its cause.
    if (
      current instanceof DatabaseOperationError &&
      current.details?.reason === "invalid_row"
    ) {
      return "unavailable";
    }
    current = current.cause;
  }
  return "unavailable";
}

/**
 * Whether the client couldn't encode a value: River's own error, or V8's for a
 * string over its maximum length, such as when node-postgres joins the values
 * of a batch.
 */
function isEncodingError(error: Error): boolean {
  return (
    error instanceof ValidationError ||
    (error instanceof RangeError && error.message === "Invalid string length")
  );
}

/**
 * One-line operator description of an error and its `cause` chain, including
 * backend codes such as a Postgres SQLSTATE, for background-failure logs.
 */
export function describeError(error: unknown): string {
  const parts: string[] = [];
  const seen = new Set<unknown>();
  let current: unknown = error;
  for (let depth = 0; depth < 4 && current !== undefined; depth++) {
    if (current === null || seen.has(current)) break;
    seen.add(current);
    if (current instanceof Error) {
      // River error codes are categories; backend codes such as SQLSTATEs
      // are what an operator needs.
      const code =
        current instanceof RiverError
          ? undefined
          : (current as { readonly code?: unknown }).code;
      const message = current.message || current.name;
      parts.push(
        typeof code === "string" && code !== "" && !message.includes(code)
          ? `${message} (${code})`
          : message
      );
      current = current.cause;
    } else {
      parts.push(canonicalError(current, Temporal.Now.instant()).error);
      break;
    }
  }
  return truncate(parts.join(": "), 4_096);
}

/**
 * Cut `value` to at most `length` UTF-16 code units. Half of a surrogate pair,
 * which neither database stores, becomes U+FFFD, as Go writes invalid text.
 */
export function truncate(value: string, length: number): string {
  return value.slice(0, length).toWellFormed();
}

/** Run a lifecycle hook, wrapping any failure in an `ExtensionError`. */
export async function invokeHook(
  name: string,
  hook: () => unknown
): Promise<void> {
  try {
    await hook();
  } catch (cause: unknown) {
    throw new ExtensionError(`River ${name} hook failed`, { cause });
  }
}
