import { expect, it } from "vitest";

import { DatabaseOperationError, ValidationError } from "../errors.js";
import { JsonValueError } from "../json.js";
import { persistenceFailure } from "./failures.js";

function failure(
  cause: Error | undefined,
  retryable: boolean
): DatabaseOperationError {
  return new DatabaseOperationError("completion failed", {
    backend: "test",
    ...(cause === undefined ? {} : { cause }),
    operation: "jobCompleteMany",
    retryable,
  });
}

// The database's code decides, whether or not the driver calls it retryable.
it.each([
  ["22P05", "rejected"],
  ["23514", "rejected"],
  ["44000", "rejected"],
  ["54001", "rejected"],
  ["P0001", "rejected"],
  ["55P03", "timed_out"],
  ["57014", "timed_out"],
  ["08006", "unavailable"],
  ["25006", "unavailable"],
  ["40P01", "unavailable"],
  ["42P01", "unavailable"],
  ["53300", "unavailable"],
  ["57P01", "unavailable"],
  ["XX000", "unavailable"],
])("classifies SQLSTATE %s as %s", (code, expected) => {
  const cause = Object.assign(new Error("failed"), { code });
  expect(persistenceFailure(failure(cause, false))).toBe(expected);
  expect(persistenceFailure(failure(cause, true))).toBe(expected);
});

it.each([
  [1, "malformed JSON", "rejected"],
  [1, "no such table: river_job", "unavailable"],
  [18, "string or blob too big", "rejected"],
  [275, "CHECK constraint failed: finalized_or_finalized_at_null", "rejected"],
  [1811, "no such customer", "rejected"], // raised by a trigger
  [5, "database is locked", "unavailable"],
  [8, "attempt to write a readonly database", "unavailable"],
  [13, "database or disk is full", "unavailable"],
])("classifies SQLite code %i (%s) as %s", (errcode, message, expected) => {
  const cause = Object.assign(new Error(message), {
    code: "ERR_SQLITE_ERROR",
    errcode,
  });
  expect(persistenceFailure(failure(cause, false))).toBe(expected);
  expect(persistenceFailure(failure(cause, true))).toBe(expected);
});

function tooLong(): Error {
  try {
    "a".repeat(2 ** 30);
  } catch (error: unknown) {
    return error as Error;
  }
  throw new Error("the string wasn't too long");
}

it.each([
  ["a value that River can't encode", new ValidationError("bad"), "rejected"],
  ["JSON that River can't encode", new JsonValueError("$", "bad"), "rejected"],
  ["a string that's too long to encode", tooLong(), "rejected"],
  ["a River timeout", failure(undefined, true), "unavailable"],
  ["node-postgres's timeout", new Error("Query read timeout"), "unavailable"],
  [
    "a lost connection",
    Object.assign(new Error("write EPIPE"), { code: "EPIPE" }),
    "unavailable",
  ],
  ["a bug in a driver", new TypeError("x is undefined"), "unavailable"],
])("classifies %s, which has no database code", (_name, cause, expected) => {
  expect(persistenceFailure(cause)).toBe(expected);
  expect(persistenceFailure(failure(cause, false))).toBe(expected);
});

it("classifies a row that can't be decoded as unavailable", () => {
  const error = new DatabaseOperationError("max_attempts is not a number", {
    backend: "test",
    cause: new JsonValueError("$", "bad"),
    details: { reason: "invalid_row" },
    operation: "jobCompleteMany",
  });
  expect(persistenceFailure(error)).toBe("unavailable");
});
