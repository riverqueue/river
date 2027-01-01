import { describe, expect, it } from "vitest";

import type { RuntimeDriver } from "../driver.js";
import { DatabaseOperationError, ValidationError } from "../errors.js";
import { completionFailure } from "./failures.js";

describe("completionFailure", () => {
  const driver = {
    databaseFailure: () => "timed_out",
  } as unknown as RuntimeDriver;
  const silent = {} as RuntimeDriver;

  it("asks the driver about a failure", () => {
    expect(completionFailure(driver, new Error("failed"))).toBe("timed_out");
    expect(completionFailure(silent, new Error("failed"))).toBeUndefined();
  });

  it("counts a value that River can't encode as rejected", () => {
    const cause = new ValidationError("bad");
    const error = new Error("extension failed", { cause });
    expect(completionFailure(driver, error)).toBe("rejected_value");
  });

  it("doesn't take a stored row that River can't read for a rejected value", () => {
    const error = new DatabaseOperationError("invalid row", {
      backend: "test",
      cause: new ValidationError("bad"),
      operation: "jobCompleteMany",
    });
    expect(completionFailure(silent, error)).toBeUndefined();
  });
});
