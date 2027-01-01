import { describe, expect, it, vi } from "vitest";

import type { Client } from "./client.js";
import type { JobRow } from "./job.js";
import type { JsonObject } from "./json.js";
import { createResumable } from "./resumable.js";

describe("Resumable", () => {
  it.each([{}, { "river:resumable_step": "later" }])(
    "rejects duplicate names even among skipped steps: %j",
    async (metadata) => {
      const resumable = createResumable(client(), job(metadata));
      const callback = vi.fn();
      await resumable.step("first", callback);
      await expect(resumable.stepWithCursor("first", callback)).rejects.toThrow(
        'duplicate resumable step name "first"'
      );
      expect(callback).toHaveBeenCalledTimes(
        metadata["river:resumable_step"] === undefined ? 1 : 0
      );
      expect(resumable.finish(false).error).not.toBeNull();
    }
  );

  it("persists and resumes a first-step cursor without a completed step", async () => {
    const resumable = createResumable(client(), job({}));
    await expect(
      resumable.stepWithCursor("loop", () => {
        resumable.setCursor({ n: 7 });
        throw new Error("retry");
      })
    ).rejects.toThrow("retry");
    const metadata = resumable.finish(true).metadata;
    expect(metadata).toEqual({ "river:resumable_cursor": { loop: { n: 7 } } });
    const retry = createResumable(client(), job(metadata));
    await retry.stepWithCursor("loop", (cursor) => {
      expect(cursor).toEqual({ n: 7 });
    });
    expect(retry.finish(true).metadata).toEqual({
      "river:resumable_step": "loop",
      "river:resumable_cursor": null,
    });
  });

  it("leaves deferred progress unchanged when a checkpoint write fails", async () => {
    const update = vi.fn().mockRejectedValue(new Error("write failed"));
    const resumable = createResumable(client(update), job({}));
    await resumable.step("first", () => undefined);
    await expect(
      resumable.stepWithCursor("loop", async () => {
        await resumable.checkpoint({ cursor: { n: 1 }, tx: {} });
      })
    ).rejects.toThrow("write failed");
    expect(resumable.finish(true).metadata).toEqual({
      "river:resumable_step": "first",
    });
  });

  it("does not replay a rolled-back checkpoint on failure", async () => {
    const update = vi.fn().mockResolvedValue(job({}));
    const resumable = createResumable(client(update), job({}));
    await resumable.step("first", () => undefined);
    await expect(
      resumable.stepWithCursor("loop", async () => {
        await resumable.checkpoint({ cursor: 1, tx: {} });
        throw new Error("rollback");
      })
    ).rejects.toThrow("rollback");
    expect(resumable.finish(true).metadata).toEqual({});
  });

  it("treats an empty persisted step as no checkpoint", async () => {
    const resumable = createResumable(
      client(),
      job({ "river:resumable_step": "" })
    );
    const callback = vi.fn();
    await resumable.step("first", callback);
    expect(callback).toHaveBeenCalledOnce();
    expect(resumable.finish(false).error).toBeNull();
  });

  it("retains progress and the step's own error when it is caught", async () => {
    const resumable = createResumable(client(), job({}));
    const cause = new Error("service unavailable");
    await resumable.step("first", () => undefined);
    await resumable
      .step("second", () => {
        throw cause;
      })
      .catch(() => undefined);
    const finished = resumable.finish(false);
    expect(finished.error).toBe(cause);
    expect(finished.metadata).toEqual({ "river:resumable_step": "first" });
  });

  it("rejects the malformed cursor arrays rejected by Go", () => {
    expect(() =>
      createResumable(client(), job({ "river:resumable_cursor": [1, 2] }))
    ).toThrow("river:resumable_cursor must be an object");
  });

  it("fails a successful worker that never declares its resume step", () => {
    const resumable = createResumable(
      client(),
      job({ "river:resumable_step": "missing" })
    );

    expect(resumable.finish(false).error?.message).toContain(
      'resumable step "missing" not found in worker'
    );
  });

  it("saves a cursor that a step changed in place only when it's set", async () => {
    const update = vi.fn().mockResolvedValue(job({}));
    const resumable = createResumable(
      client(update),
      job({
        "river:resumable_cursor": { process: { offset: 2 } },
        "river:resumable_step": "process",
      })
    );
    await expect(
      resumable.stepWithCursor("process", async (cursor) => {
        (cursor as { offset: number }).offset = 9;
        await resumable.checkpoint({ tx: {} });
        throw new Error("failed after the checkpoint");
      })
    ).rejects.toThrow("failed after the checkpoint");
    expect(update).toHaveBeenCalledExactlyOnceWith(
      1n,
      expect.objectContaining({
        metadata: {
          "river:resumable_cursor": { process: { offset: 2 } },
          "river:resumable_step": "process",
        },
      }),
      expect.anything()
    );
  });

  it("resumes cursor steps and clears consumed cursor metadata", async () => {
    const resumable = createResumable(
      client(),
      job({
        "river:resumable_cursor": { process: { offset: 2 } },
        "river:resumable_step": "process",
      })
    );
    const visited: string[] = [];

    await resumable.step("before", () => {
      visited.push("before");
    });
    await resumable.stepWithCursor("process", (cursor) => {
      expect(cursor).toEqual({ offset: 2 });
      visited.push("process");
    });
    await expect(
      resumable.step("after", () => {
        throw new Error("retry");
      })
    ).rejects.toThrow(new Error("retry"));

    expect(visited).toEqual(["process"]);
    expect(resumable.finish(true).metadata).toEqual({
      "river:resumable_cursor": null,
      "river:resumable_step": "process",
    });
  });

  it("persists an explicit checkpoint through the caller transaction", async () => {
    const update = vi.fn().mockResolvedValue(job({}));
    const resumable = createResumable(client(update), job({}));
    const tx = { id: "transaction" };

    await resumable
      .stepWithCursor("process", async () => {
        await resumable.checkpoint({ cursor: { offset: 3 }, tx });
        throw new Error("retry after checkpoint");
      })
      .catch(() => undefined);

    expect(update).toHaveBeenCalledWith(
      1n,
      {
        metadata: {
          "river:resumable_cursor": { process: { offset: 3 } },
          "river:resumable_step": "process",
        },
      },
      { tx }
    );
    expect(resumable.finish(true).metadata).toEqual({});
  });
});

function client(
  update: (...args: readonly unknown[]) => unknown = () => job({})
): Client {
  return { jobs: { update } } as unknown as Client;
}

function job(metadata: JsonObject): JobRow {
  const now = Temporal.Instant.from("2026-09-01T12:00:00Z");
  return {
    args: {},
    attempt: 1,
    attemptedAt: now,
    attemptedBy: ["test"],
    createdAt: now,
    errors: [],
    finalizedAt: null,
    id: 1n,
    kind: "test",
    maxAttempts: 25,
    metadata,
    priority: 1,
    queue: "default",
    scheduledAt: now,
    state: "running",
    tags: [],
    uniqueKey: null,
    uniqueStates: [],
  };
}
