import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { setTimeout as delay } from "node:timers/promises";

import {
  Client,
  Workers,
  complete,
  defineJob,
  parseJson,
  type JobRow,
  type JsonObject,
  type JsonValue,
  periodicJob,
} from "riverqueue";
import {
  overrideRuntimeTiming,
  type RuntimeTimer,
} from "riverqueue/unstable-driver";
import { describe, expect, onTestFinished, test } from "vitest";
import { z } from "zod";

import { JSON_ARGS } from "../../../src/testdata/json-args.js";
import {
  SQLITE_DRIVER_TEST_HOOKS,
  type SqliteRuntime,
  testSqliteDriver,
  testSqliteMemory,
} from "./driver.js";
import { transaction } from "./scope.js";
import type { SqliteDriverOptions } from "./types.js";

/** River's own tests fail any lock window that crosses the event loop. */
const STRICT = {
  [SQLITE_DRIVER_TEST_HOOKS]: { strictLockWindow: true },
} as SqliteDriverOptions;

/** Shortens the waits between attempts to save a result. */
const quickTimer: RuntimeTimer = {
  delay: (milliseconds, signal) =>
    delay(Math.min(milliseconds, 10), undefined, { signal }),
  now: () => performance.now(),
  timeout: () => ({
    dispose: () => undefined,
    signal: new AbortController().signal,
  }),
};

/** Update rows that a hook or subscriber got to what's stored now. */
async function refreshRows(
  client: { jobs: { get: (id: bigint) => Promise<JobRow | null> } },
  rows: readonly JobRow[]
): Promise<void> {
  expect(rows).not.toEqual([]);
  for (const row of rows) Object.assign(row, await client.jobs.get(row.id));
}

describe("SqliteDriver runtime", () => {
  test("runs the testing guide's whole-runtime example", async () => {
    // Mirrors "The whole runtime" in docs/testing.md, which the snippet check
    // only typechecks; keep the two in sync.
    const chargeCard = defineJob<{ amountCents: number }>()({
      kind: "charge_card",
    });
    const workers = new Workers().add(chargeCard, () => undefined);
    using driver = testSqliteMemory();
    await migrate(driver.database);
    const client = new Client(driver, {
      leaderElectionDisabled: true,
      queues: {
        default: {
          fetchCooldown: { milliseconds: 20 },
          maxWorkers: 1,
          pollInterval: { milliseconds: 50 },
        },
      },
      workers,
    });
    const { job } = await client.insert(chargeCard, { amountCents: 500 });

    using events = client.subscribe({ kinds: ["job_completed"] });
    await using run = await client.start();
    const { value: event } = await events.next();
    expect(event?.kind === "job_completed" && event.job.id).toBe(job.id);
    await run.stop();
  });

  test("keeps inserting periodic jobs due with one that can't be inserted", async () => {
    const { driver } = await setup();
    const healthy = defineJob({ kind: "periodic_healthy" });
    const rejected = defineJob({ kind: "periodic_rejected" });
    const schedule = {
      every: { milliseconds: 200 },
      runOnStart: true,
    } as const;
    const client = new Client(driver, {
      logger: false,
      periodicJobs: [
        periodicJob({
          ...schedule,
          args: {},
          job: rejected,
          options: { queue: "not a valid queue" },
        }),
        periodicJob({ ...schedule, args: {}, job: healthy }),
      ],
      queues: { default: { maxWorkers: 1 } },
      workers: new Workers()
        .add(healthy, () => undefined)
        .add(rejected, () => undefined),
    });
    const count = async (kind: string) =>
      (await client.jobs.list({ kinds: [kind] })).jobs.length;
    const running = await client.start();
    try {
      await waitUntilAsync(async () => (await count("periodic_healthy")) >= 3);
    } finally {
      await running.stop();
    }
    expect(await count("periodic_rejected")).toBe(0);
  });

  test("keeps args that are any JSON value through every operation", async () => {
    const { database, driver } = await setup();
    const definition = defineJob({ kind: "any_json" });
    const worked: JsonValue[] = [];
    const workers = new Workers().add(definition, ({ job }) => {
      worked.push(job.args);
      expect(job.rawArgs).toEqual(job.args);
      if (job.attempt === 1) throw new Error("temporary failure");
    });
    const client = new Client(driver, {
      periodicJobs: [
        periodicJob({
          args: ["periodic"],
          every: { hours: 1 },
          job: definition,
          runOnStart: true,
        }),
      ],
      queues: {
        default: {
          fetchCooldown: { milliseconds: 1 },
          maxWorkers: 100,
          pollInterval: { milliseconds: 5 },
        },
      },
      retryPolicy: (_job, now) => now,
      workers,
    });

    const storedArgs = () =>
      database
        .prepare("SELECT json(args) AS args FROM river_job ORDER BY id")
        .all()
        .map(({ args }) => parseJson(args as string));

    // An empty list is a duplicate of an empty object, so leave it out here.
    const uniqueArgs = JSON_ARGS.filter(
      (args) => !Array.isArray(args) || args.length > 0
    );
    const uniqueItems = uniqueArgs.map((args) => ({
      args,
      job: definition,
      options: { unique: { byArgs: true as const } },
    }));
    const jobs: JobRow[] = [];
    for (const args of JSON_ARGS) {
      jobs.push((await client.insert(definition, args)).job);
    }
    const bulk = await client.insertMany(
      JSON_ARGS.map((args) => ({ args, job: definition }))
    );
    const unique = await client.insertMany(uniqueItems);
    const duplicates = await client.insertMany(uniqueItems);
    jobs.push(...[...bulk, ...unique].map(({ job }) => job));
    const expected = [...JSON_ARGS, ...JSON_ARGS, ...uniqueArgs];
    expect(jobs.map(({ args }) => args)).toEqual(expected);
    expect(storedArgs()).toEqual(expected);
    expect(
      duplicates.map(({ job, status }) => [status, job.id, job.args])
    ).toEqual(
      unique.map(({ job }, index) => ["duplicate", job.id, uniqueArgs[index]])
    );

    for (const [index, { id }] of jobs.entries()) {
      const args = expected[index];
      expect((await client.jobs.get(id))?.args).toEqual(args);
      expect((await client.jobs.update(id, { output: 1 }))?.args).toEqual(args);
      expect((await client.jobs.cancel(id))?.args).toEqual(args);
      expect((await client.jobs.retry(id))?.args).toEqual(args);
    }
    expect(storedArgs()).toEqual(expected);
    const listed = await client.jobs.list({ orderBy: "id" });
    expect(listed.jobs.map(({ args }) => args)).toEqual(expected);

    const run = await client.start();
    try {
      // Each job fails once, and the periodic job is inserted once.
      const attempts = 2 * (expected.length + 1);
      await waitUntil(() => worked.length === attempts);
    } finally {
      await run.stop();
    }
    const sorted = (args: readonly JsonValue[]) =>
      args.map((value) => JSON.stringify(value)).sort();
    const everyJob = [...expected, ["periodic"]];
    expect(sorted(worked)).toEqual(sorted([...everyJob, ...everyJob]));
  });

  test("completes an exact attempt in a caller transaction", async () => {
    const { database, driver } = await setup();
    const definition = defineJob({ kind: "sqlite_runtime_complete_tx" });
    const observed: string[] = [];
    const workers = new Workers().add(definition, async (context) => {
      await transaction(database, async (tx) => {
        await context.completeTx(tx, { output: { committed: true } });
      });
    });
    const client = new Client(driver, {
      clientId: "sqlite-runtime-tx-test",
      completionBatchSize: 1,
      hooks: {
        onEvent: ({ kind }) => {
          observed.push(kind);
        },
      },
      queues: {
        default: {
          fetchCooldown: { milliseconds: 1 },
          maxWorkers: 1,
          pollInterval: { milliseconds: 5 },
        },
      },
      workers,
    });
    const events = client.subscribe({ kinds: ["job_completed"] });
    const inserted = await client.insert(definition, {});
    const run = await client.start();

    const completed = await waitForJob(client, inserted.job.id, "completed");
    expect(completed.metadata.output).toEqual({ committed: true });
    expect((await events.next()).value).toMatchObject({
      job: { id: inserted.job.id, state: "completed" },
      kind: "job_completed",
    });
    await waitUntil(() => observed.includes("job_completed"));

    await run.stop();
    events.close();
    expect(observed.filter((kind) => kind === "job_completed")).toHaveLength(1);
    expect(observed).not.toContain("job_race");
  });

  test("a committed transactional completion overrides a later handler error", async () => {
    const { database, driver } = await setup();
    const definition = defineJob({ kind: "sqlite_runtime_complete_tx_error" });
    const observed: string[] = [];
    const workStatuses: string[] = [];
    let errorHandlerCalls = 0;
    const workers = new Workers().add(definition, async (context) => {
      await transaction(database, async (tx) => {
        await context.completeTx(tx, { output: { committed: true } });
      });
      throw new Error("after commit");
    });
    const client = new Client(driver, {
      clientId: "sqlite-runtime-tx-error-test",
      completionBatchSize: 1,
      errorHandler: () => {
        errorHandlerCalls++;
      },
      hooks: {
        onEvent: ({ kind }) => {
          observed.push(kind);
        },
        afterWork: (_context, result) => {
          workStatuses.push(result.status);
        },
      },
      queues: {
        default: {
          fetchCooldown: { milliseconds: 1 },
          maxWorkers: 1,
          pollInterval: { milliseconds: 5 },
        },
      },
      workers,
    });
    const inserted = await client.insert(definition, {});
    const run = await client.start();

    const completed = await waitForJob(client, inserted.job.id, "completed");
    expect(completed.metadata.output).toEqual({ committed: true });
    await waitUntil(() => observed.includes("job_completed"));

    await run.stop();
    expect(errorHandlerCalls).toBe(1);
    expect(workStatuses).toEqual(["failed"]);
    expect(observed.filter((kind) => kind === "job_completed")).toHaveLength(1);
    expect(observed).not.toContain("job_failed");
    expect(observed).not.toContain("job_race");
  });

  test("a rolled-back transactional completion falls back to normal completion", async () => {
    const { database, driver } = await setup();
    const definition = defineJob({
      kind: "sqlite_runtime_complete_tx_rollback",
    });
    const observed: string[] = [];
    const rollback = new Error("roll back");
    const workers = new Workers().add(definition, async (context) => {
      try {
        await transaction(database, async (tx) => {
          await context.completeTx(tx, { output: { rolledBack: true } });
          throw rollback;
        });
      } catch (error: unknown) {
        if (error !== rollback) throw error;
      }
    });
    const client = new Client(driver, {
      clientId: "sqlite-runtime-tx-rollback-test",
      completionBatchSize: 1,
      hooks: {
        onEvent: ({ kind }) => {
          observed.push(kind);
        },
      },
      queues: {
        default: {
          fetchCooldown: { milliseconds: 1 },
          maxWorkers: 1,
          pollInterval: { milliseconds: 5 },
        },
      },
      workers,
    });
    const inserted = await client.insert(definition, {});
    const run = await client.start();

    const completed = await waitForJob(client, inserted.job.id, "completed");
    expect(completed.metadata).not.toHaveProperty("output");
    await waitUntil(() => observed.includes("job_completed"));

    await run.stop();
    expect(observed.filter((kind) => kind === "job_completed")).toHaveLength(1);
    expect(observed).not.toContain("job_race");
  });

  test("works and completes an exact job through the common runtime", async () => {
    const { driver } = await setup();
    const definition = defineJob({
      kind: "sqlite_runtime_complete",
      schema: z.object({ value: z.number() }),
    });
    const workers = new Workers().add(definition, ({ job }) =>
      complete({ output: { doubled: job.args.value * 2 } })
    );
    const client = new Client(driver, {
      clientId: "sqlite-runtime-test",
      completionFlushInterval: { milliseconds: 1 },
      queues: {
        default: {
          fetchCooldown: { milliseconds: 1 },
          maxWorkers: 1,
          pollInterval: { milliseconds: 5 },
        },
      },
      workers,
    });
    const run = await client.start();
    const inserted = await client.insert(definition, { value: 21 });

    const completed = await waitForJob(client, inserted.job.id, "completed");
    expect(completed.attempt).toBe(1);
    expect(completed.attemptedBy).toEqual(["sqlite-runtime-test"]);
    expect(completed.metadata.output).toEqual({ doubled: 42 });

    await run.stop();
    await expect(run.completed).resolves.toBeUndefined();
    expect(run.state).toBe("stopped");
  });

  test.each([
    ["with notifications", false],
    ["poll only", true],
  ])("works jobs without leader election, %s", async (_name, pollOnly) => {
    const { driver } = await setup();
    const definition = defineJob({ kind: "sqlite_runtime_no_leader" });
    const client = new Client(driver, {
      clientId: "sqlite-runtime-no-leader",
      completionFlushInterval: { milliseconds: 1 },
      leaderElectionDisabled: true,
      pollOnly,
      queues: {
        default: {
          fetchCooldown: { milliseconds: 1 },
          maxWorkers: 1,
          pollInterval: { milliseconds: 5 },
        },
      },
      workers: new Workers().add(definition, () => undefined),
    });
    const run = await client.start();
    const inserted = await client.insert(definition, {});

    const completed = await waitForJob(client, inserted.job.id, "completed");
    expect(completed.attemptedBy).toEqual(["sqlite-runtime-no-leader"]);
    await expect(driver.leaderGet()).resolves.toBeNull();
    expect(run.diagnostics.maintenance).toBeNull();

    await run.stop();
    expect(run.state).toBe("stopped");
    await expect(driver.leaderGet()).resolves.toBeNull();
  });

  test("runs extensions, resumable steps, and subscriptions on SQLite", async () => {
    const { driver } = await setup();
    const definition = defineJob({
      kind: "sqlite_runtime_extensions",
      schema: z.object({ value: z.number() }),
    });
    const order: string[] = [];
    const client = new Client(driver, {
      clientId: "sqlite-runtime-extensions-test",
      completionBatchSize: 1,
      hooks: {
        afterWork: () => {
          order.push("after");
        },
        beforeWork: () => {
          order.push("before");
        },
      },
      middleware: [
        async (_context, next) => {
          order.push("middleware-before");
          const result = await next();
          order.push("middleware-after");
          return result;
        },
      ],
      queues: {
        default: {
          fetchCooldown: { milliseconds: 1 },
          maxWorkers: 1,
          pollInterval: { milliseconds: 5 },
        },
      },
      workers: new Workers().add(definition, async ({ job, resumable }) => {
        await resumable.step("first", () => {
          order.push("first");
        });
        await resumable.step("second", () => {
          order.push("second");
        });
        return complete({ output: { doubled: job.args.value * 2 } });
      }),
    });
    const events = client.subscribe({
      kinds: ["job_started", "job_completed"],
    });
    const inserted = await client.insert(definition, { value: 21 });
    const run = await client.start();
    try {
      const completed = await waitForJob(client, inserted.job.id, "completed");
      expect(completed.metadata.output).toEqual({ doubled: 42 });
      expect((await events.next()).value.kind).toBe("job_started");
      expect((await events.next()).value.kind).toBe("job_completed");
      expect(order).toEqual([
        "middleware-before",
        "before",
        "first",
        "second",
        "after",
        "middleware-after",
      ]);
    } finally {
      await run.stop();
      events.close();
    }
  });

  test("keeps an omitted cursor-only step recoverable", async () => {
    const { database, driver } = await setup();
    const definition = defineJob({ kind: "cursor_only_recovery" });
    const queue = "cursor_only_recovery";
    const received: unknown[] = [];
    let restored = false;
    const client = new Client(driver, {
      completionBatchSize: 1,
      leaderElectionDisabled: true,
      queues: {
        [queue]: {
          maxWorkers: 1,
          fetchCooldown: { milliseconds: 1 },
          pollInterval: { milliseconds: 5 },
        },
      },
      retryPolicy: (_job, now) => now.add({ hours: 1 }),
      workers: new Workers().add(definition, async ({ resumable }) => {
        if (restored)
          await resumable.stepWithCursor("loop", async (cursor) => {
            received.push(cursor);
            database.exec("BEGIN IMMEDIATE");
            try {
              await resumable.checkpoint({ cursor: 1, tx: database });
              database.exec("COMMIT");
            } finally {
              if (database.isTransaction) database.exec("ROLLBACK");
            }
          });
        await resumable.step("later", () => undefined);
      }),
    });
    const metadata = { "river:resumable_cursor": { loop: 0 } };
    const inserted = await client.insert(definition, {}, { metadata, queue });
    const runtime = await client.start();
    try {
      await expect
        .poll(async () => (await client.jobs.get(inserted.job.id))?.state)
        .toBe("retryable");
      const failed = await client.jobs.get(inserted.job.id);
      expect(failed?.metadata).toMatchObject(metadata);
      expect(failed?.metadata["river:resumable_step"]).toBeUndefined();
      expect(failed?.errors.at(-1)?.error).toContain(
        'resumable cursor step "loop" not found'
      );
      restored = true;
      await client.jobs.retry(inserted.job.id);
      await expect
        .poll(async () => (await client.jobs.get(inserted.job.id))?.state)
        .toBe("completed");
      expect(received).toEqual([0]);
    } finally {
      await runtime.stop();
    }
  });

  test("persists resumable checkpoints on failed SQLite attempts", async () => {
    const { driver } = await setup();
    const definition = defineJob({ kind: "sqlite_runtime_resumable_retry" });
    const order: string[] = [];
    const client = new Client(driver, {
      clientId: "sqlite-runtime-resumable-test",
      completionBatchSize: 1,
      leaderElectionDisabled: true,
      queues: {
        default: {
          fetchCooldown: { milliseconds: 1 },
          maxWorkers: 1,
          pollInterval: { milliseconds: 5 },
        },
      },
      retryPolicy: (_job, now) => now.add({ hours: 1 }),
      workers: new Workers().add(definition, async ({ resumable }) => {
        await resumable.step("first", () => {
          order.push("first");
        });
        await resumable.step("second", () => {
          order.push("second");
          throw new Error("retry after checkpoint");
        });
      }),
    });
    const inserted = await client.insert(definition, {});
    const run = await client.start();
    try {
      const retryable = await waitForJob(client, inserted.job.id, "retryable");
      expect(retryable.metadata["river:resumable_step"]).toBe("first");
      expect(order).toEqual(["first", "second"]);
    } finally {
      await run.stop();
    }
  });

  test.each([false, true])(
    "rejects nested steps after a parent checkpoint (commit=%s)",
    async (commit) => {
      const { database, driver } = await setup();
      const definition = defineJob({ kind: "sqlite_nested_resumable" });
      const client = new Client(driver, {
        completionBatchSize: 1,
        leaderElectionDisabled: true,
        queues: {
          default: {
            fetchCooldown: { milliseconds: 1 },
            maxWorkers: 1,
            pollInterval: { milliseconds: 5 },
          },
        },
        workers: new Workers().add(definition, async ({ resumable }) => {
          await resumable.stepWithCursor("parent", async () => {
            database.exec("BEGIN IMMEDIATE");
            try {
              await resumable.checkpoint({ cursor: 1, tx: database });
              await resumable.stepWithCursor("child", () => {
                throw new Error("nested child must not run");
              });
            } finally {
              database.exec(commit ? "COMMIT" : "ROLLBACK");
            }
          });
        }),
      });
      const inserted = await client.insert(definition, {}, { maxAttempts: 1 });
      const run = await client.start();
      try {
        const row = await waitForJob(client, inserted.job.id, "discarded");
        expect(row.errors.at(-1)?.error).toBe(
          "resumable steps cannot be nested"
        );
        expect(
          Object.fromEntries(
            Object.entries(row.metadata).filter(([key]) =>
              key.startsWith("river:resumable_")
            )
          )
        ).toEqual(
          commit
            ? {
                "river:resumable_step": "parent",
                "river:resumable_cursor": { parent: 1 },
              }
            : {}
        );
      } finally {
        await run.stop();
      }
    }
  );

  test("drops a finished cursor step's cursor on later SQLite attempts", async () => {
    const { driver } = await setup();
    const definition = defineJob({ kind: "sqlite_runtime_resumable_cursor" });
    const order: string[] = [];
    const client = new Client(driver, {
      clientId: "sqlite-runtime-resumable-cursor-test",
      completionBatchSize: 1,
      leaderElectionDisabled: true,
      queues: {
        default: {
          fetchCooldown: { milliseconds: 1 },
          maxWorkers: 1,
          pollInterval: { milliseconds: 5 },
        },
      },
      retryPolicy: (_job, now) => now.add({ hours: 1 }),
      workers: new Workers().add(definition, async ({ job, resumable }) => {
        await resumable.step("a", () => {
          order.push("a");
        });
        await resumable.stepWithCursor("c", (cursor) => {
          order.push(`c:${JSON.stringify(cursor)}`);
          if (job.attempt === 1) {
            resumable.setCursor(1);
            throw new Error("retry inside c");
          }
        });
        await resumable.stepWithCursor("d", (cursor) => {
          order.push(`d:${JSON.stringify(cursor)}`);
          if (job.attempt === 2) {
            resumable.setCursor(7);
            throw new Error("retry inside d");
          }
        });
      }),
    });
    const inserted = await client.insert(definition, {});
    const run = await client.start();
    try {
      const first = await waitForJob(client, inserted.job.id, "retryable");
      expect(first.metadata["river:resumable_step"]).toBe("a");
      expect(first.metadata["river:resumable_cursor"]).toEqual({ c: 1 });
      await client.jobs.retry(inserted.job.id);

      const second = await waitForJob(client, inserted.job.id, "retryable");
      expect(second.metadata["river:resumable_step"]).toBe("c");
      await client.jobs.retry(inserted.job.id);

      await waitForJob(client, inserted.job.id, "completed");
      // The third attempt skips the finished `c` and resumes `d` at 7.
      expect(order).toEqual(["a", "c:null", "c:1", "d:null", "d:7"]);
      const done = await client.jobs.get(inserted.job.id);
      expect(done?.metadata["river:resumable_cursor"]).toEqual({ d: 7 });
    } finally {
      await run.stop();
    }
  });

  test.each([false, true])(
    "reports an attempt that finished after a later one only as a race (refreshed row: %s)",
    async (refresh) => {
      const rows: JobRow[] = [];
      const { database, driver } = await setup();
      const job = defineJob({ kind: "sqlite_superseded" });
      const events: string[] = [];
      const client = new Client(driver, {
        completionBatchSize: 1,
        hooks: {
          beforeWork: ({ job: row }) => void rows.push(row),
          onEvent: (event) => {
            events.push(event.kind);
            if (event.kind === "job_started") rows.push(event.job);
          },
        },
        leaderElectionDisabled: true,
        queues: {
          default: {
            fetchCooldown: { milliseconds: 1 },
            maxWorkers: 1,
            pollInterval: { milliseconds: 5 },
          },
        },
        workers: new Workers().add(job, async ({ job: { id } }) => {
          // A later attempt by this client that reused the number and finished.
          database
            .prepare(
              "UPDATE river_job SET attempted_at = strftime('%Y-%m-%d %H:%M:%f', " +
                "attempted_at, '+1 second'), finalized_at = " +
                "strftime('%Y-%m-%d %H:%M:%f', 'now'), state = 'completed' " +
                "WHERE id = ?"
            )
            .run(id);
          if (refresh) await refreshRows(client, rows);
          return complete({ output: "earlier" });
        }),
      });
      const inserted = await client.insert(job, {});
      const run = await client.start();
      try {
        await waitUntil(() => events.length >= 2);
        expect(events).toEqual(["job_started", "job_race"]);
        expect(
          (await client.jobs.get(inserted.job.id))?.metadata
        ).not.toHaveProperty("output");
      } finally {
        await run.stop();
      }
    }
  );

  test.each([false, true])(
    "rejects a resumable checkpoint from an earlier attempt (refreshed row: %s)",
    async (refresh) => {
      const rows: JobRow[] = [];
      const { database, driver } = await setup();
      const job = defineJob({ kind: "sqlite_superseded_checkpoint" });
      let checkpointError: unknown;
      const client = new Client(driver, {
        completionBatchSize: 1,
        hooks: { beforeWork: ({ job: row }) => void rows.push(row) },
        leaderElectionDisabled: true,
        queues: {
          default: {
            fetchCooldown: { milliseconds: 1 },
            maxWorkers: 1,
            pollInterval: { milliseconds: 5 },
          },
        },
        workers: new Workers().add(job, async ({ job: { id }, resumable }) => {
          await resumable.stepWithCursor("step", async () => {
            // The current attempt can save its progress.
            await transaction(database, (tx) =>
              resumable.checkpoint({ cursor: "current", tx })
            );
            // A later attempt by this client that reused the number.
            database
              .prepare(
                "UPDATE river_job SET attempted_at = " +
                  "strftime('%Y-%m-%d %H:%M:%f', attempted_at, '+1 second') " +
                  "WHERE id = ?"
              )
              .run(id);
            if (refresh) await refreshRows(client, rows);
            try {
              await transaction(database, (tx) =>
                resumable.checkpoint({ cursor: "earlier", tx })
              );
            } catch (error: unknown) {
              checkpointError = error;
              throw error;
            }
          });
        }),
      });
      const inserted = await client.insert(job, {});
      const run = await client.start();
      try {
        await waitUntil(() => checkpointError !== undefined);
      } finally {
        await run.stop();
      }
      expect(checkpointError).toMatchObject({
        message: `job ${inserted.job.id} attempt 1 is no longer current`,
        name: "LifecycleError",
      });
      const row = await client.jobs.get(inserted.job.id);
      expect(row?.metadata["river:resumable_cursor"]).toEqual({
        step: "current",
      });
    }
  );

  test("fails jobs with invalid JSON columns without stalling the queue, like Go", async () => {
    const { database, driver } = await setup();
    const job = defineJob({ kind: "sqlite_runtime_invalid_json" });
    const worked: bigint[] = [];
    const client = new Client(driver, {
      leaderElectionDisabled: true,
      queues: {
        default: {
          fetchCooldown: { milliseconds: 1 },
          maxWorkers: 2,
          pollInterval: { milliseconds: 5 },
        },
      },
      // Far enough out that a failed attempt leaves its job retryable, not
      // available again at once with its errors value repaired.
      retryPolicy: () => Temporal.Instant.from("2100-01-01T00:00:00Z"),
      workers: new Workers().add(job, ({ job: { id } }) => {
        worked.push(id);
      }),
    });
    // Ordinary jobs flank the invalid ones in claim order.
    const first = await client.insert(job, {});
    const columns = ["args", "attempted_by", "errors", "metadata", "tags"];
    const invalid = new Map<string, bigint>();
    for (const column of columns) {
      const { job: inserted } = await client.insert(job, {});
      database
        .prepare(`UPDATE river_job SET ${column} = '[not json' WHERE id = ?`)
        .run(inserted.id);
      invalid.set(column, inserted.id);
    }
    const last = await client.insert(job, {});

    const run = await client.start();
    try {
      await waitForJob(client, first.job.id, "completed");
      await waitForJob(client, last.job.id, "completed");
      await waitUntilAsync(() =>
        Promise.resolve(
          [...invalid.values()].every(
            (id) =>
              database
                .prepare("SELECT state FROM river_job WHERE id = ?")
                .get(id)?.state === "retryable"
          )
        )
      );
    } finally {
      await run.stop();
    }

    // Only the ordinary jobs were worked. Each invalid value is left in
    // place, except that invalid errors text becomes a string in a new
    // array with the attempt's decode error appended.
    expect(worked.sort()).toEqual([first.job.id, last.job.id]);
    for (const [column, id] of invalid) {
      const { value } = database
        .prepare(
          `SELECT CASE WHEN typeof(${column}) = 'text' THEN ${column}
             ELSE json(${column}) END AS value
           FROM river_job WHERE id = ?`
        )
        .get(id) as { value: string };
      if (column === "errors") {
        expect(JSON.parse(value)).toEqual([
          "[not json",
          expect.objectContaining({
            attempt: 1,
            error: expect.stringContaining("job row couldn't be decoded"),
          }),
        ]);
      } else {
        expect(value).toBe("[not json");
      }
    }
  });

  test("keeps a live runtime healthy while another connection holds the write lock", async () => {
    const directory = mkdtempSync(join(tmpdir(), "river-sqlite-runtime-"));
    const path = join(directory, "river.db");
    const database = new DatabaseSync(path);
    const other = new DatabaseSync(path);
    onTestFinished(() => {
      if (other.isTransaction) other.exec("ROLLBACK");
      other.close();
      database.close();
      rmSync(directory, { force: true, recursive: true });
    });
    await migrate(database);
    using driver = testSqliteDriver(database, STRICT);
    const definition = defineJob({ kind: "sqlite_runtime_busy" });
    const client = new Client(driver, {
      clientId: "sqlite-runtime-busy-test",
      completionBatchSize: 1,
      queues: {
        default: {
          fetchCooldown: { milliseconds: 1 },
          maxWorkers: 1,
          pollInterval: { milliseconds: 1 },
        },
      },
      workers: new Workers().add(definition, () => undefined),
    });
    const run = await client.start();

    // Another process (for example a Go client) holds SQLite's write lock.
    other.exec("BEGIN IMMEDIATE");
    let ticks = 0;
    const interval = setInterval(() => {
      ticks++;
    }, 1);
    onTestFinished(() => clearInterval(interval));
    const inserted = client.insert(definition, {});
    await waitUntil(() => ticks >= 50);
    expect(run.state).toBe("running");

    other.exec("COMMIT");
    const { job } = await inserted;
    await waitForJob(client, job.id, "completed");
    await run.stop();
    expect(run.state).toBe("stopped");
  });

  test("keeps a live runtime healthy across a long caller transaction", async () => {
    const { database, driver } = await setup();
    const definition = defineJob({ kind: "sqlite_runtime_long_tx" });
    const client = new Client(driver, {
      clientId: "sqlite-runtime-long-tx-test",
      completionBatchSize: 1,
      queues: {
        default: {
          fetchCooldown: { milliseconds: 1 },
          maxWorkers: 1,
          pollInterval: { milliseconds: 1 },
        },
      },
      workers: new Workers().add(definition, () => undefined),
    });
    const run = await client.start();
    let release!: () => void;
    let transactionStarted!: () => void;
    const held = new Promise<void>((resolve) => {
      release = resolve;
    });
    const started = new Promise<void>((resolve) => {
      transactionStarted = resolve;
    });
    let insertedId = 0n;

    const pending = transaction(database, async (tx) => {
      insertedId = (await client.insert(definition, {}, { tx })).job.id;
      transactionStarted();
      await held;
    });
    await started;
    await new Promise((resolve) => setTimeout(resolve, 20));

    expect(run.state).toBe("running");
    expect(run.diagnostics.activeAttempts).toBe(0);

    release();
    await pending;
    await waitForJob(client, insertedId, "completed");
    await run.stop();

    expect(run.state).toBe("stopped");
  });

  test("saves the results batched with one that SQLite rejects", async () => {
    const { database, driver } = await setup();
    const job = defineJob({ kind: "sqlite_runtime_rejected" });
    const dropped: unknown[] = [];
    const client = new Client(driver, {
      completionBatchSize: 10,
      completionFlushInterval: { milliseconds: 60_000 },
      leaderElectionDisabled: true,
      logger: {
        debug: () => undefined,
        error: (attributes) => dropped.push(attributes),
        info: () => undefined,
        warn: () => undefined,
      },
      queues: { default: { maxWorkers: 10 } },
      workers: new Workers().add(job, () => undefined),
    });
    overrideRuntimeTiming(client, { timer: quickTimer });
    const inserted = await client.insertMany(
      Array.from({ length: 10 }, () => ({ args: {}, job }))
    );
    const rejected = inserted[6]!.job.id;
    database.exec(`
      CREATE TRIGGER reject_job BEFORE UPDATE ON river_job
      WHEN NEW.id = ${rejected} AND NEW.state = 'completed'
      BEGIN SELECT RAISE(ABORT, 'rejected'); END
    `);
    const run = await client.start();
    try {
      await waitUntil(() => dropped.length > 0);
    } finally {
      await run.stop();
    }

    expect(dropped).toEqual([
      {
        error: expect.stringContaining("rejected"),
        jobId: rejected.toString(10),
        jobs: 1,
      },
    ]);
    const { jobs } = await client.jobs.list({ orderBy: "id" });
    expect(jobs.map(({ state }) => state)).toEqual(
      jobs.map(({ id }) => (id === rejected ? "running" : "completed"))
    );
  });

  test("a poll-only client polls for its running jobs' cancellations, like Go", async () => {
    const { driver } = await setup();
    const job = defineJob({ kind: "sqlite_runtime_poll_only_cancel" });
    const client = new Client(driver, {
      leaderElectionDisabled: true,
      pollOnly: true,
      queues: {
        default: {
          fetchCooldown: { milliseconds: 1 },
          maxWorkers: 1,
          pollInterval: { milliseconds: 5 },
        },
      },
      workers: new Workers().add(
        job,
        ({ signal }) =>
          new Promise((_, reject) => {
            signal.addEventListener("abort", () => reject(signal.reason), {
              once: true,
            });
          })
      ),
    });
    const inserted = await client.insert(job, {});
    const run = await client.start();
    try {
      await waitUntilAsync(
        async () =>
          (await client.jobs.get(inserted.job.id))?.state === "running"
      );
      // Another client's cancellation reaches this one only by polling.
      await new Client(driver).jobs.cancel(inserted.job.id);
      await waitUntilAsync(
        async () =>
          (await client.jobs.get(inserted.job.id))?.state === "cancelled"
      );
    } finally {
      await run.stop();
    }
  });

  test("another client can cancel a job that a graceful stop waits for, like Go", async () => {
    const { database, driver } = await setup();
    const job = defineJob({ kind: "sqlite_runtime_cancel_while_stopping" });
    const client = new Client(driver, {
      leaderElectionDisabled: true,
      queues: { default: { maxWorkers: 1 } },
      workers: new Workers().add(
        job,
        ({ signal }) =>
          new Promise((_, reject) => {
            signal.addEventListener("abort", () => reject(signal.reason), {
              once: true,
            });
          })
      ),
    });
    const inserted = await client.insert(job, {});
    const run = await client.start();
    await waitUntilAsync(
      async () => (await client.jobs.get(inserted.job.id))?.state === "running"
    );
    const stopped = run.stop();

    // Request cancellation without a notification, which the client could
    // still receive if it has only begun to stop.
    database
      .prepare(
        "UPDATE river_job SET metadata = " +
          "jsonb_set(metadata, '$.cancel_attempted_at', '2026-01-02T03:04:05Z') WHERE id = ?"
      )
      .run(inserted.job.id);

    await stopped;
    expect((await client.jobs.get(inserted.job.id))?.state).toBe("cancelled");
  });

  test("claims only kinds with workers when fetchOnlyKnownKinds is set", async () => {
    const { driver } = await setup();
    const known = defineJob({ kind: "sqlite_runtime_known_kind" });
    const other = defineJob({ kind: "sqlite_runtime_other_kind" });
    const queues = {
      default: {
        fetchCooldown: { milliseconds: 1 },
        maxWorkers: 2,
        pollInterval: { milliseconds: 5 },
      },
    };
    const client = new Client(driver, {
      fetchOnlyKnownKinds: true,
      leaderElectionDisabled: true,
      queues,
      workers: new Workers().add(known, () => undefined),
    });
    // The other kind comes first in claim order.
    const otherJob = await client.insert(other, {});
    const knownJob = await client.insert(known, {});

    const run = await client.start();
    await waitForJob(client, knownJob.job.id, "completed");
    await run.stop();

    // Left available without using an attempt, for a client that knows it.
    expect(await client.jobs.get(otherJob.job.id)).toMatchObject({
      attempt: 0,
      errors: [],
      state: "available",
    });
    const otherClient = new Client(driver, {
      leaderElectionDisabled: true,
      queues,
      workers: new Workers().add(other, () => undefined),
    });
    const otherRun = await otherClient.start();
    await waitForJob(otherClient, otherJob.job.id, "completed");
    await otherRun.stop();
  });
});

async function setup(): Promise<{
  database: DatabaseSync;
  driver: SqliteRuntime;
}> {
  const driver = testSqliteMemory(STRICT);
  const database = driver.connect();
  onTestFinished(() => {
    database.close();
    driver.close();
  });
  await migrate(database);
  return { database, driver };
}

async function migrate(database: DatabaseSync): Promise<void> {
  const moduleUrl = new URL("../../../migrate/dist/index.js", import.meta.url);
  const migrationModule = (await import(moduleUrl.href)) as {
    createMigrator(target: { database: DatabaseSync }): {
      migrateUp(): Promise<unknown>;
    };
  };
  await migrationModule.createMigrator({ database }).migrateUp();
}

async function waitForJob(
  client: Client,
  id: bigint,
  state: string
): Promise<
  Awaited<ReturnType<Client["jobs"]["get"]>> & { metadata: JsonObject }
> {
  for (let index = 0; index < 1_000; index++) {
    const job = await client.jobs.get(id);
    if (job?.state === state) return job;
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
  throw new Error(`job ${id} did not reach ${state}`);
}

/** Wait up to six seconds, covering a few two-second cancellation polls. */
async function waitUntilAsync(
  condition: () => Promise<boolean>
): Promise<void> {
  const deadline = Date.now() + 6_000;
  while (!(await condition())) {
    if (Date.now() > deadline) throw new Error("condition was not reached");
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

async function waitUntil(condition: () => boolean): Promise<void> {
  for (let index = 0; index < 1_000; index++) {
    if (condition()) return;
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
  throw new Error("condition was not reached");
}
