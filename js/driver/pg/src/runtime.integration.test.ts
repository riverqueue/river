import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";

import {
  afterAll,
  afterEach,
  beforeAll,
  describe,
  expect,
  it,
  onTestFinished,
} from "vitest";
import pg from "pg";
import {
  Client,
  complete,
  defineJob,
  parseJson,
  type JobRow,
  type JsonValue,
  type Logger,
  periodicJob,
  Workers,
} from "riverqueue";
import {
  overrideRuntimeTiming,
  type RuntimeTimer,
} from "riverqueue/unstable-driver";
import { JSON_ARGS } from "../../../src/testdata/json-args.js";
import { PgDriver } from "./driver.js";

const TEST_DATABASE_URL =
  process.env.TEST_DATABASE_URL ??
  "postgres://localhost:5432/river_test?sslmode=disable";
const filePrefix = `js_pgrt_${Math.random().toString(36).slice(2, 10)}`;
const migrationDirectory = fileURLToPath(
  new URL("../../../migrate/migrations/postgres/main/", import.meta.url)
);

interface LogEntry {
  readonly attributes: Readonly<Record<string, unknown>> | undefined;
  readonly level: string;
  readonly message: string;
}

function recordingLogger(entries: LogEntry[]): Logger {
  const log =
    (level: string) =>
    (attributes: Readonly<Record<string, unknown>>, message: string) => {
      entries.push({ attributes, level, message });
    };
  return {
    debug: log("debug"),
    error: log("error"),
    info: log("info"),
    warn: log("warn"),
  };
}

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

describe("Postgres runtime resilience", () => {
  let admin: pg.Pool;

  beforeAll(async () => {
    admin = new pg.Pool({ connectionString: TEST_DATABASE_URL });
    await admin.query("SELECT 1");
  });

  afterAll(async () => {
    await admin.end();
  });

  afterEach(async () => {
    await admin.query("DELETE FROM river_job WHERE kind LIKE $1", [
      `${filePrefix}%`,
    ]);
    await admin.query("DELETE FROM river_queue WHERE name LIKE $1", [
      `${filePrefix}%`,
    ]);
  });

  async function migrate(schema: string): Promise<void> {
    for (const file of (await readdir(migrationDirectory))
      .filter((name) => name.endsWith(".up.sql"))
      .sort()) {
      const migration = await readFile(join(migrationDirectory, file), "utf8");
      await admin.query(
        migration.replaceAll("/* TEMPLATE: schema */", `"${schema}".`)
      );
    }
  }

  it("fails over within a second of a leader's resignation, like Go", async () => {
    // A schema of its own, so no other test's client contends for leadership.
    const schema = `${filePrefix}_failover`;
    await admin.query(`CREATE SCHEMA "${schema}"`);
    try {
      await migrate(schema);
      const job = defineJob({ kind: `${filePrefix}_failover` });
      const client = (clientId: string) =>
        new Client(new PgDriver(admin, { schema }), {
          clientId,
          queues: { [`${filePrefix}_failover`]: { maxWorkers: 1 } },
          workers: new Workers().add(job, () => undefined),
        });
      const first = await client("first").start();
      const second = await client("second").start();
      try {
        await waitFor(() => first.diagnostics.maintenance?.isLeader === true);
        expect(second.diagnostics.maintenance?.isLeader).toBe(false);

        // With the default five second election interval, only the
        // resignation notification explains a prompt failover.
        const stopped = Date.now();
        await first.stop();
        await waitFor(
          () => second.diagnostics.maintenance?.isLeader === true,
          1_000
        );
        expect(Date.now() - stopped).toBeLessThan(1_000);
      } finally {
        await first.stop();
        await second.stop();
      }
    } finally {
      await admin.query(`DROP SCHEMA "${schema}" CASCADE`);
    }
  });

  it("lets another client cancel a job that a graceful stop waits for, like Go", async () => {
    const name = `${filePrefix}_cancel_while_stopping`;
    const driver = new PgDriver(admin);
    const job = defineJob({ kind: name });
    const client = new Client(driver, {
      leaderElectionDisabled: true,
      queues: { [name]: { maxWorkers: 1 } },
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
    const inserted = await client.insert(job, {}, { queue: name });
    const run = await client.start();
    await waitFor(() => run.diagnostics.activeAttempts === 1);
    const stopped = run.stop();

    // Request cancellation without a notification, which the client could
    // still receive if it has only begun to stop.
    await admin.query(
      `UPDATE river_job SET metadata = metadata || '{"cancel_attempted_at":"2026-01-02T03:04:05Z"}' WHERE id = $1`,
      [inserted.job.id]
    );

    await stopped;
    expect((await client.jobs.get(inserted.job.id))?.state).toBe("cancelled");
  });

  it("keeps args that are any JSON value through every operation", async () => {
    // A schema of its own, so no other test's client contends for leadership.
    const schema = `${filePrefix}_any_json`;
    await admin.query(`CREATE SCHEMA "${schema}"`);
    onTestFinished(async () => {
      await admin.query(`DROP SCHEMA "${schema}" CASCADE`);
    });
    await migrate(schema);
    const definition = defineJob({ kind: "any_json" });
    const worked: JsonValue[] = [];
    const workers = new Workers().add(definition, ({ job }) => {
      worked.push(job.args);
      expect(job.rawArgs).toEqual(job.args);
      if (job.attempt === 1) throw new Error("temporary failure");
    });
    const client = new Client(new PgDriver(admin, { schema }), {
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

    const storedArgs = async () => {
      const { rows } = await admin.query<{ args: string }>(
        `SELECT args::text FROM "${schema}".river_job ORDER BY id`
      );
      return rows.map(({ args }) => parseJson(args));
    };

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
    expect(await storedArgs()).toEqual(expected);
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
    expect(await storedArgs()).toEqual(expected);
    const listed = await client.jobs.list({ orderBy: "id" });
    expect(listed.jobs.map(({ args }) => args)).toEqual(expected);

    const run = await client.start();
    try {
      // Each job fails once, and the periodic job is inserted once.
      const attempts = 2 * (expected.length + 1);
      await waitFor(() => worked.length === attempts, 15_000);
    } finally {
      await run.stop();
    }
    const sorted = (args: readonly JsonValue[]) =>
      args.map((value) => JSON.stringify(value)).sort();
    const everyJob = [...expected, ["periodic"]];
    expect(sorted(worked)).toEqual(sorted([...everyJob, ...everyJob]));
  }, 30_000);

  it("keeps inserting periodic jobs due with one that can't be inserted", async () => {
    // A schema of its own, so no other test's client contends for leadership.
    const schema = `${filePrefix}_periodic_rejected`;
    await admin.query(`CREATE SCHEMA "${schema}"`);
    onTestFinished(async () => {
      await admin.query(`DROP SCHEMA "${schema}" CASCADE`);
    });
    await migrate(schema);
    const healthy = defineJob({ kind: "periodic_healthy" });
    const rejected = defineJob({ kind: "periodic_rejected" });
    const schedule = {
      every: { milliseconds: 200 },
      runOnStart: true,
    } as const;
    const client = new Client(new PgDriver(admin, { schema }), {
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
      await waitFor(async () => (await count("periodic_healthy")) >= 3, 6_000);
    } finally {
      await running.stop();
    }
    expect(await count("periodic_rejected")).toBe(0);
  }, 30_000);

  it("rejects a non-ISO DateStyle with a configuration error", async () => {
    const url = new URL(TEST_DATABASE_URL);
    url.searchParams.set("options", "-c DateStyle=SQL,DMY");
    const pool = new pg.Pool({ connectionString: url.toString(), max: 1 });
    try {
      const client = new Client(new PgDriver(pool));
      const job = defineJob({ kind: `${filePrefix}_date_style` });

      await expect(client.insert(job, {})).rejects.toMatchObject({
        message: expect.stringContaining(
          'River needs Postgres\'s DateStyle to be ISO, not "SQL, DMY"'
        ),
        name: "ConfigurationError",
      });
    } finally {
      await pool.end();
    }
  });

  it("fails to start without claiming when LISTEN fails, like Go", async () => {
    const queue = `${filePrefix}_listen_fails`;
    const job = defineJob({ kind: `${filePrefix}_listen_fails` });
    // A pooler or server that rejects LISTEN, as some proxies do.
    const pool = new pg.Pool({ connectionString: TEST_DATABASE_URL });
    pool.on("connect", (connection) => {
      const query = connection.query.bind(connection) as (
        ...args: unknown[]
      ) => unknown;
      Object.assign(connection, {
        query: (...args: unknown[]) =>
          typeof args[0] === "string" && args[0].startsWith("LISTEN ")
            ? Promise.reject(
                Object.assign(new Error("LISTEN is not supported"), {
                  code: "0A000",
                })
              )
            : query(...args),
      });
    });
    try {
      const client = new Client(new PgDriver(pool), {
        leaderElectionDisabled: true,
        queues: {
          [queue]: {
            fetchCooldown: { milliseconds: 1 },
            maxWorkers: 1,
            pollInterval: { milliseconds: 5 },
          },
        },
        workers: new Workers().add(job, () => undefined),
      });
      const inserted = await client.insert(job, {}, { queue });

      await expect(client.start()).rejects.toThrow("LISTEN is not supported");
      expect(await jobState(admin, inserted.job.id)).toBe("available");
    } finally {
      await pool.end();
    }
  });

  it("keeps a committed transactional completion after a handler error", async () => {
    const queue = `${filePrefix}_tx_commit`;
    const job = defineJob({ kind: `${filePrefix}_tx_commit` });
    const events: string[] = [];
    let errorHandlerCalls = 0;
    const client = new Client(new PgDriver(admin), {
      completionBatchSize: 1,
      errorHandler: () => {
        errorHandlerCalls++;
      },
      hooks: {
        onEvent: ({ kind }) => {
          events.push(kind);
        },
      },
      leaderElectionDisabled: true,
      queues: {
        [queue]: {
          fetchCooldown: { milliseconds: 1 },
          maxWorkers: 1,
          pollInterval: { milliseconds: 5 },
        },
      },
      workers: new Workers().add(job, async ({ completeTx }) => {
        const tx = await admin.connect();
        try {
          await tx.query("BEGIN");
          await completeTx(tx, { output: { committed: true } });
          await tx.query("COMMIT");
        } finally {
          tx.release();
        }
        throw new Error("after commit");
      }),
    });
    const inserted = await client.insert(job, {}, { queue });
    const run = await client.start();
    try {
      await waitFor(
        async () => (await jobState(admin, inserted.job.id)) === "completed"
      );
      await waitFor(() => events.includes("job_completed"));
      expect((await client.jobs.get(inserted.job.id))?.metadata.output).toEqual(
        {
          committed: true,
        }
      );
      expect(errorHandlerCalls).toBe(1);
      expect(events.filter((kind) => kind === "job_completed")).toHaveLength(1);
      expect(events).not.toContain("job_failed");
      expect(events).not.toContain("job_race");
    } finally {
      await run.stop();
    }
  });

  it("falls back to normal completion after transactional rollback", async () => {
    const queue = `${filePrefix}_tx_rollback`;
    const job = defineJob({ kind: `${filePrefix}_tx_rollback` });
    const events: string[] = [];
    const client = new Client(new PgDriver(admin), {
      completionBatchSize: 1,
      hooks: {
        onEvent: ({ kind }) => {
          events.push(kind);
        },
      },
      leaderElectionDisabled: true,
      queues: {
        [queue]: {
          fetchCooldown: { milliseconds: 1 },
          maxWorkers: 1,
          pollInterval: { milliseconds: 5 },
        },
      },
      workers: new Workers().add(job, async ({ completeTx }) => {
        const tx = await admin.connect();
        try {
          await tx.query("BEGIN");
          await completeTx(tx, { output: { rolledBack: true } });
          await tx.query("ROLLBACK");
        } finally {
          tx.release();
        }
      }),
    });
    const inserted = await client.insert(job, {}, { queue });
    const run = await client.start();
    try {
      await waitFor(
        async () => (await jobState(admin, inserted.job.id)) === "completed"
      );
      await waitFor(() => events.includes("job_completed"));
      expect(
        (await client.jobs.get(inserted.job.id))?.metadata
      ).not.toHaveProperty("output");
      expect(events.filter((kind) => kind === "job_completed")).toHaveLength(1);
      expect(events).not.toContain("job_race");
    } finally {
      await run.stop();
    }
  });

  it.each([false, true])(
    "reports an attempt that finished after a later one only as a race (refreshed row: %s)",
    async (refresh) => {
      const rows: JobRow[] = [];
      const queue = `${filePrefix}_superseded_${refresh}`;
      const job = defineJob({ kind: queue });
      const events: string[] = [];
      const client = new Client(new PgDriver(admin), {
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
          [queue]: {
            fetchCooldown: { milliseconds: 1 },
            maxWorkers: 1,
            pollInterval: { milliseconds: 5 },
          },
        },
        workers: new Workers().add(job, async ({ job: { id } }) => {
          // A later attempt by this client that reused the number and finished.
          await admin.query(
            "UPDATE river_job SET attempted_at = attempted_at + interval '1 second', " +
              "finalized_at = now(), state = 'completed' WHERE id = $1",
            [id.toString(10)]
          );
          if (refresh) await refreshRows(client, rows);
          return complete({ output: "earlier" });
        }),
      });
      const inserted = await client.insert(job, {}, { queue });
      const run = await client.start();
      try {
        await waitFor(() => events.length >= 2);
        expect(events).toEqual(["job_started", "job_race"]);
        expect(
          (await client.jobs.get(inserted.job.id))?.metadata
        ).not.toHaveProperty("output");
      } finally {
        await run.stop();
      }
    }
  );

  it.each([false, true])(
    "rejects a resumable checkpoint from an earlier attempt (refreshed row: %s)",
    async (refresh) => {
      const rows: JobRow[] = [];
      const queue = `${filePrefix}_superseded_checkpoint_${refresh}`;
      const job = defineJob({ kind: queue });
      let checkpointError: unknown;
      const client = new Client(new PgDriver(admin), {
        completionBatchSize: 1,
        hooks: { beforeWork: ({ job: row }) => void rows.push(row) },
        leaderElectionDisabled: true,
        queues: {
          [queue]: {
            fetchCooldown: { milliseconds: 1 },
            maxWorkers: 1,
            pollInterval: { milliseconds: 5 },
          },
        },
        workers: new Workers().add(job, async ({ job: { id }, resumable }) => {
          await resumable.stepWithCursor("step", async () => {
            // The current attempt can save its progress.
            await resumable.checkpoint({ cursor: "current", tx: admin });
            // A later attempt by this client that reused the number.
            await admin.query(
              "UPDATE river_job SET attempted_at = attempted_at + interval '1 second' " +
                "WHERE id = $1",
              [id.toString(10)]
            );
            if (refresh) await refreshRows(client, rows);
            try {
              await resumable.checkpoint({ cursor: "earlier", tx: admin });
            } catch (error: unknown) {
              checkpointError = error;
              throw error;
            }
          });
        }),
      });
      const inserted = await client.insert(job, {}, { queue });
      const run = await client.start();
      try {
        await waitFor(() => checkpointError !== undefined);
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

  it("bounds concurrent work to the caller-owned Postgres pool", async () => {
    const applicationName = `${filePrefix}_pool`;
    const pool = new pg.Pool({
      application_name: applicationName,
      connectionString: TEST_DATABASE_URL,
      max: 4,
    });
    const queue = `${filePrefix}_pool`;
    const job = defineJob({ kind: `${filePrefix}_pool` });
    const client = new Client(new PgDriver(pool), {
      completionBatchSize: 1,
      leaderElectionDisabled: true,
      queues: {
        [queue]: {
          fetchCooldown: { milliseconds: 1 },
          maxWorkers: 4,
          pollInterval: { milliseconds: 5 },
        },
      },
      workers: new Workers().add(job, async () => {
        await new Promise((resolve) => setTimeout(resolve, 20));
      }),
    });
    const run = await client.start();
    try {
      await Promise.all(
        Array.from({ length: 20 }, () => client.insert(job, {}, { queue }))
      );
      let maximumConnections = 0;
      await waitFor(async () => {
        const connections = await admin.query<{ count: string }>(
          "SELECT count(*)::text AS count FROM pg_stat_activity " +
            "WHERE application_name = $1",
          [applicationName]
        );
        const count = Number(connections.rows[0]?.count);
        maximumConnections = Math.max(maximumConnections, count);
        expect(count).toBeLessThanOrEqual(4);
        const completed = await admin.query<{ count: string }>(
          "SELECT count(*)::text AS count FROM river_job WHERE kind = $1 AND state = 'completed'",
          [job.kind]
        );
        return Number(completed.rows[0]?.count) === 20;
      }, 5_000);
      expect(maximumConnections).toBeGreaterThan(0);
    } finally {
      await run.stop();
      await pool.end();
    }
  });

  it("saves the results batched with one that Postgres rejects", async () => {
    const queue = `${filePrefix}_rejected`;
    const job = defineJob({ kind: `${filePrefix}_rejected` });
    const logs: LogEntry[] = [];
    const client = new Client(new PgDriver(admin), {
      completionBatchSize: 10,
      completionFlushInterval: { milliseconds: 60_000 },
      leaderElectionDisabled: true,
      logger: recordingLogger(logs),
      queues: { [queue]: { maxWorkers: 10 } },
      workers: new Workers().add(job, ({ job: row }) => {
        // Postgres can't store a NUL character.
        if ((row.args as { bad: boolean }).bad)
          throw new Error("bad \0 output");
      }),
    });
    overrideRuntimeTiming(client, { timer: quickTimer });
    const inserted = await client.insertMany(
      Array.from({ length: 10 }, (_, index) => ({
        args: { bad: index === 6 },
        job,
        options: { queue },
      }))
    );
    const run = await client.start();
    try {
      await waitFor(() => logs.some(({ level }) => level === "error"));
    } finally {
      await run.stop();
    }

    const states = await Promise.all(
      inserted.map(({ job: { id } }) => jobState(admin, id))
    );
    expect(states).toEqual(
      states.map((_, index) => (index === 6 ? "running" : "completed"))
    );
    expect(logs.filter(({ level }) => level === "error")).toEqual([
      {
        attributes: {
          error: expect.stringContaining("unsupported Unicode escape sequence"),
          jobId: inserted[6]!.job.id.toString(10),
          jobs: 1,
        },
        level: "error",
        message: expect.stringContaining("dropped completions"),
      },
    ]);
  });

  it("stores an error cut in the middle of an emoji", async () => {
    const queue = `${filePrefix}_emoji`;
    const job = defineJob({ kind: `${filePrefix}_emoji` });
    const client = new Client(new PgDriver(admin), {
      defaultInsertOptions: { maxAttempts: 1, queue },
      leaderElectionDisabled: true,
      queues: { [queue]: { maxWorkers: 1 } },
      workers: new Workers().add(job, () => {
        throw new Error(`${"x".repeat(32_767)}\u{1f600}`);
      }),
    });
    const { job: inserted } = await client.insert(job, {});
    const run = await client.start();
    try {
      await waitFor(
        async () => (await jobState(admin, inserted.id)) === "discarded"
      );
    } finally {
      await run.stop();
    }
    expect((await client.jobs.get(inserted.id))?.errors[0]?.error).toBe(
      `${"x".repeat(32_767)}\ufffd`
    );
  });

  it("keeps working when a row lock outlasts the statement timeout", async () => {
    // A DBA guardrail such as `ALTER ROLE ... SET statement_timeout` plus a
    // row lock held by another session (an admin transaction, a UI, or
    // another engine's update) makes the first completion attempt fail with
    // SQLSTATE 57014. The runtime must retry instead of failing.
    const pool = new pg.Pool({
      connectionString: TEST_DATABASE_URL,
      options: "-c statement_timeout=200",
    });
    const queue = `${filePrefix}_lock`;
    const job = defineJob({ kind: `${filePrefix}_lock` });
    const started: bigint[] = [];
    const logs: LogEntry[] = [];
    const client = new Client(new PgDriver(pool), {
      completionFlushInterval: { milliseconds: 1 },
      logger: recordingLogger(logs),
      leaderElectionDisabled: true,
      queues: {
        [queue]: {
          fetchCooldown: { milliseconds: 10 },
          maxWorkers: 2,
          pollInterval: { milliseconds: 50 },
        },
      },
      workers: new Workers().add(job, async ({ job: row }) => {
        started.push(row.id);
        await new Promise((resolve) => setTimeout(resolve, 100));
      }),
    });
    const run = await client.start();
    try {
      const first = await client.insert(job, {}, { queue });
      await waitFor(() => started.includes(first.job.id));

      const locker = await admin.connect();
      try {
        await locker.query("BEGIN");
        await locker.query(
          "SELECT id FROM river_job WHERE id = $1 FOR UPDATE",
          [first.job.id.toString(10)]
        );
        // Hold the lock past the handler and the statement timeout.
        await waitFor(() =>
          logs.some(({ attributes }) =>
            String(attributes?.error).includes("57014")
          )
        );
      } finally {
        await locker.query("ROLLBACK");
        locker.release();
      }

      await waitFor(
        async () => (await jobState(admin, first.job.id)) === "completed",
        5_000
      );
      expect(run.state).toBe("running");

      const second = await client.insert(job, {}, { queue });
      await waitFor(
        async () => (await jobState(admin, second.job.id)) === "completed",
        5_000
      );
      expect(logs).toContainEqual(
        expect.objectContaining({
          attributes: expect.objectContaining({ attempt: 1, retryable: true }),
          level: "warn",
          message: "River completion persistence attempt failed",
        })
      );
    } finally {
      await run.stop({ timeout: { milliseconds: 5_000 } });
      await pool.end();
    }
    expect(run.state).toBe("stopped");
  });
});

async function jobState(pool: pg.Pool, id: bigint): Promise<string> {
  const result = await pool.query<{ state: string }>(
    "SELECT state::text AS state FROM river_job WHERE id = $1",
    [id.toString(10)]
  );
  return result.rows[0]?.state ?? "missing";
}

async function waitFor(
  predicate: () => boolean | Promise<boolean>,
  timeoutMs = 2_000
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!(await predicate())) {
    if (Date.now() > deadline) throw new Error("condition was not reached");
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}
