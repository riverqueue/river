import { AssertionError } from "node:assert";

import {
  Client,
  defineJob,
  exactJsonNumber,
  isJsonObject,
  PayloadValidationError,
  snooze,
  Workers,
  type InsertClient,
} from "riverqueue";
import { createJobArgsTransformPlugin } from "riverqueue/unstable-driver";
import { describe, expect, expectTypeOf, test, vi } from "vitest";
import { z } from "zod";

import { SqliteDriver } from "../../driver/sqlite/src/index.js";
import { createMigrator } from "../../migrate/src/index.js";
import {
  createTestClient,
  requireInserted,
  requireInsertedInDatabase,
  requireManyInserted,
  requireNotInserted,
  requireNotInsertedInDatabase,
  testJob,
  workOnce,
} from "./index.js";
import type {
  ExpectedInsertion,
  JobListingClient,
  TestInsertion,
} from "./index.js";

const emailJob = defineJob({
  defaults: { maxAttempts: 7, priority: 3, queue: "testing" },
  kind: "test_email",
  schema: z.object({
    message: z.string().transform((message) => message.trim()),
  }),
});

const lookupJob = defineJob<{ id: number; note?: string }>()({
  kind: "lookup",
});

/** Plugins that store the args `x` as `{ outer: { inner: x } }`. */
const wrappingPlugins = ["inner", "outer"].map((key) =>
  createJobArgsTransformPlugin({
    name: key,
    onInsert: ({ args, encodedArgs }) => ({
      args: { [key]: args },
      encodedArgs: `{"${key}":${encodedArgs}}`,
    }),
    onRead: ({ args }) => {
      const value = isJsonObject(args) ? args[key] : undefined;
      if (value === undefined) throw new TypeError(`expected ${key}`);
      return value;
    },
  })
);

describe("testJob", () => {
  test("validates input like the runtime and applies definition defaults", async () => {
    const now = Temporal.Instant.from("2026-08-30T20:00:00.123456789Z");
    const job = await testJob(
      emailJob,
      { message: " hello " },
      {
        attempt: 4,
        id: 9_007_199_254_740_993n,
        metadata: { source: "test" },
        now,
        state: "retryable",
      }
    );

    expectTypeOf(job.args).toEqualTypeOf<{ message: string }>();
    expect(job).toMatchObject({
      args: { message: "hello" },
      attempt: 4,
      attemptedAt: now,
      attemptedBy: ["riverqueue-test"],
      createdAt: now,
      id: 9_007_199_254_740_993n,
      kind: "test_email",
      maxAttempts: 7,
      metadata: { source: "test" },
      priority: 3,
      queue: "testing",
      rawArgs: { message: " hello " },
      state: "retryable",
    });
    await expect(
      testJob(emailJob, { message: 1 } as unknown as { message: string })
    ).rejects.toSatisfy(
      (error: unknown) =>
        error instanceof PayloadValidationError && error.phase === "work"
    );
  });
});

describe("workOnce", () => {
  test("preserves completed steps when the worker snoozes", async () => {
    const job = await testJob(emailJob, { message: "snooze" });
    const result = await workOnce(job, async ({ resumable }) => {
      await resumable.step("first", () => undefined);
      return snooze({ seconds: 60 });
    });
    expect(result.metadata).toEqual({ "river:resumable_step": "first" });
  });

  test("persists metadata and suppressed resumable errors like the runtime", async () => {
    const job = await testJob(emailJob, { message: "resume" });
    let firstRuns = 0;
    const first = await workOnce(job, async ({ resumable, setMetadata }) => {
      setMetadata("application", true);
      await resumable.step("first", () => {
        firstRuns++;
      });
      await resumable
        .step("second", () => {
          throw new Error("retry");
        })
        .catch(() => undefined);
    });
    expect(first.status).toBe("failed");
    expect(first.metadata).toEqual({
      application: true,
      "river:resumable_step": "first",
    });
    const second = await workOnce(
      { ...job, attempt: 2, metadata: first.metadata },
      async ({ resumable }) => {
        await resumable.step("first", () => {
          firstRuns++;
        });
        await resumable.step("second", () => undefined);
      }
    );
    expect(second.status).toBe("succeeded");
    expect(firstRuns).toBe(1);
  });

  test("captures output, logs, outcomes, and errors", async () => {
    const job = await testJob(emailJob, { message: "work once" });
    const worked = await workOnce(job, ({ job, logger, recordOutput }) => {
      logger.info({ id: job.id.toString(10) }, "working");
      recordOutput({ delivered: true });
      return snooze({ seconds: 30 });
    });

    expect(worked).toMatchObject({
      logs: [
        {
          attributes: { id: "1" },
          level: "info",
          message: "working",
        },
      ],
      outcome: {
        duration: Temporal.Duration.from({ seconds: 30 }),
        type: "snooze",
      },
      output: { delivered: true },
      status: "succeeded",
    });

    const error = new Error("worker failed");
    const failed = await workOnce(job, () => {
      throw error;
    });
    expect(failed).toMatchObject({ error, status: "failed" });
  });

  test("runs the handler registered in a Workers bundle with its timeout", async () => {
    const workers = new Workers().add(
      emailJob,
      async ({ job, signal }) => {
        await new Promise((resolve) => setTimeout(resolve, 50));
        signal.throwIfAborted();
        return job.args.message.length > 0 ? undefined : undefined;
      },
      { timeout: { milliseconds: 1 } }
    );
    const job = await testJob(emailJob, { message: "timeout" });

    const worked = await workOnce(job, workers);

    expect(worked.status).toBe("failed");
    await expect(
      workOnce({ ...job, kind: "unknown" }, workers)
    ).rejects.toBeInstanceOf(AssertionError);
  });

  test("records insertions from ctx.client and makes transactions explicit", async () => {
    const job = await testJob(emailJob, { message: "steps" });
    const followUp = defineJob({ kind: "follow_up" });
    const worked = await workOnce(
      job,
      async ({ client, completeTx, resumable }) => {
        await resumable.step("first", () => undefined);
        await client.insert(followUp, { from: job.id.toString(10) });
        await expect(completeTx({})).rejects.toThrow(
          'does not support "transactional completion"'
        );
      }
    );

    expect(worked.status).toBe("succeeded");
  });
});

describe("createTestClient", () => {
  test("records exact deterministic insertions and transactions", async () => {
    interface ApplicationTransaction {
      readonly name: string;
    }
    const now = Temporal.Instant.from("2026-08-30T21:00:00.123456789Z");
    const testClient = createTestClient<ApplicationTransaction>({
      now: () => now,
      startingId: 100n,
    });
    expectTypeOf(testClient.client).toEqualTypeOf<
      InsertClient<ApplicationTransaction>
    >();
    const tx = { name: "application transaction" };
    const result = await testClient.client.insert(
      emailJob,
      { message: "inserted" },
      { tx }
    );

    expect(result.job).toMatchObject({ createdAt: now, id: 100n });
    expect(testClient.insertions).toHaveLength(1);
    expect(testClient.insertions[0]).toMatchObject({
      job: { args: { message: "inserted" }, kind: "test_email" },
      transaction: tx,
    });
  });

  test("asserts on insertions like rivertest", async () => {
    const other = defineJob({ kind: "other_job" });
    const { client, insertions } = createTestClient();
    await client.insert(emailJob, { message: "one" }, { priority: 1 });
    await client.insertMany([
      { args: { n: 1 }, job: other },
      { args: { message: "two" }, job: emailJob },
    ]);

    const inserted = requireInserted(insertions, emailJob, {
      args: { message: "one" },
      priority: 1,
    });
    expectTypeOf(inserted.args).toEqualTypeOf<{ message: string }>();
    expect(inserted.queue).toBe("testing");
    expect(() => requireInserted(insertions, emailJob)).toThrow(AssertionError);
    requireNotInserted(insertions, emailJob, { args: { message: "three" } });
    expect(() => requireNotInserted(insertions, other)).toThrow(AssertionError);
    expect(
      requireManyInserted(insertions, [
        { job: emailJob, queue: "testing" },
        { args: { n: 1 }, job: other },
        { job: emailJob },
      ])
    ).toHaveLength(3);
    expect(() =>
      requireManyInserted(insertions, [{ job: emailJob }, { job: other }])
    ).toThrow(AssertionError);
  });

  test("builds and matches args that aren't objects", async () => {
    const sum = defineJob({ kind: "sum", schema: z.array(z.number()) });
    const plain = defineJob({ kind: "plain" });
    const { client, insertions } = createTestClient();
    await client.insert(sum, [1, 2, 3]);
    await client.insert(plain, null);

    const job = await testJob(sum, [1, 2, 3]);
    expectTypeOf(job.args).toEqualTypeOf<number[]>();
    expect([job.args, job.rawArgs]).toEqual([
      [1, 2, 3],
      [1, 2, 3],
    ]);
    requireInserted(insertions, sum, { args: [1, 2, 3] });
    // A list matches as a whole, unlike an object's fields.
    requireNotInserted(insertions, sum, { args: [1, 2] });
    expect(() =>
      // @ts-expect-error -- Lists match whole, so every item is required.
      requireInserted(insertions, sum, { args: [undefined] })
    ).toThrow();
    const nullable = defineJob({
      kind: "nullable",
      schema: z.tuple([z.number(), z.string()]).nullable(),
    });
    requireNotInserted(insertions, nullable, { args: null });
    requireNotInserted(insertions, nullable, { args: [1, "a"] });
    // @ts-expect-error -- The same is true of a list in a union.
    requireNotInserted(insertions, nullable, { args: [1] });
    requireInserted(insertions, plain, { args: null });
    requireNotInserted(insertions, plain, { args: {} });
    requireNotInserted(insertions, plain, { args: "null" });
  });

  test("matches any fields of an object with a rawJSON field", async () => {
    // It looks like an ExactJsonNumber to TypeScript, but is an ordinary object.
    const imported = defineJob<{ rawJSON: string; source?: string }>()({
      kind: "imported",
    });
    const { client, insertions } = createTestClient();
    await client.insert(imported, { rawJSON: "1", source: "a" });
    requireInserted(insertions, imported, { args: { source: "a" } });
  });

  test("asserts on producer args when a plugin stores another form", async () => {
    const plain = defineJob({ kind: "plain" });
    const { client, insertions } = createTestClient({
      plugins: wrappingPlugins,
    });
    await client.insert(lookupJob, { id: 42, note: "first" });
    const list = [1, exactJsonNumber("9007199254740993")];
    await client.insert(plain, list);

    const job = requireInserted(insertions, lookupJob, { args: { id: 42 } });
    expectTypeOf(job.args).toEqualTypeOf<{ id: number; note?: string }>();
    expect(job.args).toEqual({ id: 42, note: "first" });
    expect(job.args.id.toFixed()).toBe("42");
    requireInserted(insertions, plain, { args: list });
    requireNotInserted(insertions, lookupJob, { args: { id: 43 } });
    expect(() =>
      requireInserted(insertions, lookupJob, { args: { id: 43 } })
    ).toThrow('inserted: [{"args":{"id":42,"note":"first"}');
    expect(
      requireManyInserted(insertions, [
        { args: { id: 42 }, job: lookupJob },
        { args: list, job: plain },
      ]).map(({ args }) => args)
    ).toEqual([{ id: 42, note: "first" }, list]);

    // The log itself has what would be stored.
    expect(insertions.map(({ job }) => job.args)).toEqual([
      { outer: { inner: { id: 42, note: "first" } } },
      { outer: { inner: list } },
    ]);
  });

  test("leaves other kinds as stored when a plugin stores another form", async () => {
    const read: string[] = [];
    const secret = defineJob({ kind: "secret" });
    const unreadable = defineJob({ kind: "unreadable" });
    const { client, insertions } = createTestClient({
      plugins: [
        createJobArgsTransformPlugin({
          name: "hide",
          onInsert: () => ({ args: "opaque", encodedArgs: '"opaque"' }),
          onRead: ({ kind }) => {
            read.push(kind);
            if (kind === "unreadable") throw new Error("can't read args");
            return kind === "lookup" ? { id: 42 } : { password: "hunter2" };
          },
        }),
      ],
    });
    await client.insert(lookupJob, { id: 42 });
    await client.insert(secret, { password: "hunter2" });
    // The client can't return this job, but it has already been recorded.
    await expect(client.insert(unreadable, {})).rejects.toThrow(
      "can't read args"
    );
    read.length = 0;

    requireInserted(insertions, lookupJob, { args: { id: 42 } });
    requireNotInserted(insertions, lookupJob, { args: { id: 43 } });
    expect(() =>
      requireInserted(insertions, lookupJob, { args: { id: 43 } })
    ).toThrow(
      'inserted: [{"args":{"id":42},"kind":"lookup","queue":"default"},' +
        '{"args":"opaque","kind":"secret","queue":"default"},' +
        '{"args":"opaque","kind":"unreadable","queue":"default"}]'
    );
    // Once for each assertion, including the one that failed.
    expect(read).toEqual(["lookup", "lookup", "lookup"]);

    // Args aren't read or printed if another field rules the job out, or if
    // the assertion doesn't compare them.
    read.length = 0;
    requireNotInserted(insertions, unreadable, {
      args: { id: 1 },
      queue: "other",
    });
    expect(() => {
      requireNotInserted(insertions, unreadable);
    }).toThrow(AssertionError);
    expect(() =>
      requireInserted(insertions, secret, {
        args: { password: "hunter2" },
        queue: "other",
      })
    ).toThrow('{"args":"opaque","kind":"secret","queue":"default"}');
    expect(() =>
      requireManyInserted(insertions, [
        { args: { id: 42 }, job: lookupJob },
        { job: secret, queue: "other" },
        { job: unreadable },
      ])
    ).toThrow('found [{"args":"opaque","kind":"lookup","queue":"default"}');
    expect(read).toEqual([]);
    // Different kinds fail before any args are read.
    expect(() =>
      requireManyInserted(insertions, [{ job: lookupJob }, { job: secret }])
    ).toThrow(AssertionError);
    expect(() =>
      requireManyInserted(insertions, [
        { job: lookupJob },
        { job: unreadable },
        { job: secret },
      ])
    ).toThrow(AssertionError);
    expect(read).toEqual([]);
    // Args are read up to the first job that doesn't match.
    expect(() =>
      requireManyInserted(insertions, [
        { args: { id: 43 }, job: lookupJob },
        { job: secret },
        { job: unreadable },
      ])
    ).toThrow(
      'found [{"args":{"id":42},"kind":"lookup","queue":"default"},' +
        '{"args":"opaque","kind":"secret","queue":"default"},'
    );
    expect(read).toEqual(["lookup"]);
  });

  test("rejects a missing expectation before reading args", async () => {
    const { client, insertions } = createTestClient({
      plugins: wrappingPlugins,
    });
    await client.insert(defineJob({ kind: "secret" }), { password: "hunter2" });
    await client.insert(lookupJob, { id: 42 });

    const expected = new Array<ExpectedInsertion>(2);
    expect(() => requireManyInserted(insertions, expected)).toThrow(
      AssertionError
    );
    expected[1] = { job: lookupJob, queue: "other" };
    expect(() => requireManyInserted(insertions, expected)).toThrow(
      '{"args":{"outer":{"inner":{"password":"hunter2"}}},"kind":"secret"'
    );
  });

  test("rejects a missing insertion", async () => {
    const { client, insertions } = createTestClient();
    await client.insert(lookupJob, { id: 42 });
    const log = new Array<TestInsertion>(2);
    log[1] = insertions[0] as TestInsertion;
    expect(() =>
      requireManyInserted(log, [{ job: lookupJob }, { job: lookupJob }])
    ).toThrow(AssertionError);
    expect(requireInserted(log, lookupJob).args).toEqual({ id: 42 });
  });

  test("asserts on producer args in copied insertions", async () => {
    const { client, insertions } = createTestClient({
      plugins: wrappingPlugins,
    });
    await client.insert(lookupJob, { id: 42 });

    const copied = insertions.map((insertion) => ({ ...insertion }));
    expect(requireInserted(copied, lookupJob).args).toEqual({ id: 42 });
    expect(() => {
      requireNotInserted(copied, lookupJob, { args: { id: 42 } });
    }).toThrow(AssertionError);
  });

  test("runs insert options, hooks, middleware, and plugins", async () => {
    const seen: string[] = [];
    const { client, insertions } = createTestClient({
      defaultInsertOptions: { tags: ["default"] },
      hooks: {
        beforeInsert: ({ operation }) => {
          seen.push(`hook:${operation}`);
        },
      },
      insertMiddleware: [
        async ({ requests }, next) => {
          seen.push(`middleware:${requests.length}`);
          return next();
        },
      ],
      plugins: [{ hooks: {}, name: "noop" }],
    });

    await client.insert(emailJob, { message: "one" });

    expect(seen).toEqual(["middleware:1", "hook:insert"]);
    expect(requireInserted(insertions, emailJob).tags).toEqual(["default"]);
  });
});

test("assertions from another copy of the package use producer args", async () => {
  const { client: testClient, insertions } = createTestClient({
    plugins: wrappingPlugins,
  });
  await testClient.insert(lookupJob, { id: 42 });
  using driver = SqliteDriver.memory();
  await createMigrator(driver).migrateUp();
  const client = new Client(driver, { plugins: wrappingPlugins });
  await client.insert(lookupJob, { id: 42 });

  vi.resetModules();
  const copy = await import("./index.js");
  expect(copy.requireInserted).not.toBe(requireInserted);
  const match = { args: { id: 42 } };
  expect(copy.requireInserted(insertions, lookupJob, match).args).toEqual({
    id: 42,
  });
  expect(
    (await copy.requireInsertedInDatabase(client, lookupJob, match)).args
  ).toEqual({ id: 42 });
});

describe("requireInsertedInDatabase", () => {
  test("asserts on producer args when a plugin stores another form", async () => {
    using driver = SqliteDriver.memory();
    await createMigrator(driver).migrateUp();
    const client = new Client(driver, { plugins: wrappingPlugins });
    const { job: inserted } = await client.insert(lookupJob, { id: 42 });

    const job = await requireInsertedInDatabase(client, lookupJob, {
      args: { id: 42 },
    });
    expectTypeOf(job.args).toEqualTypeOf<{ id: number; note?: string }>();
    expect(job.id).toBe(inserted.id);
    expect(job.args.id.toFixed()).toBe("42");
    await requireNotInsertedInDatabase(client, lookupJob, {
      args: { id: 43 },
    });
    await expect(
      requireNotInsertedInDatabase(client, lookupJob, { args: { id: 42 } })
    ).rejects.toThrow(AssertionError);

    // A wrapper hides the client's plugins, so its jobs stay as stored.
    const wrapper = { jobs: client.jobs };
    await requireNotInsertedInDatabase(wrapper, lookupJob, {
      args: { id: 42 },
    });
    expect((await requireInsertedInDatabase(wrapper, lookupJob)).args).toEqual({
      outer: { inner: { id: 42 } },
    });

    // The client still returns what is stored.
    expect((await client.jobs.get(job.id))?.args).toEqual({
      outer: { inner: { id: 42 } },
    });
  });

  test("reads args only of jobs whose other fields match", async () => {
    using driver = SqliteDriver.memory();
    await createMigrator(driver).migrateUp();
    // Reads what the plugin stores, but inserts args unchanged.
    const readOnly = createJobArgsTransformPlugin({
      name: "read-only",
      onRead: ({ args }) => {
        if (!isJsonObject(args) || args.value === undefined) {
          throw new Error("can't read args");
        }
        return { id: args.value };
      },
    });
    const writer = new Client(driver);
    const stored = defineJob({ kind: lookupJob.kind });
    await writer.insert(stored, { bad: true }, { queue: "old" });
    await writer.insert(stored, { value: 42 }, { queue: "new" });

    const client = new Client(driver, { plugins: [readOnly] });
    for (const match of [
      { queue: "new" },
      { args: { id: 42 }, queue: "new" },
    ]) {
      const job = await requireInsertedInDatabase(client, lookupJob, match);
      expect(job.args).toEqual({ id: 42 });
    }
    await requireNotInsertedInDatabase(client, lookupJob, { queue: "other" });
    await expect(
      requireNotInsertedInDatabase(client, lookupJob, { args: { id: 42 } })
    ).rejects.toThrow("can't read args");
  });

  test("works through a proxy of the client", async () => {
    using driver = SqliteDriver.memory();
    await createMigrator(driver).migrateUp();
    for (const [id, plugins] of [[], wrappingPlugins].entries()) {
      const client = new Client(driver, { plugins });
      await client.insert(lookupJob, { id }, { queue: `queue_${id}` });
      // One that rejects unknown properties, and binds methods to the client.
      const proxy = new Proxy(client, {
        get: (target, key) => {
          if (!(key in target)) throw new Error(`unknown ${String(key)}`);
          const value: unknown = Reflect.get(target, key, target);
          return typeof value === "function"
            ? (value.bind(target) as unknown)
            : value;
        },
      });
      const job = await requireInsertedInDatabase(proxy, lookupJob, {
        queue: `queue_${id}`,
      });
      expect(job.args).toEqual({ id });
    }
  });

  test("pages through persisted jobs, optionally inside a transaction", async () => {
    const tx = { transaction: true };
    const listed: unknown[] = [];
    const rows = await Promise.all(
      Array.from({ length: 1_500 }, (_, index) =>
        testJob(
          emailJob,
          { message: index === 1_200 ? "wanted" : "other" },
          { id: BigInt(index + 1), state: "available" }
        )
      )
    );
    const client = {
      jobs: {
        list: (options: { after?: string; limit?: number; tx?: unknown }) => {
          listed.push(options);
          const start = options.after === undefined ? 0 : Number(options.after);
          const end = start + (options.limit ?? 100);
          return Promise.resolve({
            jobs: rows.slice(start, end),
            nextCursor: end < rows.length ? String(end) : null,
          });
        },
      },
    } as unknown as JobListingClient<typeof tx>;

    const found = await requireInsertedInDatabase(
      client,
      emailJob,
      { args: { message: "wanted" } },
      { tx }
    );

    expect(found.id).toBe(1_201n);
    expectTypeOf(found.args).toEqualTypeOf<{ message: string }>();
    expect(listed).toEqual([
      { kinds: ["test_email"], limit: 1_000, tx },
      { after: "1000", kinds: ["test_email"], limit: 1_000, tx },
    ]);
    await requireNotInsertedInDatabase(client, emailJob, {
      args: { message: "missing" },
    });
    await expect(requireInsertedInDatabase(client, emailJob)).rejects.toThrow(
      AssertionError
    );
    await expect(
      requireNotInsertedInDatabase(client, emailJob, {
        args: { message: "wanted" },
      })
    ).rejects.toThrow(AssertionError);
  });
});
