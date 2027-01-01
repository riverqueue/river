/**
 * The completion pipeline: batches attempt completions, persists them with
 * River's bounded retry policy, requeues batches while the database is
 * unavailable and drops completions that it rejects, and emits each job's event once its transition commits.
 */
import type { JobCompletionCommand, JobCompletionResult } from "../driver.js";
import { jobCompletionKey } from "../driver.js";
import {
  DatabaseOperationError,
  JobCancelledError,
  JobTimeoutError,
  LifecycleError,
} from "../errors.js";
import { jobEvent } from "../events.js";
import type { WorkAttemptResult } from "../extensions.js";
import { LinkedAbortSignal, raceWithAbort } from "../internal/abort.js";
import { exponentialBackoffMs } from "../internal/backoff.js";
import {
  CompletionBatcher,
  CompletionDroppedError,
  type CompletionFailureAction,
  type CompletionProgress,
} from "../internal/completion-batcher.js";
import type { JobRow } from "../job.js";
import {
  completionCommand,
  completionEventKind,
  defaultNextRetry,
  isSuperseded,
} from "./completion-command.js";
import type { RuntimeContext } from "./context.js";
import { describeError, persistenceFailure } from "./failures.js";
import type { RetryPolicy } from "./settings.js";

/**
 * The first time that's too late for a retry. On SQLite, it would sort before
 * every other time, and the job would run at once.
 */
const YEAR_10000 = Temporal.Instant.from("+010000-01-01T00:00:00Z");

/** Persistence attempts per completion batch before requeueing or dropping. */
const COMPLETION_ATTEMPTS = 3;
/** Retry delays between completion attempts: 1 s, 2 s, then 4 s. */
const COMPLETION_BACKOFF = Object.freeze({ baseMs: 1_000, maxMs: 4_000 });
/**
 * Bound on one completion query, matching River's hot-operation timeout. A
 * lock wait or dead connection cannot hold completion capacity indefinitely.
 */
const COMPLETION_TIMEOUT_MS = 10_000;

/** Configuration for a {@link CompletionPipeline}. */
export interface CompletionPipelineOptions {
  /** Completions per persistence query; twice this many may be pending. */
  readonly batchSize: number;
  /**
   * The most batches persisted at once, or undefined for no limit beyond
   * the batcher's own.
   */
  readonly concurrency?: number | undefined;
  /** How long a partial batch waits for more completions. */
  readonly flushIntervalMs: number;
  readonly retryPolicy: RetryPolicy | undefined;
  /** Retries and snoozes due within this interval are made available now. */
  readonly schedulerIntervalMs: number;
}

/**
 * How a caller follows one completion it hands over. Tracked completions
 * resolve only once persisted, and reject when they can't be.
 */
export interface CompletionTracking {
  /** The completer accepted it and now retries it until it settles. */
  accepted?(): void;
  /** It was persisted, applied or stale, before its event is delivered. */
  persisted?(): void;
}

/** Owns the completion batcher and the work that follows each commit. */
export class CompletionPipeline {
  readonly #batcher: CompletionBatcher<
    JobCompletionCommand,
    JobCompletionResult
  >;
  readonly #context: RuntimeContext;
  #draining = false;
  /** Permits for concurrent batches, when their number is limited. */
  readonly #permits: Semaphore | undefined;
  /** How often the database has rejected each completion alone. */
  readonly #rejections = new WeakMap<JobCompletionCommand, number>();
  readonly #retryPolicy: RetryPolicy | undefined;
  readonly #schedulerIntervalMs: number;
  /** Post-commit work (events) not yet finished. */
  readonly #tasks = new Set<Promise<void>>();
  /** Completions whose statement timed out alone. */
  readonly #timedOut = new WeakSet<JobCompletionCommand>();

  constructor(context: RuntimeContext, options: CompletionPipelineOptions) {
    this.#context = context;
    this.#permits =
      options.concurrency === undefined
        ? undefined
        : new Semaphore(options.concurrency);
    this.#retryPolicy = options.retryPolicy;
    this.#schedulerIntervalMs = options.schedulerIntervalMs;
    this.#batcher = new CompletionBatcher({
      batchSize: options.batchSize,
      flushIntervalMs: options.flushIntervalMs,
      maxPendingItems: options.batchSize * 2,
      onDrop: (error, commands) =>
        this.#reportDroppedCompletions(error, commands),
      onPersistFailure: (error, count) =>
        this.#completionFailureAction(error, count),
      persist: (commands, signal, progress) =>
        this.#persistCompletions(commands, signal, progress),
    });
  }

  /** Persistence queries currently running. */
  get inFlightQueries(): number {
    return this.#batcher.inFlightQueries;
  }

  /** Completions that may be pending before attempts wait for capacity. */
  get maxPendingItems(): number {
    return this.#batcher.maxPendingItems;
  }

  /** Completions accepted but not yet persisted. */
  get pendingItems(): number {
    return this.#batcher.pendingItems;
  }

  /** Fail every pending completion with `reason`, as the runtime fails. */
  abort(reason: unknown): void {
    this.#batcher.abort(reason);
  }

  /**
   * Flush everything pending, then wait for post-commit work. Rethrows a
   * flush failure only after that work finishes.
   */
  async close(): Promise<void> {
    let closeFailure: { readonly error: unknown } | undefined;
    try {
      await this.#batcher.close();
    } catch (error: unknown) {
      closeFailure = { error };
    }
    while (this.#tasks.size > 0) {
      await Promise.allSettled(this.#tasks);
    }
    if (closeFailure !== undefined) throw closeFailure.error;
  }

  /**
   * Stop requeueing failed batches so a stop during a database outage
   * finishes: the first persistent failure abandons the rest to the rescuer,
   * exactly like River's other runtimes.
   */
  drain(): void {
    this.#draining = true;
    this.#batcher.drain();
  }

  /**
   * When a failed attempt runs next, like River for Go's executor: by the
   * worker's retry policy, or the client's when the worker has none or its
   * policy returns nothing, or River's default schedule. A policy that
   * throws, or returns anything else that isn't a time from `now` through the
   * year 9999, is logged, and the default schedule is used.
   */
  nextRetryAt(
    job: JobRow,
    now: Temporal.Instant,
    workerRetryPolicy?: RetryPolicy
  ): Temporal.Instant {
    try {
      // Copies, because the original identifies the attempt being completed.
      const scheduledAt: unknown =
        workerRetryPolicy?.({ ...job }, now) ??
        this.#retryPolicy?.({ ...job }, now);
      if (scheduledAt !== undefined) {
        if (!(scheduledAt instanceof Temporal.Instant)) {
          throw new TypeError("the policy didn't return a Temporal.Instant");
        }
        if (Temporal.Instant.compare(scheduledAt, now) < 0) {
          throw new RangeError(
            `the policy returned a time in the past: ${scheduledAt.toString()}`
          );
        }
        // SQLite stores milliseconds, and rounding can reach the next year.
        const stored = scheduledAt.round({
          roundingMode: "halfExpand",
          smallestUnit: "millisecond",
        });
        if (Temporal.Instant.compare(stored, YEAR_10000) >= 0) {
          throw new RangeError(
            `the policy returned a time after the year 9999: ${scheduledAt.toString()}`
          );
        }
        return scheduledAt;
      }
    } catch (error: unknown) {
      this.#context.logger.error(
        "River retry policy failed; using the default schedule",
        {
          error: describeError(error),
          jobId: job.id.toString(10),
          jobKind: job.kind,
        }
      );
    }
    return defaultNextRetry(job, now, this.#context.random);
  }

  /**
   * Persist an attempt stopped by an abort. Like River's executor, attempt
   * errors are stamped with the attempt's start time and a remote
   * cancellation records no trace.
   */
  async persistAbort(
    row: JobRow,
    reason: unknown,
    startedAt: Temporal.Instant,
    result?: WorkAttemptResult,
    tracking?: CompletionTracking,
    workerRetryPolicy?: RetryPolicy
  ): Promise<void> {
    const hasOutput = result !== undefined && "output" in result;
    const output = result?.output ?? null;
    if (reason instanceof JobCancelledError) {
      await this.#persistCommand(
        row,
        {
          attempt: row.attempt,
          attemptedAt: row.attemptedAt,
          attemptedBy: this.#context.clientId,
          error: {
            at: startedAt,
            error: "JobCancelError: job cancelled remotely",
            trace: "",
          },
          finalizedAt: this.#context.now(),
          id: row.id,
          kind: "cancel",
          metadata: result?.metadata ?? {},
          output,
          outputSet: hasOutput,
          scheduledAt: null,
        },
        undefined,
        tracking
      );
      return;
    }
    if (reason instanceof JobTimeoutError) {
      await this.persistResult(
        row,
        {
          error: reason,
          ...(result?.metadata === undefined
            ? {}
            : { metadata: result.metadata }),
          ...(hasOutput ? { output } : {}),
          status: "failed",
        },
        startedAt,
        tracking,
        workerRetryPolicy
      );
      return;
    }
    await this.#persistCommand(
      row,
      {
        attempt: row.attempt,
        attemptedAt: row.attemptedAt,
        attemptedBy: this.#context.clientId,
        error: null,
        finalizedAt: null,
        id: row.id,
        kind: "interrupt",
        metadata: result?.metadata ?? {},
        output,
        outputSet: hasOutput,
        scheduledAt: this.#context.now(),
      },
      undefined,
      tracking
    );
  }

  /**
   * Persist a settled attempt's result. The returned promise resolves once
   * the completion is accepted for batching, or, with `tracking`, once it is
   * persisted and its event delivered.
   */
  async persistResult(
    row: JobRow,
    result: WorkAttemptResult,
    startedAt: Temporal.Instant,
    tracking?: CompletionTracking,
    workerRetryPolicy?: RetryPolicy
  ): Promise<void> {
    const now = this.#context.now();
    const nextRetryAt =
      result.status === "failed"
        ? this.nextRetryAt(row, now, workerRetryPolicy)
        : now;
    const command = completionCommand(
      row,
      this.#context.clientId,
      result,
      now,
      startedAt,
      nextRetryAt,
      this.#schedulerIntervalMs
    );
    await this.#persistCommand(row, command, result.error, tracking);
  }

  /**
   * Like River for Go's completer, keep a batch until it's saved, however long
   * the database is unavailable. Only a closed driver never recovers.
   */
  #completionFailureAction(
    error: unknown,
    count: number
  ): CompletionFailureAction {
    if (error instanceof LifecycleError) return "drop";
    this.#context.emitMetric({ count, name: "job_completion_requeued" });
    if (persistenceFailure(error) === "timed_out") return "requeue_last";
    this.#context.logger.error(
      "River completion persistence failed repeatedly; requeueing batch",
      { error: describeError(error), jobs: count }
    );
    return "requeue";
  }

  async #persistCommand(
    row: JobRow,
    command: JobCompletionCommand,
    localError?: unknown,
    tracking?: CompletionTracking
  ): Promise<void> {
    const awaitPersistence = tracking !== undefined;
    const submission = this.#batcher.submit(
      jobCompletionKey(command),
      command,
      command.id.toString(10)
    );
    try {
      await submission.accepted;
    } catch (error: unknown) {
      // A completion abandoned while waiting for capacity was reported when
      // it was dropped; its row stays running until the rescuer recovers it.
      if (!(error instanceof CompletionDroppedError)) throw error;
      if (awaitPersistence) throw error.cause;
      return;
    }
    tracking?.accepted?.();
    const persistence = this.#context.guard(
      submission.result
        .then(
          async (completion) => {
            tracking?.persisted?.();
            if (
              completion.job === null ||
              isSuperseded(command, completion.job)
            ) {
              await this.#context.emit({
                at: this.#context.now(),
                // A copy, because the original identifies the attempt, whose
                // handler may still be running.
                job: { ...row },
                kind: "job_race",
              });
              return;
            }
            await this.#context.emit(
              jobEvent(
                completionEventKind(command.kind, completion.job),
                this.#context.now(),
                completion.job,
                localError
              )
            );
          },
          (error: unknown) => {
            if (!(error instanceof CompletionDroppedError)) throw error;
          }
        )
        .finally(submission.acknowledge)
    );
    this.#trackTask(persistence);
    if (!awaitPersistence) return;
    await persistence;
    // Only the caller learns of a drop, which isn't a failure of the runtime.
    await submission.result.catch((error: unknown) => {
      throw (error as CompletionDroppedError).cause;
    });
  }

  /**
   * Persist one completion batch. While the database is unavailable, the batch
   * stays whole and gets up to {@link COMPLETION_ATTEMPTS} attempts with
   * exponential backoff before the batcher requeues it.
   *
   * A completion whose statement timed out alone, such as because another
   * transaction locks its job, is requeued right away, so that it doesn't hold
   * up the others. While draining it's instead tried again as in an outage, and
   * then dropped.
   */
  async #persistCompletions(
    commands: readonly JobCompletionCommand[],
    batcherSignal: AbortSignal,
    progress: CompletionProgress<JobCompletionResult>
  ): Promise<ReadonlyMap<string, JobCompletionResult>> {
    // Completions that timed out before go last, in a batch of their own.
    let batches: readonly (readonly JobCompletionCommand[])[] = [
      commands.filter((command) => !this.#timedOut.has(command)),
      commands.filter((command) => this.#timedOut.has(command)),
    ].filter((batch) => batch.length > 0);
    let outages = 0;
    let timeouts = 0;
    for (;;) {
      const { error, left, unavailable } = await this.#persistBatches(
        batches,
        batcherSignal,
        progress
      );
      if (error === undefined) return new Map();
      if (error instanceof LifecycleError) throw error;
      const draining = this.#draining;
      const attempt = unavailable ? ++outages : ++timeouts;
      const last = attempt >= COMPLETION_ATTEMPTS;
      // Mirror River's completer: back off after every failed attempt,
      // including the last one before a requeue, but never delay a
      // shutdown that will abandon the batch anyway.
      const delayMs = (unavailable ? draining && last : !draining || last)
        ? 0
        : exponentialBackoffMs(
            attempt,
            COMPLETION_BACKOFF,
            this.#context.random
          );
      this.#context.logger.warn("River completion persistence attempt failed", {
        attempt,
        attempts: COMPLETION_ATTEMPTS,
        delayMs,
        error: describeError(error),
        jobs: left.reduce((count, batch) => count + batch.length, 0),
        retryable: true,
      });
      if (!unavailable && draining && last) {
        for (const command of left.flat()) {
          progress.drop(jobCompletionKey(command), error);
        }
        return new Map();
      }
      if (delayMs > 0) await this.#context.timer.delay(delayMs, batcherSignal);
      if (unavailable ? last : !draining) throw error as Error;
      batches = left;
    }
  }

  /**
   * Try each batch once. One that the database rejects, or that times out, is
   * split in half until the completion at fault is alone, so that the others
   * are saved at once. A rejected completion is tried alone up to
   * {@link COMPLETION_ATTEMPTS} times, and then dropped, because it would fail
   * every later batch too.
   *
   * Returns the batches `left` with the `error` that kept them: all that
   * remain once the database is `unavailable`, and otherwise the completions
   * that timed out alone.
   */
  async #persistBatches(
    batches: readonly (readonly JobCompletionCommand[])[],
    batcherSignal: AbortSignal,
    progress: CompletionProgress<JobCompletionResult>
  ): Promise<{
    readonly error?: unknown;
    readonly left: readonly (readonly JobCompletionCommand[])[];
    readonly unavailable: boolean;
  }> {
    const queue = [...batches];
    const timedOut: JobCompletionCommand[] = [];
    let timeout: unknown;
    for (
      let batch = queue.shift();
      batch !== undefined;
      batch = queue.shift()
    ) {
      try {
        progress.persisted(await this.#persistBatch(batch, batcherSignal));
      } catch (error: unknown) {
        if (batcherSignal.aborted) throw error;
        const failure = persistenceFailure(error);
        if (error instanceof LifecycleError || failure === "unavailable") {
          return {
            error,
            left: [batch, ...queue, ...(timedOut.length > 0 ? [timedOut] : [])],
            unavailable: true,
          };
        }
        if (batch.length > 1) {
          const middle = Math.floor(batch.length / 2);
          queue.unshift(batch.slice(0, middle), batch.slice(middle));
          continue;
        }
        const command = batch[0] as JobCompletionCommand;
        if (failure === "timed_out") {
          this.#timedOut.add(command);
          timedOut.push(command);
          timeout = error;
          continue;
        }
        const rejections = (this.#rejections.get(command) ?? 0) + 1;
        this.#rejections.set(command, rejections);
        if (rejections < COMPLETION_ATTEMPTS) {
          queue.unshift(batch);
        } else {
          progress.drop(jobCompletionKey(command), error);
        }
      }
    }
    return { error: timeout, left: [timedOut], unavailable: false };
  }

  /** Persist a batch in one query limited to {@link COMPLETION_TIMEOUT_MS}. */
  async #persistBatch(
    commands: readonly JobCompletionCommand[],
    batcherSignal: AbortSignal
  ): Promise<ReadonlyMap<string, JobCompletionResult>> {
    batcherSignal.throwIfAborted();
    // The permit comes before a database connection, so a batch never
    // holds a connection while it waits for a permit, and before the
    // attempt's deadline, so waiting spends neither it nor a retry.
    const release = await this.#permits?.acquire(batcherSignal);
    const timeout = this.#context.timer.timeout(
      COMPLETION_TIMEOUT_MS,
      () =>
        new DatabaseOperationError(
          `River completion persistence timed out after ${COMPLETION_TIMEOUT_MS} ms`,
          {
            backend: this.#context.backend,
            operation: "jobCompleteMany",
            retryable: true,
          }
        )
    );
    const link = new LinkedAbortSignal([batcherSignal, timeout.signal]);
    const signal = link.signal;
    try {
      const operation = (async () =>
        this.#context.operations.complete(this.#context.driver, commands, {
          signal,
        }))();
      // The query keeps its signal until it settles, even past a timeout.
      const unlink = () => {
        link[Symbol.dispose]();
      };
      void operation.then(unlink, unlink);
      // The permit bounds queries, not attempts: one that outlives its
      // deadline keeps the permit until it settles.
      if (release !== undefined) void operation.then(release, release);
      const results = await raceWithAbort(operation, signal);
      const byKey = new Map<string, JobCompletionResult>();
      for (const result of results) byKey.set(result.key, result);
      return byKey;
    } catch (thrown: unknown) {
      if (timeout.signal.aborted && !batcherSignal.aborted) {
        throw timeout.signal.reason;
      }
      throw thrown;
    } finally {
      timeout.dispose();
    }
  }

  #reportDroppedCompletions(
    error: unknown,
    commands: readonly JobCompletionCommand[]
  ): void {
    const count = commands.length;
    this.#context.logger.error(
      "River dropped completions after persistence failed; the jobs stay running until the rescuer recovers them",
      {
        error: describeError(error),
        jobs: count,
        ...(count === 1 ? { jobId: commands[0]?.id.toString(10) } : {}),
      }
    );
    this.#context.emitMetric({ count, name: "job_completion_dropped" });
  }

  #trackTask(task: Promise<void>): void {
    this.#tasks.add(task);
    void task.then(
      () => this.#tasks.delete(task),
      () => this.#tasks.delete(task)
    );
  }
}

/** A counting semaphore whose waits end when their signal aborts. */
class Semaphore {
  #available: number;
  readonly #waiters: { readonly grant: () => void }[] = [];

  constructor(permits: number) {
    this.#available = permits;
  }

  async acquire(signal: AbortSignal): Promise<() => void> {
    signal.throwIfAborted();
    if (this.#available > 0) {
      this.#available--;
    } else {
      await new Promise<void>((resolve, reject) => {
        const waiter = {
          grant: () => {
            signal.removeEventListener("abort", onAbort);
            resolve();
          },
        };
        const onAbort = () => {
          const index = this.#waiters.indexOf(waiter);
          if (index !== -1) this.#waiters.splice(index, 1);
          reject(signal.reason as Error);
        };
        signal.addEventListener("abort", onAbort, { once: true });
        this.#waiters.push(waiter);
      });
    }
    let released = false;
    return () => {
      if (released) return;
      released = true;
      const next = this.#waiters.shift();
      if (next === undefined) this.#available++;
      else next.grant();
    };
  }
}
