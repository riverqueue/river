/**
 * The completion pipeline: batches attempt completions, persists them with
 * River's bounded retry policy, requeues batches while the database is
 * unavailable and drops completions that it rejects, and emits each job's
 * event once its transition commits.
 */
import type {
  DatabaseFailure,
  JobCompletionCommand,
  JobCompletionResult,
} from "../driver.js";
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
import { completionFailure, describeError } from "./failures.js";
import type { RetryPolicy } from "./settings.js";

/**
 * Replaces any later retry time, like one that means to never retry. SQLite
 * compares times as text, which only works for years with four digits, and
 * clients in Rust can't read times after this second.
 */
const LATEST_RETRY = Temporal.Instant.from("9999-12-30T22:00:00Z");

/** Attempts to persist a batch before it's requeued, or dropped while draining. */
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

/** A completion whose statement timed out on its own. */
interface TimedOutCompletion {
  readonly command: JobCompletionCommand;
  readonly error: unknown;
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
  readonly #retryPolicy: RetryPolicy | undefined;
  readonly #schedulerIntervalMs: number;
  /** Post-commit work (events) not yet finished. */
  readonly #tasks = new Set<Promise<void>>();
  /** Completions that timed out on their own, and so may do it again. */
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
   * throws, or returns anything else that isn't a time from `now` on, is
   * logged, and the default schedule is used.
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
        return Temporal.Instant.compare(scheduledAt, LATEST_RETRY) > 0
          ? LATEST_RETRY
          : scheduledAt;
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
    if (this.#classify(error) === "timed_out") return "requeue_last";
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
      if (tracking !== undefined) throw error.cause;
      return;
    }
    tracking?.accepted?.();
    let dropped: CompletionDroppedError | undefined;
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
            dropped = error;
          }
        )
        .finally(submission.acknowledge)
    );
    this.#trackTask(persistence);
    if (tracking === undefined) return;
    await persistence;
    // Only the caller learns of a drop, which isn't a failure of the runtime.
    if (dropped !== undefined) throw dropped.cause;
  }

  /**
   * Persist one batch. Completions that time out on their own, such as because
   * another transaction locks their jobs, fail the returned promise so that
   * they're requeued. While draining they're instead tried again like in an
   * outage, but all together so that the pauses don't add up, and then dropped.
   */
  async #persistCompletions(
    commands: readonly JobCompletionCommand[],
    batcherSignal: AbortSignal,
    progress: CompletionProgress<JobCompletionResult>
  ): Promise<void> {
    const persist = (batch: readonly JobCompletionCommand[]) =>
      this.#persistOrSplit(batch, batcherSignal, progress);
    // Those that timed out before go last, apart from those they'd hold up.
    const others = commands.filter((command) => !this.#timedOut.has(command));
    const before = commands.filter((command) => this.#timedOut.has(command));
    let timedOut = [...(await persist(others)), ...(await persist(before))];
    let attempt = 1;
    while (
      this.#draining &&
      attempt < COMPLETION_ATTEMPTS &&
      timedOut[0] !== undefined
    ) {
      const { error } = timedOut[0];
      await this.#backOff(error, attempt, timedOut.length, batcherSignal);
      timedOut = await persist(timedOut.map(({ command }) => command));
      attempt += 1;
    }
    const [first] = timedOut;
    if (first !== undefined) {
      this.#logFailedAttempt(first.error, attempt, timedOut.length, 0);
      if (!this.#draining) throw first.error;
      for (const { command, error } of timedOut) {
        progress.drop(jobCompletionKey(command), error);
      }
    }
  }

  /**
   * Persist a batch. When one of its completions may have failed it, split it
   * in half until that one is alone, so that the others are persisted. One that
   * the database rejects is dropped, because it would fail every later batch
   * too. Returns those that timed out.
   */
  async #persistOrSplit(
    commands: readonly JobCompletionCommand[],
    batcherSignal: AbortSignal,
    progress: CompletionProgress<JobCompletionResult>
  ): Promise<TimedOutCompletion[]> {
    const [command] = commands;
    if (command === undefined) return [];
    try {
      progress.persisted(
        await this.#persistWithRetries(commands, batcherSignal)
      );
      return [];
    } catch (error: unknown) {
      const failure = this.#classify(error);
      if (batcherSignal.aborted || failure === undefined) throw error;
      if (commands.length > 1) {
        const middle = Math.floor(commands.length / 2);
        const split = (half: readonly JobCompletionCommand[]) =>
          this.#persistOrSplit(half, batcherSignal, progress);
        return [
          ...(await split(commands.slice(0, middle))),
          ...(await split(commands.slice(middle))),
        ];
      }
      if (failure === "timed_out") {
        this.#timedOut.add(command);
        return [{ command, error }];
      }
      progress.drop(jobCompletionKey(command), error);
      return [];
    }
  }

  /**
   * Persist a batch with up to {@link COMPLETION_ATTEMPTS} attempts while the
   * database is unavailable. A failure that one of the batch's completions may
   * have caused is thrown at once.
   */
  async #persistWithRetries(
    commands: readonly JobCompletionCommand[],
    batcherSignal: AbortSignal
  ): Promise<ReadonlyMap<string, JobCompletionResult>> {
    for (let attempt = 1; ; attempt++) {
      try {
        return await this.#persistBatch(commands, batcherSignal);
      } catch (error: unknown) {
        if (
          batcherSignal.aborted ||
          error instanceof LifecycleError ||
          this.#classify(error) !== undefined
        ) {
          throw error;
        }
        const last = attempt >= COMPLETION_ATTEMPTS;
        // Mirror River's completer: back off after every failed attempt,
        // including the last one before a requeue, but never delay a
        // shutdown that will abandon the batch anyway.
        if (last && this.#draining) {
          this.#logFailedAttempt(error, attempt, commands.length, 0);
          throw error;
        }
        await this.#backOff(error, attempt, commands.length, batcherSignal);
        if (last) throw error;
      }
    }
  }

  #classify(error: unknown): DatabaseFailure | undefined {
    return completionFailure(this.#context.driver, error);
  }

  /** Log a failed attempt, then wait before the next one. */
  async #backOff(
    error: unknown,
    attempt: number,
    jobs: number,
    signal: AbortSignal
  ): Promise<void> {
    const delayMs = exponentialBackoffMs(
      attempt,
      COMPLETION_BACKOFF,
      this.#context.random
    );
    this.#logFailedAttempt(error, attempt, jobs, delayMs);
    await this.#context.timer.delay(delayMs, signal);
  }

  #logFailedAttempt(
    error: unknown,
    attempt: number,
    jobs: number,
    delayMs: number
  ): void {
    this.#context.logger.warn("River completion persistence attempt failed", {
      attempt,
      attempts: COMPLETION_ATTEMPTS,
      delayMs,
      error: describeError(error),
      jobs,
      retryable: true,
    });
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
