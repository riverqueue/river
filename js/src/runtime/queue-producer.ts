/**
 * The queue producer: one claim loop per configured queue that fills free
 * worker capacity while respecting the fetch cooldown and poll interval, and
 * independent heartbeat and control loops for each queue.
 *
 * Each queue runs as a generation, `starting → running → draining →
 * stopped`, which reserves the queue's name until it has fully stopped: a
 * second add of the name fails, and a re-add after a removal waits for the
 * old generation. With a pilot, each generation has a producer session.
 */
import type { JobClaimResult, QueueRow } from "../driver.js";
import { ExtensionError, LifecycleError, ValidationError } from "../errors.js";
import { validateQueueName } from "../identifiers.js";
import {
  abortableDelay,
  interruptibleDelay,
  LinkedAbortSignal,
  raceWithAbort,
  unrefTimeout,
} from "../internal/abort.js";
import {
  measuredDuration,
  millisecondsToDuration,
} from "../internal/duration.js";
import { deepFreezeJson, jsonValuesEqual, toJsonObject } from "../json.js";
import type {
  PilotDatabase,
  PilotProducer,
  ProducerStartContext,
} from "../pilot.js";
import type { AttemptRunner } from "./attempt-runner.js";
import type { RuntimeContext } from "./context.js";
import { backOffAfterFailure, retryDatabaseOperation } from "./context.js";
import {
  copyQueueMetadataText,
  queueMetadataText,
} from "../internal/queue-metadata-text.js";
import { describeError } from "./failures.js";
import { ClaimHandoffError, ProducerSession } from "./producer-session.js";
import type {
  QueueRuntimeDiagnostics,
  QueueSettings,
  ResolvedQueue,
} from "./settings.js";
import { LISTENING_POLL_INTERVAL_MS } from "./settings.js";

/** Configuration for a {@link QueueProducer}. */
export interface QueueProducerOptions {
  /** How often persisted queue controls are polled without notifications. */
  readonly controlPollIntervalMs: number;
  /** The kinds claims are limited to, or empty to claim every kind. */
  readonly fetchKinds: readonly string[];
  /** How often configured queues' rows are refreshed. */
  readonly heartbeatIntervalMs: number;
  /**
   * Whether notifications of queue changes arrive. The queues' controls are
   * woken when they stop arriving.
   */
  readonly listening: () => boolean;
  /** The pilot's producer sessions, when it has any. */
  readonly pilot?: {
    readonly database: PilotDatabase<unknown>;
    /** How often sessions report themselves alive. */
    readonly reportIntervalMs: number;
    readonly startProducer: (
      context: ProducerStartContext<unknown>
    ) => Promise<PilotProducer<unknown>>;
  };
}

/** A queue's metadata and its stored text. */
interface OfferedMetadata {
  readonly metadata: QueueRow["metadata"];
  readonly text: string | undefined;
}

/** One generation of a configured queue. */
interface QueueRuntime {
  /** Aborts once the generation stops claiming. */
  readonly abort: AbortController;
  config: Required<QueueSettings>;
  controlRevision: number;
  controls: Promise<unknown>;
  controlWake: AbortController;
  /** Settles once the generation drained and its session shut down. */
  drained: Promise<void> | undefined;
  /** Serializes claims and configuration changes. */
  gate: Promise<void>;
  lastClaimStartedAtMs: number;
  paused: boolean;
  /**
   * The metadata last offered to the session, accepted or not, so a
   * rejected value is offered and logged once, like River for Go. It doesn't
   * include that of a rejected configuration update, which may be fine.
   */
  offered: OfferedMetadata | undefined;
  /** The last metadata waiting to be offered, if any. */
  pendingOffer: OfferedMetadata | undefined;
  /**
   * The queue's settings parsed by the client's pilot, replaced
   * together with `config`.
   */
  pilotSettings: unknown;
  /** The removal of this generation, once one began. */
  removal: Promise<boolean> | undefined;
  session: ProducerSession | undefined;
  readonly signal: AbortSignal;
  /** Settles once the generation started, or failed to. */
  readonly started: Promise<void>;
  state: "draining" | "running" | "starting" | "stopped";
  task: Promise<void>;
  wake: (() => void) | null;
}

/** Claims jobs for the configured queues and hands them to the runner. */
export class QueueProducer {
  readonly #context: RuntimeContext;
  readonly #controlPollIntervalMs: number;
  readonly #fetchKinds: readonly string[];
  readonly #heartbeatIntervalMs: number;
  readonly #listening: () => boolean;
  readonly #pilot: QueueProducerOptions["pilot"];
  /** Every generation, from the start of its start to the end of its drain. */
  readonly #queues = new Map<string, QueueRuntime>();
  readonly #runner: AttemptRunner;

  constructor(
    context: RuntimeContext,
    runner: AttemptRunner,
    options: QueueProducerOptions
  ) {
    this.#context = context;
    this.#controlPollIntervalMs = options.controlPollIntervalMs;
    this.#fetchKinds = options.fetchKinds;
    this.#heartbeatIntervalMs = options.heartbeatIntervalMs;
    this.#listening = options.listening;
    this.#pilot = options.pilot;
    this.#runner = runner;
  }

  /**
   * Start a queue added, already validated, while the runtime runs. A
   * queue being removed is replaced once its old generation stopped.
   */
  async add(name: string, queue: ResolvedQueue): Promise<void> {
    const validatedName = validateQueueName(name);
    const existing = this.#queues.get(validatedName);
    if (existing !== undefined) {
      if (existing.removal === undefined) {
        throw new ValidationError(
          `queue ${validatedName} is already configured`
        );
      }
      await existing.removal.catch(() => undefined);
      if (this.#queues.has(validatedName)) {
        throw new ValidationError(
          `queue ${validatedName} is already configured`
        );
      }
    }
    await this.start(validatedName, queue, true);
  }

  /**
   * Apply a queue command already committed by this client, and report it if
   * it changed the queue that this client works.
   */
  async applyCommittedControl(queue: QueueRow): Promise<void> {
    const runtime = this.#queues.get(queue.name);
    if (runtime === undefined) return;
    // Discard a read that started before this local commit, and read again in
    // case another client changed the queue since.
    runtime.controlRevision++;
    runtime.controlWake.abort();
    // A queue that's still starting reads its controls before its first claim.
    if (runtime.state === "running") await this.#setPaused(runtime, queue);
  }

  /** Each running queue's effective configuration and pause state. */
  diagnostics(): Readonly<Record<string, QueueRuntimeDiagnostics>> {
    return Object.fromEntries(
      [...this.#queues]
        .filter(([, runtime]) => runtime.state !== "starting")
        .map(([name, runtime]) => [
          name,
          {
            fetchCooldown: millisecondsToDuration(
              runtime.config.fetchCooldownMs
            ),
            maxWorkers: runtime.config.maxWorkers,
            paused: runtime.paused,
            pollInterval: millisecondsToDuration(runtime.config.pollIntervalMs),
          },
        ])
    );
  }

  /** Coalesce control notifications, including those arriving during a read. */
  wakeControl(name?: string): void {
    const wake = (runtime: QueueRuntime) => {
      runtime.controlWake.abort();
    };
    if (name === undefined) this.#queues.forEach(wake);
    else {
      const runtime = this.#queues.get(name);
      if (runtime !== undefined) wake(runtime);
    }
  }

  /**
   * Stop claiming a queue, drain its attempts, and shut its session down.
   * The name stays reserved until then, and a second removal joins the
   * first.
   */
  remove(name: string): Promise<boolean> {
    let validatedName: string;
    try {
      validatedName = validateQueueName(name);
    } catch (error: unknown) {
      return Promise.reject(error);
    }
    const runtime = this.#queues.get(validatedName);
    if (runtime === undefined) return Promise.resolve(false);
    runtime.removal ??= (async () => {
      const ran = await runtime.started.then(
        () => true,
        () => false
      );
      await this.#drain(runtime, new LifecycleError("River queue was removed"));
      if (this.#queues.get(validatedName) === runtime) {
        this.#queues.delete(validatedName);
      }
      if (!ran) return false;
      await this.#context.emit({
        at: this.#context.now(),
        kind: "queue_removed",
        queueName: validatedName,
      });
      return true;
    })();
    return runtime.removal;
  }

  /**
   * Persist a queue, load its controls, start its producer session, and
   * start its claim loop. Claims begin only after the controls load, so a
   * paused queue never claims. The name is reserved from the start; a
   * failed start releases it.
   */
  async start(
    name: string,
    resolved: ResolvedQueue,
    emit: boolean
  ): Promise<void> {
    let settle!: (error?: unknown) => void;
    const started = new Promise<void>((resolve, reject) => {
      settle = (error) => {
        if (error === undefined) resolve();
        // eslint-disable-next-line @typescript-eslint/prefer-promise-reject-errors -- the start's own failure
        else reject(error);
      };
    });
    void started.catch(() => undefined);
    const abort = new AbortController();
    // Shared by this generation's claims, control polls and heartbeat. The
    // link detaches when either the queue or the whole runtime stops.
    const link = new LinkedAbortSignal([
      this.#context.claimSignal,
      abort.signal,
    ]);
    const runtime: QueueRuntime = {
      abort,
      config: resolved.config,
      controlRevision: 0,
      controls: Promise.resolve(),
      controlWake: new AbortController(),
      drained: undefined,
      gate: Promise.resolve(),
      lastClaimStartedAtMs: Number.NEGATIVE_INFINITY,
      offered: undefined,
      pendingOffer: undefined,
      paused: false,
      pilotSettings: resolved.pilotSettings,
      removal: undefined,
      session: undefined,
      signal: link.signal,
      started,
      state: "starting",
      task: Promise.resolve(),
      wake: null,
    };
    this.#queues.set(name, runtime);
    let queue: QueueRow;
    try {
      queue = await this.#upsert(name);
      runtime.offered = {
        metadata: queue.metadata,
        text: queueMetadataText(queue),
      };
      runtime.paused = queue.pausedAt !== null;
      runtime.session = await this.#startSession(name, runtime, queue);
    } catch (error: unknown) {
      abort.abort(error);
      runtime.state = "stopped";
      if (this.#queues.get(name) === runtime) this.#queues.delete(name);
      settle(error);
      throw error;
    }
    runtime.state = "running";
    // The registration row can predate a pause notified during startup.
    // Only that queue's first claim waits for a fresh read.
    const firstRead =
      runtime.controlWake.signal.aborted && !runtime.signal.aborted
        ? Promise.withResolvers<undefined>()
        : undefined;
    runtime.controls = Promise.allSettled([
      this.#context.guard(this.#controlLoop(name, runtime, firstRead?.resolve)),
      this.#context.guard(this.#heartbeatLoop(name, runtime)),
    ]);
    runtime.task = this.#context.guard(
      firstRead === undefined
        ? this.#queueLoop(name, runtime)
        : firstRead.promise.then(() => this.#queueLoop(name, runtime))
    );
    this.#context.trackTask(runtime.task);
    runtime.session?.startReports();
    settle();
    if (emit) {
      await this.#context.emit({
        at: this.#context.now(),
        kind: "queue_added",
        queue,
      });
    }
  }

  /**
   * Stop claiming every queue, drain their attempts, stop their sessions'
   * reports, and shut the sessions down.
   */
  async drainAll(): Promise<void> {
    await Promise.all(
      [...this.#queues.values()].map((runtime) =>
        this.#drain(runtime, new LifecycleError("River runtime is stopping"))
      )
    );
  }

  /**
   * Replace a running queue's configuration, already validated, and reload
   * its controls.
   */
  async update(name: string, resolved: ResolvedQueue): Promise<void> {
    const validatedName = validateQueueName(name);
    const runtime = this.#queues.get(validatedName);
    if (runtime?.state !== "running" || runtime.removal !== undefined) {
      throw new ValidationError(`queue ${validatedName} is not configured`);
    }
    const queue = await this.#upsert(validatedName);
    // A control read that started earlier may have older metadata, and would
    // apply it after this.
    runtime.controlRevision++;
    const offer = { metadata: queue.metadata, text: queueMetadataText(queue) };
    await this.#offer(runtime, offer, () => {
      if (runtime.state !== "running") {
        throw new LifecycleError(`queue ${validatedName} is stopping`);
      }
      // The session validates the whole configuration before River
      // applies any of it.
      try {
        runtime.session?.configurationChanged({
          maxWorkers: resolved.config.maxWorkers,
          metadataText: offer.text,
          queue: frozenQueueRow(queue),
          settings: resolved.pilotSettings,
        });
      } catch (error: unknown) {
        // The metadata may be fine, so let the control loop offer it if it's new.
        runtime.controlWake.abort();
        throw error;
      }
      runtime.offered = offer;
      runtime.config = resolved.config;
      runtime.pilotSettings = resolved.pilotSettings;
    });
    // The queue may have changed since it was read, so leave applying and
    // reporting a pause or resume to the control loop.
    runtime.controlWake.abort();
    runtime.wake?.();
    await this.#context.emit({
      at: this.#context.now(),
      kind: "queue_reconfigured",
      queue,
    });
  }

  /** Wake one queue's claim loop, if it is waiting. */
  wake(name: string): void {
    this.#queues.get(name)?.wake?.();
  }

  /** Wake every queue's claim loop. */
  wakeAll(): void {
    for (const runtime of this.#queues.values()) runtime.wake?.();
  }

  // A heartbeat can wait on a row lock while a plain read can still see
  // committed controls. Each operation has its own timer and retry budget.
  async #heartbeatLoop(name: string, { signal }: QueueRuntime): Promise<void> {
    let failures = 0;
    try {
      while (!signal.aborted) {
        // Registration already wrote the first heartbeat.
        if (failures === 0)
          await abortableDelay(this.#heartbeatIntervalMs, signal);
        try {
          // Abort connection acquisition, but await a started write.
          await this.#writeHeartbeat(name, signal);
          failures = 0;
        } catch (error: unknown) {
          signal.throwIfAborted();
          await backOffAfterFailure(
            this.#context,
            "queue heartbeat",
            error,
            ++failures,
            signal,
            { queue: name }
          );
        }
      }
    } catch (error: unknown) {
      if (!signal.aborted) throw error;
    }
  }

  async #controlLoop(
    name: string,
    runtime: QueueRuntime,
    onFirstRead?: (value: undefined) => void
  ): Promise<void> {
    const { signal } = runtime;
    let failures = 0;
    while (!signal.aborted) {
      // Interrupt the wait, never the read. A notification during a read
      // leaves the wait aborted so the next pass starts immediately.
      runtime.controlWake = new AbortController();
      const wait = new LinkedAbortSignal([signal, runtime.controlWake.signal]);
      try {
        try {
          await this.#readControl(name, runtime).finally(() =>
            onFirstRead?.(undefined)
          );
          failures = 0;
        } catch (error: unknown) {
          signal.throwIfAborted();
          await backOffAfterFailure(
            this.#context,
            "queue control poll",
            error,
            ++failures,
            wait.signal,
            { queue: name }
          );
          continue;
        }
        await interruptibleDelay(
          this.#listening()
            ? LISTENING_POLL_INTERVAL_MS
            : this.#controlPollIntervalMs,
          wait.signal
        );
      } catch (error: unknown) {
        // A wake can abort the wait before shutdown aborts the read.
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- shutdown can race the read
        if (signal.aborted) return;
        if (!wait.signal.aborted || error !== wait.signal.reason) throw error;
      } finally {
        wait[Symbol.dispose]();
        onFirstRead = undefined;
      }
    }
  }

  async #readControl(name: string, runtime: QueueRuntime): Promise<void> {
    let queue: QueueRow | null;
    let revision: number;
    do {
      revision = runtime.controlRevision;
      queue = await raceWithAbort(
        this.#context.driver.queueGet(name),
        runtime.signal
      );
      if (queue === null || runtime.state !== "running") return;
      // This client may have changed the queue in the meantime.
    } while (revision !== runtime.controlRevision);
    this.#offerPersistedQueue(runtime, queue);
    await this.#setPaused(runtime, queue);
  }

  /** Pause or resume a queue like its row, and report it if that's a change. */
  async #setPaused(runtime: QueueRuntime, queue: QueueRow): Promise<void> {
    const paused = queue.pausedAt !== null;
    if (paused === runtime.paused) return;
    runtime.paused = paused;
    runtime.wake?.();
    await this.#context.emit({
      at: this.#context.now(),
      kind: paused ? "queue_paused" : "queue_resumed",
      queue,
    });
  }

  async #queueLoop(queue: string, runtime: QueueRuntime): Promise<void> {
    const active = new Set<Promise<void>>();
    const attempts = new Set<Promise<void>>();
    let claimFailures = 0;
    let databaseLikelyHasMore = false;
    const { signal } = runtime;
    try {
      while (!signal.aborted) {
        // Match River's producer: one claim may fill every currently
        // available worker slot. Completion ownership remains independently
        // bounded, so a large worker pool cannot create an unbounded
        // persistence backlog.
        const capacity = runtime.config.maxWorkers - active.size;
        // Like River for Go's producer after a full fetch, claim again as
        // soon as any worker slot frees, subject to the fetch cooldown.
        if (databaseLikelyHasMore && capacity <= 0 && active.size > 0) {
          await this.#waitForSlot(runtime, active);
          continue;
        }
        if (!runtime.paused && capacity > 0) {
          await this.#waitForFetchCooldown(runtime, signal);
          // Slots that freed during the cooldown join this claim, as Go
          // sizes a fetch when it starts.
          const claimLimit = () =>
            runtime.paused ? 0 : runtime.config.maxWorkers - active.size;
          let limit = claimLimit();
          if (limit <= 0) continue;
          runtime.lastClaimStartedAtMs = performance.now();
          const claimStartedAtMs = runtime.lastClaimStartedAtMs;
          // Cancellations of jobs not yet worked here that arrive while
          // this claim runs apply to the attempts it starts.
          const cancellations = this.#runner.watchCancellations();
          let claimedCount = 0;
          try {
            let claim: JobClaimResult | undefined;
            try {
              const session = runtime.session;
              claim = await this.#withGate(runtime, () => {
                // A claim queued behind a configuration change doesn't start
                // once the queue stopped claiming.
                signal.throwIfAborted();
                // The change may also have lowered the limit, or the queue may
                // have been paused.
                limit = claimLimit();
                if (limit <= 0) return undefined;
                const params = {
                  attemptedBy: this.#context.clientId,
                  // Without `fetchOnlyKnownKinds`, River claims every kind in a
                  // configured queue. Unknown kinds consume an attempt and
                  // persist a compatible execution error instead of remaining
                  // stranded indefinitely.
                  kinds: this.#fetchKinds,
                  queues: [{ limit, name: queue }],
                };
                return session === undefined
                  ? // A stop ends a wait for a connection, never a started
                    // claim.
                    this.#context.driver.jobClaim(params, { signal })
                  : session.claim(params, limit, signal, (id, attempt) =>
                      this.#runner.hasAttempt(id, attempt)
                    );
              });
            } catch (error: unknown) {
              // Rows a session claimed against its contract are left to the
              // rescuer, and the runtime stops, even when the claim raced a
              // stop or the queue's removal.
              if (error instanceof ClaimHandoffError) {
                this.#context.logger.error(
                  "River producer's claim broke its contract; the runtime stops",
                  { error: describeError(error), queue }
                );
                throw error;
              }
              // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- the signal can abort while awaiting
              if (signal.aborted) throw error;
              claimFailures += 1;
              await backOffAfterFailure(
                this.#context,
                "job claim",
                error,
                claimFailures,
                signal,
                { queue }
              );
              continue;
            }
            if (claim === undefined) continue;
            claimFailures = 0;
            this.#context.emitMetric({
              duration: measuredDuration(performance.now() - claimStartedAtMs),
              name: "job_get_available_duration",
              queue,
            });
            // Every claimed job, including one whose row couldn't be decoded,
            // is now running and needs an attempt, started in claim order
            // like River for Go. An undecodable job isn't worked; its attempt
            // fails with the decode error.
            const { decodeErrors, jobs } = claim;
            const claimed = jobs.map((job) => ({
              decodeError: decodeErrors?.get(job.id),
              job,
            }));
            this.#context.emitMetric({
              count: claimed.length,
              name: "job_get_available_count",
              queue,
            });
            for (const { decodeError, job } of claimed) {
              let releaseCapacity!: () => void;
              const capacityReleased = new Promise<void>((resolve) => {
                let released = false;
                releaseCapacity = () => {
                  if (released) return;
                  released = true;
                  resolve();
                };
              });
              const execution = this.#runner.run(
                job,
                releaseCapacity,
                decodeError,
                cancellations.cancelled(job.id)
              );
              const attempt = execution.finally(() => {
                attempts.delete(attempt);
                releaseCapacity();
                // The attempt ended and its outcome went to the completer.
                runtime.session?.jobFinished(job);
              });
              attempts.add(attempt);
              void attempt.catch((error: unknown) => this.#context.fail(error));
              const slot = Promise.race([attempt, capacityReleased]).finally(
                () => {
                  active.delete(slot);
                }
              );
              void slot.catch(() => undefined);
              active.add(slot);
            }
            claimedCount = claimed.length;
            databaseLikelyHasMore = claimed.length === limit;
          } finally {
            cancellations.end();
          }
          if (databaseLikelyHasMore) continue;
          if (claimedCount > 0) {
            await this.#waitForQueue(runtime, signal);
            continue;
          }
        }

        databaseLikelyHasMore = false;
        if (active.size >= runtime.config.maxWorkers) {
          await this.#waitForSlot(runtime, active);
        } else {
          await this.#waitForQueue(runtime, signal);
        }
      }
    } catch (error: unknown) {
      if (!signal.aborted || error instanceof ClaimHandoffError) throw error;
    } finally {
      // Every attempt settles, and reports its finished job, before the
      // generation drains further; a failed attempt already failed the
      // runtime.
      await Promise.allSettled(attempts);
    }
  }

  /**
   * Drain a generation once: stop its claims, wait for its attempts, stop
   * its session's reports, and shut the session down.
   */
  #drain(runtime: QueueRuntime, reason: LifecycleError): Promise<void> {
    runtime.drained ??= (async () => {
      await runtime.started.catch(() => undefined);
      if (runtime.state === "stopped") return;
      runtime.state = "draining";
      runtime.abort.abort(reason);
      runtime.wake?.();
      // A failed loop already failed the runtime.
      await runtime.task.catch(() => undefined);
      const session = runtime.session;
      if (session !== undefined) {
        await session.stopReports().catch((error: unknown) => {
          this.#context.logger.warn("River producer reports failed", {
            error: describeError(error),
          });
        });
        await session.shutdown();
      }
      await runtime.controls;
      runtime.state = "stopped";
    })();
    return runtime.drained;
  }

  /**
   * Offer a running generation's session a persisted queue row whose
   * metadata changed, between claims. A session that rejects it keeps its
   * configuration, and River logs why.
   *
   * Changes apply in the order they're read, like River for Go. A row's
   * `updated_at` can't order them, because clients whose clocks disagree
   * write it.
   */
  #offerPersistedQueue(runtime: QueueRuntime, queue: QueueRow): void {
    const session = runtime.session;
    if (session === undefined) return;
    const offer = { metadata: queue.metadata, text: queueMetadataText(queue) };
    // A rejected value is offered, and logged, once.
    const last = runtime.pendingOffer ?? runtime.offered;
    if (
      last !== undefined &&
      jsonValuesEqual(last.metadata, offer.metadata) &&
      last.text === offer.text
    ) {
      return;
    }
    void this.#offer(runtime, offer, () => {
      if (runtime.state !== "running") return;
      runtime.offered = offer;
      try {
        session.configurationChanged({
          maxWorkers: runtime.config.maxWorkers,
          metadataText: offer.text,
          queue: frozenQueueRow(queue),
          settings: runtime.pilotSettings,
        });
      } catch (error: unknown) {
        this.#context.logger.error(
          "River producer rejected the queue's persisted configuration",
          { error: describeError(error), queue: queue.name }
        );
      }
    });
  }

  /** Run `operation`, which offers the session metadata, between claims. */
  #offer(
    runtime: QueueRuntime,
    offer: OfferedMetadata,
    operation: () => void
  ): Promise<void> {
    runtime.pendingOffer = offer;
    return this.#withGate(runtime, () => {
      try {
        operation();
      } finally {
        // Later ones may be waiting already.
        if (runtime.pendingOffer === offer) runtime.pendingOffer = undefined;
      }
    });
  }

  /** Start a generation's producer session, when the pilot has one. */
  async #startSession(
    name: string,
    runtime: QueueRuntime,
    queue: QueueRow
  ): Promise<ProducerSession | undefined> {
    const pilot = this.#pilot;
    if (pilot === undefined) return undefined;
    const producer: unknown = await pilot.startProducer(
      Object.freeze({
        clientId: this.#context.clientId,
        database: pilot.database,
        maxWorkers: runtime.config.maxWorkers,
        metadataText: queueMetadataText(queue),
        queue,
        settings: runtime.pilotSettings,
        signal: runtime.signal,
      })
    );
    if (typeof producer !== "object" || producer === null) {
      throw new ExtensionError(
        `startProducer for queue ${JSON.stringify(name)} returned no producer`
      );
    }
    return new ProducerSession({
      context: this.#context,
      database: pilot.database,
      producer,
      queue: name,
      reportIntervalMs: pilot.reportIntervalMs,
    });
  }

  /** Run `operation` once no claim or configuration change is running. */
  #withGate<T>(
    runtime: QueueRuntime,
    operation: () => PromiseLike<T> | T
  ): Promise<T> {
    const run = runtime.gate.then(operation);
    runtime.gate = run.then(
      () => undefined,
      () => undefined
    );
    return run;
  }

  async #upsert(name: string) {
    return retryDatabaseOperation(
      () => this.#writeHeartbeat(name),
      this.#context.claimSignal
    );
  }

  #writeHeartbeat(name: string, signal?: AbortSignal) {
    const driver = this.#context.driver;
    if (driver.runtimeQueueUpsert === undefined) {
      throw new LifecycleError(
        "runtime backend cannot persist configured queue heartbeats"
      );
    }
    return driver.runtimeQueueUpsert(
      name,
      this.#context.nowOrNull(),
      signal === undefined ? undefined : { signal }
    );
  }

  async #waitForFetchCooldown(
    runtime: QueueRuntime,
    signal: AbortSignal
  ): Promise<void> {
    const remaining =
      runtime.config.fetchCooldownMs -
      (performance.now() - runtime.lastClaimStartedAtMs);
    if (remaining > 0) await abortableDelay(Math.ceil(remaining), signal);
  }

  #waitForQueue(runtime: QueueRuntime, signal: AbortSignal): Promise<void> {
    if (signal.aborted) return Promise.reject(signal.reason);
    return new Promise((resolve, reject) => {
      const cancel = unrefTimeout(
        done,
        jitteredPollInterval(
          runtime.config.pollIntervalMs,
          this.#context.random
        )
      );
      const onAbort = () => {
        cleanup();
        reject(signal.reason);
      };
      function cleanup() {
        cancel();
        signal.removeEventListener("abort", onAbort);
        runtime.wake = null;
      }
      function done() {
        cleanup();
        resolve();
      }
      runtime.wake = done;
      signal.addEventListener("abort", onAbort, { once: true });
    });
  }

  /**
   * Wait for a worker slot to free, or for an explicit wake-up, such as a
   * reconfiguration that raised the queue's capacity or a stop.
   */
  async #waitForSlot(
    runtime: QueueRuntime,
    active: ReadonlySet<Promise<unknown>>
  ): Promise<void> {
    const woken = Promise.withResolvers<undefined>();
    const wake = () => {
      woken.resolve(undefined);
    };
    runtime.wake = wake;
    try {
      await Promise.race([...active, woken.promise]);
    } finally {
      if (runtime.wake === wake) runtime.wake = null;
    }
  }
}

/**
 * A queue's poll interval plus a random jitter of up to a tenth of it, and
 * at least 10 ms, like River for Go's producer, so producers don't poll in
 * lockstep after a pause.
 */
function jitteredPollInterval(
  intervalMs: number,
  random: () => number
): number {
  return intervalMs + Math.floor(random() * Math.max(intervalMs / 10, 10));
}

/** A queue row the session can keep but not change. */
function frozenQueueRow(queue: QueueRow): QueueRow {
  const frozen = Object.freeze({
    ...queue,
    metadata: deepFreezeJson(toJsonObject(queue.metadata)),
  });
  copyQueueMetadataText(queue, frozen);
  return frozen;
}
