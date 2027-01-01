# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

⚠️ River no longer supports Postgres 14, which the Postgres project [stopped supporting](https://www.postgresql.org/support/versioning/) on November 12, 2026. The minimum version is now Postgres 15. Upgrade to it or a newer version, because River is no longer tested on Postgres 14. [PR #1674](https://github.com/riverqueue/river/pull/1674).

### Changed

- `queue_paused` and `queue_resumed` events are now only published when a queue that the client works is paused or resumed, like in River for Go. Previously, calling `client.queues.pause()` or `resume()` with a queue's name outside of a transaction published one even if the queue was already paused or the client doesn't work it. [PR #1665](https://github.com/riverqueue/river/pull/1665).
- Clients now query the database less while idle. With notifications, they check for queue changes once a minute instead of every two seconds, in case a notification is lost, and `queueControlPollInterval` applies only without them. `queueHeartbeatInterval` now defaults to 10 minutes instead of 30 seconds, and is never longer than a third of `maintenance.queueRetention`. [PR #1665](https://github.com/riverqueue/river/pull/1665).
- River now rebuilds its indexes daily on SQLite too, like River for Go. The `reindexerIndexNames` and `reindexerSchedule` settings apply, but `reindexerTimeout` doesn't, because SQLite can't stop a rebuild. River logs a warning for configured indexes that don't exist, which on SQLite includes those of the default indexes that are only on Postgres. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- When a worker's or the client's `retryPolicy` throws, or returns something that isn't a `Temporal.Instant`, is in the past, or is after the year 9999, River now logs an error and uses the default schedule. Previously, nothing was logged, and the client's policy decided when a worker's failed. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- ⚠️ **Breaking:** Job arguments can now be any JSON value, not just an object, so TypeScript code that reads fields from unchecked arguments no longer compiles. [PR #1664](https://github.com/riverqueue/river/pull/1664).

  **If your jobs have an object schema, you probably don't need to change anything.** The type of `job.args` in their workers is the same as before. You need to make changes if you read argument fields in a `decode` function, in a worker for a job without a schema or decoder, or from `job.rawArgs` or a job row such as a `client.jobs.get()` result.

  This is mainly a compile-time change. Jobs whose arguments are objects run as before.

  Any River client can now store a list, string, number, boolean, or `null` as a job's arguments. For example, `defineJob({ kind: "sum", schema: z.array(z.number()) })` takes a list of numbers. Until a schema or decoder has checked stored arguments, they could be any of these, so their type is now `JsonValue` instead of `JsonObject`. Reading a field from them gives an error like `Property 'url' does not exist on type 'string | number | ...'`.

  What to change, if you're affected:

  - **Workers for jobs without a schema or decoder**, including `defineJob<Input>()({ kind })`: add a schema, or check `job.args` with the new `isJsonObject` before reading its fields. Do this in plain JavaScript too, where nothing warns you: these workers can now receive a value that isn't an object, where River used to fail the job before calling them.
  - **Decoders:** check `value` with `isJsonObject` before reading its fields.
  - **Job rows, such as from `client.jobs.get()`, and `job.rawArgs` in workers:** check these with `isJsonObject` even if the job has a schema, because they hold the arguments from before the schema is applied.

  ```ts
  import { isJsonObject } from "riverqueue";

  workers.add(fetchPage, async ({ job }) => {
    if (!isJsonObject(job.args)) throw new TypeError("expected an object");
    console.log(job.args.url);
  });
  ```

  Before any client, in any language, stores arguments that aren't an object, upgrade every JavaScript client that uses that database. Older versions fail those jobs. See [upgrading to 0.4.0](docs/README.md#upgrading-to-040).
- Fetching jobs no longer checks in the database whether the queue is paused, which made fetches from queues with many available jobs slower on Postgres. Like River for Go, producers remember it, and learn of a pause or resume from its notification or by polling. A queue that's paused may therefore still start a few jobs at first. [PR #1665](https://github.com/riverqueue/river/pull/1665).
- Calling `completeTx` again after the same attempt has already completed its job now returns the job instead of rejecting, like in River for Go. [PR #1671](https://github.com/riverqueue/river/pull/1671).

- ⚠️ **Breaking:** For clients with a plugin that transforms job arguments, `@riverqueue/test` assertions like `requireInserted` now match and return the arguments the producer passed, not the stored form. [PR #1670](https://github.com/riverqueue/river/pull/1670).

  **If none of your clients has a `createJobArgsTransformPlugin` plugin, such as one that encrypts arguments, you don't need to change anything.**

  Otherwise, change tests that match or read the stored form to use the producer's arguments. For example, if a plugin stores `{ id: 42 }` as `{ value: 42 }`, match `{ args: { id: 42 } }`. Check `requireNotInserted` and `requireNotInsertedInDatabase` by hand: if they look for the stored form, they now pass even when the job was inserted. Pass the database assertions the River client itself, because a wrapper such as `{ jobs: client.jobs }` hides its plugins.

### Fixed

- A job's timeout now ends when its worker and `afterWork` hooks finish. Previously, slow middleware could make a finished job time out or be reported as stuck. [PR #1665](https://github.com/riverqueue/river/pull/1665).
- River now logs a warning when Postgres notifications arrive faster than a client can handle them and some are dropped. [PR #1665](https://github.com/riverqueue/river/pull/1665).
- On Postgres, deleting or retrying a job by ID while it starts, finishes, or is deleted now acts on the job's latest state. Previously, deleting a job that had just finished threw `JobRunningError`, and retrying it did nothing. [PR #1658](https://github.com/riverqueue/river/pull/1658).
- Deleting a few jobs by state from a large Postgres table no longer reads the whole table. [PR #1658](https://github.com/riverqueue/river/pull/1658).
- Inserting many jobs at once on Postgres no longer takes disproportionately longer with more jobs, including through the Prisma and Knex drivers. 10,000 jobs took six seconds, and now take half a second. [PR #1657](https://github.com/riverqueue/river/pull/1657).
- Fixed one stuck job with unusual data keeping every other stuck job from being rescued. This could happen with a rescue count in its metadata that wasn't a small whole number, a timestamp that SQLite couldn't read, or a retry date past the year 9999 on Postgres. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- The reindexer now goes on to the other indexes when it can't rebuild one, such as when a large index takes longer than `reindexerTimeout`. It also logs a warning when it skips an index because an earlier attempt left artifacts behind, which previously stopped that index from being rebuilt without any notice. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- Fixed one job's result that the database rejects, such as an error message with a NUL character on Postgres, keeping the results of other jobs from being saved. Those jobs had finished, but were rescued and run again later. Now only the rejected result is dropped. [PR #1656](https://github.com/riverqueue/river/pull/1656).
- Results of finished jobs are no longer dropped during some database outages, such as a failover to a server that's read-only at first. River now keeps trying to save them until the database recovers or the client stops. [PR #1656](https://github.com/riverqueue/river/pull/1656).
- An error message that's cut to River's maximum length in the middle of a character, such as an emoji, can now be saved. [PR #1656](https://github.com/riverqueue/river/pull/1656).
- Fixed a resumable step's cursor being saved with changes that the step made to it without calling `setCursor` or `checkpoint` with it, which could make a retry skip items. [PR #1656](https://github.com/riverqueue/river/pull/1656).
- Scheduling, rescuing, and cleaning no longer pause when the system clock is set back. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- Fixed a stopping leader on Postgres holding up the next client's election until its maintenance query finished, which could take up to 30 seconds. The same happened when a maintenance query took longer than node-postgres's `query_timeout`. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- Running jobs can now be cancelled by another client while their own client stops gracefully. Previously, the cancellation was never noticed and the job ran to completion. [PR #1653](https://github.com/riverqueue/river/pull/1653).
- A slow leadership resignation no longer holds up cancellations and other notifications. [PR #1653](https://github.com/riverqueue/river/pull/1653).
- Running jobs are now checked for cancellations once a minute even with notifications, in case one is lost. [PR #1653](https://github.com/riverqueue/river/pull/1653).
- A cancellation found by checking the database no longer applies to a later attempt that starts during the check. [PR #1653](https://github.com/riverqueue/river/pull/1653).
- Fixed a cancellation not reaching a job that's retried or rescued and starts again on the client that's still running an earlier attempt of it, if the client was just fetching the job. Only the earlier attempt was cancelled. It could also miss the new attempt later, once the earlier one had finished. [PR #1665](https://github.com/riverqueue/river/pull/1665).
- Fixed large batches of completed jobs being slow to save on Postgres. The time grew with the square of the batch size, so it mostly affected clients that set `completionBatchSize` far above its default of 100. Saving 5,000 jobs now takes about 50 ms instead of 670 ms in our benchmark. [PR #1671](https://github.com/riverqueue/river/pull/1671).
- Fixed a job's output and metadata being lost on Postgres when the job was rescued at the same moment as its result was being saved. [PR #1671](https://github.com/riverqueue/river/pull/1671).
- Fixed a job's earlier attempt changing the job when it finished after the same client had started a later attempt with the same number. [PR #1671](https://github.com/riverqueue/river/pull/1671).

  A snoozed or interrupted attempt gives its number back, so a later attempt can have the same one. Completions now also compare when the attempt was claimed.
- Fixed a duplicate event when a job's earlier attempt finished after a later attempt had already finished. The earlier attempt is now reported as `job_race`. [PR #1671](https://github.com/riverqueue/river/pull/1671).
- Fixed a job's earlier attempt overwriting the resumable progress of a later one when it saved a checkpoint in a transaction. [PR #1671](https://github.com/riverqueue/river/pull/1671).

  This happened when a worker outlived its attempt, for example by ignoring its timeout until the job was rescued and worked again. The job could then resume from the wrong step or cursor. `resumable.checkpoint` now rejects with a `LifecycleError` when a later attempt has started.
- Fixed the job cleaner on Postgres deleting a finished job that was being retried at the same time, so that the retry never ran. [PR #1662](https://github.com/riverqueue/river/pull/1662).

  If a cancelled, completed, or discarded job was past its retention period and was retried just as the cleaner selected it, the cleaner waited for the retry to commit and then deleted the job even though it was available again. In the same way, a queue that became active again while expired queues were being cleaned could lose its row in `river_queue`, along with its metadata and whether it was paused. The cleaner now locks the rows it selects, and leaves any that another transaction has locked for a later run. No migration or configuration change is needed.

- Fixed SQLite clients using their own clocks for leader election, fetching, and changes to jobs and queues. They now use SQLite's clock, like River for Go, so timestamps written by different clients of a database are comparable. [PR #1673](https://github.com/riverqueue/river/pull/1673).
- Fixed the cleanup of unused queues comparing the database's timestamps with the client's clock. The cutoff is now based on the database's clock, so a leader whose clock is far ahead no longer removes queues that are still in use. [PR #1661](https://github.com/riverqueue/river/pull/1661).
- Fixed a producer ignoring a change to its queue's metadata when the client's clock was ahead of the database's. [PR #1659](https://github.com/riverqueue/river/pull/1659).

  This affected clients with a pilot whose producer sessions use queue metadata. Queue heartbeats recorded the client's time, so a change made soon after one could look older than the row the producer already had, and the session kept its old configuration until a later heartbeat. Heartbeats now use the database's time, like River for Go, and a producer applies the latest metadata it reads whatever the row's `updated_at`, so another client's clock can't cause this either.
- Fixed a duplicate unique job blocking the job scheduler, so that scheduled and retryable jobs stopped running. [PR #1654](https://github.com/riverqueue/river/pull/1654).

  This affected unique jobs whose `byState` includes `discarded` but not `retryable`. Another job can take such a job's unique key while it waits to retry. When the retry came due, the scheduler tried to discard it as a duplicate, but `discarded` is one of its unique states, so it conflicted with the job holding the key and the whole batch failed with a unique constraint error. This repeated on every run for as long as the conflict remained. The scheduler now removes `discarded` from the unique states of a job it discards as a duplicate. The job keeps its unique key and other unique states, so it's still unique if it's retried, but it no longer blocks new jobs with the same key while it's discarded, including if it's discarded again after a retry. No migration or configuration change is needed.
- Fixed one job with `args`, `metadata`, or `errors` that JavaScript can't decode stopping the job scheduler on Postgres. [PR #1651](https://github.com/riverqueue/river/pull/1651).

  Any batch of due jobs that included such a job failed and was rolled back, and the next run tried the same job again. While a JavaScript client was leader, scheduled and retryable jobs could stop being made available, including jobs for River clients in other languages. For example, this happened when a job's `args` were a JSON array instead of an object. The scheduler now makes the job available like any other. A JavaScript client that can't decode a job it works fails the attempt with the decode error.
- Fixed one expired queue with `metadata` that JavaScript can't decode stopping the cleanup of other expired queues on Postgres. [PR #1651](https://github.com/riverqueue/river/pull/1651).
- Fixed the job scheduler on Postgres discarding every copy of a unique job, so that its work never ran. [PR #1649](https://github.com/riverqueue/river/pull/1649).

  This affected unique jobs whose `byState` excludes `retryable`, which allows a retryable job to share a unique key with a newer scheduled job. When both were due in the same scheduler batch, both were discarded with `unique_key_conflict` set to `scheduler_discarded` in their metadata. The scheduler now keeps the job that already holds the unique key and discards the others. Jobs weren't affected if every job sharing the key used the default unique states. Thanks [@Rohit-Dnath](https://github.com/Rohit-Dnath) for reporting this in [#1620](https://github.com/riverqueue/river/issues/1620), and [@wangentong50-cmyk](https://github.com/wangentong50-cmyk) for proposing a fix in [PR #1626](https://github.com/riverqueue/river/pull/1626).
- Fixed the job scheduler reading all of `river_job` on some runs, which got slower as the table grew. [PR #1646](https://github.com/riverqueue/river/pull/1646).

  To find unique conflicts, the scheduler joined each batch of due jobs back to `river_job`. Postgres could overestimate how many rows that would return and scan the whole table instead of looking up each job. Large batches are more exposed on Postgres 17 and later, where the planner [uses column statistics from materialized CTEs](https://www.postgresql.org/docs/17/release-17.html#RELEASE-17-OPTIMIZER) ([postgres/postgres@f7816ae](https://postgr.es/c/f7816aec2)), especially when unique jobs' `byState` states exclude `completed` so that many completed jobs share a key. The scheduler now looks for at most one conflict per job. No migration or configuration change is needed.
- Fixed a slow or failing heartbeat delaying other queues' heartbeats and pause or resume updates. [PR #1642](https://github.com/riverqueue/river/pull/1642).
- Fixed a producer claiming another batch after its queue was paused during the fetch cooldown. [PR #1639](https://github.com/riverqueue/river/pull/1639).

## [0.3.2] - 2026-11-09

### Fixed

- Accept `sqlite:path` and `sqlite::memory:` in the CLI alongside the existing `sqlite://` forms, including offline migration SQL export. [PR #1588](https://github.com/riverqueue/river/pull/1588).

## [0.3.1] - 2026-11-05

### Fixed

- Fixed maintenance services logging failures during shutdown or leadership loss when a driver returned a socket or SQL error instead of the cancellation reason. Genuine query timeouts and database failures are still reported. [PR #1577](https://github.com/riverqueue/river/pull/1577).
- Fixed a cancelled job that was retried being cancelled again when the client checked for cancellation requests, which it does while polling and after its notification stream reconnects. Retrying a job now clears its earlier attempt's cancellation request, like River for Go. [PR #1564](https://github.com/riverqueue/river/pull/1564).

## [0.3.0] - 2026-10-26

### Added

- Add optional `delete`, `deleteMany`, and `deleteBefore` pilot interceptors for job deletion through the client and job cleaner. Hooks run within the deletion transaction and can extend or replace the standard deletion. [PR #1502](https://github.com/riverqueue/river/pull/1502).
- Add `@riverqueue/driver-knex` for inserting jobs on Postgres inside Knex transactions, including batches, unique jobs, and nested savepoints. Configure its `knexTransactionAdapter` on `PgDriver` to use native Knex transactions with `completeTx` in workers. [PR #1516](https://github.com/riverqueue/river/pull/1516).
- Support native Prisma interactive transactions with `completeTx` in workers and `{ tx }` on Postgres client operations. Configure `prismaTransactionAdapter` from `@riverqueue/driver-prisma` on `PgDriver` to commit application writes and job completion together. [PR #1517](https://github.com/riverqueue/river/pull/1517).
- Support Node.js 24 across all packages. On runtimes without native `Temporal`, preload an application-provided polyfill before importing River, including in worker threads. River validates runtime support on library import and never installs or replaces a global polyfill. The standalone `riverqueue` CLI supplies its own polyfill when needed. Node.js 26 uses native `Temporal`. [PR #1497](https://github.com/riverqueue/river/pull/1497), [PR #1548](https://github.com/riverqueue/river/pull/1548).

### Changed

- **Breaking:** Resumable steps can no longer be nested. Calls fail before running child callbacks, preventing unreachable resume points and rolled-back parent checkpoints from being saved again. [PR #1534](https://github.com/riverqueue/river/pull/1534).
- **Breaking:** Like River for Go, `insertMany` rejects an empty batch with a `ValidationError` instead of returning an empty result. [PR #1504](https://github.com/riverqueue/river/pull/1504).
- Like River for Go, the client no longer caps `maxAttempts` at 32767: SQLite stores wider attempt counts, and the Postgres and Prisma drivers clamp `maxAttempts` to their 16-bit column on insert instead of failing. [PR #1504](https://github.com/riverqueue/river/pull/1504).
- Like River for Go's `ResumableStep`, a failed resumable step records the step's own error as the attempt's error instead of wrapping it in a `LifecycleError`. [PR #1504](https://github.com/riverqueue/river/pull/1504).

### Fixed

- Refresh a durable periodic job's saved row only after its next run time is loaded at startup or committed. When a startup write rolled back, keep-alive could revive an expired row, and the next leader enqueued every run since the row's old next run time. [PR #1540](https://github.com/riverqueue/river/pull/1540).
- Fail retries that omit a saved cursor-only step, while preserving their checkpoints for recovery. Jobs with an existing step marker retain their behavior, including legacy stale cursor entries. [PR #1534](https://github.com/riverqueue/river/pull/1534).
- Replace whole top-level metadata values on SQLite, including JSON null, matching Postgres. Completed resumable cursor steps no longer run again because of stale cursor entries. [PR #1533](https://github.com/riverqueue/river/pull/1533).
- Preserve first-step resumable cursors on failure and step progress on snooze. Transactional checkpoints no longer leak into deferred updates after rollback or a failed write; rolling back a successful checkpoint write may replay earlier unpersisted steps. [PR #1521](https://github.com/riverqueue/river/pull/1521).
- Worker threads respect cancellation received while loading a handler module, before invoking its handler. [PR #1497](https://github.com/riverqueue/river/pull/1497).
- Like River for Go, a leader whose renewal finds its term gone, because it expired or another process replaced it, gives up leadership at once instead of running maintenance until its local deadline passes. [PR #1504](https://github.com/riverqueue/river/pull/1504).
- `updateQueue` raising a full queue's `maxWorkers` starts jobs at once instead of waiting for a running job to finish. [PR #1504](https://github.com/riverqueue/river/pull/1504).

## [0.2.0] - 2026-10-07

### Added

- JavaScript now implements full River client support for Postgres and SQLite, interoperating with Go and Rust in the same database. Includes workers, graceful stopping and cancellation, leader election and maintenance, periodic and resumable jobs, job and queue management, hooks, middleware, events, migrations, CLI tooling, worker threads, and test helpers. Requires Node.js 26 with native `Temporal`; job IDs are `bigint` and timestamps are `Temporal.Instant`. This replaces the insert-only 0.1 API; see [migrating from 0.1](./docs/migrating-from-0.1.md) and `riverqueue codemod-0.1` for upgrades. [PR #1443](https://github.com/riverqueue/river/pull/1443).

## [0.1.0] - 2026-06-01

### Added

- Initial release of the River TypeScript client with insert-only support, matching the semantics of the Go River client. Includes a core `riverqueue` package with `Client`, `JobArgsObject`, `InsertManyParams`, unique job support, and configurable schema. Driver packages `@riverqueue/driver-pg` (node-postgres) and `@riverqueue/driver-prisma` (Prisma) are provided as separate workspace packages to keep transitive dependencies minimal. [PR #1](https://github.com/riverqueue/riverqueue-js/pull/1).
