# Changelog

All notable changes to River's Rust crates are documented in this file. The
workspace crates (`riverqueue`, `riverqueue-macros`, `riverqueue-migrate`,
`riverqueue-cli`, and `riverqueue-test`) are versioned and released together.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
Changes to River for Go are recorded in the [repository changelog](../CHANGELOG.md).

## [Unreleased]

⚠️ River no longer supports Postgres 14, which the Postgres project [stopped supporting](https://www.postgresql.org/support/versioning/) on November 12, 2026. The minimum version is now Postgres 15. Upgrade to it or a newer version, because River is no longer tested on Postgres 14. [PR #1674](https://github.com/riverqueue/river/pull/1674).

### Added

- SQLite clients that lead now rebuild River's indexes every day at midnight UTC, like River for Go. Configure or disable this with `SqliteDatabase::with_reindex`. [PR #1655](https://github.com/riverqueue/river/pull/1655).

### Changed

- Clients now refresh the row of each of their queues in `river_queue` every 10 minutes instead of every 30 seconds, like River for Go, or more often if `with_queue_retention` is less than 30 minutes. [PR #1665](https://github.com/riverqueue/river/pull/1665).
- Fetching jobs no longer checks in the database whether the queue is paused. Like River for Go, producers remember it, and learn of a pause or resume from its notification or by polling. A queue that's paused may therefore still start a few jobs at first. [PR #1665](https://github.com/riverqueue/river/pull/1665).
- `Client::insert_many` and `Client::insert_batch` now insert all of their jobs with one statement instead of one for each job, like River for Go. Large batches are inserted faster, especially when the database isn't nearby. [PR #1657](https://github.com/riverqueue/river/pull/1657).
- Renamed `PostgresReindexConfig` to `ReindexConfig` and `PostgresReindexSchedule` to `ReindexSchedule`, as they're now used for SQLite too. The former names still work, but are deprecated. [PR #1655](https://github.com/riverqueue/river/pull/1655).

### Fixed

- Fixed a job's timeout still applying after its worker and work-end hooks returned, while the rest of its middleware ran. Slow middleware could have its context cancelled, or the attempt aborted and recorded as failed, even though the job had succeeded in time. [PR #1665](https://github.com/riverqueue/river/pull/1665).
- Fixed retrying a job on Postgres doing nothing if the job finished while the retry waited for it. The job is now retried. [PR #1658](https://github.com/riverqueue/river/pull/1658).
- Fixed listing and bulk deleting jobs on Postgres reading much of `river_job` even when filtering by a few IDs, which got slower as the table grew. Queries now contain only the filters in use, so that Postgres can use an index once it reuses a query's plan. SQLite can now use an index to list finalized jobs of one state in order of `finalized_at`. [PR #1658](https://github.com/riverqueue/river/pull/1658).
- Fixed listing or bulk deleting more than about 32,000 jobs by ID on SQLite failing with "too many SQL variables". Bulk deletes now use one statement instead of one for each job. [PR #1658](https://github.com/riverqueue/river/pull/1658).
- Fixed invalid tags that middleware or an `insert_begin` hook added to a job being inserted. They're now rejected like any others. [PR #1657](https://github.com/riverqueue/river/pull/1657).
- Fixed one job's result that the database can't store, such as output containing a NUL character on Postgres, keeping other jobs that finished at about the same time `running`. The other results are now stored, and the rejected one is logged and left for the job to be rescued. [PR #1656](https://github.com/riverqueue/river/pull/1656).
- Fixed stuck jobs not being rescued while any one of them had a retry delay or timestamp too large to represent, or a `river:rescue_count` in its metadata that isn't a small integer. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- Fixed a panic in a retry policy or a worker's `next_retry` leaving the failed job `running` until it was rescued, and then stopping the rescuer as well. River now logs the panic and uses its default retry policy. It also does so for a retry delay that ends after the year 9999, which put the job off for 292 years. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- Fixed a panic in a periodic job's constructor or schedule stopping all periodic jobs, and one in a `periodic_jobs_start` hook stopping all maintenance, until another client became leader. Only that job or hook is affected now, and any other maintenance service that panics is restarted. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- Fixed a running job taking up to a minute to be cancelled by another client while its own client was stopping gracefully, or after the connection that receives notifications was lost. [PR #1653](https://github.com/riverqueue/river/pull/1653).
- Fixed a cancellation not reaching a job that's retried or rescued and starts again on the client that's still running an earlier attempt of it, if the client was just fetching the job. Only the earlier attempt was cancelled. [PR #1665](https://github.com/riverqueue/river/pull/1665).
- Fixed SQLite clients using their own clocks for leader election, fetching, and changes to jobs and queues. They now use SQLite's clock, like River for Go, so timestamps written by different clients of a database are comparable. [PR #1673](https://github.com/riverqueue/river/pull/1673).
- Fixed uniqueness by arguments rejecting arguments that don't serialize to a JSON object, such as a list or string. They're now hashed whole, matching River for Go. If uniqueness is limited to selected fields, those fields match nothing in such arguments, so all of these jobs with the same kind count as duplicates. Unique keys for object arguments are unchanged. [PR #1664](https://github.com/riverqueue/river/pull/1664).
- Accept `sqlite:` URL hints in offline migration SQL export, matching migration commands and preserving the existing `sqlite://` forms. [PR #1588](https://github.com/riverqueue/river/pull/1588).
- Reject empty SQLite paths in commands that connect to a database; bare prefixes remain valid for offline migration SQL export. [PR #1588](https://github.com/riverqueue/river/pull/1588).
- Refill worker slots freed during a fetch or its cooldown so queued jobs don't have to wait for the next poll or an extra cooldown. [PR #1644](https://github.com/riverqueue/river/pull/1644).
- Fixed the job scheduler reading all of `river_job` on some runs, which got slower as the table grew. [PR #1646](https://github.com/riverqueue/river/pull/1646).

  To find unique conflicts, the scheduler joined each batch of due jobs back to `river_job`. Postgres could overestimate how many rows that would return and scan the whole table instead of looking up each job. Large batches are more exposed on Postgres 17 and later, where the planner [uses column statistics from materialized CTEs](https://www.postgresql.org/docs/17/release-17.html#RELEASE-17-OPTIMIZER) ([postgres/postgres@f7816ae](https://postgr.es/c/f7816aec2)), especially when unique jobs' states exclude `completed` so that many completed jobs share a key. The scheduler now looks for at most one conflict per job. No migration or configuration change is needed.
- Fixed the job scheduler on Postgres discarding every copy of a unique job, so that its work never ran. [PR #1649](https://github.com/riverqueue/river/pull/1649).

  This affected unique jobs whose unique states exclude `retryable`, which allows a retryable job to share a unique key with a newer scheduled job. When both were due in the same scheduler batch, both were discarded with `unique_key_conflict` set to `scheduler_discarded` in their metadata. The scheduler now keeps the job that already holds the unique key and discards the others. Jobs weren't affected if every job sharing the key used the default unique states. Thanks [@Rohit-Dnath](https://github.com/Rohit-Dnath) for reporting this in [#1620](https://github.com/riverqueue/river/issues/1620), and [@wangentong50-cmyk](https://github.com/wangentong50-cmyk) for proposing a fix in [PR #1626](https://github.com/riverqueue/river/pull/1626).
- Fixed a duplicate unique job blocking the job scheduler, so that scheduled and retryable jobs stopped running. [PR #1654](https://github.com/riverqueue/river/pull/1654).

  This affected unique jobs whose unique states include `discarded` but not `retryable`. Another job can take such a job's unique key while it waits to retry. When the retry came due, the scheduler tried to discard it as a duplicate, but `discarded` is one of its unique states, so it conflicted with the job holding the key and the whole batch failed with a unique constraint error. This repeated on every run for as long as the conflict remained. The scheduler now removes `discarded` from the unique states of a job it discards as a duplicate. The job keeps its unique key and other unique states, so it's still unique if it's retried, but it no longer blocks new jobs with the same key while it's discarded, including if it's discarded again after a retry. No migration or configuration change is needed.
- Fixed a job's earlier attempt changing the job when it finished after a later attempt had started. [PR #1666](https://github.com/riverqueue/river/pull/1666).

  This happened when a worker outlived its attempt, for example by ignoring its timeout until the job was rescued and worked again. The earlier attempt's result was stored as long as the job was running, so it could complete, fail, cancel, or snooze the job while the later attempt was still working. If it completed the job, the later attempt's own result, including an error, was lost. A result is now only stored while the job is still on the same attempt, and otherwise it's dropped and no event is sent. `WorkContext::job_complete_tx` returns the new `Error::JobAttemptNotCurrent` if the job is running another attempt, so that the worker's transaction can be rolled back. No migration or configuration change is needed.
- Fixed the cleanup of unused queues comparing the database's timestamps with the client's clock. The cutoff is now based on the database's clock, so a leader whose clock is far ahead no longer removes queues that are still in use. [PR #1661](https://github.com/riverqueue/river/pull/1661).
- Fixed a job's earlier attempt overwriting the resumable progress of a later one when it saved a checkpoint in a transaction. [PR #1671](https://github.com/riverqueue/river/pull/1671).

  This happened when a worker outlived its attempt, for example by ignoring its timeout until the job was rescued and worked again. The job could then resume from the wrong step or cursor. The transactional checkpoint functions now return `Error::JobAttemptNotCurrent` when a later attempt has started.
- Fixed the job cleaner on Postgres deleting a finished job that was being retried at the same time, so that the retry never ran. [PR #1662](https://github.com/riverqueue/river/pull/1662).

  If a cancelled, completed, or discarded job was past its retention period and was retried just as the cleaner selected it, the cleaner waited for the retry to commit and then deleted the job even though it was available again. In the same way, a queue that became active again while expired queues were being cleaned could lose its row in `river_queue`, along with its metadata and whether it was paused. The cleaner now locks the rows it selects, and leaves any that another transaction has locked for a later run. No migration or configuration change is needed.

## [0.6.0] - 2026-11-05

### Added

- Add `riverqueue migrate-get` to export Postgres or SQLite migration SQL without a database connection, with Go-compatible version selection, exclusions, ordering, schema substitution, and migration headers. [PR #1584](https://github.com/riverqueue/river/pull/1584).

## [0.5.1] - 2026-11-05

### Fixed

- Align migration CLI output with Go: `migrate-list` shows every bundled version and name, marking the latest applied version with `*`; migration progress uses the Go format and reports when nothing remains to apply; successful validation is silent. SQL output now requires `--show-sql`, including with `--dry-run`. [PR #1580](https://github.com/riverqueue/river/pull/1580).
- Recover queue pause, resume, and metadata changes whose notifications were lost by polling persisted settings once a minute, including while the listener remains disconnected. [Issue #1579](https://github.com/riverqueue/river/issues/1579).
- Fixed Postgres maintenance, including reindexing, reporting a failure when a query error raced with shutdown or leadership loss. Successful query results, including commits, are preserved. [PR #1577](https://github.com/riverqueue/river/pull/1577).

## [0.5.0] - 2026-11-02

### Changed

- **Breaking:** Replace Chrono with Jiff 0.2 throughout the Rust API. Job timestamps, insertion options, retry hooks, periodic schedules, and test helpers now use `jiff::Timestamp`; River re-exports Jiff as `riverqueue::jiff`. Database formats and canonical timestamp JSON remain unchanged. [PR #1567](https://github.com/riverqueue/river/pull/1567).
- **Breaking:** Timestamps outside years -9999 to 9999 are rejected. The exact bounds are Jiff's `Timestamp::MIN` and `Timestamp::MAX`, narrower than Chrono's approximately ±262,000-year range. [PR #1567](https://github.com/riverqueue/river/pull/1567).
- **Breaking:** `CronSchedule::next_after` takes `&jiff::Zoned` and returns `Option<jiff::Zoned>`. `CronTimeZone::Fixed` uses `jiff::tz::Offset`, `CronTimeZone::Named` uses `jiff::tz::TimeZone`, and `CronTimeZone` is now `Clone` rather than `Copy`. Go-compatible cron scheduling behavior is unchanged. [PR #1567](https://github.com/riverqueue/river/pull/1567).
- **Breaking:** Rename the optional `chrono-tz` feature to `tzdb`. `PostgresReindexSchedule::DailyUtc` takes `jiff::civil::Time`. [PR #1567](https://github.com/riverqueue/river/pull/1567).

### Fixed

- Fixed a running job not being cancelled when its cancellation notification was lost, as happens if it's sent while the client's listener is reconnecting. Clients with notifications now also check their running jobs for cancellation requests once a minute, like River for Go. Retrying a job now clears its earlier attempt's cancellation request so that the retried job isn't cancelled again. [PR #1564](https://github.com/riverqueue/river/pull/1564).

## [0.4.0] - 2026-10-26

### Added

- Extend the unstable extension API with peer work hooks, resolved insertion options, and bounded producer claims. Post-insert callbacks now include existing unique duplicates, requested metadata, and duplicate flags. [PR #1501](https://github.com/riverqueue/river/pull/1501).
- Add optional pilot hooks for single-job, bulk, and cleaner-driven deletion. Hooks run within the deletion transaction and can extend or replace the standard deletion. [PR #1502](https://github.com/riverqueue/river/pull/1502).
- A worker cancels its job with a reason by returning `JobCancelError`, like River for Go's `JobCancel(err)`. Anywhere in the worker error's source chain, it cancels the job whatever attempts it has left, skips the error handler, and records `JobCancelError: <reason>` on the attempt as Go does. `WorkOutcome::Cancel` still cancels without a reason. [PR #1504](https://github.com/riverqueue/river/pull/1504).

### Changed

- **Breaking:** Resumable steps can no longer be nested. Calls fail before running child callbacks, preventing unreachable resume points and rolled-back parent checkpoints from being saved again. [PR #1534](https://github.com/riverqueue/river/pull/1534).
- **Breaking:** Attempt counts are now `i32` instead of `i16`, like River for Go's `int`: `JobRow::attempt` and `max_attempts`, `AttemptError::attempt` and `AttemptError::new`, `InsertOpts::max_attempts` and `with_max_attempts`, `InsertParams::max_attempts`, `ClientBuilder::default_max_attempts`, `MAX_ATTEMPTS_DEFAULT`, and `riverqueue-test`'s builders. On SQLite, which stores native integers, a job with more than 32,767 maximum attempts inserts and reads back unchanged, as in Go. On Postgres, whose columns are 16-bit, an insert clamps `max_attempts` to 32,767 like Go's drivers instead of failing. [PR #1504](https://github.com/riverqueue/river/pull/1504).

### Fixed

- Preserve original error types through work-begin hooks and peer outcomes so error handlers can downcast them. A `JobCancelError` reported for a peer cancels it, matching worker cancellation. [PR #1501](https://github.com/riverqueue/river/pull/1501).
- Fail retries that omit a saved cursor-only step, while preserving their checkpoints for recovery. Jobs with an existing step marker retain their behavior, including legacy stale cursor entries. [PR #1534](https://github.com/riverqueue/river/pull/1534).
- Replace whole top-level metadata values on SQLite, including JSON null, matching Postgres. Completed resumable cursor steps no longer run again because of stale cursor entries. [PR #1533](https://github.com/riverqueue/river/pull/1533).
- Preserve first-step resumable cursors on failure and step progress on snooze. Transactional checkpoints no longer leak into deferred updates after rollback or a failed write; rolling back a successful checkpoint write may replay earlier unpersisted steps. [PR #1521](https://github.com/riverqueue/river/pull/1521).

### Security

- Update locked TLS and constant-time comparison dependencies (`rustls`, `rustls-webpki`, `webpki-roots`, and `ctutils`) to address security advisories. [PR #1505](https://github.com/riverqueue/river/pull/1505), [PR #1527](https://github.com/riverqueue/river/pull/1527), [PR #1521](https://github.com/riverqueue/river/pull/1521).

## [0.3.0] - 2026-10-07

### Changed

- **Breaking:** Renamed `WorkerRegistry` to `Workers`, `register` to `add`, and `register_fn` to `add_fn` to align worker registration with Go's naming. Both methods retain their `Result` return type and registration behavior. [PR #1469](https://github.com/riverqueue/river/pull/1469).

## [0.2.0] - 2026-10-06

### Changed

- **Breaking:** Renamed `Client::start_with_graceful_shutdown` to `Client::start_with_graceful_stop` to match River's standard start/stop terminology. This is a rare breaking name change as the new Rust API stabilizes. [PR #1467](https://github.com/riverqueue/river/pull/1467).

## [0.1.0] - 2026-10-06

### Added

- First release of River for Rust. `riverqueue` provides a typed, Tokio-based client for Postgres (through SQLx) and SQLite that shares River's database schema and job protocol with River for Go, so Rust and Go clients can insert and work jobs in the same database. It includes typed workers, transactional inserts and completion, unique, scheduled, periodic, and resumable jobs, queue management, job cancellation, events, hooks, middleware, leader election, and maintenance services. Companion crates provide `#[derive(JobArgs)]` with unique options (`riverqueue-macros`), migration application and validation using Go's migration history (`riverqueue-migrate`), the `riverqueue` command for migrations and benchmarks (`riverqueue-cli`), and fixtures, insertion assertions, and worker test helpers (`riverqueue-test`). Requests run with `.tx(...)` use the caller's transaction directly, without a savepoint or nested transaction, like River for Go's `*Tx` methods. Errors may leave partial writes, so roll back the transaction or create an explicit savepoint around the request. [PR #1442](https://github.com/riverqueue/river/pull/1442).
