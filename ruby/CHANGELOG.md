# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

⚠️ River no longer supports Postgres 14, which the Postgres project [stopped supporting](https://www.postgresql.org/support/versioning/) on November 12, 2026. The minimum version is now Postgres 15. Upgrade to it or a newer version, because River is no longer tested on Postgres 14. [PR #1674](https://github.com/riverqueue/river/pull/1674).

### Added

- The leader now rebuilds River's indexes that grow with use once a day at midnight UTC, like River for Go. Use `reindexer_index_names`, `reindexer_schedule`, and `reindexer_timeout` in `River::Config` to change this, or `reindexer_index_names: []` to turn it off. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- The leader now deletes queues that no client has used for a day, like River for Go. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- Added `rescue_stuck_jobs_after` to `River::Config`, which sets how long a job can run before the leader checks whether it's stuck. [PR #1655](https://github.com/riverqueue/river/pull/1655).

### Changed

- Maintenance now runs each of its services on a thread of its own, with the intervals, batch sizes, and time limits of River for Go, so a slow service no longer holds up the others or makes the client lose its leadership. This takes more connections from your pool: see [Maintenance services and retention](docs/README.md#maintenance-services-and-retention). Custom `maintenance_services` can now run at the same time as each other. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- Stuck jobs are now rescued by the same rules as in River for Go. The worker's `next_retry` is used, a job whose kind has no worker is discarded instead of retried, and with a `job_timeout` above a minute, a job is rescued after an hour plus that timeout instead of an hour. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- Periodic jobs now start over when a client becomes leader, like in River for Go: jobs with `run_on_start` are inserted then, rather than only once per process, and others wait for the next time of their schedule. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- A worker's `timeout` that raises or isn't valid is now logged, and the client's `job_timeout` is used instead of failing the job. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- A running job whose cancellation was requested is now `completed` if its worker returns normally anyway, and `discarded` if its last attempt fails, like in River for Go. Before, it was `cancelled`, as it still is if it would otherwise run again. Likewise, `Client#job_complete_tx` no longer raises `JobCancelError` for such a job, and returns a job that has stopped running, such as because it was rescued, as it is instead of raising an error. [PR #1656](https://github.com/riverqueue/river/pull/1656).
- Running jobs are no longer checked for cancellations on every fetch. Like River for Go, a client checks once a minute while it receives notifications, and every two seconds otherwise, such as with `poll_only: true`. A longer `fetch_poll_interval` no longer delays cancellations. [PR #1653](https://github.com/riverqueue/river/pull/1653).
- ⚠️ **Breaking:** `job.args` is now `nil` instead of `{}` for a job whose stored arguments are `null`. [PR #1664](https://github.com/riverqueue/river/pull/1664).

  A worker couldn't tell `null` from an empty object, although any River client can store either. If a job's arguments can be `null`, check for `nil` before reading from `job.args`: `job.args["id"]` used to return `nil` for these jobs, and now raises `NoMethodError`. Jobs with any other arguments need no changes.
- Fetching jobs no longer reads the queue from the database first to check whether it's paused. Like River for Go, producers remember it, and learn of a pause or resume from its notification, or by checking every two seconds without notifications. A queue that's paused may therefore still start a few jobs at first. [PR #1665](https://github.com/riverqueue/river/pull/1665).

### Fixed

- Fixed queues used only by Ruby clients being deleted after a day by other languages' queue cleaners, along with their paused state and metadata. Clients now update their queues' rows every ten minutes, like River for Go, and add them again if they're deleted. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- Fixed each periodic job being inserted once more when another client became leader, if it had been due while that client wasn't the leader. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- Fixed periodic jobs running a little later each time. Each run is now scheduled from the time of the previous one, rather than from when it was inserted. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- Fixed two clients running maintenance at the same time when one of them took too long to renew its leadership. A leader now stops its maintenance before its lease expires. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- Cleaning up more than 1,000 jobs, or rescuing more than 1,000, no longer takes several rounds of maintenance 30 seconds apart. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- Fixed one stuck job keeping others from being rescued because of a malformed time on SQLite, a malformed rescue count, or a `timeout` or `next_retry` that raises an error like `NotImplementedError` or returns a time that can't be stored. An infinite time on Postgres only affects its own job with Active Record, but still holds up others with Sequel. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- Fixed jobs that succeeded being retried or discarded when their result couldn't be stored, such as during a short database outage or because of a statement or lock timeout. The client now tries again until it works or the client stops, without calling the error handler or retry policy for it. A result that the database rejects, such as one with a null character on Postgres, is logged and dropped after three tries, and its job is rescued later. [PR #1656](https://github.com/riverqueue/river/pull/1656).
- Fixed jobs staying `running` until they were rescued when their error message wasn't valid UTF-8, or when their worker raised an error that isn't a `StandardError`, like `NotImplementedError`. Both now count as a failed attempt. [PR #1656](https://github.com/riverqueue/river/pull/1656).
- Fixed a job whose saved progress of resumable steps is malformed taking up a place in its queue for good, and keeping the client from stopping. It now starts over from the first step, as in River for Go. [PR #1656](https://github.com/riverqueue/river/pull/1656).
- Fixed changes that a worker made in place to the cursor of a resumable step being saved without `resumable_set_cursor` or `resumable_checkpoint`. [PR #1656](https://github.com/riverqueue/river/pull/1656).
- Fixed cancelling, deleting, or retrying a job while another transaction changes it. A cancellation could be lost when the job was being retried, a retry could do nothing when the job was just finishing, and `job_delete` could return a job that had just finished as if it had been deleted. [PR #1658](https://github.com/riverqueue/river/pull/1658).
- Scheduled and retried jobs are now available when they're due, rather than up to five seconds later, and many of them being due at once no longer makes more available only at a rate of about 200 a second. As with River for Go, clients aren't notified of a job that was made available ahead of time, so it starts once its queue looks for jobs again and has room for it. [PR #1660](https://github.com/riverqueue/river/pull/1660).
- Clients now notice within about 15 seconds when the Postgres connection that receives notifications was lost silently, and reconnect. [PR #1653](https://github.com/riverqueue/river/pull/1653).
- A job's timeout now also limits `work_end` hooks, which could keep it running without end. [PR #1665](https://github.com/riverqueue/river/pull/1665).
- Fixed a cancelled job's worker being interrupted again with every check for cancellations, so that one that rescued `JobCancelError` to clean up might never finish doing so. It's now interrupted once. [PR #1665](https://github.com/riverqueue/river/pull/1665).
- Pausing or resuming a queue in a transaction now takes effect and publishes its event on the client only once the transaction commits. [PR #1665](https://github.com/riverqueue/river/pull/1665).
- Fixed the client losing track of a job that's retried or rescued and starts again while an earlier attempt of it is still running. The queue could run more than `max_workers` jobs at once, `stop` might not wait for or interrupt every attempt, and cancelling the job might not reach the running one. [PR #1665](https://github.com/riverqueue/river/pull/1665).
- Fixed a job's earlier attempt overwriting the resumable progress of a later one when it saved a checkpoint in a transaction. [PR #1671](https://github.com/riverqueue/river/pull/1671).

  This happened when a worker outlived its attempt, for example by ignoring its timeout until the job was rescued and worked again. The job could then resume from the wrong step or cursor. `resumable_checkpoint` now raises `River::Error` when a later attempt has started. Until then, an attempt whose job was rescued can keep saving its progress, where previously only its first checkpoint worked.
- Fixed the metadata and output recorded by an attempt being lost when its job had already left the running state, for example because it was cancelled or rescued. They're now stored as long as no later attempt has started. [PR #1671](https://github.com/riverqueue/river/pull/1671).
- Fixed a job's earlier attempt changing the job when it finished after a later attempt had started. [PR #1666](https://github.com/riverqueue/river/pull/1666).

  This happened when a worker outlived its attempt, for example by ignoring its timeout until the job was rescued and worked again. The earlier attempt's result was stored as long as the job was running, so it could complete, fail, cancel, snooze, or delete the job while the later attempt was still working. If it completed the job, the later attempt's own result, including an error, was lost. A result is now only stored while the job is still on the same attempt, and otherwise it's dropped and no event is sent. `Client#job_complete_tx` already did this, except when the worker had replaced its job's row with a newer one. No migration or configuration change is needed.

  `Client#job_update(id, attempted_at: nil)` now leaves the claim time of a running job in place. Clearing it would keep the job's result from being stored, and the job from being rescued.

  If you maintain your own driver and it overrides `job_delete_if_running` or `job_set_state_if_running`, both must now accept an optional `expected_job:` keyword.
- Fixed clients whose clocks disagree treating each other's leases and jobs as expired, not yet due, or due early. Leader election, fetching, and queue changes now use the database's clock on Postgres and SQLite, like River for Go. [PR #1673](https://github.com/riverqueue/river/pull/1673).

  A client whose clock was about 30 seconds or more ahead could take over from a leader that was still running, so that two clients ran maintenance at once. It also inserted jobs that other clients didn't see as due until their own clocks caught up. Jobs inserted without `scheduled_at` now get the database's time.
- Fixed `by_args: true` raising `ArgumentError` for arguments that don't encode to a JSON object, such as an array or string. They're now hashed whole, matching River for Go. Unique keys for object arguments are unchanged. [PR #1664](https://github.com/riverqueue/river/pull/1664).
- Fixed a duplicate unique job blocking the job scheduler, so that scheduled and retryable jobs stopped running. [PR #1654](https://github.com/riverqueue/river/pull/1654).

  This affected unique jobs whose `by_state` includes `discarded` but not `retryable`. Another job can take such a job's unique key while it waits to retry. When the retry came due, the scheduler tried to discard it as a duplicate, but `discarded` is one of its unique states, so it conflicted with the job holding the key and the whole batch failed with a unique constraint error. This repeated on every run for as long as the conflict remained. The scheduler now removes `discarded` from the unique states of a job it discards as a duplicate. The job keeps its unique key and other unique states, so it's still unique if it's retried, but it no longer blocks new jobs with the same key while it's discarded, including if it's discarded again after a retry. No migration or configuration change is needed.
- Fixed the job scheduler on Postgres discarding every copy of a unique job, so that its work never ran. [PR #1649](https://github.com/riverqueue/river/pull/1649).

  This affected unique jobs whose `by_state` excludes `retryable`, which allows a retryable job to share a unique key with a newer scheduled job. When both were due in the same scheduler batch, both were discarded with `unique_key_conflict` set to `scheduler_discarded` in their metadata. The scheduler now keeps the job that already holds the unique key and discards the others. Jobs weren't affected if every job sharing the key used the default unique states. Thanks [@Rohit-Dnath](https://github.com/Rohit-Dnath) for reporting this in [#1620](https://github.com/riverqueue/river/issues/1620), and [@wangentong50-cmyk](https://github.com/wangentong50-cmyk) for proposing a fix in [PR #1626](https://github.com/riverqueue/river/pull/1626).
- Fixed the job scheduler reading all of `river_job` on some runs, which got slower as the table grew. [PR #1646](https://github.com/riverqueue/river/pull/1646).

  To find unique conflicts, the scheduler joined each batch of due jobs back to `river_job`. Postgres could overestimate how many rows that would return and scan the whole table instead of looking up each job. Large batches are more exposed on Postgres 17 and later, where the planner [uses column statistics from materialized CTEs](https://www.postgresql.org/docs/17/release-17.html#RELEASE-17-OPTIMIZER) ([postgres/postgres@f7816ae](https://postgr.es/c/f7816aec2)), especially when unique jobs' `by_state` states exclude `completed` so that many completed jobs share a key. The scheduler now looks for at most one conflict per job. No migration or configuration change is needed.
- Count worker slots freed during the fetch cooldown when sizing the next batch, avoiding an extra cooldown for queued jobs. [PR #1644](https://github.com/riverqueue/river/pull/1644).

## [0.16.1] - 2026-11-09

### Fixed

- Accept `sqlite:` and `sqlite://` URLs with both Active Record and Sequel, including `:memory:` databases, while preserving the `sqlite3:` aliases. [PR #1588](https://github.com/riverqueue/river/pull/1588).
- Reject empty SQLite paths in commands that connect to a database; bare prefixes remain valid for offline migration SQL export. [PR #1588](https://github.com/riverqueue/river/pull/1588).

## [0.16.0] - 2026-11-04

### Added

- Add `output:` to `Client#job_update` and `River::JobUpdateParams` to persist job output immediately with an atomic metadata update that preserves other keys. Explicit `output: nil` stores JSON null; when `metadata:` is also supplied, output is applied to that replacement metadata. [PR #1568](https://github.com/riverqueue/river/pull/1568).

### Fixed

- Reduce database overhead in the Active Record and Sequel drivers: use `RETURNING` to avoid redundant row fetches, claim batches and clean up finalized jobs in one statement, and omit unnecessary transactions. Return Active Record connections to the pool after operations and avoid allocating models for job reads. Avoid slow Postgres fetching-index scans for updates and deletes targeting a job by ID when state statistics are stale. Thanks [@jpcamara](https://github.com/jpcamara) for the original performance investigation and proposed fixes in [PR #1566](https://github.com/riverqueue/river/pull/1566). [PR #1574](https://github.com/riverqueue/river/pull/1574).
- Prevent ordinary job wakeups from interrupting maintenance error backoff and causing rapid retries during persistent failures. Thanks [@jpcamara](https://github.com/jpcamara) for the original proposed fix in [PR #1566](https://github.com/riverqueue/river/pull/1566). [PR #1574](https://github.com/riverqueue/river/pull/1574).
- Enforce the 32 MiB encoded UTF-8 JSON limit for `Job#output=`, preserving previous output when validation fails. [PR #1569](https://github.com/riverqueue/river/pull/1569).

## [0.15.0] - 2026-10-30

### Added

- Add `river migrate-get` for offline Postgres/SQLite SQL export with version selection, exclusions, and schema substitution; `river validate` to check migration state without applying changes; and `river version` / `river --version` to report active core, Pro, and Ruby runtime versions. Export and validation support `--line pro`. [PR #1560](https://github.com/riverqueue/river/pull/1560).

## [0.14.0] - 2026-10-26

### Added

- Receive Postgres and SQLite notifications for insertions, queue controls, cancellation, and leadership handoffs, with reconnect recovery and a `poll_only` option. [PR #1496](https://github.com/riverqueue/river/pull/1496).
- Add `Client#request_resign` to request that the maintenance leader relinquish leadership after the caller's transaction commits. [PR #1496](https://github.com/riverqueue/river/pull/1496).
- Allow `River::Workers#add` to register a kind and a work block, using the client's default retry and timeout policies. [PR #1486](https://github.com/riverqueue/river/pull/1486).
- Added `Client#job_complete_tx(job)` to complete a running job in the caller's Active Record or Sequel transaction, including pending metadata and output. An active transaction on the driver's connection is required. Completion rolls back with the transaction; once committed, it takes precedence over subsequent worker errors and emits a completion event when the worker finishes. [PR #1490](https://github.com/riverqueue/river/pull/1490).

### Changed

- River operations called inside an open Active Record or Sequel transaction now run in that transaction and open no savepoint of their own. If an operation raises, roll back the transaction, or wrap the call in your own savepoint to recover and continue. A `driver.rollback_exception` raised inside `Driver#transaction` now reaches the enclosing transaction block, as a rollback raised in your own code would. Before, it rolled back only River's savepoint. Set `RIVER_USE_LEGACY_SUBTRANSACTIONS=1` (or `true`) to restore the savepoints. This temporary fallback will be removed in a future release. [PR #1544](https://github.com/riverqueue/river/pull/1544).
- `work_end(job, error)` hooks now return the attempt's error, matching Go. Return the incoming error to preserve it, a replacement exception to change it, or `nil` to clear a failure. The return value feeds the next hook in registration order. Existing observing hooks must explicitly return `error`. End hooks are skipped if `work_begin` raises or the worker raises an exception outside `StandardError`. [PR #1520](https://github.com/riverqueue/river/pull/1520).

### Fixed

- The scheduler no longer opens a savepoint for each due job to catch unique key conflicts. A pass that made more than 64 jobs available overflowed the Postgres subtransaction cache, which can slow queries across the server. The scheduler now finds conflicts with one statement on Postgres and checks before each write on SQLite. Conflicting jobs are still discarded with `unique_key_conflict: scheduler_discarded` metadata. On Postgres, the scheduler now waits for a due job that another transaction has locked, instead of skipping it. [PR #1544](https://github.com/riverqueue/river/pull/1544).
- Default periodic jobs to their occurrence time, preserving constructor and argument-level schedules. [PR #1537](https://github.com/riverqueue/river/pull/1537).
- Fail retries that omit a saved cursor-only step, while preserving their checkpoints for recovery. Jobs with an existing step marker retain their behavior, including legacy stale cursor entries. [PR #1534](https://github.com/riverqueue/river/pull/1534).
- Support large SQLite metadata updates without reaching the expression-depth limit, preserving top-level replacement and JSON null values. [PR #1533](https://github.com/riverqueue/river/pull/1533).
- A `River::Config` without an explicit `id:` generates its default client ID on first use in each process, so clients built before a fork (as with preloading Puma, Unicorn, or Pitchfork servers) no longer share one ID across forked workers. Explicit IDs are unchanged, and `Config#with` copies share the original's ID. [PR #1498](https://github.com/riverqueue/river/pull/1498).
- Inserting a job stores its encoded args as given instead of decoding and re-encoding them in Ruby, which rewrote numbers like `1.10` as `1.1` and `1e3` as `1000.0` and rounded digits beyond `Float` precision. Postgres applies its usual `jsonb` normalization, and SQLite keeps the encoded bytes, matching River's Go drivers. Affects Active Record on Postgres and SQLite, and Sequel on SQLite. [PR #1503](https://github.com/riverqueue/river/pull/1503).
- Wake workers when scheduled jobs become available or jobs are manually retried, including workers in other clients. [PR #1496](https://github.com/riverqueue/river/pull/1496).
- Honor cancellations that arrive between claiming a job and starting its worker. [PR #1496](https://github.com/riverqueue/river/pull/1496).
- Preserve worker wakeups that arrive between a fetch and the producer going to sleep. [PR #1496](https://github.com/riverqueue/river/pull/1496).

## [0.13.0] - 2026-10-08

### Added

- Expanded checks against Go-generated conformance fixtures to cover cron schedules, snooze counters, all shared metadata keys, and queue-control and leadership notification emission through both SQL drivers. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Added `CRON_TZ=` / `TZ=` prefixes, `?` wildcards, and Go-style `@every` durations to `PeriodicCron`. [PR #1463](https://github.com/riverqueue/river/pull/1463).

### Changed

- Ruby is now developed in the main [River repository](https://github.com/riverqueue/river/tree/master/ruby). Gem names and require paths are unchanged. The four public gems (`riverqueue`, `riverqueue-activerecord`, `riverqueue-sequel`, and `riverqueue-rails`) are released together. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Job insertion accepts only `available`, `pending`, and `scheduled` states. `running`, `retryable`, and terminal states are rejected, including when set by insertion hooks. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Insertion rejects queue names containing characters other than ASCII letters, digits, underscores, hyphens, colons, or periods. Nonzero `UniqueOpts#by_period` values must be at least one second. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Attempt counts must be between 0 and 32,767, and `max_attempts` must be between 1 and 32,767. These bounds also apply on SQLite. `job_retry` raises `ArgumentError` when another attempt would exceed the limit. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Job and queue metadata updates require a Hash; JSON-encoded strings are no longer accepted. Pass an empty Hash to clear metadata. Updates to `attempted_by` require string entries. [PR #1463](https://github.com/riverqueue/river/pull/1463).

### Fixed

- Externally claimed jobs honor worker retry hooks, including Active Job's retry policy, and use their claim timestamps for queue-wait statistics and attempt errors. Worker initialization failures are logged without losing the reported work error. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Externally reported cancellation, snooze, and interruption signals follow normal worker finalization instead of being recorded as ordinary failures. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Graceful shutdown and queue removal continue observing remote cancellation until active jobs finish, including when worker timeouts are disabled or cancellation polling temporarily fails. Draining waits respect polling intervals and wake when the last attempt finishes. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Blocking lifecycle calls from the client's own runtime threads fail immediately instead of waiting for themselves. Workers can still request nonblocking stop. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Inserts reject states other than `available`, `pending`, and `scheduled`, preventing stranded `running` jobs without attempt timestamps. Insertion hooks are checked after all callbacks run, and invalid batches roll back hook writes. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- The Sequel driver preserves application `ArgumentError` exceptions raised inside SQLite transactions after rolling back, including validation errors from insertion hooks. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Job inserts and updates reject attempt limits above 32,767 consistently across databases. Attempt updates and manual retries enforce the portable counter range, and claims tolerate counters already at the limit. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Wildcard queue pause and resume publish events for every affected queue, including beyond 100 queues. Events use the update's snapshots so concurrent changes cannot replace their contents or introduce unrelated queues. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Manually retrying a cancelled job clears the old cancellation request so its next attempt can complete. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Cancellation wins atomically over discarded attempts and other state transitions, including the last attempt or a worker that disables retries. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Stuck-job rescue falls back to the default retry policy per job when an application policy fails or returns an invalid time, allowing recovery and cleanup to continue. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Clients without consumer queues run configured periodic jobs and maintenance services. Adding periodic jobs starts maintenance when needed; registration is rejected when leader election is disabled. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Bulk deletion excludes running jobs before applying its limit and locks eligible Postgres rows so concurrent retries cannot cause deletion of jobs that no longer match the filters. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Stuck-job rescue respects longer or disabled client and worker timeouts and scans past protected attempts without consuming the rescue limit. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Snoozing and rescue tolerate JSON counters that overflow SQLite's floating-point representation. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Snoozing tolerates nonnumeric metadata counters instead of failing on booleans or collections. Ruby-specific recovery cases are tested independently of the shared Go fixtures. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Periodic jobs now carry `periodic: true` and, when named, `river:periodic_job_id`, while preserving constructor options and application metadata. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Queue pause, resume, metadata changes, and leader resignation now broadcast notifications for clients in other languages. Notifications commit and roll back with the corresponding database change. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Cron schedules include both occurrences of repeated daylight-saving times when given a local reference time. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Job insertion rejects invalid queue names, nonpositive attempt limits, and nonzero uniqueness periods shorter than one second before writing any jobs. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Custom maintenance service failures are logged without blocking other services, stuck-job rescue, or cleanup. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Job updates reject non-object metadata before writing to the database, preserving the existing job when invalid metadata is supplied. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Job completion atomically checks for cancellation so a concurrent cancellation cannot be overwritten by completion, including when finalization hooks are configured. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Job updates reject nonpositive attempt limits consistently on Postgres and SQLite. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Job lifecycle events report worker execution and completion durations separately using a monotonic clock. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Finalization hooks that delete jobs honor concurrent cancellation and record the cancelled attempt instead of deleting it. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Queue metadata writes and job metadata merges reject non-object values before changing persisted data. Job updates also reject non-string worker IDs in attempt histories. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Unique inserts with `exclude_kind` preserve the existing job's kind when a different kind conflicts, on both databases and through both drivers. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Retrying, snoozing, and interrupting jobs preserve the original queue-wait duration in lifecycle events. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Invalid rescue counters no longer prevent other stuck jobs in the batch from being rescued. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- SQLite retains only the newest 100 worker IDs when claiming a job, matching Postgres. [PR #1463](https://github.com/riverqueue/river/pull/1463).
- Attempt-error serialization supports frozen timestamps and preserves the caller's timezone. [PR #1463](https://github.com/riverqueue/river/pull/1463).

## [0.12.0] - 2026-10-01

### Added

- Add a full Ruby client for River with Go-compatible job insertion and execution on Postgres, SQLite, and YugabyteDB through ActiveRecord or Sequel. Includes workers, retries, cancellation, periodic and resumable jobs, job-persisted logging, job administration, migration and worker CLIs, and testing helpers. Rails and Active Job integration is available through `riverqueue-rails`, with workflows, batches, sequences, concurrency controls, and other advanced features in the separately distributed `riverqueue-pro` gem. [PR #70](https://github.com/riverqueue/riverqueue-ruby/pull/70).

## [0.11.0] - 2026-09-02

### Added

- Add SQLite support to the ActiveRecord and Sequel drivers, including current River JSONB storage, atomic bulk inserts, unique jobs, and notification-outbox writes. [PR #67](https://github.com/riverqueue/riverqueue-ruby/pull/67).

### Changed

- Stop pulling in `pg` as a hard dependency of either driver. Applications now select their database adapter by including `pg` for Postgres or `sqlite3` for SQLite. [PR #67](https://github.com/riverqueue/riverqueue-ruby/pull/67).

## [0.10.1] - 2026-04-09

### Fixed

- Fix ActiveRecord JSONB args. [PR #60](https://github.com/riverqueue/riverqueue-ruby/pull/60).

## [0.10.0] - 2026-03-29

### Changed

- Upgrade to Ruby 4.0. [PR #53](https://github.com/riverqueue/riverqueue-ruby/pull/53).

## [0.9.1] - 2025-10-21

### Changed

- Minor README fixes. [PR #50](https://github.com/riverqueue/riverqueue-ruby/pull/50).
- Periodic gem update (including some security upgrades in dependencies). [PR #51](https://github.com/riverqueue/riverqueue-ruby/pull/51).

## [0.9.0] - 2025-04-11

### Changed

- `by_period` uniqueness is now based off a job's `scheduled_at` instead of the current time if it has a value. [PR #39](https://github.com/riverqueue/riverqueue-ruby/pull/39).

## Fixed

- Correct some mistakes in the readme that referenced `SimpleArgs` instead of `SortArgs`. [PR #44](https://github.com/riverqueue/riverqueue-ruby/pull/44).

## [0.8.0] - 2024-12-19

⚠️ Version 0.8.0 contains breaking changes to transition to River's new unique jobs implementation and to enable broader, more flexible application of unique jobs. Detailed notes on the implementation are contained in [the original River PR](https://github.com/riverqueue/river/pull/590), and the notes below include short summaries of the ways this impacts this client specifically.

Users should upgrade backends to River v0.12.0 before upgrading this library in order to ensure a seamless transition of all in-flight jobs. Afterward, the latest River version may be used.

### Breaking

- **Breaking change:** The return type of `Client#insert_many` has been changed. Rather than returning just the number of rows inserted, it returns an array of all the `InsertResult` values for each inserted row. Unique conflicts which are skipped as duplicates are indicated in the same fashion as single inserts (the `unique_skipped_as_duplicated` attribute), and in such cases the conflicting row will be returned instead. [PR #32](https://github.com/riverqueue/riverqueue-ruby/pull/32).
- **Breaking change:** Unique jobs no longer allow total customization of their states when using the `by_state` option. The pending, scheduled, available, and running states are required whenever customizing this list. [PR #32](https://github.com/riverqueue/riverqueue-ruby/pull/32).

### Added

- The `UniqueOpts` class gains an `exclude_kind` option for cases where uniqueness needs to be guaranteed across multiple job types. [PR #32](https://github.com/riverqueue/riverqueue-ruby/pull/32).
- Unique jobs utilizing `by_args` can now also opt to have a subset of the job's arguments considered for uniqueness. For example, you could choose to consider only the `customer_id` field while ignoring the other fields:

  ```ruby
  UniqueOpts.new(by_args: ["customer_id"])
  ```

  Any fields considered in uniqueness are also sorted alphabetically in order to guarantee a consistent result across implementations, even if the encoded JSON isn't sorted consistently. [PR #32](https://github.com/riverqueue/riverqueue-ruby/pull/32).

### Changed

- Unique jobs have been improved to allow bulk insertion of unique jobs via `Client#insert_many`.

  This updated implementation is significantly faster due to the removal of advisory locks in favor of an index-backed uniqueness system, while allowing some flexibility in which job states are considered. However, not all states may be removed from consideration when using the `by_state` option; pending, scheduled, available, and running states are required whenever customizing this list. [PR #32](https://github.com/riverqueue/riverqueue-ruby/pull/32).

- Update REXML dependency. [PR #36](https://github.com/riverqueue/riverqueue-ruby/pull/36).

## [0.7.0] - 2024-08-30

### Changed

- Now compatible with "fast path" unique job insertion that uses a unique index instead of advisory lock and fetch [as introduced in River #451](https://github.com/riverqueue/river/pull/451). [PR #28](https://github.com/riverqueue/riverqueue-ruby/pull/28).

## [0.6.1] - 2024-08-21

### Fixed

- Fix source files not being correctly included in built Ruby gems. [PR #26](https://github.com/riverqueue/riverqueue-ruby/pull/26).

## [0.6.0] - 2024-07-06

### Changed

- Advisory lock prefixes are now checked to make sure they fit inside of four bytes. [PR #24](https://github.com/riverqueue/riverqueue-ruby/pull/24).

## [0.5.0] - 2024-07-05

### Changed

- Tag format is now checked on insert. Tags should be no more than 255 characters and match the regex `/\A[\w][\w\-]+[\w]\z/`. [PR #22](https://github.com/riverqueue/riverqueue-ruby/pull/22).
- Returned jobs now have a `metadata` property. [PR #22](https://github.com/riverqueue/riverqueue-ruby/pull/22).

## [0.4.0] - 2024-04-28

### Changed

- Implement the FNV (Fowler–Noll–Vo) hashing algorithm in the project and drop dependency on the `fnv-hash` gem. [PR #14](https://github.com/riverqueue/riverqueue-ruby/pull/14).

## [0.3.0] - 2024-04-27

### Added

- Implement unique job insertion. [PR #10](https://github.com/riverqueue/riverqueue-ruby/pull/10).

## [0.2.0] - 2024-04-27

### Added

- Implement `#insert_many` for batch job insertion. [PR #5](https://github.com/riverqueue/riverqueue-ruby/pull/5).

## [0.1.0] - 2024-04-25

### Added

- Initial implementation that supports inserting jobs using either ActiveRecord or Sequel. [PR #1](https://github.com/riverqueue/riverqueue-ruby/pull/1).
