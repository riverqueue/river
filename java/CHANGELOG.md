# Changelog

All notable changes to River for Java will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

⚠️ River no longer supports Postgres 14, which the Postgres project [stopped supporting](https://www.postgresql.org/support/versioning/) on November 12, 2026. The minimum version is now Postgres 15. Upgrade to it or a newer version, because River is no longer tested on Postgres 14. [PR #1674](https://github.com/riverqueue/river/pull/1674).

### Changed

- `jobs().deleteMany` now skips jobs that another transaction is changing on Postgres instead of waiting for it, like River for Go. On SQLite, it now returns the deleted jobs ordered by ID. [PR #1658](https://github.com/riverqueue/river/pull/1658).
- Listing and bulk deleting jobs is now faster on large Postgres tables, because filters can use indexes. Previously, filtering by state could read every row. [PR #1658](https://github.com/riverqueue/river/pull/1658).
- Workers no longer look for cancelled jobs by reading every running job in the database twenty times a second. Like River for Go, they check only the jobs they're working: every two seconds, or once a minute while they receive notifications, which tell them about cancellations right away. [PR #1653](https://github.com/riverqueue/river/pull/1653).
- `insertMany` now inserts the whole batch with one statement, like River for Go, so large batches are faster. Insert hooks for all jobs of a batch now run before any of them is inserted. Arguments are encoded before middleware and hooks run, so changing an argument object there no longer affects the inserted job. [PR #1657](https://github.com/riverqueue/river/pull/1657).
- Rebuilding an index now times out after a minute by default, like River for Go. Previously, it timed out after five minutes. Use the new `Client.Builder.reindexTimeout` to raise or remove the limit if you have indexes that take longer. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- If a transaction that calls `WorkContext.checkpoint` rolls back, a retry may now repeat steps that finished since the last committed checkpoint, like River for Go. Previously, River restored their progress. [PR #1656](https://github.com/riverqueue/river/pull/1656).
- River now rebuilds its indexes on SQLite too, every day at midnight UTC by default, like River for Go. Other writers have to wait during a rebuild. Use `Client.Builder.reindex` to change this, or pass it an empty list of names to turn it off. Previously, this setting had no effect on SQLite. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- Results of jobs that finish around the same time are now saved with one statement on Postgres instead of one per job, like River for Go. [PR #1656](https://github.com/riverqueue/river/pull/1656).

### Fixed

- Fixed retried jobs starting late when the client's clock was ahead of the database's. They're now scheduled by the database's clock, unless you configure your own. [PR #1658](https://github.com/riverqueue/river/pull/1658).
- Fixed a running job not being cancelled by another client while its own client was stopping gracefully. The job ran until it finished or timed out. [PR #1653](https://github.com/riverqueue/river/pull/1653).
- Fixed a job being cancelled as soon as it started if it had been cancelled while it was waiting, and then retried within a minute. [PR #1653](https://github.com/riverqueue/river/pull/1653).
- Fixed workers not receiving notifications when the application's data source disables auto-commit. [PR #1653](https://github.com/riverqueue/river/pull/1653).
- Fixed jobs starting late when they were inserted from a host whose clock was ahead of the database's. Jobs inserted without a scheduled time now use the database's time, unless you configure your own clock. [PR #1657](https://github.com/riverqueue/river/pull/1657).
- Fixed jobs starting early when their worker's clock was ahead of the database's, and late when it was behind. Workers now use the database's clock to check whether a job is due. [PR #1656](https://github.com/riverqueue/river/pull/1656).
- Fixed a running job timing out too early or too late when the client's system clock was changed. [PR #1656](https://github.com/riverqueue/river/pull/1656).
- Fixed a queue sometimes working more jobs at once than its maximum number of workers on Postgres. [PR #1656](https://github.com/riverqueue/river/pull/1656).
- Fixed a job keeping its worker busy forever, and holding up other jobs that finished at the same time, because the database rejected its result. For example, Postgres can't store a null character in a job's output. Now the result is dropped and reported to the error handler, and the job stays `running` until it's rescued. If a job's row is locked, only that job's result has to wait. [PR #1656](https://github.com/riverqueue/river/pull/1656).
- `client.jobs().complete` now fails if another attempt of the job has started, like River for Go. Previously, it returned the job without completing it, so a caller could commit its other writes as if it had worked. [PR #1656](https://github.com/riverqueue/river/pull/1656).
- Fixed a resumable step's changes to its cursor object being saved when the step failed. Pass the updated cursor to `cursor` or `checkpoint` to save progress. [PR #1656](https://github.com/riverqueue/river/pull/1656).
- The leader now deletes expired jobs, queues, and SQLite notifications in batches until none are left, like River for Go. Previously, it deleted at most 1,000 jobs per `serviceInterval`, so busy installations could fall behind and keep expired jobs indefinitely. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- Cleaning, rescuing, and reindexing no longer delay scheduled and periodic jobs while they run, or wait for them if they're slow or fail. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- On SQLite, one stuck job whose data contains malformed JSON text or timestamps no longer prevents other stuck jobs from being rescued. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- A retry delay that's too long, like one that means to never retry, is now shortened to end with the year 9999. Previously, an error was reported, and the default policy could retry the job within a second. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- A stuck job whose handler throws from `timeout` is now rescued by the client's `jobTimeout`, like River for Go. Previously, it was rescued even if `jobTimeout` was longer or disabled. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- A client that becomes the leader no longer rebuilds the configured indexes again right after another leader did. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- Reindexing now works when the application's data source disables auto-commit by default. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- Stopping a client or losing leadership now cancels an index build in progress and removes the unfinished index. Previously, the stop waited for the build, and an interrupted build could prevent that index from being rebuilt again. One failing index no longer prevents the remaining ones from being rebuilt. [PR #1655](https://github.com/riverqueue/river/pull/1655).
- Fixed a duplicate event when a job's earlier attempt finished after a later attempt had already finished. [PR #1671](https://github.com/riverqueue/river/pull/1671).

  This happened when a worker outlived its attempt, for example by ignoring its timeout until the job was rescued and worked again. The earlier attempt's result wasn't stored, but subscribers received the later attempt's event a second time.
- Fixed a job's earlier attempt blocking the results of other jobs on Postgres if its own result, or the name of a step that it failed to checkpoint, contained a NUL character, which Postgres can't store. The result was retried forever, along with any that were saved in the same batch, even though a later attempt had started and it was no longer needed. It's now dropped. [PR #1671](https://github.com/riverqueue/river/pull/1671).
- Fixed the job cleaner on Postgres deleting a finished job that was being retried at the same time, so that the retry never ran. [PR #1662](https://github.com/riverqueue/river/pull/1662).

  If a cancelled, completed, or discarded job was past its retention period and was retried just as the cleaner selected it, the cleaner waited for the retry to commit and then deleted the job even though it was available again. The cleaner now locks the rows it selects, and leaves any that another transaction has locked for a later run. No migration or configuration change is needed.
- Leader election, queue heartbeats, and queue pause, resume, and update now use the database's clock instead of the client's, like River for Go, unless the application configures its own clock. Previously, a client whose clock ran fast could take over a peer's current leadership lease, leaving two leaders, and one whose clock ran slow could leave an expired lease in place. [PR #1652](https://github.com/riverqueue/river/pull/1652).
- Cleanup of unused queues now uses the database's clock to decide which queues have expired, so a leader whose own clock is far ahead no longer deletes queues that are still in use. [PR #1652](https://github.com/riverqueue/river/pull/1652).
- Fixed uniqueness by arguments rejecting arguments that don't encode to a JSON object, such as a list or string. They're now hashed whole, matching River for Go. If uniqueness is limited to selected fields, those fields match nothing in such arguments, so all of these jobs with the same kind count as duplicates. Unique keys for object arguments are unchanged. [PR #1664](https://github.com/riverqueue/river/pull/1664).
- Fixed a duplicate unique job blocking the job scheduler, so that scheduled and retryable jobs stopped running. [PR #1654](https://github.com/riverqueue/river/pull/1654).

  This affected unique jobs whose `Unique.states` include `discarded` but not `retryable`. Another job can take such a job's unique key while it waits to retry. When the retry came due, the scheduler tried to discard it as a duplicate, but `discarded` is one of its unique states, so it conflicted with the job holding the key and the whole batch failed with a unique constraint error. This repeated on every run for as long as the conflict remained. The scheduler now removes `discarded` from the unique states of a job it discards as a duplicate. The job keeps its unique key and other unique states, so it's still unique if it's retried, but it no longer blocks new jobs with the same key while it's discarded, including if it's discarded again after a retry. No migration or configuration change is needed.
- Each queue now fetches jobs and sends heartbeats independently, so slow or failing claims no longer block other queues or cancellation polling. [PR #1638](https://github.com/riverqueue/river/pull/1638).
- Preserve the previous queue configuration if a heartbeat fails during `addQueue` or `removeQueue`, so the operation can be retried. [PR #1637](https://github.com/riverqueue/river/pull/1637).

## [0.4.1] - 2026-11-09

### Fixed

- Normalize `sqlite://` URLs before opening JDBC connections so relative paths remain relative and `sqlite://:memory:` opens an in-memory database. Preserve `sqlite:` and native `jdbc:sqlite:` URLs. [PR #1588](https://github.com/riverqueue/river/pull/1588).
  - **Upgrade note:** `sqlite://var/lib/x.db` now opens `./var/lib/x.db` instead of `/var/lib/x.db`. Use `sqlite:///var/lib/x.db` to keep targeting the absolute path.
- Reject empty SQLite paths in commands that connect to a database; bare prefixes remain valid for offline migration SQL export. [PR #1588](https://github.com/riverqueue/river/pull/1588).

## [0.4.0] - 2026-11-06

### Added

- Expose `Client.QUEUE_DEFAULT` (`"default"`) for queue configuration and operations, matching the default queue constant in other River clients. [PR #1557](https://github.com/riverqueue/river/pull/1557).

### Fixed

- Isolate batch peer decoding failures so valid peers continue working, preserving each failed peer's own error through handler failures and completion retries. [PR #1586](https://github.com/riverqueue/river/pull/1586).

## [0.3.0] - 2026-11-02

### Added

- **Breaking:** Added `client.jobs()` for job reads, cancellation, completion, deletion, retries, and updates, removing the corresponding flat `Client` methods. Insertions remain on `Client`. [PR #1569](https://github.com/riverqueue/river/pull/1569).
- **Breaking:** Replaced `Client.output` with `client.jobs().update` and immutable `JobUpdateOptions` for immediate output writes and top-level metadata merges, with a connection-first overload for caller-owned transactions. [PR #1569](https://github.com/riverqueue/river/pull/1569).

### Fixed

- Enforce the 32 MiB encoded UTF-8 JSON limit for explicit output in `JobUpdateOptions` and `WorkContext.output`, preserving previous output when validation fails. [PR #1569](https://github.com/riverqueue/river/pull/1569).
- Fixed a cancelled job that was retried being cancelled again as soon as its new attempt started. Retrying a job now clears its earlier attempt's cancellation request, like River for Go. [PR #1564](https://github.com/riverqueue/river/pull/1564).

## [0.2.0] - 2026-10-26

### Changed

- **Breaking:** Move runtime configuration to `Client.builder(database)` and startup to `Client.start()`, which returns an `AutoCloseable` `RunHandle` for `stop()`, `stopAndCancel()`, and runtime queue/periodic controls. `Workers` is now a handler registry supplied through `.workers(registry)`; `.worker(type, handler)` supports inline registration. Move subscriptions and event types to `Client`, allowing subscriptions before startup. A client allows one active run and can restart after shutdown completes. [PR #1555](https://github.com/riverqueue/river/pull/1555).

## [0.1.0] - 2026-10-26

### Changed

- First non-prerelease release of River for Java.
- Publish the parent POM, library, and CLI as complete GitHub release assets served anonymously through `https://riverqueue.com/maven`. Maven Central supplies third-party dependencies. [PR #1543](https://github.com/riverqueue/river/pull/1543).
- **Breaking:** Replace the shaded CLI `-all.jar` with a thin JAR. Install `river-java` with JBang or use Maven to download the CLI and its runtime dependencies; both paths support Postgres and SQLite. Existing published alpha.1 standalone JARs remain available. See the [CLI installation instructions](https://github.com/riverqueue/river/blob/java/v0.1.0/java/README.md#migration-cli). [PR #1543](https://github.com/riverqueue/river/pull/1543).

### Fixed

- The thin CLI JAR now reports its release version and supports `java -jar` when the runtime JARs are in a sibling `dependency/` directory, as produced by a source build. [PR #1543](https://github.com/riverqueue/river/pull/1543).

## [0.1.0-alpha.1] - 2026-10-24

### Added

- First alpha release of River for Java. `com.riverqueue:river` provides a Java 21 client and worker runtime for Postgres and SQLite, sharing River's database schema and job protocol with other River clients. Includes typed jobs, virtual-thread workers, transactional inserts, unique, scheduled, periodic, and resumable jobs, queue management, hooks, middleware, events, and migrations.
- Standalone migration CLI, published as `com.riverqueue:river-cli` with classifier `all`. The executable JAR bundles both JDBC drivers and supports applying, reverting, listing, and exporting migrations.

### Changed

- **Breaking:** Replaced `Extension` and `Client.withExtension` with operation-specific hook and middleware interfaces, matching River for Go: `HookInsertBegin`, `HookPeriodicJobsStart`, `HookWorkBegin`, `HookWorkEnd`, `JobInsertMiddleware`, and `WorkerMiddleware`. Register them with `Client.withPlugins` to activate all interfaces an instance implements, or with `withHooks` and `withMiddleware` to activate only that side. Plugins run before separately registered hooks and middleware. Each operation-specific interface supports lambdas and checked exceptions. The `afterClaim` callback was removed; use worker middleware for work before the handler. [PR #1519](https://github.com/riverqueue/river/pull/1519).
- `HookWorkEnd.workEnd` returns the attempt's failure: return the incoming failure to preserve it, a replacement to change it, or `null` to report success. Each hook receives the previous hook's result, so hooks migrated from `Extension.afterWork` must explicitly return the failure to preserve the outcome. A work-begin failure now skips both the handler and work-end hooks. [PR #1519](https://github.com/riverqueue/river/pull/1519).
- Insertion middleware now receives the batch's submissions and returns its insertion results. It runs once per batch, including a one-element batch for single inserts, while insertion hooks run once per job. Hooks and middleware run inside the insertion's transaction. [PR #1519](https://github.com/riverqueue/river/pull/1519).
- Renamed the internal River Pro storage interface and its registration method from `Plugin`/`Client.withPlugin` to `Pilot`/`Client.withPilot`. `Plugin` is now the common marker interface for application hooks and middleware. [PR #1519](https://github.com/riverqueue/river/pull/1519).

### Fixed

- Fail retries that omit a saved cursor-only step, while preserving their checkpoints for recovery. Jobs with an existing step marker retain their behavior, including legacy stale cursor entries. [PR #1534](https://github.com/riverqueue/river/pull/1534).

- Replace whole top-level metadata values on SQLite, including JSON null, matching Postgres. Completed resumable cursor steps no longer run again because of stale cursor entries. [PR #1533](https://github.com/riverqueue/river/pull/1533).
