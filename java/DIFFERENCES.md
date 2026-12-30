# Intentional differences from Go

- Java 21 is the minimum version. Records, lambdas, `Instant`, `Duration`, JDBC
  transactions, and virtual threads are the native API; no Go-shaped worker
  inheritance hierarchy is required.
- Job kinds are explicit `JobType` values, independent of Java class names.
  Unique argument fields are explicit paths instead of Go struct tags.
- JSON uses Jackson 3 and snake_case record properties. Applications must use
  compatible JSON field names in every implementation sharing a job kind.
- A `DataSource` and its pool belong to the application. `Database.connect`
  uses DriverManager without pooling; callers wanting pooled connections supply
  a data source. River-owned JDBC connections are closed after each transaction.
- SQLite connections accept the shared `sqlite:` and `sqlite://` forms, plus
  native `jdbc:sqlite:` URLs passed unchanged to JDBC. See the
  [SQLite URL reference](../docs/sqlite-urls.md) for the portable forms.
- Caller-owned transactions use JDBC savepoints. Hooks run within those
  savepoints, so a failed River operation leaves the outer transaction usable.
- Cancellation is cooperative and followed by interruption after the configured
  stuck threshold. The JVM has no safe way to kill an arbitrary uncooperative
  thread. Such a handler retains its slot until it returns; handlers should use
  interruptible I/O or inspect their `WorkContext` cancellation signal.
- On a database without notifications, a worker finds out about a cancelled job when
  it next polls, within about two seconds. Go's `JobCancel` tells the workers of its
  own client right away. After `JobCancelTx`, or on other clients, they poll as well.
- Job operations live on `client.jobs()` as in Rust and JavaScript, instead of using
  Go's `Job` method prefix. `insert` and `insertMany` remain on `Client`.
- `client.jobs().update` takes immutable `JobUpdateOptions` and merges top-level metadata
  as in TypeScript and Rust, in addition to setting output. Empty options leave
  the job unchanged; there is no implicit copying of buffered worker output as
  with Go's `JobUpdate`. Builder `output(null)` explicitly stores JSON null.
- Transaction variants use connection-first overloads instead of `Tx` suffixes.
  Storage failures are unchecked `RiverException` values with a stable code and
  original cause; JDBC callbacks may throw checked exceptions.
- `Client.start()` returns an `AutoCloseable` `RunHandle`; shutdown is on that
  handle, as in JavaScript and Rust, instead of on `Client` as in Go and Ruby.
  `Workers` only registers handlers. Each client permits one active run and can
  restart after shutdown completes; an old handle cannot stop a later run.
- Runtime events use enum kinds and are process-local callbacks. They are not a durable delivery
  mechanism. A callback should finish quickly, and callback failures are sent to
  the runtime error handler. Subscribe through `Client` before startup to avoid
  missing early events; subscriptions survive restarts until closed.
- Retry policies return relative `Duration` values. Exceptions and null, negative,
  or overflowing retry delays are reported and fall back to the default backoff.
- Explicit retries that update a job send a standard insert notification in the
  same transaction, so workers wake after commit. Go currently leaves discovery
  of explicitly retried jobs to polling.
- Short rescued retries become `available` with their retry timestamp and notify
  the queue once due. This avoids waiting for Java's combined maintenance cadence
  when `serviceInterval` is long; Go rescues into `retryable` for its scheduler.
- Like Go, the scheduler makes jobs available a few seconds before they're due. Java
  also wakes and notifies their queues once they are due, because its workers can be
  configured to poll rarely. If that leader stops first, they're left to polling. Go
  leaves them to polling unless they're due within milliseconds.
- A client never rescues a job that it is still working itself, even when the job
  has been running for longer than `rescueAfter`. Go leaves this to its timeouts.
- Java's `serviceInterval` controls elections, maintenance, and queue heartbeats.
  It must be shorter than the one-day queue retention period; Go reports queue
  heartbeats separately, every ten minutes by default.
- On SQLite, maintenance queries other than reindexing have no time limit because its
  JDBC driver would change lock waits instead.
- A cleanup run only deletes jobs and SQLite notifications that had expired when it
  started. Go moves that time forward with each batch.
- Repeated timeouts of either rescue query make rescue batches smaller. In Go, only
  those of the query that finds stuck jobs do.
- Cron schedules follow Go's DST gap/overlap choices. Java uses the JVM's
  time-zone database, which must agree with Go's for identical results. When a
  zone skips an entire calendar date, Java advances past it instead of
  reproducing Go's nonterminating date loop.
- SQL is kept in dialect-specific resource catalogs. Queries with CamelCase names
  copy the Go sqlc query of the same name, apart from the parameter syntax and
  the returned columns. The Go sqlc driver seam is not part of the Java API.
- Transactional checkpoints require the job to still be running, as well as
  being on the same `attempt` and `attempted_at`. Go compares only the attempt,
  so a rescued attempt can still save its progress until the job is claimed
  again.
- Inserted jobs get their creation time, and their default scheduled time, from
  the database's clock, unless the application configures its own. As in Go, a job
  that's unique by period still belongs to the period given by the client's clock,
  unless its options set a scheduled time.
- Inserting jobs only notifies the queues of jobs that were inserted. Go also
  notifies the queues of jobs that were skipped as duplicates. Java notifies each
  queue once per insert call, and doesn't limit how often consecutive calls do. Go
  skips a notification soon after its client sent another one for the same queue.
- Java checks that a queue isn't paused in the same statement that claims its
  jobs. Go relies on its producers learning about the pause.
- `client.jobs().deleteMany` returns jobs in query order on SQLite too, where Go
  orders them by ID.
- SQLite follows Go's JSONB storage and millisecond timestamp representation;
  Postgres uses microsecond timestamps. These are shared storage contracts,
  not configurable Java serialization choices.

Stored uniqueness hashes, job state values, migration versions, and notification
payloads must agree with Go. Reserved metadata uses the same shapes and encodings,
with the resumable persistence differences documented above. Other conformance
failures in these areas are defects, not API design choices.

The following are current API limitations, not differences required by Java
conventions. The [API review](API.md) maps the complete application surface.

OSS periodic registrations are local to a worker runtime and can be changed
while it runs. Polling policies belong to a worker configuration; use separate
runtimes for queues with different polling intervals. Fetch wakeups are coalesced
without a separate cooldown setting. Reindexing supports the daily UTC default or a
duration override, rather than an arbitrary cron expression. Job-type defaults
replace process-wide insert defaults.

Insertion is independent of worker registration so a client can enqueue jobs
owned by another language. New job kinds always use Go's validated kind syntax;
the legacy bypass is omitted. `RunHandle.stop()` (also called by `close()`) and
`RunHandle.stopAndCancel()` wait for attempts to finish instead of exposing a
Go-style stopped channel. `Client.Builder.stopTimeout` configures their waits.

The [feature inventory](conformance/feature-inventory.json) accounts for all 304
entries in the pinned upstream inventory, including internal driver details
that are not application APIs.

Java has no bundled `riverlog` middleware or `rivertest.Worker` harness. Applications
can write the shared log metadata format explicitly and test with JUnit against
an isolated database. See the [README examples](README.md#features) for the
available APIs.
