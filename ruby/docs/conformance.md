# Ruby conformance

Ruby reads fixtures generated from this checkout's Go implementation, alongside
Rust and JavaScript. From the repository root:

```sh
make -C ruby install
make test/ruby/conformance
```

This generates `conformance/testdata/` and runs `ruby/spec/conformance_spec.rb`.
No Postgres server, pinned upstream checkout, protocol adapter, or separately
maintained golden files are needed. Missing fixtures fail with instructions to
regenerate them. The regular Ruby suite includes these checks too.

The fixture checks cover:

- All unique-key cases, including typed-only cases, raw JSON tokens, selected
  fields, periods, queues, and state masks.
- Job state names and unique bits, attempt-error encoding/decoding, retry bounds,
  and all six shared metadata keys, including actual output, rescue, periodic,
  unique insertion, and resumable-step persistence.
- All snooze-counter fixtures through real worker attempts and both SQL drivers.
- Cron occurrences, named zones, daylight-saving transitions, interval schedules,
  and invalid expressions, with the Ruby API differences below checked explicitly.
- Insertion, cancellation, queue pause/resume/metadata, and leadership resignation/request
  notification encoding through both SQL drivers, using in-memory SQLite and
  the bundled canonical migrations.

The Ruby workflow runs on Ruby changes. The shared Conformance workflow also
runs these tests when Go code changes. The ordinary driver suites retain
Postgres notification delivery/commit-ordering tests and shared Postgres /
SQLite insertion, transaction, uniqueness, and worker tests.

This replaces the old `insert-only-v1` adapter and its pinned external harness.
It checks shared data formats, not live mixed-language worker execution. Adapter
handshake and request-schema tests were specific to that removed harness; their
protocol is not part of the Ruby API.

## Coverage gaps and API differences

Ruby consumes Postgres LISTEN events and the SQLite notification outbox. The
ordinary driver suites exercise insert wakeups, cancellation while draining,
queue pause/resume, and leadership handoff on `request_resign` through both
backends and both SQL drivers. They also check commit ordering, rollback,
independent listeners, startup failures, and recovery after listener failures.
The fixture target checks wire formats; live mixed-language worker execution
remains outside its scope.

Shared snooze-counter fixtures cover non-negative integers and absent counters.
Recovery from other JSON values is implementation-specific. Ruby's shared driver
tests cover its lenient conversion rules separately on Postgres and SQLite.

Cron retains Ruby's existing Fugit extensions: six fields with seconds, Sunday
as 7, hour 24, and descending ranges. These four expressions are accepted in
Ruby and rejected in Go; the fixture suite explicitly asserts the difference.
Fugit rejects impossible calendar dates at construction instead of returning
Go's zero time. Ruby's default calendar zone remains UTC; tests explicitly pass
the reference time's fixed offset to model Go's time-location API. `CRON_TZ=` /
`TZ=` prefixes, `?`, and `@every` duration rounding now follow Go for the shared
fixtures. No new dependencies were added.

Selected unique fields use `by_args: [:field, [:nested, :field]]`, rather than Go
struct tags. Dotted string keys are literal. Cross-language unique keys require
the same encoded argument values, including escaping, numeric tokens, and
nested ordering; Ruby does not override the application's JSON serialization.

Each insert on Postgres notifies the queues in which it makes jobs available, if the
database supports notifications. Go skips a queue that the same client notified
during the last fetch cooldown, so inserting jobs one at a time sends more
notifications from Ruby. A job inserted with a `scheduled_at` in the past is
`available` right away. Go inserts it as `scheduled`, and its leader makes it
available within five seconds.

When a job stops running before its attempt finishes, such as by being rescued,
Ruby stores the metadata that the attempt recorded, as Go does, but it doesn't
publish an event for the attempt. If a worker completes its job in a transaction
and the job is then retried, Ruby drops metadata recorded after the completion,
while Go stores it until the job is claimed again.

Each job's result is stored with a statement of its own, on the thread that
worked the job, where Go stores the results of many jobs with one statement on
Postgres. Finishing jobs therefore takes more round trips, but a job whose row is
locked only holds up itself. Results are stored again as often as in Go, without
Go's limit of ten seconds for each try.

Retrying a job notifies clients, so that it can start right away. In Go, it waits
for the next poll. Retrying a job that has used 32,767 attempts, the most that the
database can store, raises an error that says so.

Maintenance follows Go's services, intervals, batch sizes, and time limits, with
these differences:

- On SQLite, statements have no time limit, including the one that rebuilds an
  index. The `sqlite3` gem has a `statement_timeout`, but before version 2.10 it
  ends statements almost right away. Stopping a client doesn't cancel them
  either, since the gem blocks all of Ruby's threads during a statement.
- A leader that resigns on request waits for about five seconds before it takes
  part in elections again. Go's takes part right away.
- The batches of the rescuer also get smaller when storing its results times out,
  and not only when finding stuck jobs does.
- With Sequel on Postgres, an infinite timestamp in a stuck job keeps its batch
  from being rescued, as in Go. Active Record skips only that job.

Transactions are connection-scoped blocks. Workers use exceptions and thread
interruption. List cursors encode the selected field explicitly. Historical
error timestamps accept Ruby's `Time.parse` formats, and metadata must decode
to an object. Live interoperability across these boundaries is not covered by
the fixture target.
