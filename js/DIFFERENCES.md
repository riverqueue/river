# Intentional differences from Go

River for JavaScript should behave like River for Go and run the same SQL. This
page records where it differs, and why.

## Maintenance

On Postgres, every maintenance batch runs in a transaction that first locks the
leader's row, so that it can't act after another client has been elected. Go has
no such step. When a client stops or loses its leadership during a batch, River
cancels the statement on the server, as Go does by cancelling its context.

The queries are Go's, except that:

- The rescuer takes its parameters from a common table expression, and returns a
  constant for each job because it only needs to count them.
- The cleaner keeps a state's jobs when its cutoff is null. Go passes a separate
  flag for each state.
- The reindexer starts its statement with the comment `/* river:reindex */`, by
  which River recognizes it when it has to cancel it.
- The scheduler takes the current time apart from the time up to which it looks
  for jobs, which is up to five seconds later, and a job that it discards is
  finalized at the current time. On Postgres, its `UPDATE` is in a common table
  expression so that the jobs are returned in order.
- The rescuer skips stuck jobs on SQLite that it can't read at all, and treats a
  timestamp it can't read as missing.
- On SQLite, JSON columns are checked for malformed JSONB blobs as well as text,
  so that one such value can't fail a whole query.

`node:sqlite` can't interrupt a statement, so on SQLite `reindexerTimeout` has no
effect, and the other maintenance timeouts don't stop one that has started.

When an index can't be rebuilt, River emits a `maintenance_failed` event after
it has tried the others. Go has no events for maintenance.

## Claiming jobs

On Postgres, one statement can claim jobs for several queues, each with its own
limit. Go's takes one queue at a time. The jobs that it finds for each queue, and
their order, are the same.

On SQLite, the kinds to claim are bound one by one rather than as a JSON array,
and the query leaves out Go's `priority >= 0`, which every job meets. SQLite
finds the jobs through the same index without it.

## Changing jobs by hand

On Postgres, an update has no CTE that locks the job first, because its one
`UPDATE` checks the attempt again after it waits for a lock. It sets the output
with `jsonb_set` after it merges metadata. The effects are the same.

## Job completion

The queries are Go's `JobSetStateIfRunningMany` on Postgres, and
`JobSetStateIfRunning` and `JobSetMetadataIfNotRunning` on SQLite, except that:

- They always read the database's clock when they cancel a job. Go can bind a
  fixed time instead, which only its tests use and JavaScript has no equivalent
  of.
- On SQLite, JSON columns are returned as text, under the column names that the
  JavaScript driver decodes. Go casts them to blobs for its generated code.
- On SQLite, a job that has left `running` is left alone when there's no
  metadata to merge, as on Postgres. Go merges an empty object, which adds `{}`
  to metadata that isn't a JSON object.
- On Postgres, the statement starts with the comment
  `/* river:jobCompleteMany */`, by which River recognizes it when it has to
  cancel it after its time limit.
- A value that isn't used, such as the attempt number when it isn't changing,
  is bound as null. Go's generated code can't, and binds a zero value.

A result that isn't stored because the job is on a later attempt, or is now
`pending`, is reported as a `job_race` event. Go only logs it.

`completeTx` rejects unless the job was completed by the same attempt. Go's
`JobCompleteTx` also returns a job that was rescued or cancelled in the meantime,
so its caller has to check the job's state before committing.
