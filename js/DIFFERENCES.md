# Intentional differences from Go

River for JavaScript should behave like River for Go and run the same SQL. This
page records where it differs, and why.

## Maintenance

`node:sqlite` can't interrupt a statement, so on SQLite `reindexerTimeout` has no
effect, and the other maintenance timeouts don't stop one that has started.

A client reports its queues at least three times within its own
`maintenance.queueRetention`, so that the queue cleaner doesn't delete one that's
in use. Go reports them every 10 minutes whatever the retention is.

When an index can't be rebuilt, River emits a `maintenance_failed` event after
it has tried the others. Go has no events for maintenance.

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
- A value that isn't used, such as the attempt number when it isn't changing,
  is bound as null. Go's generated code can't, and binds a zero value.

A result that isn't stored because the job is on a later attempt, or is now
`pending`, is reported as a `job_race` event. Go only logs it.

`completeTx` rejects unless the job was completed by the same attempt. Go's
`JobCompleteTx` also returns a job that was rescued or cancelled in the meantime,
so its caller has to check the job's state before committing.
