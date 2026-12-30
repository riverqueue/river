-- Queries with CamelCase names are copies of Go's queries in
-- riverdriver/riverpgxv5/internal/dbsqlc. Change them together: only the
-- `{schema}` and `@parameter` markers, JDBC's `??` escape for the `?` operator,
-- and the returned columns may differ.
-- Additions that only Java needs are marked and explained in DIFFERENCES.md.
-- Queries with snake_case names have no equivalent in Go, or haven't been
-- aligned with it yet.
--
-- Notes on how a query works go in a comment above its `-- name:` line, as in Go.
-- They aren't sent to the database: comments are removed when queries are loaded.

-- name: columns
id, args, attempt, attempted_at, array_to_json(attempted_by) AS attempted_by,
created_at, array_to_json(errors) AS errors, finalized_at, kind, max_attempts,
metadata, priority, queue, scheduled_at, state, array_to_json(tags) AS tags,
unique_key, unique_states

-- name: JobGetByID
SELECT {columns}
FROM {schema}river_job
WHERE id = @id
LIMIT 1

-- Notes on JobInsertFastMany:
--
-- An empty `unique_key` stands for no key. Go needs this for one of its drivers.
--
-- Something needs to be updated for a row to be returned on a conflict. Keep the
-- existing kind, which may differ under `ExcludeKind`.
-- name: JobInsertFastMany
WITH raw_job_data AS (
    SELECT
        unnest(@id::bigint[]) AS id,
        unnest(@args::text[])::jsonb AS args,
        unnest(@created_at::timestamptz[]) AS created_at,
        unnest(@kind::text[]) AS kind,
        unnest(@max_attempts::smallint[]) AS max_attempts,
        unnest(@metadata::text[])::jsonb AS metadata,
        unnest(@priority::smallint[]) AS priority,
        unnest(@queue::text[]) AS queue,
        unnest(@scheduled_at::timestamptz[]) AS scheduled_at,
        unnest(@state::text[]) AS state,
        unnest(@tags::text[]) AS tags,
        unnest(@unique_key::bytea[]) AS unique_key,
        unnest(@unique_states::integer[]) AS unique_states
)
INSERT INTO {schema}river_job(
    id,
    args,
    created_at,
    kind,
    max_attempts,
    metadata,
    priority,
    queue,
    scheduled_at,
    state,
    tags,
    unique_key,
    unique_states
) SELECT
    coalesce(nullif(id, 0), nextval('{schema}river_job_id_seq'::regclass)),
    args,
    CASE WHEN created_at > '0001-01-01 00:00:00 +0000' THEN created_at ELSE now() END AS created_at,
    kind,
    max_attempts,
    coalesce(metadata, '{}'::jsonb) AS metadata,
    priority,
    queue,
    CASE WHEN scheduled_at > '0001-01-01 00:00:00 +0000' THEN scheduled_at ELSE now() END AS scheduled_at,
    state::{schema}river_job_state,
    string_to_array(tags, ',')::varchar(255)[],
    nullif(unique_key, '')::bytea,
    nullif(unique_states::integer, 0)::bit(8)
FROM raw_job_data
ON CONFLICT (unique_key)
    WHERE unique_key IS NOT NULL
        AND unique_states IS NOT NULL
        AND {schema}river_job_state_in_bitmask(unique_states, state)
    DO UPDATE SET kind = river_job.kind
RETURNING
    {columns},
    {duplicate} AS duplicate

-- name: insert_duplicate_nonce
false
-- name: insert_duplicate_xmax
(xmax != 0)

-- name: PGNotifyMany
WITH topic_to_notify AS (
    SELECT
        concat(coalesce(@schema::text, current_schema()), '.', @topic::text) AS topic,
        unnest(@payload::text[]) AS payload
)
SELECT pg_notify(
    topic_to_notify.topic,
    topic_to_notify.payload
  )
FROM topic_to_notify

-- name: migration_insert
INSERT INTO {schema}river_migration (line,version) VALUES ('main',?)
-- name: migration_insert_legacy
INSERT INTO {schema}river_migration (version) VALUES (?)
-- name: migration_delete
DELETE FROM {schema}river_migration WHERE line='main' AND version=?
-- name: migration_delete_legacy
DELETE FROM {schema}river_migration WHERE version=?
-- name: migration_versions
SELECT version FROM {schema}river_migration WHERE line='main' ORDER BY version
-- name: migration_versions_legacy
SELECT version FROM {schema}river_migration ORDER BY version
-- name: JobList
SELECT *
FROM {schema}river_job
WHERE {where}
ORDER BY {order}
LIMIT @max::int

-- name: cursor_id
(id {comparison} @after_id)

-- name: cursor_null_asc
("{field}" IS NULL AND "id" > @after_id)

-- name: cursor_null_desc
("{field}" IS NOT NULL OR "id" < @after_id)

-- name: cursor_time
("{field}" {comparison} @cursor_time OR ("{field}" = @cursor_time AND "id" {comparison} @after_id))

-- name: cursor_time_nullable
("{field}" > @cursor_time OR ("{field}" = @cursor_time AND "id" > @after_id) OR "{field}" IS NULL)

-- Notes on JobDelete:
--
-- Running jobs are left alone.
--
-- The state is checked on the locked row. `river_job` is read as it was when the
-- query started, which can be outdated if it waited for another transaction that
-- changed the job.
--
-- Java also returns `changed`, which tells whether this query deleted the job.
-- name: JobDelete
WITH job_to_delete AS (
    SELECT *
    FROM {schema}river_job
    WHERE river_job.id = @id
    FOR UPDATE
),
deleted_job AS (
    DELETE
    FROM {schema}river_job
    USING job_to_delete
    WHERE river_job.id = job_to_delete.id
        AND job_to_delete.state != 'running'
    RETURNING river_job.*
)
SELECT *, false AS changed
FROM job_to_delete
WHERE id NOT IN (SELECT id FROM deleted_job)
UNION
SELECT *, true
FROM deleted_job

-- Notes on JobDeleteMany:
--
-- The last `SELECT` is necessary because there's no other way to define the order
-- records come back in from a `DELETE` statement.
-- name: JobDeleteMany
WITH jobs_to_delete AS (
    SELECT *
    FROM {schema}river_job
    WHERE {where}
        AND state != 'running'
    ORDER BY {order}
    LIMIT @max::int
    FOR UPDATE
    SKIP LOCKED
),
deleted_jobs AS (
    DELETE FROM {schema}river_job
    WHERE id IN (SELECT id FROM jobs_to_delete)
    RETURNING *
)
SELECT *
FROM deleted_jobs
ORDER BY {order}

-- Notes on JobRetry:
--
-- `cancel_attempted_at` is removed because a cancellation requested during an
-- earlier attempt must not cancel the next one.
--
-- Running jobs are left alone, as are jobs that are already available with a prior
-- `scheduled_at`.
--
-- The job's state and schedule are checked on the locked row, as in JobDelete.
--
-- Java also returns `changed`, which tells whether this query changed the job.
-- name: JobRetry
WITH job_to_update AS (
    SELECT *
    FROM {schema}river_job
    WHERE river_job.id = @id
    FOR UPDATE
),
updated_job AS (
    UPDATE {schema}river_job
    SET
        state = 'available',
        max_attempts = CASE WHEN river_job.attempt = river_job.max_attempts THEN river_job.max_attempts + 1 ELSE river_job.max_attempts END,
        finalized_at = NULL,
        metadata = river_job.metadata - 'cancel_attempted_at',
        scheduled_at = coalesce(@now::timestamptz, now())
    FROM job_to_update
    WHERE river_job.id = job_to_update.id
        AND job_to_update.state != 'running'
        AND NOT (
            job_to_update.state = 'available'
            AND job_to_update.scheduled_at < coalesce(@now::timestamptz, now())
        )
    RETURNING river_job.*
)
SELECT *, false AS changed
FROM job_to_update
WHERE id NOT IN (SELECT id FROM updated_job)
UNION
SELECT *, true
FROM updated_job

-- name: reset_jobs
DELETE FROM {schema}river_job
-- name: reset_queues
DELETE FROM {schema}river_queue
-- name: reset_leader
DELETE FROM {schema}river_leader
-- name: reset_notifications
DELETE FROM {schema}river_notification

-- name: create_schema
CREATE SCHEMA IF NOT EXISTS "{schema_name}"
-- name: migration_lock
SELECT pg_advisory_lock(1789812276)
-- name: migration_exists
SELECT to_regclass('{schema}river_migration') IS NOT NULL
-- name: migration_has_line
SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=coalesce(nullif('{schema_name}',''),current_schema()) AND table_name='river_migration' AND column_name='line')
-- Notes on JobCancel:
--
-- If the job is actively running, we want to let its current client and producer
-- handle the cancellation. Otherwise, immediately cancel it.
--
-- `cancel_attempted_at` marks the job as cancelled by query so that the rescuer
-- knows not to rescue it, even if it gets stuck in the running state.
--
-- Java also returns `changed`, which tells whether this query changed the job.
-- name: JobCancel
WITH locked_job AS (
    SELECT
        id, queue, state, finalized_at
    FROM {schema}river_job
    WHERE river_job.id = @id
    FOR UPDATE
),
notification AS (
    SELECT
        id,
        CASE WHEN @notify::boolean THEN pg_notify(
            concat(coalesce(@schema::text, current_schema()), '.', @control_topic::text),
            json_build_object('action', 'cancel', 'job_id', id, 'queue', queue)::text
        ) END
    FROM
        locked_job
    WHERE
        state NOT IN ('cancelled', 'completed', 'discarded')
        AND finalized_at IS NULL
),
updated_job AS (
    UPDATE {schema}river_job
    SET
        state = CASE WHEN state = 'running' THEN state ELSE 'cancelled' END,
        finalized_at = CASE WHEN state = 'running' THEN finalized_at ELSE coalesce(@now::timestamptz, now()) END,
        metadata = jsonb_set(metadata, '{cancel_attempted_at}'::text[], @cancel_attempted_at::jsonb, true)
    FROM notification
    WHERE river_job.id = notification.id
    RETURNING river_job.*
)
SELECT *, false AS changed
FROM (
    SELECT *
    FROM {schema}river_job
    WHERE id = @id::bigint
    FOR UPDATE
) AS fallback_job
WHERE fallback_job.id NOT IN (SELECT id FROM updated_job)
UNION
SELECT *, true
FROM updated_job

-- Notes on JobUpdate:
--
-- `expected_attempt` and `expected_attempted_at` optionally identify the attempt
-- that a job must still be on to be updated. They're checked while locking the
-- job so that an attempt that's claimed at the same time is seen.
-- name: JobUpdate
WITH locked_job AS (
    SELECT id
    FROM {schema}river_job
    WHERE river_job.id = @id
      AND (NOT @expected_attempt_do_check::boolean OR river_job.attempt = @expected_attempt::int)
      AND (NOT @expected_attempted_at_do_check::boolean OR river_job.attempted_at = @expected_attempted_at::timestamptz)
    FOR UPDATE
)
UPDATE {schema}river_job
SET
    metadata = CASE WHEN @metadata_do_merge::boolean THEN metadata || @metadata::jsonb ELSE metadata END
FROM
    locked_job
WHERE river_job.id = locked_job.id
RETURNING river_job.*

-- name: filter_state
state = @state::{schema}river_job_state

-- name: filter_metadata
metadata @> @metadata_fragment::jsonb

-- name: filter_tags_all
tags @> @tags_all

-- name: filter_tags_any
tags && @tags_any

-- name: filter_ids
id = any(@id)

-- name: filter_kinds
kind = any(@kind)

-- name: filter_priorities
priority = any(@priority)

-- name: filter_queues
queue = any(@queue)

-- name: filter_states
state = any(@state::{schema}river_job_state[])

-- name: QueuePause
UPDATE {schema}river_queue
SET
    paused_at = CASE WHEN paused_at IS NULL THEN coalesce(@now::timestamptz, now()) ELSE paused_at END,
    updated_at = CASE WHEN paused_at IS NULL THEN coalesce(@now::timestamptz, now()) ELSE updated_at END
WHERE CASE WHEN @name::text = '*' THEN true ELSE name = @name END

-- name: QueueResume
UPDATE {schema}river_queue
SET
    paused_at = NULL,
    updated_at = CASE WHEN paused_at IS NOT NULL THEN coalesce(@now::timestamptz, now()) ELSE updated_at END
WHERE CASE WHEN @name::text = '*' THEN true ELSE name = @name END

-- name: QueueCreateOrSetUpdatedAt
INSERT INTO {schema}river_queue (
    created_at,
    metadata,
    name,
    paused_at,
    updated_at
) VALUES (
    coalesce(@now::timestamptz, now()),
    coalesce(@metadata::jsonb, '{}'::jsonb),
    @name::text,
    coalesce(@paused_at::timestamptz, NULL),
    coalesce(@updated_at::timestamptz, @now::timestamptz, now())
) ON CONFLICT (name) DO UPDATE
SET
    updated_at = EXCLUDED.updated_at
RETURNING *

-- name: LeaderAttemptElect
INSERT INTO {schema}river_leader (
    leader_id,
    elected_at,
    expires_at
) VALUES (
    @leader_id,
    coalesce(@now::timestamptz, now()),
    coalesce(@now::timestamptz, now()) + make_interval(secs => @ttl)
)
ON CONFLICT (name)
    DO NOTHING
RETURNING *

-- name: LeaderAttemptReelect
UPDATE {schema}river_leader
SET expires_at = coalesce(@now::timestamptz, now()) + make_interval(secs => @ttl)
WHERE
    elected_at = @elected_at::timestamptz
    AND expires_at >= coalesce(@now::timestamptz, now())
    AND leader_id = @leader_id
RETURNING *

-- name: LeaderDeleteExpired
DELETE FROM {schema}river_leader
WHERE expires_at < coalesce(@now::timestamptz, now())

-- name: LeaderResign
WITH currently_held_leaders AS (
    SELECT *
    FROM {schema}river_leader
    WHERE
        elected_at = @elected_at::timestamptz
        AND leader_id = @leader_id::text
    FOR UPDATE
),
notified_resignations AS (
    SELECT CASE WHEN @notify::boolean THEN pg_notify(
        concat(coalesce(@schema::text, current_schema()), '.', @leadership_topic::text),
        json_build_object('leader_id', leader_id, 'action', 'resigned')::text
    ) END
    FROM currently_held_leaders
)
DELETE FROM {schema}river_leader USING notified_resignations

-- name: notifications
SELECT id,payload FROM {schema}river_notification WHERE id>? ORDER BY id

-- name: queue_get
SELECT name,created_at,metadata,paused_at,updated_at FROM {schema}river_queue WHERE name=?
-- name: queue_list
SELECT name,created_at,metadata,paused_at,updated_at FROM {schema}river_queue ORDER BY name LIMIT ?
-- name: QueueUpdate
UPDATE {schema}river_queue
SET
    metadata = CASE WHEN @metadata_do_update::boolean THEN @metadata::jsonb ELSE metadata END,
    updated_at = now()
WHERE name = @name
RETURNING name,created_at,metadata,paused_at,updated_at

-- Notes on JobGetAvailable:
--
-- The slice of `attempted_by` uses +2 instead of +1 because Postgres array
-- indexing starts at 1, not 0.
--
-- Java also checks that the job's queue isn't paused, so that it doesn't start jobs
-- of a paused queue.
-- name: JobGetAvailable
WITH locked_jobs AS (
    SELECT
        *
    FROM
        {schema}river_job
    WHERE
        state = 'available'
        AND queue = @queue::text
        AND (@kind::text[] IS NULL OR kind = ANY(@kind::text[]))
        AND scheduled_at <= coalesce(@now::timestamptz, now())
        AND NOT EXISTS (
            SELECT 1
            FROM {schema}river_queue
            WHERE name = @queue::text AND paused_at IS NOT NULL
        )
    ORDER BY
        priority ASC,
        scheduled_at ASC,
        id ASC
    LIMIT @max_to_lock::integer
    FOR UPDATE
    SKIP LOCKED
)
UPDATE
    {schema}river_job
SET
    state = 'running',
    attempt = river_job.attempt + 1,
    attempted_at = coalesce(@now::timestamptz, now()),
    attempted_by = array_append(
        CASE WHEN array_length(river_job.attempted_by, 1) >= @max_attempted_by::int
        THEN river_job.attempted_by[array_length(river_job.attempted_by, 1) + 2 - @max_attempted_by:]
        ELSE river_job.attempted_by
        END,
        @attempted_by::text
    )
FROM
    locked_jobs
WHERE
    river_job.id = locked_jobs.id
RETURNING
    river_job.*

-- name: checkpoint
UPDATE {schema}river_job SET metadata=metadata || jsonb_build_object('river:resumable_step',?::text,'river:resumable_cursor',?::jsonb)
WHERE id=? AND state='running' AND attempt=? AND attempted_at=? RETURNING {columns}
-- Notes on JobSetStateIfRunningMany:
--
-- `expected_attempt` and `expected_attempted_at` identify the attempt a result
-- belongs to. The row of a job that's since been claimed again is returned as
-- is, without even its metadata updated. The attempt number alone isn't enough
-- because snoozed and interrupted attempts are given back, so a later attempt
-- can have the same number.
--
-- `errors` and `metadata_updates` are only cast to `jsonb` where they're stored.
-- The cast fails for values that Postgres can't store, like a NUL character, and
-- a result that won't be stored shouldn't fail the rest of its batch.
--
-- Jobs that weren't updated are found with `NOT IN` on `job_input` instead of
-- `NOT EXISTS` so that the planner looks them up in a hash table that's built
-- once. `NOT EXISTS` becomes a join, and as `updated` is estimated to have a
-- single row in a generic plan, it'd be a nested loop that compares every job in
-- a batch with every other. `id` is never null, so the two are equivalent.
--
-- Their rows are locked to read the latest version of each. If `updated` waited
-- for another transaction that changed a job, such as by claiming it again, the
-- statement's snapshot still has the row from before that, which would look like
-- the job was still on the expected attempt. `not_updated` is materialized
-- because Postgres can't look at `updated` again while it rechecks a locked row.
-- name: JobSetStateIfRunningMany
WITH job_input AS (
    SELECT
        unnest(@ids::bigint[])                     AS id,
        unnest(@attempt_do_update::boolean[])      AS attempt_do_update,
        unnest(@attempt::int[])                    AS attempt,
        unnest(@errors_do_update::boolean[])       AS errors_do_update,
        unnest(@errors::text[])                    AS errors,
        unnest(@expected_attempt_do_check::boolean[])      AS expected_attempt_do_check,
        unnest(@expected_attempt::int[])                   AS expected_attempt,
        unnest(@expected_attempted_at_do_check::boolean[]) AS expected_attempted_at_do_check,
        unnest(@expected_attempted_at::timestamptz[])      AS expected_attempted_at,
        unnest(@finalized_at_do_update::boolean[]) AS finalized_at_do_update,
        unnest(@finalized_at::timestamptz[])       AS finalized_at,
        unnest(@metadata_do_merge::boolean[])      AS metadata_do_merge,
        unnest(@metadata_updates::text[])          AS metadata_updates,
        unnest(@scheduled_at_do_update::boolean[]) AS scheduled_at_do_update,
        unnest(@scheduled_at::timestamptz[])       AS scheduled_at,
        unnest(@state::text[])::{schema}river_job_state AS state
),
updated AS (
    UPDATE {schema}river_job
    SET
        attempt = CASE
            WHEN river_job.state = 'running'
                 AND NOT (job_input.state IN ('available','retryable','scheduled') AND river_job.metadata ?? 'cancel_attempted_at')
                 AND job_input.attempt_do_update
            THEN job_input.attempt
            ELSE river_job.attempt
        END,
        errors = CASE
            WHEN river_job.state = 'running'
                 AND job_input.errors_do_update
            THEN array_append(river_job.errors, job_input.errors::jsonb)
            ELSE river_job.errors
        END,
        finalized_at = CASE
            WHEN river_job.state = 'running'
                 AND (job_input.state IN ('available','retryable','scheduled') AND river_job.metadata ?? 'cancel_attempted_at')
            THEN coalesce(@now::timestamptz, now())
            WHEN river_job.state = 'running'
                 AND job_input.finalized_at_do_update
            THEN job_input.finalized_at
            ELSE river_job.finalized_at
        END,
        metadata = CASE
            WHEN job_input.metadata_do_merge
            THEN river_job.metadata || job_input.metadata_updates::jsonb
            ELSE river_job.metadata
        END,
        scheduled_at = CASE
            WHEN river_job.state = 'running'
                 AND NOT (job_input.state IN ('available','retryable','scheduled') AND river_job.metadata ?? 'cancel_attempted_at')
                 AND job_input.scheduled_at_do_update
            THEN job_input.scheduled_at
            ELSE river_job.scheduled_at
        END,
        state = CASE
            WHEN river_job.state = 'running'
                 AND (job_input.state IN ('available','retryable','scheduled') AND river_job.metadata ?? 'cancel_attempted_at')
            THEN 'cancelled'::{schema}river_job_state
            WHEN river_job.state = 'running'
            THEN job_input.state
            ELSE river_job.state
        END
    FROM job_input
    WHERE river_job.id = job_input.id
      AND (river_job.state = 'running' OR job_input.metadata_do_merge)
      AND (NOT job_input.expected_attempt_do_check OR river_job.attempt = job_input.expected_attempt)
      AND (NOT job_input.expected_attempted_at_do_check OR river_job.attempted_at = job_input.expected_attempted_at)
    RETURNING river_job.*
),
not_updated AS MATERIALIZED (
    SELECT id
    FROM job_input
    WHERE id NOT IN (SELECT id FROM updated)
)
SELECT *
FROM (
    SELECT river_job.*
    FROM {schema}river_job
    JOIN not_updated ON river_job.id = not_updated.id
    FOR NO KEY UPDATE OF river_job
) AS unchanged_job
UNION ALL
SELECT *
FROM updated
ORDER BY id

-- name: migration_unlock
SELECT pg_advisory_unlock(1789812276)

-- name: JobDeleteBefore
DELETE FROM {schema}river_job
WHERE river_job.id = ANY(ARRAY(
    SELECT id
    FROM {schema}river_job
    WHERE (
            (state = 'cancelled' AND @cancelled_do_delete AND finalized_at < @cancelled_finalized_at_horizon::timestamptz) OR
            (state = 'completed' AND @completed_do_delete AND finalized_at < @completed_finalized_at_horizon::timestamptz) OR
            (state = 'discarded' AND @discarded_do_delete AND finalized_at < @discarded_finalized_at_horizon::timestamptz)
        )
        AND (
            @queues_excluded::text[] IS NULL
            OR NOT (queue = any(@queues_excluded))
        )
        AND (
            @queues_included::text[] IS NULL
            OR queue = any(@queues_included)
        )
    ORDER BY id
    LIMIT @max::bigint
    FOR UPDATE
    SKIP LOCKED
))

-- name: JobGetStuck
SELECT {columns}
FROM {schema}river_job
WHERE state = 'running'
    AND id > @after_id::bigint
    AND attempted_at < @stuck_horizon::timestamptz
ORDER BY id
LIMIT @max

-- name: database_version
SELECT version(), coalesce(current_setting('yb_enable_listen_notify', true), 'off')::boolean

-- name: JobGetCancelRequested
SELECT id
FROM {schema}river_job
WHERE id = any(@id::bigint[])
    AND metadata ?? 'cancel_attempted_at'
    AND state = 'running'
ORDER BY id

-- name: notification_cursor
SELECT coalesce(max(id),0) FROM {schema}river_notification

-- Notes on JobSchedule:
--
-- Starting in Postgres 17, column statistics are visible through materialized
-- CTEs. That can lead to reading all of `river_job` to schedule a few jobs, so
-- `job_updates` avoids depending on them in two ways:
--
-- * It looks for conflicts with `EXISTS` for one job at a time. A join on
--   `unique_key` can be estimated at millions of rows when keys repeat across
--   finalized jobs.
--
-- * It adds zero to `id` to hide the column's statistics from the final update.
--   Otherwise, a hash join that scans `river_job` can look cheaper than looking
--   up each job by ID.
--
-- `job_updates` is `MATERIALIZED` because Postgres would otherwise repeat the
-- `EXISTS` lookup for each use of `conflict_discarded`.
--
-- Only the first job for each key can be made available. If one of them already
-- holds the key's unique slot, `jobs_with_rownum` puts it first, since the slot
-- isn't free for any other.
--
-- A discarded job's `unique_states` may include `discarded`, which would make it
-- claim the key again and conflict with the job that holds the unique slot. That
-- state's bit is cleared to prevent this. The key and its other states are kept so
-- that the job is still unique if it's retried.
-- name: JobSchedule
WITH jobs_to_schedule AS (
    SELECT
        id,
        state,
        unique_key,
        unique_states,
        priority,
        scheduled_at
    FROM {schema}river_job
    WHERE
        state IN ('retryable', 'scheduled')
        AND priority >= 0
        AND queue IS NOT NULL
        AND scheduled_at <= coalesce(@now::timestamptz, now())
    ORDER BY
        priority,
        scheduled_at,
        id
    LIMIT @max::bigint
    FOR UPDATE
),
jobs_with_rownum AS (
    SELECT
        *,
        CASE
            WHEN unique_key IS NOT NULL AND unique_states IS NOT NULL THEN
                ROW_NUMBER() OVER (
                    PARTITION BY unique_key
                    ORDER BY
                        coalesce({schema}river_job_state_in_bitmask(unique_states, state), false) DESC,
                        priority,
                        scheduled_at,
                        id
                )
            ELSE NULL
        END AS row_num
    FROM jobs_to_schedule
),
job_updates AS MATERIALIZED (
    SELECT
        job.id + 0 AS id,
        CASE
            WHEN job.row_num IS NULL THEN false
            WHEN job.row_num > 1 THEN true
            ELSE EXISTS (
                SELECT 1
                FROM {schema}river_job
                WHERE river_job.unique_key = job.unique_key
                    AND river_job.id != job.id
                    AND river_job.unique_key IS NOT NULL
                    AND river_job.unique_states IS NOT NULL
                    AND {schema}river_job_state_in_bitmask(river_job.unique_states, river_job.state)
            )
        END AS conflict_discarded
    FROM jobs_with_rownum job
)
UPDATE {schema}river_job
SET
    state         = CASE WHEN job_updates.conflict_discarded THEN 'discarded'::{schema}river_job_state
                         ELSE 'available'::{schema}river_job_state END,
    finalized_at  = CASE WHEN job_updates.conflict_discarded THEN coalesce(@now::timestamptz, now())
                         ELSE river_job.finalized_at END,
    metadata      = CASE WHEN job_updates.conflict_discarded THEN river_job.metadata || '{"unique_key_conflict": "scheduler_discarded"}'::jsonb
                         ELSE river_job.metadata END,
    unique_states = CASE WHEN job_updates.conflict_discarded THEN set_bit(river_job.unique_states, 4, 0)
                         ELSE river_job.unique_states END
FROM job_updates
WHERE river_job.id = job_updates.id
RETURNING river_job.queue, river_job.scheduled_at

-- name: QueueDeleteExpired
DELETE FROM {schema}river_queue
WHERE river_queue.name = ANY(ARRAY(
    SELECT name
    FROM {schema}river_queue
    WHERE river_queue.updated_at < coalesce(@now::timestamptz, now()) - make_interval(secs => @retention_period)
    ORDER BY name ASC
    LIMIT @max::bigint
    FOR UPDATE
    SKIP LOCKED
))
RETURNING *

-- name: JobRescueMany
UPDATE {schema}river_job
SET
    errors = array_append(errors, updated_job.error),
    finalized_at = CASE WHEN updated_job.finalized_at > '0001-01-01 00:00:00 +0000' THEN updated_job.finalized_at END,
    scheduled_at = updated_job.scheduled_at,
    metadata = river_job.metadata || jsonb_build_object(
        'river:rescue_count',
        coalesce(
            CASE
                WHEN jsonb_typeof(river_job.metadata -> 'river:rescue_count') = 'number'
                    AND river_job.metadata ->> 'river:rescue_count' ~ '^[0-9]{1,9}$'
                    THEN (river_job.metadata ->> 'river:rescue_count')::int
            END,
            0
        ) + 1
    ),
    state = updated_job.state
FROM (
    SELECT
        unnest(@id::bigint[]) AS id,
        unnest(@error::text[])::jsonb AS error,
        unnest(@finalized_at::timestamptz[]) AS finalized_at,
        unnest(@scheduled_at::timestamptz[]) AS scheduled_at,
        unnest(@state::text[])::{schema}river_job_state AS state
) AS updated_job
WHERE river_job.id = updated_job.id
    AND river_job.state = 'running'
    AND river_job.attempted_at < @stuck_horizon::timestamptz
RETURNING river_job.id, river_job.queue, river_job.scheduled_at

-- name: IndexesExist
WITH index_names AS (
    SELECT unnest(@index_names::text[]) as index_name
)
SELECT index_names.index_name::text AS index_name,
       EXISTS (
         SELECT 1
         FROM pg_catalog.pg_class c
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = coalesce(@schema::text, current_schema())
         AND c.relname = index_names.index_name
         AND c.relkind = 'i'
       ) AS exists
FROM index_names

-- name: IndexReindexArtifacts
WITH index_artifacts AS (
    SELECT
        c.relname::text AS index_name,
        substring(c.relname FROM length(@index::text) + 1) AS suffix
    FROM pg_catalog.pg_class c
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = coalesce(@schema::text, current_schema())
        AND c.relkind = 'i'
        AND left(c.relname, length(@index::text)) = @index::text
)
SELECT index_name
FROM index_artifacts
WHERE suffix ~ '^_cc(new|old)[0-9]*$'
ORDER BY index_name

-- name: periodic_scheduled_at
UPDATE {schema}river_job SET scheduled_at=? WHERE id=?

-- name: migration_line_delete
DELETE FROM {schema}river_migration WHERE line=? AND version=?
-- name: migration_line_insert
INSERT INTO {schema}river_migration (line,version) VALUES (?,?)
-- name: migration_line_versions
SELECT version FROM {schema}river_migration WHERE line=? ORDER BY version
-- name: migration_other_lines
SELECT EXISTS(SELECT 1 FROM {schema}river_migration WHERE line<>'main')
