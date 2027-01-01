-- Notes on how a query works go in a comment above its `-- name:` line that ends
-- with a lone semicolon. The semicolon ends an empty statement, which keeps sqlc
-- from copying the notes into the SQL that's sent to Postgres or the generated
-- function's documentation. Comments that document the function itself go directly
-- above `-- name:` without a semicolon.

CREATE TYPE river_job_state AS ENUM(
    'available',
    'cancelled',
    'completed',
    'discarded',
    'pending',
    'retryable',
    'running',
    'scheduled'
);

CREATE TABLE river_job (
    id bigserial PRIMARY KEY,
    args jsonb NOT NULL DEFAULT '{}',
    attempt smallint NOT NULL DEFAULT 0,
    attempted_at timestamptz,
    attempted_by text[],
    created_at timestamptz NOT NULL DEFAULT now(),
    errors jsonb[],
    finalized_at timestamptz,
    kind text NOT NULL,
    max_attempts smallint NOT NULL DEFAULT 25,
    metadata jsonb NOT NULL DEFAULT '{}',
    priority smallint NOT NULL DEFAULT 1,
    queue text NOT NULL DEFAULT 'default',
    state river_job_state NOT NULL DEFAULT 'available',
    scheduled_at timestamptz NOT NULL DEFAULT now(),
    tags varchar(255)[] NOT NULL DEFAULT '{}',
    unique_key bytea,
    unique_states bit(8),
    CONSTRAINT finalized_or_finalized_at_null CHECK (
        (finalized_at IS NULL AND state NOT IN ('cancelled', 'completed', 'discarded')) OR
        (finalized_at IS NOT NULL AND state IN ('cancelled', 'completed', 'discarded'))
    ),
    CONSTRAINT priority_in_range CHECK (priority >= 1 AND priority <= 4),
    CONSTRAINT queue_length CHECK (char_length(queue) > 0 AND char_length(queue) < 128),
    CONSTRAINT kind_length CHECK (char_length(kind) > 0 AND char_length(kind) < 128)
);

-- Notes on JobCancel:
--
-- If the job is actively running, we want to let its current client and producer
-- handle the cancellation. Otherwise, immediately cancel it.
--
-- `cancel_attempted_at` marks the job as cancelled by query so that the rescuer
-- knows not to rescue it, even if it gets stuck in the running state.
;

-- name: JobCancel :one
WITH locked_job AS (
    SELECT
        id, queue, state, finalized_at
    FROM /* TEMPLATE: schema */river_job
    WHERE river_job.id = @id
    FOR UPDATE
),
notification AS (
    SELECT
        id,
        CASE WHEN @notify::boolean THEN pg_notify(
            concat(coalesce(sqlc.narg('schema')::text, current_schema()), '.', @control_topic::text),
            json_build_object('action', 'cancel', 'job_id', id, 'queue', queue)::text
        ) END
    FROM
        locked_job
    WHERE
        state NOT IN ('cancelled', 'completed', 'discarded')
        AND finalized_at IS NULL
),
updated_job AS (
    UPDATE /* TEMPLATE: schema */river_job
    SET
        state = CASE WHEN state = 'running' THEN state ELSE 'cancelled' END,
        finalized_at = CASE WHEN state = 'running' THEN finalized_at ELSE coalesce(sqlc.narg('now')::timestamptz, now()) END,
        metadata = jsonb_set(metadata, '{cancel_attempted_at}'::text[], @cancel_attempted_at::jsonb, true)
    FROM notification
    WHERE river_job.id = notification.id
    RETURNING river_job.*
)
SELECT * FROM (
    SELECT *
    FROM /* TEMPLATE: schema */river_job
    WHERE id = @id::bigint
    FOR UPDATE
) AS fallback_job
WHERE fallback_job.id NOT IN (SELECT id FROM updated_job)
UNION
SELECT *
FROM updated_job;

-- name: JobCountByAllStates :many
SELECT state, count(*)
FROM /* TEMPLATE: schema */ river_job
GROUP BY state;

-- name: JobCountByQueueAndState :many
WITH all_queues AS (
    SELECT DISTINCT unnest(@queue_names::text[])::text AS queue
),

running_job_counts AS (
    SELECT
        queue,
        COUNT(*) AS count
    FROM /* TEMPLATE: schema */river_job
    WHERE queue = ANY(@queue_names::text[])
        AND state = 'running'
    GROUP BY queue
),

available_job_counts AS (
    SELECT
        queue,
        COUNT(*) AS count
    FROM
      /* TEMPLATE: schema */river_job
    WHERE queue = ANY(@queue_names::text[])
        AND state = 'available'
    GROUP BY queue
)

SELECT
    all_queues.queue,
    COALESCE(available_job_counts.count, 0) AS count_available,
    COALESCE(running_job_counts.count, 0) AS count_running
FROM
    all_queues
LEFT JOIN
    running_job_counts ON all_queues.queue = running_job_counts.queue
LEFT JOIN
    available_job_counts ON all_queues.queue = available_job_counts.queue
ORDER BY all_queues.queue ASC;

-- name: JobCountByState :one
SELECT count(*)
FROM /* TEMPLATE: schema */river_job
WHERE state = @state;

-- Notes on JobDelete:
--
-- Running jobs are left alone.
--
-- Everything is decided from the locked row because that's the job's latest
-- version. The table's own row is from when the statement started, and may be
-- outdated if the statement had to wait for another transaction's lock.
;

-- name: JobDelete :one
WITH job_to_delete AS (
    SELECT *
    FROM /* TEMPLATE: schema */river_job
    WHERE river_job.id = @id
    FOR UPDATE
),
deleted_job AS (
    DELETE
    FROM /* TEMPLATE: schema */river_job
    USING job_to_delete
    WHERE river_job.id = job_to_delete.id
        AND job_to_delete.state != 'running'
    RETURNING river_job.*
)
SELECT *
FROM job_to_delete
WHERE id NOT IN (SELECT id FROM deleted_job)
UNION
SELECT *
FROM deleted_job;

-- Notes on JobDeleteBefore:
--
-- The rows are locked as they're selected so that a job which is retried while
-- it's being cleaned isn't deleted. Without the lock, `DELETE` waits for the
-- retry to commit, and then only checks that the ID still matches. Jobs locked
-- by another transaction are left for a later run.
--
-- `= ANY(ARRAY(...))` makes sure that the selection runs only once, and favors
-- looking up its IDs in the primary key. With `IN (...)`, Postgres is more likely
-- to scan the whole table for a large batch.
;

-- name: JobDeleteBefore :execresult
DELETE FROM /* TEMPLATE: schema */river_job
WHERE river_job.id = ANY(ARRAY(
    SELECT id
    FROM /* TEMPLATE: schema */river_job
    WHERE (
            (state = 'cancelled' AND @cancelled_do_delete::boolean AND finalized_at < @cancelled_finalized_at_horizon::timestamptz) OR
            (state = 'completed' AND @completed_do_delete::boolean AND finalized_at < @completed_finalized_at_horizon::timestamptz) OR
            (state = 'discarded' AND @discarded_do_delete::boolean AND finalized_at < @discarded_finalized_at_horizon::timestamptz)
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
));

-- Notes on JobDeleteMany:
--
-- The last `SELECT` is necessary because there's no other way to define the order
-- records come back in from a `DELETE` statement. It reads the deleted rows
-- because the table's own rows are from when the statement started, and may be
-- outdated if another transaction changed them before they were locked.
;

-- name: JobDeleteMany :many
WITH jobs_to_delete AS (
    SELECT *
    FROM /* TEMPLATE: schema */river_job
    WHERE /* TEMPLATE_BEGIN: where_clause */ true /* TEMPLATE_END */
        AND state != 'running'
    ORDER BY /* TEMPLATE_BEGIN: order_by_clause */ id /* TEMPLATE_END */
    LIMIT @max::int
    FOR UPDATE
    SKIP LOCKED
),
deleted_jobs AS (
    DELETE FROM /* TEMPLATE: schema */river_job
    WHERE id IN (SELECT id FROM jobs_to_delete)
    RETURNING *
)
SELECT *
FROM deleted_jobs
ORDER BY /* TEMPLATE_BEGIN: order_by_clause */ id /* TEMPLATE_END */;

-- Notes on JobGetAvailable:
--
-- The slice of `attempted_by` uses +2 instead of +1 because Postgres array
-- indexing starts at 1, not 0.
;

-- name: JobGetAvailable :many
WITH locked_jobs AS (
    SELECT
        *
    FROM
        /* TEMPLATE: schema */river_job
    WHERE
        state = 'available'
        AND queue = @queue::text
        AND (sqlc.narg('kind')::text[] IS NULL OR kind = ANY(sqlc.narg('kind')::text[]))
        AND scheduled_at <= coalesce(sqlc.narg('now')::timestamptz, now())
    ORDER BY
        priority ASC,
        scheduled_at ASC,
        id ASC
    LIMIT @max_to_lock::integer
    FOR UPDATE
    SKIP LOCKED
)
UPDATE
    /* TEMPLATE: schema */river_job
SET
    state = 'running',
    attempt = river_job.attempt + 1,
    attempted_at = coalesce(sqlc.narg('now')::timestamptz, now()),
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
    river_job.*;

-- name: JobGetByID :one
SELECT *
FROM /* TEMPLATE: schema */river_job
WHERE id = @id
LIMIT 1;

-- name: JobGetByIDMany :many
SELECT *
FROM /* TEMPLATE: schema */river_job
WHERE id = any(@id::bigint[])
ORDER BY id;

-- name: JobGetByKindMany :many
SELECT *
FROM /* TEMPLATE: schema */river_job
WHERE kind = any(@kind::text[])
ORDER BY id;

-- name: JobGetCancelRequested :many
SELECT id
FROM /* TEMPLATE: schema */river_job
WHERE id = any(@id::bigint[])
    AND metadata ? 'cancel_attempted_at'
    AND state = 'running'
ORDER BY id;

-- name: JobGetStuck :many
SELECT *
FROM /* TEMPLATE: schema */river_job
WHERE state = 'running'
    AND id > @after_id::bigint
    AND attempted_at < @stuck_horizon::timestamptz
ORDER BY id
LIMIT @max;

-- Notes on JobInsertFastMany:
--
-- Missing times are sent as Go's zero time, which `lib/pq` encodes as `-infinity`
-- if it's been configured with `EnableInfinityTs`.
--
-- `nullif` on `unique_key` is required for `lib/pq`, which doesn't do a good job
-- of reading `nil` into `bytea`. We use `text` because otherwise `lib/pq` will
-- encode to Postgres binary like `\xAAAA`.
--
-- Something needs to be updated for a row to be returned on a conflict. Keep the
-- existing kind, which may differ under `ExcludeKind`.
--
-- JSON is sent as `text[]` instead of `jsonb[]` here and in every other query that
-- takes a list of JSON values. With `database/sql`, Pgx decodes each element of a
-- `jsonb[]` to a Go value and encodes it again, which rounds large integers and
-- loses the type of strings (e.g. it'd store the string `"5"` as the number `5`).
;

-- name: JobInsertFastMany :many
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
INSERT INTO /* TEMPLATE: schema */river_job(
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
    coalesce(nullif(id, 0), nextval('/* TEMPLATE: schema */river_job_id_seq'::regclass)),
    args,
    CASE WHEN created_at > '0001-01-01 00:00:00 +0000' THEN created_at ELSE now() END AS created_at,
    kind,
    max_attempts,
    coalesce(metadata, '{}'::jsonb) AS metadata,
    priority,
    queue,
    CASE WHEN scheduled_at > '0001-01-01 00:00:00 +0000' THEN scheduled_at ELSE now() END AS scheduled_at,
    state::/* TEMPLATE: schema */river_job_state,
    string_to_array(tags, ',')::varchar(255)[],
    nullif(unique_key, '')::bytea,
    nullif(unique_states::integer, 0)::bit(8)
FROM raw_job_data
ON CONFLICT (unique_key)
    WHERE unique_key IS NOT NULL
        AND unique_states IS NOT NULL
        AND /* TEMPLATE: schema */river_job_state_in_bitmask(unique_states, state)
    DO UPDATE SET kind = river_job.kind
RETURNING
    sqlc.embed(river_job),
    /* TEMPLATE_BEGIN: unique_skipped_as_duplicate */ (xmax != 0) /* TEMPLATE_END */ AS unique_skipped_as_duplicate;

-- Notes on JobInsertFastManyNoReturning:
--
-- Missing times are sent as Go's zero time, which `lib/pq` encodes as `-infinity`
-- if it's been configured with `EnableInfinityTs`.
--
-- lib/pq really, REALLY does not play nicely with multi-dimensional arrays, so
-- instead we pack each set of tags into a string, send them through, then unpack
-- them here into an array to put in each row. This isn't necessary in the Pgx
-- driver where copyfrom is used instead.
;

-- name: JobInsertFastManyNoReturning :execrows
WITH raw_job_data AS (
    SELECT
        unnest(@args::text[])::jsonb AS args,
        unnest(@created_at::timestamptz[]) AS created_at,
        unnest(@kind::text[]) AS kind,
        unnest(@max_attempts::smallint[]) AS max_attempts,
        unnest(@metadata::text[])::jsonb AS metadata,
        unnest(@priority::smallint[]) AS priority,
        unnest(@queue::text[]) AS queue,
        unnest(@scheduled_at::timestamptz[]) AS scheduled_at,
        unnest(@state::/* TEMPLATE: schema */river_job_state[]) AS state,
        unnest(@tags::text[]) AS tags,
        unnest(@unique_key::bytea[]) AS unique_key,
        unnest(@unique_states::integer[]) AS unique_states
)
INSERT INTO /* TEMPLATE: schema */river_job(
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
    args,
    CASE WHEN created_at > '0001-01-01 00:00:00 +0000' THEN created_at ELSE now() END AS created_at,
    kind,
    max_attempts,
    metadata,
    priority,
    queue,
    CASE WHEN scheduled_at > '0001-01-01 00:00:00 +0000' THEN scheduled_at ELSE now() END AS scheduled_at,
    state,
    string_to_array(tags, ','),
    nullif(unique_key, ''),
    nullif(unique_states, 0)::bit(8)
FROM raw_job_data
ON CONFLICT (unique_key)
    WHERE unique_key IS NOT NULL
        AND unique_states IS NOT NULL
        AND /* TEMPLATE: schema */river_job_state_in_bitmask(unique_states, state)
DO NOTHING;

-- Notes on JobInsertFull:
--
-- `nullif` on `unique_key` is required for `lib/pq`, which doesn't do a good job
-- of reading `nil` into `bytea`. We use `text` because otherwise `lib/pq` will
-- encode to Postgres binary like `\xAAAA`.
;

-- name: JobInsertFull :one
INSERT INTO /* TEMPLATE: schema */river_job(
    args,
    attempt,
    attempted_at,
    attempted_by,
    created_at,
    errors,
    finalized_at,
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
) VALUES (
    @args::jsonb,
    coalesce(@attempt::smallint, 0),
    @attempted_at,
    @attempted_by,
    coalesce(sqlc.narg('created_at')::timestamptz, now()),
    (@errors::text[])::jsonb[],
    @finalized_at,
    @kind,
    @max_attempts::smallint,
    coalesce(@metadata::jsonb, '{}'),
    @priority,
    @queue,
    coalesce(sqlc.narg('scheduled_at')::timestamptz, now()),
    @state::/* TEMPLATE: schema */river_job_state,
    coalesce(@tags::varchar(255)[], '{}'),
    nullif(@unique_key::text, '')::bytea,
    nullif(@unique_states::integer, 0)::bit(8)
) RETURNING *;

-- Notes on JobInsertFullMany:
--
-- `nullif` on `unique_key` is required for `lib/pq`, which doesn't do a good job
-- of reading `nil` into `bytea`. We use `text` because otherwise `lib/pq` will
-- encode to Postgres binary like `\xAAAA`.
;

-- name: JobInsertFullMany :many
WITH raw_job_data AS (
    SELECT
        unnest(@args::text[])::jsonb AS args,
        unnest(@attempt::smallint[]) AS attempt,
        unnest(@attempted_at::timestamptz[]) AS attempted_at,
        unnest(@created_at::timestamptz[]) AS created_at,
        unnest(@finalized_at::timestamptz[]) AS finalized_at,
        unnest(@kind::text[]) AS kind,
        unnest(@max_attempts::smallint[]) AS max_attempts,
        unnest(@metadata::text[])::jsonb AS metadata,
        unnest(@priority::smallint[]) AS priority,
        unnest(@queue::text[]) AS queue,
        unnest(@scheduled_at::timestamptz[]) AS scheduled_at,
        unnest(@state::text[]) AS state,
        unnest(@tags::text[]) AS tags,
        unnest(@unique_key::text[]) AS unique_key,
        unnest(@unique_states::integer[]) AS unique_states
)
INSERT INTO /* TEMPLATE: schema */river_job(
    args,
    attempt,
    attempted_at,
    created_at,
    finalized_at,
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
)
SELECT
    args,
    coalesce(attempt, 0) AS attempt,
    coalesce(nullif(attempted_at, '0001-01-01 00:00:00 +0000'), now()) AS attempted_at,
    coalesce(nullif(created_at, '0001-01-01 00:00:00 +0000'), now()) AS created_at,
    nullif(finalized_at, '0001-01-01 00:00:00 +0000') AS finalized_at,
    kind,
    max_attempts,
    coalesce(metadata, '{}'::jsonb) AS metadata,
    priority,
    queue,
    coalesce(nullif(scheduled_at, '0001-01-01 00:00:00 +0000'), now()) AS scheduled_at,
    state::/* TEMPLATE: schema */river_job_state,
    string_to_array(tags, ',')::varchar(255)[],
    nullif(unique_key, '')::bytea,
    nullif(unique_states::integer, 0)::bit(8)
FROM raw_job_data
RETURNING *;

-- name: JobKindList :many
SELECT DISTINCT ON (kind) kind
FROM /* TEMPLATE: schema */river_job
WHERE (@match = '' OR kind ILIKE '%' || @match || '%')
    AND (@after = '' OR kind > @after)
    AND (@exclude::text[] IS NULL OR kind != ALL(@exclude))
ORDER BY kind ASC
LIMIT @max;

-- name: JobList :many
SELECT *
FROM /* TEMPLATE: schema */river_job
WHERE /* TEMPLATE_BEGIN: where_clause */ true /* TEMPLATE_END */
ORDER BY /* TEMPLATE_BEGIN: order_by_clause */ id /* TEMPLATE_END */
LIMIT @max::int;

-- Notes on JobRescueMany:
--
-- Anything but a small whole number counts as no previous rescues. Casting it
-- would fail the whole batch.
--
-- A missing `finalized_at` is sent as Go's zero time, which `lib/pq` encodes as
-- `-infinity` if it's been configured with `EnableInfinityTs`.
;

-- Run by the rescuer to queue for retry or discard depending on job state.
-- name: JobRescueMany :exec
UPDATE /* TEMPLATE: schema */river_job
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
        unnest(@state::text[])::/* TEMPLATE: schema */river_job_state AS state
) AS updated_job
WHERE river_job.id = updated_job.id
    AND river_job.state = 'running'
    AND river_job.attempted_at < @stuck_horizon::timestamptz;

-- Notes on JobRetry:
--
-- `cancel_attempted_at` is removed because a cancellation requested during an
-- earlier attempt must not cancel the next one.
--
-- Running jobs are left alone, as are jobs that are already available with a prior
-- `scheduled_at`.
--
-- Everything is decided from the locked row because that's the job's latest
-- version. The table's own row is from when the statement started, and may be
-- outdated if the statement had to wait for another transaction's lock.
;

-- name: JobRetry :one
WITH job_to_update AS (
    SELECT *
    FROM /* TEMPLATE: schema */river_job
    WHERE river_job.id = @id
    FOR UPDATE
),
updated_job AS (
    UPDATE /* TEMPLATE: schema */river_job
    SET
        state = 'available',
        max_attempts = CASE WHEN river_job.attempt = river_job.max_attempts THEN river_job.max_attempts + 1 ELSE river_job.max_attempts END,
        finalized_at = NULL,
        metadata = river_job.metadata - 'cancel_attempted_at',
        scheduled_at = coalesce(sqlc.narg('now')::timestamptz, now())
    FROM job_to_update
    WHERE river_job.id = job_to_update.id
        AND job_to_update.state != 'running'
        AND NOT (
            job_to_update.state = 'available'
            AND job_to_update.scheduled_at < coalesce(sqlc.narg('now')::timestamptz, now())
        )
    RETURNING river_job.*
)
SELECT *
FROM job_to_update
WHERE id NOT IN (SELECT id FROM updated_job)
UNION
SELECT *
FROM updated_job;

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
;

-- name: JobSchedule :many
WITH jobs_to_schedule AS (
    SELECT
        id,
        state,
        unique_key,
        unique_states,
        priority,
        scheduled_at
    FROM /* TEMPLATE: schema */river_job
    WHERE
        state IN ('retryable', 'scheduled')
        AND priority >= 0
        AND queue IS NOT NULL
        AND scheduled_at <= coalesce(sqlc.narg('now')::timestamptz, now())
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
                        coalesce(/* TEMPLATE: schema */river_job_state_in_bitmask(unique_states, state), false) DESC,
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
                FROM /* TEMPLATE: schema */river_job
                WHERE river_job.unique_key = job.unique_key
                    AND river_job.id != job.id
                    AND river_job.unique_key IS NOT NULL
                    AND river_job.unique_states IS NOT NULL
                    AND /* TEMPLATE: schema */river_job_state_in_bitmask(river_job.unique_states, river_job.state)
            )
        END AS conflict_discarded
    FROM jobs_with_rownum job
)
UPDATE /* TEMPLATE: schema */river_job
SET
    state         = CASE WHEN job_updates.conflict_discarded THEN 'discarded'::/* TEMPLATE: schema */river_job_state
                         ELSE 'available'::/* TEMPLATE: schema */river_job_state END,
    finalized_at  = CASE WHEN job_updates.conflict_discarded THEN coalesce(sqlc.narg('now')::timestamptz, now())
                         ELSE river_job.finalized_at END,
    metadata      = CASE WHEN job_updates.conflict_discarded THEN river_job.metadata || '{"unique_key_conflict": "scheduler_discarded"}'::jsonb
                         ELSE river_job.metadata END,
    unique_states = CASE WHEN job_updates.conflict_discarded THEN set_bit(river_job.unique_states, 4, 0)
                         ELSE river_job.unique_states END
FROM job_updates
WHERE river_job.id = job_updates.id
RETURNING
    sqlc.embed(river_job),
    job_updates.conflict_discarded::boolean AS conflict_discarded;

-- Notes on JobSetStateIfRunningMany:
--
-- To avoid requiring pgx users to register the OID of the `river_job_state[]`
-- type, we cast the array to `text[]` and then to `river_job_state`.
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
;

-- name: JobSetStateIfRunningMany :many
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
        unnest(@state::text[])::/* TEMPLATE: schema */river_job_state AS state
),
updated AS (
    UPDATE /* TEMPLATE: schema */river_job
    SET
        attempt = CASE
            WHEN river_job.state = 'running'
                 AND NOT (job_input.state IN ('available','retryable','scheduled') AND river_job.metadata ? 'cancel_attempted_at')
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
                 AND (job_input.state IN ('available','retryable','scheduled') AND river_job.metadata ? 'cancel_attempted_at')
            THEN coalesce(sqlc.narg('now')::timestamptz, now())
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
                 AND NOT (job_input.state IN ('available','retryable','scheduled') AND river_job.metadata ? 'cancel_attempted_at')
                 AND job_input.scheduled_at_do_update
            THEN job_input.scheduled_at
            ELSE river_job.scheduled_at
        END,
        state = CASE
            WHEN river_job.state = 'running'
                 AND (job_input.state IN ('available','retryable','scheduled') AND river_job.metadata ? 'cancel_attempted_at')
            THEN 'cancelled'::/* TEMPLATE: schema */river_job_state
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
    FROM /* TEMPLATE: schema */river_job
    JOIN not_updated ON river_job.id = not_updated.id
    FOR NO KEY UPDATE OF river_job
) AS unchanged_job
UNION ALL
SELECT *
FROM updated
ORDER BY id;

-- Notes on JobUpdate:
--
-- `expected_attempt` and `expected_attempted_at` optionally identify the attempt
-- that a job must still be on to be updated. They're checked while locking the
-- job so that an attempt that's claimed at the same time is seen.
;

-- name: JobUpdate :one
WITH locked_job AS (
    SELECT id
    FROM /* TEMPLATE: schema */river_job
    WHERE river_job.id = @id
      AND (NOT @expected_attempt_do_check::boolean OR river_job.attempt = @expected_attempt::int)
      AND (NOT @expected_attempted_at_do_check::boolean OR river_job.attempted_at = @expected_attempted_at::timestamptz)
    FOR UPDATE
)
UPDATE /* TEMPLATE: schema */river_job
SET
    metadata = CASE WHEN @metadata_do_merge::boolean THEN metadata || @metadata::jsonb ELSE metadata END
FROM
    locked_job
WHERE river_job.id = locked_job.id
RETURNING river_job.*;

-- A generalized update for any property on a job. This brings in a large number
-- of parameters and therefore may be more suitable for testing than production.
-- name: JobUpdateFull :one
UPDATE /* TEMPLATE: schema */river_job
SET
    attempt = CASE WHEN @attempt_do_update::boolean THEN @attempt ELSE attempt END,
    attempted_at = CASE WHEN @attempted_at_do_update::boolean THEN @attempted_at ELSE attempted_at END,
    attempted_by = CASE WHEN @attempted_by_do_update::boolean THEN @attempted_by ELSE attempted_by END,
    errors = CASE WHEN @errors_do_update::boolean THEN (@errors::text[])::jsonb[] ELSE errors END,
    finalized_at = CASE WHEN @finalized_at_do_update::boolean THEN @finalized_at ELSE finalized_at END,
    max_attempts = CASE WHEN @max_attempts_do_update::boolean THEN @max_attempts ELSE max_attempts END,
    metadata = CASE WHEN @metadata_do_update::boolean THEN @metadata::jsonb ELSE metadata END,
    state = CASE WHEN @state_do_update::boolean THEN @state::/* TEMPLATE: schema */river_job_state ELSE state END
WHERE id = @id
RETURNING *;
