-- Queries with CamelCase names are copies of Go's queries in
-- riverdriver/riverpgxv5/internal/dbsqlc. Change them together: only the
-- `{schema}` and `@parameter` markers, JDBC's `??` escape for the `?` operator,
-- and the returned columns may differ.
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

-- name: get
SELECT {columns} FROM {schema}river_job WHERE id = ?

-- Notes on insert:
--
-- The existing kind is kept on a conflict because it may differ when uniqueness
-- excludes kind.
-- name: insert
INSERT INTO {schema}river_job
(args, created_at, kind, max_attempts, metadata, priority, queue, scheduled_at, state, tags, unique_key, unique_states)
VALUES (?::jsonb, ?, ?, ?, ?::jsonb, ?, ?, ?, ?::{schema}river_job_state, ?, ?, ?::bit(8))
ON CONFLICT (unique_key) WHERE unique_key IS NOT NULL AND unique_states IS NOT NULL
AND {schema}river_job_state_in_bitmask(unique_states, state)
DO UPDATE SET kind = river_job.kind
RETURNING {columns}, {duplicate} AS duplicate

-- name: insert_duplicate_nonce
false
-- name: insert_duplicate_xmax
(xmax != 0)

-- name: notify
SELECT pg_notify(coalesce(nullif('{schema_name}',''),current_schema()) || '.' || ?, ?)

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
-- name: list
SELECT {columns} FROM {schema}river_job WHERE {where} ORDER BY {order} LIMIT ?
-- name: list_deletable
SELECT {columns} FROM {schema}river_job WHERE {where} AND state != 'running' ORDER BY {order} LIMIT ?
-- name: cursor_id
(id {comparison} ?)
-- name: cursor_null_asc
({field} IS NULL AND id > ?)
-- name: cursor_null_desc
({field} IS NOT NULL OR id < ?)
-- name: cursor_time
({field} {comparison} ? OR ({field} = ? AND id {comparison} ?))
-- name: cursor_time_nullable
({field} > ? OR ({field} = ? AND id > ?) OR {field} IS NULL)
-- name: delete
DELETE FROM {schema}river_job WHERE id=? AND state != 'running' RETURNING {columns}
-- name: delete_filtered
DELETE FROM {schema}river_job WHERE {where} AND id=? AND state != 'running' RETURNING {columns}
-- name: retry
UPDATE {schema}river_job SET state='available', finalized_at=NULL, metadata=metadata - 'cancel_attempted_at',
max_attempts=CASE WHEN attempt=max_attempts THEN max_attempts+1 ELSE max_attempts END, scheduled_at=?
WHERE id=? AND state != 'running' AND NOT (state='available' AND scheduled_at < ?) RETURNING {columns}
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
-- name: lock_get
SELECT {columns} FROM {schema}river_job WHERE id=? FOR UPDATE
-- name: cancel
UPDATE {schema}river_job SET state=CASE WHEN state='running' THEN state ELSE 'cancelled' END,
finalized_at=CASE WHEN state='running' THEN finalized_at ELSE ? END,
metadata=jsonb_set(metadata,'{cancel_attempted_at}',?::jsonb,true)
WHERE id=? AND state NOT IN ('cancelled','completed','discarded') AND finalized_at IS NULL RETURNING {columns}
-- name: update
UPDATE {schema}river_job SET metadata=metadata||?::jsonb WHERE id=? RETURNING {columns}
-- name: filter_metadata
metadata @> ?::jsonb
-- name: filter_tags_all
tags @> ARRAY(SELECT jsonb_array_elements_text(?::jsonb))::varchar[]
-- name: filter_tags_any
tags && ARRAY(SELECT jsonb_array_elements_text(?::jsonb))::varchar[]

-- name: filter_ids
id IN (SELECT jsonb_array_elements_text(?::jsonb)::bigint)

-- name: filter_kinds
kind IN (SELECT jsonb_array_elements_text(?::jsonb)::text)

-- name: filter_priorities
priority IN (SELECT jsonb_array_elements_text(?::jsonb)::integer)

-- name: filter_queues
queue IN (SELECT jsonb_array_elements_text(?::jsonb)::text)

-- name: filter_states
state::text IN (SELECT jsonb_array_elements_text(?::jsonb)::text)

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

-- name: schedule
UPDATE {schema}river_job SET state='available' WHERE state IN ('scheduled','retryable') AND scheduled_at<=? RETURNING queue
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

-- name: claim
UPDATE {schema}river_job SET state='running',attempt=attempt+1,attempted_at=?,
attempted_by=array_append(CASE WHEN array_length(attempted_by,1)>=100 THEN attempted_by[array_length(attempted_by,1)-98:] ELSE attempted_by END,?::text)
WHERE id IN (SELECT id FROM {schema}river_job WHERE queue=? AND state='available' AND scheduled_at<=?
AND NOT EXISTS(SELECT 1 FROM {schema}river_queue q WHERE q.name=river_job.queue AND paused_at IS NOT NULL)
ORDER BY priority,scheduled_at,id LIMIT ? FOR UPDATE SKIP LOCKED) RETURNING {columns}
-- name: claim_known
UPDATE {schema}river_job SET state='running',attempt=attempt+1,attempted_at=?,
attempted_by=array_append(CASE WHEN array_length(attempted_by,1)>=100 THEN attempted_by[array_length(attempted_by,1)-98:] ELSE attempted_by END,?::text)
WHERE id IN (SELECT id FROM {schema}river_job WHERE queue=? AND state='available' AND scheduled_at<=?
AND NOT EXISTS(SELECT 1 FROM {schema}river_queue q WHERE q.name=river_job.queue AND paused_at IS NOT NULL)
AND kind IN (SELECT jsonb_array_elements_text(?::jsonb))
ORDER BY priority,scheduled_at,id LIMIT ? FOR UPDATE SKIP LOCKED) RETURNING {columns}
-- name: checkpoint
UPDATE {schema}river_job SET metadata=metadata || jsonb_build_object('river:resumable_step',?::text,'river:resumable_cursor',?::jsonb)
WHERE id=? AND state='running' AND attempt=? AND attempted_at=? RETURNING {columns}
-- Notes on complete:
--
-- The checkpoint step, error, and metadata are JSON, which is only cast to
-- `jsonb` where it's used. The cast fails for values that Postgres can't store,
-- like a NUL character, and a result that won't be stored shouldn't fail the
-- rest of its batch. They're read from `choice` because Postgres converts a
-- parameter that's cast directly while it plans the query.
-- name: complete
WITH choice AS (SELECT ?::text AS target_state, ?::timestamptz AS now, ?::text AS checkpoint_step, ?::text AS checkpoint_fallback, ?::text AS metadata_updates, ?::text AS error)
UPDATE {schema}river_job SET
state=CASE WHEN state != 'running' THEN state WHEN (SELECT target_state FROM choice) IN ('available','retryable','scheduled') AND metadata->>'cancel_attempted_at' IS NOT NULL THEN 'cancelled' ELSE ?::{schema}river_job_state END,
finalized_at=CASE WHEN state != 'running' THEN finalized_at WHEN (SELECT target_state FROM choice) IN ('available','retryable','scheduled') AND metadata->>'cancel_attempted_at' IS NOT NULL THEN (SELECT now FROM choice) ELSE ? END,
scheduled_at=CASE WHEN state != 'running' THEN scheduled_at WHEN (SELECT target_state FROM choice) IN ('available','retryable','scheduled') AND metadata->>'cancel_attempted_at' IS NOT NULL THEN scheduled_at ELSE ? END,
attempt=CASE WHEN state != 'running' THEN attempt WHEN (SELECT target_state FROM choice) IN ('available','retryable','scheduled') AND metadata->>'cancel_attempted_at' IS NOT NULL THEN attempt ELSE ? END,
metadata=coalesce(metadata || nullif(CASE WHEN (SELECT checkpoint_step FROM choice) IS NOT NULL AND metadata->'river:resumable_step' IS DISTINCT FROM (SELECT checkpoint_step FROM choice)::jsonb THEN (SELECT checkpoint_fallback FROM choice)::jsonb ELSE '{}'::jsonb END || (SELECT metadata_updates FROM choice)::jsonb,'{}'::jsonb),metadata),
errors=CASE WHEN state != 'running' OR (SELECT error FROM choice) IS NULL THEN errors ELSE array_append(errors,(SELECT error FROM choice)::jsonb) END
WHERE id=? AND attempt=? AND attempted_at=? RETURNING {columns}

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
-- name: schedule_select
SELECT id,unique_key FROM {schema}river_job WHERE state IN ('scheduled','retryable') AND scheduled_at<=? ORDER BY priority,scheduled_at,id LIMIT 10000 FOR UPDATE
-- name: schedule_collision
SELECT id FROM {schema}river_job WHERE id<>? AND unique_key=? AND unique_states IS NOT NULL AND {schema}river_job_state_in_bitmask(unique_states,state)
-- name: schedule_available
UPDATE {schema}river_job SET state='available' WHERE id=? AND state IN ('scheduled','retryable') RETURNING queue
-- name: schedule_discard
UPDATE {schema}river_job SET state='discarded',finalized_at=?,metadata=metadata || '{"unique_key_conflict":"scheduler_discarded"}'::jsonb,unique_states=set_bit(unique_states,4,0) WHERE id=? AND state IN ('scheduled','retryable')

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
