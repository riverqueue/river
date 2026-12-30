-- Queries with CamelCase names are copies of Go's queries in
-- riverdriver/riversqlite/internal/dbsqlc. Change them together: only the
-- `{schema}` and `@parameter` markers and the returned columns may differ.
-- Additions that only Java needs are marked and explained in DIFFERENCES.md.
-- Queries with snake_case names have no equivalent in Go, or haven't been
-- aligned with it yet.
--
-- Notes on how a query works go in a comment above its `-- name:` line, as in Go.
-- They aren't sent to the database: comments are removed when queries are loaded.

-- name: columns
id, CASE WHEN typeof(args)='text' AND NOT json_valid(args) THEN args ELSE json(args) END AS args, attempt, attempted_at, CASE WHEN typeof(attempted_by)='text' AND NOT json_valid(attempted_by) THEN attempted_by ELSE json(attempted_by) END AS attempted_by,
created_at, CASE WHEN typeof(errors)='text' AND NOT json_valid(errors) THEN errors ELSE json(errors) END AS errors, finalized_at, kind, max_attempts,
CASE WHEN typeof(metadata)='text' AND NOT json_valid(metadata) THEN metadata ELSE json(metadata) END AS metadata, priority, queue, scheduled_at, state, CASE WHEN typeof(tags)='text' AND NOT json_valid(tags) THEN tags ELSE json(tags) END AS tags,
unique_key, unique_states

-- Notes on metadata_merge:
--
-- Each supplied top-level value is applied with `jsonb_set`, preserving JSON nulls.
-- The update list is materialized once because reevaluating it per step is costly
-- on Turso.
-- name: metadata_merge
(WITH RECURSIVE
    original(doc) AS (
        SELECT CASE WHEN typeof(metadata) = 'text' AND NOT json_valid(metadata)
                    THEN '{}' ELSE metadata END
    ),
    updates AS MATERIALIZED (
        SELECT row_number() OVER () AS num, fullkey AS path,
               @metadata_updates -> fullkey AS value
        FROM json_each(@metadata_updates)
    ),
    merged(num, doc) AS (
        SELECT 0, doc FROM original
        UNION ALL
        SELECT updates.num, jsonb_set(merged.doc, updates.path, jsonb(updates.value))
        FROM merged JOIN updates ON updates.num = merged.num + 1
    )
    SELECT CASE json_type(original.doc)
        WHEN 'object' THEN merged.doc
        WHEN 'array' THEN jsonb(json_insert(json(original.doc), '$[#]', json(@metadata_updates)))
        ELSE jsonb_array(json(original.doc), jsonb(@metadata_updates))
    END
    FROM original, merged WHERE num = (SELECT count(*) FROM updates))

-- name: JobGetByID
SELECT {columns}
FROM {schema}river_job
WHERE id = @id
LIMIT 1

-- Notes on JobInsertFastMany:
--
-- Something needs to be updated for a row to be returned on a conflict. Keep the
-- existing kind, which may differ under `ExcludeKind`.
--
-- Args may be any JSON value, so they're read with `->`. `json_extract` converts
-- scalars to SQL values, losing their JSON type. For example, the string `"5"`
-- would be stored as the number `5`.
-- name: JobInsertFastMany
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
)
SELECT
    cast(json_extract(value, '$.id') AS integer),
    jsonb(value -> '$.args'),
    coalesce(cast(json_extract(value, '$.created_at') AS text), datetime('now', 'subsec')),
    cast(json_extract(value, '$.kind') AS text),
    cast(json_extract(value, '$.max_attempts') AS integer),
    jsonb(json_extract(value, '$.metadata')),
    cast(json_extract(value, '$.priority') AS integer),
    cast(json_extract(value, '$.queue') AS text),
    coalesce(cast(json_extract(value, '$.scheduled_at') AS text), datetime('now', 'subsec')),
    cast(json_extract(value, '$.state') AS text),
    jsonb(json_extract(value, '$.tags')),
    CASE WHEN length(cast(json_extract(value, '$.unique_key') AS text)) = 0 THEN NULL ELSE unhex(cast(json_extract(value, '$.unique_key') AS text)) END,
    nullif(cast(json_extract(value, '$.unique_states') AS integer), 0)
FROM json_each(cast(@jobs AS blob))
WHERE true
ON CONFLICT (unique_key)
    WHERE unique_key IS NOT NULL
        AND unique_states IS NOT NULL
        AND CASE state
                WHEN 'available' THEN unique_states & (1 << 0)
                WHEN 'cancelled' THEN unique_states & (1 << 1)
                WHEN 'completed' THEN unique_states & (1 << 2)
                WHEN 'discarded' THEN unique_states & (1 << 3)
                WHEN 'pending'   THEN unique_states & (1 << 4)
                WHEN 'retryable' THEN unique_states & (1 << 5)
                WHEN 'running'   THEN unique_states & (1 << 6)
                WHEN 'scheduled' THEN unique_states & (1 << 7)
                ELSE 0
            END >= 1
    DO UPDATE SET kind = river_job.kind
RETURNING {columns}

-- name: NotificationInsertMany
INSERT INTO {schema}river_notification (
    payload,
    topic
)
SELECT
    json_extract(value, '$.payload'),
    json_extract(value, '$.topic')
FROM json_each(cast(@notifications AS blob))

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
SELECT {columns}
FROM {schema}river_job
WHERE {where}
ORDER BY {order}
LIMIT @max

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
-- name: JobDelete
DELETE
FROM {schema}river_job
WHERE id = @id
    AND river_job.state != 'running'
RETURNING {columns}

-- name: JobDeleteMany
DELETE FROM {schema}river_job
WHERE id IN (
    SELECT id
    FROM {schema}river_job
    WHERE {where}
        AND state != 'running'
    ORDER BY {order}
    LIMIT @max
)
RETURNING {columns}

-- Notes on JobRetry:
--
-- `cancel_attempted_at` is removed because a cancellation requested during an
-- earlier attempt must not cancel the next one.
--
-- Running jobs are left alone, as are jobs that are already available with a prior
-- `scheduled_at`.
-- name: JobRetry
UPDATE {schema}river_job
SET
    state = 'available',
    max_attempts = CASE WHEN attempt = max_attempts THEN max_attempts + 1 ELSE max_attempts END,
    finalized_at = NULL,
    metadata = jsonb_remove(metadata, '$.cancel_attempted_at'),
    scheduled_at = coalesce(cast(@now AS text), datetime('now', 'subsec'))
WHERE id = @id
    AND state != 'running'
    AND (
        state <> 'available'
        OR scheduled_at > coalesce(cast(@now AS text), datetime('now', 'subsec'))
    )
RETURNING {columns}

-- name: reset_jobs
DELETE FROM {schema}river_job
-- name: reset_queues
DELETE FROM {schema}river_queue
-- name: reset_leader
DELETE FROM {schema}river_leader
-- name: reset_notifications
DELETE FROM {schema}river_notification

-- name: migration_exists
SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='river_migration')
-- name: migration_has_line
SELECT EXISTS(SELECT 1 FROM pragma_table_info('river_migration') WHERE name='line')
-- name: writer_lock
UPDATE river_job SET id=id WHERE false
-- Notes on JobCancel:
--
-- If the job is actively running, we want to let its current client and producer
-- handle the cancellation. Otherwise, immediately cancel it.
--
-- `cancel_attempted_at` marks the job as cancelled by query so that the rescuer
-- knows not to rescue it, even if it gets stuck in the running state.
-- name: JobCancel
UPDATE {schema}river_job
SET
    state = CASE WHEN state = 'running' THEN state ELSE 'cancelled' END,
    finalized_at = CASE WHEN state = 'running' THEN finalized_at ELSE coalesce(cast(@now AS text), datetime('now', 'subsec')) END,
    metadata = jsonb_set(metadata, '$.cancel_attempted_at', cast(@cancel_attempted_at AS text))
WHERE id = @id
    AND state NOT IN ('cancelled', 'completed', 'discarded')
    AND finalized_at IS NULL
RETURNING {columns}

-- name: NotificationInsertJobCancel
INSERT INTO {schema}river_notification (payload, topic)
VALUES (
    json_object('action', 'cancel', 'job_id', cast(@job_id AS integer), 'queue', cast(@queue AS text)),
    @topic
)

-- Notes on JobUpdate:
--
-- `expected_attempt` and `expected_attempted_at` optionally identify the attempt
-- that a job must still be on to be updated.
-- name: JobUpdate
UPDATE {schema}river_job
SET
    metadata = CASE WHEN cast(@metadata_do_merge AS boolean) THEN {metadata_merge} ELSE metadata END
WHERE id = @id
    AND (NOT cast(@expected_attempt_do_check AS boolean) OR attempt = @expected_attempt)
    AND (NOT cast(@expected_attempted_at_do_check AS boolean) OR attempted_at = cast(@expected_attempted_at AS text))
RETURNING {columns}

-- name: filter_state
state = @state

-- name: filter_metadata_container
({type}='{kind}' AND {children})
-- name: filter_metadata_element
EXISTS(SELECT 1 FROM json_each(CASE WHEN {type}='{kind}' THEN {value} END) AS {alias} WHERE {predicate})
-- name: filter_metadata_member
EXISTS(SELECT 1 FROM json_each(CASE WHEN {type}='{kind}' THEN {value} END) AS {alias} WHERE {alias}.key=@{param} AND {predicate})
-- name: filter_metadata_scalar
EXISTS(SELECT 1 FROM json_tree(@{param}) AS wanted WHERE wanted.parent IS NULL
AND ({type}=wanted.type OR ({type} IN ('integer','real') AND wanted.type IN ('integer','real')))
AND {value} IS wanted.value)
-- name: filter_tags_all
NOT EXISTS (
    SELECT 1
    FROM json_each(cast(@tags_all AS blob)) AS filter_value
    WHERE NOT EXISTS (
        SELECT 1
        FROM json_each(tags) AS column_value
        WHERE column_value.value = filter_value.value
    )
)

-- name: filter_tags_any
EXISTS (
    SELECT 1
    FROM json_each(tags) AS column_value
    INNER JOIN json_each(cast(@tags_any AS blob)) AS filter_value
        ON column_value.value = filter_value.value
)

-- name: filter_ids
id IN (SELECT value FROM json_each(cast(@id AS blob)))

-- name: filter_kinds
kind IN (SELECT value FROM json_each(cast(@kind AS blob)))

-- name: filter_priorities
priority IN (SELECT value FROM json_each(cast(@priority AS blob)))

-- name: filter_queues
queue IN (SELECT value FROM json_each(cast(@queue AS blob)))

-- name: filter_states
state IN (SELECT value FROM json_each(cast(@state AS blob)))

-- name: QueuePause
UPDATE {schema}river_queue
SET
    paused_at = CASE WHEN paused_at IS NULL THEN coalesce(cast(@now AS text), datetime('now', 'subsec')) ELSE paused_at END,
    updated_at = CASE WHEN paused_at IS NULL THEN coalesce(cast(@now AS text), datetime('now', 'subsec')) ELSE updated_at END
WHERE CASE WHEN cast(@name AS text) = '*' THEN true ELSE name = @name END

-- name: QueueResume
UPDATE {schema}river_queue
SET
    paused_at = NULL,
    updated_at = CASE WHEN paused_at IS NOT NULL THEN coalesce(cast(@now AS text), datetime('now', 'subsec')) ELSE updated_at END
WHERE CASE WHEN cast(@name AS text) = '*' THEN true ELSE name = @name END

-- name: QueueCreateOrSetUpdatedAt
INSERT INTO {schema}river_queue (
    created_at,
    metadata,
    name,
    paused_at,
    updated_at
) VALUES (
    coalesce(cast(@now AS text), datetime('now', 'subsec')),
    jsonb(@metadata),
    @name,
    cast(@paused_at AS text),
    coalesce(cast(@updated_at AS text), cast(@now AS text), datetime('now', 'subsec'))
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
    coalesce(cast(@now AS text), datetime('now', 'subsec')),
    datetime(coalesce(cast(@now AS text), datetime('now', 'subsec')), 'subsec', cast(@ttl as text))
)
ON CONFLICT (name)
    DO NOTHING
RETURNING *

-- name: LeaderAttemptReelect
UPDATE {schema}river_leader
SET expires_at = datetime(coalesce(cast(@now AS text), datetime('now', 'subsec')), 'subsec', cast(@ttl as text))
WHERE
    unixepoch(elected_at, 'subsec') = unixepoch(cast(@elected_at AS text), 'subsec')
    AND expires_at >= coalesce(cast(@now AS text), datetime('now', 'subsec'))
    AND leader_id = @leader_id
RETURNING *

-- name: LeaderDeleteExpired
DELETE FROM {schema}river_leader
WHERE expires_at < coalesce(cast(@now AS text), datetime('now', 'subsec'))

-- name: LeaderResign
DELETE
FROM {schema}river_leader
WHERE
    unixepoch(elected_at, 'subsec') = unixepoch(cast(@elected_at AS text), 'subsec')
    AND leader_id = @leader_id

-- name: notifications
SELECT id,topic,payload FROM {schema}river_notification WHERE id>? ORDER BY id

-- name: queue_get
SELECT name,created_at,CASE WHEN typeof(metadata)='text' AND NOT json_valid(metadata) THEN metadata ELSE json(metadata) END AS metadata,paused_at,updated_at FROM {schema}river_queue WHERE name=?
-- name: queue_list
SELECT name,created_at,CASE WHEN typeof(metadata)='text' AND NOT json_valid(metadata) THEN metadata ELSE json(metadata) END AS metadata,paused_at,updated_at FROM {schema}river_queue ORDER BY name LIMIT ?
-- name: QueueUpdate
UPDATE {schema}river_queue
SET
    metadata = CASE WHEN cast(@metadata_do_update AS boolean) THEN jsonb(@metadata) ELSE metadata END,
    updated_at = datetime('now', 'subsec')
WHERE name = @name
RETURNING name,created_at,CASE WHEN typeof(metadata)='text' AND NOT json_valid(metadata) THEN metadata ELSE json(metadata) END AS metadata,paused_at,updated_at

-- Notes on JobGetAvailable:
--
-- Java also checks that the job's queue isn't paused, so that it doesn't start jobs
-- of a paused queue.
-- name: JobGetAvailable
UPDATE {schema}river_job
SET
    attempt = river_job.attempt + 1,
    attempted_at = coalesce(cast(@now AS text), datetime('now', 'subsec')),
    attempted_by = CASE WHEN typeof(attempted_by) = 'text' AND NOT json_valid(attempted_by) THEN attempted_by ELSE
    jsonb(json_insert(
        (
            SELECT jsonb_group_array(value)
            FROM (
                SELECT *
                FROM (
                    SELECT *
                    FROM json_each(CASE WHEN typeof(attempted_by) = 'text' AND NOT json_valid(attempted_by) THEN jsonb('[]') ELSE coalesce(attempted_by, jsonb('[]')) END)
                    ORDER BY key DESC
                    LIMIT @max_attempted_by - 1
                )
                ORDER BY key
            )
        ),
        '$[#]',
        @attempted_by
    ))
    END,

    state = 'running'
WHERE id IN (
    SELECT id
    FROM {schema}river_job
    WHERE
        priority >= 0
        AND river_job.queue = @queue
        AND (NOT cast(@kind_filter AS boolean) OR kind IN (SELECT value FROM json_each(cast(@kind AS blob))))
        AND scheduled_at <= coalesce(cast(@now AS text), datetime('now', 'subsec'))
        AND state = 'available'
        AND NOT EXISTS (
            SELECT 1
            FROM {schema}river_queue
            WHERE name = @queue AND paused_at IS NOT NULL
        )
    ORDER BY
        priority ASC,
        scheduled_at ASC,
        id ASC
    LIMIT @max_to_lock
)
RETURNING {columns}

-- name: checkpoint
UPDATE river_job SET metadata=jsonb_set(metadata,'$."river:resumable_step"',?,'$."river:resumable_cursor"',jsonb(?))
WHERE id=? AND state='running' AND attempt=? AND attempted_at=? RETURNING {columns}
-- Notes on JobSetStateIfRunning:
--
-- Differs significantly from the Postgres version in that it can't do a bulk
-- update, and since SQLite doesn't support `UPDATE` in CTEs, we need separate
-- queries like JobSetMetadataIfNotRunning to do the fallback work.
--
-- A job that had its cancellation requested while running is cancelled instead of
-- being made `available`, `retryable`, or `scheduled`. The conditions that check
-- `cancel_attempted_at` detect this for `finalized_at` and `state`, and detect
-- its inverse for `attempt` and `scheduled_at`, which are then left unchanged.
--
-- The errors column is always an array or null unless it's been changed out of
-- band. If it has, its value is wrapped in an array (as a string if it's not
-- valid JSON) so that the new error is still appended without losing it.
--
-- Metadata that isn't valid JSON is treated as not having
-- `cancel_attempted_at`, and is left in place instead of being merged into.
-- Columns are listed out to tolerate values that aren't valid JSON. See
-- JobGetAvailable.
--
-- `expected_attempt` and `expected_attempted_at` skip a job that's since been
-- claimed again by a later attempt. See notes on the Postgres version of
-- JobSetStateIfRunningMany.
-- name: JobSetStateIfRunning
UPDATE {schema}river_job
SET
    attempt      = CASE WHEN (cast(@state AS text) <> 'available' AND @state <> 'retryable' AND @state <> 'scheduled' OR (CASE WHEN typeof(metadata) <> 'text' OR json_valid(metadata) THEN metadata -> 'cancel_attempted_at' END) IS NULL) AND cast(@attempt_do_update AS boolean)
                        THEN @attempt
                        ELSE attempt END,
    errors       = CASE WHEN cast(@errors_do_update AS boolean) AND typeof(errors) = 'text' AND NOT json_valid(errors)
                        THEN jsonb(json_array(errors, json(@error)))
                        WHEN cast(@errors_do_update AS boolean) AND coalesce(json_type(errors), 'array') <> 'array'
                        THEN jsonb(json_array(json(errors), json(@error)))
                        WHEN cast(@errors_do_update AS boolean)
                        THEN jsonb(json_insert(json(coalesce(errors, jsonb('[]'))), '$[#]', json(@error)))
                        ELSE errors END,
    finalized_at = CASE WHEN ((@state = 'available' OR @state = 'retryable' OR @state = 'scheduled') AND (CASE WHEN typeof(metadata) <> 'text' OR json_valid(metadata) THEN metadata -> 'cancel_attempted_at' END) IS NOT NULL)
                        THEN coalesce(cast(@now AS text), datetime('now', 'subsec'))
                        WHEN cast(@finalized_at_do_update AS boolean)
                        THEN cast(@finalized_at AS text)
                        ELSE finalized_at END,
    metadata     = CASE WHEN cast(@metadata_do_merge AS boolean) AND (typeof(metadata) <> 'text' OR json_valid(metadata))
                        THEN {metadata_merge}
                        ELSE metadata END,
    scheduled_at = CASE WHEN (cast(@state AS text) <> 'available' AND @state <> 'retryable' AND @state <> 'scheduled' OR (CASE WHEN typeof(metadata) <> 'text' OR json_valid(metadata) THEN metadata -> 'cancel_attempted_at' END) IS NULL) AND cast(@scheduled_at_do_update AS boolean)
                        THEN cast(@scheduled_at AS text)
                        ELSE scheduled_at END,
    state        = CASE WHEN ((@state = 'available' OR @state = 'retryable' OR @state = 'scheduled') AND (CASE WHEN typeof(metadata) <> 'text' OR json_valid(metadata) THEN metadata -> 'cancel_attempted_at' END) IS NOT NULL)
                        THEN 'cancelled'
                        ELSE @state END
WHERE id = @id
    AND state = 'running'
    AND (NOT cast(@expected_attempt_do_check AS boolean) OR attempt = @expected_attempt)
    AND (NOT cast(@expected_attempted_at_do_check AS boolean) OR attempted_at = cast(@expected_attempted_at AS text))
RETURNING {columns}

-- name: JobSetMetadataIfNotRunning
UPDATE {schema}river_job
SET metadata = CASE WHEN state != 'running'
                         AND (NOT cast(@expected_attempt_do_check AS boolean) OR attempt = @expected_attempt)
                         AND (NOT cast(@expected_attempted_at_do_check AS boolean) OR attempted_at = cast(@expected_attempted_at AS text))
                         AND (typeof(metadata) <> 'text' OR json_valid(metadata))
                    THEN {metadata_merge}
                    ELSE metadata END
WHERE id = @id
RETURNING {columns}

-- name: JobDeleteBefore
DELETE FROM {schema}river_job
WHERE id IN (
    SELECT id
    FROM {schema}river_job
    WHERE (
            (state = 'cancelled' AND cast(@cancelled_do_delete AS boolean) AND finalized_at < cast(@cancelled_finalized_at_horizon AS text)) OR
            (state = 'completed' AND cast(@completed_do_delete AS boolean) AND finalized_at < cast(@completed_finalized_at_horizon AS text)) OR
            (state = 'discarded' AND cast(@discarded_do_delete AS boolean) AND finalized_at < cast(@discarded_finalized_at_horizon AS text))
        )
        AND (
            cast(@queues_excluded_empty AS boolean)
            OR queue NOT IN (SELECT value FROM json_each(cast(@queues_excluded AS blob)))
        )
        AND (
            NOT cast(@queues_included_filter AS boolean)
            OR queue IN (SELECT value FROM json_each(cast(@queues_included AS blob)))
        )
    ORDER BY id
    LIMIT @max
)

-- name: JobGetStuck
SELECT {columns}
FROM {schema}river_job
WHERE state = 'running'
    AND id > @after_id
    AND attempted_at < cast(@stuck_horizon AS text)
ORDER BY id
LIMIT @max

-- Notes on JobGetCancelRequested:
--
-- A malformed text value must not fail the cancellation lookup for other jobs in
-- the fetched batch.
-- name: JobGetCancelRequested
SELECT id
FROM {schema}river_job
WHERE id IN (SELECT value FROM json_each(@id))
    AND (CASE WHEN typeof(metadata) = 'text' AND NOT json_valid(metadata)
              THEN NULL ELSE metadata -> 'cancel_attempted_at' END) IS NOT NULL
    AND state = 'running'
ORDER BY id

-- name: notification_cursor
SELECT coalesce(max(id),0) FROM {schema}river_notification

-- name: JobScheduleGetEligible
SELECT id, unique_key
FROM {schema}river_job
WHERE
    state IN ('retryable', 'scheduled')
    AND scheduled_at <= coalesce(cast(@now AS text), datetime('now', 'subsec'))
ORDER BY
    priority,
    scheduled_at,
    id
LIMIT @max

-- name: JobScheduleGetCollision
SELECT id
FROM {schema}river_job
WHERE id <> @id
    AND unique_key = @unique_key
    AND unique_states IS NOT NULL
    AND CASE state
            WHEN 'available' THEN unique_states & (1 << 0)
            WHEN 'cancelled' THEN unique_states & (1 << 1)
            WHEN 'completed' THEN unique_states & (1 << 2)
            WHEN 'discarded' THEN unique_states & (1 << 3)
            WHEN 'pending'   THEN unique_states & (1 << 4)
            WHEN 'retryable' THEN unique_states & (1 << 5)
            WHEN 'running'   THEN unique_states & (1 << 6)
            WHEN 'scheduled' THEN unique_states & (1 << 7)
            ELSE 0
        END >= 1

-- name: JobScheduleSetAvailable
UPDATE {schema}river_job
SET
    state = 'available'
WHERE id IN (SELECT value FROM json_each(@id))
RETURNING queue, scheduled_at

-- Notes on JobScheduleSetDiscarded:
--
-- This clears the `discarded` bit of `unique_states`, which would otherwise make a
-- discarded job claim its key again and conflict with the job that holds the
-- unique slot. The key and its other states are kept so that the job is still
-- unique if it's retried.
--
-- Metadata text that isn't valid JSON is left in place.
-- name: JobScheduleSetDiscarded
UPDATE {schema}river_job
SET metadata = CASE WHEN typeof(metadata) <> 'text' OR json_valid(metadata)
                    THEN jsonb_patch(json(metadata), json('{"unique_key_conflict": "scheduler_discarded"}'))
                    ELSE metadata END,
    finalized_at = coalesce(cast(@now AS text), datetime('now', 'subsec')),
    state = 'discarded',
    unique_states = unique_states & ~(1 << 3)
WHERE id IN (SELECT value FROM json_each(@id))
RETURNING queue, scheduled_at

-- name: QueueDeleteExpired
DELETE FROM {schema}river_queue
WHERE name IN (
    SELECT name
    FROM {schema}river_queue
    WHERE river_queue.updated_at < datetime(coalesce(cast(@now AS text), datetime('now', 'subsec')), 'subsec', '-' || cast(@retention_period AS text))
    ORDER BY name ASC
    LIMIT @max
)
RETURNING *

-- name: NotificationDeleteBefore
DELETE FROM {schema}river_notification
WHERE id IN (
    SELECT id
    FROM {schema}river_notification
    WHERE created_at < cast(@created_at_horizon AS text)
    ORDER BY created_at, id
    LIMIT @max
)

-- name: JobRescue
UPDATE {schema}river_job
SET
    errors = CASE WHEN typeof(errors) = 'text' AND NOT json_valid(errors)
                  THEN jsonb(json_array(errors, json(@error)))
                  WHEN coalesce(json_type(errors), 'array') <> 'array'
                  THEN jsonb(json_array(json(errors), json(@error)))
                  ELSE jsonb(json_insert(json(coalesce(errors, jsonb('[]'))), '$[#]', json(@error))) END,
    finalized_at = cast(@finalized_at as text),
    scheduled_at = cast(@scheduled_at AS text),
    metadata = CASE WHEN typeof(metadata) = 'text' AND NOT json_valid(metadata)
                    THEN metadata
                    ELSE jsonb_set(
                        metadata,
                        '$."river:rescue_count"',
                        coalesce(
                            CASE json_type(metadata, '$."river:rescue_count"')
                                WHEN 'integer' THEN json_extract(metadata, '$."river:rescue_count"')
                                WHEN 'real' THEN json_extract(metadata, '$."river:rescue_count"')
                            END,
                            0
                        ) + 1
                    ) END,
    state = @state
WHERE id = @id
    AND state = 'running'
    AND attempted_at < cast(@stuck_horizon AS text)
RETURNING id, queue, scheduled_at

-- Notes on IndexesExist:
--
-- Go checks one index at a time.
-- name: IndexesExist
SELECT
    index_names.value AS index_name,
    EXISTS (
        SELECT 1
        FROM {schema}sqlite_master WHERE type = 'index' AND name = index_names.value
    ) AS "exists"
FROM json_each(@index_names) AS index_names

-- name: periodic_scheduled_at
UPDATE river_job SET scheduled_at=? WHERE id=?

-- name: migration_line_delete
DELETE FROM {schema}river_migration WHERE line=? AND version=?
-- name: migration_line_insert
INSERT INTO {schema}river_migration (line,version) VALUES (?,?)
-- name: migration_line_versions
SELECT version FROM {schema}river_migration WHERE line=? ORDER BY version
-- name: migration_other_lines
SELECT EXISTS(SELECT 1 FROM {schema}river_migration WHERE line<>'main')
