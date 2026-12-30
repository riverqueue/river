-- Queries with CamelCase names are copies of Go's queries in
-- riverdriver/riversqlite/internal/dbsqlc. Change them together: only the
-- `{schema}` and `@parameter` markers and the returned columns may differ.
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

-- name: get
SELECT {columns} FROM {schema}river_job WHERE id = ?

-- Notes on insert:
--
-- The existing kind is kept on a conflict because it may differ when uniqueness
-- excludes kind.
-- name: insert
INSERT INTO {schema}river_job
(args, created_at, kind, max_attempts, metadata, priority, queue, scheduled_at, state, tags, unique_key, unique_states)
VALUES (jsonb(?), ?, ?, ?, jsonb(?), ?, ?, ?, ?, jsonb(?), ?, ?)
ON CONFLICT (unique_key) WHERE unique_key IS NOT NULL AND unique_states IS NOT NULL
AND CASE state
WHEN 'available' THEN unique_states & (1 << 0) WHEN 'cancelled' THEN unique_states & (1 << 1)
WHEN 'completed' THEN unique_states & (1 << 2) WHEN 'discarded' THEN unique_states & (1 << 3)
WHEN 'pending' THEN unique_states & (1 << 4) WHEN 'retryable' THEN unique_states & (1 << 5)
WHEN 'running' THEN unique_states & (1 << 6) WHEN 'scheduled' THEN unique_states & (1 << 7) ELSE 0 END >= 1
DO UPDATE SET kind = river_job.kind
RETURNING {columns}

-- name: notify
INSERT INTO river_notification (topic, payload) VALUES (?, ?)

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
UPDATE {schema}river_job SET state='available', finalized_at=NULL, metadata=jsonb_remove(metadata,'$.cancel_attempted_at'),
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

-- name: migration_exists
SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='river_migration')
-- name: migration_has_line
SELECT EXISTS(SELECT 1 FROM pragma_table_info('river_migration') WHERE name='line')
-- name: lock_get
SELECT {columns} FROM river_job WHERE id=?
-- name: writer_lock
UPDATE river_job SET id=id WHERE false
-- name: unique_get
SELECT {columns} FROM river_job WHERE unique_key=? AND CASE state
WHEN 'available' THEN unique_states & (1 << 0) WHEN 'cancelled' THEN unique_states & (1 << 1)
WHEN 'completed' THEN unique_states & (1 << 2) WHEN 'discarded' THEN unique_states & (1 << 3)
WHEN 'pending' THEN unique_states & (1 << 4) WHEN 'retryable' THEN unique_states & (1 << 5)
WHEN 'running' THEN unique_states & (1 << 6) WHEN 'scheduled' THEN unique_states & (1 << 7) ELSE 0 END >= 1
-- name: cancel
UPDATE river_job SET state=CASE WHEN state='running' THEN state ELSE 'cancelled' END,
finalized_at=CASE WHEN state='running' THEN finalized_at ELSE ? END,
metadata=jsonb_set(metadata,'$.cancel_attempted_at',jsonb(?))
WHERE id=? AND state NOT IN ('cancelled','completed','discarded') AND finalized_at IS NULL RETURNING {columns}
-- Notes on update:
--
-- Whole top-level values are replaced, which preserves nulls and exact numeric
-- tokens.
-- name: update
WITH updates(doc) AS (SELECT jsonb(?))
UPDATE river_job SET metadata=CASE WHEN json_type(metadata)='object' THEN (
  SELECT jsonb_group_object(key,jsonb(doc->fullkey)) FROM (
    SELECT key,fullkey,metadata AS doc FROM json_each(metadata)
      WHERE key NOT IN (SELECT key FROM updates,json_each(doc))
    UNION ALL SELECT key,fullkey,doc FROM updates,json_each(doc)
  )
) ELSE metadata END
WHERE id=? RETURNING {columns}
-- name: filter_metadata_container
({type}='{kind}' AND {children})
-- name: filter_metadata_element
EXISTS(SELECT 1 FROM json_each(CASE WHEN {type}='{kind}' THEN {value} END) AS {alias} WHERE {predicate})
-- name: filter_metadata_member
EXISTS(SELECT 1 FROM json_each(CASE WHEN {type}='{kind}' THEN {value} END) AS {alias} WHERE {alias}.key=? AND {predicate})
-- name: filter_metadata_scalar
EXISTS(SELECT 1 FROM json_tree(?) AS wanted WHERE wanted.parent IS NULL
AND ({type}=wanted.type OR ({type} IN ('integer','real') AND wanted.type IN ('integer','real')))
AND {value} IS wanted.value)
-- name: filter_tags_all
NOT EXISTS(SELECT 1 FROM json_each(?) wanted WHERE wanted.value NOT IN (SELECT value FROM json_each(tags)))
-- name: filter_tags_any
EXISTS(SELECT 1 FROM json_each(?) wanted WHERE wanted.value IN (SELECT value FROM json_each(tags)))

-- name: filter_ids
id IN (SELECT value FROM json_each(?))

-- name: filter_kinds
kind IN (SELECT value FROM json_each(?))

-- name: filter_priorities
priority IN (SELECT value FROM json_each(?))

-- name: filter_queues
queue IN (SELECT value FROM json_each(?))

-- name: filter_states
state IN (SELECT value FROM json_each(?))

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

-- name: schedule
UPDATE {schema}river_job SET state='available' WHERE state IN ('scheduled','retryable') AND scheduled_at<=? RETURNING queue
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

-- name: claim
UPDATE river_job SET state='running',attempt=attempt+1,attempted_at=?,
attempted_by=CASE WHEN typeof(attempted_by)='text' AND NOT json_valid(attempted_by) THEN attempted_by ELSE jsonb_insert(CASE WHEN json_array_length(attempted_by)>=100 THEN jsonb_remove(attempted_by,'$[0]') ELSE coalesce(attempted_by,jsonb('[]')) END,'$[#]',?) END
WHERE id IN (SELECT id FROM river_job WHERE queue=? AND state='available' AND scheduled_at<=?
AND NOT EXISTS(SELECT 1 FROM river_queue q WHERE q.name=river_job.queue AND paused_at IS NOT NULL)
ORDER BY priority,scheduled_at,id LIMIT ?) RETURNING {columns}
-- name: claim_known
UPDATE river_job SET state='running',attempt=attempt+1,attempted_at=?,
attempted_by=CASE WHEN typeof(attempted_by)='text' AND NOT json_valid(attempted_by) THEN attempted_by ELSE jsonb_insert(CASE WHEN json_array_length(attempted_by)>=100 THEN jsonb_remove(attempted_by,'$[0]') ELSE coalesce(attempted_by,jsonb('[]')) END,'$[#]',?) END
WHERE id IN (SELECT id FROM river_job WHERE queue=? AND state='available' AND scheduled_at<=?
AND NOT EXISTS(SELECT 1 FROM river_queue q WHERE q.name=river_job.queue AND paused_at IS NOT NULL)
AND kind IN (SELECT value FROM json_each(?))
ORDER BY priority,scheduled_at,id LIMIT ?) RETURNING {columns}
-- name: checkpoint
UPDATE river_job SET metadata=jsonb_set(metadata,'$."river:resumable_step"',?,'$."river:resumable_cursor"',jsonb(?))
WHERE id=? AND state='running' AND attempt=? AND attempted_at=? RETURNING {columns}
-- Notes on complete:
--
-- Later sources replace whole top-level values, including null, like `||` in
-- Postgres.
-- name: complete
WITH choice AS (SELECT ? AS target_state, ? AS now, ? AS checkpoint_step, jsonb(?) AS checkpoint_fallback, jsonb(?) AS metadata_updates, ? AS error)
UPDATE river_job SET
state=CASE WHEN state != 'running' THEN state WHEN (SELECT target_state FROM choice) IN ('available','retryable','scheduled') AND (CASE WHEN typeof(metadata)<>'text' OR json_valid(metadata) THEN json_extract(metadata,'$.cancel_attempted_at') END) IS NOT NULL THEN 'cancelled' ELSE ? END,
finalized_at=CASE WHEN state != 'running' THEN finalized_at WHEN (SELECT target_state FROM choice) IN ('available','retryable','scheduled') AND (CASE WHEN typeof(metadata)<>'text' OR json_valid(metadata) THEN json_extract(metadata,'$.cancel_attempted_at') END) IS NOT NULL THEN (SELECT now FROM choice) ELSE ? END,
scheduled_at=CASE WHEN state != 'running' THEN scheduled_at WHEN (SELECT target_state FROM choice) IN ('available','retryable','scheduled') AND (CASE WHEN typeof(metadata)<>'text' OR json_valid(metadata) THEN json_extract(metadata,'$.cancel_attempted_at') END) IS NOT NULL THEN scheduled_at ELSE ? END,
attempt=CASE WHEN state != 'running' THEN attempt WHEN (SELECT target_state FROM choice) IN ('available','retryable','scheduled') AND (CASE WHEN typeof(metadata)<>'text' OR json_valid(metadata) THEN json_extract(metadata,'$.cancel_attempted_at') END) IS NOT NULL THEN attempt ELSE ? END,
metadata=CASE WHEN typeof(metadata)='text' AND NOT json_valid(metadata) THEN metadata ELSE (
  WITH sources(priority,doc) AS (
    SELECT 0,metadata
    UNION ALL SELECT 1,checkpoint_fallback FROM choice
      WHERE checkpoint_step IS NOT NULL AND json_extract(metadata,'$."river:resumable_step"') IS NOT json_extract(checkpoint_step,'$')
    UNION ALL SELECT 2,metadata_updates FROM choice
  ), entries AS (
    SELECT priority,doc,key,fullkey FROM sources,json_each(doc)
  )
  SELECT jsonb_group_object(key,jsonb(doc->fullkey)) FROM entries AS entry
  WHERE NOT EXISTS (SELECT 1 FROM entries AS later WHERE later.key=entry.key AND later.priority>entry.priority)
) END,
errors=CASE WHEN state != 'running' OR (SELECT error FROM choice) IS NULL THEN errors ELSE jsonb_insert(CASE WHEN typeof(errors)='text' AND NOT json_valid(errors) THEN jsonb_array(errors) WHEN coalesce(json_type(errors),'array') <> 'array' THEN jsonb_array(json(errors)) ELSE coalesce(errors,jsonb('[]')) END,'$[#]',jsonb((SELECT error FROM choice))) END
WHERE id=? AND attempt=? AND attempted_at=? RETURNING {columns}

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
-- name: schedule_select
SELECT id,unique_key FROM {schema}river_job WHERE state IN ('scheduled','retryable') AND scheduled_at<=? ORDER BY priority,scheduled_at,id LIMIT 10000
-- name: schedule_collision
SELECT id FROM {schema}river_job WHERE id<>? AND unique_key=? AND unique_states IS NOT NULL AND CASE state WHEN 'available' THEN unique_states & 1 WHEN 'cancelled' THEN unique_states & 2 WHEN 'completed' THEN unique_states & 4 WHEN 'discarded' THEN unique_states & 8 WHEN 'pending' THEN unique_states & 16 WHEN 'retryable' THEN unique_states & 32 WHEN 'running' THEN unique_states & 64 WHEN 'scheduled' THEN unique_states & 128 ELSE 0 END >= 1
-- name: schedule_available
UPDATE {schema}river_job SET state='available' WHERE id=? AND state IN ('scheduled','retryable') RETURNING queue
-- name: schedule_discard
UPDATE {schema}river_job SET state='discarded',finalized_at=?,metadata=jsonb_patch(metadata,'{"unique_key_conflict":"scheduler_discarded"}'),unique_states=unique_states & ~(1 << 3) WHERE id=? AND state IN ('scheduled','retryable')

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
