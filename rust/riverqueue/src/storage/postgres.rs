//! Postgres implementation of River's storage operations.

use jiff::Timestamp;
use serde_json::{Map, Value};
use sqlx::{AssertSqlSafe, FromRow, PgConnection, Postgres, QueryBuilder, Row, types::Json};

use super::{AttemptIdentity, Backend};
use crate::__private::DatabaseConnection;
use crate::client::{JobRecord, go_time_json, job_projection};
use crate::database::UniqueNonce;
use crate::database::postgres_capabilities::{CapabilitiesCache, UniqueInsertMode};
use crate::query::{JobListKeyset, JobListSqlPart, JobListTimeField};
use crate::{
    Error, InsertContext, InsertedJob, JobListParams, JobRow, JobState, Queue, SchemaName,
};

/// Postgres storage bound to one connection.
pub(super) struct PostgresBackend<'c> {
    /// The database's detected server capabilities, or `None` to detect
    /// them for each statement that needs them.
    pub(super) capabilities: Option<&'c CapabilitiesCache>,
    pub(super) connection: &'c mut PgConnection,
    pub(super) schema: &'c SchemaName,
}

impl PostgresBackend<'_> {
    /// Whether `pg_notify` reaches listeners on this server.
    async fn supports_listen_notify(&mut self) -> Result<bool, Error> {
        Ok(
            CapabilitiesCache::load_or_detect(self.capabilities, &mut *self.connection)
                .await?
                .supports_listen_notify,
        )
    }
}

impl Backend for PostgresBackend<'_> {
    fn connection(&mut self) -> DatabaseConnection<'_> {
        DatabaseConnection::Postgres(self.connection)
    }

    // The queries for cancelling, deleting, and retrying a job all lock its row
    // first, and decide from that locked version, which is the latest one. The
    // statement's own snapshot can be older if it waited for another
    // transaction that changed the job.
    //
    // They return the row as it is if nothing was changed.
    async fn job_cancel(&mut self, id: i64) -> Result<Option<JobRow>, Error> {
        let notify = self.supports_listen_notify().await?;
        let table = self.schema.qualify("river_job");
        let sql = format!(
            "WITH locked AS (\
                SELECT id, queue, state, finalized_at FROM {table} WHERE id = $1 FOR UPDATE\
             ), notified AS (\
                SELECT id, CASE WHEN $5::boolean THEN pg_notify(concat(coalesce($2::text, current_schema()), '.', $3::text), json_build_object('action', 'cancel', 'job_id', id, 'queue', queue)::text) END \
                FROM locked WHERE state NOT IN ('cancelled', 'completed', 'discarded') AND finalized_at IS NULL\
             ), updated AS (\
                UPDATE {table} AS job SET \
                    state = CASE WHEN state = 'running' THEN state ELSE 'cancelled' END, \
                    finalized_at = CASE WHEN state = 'running' THEN finalized_at ELSE now() END, \
                    metadata = jsonb_set(metadata, '{{cancel_attempted_at}}'::text[], to_jsonb($4::text), true) \
                FROM notified WHERE job.id = notified.id RETURNING job.*\
             ) \
             SELECT {}, false AS unique_skipped_as_duplicate \
             FROM (SELECT * FROM {table} WHERE id = $1 FOR UPDATE) AS job \
             WHERE job.id NOT IN (SELECT id FROM updated) \
             UNION \
             SELECT {}, false AS unique_skipped_as_duplicate FROM updated AS job",
            job_projection("job"),
            job_projection("job")
        );
        sqlx::query_as::<_, JobRecord>(AssertSqlSafe(sql))
            .bind(id)
            .bind(self.schema.as_deref())
            .bind(crate::NOTIFICATION_TOPIC_CONTROL)
            .bind(go_time_json(Timestamp::now()))
            .bind(notify)
            .fetch_optional(&mut *self.connection)
            .await?
            .map(JobRecord::into_job_row)
            .transpose()
    }

    async fn job_cancel_requested(&mut self, ids: &[i64]) -> Result<Vec<i64>, Error> {
        let table = self.schema.qualify("river_job");
        let sql = format!(
            "SELECT id FROM {table} \
             WHERE id = any($1) AND metadata ? 'cancel_attempted_at' AND state = 'running' \
             ORDER BY id"
        );
        Ok(sqlx::query_scalar(AssertSqlSafe(sql))
            .bind(ids)
            .fetch_all(&mut *self.connection)
            .await?)
    }

    async fn job_complete(
        &mut self,
        id: i64,
        expected_attempt: AttemptIdentity,
        metadata_updates: &Map<String, Value>,
    ) -> Result<JobRow, Error> {
        let table = self.schema.qualify("river_job");
        let current: Option<(String, bool)> = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT state::text, \
                 ($2::integer IS NULL OR attempt = $2) \
                 AND ($3::timestamptz IS NULL OR attempted_at IS NOT DISTINCT FROM $3) \
             FROM {table} WHERE id = $1 FOR UPDATE"
        )))
        .bind(id)
        .bind(expected_attempt.attempt)
        .bind(
            expected_attempt
                .attempted_at
                .map(jiff_sqlx::Timestamp::from),
        )
        .fetch_optional(&mut *self.connection)
        .await?;
        match current
            .as_ref()
            .map(|(state, attempt_current)| (state.as_str(), *attempt_current))
        {
            None => return Err(Error::NotFound(crate::Record::Job(id))),
            Some(("running", true)) => {}
            Some(("running", false)) => return Err(Error::JobAttemptNotCurrent),
            Some((state, _)) => {
                return Err(super::job_not_running(
                    state
                        .parse()
                        .map_err(|error| sqlx::Error::Decode(Box::new(error)))?,
                ));
            }
        }
        let sql = format!(
            "UPDATE {table} AS job SET state = 'completed', finalized_at = now(), \
             metadata = metadata || $2::jsonb \
             WHERE id = $1 AND state = 'running' \
             RETURNING {}, false AS unique_skipped_as_duplicate",
            job_projection("job")
        );
        sqlx::query_as::<_, JobRecord>(AssertSqlSafe(sql))
            .bind(id)
            .bind(Json(metadata_updates))
            .fetch_optional(&mut *self.connection)
            .await?
            .ok_or(Error::NotFound(crate::Record::Job(id)))?
            .into_job_row()
    }

    async fn job_delete(&mut self, id: i64) -> Result<JobRow, Error> {
        let table = self.schema.qualify("river_job");
        let sql = format!(
            "WITH job_to_delete AS (\
                SELECT * FROM {table} WHERE id = $1 FOR UPDATE\
             ), deleted_job AS (\
                DELETE FROM {table} USING job_to_delete \
                WHERE river_job.id = job_to_delete.id AND job_to_delete.state != 'running' \
                RETURNING river_job.*\
             ) \
             SELECT {}, false AS unique_skipped_as_duplicate FROM job_to_delete \
             WHERE id NOT IN (SELECT id FROM deleted_job) \
             UNION \
             SELECT {}, false AS unique_skipped_as_duplicate FROM deleted_job",
            job_projection("job_to_delete"),
            job_projection("deleted_job")
        );
        let row = sqlx::query(AssertSqlSafe(sql))
            .bind(id)
            .fetch_optional(&mut *self.connection)
            .await?
            .ok_or(Error::NotFound(crate::Record::Job(id)))?;
        // Checked first, as the rest of a running job's row might not decode.
        if row.try_get::<&str, _>("state")? == JobState::Running.as_str() {
            return Err(Error::JobRunning);
        }
        JobRecord::from_row(&row)?.into_job_row()
    }

    async fn job_delete_many(&mut self, filter: &JobListParams) -> Result<Vec<JobRow>, Error> {
        let table = self.schema.qualify("river_job");
        // Mirrors Go's `JobDeleteMany`: running jobs are excluded before the
        // limit applies, candidates already locked by another transaction are
        // skipped rather than waited on, and rows come back in the list order.
        let keyset = filter.keyset();
        let order = keyset.order_sql();
        let mut query = QueryBuilder::<Postgres>::new(format!(
            "WITH jobs_to_delete AS (SELECT id FROM {table} WHERE true"
        ));
        push_list_conditions(&mut query, self.schema, filter, &keyset);
        query.push(format!(" AND state != 'running' ORDER BY {order} LIMIT "));
        query.push_bind(i64::from(filter.limit));
        query.push(format!(
            " FOR UPDATE SKIP LOCKED\
             ), deleted_jobs AS (\
                DELETE FROM {table} WHERE id IN (SELECT id FROM jobs_to_delete) RETURNING *\
             ) \
             SELECT {}, false AS unique_skipped_as_duplicate FROM deleted_jobs ORDER BY {order}",
            job_projection("deleted_jobs"),
        ));
        let records = query
            .build_query_as::<JobRecord>()
            .fetch_all(&mut *self.connection)
            .await?;
        records.into_iter().map(JobRecord::into_job_row).collect()
    }

    async fn job_get(&mut self, id: i64) -> Result<Option<JobRow>, Error> {
        let table = self.schema.qualify("river_job");
        let sql = format!(
            "SELECT {}, false AS unique_skipped_as_duplicate FROM {table} AS job WHERE id = $1 LIMIT 1",
            job_projection("job")
        );
        sqlx::query_as::<_, JobRecord>(AssertSqlSafe(sql))
            .bind(id)
            .fetch_optional(&mut *self.connection)
            .await?
            .map(JobRecord::into_job_row)
            .transpose()
    }

    async fn job_insert_many(
        &mut self,
        mut jobs: Vec<InsertContext>,
    ) -> Result<Vec<InsertedJob>, Error> {
        let mode = CapabilitiesCache::load_or_detect(self.capabilities, &mut *self.connection)
            .await?
            .unique_insert_mode;
        let nonce = (mode == UniqueInsertMode::MetadataNonce)
            .then(|| UniqueNonce::mark(&mut jobs))
            .transpose()?;
        let metadata = jobs
            .iter()
            .map(|job| serde_json::to_string(&job.opts.metadata))
            .collect::<Result<Vec<_>, _>>()?;
        let records =
            sqlx::query_as::<_, JobRecord>(AssertSqlSafe(insert_many_sql(self.schema, mode)))
                .bind(column(&jobs, |job| job.encoded_args.get()))
                .bind(column(&jobs, |job| {
                    job.created_at.map(jiff_sqlx::Timestamp::from)
                }))
                .bind(column(&jobs, |job| job.kind.as_str()))
                // Like River Go's Postgres drivers, a value wider than the
                // `smallint` column is clamped rather than failing.
                .bind(column(&jobs, |job| {
                    i16::try_from(job.opts.max_attempts).unwrap_or(i16::MAX)
                }))
                .bind(metadata)
                .bind(column(&jobs, |job| job.opts.priority))
                .bind(column(&jobs, |job| job.opts.queue.as_str()))
                .bind(column(&jobs, |job| {
                    job.opts.scheduled_at.map(jiff_sqlx::Timestamp::from)
                }))
                .bind(column(&jobs, |job| job.state.as_str()))
                .bind(column(&jobs, |job| job.opts.tags.join(",")))
                .bind(column(&jobs, |job| job.unique_key.as_deref()))
                .bind(column(&jobs, |job| job.unique_states.map(i32::from)))
                .fetch_all(&mut *self.connection)
                .await?;
        records
            .into_iter()
            .map(|record| {
                let existed = record.unique_skipped_as_duplicate;
                let row = record.into_job_row()?;
                let existed = match &nonce {
                    Some(nonce) => nonce.is_missing(&row),
                    None => existed,
                };
                Ok(InsertedJob::new(row, existed))
            })
            .collect()
    }

    async fn job_list(&mut self, params: &JobListParams) -> Result<Vec<JobRow>, Error> {
        let table = self.schema.qualify("river_job");
        let keyset = params.keyset();
        let mut query = QueryBuilder::<Postgres>::new(format!(
            "SELECT {}, false AS unique_skipped_as_duplicate FROM {table} WHERE true",
            job_projection("river_job")
        ));
        push_list_conditions(&mut query, self.schema, params, &keyset);
        query.push(format!(" ORDER BY {} LIMIT ", keyset.order_sql()));
        query.push_bind(i64::from(params.limit));
        let records = query
            .build_query_as::<JobRecord>()
            .fetch_all(&mut *self.connection)
            .await?;
        records.into_iter().map(JobRecord::into_job_row).collect()
    }

    async fn job_claim(
        &mut self,
        id: i64,
        client_id: &str,
        max_attempted_by: i32,
    ) -> Result<Option<JobRow>, Error> {
        let table = self.schema.qualify("river_job");
        let sql = format!(
            "UPDATE {table} AS job SET state = 'running', attempt = job.attempt + 1, \
             attempted_at = now(), attempted_by = array_append(\
                 CASE WHEN array_length(job.attempted_by, 1) >= $3 \
                      THEN job.attempted_by[array_length(job.attempted_by, 1) + 2 - $3:] \
                      ELSE job.attempted_by END, $2) \
             WHERE id = $1 AND state = 'available' \
             RETURNING {}, false AS unique_skipped_as_duplicate",
            job_projection("job")
        );
        sqlx::query_as::<_, JobRecord>(AssertSqlSafe(sql))
            .bind(id)
            .bind(client_id)
            .bind(max_attempted_by)
            .fetch_optional(&mut *self.connection)
            .await?
            .map(JobRecord::into_job_row)
            .transpose()
    }

    async fn job_retry(&mut self, id: i64) -> Result<Option<JobRow>, Error> {
        let table = self.schema.qualify("river_job");
        let sql = format!(
            "WITH job_to_update AS (\
                SELECT * FROM {table} WHERE id = $1 FOR UPDATE\
             ), updated_job AS (\
                UPDATE {table} SET \
                    state = 'available', \
                    max_attempts = CASE WHEN river_job.attempt = river_job.max_attempts THEN river_job.max_attempts + 1 ELSE river_job.max_attempts END, \
                    finalized_at = NULL, \
                    metadata = river_job.metadata - 'cancel_attempted_at', \
                    scheduled_at = now() \
                FROM job_to_update \
                WHERE river_job.id = job_to_update.id \
                    AND job_to_update.state != 'running' \
                    AND NOT (job_to_update.state = 'available' AND job_to_update.scheduled_at < now()) \
                RETURNING river_job.*\
             ) \
             SELECT {}, false AS unique_skipped_as_duplicate FROM job_to_update \
             WHERE id NOT IN (SELECT id FROM updated_job) \
             UNION \
             SELECT {}, false AS unique_skipped_as_duplicate FROM updated_job",
            job_projection("job_to_update"),
            job_projection("updated_job")
        );
        // Like Go's `JobRetry`, a retry sends no insert notification;
        // producers find the job on their next poll.
        sqlx::query_as::<_, JobRecord>(AssertSqlSafe(sql))
            .bind(id)
            .fetch_optional(&mut *self.connection)
            .await?
            .map(JobRecord::into_job_row)
            .transpose()
    }

    async fn job_update(
        &mut self,
        id: i64,
        expected_attempt: AttemptIdentity,
        metadata: &Map<String, Value>,
    ) -> Result<Option<JobRow>, Error> {
        let table = self.schema.qualify("river_job");
        let sql = format!(
            "UPDATE {table} AS job SET metadata = metadata || $2::jsonb WHERE id = $1 \
             AND ($3::integer IS NULL OR attempt = $3) \
             AND ($4::timestamptz IS NULL OR attempted_at = $4) \
             RETURNING {}, false AS unique_skipped_as_duplicate",
            job_projection("job")
        );
        sqlx::query_as::<_, JobRecord>(AssertSqlSafe(sql))
            .bind(id)
            .bind(Json(metadata))
            .bind(expected_attempt.attempt)
            .bind(
                expected_attempt
                    .attempted_at
                    .map(jiff_sqlx::Timestamp::from),
            )
            .fetch_optional(&mut *self.connection)
            .await?
            .map(JobRecord::into_job_row)
            .transpose()
    }

    async fn notify(&mut self, topic: &str, payload: &str) -> Result<(), Error> {
        if !self.supports_listen_notify().await? {
            return Ok(());
        }
        sqlx::query(
            "SELECT pg_notify(concat(coalesce($1::text, current_schema()), '.', $2::text), $3::text)",
        )
        .bind(self.schema.as_deref())
        .bind(topic)
        .bind(payload)
        .execute(&mut *self.connection)
        .await?;
        Ok(())
    }

    async fn queue_get(&mut self, name: &str) -> Result<Option<Queue>, Error> {
        let table = self.schema.qualify("river_queue");
        sqlx::query_as::<_, QueueRecord>(AssertSqlSafe(format!(
            "SELECT {QUEUE_COLUMNS} FROM {table} WHERE name = $1"
        )))
        .bind(name)
        .fetch_optional(&mut *self.connection)
        .await?
        .map(QueueRecord::into_queue)
        .transpose()
    }

    async fn queue_list(&mut self, limit: u32) -> Result<Vec<Queue>, Error> {
        let table = self.schema.qualify("river_queue");
        sqlx::query_as::<_, QueueRecord>(AssertSqlSafe(format!(
            "SELECT {QUEUE_COLUMNS} FROM {table} ORDER BY name LIMIT $1"
        )))
        .bind(i64::from(limit))
        .fetch_all(&mut *self.connection)
        .await?
        .into_iter()
        .map(QueueRecord::into_queue)
        .collect()
    }

    async fn queue_set_paused(&mut self, name: &str, paused: bool) -> Result<u64, Error> {
        let table = self.schema.qualify("river_queue");
        let sql = if paused {
            format!(
                "UPDATE {table} SET paused_at = coalesce(paused_at, now()), \
                 updated_at = CASE WHEN paused_at IS NULL THEN now() ELSE updated_at END \
                 WHERE $1 = '*' OR name = $1"
            )
        } else {
            format!(
                "UPDATE {table} SET updated_at = CASE WHEN paused_at IS NOT NULL THEN now() ELSE updated_at END, \
                 paused_at = NULL WHERE $1 = '*' OR name = $1"
            )
        };
        Ok(sqlx::query(AssertSqlSafe(sql))
            .bind(name)
            .execute(&mut *self.connection)
            .await?
            .rows_affected())
    }

    async fn queue_touch(&mut self, name: &str) -> Result<Queue, Error> {
        let table = self.schema.qualify("river_queue");
        let sql = format!(
            "INSERT INTO {table} (name, metadata, updated_at) VALUES ($1, '{{}}'::jsonb, now()) \
             ON CONFLICT (name) DO UPDATE SET updated_at = excluded.updated_at RETURNING {QUEUE_COLUMNS}"
        );
        sqlx::query_as::<_, QueueRecord>(AssertSqlSafe(sql))
            .bind(name)
            .fetch_one(&mut *self.connection)
            .await?
            .into_queue()
    }

    async fn queue_update(
        &mut self,
        name: &str,
        metadata: Option<&Map<String, Value>>,
    ) -> Result<Option<Queue>, Error> {
        let table = self.schema.qualify("river_queue");
        let sql = format!(
            "UPDATE {table} SET metadata = CASE WHEN $2::boolean THEN $3::jsonb ELSE metadata END, \
             updated_at = now() WHERE name = $1 RETURNING {QUEUE_COLUMNS}"
        );
        sqlx::query_as::<_, QueueRecord>(AssertSqlSafe(sql))
            .bind(name)
            .bind(metadata.is_some())
            .bind(metadata.map(Json))
            .fetch_optional(&mut *self.connection)
            .await?
            .map(QueueRecord::into_queue)
            .transpose()
    }
}

/// The columns of a queue row, with its metadata's stored text.
const QUEUE_COLUMNS: &str =
    "created_at, metadata, metadata::text AS metadata_text, name, paused_at, updated_at";

#[derive(FromRow)]
struct QueueRecord {
    created_at: jiff_sqlx::Timestamp,
    metadata: Json<Value>,
    metadata_text: String,
    name: String,
    paused_at: Option<jiff_sqlx::Timestamp>,
    updated_at: jiff_sqlx::Timestamp,
}

impl QueueRecord {
    fn into_queue(self) -> Result<Queue, Error> {
        Ok(Queue {
            created_at: self.created_at.to_jiff(),
            metadata: self.metadata.0.as_object().cloned().ok_or_else(|| {
                Error::invalid_job_context(
                    "storage parameters",
                    format!("queue {:?} metadata is not an object", self.name),
                )
            })?,
            metadata_text: self.metadata_text,
            name: self.name,
            paused_at: self.paused_at.map(jiff_sqlx::Timestamp::to_jiff),
            updated_at: self.updated_at.to_jiff(),
        })
    }
}

/// Returns one value of each job, for a parameter of [`insert_many_sql`].
fn column<'jobs, T>(
    jobs: &'jobs [InsertContext],
    value: impl Fn(&'jobs InsertContext) -> T,
) -> Vec<T> {
    jobs.iter().map(value).collect()
}

/// Returns the statement that inserts a batch of jobs.
///
/// This is River Go's `JobInsertFastMany`, except that it has no `id`,
/// which River never sets, and that unset values are null.
///
/// The no-op update is intentional. `DO NOTHING` followed by a select
/// can't see a conflicting row that committed after the statement's
/// snapshot was taken. It keeps the existing kind, which may differ
/// under `exclude_kind`.
fn insert_many_sql(schema: &SchemaName, mode: UniqueInsertMode) -> String {
    format!(
        r"
        WITH raw_job_data AS (
            SELECT
                unnest($1::text[])::jsonb AS args,
                unnest($2::timestamptz[]) AS created_at,
                unnest($3::text[]) AS kind,
                unnest($4::smallint[]) AS max_attempts,
                unnest($5::text[])::jsonb AS metadata,
                unnest($6::smallint[]) AS priority,
                unnest($7::text[]) AS queue,
                unnest($8::timestamptz[]) AS scheduled_at,
                unnest($9::text[]) AS state,
                unnest($10::text[]) AS tags,
                unnest($11::bytea[]) AS unique_key,
                unnest($12::integer[]) AS unique_states
        )
        INSERT INTO {table} (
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
            coalesce(created_at, now()) AS created_at,
            kind,
            max_attempts,
            metadata,
            priority,
            queue,
            coalesce(scheduled_at, now()) AS scheduled_at,
            state::{state_type},
            string_to_array(tags, ',')::varchar(255)[],
            unique_key,
            unique_states::bit(8)
        FROM raw_job_data
        ON CONFLICT (unique_key)
            WHERE unique_key IS NOT NULL
                AND unique_states IS NOT NULL
                AND {state_function}(unique_states, state)
            DO UPDATE SET kind = river_job.kind
        RETURNING {columns}, {existed} AS unique_skipped_as_duplicate
        ",
        table = schema.qualify("river_job"),
        state_type = schema.qualify("river_job_state"),
        state_function = schema.qualify("river_job_state_in_bitmask"),
        columns = job_projection("river_job"),
        existed = mode.sql(),
    )
}

/// Pushes the conditions of a job list's filters and cursor, each preceded by
/// `AND`.
///
/// Filters that aren't used are left out. Once Postgres uses the same plan for
/// any parameters of a prepared statement, a condition like `cardinality($1) =
/// 0 OR id = any($1)` keeps it from looking up jobs with an index.
fn push_list_conditions(
    query: &mut QueryBuilder<Postgres>,
    schema: &SchemaName,
    params: &JobListParams,
    keyset: &JobListKeyset,
) {
    let state_type = schema.qualify("river_job_state");
    if !params.ids.is_empty() {
        query
            .push(" AND id = any(")
            .push_bind(&params.ids)
            .push(")");
    }
    if !params.kinds.is_empty() {
        query
            .push(" AND kind = any(")
            .push_bind(&params.kinds)
            .push(")");
    }
    if !params.priorities.is_empty() {
        query
            .push(" AND priority = any(")
            .push_bind(&params.priorities)
            .push(")");
    }
    if !params.queues.is_empty() {
        query
            .push(" AND queue = any(")
            .push_bind(&params.queues)
            .push(")");
    }
    match params.states.as_slice() {
        [] => {}
        // Like Go, equality lets Postgres use the time ordering of an index on
        // `(state, finalized_at)`, which is partial. `any` doesn't establish
        // that the state is fixed.
        [state] => {
            query
                .push(" AND state = ")
                .push_bind(state.as_str())
                .push(format!("::{state_type}"));
            if keyset.time_field == Some(JobListTimeField::Finalized) {
                query.push(" AND finalized_at IS NOT NULL");
            }
        }
        states => {
            query
                .push(" AND state = any(")
                .push_bind(
                    states
                        .iter()
                        .map(|state| state.as_str())
                        .collect::<Vec<_>>(),
                )
                .push(format!("::{state_type}[])"));
        }
    }
    if !params.tags_all.is_empty() {
        query
            .push(" AND tags @> ")
            .push_bind(&params.tags_all)
            .push("::varchar[]");
    }
    if !params.tags_any.is_empty() {
        query
            .push(" AND tags && ")
            .push_bind(&params.tags_any)
            .push("::varchar[]");
    }
    if let Some(metadata) = &params.metadata {
        query.push(" AND metadata @> ").push_bind(Json(metadata));
    }
    if let Some(after) = keyset.after_sql() {
        query.push(" AND ");
        for part in after {
            match part {
                JobListSqlPart::AfterId => {
                    query.push_bind(keyset.after_id());
                }
                JobListSqlPart::AfterTime => {
                    query.push_bind(keyset.after_time().map(jiff_sqlx::Timestamp::from));
                }
                JobListSqlPart::Sql(sql) => {
                    query.push(sql);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::JobListOrderBy;

    /// The conditions for `params`, without their leading `AND`.
    fn conditions(params: &JobListParams) -> String {
        let schema = SchemaName::new("river").unwrap();
        let mut query = QueryBuilder::<Postgres>::new("");
        push_list_conditions(&mut query, &schema, params, &params.keyset());
        query.sql().as_str().trim_start_matches(" AND ").to_owned()
    }

    /// Conditions for filters that aren't used would keep Postgres from using
    /// an index for the others in a generic plan.
    #[test]
    fn list_conditions_have_only_the_filters_in_use() {
        let params = JobListParams::default;
        assert_eq!(conditions(&params()), "");
        assert_eq!(conditions(&params().ids([1, 2])), "id = any($1)");
        assert_eq!(
            conditions(&params().kinds(["one"]).queues(["two"]).after_id(3)),
            "kind = any($1) AND queue = any($2) AND id > $3"
        );
        assert_eq!(
            conditions(&params().states([JobState::Running])),
            r#"state = $1::"river"."river_job_state""#
        );
        assert_eq!(
            conditions(&params().states([JobState::Available, JobState::Running])),
            r#"state = any($1::"river"."river_job_state"[])"#
        );
        assert_eq!(
            conditions(
                &params()
                    .states([JobState::Completed])
                    .order_by(JobListOrderBy::FinalizedAt)
            ),
            r#"state = $1::"river"."river_job_state" AND finalized_at IS NOT NULL"#
        );
    }
}
