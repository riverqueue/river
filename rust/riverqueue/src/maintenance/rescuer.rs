//! Rescues jobs stuck in `running`, a port of Go's `JobRescuer`.

use std::panic::{AssertUnwindSafe, catch_unwind};

use jiff::Timestamp;
#[cfg(feature = "postgres")]
use sqlx::AssertSqlSafe;
use sqlx::Row;
use tracing::{debug, error};

use crate::__private::{
    DatabaseConnection as PilotDatabaseConnection, RescueAction, RescueJob, RescueManyParams,
    RescueParams,
};

use crate::client::{ClientInner, next_retry_at};
#[cfg(feature = "postgres")]
use crate::client::{decode_job_row, job_projection, tolerant_row};
use crate::database::DatabasePool;
#[cfg(feature = "sqlite")]
use crate::database::sqlite;
use crate::error::panic_message;
use crate::{AttemptError, Error, JobRow, JobState, WorkerTimeout};

use super::{
    MaintenanceError, TIMEOUT_DEFAULT, batch_backoff, batch_size, maintainer::ServiceContext,
    record_batch,
};

/// Error recorded on every rescued attempt, identical to Go's.
pub(crate) const RESCUE_ERROR: &str = "Stuck job rescued by JobRescuer";

/// Rescues stuck jobs in `id` order.
///
/// Like Go, the stuck horizon is computed once per pass and paging continues
/// after the last selected ID, so a full batch of running jobs whose worker
/// timeout has not elapsed cannot livelock the rescuer. Updates only apply to
/// rows that are still `running` with `attempted_at` before the horizon, which
/// leaves jobs that completed or were claimed again after selection untouched.
pub(super) async fn run_once(context: &ServiceContext) -> Result<(), MaintenanceError> {
    let stuck_horizon = Timestamp::now()
        - jiff::SignedDuration::try_from(context.inner.maintenance.effective_rescue_after())
            .map_err(|error| Error::configuration_context("maintenance", error.to_string()))?;
    let mut after_id = 0_i64;
    loop {
        let limit = batch_size(&context.breakers.rescuer);
        let result = rescue_batch(context, after_id, limit, stuck_horizon).await;
        record_batch(&context.breakers.rescuer, &result);
        let batch = result?;
        if let Some(last_id) = batch.last_id {
            after_id = last_id;
        }
        if i64::try_from(batch.selected).unwrap_or(i64::MAX) < limit {
            return Ok(());
        }
        batch_backoff(&context.cancel).await?;
    }
}

struct Batch {
    last_id: Option<i64>,
    selected: usize,
}

impl Batch {
    /// Describes the selected rows, including any that can't be decoded, so
    /// one of those doesn't make a full batch look like the last one.
    fn of<R>(records: &[R]) -> Result<Self, sqlx::Error>
    where
        R: Row,
        for<'a> &'a str: sqlx::ColumnIndex<R>,
        for<'a> i64: sqlx::Decode<'a, R::Database> + sqlx::Type<R::Database>,
    {
        Ok(Self {
            last_id: records
                .last()
                .map(|record| record.try_get("id"))
                .transpose()?,
            selected: records.len(),
        })
    }
}

async fn rescue_batch(
    context: &ServiceContext,
    after_id: i64,
    limit: i64,
    stuck_horizon: Timestamp,
) -> Result<Batch, MaintenanceError> {
    match context.inner.database.pool() {
        #[cfg(feature = "sqlite")]
        DatabasePool::Sqlite(pool) => {
            super::sqlite_cancellable(
                &context.cancel,
                TIMEOUT_DEFAULT,
                rescue_batch_sqlite(&context.inner, pool, after_id, limit, stuck_horizon),
            )
            .await
        }
        #[cfg(feature = "postgres")]
        DatabasePool::Postgres(pool) => {
            rescue_batch_postgres(context, pool, after_id, limit, stuck_horizon).await
        }
    }
}

fn rescue_params(
    inner: &ClientInner,
    after_id: i64,
    limit: i64,
    stuck_horizon: Timestamp,
) -> RescueParams {
    RescueParams {
        after_id,
        database: inner.pilot_database_config(),
        maximum: limit,
        rescue_after: inner.maintenance.effective_rescue_after(),
        stuck_horizon,
        timeout: TIMEOUT_DEFAULT,
    }
}

/// Decides what OSS writes for each selected job, skipping jobs whose worker
/// timeout has not elapsed yet.
fn rescue_jobs(
    inner: &ClientInner,
    rows: &[JobRow],
    now: Timestamp,
) -> Result<Vec<RescueJob>, Error> {
    let mut jobs = Vec::with_capacity(rows.len());
    for row in rows {
        let Some((state, finalized_at, scheduled_at)) = decide(inner, row, now) else {
            continue;
        };
        let attempt_error = serde_json::to_value(AttemptError {
            at: now,
            attempt: row.attempt.max(0),
            error: RESCUE_ERROR.to_owned(),
            trace: String::new(),
        })?;
        jobs.push(RescueJob {
            attempt_error,
            finalized_at,
            id: row.id,
            scheduled_at,
            state,
        });
    }
    Ok(jobs)
}

type Decision = Option<(JobState, Option<Timestamp>, Timestamp)>;

/// Go's `makeRetryDecision`, preceded by its cancellation check.
fn decide(inner: &ClientInner, row: &JobRow, now: Timestamp) -> Decision {
    if cancel_attempted(row.metadata.get_raw("cancel_attempted_at")) {
        return Some((JobState::Cancelled, Some(now), row.scheduled_at));
    }
    if !inner.workers.contains_kind(&row.kind) {
        error!(
            job_id = row.id,
            job_kind = row.kind,
            "River rescuer discarding a stuck job of an unhandled kind"
        );
        return Some((JobState::Discarded, Some(now), row.scheduled_at));
    }
    let retry_or_discard = |worker_override| {
        if row.attempt < row.max_attempts.max(0) {
            // Retry policies get the error the rescue records as the
            // attempt's error. As in Go, whose policy sees the job before the
            // rescue appends that error, the row's `errors` don't include it
            // yet.
            let rescued_error = crate::WorkError::new(RESCUE_ERROR);
            let next_retry_at = next_retry_at(inner, row, &rescued_error, now, worker_override);
            (JobState::Retryable, None, next_retry_at)
        } else {
            (JobState::Discarded, Some(now), row.scheduled_at)
        }
    };

    // A worker that cannot evaluate the job, for example because its args no
    // longer decode, is retried with the client policy like Go's unmarshal
    // failure path, without consulting the worker timeout.
    let worker_timeout = catch_unwind(AssertUnwindSafe(|| inner.workers.timeout(row)));
    let timeout = match worker_timeout {
        Ok(Ok(WorkerTimeout::After(timeout))) => Some(timeout),
        Ok(Ok(WorkerTimeout::ClientDefault)) => inner.job_timeout,
        Ok(Ok(WorkerTimeout::Disabled)) => None,
        Ok(Err(timeout_error)) => {
            debug!(error = %timeout_error, job_id = row.id, "River rescuer could not evaluate a stuck job");
            return Some(retry_or_discard(false));
        }
        Err(panic) => {
            error!(
                error = panic_message(&panic),
                job_id = row.id,
                job_kind = row.kind,
                "Worker timeout panicked for a stuck job; using the client's timeout"
            );
            inner.job_timeout
        }
    };
    // A disabled timeout means the job may legitimately run forever.
    let timeout = timeout?;
    let elapsed: std::time::Duration = row
        .attempted_at
        .and_then(|attempted_at| now.duration_since(attempted_at).try_into().ok())
        .unwrap_or_default();
    if !timeout.is_zero() && elapsed < timeout {
        return None;
    }
    Some(retry_or_discard(true))
}

/// Go decodes `cancel_attempted_at` as a `time.Time` and cancels only when it
/// is a non-zero timestamp; absent, null, or unparsable values do not cancel.
fn cancel_attempted(value: Option<&serde_json::value::RawValue>) -> bool {
    let go_zero_time = "0001-01-01T00:00:00Z"
        .parse::<Timestamp>()
        .expect("Go zero time is valid");
    value
        .and_then(|raw| serde_json::from_str::<String>(raw.get()).ok())
        .and_then(|value| {
            // Preserve Chrono's acceptance of lowercase designators and a
            // space separator, but exclude newly accepted Temporal zone
            // annotations and offsets other than Z or ±hh:mm.
            let offset = value.get(value.len().saturating_sub(6)..)?;
            let valid_offset = value.ends_with(['Z', 'z'])
                || (offset.starts_with(['+', '-']) && offset.as_bytes().get(3) == Some(&b':'));
            if !valid_offset {
                return None;
            }
            value.parse::<Timestamp>().ok()
        })
        .is_some_and(|time| time != go_zero_time)
}

#[cfg(feature = "postgres")]
#[expect(
    clippy::too_many_lines,
    reason = "selection, extension interception, and the guarded update share one transaction"
)]
async fn rescue_batch_postgres(
    context: &ServiceContext,
    pool: &sqlx::PgPool,
    after_id: i64,
    limit: i64,
    stuck_horizon: Timestamp,
) -> Result<Batch, MaintenanceError> {
    use super::postgres::{MaintenanceTransaction, cancellable};

    let inner = &context.inner;
    let table = inner.schema.qualify("river_job");
    let mut transaction =
        MaintenanceTransaction::begin(pool, &context.cancel, TIMEOUT_DEFAULT).await?;
    let backend_pid = transaction.backend_pid;

    let selected_ids = if inner.pilot.intercepts_rescue() {
        inner
            .pilot
            .select_rescue_job_ids(
                PilotDatabaseConnection::Postgres(&mut transaction.transaction),
                &rescue_params(inner, after_id, limit, stuck_horizon),
            )
            .await
            .map_err(|source| Error::Extension {
                phase: crate::ExtensionPhase::AddOn {
                    operation: "rescue selection",
                },
                source,
            })?
    } else {
        None
    };
    // Like Go's `JobGetStuck`, selection takes no row locks; the guarded
    // update below is what keeps a stale selection from rescuing a job.
    let records = match selected_ids {
        Some(ids) => {
            cancellable(
                pool,
                backend_pid,
                &context.cancel,
                TIMEOUT_DEFAULT,
                sqlx::query(AssertSqlSafe(format!(
                    "SELECT {}, false AS unique_skipped_as_duplicate FROM {table} AS job \
                     WHERE id = ANY($1::bigint[]) ORDER BY id",
                    job_projection("job")
                )))
                .bind(ids)
                .fetch_all(&mut *transaction.transaction),
            )
            .await?
        }
        None => {
            cancellable(
                pool,
                backend_pid,
                &context.cancel,
                TIMEOUT_DEFAULT,
                sqlx::query(AssertSqlSafe(format!(
                    "SELECT {}, false AS unique_skipped_as_duplicate FROM {table} AS job \
                     WHERE state = 'running' AND id > $1 AND attempted_at < $2 \
                     ORDER BY id LIMIT $3",
                    job_projection("job")
                )))
                .bind(after_id)
                .bind(jiff_sqlx::Timestamp::from(stuck_horizon))
                .bind(limit)
                .fetch_all(&mut *transaction.transaction),
            )
            .await?
        }
    };
    let batch = Batch::of(&records)?;
    // Like River Go's `JobGetStuck`, a row that can't be fully decoded is
    // still returned with its undecodable fields left empty, so a job
    // stranded by such a row can be rescued.
    let rows = records
        .iter()
        .filter_map(|record| tolerant_row(decode_job_row(record)))
        .collect::<Vec<_>>();
    let jobs = rescue_jobs(inner, &rows, Timestamp::now())?;
    if jobs.is_empty() {
        transaction.commit(pool, &context.cancel).await?;
        return Ok(batch);
    }

    let params = RescueManyParams {
        database: inner.pilot_database_config(),
        jobs,
        stuck_horizon,
    };
    let action = if inner.pilot.intercepts_rescue() {
        inner
            .pilot
            .rescue_jobs(
                PilotDatabaseConnection::Postgres(&mut transaction.transaction),
                &params,
            )
            .await
            .map_err(|source| Error::Extension {
                phase: crate::ExtensionPhase::AddOn {
                    operation: "rescue",
                },
                source,
            })?
    } else {
        RescueAction::Continue
    };
    if action == RescueAction::Continue {
        let state_type = inner.schema.qualify("river_job_state");
        let rescue_count = crate::METADATA_KEY_RESCUE_COUNT;
        cancellable(
            pool,
            backend_pid,
            &context.cancel,
            TIMEOUT_DEFAULT,
            sqlx::query(AssertSqlSafe(format!(
                "UPDATE {table} AS job SET \
                    errors = array_append(job.errors, updated_job.error), \
                    finalized_at = updated_job.finalized_at, \
                    scheduled_at = updated_job.scheduled_at, \
                    metadata = job.metadata || jsonb_build_object('{rescue_count}', \
                        coalesce(CASE WHEN jsonb_typeof(job.metadata -> '{rescue_count}') = 'number' \
                            AND job.metadata ->> '{rescue_count}' ~ '^[0-9]{{1,9}}$' \
                            THEN (job.metadata ->> '{rescue_count}')::int END, 0) + 1), \
                    state = updated_job.state \
                 FROM (\
                    SELECT unnest($1::bigint[]) AS id, unnest($2::text[])::jsonb AS error, \
                        unnest($3::timestamptz[]) AS finalized_at, \
                        unnest($4::timestamptz[]) AS scheduled_at, \
                        unnest($5::text[])::{state_type} AS state\
                 ) AS updated_job \
                 WHERE job.id = updated_job.id AND job.state = 'running' \
                   AND job.attempted_at < $6"
            )))
            .bind(params.jobs.iter().map(|job| job.id).collect::<Vec<_>>())
            .bind(
                params
                    .jobs
                    .iter()
                    .map(|job| job.attempt_error.to_string())
                    .collect::<Vec<_>>(),
            )
            .bind(
                params
                    .jobs
                    .iter()
                    .map(|job| job.finalized_at.map(jiff_sqlx::Timestamp::from))
                    .collect::<Vec<_>>(),
            )
            .bind(
                params
                    .jobs
                    .iter()
                    .map(|job| jiff_sqlx::Timestamp::from(job.scheduled_at))
                    .collect::<Vec<_>>(),
            )
            .bind(
                params
                    .jobs
                    .iter()
                    .map(|job| job.state.as_str())
                    .collect::<Vec<_>>(),
            )
            .bind(jiff_sqlx::Timestamp::from(stuck_horizon))
            .execute(&mut *transaction.transaction),
        )
        .await?;
    }
    transaction.commit(pool, &context.cancel).await?;
    Ok(batch)
}

#[cfg(feature = "sqlite")]
async fn rescue_batch_sqlite(
    inner: &ClientInner,
    pool: &sqlx::SqlitePool,
    after_id: i64,
    limit: i64,
    stuck_horizon: Timestamp,
) -> Result<Batch, MaintenanceError> {
    let mut transaction = crate::database::begin_sqlite_write(pool).await?;
    let selected_ids = if inner.pilot.intercepts_rescue() {
        inner
            .pilot
            .select_rescue_job_ids(
                PilotDatabaseConnection::Sqlite(&mut transaction),
                &rescue_params(inner, after_id, limit, stuck_horizon),
            )
            .await
            .map_err(|source| Error::Extension {
                phase: crate::ExtensionPhase::AddOn {
                    operation: "rescue selection",
                },
                source,
            })?
    } else {
        None
    };
    let records = match selected_ids {
        Some(ids) => sqlite::jobs_by_ids(&mut transaction, &ids).await?,
        None => {
            sqlite::stuck_jobs(
                &mut transaction,
                after_id,
                stuck_horizon,
                i32::try_from(limit).unwrap_or(i32::MAX),
            )
            .await?
        }
    };
    let batch = Batch::of(&records)?;
    let rows = sqlite::tolerant_rows(&records);
    let jobs = rescue_jobs(inner, &rows, Timestamp::now())?;
    if !jobs.is_empty() {
        let params = RescueManyParams {
            database: inner.pilot_database_config(),
            jobs,
            stuck_horizon,
        };
        let action = if inner.pilot.intercepts_rescue() {
            inner
                .pilot
                .rescue_jobs(PilotDatabaseConnection::Sqlite(&mut transaction), &params)
                .await
                .map_err(|source| Error::Extension {
                    phase: crate::ExtensionPhase::AddOn {
                        operation: "rescue",
                    },
                    source,
                })?
        } else {
            RescueAction::Continue
        };
        if action == RescueAction::Continue {
            for job in &params.jobs {
                let state = job.state;
                let error: AttemptError =
                    serde_json::from_value(job.attempt_error.clone()).map_err(Error::from)?;
                sqlite::rescue(
                    &mut transaction,
                    &sqlite::RescueJob {
                        error: &error,
                        finalized_at: job.finalized_at,
                        id: job.id,
                        scheduled_at: job.scheduled_at,
                        state,
                        stuck_horizon,
                    },
                )
                .await?;
            }
        }
    }
    transaction.commit().await?;
    Ok(batch)
}

#[cfg(test)]
mod unit_tests {
    use serde_json::json;

    use super::cancel_attempted;

    #[test]
    fn cancel_attempted_requires_a_non_zero_timestamp_like_go() {
        let cancel = |value: Option<serde_json::Value>| {
            let raw = value.map(|value| serde_json::value::to_raw_value(&value).unwrap());
            cancel_attempted(raw.as_deref())
        };
        assert!(cancel(Some(json!("2026-01-02T03:04:05Z"))));
        assert!(cancel(Some(json!("2026-01-02T03:04:05.123456+00:00"))));
        // These forms were already accepted before the Jiff migration.
        assert!(cancel(Some(json!("2026-01-02t03:04:05z"))));
        assert!(cancel(Some(json!("2026-01-02 03:04:05Z"))));
        assert!(!cancel(None));
        assert!(!cancel(Some(json!(null))));
        assert!(!cancel(Some(json!("0001-01-01T00:00:00Z"))));
        assert!(!cancel(Some(json!("not a time"))));
        assert!(!cancel(Some(json!(true))));
        for text in [
            "2026-01-02T03:04:05+00:00[America/New_York]",
            "2026-01-02T03:04:05+00:00:30",
            "2026-01-02T03:04:05+00",
            "2026-01-02T03:04:05+0000",
        ] {
            assert!(!cancel(Some(json!(text))), "{text}");
        }
    }
}

/// Workers and a retry policy whose decisions about a stuck job fail.
#[cfg(all(test, any(feature = "sqlite", river_postgres_tests)))]
pub(super) mod failing_policies {
    use std::{convert::Infallible, time::Duration};

    use jiff::Timestamp;
    use serde::{Deserialize, Serialize};

    use crate::{
        Job, JobArgs, JobRow, RetryPolicy, WorkContext, WorkError, WorkOutcome, Worker,
        WorkerTimeout, Workers,
    };

    pub(crate) const FAILING_KINDS: [&str; 4] = [
        "never_retry",
        "panicking_client_policy",
        "panicking_retry",
        "panicking_timeout",
    ];

    /// Arguments of each kind, as one worker can have only one.
    macro_rules! failing_worker {
        ($args:ident, $kind:literal, $worker:ident, $retry:expr, $timeout:expr) => {
            #[derive(Clone, Debug, Deserialize, JobArgs, Serialize)]
            #[river(kind = $kind)]
            struct $args {}

            struct $worker;

            impl Worker<$args> for $worker {
                type Error = Infallible;

                fn next_retry(
                    &self,
                    _job: &Job<$args>,
                    _error: &WorkError,
                    _now: Timestamp,
                ) -> Option<Duration> {
                    $retry
                }

                fn timeout(&self, _job: &Job<$args>) -> WorkerTimeout {
                    $timeout
                }

                fn work(
                    &self,
                    _context: WorkContext,
                    _job: Job<$args>,
                ) -> impl Future<Output = Result<WorkOutcome, Self::Error>> + Send {
                    std::future::ready(Ok(WorkOutcome::Complete))
                }
            }
        };
    }

    failing_worker!(
        NeverArgs,
        "never_retry",
        NeverWorker,
        Some(Duration::MAX),
        WorkerTimeout::ClientDefault
    );
    failing_worker!(
        ClientPolicyArgs,
        "panicking_client_policy",
        ClientPolicyWorker,
        None,
        WorkerTimeout::ClientDefault
    );
    failing_worker!(
        RetryArgs,
        "panicking_retry",
        RetryWorker,
        panic!("worker retry"),
        WorkerTimeout::ClientDefault
    );
    failing_worker!(
        TimeoutArgs,
        "panicking_timeout",
        TimeoutWorker,
        Some(Duration::from_secs(1)),
        panic!("worker timeout")
    );

    pub(crate) fn failing_workers() -> Workers {
        let mut workers = Workers::new();
        workers.add(NeverWorker).unwrap();
        workers.add(ClientPolicyWorker).unwrap();
        workers.add(RetryWorker).unwrap();
        workers.add(TimeoutWorker).unwrap();
        workers
    }

    pub(crate) struct PanickingRetryPolicy;

    impl RetryPolicy for PanickingRetryPolicy {
        fn next_retry(&self, _job: &JobRow, _error: &WorkError, _now: Timestamp) -> Duration {
            panic!("client retry policy")
        }
    }
}

#[cfg(all(test, feature = "sqlite"))]
mod sqlite_tests {
    use std::sync::Arc;

    use riverqueue_migrate::SqliteMigrator;
    use sqlx::{SqlitePool, sqlite::SqlitePoolOptions};
    use tokio_util::sync::CancellationToken;

    use super::{
        super::{BatchSizes, Breakers},
        failing_policies::{FAILING_KINDS, PanickingRetryPolicy, failing_workers},
        run_once,
    };
    use crate::{Client, maintenance::maintainer::ServiceContext};

    async fn setup() -> SqlitePool {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        SqliteMigrator::new(pool.clone())
            .migrate_up()
            .await
            .unwrap();
        pool
    }

    async fn insert_stuck(pool: &SqlitePool, kind: &str, metadata: &str, scheduled_at: &str) {
        sqlx::query(
            "INSERT INTO river_job (args, attempt, attempted_at, kind, max_attempts, metadata, \
                scheduled_at, state) \
             VALUES (jsonb('{}'), 1, datetime('now', '-3 hours', 'subsec'), ?, 25, ?, ?, 'running')",
        )
        .bind(kind)
        .bind(metadata)
        .bind(scheduled_at)
        .execute(pool)
        .await
        .unwrap();
    }

    async fn run(pool: &SqlitePool, batch: i64) -> Vec<String> {
        let client = Client::builder(pool.clone())
            .workers(failing_workers())
            .retry_policy(PanickingRetryPolicy)
            .build()
            .unwrap();
        run_once(&ServiceContext {
            breakers: Arc::new(Breakers::new(BatchSizes {
                default: batch,
                reduced: 1,
            })),
            cancel: CancellationToken::new(),
            inner: Arc::clone(&client.inner),
        })
        .await
        .unwrap();
        // The jobs are due to be retried after about a second, except for those whose
        // worker returns the longest delay.
        let unexpected: Vec<String> = sqlx::query_scalar(
            "SELECT kind || ' at ' || scheduled_at FROM river_job \
             WHERE state = 'retryable' \
                 AND CASE WHEN kind = 'never_retry' \
                     THEN scheduled_at <> '9999-12-30 22:00:00.999' \
                     ELSE scheduled_at > datetime('now', '+2 seconds', 'subsec') END",
        )
        .fetch_all(pool)
        .await
        .unwrap();
        assert!(unexpected.is_empty(), "retried {unexpected:?}");
        sqlx::query_scalar("SELECT state FROM river_job ORDER BY id")
            .fetch_all(pool)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn rescuer_survives_failing_retry_policies_and_timeouts() {
        let pool = setup().await;
        for kind in FAILING_KINDS {
            insert_stuck(&pool, kind, "{}", "2026-01-02 03:04:05.000").await;
        }
        assert_eq!(run(&pool, 100).await, ["retryable"; 4]);
    }

    #[tokio::test]
    async fn rescuer_continues_past_malformed_and_unreadable_jobs() {
        let pool = setup().await;
        let time = "2026-01-02 03:04:05.000";
        insert_stuck(&pool, "never_retry", "{}", "not a time").await;
        for metadata in [
            "not json",
            "[1]",
            r#"{"cancel_attempted_at": "not a time", "river:rescue_count": 1e20}"#,
        ] {
            insert_stuck(&pool, "never_retry", metadata, time).await;
        }
        // The unreadable job fills the first batch.
        assert_eq!(
            run(&pool, 1).await,
            ["running", "retryable", "retryable", "retryable"]
        );
    }
}
