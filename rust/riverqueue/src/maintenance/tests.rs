//! Postgres tests of individual maintenance services, ported from Go's
//! `internal/maintenance` and `internal/leadership` suites. Each test uses its
//! own freshly migrated schema and fails when `RIVER_RUST_DATABASE_URL` is
//! unset.

use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use sqlx::{AssertSqlSafe, PgPool, postgres::PgPoolOptions};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::__private::{
    DatabaseConnection, JobDeleteBeforeContext, JobDeleteBeforeNext, JobUpdatedParams, Pilot,
    PilotError, RescueAction, RescueManyParams,
};
use riverqueue_migrate::PostgresMigrator;

use super::{
    BatchSizes, Breakers, cleaner,
    elector::{DatabaseLeaderStore, Elector, ElectorEvent},
    maintainer::ServiceContext,
    rescuer,
    rescuer::failing_policies::{FAILING_KINDS, PanickingRetryPolicy, failing_workers},
    scheduler,
};
use crate::{
    Client, Job, JobArgs, JobState, MaintenanceConfig, QueueConfig, SchemaName, UniqueOpts,
    WorkContext, WorkOutcome, Worker, WorkerTimeout, Workers,
    database::{PostgresDatabase, ReindexConfig},
};

#[derive(Clone, Debug, Deserialize, JobArgs, Serialize)]
#[river(kind = "maintenance_no_timeout")]
struct NoTimeoutArgs {}

struct NoTimeoutWorker;

impl Worker<NoTimeoutArgs> for NoTimeoutWorker {
    type Error = Infallible;

    fn work(
        &self,
        _context: WorkContext,
        _job: Job<NoTimeoutArgs>,
    ) -> impl Future<Output = Result<WorkOutcome, Self::Error>> + Send {
        std::future::ready(Ok(WorkOutcome::Complete))
    }

    fn timeout(&self, _job: &Job<NoTimeoutArgs>) -> WorkerTimeout {
        WorkerTimeout::Disabled
    }
}

#[derive(Clone, Debug, Deserialize, JobArgs, Serialize)]
#[river(kind = "maintenance_short_timeout")]
struct ShortTimeoutArgs {}

struct ShortTimeoutWorker;

impl Worker<ShortTimeoutArgs> for ShortTimeoutWorker {
    type Error = Infallible;

    fn work(
        &self,
        _context: WorkContext,
        _job: Job<ShortTimeoutArgs>,
    ) -> impl Future<Output = Result<WorkOutcome, Self::Error>> + Send {
        std::future::ready(Ok(WorkOutcome::Complete))
    }

    fn timeout(&self, _job: &Job<ShortTimeoutArgs>) -> WorkerTimeout {
        WorkerTimeout::After(Duration::from_millis(1))
    }
}

fn workers() -> Workers {
    let mut workers = Workers::new();
    workers.add::<NoTimeoutArgs, _>(NoTimeoutWorker).unwrap();
    workers
        .add::<ShortTimeoutArgs, _>(ShortTimeoutWorker)
        .unwrap();
    workers
}

/// A migrated schema owned by one test.
struct TestDatabase {
    pool: PgPool,
    schema: SchemaName,
    name: String,
}

impl TestDatabase {
    async fn new(prefix: &str) -> Self {
        static NONCE: AtomicUsize = AtomicUsize::new(0);
        let url = std::env::var("RIVER_RUST_DATABASE_URL")
            .expect("RIVER_RUST_DATABASE_URL must point at a disposable test database");
        let pool = PgPoolOptions::new()
            .max_connections(16)
            .connect(&url)
            .await
            .expect("connect to RIVER_RUST_DATABASE_URL");
        let mut name = format!(
            "{prefix}_{:x}_{:x}_{:x}",
            std::process::id(),
            NONCE.fetch_add(1, Ordering::Relaxed),
            Timestamp::now().subsec_nanosecond()
        );
        name.truncate(riverqueue_migrate::SCHEMA_MAX_LEN);
        sqlx::raw_sql(AssertSqlSafe(format!("CREATE SCHEMA \"{name}\"")))
            .execute(&pool)
            .await
            .unwrap();
        let schema = SchemaName::new(name.clone()).unwrap();
        PostgresMigrator::new(pool.clone())
            .with_schema(schema.clone())
            .migrate_up()
            .await
            .unwrap();
        Self { pool, schema, name }
    }

    fn table(&self, table: &str) -> String {
        self.schema.qualify(table)
    }

    fn client(&self) -> crate::ClientBuilder {
        Client::builder(
            PostgresDatabase::new(self.pool.clone())
                .with_schema(self.schema.clone())
                .with_reindex(ReindexConfig::default().with_index_names([] as [&str; 0])),
        )
        .workers(workers())
    }

    /// Inserts a raw job row and returns its ID.
    async fn insert_job(&self, job: RawJob<'_>) -> i64 {
        sqlx::query_scalar(AssertSqlSafe(format!(
            "INSERT INTO {} (args, attempt, attempted_at, finalized_at, kind, max_attempts, \
                metadata, queue, scheduled_at, state, unique_key, unique_states) \
             VALUES ('{{}}', $1, $2, $3, $4, $5, $6, $7, coalesce($8, now()), $9::text::{}, $10, \
                CASE WHEN $10 IS NULL THEN NULL ELSE $11::int::bit(8) END) RETURNING id",
            self.table("river_job"),
            self.schema.qualify("river_job_state"),
        )))
        .bind(job.attempt)
        .bind(job.attempted_at.map(jiff_sqlx::Timestamp::from))
        .bind(job.finalized_at.map(jiff_sqlx::Timestamp::from))
        .bind(job.kind)
        .bind(job.max_attempts)
        .bind(sqlx::types::Json(job.metadata))
        .bind(job.queue)
        .bind(job.scheduled_at.map(jiff_sqlx::Timestamp::from))
        .bind(job.state)
        .bind(job.unique_key)
        .bind(job.unique_states)
        .fetch_one(&self.pool)
        .await
        .unwrap()
    }

    async fn job(&self, id: i64) -> Option<(String, i32, serde_json::Value)> {
        sqlx::query_as(AssertSqlSafe(format!(
            "SELECT state::text, coalesce(array_length(errors, 1), 0), metadata FROM {} WHERE id = $1",
            self.table("river_job")
        )))
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .unwrap()
    }

    async fn state(&self, id: i64) -> Option<String> {
        self.job(id).await.map(|(state, _, _)| state)
    }

    async fn scheduled_at(&self, id: i64) -> Timestamp {
        sqlx::query_scalar::<_, jiff_sqlx::Timestamp>(AssertSqlSafe(format!(
            "SELECT scheduled_at FROM {} WHERE id = $1",
            self.table("river_job")
        )))
        .bind(id)
        .fetch_one(&self.pool)
        .await
        .unwrap()
        .to_jiff()
    }

    async fn cleanup(self) {
        sqlx::raw_sql(AssertSqlSafe(format!(
            "DROP SCHEMA \"{}\" CASCADE",
            self.name
        )))
        .execute(&self.pool)
        .await
        .unwrap();
        self.pool.close().await;
    }
}

struct RawJob<'a> {
    attempt: i16,
    attempted_at: Option<Timestamp>,
    finalized_at: Option<Timestamp>,
    kind: &'a str,
    max_attempts: i16,
    metadata: serde_json::Value,
    queue: &'a str,
    scheduled_at: Option<Timestamp>,
    state: &'a str,
    unique_key: Option<Vec<u8>>,
    /// Unique-state bitmask; defaults to every state when a key is set.
    unique_states: i32,
}

impl Default for RawJob<'_> {
    fn default() -> Self {
        Self {
            attempt: 0,
            attempted_at: None,
            finalized_at: None,
            kind: NoTimeoutArgs::KIND,
            max_attempts: 25,
            metadata: serde_json::json!({}),
            queue: "default",
            scheduled_at: None,
            state: "available",
            unique_key: None,
            unique_states: 0xFF,
        }
    }
}

fn hours_ago(hours: i64) -> Timestamp {
    Timestamp::now() - jiff::SignedDuration::from_hours(hours)
}

fn stuck(kind: &str) -> RawJob<'_> {
    RawJob {
        attempt: 1,
        attempted_at: Some(hours_ago(3)),
        kind,
        state: "running",
        ..RawJob::default()
    }
}

fn context(client: &Client, batch: i64) -> ServiceContext {
    ServiceContext {
        breakers: Arc::new(Breakers::new(BatchSizes {
            default: batch,
            reduced: 1,
        })),
        cancel: CancellationToken::new(),
        inner: Arc::clone(&client.inner),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn rescuer_rescues_past_full_batch_of_jobs_with_no_timeout() {
    let database = TestDatabase::new("rmt_rescue_batch").await;
    let client = database.client().build().unwrap();

    // A full batch of stuck jobs whose timeout is disabled must not stop the
    // rescuer from reaching later eligible jobs (Go
    // `RescuesPastFullBatchOfJobsWithNoTimeout`).
    let mut ignored = Vec::new();
    for _ in 0..6 {
        ignored.push(database.insert_job(stuck(NoTimeoutArgs::KIND)).await);
    }
    let eligible = database.insert_job(stuck(ShortTimeoutArgs::KIND)).await;

    tokio::time::timeout(
        Duration::from_secs(20),
        rescuer::run_once(&context(&client, 3)),
    )
    .await
    .expect("rescuer must not livelock on a full batch of ignored jobs")
    .unwrap();

    assert_eq!(database.state(eligible).await.as_deref(), Some("retryable"));
    for id in ignored {
        let (state, errors, metadata) = database.job(id).await.unwrap();
        assert_eq!(state, "running");
        assert_eq!(errors, 0);
        assert!(metadata.get("river:rescue_count").is_none());
    }
    database.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rescuer_rescues_undecodable_stuck_jobs() {
    let database = TestDatabase::new("rmt_rescue_undecodable").await;
    let client = database.client().build().unwrap();

    // Like River Go's `JobGetStuck`, a stuck job whose row can't be fully
    // decoded is still read, so neither it nor the jobs read with it are
    // stranded.
    let undecodable = database
        .insert_job(RawJob {
            metadata: serde_json::json!([1]),
            ..stuck(ShortTimeoutArgs::KIND)
        })
        .await;
    let decodable = database.insert_job(stuck(ShortTimeoutArgs::KIND)).await;

    rescuer::run_once(&context(&client, 100)).await.unwrap();

    for id in [undecodable, decodable] {
        let (state, errors, _) = database.job(id).await.unwrap();
        assert_eq!((state.as_str(), errors), ("retryable", 1), "job {id}");
    }
    database.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rescuer_ignores_malformed_rescue_counts() {
    let database = TestDatabase::new("rmt_rescue_count").await;
    let client = database.client().build().unwrap();
    let mut jobs = Vec::new();
    for (count, expected) in [
        ("1.5", 1),
        ("1e20", 1),
        ("-1", 1),
        ("\"3\"", 1),
        ("null", 1),
        ("12", 13),
    ] {
        let count: serde_json::Value = serde_json::from_str(count).unwrap();
        let id = database
            .insert_job(RawJob {
                metadata: serde_json::json!({
                    "cancel_attempted_at": "not a time",
                    "river:rescue_count": count,
                }),
                ..stuck(ShortTimeoutArgs::KIND)
            })
            .await;
        jobs.push((id, expected));
    }

    rescuer::run_once(&context(&client, 100)).await.unwrap();

    for (id, expected) in jobs {
        let (state, _, metadata) = database.job(id).await.unwrap();
        assert_eq!(state, "retryable", "job {id}");
        assert_eq!(metadata["river:rescue_count"], expected, "job {id}");
    }
    database.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rescuer_continues_past_unreadable_jobs() {
    let database = TestDatabase::new("rmt_rescue_unreadable").await;
    let client = database.client().build().unwrap();
    let unreadable = database.insert_job(stuck(ShortTimeoutArgs::KIND)).await;
    sqlx::query(AssertSqlSafe(format!(
        "UPDATE {} SET scheduled_at = 'infinity' WHERE id = $1",
        database.table("river_job")
    )))
    .bind(unreadable)
    .execute(&database.pool)
    .await
    .unwrap();
    let readable = database.insert_job(stuck(ShortTimeoutArgs::KIND)).await;

    // The unreadable job fills the first batch.
    rescuer::run_once(&context(&client, 1)).await.unwrap();

    assert_eq!(database.state(unreadable).await.unwrap(), "running");
    assert_eq!(database.state(readable).await.unwrap(), "retryable");
    database.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rescuer_survives_failing_retry_policies_and_timeouts() {
    let database = TestDatabase::new("rmt_rescue_policy").await;
    let client = database
        .client()
        .workers(failing_workers())
        .retry_policy(PanickingRetryPolicy)
        .build()
        .unwrap();
    let mut jobs = Vec::new();
    for kind in FAILING_KINDS {
        jobs.push((kind, database.insert_job(stuck(kind)).await));
    }

    rescuer::run_once(&context(&client, 100)).await.unwrap();

    for (kind, id) in jobs {
        assert_eq!(database.state(id).await.unwrap(), "retryable", "job {id}");
        let scheduled_at = database.scheduled_at(id).await;
        if kind == "never_retry" {
            assert_eq!(scheduled_at.as_second(), Timestamp::MAX.as_second());
            continue;
        }
        // The default policy waits about a second after the first error.
        let delay = scheduled_at.duration_since(Timestamp::now());
        assert!(delay.as_secs() <= 1, "job {id} is retried in {delay:?}");
    }
    database.cleanup().await;
}

/// Mutates selected jobs inside the rescue transaction to simulate workers
/// that finish or re-claim jobs after selection, then lets OSS continue.
struct StaleSnapshotPilot {
    completed: Arc<std::sync::Mutex<Vec<i64>>>,
    handled: bool,
    reclaimed: Arc<std::sync::Mutex<Vec<i64>>>,
    schema: SchemaName,
}

#[async_trait]
impl Pilot for StaleSnapshotPilot {
    fn intercepts_rescue(&self) -> bool {
        true
    }

    async fn rescue_jobs(
        &self,
        connection: DatabaseConnection<'_>,
        params: &RescueManyParams,
    ) -> Result<RescueAction, PilotError> {
        let connection = connection.into_postgres().expect("Postgres connection");
        let completed = self.completed.lock().unwrap().clone();
        let reclaimed = self.reclaimed.lock().unwrap().clone();
        assert!(params.jobs.iter().any(|job| completed.contains(&job.id)));
        let table = self.schema.qualify("river_job");
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE {table} SET state = 'completed', finalized_at = now() WHERE id = ANY($1)"
        )))
        .bind(&completed)
        .execute(&mut *connection)
        .await?;
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE {table} SET attempt = attempt + 1, attempted_at = now() WHERE id = ANY($1)"
        )))
        .bind(&reclaimed)
        .execute(&mut *connection)
        .await?;
        Ok(if self.handled {
            RescueAction::Handled
        } else {
            RescueAction::Continue
        })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn rescuer_update_is_guarded_against_stale_selection() {
    for handled in [false, true] {
        let database = TestDatabase::new("rmt_rescue_stale").await;
        let completed = database.insert_job(stuck(ShortTimeoutArgs::KIND)).await;
        let reclaimed = database.insert_job(stuck(ShortTimeoutArgs::KIND)).await;
        let eligible = database.insert_job(stuck(ShortTimeoutArgs::KIND)).await;
        let client = database
            .client()
            .with_pilot(StaleSnapshotPilot {
                completed: Arc::new(std::sync::Mutex::new(vec![completed])),
                handled,
                reclaimed: Arc::new(std::sync::Mutex::new(vec![reclaimed])),
                schema: database.schema.clone(),
            })
            .build()
            .unwrap();

        rescuer::run_once(&context(&client, 100)).await.unwrap();

        // Jobs completed or claimed again after selection keep their new
        // state, errors, and metadata.
        let (state, errors, metadata) = database.job(completed).await.unwrap();
        assert_eq!((state.as_str(), errors), ("completed", 0));
        assert!(metadata.get("river:rescue_count").is_none());
        let (state, errors, _) = database.job(reclaimed).await.unwrap();
        assert_eq!((state.as_str(), errors), ("running", 0));
        // An extension that handles the rescue suppresses the OSS update.
        let expected = if handled { "running" } else { "retryable" };
        assert_eq!(database.state(eligible).await.as_deref(), Some(expected));
        database.cleanup().await;
    }
}

/// Scheduling a few jobs shouldn't read all of a large job table. Starting in
/// Postgres 17, the planner uses column statistics from materialized CTEs,
/// which can make it vastly overestimate how many rows share a unique key and
/// scan every job on each run.
async fn assert_scheduler_does_not_read_whole_table(unique_key: &str, unique_states: &str) {
    let database = TestDatabase::new("rmt_scheduler_plan").await;
    let table = database.table("river_job");
    sqlx::raw_sql(AssertSqlSafe(format!(
        "INSERT INTO {table} (args, finalized_at, kind, max_attempts, scheduled_at, state, unique_key, unique_states) \
         SELECT '{{}}', now(), 'schedule_test', 25, now() - interval '1 hour', 'completed', \
            ({unique_key})::bytea, B'{unique_states}' \
         FROM generate_series(1, 50000) AS num; \
         INSERT INTO {table} (args, kind, max_attempts, scheduled_at, state, unique_key, unique_states) \
         SELECT '{{}}', 'schedule_test', 25, now() + interval '1 day', 'scheduled', \
            ('future-' || num)::bytea, B'{unique_states}' \
         FROM generate_series(1, 200) AS num; \
         INSERT INTO {table} (args, kind, max_attempts, scheduled_at, state, unique_key, unique_states) \
         SELECT '{{}}', 'schedule_test', 25, now() - interval '1 minute', 'scheduled', \
            ('due-' || num)::bytea, B'{unique_states}' \
         FROM generate_series(1, 50) AS num; \
         ANALYZE {table};"
    )))
    .execute(&database.pool)
    .await
    .unwrap();

    // The scheduler commits its own transaction, so its reads are only
    // visible in cumulative statistics. A connection reports those at the
    // latest when it closes, so give the scheduler its own pool.
    let scheduler_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect_with((*database.pool.connect_options()).clone())
        .await
        .unwrap();
    let client = Client::builder(
        PostgresDatabase::new(scheduler_pool.clone()).with_schema(database.schema.clone()),
    )
    .workers(workers())
    .build()
    .unwrap();
    let scheduled = scheduler::run_once(&context(&client, 500)).await;
    scheduler_pool.close().await;

    // Postgres 14 can report table and index statistics separately, so wait for
    // both the updated rows and the index lookups that found them.
    let statistics = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let (rows_read, index_rows_read, rows_updated): (i64, i64, i64) = sqlx::query_as(
                "SELECT seq_tup_read, \
                    (SELECT sum(idx_tup_read)::bigint FROM pg_stat_user_indexes WHERE relid = tables.relid), \
                    n_tup_upd \
                 FROM pg_stat_user_tables AS tables WHERE relid = $1::text::regclass",
            )
            .bind(&table)
            .fetch_one(&database.pool)
            .await
            .unwrap();
            if index_rows_read > 0 && rows_updated > 0 {
                return (rows_read + index_rows_read, rows_updated);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    // Clean up first so that a failure doesn't leave a large table behind.
    database.cleanup().await;

    scheduled.unwrap();
    let (rows_read, rows_updated) =
        statistics.expect("Postgres should report the scheduler's table statistics");
    assert_eq!(rows_updated, 50);
    // Each due job needs only a few lookups. The limit leaves plenty of room
    // for plan differences between Postgres versions while staying far below
    // the size of the table.
    assert!(rows_read < 1_000, "read {rows_read} rows");
}

#[tokio::test(flavor = "multi_thread")]
async fn scheduler_does_not_read_whole_table_with_distinct_unique_keys() {
    assert_scheduler_does_not_read_whole_table("'key-' || num", "11110101").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn scheduler_does_not_read_whole_table_with_repeated_unique_keys() {
    assert_scheduler_does_not_read_whole_table("'key-' || num % 10", "11110001").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn scheduler_keeps_one_job_per_unique_key() {
    for jobs in scheduler::shared_key_cases() {
        let database = TestDatabase::new("rmt_scheduler_unique").await;
        let client = database.client().build().unwrap();
        let mut ids = Vec::new();
        for (minutes_ago, (state, unique_states, _, unique_key)) in (1..=jobs.len()).rev().zip(jobs)
        {
            ids.push(
                database
                    .insert_job(RawJob {
                        scheduled_at: Some(
                            Timestamp::now()
                                - jiff::SignedDuration::from_mins(
                                    i64::try_from(minutes_ago).unwrap(),
                                ),
                        ),
                        state,
                        unique_key: Some(vec![*unique_key; 32]),
                        unique_states: *unique_states,
                        ..RawJob::default()
                    })
                    .await,
            );
        }

        scheduler::run_once(&context(&client, 100)).await.unwrap();

        let mut scheduled = Vec::new();
        for id in ids {
            let job: scheduler::ScheduledJob = sqlx::query_as(AssertSqlSafe(format!(
                "SELECT state::text, metadata ->> 'unique_key_conflict', unique_key, unique_states::int \
                 FROM {} WHERE id = $1",
                database.table("river_job")
            )))
            .bind(id)
            .fetch_one(&database.pool)
            .await
            .unwrap();
            scheduled.push(job);
        }
        database.cleanup().await;
        assert_eq!(
            scheduled,
            scheduler::expected_shared_key_jobs(jobs),
            "{jobs:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scheduler_look_ahead_and_unique_conflicts() {
    let database = TestDatabase::new("rmt_scheduler").await;
    let client = database
        .client()
        .maintenance(MaintenanceConfig::default().with_scheduler_interval(Duration::from_secs(5)))
        .build()
        .unwrap();

    let due = database
        .insert_job(RawJob {
            scheduled_at: Some(hours_ago(1)),
            state: "scheduled",
            ..RawJob::default()
        })
        .await;
    let look_ahead = database
        .insert_job(RawJob {
            scheduled_at: Some(Timestamp::now() + jiff::SignedDuration::from_secs(2)),
            state: "retryable",
            ..RawJob::default()
        })
        .await;
    let later = database
        .insert_job(RawJob {
            scheduled_at: Some(Timestamp::now() + jiff::SignedDuration::from_mins(5)),
            state: "scheduled",
            ..RawJob::default()
        })
        .await;
    // Retryable jobs whose unique key is held by another job in a unique
    // state are discarded instead of made available (Go
    // `MovesUniqueKeyConflictingJobsToDiscarded`). Like Go's test, unique
    // states are the defaults without `retryable` (available, completed,
    // pending, running, scheduled) so the duplicates can exist while waiting.
    let without_retryable = 0b1101_0101;
    let mut non_conflicting = Vec::new();
    for key in [1_u8, 2] {
        non_conflicting.push(
            database
                .insert_job(RawJob {
                    scheduled_at: Some(hours_ago(1)),
                    state: "retryable",
                    unique_key: Some(vec![key; 32]),
                    unique_states: without_retryable,
                    ..RawJob::default()
                })
                .await,
        );
    }
    let mut conflicting = Vec::new();
    for (key, holder_state) in [
        (3_u8, "available"),
        (4, "completed"),
        (5, "pending"),
        (6, "running"),
        (7, "scheduled"),
    ] {
        conflicting.push(
            database
                .insert_job(RawJob {
                    scheduled_at: Some(hours_ago(1)),
                    state: "retryable",
                    unique_key: Some(vec![key; 32]),
                    unique_states: without_retryable,
                    ..RawJob::default()
                })
                .await,
        );
        database
            .insert_job(RawJob {
                attempt: i16::from(holder_state == "running"),
                attempted_at: (holder_state == "running").then(Timestamp::now),
                finalized_at: (holder_state == "completed").then(Timestamp::now),
                scheduled_at: (holder_state == "scheduled")
                    .then(|| Timestamp::now() + jiff::SignedDuration::from_hours(1)),
                state: holder_state,
                unique_key: Some(vec![key; 32]),
                unique_states: without_retryable,
                ..RawJob::default()
            })
            .await;
    }

    scheduler::run_once(&context(&client, 100)).await.unwrap();

    assert_eq!(database.state(due).await.as_deref(), Some("available"));
    assert_eq!(
        database.state(look_ahead).await.as_deref(),
        Some("available")
    );
    assert_eq!(database.state(later).await.as_deref(), Some("scheduled"));
    for id in non_conflicting {
        assert_eq!(database.state(id).await.as_deref(), Some("available"));
    }
    for id in conflicting {
        let (state, _, metadata) = database.job(id).await.unwrap();
        assert_eq!(state, "discarded");
        assert_eq!(metadata["unique_key_conflict"], "scheduler_discarded");
    }
    database.cleanup().await;
}

/// Runs `delete` while an open transaction holds the locks taken by the
/// `change` statement, then commits it. The delete has to finish while the
/// transaction is open, so this fails if it waits for a changed row instead of
/// skipping it.
async fn delete_during_change(
    database: &TestDatabase,
    change: String,
    delete: impl Future<Output = Result<(), super::MaintenanceError>>,
) {
    let mut transaction = database.pool.begin().await.unwrap();
    let changed = sqlx::query(AssertSqlSafe(change))
        .execute(&mut *transaction)
        .await
        .unwrap();
    assert_eq!(changed.rows_affected(), 1);

    tokio::time::timeout(Duration::from_secs(10), delete)
        .await
        .expect("the delete should skip rows locked by another transaction")
        .unwrap();
    transaction.commit().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn job_cleaner_keeps_job_retried_during_delete() {
    let database = TestDatabase::new("rmt_cleaner_retry").await;
    let client = database.client().build().unwrap();
    let completed = || RawJob {
        finalized_at: Some(hours_ago(48)),
        state: "completed",
        ..RawJob::default()
    };
    let deleted = database.insert_job(completed()).await;
    let retried = database.insert_job(completed()).await;

    delete_during_change(
        &database,
        format!(
            "UPDATE {} SET state = 'available', finalized_at = NULL WHERE id = {retried}",
            database.table("river_job")
        ),
        cleaner::clean_jobs(&context(&client, 100)),
    )
    .await;

    assert_eq!(database.state(deleted).await, None);
    assert_eq!(database.state(retried).await.as_deref(), Some("available"));
    database.cleanup().await;
}

struct ExcludingPilot;

impl Pilot for ExcludingPilot {
    fn job_cleaner_queue_exclusions(&self) -> Vec<String> {
        vec!["extension_owned".to_owned()]
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn job_cleaner_retention_exclusions_and_batches() {
    let retentions = [
        (None, None, None),
        (None, Some(1), Some(1)),
        (Some(1), None, Some(1)),
        (Some(1), Some(1), None),
    ];
    for (cancelled, completed, discarded) in retentions {
        let database = TestDatabase::new("rmt_job_cleaner").await;
        let hours = |retention: Option<u64>| {
            retention.map_or(crate::Retention::Keep, |hours| {
                crate::Retention::DeleteAfter(Duration::from_hours(hours))
            })
        };
        let client = database
            .client()
            .with_pilot(ExcludingPilot)
            .maintenance(
                MaintenanceConfig::default()
                    .with_cancelled_job_retention(hours(cancelled))
                    .with_completed_job_retention(hours(completed))
                    .with_discarded_job_retention(hours(discarded)),
            )
            .build()
            .unwrap();
        let mut expired = Vec::new();
        for state in ["cancelled", "completed", "discarded"] {
            for _ in 0..3 {
                expired.push((
                    state,
                    database
                        .insert_job(RawJob {
                            finalized_at: Some(hours_ago(2)),
                            state,
                            ..RawJob::default()
                        })
                        .await,
                ));
            }
        }
        let recent = database
            .insert_job(RawJob {
                finalized_at: Some(Timestamp::now()),
                state: "completed",
                ..RawJob::default()
            })
            .await;
        let excluded = database
            .insert_job(RawJob {
                finalized_at: Some(hours_ago(2)),
                queue: "extension_owned",
                state: "completed",
                ..RawJob::default()
            })
            .await;
        let running = database
            .insert_job(RawJob {
                attempt: 1,
                attempted_at: Some(hours_ago(2)),
                state: "running",
                ..RawJob::default()
            })
            .await;

        // A batch size of two forces several batches.
        cleaner::clean_jobs(&context(&client, 2)).await.unwrap();

        for (state, id) in expired {
            let retention = match state {
                "cancelled" => cancelled,
                "completed" => completed,
                _ => discarded,
            };
            assert_eq!(
                database.state(id).await.is_none(),
                retention.is_some(),
                "{state} job with retention {retention:?}"
            );
        }
        assert!(database.state(recent).await.is_some());
        assert!(database.state(excluded).await.is_some());
        assert!(database.state(running).await.is_some());
        database.cleanup().await;
    }
}

/// Sleeps on the cleaner's connection before running its standard
/// deletion.
struct SlowCleanerPilot;

#[async_trait]
impl Pilot for SlowCleanerPilot {
    async fn job_delete_before(
        &self,
        mut connection: DatabaseConnection<'_>,
        _context: &JobDeleteBeforeContext<'_>,
        next: JobDeleteBeforeNext<'_>,
    ) -> Result<u64, PilotError> {
        sqlx::query("SELECT pg_sleep(30)")
            .execute(connection.reborrow().into_postgres().unwrap())
            .await?;
        Ok(next.delete(connection).await?)
    }
}

// The cleaner's timeout and cancellation cover the whole hook, including
// its own statements before `next`, and cancellation stops them
// server-side.
#[tokio::test(flavor = "multi_thread")]
async fn job_cleaner_bounds_pilot_statements_before_next() {
    let database = TestDatabase::new("rmt_cleaner_slow").await;
    let sleepers = || async {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE datname = current_database() AND state = 'active' \
               AND query = 'SELECT pg_sleep(30)'",
        )
        .fetch_one(&database.pool)
        .await
        .unwrap()
    };

    let client = database
        .client()
        .with_pilot(SlowCleanerPilot)
        .maintenance(
            MaintenanceConfig::default().with_job_cleaner_timeout(Duration::from_millis(200)),
        )
        .build()
        .unwrap();
    let started = std::time::Instant::now();
    let error = cleaner::clean_jobs(&context(&client, 10))
        .await
        .unwrap_err();
    assert!(
        matches!(error, super::MaintenanceError::TimedOut),
        "{error}"
    );
    assert!(started.elapsed() < Duration::from_secs(5));

    let client = database
        .client()
        .with_pilot(SlowCleanerPilot)
        .build()
        .unwrap();
    let context = context(&client, 10);
    let cancel = context.cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        cancel.cancel();
    });
    let started = std::time::Instant::now();
    let error = cleaner::clean_jobs(&context).await.unwrap_err();
    assert!(
        matches!(error, super::MaintenanceError::Cancelled),
        "{error}"
    );
    assert!(started.elapsed() < Duration::from_secs(5));
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while sleepers().await > 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "hook statement still running"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    database.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn queue_cleaner_keeps_active_queues() {
    let database = TestDatabase::new("rmt_queue_cleaner").await;
    let client = database.client().build().unwrap();
    for (name, age_hours) in [
        ("stale_a", 25),
        ("stale_b", 30),
        ("stale_c", 48),
        ("active", 0),
    ] {
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO {} (name, created_at, metadata, updated_at) \
             VALUES ($1, now(), '{{}}', now() - make_interval(hours => $2))",
            database.table("river_queue")
        )))
        .bind(name)
        .bind(age_hours)
        .execute(&database.pool)
        .await
        .unwrap();
    }

    cleaner::clean_queues(&context(&client, 2)).await.unwrap();

    let remaining: Vec<String> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT name FROM {} ORDER BY name",
        database.table("river_queue")
    )))
    .fetch_all(&database.pool)
    .await
    .unwrap();
    assert_eq!(remaining, ["active"]);
    database.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn queue_cleaner_keeps_queue_updated_during_delete() {
    let database = TestDatabase::new("rmt_queue_updated").await;
    let client = database.client().build().unwrap();
    let table = database.table("river_queue");
    sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO {table} (name, created_at, metadata, updated_at) \
         SELECT name, now(), '{{}}', now() - interval '25 hours' \
         FROM unnest(ARRAY['expired', 'updated']) AS name"
    )))
    .execute(&database.pool)
    .await
    .unwrap();

    delete_during_change(
        &database,
        format!("UPDATE {table} SET updated_at = now() WHERE name = 'updated'"),
        cleaner::clean_queues(&context(&client, 100)),
    )
    .await;

    let remaining: Vec<String> =
        sqlx::query_scalar(AssertSqlSafe(format!("SELECT name FROM {table}")))
            .fetch_all(&database.pool)
            .await
            .unwrap();
    assert_eq!(remaining, ["updated"]);
    database.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn elector_loses_leadership_when_same_id_term_is_replaced() {
    let database = TestDatabase::new("rmt_term_replaced").await;
    let client = database
        .client()
        .id("shared-leader-id")
        .maintenance(MaintenanceConfig::default().with_elect_interval(Duration::from_millis(25)))
        .build()
        .unwrap();
    let (events_sender, mut events) = mpsc::unbounded_channel();
    let (_wakeups_sender, wakeups) = mpsc::unbounded_channel();
    let (terms_sender, mut terms) = mpsc::unbounded_channel();
    let cancel = CancellationToken::new();
    let elector = Elector::new(
        Arc::new(DatabaseLeaderStore::new(Arc::clone(&client.inner))),
        client.id().to_owned(),
        Duration::from_millis(25),
    )
    .with_events(events_sender);
    let run = tokio::spawn(elector.run(cancel.clone(), wakeups, terms_sender));
    let term = terms.recv().await.unwrap();

    // Another instance with the same ID replaces the term: same leader ID,
    // newer `elected_at`.
    let table = database.table("river_leader");
    let replaced_elected_at: jiff_sqlx::Timestamp = sqlx::query_scalar(AssertSqlSafe(format!(
        "WITH removed AS (DELETE FROM {table} RETURNING leader_id, elected_at) \
         INSERT INTO {table} (leader_id, elected_at, expires_at) \
         SELECT leader_id, elected_at + interval '1 second', now() + interval '1 hour' FROM removed \
         RETURNING elected_at"
    )))
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert!(replaced_elected_at.to_jiff() > term.elected_at);

    tokio::time::timeout(Duration::from_secs(10), term.token.cancelled())
        .await
        .expect("the replaced term must be given up");
    let mut observed = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(event) = events.recv().await {
            observed.push(event);
            if event == ElectorEvent::Denied {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert!(observed.contains(&ElectorEvent::Lost));
    assert!(!observed.contains(&ElectorEvent::Resigned));

    // The replacement term was neither renewed nor deleted by this client.
    let (elected_at, expires_in_minutes): (jiff_sqlx::Timestamp, f64) =
        sqlx::query_as(AssertSqlSafe(format!(
            "SELECT elected_at, (extract(epoch FROM expires_at - now()) / 60)::float8 FROM {table}"
        )))
        .fetch_one(&database.pool)
        .await
        .unwrap();
    assert_eq!(elected_at, replaced_elected_at);
    assert!(expires_in_minutes > 50.0);

    cancel.cancel();
    run.await.unwrap();
    database.cleanup().await;
}

#[derive(Clone, Default)]
struct HookPilot {
    cancels: Arc<std::sync::Mutex<Vec<(i64, String)>>>,
    retries: Arc<std::sync::Mutex<Vec<(i64, String)>>>,
    fail: bool,
}

#[async_trait]
impl Pilot for HookPilot {
    fn intercepts_job_cancel_retry(&self) -> bool {
        true
    }

    async fn after_job_cancel(
        &self,
        _connection: DatabaseConnection<'_>,
        job: &JobUpdatedParams,
    ) -> Result<(), PilotError> {
        self.cancels
            .lock()
            .unwrap()
            .push((job.job.id, job.job.state.as_str().to_owned()));
        if self.fail {
            return Err(std::io::Error::other("cancel hook failed").into());
        }
        Ok(())
    }

    async fn after_job_retry(
        &self,
        _connection: DatabaseConnection<'_>,
        job: &JobUpdatedParams,
    ) -> Result<(), PilotError> {
        self.retries
            .lock()
            .unwrap()
            .push((job.job.id, job.job.state.as_str().to_owned()));
        if self.fail {
            return Err(std::io::Error::other("retry hook failed").into());
        }
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_and_retry_post_hooks_share_the_transaction() {
    let database = TestDatabase::new("rmt_cancel_retry").await;
    let pilot = HookPilot::default();
    let client = database.client().with_pilot(pilot.clone()).build().unwrap();
    let id = database.insert_job(RawJob::default()).await;

    let cancelled = client.jobs().cancel(id).await.unwrap();
    assert_eq!(cancelled.state, JobState::Cancelled);
    assert_eq!(
        *pilot.cancels.lock().unwrap(),
        [(id, "cancelled".to_owned())]
    );
    let retried = client.jobs().retry(id).await.unwrap();
    assert_eq!(retried.state, JobState::Available);
    assert_eq!(
        *pilot.retries.lock().unwrap(),
        [(id, "available".to_owned())]
    );

    // A failing hook rolls back the operation it follows.
    let failing = database
        .client()
        .with_pilot(HookPilot {
            fail: true,
            ..HookPilot::default()
        })
        .build()
        .unwrap();
    assert!(failing.jobs().cancel(id).await.is_err());
    assert_eq!(database.state(id).await.as_deref(), Some("available"));
    let mut transaction = database.pool.begin().await.unwrap();
    assert!(client.jobs().cancel(id).tx(&mut transaction).await.is_ok());
    transaction.rollback().await.unwrap();
    assert_eq!(database.state(id).await.as_deref(), Some("available"));
    database.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn periodic_jobs_use_expected_run_time_and_uniqueness() {
    use crate::{InsertOpts, IntervalSchedule, PeriodicJob};

    let database = TestDatabase::new("rmt_periodic").await;
    let client = database.client().build().unwrap();
    let periodic = client.periodic_jobs();
    periodic
        .add(PeriodicJob::conditional(
            IntervalSchedule::new(Duration::from_mins(1)).unwrap(),
            || {
                Some((
                    NoTimeoutArgs {},
                    InsertOpts::default().with_unique(UniqueOpts::new().with_by_args(true)),
                ))
            },
        ))
        .unwrap();

    let start = Timestamp::now();
    periodic.reset_for_leadership();
    periodic
        .run_due(&client, start, &CancellationToken::new())
        .await;
    let target = periodic.next_run_at().unwrap();
    // Running a little before the target still inserts it, scheduled at the
    // expected run time rather than when the enqueuer woke up (Go
    // `SetsScheduledAtAccordingToExpectedNextRunAt`).
    periodic
        .run_due(
            &client,
            target - jiff::SignedDuration::from_millis(50),
            &CancellationToken::new(),
        )
        .await;
    let rows: Vec<jiff_sqlx::Timestamp> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT scheduled_at FROM {}",
        database.table("river_job")
    )))
    .fetch_all(&database.pool)
    .await
    .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].to_jiff().as_microsecond(),
        target.as_microsecond(),
        "periodic job scheduled at its expected run time"
    );

    // The next occurrence is unique by args with the first and is skipped
    // (Go `RespectsJobUniqueness`).
    let next = periodic.next_run_at().unwrap();
    assert!(next > target);
    periodic
        .run_due(&client, next, &CancellationToken::new())
        .await;
    let count: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT count(*) FROM {}",
        database.table("river_job")
    )))
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(count, 1);
    database.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn reindexer_skips_artifacts_and_drops_artifacts_when_cancelled() {
    let database = TestDatabase::new("rmt_reindexer").await;
    let table = database.table("river_job");
    for index in ["maint_reindex_artifact_idx", "maint_reindex_cancel_idx"] {
        sqlx::raw_sql(AssertSqlSafe(format!(
            "CREATE INDEX \"{index}\" ON {table} (kind)"
        )))
        .execute(&database.pool)
        .await
        .unwrap();
    }
    // A leftover of an earlier interrupted rebuild causes a skip.
    sqlx::raw_sql(AssertSqlSafe(format!(
        "CREATE INDEX \"maint_reindex_artifact_idx_ccnew1\" ON {table} (kind)"
    )))
    .execute(&database.pool)
    .await
    .unwrap();
    let filenode = |index: &'static str| {
        let pool = database.pool.clone();
        let schema = database.name.clone();
        async move {
            sqlx::query_scalar::<_, i64>(
                "SELECT c.relfilenode::bigint FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 AND c.relname = $2",
            )
            .bind(schema)
            .bind(index)
            .fetch_one(&pool)
            .await
            .unwrap()
        }
    };
    let artifact_before = filenode("maint_reindex_artifact_idx").await;
    let cancel = CancellationToken::new();
    assert!(
        !super::reindexer::reindex_one_for_test(
            &database.pool,
            &database.schema,
            &cancel,
            "maint_reindex_artifact_idx",
        )
        .await
        .unwrap()
    );
    assert_eq!(
        filenode("maint_reindex_artifact_idx").await,
        artifact_before
    );

    // A rebuild blocked behind an old snapshot is cancelled when the term
    // ends, and the concurrent-build artifact it created is dropped (Go
    // `ReindexDeletesArtifactsWhenCancelledWithStop`).
    let mut snapshot = database.pool.begin().await.unwrap();
    sqlx::raw_sql(AssertSqlSafe(format!(
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM {table}"
    )))
    .execute(&mut *snapshot)
    .await
    .unwrap();
    let rebuild = tokio::spawn({
        let pool = database.pool.clone();
        let schema = database.schema.clone();
        let cancel = cancel.clone();
        async move {
            super::reindexer::reindex_one_for_test(
                &pool,
                &schema,
                &cancel,
                "maint_reindex_cancel_idx",
            )
            .await
        }
    });
    let artifact_count = || {
        let pool = database.pool.clone();
        let schema = database.name.clone();
        async move {
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 AND c.relname LIKE 'maint\\_reindex\\_cancel\\_idx\\_cc%'",
            )
            .bind(schema)
            .fetch_one(&pool)
            .await
            .unwrap()
        }
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while artifact_count().await == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the rebuild should create its concurrent artifact");
    cancel.cancel();
    snapshot.rollback().await.unwrap();
    assert!(rebuild.await.unwrap().is_err());
    assert_eq!(artifact_count().await, 0);
    database.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn periodic_start_hooks_and_run_on_start_follow_each_leadership_gain() {
    use crate::{Hook, IntervalSchedule, PeriodicJob, PeriodicJobOpts, PeriodicJobs};

    struct CountingHook(Arc<AtomicUsize>);

    #[allow(
        clippy::unused_async_trait_impl,
        reason = "the hook only counts starts"
    )]
    impl Hook for CountingHook {
        async fn periodic_jobs_start(&self, _jobs: &PeriodicJobs) -> Result<(), crate::BoxError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    let database = TestDatabase::new("rmt_periodic_gain").await;
    let starts = Arc::new(AtomicUsize::new(0));
    let client = database
        .client()
        .hook(CountingHook(Arc::clone(&starts)))
        .maintenance(MaintenanceConfig::default().with_elect_interval(Duration::from_millis(50)))
        .periodic_job(PeriodicJob::with_options(
            IntervalSchedule::new(Duration::from_hours(1)).unwrap(),
            || NoTimeoutArgs {},
            PeriodicJobOpts::new()
                .with_id("gain")
                .with_run_on_start(true),
        ))
        .queue("default", QueueConfig::new(1))
        .build()
        .unwrap();
    let periodic_count = || {
        let pool = database.pool.clone();
        let table = database.table("river_job");
        async move {
            sqlx::query_scalar::<_, i64>(AssertSqlSafe(format!(
                "SELECT count(*) FROM {table} WHERE metadata ->> 'river:periodic_job_id' = 'gain'"
            )))
            .fetch_one(&pool)
            .await
            .unwrap()
        }
    };
    let wait_for = |expected: usize| {
        let starts = Arc::clone(&starts);
        async move {
            tokio::time::timeout(Duration::from_secs(10), async {
                while starts.load(Ordering::SeqCst) < expected
                    || periodic_count().await < i64::try_from(expected).unwrap()
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("expected {expected} leadership gains"));
        }
    };
    let mut handle = client.start().unwrap();
    // The resignation request is a notification, so it's lost unless the
    // listener has subscribed by the time it's sent.
    handle.wait_ready().await.unwrap();
    wait_for(1).await;
    client.request_resign().await.unwrap();
    wait_for(2).await;
    handle.stop().await.unwrap();
    assert_eq!(starts.load(Ordering::SeqCst), 2);
    assert_eq!(periodic_count().await, 2);
    database.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn maintenance_start_retries_then_requests_resignation() {
    // The leader resigns without a notification, so a client without
    // notifications resigns too.
    for poll_only in [false, true] {
        maintenance_start_retries_then_resigns(poll_only).await;
    }
}

async fn maintenance_start_retries_then_resigns(poll_only: bool) {
    use crate::{Hook, PeriodicJobs};

    // Fails the first three start attempts of every client, like Go's
    // `QueueMaintainerStartRetriesAndResigns`.
    struct FlakyHook(Arc<AtomicUsize>);

    #[allow(
        clippy::unused_async_trait_impl,
        reason = "the hook only counts starts"
    )]
    impl Hook for FlakyHook {
        async fn periodic_jobs_start(&self, _jobs: &PeriodicJobs) -> Result<(), crate::BoxError> {
            if self.0.fetch_add(1, Ordering::SeqCst) < 3 {
                return Err("start failed".into());
            }
            Ok(())
        }
    }

    let database = TestDatabase::new("rmt_start_retry").await;
    let attempts = Arc::new(AtomicUsize::new(0));
    let mut builder = database
        .client()
        .hook(FlakyHook(Arc::clone(&attempts)))
        .maintenance(MaintenanceConfig::default().with_elect_interval(Duration::from_millis(50)))
        .queue("default", QueueConfig::new(1));
    if poll_only {
        builder = builder.without_notifications();
    }
    let client = builder.build().unwrap();
    let elected_at = || {
        let pool = database.pool.clone();
        let table = database.table("river_leader");
        async move {
            sqlx::query_scalar::<_, jiff_sqlx::Timestamp>(AssertSqlSafe(format!(
                "SELECT elected_at FROM {table}"
            )))
            .fetch_optional(&pool)
            .await
            .unwrap()
        }
    };
    let mut handle = client.start().unwrap();
    let first_term = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(elected_at) = elected_at().await {
                return elected_at;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    // After three failed attempts the leader asks to resign, and the next
    // term's start succeeds.
    tokio::time::timeout(Duration::from_secs(20), async {
        while attempts.load(Ordering::SeqCst) < 4 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("maintenance start should be retried in a new term");
    let second_term = elected_at().await.unwrap();
    assert_ne!(second_term, first_term);
    handle.stop().await.unwrap();
    assert_eq!(attempts.load(Ordering::SeqCst), 4);
    database.cleanup().await;
}
