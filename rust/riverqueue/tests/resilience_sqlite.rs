//! SQLite runtime behavior under malformed rows and database faults.

#![cfg(feature = "sqlite")]

use std::{
    convert::Infallible,
    future::Future,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use jiff::Timestamp;
use riverqueue::{
    AttemptError, BoxError, Client, ErrorHandler, ErrorHandlerDecision, EventKind, InsertOpts, Job,
    JobArgs, JobEventKind, JobRow, JobState, MaintenanceConfig, QueueConfig, RetryPolicy,
    UniqueOpts, WorkCancelled, WorkContext, WorkOutcome, WorkResult, Workers,
};
use riverqueue_migrate::SqliteMigrator;
use serde::{Deserialize, Serialize};
use sqlx::{
    SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions},
};
use tokio::sync::Semaphore;

#[derive(Clone, Debug, Deserialize, JobArgs, Serialize)]
#[river(kind = "rust_sqlite_resilience")]
struct ResilienceArgs {}

#[derive(Clone, Debug, Deserialize, JobArgs, Serialize)]
#[river(kind = "rust_sqlite_resilience_gated")]
struct GatedArgs {
    fail: bool,
}

#[derive(Debug, thiserror::Error)]
#[error("gated job failed")]
struct GatedError;

/// A job that waits for client shutdown, then stops cooperatively or fails.
#[derive(Clone, Debug, Deserialize, JobArgs, Serialize)]
#[river(kind = "rust_sqlite_resilience_shutdown")]
struct ShutdownArgs {
    cooperative: bool,
}

#[derive(Debug, thiserror::Error)]
enum ShutdownError {
    #[error("stopped for shutdown")]
    Cancelled(#[source] WorkCancelled),
    #[error("real failure during shutdown")]
    Real,
}

/// Lets a test hold a gated job inside its worker until released.
#[derive(Clone)]
struct Gate {
    release: Arc<Semaphore>,
    started: Arc<Semaphore>,
}

impl Default for Gate {
    fn default() -> Self {
        Self {
            release: Arc::new(Semaphore::new(0)),
            started: Arc::new(Semaphore::new(0)),
        }
    }
}

impl Gate {
    async fn wait_started(&self) {
        tokio::time::timeout(Duration::from_secs(10), self.started.acquire())
            .await
            .expect("gated job did not start")
            .unwrap()
            .forget();
    }

    fn release(&self) {
        self.release.add_permits(1);
    }
}

/// A migrated WAL database file that is removed when the test finishes.
struct TestDatabase {
    path: PathBuf,
    pool: SqlitePool,
}

impl TestDatabase {
    async fn new(busy_timeout: Duration) -> Self {
        static DATABASE_NONCE: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "river-sqlite-resilience-{}-{}.sqlite",
            std::process::id(),
            DATABASE_NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        let pool = Self::connect(&path, busy_timeout, 4).await;
        SqliteMigrator::new(pool.clone())
            .migrate_up()
            .await
            .unwrap();
        Self { path, pool }
    }

    async fn connect(path: &Path, busy_timeout: Duration, connections: u32) -> SqlitePool {
        SqlitePoolOptions::new()
            .max_connections(connections)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(path)
                    .create_if_missing(true)
                    .journal_mode(SqliteJournalMode::Wal)
                    .busy_timeout(busy_timeout),
            )
            .await
            .unwrap()
    }
}

impl Drop for TestDatabase {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
        for suffix in ["-shm", "-wal"] {
            let mut path = self.path.as_os_str().to_owned();
            path.push(suffix);
            let _ = std::fs::remove_file(path);
        }
    }
}

fn completing_workers() -> Workers {
    gated_workers(&Gate::default())
}

fn gated_workers(gate: &Gate) -> Workers {
    let mut workers = Workers::new();
    workers
        .add_fn(|_context: WorkContext, _job: Job<ResilienceArgs>| async {
            Ok::<_, Infallible>(WorkOutcome::Complete)
        })
        .unwrap();
    let shutdown_gate = gate.clone();
    workers
        .add_fn(move |context: WorkContext, job: Job<ShutdownArgs>| {
            let gate = shutdown_gate.clone();
            async move {
                gate.started.add_permits(1);
                context.cancellation_token().cancelled().await;
                if job.args.cooperative {
                    Err::<WorkOutcome, _>(ShutdownError::Cancelled(WorkCancelled))
                } else {
                    Err(ShutdownError::Real)
                }
            }
        })
        .unwrap();
    let gate = gate.clone();
    workers
        .add_fn(move |_context: WorkContext, job: Job<GatedArgs>| {
            let gate = gate.clone();
            async move {
                gate.started.add_permits(1);
                gate.release.acquire().await.unwrap().forget();
                if job.args.fail {
                    Err(GatedError)
                } else {
                    Ok(WorkOutcome::Complete)
                }
            }
        })
        .unwrap();
    workers
}

fn fast_queue() -> QueueConfig {
    QueueConfig::new(4)
        .with_fetch_cooldown(Duration::from_millis(1))
        .with_fetch_poll_interval(Duration::from_millis(20))
}

/// Polls `condition` until it holds, failing the test after `timeout`.
async fn wait_until<F, Fut>(timeout: Duration, description: &str, mut condition: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    while !condition().await {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {description}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn job_state(pool: &SqlitePool, id: i64) -> String {
    sqlx::query_scalar("SELECT state FROM river_job WHERE id = ?")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Records every failed attempt the error handler sees.
#[derive(Clone, Default)]
struct RecordingErrorHandler(Arc<std::sync::Mutex<Vec<(JobRow, String)>>>);

#[allow(
    clippy::unused_async_trait_impl,
    reason = "these extensions only record state synchronously"
)]
impl ErrorHandler for RecordingErrorHandler {
    async fn handle_error(
        &self,
        _context: &WorkContext,
        job: &JobRow,
        result: &WorkResult,
    ) -> Result<ErrorHandlerDecision, BoxError> {
        let error = match result {
            WorkResult::Failed(error) => error.to_string(),
            other => format!("{other:?}"),
        };
        self.0.lock().unwrap().push((job.clone(), error));
        Ok(ErrorHandlerDecision::Continue)
    }
}

/// Schedules every retry an hour out so a failed job stays `retryable`.
struct RetryAnHourLater;

impl RetryPolicy for RetryAnHourLater {
    fn next_retry(
        &self,
        _job: &JobRow,
        _error: &riverqueue::WorkError,
        _now: Timestamp,
    ) -> Duration {
        Duration::from_hours(1)
    }
}

/// Panics, or returns a delay that's longer than a timestamp can be.
struct FailingRetryPolicy {
    panics: bool,
}

impl RetryPolicy for FailingRetryPolicy {
    fn next_retry(
        &self,
        _job: &JobRow,
        _error: &riverqueue::WorkError,
        _now: Timestamp,
    ) -> Duration {
        assert!(!self.panics, "retry policy");
        Duration::MAX
    }
}

/// A failed job whose retry policy panics is retried with the default policy
/// rather than left `running`, and a delay that's too long is shortened.
#[tokio::test(flavor = "multi_thread")]
async fn failing_retry_policies_still_retry() {
    let delay = retry_at(FailingRetryPolicy { panics: true })
        .await
        .duration_since(Timestamp::now());
    assert!(
        (60..=90).contains(&delay.as_secs()),
        "unexpected delay {delay:?}"
    );
    assert_eq!(
        retry_at(FailingRetryPolicy { panics: false })
            .await
            .as_second(),
        Timestamp::MAX.as_second()
    );
}

async fn retry_at(policy: FailingRetryPolicy) -> Timestamp {
    let database = TestDatabase::new(Duration::from_secs(5)).await;
    let gate = Gate::default();
    gate.release();
    let client = Client::builder(database.pool.clone())
        .queue("default", fast_queue())
        .retry_policy(policy)
        .workers(gated_workers(&gate))
        .build()
        .unwrap();
    // The default policy waits about 81 seconds after three errors.
    let job = client.insert(GatedArgs { fail: true }).await.unwrap();
    set_json_column(
        &database.pool,
        job.id(),
        "errors",
        r#"[{"at":"2026-01-02T03:04:05Z","attempt":1,"error":"a","trace":""},
            {"at":"2026-01-02T03:04:05Z","attempt":2,"error":"b","trace":""}]"#,
    )
    .await;
    let mut run = client.start().unwrap();

    wait_until(Duration::from_secs(10), "job retried", async || {
        job_state(&database.pool, job.id()).await == "retryable"
    })
    .await;
    run.stop().await.unwrap();
    client.jobs().get(job.id()).await.unwrap().scheduled_at
}

async fn set_json_column(pool: &SqlitePool, id: i64, column: &str, json: &str) {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE river_job SET {column} = jsonb(?) WHERE id = ?"
    )))
    .bind(json)
    .bind(id)
    .execute(pool)
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)]
async fn claimed_rows_decode_individually_and_accept_go_integer_ranges() {
    let database = TestDatabase::new(Duration::from_secs(5)).await;
    let error_handler = RecordingErrorHandler::default();
    let client = Client::builder(database.pool.clone())
        .id("sqlite-resilience-decode")
        .maintenance(
            MaintenanceConfig::default().with_scheduler_interval(Duration::from_millis(50)),
        )
        .error_handler(error_handler.clone())
        .retry_policy(RetryAnHourLater)
        .workers(completing_workers())
        .queue("default", fast_queue())
        .build()
        .unwrap();
    let mut events = client
        .subscribe(&[EventKind::JobCompleted, EventKind::JobFailed])
        .unwrap();

    // River Go stores native integers on SQLite, so `max_attempts` can exceed
    // Postgres's 16-bit columns. Such a job must still be worked.
    let wide = client.insert(ResilienceArgs {}).await.unwrap();
    sqlx::query("UPDATE river_job SET max_attempts = 40000 WHERE id = ?")
        .bind(wide.job.row.id)
        .execute(&database.pool)
        .await
        .unwrap();
    // Attempt errors in a shape River doesn't write decode leniently like
    // River Go's, so the job is still worked.
    let odd_errors = client.insert(ResilienceArgs {}).await.unwrap();
    set_json_column(
        &database.pool,
        odd_errors.job.row.id,
        "errors",
        r#"[{"attempt": "1", "error": {"message": "boom"}}, 42]"#,
    )
    .await;
    // A row whose tags aren't an array can't become a `JobRow`. Claimed with
    // the others, such a job isn't worked, and its attempt fails like any
    // other: retried with the client's retry policy, or discarded at its
    // maximum attempts. An `errors` value that isn't an array is wrapped in
    // one so the attempt error can still be appended.
    let malformed_retried = client.insert(ResilienceArgs {}).await.unwrap();
    set_json_column(
        &database.pool,
        malformed_retried.job.row.id,
        "errors",
        r#"{"not":"an array"}"#,
    )
    .await;
    let malformed_discarded = client
        .insert(ResilienceArgs {})
        .opts(InsertOpts::default().with_max_attempts(1))
        .await
        .unwrap();
    let malformed_ids = [malformed_retried.job.row.id, malformed_discarded.job.row.id];
    for id in malformed_ids {
        set_json_column(&database.pool, id, "tags", r#"{"not":"an array"}"#).await;
    }
    let ordinary = client.insert(ResilienceArgs {}).await.unwrap();
    let decodable_ids = [wide.job.row.id, odd_errors.job.row.id, ordinary.job.row.id];

    let mut run = client.start().unwrap();
    run.wait_ready().await.unwrap();
    let mut events_by_id = std::collections::HashMap::new();
    while events_by_id.len() < decodable_ids.len() + malformed_ids.len() {
        let event = tokio::time::timeout(Duration::from_secs(10), events.recv())
            .await
            .expect("job events")
            .unwrap();
        let event = event.as_job().unwrap().clone();
        events_by_id.insert(event.job.id, event);
    }
    run.stop().await.unwrap();

    for id in decodable_ids {
        assert_eq!(events_by_id[&id].kind, JobEventKind::Completed);
    }
    let (max_attempts, errors): (i64, Option<String>) =
        sqlx::query_as("SELECT max_attempts, json(errors) FROM river_job WHERE id = ?")
            .bind(wide.job.row.id)
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(
        max_attempts, 40_000,
        "decoding must not rewrite the stored value"
    );
    assert!(errors.is_none());
    let wide = client.jobs().get(wide.job.row.id).await.unwrap();
    assert_eq!(wide.max_attempts, 40_000);

    let odd_errors = client.jobs().get(odd_errors.job.row.id).await.unwrap();
    let zero_time = "0001-01-01T00:00:00Z".parse().unwrap();
    assert_eq!(
        odd_errors.errors,
        [
            AttemptError::new(zero_time, 1, r#"{"message":"boom"}"#),
            AttemptError::new(zero_time, 0, "42"),
        ]
    );

    // Failed events and the error handler carry the fields that could be
    // decoded, with the others left empty.
    let handled = error_handler.0.lock().unwrap().clone();
    assert_eq!(handled.len(), malformed_ids.len());
    for (id, state) in [
        (malformed_retried.job.row.id, JobState::Retryable),
        (malformed_discarded.job.row.id, JobState::Discarded),
    ] {
        let event = &events_by_id[&id];
        assert_eq!(event.kind, JobEventKind::Failed);
        assert_eq!(event.job.state, state);
        assert_eq!(event.job.kind, ResilienceArgs::KIND);
        assert_eq!(event.job.tags, Vec::<String>::new());

        let (job, error) = handled.iter().find(|(job, _)| job.id == id).unwrap();
        assert_eq!(job.attempt, 1);
        assert_eq!(job.tags, Vec::<String>::new());
        assert!(
            error.starts_with("job row couldn't be decoded: "),
            "{error}"
        );
        assert!(error.contains("error unmarshaling `tags`: "), "{error}");

        // The attempt error is appended without rewriting the undecodable
        // tags, and the undecodable row still can't be read.
        assert!(client.jobs().get(id).await.is_err());
        let (stored_state, attempt, errors, tags, scheduled_at): (
            String,
            i64,
            String,
            String,
            String,
        ) = sqlx::query_as(
            "SELECT state, attempt, json(errors), json(tags), scheduled_at FROM river_job WHERE id = ?",
        )
        .bind(id)
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert_eq!(stored_state, state.as_str());
        assert_eq!(attempt, 1);
        assert_eq!(tags, r#"{"not":"an array"}"#);
        let errors: Vec<serde_json::Value> = serde_json::from_str(&errors).unwrap();
        let appended = errors.last().unwrap();
        assert_eq!(appended["attempt"], 1);
        assert_eq!(appended["error"], error.as_str());
        if state == JobState::Retryable {
            assert_eq!(errors[0], serde_json::json!({"not": "an array"}));
            assert!(
                scheduled_at
                    .parse::<jiff::civil::DateTime>()
                    .unwrap()
                    .to_zoned(jiff::tz::TimeZone::UTC)
                    .unwrap()
                    .timestamp()
                    > Timestamp::now() + jiff::SignedDuration::from_mins(50),
                "the client retry policy wasn't used: {scheduled_at:?}"
            );
        } else {
            assert_eq!(errors.len(), 1);
        }
    }
}

// Like River Go's `JobGetStuck`, the rescuer reads a stuck job whose row
// can't be fully decoded, so it can recover it along with the others.
#[tokio::test(flavor = "multi_thread")]
async fn rescuer_recovers_undecodable_stuck_jobs() {
    let database = TestDatabase::new(Duration::from_secs(5)).await;
    let client = Client::builder(database.pool.clone())
        .id("sqlite-resilience-rescue")
        .job_timeout(Duration::from_millis(100))
        .maintenance(
            MaintenanceConfig::default()
                .with_elect_interval(Duration::from_millis(20))
                .with_rescue_after(Duration::from_millis(100))
                .with_rescuer_interval(Duration::from_millis(20)),
        )
        .retry_policy(RetryAnHourLater)
        .workers(completing_workers())
        .queue("default", fast_queue())
        .build()
        .unwrap();
    let mut stuck = Vec::new();
    for _ in 0..2 {
        let job = client.insert(ResilienceArgs {}).await.unwrap();
        sqlx::query(
            "UPDATE river_job SET state = 'running', attempt = 1, \
             attempted_at = datetime('now', '-1 hour') WHERE id = ?",
        )
        .bind(job.job.row.id)
        .execute(&database.pool)
        .await
        .unwrap();
        stuck.push(job.job.row.id);
    }
    set_json_column(&database.pool, stuck[0], "tags", r#"{"not":"an array"}"#).await;
    // Like River Go, the rescue error is appended to `errors` that aren't
    // valid JSON by wrapping them in an array, and metadata that isn't valid
    // JSON is left in place.
    let invalid_json = client.insert(ResilienceArgs {}).await.unwrap().job.row.id;
    sqlx::query(
        "UPDATE river_job SET state = 'running', attempt = 1, \
         attempted_at = datetime('now', '-1 hour'), errors = 'not json', \
         metadata = 'not json' WHERE id = ?",
    )
    .bind(invalid_json)
    .execute(&database.pool)
    .await
    .unwrap();
    stuck.push(invalid_json);

    let mut run = client.start().unwrap();
    for id in &stuck {
        wait_until(Duration::from_secs(10), "stuck job rescue", || async {
            job_state(&database.pool, *id).await == "retryable"
        })
        .await;
    }
    run.stop().await.unwrap();

    let tags: String = sqlx::query_scalar("SELECT json(tags) FROM river_job WHERE id = ?")
        .bind(stuck[0])
        .fetch_one(&database.pool)
        .await
        .unwrap();
    assert_eq!(tags, r#"{"not":"an array"}"#);

    let (errors, metadata): (String, String) =
        sqlx::query_as("SELECT json(errors), metadata FROM river_job WHERE id = ?")
            .bind(invalid_json)
            .fetch_one(&database.pool)
            .await
            .unwrap();
    let errors: Vec<serde_json::Value> = serde_json::from_str(&errors).unwrap();
    assert_eq!(errors.len(), 2);
    assert_eq!(errors[0], "not json");
    assert_eq!(metadata, "not json");
}

/// Sets a JSON column to text that isn't valid JSON, as an out of band
/// change could.
async fn set_invalid_json_column(pool: &SqlitePool, id: i64, column: &str) {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE river_job SET {column} = 'not json' WHERE id = ?"
    )))
    .bind(id)
    .execute(pool)
    .await
    .unwrap();
}

// Like River Go, a JSON column holding text that isn't valid JSON doesn't
// fail fetches from its queue, completion, or scheduling. A job with one is
// claimed as undecodable and its attempt fails, the value is left in place,
// and the other jobs are worked.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)]
async fn invalid_json_columns_fail_attempts_without_stalling_the_queue() {
    const COLUMNS: [&str; 5] = ["args", "attempted_by", "errors", "metadata", "tags"];

    let database = TestDatabase::new(Duration::from_secs(5)).await;
    let error_handler = RecordingErrorHandler::default();
    let client = Client::builder(database.pool.clone())
        .id("sqlite-resilience-invalid-json")
        .maintenance(
            MaintenanceConfig::default()
                .with_elect_interval(Duration::from_millis(20))
                .with_scheduler_interval(Duration::from_millis(50)),
        )
        .error_handler(error_handler.clone())
        .retry_policy(RetryAnHourLater)
        .workers(completing_workers())
        .queue("default", fast_queue())
        .build()
        .unwrap();
    let mut events = client
        .subscribe(&[EventKind::JobCompleted, EventKind::JobFailed])
        .unwrap();

    let mut invalid = Vec::new();
    for column in COLUMNS {
        let job = client.insert(ResilienceArgs {}).await.unwrap();
        set_invalid_json_column(&database.pool, job.job.row.id, column).await;
        invalid.push((column, job.job.row.id));
    }
    let ordinary = client.insert(ResilienceArgs {}).await.unwrap();

    let mut run = client.start().unwrap();
    run.wait_ready().await.unwrap();
    let mut events_by_id = std::collections::HashMap::new();
    while events_by_id.len() < invalid.len() + 1 {
        let event = tokio::time::timeout(Duration::from_secs(10), events.recv())
            .await
            .expect("job events")
            .unwrap();
        let event = event.as_job().unwrap().clone();
        events_by_id.insert(event.job.id, event);
    }
    assert_eq!(
        events_by_id[&ordinary.job.row.id].kind,
        JobEventKind::Completed
    );

    let handled = error_handler.0.lock().unwrap().clone();
    for &(column, id) in &invalid {
        assert_eq!(events_by_id[&id].kind, JobEventKind::Failed, "{column}");
        let (_, error) = handled.iter().find(|(job, _)| job.id == id).unwrap();
        assert!(
            error.starts_with("job row couldn't be decoded: "),
            "{column}: {error}"
        );
        assert!(
            error.contains(&format!("error unmarshaling `{column}`: ")),
            "{column}: {error}"
        );

        // The invalid value is left in place, except that the attempt error
        // is appended to an invalid `errors` value wrapped in an array.
        let (state, attempt, stored_type, stored): (String, i64, String, String) =
            sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT state, attempt, typeof({column}), \
                 CASE WHEN typeof({column}) = 'text' THEN {column} ELSE json({column}) END \
                 FROM river_job WHERE id = ?"
            )))
            .bind(id)
            .fetch_one(&database.pool)
            .await
            .unwrap();
        assert_eq!(state, "retryable", "{column}");
        assert_eq!(attempt, 1, "{column}");
        if column == "errors" {
            let errors: Vec<serde_json::Value> = serde_json::from_str(&stored).unwrap();
            assert_eq!(errors.len(), 2);
            assert_eq!(errors[0], "not json");
            assert_eq!(errors[1]["error"], error.as_str());
        } else {
            assert_eq!(
                (stored_type.as_str(), stored.as_str()),
                ("text", "not json"),
                "{column}"
            );
        }
    }

    // The scheduler makes the failed jobs available again without failing on
    // their invalid values, along with an ordinary scheduled job.
    let scheduled = client
        .insert(ResilienceArgs {})
        .opts(
            InsertOpts::default()
                .with_scheduled_at(Timestamp::now() + jiff::SignedDuration::from_hours(1)),
        )
        .await
        .unwrap();
    sqlx::query("UPDATE river_job SET scheduled_at = datetime('now', '-1 second') WHERE state IN ('retryable', 'scheduled')")
        .execute(&database.pool)
        .await
        .unwrap();
    wait_until(
        Duration::from_secs(10),
        "scheduled job completion",
        || async { job_state(&database.pool, scheduled.job.row.id).await == "completed" },
    )
    .await;
    // Wrapping the invalid `errors` in an array made that job decodable, so
    // it's worked this time. The others fail again.
    for &(column, id) in &invalid {
        let expected = if column == "errors" {
            "completed"
        } else {
            "retryable"
        };
        wait_until(Duration::from_secs(10), column, || async {
            let (state, attempt): (String, i64) =
                sqlx::query_as("SELECT state, attempt FROM river_job WHERE id = ?")
                    .bind(id)
                    .fetch_one(&database.pool)
                    .await
                    .unwrap();
            state == expected && attempt == 2
        })
        .await;
    }
    run.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn completion_retries_while_a_foreign_writer_holds_the_lock() {
    // The client gives up on a busy database after 50 ms, far less than the
    // foreign transaction below holds the write lock.
    let database = TestDatabase::new(Duration::from_millis(50)).await;
    let gate = Gate::default();
    let client = Client::builder(database.pool.clone())
        .id("sqlite-resilience-writer-lock")
        .without_notifications()
        .workers(gated_workers(&gate))
        .queue("default", fast_queue())
        .build()
        .unwrap();
    let job = client.insert(GatedArgs { fail: false }).await.unwrap();

    let mut run = client.start().unwrap();
    gate.wait_started().await;
    let foreign = TestDatabase::connect(&database.path, Duration::from_secs(5), 1).await;
    let writer = foreign.begin_with("BEGIN IMMEDIATE").await.unwrap();
    gate.release();
    // Hold the lock across several busy timeouts and the first retry.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    writer.rollback().await.unwrap();
    wait_until(
        Duration::from_secs(15),
        "completion after unlock",
        || async { job_state(&database.pool, job.job.row.id).await == "completed" },
    )
    .await;
    run.stop().await.unwrap();
    foreign.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn completion_cancels_on_a_null_cancel_attempted_at_key() {
    let database = TestDatabase::new(Duration::from_secs(5)).await;
    let gate = Gate::default();
    let client = Client::builder(database.pool.clone())
        .id("sqlite-resilience-cancel-key")
        .without_notifications()
        .workers(gated_workers(&gate))
        .queue("default", fast_queue())
        .build()
        .unwrap();
    let job = client.insert(GatedArgs { fail: true }).await.unwrap();

    let mut run = client.start().unwrap();
    gate.wait_started().await;
    // River Go treats the key's presence, not its value, as a cancellation.
    sqlx::query(
        "UPDATE river_job SET metadata = jsonb_set(metadata, '$.cancel_attempted_at', json('null')) \
         WHERE id = ?",
    )
    .bind(job.job.row.id)
    .execute(&database.pool)
    .await
    .unwrap();
    gate.release();
    wait_until(Duration::from_secs(10), "cancellation", || async {
        job_state(&database.pool, job.job.row.id).await == "cancelled"
    })
    .await;
    run.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn hard_shutdown_interrupts_only_cooperative_cancellations() {
    let database = TestDatabase::new(Duration::from_secs(5)).await;
    let gate = Gate::default();
    let client = Client::builder(database.pool.clone())
        .id("sqlite-resilience-shutdown")
        .without_notifications()
        .workers(gated_workers(&gate))
        .queue("default", fast_queue())
        .build()
        .unwrap();
    let cooperative = client
        .insert(ShutdownArgs { cooperative: true })
        .await
        .unwrap();
    let cancel_attempted = client
        .insert(ShutdownArgs { cooperative: true })
        .await
        .unwrap();
    let real_error = client
        .insert(ShutdownArgs { cooperative: false })
        .await
        .unwrap();

    let mut run = client.start().unwrap();
    for _ in 0..3 {
        gate.wait_started().await;
    }
    let notifications_before: i64 =
        sqlx::query_scalar("SELECT count(*) FROM river_notification WHERE topic = 'river_insert'")
            .fetch_one(&database.pool)
            .await
            .unwrap();
    sqlx::query(
        "UPDATE river_job SET metadata = jsonb_set(metadata, '$.cancel_attempted_at', \
         '2026-01-02T03:04:05Z') WHERE id = ?",
    )
    .bind(cancel_attempted.job.row.id)
    .execute(&database.pool)
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), run.stop_and_cancel())
        .await
        .unwrap()
        .unwrap();

    let cooperative = client.jobs().get(cooperative.job.row.id).await.unwrap();
    assert_eq!(cooperative.state, JobState::Available);
    assert_eq!(cooperative.attempt, 0);
    assert!(cooperative.attempted_at.is_some(), "attempted_at is kept");
    assert_eq!(cooperative.errors, []);
    let notifications_after: i64 =
        sqlx::query_scalar("SELECT count(*) FROM river_notification WHERE topic = 'river_insert'")
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert!(notifications_after > notifications_before);

    let cancel_attempted = client
        .jobs()
        .get(cancel_attempted.job.row.id)
        .await
        .unwrap();
    assert_eq!(cancel_attempted.state, JobState::Cancelled);
    assert!(cancel_attempted.finalized_at.is_some());

    let real_error = client.jobs().get(real_error.job.row.id).await.unwrap();
    assert!(matches!(
        real_error.state,
        JobState::Available | JobState::Retryable
    ));
    assert_eq!(real_error.attempt, 1);
    assert_eq!(real_error.errors.len(), 1);
    assert_eq!(real_error.errors[0].error, "real failure during shutdown");
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_attempted_at_matches_go_time_json() {
    let database = TestDatabase::new(Duration::from_secs(5)).await;
    let client = Client::builder(database.pool.clone())
        .id("sqlite-resilience-cancel-time")
        .build()
        .unwrap();
    let job = client.insert(ResilienceArgs {}).await.unwrap();
    let cancelled = client.jobs().cancel(job.job.row.id).await.unwrap();
    let cancel_attempted_at = cancelled
        .metadata
        .get::<String>("cancel_attempted_at")
        .unwrap()
        .unwrap();
    assert!(cancel_attempted_at.ends_with('Z'), "{cancel_attempted_at}");
    if let Some((_, fraction)) = cancel_attempted_at.trim_end_matches('Z').split_once('.') {
        assert!(
            !fraction.ends_with('0'),
            "trailing zeros are trimmed: {cancel_attempted_at}"
        );
    }
    cancel_attempted_at.parse::<jiff::Timestamp>().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn notification_poll_failures_do_not_stop_the_client() {
    // In rollback-journal mode an exclusive writer blocks readers, so the
    // outbox poll fails with `database is locked` while the lock is held.
    static DATABASE_NONCE: AtomicUsize = AtomicUsize::new(0);
    let path = std::env::temp_dir().join(format!(
        "river-sqlite-resilience-journal-{}-{}.sqlite",
        std::process::id(),
        DATABASE_NONCE.fetch_add(1, Ordering::Relaxed)
    ));
    let connect = |busy_timeout| {
        SqlitePoolOptions::new().max_connections(2).connect_with(
            SqliteConnectOptions::new()
                .filename(&path)
                .create_if_missing(true)
                .journal_mode(SqliteJournalMode::Delete)
                .busy_timeout(busy_timeout),
        )
    };
    let pool = connect(Duration::from_millis(20)).await.unwrap();
    SqliteMigrator::new(pool.clone())
        .migrate_up()
        .await
        .unwrap();
    let database = TestDatabase {
        path: path.clone(),
        pool,
    };
    let client = Client::builder(database.pool.clone())
        .id("sqlite-resilience-outbox")
        .workers(completing_workers())
        .queue("default", fast_queue())
        .build()
        .unwrap();

    let mut run = client.start().unwrap();
    run.wait_ready().await.unwrap();
    let foreign = connect(Duration::from_secs(5)).await.unwrap();
    let writer = foreign.begin_with("BEGIN EXCLUSIVE").await.unwrap();
    // Hold the lock across several 100 ms outbox polls.
    tokio::time::sleep(Duration::from_millis(500)).await;
    writer.rollback().await.unwrap();

    // Keep the short timeout on the worker, but let insertion and assertions
    // wait through normal write contention after the deliberate lock is released.
    let inserter = Client::builder(foreign.clone()).build().unwrap();
    let job = inserter.insert(ResilienceArgs {}).await.unwrap();
    wait_until(Duration::from_secs(15), "work after the lock", || async {
        job_state(&foreign, job.job.row.id).await == "completed"
    })
    .await;
    run.stop().await.unwrap();
    foreign.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn unique_duplicates_are_detected_across_clients_with_the_same_id() {
    let database = TestDatabase::new(Duration::from_secs(5)).await;
    // Default client IDs repeat across restarted containers, so duplicate
    // detection must not depend on them.
    let first = Client::builder(database.pool.clone())
        .id("sqlite-resilience-same-id")
        .build()
        .unwrap();
    let second = Client::builder(database.pool.clone())
        .id("sqlite-resilience-same-id")
        .build()
        .unwrap();
    let opts = InsertOpts::default().with_unique(UniqueOpts::new().with_by_args(true));

    let inserted = first
        .insert(ResilienceArgs {})
        .opts(opts.clone())
        .await
        .unwrap();
    assert!(!inserted.unique_skipped_as_duplicate);
    let duplicate = second.insert(ResilienceArgs {}).opts(opts).await.unwrap();
    assert!(duplicate.unique_skipped_as_duplicate);
    assert_eq!(duplicate.job.row.id, inserted.job.row.id);
}
