//! Results of attempts that a later attempt of the same job replaced.
//!
//! A worker can outlive its attempt, for example by ignoring its timeout
//! until the rescuer makes the job available and it's claimed again. Its
//! result then belongs to neither the job's current attempt nor its row, and
//! must not change either.
//!
//! Postgres scenarios run in a unique schema and fail rather than skip when
//! `RIVER_RUST_DATABASE_URL` is unset; SQLite scenarios use temporary files.

#![cfg(any(all(feature = "postgres", river_postgres_tests), feature = "sqlite"))]

mod support;

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use riverqueue::{
    __private::{ClientBuilderExt, DatabaseConnection, JobSetStateParams, Pilot, PilotError},
    BoxError, Client, Error, EventKind, EventReceiver, Job, JobArgs, JobEventKind, JobRow,
    JobState, QueueConfig, WorkContext, WorkOutcome, Workers,
};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

const WAIT: Duration = Duration::from_secs(10);

/// How an attempt ends once it's released.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
enum Ending {
    Cancel,
    Complete,
    Discard,
    Fail,
    Snooze,
}

#[derive(Clone, Debug, Deserialize, JobArgs, Serialize)]
#[river(kind = "superseded_attempt")]
struct SupersededArgs {
    /// Whether the first attempt completes its job in a transaction before
    /// it's released.
    complete_tx: bool,
    /// How the first attempt ends. A later one completes.
    ending: Ending,
}

/// A job that ends at once, used to know that earlier results were written.
#[derive(Clone, Debug, Deserialize, JobArgs, Serialize)]
#[river(kind = "superseded_sentinel")]
struct SentinelArgs {}

/// A set of job runs that tasks can add to and wait for.
#[derive(Clone)]
struct Runs(Arc<watch::Sender<HashSet<(i64, usize)>>>);

impl Runs {
    fn new() -> Self {
        Self(Arc::new(watch::Sender::new(HashSet::new())))
    }

    fn add(&self, id: i64, run: usize) {
        self.0.send_modify(|runs| {
            runs.insert((id, run));
        });
    }

    async fn wait_for(&self, id: i64, run: usize) {
        tokio::time::timeout(
            WAIT,
            self.0
                .subscribe()
                .wait_for(|runs| runs.contains(&(id, run))),
        )
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for run {run} of job {id}"))
        .unwrap();
    }
}

#[derive(Clone)]
enum Db {
    /// The pool and the qualified job table.
    #[cfg(all(feature = "postgres", river_postgres_tests))]
    Postgres(sqlx::PgPool, String),
    #[cfg(feature = "sqlite")]
    Sqlite(sqlx::SqlitePool),
}

impl Db {
    /// Checkpoints a cursor from within a resumable step, returning the
    /// checkpoint's own error rather than the step's.
    async fn checkpoint_tx(&self, context: &WorkContext, cursor: i64) -> Result<JobRow, Error> {
        let mut result = None;
        let step = context
            .resumable_step_with_cursor("loop", async |_: i64| {
                let checkpoint = match self {
                    #[cfg(all(feature = "postgres", river_postgres_tests))]
                    Self::Postgres(pool, _) => {
                        let mut tx = pool.begin().await.unwrap();
                        let row = context.resumable_set_step_cursor_tx(&mut tx, &cursor).await;
                        tx.commit().await.unwrap();
                        row
                    }
                    #[cfg(feature = "sqlite")]
                    Self::Sqlite(pool) => {
                        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
                        let row = context.resumable_set_step_cursor_tx(&mut tx, &cursor).await;
                        tx.commit().await.unwrap();
                        row
                    }
                };
                let failed = checkpoint.is_err();
                result = Some(checkpoint);
                if failed {
                    Err("checkpoint failed")
                } else {
                    Ok(())
                }
            })
            .await;
        let result = result.expect("the step ran");
        assert_eq!(step.is_err(), result.is_err());
        result
    }

    async fn complete_tx(&self, context: &WorkContext) -> Result<(), Error> {
        match self {
            #[cfg(all(feature = "postgres", river_postgres_tests))]
            Self::Postgres(pool, _) => {
                let mut tx = pool.begin().await.unwrap();
                context.job_complete_tx(&mut tx).await?;
                tx.commit().await.unwrap();
            }
            #[cfg(feature = "sqlite")]
            Self::Sqlite(pool) => {
                let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
                context.job_complete_tx(&mut tx).await?;
                tx.commit().await.unwrap();
            }
        }
        Ok(())
    }

    /// Makes a job available again without its attempt's knowledge, like the
    /// rescuer or a manual retry. With `give_back`, its attempt isn't counted,
    /// so that the next one has the same number.
    async fn make_available(&self, id: i64, give_back: bool) {
        self.update(
            id,
            &format!(
                "state = 'available', finalized_at = NULL, attempt = attempt - {}",
                u8::from(give_back)
            ),
        )
        .await;
    }

    async fn update(&self, id: i64, assignments: &str) {
        match self {
            #[cfg(all(feature = "postgres", river_postgres_tests))]
            Self::Postgres(pool, table) => {
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "UPDATE {table} SET {assignments} WHERE id = $1"
                )))
                .bind(id)
                .execute(pool)
                .await
                .unwrap();
            }
            #[cfg(feature = "sqlite")]
            Self::Sqlite(pool) => {
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "UPDATE river_job SET {assignments} WHERE id = ?"
                )))
                .bind(id)
                .execute(pool)
                .await
                .unwrap();
            }
        }
    }
}

/// An extension that records the jobs it's told have changed state.
#[derive(Clone, Default)]
struct RecordingPilot(Arc<Mutex<Vec<i64>>>);

impl RecordingPilot {
    /// How many times a job's state change was reported.
    fn count(&self, id: i64) -> usize {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|seen| **seen == id)
            .count()
    }
}

#[async_trait]
impl Pilot for RecordingPilot {
    fn intercepts_job_set_state(&self) -> bool {
        true
    }

    async fn after_jobs_set_state(
        &self,
        _connection: DatabaseConnection<'_>,
        params: &JobSetStateParams,
    ) -> Result<(), PilotError> {
        let mut job_ids = params.job_ids.to_vec();
        let mut row_ids = params.jobs.iter().map(|job| job.id).collect::<Vec<_>>();
        job_ids.sort_unstable();
        row_ids.sort_unstable();
        assert_eq!(job_ids, row_ids);
        self.0.lock().unwrap().extend(job_ids);
        Ok(())
    }
}

/// A started client whose jobs wait to be released.
struct Fixture {
    client: Client,
    db: Db,
    events: EventReceiver,
    handle: riverqueue::RunHandle,
    released: Runs,
    started: Runs,
}

impl Fixture {
    fn start(builder: riverqueue::ClientBuilder, db: Db) -> Self {
        let (released, started) = (Runs::new(), Runs::new());
        let mut workers = Workers::new();
        let run_counts = Arc::new(Mutex::new(HashMap::<i64, usize>::new()));
        let (worker_db, worker_released, worker_started) =
            (db.clone(), released.clone(), started.clone());
        workers
            .add_fn(move |context: WorkContext, job: Job<SupersededArgs>| {
                let (db, released, started) = (
                    worker_db.clone(),
                    worker_released.clone(),
                    worker_started.clone(),
                );
                let run = {
                    let mut run_counts = run_counts.lock().unwrap();
                    let count = run_counts.entry(job.row.id).or_default();
                    *count += 1;
                    *count
                };
                async move {
                    let id = job.row.id;
                    if run == 1 && job.args.complete_tx {
                        db.complete_tx(&context).await?;
                    }
                    started.add(id, run);
                    released.wait_for(id, run).await;
                    context.metadata_set("run", run)?;
                    if run > 1 {
                        return Ok(WorkOutcome::Complete);
                    }
                    if !job.args.complete_tx {
                        // Postgres can't store a NUL character, which mustn't matter
                        // for a result that isn't stored.
                        context.metadata_set("unstorable", "\0")?;
                    }
                    Ok::<_, BoxError>(match job.args.ending {
                        Ending::Cancel => WorkOutcome::Cancel,
                        Ending::Complete => WorkOutcome::Complete,
                        Ending::Discard => WorkOutcome::Discard,
                        Ending::Fail => return Err("failed on purpose\0".into()),
                        Ending::Snooze => WorkOutcome::Snooze(Duration::from_secs(3600)),
                    })
                }
            })
            .unwrap();
        workers
            .add_fn(|_context: WorkContext, _job: Job<SentinelArgs>| async {
                Ok::<_, BoxError>(WorkOutcome::Complete)
            })
            .unwrap();
        let client = builder
            .queue(
                "default",
                QueueConfig::new(50)
                    .with_fetch_cooldown(Duration::from_millis(1))
                    .with_fetch_poll_interval(Duration::from_millis(10)),
            )
            .workers(workers)
            .build()
            .unwrap();
        let events = client
            .subscribe(&[
                EventKind::JobCancelled,
                EventKind::JobCompleted,
                EventKind::JobFailed,
                EventKind::JobInterrupted,
                EventKind::JobSnoozed,
            ])
            .unwrap();
        let handle = client.start().unwrap();
        Self {
            client,
            db,
            events,
            handle,
            released,
            started,
        }
    }

    async fn insert(&self, args: SupersededArgs) -> i64 {
        self.client.insert(args).await.unwrap().id()
    }

    async fn job(&self, id: i64) -> JobRow {
        self.client.jobs().get(id).await.unwrap()
    }

    async fn next_event(&mut self) -> (i64, JobEventKind) {
        let event = tokio::time::timeout(WAIT, self.events.recv())
            .await
            .expect("timed out waiting for an event")
            .unwrap();
        let event = event.as_job().expect("a job event");
        (event.job.id, event.kind)
    }

    /// Waits until results sent before this call are written, and requires
    /// that they reported no events.
    async fn require_no_events(&mut self) {
        // A released worker's result reaches the completer right away.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let sentinel = self.client.insert(SentinelArgs {}).await.unwrap().id();
        assert_eq!(
            self.next_event().await,
            (sentinel, JobEventKind::Completed),
            "a superseded result reported an event"
        );
    }

    async fn stop(mut self) {
        self.handle.stop().await.unwrap();
    }
}

fn require_unchanged(before: &JobRow, after: &JobRow, context: &str) {
    assert_eq!(
        serde_json::to_value(before).unwrap(),
        serde_json::to_value(after).unwrap(),
        "{context}"
    );
}

/// However an attempt ends, a job that's already running another one doesn't
/// change, and the current attempt's own result is stored afterward.
async fn assert_superseded_results_change_nothing(builder: riverqueue::ClientBuilder, db: Db) {
    let mut fixture = Fixture::start(builder, db);
    let mut jobs = Vec::new();
    for give_back in [false, true] {
        for ending in [
            Ending::Cancel,
            Ending::Complete,
            Ending::Discard,
            Ending::Fail,
            Ending::Snooze,
        ] {
            let id = fixture
                .insert(SupersededArgs {
                    complete_tx: false,
                    ending,
                })
                .await;
            fixture.started.wait_for(id, 1).await;
            fixture.db.make_available(id, give_back).await;
            fixture.started.wait_for(id, 2).await;
            let row = fixture.job(id).await;
            assert_eq!(row.state, JobState::Running);
            assert_eq!(row.attempt, if give_back { 1 } else { 2 });
            jobs.push((
                row,
                format!("{ending:?}, attempt {}", row_attempt(give_back)),
            ));
        }
    }

    for (row, _) in &jobs {
        fixture.released.add(row.id, 1);
    }
    fixture.require_no_events().await;
    for (row, context) in &jobs {
        require_unchanged(row, &fixture.job(row.id).await, context);
    }

    for (row, context) in &jobs {
        fixture.released.add(row.id, 2);
        assert_eq!(
            fixture.next_event().await,
            (row.id, JobEventKind::Completed),
            "{context}"
        );
        let completed = fixture.job(row.id).await;
        assert_eq!(completed.state, JobState::Completed, "{context}");
        assert_eq!(completed.attempt, row.attempt, "{context}");
        assert!(completed.errors.is_empty(), "{context}");
        assert_eq!(
            completed.metadata.get::<usize>("run").unwrap(),
            Some(2),
            "{context}"
        );
    }
    fixture.stop().await;
}

const fn row_attempt(give_back: bool) -> i32 {
    if give_back { 1 } else { 2 }
}

/// The clock may be frozen, or two claims so close that their times are the
/// same. The attempt's number is then all that tells them apart.
async fn assert_attempt_number_is_compared(builder: riverqueue::ClientBuilder, db: Db) {
    let mut fixture = Fixture::start(builder, db);
    let id = fixture
        .insert(SupersededArgs {
            complete_tx: false,
            ending: Ending::Complete,
        })
        .await;
    fixture.started.wait_for(id, 1).await;
    fixture.db.update(id, "attempt = attempt + 1").await;
    let row = fixture.job(id).await;
    fixture.released.add(id, 1);
    fixture.require_no_events().await;
    require_unchanged(&row, &fixture.job(id).await, "job");
    fixture.stop().await;
}

/// An attempt can't checkpoint a resumable step once the job was claimed for
/// another attempt, whose own progress it would replace. Until then it can, even
/// if it was rescued, which saves the next attempt from repeating the work.
async fn assert_checkpoint_needs_current_attempt(builder: riverqueue::ClientBuilder, db: Db) {
    let client = builder.build().unwrap();
    for give_back in [false, true] {
        let id = client.insert(SentinelArgs {}).await.unwrap().id();
        let (_, superseded) = riverqueue::__private::claim_job_for_test(&client, id)
            .await
            .unwrap();
        // SQLite times have millisecond precision.
        tokio::time::sleep(Duration::from_millis(5)).await;
        db.make_available(id, give_back).await;
        let (row, current) = riverqueue::__private::claim_job_for_test(&client, id)
            .await
            .unwrap();
        assert_eq!(row.attempt, row_attempt(give_back));
        let row = db.checkpoint_tx(&current, 20).await.unwrap();

        let error = db.checkpoint_tx(&superseded, 10).await.unwrap_err();
        assert!(matches!(error, Error::JobAttemptNotCurrent), "{error:?}");
        require_unchanged(&row, &client.jobs().get(id).await.unwrap(), "running");

        db.complete_tx(&current).await.unwrap();
        let row = client.jobs().get(id).await.unwrap();
        assert_eq!(
            row.metadata
                .get::<serde_json::Value>("river:resumable_cursor")
                .unwrap(),
            Some(serde_json::json!({"loop": 20}))
        );
    }

    let id = client.insert(SentinelArgs {}).await.unwrap().id();
    let (_, rescued) = riverqueue::__private::claim_job_for_test(&client, id)
        .await
        .unwrap();
    db.make_available(id, false).await;
    let row = db.checkpoint_tx(&rescued, 10).await.unwrap();
    assert_eq!(row.state, JobState::Available);

    let id = client.insert(SentinelArgs {}).await.unwrap().id();
    let (_, deleted) = riverqueue::__private::claim_job_for_test(&client, id)
        .await
        .unwrap();
    db.make_available(id, false).await;
    client.jobs().delete(id).await.unwrap();
    let error = db.checkpoint_tx(&deleted, 10).await.unwrap_err();
    assert!(matches!(error, Error::NotFound(_)), "{error:?}");
}

/// Extensions aren't told about a superseded attempt's result, which they could
/// otherwise take for the end of the job's current attempt.
async fn assert_extensions_skip_superseded_results(builder: riverqueue::ClientBuilder, db: Db) {
    let pilot = RecordingPilot::default();
    let mut fixture = Fixture::start(builder.pilot(pilot.clone()), db.clone());
    let id = fixture
        .insert(SupersededArgs {
            complete_tx: false,
            ending: Ending::Complete,
        })
        .await;
    fixture.started.wait_for(id, 1).await;
    fixture.db.make_available(id, false).await;
    fixture.started.wait_for(id, 2).await;
    fixture.released.add(id, 1);
    fixture.require_no_events().await;
    assert_eq!(pilot.count(id), 0);
    fixture.released.add(id, 2);
    assert_eq!(fixture.next_event().await, (id, JobEventKind::Completed));
    assert_eq!(pilot.count(id), 1);
    let client = fixture.client.clone();
    fixture.stop().await;

    let id = client.insert(SentinelArgs {}).await.unwrap().id();
    let (_, superseded) = riverqueue::__private::claim_job_for_test(&client, id)
        .await
        .unwrap();
    db.make_available(id, false).await;
    let (_, current) = riverqueue::__private::claim_job_for_test(&client, id)
        .await
        .unwrap();
    db.complete_tx(&superseded).await.unwrap_err();
    assert_eq!(pilot.count(id), 0);
    db.complete_tx(&current).await.unwrap();
    assert_eq!(pilot.count(id), 1);
}

/// An attempt that completed its job in a transaction still has its metadata
/// merged when it ends, unless the job was retried and worked again.
async fn assert_metadata_after_transactional_completion(
    builder: riverqueue::ClientBuilder,
    db: Db,
) {
    let mut fixture = Fixture::start(builder, db);
    let args = SupersededArgs {
        complete_tx: true,
        ending: Ending::Complete,
    };

    let current = fixture.insert(args.clone()).await;
    fixture.started.wait_for(current, 1).await;
    assert_eq!(fixture.job(current).await.state, JobState::Completed);
    fixture.released.add(current, 1);
    assert_eq!(
        fixture.next_event().await,
        (current, JobEventKind::Completed)
    );
    assert_eq!(
        fixture
            .job(current)
            .await
            .metadata
            .get::<usize>("run")
            .unwrap(),
        Some(1)
    );

    let superseded = fixture.insert(args).await;
    fixture.started.wait_for(superseded, 1).await;
    fixture.db.make_available(superseded, false).await;
    fixture.started.wait_for(superseded, 2).await;
    fixture.released.add(superseded, 2);
    assert_eq!(
        fixture.next_event().await,
        (superseded, JobEventKind::Completed)
    );
    let row = fixture.job(superseded).await;
    fixture.released.add(superseded, 1);
    fixture.require_no_events().await;
    require_unchanged(&row, &fixture.job(superseded).await, "metadata");
    fixture.stop().await;
}

/// An attempt can't complete its job in a transaction once the job is running
/// another attempt.
async fn assert_transactional_completion_needs_current_attempt(
    builder: riverqueue::ClientBuilder,
    db: Db,
) {
    let client = builder.build().unwrap();
    for give_back in [false, true] {
        let id = client.insert(SentinelArgs {}).await.unwrap().id();
        let (_, superseded) = riverqueue::__private::claim_job_for_test(&client, id)
            .await
            .unwrap();
        // SQLite times have millisecond precision.
        tokio::time::sleep(Duration::from_millis(5)).await;
        db.make_available(id, give_back).await;
        let (row, current) = riverqueue::__private::claim_job_for_test(&client, id)
            .await
            .unwrap();
        assert_eq!(row.attempt, row_attempt(give_back));

        let error = db.complete_tx(&superseded).await.unwrap_err();
        assert!(matches!(error, Error::JobAttemptNotCurrent), "{error:?}");
        require_unchanged(&row, &client.jobs().get(id).await.unwrap(), "job");

        db.complete_tx(&current).await.unwrap();
        let error = db.complete_tx(&superseded).await.unwrap_err();
        assert!(
            matches!(
                error,
                Error::JobNotRunning {
                    state: JobState::Completed
                }
            ),
            "{error:?}"
        );
    }
}

#[cfg(all(feature = "postgres", river_postgres_tests))]
mod postgres {
    use riverqueue::database::PostgresDatabase;

    use super::*;
    use crate::support::PostgresSchema;

    async fn setup() -> (PostgresSchema, riverqueue::ClientBuilder, Db) {
        let schema = PostgresSchema::new("superseded_attempts").await;
        let builder = Client::builder(
            PostgresDatabase::new(schema.pool.clone()).with_schema(schema.schema.clone()),
        );
        let db = Db::Postgres(schema.pool.clone(), schema.table("river_job"));
        (schema, builder, db)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn attempt_number_is_compared() {
        let (schema, builder, db) = setup().await;
        assert_attempt_number_is_compared(builder, db).await;
        schema.cleanup().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn checkpoint_needs_current_attempt() {
        let (schema, builder, db) = setup().await;
        assert_checkpoint_needs_current_attempt(builder, db).await;
        schema.cleanup().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn extensions_skip_superseded_results() {
        let (schema, builder, db) = setup().await;
        assert_extensions_skip_superseded_results(builder, db).await;
        schema.cleanup().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn metadata_after_transactional_completion() {
        let (schema, builder, db) = setup().await;
        assert_metadata_after_transactional_completion(builder, db).await;
        schema.cleanup().await;
    }

    /// A result can arrive while the job is being claimed again. It waits for
    /// the claim, and must then see that the job has moved on, and not the row
    /// as it was before the wait.
    #[tokio::test(flavor = "multi_thread")]
    async fn results_waiting_for_a_later_claim_change_nothing() {
        let (schema, builder, db) = setup().await;
        let table = schema.table("river_job");
        let mut fixture = Fixture::start(builder, db);
        let id = fixture
            .insert(SupersededArgs {
                complete_tx: true,
                ending: Ending::Complete,
            })
            .await;
        fixture.started.wait_for(id, 1).await;

        // Retries the job and claims it in a transaction that's still open.
        let mut claim = schema.pool.begin().await.unwrap();
        let claim_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *claim)
            .await
            .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {table} SET state = 'running', finalized_at = NULL, \
             attempt = attempt + 1, attempted_at = now() WHERE id = $1"
        )))
        .bind(id)
        .execute(&mut *claim)
        .await
        .unwrap();

        fixture.released.add(id, 1);
        tokio::time::timeout(WAIT, async {
            loop {
                let waiting: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                     WHERE $1 = ANY(pg_blocking_pids(pid)))",
                )
                .bind(claim_pid)
                .fetch_one(&schema.pool)
                .await
                .unwrap();
                if waiting {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the result never waited for the claim");
        claim.commit().await.unwrap();

        let row = fixture.job(id).await;
        assert_eq!((row.attempt, row.state), (2, JobState::Running));
        fixture.require_no_events().await;
        require_unchanged(&row, &fixture.job(id).await, "job");
        fixture.stop().await;
        schema.cleanup().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn superseded_results_change_nothing() {
        let (schema, builder, db) = setup().await;
        assert_superseded_results_change_nothing(builder, db).await;
        schema.cleanup().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn transactional_completion_needs_current_attempt() {
        let (schema, builder, db) = setup().await;
        assert_transactional_completion_needs_current_attempt(builder, db).await;
        schema.cleanup().await;
    }
}

#[cfg(feature = "sqlite")]
mod sqlite {
    use super::*;
    use crate::support::{sqlite_cleanup, sqlite_file_pool};

    #[tokio::test(flavor = "multi_thread")]
    async fn attempt_number_is_compared() {
        let (pool, path) = sqlite_file_pool(4).await;
        assert_attempt_number_is_compared(Client::builder(pool.clone()), Db::Sqlite(pool.clone()))
            .await;
        sqlite_cleanup(pool, path).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn checkpoint_needs_current_attempt() {
        let (pool, path) = sqlite_file_pool(4).await;
        assert_checkpoint_needs_current_attempt(
            Client::builder(pool.clone()),
            Db::Sqlite(pool.clone()),
        )
        .await;
        sqlite_cleanup(pool, path).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn extensions_skip_superseded_results() {
        let (pool, path) = sqlite_file_pool(4).await;
        assert_extensions_skip_superseded_results(
            Client::builder(pool.clone()),
            Db::Sqlite(pool.clone()),
        )
        .await;
        sqlite_cleanup(pool, path).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn metadata_after_transactional_completion() {
        let (pool, path) = sqlite_file_pool(4).await;
        assert_metadata_after_transactional_completion(
            Client::builder(pool.clone()),
            Db::Sqlite(pool.clone()),
        )
        .await;
        sqlite_cleanup(pool, path).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn superseded_results_change_nothing() {
        let (pool, path) = sqlite_file_pool(4).await;
        assert_superseded_results_change_nothing(
            Client::builder(pool.clone()),
            Db::Sqlite(pool.clone()),
        )
        .await;
        sqlite_cleanup(pool, path).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn transactional_completion_needs_current_attempt() {
        let (pool, path) = sqlite_file_pool(4).await;
        assert_transactional_completion_needs_current_attempt(
            Client::builder(pool.clone()),
            Db::Sqlite(pool.clone()),
        )
        .await;
        sqlite_cleanup(pool, path).await;
    }
}
