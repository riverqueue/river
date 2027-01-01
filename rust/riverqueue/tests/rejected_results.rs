//! A job's result that the database can't store, or can't store yet, doesn't
//! keep the results of other jobs from being stored.
//!
//! Postgres scenarios run in a unique schema and fail rather than skip when
//! `RIVER_RUST_DATABASE_URL` is unset; SQLite scenarios use temporary files.

#![cfg(any(all(feature = "postgres", river_postgres_tests), feature = "sqlite"))]

mod support;

use std::{convert::Infallible, time::Duration};

use riverqueue::{
    Client, ClientBuilder, Job, JobArgs, JobState, QueueConfig, WorkContext, WorkOutcome, Workers,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

const JOBS: usize = 20;
/// How long to wait for something that should happen at once.
const WAIT: Duration = Duration::from_secs(10);

#[derive(Clone, Debug, Deserialize, JobArgs, Serialize)]
#[river(kind = "rejected_result")]
struct ResultArgs {
    /// Whether this is the job whose result can't be stored.
    affected: bool,
}

/// Inserts jobs, of which only the one in the middle is affected, and returns
/// its ID and those of the others.
async fn insert_jobs(client: &Client) -> (i64, Vec<i64>) {
    let mut ids = Vec::new();
    for index in 0..JOBS {
        let affected = index == JOBS / 2;
        ids.push(client.insert(ResultArgs { affected }).await.unwrap().id());
    }
    (ids.remove(JOBS / 2), ids)
}

async fn state(client: &Client, id: i64) -> JobState {
    client.jobs().get(id).await.unwrap().state
}

async fn wait_completed(client: &Client, ids: &[i64]) {
    for &id in ids {
        tokio::time::timeout(WAIT, async {
            while state(client, id).await != JobState::Completed {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("job {id} wasn't completed"));
    }
}

/// Works jobs of which one records `rejected` as its output.
async fn stores_the_other_results(builder: ClientBuilder, rejected: Value) {
    let mut workers = Workers::new();
    workers
        .add_fn(move |context: WorkContext, job: Job<ResultArgs>| {
            if job.args.affected {
                context.record_output(&rejected).unwrap();
            }
            std::future::ready(Ok::<_, Infallible>(WorkOutcome::Complete))
        })
        .unwrap();
    let client = builder
        .queue("default", QueueConfig::new(JOBS))
        .workers(workers)
        .build()
        .unwrap();
    let (rejected_id, other_ids) = insert_jobs(&client).await;

    let mut handle = client.start().unwrap();
    wait_completed(&client, &other_ids).await;
    handle.stop().await.unwrap();

    // The rescuer finds it.
    assert_eq!(state(&client, rejected_id).await, JobState::Running);
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn sqlite_stores_the_other_results() {
    let (pool, path) = support::sqlite_file_pool(4).await;
    // SQLite can't parse JSON that's nested this deeply.
    let nested = (0..1_001).fold(Value::Null, |value, _| Value::Array(vec![value]));
    stores_the_other_results(Client::builder(pool.clone()), nested).await;
    support::sqlite_cleanup(pool, path).await;
}

#[cfg(all(feature = "postgres", river_postgres_tests))]
mod postgres {
    use riverqueue::{RunHandle, database::PostgresDatabase};
    use sqlx::{PgPool, PgTransaction};
    use tokio::sync::mpsc;

    use super::{support::PostgresSchema, *};

    #[tokio::test(flavor = "multi_thread")]
    async fn stores_the_other_results() {
        let schema = PostgresSchema::new("river_rejected_results").await;
        let database =
            PostgresDatabase::new(schema.pool.clone()).with_schema(schema.schema.clone());
        // Postgres can't store a NUL character in JSON.
        super::stores_the_other_results(Client::builder(database), "\0".into()).await;
        schema.cleanup().await;
    }

    /// Works jobs of which one has its row locked when it finishes.
    struct LockedResult {
        client: Client,
        handle: RunHandle,
        /// Holds the lock.
        lock: PgTransaction<'static>,
        locked_id: i64,
        other_ids: Vec<i64>,
    }

    impl LockedResult {
        async fn start(schema: &PostgresSchema) -> Self {
            let options = (*schema.pool.connect_options()).clone();
            let pool = PgPool::connect_lazy_with(options.options([("lock_timeout", "50ms")]));
            let database = PostgresDatabase::new(pool.clone()).with_schema(schema.schema.clone());
            let lock_sql = format!(
                "SELECT 1 FROM {} WHERE id = $1 FOR UPDATE",
                schema.table("river_job")
            );
            let (lock_sender, mut locks) = mpsc::channel(1);
            let mut workers = Workers::new();
            workers
                .add_fn(move |_context: WorkContext, job: Job<ResultArgs>| {
                    let (lock_sender, lock_sql) = (lock_sender.clone(), lock_sql.clone());
                    let pool = pool.clone();
                    async move {
                        if job.args.affected {
                            let mut lock = pool.begin().await?;
                            sqlx::query(sqlx::AssertSqlSafe(lock_sql))
                                .bind(job.id())
                                .execute(&mut *lock)
                                .await?;
                            lock_sender.send(lock).await.unwrap();
                        }
                        Ok::<_, sqlx::Error>(WorkOutcome::Complete)
                    }
                })
                .unwrap();
            let client = Client::builder(database)
                .queue("default", QueueConfig::new(JOBS))
                .workers(workers)
                .build()
                .unwrap();
            let (locked_id, other_ids) = insert_jobs(&client).await;
            let handle = client.start().unwrap();
            let lock = tokio::time::timeout(WAIT, locks.recv()).await.unwrap();
            Self {
                client,
                handle,
                lock: lock.unwrap(),
                locked_id,
                other_ids,
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn stores_a_locked_result_after_the_others() {
        let schema = PostgresSchema::new("river_locked_result").await;
        let mut jobs = LockedResult::start(&schema).await;
        wait_completed(&jobs.client, &jobs.other_ids).await;
        assert_eq!(state(&jobs.client, jobs.locked_id).await, JobState::Running);

        jobs.lock.rollback().await.unwrap();
        wait_completed(&jobs.client, &[jobs.locked_id]).await;
        jobs.handle.stop().await.unwrap();
        schema.cleanup().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn stops_while_a_result_is_locked() {
        let schema = PostgresSchema::new("river_locked_result").await;
        let mut jobs = LockedResult::start(&schema).await;
        tokio::time::timeout(WAIT, jobs.handle.stop())
            .await
            .expect("the client stops without the locked result")
            .unwrap();
        wait_completed(&jobs.client, &jobs.other_ids).await;

        jobs.lock.rollback().await.unwrap();
        schema.cleanup().await;
    }
}
