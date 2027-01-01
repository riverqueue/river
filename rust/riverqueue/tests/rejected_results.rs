//! A job's result that the database can't store doesn't keep the results of
//! other jobs from being stored.
//!
//! Postgres scenarios run in a unique schema and fail rather than skip when
//! `RIVER_RUST_DATABASE_URL` is unset; SQLite scenarios use temporary files.

#![cfg(any(all(feature = "postgres", river_postgres_tests), feature = "sqlite"))]

mod support;

use std::{convert::Infallible, time::Duration};

use riverqueue::{
    ClientBuilder, Job, JobArgs, JobState, QueueConfig, WorkContext, WorkOutcome, Workers,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Deserialize, JobArgs, Serialize)]
#[river(kind = "rejected_result")]
struct ResultArgs {
    rejected: bool,
}

/// Works a batch of jobs, a few of which record `rejected` as their output.
async fn works_the_other_jobs(builder: ClientBuilder, rejected: Value) {
    const JOBS: usize = 20;
    const REJECTED: [usize; 2] = [3, 11];

    let mut workers = Workers::new();
    workers
        .add_fn(move |context: WorkContext, job: Job<ResultArgs>| {
            if job.args.rejected {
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
    let mut ids = Vec::new();
    for index in 0..JOBS {
        let args = ResultArgs {
            rejected: REJECTED.contains(&index),
        };
        ids.push(client.insert(args).await.unwrap().id());
    }

    let mut handle = client.start().unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    for (index, id) in ids.iter().enumerate() {
        if REJECTED.contains(&index) {
            continue;
        }
        while client.jobs().get(*id).await.unwrap().state != JobState::Completed {
            assert!(
                tokio::time::Instant::now() < deadline,
                "job {index} wasn't completed"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    handle.stop().await.unwrap();

    // The rescuer finds the jobs whose results can't be stored.
    for index in REJECTED {
        let job = client.jobs().get(ids[index]).await.unwrap();
        assert_eq!(job.state, JobState::Running);
        assert!(!job.metadata.contains_key("output"));
    }
}

#[cfg(all(feature = "postgres", river_postgres_tests))]
#[tokio::test(flavor = "multi_thread")]
async fn postgres_stores_the_other_results() {
    use riverqueue::{Client, database::PostgresDatabase};

    let schema = support::PostgresSchema::new("river_rejected_results").await;
    let database = PostgresDatabase::new(schema.pool.clone()).with_schema(schema.schema.clone());
    // Postgres can't store a NUL character in JSON.
    works_the_other_jobs(Client::builder(database), "\0".into()).await;
    schema.cleanup().await;
}

/// A result whose row is locked fails its batch once `lock_timeout` passes. The
/// other results don't wait for it, and it's stored once the row is unlocked.
#[cfg(all(feature = "postgres", river_postgres_tests))]
#[tokio::test(flavor = "multi_thread")]
async fn postgres_stores_results_around_a_locked_row() {
    use std::sync::Arc;

    use riverqueue::{Client, database::PostgresDatabase};
    use tokio::sync::Semaphore;

    const JOBS: usize = 20;

    let schema = support::PostgresSchema::new("river_locked_result").await;
    let options = schema.pool.connect_options();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_with((*options).clone().options([("lock_timeout", "100ms")]))
        .await
        .unwrap();
    let started = Arc::new(Semaphore::new(0));
    let finish = Arc::new(Semaphore::new(0));
    let mut workers = Workers::new();
    let (worker_started, worker_finish) = (Arc::clone(&started), Arc::clone(&finish));
    workers
        .add_fn(move |_context: WorkContext, _job: Job<ResultArgs>| {
            let (started, finish) = (Arc::clone(&worker_started), Arc::clone(&worker_finish));
            async move {
                started.add_permits(1);
                finish.acquire().await.unwrap().forget();
                Ok::<_, Infallible>(WorkOutcome::Complete)
            }
        })
        .unwrap();
    let database = PostgresDatabase::new(pool.clone()).with_schema(schema.schema.clone());
    let client = Client::builder(database)
        .queue("default", QueueConfig::new(JOBS))
        .workers(workers)
        .build()
        .unwrap();
    // Inserted without the timeout, which a busy server could exceed.
    let database = PostgresDatabase::new(schema.pool.clone()).with_schema(schema.schema.clone());
    let inserter = Client::builder(database).build().unwrap();
    let mut ids = Vec::new();
    for _ in 0..JOBS {
        let args = ResultArgs { rejected: false };
        ids.push(inserter.insert(args).await.unwrap().id());
    }
    let locked = ids.remove(7);

    let mut handle = client.start().unwrap();
    let all_started = started.acquire_many(u32::try_from(JOBS).unwrap());
    tokio::time::timeout(Duration::from_secs(10), all_started)
        .await
        .expect("all jobs start")
        .unwrap()
        .forget();
    let mut lock = schema.pool.begin().await.unwrap();
    let sql = format!(
        "SELECT id FROM {} WHERE id = $1 FOR UPDATE",
        schema.table("river_job")
    );
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(locked)
        .execute(&mut *lock)
        .await
        .unwrap();
    finish.add_permits(JOBS);

    let completed = async |id: i64| {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        while client.jobs().get(id).await.unwrap().state != JobState::Completed {
            assert!(
                tokio::time::Instant::now() < deadline,
                "job {id} wasn't completed"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    for id in ids {
        completed(id).await;
    }
    // Longer than it takes to drop a rejected result.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        client.jobs().get(locked).await.unwrap().state,
        JobState::Running
    );
    lock.rollback().await.unwrap();
    completed(locked).await;

    handle.stop().await.unwrap();
    pool.close().await;
    schema.cleanup().await;
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn sqlite_stores_the_other_results() {
    let (pool, path) = support::sqlite_file_pool(4).await;
    // SQLite can't parse JSON that's nested this deeply.
    let nested = (0..1_001).fold(Value::Null, |value, _| Value::Array(vec![value]));
    works_the_other_jobs(riverqueue::Client::builder(pool.clone()), nested).await;
    support::sqlite_cleanup(pool, path).await;
}
