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

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn sqlite_stores_the_other_results() {
    let (pool, path) = support::sqlite_file_pool(4).await;
    // SQLite can't parse JSON that's nested this deeply.
    let nested = (0..1_001).fold(Value::Null, |value, _| Value::Array(vec![value]));
    works_the_other_jobs(riverqueue::Client::builder(pool.clone()), nested).await;
    support::sqlite_cleanup(pool, path).await;
}
