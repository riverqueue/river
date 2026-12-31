//! Job args can be any JSON value, not just an object.

#![cfg(any(all(feature = "postgres", river_postgres_tests), feature = "sqlite"))]

mod support;

use std::{
    convert::Infallible,
    sync::{Arc, Mutex},
    time::Duration,
};

use riverqueue::{
    Client, ClientBuilder, InsertOpts, InsertResult, Job, JobArgs, JobListParams, JobRow,
    JobUpdateParams, PeriodicJob, PeriodicJobOpts, QueueConfig, UniqueOpts, WorkContext,
    WorkOutcome, Workers, periodic::IntervalSchedule,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Clone, Debug, Deserialize, Serialize)]
struct AnyJsonArgs(Value);

impl JobArgs for AnyJsonArgs {
    const KIND: &'static str = "any_json";
}

/// Args of every JSON type, including values that are easily stored as a
/// different one. Every River implementation tests the same list in the same
/// order, so keep it matching the others.
fn values() -> Vec<Value> {
    vec![
        json!({"id": 1}),
        json!({}),
        json!([1, "2"]),
        json!([]),
        json!(3333),
        json!(1.5),
        json!("hello"),
        json!(""),
        json!("5"),
        json!("[1]"),
        json!("null"),
        json!("<a> & \u{2028}"),
        json!(true),
        json!(false),
        json!(null),
        json!({"a": [{"b": 9_007_199_254_740_993_i64}, null]}),
        json!(9_007_199_254_740_993_i64),
    ]
}

/// An empty list is a duplicate of an empty object, so it's left out here.
fn unique_values() -> Vec<Value> {
    let mut values = values();
    values.retain(|value| *value != json!([]));
    values
}

/// Every value in the order that [`exercise_any_json_args`] inserts it.
fn inserted_values() -> Vec<Value> {
    [
        values(),
        values(),
        unique_values(),
        vec![json!(["periodic"])],
    ]
    .concat()
}

fn stored_value(row: &JobRow) -> Value {
    row.decode_args::<AnyJsonArgs>().unwrap().0
}

/// Inserts, reads, updates, retries, and works a job for each value, checking
/// that it's the same JSON value each time.
async fn exercise_any_json_args(builder: ClientBuilder) {
    let worked = Arc::new(Mutex::new(Vec::new()));
    let mut workers = Workers::new();
    let worker_worked = Arc::clone(&worked);
    workers
        .add_fn(move |_context: WorkContext, job: Job<AnyJsonArgs>| {
            worker_worked.lock().unwrap().push(job.args.0.clone());
            async { Ok::<_, Infallible>(WorkOutcome::Complete) }
        })
        .unwrap();
    let client = builder
        .workers(workers)
        .queue(
            "default",
            QueueConfig::new(10)
                .with_fetch_cooldown(Duration::from_millis(1))
                .with_fetch_poll_interval(Duration::from_millis(10)),
        )
        .periodic_job(PeriodicJob::with_options(
            IntervalSchedule::new(Duration::from_hours(1)).unwrap(),
            || AnyJsonArgs(json!(["periodic"])),
            PeriodicJobOpts::new().with_run_on_start(true),
        ))
        .build()
        .unwrap();

    let mut ids = Vec::new();
    for value in values() {
        let inserted = client.insert(AnyJsonArgs(value.clone())).await.unwrap();
        assert_eq!(inserted.job.args.0, value);
        ids.push(inserted.id());
    }
    let many = client
        .insert_many(
            values()
                .into_iter()
                .map(|value| (AnyJsonArgs(value), InsertOpts::default())),
        )
        .await
        .unwrap();
    ids.extend(many.iter().map(InsertResult::id));
    let unique = InsertOpts::default().with_unique(UniqueOpts::new().with_by_args(true));
    let unique_jobs = || {
        unique_values()
            .into_iter()
            .map(|value| (AnyJsonArgs(value), unique.clone()))
            .collect::<Vec<_>>()
    };
    let inserted = client.insert_many(unique_jobs()).await.unwrap();
    assert!(
        inserted
            .iter()
            .all(|result| !result.unique_skipped_as_duplicate)
    );
    let duplicates = client.insert_many(unique_jobs()).await.unwrap();
    for (duplicate, original) in duplicates.iter().zip(&inserted) {
        assert!(duplicate.unique_skipped_as_duplicate);
        assert_eq!(duplicate.id(), original.id());
    }
    ids.extend(inserted.iter().map(InsertResult::id));

    let mut expected = inserted_values();
    expected.pop();
    for (id, value) in ids.iter().zip(&expected) {
        let jobs = client.jobs();
        assert_eq!(stored_value(&jobs.get(*id).await.unwrap()), *value);
        let updated = jobs
            .update(*id, JobUpdateParams::default().output(json!("done")))
            .await
            .unwrap();
        assert_eq!(stored_value(&updated), *value);
        assert_eq!(stored_value(&jobs.cancel(*id).await.unwrap()), *value);
        assert_eq!(stored_value(&jobs.retry(*id).await.unwrap()), *value);
    }
    let listed = client.jobs().list(JobListParams::default()).await.unwrap();
    assert_eq!(
        listed.jobs.iter().map(stored_value).collect::<Vec<_>>(),
        expected
    );

    let mut run = client.start().unwrap();
    run.wait_ready().await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while worked.lock().unwrap().len() < inserted_values().len() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("every job is worked");
    run.stop().await.unwrap();

    let sorted = |mut values: Vec<Value>| {
        values.sort_by_key(ToString::to_string);
        values
    };
    assert_eq!(
        sorted(worked.lock().unwrap().clone()),
        sorted(inserted_values())
    );
}

#[cfg(all(feature = "postgres", river_postgres_tests))]
#[tokio::test]
async fn postgres_keeps_any_json_args() {
    use riverqueue::database::PostgresDatabase;

    let schema = support::PostgresSchema::new("args_json").await;
    exercise_any_json_args(Client::builder(
        PostgresDatabase::new(schema.pool.clone()).with_schema(schema.schema.clone()),
    ))
    .await;
    let stored: Vec<Value> = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
        "SELECT args::text FROM {}.river_job ORDER BY id",
        schema.schema
    )))
    .fetch_all(&schema.pool)
    .await
    .unwrap()
    .iter()
    .map(|args| serde_json::from_str(args).unwrap())
    .collect();
    assert_eq!(stored, inserted_values());
    schema.cleanup().await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_keeps_any_json_args() {
    let (pool, path) = support::sqlite_file_pool(4).await;
    exercise_any_json_args(Client::builder(pool.clone())).await;
    let stored: Vec<Value> =
        sqlx::query_scalar::<_, String>("SELECT json(args) FROM river_job ORDER BY id")
            .fetch_all(&pool)
            .await
            .unwrap()
            .iter()
            .map(|args| serde_json::from_str(args).unwrap())
            .collect();
    assert_eq!(stored, inserted_values());
    support::sqlite_cleanup(pool, path).await;
}
