//! A batch of jobs is inserted by one statement that returns them in order.
//!
//! Postgres scenarios run in a unique schema and fail rather than skip when
//! `RIVER_RUST_DATABASE_URL` is unset; SQLite scenarios use temporary files.

#![cfg(any(all(feature = "postgres", river_postgres_tests), feature = "sqlite"))]

mod support;

use jiff::{SignedDuration, Timestamp};
use riverqueue::{
    BoxError, Client, ClientBuilder, Hook, InsertContext, InsertOpts, JobArgs, JobState, UniqueOpts,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, json};

#[derive(Clone, Debug, Deserialize, JobArgs, Serialize)]
#[river(kind = "insert_many")]
struct BatchArgs {
    index: usize,
}

/// Inserts a batch in which every job has different options.
async fn keeps_each_jobs_options(client: &Client) {
    let scheduled_at =
        Timestamp::from_second((Timestamp::now() + SignedDuration::from_hours(1)).as_second())
            .unwrap();
    let unique = || InsertOpts::default().with_unique(UniqueOpts::new().with_by_args(true));
    let existing = client
        .insert(BatchArgs { index: 2 })
        .opts(unique())
        .await
        .unwrap();

    let jobs = client
        .insert_many([
            (
                BatchArgs { index: 0 },
                InsertOpts::default()
                    .with_max_attempts(100_000)
                    .with_metadata(Map::from_iter([("batch".to_owned(), json!([1, "2"]))]))
                    .with_priority(3)
                    .with_queue("other")
                    .with_tags(["one", "two"]),
            ),
            (
                BatchArgs { index: 1 },
                InsertOpts::default().with_scheduled_at(scheduled_at),
            ),
            (BatchArgs { index: 2 }, unique()),
            (BatchArgs { index: 3 }, unique()),
            (
                BatchArgs { index: 4 },
                InsertOpts::default().with_pending(true),
            ),
        ])
        .await
        .unwrap();

    assert_eq!(
        jobs.iter()
            .map(|result| (result.job.args.index, result.unique_skipped_as_duplicate))
            .collect::<Vec<_>>(),
        [(0, false), (1, false), (2, true), (3, false), (4, false)]
    );
    assert_eq!(jobs[2].id(), existing.id());
    let rows = jobs
        .iter()
        .map(|result| &result.job.row)
        .collect::<Vec<_>>();
    assert_eq!(
        rows.iter().map(|row| row.state).collect::<Vec<_>>(),
        [
            JobState::Available,
            JobState::Scheduled,
            JobState::Available,
            JobState::Available,
            JobState::Pending,
        ]
    );
    assert!(rows[0].max_attempts >= i32::from(i16::MAX));
    assert_eq!(
        rows[0].metadata.get::<serde_json::Value>("batch").unwrap(),
        Some(json!([1, "2"]))
    );
    assert_eq!(rows[0].priority, 3);
    assert_eq!(rows[0].queue, "other");
    assert_eq!(rows[0].tags, ["one", "two"]);
    assert_eq!(rows[1].scheduled_at, scheduled_at);
    assert_eq!(rows[1].tags, [""; 0]);
    assert_eq!(rows[1].unique_key, None);
    assert_eq!(rows[1].unique_states, None);
    assert_eq!(rows[3].unique_key.as_ref().map(Vec::len), Some(32));
    assert_eq!(
        rows[3].unique_states.as_deref(),
        Some(JobState::UNIQUE_DEFAULT)
    );
}

/// Adds a tag that River for Go doesn't allow, and that Postgres would store as
/// two.
struct InvalidTag;

impl Hook for InvalidTag {
    fn insert_begin(
        &self,
        insert: &mut InsertContext,
    ) -> impl Future<Output = Result<(), BoxError>> + Send {
        insert.opts.tags.push("sales,west".to_owned());
        std::future::ready(Ok(()))
    }
}

async fn validates_tags_from_hooks(builder: ClientBuilder) {
    let client = builder.hook(InvalidTag).build().unwrap();
    let error = client.insert(BatchArgs { index: 0 }).await.unwrap_err();
    assert!(
        error.to_string().contains(r#"invalid tag "sales,west""#),
        "{error}"
    );
}

#[cfg(all(feature = "postgres", river_postgres_tests))]
#[tokio::test(flavor = "multi_thread")]
async fn postgres_inserts_a_batch_with_one_statement() {
    let schema = support::PostgresSchema::new("river_insert_many").await;
    let database = riverqueue::database::PostgresDatabase::new(schema.pool.clone())
        .with_schema(schema.schema.clone());
    validates_tags_from_hooks(Client::builder(database.clone())).await;
    let client = Client::builder(database).build().unwrap();
    keeps_each_jobs_options(&client).await;

    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE {statement} (id bigint GENERATED ALWAYS AS IDENTITY); \
         CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN INSERT INTO {statement} DEFAULT VALUES; RETURN NULL; END $$; \
         CREATE TRIGGER count_statements AFTER INSERT ON {jobs} \
             FOR EACH STATEMENT EXECUTE FUNCTION {function}();",
        function = schema.table("count_statement"),
        jobs = schema.table("river_job"),
        statement = schema.table("statement"),
    )))
    .execute(&schema.pool)
    .await
    .unwrap();
    let jobs = client
        .insert_many((0..1_000).map(|index| BatchArgs { index }))
        .await
        .unwrap();
    assert!(jobs.iter().map(|result| result.job.args.index).eq(0..1_000));
    let statements: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {}",
        schema.table("statement")
    )))
    .fetch_one(&schema.pool)
    .await
    .unwrap();
    assert_eq!(statements, 1);
    schema.cleanup().await;
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn sqlite_inserts_a_batch_with_one_statement() {
    let (pool, path) = support::sqlite_file_pool(4).await;
    validates_tags_from_hooks(Client::builder(pool.clone())).await;
    let client = Client::builder(pool.clone()).build().unwrap();
    keeps_each_jobs_options(&client).await;

    let jobs = client
        .insert_many((0..1_000).map(|index| BatchArgs { index }))
        .await
        .unwrap();
    assert!(jobs.iter().map(|result| result.job.args.index).eq(0..1_000));
    // `datetime('now')` doesn't change within a statement.
    let created_at = jobs[0].job.row.created_at;
    assert!(
        jobs.iter()
            .all(|result| result.job.row.created_at == created_at)
    );
    support::sqlite_cleanup(pool, path).await;
}
