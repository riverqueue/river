//! A batch of jobs is inserted by one statement that returns them in order.
//!
//! Postgres scenarios run in a unique schema and fail rather than skip when
//! `RIVER_RUST_DATABASE_URL` is unset; SQLite scenarios use temporary files.

#![cfg(any(all(feature = "postgres", river_postgres_tests), feature = "sqlite"))]

mod support;

use jiff::Timestamp;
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

fn unique() -> InsertOpts {
    InsertOpts::default().with_unique(UniqueOpts::new().with_by_args(true))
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

/// Defines each scenario for one backend's `Fixture`.
macro_rules! scenarios {
    () => {
        #[tokio::test(flavor = "multi_thread")]
        async fn keeps_each_jobs_options() {
            let fixture = Fixture::new().await;
            let client = fixture.builder().build().unwrap();
            let scheduled_at = "2100-01-02T03:04:05Z".parse::<Timestamp>().unwrap();
            let opts = [
                InsertOpts::default()
                    .with_max_attempts(3)
                    .with_metadata(Map::from_iter([("batch".to_owned(), json!([1, "2"]))]))
                    .with_priority(3)
                    .with_queue("other")
                    .with_tags(["one", "two"]),
                InsertOpts::default().with_scheduled_at(scheduled_at),
                unique(),
                InsertOpts::default().with_pending(true),
            ];
            let jobs = (0..).map(|index| BatchArgs { index }).zip(opts);
            let jobs = client.insert_many(jobs).await.unwrap();
            let [all, scheduled, unique, pending] =
                [0, 1, 2, 3].map(|index: usize| &jobs[index].job.row);

            assert_eq!(all.state, JobState::Available);
            assert_eq!(all.max_attempts, 3);
            assert_eq!(
                all.metadata.get::<serde_json::Value>("batch").unwrap(),
                Some(json!([1, "2"]))
            );
            assert_eq!(all.priority, 3);
            assert_eq!(all.queue, "other");
            assert_eq!(all.tags, ["one", "two"]);
            assert_eq!(all.unique_key, None);
            assert_eq!(all.unique_states, None);

            assert_eq!(scheduled.state, JobState::Scheduled);
            assert_eq!(scheduled.scheduled_at, scheduled_at);
            assert_eq!(scheduled.tags, [""; 0]);

            assert_eq!(unique.unique_key.as_ref().map(Vec::len), Some(32));
            assert_eq!(
                unique.unique_states.as_deref(),
                Some(JobState::UNIQUE_DEFAULT)
            );

            assert_eq!(pending.state, JobState::Pending);
            fixture.cleanup().await;
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn returns_existing_jobs_among_new_ones() {
            let fixture = Fixture::new().await;
            let client = fixture.builder().build().unwrap();
            let existing = client
                .insert(BatchArgs { index: 1 })
                .opts(unique())
                .await
                .unwrap();

            let jobs = client
                .insert_many([0, 1, 2].map(|index| (BatchArgs { index }, unique())))
                .await
                .unwrap();
            assert_eq!(
                jobs.iter()
                    .map(|result| (result.job.args.index, result.unique_skipped_as_duplicate))
                    .collect::<Vec<_>>(),
                [(0, false), (1, true), (2, false)]
            );
            assert_eq!(jobs[1].id(), existing.id());
            fixture.cleanup().await;
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn validates_tags_from_hooks() {
            let fixture = Fixture::new().await;
            let client = fixture.builder().hook(InvalidTag).build().unwrap();
            let error = client.insert(BatchArgs { index: 0 }).await.unwrap_err();
            assert!(
                error.to_string().contains(r#"invalid tag "sales,west""#),
                "{error}"
            );
            fixture.cleanup().await;
        }
    };
}

#[cfg(all(feature = "postgres", river_postgres_tests))]
mod postgres {
    use super::{support::PostgresSchema, *};

    struct Fixture(PostgresSchema);

    impl Fixture {
        async fn new() -> Self {
            Self(PostgresSchema::new("river_insert_many").await)
        }

        fn builder(&self) -> ClientBuilder {
            Client::builder(
                riverqueue::database::PostgresDatabase::new(self.0.pool.clone())
                    .with_schema(self.0.schema.clone()),
            )
        }

        async fn cleanup(self) {
            self.0.cleanup().await;
        }
    }

    scenarios!();

    #[tokio::test(flavor = "multi_thread")]
    async fn uses_one_statement() {
        let fixture = Fixture::new().await;
        // Fails a statement that doesn't insert the whole batch.
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
                 ASSERT (SELECT count(*) FROM inserted) = 1000; RETURN NULL; END $$; \
             CREATE TRIGGER whole_batch AFTER INSERT ON {jobs} REFERENCING NEW TABLE AS inserted \
                 FOR EACH STATEMENT EXECUTE FUNCTION {function}();",
            function = fixture.0.table("whole_batch"),
            jobs = fixture.0.table("river_job"),
        )))
        .execute(&fixture.0.pool)
        .await
        .unwrap();

        let client = fixture.builder().build().unwrap();
        let jobs = (0..1_000).map(|index| BatchArgs { index });
        let jobs = client.insert_many(jobs).await.unwrap();
        assert!(jobs.iter().map(|result| result.job.args.index).eq(0..1_000));
        fixture.cleanup().await;
    }
}

#[cfg(feature = "sqlite")]
mod sqlite {
    use super::*;

    struct Fixture(sqlx::SqlitePool, std::path::PathBuf);

    impl Fixture {
        async fn new() -> Self {
            let (pool, path) = support::sqlite_file_pool(4).await;
            Self(pool, path)
        }

        fn builder(&self) -> ClientBuilder {
            Client::builder(self.0.clone())
        }

        async fn cleanup(self) {
            support::sqlite_cleanup(self.0, self.1).await;
        }
    }

    scenarios!();

    #[tokio::test(flavor = "multi_thread")]
    async fn uses_one_statement() {
        let fixture = Fixture::new().await;
        let client = fixture.builder().build().unwrap();
        let jobs = (0..1_000).map(|index| BatchArgs { index });
        let jobs = client.insert_many(jobs).await.unwrap();
        assert!(jobs.iter().map(|result| result.job.args.index).eq(0..1_000));
        // `datetime('now')` doesn't change within a statement.
        let created_at = jobs[0].job.row.created_at;
        assert!(
            jobs.iter()
                .all(|result| result.job.row.created_at == created_at)
        );
        fixture.cleanup().await;
    }
}
