//! Job list ordering and keyset pagination on every backend.
//!
//! Each scenario runs against Postgres (in a unique schema, failing rather
//! than skipping when `RIVER_RUST_DATABASE_URL` is unset) and SQLite (in a
//! temporary file). Postgres scenarios build only with `--cfg river_postgres_tests`.

#![cfg(any(all(feature = "postgres", river_postgres_tests), feature = "sqlite"))]

mod support;

use jiff::{SignedDuration as Duration, Timestamp};
use riverqueue::{
    Client, InsertOpts, JobArgs, JobDeleteManyParams, JobListCursor, JobListOrderBy, JobListParams,
    JobState, SortDirection,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, JobArgs, Serialize)]
#[river(kind = "job_list_tags")]
struct TagArgs {}

/// A job to seed, with the time fields job lists order by.
#[derive(Clone, Copy)]
struct Seed {
    attempted_at: Option<Timestamp>,
    finalized_at: Option<Timestamp>,
    scheduled_at: Timestamp,
    state: JobState,
}

impl Seed {
    fn new(state: JobState) -> Self {
        Self {
            attempted_at: None,
            finalized_at: None,
            scheduled_at: now(),
            state,
        }
    }

    const fn attempted(mut self, at: Timestamp) -> Self {
        self.attempted_at = Some(at);
        self
    }

    const fn finalized(mut self, at: Timestamp) -> Self {
        self.finalized_at = Some(at);
        self
    }

    const fn scheduled(mut self, at: Timestamp) -> Self {
        self.scheduled_at = at;
        self
    }
}

/// A fixed time with millisecond precision, which both backends store
/// exactly.
fn now() -> Timestamp {
    "2026-09-09T12:00:00Z".parse::<jiff::Timestamp>().unwrap() + Duration::from_millis(123)
}

fn at(offset: Duration) -> Timestamp {
    now() + offset
}

/// Lists jobs with `order_by` and `states` in both directions, and checks
/// the full listing and a one-job-at-a-time pagination against `want_order`
/// (indexes into `seeds`, ascending). Pages alternate serialized cursors and
/// cursors built from the page's job.
async fn assert_pagination(
    client: &Client,
    ids: &[i64],
    states: &[JobState],
    order_by: JobListOrderBy,
    want_order: &[usize],
) {
    for direction in [SortDirection::Ascending, SortDirection::Descending] {
        let mut want = want_order
            .iter()
            .map(|&index| ids[index])
            .collect::<Vec<_>>();
        if direction == SortDirection::Descending {
            want.reverse();
        }
        let params = JobListParams::default()
            .states(states.iter().copied())
            .order_by(order_by)
            .direction(direction);

        let listed = client.jobs().list(params.clone()).await.unwrap();
        assert_eq!(
            listed.jobs.iter().map(|job| job.id).collect::<Vec<_>>(),
            want,
            "{direction:?} listing"
        );

        let mut got = Vec::new();
        let mut page_params = params.clone().limit(1);
        for page in 0.. {
            assert!(
                page <= want.len(),
                "{direction:?}: too many pages; got IDs so far: {got:?}"
            );
            let result = client.jobs().list(page_params).await.unwrap();
            let Some(job) = result.jobs.first() else {
                break;
            };
            got.push(job.id);
            let cursor = if page % 2 == 0 {
                let encoded = result.last_cursor.expect("nonempty page").encode();
                JobListCursor::decode(&encoded).unwrap()
            } else {
                JobListCursor::from_job(job, &params).unwrap()
            };
            page_params = params.clone().limit(1).after(cursor);
        }
        assert_eq!(got, want, "{direction:?} pagination");
    }
}

async fn list_ids(client: &Client, params: JobListParams) -> Vec<i64> {
    let listed = client.jobs().list(params).await.unwrap();
    listed.jobs.iter().map(|job| job.id).collect()
}

/// Completed jobs, two of them finalized at the same time, and others without
/// that time. A bulk delete leaves out the running one.
fn seeds_to_delete() -> [Seed; 6] {
    [
        Seed::new(JobState::Available),
        Seed::new(JobState::Completed).finalized(at(Duration::from_secs(1))),
        Seed::new(JobState::Completed).finalized(now()),
        Seed::new(JobState::Running),
        Seed::new(JobState::Completed).finalized(at(Duration::from_secs(1))),
        Seed::new(JobState::Available),
    ]
}

/// Deletes the first three jobs by `finalized_at`, the time field of completed
/// jobs, and returns their IDs.
async fn delete_three_by_time(client: &Client, direction: SortDirection) -> Vec<i64> {
    let params = JobListParams::default()
        .states([JobState::Completed, JobState::Running, JobState::Available])
        .order_by(JobListOrderBy::Time)
        .direction(direction)
        .limit(3);
    let deleted = client
        .jobs()
        .delete_many(JobDeleteManyParams::matching(params))
        .await
        .unwrap();
    deleted.iter().map(|job| job.id).collect()
}

/// Inserts a job tagged "one" and "two", one tagged "two" and "three", and one
/// without tags. Returns the IDs of the tagged ones.
async fn insert_tagged(client: &Client) -> [i64; 2] {
    let jobs = [&["one", "two"][..], &["two", "three"], &[]].map(|tags| {
        (
            TagArgs {},
            InsertOpts::default().with_tags(tags.iter().copied()),
        )
    });
    let inserted = client.insert_many(jobs).await.unwrap();
    [inserted[0].id(), inserted[1].id()]
}

/// Defines each scenario for one backend's `Fixture`.
macro_rules! scenarios {
    () => {
        /// Time ordering over running and available jobs orders every job
        /// by `attempted_at`, which is null for jobs never run.
        #[tokio::test(flavor = "multi_thread")]
        async fn mixed_states_page_by_attempted_at() {
            let fixture = Fixture::new().await;
            let ids = fixture
                .insert(&[
                    Seed::new(JobState::Running).attempted(at(Duration::from_secs(2))),
                    Seed::new(JobState::Available),
                    Seed::new(JobState::Running).attempted(at(Duration::from_secs(1))),
                    Seed::new(JobState::Available)
                        .attempted(at(-Duration::from_hours(1)))
                        .scheduled(at(Duration::from_hours(1))),
                    Seed::new(JobState::Running).attempted(at(Duration::from_secs(1))),
                    Seed::new(JobState::Available),
                ])
                .await;

            assert_pagination(
                &fixture.client,
                &ids,
                &[JobState::Running, JobState::Available],
                JobListOrderBy::Time,
                &[3, 2, 4, 0, 1, 5],
            )
            .await;

            fixture.cleanup().await;
        }

        /// Time ordering over completed and available jobs orders every job
        /// by `finalized_at`, which is null for the available ones.
        #[tokio::test(flavor = "multi_thread")]
        async fn mixed_states_page_by_finalized_at() {
            let fixture = Fixture::new().await;
            let ids = fixture
                .insert(&[
                    Seed::new(JobState::Available).scheduled(at(-Duration::from_hours(2))),
                    Seed::new(JobState::Completed)
                        .finalized(at(Duration::from_secs(1)))
                        .scheduled(at(-Duration::from_hours(3))),
                    Seed::new(JobState::Completed)
                        .finalized(now())
                        .scheduled(at(-Duration::from_hours(1))),
                    Seed::new(JobState::Available).scheduled(at(-Duration::from_hours(4))),
                    Seed::new(JobState::Completed)
                        .finalized(at(Duration::from_secs(1)))
                        .scheduled(at(-Duration::from_hours(5))),
                ])
                .await;

            assert_pagination(
                &fixture.client,
                &ids,
                &[JobState::Completed, JobState::Available],
                JobListOrderBy::Time,
                &[2, 1, 4, 0, 3],
            )
            .await;

            fixture.cleanup().await;
        }

        /// Time ordering over available and cancelled jobs orders every job
        /// by `scheduled_at`, even though a cancelled job's own time field
        /// is `finalized_at`.
        #[tokio::test(flavor = "multi_thread")]
        async fn mixed_states_page_by_scheduled_at() {
            let fixture = Fixture::new().await;
            let ids = fixture
                .insert(&[
                    Seed::new(JobState::Available).scheduled(at(Duration::from_secs(1))),
                    Seed::new(JobState::Cancelled)
                        .finalized(at(-Duration::from_hours(1)))
                        .scheduled(at(Duration::from_secs(2))),
                    Seed::new(JobState::Available).scheduled(at(Duration::from_secs(3))),
                    Seed::new(JobState::Cancelled)
                        .finalized(at(Duration::from_hours(1)))
                        .scheduled(at(Duration::from_secs(2))),
                    Seed::new(JobState::Available).scheduled(at(Duration::from_secs(4))),
                ])
                .await;

            assert_pagination(
                &fixture.client,
                &ids,
                &[JobState::Available, JobState::Cancelled],
                JobListOrderBy::Time,
                &[0, 1, 3, 2, 4],
            )
            .await;

            fixture.cleanup().await;
        }

        /// Time ordering without a state filter lists every state by
        /// `scheduled_at`, the field for available jobs.
        #[tokio::test(flavor = "multi_thread")]
        async fn time_order_without_states_pages_by_scheduled_at() {
            let fixture = Fixture::new().await;
            let ids = fixture
                .insert(&[
                    Seed::new(JobState::Available).scheduled(at(Duration::from_secs(3))),
                    Seed::new(JobState::Running)
                        .attempted(at(-Duration::from_hours(1)))
                        .scheduled(at(Duration::from_secs(1))),
                    Seed::new(JobState::Completed)
                        .finalized(at(-Duration::from_hours(1)))
                        .scheduled(at(Duration::from_secs(2))),
                    Seed::new(JobState::Scheduled).scheduled(at(Duration::from_secs(1))),
                ])
                .await;

            assert_pagination(
                &fixture.client,
                &ids,
                &[],
                JobListOrderBy::Time,
                &[1, 3, 2, 0],
            )
            .await;

            fixture.cleanup().await;
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn deletes_in_ascending_time_order() {
            let fixture = Fixture::new().await;
            let ids = fixture.insert(&seeds_to_delete()).await;
            let deleted = delete_three_by_time(&fixture.client, SortDirection::Ascending).await;
            assert_eq!(deleted, [ids[2], ids[1], ids[4]]);
            assert_eq!(
                list_ids(&fixture.client, JobListParams::default()).await,
                [ids[0], ids[3], ids[5]]
            );
            fixture.cleanup().await;
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn deletes_in_descending_time_order() {
            let fixture = Fixture::new().await;
            let ids = fixture.insert(&seeds_to_delete()).await;
            let deleted = delete_three_by_time(&fixture.client, SortDirection::Descending).await;
            assert_eq!(deleted, [ids[5], ids[0], ids[4]]);
            assert_eq!(
                list_ids(&fixture.client, JobListParams::default()).await,
                [ids[1], ids[2], ids[3]]
            );
            fixture.cleanup().await;
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn filters_by_tags() {
            let fixture = Fixture::new().await;
            let client = &fixture.client;
            let [one_two, two_three] = insert_tagged(client).await;
            let params = JobListParams::default;
            assert_eq!(
                list_ids(client, params().tags_all(["two"])).await,
                [one_two, two_three]
            );
            assert_eq!(
                list_ids(client, params().tags_all(["two", "one"])).await,
                [one_two]
            );
            assert_eq!(
                list_ids(client, params().tags_any(["one", "three"])).await,
                [one_two, two_three]
            );
            assert_eq!(
                list_ids(client, params().tags_any(["three", "four"])).await,
                [two_three]
            );
            fixture.cleanup().await;
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn combines_filters() {
            let fixture = Fixture::new().await;
            let client = &fixture.client;
            let [one_two, _] = insert_tagged(client).await;
            let params = JobListParams::default()
                .kinds(["job_list_tags"])
                .queues(["default"])
                .priorities([1])
                .states([JobState::Available])
                .tags_all(["two"])
                .tags_any(["one"]);
            assert_eq!(list_ids(client, params.clone()).await, [one_two]);
            assert_eq!(list_ids(client, params.kinds(["other"])).await, [0; 0]);
            fixture.cleanup().await;
        }
    };
}

#[cfg(all(feature = "postgres", river_postgres_tests))]
mod postgres {
    use super::*;
    use crate::support::PostgresSchema;

    struct Fixture {
        client: Client,
        schema: PostgresSchema,
    }

    impl Fixture {
        async fn new() -> Self {
            let schema = PostgresSchema::new("river_job_list").await;
            let client = Client::builder(
                riverqueue::database::PostgresDatabase::new(schema.pool.clone())
                    .with_schema(schema.schema.clone()),
            )
            .build()
            .unwrap();
            Self { client, schema }
        }

        async fn insert(&self, seeds: &[Seed]) -> Vec<i64> {
            let sql = format!(
                "INSERT INTO {} (args, attempted_at, finalized_at, kind, max_attempts, \
                 scheduled_at, state) \
                 VALUES ('{{}}', $1, $2, 'job_list', 25, $3, $4::text::{}) RETURNING id",
                self.schema.table("river_job"),
                self.schema.table("river_job_state"),
            );
            let mut ids = Vec::with_capacity(seeds.len());
            for seed in seeds {
                let id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql.clone()))
                    .bind(seed.attempted_at.map(jiff_sqlx::Timestamp::from))
                    .bind(seed.finalized_at.map(jiff_sqlx::Timestamp::from))
                    .bind(jiff_sqlx::Timestamp::from(seed.scheduled_at))
                    .bind(seed.state.as_str())
                    .fetch_one(&self.schema.pool)
                    .await
                    .unwrap();
                ids.push(id);
            }
            ids
        }

        async fn cleanup(self) {
            self.schema.cleanup().await;
        }
    }

    scenarios!();
}

#[cfg(feature = "sqlite")]
mod sqlite {
    use sqlx::SqlitePool;

    use super::*;
    use crate::support::{sqlite_cleanup, sqlite_file_pool};

    struct Fixture {
        client: Client,
        path: std::path::PathBuf,
        pool: SqlitePool,
    }

    impl Fixture {
        async fn new() -> Self {
            let (pool, path) = sqlite_file_pool(4).await;
            let client = Client::builder(pool.clone()).build().unwrap();
            Self { client, path, pool }
        }

        async fn insert(&self, seeds: &[Seed]) -> Vec<i64> {
            let time = |time: Timestamp| time.strftime("%Y-%m-%d %H:%M:%S%.3f").to_string();
            let mut ids = Vec::with_capacity(seeds.len());
            for seed in seeds {
                let id: i64 = sqlx::query_scalar(
                    "INSERT INTO river_job (args, attempt, attempted_at, attempted_by, \
                     created_at, errors, finalized_at, kind, max_attempts, metadata, priority, \
                     queue, scheduled_at, state, tags) \
                     VALUES (jsonb('{}'), 0, ?, jsonb('[]'), ?, jsonb('[]'), ?, 'job_list', 25, \
                     jsonb('{}'), 1, 'default', ?, ?, jsonb('[]')) RETURNING id",
                )
                .bind(seed.attempted_at.map(time))
                .bind(time(now()))
                .bind(seed.finalized_at.map(time))
                .bind(time(seed.scheduled_at))
                .bind(seed.state.as_str())
                .fetch_one(&self.pool)
                .await
                .unwrap();
                ids.push(id);
            }
            ids
        }

        async fn cleanup(self) {
            sqlite_cleanup(self.pool, self.path).await;
        }
    }

    scenarios!();

    /// SQLite allows 32,766 parameters in a statement.
    #[tokio::test(flavor = "multi_thread")]
    async fn filters_by_more_ids_than_parameters() {
        let fixture = Fixture::new().await;
        let ids = fixture.insert(&[Seed::new(JobState::Available)]).await;
        let params = JobListParams::default().ids(1..=40_000);
        assert_eq!(list_ids(&fixture.client, params).await, ids);
        fixture.cleanup().await;
    }
}
