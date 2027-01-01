//! Postgres parity tests for maintenance, leadership, and storage semantics
//! that mirror the Go implementation.

#![cfg(all(feature = "postgres", river_postgres_tests))]

mod support;

use std::{
    convert::Infallible,
    future::{Future, IntoFuture},
    time::Duration,
};

use riverqueue::{
    Client, Error, Job, JobArgs, JobState, QueueConfig, WorkContext, WorkOutcome, Workers,
    database::PostgresDatabase,
};
use serde::{Deserialize, Serialize};

use support::PostgresSchema;

fn insert_only_client(database: &PostgresSchema) -> Client {
    Client::builder(
        PostgresDatabase::new(database.pool.clone()).with_schema(database.schema.clone()),
    )
    .build()
    .unwrap()
}

#[tokio::test]
async fn out_of_range_timestamps_return_decode_errors() {
    let database = PostgresSchema::new("rpp_timestamp_range").await;
    let client = insert_only_client(&database);
    let job_id = insert_raw_job(&database, "available", None).await;

    for timestamp in ["10000-01-01 00:00:00+00", "infinity", "-infinity"] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {} SET scheduled_at = $1::text::timestamptz WHERE id = $2",
            database.table("river_job")
        )))
        .bind(timestamp)
        .bind(job_id)
        .execute(&database.pool)
        .await
        .unwrap();

        let error = client.jobs().get(job_id).await.unwrap_err();
        assert!(
            matches!(error, Error::Database(sqlx::Error::ColumnDecode { .. })),
            "{timestamp}: {error}",
        );
    }

    database.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn queue_pause_and_resume() {
    let database = PostgresSchema::new("rpp_queue_pause").await;
    let client = insert_only_client(&database);

    // An unknown named queue is reported like Go's `ErrNotFound`, while `*`
    // succeeds even with no persisted queues.
    assert!(matches!(
        client.queues().pause("missing").await,
        Err(Error::NotFound(_))
    ));
    assert!(matches!(
        client.queues().resume("missing").await,
        Err(Error::NotFound(_))
    ));
    client
        .queues()
        .pause(riverqueue::QueueSelector::All)
        .await
        .unwrap();
    client
        .queues()
        .resume(riverqueue::QueueSelector::All)
        .await
        .unwrap();

    // Go accepts `|` as a queue-name separator.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {} (name, created_at, metadata, updated_at) VALUES ('tenant|emails', now(), '{{}}', now())",
        database.table("river_queue")
    )))
    .execute(&database.pool)
    .await
    .unwrap();
    client.queues().pause("tenant|emails").await.unwrap();
    assert!(
        client
            .queues()
            .get("tenant|emails")
            .await
            .unwrap()
            .paused_at
            .is_some()
    );
    // Pausing an already paused queue still addresses an existing row.
    client.queues().pause("tenant|emails").await.unwrap();
    client.queues().resume("tenant|emails").await.unwrap();
    client.queues().resume("tenant|emails").await.unwrap();
    assert!(
        client
            .queues()
            .get("tenant|emails")
            .await
            .unwrap()
            .paused_at
            .is_none()
    );

    database.cleanup().await;
}

/// Inserts a raw job row and returns its ID.
async fn insert_raw_job(
    database: &PostgresSchema,
    state: &str,
    finalized_ago_secs: Option<i64>,
) -> i64 {
    let sql = format!(
        "INSERT INTO {} (args, kind, max_attempts, state, attempt, attempted_at, finalized_at) \
         VALUES ('{{}}', 'parity_raw', 25, $1::text::{}, \
                 CASE WHEN $1 = 'running' THEN 1 ELSE 0 END, \
                 CASE WHEN $1 = 'running' THEN now() END, \
                 now() - make_interval(secs => $2::bigint)) \
         RETURNING id",
        database.table("river_job"),
        database.schema.qualify("river_job_state"),
    );
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(state)
        .bind(finalized_ago_secs)
        .fetch_one(&database.pool)
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_cancels_return_the_committed_row() {
    let database = PostgresSchema::new("rpp_cancel_race").await;
    let client = insert_only_client(&database);
    let id = insert_raw_job(&database, "scheduled", None).await;

    // Like Go's `JobCancelConcurrentRaceFreshReturn`: the loser of each race
    // must return the winner's committed row, not its own snapshot's.
    let mut first_finalized_at = None;
    for _ in 0..20 {
        let (first, second) = tokio::join!(client.jobs().cancel(id), client.jobs().cancel(id));
        let (first, second) = (first.unwrap(), second.unwrap());
        assert_eq!(first.state, JobState::Cancelled);
        assert_eq!(second.state, JobState::Cancelled);
        assert_eq!(first.finalized_at, second.finalized_at);
        let finalized_at = *first_finalized_at.get_or_insert(first.finalized_at);
        assert_eq!(
            first.finalized_at, finalized_at,
            "later cancels must not change finalized_at"
        );
    }

    database.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_retry_loser_returns_the_committed_row() {
    let database = PostgresSchema::new("rpp_retry_race").await;
    let client = insert_only_client(&database);
    let id = insert_raw_job(&database, "cancelled", Some(1)).await;

    // The winner retries in an open transaction, holding the row lock until
    // the loser waits on it, so the loser's statement snapshot predates the
    // winner's commit.
    let mut winner = riverqueue::database::begin_postgres(&database.pool)
        .await
        .unwrap();
    let retried = client.jobs().retry(id).tx(&mut winner).await.unwrap();
    assert_eq!(retried.state, JobState::Available);

    let mut loser = riverqueue::database::begin_postgres(&database.pool)
        .await
        .unwrap();
    let loser_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *loser)
        .await
        .unwrap();
    let loser_client = client.clone();
    let loser_retry = tokio::spawn(async move {
        let row = loser_client.jobs().retry(id).tx(&mut loser).await;
        loser.rollback().await.unwrap();
        row
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let wait_event_type: Option<String> =
                sqlx::query_scalar("SELECT wait_event_type FROM pg_stat_activity WHERE pid = $1")
                    .bind(loser_pid)
                    .fetch_one(&database.pool)
                    .await
                    .unwrap();
            if wait_event_type.as_deref() == Some("Lock") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the losing retry should wait on the winner's row lock");
    winner.commit().await.unwrap();

    let loser = tokio::time::timeout(Duration::from_secs(10), loser_retry)
        .await
        .expect("the losing retry should finish once the winner commits")
        .unwrap()
        .unwrap();
    assert_eq!(loser.state, JobState::Available);
    assert_eq!(loser.finalized_at, None);

    database.cleanup().await;
}

/// Runs `request` while another transaction holds the jobs that `change`
/// changes, and commits that transaction once the request waits for it. The
/// request's snapshot is then from before the change.
async fn change_while_waiting<T>(
    database: &PostgresSchema,
    change: String,
    request: impl Future<Output = T>,
) -> T {
    let mut changing = database.pool.begin().await.unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *changing)
        .await
        .unwrap();
    let changed = sqlx::query(sqlx::AssertSqlSafe(change))
        .execute(&mut *changing)
        .await
        .unwrap();
    assert_eq!(changed.rows_affected(), 1);
    let commit = async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                 WHERE $1 = ANY(pg_blocking_pids(pid)))",
            )
            .bind(pid)
            .fetch_one(&database.pool)
            .await
            .unwrap();
            if waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        changing.commit().await.unwrap();
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(request, commit).0
    })
    .await
    .expect("the request waits for the change and then finishes")
}

/// What another client does to a job in the tests below.
fn claim(database: &PostgresSchema, id: i64) -> String {
    format!(
        "UPDATE {} SET state = 'running', attempt = attempt + 1, attempted_at = now() \
         WHERE id = {id}",
        database.table("river_job")
    )
}

fn complete(database: &PostgresSchema, id: i64) -> String {
    format!(
        "UPDATE {} SET state = 'completed', finalized_at = now() WHERE id = {id}",
        database.table("river_job")
    )
}

fn delete(database: &PostgresSchema, id: i64) -> String {
    format!(
        "DELETE FROM {} WHERE id = {id}",
        database.table("river_job")
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn delete_sees_a_concurrent_change() {
    let database = PostgresSchema::new("rpp_delete_change").await;
    let client = insert_only_client(&database);
    let request = |id| client.jobs().delete(id).into_future();

    let id = insert_raw_job(&database, "available", None).await;
    let error = change_while_waiting(&database, claim(&database, id), request(id))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::JobRunning), "{error}");

    // The same job finishes.
    let deleted = change_while_waiting(&database, complete(&database, id), request(id))
        .await
        .unwrap();
    assert_eq!(deleted.state, JobState::Completed);
    let error = client.jobs().get(id).await.unwrap_err();
    assert!(matches!(error, Error::NotFound(_)), "{error}");

    let id = insert_raw_job(&database, "available", None).await;
    let error = change_while_waiting(&database, delete(&database, id), request(id))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::NotFound(_)), "{error}");

    database.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn retry_sees_a_concurrent_change() {
    let database = PostgresSchema::new("rpp_retry_change").await;
    let client = insert_only_client(&database);
    let request = |id| client.jobs().retry(id).into_future();

    let id = insert_raw_job(&database, "retryable", None).await;
    let job = change_while_waiting(&database, claim(&database, id), request(id))
        .await
        .unwrap();
    assert_eq!((job.state, job.attempt), (JobState::Running, 1));

    // The same job finishes, so it's worked again.
    let job = change_while_waiting(&database, complete(&database, id), request(id))
        .await
        .unwrap();
    assert_eq!(job.state, JobState::Available);
    assert_eq!(job.finalized_at, None);

    let error = change_while_waiting(&database, delete(&database, id), request(id))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::NotFound(_)), "{error}");

    database.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn job_delete_many() {
    let database = PostgresSchema::new("rpp_delete_many").await;
    let client = insert_only_client(&database);

    let running = insert_raw_job(&database, "running", None).await;
    let first = insert_raw_job(&database, "available", None).await;
    let locked = insert_raw_job(&database, "completed", Some(1)).await;
    let last = insert_raw_job(&database, "cancelled", Some(1)).await;

    // Running jobs are excluded before the limit, so a limit of two deletes two
    // non-running rows even though the lowest ID is running.
    let mut blocker = database.pool.begin().await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE id = $1 FOR UPDATE",
        database.table("river_job")
    )))
    .bind(locked)
    .execute(&mut *blocker)
    .await
    .unwrap();

    // A row locked by another transaction is skipped rather than waited on.
    let deleted = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        client
            .jobs()
            .delete_many(riverqueue::JobDeleteManyParams::matching(
                riverqueue::JobListParams::default()
                    .ids([running, first, locked, last])
                    .limit(2),
            )),
    )
    .await
    .expect("bulk delete must skip locked rows instead of blocking")
    .unwrap();
    assert_eq!(
        deleted.iter().map(|job| job.id).collect::<Vec<_>>(),
        vec![first, last]
    );
    blocker.rollback().await.unwrap();

    let remaining = client
        .jobs()
        .delete_many(riverqueue::JobDeleteManyParams::all())
        .await
        .unwrap();
    assert_eq!(
        remaining.iter().map(|job| job.id).collect::<Vec<_>>(),
        vec![locked]
    );
    assert_eq!(
        client.jobs().get(running).await.unwrap().state,
        riverqueue::JobState::Running
    );

    database.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn job_list_single_finalized_state_by_time() {
    use riverqueue::{JobListOrderBy, JobListParams, JobState, SortDirection};

    let database = PostgresSchema::new("rpp_list_final").await;
    let client = insert_only_client(&database);

    let oldest = insert_raw_job(&database, "completed", Some(30)).await;
    let newest = insert_raw_job(&database, "completed", Some(10)).await;
    let middle = insert_raw_job(&database, "completed", Some(20)).await;
    let _other_state = insert_raw_job(&database, "discarded", Some(15)).await;

    for (direction, expected) in [
        (SortDirection::Ascending, vec![oldest, middle, newest]),
        (SortDirection::Descending, vec![newest, middle, oldest]),
    ] {
        let params = JobListParams::default()
            .order_by(JobListOrderBy::Time)
            .limit(2)
            .states([JobState::Completed])
            .direction(direction);
        let first_page = client.jobs().list(params.clone()).await.unwrap();
        assert_eq!(
            first_page.jobs.iter().map(|job| job.id).collect::<Vec<_>>(),
            expected[..2]
        );
        let cursor = first_page.last_cursor.unwrap();
        let second_page = client
            .jobs()
            .list(params.clone().after(cursor))
            .await
            .unwrap()
            .jobs;
        assert_eq!(
            second_page.iter().map(|job| job.id).collect::<Vec<_>>(),
            expected[2..]
        );
    }

    // Multiple states keep the generic predicate and still filter correctly.
    let params = JobListParams::default()
        .order_by(JobListOrderBy::FinalizedAt)
        .states([JobState::Completed, JobState::Discarded]);
    let both = client.jobs().list(params).await.unwrap().jobs;
    assert_eq!(both.len(), 4);

    database.cleanup().await;
}

#[derive(Clone, Debug, Deserialize, JobArgs, Serialize)]
#[river(kind = "parity_noop")]
struct NoopArgs {}

fn noop_workers() -> Workers {
    let mut workers = Workers::new();
    workers
        .add_fn(|_context: WorkContext, _job: Job<NoopArgs>| async {
            Ok::<_, Infallible>(WorkOutcome::Complete)
        })
        .unwrap();
    workers
}

async fn wait_for_job_state(client: &Client, id: i64, state: JobState) -> riverqueue::JobRow {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let row = client.jobs().get(id).await.unwrap();
            if row.state == state {
                return row;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("job {id} did not reach {state:?}"))
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_names_are_quoted_like_go() {
    // Go quotes any schema with `SafeIdentifier`; a hyphenated mixed-case
    // schema must migrate, notify, elect, and work jobs from Rust.
    let database = PostgresSchema::new("Rpp-Mixed-Schema").await;
    assert!(database.schema.as_deref().unwrap().contains('-'));
    let client = Client::builder(
        PostgresDatabase::new(database.pool.clone()).with_schema(database.schema.clone()),
    )
    .queue(
        "default",
        QueueConfig::new(1).with_fetch_poll_interval(Duration::from_mins(1)),
    )
    .workers(noop_workers())
    .build()
    .unwrap();
    let mut handle = client.start().unwrap();
    handle.wait_ready().await.unwrap();

    let inserted = client.insert(NoopArgs {}).await.unwrap();
    wait_for_job_state(&client, inserted.job.row.id, JobState::Completed).await;

    handle.stop().await.unwrap();
    database.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn extension_notify_many_is_transactional() {
    use riverqueue::__private::{
        DatabaseConfig, DatabaseConnection, NotificationTopic, notify_many,
    };

    let database = PostgresSchema::new("rpp_notify_many").await;
    let config = DatabaseConfig::Postgres {
        schema: database.schema.clone(),
    };
    let mut listener = sqlx::postgres::PgListener::connect_with(&database.pool)
        .await
        .unwrap();
    listener
        .listen(&format!(
            "{}.river_insert",
            database.schema.as_deref().unwrap()
        ))
        .await
        .unwrap();

    // A rolled-back transaction delivers nothing; the committed batch that
    // follows is therefore the first thing the listener receives.
    let mut rolled_back = database.pool.begin().await.unwrap();
    notify_many(
        DatabaseConnection::Postgres(&mut rolled_back),
        &config,
        NotificationTopic::Insert,
        &[r#"{"queue":"rolled_back"}"#.to_owned()],
    )
    .await
    .unwrap();
    rolled_back.rollback().await.unwrap();

    let mut committed = database.pool.begin().await.unwrap();
    notify_many(
        DatabaseConnection::Postgres(&mut committed),
        &config,
        NotificationTopic::Insert,
        &[
            r#"{"queue":"first"}"#.to_owned(),
            r#"{"queue":"second"}"#.to_owned(),
        ],
    )
    .await
    .unwrap();
    committed.commit().await.unwrap();

    for expected in [r#"{"queue":"first"}"#, r#"{"queue":"second"}"#] {
        let notification = tokio::time::timeout(Duration::from_secs(5), listener.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(notification.payload(), expected);
    }
    // The listener holds a pooled connection that must be returned first.
    drop(listener);
    database.cleanup().await;
}

#[tokio::test]
async fn rescue_after_defaults_and_validation_match_go() {
    use riverqueue::MaintenanceConfig;

    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://localhost/unused")
        .unwrap();
    // Like Go's `RescueStuckJobsAfter`, a rescue age shorter than the job
    // timeout is rejected, while an equal one is accepted.
    let error = Client::builder(pool.clone())
        .job_timeout(Duration::from_mins(5))
        .maintenance(MaintenanceConfig::default().with_rescue_after(Duration::from_mins(4)))
        .build()
        .unwrap_err();
    assert!(error.to_string().contains("rescue after"), "{error}");
    Client::builder(pool.clone())
        .job_timeout(Duration::from_mins(5))
        .maintenance(MaintenanceConfig::default().with_rescue_after(Duration::from_mins(5)))
        .build()
        .unwrap();
    assert_eq!(MaintenanceConfig::default().rescue_after(), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn leader_renews_while_maintenance_is_blocked() {
    use riverqueue::MaintenanceConfig;

    let database = PostgresSchema::new("rpp_slow_maintenance").await;
    insert_raw_job(&database, "completed", Some(48 * 3_600)).await;

    // Make the job cleaner's delete wait for a lock held here. A lock on the
    // expired row wouldn't work, because the cleaner skips locked rows.
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN PERFORM pg_advisory_xact_lock(472019); RETURN NULL; END $$; \
         CREATE TRIGGER block_delete BEFORE DELETE ON {table} \
             FOR EACH STATEMENT EXECUTE FUNCTION {function}()",
        function = database.table("block_delete"),
        table = database.table("river_job"),
    )))
    .execute(&database.pool)
    .await
    .unwrap();
    let mut blocker = database.pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(472019)")
        .execute(&mut *blocker)
        .await
        .unwrap();

    let client = Client::builder(
        PostgresDatabase::new(database.pool.clone()).with_schema(database.schema.clone()),
    )
    .maintenance(
        MaintenanceConfig::default()
            .with_elect_interval(Duration::from_millis(50))
            .with_job_cleaner_interval(Duration::from_millis(50)),
    )
    .queue("default", QueueConfig::new(1))
    .workers(noop_workers())
    .build()
    .unwrap();
    let mut handle = client.start().unwrap();

    let blocked_deletes = || {
        let pool = database.pool.clone();
        async move {
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE datname = current_database() AND wait_event_type = 'Lock' \
                   AND query LIKE 'DELETE FROM%river_job%'",
            )
            .fetch_one(&pool)
            .await
            .unwrap()
        }
    };
    let lease = || {
        let pool = database.pool.clone();
        let table = database.table("river_leader");
        async move {
            sqlx::query_as::<_, (jiff_sqlx::Timestamp, jiff_sqlx::Timestamp)>(sqlx::AssertSqlSafe(
                format!("SELECT elected_at, expires_at FROM {table}"),
            ))
            .fetch_optional(&pool)
            .await
            .unwrap()
        }
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while blocked_deletes().await == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the job cleaner should block on the lock");

    // The lease keeps being renewed within the same term while maintenance is
    // stuck, rather than waiting for the blocked service.
    let (elected_at, mut expires_at) = lease().await.unwrap();
    for _ in 0..3 {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let (current_elected_at, current_expires_at) = lease().await.unwrap();
                assert_eq!(current_elected_at, elected_at);
                if current_expires_at.to_jiff() > expires_at.to_jiff() {
                    expires_at = current_expires_at;
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the leader should renew while maintenance is blocked");
    }
    assert!(blocked_deletes().await > 0);

    // Shutdown cancels the blocked statement server-side instead of waiting.
    tokio::time::timeout(Duration::from_secs(10), handle.stop())
        .await
        .expect("shutdown should cancel blocked maintenance")
        .unwrap();
    assert_eq!(blocked_deletes().await, 0);
    blocker.rollback().await.unwrap();
    database.cleanup().await;
}
