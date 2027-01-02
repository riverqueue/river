//! Running job cancellations and queue controls found by polling, in clients without
//! notifications and in clients whose notification was lost, on every
//! backend.
//!
//! Postgres tests run in a unique schema and fail rather than skip when
//! `RIVER_RUST_DATABASE_URL` is unset; SQLite tests use a temporary file.

#![cfg(any(all(feature = "postgres", river_postgres_tests), feature = "sqlite"))]

mod support;

use std::{convert::Infallible, sync::Arc, time::Duration};

use async_trait::async_trait;
use riverqueue::{
    __private::{
        ClientBuilderExt, Database, Pilot, PilotError, PilotProducer, ProducerConfiguration,
        ProducerStartContext,
    },
    Client, ClientBuilder, EventKind, Job, JobArgs, JobState, QueueConfig, WorkContext,
    WorkOutcome, Workers,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{Semaphore, mpsc};

/// Every wait in these tests is bounded by this timeout. It covers a few of
/// the two-second polls for cancellation requests.
const TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Debug, Deserialize, JobArgs, Serialize)]
#[river(kind = "rust_poll_only_cancellation")]
struct WaitArgs {}

/// A migrated database on one backend.
enum Backend {
    #[cfg(all(feature = "postgres", river_postgres_tests))]
    Postgres(support::PostgresSchema),
    #[cfg(feature = "sqlite")]
    Sqlite(sqlx::SqlitePool, std::path::PathBuf),
}

impl Backend {
    fn database(&self) -> Database {
        match self {
            #[cfg(all(feature = "postgres", river_postgres_tests))]
            Self::Postgres(schema) => Database::from_source(
                riverqueue::database::PostgresDatabase::new(schema.pool.clone())
                    .with_schema(schema.schema.clone()),
            ),
            #[cfg(feature = "sqlite")]
            Self::Sqlite(pool, _) => Database::from_source(pool.clone()),
        }
    }

    async fn cleanup(self) {
        match self {
            #[cfg(all(feature = "postgres", river_postgres_tests))]
            Self::Postgres(schema) => schema.cleanup().await,
            #[cfg(feature = "sqlite")]
            Self::Sqlite(pool, path) => support::sqlite_cleanup(pool, path).await,
        }
    }

    /// Requests a job's cancellation the way `JobCancel` does, but without a
    /// notification, as if it was lost.
    async fn request_cancellation_without_notification(&self, id: i64) {
        let cancel_attempted_at = jiff::Timestamp::now().to_string();
        match self {
            #[cfg(all(feature = "postgres", river_postgres_tests))]
            Self::Postgres(schema) => {
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "UPDATE {} SET metadata = jsonb_set(metadata, '{{cancel_attempted_at}}', to_jsonb($2::text)) \
                     WHERE id = $1",
                    schema.table("river_job")
                )))
                .bind(id)
                .bind(cancel_attempted_at)
                .execute(&schema.pool)
                .await
                .unwrap();
            }
            #[cfg(feature = "sqlite")]
            Self::Sqlite(pool, _) => {
                sqlx::query(
                    "UPDATE river_job SET metadata = jsonb_set(metadata, '$.cancel_attempted_at', ?) \
                     WHERE id = ?",
                )
                .bind(cancel_attempted_at)
                .bind(id)
                .execute(pool)
                .await
                .unwrap();
            }
        }
    }
    /// Changes queue state without notifying, as if the listener were down.
    async fn set_paused_without_notification(&self, paused: bool) {
        match self {
            #[cfg(all(feature = "postgres", river_postgres_tests))]
            Self::Postgres(schema) => {
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "UPDATE {} SET paused_at = CASE WHEN $1 THEN CURRENT_TIMESTAMP ELSE NULL END, \
                     metadata = jsonb_build_object('paused', $1::boolean) WHERE name = 'default'",
                    schema.table("river_queue")
                )))
                .bind(paused)
                .execute(&schema.pool)
                .await
                .unwrap();
            }
            #[cfg(feature = "sqlite")]
            Self::Sqlite(pool, _) => {
                sqlx::query(
                    "UPDATE river_queue SET paused_at = CASE WHEN ? THEN \
                     strftime('%Y-%m-%dT%H:%M:%fZ', 'now') ELSE NULL END, \
                     metadata = jsonb_object('paused', json(CASE WHEN ? THEN 'true' ELSE 'false' END)) \
                     WHERE name = 'default'",
                )
                .bind(paused)
                .bind(paused)
                .execute(pool)
                .await
                .unwrap();
            }
        }
    }
}

/// Records metadata offered to a producer session by queue state recovery.
#[derive(Clone)]
struct QueueSettingsPilot {
    metadata: mpsc::UnboundedSender<serde_json::Map<String, serde_json::Value>>,
}

#[async_trait]
impl Pilot for QueueSettingsPilot {
    async fn start_producer(
        &self,
        _context: ProducerStartContext,
    ) -> Result<Option<Box<dyn PilotProducer>>, PilotError> {
        Ok(Some(Box::new(self.clone())))
    }
}

#[async_trait]
impl PilotProducer for QueueSettingsPilot {
    fn configuration_changed(&self, configuration: &ProducerConfiguration) {
        let _ = self.metadata.send(configuration.queue.metadata.clone());
    }
}

/// Workers that block until their attempt is cancelled, adding a permit to
/// `started` when one starts.
fn waiting_workers(started: &Arc<Semaphore>) -> Workers {
    let mut workers = Workers::new();
    let started = Arc::clone(started);
    workers
        .add_fn(move |context: WorkContext, _job: Job<WaitArgs>| {
            let started = Arc::clone(&started);
            async move {
                started.add_permits(1);
                context.cancellation_token().cancelled().await;
                // Any outcome but completion becomes the cancellation.
                Ok::<_, Infallible>(WorkOutcome::Snooze(Duration::from_hours(1)))
            }
        })
        .unwrap();
    workers
}

/// A client with notifications checks for cancellation requests only once
/// its interval (a minute by default) has passed, not on every two-second
/// tick like a client without them. A notified cancellation still arrives
/// right away.
async fn checks_for_lost_cancellations_only_after_interval(backend: Backend) {
    let started = Arc::new(Semaphore::new(0));
    let client = Client::builder(backend.database())
        .queue(riverqueue::QUEUE_DEFAULT, QueueConfig::new(1))
        .without_leader_election()
        .workers(waiting_workers(&started))
        .build()
        .unwrap();
    let mut events = client.subscribe(&[EventKind::JobCancelled]).unwrap();
    let mut run = client.start().unwrap();
    run.wait_ready().await.unwrap();

    let id = client.insert(WaitArgs {}).await.unwrap().job.row.id;
    tokio::time::timeout(TIMEOUT, started.acquire())
        .await
        .expect("the job should start")
        .unwrap()
        .forget();
    backend.request_cancellation_without_notification(id).await;
    // This spans at least one tick, on which a client without notifications
    // would have found the request.
    assert!(
        tokio::time::timeout(Duration::from_secs(3), events.recv())
            .await
            .is_err(),
        "the job shouldn't be cancelled before the interval passes"
    );

    client.jobs().cancel(id).await.unwrap();
    let event = tokio::time::timeout(TIMEOUT, events.recv())
        .await
        .expect("the job should be cancelled")
        .unwrap();
    let job = &event.as_job().expect("a job event").job;
    assert_eq!(job.id, id);
    assert_eq!(job.state, JobState::Cancelled, "{job:?}");
    tokio::time::timeout(TIMEOUT, run.stop())
        .await
        .expect("the client should stop")
        .unwrap();
    backend.cleanup().await;
}

/// A client cancels its running job once it polls a cancellation request that
/// it wasn't notified of. With `while_stopping`, it's waiting for that job to
/// finish.
async fn polls_for_cancellation(
    backend: Backend,
    configure: fn(ClientBuilder) -> ClientBuilder,
    while_stopping: bool,
) {
    let started = Arc::new(Semaphore::new(0));
    let builder = Client::builder(backend.database())
        .queue(riverqueue::QUEUE_DEFAULT, QueueConfig::new(1))
        .without_leader_election()
        .workers(waiting_workers(&started));
    let client = configure(builder).build().unwrap();
    let mut events = client.subscribe(&[EventKind::JobCancelled]).unwrap();
    let mut run = client.start().unwrap();
    run.wait_ready().await.unwrap();

    let id = client.insert(WaitArgs {}).await.unwrap().job.row.id;
    tokio::time::timeout(TIMEOUT, started.acquire())
        .await
        .expect("the job should start")
        .unwrap()
        .forget();
    if while_stopping {
        run.stopper().stop();
    }
    backend.request_cancellation_without_notification(id).await;

    let event = tokio::time::timeout(TIMEOUT, events.recv())
        .await
        .expect("the job should be cancelled")
        .unwrap();
    let job = &event.as_job().expect("a job event").job;
    assert_eq!(job.id, id);
    assert_eq!(job.state, JobState::Cancelled, "{job:?}");
    tokio::time::timeout(TIMEOUT, run.stop())
        .await
        .expect("the client should stop")
        .unwrap();
    backend.cleanup().await;
}

/// Defines the scenarios of [`polls_for_cancellation`] for one database's
/// `backend`.
macro_rules! cancellation_scenarios {
    () => {
        /// A notification can be lost, like while the notifier reconnects, so
        /// a client with notifications polls occasionally.
        #[tokio::test]
        async fn polls_for_lost_cancellation_notification() {
            let configure =
                |builder: ClientBuilder| builder.notification_poll_interval(Duration::ZERO);
            polls_for_cancellation(backend().await, configure, false).await;
        }

        #[tokio::test]
        async fn polls_without_notifications() {
            let configure = ClientBuilder::without_notifications;
            polls_for_cancellation(backend().await, configure, false).await;
        }

        /// A stopping client no longer receives notifications.
        #[tokio::test]
        async fn polls_with_notifications_while_stopping() {
            polls_for_cancellation(backend().await, |builder| builder, true).await;
        }
    };
}

/// A notifier must not disable polling of queue controls: a lost pause
/// stops claims and a lost resume starts them again without reconnecting.
async fn polls_for_lost_queue_controls(backend: Backend, poll_only: bool) {
    let started = Arc::new(Semaphore::new(0));
    let (metadata, mut metadata_updates) = mpsc::unbounded_channel();
    let builder = Client::builder(backend.database())
        .pilot(QueueSettingsPilot { metadata })
        .notification_poll_interval(Duration::ZERO)
        .queue(riverqueue::QUEUE_DEFAULT, QueueConfig::new(1))
        .without_leader_election()
        .workers(waiting_workers(&started));
    let builder = if poll_only {
        builder.without_notifications()
    } else {
        builder
    };
    let client = builder.build().unwrap();
    let mut events = client
        .subscribe(&[EventKind::QueuePaused, EventKind::QueueResumed])
        .unwrap();
    let mut run = client.start().unwrap();
    run.wait_ready().await.unwrap();

    backend.set_paused_without_notification(true).await;
    let paused = tokio::time::timeout(TIMEOUT, events.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(paused.kind(), EventKind::QueuePaused);
    assert_eq!(
        serde_json::Value::Object(
            tokio::time::timeout(TIMEOUT, metadata_updates.recv())
                .await
                .unwrap()
                .unwrap()
        ),
        serde_json::json!({"paused": true})
    );
    client.insert(WaitArgs {}).await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(100), started.acquire())
            .await
            .is_err()
    );

    backend.set_paused_without_notification(false).await;
    let resumed = tokio::time::timeout(TIMEOUT, events.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(resumed.kind(), EventKind::QueueResumed);
    assert_eq!(
        serde_json::Value::Object(
            tokio::time::timeout(TIMEOUT, metadata_updates.recv())
                .await
                .unwrap()
                .unwrap()
        ),
        serde_json::json!({"paused": false})
    );
    tokio::time::timeout(TIMEOUT, started.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    tokio::time::timeout(TIMEOUT, run.stop_and_cancel())
        .await
        .unwrap()
        .unwrap();
    backend.cleanup().await;
}

#[cfg(all(feature = "postgres", river_postgres_tests))]
mod postgres {
    use super::*;

    async fn backend() -> Backend {
        Backend::Postgres(support::PostgresSchema::new("river_poll_cancel").await)
    }

    cancellation_scenarios!();

    #[tokio::test]
    async fn checks_for_lost_cancellations_only_after_interval() {
        super::checks_for_lost_cancellations_only_after_interval(backend().await).await;
    }

    #[tokio::test]
    async fn polls_for_lost_queue_controls() {
        for poll_only in [false, true] {
            super::polls_for_lost_queue_controls(backend().await, poll_only).await;
        }
    }
}

#[cfg(feature = "sqlite")]
mod sqlite {
    use super::*;

    async fn backend() -> Backend {
        let (pool, path) = support::sqlite_file_pool(4).await;
        Backend::Sqlite(pool, path)
    }

    cancellation_scenarios!();

    #[tokio::test]
    async fn checks_for_lost_cancellations_only_after_interval() {
        super::checks_for_lost_cancellations_only_after_interval(backend().await).await;
    }

    #[tokio::test]
    async fn polls_for_lost_queue_controls() {
        for poll_only in [false, true] {
            super::polls_for_lost_queue_controls(backend().await, poll_only).await;
        }
    }
}
