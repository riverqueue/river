//! Extension producer sessions: claims the session owns, the protocol checks
//! River applies to what it returns, per-attempt accounting through
//! `job_finished`, and configuration changes.
//!
//! Postgres scenarios run in a unique schema and fail rather than skip when
//! `RIVER_RUST_DATABASE_URL` is unset; SQLite scenarios use temporary files.

#![cfg(any(all(feature = "postgres", river_postgres_tests), feature = "sqlite"))]

mod support;

use std::{
    collections::HashMap,
    convert::Infallible,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use async_trait::async_trait;
use riverqueue::__private::{
    ClaimedJob, ClientBuilderExt, DatabaseConnection, Pilot, PilotError, PilotProducer,
    ProducerClaimContext, ProducerClaimNext, ProducerConfiguration, ProducerStartContext,
};
use riverqueue::{
    Client, Error, EventKind, ExtensionPhase, Hook, InsertOpts, Job, JobArgs, JobRow, JobState,
    Metric, QueueConfig, QueueUpdateParams, WorkContext, WorkOutcome, Workers,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{Notify, Semaphore};

const WAIT: Duration = Duration::from_secs(10);

#[derive(Clone, Debug, Deserialize, JobArgs, Serialize)]
#[river(kind = "producer_session")]
struct SessionArgs {
    fail: bool,
}

/// A job whose worker blocks its thread until released, ignoring
/// cancellation.
#[derive(Clone, Debug, Deserialize, JobArgs, Serialize)]
#[river(kind = "producer_session_blocking")]
struct BlockingArgs {}

fn fast_queue(max_workers: usize) -> QueueConfig {
    QueueConfig::new(max_workers)
        .with_fetch_cooldown(Duration::from_millis(1))
        .with_fetch_poll_interval(Duration::from_millis(10))
}

fn workers() -> Workers {
    let mut workers = Workers::new();
    workers
        .add_fn(|_context: WorkContext, job: Job<SessionArgs>| async move {
            if job.args.fail {
                return Err(std::io::Error::other("failed on purpose"));
            }
            Ok(WorkOutcome::Complete)
        })
        .unwrap();
    workers
}

/// Values recorded by a session, with a notification on every change.
struct Recorder<T> {
    changed: Notify,
    values: Mutex<Vec<T>>,
}

impl<T> Default for Recorder<T> {
    fn default() -> Self {
        Self {
            changed: Notify::new(),
            values: Mutex::new(Vec::new()),
        }
    }
}

impl<T: Clone> Recorder<T> {
    fn push(&self, value: T) {
        self.values.lock().unwrap().push(value);
        self.changed.notify_waiters();
    }

    fn snapshot(&self) -> Vec<T> {
        self.values.lock().unwrap().clone()
    }

    /// Waits until `done` holds for the recorded values.
    async fn wait_until(&self, what: &str, done: impl Fn(&[T]) -> bool) {
        tokio::time::timeout(WAIT, async {
            loop {
                let changed = self.changed.notified();
                if done(&self.values.lock().unwrap()) {
                    return;
                }
                changed.await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
    }
}

/// How [`SessionPilot`]'s sessions claim.
#[derive(Clone, Copy, Debug)]
enum Claim {
    /// River's claim in the session's own transaction.
    Standard,
    /// River's claim with an extension's smaller maximum.
    Capped(usize),
    /// River's claim, rejecting its first attempt before work.
    Reject,
    /// River's claim, requesting one delay per successful batch.
    Retry(&'static [Duration]),
    /// River's claim, returning its first job twice.
    Duplicate,
    /// River's claim, reporting its first job as still available.
    NotRunning,
    /// River's claim, reporting its first job in another queue.
    WrongQueue,
    /// River's claim, reporting its first job as last attempted by another
    /// client.
    ForeignClient,
    /// River's claim, padded with made-up jobs past the claim's limit.
    OverLimit,
    /// Available rows selected with River's projection but never claimed,
    /// decoded as far as possible.
    Unclaimed,
    /// A row without River's columns, which can't be identified.
    Unidentifiable,
}

#[derive(Clone, Copy)]
struct RecordedClaim {
    count: usize,
    finished_at: Instant,
}

/// Starts a session for every producer generation and records what River
/// tells it.
#[derive(Clone)]
struct SessionPilot {
    claim: Claim,
    claims: Arc<Recorder<RecordedClaim>>,
    configurations: Arc<Recorder<ProducerConfiguration>>,
    finished: Arc<Recorder<i64>>,
}

impl SessionPilot {
    fn new(claim: Claim) -> Self {
        Self {
            claim,
            claims: Arc::default(),
            configurations: Arc::default(),
            finished: Arc::default(),
        }
    }
}

#[async_trait]
impl Pilot for SessionPilot {
    async fn start_producer(
        &self,
        context: ProducerStartContext,
    ) -> Result<Option<Box<dyn PilotProducer>>, PilotError> {
        self.configurations.push(context.configuration);
        Ok(Some(Box::new(self.clone())))
    }
}

#[async_trait]
impl PilotProducer for SessionPilot {
    fn intercepts_claim(&self) -> bool {
        true
    }

    async fn claim(
        &self,
        context: ProducerClaimContext<'_>,
        next: ProducerClaimNext<'_>,
    ) -> Result<Vec<ClaimedJob>, PilotError> {
        let mut transaction = context.database.begin().await?;
        if matches!(self.claim, Claim::Unclaimed | Claim::Unidentifiable) {
            let jobs = raw_claim(self.claim, &mut transaction).await?;
            transaction.commit().await?;
            return Ok(jobs);
        }
        let mut jobs = match self.claim {
            Claim::Capped(maximum) => {
                next.claim_at_most(transaction.connection(), maximum)
                    .await?
            }
            _ => next.claim(transaction.connection()).await?,
        };
        transaction.commit().await?;
        self.claims.push(RecordedClaim {
            count: jobs.len(),
            finished_at: Instant::now(),
        });
        let first = jobs.first().and_then(ClaimedJob::job).cloned();
        match (self.claim, first) {
            (Claim::Reject, Some(_)) => jobs[0].reject("rejected by session".into()),
            (Claim::Duplicate, Some(first)) => jobs.push(first.into()),
            (Claim::NotRunning, Some(mut first)) => {
                first.state = JobState::Available;
                jobs[0] = first.into();
            }
            (Claim::WrongQueue, Some(mut first)) => {
                "elsewhere".clone_into(&mut first.queue);
                jobs[0] = first.into();
            }
            (Claim::ForeignClient, Some(mut first)) => {
                first.attempted_by.push("another-client".to_owned());
                jobs[0] = first.into();
            }
            (Claim::OverLimit, Some(first)) => {
                for offset in 1..=i64::try_from(context.limit)? {
                    let mut extra = first.clone();
                    extra.id += offset * 1_000_000;
                    jobs.push(extra.into());
                }
            }
            _ => {}
        }
        Ok(jobs)
    }

    fn configuration_changed(&self, configuration: &ProducerConfiguration) {
        self.configurations.push(configuration.clone());
    }

    fn job_finished(&self, job: &JobRow) {
        self.finished.push(job.id);
    }

    fn retry_after(&self) -> Option<Duration> {
        let Claim::Retry(delays) = self.claim else {
            return None;
        };
        let count = self.claims.values.lock().unwrap().len();
        delays.get(count - 1).copied()
    }
}

/// Selects rows for [`Claim::Unclaimed`] or [`Claim::Unidentifiable`]
/// without claiming anything.
async fn raw_claim(
    claim: Claim,
    transaction: &mut riverqueue::__private::PilotTransaction,
) -> Result<Vec<ClaimedJob>, PilotError> {
    let unclaimed = matches!(claim, Claim::Unclaimed);
    match transaction.connection() {
        #[cfg(feature = "postgres")]
        DatabaseConnection::Postgres(connection) => {
            let sql = if unclaimed {
                format!(
                    "SELECT {}, false AS unique_skipped_as_duplicate FROM river_job AS job \
                     WHERE state = 'available'",
                    riverqueue::__private::postgres_job_projection("job")
                )
            } else {
                "SELECT 1 AS id".to_owned()
            };
            let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
                .fetch_all(connection)
                .await?;
            Ok(rows
                .iter()
                .map(riverqueue::__private::claimed_postgres_job)
                .collect())
        }
        #[cfg(feature = "sqlite")]
        DatabaseConnection::Sqlite(connection) => {
            let sql = if unclaimed {
                format!(
                    "SELECT {} FROM river_job WHERE state = 'available'",
                    riverqueue::__private::SQLITE_JOB_COLUMNS
                )
            } else {
                "SELECT 1 AS id".to_owned()
            };
            let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
                .fetch_all(connection)
                .await?;
            Ok(rows
                .iter()
                .map(riverqueue::__private::claimed_sqlite_job)
                .collect())
        }
        #[allow(unreachable_patterns)]
        _ => unreachable!("built-in backends only"),
    }
}

fn counts(ids: &[i64]) -> HashMap<i64, usize> {
    let mut counts = HashMap::new();
    for id in ids {
        *counts.entry(*id).or_default() += 1;
    }
    counts
}

/// Hold each single-job fetch after the database returns but before the
/// producer dispatches the job. Both fetch paths emit this metric.
#[derive(Clone, Default)]
struct FetchGate {
    fetched: Arc<Notify>,
    release: Arc<Notify>,
}

impl Hook for FetchGate {
    async fn metric_emit(&self, metric: Metric) -> Result<(), riverqueue::BoxError> {
        if matches!(metric, Metric::JobGetAvailableCount(1)) {
            self.fetched.notify_one();
            self.release.notified().await;
        }
        Ok(())
    }
}

async fn wait_for_completions(completed: &mut riverqueue::EventReceiver, count: usize) {
    for _ in 0..count {
        tokio::time::timeout(WAIT, completed.recv())
            .await
            .expect("job completed")
            .unwrap();
    }
}

async fn assert_completion_during_cooldown_fills_both_slots(builder: riverqueue::ClientBuilder) {
    let pilot = SessionPilot::new(Claim::Standard);
    let client = builder
        .pilot(pilot.clone())
        .without_notifications()
        .without_leader_election()
        .queue(
            "default",
            QueueConfig::new(2)
                .with_fetch_cooldown(Duration::from_secs(2))
                .with_fetch_poll_interval(Duration::from_mins(1)),
        )
        .workers(workers())
        .build()
        .unwrap();
    client
        .insert_many((0..4).map(|_| SessionArgs { fail: false }))
        .await
        .unwrap();
    let mut completed = client.subscribe(&[EventKind::JobCompleted]).unwrap();
    let mut run = client.start().unwrap();

    // The first completion requests another fetch. The other slot should
    // be available to the same fetch when the cooldown ends.
    wait_for_completions(&mut completed, 4).await;
    run.stop().await.unwrap();
    let claims = pilot.claims.snapshot();
    assert_eq!([claims[0].count, claims[1].count], [2, 2]);
}

async fn assert_completion_during_fetch_wakes_producer(
    builder: riverqueue::ClientBuilder,
    with_session: bool,
) {
    let fetch = FetchGate::default();
    let permits = Arc::new(Semaphore::new(1));
    let worker_permits = Arc::clone(&permits);
    let mut workers = Workers::new();
    workers
        .add_fn(move |_context: WorkContext, _job: Job<SessionArgs>| {
            let permits = Arc::clone(&worker_permits);
            async move {
                permits.acquire().await.unwrap().forget();
                Ok::<_, Infallible>(WorkOutcome::Complete)
            }
        })
        .unwrap();
    let pilot = SessionPilot::new(Claim::Standard);
    let builder = if with_session {
        builder.pilot(pilot.clone())
    } else {
        builder
    };
    let client = builder
        .without_notifications()
        .without_leader_election()
        .hook(fetch.clone())
        .queue(
            "default",
            fast_queue(2).with_fetch_poll_interval(Duration::from_mins(1)),
        )
        .workers(workers)
        .build()
        .unwrap();
    client
        .insert_many((0..4).map(|_| SessionArgs { fail: false }))
        .await
        .unwrap();
    let mut completed = client.subscribe(&[EventKind::JobCompleted]).unwrap();
    let mut run = client.start().unwrap();

    // The first fetch fills both slots. Only one worker can finish, so
    // its completion starts a fetch for just the third job.
    tokio::time::timeout(WAIT, fetch.fetched.notified())
        .await
        .expect("third job fetched");
    permits.add_permits(1);
    wait_for_completions(&mut completed, 2).await;
    fetch.release.notify_one();

    // The third worker can't finish. Only the completion during the
    // fetch can wake the producer for the fourth job before the poll.
    tokio::time::timeout(WAIT, fetch.fetched.notified())
        .await
        .expect("fourth job fetched before the poll");
    fetch.release.notify_one();
    permits.add_permits(2);
    wait_for_completions(&mut completed, 2).await;
    run.stop().await.unwrap();
    if with_session {
        assert_eq!(pilot.finished.snapshot().len(), 4);
    }
}

/// Every accepted claimed row reaches `job_finished` exactly once, whatever
/// its attempt's outcome.
async fn assert_every_attempt_finishes_once(builder: riverqueue::ClientBuilder) {
    let pilot = SessionPilot::new(Claim::Standard);
    let client = builder
        .pilot(pilot.clone())
        .queue("default", fast_queue(3))
        .workers(workers())
        .build()
        .unwrap();
    let mut ids = Vec::new();
    for fail in [false, true, false, false, true] {
        // A failed job is discarded, so it can't run twice.
        ids.push(
            client
                .insert(SessionArgs { fail })
                .opts(InsertOpts::default().with_max_attempts(1))
                .await
                .unwrap()
                .id(),
        );
    }
    let mut run = client.start().unwrap();
    pilot
        .finished
        .wait_until("every attempt to finish", |finished| {
            ids.iter().all(|id| finished.contains(id))
        })
        .await;
    run.stop().await.unwrap();

    let finished = counts(&pilot.finished.snapshot());
    assert_eq!(finished.len(), ids.len(), "{finished:?}");
    assert!(finished.values().all(|count| *count == 1), "{finished:?}");
    for (index, id) in ids.iter().enumerate() {
        let expected = if matches!(index, 1 | 4) {
            JobState::Discarded
        } else {
            JobState::Completed
        };
        assert_eq!(client.jobs().get(*id).await.unwrap().state, expected);
    }
}

/// A companion extension can narrow the ordinary claim, but never widen
/// River's original limit. Zero leaves every job available.
async fn assert_standard_claim_cap(builder: riverqueue::ClientBuilder, maximum: usize) {
    let pilot = SessionPilot::new(Claim::Capped(maximum));
    let client = builder
        .pilot(pilot.clone())
        .without_leader_election()
        .queue("default", fast_queue(3))
        .workers(workers())
        .build()
        .unwrap();
    let inserted = client
        .insert_many((0..3).map(|_| SessionArgs { fail: false }))
        .await
        .unwrap();
    let mut run = client.start().unwrap();
    pilot
        .claims
        .wait_until("the first capped claim", |claims| !claims.is_empty())
        .await;
    run.stop().await.unwrap();
    assert_eq!(pilot.claims.snapshot()[0].count, maximum.min(3));
    if maximum == 0 {
        for inserted in inserted {
            assert_eq!(
                client.jobs().get(inserted.id()).await.unwrap().state,
                JobState::Available
            );
        }
    }
}

async fn assert_empty_claim_retries(builder: riverqueue::ClientBuilder) {
    const COOLDOWN: Duration = Duration::from_millis(100);
    const POLL: Duration = Duration::from_mins(1);
    const RETRY: Duration = Duration::from_secs(1);
    const DELAYS: &[Duration] = &[Duration::from_millis(1), RETRY, POLL, POLL];

    let pilot = SessionPilot::new(Claim::Retry(DELAYS));
    let queue = QueueConfig::new(1)
        .with_fetch_cooldown(COOLDOWN)
        .with_fetch_poll_interval(POLL);
    let client = builder
        .pilot(pilot.clone())
        .without_leader_election()
        .without_notifications()
        .queue("default", queue.clone())
        .workers(workers())
        .build()
        .unwrap();
    let mut run = client.start().unwrap();
    pilot
        .claims
        .wait_until("retry after an empty batch", |claims| claims.len() >= 2)
        .await;
    let claims = pilot.claims.snapshot();
    assert!(claims[1].finished_at >= claims[0].finished_at + COOLDOWN);

    // More capacity triggers a fetch before the one-second retry. Its
    // minute-long delay must not replace that earlier deadline.
    client
        .local_queues()
        .update("default", queue.with_max_workers(2))
        .unwrap();
    pilot
        .claims
        .wait_until("both the update and the pending retry", |claims| {
            claims.len() >= 4
        })
        .await;
    tokio::time::timeout(WAIT, run.stop())
        .await
        .expect("stop does not wait for the pending retry")
        .unwrap();
    let claims = pilot.claims.snapshot();
    assert_eq!(claims.len(), 4);
    assert!(claims.iter().all(|claim| claim.count == 0));
    let deadline = claims[1].finished_at + RETRY;
    assert!(claims[2].finished_at < deadline);
    assert!(claims[3].finished_at >= deadline);
}

async fn assert_partial_claim_retries(builder: riverqueue::ClientBuilder) {
    const DELAYS: &[Duration] = &[Duration::from_millis(20), Duration::ZERO];

    let pilot = SessionPilot::new(Claim::Retry(DELAYS));
    let release = Arc::new(Notify::new());
    let worker_release = Arc::clone(&release);
    let mut workers = Workers::new();
    workers
        .add_fn(move |_: WorkContext, _: Job<SessionArgs>| {
            let release = Arc::clone(&worker_release);
            async move {
                release.notified().await;
                Ok::<_, Infallible>(WorkOutcome::Complete)
            }
        })
        .unwrap();
    let client = builder
        .pilot(pilot.clone())
        .without_leader_election()
        .without_notifications()
        .queue(
            "default",
            QueueConfig::new(2)
                .with_fetch_cooldown(Duration::from_millis(1))
                .with_fetch_poll_interval(Duration::from_mins(1)),
        )
        .workers(workers)
        .build()
        .unwrap();
    client.insert(SessionArgs { fail: false }).await.unwrap();
    let mut run = client.start().unwrap();
    pilot
        .claims
        .wait_until("retry while the worker is busy", |claims| claims.len() >= 2)
        .await;
    let claims = pilot.claims.snapshot();
    assert_eq!(claims[0].count, 1);
    assert_eq!(claims[1].count, 0);
    assert!(
        tokio::time::timeout(
            Duration::from_millis(100),
            pilot
                .claims
                .wait_until("another claim", |claims| claims.len() > 2),
        )
        .await
        .is_err(),
        "zero must not schedule another retry"
    );
    release.notify_one();
    run.stop().await.unwrap();
}

/// An attempt whose worker outlives its abort during shutdown leaves its job
/// running for the rescuer, but still finishes in the session, so the
/// extension doesn't count it against the queue for the rest of the run.
async fn assert_abandoned_attempts_finish(builder: riverqueue::ClientBuilder) {
    let pilot = SessionPilot::new(Claim::Standard);
    let (release, blocked) = std::sync::mpsc::channel::<()>();
    let blocked = Arc::new(Mutex::new(blocked));
    let started = Arc::new(Notify::new());
    let mut workers = Workers::new();
    let worker_started = Arc::clone(&started);
    workers
        .add_fn(move |_context: WorkContext, _job: Job<BlockingArgs>| {
            let blocked = Arc::clone(&blocked);
            let started = Arc::clone(&worker_started);
            async move {
                started.notify_one();
                // Blocks the worker's thread, so neither cancellation nor
                // an abort can end it.
                let _ = blocked.lock().unwrap().recv();
                Ok::<_, Infallible>(WorkOutcome::Complete)
            }
        })
        .unwrap();
    let client = builder
        .pilot(pilot.clone())
        .job_stuck_threshold(Duration::from_millis(50))
        .queue("default", fast_queue(1))
        .workers(workers)
        .build()
        .unwrap();
    let id = client.insert(BlockingArgs {}).await.unwrap().id();
    let mut run = client.start().unwrap();
    tokio::time::timeout(WAIT, started.notified())
        .await
        .expect("worker starts");

    tokio::time::timeout(WAIT, run.stop_and_cancel())
        .await
        .expect("client stops")
        .unwrap();
    assert_eq!(pilot.finished.snapshot(), [id]);
    assert_eq!(
        client.jobs().get(id).await.unwrap().state,
        JobState::Running
    );
    release.send(()).unwrap();
}

/// Panics while handling a failed job, which ends its attempt's task.
struct PanickingErrorHandler;

impl riverqueue::ErrorHandler for PanickingErrorHandler {
    async fn handle_error(
        &self,
        _context: &WorkContext,
        _job: &JobRow,
        _result: &riverqueue::WorkResult,
    ) -> Result<riverqueue::ErrorHandlerDecision, riverqueue::BoxError> {
        tokio::task::yield_now().await;
        panic!("error handler panicked on purpose")
    }
}

/// An attempt whose task panics, here in the client's error handler, still
/// finishes in the session.
async fn assert_panicked_attempts_finish(builder: riverqueue::ClientBuilder) {
    let pilot = SessionPilot::new(Claim::Standard);
    let client = builder
        .pilot(pilot.clone())
        .error_handler(PanickingErrorHandler)
        .queue("default", fast_queue(1))
        .workers(workers())
        .build()
        .unwrap();
    let id = client
        .insert(SessionArgs { fail: true })
        .await
        .unwrap()
        .id();
    let mut run = client.start().unwrap();
    pilot
        .finished
        .wait_until("the panicked attempt to finish", |finished| {
            finished.contains(&id)
        })
        .await;
    run.stop().await.unwrap();
    assert_eq!(pilot.finished.snapshot(), [id]);
}

/// A session result River can't accept stops the client with a protocol
/// error, and its rows never reach `job_finished`.
///
/// `corrupt` runs on the inserted job before the client starts, to make it
/// undecodable for [`Claim::Unclaimed`].
async fn assert_broken_claims_stop_the_client<F, Fut>(
    builder: impl Fn() -> riverqueue::ClientBuilder,
    claim: Claim,
    corrupt: F,
) where
    F: FnOnce(i64) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let pilot = SessionPilot::new(claim);
    let client = builder()
        .pilot(pilot.clone())
        .queue("default", fast_queue(2))
        .workers(workers())
        .build()
        .unwrap();
    let id = client
        .insert(SessionArgs { fail: false })
        .await
        .unwrap()
        .id();
    if matches!(claim, Claim::Unclaimed) {
        corrupt(id).await;
    }
    let mut run = client.start().unwrap();
    let error = tokio::time::timeout(WAIT, run.wait())
        .await
        .expect("client stops")
        .unwrap_err();
    assert!(
        matches!(
            error,
            Error::Extension {
                phase: ExtensionPhase::AddOn {
                    operation: "fetch claim"
                },
                ..
            }
        ),
        "{claim:?}: {error}"
    );
    assert!(pilot.finished.snapshot().is_empty(), "{claim:?}");
    // A committed claim is left for the rescuer. (River can't read a
    // corrupted row back.)
    if matches!(claim, Claim::Unclaimed) {
        return;
    }
    let expected = if matches!(claim, Claim::Unidentifiable) {
        JobState::Available
    } else {
        JobState::Running
    };
    assert_eq!(
        client.jobs().get(id).await.unwrap().state,
        expected,
        "{claim:?}"
    );
}

/// Every way a claim result can break the protocol.
const BROKEN_CLAIMS: [Claim; 7] = [
    Claim::Duplicate,
    Claim::NotRunning,
    Claim::WrongQueue,
    Claim::ForeignClient,
    Claim::OverLimit,
    Claim::Unclaimed,
    Claim::Unidentifiable,
];

/// Queue record changes reach the session at once, as Go's producer handles
/// `metadata_changed`, rather than at the next queue poll two seconds
/// later. A listening client learns of another client's update through the
/// control notification; a poll-only client learns of its own update through
/// a local signal.
///
/// Two consecutive updates must each arrive within 1.5 seconds. A poll could
/// catch the first by chance, but the second is made right after that poll,
/// so it would wait almost the whole interval.
async fn assert_queue_changes_reach_the_session(
    builder: impl Fn() -> riverqueue::ClientBuilder,
    poll_only: bool,
) {
    let pilot = SessionPilot::new(Claim::Standard);
    let queue = if poll_only { "poll_only" } else { "listening" };
    let mut client_builder = builder()
        .pilot(pilot.clone())
        .queue(queue, fast_queue(4))
        .workers(workers());
    if poll_only {
        client_builder = client_builder.without_notifications();
    }
    let client = client_builder.build().unwrap();
    let mut run = client.start().unwrap();
    run.wait_ready().await.unwrap();
    let started = pilot.configurations.snapshot();
    assert_eq!(started.len(), 1);
    assert_eq!(started[0].max_workers, 4);
    assert_eq!(started[0].queue.name, queue);

    let updater = if poll_only {
        client.clone()
    } else {
        builder().build().unwrap()
    };
    for value in 1..=2 {
        let metadata = json!({"value": value});
        let Value::Object(map) = metadata.clone() else {
            unreachable!()
        };
        updater
            .queues()
            .update(queue, QueueUpdateParams::new().metadata(map.clone()))
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_millis(1500),
            pilot
                .configurations
                .wait_until("the metadata change", |configurations| {
                    configurations
                        .last()
                        .is_some_and(|configuration| configuration.queue.metadata == map)
                }),
        )
        .await
        .unwrap_or_else(|_| panic!("metadata {metadata} not reported in time"));
    }
    run.stop().await.unwrap();
}

/// A job whose worker reports whether its attempt started cancelled.
#[derive(Clone, Debug, Deserialize, JobArgs, Serialize)]
#[river(kind = "producer_session_cancel_probe")]
struct CancelProbeArgs {}

/// Holds each claim that returned jobs, after it committed, until released.
#[derive(Clone, Default)]
struct GatedPilot {
    claimed: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait]
impl Pilot for GatedPilot {
    async fn start_producer(
        &self,
        _context: ProducerStartContext,
    ) -> Result<Option<Box<dyn PilotProducer>>, PilotError> {
        Ok(Some(Box::new(self.clone())))
    }
}

#[async_trait]
impl PilotProducer for GatedPilot {
    fn intercepts_claim(&self) -> bool {
        true
    }

    async fn claim(
        &self,
        context: ProducerClaimContext<'_>,
        next: ProducerClaimNext<'_>,
    ) -> Result<Vec<ClaimedJob>, PilotError> {
        let mut transaction = context.database.begin().await?;
        let jobs = next.claim(transaction.connection()).await?;
        transaction.commit().await?;
        if !jobs.is_empty() {
            self.claimed.notify_one();
            self.release.notified().await;
        }
        Ok(jobs)
    }
}

/// A cancellation that arrives after a job is claimed but before its attempt
/// is registered still reaches the attempt, like Go's producer keeping
/// cancellations received during a fetch. The client is poll-only, so
/// cancelling through it signals its producer directly and the cancellation
/// is handled before the claim is released.
async fn assert_cancellation_during_claim_reaches_the_attempt(builder: riverqueue::ClientBuilder) {
    let pilot = GatedPilot::default();
    let mut workers = Workers::new();
    workers
        .add_fn(
            |context: WorkContext, _job: Job<CancelProbeArgs>| async move {
                if context.cancellation_token().is_cancelled() {
                    return Err(std::io::Error::other("started cancelled"));
                }
                Ok(WorkOutcome::Complete)
            },
        )
        .unwrap();
    let client = builder
        .pilot(pilot.clone())
        .without_notifications()
        .queue("default", fast_queue(1))
        .workers(workers)
        .build()
        .unwrap();
    let id = client.insert(CancelProbeArgs {}).await.unwrap().id();
    let mut run = client.start().unwrap();
    tokio::time::timeout(WAIT, pilot.claimed.notified())
        .await
        .expect("job claimed");

    let requested = client.jobs().cancel(id).await.unwrap();
    assert_eq!(requested.state, JobState::Running);
    pilot.release.notify_one();
    tokio::time::timeout(WAIT, async {
        while client.jobs().get(id).await.unwrap().state == JobState::Running {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("job finishes");
    run.stop().await.unwrap();

    assert_eq!(
        client.jobs().get(id).await.unwrap().state,
        JobState::Cancelled
    );
}

async fn assert_rejected_attempt_finishes(builder: riverqueue::ClientBuilder) {
    let pilot = SessionPilot::new(Claim::Reject);
    let client = builder
        .pilot(pilot.clone())
        .queue("default", fast_queue(1))
        .workers(workers())
        .build()
        .unwrap();
    let id = client
        .insert(SessionArgs { fail: false })
        .opts(InsertOpts::default().with_max_attempts(1))
        .await
        .unwrap()
        .id();
    let mut run = client.start().unwrap();
    pilot
        .finished
        .wait_until("the rejected attempt to finish", |ids| ids.contains(&id))
        .await;
    run.stop().await.unwrap();

    assert_eq!(pilot.finished.snapshot(), [id]);
    let job = client.jobs().get(id).await.unwrap();
    assert_eq!(job.state, JobState::Discarded);
    assert_eq!(job.errors[0].error, "rejected by session");
}

/// The session gets the queue metadata's stored text, as the database
/// renders it, at start and whenever it changes, including a change the
/// parsed metadata can't show. `store` writes the stored metadata from JSON
/// text; `first` and `second` parse to the same map but render differently.
async fn assert_sessions_see_metadata_text<F, Fut>(
    builder: riverqueue::ClientBuilder,
    store: F,
    first: &str,
    second: &str,
) where
    F: Fn(&'static str) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let pilot = SessionPilot::new(Claim::Standard);
    // The store writes no control notification, so only a client without a
    // notifier, which polls the queue's record, sees the change.
    let client = builder
        .pilot(pilot.clone())
        .without_notifications()
        .queue("texted", fast_queue(1))
        .workers(workers())
        .build()
        .unwrap();
    store("first").await;
    let mut run = client.start().unwrap();
    run.wait_ready().await.unwrap();
    let started = pilot.configurations.snapshot();
    assert_eq!(started[0].metadata_text, first);

    store("second").await;
    // Without a notifier, the queue's record is read again every two
    // seconds.
    pilot
        .configurations
        .wait_until("the new metadata text", |configurations| {
            configurations
                .last()
                .is_some_and(|configuration| configuration.metadata_text == second)
        })
        .await;
    let configurations = pilot.configurations.snapshot();
    assert_eq!(
        configurations.first().unwrap().queue.metadata,
        configurations.last().unwrap().queue.metadata,
        "only the text changed"
    );
    run.stop().await.unwrap();
}

#[cfg(all(feature = "postgres", river_postgres_tests))]
mod postgres {
    use riverqueue::database::PostgresDatabase;

    use super::*;
    use crate::support::PostgresSchema;

    fn builder(schema: &PostgresSchema) -> riverqueue::ClientBuilder {
        Client::builder(
            PostgresDatabase::new(schema.pool.clone()).with_schema(schema.schema.clone()),
        )
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn panicked_attempts_finish() {
        let schema = PostgresSchema::new("session_panicked").await;
        assert_panicked_attempts_finish(builder(&schema)).await;
        schema.cleanup().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn abandoned_attempts_finish() {
        let schema = PostgresSchema::new("session_abandoned").await;
        assert_abandoned_attempts_finish(builder(&schema)).await;
        schema.cleanup().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn caps_standard_claims() {
        for maximum in [0, 1, usize::MAX] {
            let schema = PostgresSchema::new("session_claim_cap").await;
            assert_standard_claim_cap(builder(&schema), maximum).await;
            schema.cleanup().await;
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn cancellation_during_claim_reaches_the_attempt() {
        let schema = PostgresSchema::new("session_claim_cancel").await;
        assert_cancellation_during_claim_reaches_the_attempt(builder(&schema)).await;
        schema.cleanup().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn broken_claims_stop_the_client() {
        for claim in BROKEN_CLAIMS {
            // The current schema, so the unqualified raw claims find it.
            let schema = PostgresSchema::current("session_broken").await;
            // Metadata that isn't an object can't be decoded.
            let (pool, table) = (schema.pool.clone(), schema.table("river_job"));
            assert_broken_claims_stop_the_client(
                || builder(&schema),
                claim,
                |id| async move {
                    sqlx::query(sqlx::AssertSqlSafe(format!(
                        "UPDATE {table} SET metadata = '[1]'::jsonb WHERE id = $1"
                    )))
                    .bind(id)
                    .execute(&pool)
                    .await
                    .unwrap();
                },
            )
            .await;
            schema.cleanup().await;
        }
    }

    #[tokio::test]
    async fn completion_during_cooldown_fills_both_slots() {
        let schema = PostgresSchema::new("session_cooldown").await;
        assert_completion_during_cooldown_fills_both_slots(builder(&schema)).await;
        schema.cleanup().await;
    }

    #[tokio::test]
    async fn completion_during_fetch_wakes_producer() {
        for with_session in [true, false] {
            let schema = PostgresSchema::new("session_fetch").await;
            assert_completion_during_fetch_wakes_producer(builder(&schema), with_session).await;
            schema.cleanup().await;
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn empty_claim_retries() {
        let schema = PostgresSchema::new("session_empty_retry").await;
        assert_empty_claim_retries(builder(&schema)).await;
        schema.cleanup().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn every_attempt_finishes_once() {
        let schema = PostgresSchema::new("session_finished").await;
        assert_every_attempt_finishes_once(builder(&schema)).await;
        schema.cleanup().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn partial_claim_retries() {
        let schema = PostgresSchema::new("session_partial_retry").await;
        assert_partial_claim_retries(builder(&schema)).await;
        schema.cleanup().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn queue_changes_reach_the_session() {
        let schema = PostgresSchema::new("session_config").await;
        assert_queue_changes_reach_the_session(|| builder(&schema), false).await;
        assert_queue_changes_reach_the_session(|| builder(&schema), true).await;
        schema.cleanup().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rejected_attempt_finishes() {
        let schema = PostgresSchema::new("session_rejected").await;
        assert_rejected_attempt_finishes(builder(&schema)).await;
        schema.cleanup().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn sessions_see_metadata_text() {
        let schema = PostgresSchema::new("session_metadata_text").await;
        let table = schema.table("river_queue");
        let pool = schema.pool.clone();
        assert_sessions_see_metadata_text(
            builder(&schema),
            |which| {
                let (table, pool) = (table.clone(), pool.clone());
                async move {
                    let metadata = if which == "first" {
                        r#"{"n": 1.0}"#
                    } else {
                        r#"{"n": 1.00}"#
                    };
                    sqlx::query(sqlx::AssertSqlSafe(format!(
                        "INSERT INTO {table} (name, created_at, metadata, updated_at) \
                         VALUES ('texted', now(), $1::jsonb, now()) \
                         ON CONFLICT (name) DO UPDATE SET metadata = excluded.metadata"
                    )))
                    .bind(metadata)
                    .execute(&pool)
                    .await
                    .unwrap();
                }
            },
            r#"{"n": 1.0}"#,
            r#"{"n": 1.00}"#,
        )
        .await;
        schema.cleanup().await;
    }
}

#[cfg(feature = "sqlite")]
mod sqlite {
    use super::*;
    use crate::support::{sqlite_cleanup, sqlite_file_pool};

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn abandoned_attempts_finish() {
        let (pool, path) = sqlite_file_pool(4).await;
        assert_abandoned_attempts_finish(Client::builder(pool.clone())).await;
        sqlite_cleanup(pool, path).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn caps_standard_claims() {
        for maximum in [0, 1, usize::MAX] {
            let (pool, path) = sqlite_file_pool(4).await;
            assert_standard_claim_cap(Client::builder(pool.clone()), maximum).await;
            sqlite_cleanup(pool, path).await;
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn cancellation_during_claim_reaches_the_attempt() {
        let (pool, path) = sqlite_file_pool(4).await;
        assert_cancellation_during_claim_reaches_the_attempt(Client::builder(pool.clone())).await;
        sqlite_cleanup(pool, path).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn broken_claims_stop_the_client() {
        for claim in BROKEN_CLAIMS {
            let (pool, path) = sqlite_file_pool(4).await;
            // Tags that aren't an array can't be decoded.
            let corrupt_pool = pool.clone();
            assert_broken_claims_stop_the_client(
                || Client::builder(pool.clone()),
                claim,
                |id| async move {
                    sqlx::query(
                        "UPDATE river_job SET tags = jsonb('{\"not\":\"an array\"}') WHERE id = ?",
                    )
                    .bind(id)
                    .execute(&corrupt_pool)
                    .await
                    .unwrap();
                },
            )
            .await;
            sqlite_cleanup(pool, path).await;
        }
    }

    #[tokio::test]
    async fn completion_during_cooldown_fills_both_slots() {
        let (pool, path) = sqlite_file_pool(4).await;
        assert_completion_during_cooldown_fills_both_slots(Client::builder(pool.clone())).await;
        sqlite_cleanup(pool, path).await;
    }

    #[tokio::test]
    async fn completion_during_fetch_wakes_producer() {
        for with_session in [true, false] {
            let (pool, path) = sqlite_file_pool(4).await;
            assert_completion_during_fetch_wakes_producer(
                Client::builder(pool.clone()),
                with_session,
            )
            .await;
            sqlite_cleanup(pool, path).await;
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn panicked_attempts_finish() {
        let (pool, path) = sqlite_file_pool(4).await;
        assert_panicked_attempts_finish(Client::builder(pool.clone())).await;
        sqlite_cleanup(pool, path).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn empty_claim_retries() {
        let (pool, path) = sqlite_file_pool(4).await;
        assert_empty_claim_retries(Client::builder(pool.clone())).await;
        sqlite_cleanup(pool, path).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn every_attempt_finishes_once() {
        let (pool, path) = sqlite_file_pool(4).await;
        assert_every_attempt_finishes_once(Client::builder(pool.clone())).await;
        sqlite_cleanup(pool, path).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn partial_claim_retries() {
        let (pool, path) = sqlite_file_pool(4).await;
        assert_partial_claim_retries(Client::builder(pool.clone())).await;
        sqlite_cleanup(pool, path).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn queue_changes_reach_the_session() {
        let (pool, path) = sqlite_file_pool(4).await;
        assert_queue_changes_reach_the_session(|| Client::builder(pool.clone()), false).await;
        assert_queue_changes_reach_the_session(|| Client::builder(pool.clone()), true).await;
        sqlite_cleanup(pool, path).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rejected_attempt_finishes() {
        let (pool, path) = sqlite_file_pool(4).await;
        assert_rejected_attempt_finishes(Client::builder(pool.clone())).await;
        sqlite_cleanup(pool, path).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn sessions_see_metadata_text() {
        let (pool, path) = sqlite_file_pool(4).await;
        let store_pool = pool.clone();
        assert_sessions_see_metadata_text(
            Client::builder(pool.clone()),
            |which| {
                let pool = store_pool.clone();
                async move {
                    let metadata = if which == "first" {
                        r#"{"b":1,"a":2}"#
                    } else {
                        r#"{"a":2,"b":1}"#
                    };
                    sqlx::query(
                        "INSERT INTO river_queue (name, metadata) VALUES ('texted', jsonb(?)) \
                         ON CONFLICT (name) DO UPDATE SET metadata = excluded.metadata",
                    )
                    .bind(metadata)
                    .execute(&pool)
                    .await
                    .unwrap();
                }
            },
            r#"{"b":1,"a":2}"#,
            r#"{"a":2,"b":1}"#,
        )
        .await;
        sqlite_cleanup(pool, path).await;
    }
}
