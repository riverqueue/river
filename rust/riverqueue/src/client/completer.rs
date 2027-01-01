//! Batched persistence of job completions.
//!
//! This mirrors River Go's `BatchCompleter`: results accumulate briefly and are
//! written with one set-state-if-running statement per batch. A database write
//! is retried with backoff, and a batch that still fails stays queued and is
//! retried again rather than being dropped, so a transient error cannot leave
//! successfully worked jobs `running` until the rescuer runs them again.

use std::collections::HashMap;
use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use futures_util::FutureExt as _;
use jiff::Timestamp;
use serde_json::{Map, Value};
#[cfg(feature = "postgres")]
use sqlx::AssertSqlSafe;
#[cfg(feature = "postgres")]
use sqlx::postgres::PgRow;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};

use crate::__private::{DatabaseConnection as PilotDatabaseConnection, JobSetStateParams};
use crate::client::attempts::remove_running_attempt;
use crate::client::backoff::exponential_backoff;
#[cfg(feature = "sqlite")]
use crate::client::sqlite_backend_error;
use crate::client::{ClientInner, RuntimeNotification, peers, tolerant_row};
#[cfg(feature = "postgres")]
use crate::client::{decode_job_row, job_projection};
use crate::database::{DatabaseKind, DatabasePool};
use crate::storage::AttemptIdentity;
use crate::{AttemptError, Error, Event, JobEventKind, JobRow, JobState, JobStatistics};

/// Most updates written by one statement, matching River Go.
pub(super) const COMPLETION_BATCH_SIZE: usize = 5_000;
/// How long sparse results coalesce before they are written.
const COMPLETION_BATCH_DELAY: Duration = Duration::from_millis(10);
/// Ready and deferred updates held before the batcher stops accepting more.
/// The bounded channel then applies backpressure to workers, as River Go's
/// backlog wait does.
pub(super) const COMPLETION_BACKLOG_LIMIT: usize = COMPLETION_BATCH_SIZE * 2;
/// Most concurrent batch writes River OSS issues on Postgres.
#[cfg(feature = "postgres")]
const COMPLETION_POSTGRES_CONCURRENCY: usize = 2;
/// Attempts in one retry cycle, matching River Go's `numRetries`.
const COMPLETION_RETRY_ATTEMPTS: u32 = 3;
/// How long after a statement timeout its result is tried again, matching how
/// often River Go writes results.
const COMPLETION_TIMED_OUT_DELAY: Duration = Duration::from_millis(250);
/// Per-attempt timeout, matching River Go's `HotOperationTimeout`.
pub(super) const HOT_OPERATION_TIMEOUT: Duration = Duration::from_secs(10);

/// One requested job state transition.
///
/// The fields follow River Go's `JobSetStateIfRunningParams`: `None` leaves
/// the corresponding column unchanged, and metadata is merged only when it is
/// not empty.
pub(super) struct CompletionUpdate {
    /// Replacement attempt, sent only for snoozes and shutdown interrupts,
    /// which return an attempt that should not count.
    pub(super) attempt: Option<i32>,
    pub(super) cancellation: CancellationToken,
    pub(super) error: Option<AttemptError>,
    pub(super) event_kind: JobEventKind,
    /// Attempt this result belongs to. The result is dropped if the job is on
    /// another attempt by the time it's written.
    pub(super) expected_attempt: AttemptIdentity,
    pub(super) finalized_at: Option<Timestamp>,
    pub(super) job_id: i64,
    pub(super) metadata: Map<String, Value>,
    pub(super) scheduled_at: Option<Timestamp>,
    pub(super) state: JobState,
    /// How often writing this result on its own ended in a statement timeout.
    pub(super) timeouts: u32,
    pub(super) timing: CompletionTiming,
    /// Set for a peer attempt's outcome, whose ownership ends as it persists.
    pub(super) peer: Option<Arc<peers::PeerCompletion>>,
}

impl CompletionUpdate {
    /// Whether a row returned by the completion shows that the job moved on to
    /// another attempt, in which case none of this update was applied.
    fn is_superseded(&self, row: &JobRow) -> bool {
        // A snooze or interrupt changes the attempt number itself.
        let applied = AttemptIdentity {
            attempt: self.attempt.or(self.expected_attempt.attempt),
            ..self.expected_attempt
        };
        !self.expected_attempt.matches(row) && !applied.matches(row)
    }
}

/// Maps a persisted row to the event it reports.
///
/// Returns `None` for `pending` and `running`: the row was moved out of the
/// requested transition by someone else (an operator, an extension, or a
/// newer attempt after a rescue), so reporting a completion would be wrong.
pub(super) fn persisted_completion_event_kind(
    state: JobState,
    requested: JobEventKind,
) -> Option<JobEventKind> {
    Some(match state {
        JobState::Available => match requested {
            JobEventKind::Failed | JobEventKind::Interrupted | JobEventKind::Snoozed => requested,
            JobEventKind::Cancelled | JobEventKind::Completed => JobEventKind::Failed,
        },
        JobState::Cancelled => JobEventKind::Cancelled,
        JobState::Completed => JobEventKind::Completed,
        JobState::Discarded | JobState::Retryable => JobEventKind::Failed,
        JobState::Scheduled => JobEventKind::Snoozed,
        JobState::Pending | JobState::Running => return None,
    })
}

pub(super) struct CompletionAttempt {
    pub(super) cancellation: CancellationToken,
    pub(super) timing: CompletionTiming,
}

#[derive(Clone, Copy)]
pub(super) struct CompletionTiming {
    pub(super) completion_started: std::time::Instant,
    pub(super) queue_wait_duration: Duration,
    pub(super) run_duration: Duration,
}

/// Persists completions until every sender is dropped and all accepted
/// updates were written or abandoned. `client_stop` is cancelled when the
/// client is asked to stop, which is before its last senders are dropped.
pub(super) async fn run_completion_batcher(
    inner: Arc<ClientInner>,
    receiver: mpsc::Receiver<CompletionUpdate>,
    client_stop: CancellationToken,
) -> Result<(), Error> {
    CompletionBatcher::new(inner)
        .run(receiver, client_stop)
        .await;
    Ok(())
}

type BatchOutcome = (Vec<CompletionUpdate>, Result<Vec<JobRow>, Error>);

pub(super) struct CompletionBatcher {
    /// Updates for jobs that already have one in `ready` or in flight. Each is
    /// written once the one before it finishes.
    deferred: HashMap<i64, VecDeque<CompletionUpdate>>,
    /// How many updates `deferred` holds for all jobs.
    deferred_len: usize,
    /// Whether ready updates may be written without waiting for a full batch.
    flush_due: bool,
    in_flight: HashSet<i64>,
    inner: Arc<ClientInner>,
    /// The last task started to write anything.
    last_task: Option<tokio::task::Id>,
    max_concurrency: usize,
    ready: HashMap<i64, CompletionUpdate>,
    ready_order: VecDeque<i64>,
    /// When to start on `timed_out` again.
    retry_at: Option<tokio::time::Instant>,
    /// How many of `timed_out` are still to be tried in this round.
    retries_due: usize,
    /// The last task started to write one of `timed_out`.
    retry_task: Option<tokio::task::Id>,
    /// Halves of batches that the database rejected, to be written next. Their
    /// jobs are still in flight.
    split: VecDeque<Vec<CompletionUpdate>>,
    /// Set once a batch fails during shutdown; remaining updates are then
    /// abandoned without being attempted, like River Go's stop path, which
    /// stops flushing at the first error.
    stop_retrying: bool,
    /// Whether the client is stopping, which must not wait for a locked row.
    stopping: bool,
    tasks: JoinSet<BatchOutcome>,
    task_ids: HashMap<tokio::task::Id, Vec<i64>>,
    /// Results that ended in a statement timeout on their own, probably because
    /// their job's row is locked. They're kept out of batches, which they'd
    /// only slow down.
    timed_out: VecDeque<CompletionUpdate>,
}

impl CompletionBatcher {
    pub(super) fn new(inner: Arc<ClientInner>) -> Self {
        let backend_concurrency = match inner.database.kind() {
            #[cfg(feature = "postgres")]
            DatabaseKind::Postgres => COMPLETION_POSTGRES_CONCURRENCY,
            #[cfg(feature = "sqlite")]
            DatabaseKind::Sqlite => 1,
        };
        // Like River Go's `completionConcurrency`, an intercepting extension
        // can only lower the backend's limit.
        let max_concurrency = if inner.pilot.intercepts_job_set_state() {
            backend_concurrency.min(inner.pilot.job_set_state_concurrency().max(1))
        } else {
            backend_concurrency
        };
        Self {
            deferred: HashMap::new(),
            deferred_len: 0,
            flush_due: false,
            in_flight: HashSet::new(),
            inner,
            last_task: None,
            max_concurrency,
            ready: HashMap::new(),
            ready_order: VecDeque::new(),
            retry_at: None,
            retries_due: 0,
            retry_task: None,
            split: VecDeque::new(),
            stop_retrying: false,
            stopping: false,
            tasks: JoinSet::new(),
            task_ids: HashMap::new(),
            timed_out: VecDeque::new(),
        }
    }

    fn backlog(&self) -> usize {
        self.ready.len() + self.deferred_len + self.timed_out.len()
    }

    /// Drops an update that will never be written, releasing its attempt.
    fn discard(&self, update: &CompletionUpdate) {
        remove_running_attempt(&self.inner.running, update.job_id, &update.cancellation);
    }

    /// Adds an update to the ready set, or defers it if the job already has one
    /// there or in flight.
    ///
    /// Two attempts of a job can finish around the same time, like when one
    /// keeps running after it's rescued. Only the database knows which is
    /// current, and a batch holds one update per job, so they're written one
    /// after the other. An update for the same attempt as another that isn't in
    /// flight replaces it.
    fn enqueue(&mut self, update: CompletionUpdate) {
        let job_id = update.job_id;
        if !self.in_flight.contains(&job_id) {
            let Some(pending) = self.ready.get_mut(&job_id) else {
                self.ready_order.push_back(job_id);
                self.ready.insert(job_id, update);
                return;
            };
            if pending.expected_attempt == update.expected_attempt {
                let replaced = std::mem::replace(pending, update);
                self.discard(&replaced);
                return;
            }
        }
        let deferred = self.deferred.entry(job_id).or_default();
        if let Some(pending) = deferred
            .iter_mut()
            .find(|pending| pending.expected_attempt == update.expected_attempt)
        {
            let replaced = std::mem::replace(pending, update);
            self.discard(&replaced);
        } else {
            deferred.push_back(update);
            self.deferred_len += 1;
        }
    }

    fn finish(&mut self, joined: Result<(tokio::task::Id, BatchOutcome), tokio::task::JoinError>) {
        let (task_id, (mut batch, result)) = match joined {
            Ok(joined) => joined,
            Err(join_error) => {
                // Batch tasks catch panics, so this only happens when the
                // runtime is shutting down. Release the batch's jobs so any
                // deferred successors are not stranded behind it.
                error!(error = %join_error, "River completion batch task stopped");
                for job_id in self.task_ids.remove(&join_error.id()).unwrap_or_default() {
                    self.release(job_id);
                }
                return;
            }
        };
        self.task_ids.remove(&task_id);
        match result {
            Ok(rows) => {
                let mut rows = rows
                    .into_iter()
                    .map(|row| (row.id, row))
                    .collect::<HashMap<_, _>>();
                for update in &batch {
                    finish_batched_completion(&self.inner, update, rows.remove(&update.job_id));
                }
                for update in batch {
                    self.release(update.job_id);
                }
            }
            // One result that the database rejects would otherwise fail every
            // batch that it's in, and the other jobs would never finish.
            // Halving finds it without a statement for each job.
            Err(error)
                if !self.stop_retrying && batch.len() > 1 && is_possibly_one_result(&error) =>
            {
                debug!(
                    error = %crate::error::Chain(&error),
                    num_jobs = batch.len(),
                    "the database rejected a River completion batch; splitting it"
                );
                let second = batch.split_off(batch.len() / 2);
                // Halves go before other pending ones, so that it only takes a
                // few statements to get to a single result.
                self.split.push_front(second);
                self.split.push_front(batch);
            }
            // The row may be locked for long, so other results go on, and a
            // stopping client doesn't wait for it.
            Err(error)
                if !self.stop_retrying
                    && is_statement_timeout(&error)
                    && !(self.stopping && batch[0].timeouts + 1 >= COMPLETION_RETRY_ATTEMPTS) =>
            {
                for mut update in batch {
                    if update.timeouts == 0 {
                        warn!(
                            error = %crate::error::Chain(&error),
                            job_id = update.job_id,
                            "River job's result can't be stored because of a timeout; trying again until it can"
                        );
                    }
                    update.timeouts += 1;
                    self.release(update.job_id);
                    self.timed_out.push_back(update);
                }
            }
            Err(error)
                if self.stop_retrying
                    || is_possibly_one_result(&error)
                    || is_non_retryable_completion_error(&error) =>
            {
                error!(
                    error = %crate::error::Chain(&error),
                    job_ids = ?batch.iter().map(|update| update.job_id).take(10).collect::<Vec<_>>(),
                    num_jobs = batch.len(),
                    "River could not persist job completions; the rescuer will retry them"
                );
                for update in batch {
                    self.discard(&update);
                    self.release(update.job_id);
                }
            }
            Err(error) => {
                debug!(
                    error = %crate::error::Chain(&error),
                    num_jobs = batch.len(),
                    "requeued River completion batch after repeated errors"
                );
                for update in batch {
                    let replaced = self.deferred.get(&update.job_id).is_some_and(|deferred| {
                        deferred
                            .iter()
                            .any(|other| other.expected_attempt == update.expected_attempt)
                    });
                    let job_id = update.job_id;
                    if replaced {
                        self.discard(&update);
                    } else {
                        // Updates for other attempts go first, because this one
                        // might never succeed.
                        self.deferred.entry(job_id).or_default().push_back(update);
                        self.deferred_len += 1;
                    }
                    self.release(job_id);
                }
                self.flush_due = true;
            }
        }
    }

    /// Discards every update not yet written: ready and deferred ones, and any
    /// still queued in `receiver`, whose senders are all gone once shutdown
    /// abandons the backlog. Returns whether `receiver` is exhausted.
    fn abandon_backlog(&mut self, receiver: &mut mpsc::Receiver<CompletionUpdate>) -> bool {
        let mut abandoned = 0_usize;
        for job_id in std::mem::take(&mut self.ready_order) {
            if let Some(update) = self.ready.remove(&job_id) {
                self.discard(&update);
                abandoned += 1;
            }
        }
        for update in std::mem::take(&mut self.split).into_iter().flatten() {
            self.in_flight.remove(&update.job_id);
            self.discard(&update);
            abandoned += 1;
        }
        self.deferred_len = 0;
        let deferred = std::mem::take(&mut self.deferred).into_values().flatten();
        for update in deferred.chain(std::mem::take(&mut self.timed_out)) {
            self.discard(&update);
            abandoned += 1;
        }
        let exhausted = loop {
            match receiver.try_recv() {
                Ok(update) => {
                    self.discard(&update);
                    abandoned += 1;
                }
                Err(mpsc::error::TryRecvError::Disconnected) => break true,
                Err(mpsc::error::TryRecvError::Empty) => break false,
            }
        };
        if abandoned > 0 {
            error!(
                num_jobs = abandoned,
                "River client stopping after a completion error; abandoning unwritten job completions for the rescuer"
            );
        }
        exhausted
    }

    /// Marks a job's batch finished and promotes a deferred successor.
    fn release(&mut self, job_id: i64) {
        self.in_flight.remove(&job_id);
        let Some(mut deferred) = self.deferred.remove(&job_id) else {
            return;
        };
        if let Some(update) = deferred.pop_front() {
            self.deferred_len -= 1;
            self.enqueue(update);
            self.flush_due = true;
        }
        if !deferred.is_empty() {
            self.deferred.insert(job_id, deferred);
        }
    }

    async fn run(
        mut self,
        mut receiver: mpsc::Receiver<CompletionUpdate>,
        client_stop: CancellationToken,
    ) {
        let mut accepting = true;
        let coalesce = tokio::time::sleep(Duration::ZERO);
        tokio::pin!(coalesce);
        let mut coalescing = false;
        loop {
            if self.stop_retrying && self.abandon_backlog(&mut receiver) {
                accepting = false;
            }
            self.start_writes(!accepting);
            if self.ready.is_empty() {
                self.flush_due = false;
            }
            if !accepting && self.tasks.is_empty() && self.backlog() == 0 {
                break;
            }
            let receiving = accepting && self.backlog() < COMPLETION_BACKLOG_LIMIT;
            tokio::select! {
                update = receiver.recv(), if receiving => match update {
                    Some(update) => {
                        self.enqueue(update);
                        if !coalescing && !self.flush_due {
                            coalesce
                                .as_mut()
                                .reset(tokio::time::Instant::now() + COMPLETION_BATCH_DELAY);
                            coalescing = true;
                        }
                    }
                    None => accepting = false,
                },
                joined = self.tasks.join_next_with_id(), if !self.tasks.is_empty() => {
                    if let Some(joined) = joined {
                        // Every sender is gone once the client is stopping,
                        // even while a full backlog keeps the batcher from
                        // receiving the channel's end, which an outage
                        // would otherwise postpone until the database
                        // returns.
                        let last = !accepting || receiver.is_closed();
                        // An error that may be the fault of one result says
                        // nothing about the others.
                        let outage = joined.as_ref().is_ok_and(|(_, (_, result))| {
                            result.as_ref().is_err_and(|error| !is_possibly_one_result(error))
                        });
                        if last && outage {
                            self.stop_retrying = true;
                        }
                        // A running job can itself wait for a result, so this
                        // can't wait for the last sender.
                        self.stopping = last || client_stop.is_cancelled();
                        self.finish(joined);
                    }
                }
                () = &mut coalesce, if coalescing => {
                    coalescing = false;
                    self.flush_due = true;
                }
                () = tokio::time::sleep_until(self.retry_at.unwrap_or_else(tokio::time::Instant::now)),
                    if self.retry_at.is_some() =>
                {
                    self.retry_at = None;
                    self.retries_due = self.timed_out.len();
                }
            }
        }
    }

    fn spawn_batch(&mut self) -> bool {
        let mut batch = Vec::with_capacity(self.ready.len().min(COMPLETION_BATCH_SIZE));
        while batch.len() < COMPLETION_BATCH_SIZE {
            let Some(job_id) = self.ready_order.pop_front() else {
                break;
            };
            if let Some(update) = self.ready.remove(&job_id) {
                self.in_flight.insert(job_id);
                batch.push(update);
            }
        }
        if batch.is_empty() {
            return false;
        }
        self.spawn_persist(batch);
        true
    }

    /// Writes a batch on its own task.
    fn spawn_persist(&mut self, batch: Vec<CompletionUpdate>) -> tokio::task::Id {
        let job_ids = batch.iter().map(|update| update.job_id).collect();
        let inner = Arc::clone(&self.inner);
        let handle = self.tasks.spawn(async move {
            // Keep the batch even if persistence panics so its jobs are
            // retried rather than silently lost.
            let result = std::panic::AssertUnwindSafe(persist_with_retries(&inner, &batch))
                .catch_unwind()
                .await
                .unwrap_or_else(|panic| {
                    Err(Error::runtime_context(
                        "job completion",
                        format!(
                            "completion persistence panicked: {}",
                            crate::error::panic_message(&panic)
                        ),
                    ))
                });
            if let Ok(rows) = &result {
                notify_interrupted_jobs(&inner, &batch, rows).await;
            }
            (batch, result)
        });
        self.task_ids.insert(handle.id(), job_ids);
        self.last_task = Some(handle.id());
        handle.id()
    }

    /// Starts writing batches and timed-out results in turn, so that neither
    /// can keep the other waiting under steady load.
    fn start_writes(&mut self, draining: bool) {
        let batch_was_last = self.last_task != self.retry_task;
        if batch_was_last {
            self.start_timed_out();
        }
        self.start_ready_batches(draining);
        self.start_timed_out();
    }

    /// Starts as many batches as policy allows.
    ///
    /// A single writer takes whatever is ready once the coalescing delay has
    /// passed. A second concurrent writer is worthwhile only for a full batch,
    /// which keeps sparse workloads at one query at a time like River Go.
    fn start_ready_batches(&mut self, draining: bool) {
        while self.tasks.len() < self.concurrency()
            && let Some(batch) = self.split.pop_front()
        {
            self.spawn_persist(batch);
        }
        while self.tasks.len() < self.concurrency() && !self.ready.is_empty() {
            let full = self.ready.len() >= COMPLETION_BATCH_SIZE;
            let may_start = if self.tasks.is_empty() {
                full || self.flush_due || draining
            } else {
                full
            };
            if !may_start || !self.spawn_batch() {
                return;
            }
        }
    }

    /// Starts writing the next of `timed_out` if there's a free writer. Each can
    /// take until a timeout, so only one is written at a time.
    fn start_timed_out(&mut self) {
        while self.retries_due > 0
            && self.tasks.len() < self.concurrency()
            && !self
                .retry_task
                .is_some_and(|id| self.task_ids.contains_key(&id))
        {
            self.retries_due -= 1;
            let Some(update) = self.timed_out.pop_front() else {
                break;
            };
            match self.ready.get(&update.job_id) {
                // Another attempt's result is being written.
                None if self.in_flight.contains(&update.job_id) => self.timed_out.push_back(update),
                None => {
                    self.in_flight.insert(update.job_id);
                    self.retry_task = Some(self.spawn_persist(vec![update]));
                }
                Some(newer) if newer.expected_attempt == update.expected_attempt => {
                    self.discard(&update);
                }
                // Another attempt's result goes first.
                Some(_) => self.timed_out.push_back(update),
            }
        }
        if self.retries_due == 0 && self.retry_at.is_none() && !self.timed_out.is_empty() {
            self.retry_at = Some(tokio::time::Instant::now() + COMPLETION_TIMED_OUT_DELAY);
        }
    }

    pub(super) const fn concurrency(&self) -> usize {
        self.max_concurrency
    }
}

/// Returns the SQLx error that caused `error`, if one did.
fn sqlx_cause(error: &Error) -> Option<&sqlx::Error> {
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(mut current) = source {
        // A database error is transparent, so its driver error appears in
        // the chain only through the variant.
        if let Some(Error::Database(inner)) = current.downcast_ref::<Error>() {
            current = inner;
        }
        if let Some(cause) = current.downcast_ref::<sqlx::Error>() {
            return Some(cause);
        }
        source = current.source();
    }
    None
}

/// Whether a completion error can never succeed on retry, matching River Go's
/// `isNonRetryableCompleterError` for a closed pool.
fn is_non_retryable_completion_error(error: &Error) -> bool {
    matches!(sqlx_cause(error), Some(sqlx::Error::PoolClosed))
}

/// Whether an error is the fault of what was being written, such as a NUL
/// character that Postgres can't store in JSON. Any other error, like a lost
/// connection or an extension's own error, may be temporary.
fn is_rejected_result(error: &Error) -> bool {
    match sqlx_cause(error) {
        Some(sqlx::Error::Database(error)) => is_rejection(error.as_ref()),
        Some(sqlx::Error::Encode(_)) => true,
        Some(_) => false,
        None => matches!(error, Error::Json(_)),
    }
}

/// Whether an error that the database reported is for the values it was given.
fn is_rejection(error: &dyn sqlx::error::DatabaseError) -> bool {
    let code = error.code().unwrap_or_default();
    #[cfg(feature = "sqlite")]
    if error
        .try_downcast_ref::<sqlx::sqlite::SqliteError>()
        .is_some()
    {
        // Extended codes keep the primary code in their lowest byte. ERROR is
        // used for malformed JSON, but also for a missing table or column.
        return match code.parse::<i32>().unwrap_or_default() & 0xff {
            1 => !error.message().starts_with("no such "),
            code => matches!(code, 18..=20), // TOOBIG, CONSTRAINT, and MISMATCH
        };
    }
    // Classes for data exceptions, integrity constraints, check options,
    // program limits, and errors raised by a trigger or function.
    ["22", "23", "44", "54", "P0"]
        .iter()
        .any(|class| code.starts_with(class))
}

/// Whether Postgres gave up on a statement because of its `statement_timeout`
/// or `lock_timeout`. That may be because of one job whose row is locked, but
/// unlike for a rejected result, waiting can help.
fn is_statement_timeout(error: &Error) -> bool {
    matches!(
        sqlx_cause(error),
        Some(sqlx::Error::Database(error))
            if matches!(error.code().as_deref(), Some("55P03" | "57014"))
    )
}

/// Whether an error may be the fault of one of the results being written.
fn is_possibly_one_result(error: &Error) -> bool {
    is_rejected_result(error) || is_statement_timeout(error)
}

/// Runs a completion write up to three times with River's service backoff and
/// a per-attempt timeout, independent of client shutdown, like River Go's
/// `withRetries`. A closed pool is not retried. Neither is a statement timeout,
/// nor a rejected result with `splittable`, which the caller handles.
pub(super) async fn with_completion_retries<T, F, Fut>(
    operation: &'static str,
    splittable: bool,
    mut attempt: F,
) -> Result<T, Error>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, Error>>,
{
    let mut attempt_number = 1;
    loop {
        let error = match tokio::time::timeout(HOT_OPERATION_TIMEOUT, attempt()).await {
            Ok(Ok(value)) => return Ok(value),
            Ok(Err(error))
                if is_non_retryable_completion_error(&error)
                    || is_statement_timeout(&error)
                    || splittable && is_rejected_result(&error) =>
            {
                return Err(error);
            }
            Ok(Err(error)) => error,
            Err(_) => Error::runtime_context(
                operation,
                format!("attempt timed out after {HOT_OPERATION_TIMEOUT:?}"),
            ),
        };
        if attempt_number >= COMPLETION_RETRY_ATTEMPTS {
            error!(
                attempt = attempt_number,
                error = %crate::error::Chain(&error),
                operation,
                "River completer error; too many errors, giving up on this attempt cycle"
            );
            return Err(error);
        }
        // Waiting doesn't help a rejected result, and would hold up others.
        let sleep = if is_rejected_result(&error) {
            Duration::ZERO
        } else {
            exponential_backoff(attempt_number)
        };
        error!(
            attempt = attempt_number,
            error = %crate::error::Chain(&error),
            operation,
            sleep_duration = ?sleep,
            "River completer error (will retry after sleep)"
        );
        tokio::time::sleep(sleep).await;
        attempt_number += 1;
    }
}

async fn persist_with_retries(
    inner: &ClientInner,
    batch: &[CompletionUpdate],
) -> Result<Vec<JobRow>, Error> {
    with_completion_retries("job completion", batch.len() > 1, || {
        persist_completion_batch(inner, batch)
    })
    .await
}

/// Wakes producers for jobs that client shutdown returned to `available`, so
/// another client picks them up without waiting for its next poll. SQLite
/// writes its durable wakeup inside the completion transaction instead.
#[cfg_attr(
    not(feature = "postgres"),
    allow(clippy::unused_async, reason = "only Postgres sends a notification")
)]
async fn notify_interrupted_jobs(inner: &ClientInner, batch: &[CompletionUpdate], rows: &[JobRow]) {
    let interrupted = batch
        .iter()
        .filter(|update| update.event_kind == JobEventKind::Interrupted)
        .map(|update| update.job_id)
        .collect::<HashSet<_>>();
    if interrupted.is_empty() {
        return;
    }
    let queues = rows
        .iter()
        .filter(|row| interrupted.contains(&row.id) && row.state == JobState::Available)
        .map(|row| row.queue.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    for queue in &queues {
        let _ = inner
            .queue_notifications
            .send(RuntimeNotification::Insert((*queue).to_owned()));
    }
    match inner.database.pool() {
        // SQLite clients wrote these notifications with the completion.
        #[cfg(feature = "sqlite")]
        DatabasePool::Sqlite(_) => {}
        #[cfg(feature = "postgres")]
        DatabasePool::Postgres(pool) => {
            match inner.postgres_capabilities(pool).await {
                Ok(capabilities) if capabilities.supports_listen_notify => {}
                Ok(_) => return,
                Err(error) => {
                    debug!(error = %crate::error::Chain(&error), "could not notify peers about interrupted River jobs");
                    return;
                }
            }
            for queue in queues {
                if let Err(error) = sqlx::query(
                    "SELECT pg_notify(concat(coalesce($1::text, current_schema()), '.', $2::text), json_build_object('queue', $3::text)::text)",
                )
                .bind(inner.schema.as_deref())
                .bind(crate::NOTIFICATION_TOPIC_INSERT)
                .bind(queue)
                .execute(pool)
                .await
                {
                    debug!(error = %crate::error::Chain(&error), queue, "could not notify peers about interrupted River jobs");
                }
            }
        }
    }
}

/// Applies a batch of state transitions, returning the resulting row for every
/// job that still exists and is on the attempt that its update belongs to.
///
/// This is River Go's `JobSetStateIfRunningMany`: a job that is still running
/// takes the requested state (or `cancelled` when a cancellation was attempted
/// and the job would otherwise run again). A job that is no longer running
/// keeps its state, but still receives non-empty metadata updates, and its
/// current row is returned so its event reflects the state that won.
///
/// A job on another attempt than the update's, because it was rescued or
/// retried and claimed again, isn't changed.
#[allow(
    clippy::too_many_lines,
    reason = "keeps Postgres batch and transactionally equivalent SQLite completion together"
)]
pub(super) async fn persist_completion_batch(
    inner: &ClientInner,
    batch: &[CompletionUpdate],
) -> Result<Vec<JobRow>, Error> {
    match inner.database.pool() {
        #[cfg(feature = "sqlite")]
        DatabasePool::Sqlite(pool) => {
            let mut transaction = crate::database::begin_sqlite_write(pool).await?;
            let mut rows = Vec::with_capacity(batch.len());
            let now = Timestamp::now();
            for update in batch {
                let row = crate::database::sqlite::complete_decoded(
                    &mut transaction,
                    &crate::database::sqlite::CompleteJob {
                        attempt: update.attempt,
                        error: update.error.as_ref(),
                        expected_attempt: update.expected_attempt,
                        finalized_at: update.finalized_at,
                        id: update.job_id,
                        metadata_updates: (!update.metadata.is_empty()).then_some(&update.metadata),
                        now,
                        scheduled_at: update.scheduled_at,
                        state: update.state,
                    },
                )
                .await
                .map_err(sqlite_backend_error)?;
                let row = match row {
                    Some(row) => Some(row),
                    None => crate::database::sqlite::merge_metadata_if_not_running(
                        &mut transaction,
                        update.job_id,
                        update.expected_attempt,
                        &update.metadata,
                    )
                    .await
                    .map_err(sqlite_backend_error)?,
                };
                rows.extend(row.and_then(tolerant_row));
            }
            let job_ids = drop_superseded(batch, &mut rows);
            let interrupted_queues = rows
                .iter()
                .filter(|row| row.state == JobState::Available)
                .filter(|row| {
                    batch.iter().any(|update| {
                        update.job_id == row.id && update.event_kind == JobEventKind::Interrupted
                    })
                })
                .map(|row| row.queue.as_str())
                .collect::<std::collections::BTreeSet<_>>();
            for queue in interrupted_queues {
                let payload = serde_json::json!({ "queue": queue }).to_string();
                crate::database::sqlite::notification_insert(
                    &mut transaction,
                    &[crate::database::sqlite::NotificationInput {
                        payload: &payload,
                        topic: crate::NOTIFICATION_TOPIC_INSERT,
                    }],
                )
                .await
                .map_err(sqlite_backend_error)?;
            }
            if inner.pilot.intercepts_job_set_state() && !job_ids.is_empty() {
                after_jobs_set_state(
                    inner,
                    PilotDatabaseConnection::Sqlite(&mut transaction),
                    &job_ids,
                    &rows,
                )
                .await?;
            }
            transaction.commit().await?;
            Ok(rows)
        }
        #[cfg(feature = "postgres")]
        DatabasePool::Postgres(pool) => {
            let attempt_do_update = batch
                .iter()
                .map(|update| update.attempt.is_some())
                .collect::<Vec<_>>();
            let attempts = batch
                .iter()
                .map(|update| update.attempt.unwrap_or_default())
                .collect::<Vec<_>>();
            let errors = batch
                .iter()
                .map(|update| update.error.as_ref().map(serde_json::to_string).transpose())
                .collect::<Result<Vec<_>, _>>()?;
            let errors_do_update = batch
                .iter()
                .map(|update| update.error.is_some())
                .collect::<Vec<_>>();
            let expected_attempts = batch
                .iter()
                .map(|update| update.expected_attempt.attempt)
                .collect::<Vec<_>>();
            let expected_attempt_do_check = batch
                .iter()
                .map(|update| update.expected_attempt.attempt.is_some())
                .collect::<Vec<_>>();
            let expected_attempted_at = batch
                .iter()
                .map(|update| {
                    update
                        .expected_attempt
                        .attempted_at
                        .map(jiff_sqlx::Timestamp::from)
                })
                .collect::<Vec<_>>();
            let expected_attempted_at_do_check = batch
                .iter()
                .map(|update| update.expected_attempt.attempted_at.is_some())
                .collect::<Vec<_>>();
            let finalized_at = batch
                .iter()
                .map(|update| update.finalized_at.map(jiff_sqlx::Timestamp::from))
                .collect::<Vec<_>>();
            let finalized_at_do_update = batch
                .iter()
                .map(|update| update.finalized_at.is_some())
                .collect::<Vec<_>>();
            let ids = batch.iter().map(|update| update.job_id).collect::<Vec<_>>();
            let metadata_do_merge = batch
                .iter()
                .map(|update| !update.metadata.is_empty())
                .collect::<Vec<_>>();
            let metadata = batch
                .iter()
                .map(|update| {
                    (!update.metadata.is_empty())
                        .then(|| serde_json::to_string(&update.metadata))
                        .transpose()
                })
                .collect::<Result<Vec<_>, _>>()?;
            let scheduled_at = batch
                .iter()
                .map(|update| update.scheduled_at.map(jiff_sqlx::Timestamp::from))
                .collect::<Vec<_>>();
            let scheduled_at_do_update = batch
                .iter()
                .map(|update| update.scheduled_at.is_some())
                .collect::<Vec<_>>();
            let states = batch
                .iter()
                .map(|update| update.state.as_str())
                .collect::<Vec<_>>();
            let table = inner.schema.qualify("river_job");
            let state_type = inner.schema.qualify("river_job_state");
            // This is River Go's `JobSetStateIfRunningMany`, except for the columns
            // it returns, which are those that Rust's row decoder expects.
            //
            // `errors` and `metadata_updates` are only cast to `jsonb` where they're
            // stored. The cast fails for values that Postgres can't store, like a
            // NUL character, and a result that won't be stored shouldn't fail the
            // rest of its batch.
            //
            // Jobs that weren't updated are found with `NOT IN` on `job_input` so
            // that Postgres looks them up in a hash table that's built once.
            // `NOT EXISTS` becomes a join, and a generic plan underestimates
            // `updated` so much that it'd be a nested loop comparing every job in
            // a batch with every other.
            //
            // Their rows are locked to read the latest version of each. If
            // `updated` waited for another transaction that changed a job, such as
            // by claiming it again, the statement's snapshot still has the row from
            // before that, which would look like the job was still on the expected
            // attempt. `not_updated` is materialized because Postgres can't look at
            // `updated` again while it rechecks a locked row.
            let should_cancel = "(job_input.state IN ('available','retryable','scheduled') \
                                 AND river_job.metadata ? 'cancel_attempted_at')";
            let sql = format!(
                r"
                WITH job_input AS (
                    SELECT
                        unnest($1::bigint[])       AS id,
                        unnest($2::boolean[])      AS attempt_do_update,
                        unnest($3::int[])          AS attempt,
                        unnest($4::boolean[])      AS errors_do_update,
                        unnest($5::text[])         AS errors,
                        unnest($6::boolean[])      AS expected_attempt_do_check,
                        unnest($7::int[])          AS expected_attempt,
                        unnest($8::boolean[])      AS expected_attempted_at_do_check,
                        unnest($9::timestamptz[])  AS expected_attempted_at,
                        unnest($10::boolean[])     AS finalized_at_do_update,
                        unnest($11::timestamptz[]) AS finalized_at,
                        unnest($12::boolean[])     AS metadata_do_merge,
                        unnest($13::text[])        AS metadata_updates,
                        unnest($14::boolean[])     AS scheduled_at_do_update,
                        unnest($15::timestamptz[]) AS scheduled_at,
                        unnest($16::text[])::{state_type} AS state
                ),
                updated AS (
                    UPDATE {table}
                    SET
                        attempt = CASE
                            WHEN river_job.state = 'running'
                                 AND NOT {should_cancel}
                                 AND job_input.attempt_do_update
                            THEN job_input.attempt
                            ELSE river_job.attempt
                        END,
                        errors = CASE
                            WHEN river_job.state = 'running'
                                 AND job_input.errors_do_update
                            THEN array_append(river_job.errors, job_input.errors::jsonb)
                            ELSE river_job.errors
                        END,
                        finalized_at = CASE
                            WHEN river_job.state = 'running'
                                 AND {should_cancel}
                            THEN coalesce($17::timestamptz, now())
                            WHEN river_job.state = 'running'
                                 AND job_input.finalized_at_do_update
                            THEN job_input.finalized_at
                            ELSE river_job.finalized_at
                        END,
                        metadata = CASE
                            WHEN job_input.metadata_do_merge
                            THEN river_job.metadata || job_input.metadata_updates::jsonb
                            ELSE river_job.metadata
                        END,
                        scheduled_at = CASE
                            WHEN river_job.state = 'running'
                                 AND NOT {should_cancel}
                                 AND job_input.scheduled_at_do_update
                            THEN job_input.scheduled_at
                            ELSE river_job.scheduled_at
                        END,
                        state = CASE
                            WHEN river_job.state = 'running'
                                 AND {should_cancel}
                            THEN 'cancelled'::{state_type}
                            WHEN river_job.state = 'running'
                            THEN job_input.state
                            ELSE river_job.state
                        END
                    FROM job_input
                    WHERE river_job.id = job_input.id
                      AND (river_job.state = 'running' OR job_input.metadata_do_merge)
                      AND (NOT job_input.expected_attempt_do_check OR river_job.attempt = job_input.expected_attempt)
                      AND (NOT job_input.expected_attempted_at_do_check OR river_job.attempted_at = job_input.expected_attempted_at)
                    RETURNING river_job.*
                ),
                not_updated AS MATERIALIZED (
                    SELECT id
                    FROM job_input
                    WHERE id NOT IN (SELECT id FROM updated)
                )
                SELECT {unchanged_columns}, false AS unique_skipped_as_duplicate
                FROM (
                    SELECT river_job.*
                    FROM {table}
                    JOIN not_updated ON river_job.id = not_updated.id
                    FOR NO KEY UPDATE OF river_job
                ) AS unchanged_job
                UNION ALL
                SELECT {updated_columns}, false AS unique_skipped_as_duplicate
                FROM updated
                ORDER BY id
                ",
                unchanged_columns = job_projection("unchanged_job"),
                updated_columns = job_projection("updated"),
            );
            let query = sqlx::query(AssertSqlSafe(sql))
                .bind(ids)
                .bind(attempt_do_update)
                .bind(attempts)
                .bind(errors_do_update)
                .bind(errors)
                .bind(expected_attempt_do_check)
                .bind(expected_attempts)
                .bind(expected_attempted_at_do_check)
                .bind(expected_attempted_at)
                .bind(finalized_at_do_update)
                .bind(finalized_at)
                .bind(metadata_do_merge)
                .bind(metadata)
                .bind(scheduled_at_do_update)
                .bind(scheduled_at)
                .bind(states)
                // Like River Go outside of tests, leaves the time of a
                // cancellation to the database's clock.
                .bind(None::<jiff_sqlx::Timestamp>);
            if inner.pilot.intercepts_job_set_state() {
                let mut transaction = crate::database::begin_postgres(pool).await?;
                let mut rows = decode_completion_rows(&query.fetch_all(&mut *transaction).await?);
                let job_ids = drop_superseded(batch, &mut rows);
                if !job_ids.is_empty() {
                    after_jobs_set_state(
                        inner,
                        PilotDatabaseConnection::Postgres(&mut transaction),
                        &job_ids,
                        &rows,
                    )
                    .await?;
                }
                transaction.commit().await?;
                return Ok(rows);
            }
            let mut rows = decode_completion_rows(&query.fetch_all(pool).await?);
            drop_superseded(batch, &mut rows);
            Ok(rows)
        }
    }
}

/// Removes the rows of jobs that moved on to another attempt, which their
/// updates weren't applied to, so that extensions and events don't take them
/// for results. Returns the IDs of the other jobs in the batch.
fn drop_superseded(batch: &[CompletionUpdate], rows: &mut Vec<JobRow>) -> Vec<i64> {
    let mut updates = batch
        .iter()
        .map(|update| (update.job_id, update))
        .collect::<HashMap<_, _>>();
    rows.retain(|row| {
        let superseded = updates
            .get(&row.id)
            .filter(|update| update.is_superseded(row))
            .copied();
        if let Some(update) = superseded {
            debug!(
                attempt = update.expected_attempt.attempt,
                current_attempt = row.attempt,
                job_id = row.id,
                "job result ignored because the job is on another attempt"
            );
            updates.remove(&row.id);
        }
        superseded.is_none()
    });
    updates.into_keys().collect()
}

/// Decodes rows returned by a completion. Like River Go's
/// `JobSetStateIfRunningMany`, a row that can't be fully decoded is still
/// returned with its undecodable fields left empty, so its state change is
/// reported like any other.
#[cfg(feature = "postgres")]
fn decode_completion_rows(records: &[PgRow]) -> Vec<JobRow> {
    records
        .iter()
        .filter_map(|row| tolerant_row(decode_job_row(row)))
        .collect()
}

/// Calls the extension hook for rows updated in the current transaction.
pub(crate) async fn after_jobs_set_state(
    inner: &ClientInner,
    connection: PilotDatabaseConnection<'_>,
    job_ids: &[i64],
    rows: &[JobRow],
) -> Result<(), Error> {
    let params = JobSetStateParams {
        database: inner.pilot_database_config(),
        job_ids,
        jobs: rows,
    };
    inner
        .pilot
        .after_jobs_set_state(connection, &params)
        .await
        .map_err(|source| Error::Extension {
            phase: crate::ExtensionPhase::AddOn {
                operation: "job set state",
            },
            source,
        })
}

pub(super) fn finish_batched_completion(
    inner: &ClientInner,
    update: &CompletionUpdate,
    record: Option<JobRow>,
) {
    // A stale result settles the peer's ownership just as an applied one
    // does, and before its event, so the job can be claimed again at once.
    if let Some(peer) = &update.peer {
        peer.persisted(inner);
    }
    if let Some(row) = record {
        if let Some(event_kind) = persisted_completion_event_kind(row.state, update.event_kind) {
            let event = Event::job_with_statistics(
                event_kind,
                row,
                JobStatistics {
                    complete_duration: update.timing.completion_started.elapsed(),
                    queue_wait_duration: update.timing.queue_wait_duration,
                    run_duration: update.timing.run_duration,
                },
            );
            let _ = inner.events.send(event);
        } else {
            debug!(
                job_id = update.job_id,
                state = row.state.as_str(),
                "job result ignored because the job was moved back to a non-final state"
            );
        }
    } else {
        debug!(
            job_id = update.job_id,
            "job result ignored because the job no longer exists or is on another attempt"
        );
    }
    remove_running_attempt(&inner.running, update.job_id, &update.cancellation);
}

#[cfg(all(test, feature = "sqlite"))]
mod tests {
    use super::*;
    use crate::Client;

    fn attempt(attempt: i32, attempted_at: &str) -> AttemptIdentity {
        AttemptIdentity {
            attempt: Some(attempt),
            attempted_at: Some(attempted_at.parse().unwrap()),
        }
    }

    fn batcher() -> CompletionBatcher {
        let pool = sqlx::SqlitePool::connect_lazy("sqlite::memory:").unwrap();
        let client = Client::builder(pool).build().unwrap();
        CompletionBatcher::new(Arc::clone(&client.inner))
    }

    fn update(expected_attempt: AttemptIdentity, state: JobState) -> CompletionUpdate {
        CompletionUpdate {
            attempt: None,
            cancellation: CancellationToken::new(),
            error: None,
            event_kind: JobEventKind::Completed,
            expected_attempt,
            finalized_at: None,
            job_id: 1,
            metadata: Map::new(),
            peer: None,
            scheduled_at: None,
            state,
            timeouts: 0,
            timing: CompletionTiming {
                completion_started: std::time::Instant::now(),
                queue_wait_duration: Duration::ZERO,
                run_duration: Duration::ZERO,
            },
        }
    }

    /// Finishes a batch of the update that's ready.
    fn finish_ready(batcher: &mut CompletionBatcher) -> AttemptIdentity {
        assert_eq!(batcher.ready_order, [1]);
        batcher.ready_order.clear();
        let update = batcher.ready.remove(&1).expect("an update is ready");
        let expected_attempt = update.expected_attempt;
        batcher.in_flight.insert(1);
        let handle = batcher.tasks.spawn(async { (Vec::new(), Ok(Vec::new())) });
        batcher.finish(Ok((handle.id(), (vec![update], Ok(Vec::new())))));
        expected_attempt
    }

    /// Two attempts of a job can finish around the same time, and nothing but
    /// the database reliably shows which one is current. If one's result
    /// replaced the other's, the current one's could be lost, and the job would
    /// stay running until it's rescued.
    #[tokio::test]
    async fn results_of_different_attempts_are_all_written() {
        // The attempts have the same number, as after a snooze.
        let first = attempt(1, "2026-01-02T03:04:05Z");
        let second = attempt(1, "2026-01-02T03:05:05Z");
        let third = attempt(2, "2026-01-02T03:05:05Z");

        // Reported before any is written.
        let mut batcher = batcher();
        for expected in [first, second, third] {
            batcher.enqueue(update(expected, JobState::Completed));
        }
        assert_eq!(batcher.backlog(), 3);
        for expected in [first, second, third] {
            assert_eq!(finish_ready(&mut batcher), expected);
        }
        assert_eq!(batcher.backlog(), 0);

        // Reported while the first is being written, which fails.
        batcher.enqueue(update(first, JobState::Completed));
        batcher.ready_order.clear();
        let in_flight = batcher.ready.remove(&1).unwrap();
        batcher.in_flight.insert(1);
        batcher.enqueue(update(second, JobState::Completed));
        assert!(batcher.ready.is_empty());
        let handle = batcher.tasks.spawn(async { (Vec::new(), Ok(Vec::new())) });
        batcher.finish(Ok((
            handle.id(),
            (
                vec![in_flight],
                Err(Error::runtime_context("test", "failed on purpose")),
            ),
        )));
        // The one that failed goes last, in case it never succeeds.
        for expected in [second, first] {
            assert_eq!(finish_ready(&mut batcher), expected);
        }
        assert_eq!(batcher.backlog(), 0);
    }

    /// A newer result of the same attempt replaces one that isn't written yet.
    #[tokio::test]
    async fn results_of_the_same_attempt_are_replaced() {
        let first = attempt(1, "2026-01-02T03:04:05Z");
        let second = attempt(2, "2026-01-02T03:05:05Z");
        let mut batcher = batcher();
        for state in [JobState::Discarded, JobState::Completed] {
            for expected in [first, second] {
                batcher.enqueue(update(expected, state));
            }
        }
        assert_eq!(batcher.backlog(), 2);
        assert_eq!(batcher.ready[&1].state, JobState::Completed);
        assert_eq!(batcher.deferred[&1][0].state, JobState::Completed);

        // Also when the older one's batch fails.
        assert_eq!(finish_ready(&mut batcher), first);
        batcher.ready_order.clear();
        let in_flight = batcher.ready.remove(&1).unwrap();
        batcher.in_flight.insert(1);
        batcher.enqueue(update(second, JobState::Cancelled));
        let handle = batcher.tasks.spawn(async { (Vec::new(), Ok(Vec::new())) });
        batcher.finish(Ok((
            handle.id(),
            (
                vec![in_flight],
                Err(Error::runtime_context("test", "failed on purpose")),
            ),
        )));
        assert_eq!(batcher.backlog(), 1);
        assert_eq!(batcher.ready[&1].state, JobState::Cancelled);
    }

    /// An error that Postgres reported with a SQLSTATE.
    #[derive(Debug)]
    struct PostgresError(&'static str);

    impl std::fmt::Display for PostgresError {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str(self.0)
        }
    }

    impl std::error::Error for PostgresError {}

    impl sqlx::error::DatabaseError for PostgresError {
        fn message(&self) -> &str {
            self.0
        }

        fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
            Some(self.0.into())
        }

        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }

        fn kind(&self) -> sqlx::error::ErrorKind {
            sqlx::error::ErrorKind::Other
        }
    }

    fn postgres_error(code: &'static str) -> Error {
        sqlx::Error::Database(Box::new(PostgresError(code))).into()
    }

    /// A rejected result is dropped once it's on its own, but one whose row is
    /// locked can still be written later. Other errors say nothing about the
    /// results, so they stay together.
    #[tokio::test]
    async fn failed_batches_are_split_dropped_or_kept() {
        enum Fate {
            Rejected,
            Requeued,
            TimedOut,
        }
        use Fate::{Rejected, Requeued, TimedOut};

        let expected = attempt(1, "2026-01-02T03:04:05Z");
        for (code, fate) in [
            ("22P05", Rejected), // a NUL character
            ("23514", Rejected), // a check constraint
            ("44000", Rejected), // a view's check option
            ("54001", Rejected), // JSON that's nested too deeply
            ("P0001", Rejected), // raised by a trigger
            ("55P03", TimedOut), // lock_timeout
            ("57014", TimedOut), // statement_timeout
            ("40P01", Requeued), // a deadlock
            ("55006", Requeued), // an object in use
            ("57P01", Requeued), // the server is shutting down
            ("XX000", Requeued), // an internal error
            ("", Requeued),      // no code
        ] {
            let mut batcher = batcher();
            let mut finish = |job_ids: &[i64], stopping: bool| {
                let batch = job_ids
                    .iter()
                    .map(|job_id| CompletionUpdate {
                        job_id: *job_id,
                        timeouts: 2,
                        ..update(expected, JobState::Completed)
                    })
                    .collect();
                batcher.stopping = stopping;
                batcher.in_flight.extend(job_ids);
                let handle = batcher.tasks.spawn(async { (Vec::new(), Ok(Vec::new())) });
                batcher.finish(Ok((handle.id(), (batch, Err(postgres_error(code))))));
                assert!(batcher.in_flight.is_empty() || !batcher.split.is_empty());
                batcher.in_flight.clear();
                let split = std::mem::take(&mut batcher.split);
                let ready = std::mem::take(&mut batcher.ready);
                let timed_out = std::mem::take(&mut batcher.timed_out);
                (split.len(), ready.len(), timed_out.len())
            };
            let (batch, single, single_stopping) = match fate {
                Rejected => ((2, 0, 0), (0, 0, 0), (0, 0, 0)),
                Requeued => ((0, 3, 0), (0, 1, 0), (0, 1, 0)),
                TimedOut => ((2, 0, 0), (0, 0, 1), (0, 0, 0)),
            };
            assert_eq!(finish(&[1, 2, 3], false), batch, "{code}");
            assert_eq!(finish(&[1, 2, 3], true), batch, "{code}");
            assert_eq!(finish(&[4], false), single, "{code}");
            assert_eq!(finish(&[4], true), single_stopping, "{code}");
        }
        assert!(!is_possibly_one_result(
            &sqlx::Error::Decode("no code".into()).into()
        ));
        assert!(is_rejected_result(
            &sqlx::Error::Encode("unencodable".into()).into()
        ));
    }

    /// Ends every batch that has job 1 in it with a statement timeout while
    /// `locked`, and records all batches.
    #[derive(Clone, Default)]
    struct LockedRowPilot {
        /// How long each batch takes.
        delay: Duration,
        batches: Arc<std::sync::Mutex<Vec<Vec<i64>>>>,
        locked: Arc<std::sync::atomic::AtomicBool>,
    }

    impl LockedRowPilot {
        fn attempts(&self, batch: &[i64]) -> usize {
            let batches = self.batches.lock().unwrap();
            batches.iter().filter(|other| *other == batch).count()
        }
    }

    #[async_trait::async_trait]
    impl crate::__private::Pilot for LockedRowPilot {
        fn intercepts_job_set_state(&self) -> bool {
            true
        }

        async fn after_jobs_set_state(
            &self,
            _connection: PilotDatabaseConnection<'_>,
            params: &JobSetStateParams,
        ) -> Result<(), crate::__private::PilotError> {
            let mut batch = params.job_ids.to_vec();
            batch.sort_unstable();
            self.batches.lock().unwrap().push(batch);
            tokio::time::sleep(self.delay).await;
            if params.job_ids.contains(&1) && self.locked.load(std::sync::atomic::Ordering::SeqCst)
            {
                return Err(sqlx::Error::Database(Box::new(PostgresError("55P03"))).into());
            }
            Ok(())
        }
    }

    /// A result whose row is locked is tried until it's stored, but a client
    /// that's stopping gives it up. Either way, other results are stored.
    #[tokio::test]
    async fn locked_rows_hold_up_neither_other_results_nor_stopping() {
        // While stopping, the sender can still be open, as for a running job
        // that waits for the locked result.
        for (stopping, sender_open) in [(false, true), (true, true), (true, false)] {
            let pool = sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .unwrap();
            riverqueue_migrate::SqliteMigrator::new(pool.clone())
                .migrate_up()
                .await
                .unwrap();
            let pilot = LockedRowPilot::default();
            pilot
                .locked
                .store(true, std::sync::atomic::Ordering::SeqCst);
            let client = Client::builder(pool)
                .with_pilot(pilot.clone())
                .build()
                .unwrap();
            let inner = Arc::clone(&client.inner);
            let client_stop = CancellationToken::new();
            if stopping {
                client_stop.cancel();
            }
            let (sender, receiver) = mpsc::channel(10);
            for job_id in 1..=4 {
                let update = CompletionUpdate {
                    job_id,
                    ..update(AttemptIdentity::default(), JobState::Completed)
                };
                let cancellation = update.cancellation.clone();
                inner.running.lock().unwrap().insert(job_id, cancellation);
                sender.try_send(update).unwrap_or_else(|_| panic!("full"));
            }
            let sender = sender_open.then_some(sender);
            let batcher = tokio::spawn(run_completion_batcher(
                Arc::clone(&inner),
                receiver,
                client_stop,
            ));
            let wait_for = async |what: &str, done: &dyn Fn() -> bool| {
                tokio::time::timeout(Duration::from_secs(10), async {
                    while !done() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .unwrap_or_else(|_| panic!("{what}"));
            };

            if stopping {
                wait_for("the locked result is given up", &|| {
                    inner.running.lock().unwrap().is_empty()
                })
                .await;
                assert_eq!(pilot.attempts(&[1]), 3);
            } else {
                wait_for("the locked result is tried more often", &|| {
                    pilot.attempts(&[1]) > 3
                })
                .await;
                assert_eq!(
                    inner.running.lock().unwrap().keys().collect::<Vec<_>>(),
                    [&1]
                );
                pilot
                    .locked
                    .store(false, std::sync::atomic::Ordering::SeqCst);
                wait_for("the locked result is stored", &|| {
                    inner.running.lock().unwrap().is_empty()
                })
                .await;
            }
            // The first half had job 1, and the second was stored at once.
            assert_eq!(pilot.attempts(&[2]), 1);
            assert_eq!(pilot.attempts(&[3, 4]), 1);
            drop(sender);
            batcher.await.unwrap().unwrap();
        }
    }

    /// Other results that keep coming don't keep one that timed out from being
    /// tried again, even if the next batch is always ready when one ends.
    #[tokio::test]
    async fn timed_out_results_get_a_turn_under_steady_load() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        riverqueue_migrate::SqliteMigrator::new(pool.clone())
            .migrate_up()
            .await
            .unwrap();
        let pilot = LockedRowPilot {
            // Longer than results are collected for.
            delay: COMPLETION_BATCH_DELAY * 3,
            ..LockedRowPilot::default()
        };
        pilot
            .locked
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let client = Client::builder(pool)
            .with_pilot(pilot.clone())
            .build()
            .unwrap();
        let (sender, receiver) = mpsc::channel(10);
        let batcher = tokio::spawn(run_completion_batcher(
            Arc::clone(&client.inner),
            receiver,
            CancellationToken::new(),
        ));
        tokio::time::timeout(Duration::from_secs(10), async {
            for job_id in 1.. {
                if pilot.attempts(&[1]) > 2 {
                    break;
                }
                let update = CompletionUpdate {
                    job_id,
                    ..update(AttemptIdentity::default(), JobState::Completed)
                };
                sender
                    .send(update)
                    .await
                    .unwrap_or_else(|_| panic!("closed"));
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the locked result is tried again");
        pilot
            .locked
            .store(false, std::sync::atomic::Ordering::SeqCst);
        drop(sender);
        batcher.await.unwrap().unwrap();
    }

    /// With two writers, one result that timed out is written beside batches,
    /// and never two of them.
    #[tokio::test]
    async fn timed_out_results_use_one_of_two_writers() {
        let job = |job_id| CompletionUpdate {
            job_id,
            ..update(AttemptIdentity::default(), JobState::Completed)
        };
        let mut batcher = batcher();
        batcher.max_concurrency = 2;
        // The results timed out in a batch first.
        batcher.last_task = Some(batcher.tasks.spawn(std::future::pending()).id());
        batcher.tasks = JoinSet::new();
        batcher.timed_out.extend([job(1), job(2)]);
        batcher.retries_due = 2;
        let batch_size = i64::try_from(COMPLETION_BATCH_SIZE).unwrap();
        for job_id in 3..3 + batch_size * 2 {
            batcher.enqueue(job(job_id));
        }

        batcher.start_writes(false);
        assert_eq!(batcher.tasks.len(), 2);
        assert_eq!(batcher.timed_out.len(), 1);
        assert!(batcher.in_flight.contains(&1));
        assert_eq!(batcher.ready.len(), COMPLETION_BATCH_SIZE);

        // The batch ends while the first result is still being written.
        let batch_task = *batcher
            .task_ids
            .iter()
            .find(|(_, job_ids)| job_ids.len() > 1)
            .unwrap()
            .0;
        batcher.tasks.abort_all();
        batcher.tasks = JoinSet::new();
        batcher.tasks.spawn(std::future::pending());
        batcher.task_ids.remove(&batch_task);
        batcher.start_writes(false);
        assert_eq!(batcher.tasks.len(), 2);
        assert_eq!(batcher.timed_out.len(), 1);
        assert!(batcher.ready.is_empty());

        // The first result is stored, but another attempt of the second's job is
        // in the batch that's still being written.
        batcher.tasks.abort_all();
        batcher.tasks = JoinSet::new();
        batcher.tasks.spawn(std::future::pending());
        batcher.task_ids.clear();
        batcher.in_flight.insert(2);
        batcher.start_writes(false);
        assert_eq!(batcher.tasks.len(), 1);
        assert_eq!(batcher.timed_out.len(), 1);
        batcher.in_flight.remove(&2);
        batcher.retries_due = 1;
        batcher.start_writes(false);
        assert_eq!(batcher.tasks.len(), 2);
        assert!(batcher.timed_out.is_empty());
    }

    /// Nothing is gained by waiting to retry a rejected result, and it would
    /// keep a writer from storing others.
    #[tokio::test(start_paused = true)]
    async fn only_rejected_results_are_retried_right_away() {
        for (code, splittable, attempts, waits) in [
            ("22P05", false, 3, false),
            ("22P05", true, 1, false),
            ("55P03", false, 1, false),
            ("55P03", true, 1, false),
            ("57P01", true, 3, true),
        ] {
            let started = tokio::time::Instant::now();
            let mut attempted = 0;
            let result = with_completion_retries("test completion", splittable, || {
                attempted += 1;
                std::future::ready(Err::<(), _>(postgres_error(code)))
            })
            .await;
            assert!(result.is_err());
            assert_eq!(attempted, attempts, "{code}");
            // A sleep of no time still waits for the timer's next tick.
            let waited = started.elapsed() > Duration::from_millis(100);
            assert_eq!(waited, waits, "{code}");
        }
    }

    /// Nothing waits on a result that's abandoned when stopping.
    #[tokio::test]
    async fn abandoning_the_backlog_drops_deferred_results() {
        let mut batcher = batcher();
        batcher.enqueue(update(
            attempt(1, "2026-01-02T03:04:05Z"),
            JobState::Completed,
        ));
        batcher.enqueue(update(
            attempt(2, "2026-01-02T03:05:05Z"),
            JobState::Completed,
        ));
        let (sender, mut receiver) = mpsc::channel(1);
        drop(sender);
        assert!(batcher.abandon_backlog(&mut receiver));
        assert_eq!(batcher.backlog(), 0);
    }
}
