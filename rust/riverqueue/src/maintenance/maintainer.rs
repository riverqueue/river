//! Starts and stops leader-owned services on leadership transitions, a port
//! of Go's `QueueMaintainerLeader` and `QueueMaintainer`.

use std::{panic::AssertUnwindSafe, sync::Arc, time::Duration};

use futures_util::FutureExt;
use jiff::Timestamp;
use tokio::{sync::mpsc, task::JoinSet};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error};

use crate::database::DatabasePool;
use crate::{Client, client::ClientInner, error::panic_message};

use super::{
    Breakers, LeadershipWakeup, MaintenanceError, STAGGER_MAX, cleaner, elector::Term,
    exponential_backoff, periodic_enqueuer, random_duration, reindexer, rescuer, scheduler,
    sleep_cancellable,
};

/// Attempts to start the maintainer before requesting resignation (Go
/// `queueMaintainerMaxStartAttempts`).
const START_ATTEMPTS: u32 = 3;

/// Shared inputs of every service in one term.
pub(super) struct ServiceContext {
    pub(super) breakers: Arc<Breakers>,
    pub(super) cancel: CancellationToken,
    pub(super) inner: Arc<ClientInner>,
}

impl ServiceContext {
    pub(super) fn client(&self) -> Client {
        Client {
            inner: Arc::clone(&self.inner),
        }
    }
}

pub(super) struct Maintainer {
    breakers: Arc<Breakers>,
    inner: Arc<ClientInner>,
    /// Asks this client's elector to resign a term.
    resign: mpsc::UnboundedSender<LeadershipWakeup>,
}

impl Maintainer {
    pub(super) fn new(
        inner: Arc<ClientInner>,
        resign: mpsc::UnboundedSender<LeadershipWakeup>,
    ) -> Self {
        Self {
            breakers: Arc::new(Breakers::new(inner.maintenance.batch_sizes)),
            inner,
            resign,
        }
    }

    /// Runs one term at a time. A new term starts only after every service of
    /// the previous term has returned, so services never overlap across terms.
    pub(super) async fn run(
        self,
        cancel: CancellationToken,
        mut terms: mpsc::UnboundedReceiver<Term>,
    ) {
        let mut previous: Option<tokio::task::JoinHandle<()>> = None;
        loop {
            let term = tokio::select! {
                biased;
                () = cancel.cancelled() => break,
                term = terms.recv() => match term {
                    Some(term) => term,
                    None => break,
                },
            };
            if let Some(handle) = previous.take() {
                join_term(handle).await;
            }
            if term.token.is_cancelled() {
                continue;
            }
            previous = Some(tokio::spawn(run_term(
                Arc::clone(&self.inner),
                Arc::clone(&self.breakers),
                self.resign.clone(),
                term,
            )));
        }
        if let Some(handle) = previous {
            join_term(handle).await;
        }
    }
}

async fn join_term(handle: tokio::task::JoinHandle<()>) {
    if let Err(join_error) = handle.await {
        error!(error = %join_error, "River maintenance term task failed");
    }
}

/// Starts the term's services, retrying start failures and requesting
/// resignation once retries are exhausted, then waits for every service.
async fn run_term(
    inner: Arc<ClientInner>,
    breakers: Arc<Breakers>,
    resign: mpsc::UnboundedSender<LeadershipWakeup>,
    term: Term,
) {
    let Term {
        elected_at,
        token: cancel,
    } = term;
    if !start_or_resign(&inner, &cancel, &resign, elected_at).await {
        return;
    }

    let context = Arc::new(ServiceContext {
        breakers,
        cancel: cancel.clone(),
        inner: Arc::clone(&inner),
    });
    let mut services = JoinSet::new();
    services.spawn(supervise_service(
        Arc::clone(&context),
        "periodic job enqueuer",
        periodic_enqueuer::run,
    ));
    services.spawn(run_periodically(
        Arc::clone(&context),
        "job scheduler",
        inner.maintenance.scheduler_interval,
        |context| Box::pin(async move { scheduler::run_once(&context).await }),
    ));
    services.spawn(run_periodically(
        Arc::clone(&context),
        "job rescuer",
        inner.maintenance.rescuer_interval,
        |context| Box::pin(async move { rescuer::run_once(&context).await }),
    ));
    services.spawn(run_periodically(
        Arc::clone(&context),
        "job cleaner",
        inner.maintenance.job_cleaner_interval,
        |context| Box::pin(async move { cleaner::clean_jobs(&context).await }),
    ));
    services.spawn(run_periodically(
        Arc::clone(&context),
        "queue cleaner",
        inner.maintenance.queue_cleaner_interval,
        |context| Box::pin(async move { cleaner::clean_queues(&context).await }),
    ));
    services.spawn(supervise_service(
        Arc::clone(&context),
        "reindexer",
        reindexer::run,
    ));
    match inner.database.pool() {
        #[cfg(feature = "sqlite")]
        DatabasePool::Sqlite(pool) => {
            let pool = pool.clone();
            services.spawn(run_periodically(
                Arc::clone(&context),
                "SQLite notification cleaner",
                cleaner::NOTIFICATION_CLEANER_INTERVAL,
                move |context| {
                    let pool = pool.clone();
                    Box::pin(async move {
                        cleaner::clean_notifications(&context, &pool)
                            .await
                            .map(|_| ())
                    })
                },
            ));
        }
        #[cfg(feature = "postgres")]
        DatabasePool::Postgres(_) => {}
    }
    let term = crate::__private::LeaderTerm {
        elected_at,
        token: cancel.clone(),
    };
    for service in inner.pilot.maintenance_services() {
        services.spawn(supervise_extension_service(
            service,
            crate::client::WeakClient::new(&inner),
            inner.pilot_database(),
            term.clone(),
        ));
    }

    while let Some(result) = services.join_next().await {
        if let Err(join_error) = result {
            error!(error = %join_error, "River maintenance service task failed");
        }
    }
    debug!("River maintenance services stopped");
}

/// Starts the term's maintenance, retrying start failures and asking this
/// client's elector to resign the term once retries are exhausted. Returns
/// whether the term's services should run.
async fn start_or_resign(
    inner: &Arc<ClientInner>,
    cancel: &CancellationToken,
    resign: &mpsc::UnboundedSender<LeadershipWakeup>,
    elected_at: Timestamp,
) -> bool {
    for attempt in 1..=START_ATTEMPTS {
        match start(inner, cancel).await {
            Ok(()) => return true,
            Err(MaintenanceError::Cancelled) => return false,
            Err(start_error) => {
                error!(error = %crate::error::Chain(&start_error), attempt, "River maintenance start failed");
                if attempt < START_ATTEMPTS
                    && !sleep_cancellable(cancel, exponential_backoff(attempt, 7)).await
                {
                    return false;
                }
            }
        }
    }
    if cancel.is_cancelled() {
        return false;
    }
    // Resign locally rather than through a notification, which a client
    // without notifications wouldn't hear. Naming the term keeps a late
    // failure from resigning a newer one.
    error!("River maintenance failed to start after all attempts; resigning leadership");
    let _ = resign.send(LeadershipWakeup::ResignTerm(elected_at));
    false
}

/// Runs an extension's maintenance service for the whole term, restarting it
/// after River's service backoff when it fails, panics, or returns before the
/// term ends. Each run settles before the next starts, and the backoff starts
/// over after a long healthy run.
async fn supervise_extension_service(
    service: Arc<dyn crate::__private::MaintenanceService>,
    client: crate::client::WeakClient,
    database: crate::__private::PilotDatabase,
    term: crate::__private::LeaderTerm,
) {
    let mut attempt = 0;
    loop {
        let started_at = tokio::time::Instant::now();
        // A task of its own, so a panic ends only this run.
        let mut run = JoinSet::new();
        let context = crate::__private::MaintenanceServiceContext {
            client: client.clone(),
            database: database.clone(),
            term: term.clone(),
        };
        let task_service = Arc::clone(&service);
        run.spawn(async move { task_service.run(context).await });
        let outcome = run.join_next().await;
        if term.token.is_cancelled() {
            return;
        }
        if started_at.elapsed() >= crate::client::SERVICE_RESTART_RESET_AFTER {
            attempt = 0;
        }
        attempt += 1;
        let delay = exponential_backoff(attempt, 7);
        let failure = match outcome {
            Some(Ok(Ok(()))) | None => "returned before its leadership term ended".to_owned(),
            Some(Ok(Err(service_error))) => crate::error::Chain(&*service_error).to_string(),
            Some(Err(join_error)) => join_error.to_string(),
        };
        error!(
            service = service.name(),
            attempt,
            error = %failure,
            sleep_duration = ?delay,
            "River extension maintenance service failed; restarting after backoff"
        );
        if !sleep_cancellable(&term.token, delay).await {
            return;
        }
    }
}

/// Runs one of River's maintenance services for the whole term, restarting it
/// after River's service backoff if it panics.
async fn supervise_service<F>(
    context: Arc<ServiceContext>,
    name: &'static str,
    run: impl Fn(Arc<ServiceContext>) -> F,
) where
    F: Future<Output = ()>,
{
    let mut attempt = 0;
    loop {
        let started_at = tokio::time::Instant::now();
        let run = AssertUnwindSafe(run(Arc::clone(&context))).catch_unwind();
        let Err(panic) = run.await else {
            return;
        };
        if started_at.elapsed() >= crate::client::SERVICE_RESTART_RESET_AFTER {
            attempt = 0;
        }
        attempt += 1;
        let delay = exponential_backoff(attempt, 7);
        error!(
            service = name,
            attempt,
            error = panic_message(&panic),
            sleep_duration = ?delay,
            "River maintenance service panicked; restarting after backoff"
        );
        if !sleep_cancellable(&context.cancel, delay).await {
            return;
        }
    }
}

/// Mirrors the only fallible part of Go's `QueueMaintainer.Start`: the
/// periodic job enqueuer runs start hooks on every leadership gain. A hook that
/// panics is skipped, so that maintenance runs without it.
async fn start(inner: &ClientInner, cancel: &CancellationToken) -> Result<(), MaintenanceError> {
    for hook in &inner.hooks {
        let hook = async { hook.periodic_jobs_start(&inner.periodic_jobs).await };
        tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(MaintenanceError::Cancelled),
            result = AssertUnwindSafe(hook).catch_unwind() => match result {
                Ok(result) => result?,
                Err(panic) => error!(
                    error = panic_message(&panic),
                    "River periodic job start hook panicked; starting maintenance without it"
                ),
            },
        }
    }
    Ok(())
}

type RunOnceFuture = std::pin::Pin<Box<dyn Future<Output = Result<(), MaintenanceError>> + Send>>;

/// Runs a service on an interval for the whole term, restarting it if it
/// panics.
async fn run_periodically(
    context: Arc<ServiceContext>,
    name: &'static str,
    interval: Duration,
    run_once: impl Fn(Arc<ServiceContext>) -> RunOnceFuture + Send + Sync + 'static,
) {
    let run_once = &run_once;
    supervise_service(context, name, |context| {
        run_ticks(context, name, interval, run_once)
    })
    .await;
}

/// Runs a service on an interval with an initial staggered tick, like Go's
/// `StaggerStart` plus `NewTickerWithInitialTick`. The stagger is capped by
/// the interval so short test intervals stay responsive.
async fn run_ticks(
    context: Arc<ServiceContext>,
    name: &'static str,
    interval: Duration,
    run_once: &(impl Fn(Arc<ServiceContext>) -> RunOnceFuture + Sync),
) {
    let stagger = random_duration(Duration::ZERO, STAGGER_MAX.min(interval));
    if !sleep_cancellable(&context.cancel, stagger).await {
        return;
    }
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            () = context.cancel.cancelled() => return,
            _ = ticker.tick() => {}
        }
        match run_once(Arc::clone(&context)).await {
            Ok(()) => {}
            Err(MaintenanceError::Cancelled) => return,
            Err(run_error) => {
                if context.cancel.is_cancelled() {
                    return;
                }
                error!(error = %crate::error::Chain(&run_error), service = name, "River maintenance service failed");
            }
        }
    }
}

#[cfg(all(test, feature = "sqlite"))]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use sqlx::sqlite::SqlitePoolOptions;

    use super::*;
    use crate::maintenance::BatchSizes;

    /// Maintenance starts, and other hooks still run, if one panics.
    #[tokio::test]
    async fn panicked_start_hooks_are_skipped() {
        struct StartHook(Option<Arc<AtomicUsize>>);

        #[allow(
            clippy::unused_async_trait_impl,
            reason = "the hook only counts starts"
        )]
        impl crate::Hook for StartHook {
            async fn periodic_jobs_start(
                &self,
                _jobs: &crate::PeriodicJobs,
            ) -> Result<(), crate::BoxError> {
                let starts = self.0.as_ref().expect("the first hook panics");
                starts.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        }

        let pool = SqlitePoolOptions::new()
            .connect_lazy("sqlite::memory:")
            .unwrap();
        let starts = Arc::new(AtomicUsize::new(0));
        let client = Client::builder(pool)
            .hook(StartHook(None))
            .hook(StartHook(Some(Arc::clone(&starts))))
            .build()
            .unwrap();
        start(&client.inner, &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(starts.load(Ordering::SeqCst), 1);
    }

    /// A service whose run panics starts again after the backoff.
    #[tokio::test(start_paused = true)]
    async fn panicked_services_are_restarted() {
        let pool = SqlitePoolOptions::new()
            .connect_lazy("sqlite::memory:")
            .unwrap();
        let client = Client::builder(pool).build().unwrap();
        let context = Arc::new(ServiceContext {
            breakers: Arc::new(Breakers::new(BatchSizes::default())),
            cancel: CancellationToken::new(),
            inner: Arc::clone(&client.inner),
        });
        let runs = Arc::new(AtomicUsize::new(0));
        let service_runs = Arc::clone(&runs);

        tokio::time::timeout(
            Duration::from_mins(1),
            run_periodically(
                context,
                "test service",
                Duration::from_secs(1),
                move |context| {
                    let runs = Arc::clone(&service_runs);
                    Box::pin(async move {
                        assert!(runs.fetch_add(1, Ordering::SeqCst) != 1, "service failed");
                        if runs.load(Ordering::SeqCst) == 4 {
                            context.cancel.cancel();
                        }
                        Ok(())
                    })
                },
            ),
        )
        .await
        .expect("the service runs again after its panic");

        assert_eq!(runs.load(Ordering::SeqCst), 4);
    }
}
