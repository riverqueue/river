//! Notification listeners and wakeups.
//!
//! Notifications only shorten the time before producers notice new work,
//! cancellations, and leadership changes; producers keep polling regardless.
//! Like River Go's notifier, a listener therefore never stops the client when
//! the database becomes unavailable. It reconnects with exponential backoff,
//! resubscribes to every topic, and wakes all producers after reconnecting in
//! case notifications were missed while it was disconnected.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
#[cfg(feature = "postgres")]
use std::time::Duration;

use serde::Deserialize;
#[cfg(feature = "postgres")]
use sqlx::postgres::PgListener;
use tokio::sync::{broadcast, oneshot};
use tokio_util::sync::CancellationToken;
#[cfg(feature = "postgres")]
use tracing::info;
use tracing::{debug, error, warn};

use crate::Error;
use crate::client::ClientInner;
use crate::client::attempts::signal_running_attempt;
use crate::client::backoff::exponential_backoff;
#[cfg(feature = "sqlite")]
use crate::client::sqlite_backend_error;
use crate::maintenance::LeadershipWakeup;

/// Timeout for connecting and subscribing, matching River Go's
/// `listenerTimeout`.
#[cfg(feature = "postgres")]
const LISTENER_TIMEOUT: Duration = Duration::from_secs(10);
/// Idle time after which the listener pings its connection, matching River
/// Go's notifier. A dead connection is then detected even without traffic.
#[cfg(feature = "postgres")]
const LISTENER_PING_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Deserialize)]
pub(super) struct ControlNotification {
    pub(super) action: String,
    pub(super) job_id: Option<i64>,
    pub(super) queue: Option<String>,
}

#[derive(Deserialize)]
pub(super) struct InsertNotification {
    pub(super) queue: String,
}

#[derive(Deserialize)]
pub(super) struct LeadershipNotification {
    pub(super) action: String,
    pub(super) leader_id: Option<String>,
}

/// Wakeups for producers. Leadership events travel separately, on
/// [`ClientInner::leadership_wakeups`], so this busier channel lagging can
/// never drop one.
#[derive(Clone, Debug)]
pub(crate) enum RuntimeNotification {
    Insert(String),
    QueueControl(String),
}

/// Tracks whether the client's notifier is listening, like River Go's
/// `Notifier.ListeningSession`.
#[derive(Debug, Default)]
pub(super) struct Listening {
    last_session: AtomicU64,
    /// Whether the session changed while jobs were being claimed.
    missed_during_claim: AtomicBool,
    session: AtomicU64,
}

impl Listening {
    /// Starts a new session, which lasts until the returned guard is dropped.
    /// Only one may be in progress at a time.
    fn begin(&self) -> ListeningSession<'_> {
        let session = self.last_session.fetch_add(1, Ordering::AcqRel) + 1;
        self.session.store(session, Ordering::Release);
        ListeningSession(self)
    }

    /// Records that jobs were claimed and registered, and which session was
    /// current before. If it changed meanwhile, their cancellations may have
    /// been lost, and the check after listening began may have come too early
    /// to see these jobs.
    pub(super) fn claimed_since(&self, session: Option<u64>) {
        if session != self.session() {
            self.missed_during_claim.store(true, Ordering::Release);
        }
    }

    /// Identifies the period for which the notifier has listened without
    /// interruption, or `None` while it isn't listening, such as while it
    /// reconnects or once it's stopped. Notifications sent then are lost, so
    /// something that must learn about them anyway can poll more often while
    /// this is `None`, and once more after it returns a new value.
    pub(super) fn session(&self) -> Option<u64> {
        match self.session.load(Ordering::Acquire) {
            0 => None,
            session => Some(session),
        }
    }

    /// Whether jobs were claimed while the session changed, until it's reset
    /// through [`Self::take_missed_during_claim`].
    pub(super) fn missed_during_claim(&self) -> bool {
        self.missed_during_claim.load(Ordering::Acquire)
    }

    pub(super) fn take_missed_during_claim(&self) -> bool {
        self.missed_during_claim.swap(false, Ordering::AcqRel)
    }
}

/// Ends a listening session when dropped, including when the notifier is
/// cancelled or panics.
struct ListeningSession<'listening>(&'listening Listening);

impl Drop for ListeningSession<'_> {
    fn drop(&mut self) {
        self.0.session.store(0, Ordering::Release);
    }
}

/// Readiness reported once by the notification path.
pub(super) type ReadySender = oneshot::Sender<()>;

/// Holds the notification path's readiness until a listener reports it. The
/// supervisor keeps the slot, so a listener restarted after a panic still
/// reports readiness instead of the client appearing to have stopped.
pub(super) type ReadySlot = Arc<Mutex<Option<ReadySender>>>;

fn report_ready(ready: &ReadySlot) {
    if let Some(ready) = ready
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take()
    {
        let _ = ready.send(());
    }
}

/// Wakes every producer to fetch and refresh its queue state. Used after a
/// listener reconnects, when notifications may have been missed.
#[cfg(feature = "postgres")]
fn wake_all_producers(queue_notifications: &broadcast::Sender<RuntimeNotification>) {
    let _ = queue_notifications.send(RuntimeNotification::Insert("*".to_owned()));
    let _ = queue_notifications.send(RuntimeNotification::QueueControl("*".to_owned()));
}

/// Routes one River notification to local producers and services.
pub(super) fn dispatch_notification(
    inner: &ClientInner,
    queue_notifications: &broadcast::Sender<RuntimeNotification>,
    topic: &str,
    payload: &str,
) {
    match topic {
        crate::NOTIFICATION_TOPIC_INSERT => {
            if let Ok(payload) = serde_json::from_str::<InsertNotification>(payload) {
                let _ = queue_notifications.send(RuntimeNotification::Insert(payload.queue));
            }
        }
        crate::NOTIFICATION_TOPIC_LEADERSHIP => {
            if let Ok(payload) = serde_json::from_str::<LeadershipNotification>(payload) {
                if payload.action == "resigned"
                    && payload.leader_id.as_deref() == Some(inner.id.as_str())
                {
                    return;
                }
                let wakeup = if payload.action == "request_resign" {
                    LeadershipWakeup::RequestResign
                } else {
                    LeadershipWakeup::Changed
                };
                let _ = inner.leadership_wakeups.send(wakeup);
            }
        }
        crate::NOTIFICATION_TOPIC_CONTROL => {
            let Ok(payload) = serde_json::from_str::<ControlNotification>(payload) else {
                warn!(payload, "ignored invalid River control notification");
                return;
            };
            match payload.action.as_str() {
                "cancel" => {
                    if let Some(job_id) = payload.job_id {
                        signal_running_attempt(
                            &inner.running,
                            &inner.pending_cancellations,
                            &inner.fetch_registration_windows,
                            job_id,
                        );
                    }
                }
                // Like Go's producer, a metadata change is handled at once
                // rather than at the next queue poll. The producer reloads
                // the queue and reports changed metadata to the extension.
                "metadata_changed" | "pause" | "resume" => {
                    if let Some(queue) = payload.queue {
                        let _ = queue_notifications.send(RuntimeNotification::QueueControl(queue));
                    }
                }
                _ => debug!(
                    action = payload.action,
                    "ignored unknown River control action"
                ),
            }
        }
        _ => {}
    }
}

/// Listens for Postgres notifications until cancelled.
///
/// The listener uses a dedicated connection opened with the client pool's
/// connect options, like River Go's hijacked listener connection, so it never
/// occupies one of the caller's pool slots. Connection and subscription
/// failures are retried with River's service backoff for as long as the client
/// runs; `ready` is reported once the first subscription succeeds.
#[cfg(feature = "postgres")]
pub(super) async fn run_notifications(
    inner: Arc<ClientInner>,
    pool: sqlx::PgPool,
    cancel: CancellationToken,
    queue_notifications: broadcast::Sender<RuntimeNotification>,
    ready: ReadySlot,
) -> Result<(), Error> {
    let mut attempt = 0;
    let mut missed_notifications = false;
    let mut schema = None;
    loop {
        let result = tokio::select! {
            () = cancel.cancelled() => return Ok(()),
            result = listen_until_error(
                &inner,
                &pool,
                &cancel,
                &queue_notifications,
                &ready,
                &mut schema,
                &mut attempt,
                missed_notifications,
            ) => result,
        };
        let Err(listener_error) = result else {
            return Ok(());
        };
        missed_notifications = true;
        attempt += 1;
        let sleep = exponential_backoff(attempt);
        error!(
            attempt,
            error = %crate::error::Chain(&listener_error),
            sleep_duration = ?sleep,
            "River notification listener failed (will reconnect after backoff); producers keep polling"
        );
        tokio::select! {
            () = cancel.cancelled() => return Ok(()),
            () = tokio::time::sleep(sleep) => {}
        }
    }
}

/// On a server without `LISTEN`/`NOTIFY`, like YugabyteDB by default,
/// reports the notifier ready and idles until cancelled, returning `true`,
/// so the client polls as without notifications. Detects the server the
/// first time.
#[cfg(feature = "postgres")]
async fn idles_without_listen_notify(
    inner: &ClientInner,
    pool: &sqlx::PgPool,
    cancel: &CancellationToken,
    ready: &ReadySlot,
) -> Result<bool, Error> {
    let capabilities = tokio::time::timeout(LISTENER_TIMEOUT, inner.postgres_capabilities(pool))
        .await
        .map_err(|_| {
            Error::runtime_context(
                "notification listener",
                "timed out detecting database capabilities".to_owned(),
            )
        })??;
    if capabilities.supports_listen_notify {
        return Ok(false);
    }
    info!("River's database does not support LISTEN/NOTIFY; polling instead");
    report_ready(ready);
    cancel.cancelled().await;
    Ok(true)
}

/// Connects, subscribes, and dispatches notifications until the connection
/// fails. Returns `Ok` only when cancelled.
#[cfg(feature = "postgres")]
#[expect(
    clippy::too_many_arguments,
    reason = "the reconnect loop threads its listener state through each attempt"
)]
async fn listen_until_error(
    inner: &ClientInner,
    pool: &sqlx::PgPool,
    cancel: &CancellationToken,
    queue_notifications: &broadcast::Sender<RuntimeNotification>,
    ready: &ReadySlot,
    schema: &mut Option<String>,
    attempt: &mut u32,
    missed_notifications: bool,
) -> Result<(), Error> {
    if idles_without_listen_notify(inner, pool, cancel, ready).await? {
        return Ok(());
    }
    let schema = if let Some(schema) = schema {
        schema.clone()
    } else {
        let resolved = match inner.schema.as_deref() {
            Some(schema) => schema.to_owned(),
            None => tokio::time::timeout(
                LISTENER_TIMEOUT,
                sqlx::query_scalar::<_, Option<String>>("SELECT current_schema()").fetch_one(pool),
            )
            .await
            .map_err(|_| {
                Error::runtime_context(
                    "notification listener",
                    "timed out resolving the current schema".to_owned(),
                )
            })??
            .ok_or_else(|| {
                Error::runtime_context("notification listener", "Postgres current_schema() is null")
            })?,
        };
        schema.insert(resolved).clone()
    };
    let topics = [
        crate::NOTIFICATION_TOPIC_CONTROL,
        crate::NOTIFICATION_TOPIC_INSERT,
        crate::NOTIFICATION_TOPIC_LEADERSHIP,
    ]
    .map(|topic| (format!("{schema}.{topic}"), topic));

    // A private one-connection pool lets `PgListener` reconnect by itself
    // without borrowing from, or being limited by, the caller's pool.
    let listener_pool = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(LISTENER_TIMEOUT)
        .idle_timeout(None)
        .max_connections(1)
        .max_lifetime(None)
        .min_connections(0)
        .connect_lazy_with((*pool.connect_options()).clone());
    let mut listener = tokio::time::timeout(LISTENER_TIMEOUT, async {
        let mut listener = PgListener::connect_with(&listener_pool).await?;
        // Otherwise, a health check could finish a reconnect that a receive
        // began, and nothing would tell that notifications were lost.
        listener.eager_reconnect(false);
        listener
            .listen_all(topics.iter().map(|(channel, _)| channel.as_str()))
            .await?;
        Ok::<_, sqlx::Error>(listener)
    })
    .await
    .map_err(|_| {
        Error::runtime_context(
            "notification listener",
            "timed out connecting and subscribing".to_owned(),
        )
    })??;
    debug!("River notification listener healthy");
    let mut listening = Some(inner.listening.begin());
    *attempt = 0;
    report_ready(ready);
    if missed_notifications {
        wake_all_producers(queue_notifications);
    }

    loop {
        let received = tokio::select! {
            () = cancel.cancelled() => return Ok(()),
            received = tokio::time::timeout(LISTENER_PING_INTERVAL, listener.try_recv()) => received,
        };
        match received {
            Ok(Ok(Some(notification))) => {
                let Some((_, topic)) = topics
                    .iter()
                    .find(|(channel, _)| channel == notification.channel())
                else {
                    continue;
                };
                dispatch_notification(inner, queue_notifications, topic, notification.payload());
            }
            // The connection dropped. `PgListener` reconnects and resubscribes
            // for the next query. Anything sent in between is lost, so
            // producers must look for themselves.
            Ok(Ok(None)) => {
                drop(listening.take());
                check_listener(&mut listener).await?;
                warn!("River notification listener reconnected; waking producers");
                listening = Some(inner.listening.begin());
                wake_all_producers(queue_notifications);
            }
            Ok(Err(listener_error)) => return Err(listener_error.into()),
            Err(_) => check_listener(&mut listener).await?,
        }
    }
}

/// Checks that a listener's connection works, or reconnects it if it's known
/// to be lost.
#[cfg(feature = "postgres")]
async fn check_listener(listener: &mut PgListener) -> Result<(), Error> {
    tokio::time::timeout(
        LISTENER_TIMEOUT,
        sqlx::query("SELECT 1").execute(&mut *listener),
    )
    .await
    .map_err(|_| {
        Error::runtime_context("notification listener", "health check timed out".to_owned())
    })??;
    Ok(())
}

/// Polls SQLite's notification outbox until cancelled.
///
/// Like River Go's SQLite listener, the first successful poll connects after
/// the outbox's current maximum ID and subscribes to River's topics, so
/// earlier rows are never delivered. Poll failures (for example `database is
/// locked` while another process holds the write lock) are logged and retried
/// with River's service backoff. The cursor is kept, so no durable
/// notification is skipped.
#[cfg(feature = "sqlite")]
pub(super) async fn run_sqlite_notifications(
    inner: Arc<ClientInner>,
    pool: sqlx::SqlitePool,
    cancel: CancellationToken,
    queue_notifications: broadcast::Sender<RuntimeNotification>,
    ready: ReadySlot,
) -> Result<(), Error> {
    let mut attempt = 0;
    let mut listener = crate::database::sqlite::NotificationListener::default();
    let mut listening = None;
    let mut notification_tick =
        tokio::time::interval(crate::database::sqlite::DEFAULT_NOTIFICATION_POLL_INTERVAL);
    notification_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            () = cancel.cancelled() => return Ok(()),
            _ = notification_tick.tick() => {}
        }
        // Like the rest of a poll, waiting for a connection during an
        // outage must not delay a stop, as Go's cancellable context doesn't.
        let polled = async {
            let mut connection = tokio::select! {
                biased;
                () = cancel.cancelled() => return Ok(()),
                connection = pool.acquire() => connection?,
            };
            if !listener.is_connected() {
                listener
                    .connect(&mut connection)
                    .await
                    .map_err(sqlite_backend_error)?;
            }
            for topic in [
                crate::NOTIFICATION_TOPIC_CONTROL,
                crate::NOTIFICATION_TOPIC_INSERT,
                crate::NOTIFICATION_TOPIC_LEADERSHIP,
            ] {
                listener
                    .listen(&mut connection, topic)
                    .await
                    .map_err(sqlite_backend_error)?;
            }
            listening.get_or_insert_with(|| inner.listening.begin());
            report_ready(&ready);
            while let Some(notification) = listener
                .next(&mut connection)
                .await
                .map_err(sqlite_backend_error)?
            {
                dispatch_notification(
                    &inner,
                    &queue_notifications,
                    &notification.topic,
                    &notification.payload,
                );
            }
            Ok::<_, Error>(())
        }
        .await;
        if let Err(poll_error) = polled {
            drop(listening.take());
            attempt += 1;
            let sleep = exponential_backoff(attempt);
            error!(
                attempt,
                error = %crate::error::Chain(&poll_error),
                sleep_duration = ?sleep,
                "River notification poll failed (will retry after backoff); producers keep polling"
            );
            tokio::select! {
                () = cancel.cancelled() => return Ok(()),
                () = tokio::time::sleep(sleep) => {}
            }
            continue;
        }
        attempt = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::Listening;

    #[test]
    fn listening_session_changes_mark_claims_as_missed() {
        let listening = Listening::default();
        assert_eq!(listening.session(), None);

        let first = listening.begin();
        let session = listening.session();
        assert!(session.is_some());
        listening.claimed_since(session);
        assert!(!listening.missed_during_claim());

        drop(first);
        assert_eq!(listening.session(), None);
        let _second = listening.begin();
        assert_ne!(listening.session(), session);
        assert!(listening.session().is_some());

        listening.claimed_since(session);
        assert!(listening.missed_during_claim());
        assert!(listening.take_missed_during_claim());
        assert!(!listening.missed_during_claim());
    }
}
