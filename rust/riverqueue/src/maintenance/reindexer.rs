//! Periodically rebuilds River's hot indexes, a port of Go's `Reindexer`.

use std::time::Duration;

use jiff::Timestamp;
use sqlx::AssertSqlSafe;
#[cfg(feature = "postgres")]
use sqlx::{PgConnection, PgPool};
#[cfg(feature = "sqlite")]
use sqlx::{SqlitePool, sqlite::SqliteConnection};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

#[cfg(feature = "postgres")]
use crate::SchemaName;
use crate::database::{DatabasePool, ReindexSchedule};

#[cfg(feature = "postgres")]
use super::postgres::{cancel_backend, cancellable_within};
use super::{MaintenanceError, maintainer::ServiceContext, sleep_cancellable};

/// Time allowed to drop concurrent-build artifacts after a cancelled rebuild
/// (Go uses 15 seconds).
#[cfg(feature = "postgres")]
const ARTIFACT_CLEANUP_TIMEOUT: Duration = Duration::from_secs(15);

/// Virtual machine instructions between checks of whether a SQLite rebuild
/// should stop.
#[cfg(feature = "sqlite")]
const PROGRESS_OPERATIONS: i32 = 1_000;

/// Timeout for catalog queries that decide what to rebuild.
const CATALOG_TIMEOUT: Duration = Duration::from_secs(30);

/// Returns the first scheduled run strictly after `after`.
pub(crate) fn next_run(schedule: ReindexSchedule, after: Timestamp) -> Timestamp {
    match schedule {
        ReindexSchedule::DailyUtc(time) => {
            let date = after.to_zoned(jiff::tz::TimeZone::UTC).date();
            let today = date
                .to_datetime(time)
                .to_zoned(jiff::tz::TimeZone::UTC)
                .expect("valid UTC date")
                .timestamp();
            if today > after {
                today
            } else {
                date.tomorrow()
                    .expect("UTC date has a following day")
                    .to_datetime(time)
                    .to_zoned(jiff::tz::TimeZone::UTC)
                    .expect("valid UTC date")
                    .timestamp()
            }
        }
        ReindexSchedule::Interval(interval) => {
            after.checked_add(interval).unwrap_or(Timestamp::MAX)
        }
    }
}

/// Runs the reindexer for one leadership term.
///
/// Each term schedules from its own start time, so a client that becomes
/// leader after another leader already ran today's reindex does not run it
/// again immediately. Later runs advance from the previous scheduled time, not
/// from when a run finished.
pub(super) async fn run(context: std::sync::Arc<ServiceContext>) {
    let config = context.inner.database.reindex();
    if config.index_names().is_empty() {
        return;
    }
    let mut scheduled = next_run(config.schedule(), Timestamp::now());
    debug!(next_run_at = %scheduled, "River reindexer scheduled its first run");
    loop {
        let wait = scheduled
            .duration_since(Timestamp::now())
            .try_into()
            .unwrap_or_default();
        if !sleep_cancellable(&context.cancel, wait).await {
            return;
        }
        if let Err(list_error) = run_once(&context).await {
            if context.cancel.is_cancelled() {
                return;
            }
            error!(error = %crate::error::Chain(&list_error), "River reindexer could not list indexes");
        }
        scheduled = next_run(config.schedule(), scheduled);
    }
}

/// Rebuilds each configured index in turn. An index that can't be rebuilt is
/// logged and doesn't stop the others.
pub(super) async fn run_once(context: &ServiceContext) -> Result<(), MaintenanceError> {
    let cancel = &context.cancel;
    let config = context.inner.database.reindex();
    let index_names = match context.inner.database.pool() {
        #[cfg(feature = "postgres")]
        DatabasePool::Postgres(pool) => {
            reindexable_index_names(pool, &context.inner.schema, cancel, config.index_names())
                .await?
        }
        #[cfg(feature = "sqlite")]
        DatabasePool::Sqlite(pool) => {
            sqlite_reindexable_index_names(pool, cancel, config.index_names()).await?
        }
    };
    for index_name in index_names {
        let result = match context.inner.database.pool() {
            #[cfg(feature = "postgres")]
            DatabasePool::Postgres(pool) => {
                let schema = &context.inner.schema;
                reindex_one(pool, schema, cancel, &index_name, config.timeout()).await
            }
            #[cfg(feature = "sqlite")]
            DatabasePool::Sqlite(pool) => {
                sqlite_reindex_one(pool, cancel, &index_name, config.timeout()).await
            }
        };
        match result {
            Ok(true) => info!(index_name, "River reindexer rebuilt an index"),
            Ok(false) => {}
            Err(_) if cancel.is_cancelled() => return Err(MaintenanceError::Cancelled),
            Err(reindex_error) => {
                error!(error = %crate::error::Chain(&reindex_error), index_name, "River reindexer failed");
            }
        }
    }
    Ok(())
}

/// Splits configured indexes into those that exist, which it returns, and
/// missing ones, which it warns about.
fn existing_indexes(indexes: impl IntoIterator<Item = (String, bool)>) -> Vec<String> {
    let (existing, missing): (Vec<_>, Vec<_>) =
        indexes.into_iter().partition(|(_, exists)| *exists);
    let names = |indexes: Vec<(String, bool)>| indexes.into_iter().map(|(name, _)| name).collect();
    let missing: Vec<String> = names(missing);
    if !missing.is_empty() {
        warn!(
            ?missing,
            "River reindexer indexes do not exist; run migrations or update the reindexer configuration"
        );
    }
    names(existing)
}

/// Returns configured indexes that exist in the River schema, warning about
/// missing ones (Go `reindexableIndexNames`).
#[cfg(feature = "postgres")]
async fn reindexable_index_names(
    pool: &PgPool,
    schema: &SchemaName,
    cancel: &CancellationToken,
    index_names: &[String],
) -> Result<Vec<String>, MaintenanceError> {
    let rows = tokio::select! {
        biased;
        () = cancel.cancelled() => return Err(MaintenanceError::Cancelled),
        rows = tokio::time::timeout(CATALOG_TIMEOUT, sqlx::query_as::<_, (String, bool)>(
            "SELECT index_name::text, EXISTS (\
                SELECT 1 FROM pg_catalog.pg_class c \
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                WHERE n.nspname = coalesce($2::text, current_schema()) \
                  AND c.relname = index_name AND c.relkind = 'i'\
             ) FROM unnest($1::text[]) AS index_name",
        )
        .bind(index_names)
        .bind(schema.as_deref())
        .fetch_all(pool)) => rows.map_err(|_| MaintenanceError::TimedOut)??,
    };
    Ok(existing_indexes(rows))
}

#[cfg(feature = "sqlite")]
async fn sqlite_reindexable_index_names(
    pool: &SqlitePool,
    cancel: &CancellationToken,
    index_names: &[String],
) -> Result<Vec<String>, MaintenanceError> {
    let mut indexes = Vec::with_capacity(index_names.len());
    for index_name in index_names {
        let exists = cancellable_catalog(
            cancel,
            sqlx::query_scalar(
                "SELECT EXISTS (\
                    SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = cast(? AS text)\
                 )",
            )
            .bind(index_name)
            .fetch_one(pool),
        )
        .await?;
        indexes.push((index_name.clone(), exists));
    }
    Ok(existing_indexes(indexes))
}

/// Rebuilds one SQLite index.
///
/// SQLite rebuilds an index in one statement that either finishes or leaves
/// the index as it was, so unlike on Postgres there's nothing to clean up.
/// Dropping a statement's future doesn't stop it, so a progress handler
/// interrupts it once the timeout passes or the term is cancelled.
#[cfg(feature = "sqlite")]
async fn sqlite_reindex_one(
    pool: &SqlitePool,
    cancel: &CancellationToken,
    index_name: &str,
    timeout: Option<Duration>,
) -> Result<bool, MaintenanceError> {
    let mut connection = tokio::select! {
        biased;
        () = cancel.cancelled() => return Err(MaintenanceError::Cancelled),
        connection = pool.acquire() => connection?,
    };
    let started_at = std::time::Instant::now();
    let timed_out = move || timeout.is_some_and(|timeout| started_at.elapsed() >= timeout);
    let handler_cancel = cancel.clone();
    connection
        .lock_handle()
        .await?
        .set_progress_handler(PROGRESS_OPERATIONS, move || {
            !handler_cancel.is_cancelled() && !timed_out()
        });
    let connection: &mut SqliteConnection = &mut connection;
    let result = sqlx::raw_sql(AssertSqlSafe(format!(
        "REINDEX \"{}\"",
        index_name.replace('"', "\"\"")
    )))
    .execute(&mut *connection)
    .await;
    connection.lock_handle().await?.remove_progress_handler();
    match result {
        Ok(_) => Ok(true),
        Err(_) if cancel.is_cancelled() => Err(MaintenanceError::Cancelled),
        Err(_) if timed_out() => Err(MaintenanceError::TimedOut),
        Err(reindex_error) => Err(reindex_error.into()),
    }
}

/// Lists leftovers of an interrupted `REINDEX CONCURRENTLY`: indexes named
/// like the target with a `_ccnew`/`_ccold` suffix and optional digits.
#[cfg(feature = "postgres")]
async fn reindex_artifacts(
    connection: &mut PgConnection,
    schema: &SchemaName,
    index_name: &str,
) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT index_name FROM (\
            SELECT c.relname::text AS index_name, \
                substring(c.relname FROM length($1::text) + 1) AS suffix \
            FROM pg_catalog.pg_class c \
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
            WHERE n.nspname = coalesce($2::text, current_schema()) \
              AND c.relkind = 'i' AND left(c.relname, length($1::text)) = $1::text\
         ) AS index_artifacts \
         WHERE suffix ~ '^_cc(new|old)[0-9]*$' ORDER BY index_name",
    )
    .bind(index_name)
    .bind(schema.as_deref())
    .fetch_all(connection)
    .await
}

/// Rebuilds one index unless a previous attempt left artifacts behind.
///
/// Like Go, an existing artifact means an earlier rebuild timed out, and
/// retrying would likely fail the same way, so the index is skipped with a
/// warning. When the term is cancelled mid-build, the running statement is
/// cancelled server-side and the fresh artifacts are dropped so that future
/// runs are not skipped forever.
#[cfg(feature = "postgres")]
async fn reindex_one(
    pool: &PgPool,
    schema: &SchemaName,
    cancel: &CancellationToken,
    index_name: &str,
    timeout: Option<Duration>,
) -> Result<bool, MaintenanceError> {
    let mut connection = tokio::select! {
        biased;
        () = cancel.cancelled() => return Err(MaintenanceError::Cancelled),
        connection = pool.acquire() => connection?,
    };
    let artifacts = cancellable_catalog(
        cancel,
        reindex_artifacts(&mut connection, schema, index_name),
    )
    .await?;
    if !artifacts.is_empty() {
        warn!(
            index_name,
            ?artifacts,
            "River reindexer found artifacts of a previous partially completed rebuild; skipping"
        );
        return Ok(false);
    }

    // `REINDEX CONCURRENTLY` cannot run inside a transaction, so its timeout
    // can't be a `SET LOCAL statement_timeout`. A session setting could
    // outlive the rebuild on a pooled server connection behind a
    // transaction-pooling proxy, so like Go, which bounds the rebuild with
    // its context alone, the timeout is enforced client-side by cancelling
    // the statement.
    let backend_pid: i32 = cancellable_catalog(
        cancel,
        sqlx::query_scalar("SELECT pg_backend_pid()").fetch_one(&mut *connection),
    )
    .await?;
    let result = cancellable_within(
        pool,
        backend_pid,
        cancel,
        timeout,
        sqlx::raw_sql(AssertSqlSafe(format!(
            "REINDEX INDEX CONCURRENTLY {}",
            schema.qualify(index_name)
        )))
        .execute(&mut *connection),
    )
    .await;

    if result.is_err() && cancel.is_cancelled() {
        drop_artifacts(pool, &mut connection, schema, index_name, backend_pid).await;
    }
    result.map(|_| true)
}

#[cfg(all(test, feature = "postgres", river_postgres_tests))]
pub(super) async fn reindex_one_for_test(
    pool: &PgPool,
    schema: &SchemaName,
    cancel: &CancellationToken,
    index_name: &str,
) -> Result<bool, MaintenanceError> {
    reindex_one(
        pool,
        schema,
        cancel,
        index_name,
        Some(Duration::from_mins(1)),
    )
    .await
}

/// Drops concurrent-build artifacts left by a cancelled rebuild, bounded so
/// shutdown cannot hang on it.
#[cfg(feature = "postgres")]
async fn drop_artifacts(
    pool: &PgPool,
    connection: &mut PgConnection,
    schema: &SchemaName,
    index_name: &str,
    backend_pid: i32,
) {
    info!(
        index_name,
        "River reindexer stopped mid-build; dropping concurrent artifacts"
    );
    let cleanup = async {
        let artifacts = reindex_artifacts(&mut *connection, schema, index_name).await?;
        for artifact in artifacts {
            if let Err(drop_error) = sqlx::raw_sql(AssertSqlSafe(format!(
                "DROP INDEX CONCURRENTLY IF EXISTS {}",
                schema.qualify(&artifact)
            )))
            .execute(&mut *connection)
            .await
            {
                error!(error = %crate::error::Chain(&drop_error), artifact, "River reindexer could not drop an artifact");
            }
        }
        Ok::<_, sqlx::Error>(())
    };
    match tokio::time::timeout(ARTIFACT_CLEANUP_TIMEOUT, cleanup).await {
        Ok(Ok(())) => {}
        Ok(Err(list_error)) => {
            error!(error = %crate::error::Chain(&list_error), "River reindexer could not list artifacts");
        }
        Err(_) => {
            cancel_backend(pool, backend_pid).await;
            error!(index_name, "River reindexer timed out dropping artifacts");
        }
    }
}

async fn cancellable_catalog<T>(
    cancel: &CancellationToken,
    operation: impl Future<Output = Result<T, sqlx::Error>>,
) -> Result<T, MaintenanceError> {
    tokio::select! {
        biased;
        () = cancel.cancelled() => Err(MaintenanceError::Cancelled),
        result = tokio::time::timeout(CATALOG_TIMEOUT, operation) => match result {
            Ok(result) => result.map_err(MaintenanceError::from),
            Err(_) => Err(MaintenanceError::TimedOut),
        },
    }
}

#[cfg(test)]
mod unit_tests {
    use jiff::civil::Time;

    use super::{ReindexSchedule, next_run};

    #[test]
    fn interval_saturates_at_timestamp_max() {
        // This interval fits Chrono's range but exceeds Jiff's.
        let interval = std::time::Duration::from_hours(20_000 * 365 * 24);
        assert_eq!(
            next_run(
                ReindexSchedule::Interval(interval),
                "2026-01-02T03:04:05Z".parse().unwrap(),
            ),
            jiff::Timestamp::MAX,
        );
    }

    #[test]
    fn schedule_advances_from_the_previous_run() {
        let before_midnight = "2026-08-11T23:59:00Z".parse::<jiff::Timestamp>().unwrap();
        let midnight = "2026-08-12T00:00:00Z".parse::<jiff::Timestamp>().unwrap();
        let daily = ReindexSchedule::DailyUtc(Time::MIN);
        assert_eq!(next_run(daily, before_midnight), midnight);
        // A run exactly at midnight schedules the following midnight, like
        // Go's `t.Add(24h).Truncate(24h)`.
        assert_eq!(
            next_run(daily, midnight),
            "2026-08-13T00:00:00Z".parse::<jiff::Timestamp>().unwrap()
        );
        let interval = ReindexSchedule::Interval(std::time::Duration::from_secs(30));
        assert_eq!(
            next_run(interval, before_midnight),
            before_midnight + jiff::SignedDuration::from_secs(30)
        );
    }
}

#[cfg(all(test, feature = "sqlite"))]
mod sqlite_tests {
    use std::{sync::Arc, time::Duration};

    use riverqueue_migrate::SqliteMigrator;
    use sqlx::{SqlitePool, sqlite::SqlitePoolOptions};
    use tokio_util::sync::CancellationToken;

    use super::{
        super::{BatchSizes, Breakers},
        MaintenanceError, run, run_once, sqlite_reindex_one,
    };
    use crate::{
        Client,
        database::{ReindexConfig, ReindexSchedule, SqliteDatabase},
        maintenance::maintainer::ServiceContext,
    };

    /// Returns a database whose job indexes have mostly empty pages.
    async fn setup() -> SqlitePool {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        SqliteMigrator::new(pool.clone())
            .migrate_up()
            .await
            .unwrap();
        sqlx::raw_sql(
            "WITH RECURSIVE numbers(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM numbers WHERE n < 20000) \
             INSERT INTO river_job (args, kind, max_attempts) \
             SELECT jsonb('{}'), 'reindex_' || (n * 7919 % 20000), 25 FROM numbers; \
             DELETE FROM river_job WHERE id % 10 <> 0;",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool
    }

    async fn free_pages(pool: &SqlitePool) -> i64 {
        sqlx::query_scalar("PRAGMA freelist_count")
            .fetch_one(pool)
            .await
            .unwrap()
    }

    fn context(pool: &SqlitePool, reindex: ReindexConfig) -> ServiceContext {
        let client = Client::builder(SqliteDatabase::new(pool.clone()).with_reindex(reindex))
            .build()
            .unwrap();
        ServiceContext {
            breakers: Arc::new(Breakers::new(BatchSizes::default())),
            cancel: CancellationToken::new(),
            inner: Arc::clone(&client.inner),
        }
    }

    #[tokio::test]
    async fn reindexer_rebuilds_existing_indexes_on_schedule() {
        let pool = setup().await;
        let free_before = free_pages(&pool).await;
        let context = Arc::new(context(
            &pool,
            ReindexConfig::default()
                .with_index_names(["missing_index", "river_job_kind"])
                .with_schedule(ReindexSchedule::Interval(Duration::from_millis(1))),
        ));
        let service = tokio::spawn(run(Arc::clone(&context)));
        tokio::time::timeout(Duration::from_secs(10), async {
            // Rebuilding the index returns its empty pages.
            while free_pages(&pool).await <= free_before {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("index rebuilt");
        context.cancel.cancel();
        service.await.unwrap();
    }

    #[tokio::test]
    async fn default_indexes_missing_on_sqlite_are_skipped() {
        let pool = setup().await;
        let config = ReindexConfig::default();
        let existing = super::sqlite_reindexable_index_names(
            &pool,
            &CancellationToken::new(),
            config.index_names(),
        )
        .await
        .unwrap();
        assert_eq!(
            existing,
            [
                "river_job_kind",
                "river_job_prioritized_fetching_index",
                "river_job_state_and_finalized_at_index",
                "river_job_unique_idx",
            ]
        );
        run_once(&context(&pool, config)).await.unwrap();
    }

    #[tokio::test]
    async fn rebuild_stops_at_its_timeout() {
        let pool = setup().await;
        let cancel = CancellationToken::new();
        let rebuild =
            async |timeout| sqlite_reindex_one(&pool, &cancel, "river_job_kind", timeout).await;

        let free_before = free_pages(&pool).await;
        let result = rebuild(Some(Duration::from_nanos(1))).await;
        assert!(
            matches!(result, Err(MaintenanceError::TimedOut)),
            "{result:?}"
        );
        assert_eq!(free_pages(&pool).await, free_before);

        // The limit doesn't outlive the rebuild it was for.
        assert!(rebuild(None).await.unwrap());
        let check: String = sqlx::query_scalar("PRAGMA integrity_check")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(check, "ok");
    }
}
