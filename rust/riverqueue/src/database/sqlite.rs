//! SQLite operation primitives.
//!
//! SQLite deliberately stays behind River's sealed database boundary. These
//! operations mirror River's storage semantics without exposing SQLx executor
//! types through the public API. Multi-step operations are expressed as small
//! primitives so their caller can compose them in one SQLite transaction.

#![allow(
    clippy::needless_raw_string_hashes,
    reason = "consistent SQL delimiters make large dialect-specific statements easier to audit"
)]
#![allow(
    clippy::struct_field_names,
    reason = "leader_id is the cross-language River protocol field name"
)]

use std::{
    collections::{HashMap, VecDeque},
    time::Duration,
};

use jiff::Timestamp;
use serde_json::{Map, Value, value::RawValue};
use sqlx::{AssertSqlSafe, FromRow, QueryBuilder, Row, Sqlite, SqliteConnection};

use sqlx::sqlite::SqliteRow;

use crate::{
    AttemptError, JobMetadata, JobRow, JobState, METADATA_KEY_UNIQUE_NONCE, Queue,
    client::{DecodedJob, FieldErrors, UndecodableJob, go_time_json, tolerant_row},
    query::{JobListKeyset, JobListSqlPart},
    storage::AttemptIdentity,
};

/// Job columns as River reads them. A JSON column can be changed out of band
/// to text that isn't valid JSON, which makes SQLite's JSON functions fail
/// with "malformed JSON", including the `json()` that converts the stored
/// JSONB to text. Like River Go, such a value is returned as is instead, so
/// the row decodes as undecodable rather than failing the whole statement,
/// and a fetched job with one has its attempt failed. River writes these
/// columns as JSONB, so only text values are checked.
pub(crate) const JOB_COLUMNS: &str = r#"
    id,
    attempt,
    attempted_at,
    CASE WHEN typeof(attempted_by) = 'text' AND NOT json_valid(attempted_by) THEN attempted_by ELSE json(attempted_by) END AS attempted_by,
    created_at,
    CASE WHEN typeof(args) = 'text' AND NOT json_valid(args) THEN args ELSE json(args) END AS encoded_args,
    CASE WHEN typeof(errors) = 'text' AND NOT json_valid(errors) THEN errors ELSE json(errors) END AS errors,
    finalized_at,
    kind,
    max_attempts,
    CASE WHEN typeof(metadata) = 'text' AND NOT json_valid(metadata) THEN metadata ELSE json(metadata) END AS metadata,
    priority,
    queue,
    scheduled_at,
    state,
    CASE WHEN typeof(tags) = 'text' AND NOT json_valid(tags) THEN tags ELSE json(tags) END AS tags,
    unique_key,
    unique_states
"#;

/// Whether a stored JSON column holds text that isn't valid JSON. See
/// [`JOB_COLUMNS`].
macro_rules! invalid_json {
    ($column:literal) => {
        concat!(
            "(typeof(",
            $column,
            ") = 'text' AND NOT json_valid(",
            $column,
            "))"
        )
    };
}

/// A job's `cancel_attempted_at`, treating metadata that isn't valid JSON as
/// not having one. Like River Go, a key with a JSON `null` value still counts,
/// which `->` distinguishes from a missing key.
const CANCEL_ATTEMPTED_AT: &str = "(CASE WHEN typeof(metadata) <> 'text' OR json_valid(metadata) \
     THEN metadata -> 'cancel_attempted_at' END)";

/// Appends the attempt error bound next to `errors`. `errors` is always an
/// array unless it's been changed out of band. Like River Go, any other value
/// is wrapped in an array, as a string if it isn't valid JSON, so the new
/// error is still appended without losing it.
const ERRORS_APPENDED: &str = concat!(
    "CASE WHEN ",
    invalid_json!("errors"),
    " THEN jsonb(json_array(errors, json(?))) \
     WHEN coalesce(json_type(errors), 'array') <> 'array' \
         THEN jsonb(json_array(json(errors), json(?))) \
     ELSE jsonb(json_insert(json(coalesce(errors, jsonb('[]'))), '$[#]', json(?))) END"
);

/// Replace whole top-level values, including JSON null, like Postgres's `||`.
/// A single JSON object is bound to the given parameter; `->` preserves
/// boolean and numeric tokens.
macro_rules! metadata_merged {
    ($updates:literal) => {
        concat!(
            "(WITH updates(doc) AS (SELECT jsonb(",
            $updates,
            r#"))
    SELECT CASE WHEN json_type(metadata) = 'object' THEN (
        SELECT jsonb_group_object(key, jsonb(doc -> fullkey))
        FROM (
            SELECT key, fullkey, metadata AS doc FROM json_each(metadata)
            WHERE key NOT IN (SELECT key FROM updates, json_each(doc))
            UNION ALL
            SELECT key, fullkey, doc FROM updates, json_each(doc)
        )
    ) WHEN json_type(metadata) = 'array' THEN jsonb_insert(metadata, '$[#]', doc)
    ELSE jsonb_array(json(metadata), doc) END FROM updates)"#
        )
    };
}

const QUEUE_COLUMNS: &str = r#"
    created_at,
    json(metadata) AS metadata,
    name,
    paused_at,
    updated_at
"#;

/// A short poll interval keeps local wakeups responsive while queue fetch
/// polling remains the durable recovery path.
pub(crate) const DEFAULT_NOTIFICATION_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// Maximum number of outbox rows a notification listener reads at once,
/// matching River Go's SQLite listener.
pub(crate) const NOTIFICATION_BATCH_SIZE: i64 = 256;

#[derive(Debug, thiserror::Error)]
pub(crate) enum BackendError {
    #[error("invalid SQLite River row: {0}")]
    InvalidRow(String),
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
    #[error("invalid SQLite River JSON")]
    Json(#[from] serde_json::Error),
}

/// Reports SQLite failures the way Postgres's reach callers: as SQLx's own
/// error, with stored values River can't decode as [`sqlx::Error::Decode`].
impl From<BackendError> for sqlx::Error {
    fn from(error: BackendError) -> Self {
        match error {
            BackendError::Sqlx(error) => error,
            BackendError::InvalidRow(message) => {
                Self::Decode(format!("invalid SQLite River row: {message}").into())
            }
            BackendError::Json(error) => Self::Decode(Box::new(error)),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct InsertJob<'a> {
    pub attempted_at: Option<Timestamp>,
    pub attempted_by: &'a [String],
    pub attempt: i32,
    /// When unset, SQLite's `datetime('now', 'subsec')`, like Go's driver.
    pub created_at: Option<Timestamp>,
    pub encoded_args: &'a serde_json::value::RawValue,
    pub errors: &'a [AttemptError],
    pub finalized_at: Option<Timestamp>,
    pub id: Option<i64>,
    pub kind: &'a str,
    pub max_attempts: i32,
    pub metadata: &'a JobMetadata,
    pub priority: i16,
    pub queue: &'a str,
    /// When unset, SQLite's `datetime('now', 'subsec')`, like Go's driver.
    pub scheduled_at: Option<Timestamp>,
    pub state: JobState,
    pub tags: &'a [String],
    pub unique_key: Option<&'a [u8]>,
    pub unique_nonce: Option<&'a str>,
    pub unique_states: Option<u8>,
}

#[derive(Clone, Debug)]
pub(crate) struct InsertedJob {
    pub job: JobRow,
    pub unique_skipped_as_duplicate: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct ClaimJobs<'a> {
    pub client_id: &'a str,
    /// Kinds to claim, or `None` for every kind. Ignored when claiming
    /// selected IDs.
    pub kinds: Option<&'a [String]>,
    pub limit: i32,
    pub max_attempted_by: i32,
    /// When unset, SQLite's `datetime('now', 'subsec')`, like Go's driver.
    pub now: Option<Timestamp>,
    pub queue: &'a str,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct ListJobs<'a> {
    /// Excludes running jobs before applying the limit, as bulk deletion does.
    pub exclude_running: bool,
    pub ids: &'a [i64],
    pub keyset: JobListKeyset,
    pub kinds: &'a [&'a str],
    pub limit: i32,
    pub metadata: Option<&'a Map<String, Value>>,
    pub priorities: &'a [i16],
    pub queues: &'a [&'a str],
    pub states: &'a [JobState],
    pub tags_all: &'a [&'a str],
    pub tags_any: &'a [&'a str],
}

#[derive(Clone, Debug)]
pub(crate) struct CompleteJob<'a> {
    pub attempt: Option<i32>,
    pub error: Option<&'a AttemptError>,
    /// The update applies only while the job is on this attempt.
    pub expected_attempt: AttemptIdentity,
    pub finalized_at: Option<Timestamp>,
    pub id: i64,
    pub metadata_updates: Option<&'a Map<String, Value>>,
    pub now: Timestamp,
    pub scheduled_at: Option<Timestamp>,
    pub state: JobState,
}

#[derive(Clone, Debug)]
pub(crate) struct RescueJob<'a> {
    pub error: &'a AttemptError,
    pub finalized_at: Option<Timestamp>,
    pub id: i64,
    pub scheduled_at: Timestamp,
    pub state: JobState,
    /// The rescue applies only to a job still running from before this time.
    pub stuck_horizon: Timestamp,
}

/// Job cleaner deletion horizons; `None` keeps that state indefinitely.
#[derive(Clone, Debug)]
pub(crate) struct CleanupJobs<'a> {
    pub cancelled_before: Option<Timestamp>,
    pub completed_before: Option<Timestamp>,
    pub discarded_before: Option<Timestamp>,
    pub limit: i32,
    pub queues_excluded: &'a [&'a str],
    pub queues_included: Option<&'a [&'a str]>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Leader {
    pub elected_at: Timestamp,
    pub expires_at: Timestamp,
    pub leader_id: String,
}

#[derive(Clone, Debug, FromRow, PartialEq)]
pub(crate) struct Notification {
    pub id: i64,
    pub payload: String,
    pub topic: String,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct NotificationInput<'a> {
    pub payload: &'a str,
    pub topic: &'a str,
}

// River Go stores `attempt`, `max_attempts`, and `priority` as native
// integers, so they decode as `i64`. A value `JobRow`'s field can't hold
// makes the row undecodable, like other columns River can't represent.
// JSON columns are read as bytes, since a value changed out of band might not
// even be UTF-8.
#[derive(Clone, Debug)]
struct JobRecord {
    attempt: i64,
    attempted_at: Option<Timestamp>,
    attempted_by: Option<Vec<u8>>,
    created_at: Timestamp,
    encoded_args: Vec<u8>,
    errors: Option<Vec<u8>>,
    finalized_at: Option<Timestamp>,
    id: i64,
    kind: String,
    max_attempts: i64,
    metadata: Vec<u8>,
    priority: i64,
    queue: String,
    scheduled_at: Timestamp,
    state: String,
    tags: Vec<u8>,
    unique_key: Option<Vec<u8>>,
    unique_states: Option<i64>,
}

impl<'row> FromRow<'row, SqliteRow> for JobRecord {
    fn from_row(row: &'row SqliteRow) -> Result<Self, sqlx::Error> {
        Ok(Self {
            attempt: row.try_get("attempt")?,
            attempted_at: sqlite_timestamp(row, "attempted_at")?,
            attempted_by: row.try_get("attempted_by")?,
            created_at: sqlite_timestamp_required(row, "created_at")?,
            encoded_args: row.try_get("encoded_args")?,
            errors: row.try_get("errors")?,
            finalized_at: sqlite_timestamp(row, "finalized_at")?,
            id: row.try_get("id")?,
            kind: row.try_get("kind")?,
            max_attempts: row.try_get("max_attempts")?,
            metadata: row.try_get("metadata")?,
            priority: row.try_get("priority")?,
            queue: row.try_get("queue")?,
            scheduled_at: sqlite_timestamp_required(row, "scheduled_at")?,
            state: row.try_get("state")?,
            tags: row.try_get("tags")?,
            unique_key: row.try_get("unique_key")?,
            unique_states: row.try_get("unique_states")?,
        })
    }
}

impl JobRecord {
    /// Decodes the row, failing if any field can't be decoded.
    fn into_job(self) -> Result<JobRow, BackendError> {
        let id = self.id;
        self.decode()
            .map_err(|job| BackendError::InvalidRow(format!("job {id}: {}", job.error)))
    }

    /// Decodes the row, keeping the fields that can be decoded when others
    /// can't, like River Go. JSON columns can be changed to any shape, so
    /// each decodes on its own. River Go reads the metadata as raw JSON, but a
    /// [`JobRow`] can only represent an object.
    fn decode(self) -> DecodedJob {
        let unidentifiable = |error: String| UndecodableJob {
            columns: Vec::new(),
            error: format!("job {}: {error}", self.id),
            row: None,
        };
        let state = JobState::try_from(self.state.as_str())
            .map_err(|error| unidentifiable(error.to_string()))?;

        let mut errors = FieldErrors::default();
        // Like River Go, args that aren't valid JSON are left empty, as
        // `null`, so the job isn't worked with them.
        let encoded_args = errors.field_or_else(
            "args",
            json_text(self.encoded_args)
                .and_then(|text| RawValue::from_string(text).map_err(|error| error.to_string())),
            || RawValue::from_string("null".to_owned()).expect("null is valid JSON"),
        );
        let attempted_by = errors.field(
            "attempted_by",
            self.attempted_by
                .map(json_text)
                .transpose()
                .and_then(|text| {
                    decode_json_strings(text.as_deref()).map_err(|error| error.to_string())
                }),
        );
        let attempt_errors = errors.field(
            "errors",
            self.errors.map(json_text).transpose().and_then(|text| {
                text.as_deref()
                    .map_or_else(|| Ok(Vec::new()), AttemptError::from_json_array_lenient)
                    .map_err(|error| error.to_string())
            }),
        );
        let metadata = errors.field(
            "metadata",
            json_text(self.metadata).and_then(|text| {
                text.parse::<JobMetadata>()
                    .map_err(|error| error.to_string())
            }),
        );
        let tags = errors.field(
            "tags",
            json_text(self.tags).and_then(|text| {
                decode_json_strings(Some(&text)).map_err(|error| error.to_string())
            }),
        );
        let unique_states = errors.field(
            "unique_states",
            self.unique_states.map(decode_unique_states).transpose(),
        );
        let attempt = errors.field("attempt", i32::try_from(self.attempt));
        let max_attempts = errors.field("max_attempts", i32::try_from(self.max_attempts));
        let priority = errors.field("priority", i16::try_from(self.priority));
        errors.finish(JobRow {
            id: self.id,
            attempt,
            attempted_at: self.attempted_at,
            attempted_by,
            created_at: self.created_at,
            encoded_args,
            errors: attempt_errors,
            finalized_at: self.finalized_at,
            kind: self.kind,
            max_attempts,
            metadata,
            priority,
            queue: self.queue,
            scheduled_at: self.scheduled_at,
            state,
            tags,
            unique_key: self.unique_key,
            unique_states,
        })
    }
}

/// Decodes a row selected with [`JOB_COLUMNS`] on its own.
pub(crate) fn decode_job_row(row: &SqliteRow) -> DecodedJob {
    JobRecord::from_row(row)
        .map_err(|error| UndecodableJob {
            columns: Vec::new(),
            error: error.to_string(),
            row: None,
        })?
        .decode()
}

#[derive(Clone, Debug)]
struct QueueRecord {
    created_at: Timestamp,
    metadata: String,
    name: String,
    paused_at: Option<Timestamp>,
    updated_at: Timestamp,
}

impl<'row> FromRow<'row, SqliteRow> for QueueRecord {
    fn from_row(row: &'row SqliteRow) -> Result<Self, sqlx::Error> {
        Ok(Self {
            created_at: sqlite_timestamp_required(row, "created_at")?,
            metadata: row.try_get("metadata")?,
            name: row.try_get("name")?,
            paused_at: sqlite_timestamp(row, "paused_at")?,
            updated_at: sqlite_timestamp_required(row, "updated_at")?,
        })
    }
}

impl QueueRecord {
    fn into_queue(self) -> Result<Queue, BackendError> {
        let metadata: Value = serde_json::from_str(&self.metadata)?;
        let metadata = metadata.as_object().cloned().ok_or_else(|| {
            BackendError::InvalidRow(format!("queue {:?} metadata is not an object", self.name))
        })?;
        Ok(Queue {
            created_at: self.created_at,
            metadata,
            metadata_text: self.metadata,
            name: self.name,
            paused_at: self.paused_at,
            updated_at: self.updated_at,
        })
    }
}

#[derive(Clone, Debug)]
struct LeaderRecord {
    elected_at: Timestamp,
    expires_at: Timestamp,
    leader_id: String,
}

impl<'row> FromRow<'row, SqliteRow> for LeaderRecord {
    fn from_row(row: &'row SqliteRow) -> Result<Self, sqlx::Error> {
        Ok(Self {
            elected_at: sqlite_timestamp_required(row, "elected_at")?,
            expires_at: sqlite_timestamp_required(row, "expires_at")?,
            leader_id: row.try_get("leader_id")?,
        })
    }
}

impl From<LeaderRecord> for Leader {
    fn from(record: LeaderRecord) -> Self {
        Self {
            elected_at: record.elected_at,
            expires_at: record.expires_at,
            leader_id: record.leader_id,
        }
    }
}

/// Converts a JSON column read as bytes to text.
fn json_text(bytes: Vec<u8>) -> Result<String, String> {
    String::from_utf8(bytes).map_err(|error| error.to_string())
}

fn decode_json_or_default<T>(encoded: Option<&str>) -> Result<T, serde_json::Error>
where
    T: serde::de::DeserializeOwned + Default,
{
    encoded.map_or_else(|| Ok(T::default()), serde_json::from_str)
}

/// Decodes a JSON array of strings like Go's `encoding/json` decodes a
/// `[]string`: `null` is empty, as is a `null` element.
fn decode_json_strings(encoded: Option<&str>) -> Result<Vec<String>, serde_json::Error> {
    Ok(
        decode_json_or_default::<Option<Vec<Option<String>>>>(encoded)?
            .unwrap_or_default()
            .into_iter()
            .map(Option::unwrap_or_default)
            .collect(),
    )
}

fn decode_unique_states(bits: i64) -> Result<Vec<JobState>, String> {
    let bits = u8::try_from(bits).map_err(|_| format!("value out of range for byte: {bits}"))?;
    Ok(JobState::ALL
        .iter()
        .copied()
        .filter(|state| bits & state.unique_bit() != 0)
        .collect())
}

// Database timestamps without an offset are UTC. Keep decoding here separate
// from Jiff's SQLx timestamp adapter, which requires an explicit offset.
fn sqlite_timestamp(row: &SqliteRow, column: &str) -> Result<Option<Timestamp>, sqlx::Error> {
    use sqlx::{Decode, TypeInfo, ValueRef};
    let value = row.try_get_raw(column)?;
    if value.is_null() {
        return Ok(None);
    }
    let result = match value.type_info().name() {
        "INTEGER" => Timestamp::from_second(
            <i64 as Decode<Sqlite>>::decode(value).map_err(sqlx::Error::Decode)?,
        ),
        "REAL" => {
            let days = <f64 as Decode<Sqlite>>::decode(value).map_err(sqlx::Error::Decode)?;
            jiff::SignedDuration::try_from_secs_f64((days - 2_440_587.5) * 86_400.0)
                .and_then(|duration| Timestamp::UNIX_EPOCH.checked_add(duration))
        }
        _ => {
            let text = <&str as Decode<Sqlite>>::decode(value).map_err(sqlx::Error::Decode)?;
            text.parse::<Timestamp>().or_else(|_| {
                text.parse::<jiff::civil::DateTime>()
                    // Chrono's SQLite format uses four digits for negative
                    // years; Jiff's default parser requires six.
                    .or_else(|_| jiff::civil::DateTime::strptime("%Y-%m-%d %H:%M:%S%.f", text))
                    .and_then(|datetime| datetime.to_zoned(jiff::tz::TimeZone::UTC))
                    .map(|zoned| zoned.timestamp())
            })
        }
    };
    result.map(Some).map_err(|error| sqlx::Error::ColumnDecode {
        index: column.to_owned(),
        source: Box::new(error),
    })
}

fn sqlite_timestamp_required(row: &SqliteRow, column: &str) -> Result<Timestamp, sqlx::Error> {
    sqlite_timestamp(row, column)?.ok_or_else(|| sqlx::Error::ColumnDecode {
        index: column.to_owned(),
        source: Box::new(sqlx::error::UnexpectedNullError),
    })
}

pub(crate) fn sqlite_time(time: Timestamp) -> String {
    time.round(
        jiff::TimestampRound::new()
            .smallest(jiff::Unit::Millisecond)
            .mode(jiff::RoundMode::HalfCeil),
    )
    // Rounding the last half millisecond would exceed Timestamp::MAX.
    // Formatting truncates it to the last representable millisecond instead.
    .unwrap_or(time)
    .strftime("%Y-%m-%d %H:%M:%S%.3f")
    .to_string()
}

fn sqlite_time_optional(time: Option<Timestamp>) -> Option<String> {
    time.map(sqlite_time)
}

fn sqlite_ttl(ttl: Duration) -> String {
    format!("{:.3} seconds", ttl.as_secs_f64())
}

pub(crate) async fn insert(
    connection: &mut SqliteConnection,
    params: &InsertJob<'_>,
) -> Result<InsertedJob, BackendError> {
    let mut metadata = params.metadata.clone();
    if let Some(nonce) = params.unique_nonce {
        metadata.insert(METADATA_KEY_UNIQUE_NONCE, Value::String(nonce.to_owned()))?;
    }
    let attempted_by = serde_json::to_string(params.attempted_by)?;
    let encoded_args = params.encoded_args.get();
    let errors = serde_json::to_string(params.errors)?;
    let metadata = serde_json::to_string(&metadata)?;
    let tags = serde_json::to_string(params.tags)?;
    // On a conflict, keep the existing kind, which may differ under `exclude_kind`.
    let sql = format!(
        r#"
        INSERT INTO river_job (
            id, args, attempt, attempted_at, attempted_by, created_at, errors,
            finalized_at, kind, max_attempts, metadata, priority, queue,
            scheduled_at, state, tags, unique_key, unique_states
        ) VALUES (
            ?, jsonb(?), ?, ?, CASE WHEN ? = '[]' THEN NULL ELSE jsonb(?) END,
            coalesce(?, datetime('now', 'subsec')),
            CASE WHEN ? = '[]' THEN NULL ELSE jsonb(?) END, ?, ?, ?,
            jsonb(?), ?, ?, coalesce(?, datetime('now', 'subsec')), ?, jsonb(?), ?, ?
        )
        ON CONFLICT (unique_key)
            WHERE unique_key IS NOT NULL
                AND unique_states IS NOT NULL
                AND CASE state
                    WHEN 'available' THEN unique_states & (1 << 0)
                    WHEN 'cancelled' THEN unique_states & (1 << 1)
                    WHEN 'completed' THEN unique_states & (1 << 2)
                    WHEN 'discarded' THEN unique_states & (1 << 3)
                    WHEN 'pending' THEN unique_states & (1 << 4)
                    WHEN 'retryable' THEN unique_states & (1 << 5)
                    WHEN 'running' THEN unique_states & (1 << 6)
                    WHEN 'scheduled' THEN unique_states & (1 << 7)
                    ELSE 0
                END >= 1
            DO UPDATE SET kind = river_job.kind
        RETURNING {JOB_COLUMNS}
        "#
    );
    let record = sqlx::query_as::<_, JobRecord>(AssertSqlSafe(sql))
        .bind(params.id)
        .bind(encoded_args)
        .bind(params.attempt)
        .bind(sqlite_time_optional(params.attempted_at))
        .bind(&attempted_by)
        .bind(&attempted_by)
        .bind(sqlite_time_optional(params.created_at))
        .bind(&errors)
        .bind(&errors)
        .bind(sqlite_time_optional(params.finalized_at))
        .bind(params.kind)
        .bind(params.max_attempts)
        .bind(metadata)
        .bind(params.priority)
        .bind(params.queue)
        .bind(sqlite_time_optional(params.scheduled_at))
        .bind(params.state.as_str())
        .bind(tags)
        .bind(params.unique_key)
        .bind(params.unique_states.map(i64::from))
        .fetch_one(&mut *connection)
        .await?;
    let job = record.into_job()?;
    let unique_skipped_as_duplicate = params.unique_nonce.is_some_and(|nonce| {
        job.metadata
            .get::<String>(METADATA_KEY_UNIQUE_NONCE)
            .ok()
            .flatten()
            .as_deref()
            != Some(nonce)
    });
    Ok(InsertedJob {
        job,
        unique_skipped_as_duplicate,
    })
}

/// Claims due jobs. The claim commits even when a row cannot be decoded, so
/// each row is decoded separately and the caller records a failed attempt for
/// any undecodable row instead of stranding the whole batch as running.
pub(crate) async fn claim(
    connection: &mut SqliteConnection,
    params: &ClaimJobs<'_>,
) -> Result<Vec<DecodedJob>, BackendError> {
    if params.limit <= 0 {
        return Ok(Vec::new());
    }

    let mut query = claim_query(params)?;
    let rows = query.build().fetch_all(&mut *connection).await?;
    Ok(rows.iter().map(decode_job_row).collect())
}

fn claim_query(params: &ClaimJobs<'_>) -> Result<QueryBuilder<Sqlite>, BackendError> {
    // This never inserts a job. It selects jobs along with their new values, and
    // because every ID already exists, `ON CONFLICT` stores those values in the
    // existing rows. SQLite always finds a conflicting row by its primary key.
    // With `UPDATE ... WHERE id IN (...)`, it may instead read the whole table,
    // depending on its statistics from `ANALYZE`.
    //
    // `INDEXED BY` and the list of every priority let SQLite search by
    // `scheduled_at` within each priority and stop at the limit. Otherwise, it
    // may read every job that isn't due yet but has a more urgent priority than
    // the ones that are. A paused queue sets the limit to zero because a
    // condition in `WHERE` would still be checked against every due job.
    //
    // `kind` is only selected because the column requires a value.
    let now = sqlite_time_optional(params.now);
    let mut query = QueryBuilder::<Sqlite>::new(
        r#"
        INSERT INTO river_job (id, attempt, attempted_at, attempted_by, kind)
        SELECT river_job.id, river_job.attempt + 1, "#,
    );
    push_now(&mut query, now.as_deref());
    query.push(", ");
    push_attempted_by_appended(&mut query, params);
    query.push(
        r#", river_job.kind
        FROM river_job INDEXED BY river_job_prioritized_fetching_index
        WHERE priority IN (1, 2, 3, 4)
          AND queue = "#,
    );
    query.push_bind(params.queue);
    query.push(" AND scheduled_at <= ");
    push_now(&mut query, now.as_deref());
    query.push(" AND state = 'available'");
    if let Some(kinds) = params.kinds {
        query.push(" AND kind IN (SELECT value FROM json_each(");
        query.push_bind(serde_json::to_string(kinds)?);
        query.push("))");
    }
    query.push(
        r#"
        ORDER BY priority ASC, scheduled_at ASC, id ASC
        LIMIT CASE
            WHEN EXISTS (
                SELECT 1
                FROM river_queue
                WHERE river_queue.paused_at IS NOT NULL
                  AND river_queue.name = "#,
    );
    query.push_bind(params.queue);
    query.push(") THEN 0 ELSE ");
    query.push_bind(params.limit);
    query.push(format!(
        r#" END
        ON CONFLICT (id) DO UPDATE
        SET
            attempt = excluded.attempt,
            attempted_at = excluded.attempted_at,
            attempted_by = excluded.attempted_by,
            state = 'running'
        RETURNING {JOB_COLUMNS}"#
    ));
    Ok(query)
}

/// Pushes a time, or the database's current time without one.
fn push_now(query: &mut QueryBuilder<Sqlite>, now: Option<&str>) {
    query.push("coalesce(");
    query.push_bind(now.map(str::to_owned));
    query.push(", datetime('now', 'subsec'))");
}

/// Pushes `attempted_by` with this client appended, keeping at most
/// `max_attempted_by` entries. Like River Go, an `attempted_by` that isn't
/// valid JSON is left in place, since `json_each` would fail on it and with
/// it the whole claim; the job is then claimed as undecodable. `json_each`'s
/// input is guarded too, as River Go guards it for SQLite implementations that
/// evaluate a `CASE` branch that isn't taken.
fn push_attempted_by_appended(query: &mut QueryBuilder<Sqlite>, params: &ClaimJobs<'_>) {
    query.push(concat!(
        "CASE WHEN ",
        invalid_json!("attempted_by"),
        r#" THEN attempted_by ELSE jsonb(json_insert(
            (
                SELECT jsonb_group_array(value)
                FROM (
                    SELECT value FROM (
                        SELECT key, value
                        FROM json_each(CASE WHEN "#,
        invalid_json!("attempted_by"),
        r#" THEN jsonb('[]') ELSE coalesce(attempted_by, jsonb('[]')) END)
                        ORDER BY key DESC
                        LIMIT "#,
    ));
    query.push_bind(params.max_attempted_by.saturating_sub(1));
    query.push(
        r#"
                    ) ORDER BY key ASC
                )
            ),
            '$[#]',
            "#,
    );
    query.push_bind(params.client_id.to_owned());
    query.push(")) END");
}

/// Claims exactly the IDs selected by an exact-version extension.
///
/// The caller keeps selection and this update in one transaction. Eligibility
/// beyond the final running-state guard is deliberately the selector's
/// responsibility, matching the Postgres interception path.
pub(crate) async fn claim_selected(
    connection: &mut SqliteConnection,
    params: &ClaimJobs<'_>,
    ids: &[i64],
) -> Result<Vec<DecodedJob>, BackendError> {
    if params.limit <= 0 || ids.is_empty() {
        return Ok(Vec::new());
    }

    let now = sqlite_time_optional(params.now);
    let mut query = QueryBuilder::<Sqlite>::new(
        r#"
        UPDATE river_job
        SET
            attempt = attempt + 1,
            attempted_at = "#,
    );
    push_now(&mut query, now.as_deref());
    query.push(", attempted_by = ");
    push_attempted_by_appended(&mut query, params);
    query.push(
        r#",
            state = 'running'
        WHERE state = 'available' AND id IN ("#,
    );
    {
        let mut separated = query.separated(", ");
        for id in ids {
            separated.push_bind(id);
        }
    }
    query.push(format!(") RETURNING {JOB_COLUMNS}"));

    let rows = query.build().fetch_all(&mut *connection).await?;
    Ok(rows.iter().map(decode_job_row).collect())
}

pub(crate) async fn get(
    connection: &mut SqliteConnection,
    id: i64,
) -> Result<Option<JobRow>, BackendError> {
    let sql = format!("SELECT {JOB_COLUMNS} FROM river_job WHERE id = ? LIMIT 1");
    sqlx::query_as::<_, JobRecord>(AssertSqlSafe(sql))
        .bind(id)
        .fetch_optional(&mut *connection)
        .await?
        .map(JobRecord::into_job)
        .transpose()
}

#[allow(
    clippy::too_many_lines,
    reason = "the bound-only query builder keeps all list filters and keyset ordering auditable"
)]
pub(crate) async fn list(
    connection: &mut SqliteConnection,
    params: &ListJobs<'_>,
) -> Result<Vec<JobRow>, BackendError> {
    if params.limit <= 0 {
        return Ok(Vec::new());
    }

    let mut query =
        QueryBuilder::<Sqlite>::new(format!("SELECT {JOB_COLUMNS} FROM river_job WHERE true"));
    if let Some(after) = params.keyset.after_sql() {
        query.push(" AND ");
        for part in after {
            match part {
                JobListSqlPart::AfterId => {
                    query.push_bind(params.keyset.after_id().expect("cursor has an ID"));
                }
                JobListSqlPart::AfterTime => {
                    query.push_bind(sqlite_time(
                        params.keyset.after_time().expect("cursor has a time"),
                    ));
                }
                JobListSqlPart::Sql(sql) => {
                    query.push(sql);
                }
            }
        }
    }
    if params.exclude_running {
        query.push(" AND state != 'running'");
    }
    if !params.ids.is_empty() {
        query.push(" AND id IN (");
        let mut separated = query.separated(", ");
        for id in params.ids {
            separated.push_bind(id);
        }
        separated.push_unseparated(")");
    }
    if !params.kinds.is_empty() {
        query.push(" AND kind IN (");
        let mut separated = query.separated(", ");
        for kind in params.kinds {
            separated.push_bind(kind);
        }
        separated.push_unseparated(")");
    }
    if !params.priorities.is_empty() {
        query.push(" AND priority IN (");
        let mut separated = query.separated(", ");
        for priority in params.priorities {
            separated.push_bind(priority);
        }
        separated.push_unseparated(")");
    }
    if !params.queues.is_empty() {
        query.push(" AND queue IN (");
        let mut separated = query.separated(", ");
        for queue in params.queues {
            separated.push_bind(queue);
        }
        separated.push_unseparated(")");
    }
    if !params.states.is_empty() {
        query.push(" AND state IN (");
        let mut separated = query.separated(", ");
        for state in params.states {
            separated.push_bind(state.as_str());
        }
        separated.push_unseparated(")");
    }
    if let Some(metadata) = params.metadata {
        push_contains_object(&mut query, "metadata", metadata, &mut 0);
    }
    for tag in params.tags_all {
        query
            .push(" AND EXISTS (SELECT 1 FROM json_each(json(tags)) WHERE value = ")
            .push_bind(tag)
            .push(")");
    }
    if !params.tags_any.is_empty() {
        query.push(" AND EXISTS (SELECT 1 FROM json_each(json(tags)) WHERE value IN (");
        let mut separated = query.separated(", ");
        for tag in params.tags_any {
            separated.push_bind(tag);
        }
        separated.push_unseparated("))");
    }
    query.push(" ORDER BY ").push(params.keyset.order_sql());
    query.push(" LIMIT ").push_bind(params.limit);

    let records = query
        .build_query_as::<JobRecord>()
        .fetch_all(&mut *connection)
        .await?;
    records.into_iter().map(JobRecord::into_job).collect()
}

/// Pushes conditions that the JSON object `source` (an SQL expression)
/// contains `fragment`, with Postgres's `jsonb @>` semantics: each key must
/// be present with a contained value. Keys and scalars are bound, so no JSON
/// path quoting is involved.
fn push_contains_object(
    query: &mut QueryBuilder<Sqlite>,
    source: &str,
    fragment: &Map<String, Value>,
    aliases: &mut usize,
) {
    for (key, value) in fragment {
        let alias = format!("contains_{aliases}");
        *aliases += 1;
        query.push(format!(
            " AND EXISTS (SELECT 1 FROM json_each({source}) AS {alias} WHERE {alias}.key = "
        ));
        query.push_bind(key.clone());
        query.push(" AND ");
        push_contains_value(query, &alias, value, aliases);
        query.push(")");
    }
}

/// Pushes a condition that the `json_each` row `alias` contains `fragment`.
/// Like Postgres, scalars match only scalars of the same type (numbers
/// compare numerically), objects match objects containing every key, and an
/// array matches an array containing each of its elements.
fn push_contains_value(
    query: &mut QueryBuilder<Sqlite>,
    alias: &str,
    fragment: &Value,
    aliases: &mut usize,
) {
    match fragment {
        Value::Null => {
            query.push(format!("{alias}.type = 'null'"));
        }
        Value::Bool(true) => {
            query.push(format!("{alias}.type = 'true'"));
        }
        Value::Bool(false) => {
            query.push(format!("{alias}.type = 'false'"));
        }
        Value::Number(number) => {
            query.push(format!(
                "{alias}.type IN ('integer', 'real') AND {alias}.value = "
            ));
            if let Some(integer) = number.as_i64() {
                query.push_bind(integer);
            } else {
                query.push_bind(number.as_f64().unwrap_or(f64::NAN));
            }
        }
        Value::String(string) => {
            query.push(format!("{alias}.type = 'text' AND {alias}.value = "));
            query.push_bind(string.clone());
        }
        Value::Object(object) => {
            query.push(format!("{alias}.type = 'object'"));
            push_contains_object(query, &format!("{alias}.value"), object, aliases);
        }
        Value::Array(elements) => {
            query.push(format!("{alias}.type = 'array'"));
            for element in elements {
                let element_alias = format!("contains_{aliases}");
                *aliases += 1;
                query.push(format!(
                    " AND EXISTS (SELECT 1 FROM json_each({alias}.value) AS {element_alias} \
                     WHERE "
                ));
                push_contains_value(query, &element_alias, element, aliases);
                query.push(")");
            }
        }
    }
}

/// Marks cancellation intent. A running job stays running so its worker can
/// observe cancellation; any other non-finalized job is finalized immediately.
pub(crate) async fn cancel(
    connection: &mut SqliteConnection,
    id: i64,
    now: Option<Timestamp>,
) -> Result<Option<JobRow>, BackendError> {
    let cancel_attempted_at = go_time_json(now.unwrap_or_else(Timestamp::now));
    let sql = format!(
        r#"
        UPDATE river_job
        SET
            state = CASE WHEN state = 'running' THEN state ELSE 'cancelled' END,
            finalized_at = CASE WHEN state = 'running' THEN finalized_at ELSE coalesce(?, datetime('now', 'subsec')) END,
            metadata = jsonb_set(metadata, '$.cancel_attempted_at', ?)
        WHERE id = ?
          AND state NOT IN ('cancelled', 'completed', 'discarded')
          AND finalized_at IS NULL
        RETURNING {JOB_COLUMNS}
        "#
    );
    sqlx::query_as::<_, JobRecord>(AssertSqlSafe(sql))
        .bind(sqlite_time_optional(now))
        .bind(cancel_attempted_at)
        .bind(id)
        .fetch_optional(&mut *connection)
        .await?
        .map(JobRecord::into_job)
        .transpose()
}

/// Deletes a non-running job. A missing result is intentionally ambiguous;
/// callers distinguish not-found from running inside the same transaction.
pub(crate) async fn delete(
    connection: &mut SqliteConnection,
    id: i64,
) -> Result<Option<JobRow>, BackendError> {
    let sql = format!(
        "DELETE FROM river_job WHERE id = ? AND state != 'running' RETURNING {JOB_COLUMNS}"
    );
    sqlx::query_as::<_, JobRecord>(AssertSqlSafe(sql))
        .bind(id)
        .fetch_optional(&mut *connection)
        .await?
        .map(JobRecord::into_job)
        .transpose()
}

/// Makes a non-running job immediately available. A missing result is
/// intentionally ambiguous; callers fetch in the same transaction to
/// distinguish running, already-available, and not-found jobs.
pub(crate) async fn retry(
    connection: &mut SqliteConnection,
    id: i64,
    now: Option<Timestamp>,
) -> Result<Option<JobRow>, BackendError> {
    let sql = format!(
        r#"
        UPDATE river_job
        SET
            state = 'available',
            max_attempts = CASE
                WHEN attempt = max_attempts THEN max_attempts + 1
                ELSE max_attempts
            END,
            finalized_at = NULL,
            metadata = jsonb_remove(metadata, '$.cancel_attempted_at'),
            scheduled_at = coalesce(?, datetime('now', 'subsec'))
        WHERE id = ?
          AND state != 'running'
          AND (state != 'available' OR scheduled_at > coalesce(?, datetime('now', 'subsec')))
        RETURNING {JOB_COLUMNS}
        "#
    );
    sqlx::query_as::<_, JobRecord>(AssertSqlSafe(sql))
        .bind(sqlite_time_optional(now))
        .bind(id)
        .bind(sqlite_time_optional(now))
        .fetch_optional(&mut *connection)
        .await?
        .map(JobRecord::into_job)
        .transpose()
}

pub(crate) async fn complete(
    connection: &mut SqliteConnection,
    params: &CompleteJob<'_>,
) -> Result<Option<JobRow>, BackendError> {
    complete_decoded(connection, params)
        .await?
        .map(|row| row.map_err(|job| BackendError::InvalidRow(job.error)))
        .transpose()
}

/// Sets a running job's state, decoding the returned row separately so a
/// malformed row cannot fail the surrounding completion transaction.
pub(crate) async fn complete_decoded(
    connection: &mut SqliteConnection,
    params: &CompleteJob<'_>,
) -> Result<Option<DecodedJob>, BackendError> {
    let error = params
        .error
        .map(serde_json::to_string)
        .transpose()?
        .unwrap_or_else(|| "{}".to_owned());
    let metadata = params
        .metadata_updates
        .map(serde_json::to_string)
        .transpose()?
        .unwrap_or_else(|| "{}".to_owned());
    let should_cancel = format!(
        "((?1 = 'available' OR ?1 = 'retryable' OR ?1 = 'scheduled') \
         AND {CANCEL_ATTEMPTED_AT} IS NOT NULL)"
    );
    let not_should_cancel = format!(
        "(cast(?1 AS text) <> 'available' AND ?1 <> 'retryable' AND ?1 <> 'scheduled' \
         OR {CANCEL_ATTEMPTED_AT} IS NULL)"
    );
    let metadata_merged = metadata_merged!("?17");
    // This is River Go's `JobSetStateIfRunning`, except for how it merges
    // metadata and the columns it returns. Metadata that isn't valid JSON is
    // left in place, and `errors` is handled as in `ERRORS_APPENDED`.
    let sql = format!(
        r#"
        UPDATE river_job
        SET
            attempt      = CASE WHEN {not_should_cancel} AND cast(?2 AS boolean)
                                THEN ?3
                                ELSE attempt END,
            errors       = CASE WHEN cast(?4 AS boolean) AND typeof(errors) = 'text' AND NOT json_valid(errors)
                                THEN jsonb(json_array(errors, json(?5)))
                                WHEN cast(?4 AS boolean) AND coalesce(json_type(errors), 'array') <> 'array'
                                THEN jsonb(json_array(json(errors), json(?5)))
                                WHEN cast(?4 AS boolean)
                                THEN jsonb(json_insert(json(coalesce(errors, jsonb('[]'))), '$[#]', json(?5)))
                                ELSE errors END,
            finalized_at = CASE WHEN {should_cancel}
                                THEN coalesce(cast(?6 AS text), datetime('now', 'subsec'))
                                WHEN cast(?7 AS boolean)
                                THEN cast(?8 AS text)
                                ELSE finalized_at END,
            metadata     = CASE WHEN cast(?9 AS boolean) AND (typeof(metadata) <> 'text' OR json_valid(metadata))
                                THEN {metadata_merged}
                                ELSE metadata END,
            scheduled_at = CASE WHEN {not_should_cancel} AND cast(?10 AS boolean)
                                THEN cast(?11 AS text)
                                ELSE scheduled_at END,
            state        = CASE WHEN {should_cancel}
                                THEN 'cancelled'
                                ELSE ?1 END
        WHERE id = ?12
            AND state = 'running'
            AND (NOT cast(?13 AS boolean) OR attempt = ?14)
            AND (NOT cast(?15 AS boolean) OR attempted_at = cast(?16 AS text))
        RETURNING {JOB_COLUMNS}
        "#
    );
    let row = sqlx::query(AssertSqlSafe(sql))
        .bind(params.state.as_str())
        .bind(params.attempt.is_some())
        .bind(params.attempt.unwrap_or_default())
        .bind(params.error.is_some())
        .bind(error)
        .bind(sqlite_time(params.now))
        .bind(params.finalized_at.is_some())
        .bind(sqlite_time_optional(params.finalized_at))
        .bind(params.metadata_updates.is_some())
        .bind(params.scheduled_at.is_some())
        .bind(sqlite_time_optional(params.scheduled_at))
        .bind(params.id)
        .bind(params.expected_attempt.attempt.is_some())
        .bind(params.expected_attempt.attempt)
        .bind(params.expected_attempt.attempted_at.is_some())
        .bind(sqlite_time_optional(params.expected_attempt.attempted_at))
        .bind(metadata)
        .fetch_optional(&mut *connection)
        .await?;
    Ok(row.as_ref().map(decode_job_row))
}

/// Applies completion metadata after another actor has already moved a job
/// out of `running`, preserving the winning terminal state.
///
/// A job that's on another attempt, or still running, is returned unchanged.
pub(crate) async fn merge_metadata_if_not_running(
    connection: &mut SqliteConnection,
    id: i64,
    expected_attempt: AttemptIdentity,
    metadata_updates: &Map<String, Value>,
) -> Result<Option<DecodedJob>, BackendError> {
    let metadata = serde_json::to_string(metadata_updates)?;
    let metadata_merged = metadata_merged!("?6");
    // This is River Go's `JobSetMetadataIfNotRunning`, except for how it merges
    // metadata and the columns it returns. Metadata that isn't valid JSON is
    // left in place.
    let sql = format!(
        r#"
        UPDATE river_job
        SET metadata = CASE WHEN state != 'running'
                                 AND (NOT cast(?1 AS boolean) OR attempt = ?2)
                                 AND (NOT cast(?3 AS boolean) OR attempted_at = cast(?4 AS text))
                                 AND (typeof(metadata) <> 'text' OR json_valid(metadata))
                            THEN {metadata_merged}
                            ELSE metadata END
        WHERE id = ?5
        RETURNING {JOB_COLUMNS}
        "#
    );
    let row = sqlx::query(AssertSqlSafe(sql))
        .bind(expected_attempt.attempt.is_some())
        .bind(expected_attempt.attempt)
        .bind(expected_attempt.attempted_at.is_some())
        .bind(sqlite_time_optional(expected_attempt.attempted_at))
        .bind(id)
        .bind(metadata)
        .fetch_optional(&mut *connection)
        .await?;
    Ok(row.as_ref().map(decode_job_row))
}

/// Merges metadata into a job that's on the expected attempt, in any state.
pub(crate) async fn update(
    connection: &mut SqliteConnection,
    id: i64,
    expected_attempt: AttemptIdentity,
    metadata_updates: &Map<String, Value>,
) -> Result<Option<JobRow>, BackendError> {
    let metadata = serde_json::to_string(metadata_updates)?;
    let metadata_merged = metadata_merged!("?1");
    let sql = format!(
        r#"
        UPDATE river_job
        SET metadata = {metadata_merged}
        WHERE id = ?2
            AND (NOT cast(?3 AS boolean) OR attempt = ?4)
            AND (NOT cast(?5 AS boolean) OR attempted_at = cast(?6 AS text))
        RETURNING {JOB_COLUMNS}
        "#
    );
    sqlx::query_as::<_, JobRecord>(AssertSqlSafe(sql))
        .bind(metadata)
        .bind(id)
        .bind(expected_attempt.attempt.is_some())
        .bind(expected_attempt.attempt)
        .bind(expected_attempt.attempted_at.is_some())
        .bind(sqlite_time_optional(expected_attempt.attempted_at))
        .fetch_optional(&mut *connection)
        .await?
        .map(JobRecord::into_job)
        .transpose()
}

pub(crate) async fn queue_upsert(
    connection: &mut SqliteConnection,
    name: &str,
    metadata: &Map<String, Value>,
    paused_at: Option<Timestamp>,
    now: Option<Timestamp>,
) -> Result<Queue, BackendError> {
    let metadata = serde_json::to_string(metadata)?;
    let sql = format!(
        r#"
        INSERT INTO river_queue (created_at, metadata, name, paused_at, updated_at)
        VALUES (
            coalesce(?, datetime('now', 'subsec')), jsonb(?), ?, ?,
            coalesce(?, datetime('now', 'subsec'))
        )
        ON CONFLICT (name) DO UPDATE SET updated_at = excluded.updated_at
        RETURNING {QUEUE_COLUMNS}
        "#
    );
    sqlx::query_as::<_, QueueRecord>(AssertSqlSafe(sql))
        .bind(sqlite_time_optional(now))
        .bind(metadata)
        .bind(name)
        .bind(sqlite_time_optional(paused_at))
        .bind(sqlite_time_optional(now))
        .fetch_one(&mut *connection)
        .await?
        .into_queue()
}

pub(crate) async fn queue_get(
    connection: &mut SqliteConnection,
    name: &str,
) -> Result<Option<Queue>, BackendError> {
    let sql = format!("SELECT {QUEUE_COLUMNS} FROM river_queue WHERE name = ?");
    sqlx::query_as::<_, QueueRecord>(AssertSqlSafe(sql))
        .bind(name)
        .fetch_optional(&mut *connection)
        .await?
        .map(QueueRecord::into_queue)
        .transpose()
}

pub(crate) async fn queue_list(
    connection: &mut SqliteConnection,
    limit: i32,
) -> Result<Vec<Queue>, BackendError> {
    if limit <= 0 {
        return Ok(Vec::new());
    }
    let sql = format!("SELECT {QUEUE_COLUMNS} FROM river_queue ORDER BY name ASC LIMIT ?");
    let records = sqlx::query_as::<_, QueueRecord>(AssertSqlSafe(sql))
        .bind(limit)
        .fetch_all(&mut *connection)
        .await?;
    records.into_iter().map(QueueRecord::into_queue).collect()
}

pub(crate) async fn queue_pause(
    connection: &mut SqliteConnection,
    name: &str,
    now: Option<Timestamp>,
) -> Result<Vec<Queue>, BackendError> {
    queue_set_paused(connection, name, true, now).await
}

pub(crate) async fn queue_resume(
    connection: &mut SqliteConnection,
    name: &str,
    now: Option<Timestamp>,
) -> Result<Vec<Queue>, BackendError> {
    queue_set_paused(connection, name, false, now).await
}

async fn queue_set_paused(
    connection: &mut SqliteConnection,
    name: &str,
    paused: bool,
    now: Option<Timestamp>,
) -> Result<Vec<Queue>, BackendError> {
    let (paused_at_sql, changed_sql) = if paused {
        (
            "coalesce(paused_at, ?, datetime('now', 'subsec'))",
            "paused_at IS NULL",
        )
    } else {
        ("NULL", "paused_at IS NOT NULL")
    };
    let sql = format!(
        r#"
        UPDATE river_queue
        SET
            paused_at = {paused_at_sql},
            updated_at = CASE WHEN {changed_sql} THEN coalesce(?, datetime('now', 'subsec')) ELSE updated_at END
        WHERE (? = '*' OR name = ?)
        RETURNING {QUEUE_COLUMNS}
        "#
    );
    let mut query = sqlx::query_as::<_, QueueRecord>(AssertSqlSafe(sql));
    if paused {
        query = query.bind(sqlite_time_optional(now));
    }
    let records = query
        .bind(sqlite_time_optional(now))
        .bind(name)
        .bind(name)
        .fetch_all(&mut *connection)
        .await?;
    records.into_iter().map(QueueRecord::into_queue).collect()
}

pub(crate) async fn queue_update(
    connection: &mut SqliteConnection,
    name: &str,
    metadata: Option<&Map<String, Value>>,
    now: Option<Timestamp>,
) -> Result<Option<Queue>, BackendError> {
    let metadata = metadata.map(serde_json::to_string).transpose()?;
    // Like Go, a queue update without metadata leaves it alone.
    let sql = format!(
        r#"
        UPDATE river_queue
        SET metadata = CASE WHEN ? THEN jsonb(?) ELSE metadata END,
            updated_at = coalesce(?, datetime('now', 'subsec'))
        WHERE name = ?
        RETURNING {QUEUE_COLUMNS}
        "#
    );
    sqlx::query_as::<_, QueueRecord>(AssertSqlSafe(sql))
        .bind(metadata.is_some())
        .bind(metadata)
        .bind(sqlite_time_optional(now))
        .bind(name)
        .fetch_optional(&mut *connection)
        .await?
        .map(QueueRecord::into_queue)
        .transpose()
}

pub(crate) async fn queue_delete_expired(
    connection: &mut SqliteConnection,
    retention: Duration,
    limit: i32,
) -> Result<Vec<String>, BackendError> {
    if limit <= 0 {
        return Ok(Vec::new());
    }
    let records = sqlx::query_scalar::<_, String>(
        r#"
        DELETE FROM river_queue
        WHERE name IN (
            SELECT name
            FROM river_queue
            WHERE updated_at < datetime('now', 'subsec', '-' || ?)
            ORDER BY name ASC
            LIMIT ?
        )
        RETURNING name
        "#,
    )
    .bind(sqlite_ttl(retention))
    .bind(limit)
    .fetch_all(&mut *connection)
    .await?;
    Ok(records)
}

pub(crate) async fn leader_elect(
    connection: &mut SqliteConnection,
    leader_id: &str,
    now: Option<Timestamp>,
    ttl: Duration,
) -> Result<Option<Leader>, BackendError> {
    sqlx::query_as::<_, LeaderRecord>(
        r#"
        INSERT INTO river_leader (leader_id, elected_at, expires_at)
        VALUES (
            ?,
            coalesce(?, datetime('now', 'subsec')),
            datetime(coalesce(?, datetime('now', 'subsec')), 'subsec', ?)
        )
        ON CONFLICT (name) DO NOTHING
        RETURNING elected_at, expires_at, leader_id
        "#,
    )
    .bind(leader_id)
    .bind(sqlite_time_optional(now))
    .bind(sqlite_time_optional(now))
    .bind(sqlite_ttl(ttl))
    .fetch_optional(&mut *connection)
    .await
    .map(|record| record.map(Leader::from))
    .map_err(BackendError::from)
}

/// Extends a lease only for the same leader *and* term (`elected_at`), like
/// Go's `LeaderAttemptReelect`.
pub(crate) async fn leader_reelect(
    connection: &mut SqliteConnection,
    leader_id: &str,
    elected_at: Timestamp,
    now: Option<Timestamp>,
    ttl: Duration,
) -> Result<Option<Leader>, BackendError> {
    sqlx::query_as::<_, LeaderRecord>(
        r#"
        UPDATE river_leader
        SET expires_at = datetime(coalesce(?, datetime('now', 'subsec')), 'subsec', ?)
        WHERE unixepoch(elected_at, 'subsec') = unixepoch(?, 'subsec')
          AND unixepoch(expires_at, 'subsec') >=
              unixepoch(coalesce(?, datetime('now', 'subsec')), 'subsec')
          AND leader_id = ?
        RETURNING elected_at, expires_at, leader_id
        "#,
    )
    .bind(sqlite_time_optional(now))
    .bind(sqlite_ttl(ttl))
    .bind(sqlite_time(elected_at))
    .bind(sqlite_time_optional(now))
    .bind(leader_id)
    .fetch_optional(&mut *connection)
    .await
    .map(|record| record.map(Leader::from))
    .map_err(BackendError::from)
}

/// Deletes a lease only for the same leader *and* term, like Go's
/// `LeaderResign`.
pub(crate) async fn leader_resign(
    connection: &mut SqliteConnection,
    leader_id: &str,
    elected_at: Timestamp,
) -> Result<bool, BackendError> {
    let result = sqlx::query(
        r#"
        DELETE FROM river_leader
        WHERE unixepoch(elected_at, 'subsec') = unixepoch(?, 'subsec')
          AND leader_id = ?
        "#,
    )
    .bind(sqlite_time(elected_at))
    .bind(leader_id)
    .execute(&mut *connection)
    .await?;
    Ok(result.rows_affected() > 0)
}

pub(crate) async fn leader_delete_expired(
    connection: &mut SqliteConnection,
    now: Option<Timestamp>,
) -> Result<u64, BackendError> {
    let result = sqlx::query(
        "DELETE FROM river_leader WHERE expires_at < coalesce(?, datetime('now', 'subsec'))",
    )
    .bind(sqlite_time_optional(now))
    .execute(&mut *connection)
    .await?;
    Ok(result.rows_affected())
}

pub(crate) async fn notification_insert(
    connection: &mut SqliteConnection,
    notifications: &[NotificationInput<'_>],
) -> Result<u64, BackendError> {
    if notifications.is_empty() {
        return Ok(0);
    }
    let mut query = QueryBuilder::<Sqlite>::new("INSERT INTO river_notification (payload, topic) ");
    query.push_values(notifications, |mut row, notification| {
        row.push_bind(notification.payload)
            .push_bind(notification.topic);
    });
    Ok(query
        .build()
        .execute(&mut *connection)
        .await?
        .rows_affected())
}

/// Reads up to `limit` notifications on `topics` written after `after_id`, in
/// ID order.
pub(crate) async fn notification_get_after(
    connection: &mut SqliteConnection,
    after_id: i64,
    topics: &[&str],
    limit: i64,
) -> Result<Vec<Notification>, BackendError> {
    if limit <= 0 || topics.is_empty() {
        return Ok(Vec::new());
    }
    let topics = serde_json::to_string(topics)?;
    Ok(sqlx::query_as::<_, Notification>(
        r#"
        SELECT id, payload, topic
        FROM river_notification
        WHERE id > ?
          AND topic IN (SELECT value FROM json_each(?))
        ORDER BY id ASC
        LIMIT ?
        "#,
    )
    .bind(after_id)
    .bind(topics)
    .bind(limit)
    .fetch_all(&mut *connection)
    .await?)
}

pub(crate) async fn notification_last_id(
    connection: &mut SqliteConnection,
) -> Result<i64, BackendError> {
    sqlx::query_scalar("SELECT coalesce(max(id), 0) FROM river_notification")
        .fetch_one(&mut *connection)
        .await
        .map_err(BackendError::from)
}

/// Reads River notifications from SQLite's `river_notification` outbox,
/// mirroring River Go's SQLite listener.
///
/// Connecting starts after the outbox's current maximum ID so historical rows
/// aren't replayed. Each topic also records the maximum ID when it's
/// subscribed, so rows written before a subscription are never delivered,
/// including rows buffered from an earlier subscription to the same topic.
/// Rows are read in batches of [`NOTIFICATION_BATCH_SIZE`] and delivered one
/// at a time.
#[derive(Debug, Default)]
pub(crate) struct NotificationListener {
    /// ID of the last row read, or `None` before connecting.
    last_id: Option<i64>,
    /// Rows read but not yet delivered.
    pending: VecDeque<Notification>,
    /// Subscribed topics and the ID after which each one's rows are
    /// delivered.
    topics: HashMap<String, i64>,
}

impl NotificationListener {
    /// Disconnects, dropping subscriptions and undelivered rows.
    ///
    /// A client keeps its listener connected for its whole run, keeping the
    /// cursor across failed reads so no durable notification is skipped.
    #[cfg(test)]
    pub(crate) fn close(&mut self) {
        self.last_id = None;
        self.pending.clear();
        self.topics.clear();
    }

    /// Starts reading after the outbox's current maximum ID.
    pub(crate) async fn connect(
        &mut self,
        connection: &mut SqliteConnection,
    ) -> Result<(), BackendError> {
        self.last_id = Some(notification_last_id(connection).await?);
        Ok(())
    }

    /// Whether [`connect`](Self::connect) has succeeded since the last
    /// [`close`](Self::close).
    pub(crate) const fn is_connected(&self) -> bool {
        self.last_id.is_some()
    }

    /// Subscribes to `topic`, delivering only rows written from now on.
    /// Subscribing to a topic that's already subscribed changes nothing.
    pub(crate) async fn listen(
        &mut self,
        connection: &mut SqliteConnection,
        topic: &str,
    ) -> Result<(), BackendError> {
        if self.topics.contains_key(topic) {
            return Ok(());
        }
        // Only this topic's starting ID advances. Advancing the shared cursor
        // could skip undelivered rows of topics that are already subscribed.
        let last_id = notification_last_id(connection).await?;
        // Cleanup may have deleted rows that are still buffered locally.
        let start_id = last_id.max(self.last_id.unwrap_or_default());
        self.topics.insert(topic.to_owned(), start_id);
        Ok(())
    }

    /// Returns the next notification on a subscribed topic, or `None` once
    /// the outbox has no newer rows on subscribed topics.
    pub(crate) async fn next(
        &mut self,
        connection: &mut SqliteConnection,
    ) -> Result<Option<Notification>, BackendError> {
        loop {
            if self.pending.is_empty() {
                let Some(after_id) = self.last_id else {
                    return Ok(None);
                };
                let topics = self.topics.keys().map(String::as_str).collect::<Vec<_>>();
                let notifications =
                    notification_get_after(connection, after_id, &topics, NOTIFICATION_BATCH_SIZE)
                        .await?;
                let Some(last) = notifications.last() else {
                    return Ok(None);
                };
                self.last_id = Some(last.id);
                self.pending.extend(notifications);
            }
            // Subscriptions can change between reading a batch and delivering
            // it.
            while let Some(notification) = self.pending.pop_front() {
                if self
                    .topics
                    .get(&notification.topic)
                    .is_some_and(|start_id| notification.id > *start_id)
                {
                    return Ok(Some(notification));
                }
            }
        }
    }

    /// Unsubscribes from `topic`, dropping its undelivered rows.
    ///
    /// A client subscribes to its topics once for its whole run.
    #[cfg(test)]
    pub(crate) fn unlisten(&mut self, topic: &str) {
        self.topics.remove(topic);
    }
}

pub(crate) async fn notification_cleanup(
    connection: &mut SqliteConnection,
    created_before: Timestamp,
    limit: i64,
) -> Result<u64, BackendError> {
    if limit <= 0 {
        return Ok(0);
    }
    Ok(sqlx::query(
        "DELETE FROM river_notification WHERE id IN (\
         SELECT id FROM river_notification WHERE created_at < ? \
         ORDER BY created_at, id LIMIT ?)",
    )
    .bind(sqlite_time(created_before))
    .bind(limit)
    .execute(&mut *connection)
    .await?
    .rows_affected())
}

pub(crate) async fn stuck_jobs(
    connection: &mut SqliteConnection,
    after_id: i64,
    attempted_before: Timestamp,
    limit: i32,
) -> Result<Vec<JobRow>, BackendError> {
    if limit <= 0 {
        return Ok(Vec::new());
    }
    let sql = format!(
        r#"
        SELECT {JOB_COLUMNS}
        FROM river_job
        WHERE state = 'running'
          AND id > ?
          AND attempted_at < ?
        ORDER BY id ASC
        LIMIT ?
        "#
    );
    let records = sqlx::query(AssertSqlSafe(sql))
        .bind(after_id)
        .bind(sqlite_time(attempted_before))
        .bind(limit)
        .fetch_all(&mut *connection)
        .await?;
    Ok(tolerant_rows(&records))
}

/// Loads exactly the rescue candidates selected by an exact-version
/// extension. The enclosing transaction protects the subsequent state
/// transition.
pub(crate) async fn jobs_by_ids(
    connection: &mut SqliteConnection,
    ids: &[i64],
) -> Result<Vec<JobRow>, BackendError> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut query =
        QueryBuilder::<Sqlite>::new(format!("SELECT {JOB_COLUMNS} FROM river_job WHERE id IN ("));
    {
        let mut separated = query.separated(", ");
        for id in ids {
            separated.push_bind(id);
        }
    }
    query.push(") ORDER BY id ASC");
    let records = query.build().fetch_all(&mut *connection).await?;
    Ok(tolerant_rows(&records))
}

/// Decodes rows for the rescuer, which like River Go's `JobGetStuck`
/// tolerates undecodable fields so a job stranded by one can be rescued.
fn tolerant_rows(records: &[SqliteRow]) -> Vec<JobRow> {
    records
        .iter()
        .filter_map(|record| tolerant_row(decode_job_row(record)))
        .collect()
}

pub(crate) async fn rescue(
    connection: &mut SqliteConnection,
    params: &RescueJob<'_>,
) -> Result<Option<JobRow>, BackendError> {
    let error = serde_json::to_string(params.error)?;
    // Like River Go, the rescue error is appended to any `errors` value, and
    // metadata that isn't valid JSON is left in place.
    let metadata_invalid = invalid_json!("metadata");
    let sql = format!(
        r#"
        UPDATE river_job
        SET
            errors = {ERRORS_APPENDED},
            finalized_at = ?,
            scheduled_at = ?,
            metadata = CASE WHEN {metadata_invalid} THEN metadata ELSE jsonb_set(
                metadata,
                '$."river:rescue_count"',
                coalesce(
                    CASE json_type(metadata, '$."river:rescue_count"')
                        WHEN 'integer' THEN json_extract(metadata, '$."river:rescue_count"')
                        WHEN 'real' THEN json_extract(metadata, '$."river:rescue_count"')
                    END,
                    0
                ) + 1
            ) END,
            state = ?
        WHERE id = ? AND state = 'running' AND attempted_at < ?
        RETURNING {JOB_COLUMNS}
        "#
    );
    let row = sqlx::query(AssertSqlSafe(sql))
        .bind(&error)
        .bind(&error)
        .bind(&error)
        .bind(sqlite_time_optional(params.finalized_at))
        .bind(sqlite_time(params.scheduled_at))
        .bind(params.state.as_str())
        .bind(params.id)
        .bind(sqlite_time(params.stuck_horizon))
        .fetch_optional(&mut *connection)
        .await?;
    // Like River Go, a rescued job whose row can't be fully decoded is still
    // rescued rather than failing the rescuer's transaction.
    Ok(row
        .as_ref()
        .and_then(|row| tolerant_row(decode_job_row(row))))
}

pub(crate) async fn cleanup_jobs(
    connection: &mut SqliteConnection,
    params: &CleanupJobs<'_>,
) -> Result<u64, BackendError> {
    let horizons = [
        ("cancelled", params.cancelled_before),
        ("completed", params.completed_before),
        ("discarded", params.discarded_before),
    ];
    if params.limit <= 0 || horizons.iter().all(|(_, before)| before.is_none()) {
        return Ok(0);
    }
    let mut query = QueryBuilder::<Sqlite>::new(
        "DELETE FROM river_job WHERE id IN (SELECT id FROM river_job WHERE (",
    );
    let mut first = true;
    for (state, before) in horizons {
        let Some(before) = before else {
            continue;
        };
        if !first {
            query.push(" OR ");
        }
        first = false;
        query
            .push("(state = ")
            .push_bind(state)
            .push(" AND finalized_at < ")
            .push_bind(sqlite_time(before))
            .push(")");
    }
    query.push(")");
    if !params.queues_excluded.is_empty() {
        query.push(" AND queue NOT IN (");
        let mut separated = query.separated(", ");
        for queue in params.queues_excluded {
            separated.push_bind(queue);
        }
        separated.push_unseparated(")");
    }
    if let Some(queues_included) = params.queues_included {
        if queues_included.is_empty() {
            return Ok(0);
        }
        query.push(" AND queue IN (");
        let mut separated = query.separated(", ");
        for queue in queues_included {
            separated.push_bind(queue);
        }
        separated.push_unseparated(")");
    }
    query
        .push(" ORDER BY id ASC LIMIT ")
        .push_bind(params.limit)
        .push(")");
    Ok(query
        .build()
        .execute(&mut *connection)
        .await?
        .rows_affected())
}

/// A due job the scheduler may make available.
#[derive(Clone, Debug, FromRow)]
pub(crate) struct ScheduleCandidate {
    pub id: i64,
    pub unique_key: Option<Vec<u8>>,
}

/// Selects due retryable/scheduled jobs in scheduler order. Scheduling is a
/// multi-step SQLite operation: callers keep a write transaction open while
/// checking unique collisions and applying the transitions below.
///
/// Like River Go, only the columns scheduling needs are selected, so a job
/// whose row can't be decoded, like one whose attempt failed because a JSON
/// column isn't valid JSON, doesn't fail scheduling for every other job. The
/// transitions below return such a job's row with the undecodable fields left
/// empty.
pub(crate) async fn schedule_candidates(
    connection: &mut SqliteConnection,
    now: Timestamp,
    limit: i32,
) -> Result<Vec<ScheduleCandidate>, BackendError> {
    if limit <= 0 {
        return Ok(Vec::new());
    }
    Ok(sqlx::query_as::<_, ScheduleCandidate>(
        r#"
        SELECT id, unique_key
        FROM river_job
        WHERE state IN ('retryable', 'scheduled') AND scheduled_at <= ?
        ORDER BY priority ASC, scheduled_at ASC, id ASC
        LIMIT ?
        "#,
    )
    .bind(sqlite_time(now))
    .bind(limit)
    .fetch_all(&mut *connection)
    .await?)
}

pub(crate) async fn schedule_has_unique_collision(
    connection: &mut SqliteConnection,
    id: i64,
    unique_key: &[u8],
) -> Result<bool, BackendError> {
    let exists = sqlx::query_scalar::<_, bool>(
        r#"
        SELECT EXISTS (
            SELECT 1
            FROM river_job
            WHERE id != ?
              AND unique_key = ?
              AND unique_states IS NOT NULL
              AND CASE state
                  WHEN 'available' THEN unique_states & (1 << 0)
                  WHEN 'cancelled' THEN unique_states & (1 << 1)
                  WHEN 'completed' THEN unique_states & (1 << 2)
                  WHEN 'discarded' THEN unique_states & (1 << 3)
                  WHEN 'pending' THEN unique_states & (1 << 4)
                  WHEN 'retryable' THEN unique_states & (1 << 5)
                  WHEN 'running' THEN unique_states & (1 << 6)
                  WHEN 'scheduled' THEN unique_states & (1 << 7)
                  ELSE 0
              END >= 1
        )
        "#,
    )
    .bind(id)
    .bind(unique_key)
    .fetch_one(&mut *connection)
    .await?;
    Ok(exists)
}

pub(crate) async fn schedule_set_available(
    connection: &mut SqliteConnection,
    ids: &[i64],
) -> Result<Vec<JobRow>, BackendError> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut query =
        QueryBuilder::<Sqlite>::new("UPDATE river_job SET state = 'available' WHERE id IN (");
    {
        let mut separated = query.separated(", ");
        for id in ids {
            separated.push_bind(id);
        }
        separated.push_unseparated(")");
    }
    query.push(format!(" RETURNING {JOB_COLUMNS}"));
    let records = query.build().fetch_all(&mut *connection).await?;
    Ok(tolerant_rows(&records))
}

/// Discards due jobs whose unique key is held by another job.
///
/// Clears the `discarded` bit of `unique_states`, which would otherwise make a
/// discarded job claim its key again and conflict with the job that holds the
/// unique slot. The key and its other states are kept so that the job is still
/// unique if it's retried.
pub(crate) async fn schedule_discard_conflicts(
    connection: &mut SqliteConnection,
    ids: &[i64],
    now: Timestamp,
) -> Result<Vec<JobRow>, BackendError> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut query = QueryBuilder::<Sqlite>::new(
        r#"
        UPDATE river_job
        SET
            metadata = CASE WHEN "#,
    );
    // Like River Go, metadata that isn't valid JSON is left in place.
    query.push(concat!(
        invalid_json!("metadata"),
        r#" THEN metadata ELSE jsonb_patch(
                json(metadata),
                json('{"unique_key_conflict":"scheduler_discarded"}')
            ) END,
            finalized_at = "#,
    ));
    query
        .push_bind(sqlite_time(now))
        .push(", state = 'discarded', unique_states = unique_states & ~(1 << 3) WHERE id IN (");
    {
        let mut separated = query.separated(", ");
        for id in ids {
            separated.push_bind(id);
        }
        separated.push_unseparated(")");
    }
    query.push(format!(" RETURNING {JOB_COLUMNS}"));
    let records = query.build().fetch_all(&mut *connection).await?;
    Ok(tolerant_rows(&records))
}

#[cfg(test)]
mod tests {
    use jiff::SignedDuration;
    use serde_json::json;
    use sqlx::{SqlitePool, sqlite::SqlitePoolOptions};

    use super::*;

    const SCHEMA: &str = r#"
        CREATE TABLE river_job (
            id integer PRIMARY KEY,
            args jsonb NOT NULL DEFAULT (jsonb('{}')),
            attempt integer NOT NULL DEFAULT 0,
            attempted_at timestamp,
            attempted_by jsonb,
            created_at timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
            errors jsonb,
            finalized_at timestamp,
            kind text NOT NULL,
            max_attempts integer NOT NULL DEFAULT 25,
            metadata jsonb NOT NULL DEFAULT (jsonb('{}')),
            priority integer NOT NULL DEFAULT 1,
            queue text NOT NULL DEFAULT 'default',
            state text NOT NULL DEFAULT 'available',
            scheduled_at timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
            tags jsonb NOT NULL DEFAULT (jsonb('[]')),
            unique_key blob,
            unique_states integer
        );
        CREATE UNIQUE INDEX river_job_unique_idx ON river_job (unique_key)
        WHERE unique_key IS NOT NULL
          AND unique_states IS NOT NULL
          AND CASE state
              WHEN 'available' THEN unique_states & (1 << 0)
              WHEN 'cancelled' THEN unique_states & (1 << 1)
              WHEN 'completed' THEN unique_states & (1 << 2)
              WHEN 'discarded' THEN unique_states & (1 << 3)
              WHEN 'pending' THEN unique_states & (1 << 4)
              WHEN 'retryable' THEN unique_states & (1 << 5)
              WHEN 'running' THEN unique_states & (1 << 6)
              WHEN 'scheduled' THEN unique_states & (1 << 7)
              ELSE 0
          END >= 1;
        CREATE INDEX river_job_prioritized_fetching_index
        ON river_job (state, queue, priority, scheduled_at, id);
        CREATE TABLE river_queue (
            name text PRIMARY KEY NOT NULL,
            created_at timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
            metadata jsonb NOT NULL DEFAULT (jsonb('{}')),
            paused_at timestamp,
            updated_at timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP
        );
        CREATE TABLE river_leader (
            elected_at timestamp NOT NULL,
            expires_at timestamp NOT NULL,
            leader_id text NOT NULL,
            name text PRIMARY KEY NOT NULL DEFAULT 'default' CHECK (name = 'default')
        );
        CREATE TABLE river_notification (
            id integer PRIMARY KEY AUTOINCREMENT,
            created_at timestamp NOT NULL DEFAULT (datetime('now', 'subsec')),
            payload text NOT NULL,
            topic text NOT NULL
        );
    "#;

    async fn setup() -> SqlitePool {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::raw_sql(SCHEMA).execute(&pool).await.unwrap();
        pool
    }

    #[allow(
        clippy::too_many_lines,
        reason = "one scenario verifies the complete persisted SQLite job lifecycle"
    )]
    #[tokio::test]
    async fn job_lifecycle_and_unique_insert() {
        let pool = setup().await;
        let mut connection = pool.acquire().await.unwrap();
        let now = "2026-01-02T03:04:05.123800000Z"
            .parse::<jiff::Timestamp>()
            .unwrap();
        let args = serde_json::value::to_raw_value(&json!({"message": "hello"})).unwrap();
        let metadata = JobMetadata::default();
        let tags = vec!["mail".to_owned()];
        let unique_key = [7_u8; 32];
        let insert_params = InsertJob {
            attempt: 0,
            attempted_at: None,
            attempted_by: &[],
            created_at: Some(now),
            encoded_args: &args,
            errors: &[],
            finalized_at: None,
            id: None,
            kind: "send_mail",
            max_attempts: 25,
            metadata: &metadata,
            priority: 1,
            queue: "default",
            scheduled_at: Some(now),
            state: JobState::Available,
            tags: &tags,
            unique_key: Some(&unique_key),
            unique_nonce: Some("first"),
            unique_states: Some(
                JobState::UNIQUE_DEFAULT
                    .iter()
                    .fold(0, |bits, state| bits | state.unique_bit()),
            ),
        };

        let inserted = insert(&mut connection, &insert_params).await.unwrap();
        assert!(!inserted.unique_skipped_as_duplicate);
        assert_eq!(inserted.job.encoded_args.get(), args.get());
        assert_eq!(inserted.job.tags, tags);
        let (created_at, scheduled_at): (String, String) =
            sqlx::query_as("SELECT created_at, scheduled_at FROM river_job WHERE id = ?")
                .bind(inserted.job.id)
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        assert_eq!(created_at, "2026-01-02 03:04:05.124");
        assert_eq!(scheduled_at, "2026-01-02 03:04:05.124");

        let duplicate = InsertJob {
            unique_nonce: Some("second"),
            ..insert_params
        };
        let duplicate = insert(&mut connection, &duplicate).await.unwrap();
        assert!(duplicate.unique_skipped_as_duplicate);
        assert_eq!(duplicate.job.id, inserted.job.id);

        queue_upsert(&mut connection, "default", &Map::new(), None, Some(now))
            .await
            .unwrap();
        queue_pause(&mut connection, "default", Some(now))
            .await
            .unwrap();
        let claim_params = ClaimJobs {
            client_id: "client-1",
            kinds: None,
            limit: 10,
            max_attempted_by: 100,
            now: Some(now),
            queue: "default",
        };
        assert!(
            claim(&mut connection, &claim_params)
                .await
                .unwrap()
                .is_empty()
        );

        queue_resume(&mut connection, "default", Some(now))
            .await
            .unwrap();
        let claimed = claim(&mut connection, &claim_params)
            .await
            .unwrap()
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].attempt, 1);
        assert_eq!(claimed[0].attempted_by, ["client-1"]);
        assert_eq!(claimed[0].state, JobState::Running);

        let mut output = Map::new();
        output.insert(crate::METADATA_KEY_OUTPUT.to_owned(), json!({"sent": true}));
        let completed = complete(
            &mut connection,
            &CompleteJob {
                attempt: None,
                error: None,
                expected_attempt: AttemptIdentity::of(&claimed[0]),
                finalized_at: Some(now),
                id: claimed[0].id,
                metadata_updates: Some(&output),
                now,
                scheduled_at: None,
                state: JobState::Completed,
            },
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(completed.state, JobState::Completed);
        assert_eq!(
            completed.output().map(serde_json::value::RawValue::get),
            Some(r#"{"sent":true}"#)
        );

        let listed = list(
            &mut connection,
            &ListJobs {
                states: &[JobState::Completed],
                tags_all: &["mail"],
                limit: 10,
                ..ListJobs::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(listed.len(), 1);
        assert!(
            delete(&mut connection, completed.id)
                .await
                .unwrap()
                .is_some()
        );
        assert!(get(&mut connection, completed.id).await.unwrap().is_none());
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "one scenario walks every maintenance query in order"
    )]
    async fn maintenance_leadership_and_wakeup_outbox() {
        let pool = setup().await;
        let mut connection = pool.acquire().await.unwrap();
        let now = Timestamp::now();
        let args = serde_json::value::to_raw_value(&json!({})).unwrap();
        let metadata = JobMetadata::default();
        let scheduled = insert(
            &mut connection,
            &InsertJob {
                attempt: 0,
                attempted_at: None,
                attempted_by: &[],
                created_at: Some(now),
                encoded_args: &args,
                errors: &[],
                finalized_at: None,
                id: None,
                kind: "scheduled",
                max_attempts: 3,
                metadata: &metadata,
                priority: 1,
                queue: "default",
                scheduled_at: Some(now),
                state: JobState::Scheduled,
                tags: &[],
                unique_key: None,
                unique_nonce: None,
                unique_states: None,
            },
        )
        .await
        .unwrap()
        .job;

        let candidates = schedule_candidates(&mut connection, now, 10).await.unwrap();
        assert_eq!(candidates.len(), 1);
        let available = schedule_set_available(&mut connection, &[scheduled.id])
            .await
            .unwrap();
        assert_eq!(available[0].state, JobState::Available);

        let leader = leader_elect(
            &mut connection,
            "leader-1",
            Some(now),
            Duration::from_secs(30),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            leader_elect(
                &mut connection,
                "leader-2",
                Some(now),
                Duration::from_secs(30)
            )
            .await
            .unwrap()
            .is_none()
        );
        // A same-ID lease from another term is neither renewed nor resigned.
        let other_term = leader.elected_at - SignedDuration::from_secs(1);
        assert!(
            leader_reelect(
                &mut connection,
                "leader-1",
                other_term,
                Some(now + SignedDuration::from_secs(1)),
                Duration::from_secs(30),
            )
            .await
            .unwrap()
            .is_none()
        );
        assert!(
            !leader_resign(&mut connection, "leader-1", other_term)
                .await
                .unwrap()
        );
        let renewed = leader_reelect(
            &mut connection,
            "leader-1",
            leader.elected_at,
            Some(now + SignedDuration::from_secs(1)),
            Duration::from_secs(30),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(renewed.expires_at > leader.expires_at);
        assert!(
            leader_resign(&mut connection, "leader-1", renewed.elected_at)
                .await
                .unwrap()
        );

        let inserted = notification_insert(
            &mut connection,
            &[
                NotificationInput {
                    payload: "1",
                    topic: "insert_many",
                },
                NotificationInput {
                    payload: "default",
                    topic: "queue_pause",
                },
            ],
        )
        .await
        .unwrap();
        assert_eq!(inserted, 2);
        let notifications =
            notification_get_after(&mut connection, 0, &["insert_many", "queue_pause"], 10)
                .await
                .unwrap();
        assert_eq!(notifications.len(), 2);
        assert_eq!(notifications[0].topic, "insert_many");
        assert_eq!(notification_last_id(&mut connection).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn notification_cleanup_is_bounded_and_preserves_recent_rows() {
        let pool = setup().await;
        let mut connection = pool.acquire().await.unwrap();
        let now = "2026-01-02T03:04:05Z".parse::<jiff::Timestamp>().unwrap();
        // The oldest expired row has the highest ID, so cleanup by age differs
        // from cleanup by ID.
        sqlx::query(
            "INSERT INTO river_notification (created_at, payload, topic) VALUES \
             (?, 'old', 'test'), (?, 'recent', 'test'), (?, 'oldest', 'test')",
        )
        .bind(sqlite_time(
            now - SignedDuration::from_mins(5) - SignedDuration::from_secs(1),
        ))
        .bind(sqlite_time(now - SignedDuration::from_mins(4)))
        .bind(sqlite_time(now - SignedDuration::from_mins(6)))
        .execute(&mut *connection)
        .await
        .unwrap();
        let remaining = async |connection: &mut SqliteConnection| -> Vec<String> {
            sqlx::query_scalar("SELECT payload FROM river_notification ORDER BY id")
                .fetch_all(&mut *connection)
                .await
                .unwrap()
        };

        assert_eq!(
            notification_cleanup(&mut connection, now - SignedDuration::from_mins(5), 1)
                .await
                .unwrap(),
            1
        );
        assert_eq!(remaining(&mut connection).await, ["old", "recent"]);
        assert_eq!(
            notification_cleanup(&mut connection, now - SignedDuration::from_mins(5), 10)
                .await
                .unwrap(),
            1
        );
        assert_eq!(remaining(&mut connection).await, ["recent"]);
    }

    async fn notify(connection: &mut SqliteConnection, topic: &str, payloads: &[&str]) {
        let notifications = payloads
            .iter()
            .map(|payload| NotificationInput { payload, topic })
            .collect::<Vec<_>>();
        notification_insert(connection, &notifications)
            .await
            .unwrap();
    }

    async fn next_notification(
        listener: &mut NotificationListener,
        connection: &mut SqliteConnection,
    ) -> Option<(String, String)> {
        listener
            .next(connection)
            .await
            .unwrap()
            .map(|notification| (notification.topic, notification.payload))
    }

    fn notification(topic: &str, payload: &str) -> (String, String) {
        (topic.to_owned(), payload.to_owned())
    }

    async fn connected_listener(connection: &mut SqliteConnection) -> NotificationListener {
        let mut listener = NotificationListener::default();
        listener.connect(connection).await.unwrap();
        listener
    }

    #[tokio::test]
    async fn queue_delete_expired_uses_database_clock() {
        let pool = setup().await;
        let mut connection = pool.acquire().await.unwrap();
        sqlx::query(
            "INSERT INTO river_queue (name, updated_at) VALUES \
             ('expired', datetime('now', 'subsec', '-25 hours')), \
             ('recent', datetime('now', 'subsec', '-23 hours'))",
        )
        .execute(&mut *connection)
        .await
        .unwrap();

        let deleted = queue_delete_expired(&mut connection, Duration::from_hours(24), 10)
            .await
            .unwrap();
        assert_eq!(deleted, ["expired"]);
    }

    #[tokio::test]
    async fn notification_listener_does_not_replay_before_subscription() {
        let pool = setup().await;
        let mut connection = pool.acquire().await.unwrap();
        notify(&mut connection, "topic", &["historical"]).await;
        let mut listener = connected_listener(&mut connection).await;

        notify(&mut connection, "topic", &["old"]).await;
        listener.listen(&mut connection, "topic").await.unwrap();
        notify(&mut connection, "topic", &["new"]).await;

        assert_eq!(
            next_notification(&mut listener, &mut connection).await,
            Some(notification("topic", "new"))
        );
        assert_eq!(
            next_notification(&mut listener, &mut connection).await,
            None
        );
    }

    #[tokio::test]
    async fn notification_listener_new_topic_preserves_other_topics() {
        let pool = setup().await;
        let mut connection = pool.acquire().await.unwrap();
        let mut listener = connected_listener(&mut connection).await;

        listener.listen(&mut connection, "topic1").await.unwrap();
        notify(&mut connection, "topic1", &["pending"]).await;
        notify(&mut connection, "topic2", &["old"]).await;
        listener.listen(&mut connection, "topic2").await.unwrap();
        notify(&mut connection, "topic2", &["new"]).await;

        assert_eq!(
            next_notification(&mut listener, &mut connection).await,
            Some(notification("topic1", "pending"))
        );
        assert_eq!(
            next_notification(&mut listener, &mut connection).await,
            Some(notification("topic2", "new"))
        );
        assert_eq!(
            next_notification(&mut listener, &mut connection).await,
            None
        );
    }

    #[tokio::test]
    async fn notification_listener_reads_multiple_batches() {
        let pool = setup().await;
        let mut connection = pool.acquire().await.unwrap();
        let mut listener = connected_listener(&mut connection).await;
        listener.listen(&mut connection, "topic").await.unwrap();

        // More rows than one read returns, behind a run of unsubscribed rows.
        let payloads = (0..600)
            .map(|index| format!("payload_{index}"))
            .collect::<Vec<_>>();
        let payloads = payloads.iter().map(String::as_str).collect::<Vec<_>>();
        notify(&mut connection, "ignored", &payloads).await;
        notify(&mut connection, "topic", &payloads).await;

        for payload in payloads {
            assert_eq!(
                next_notification(&mut listener, &mut connection).await,
                Some(notification("topic", payload))
            );
        }
        assert_eq!(
            next_notification(&mut listener, &mut connection).await,
            None
        );
    }

    #[tokio::test]
    async fn notification_listener_reconnect_discards_buffered_notifications() {
        let pool = setup().await;
        let mut connection = pool.acquire().await.unwrap();
        let mut listener = connected_listener(&mut connection).await;
        listener.listen(&mut connection, "topic").await.unwrap();
        notify(&mut connection, "topic", &["first", "buffered"]).await;
        assert_eq!(
            next_notification(&mut listener, &mut connection).await,
            Some(notification("topic", "first"))
        );

        listener.close();
        listener.connect(&mut connection).await.unwrap();
        listener.listen(&mut connection, "topic").await.unwrap();
        notify(&mut connection, "topic", &["new"]).await;

        assert_eq!(
            next_notification(&mut listener, &mut connection).await,
            Some(notification("topic", "new"))
        );
        assert_eq!(
            next_notification(&mut listener, &mut connection).await,
            None
        );
    }

    #[tokio::test]
    async fn notification_listener_repeated_listen_preserves_pending_notifications() {
        let pool = setup().await;
        let mut connection = pool.acquire().await.unwrap();
        let mut listener = connected_listener(&mut connection).await;

        listener.listen(&mut connection, "topic").await.unwrap();
        notify(&mut connection, "topic", &["pending"]).await;
        listener.listen(&mut connection, "topic").await.unwrap();

        assert_eq!(
            next_notification(&mut listener, &mut connection).await,
            Some(notification("topic", "pending"))
        );
        assert_eq!(
            next_notification(&mut listener, &mut connection).await,
            None
        );
    }

    #[tokio::test]
    async fn notification_listener_resubscribe_after_cleanup() {
        let pool = setup().await;
        let mut connection = pool.acquire().await.unwrap();
        let mut listener = connected_listener(&mut connection).await;
        listener.listen(&mut connection, "topic").await.unwrap();
        notify(&mut connection, "topic", &["first", "buffered"]).await;
        assert_eq!(
            next_notification(&mut listener, &mut connection).await,
            Some(notification("topic", "first"))
        );

        // Cleanup deletes rows that are still buffered, so the outbox's
        // maximum ID no longer covers them.
        listener.unlisten("topic");
        sqlx::query("DELETE FROM river_notification")
            .execute(&mut *connection)
            .await
            .unwrap();
        listener.listen(&mut connection, "topic").await.unwrap();
        notify(&mut connection, "topic", &["new"]).await;

        assert_eq!(
            next_notification(&mut listener, &mut connection).await,
            Some(notification("topic", "new"))
        );
        assert_eq!(
            next_notification(&mut listener, &mut connection).await,
            None
        );
    }

    #[tokio::test]
    async fn notification_listener_resubscribe_discards_buffered_notifications() {
        let pool = setup().await;
        let mut connection = pool.acquire().await.unwrap();
        let mut listener = connected_listener(&mut connection).await;
        listener.listen(&mut connection, "topic").await.unwrap();
        notify(&mut connection, "topic", &["first", "buffered"]).await;
        assert_eq!(
            next_notification(&mut listener, &mut connection).await,
            Some(notification("topic", "first"))
        );

        listener.unlisten("topic");
        notify(&mut connection, "topic", &["gap"]).await;
        listener.listen(&mut connection, "topic").await.unwrap();
        notify(&mut connection, "topic", &["new"]).await;

        assert_eq!(
            next_notification(&mut listener, &mut connection).await,
            Some(notification("topic", "new"))
        );
        assert_eq!(
            next_notification(&mut listener, &mut connection).await,
            None
        );
    }

    #[tokio::test]
    async fn notification_listener_resubscribe_skips_gap() {
        let pool = setup().await;
        let mut connection = pool.acquire().await.unwrap();
        let mut listener = connected_listener(&mut connection).await;

        listener.listen(&mut connection, "topic").await.unwrap();
        listener.unlisten("topic");
        notify(&mut connection, "topic", &["gap"]).await;
        listener.listen(&mut connection, "topic").await.unwrap();
        notify(&mut connection, "topic", &["new"]).await;

        assert_eq!(
            next_notification(&mut listener, &mut connection).await,
            Some(notification("topic", "new"))
        );
        assert_eq!(
            next_notification(&mut listener, &mut connection).await,
            None
        );
    }

    #[tokio::test]
    async fn notification_listener_unlisten_discards_buffered_notifications() {
        let pool = setup().await;
        let mut connection = pool.acquire().await.unwrap();
        let mut listener = connected_listener(&mut connection).await;
        listener.listen(&mut connection, "topic1").await.unwrap();
        listener.listen(&mut connection, "topic2").await.unwrap();
        notify(&mut connection, "topic1", &["first"]).await;
        notify(&mut connection, "topic2", &["buffered"]).await;
        assert_eq!(
            next_notification(&mut listener, &mut connection).await,
            Some(notification("topic1", "first"))
        );

        listener.unlisten("topic2");
        notify(&mut connection, "topic1", &["new"]).await;

        assert_eq!(
            next_notification(&mut listener, &mut connection).await,
            Some(notification("topic1", "new"))
        );
        assert_eq!(
            next_notification(&mut listener, &mut connection).await,
            None
        );
    }

    #[tokio::test]
    async fn claim_caps_attempted_by_without_reversing_history() {
        let pool = setup().await;
        let mut connection = pool.acquire().await.unwrap();
        let now = "2026-01-02T03:04:05Z".parse::<jiff::Timestamp>().unwrap();
        let inserted = insert(
            &mut connection,
            &InsertJob {
                attempt: 0,
                attempted_at: None,
                attempted_by: &[],
                created_at: Some(now),
                encoded_args: &serde_json::value::to_raw_value(&json!({})).unwrap(),
                errors: &[],
                finalized_at: None,
                id: None,
                kind: "attempt_history",
                max_attempts: 25,
                metadata: &JobMetadata::default(),
                priority: 1,
                queue: "default",
                scheduled_at: Some(now),
                state: JobState::Available,
                tags: &[],
                unique_key: None,
                unique_nonce: None,
                unique_states: None,
            },
        )
        .await
        .unwrap()
        .job;
        for client_id in ["one", "two", "three", "four", "five"] {
            let claimed = claim(
                &mut connection,
                &ClaimJobs {
                    client_id,
                    kinds: None,
                    limit: 1,
                    max_attempted_by: 3,
                    now: Some(now),
                    queue: "default",
                },
            )
            .await
            .unwrap();
            assert_eq!(claimed.len(), 1);
            sqlx::query("UPDATE river_job SET state = 'available' WHERE id = ?")
                .bind(inserted.id)
                .execute(&mut *connection)
                .await
                .unwrap();
        }
        let row = get(&mut connection, inserted.id).await.unwrap().unwrap();
        assert_eq!(row.attempted_by, ["three", "four", "five"]);
    }

    /// Inserts a job for the undecodable row tests.
    async fn insert_test_job(
        connection: &mut SqliteConnection,
        state: JobState,
        now: Timestamp,
    ) -> JobRow {
        let running = state == JobState::Running;
        insert(
            connection,
            &InsertJob {
                attempt: i32::from(running),
                attempted_at: running.then_some(now - SignedDuration::from_hours(2)),
                attempted_by: &[],
                created_at: Some(now),
                encoded_args: &serde_json::value::to_raw_value(&json!({})).unwrap(),
                errors: &[],
                finalized_at: None,
                id: None,
                kind: "undecodable",
                max_attempts: 25,
                metadata: &JobMetadata::default(),
                priority: 1,
                queue: "default",
                scheduled_at: Some(now),
                state,
                tags: &["tag".to_owned()],
                unique_key: None,
                unique_nonce: None,
                unique_states: None,
            },
        )
        .await
        .unwrap()
        .job
    }

    /// Overwrites a JSON column the way a row changed out of band would be,
    /// into a shape River can't decode.
    async fn set_json_column(connection: &mut SqliteConnection, id: i64, column: &str, json: &str) {
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE river_job SET {column} = jsonb(?) WHERE id = ?"
        )))
        .bind(json)
        .bind(id)
        .execute(&mut *connection)
        .await
        .unwrap();
    }

    async fn insert_numbered_jobs(
        connection: &mut SqliteConnection,
        count: i32,
        priority: i32,
        state: &str,
        scheduled_at: &str,
    ) {
        sqlx::query(
            "WITH RECURSIVE numbers(number) AS (
                 SELECT 1 UNION ALL SELECT number + 1 FROM numbers WHERE number < ?1
             )
             INSERT INTO river_job (finalized_at, kind, priority, scheduled_at, state)
             SELECT iif(?3 = 'completed', datetime('now'), NULL), 'kind', ?2,
                 datetime('now', ?4, '-' || iif(?5, number, 0) || ' seconds'), ?3
             FROM numbers",
        )
        .bind(count)
        .bind(priority)
        .bind(state)
        .bind(scheduled_at)
        // Small groups get distinct due times, and large groups share one.
        .bind(count < 100)
        .execute(connection)
        .await
        .unwrap();
    }

    // SQLite chooses plans using statistics from `ANALYZE`, so check without
    // them, with current ones, and with ones from before the table grew.
    #[tokio::test]
    async fn claim_reads_a_bounded_number_of_jobs() {
        for statistics in ["none", "current", "outdated"] {
            let pool = setup().await;
            let mut connection = pool.acquire().await.unwrap();
            if statistics == "outdated" {
                insert_numbered_jobs(&mut connection, 5, 1, "completed", "-1 hour").await;
                sqlx::raw_sql("ANALYZE")
                    .execute(&mut *connection)
                    .await
                    .unwrap();
            }
            insert_numbered_jobs(&mut connection, 1000, 1, "completed", "-1 hour").await;
            insert_numbered_jobs(&mut connection, 1000, 1, "available", "+1 hour").await;
            insert_numbered_jobs(&mut connection, 1000, 2, "available", "-1 hour").await;
            if statistics == "current" {
                sqlx::raw_sql("ANALYZE")
                    .execute(&mut *connection)
                    .await
                    .unwrap();
            }

            let kinds = ["kind".to_owned()];
            for kinds in [None, Some(kinds.as_slice())] {
                let params = ClaimJobs {
                    client_id: "worker",
                    kinds,
                    limit: 10,
                    max_attempted_by: 100,
                    now: None,
                    queue: "default",
                };
                let explain = format!(
                    "EXPLAIN QUERY PLAN {}",
                    claim_query(&params).unwrap().sql().as_str()
                );
                // Trimming one job's `attempted_by` sorts too, in a subquery.
                let plan: Vec<String> = sqlx::query(AssertSqlSafe(explain))
                    .fetch_all(&mut *connection)
                    .await
                    .unwrap()
                    .iter()
                    .map(|row| (row.get::<i64, _>("parent"), row.get::<String, _>("detail")))
                    .filter(|(parent, detail)| {
                        detail.contains("river_job")
                            || (*parent == 0 && detail.contains("TEMP B-TREE"))
                    })
                    .map(|(_, detail)| detail)
                    .collect();
                assert_eq!(
                    plan,
                    [
                        "SEARCH river_job USING INDEX river_job_prioritized_fetching_index \
                         (state=? AND queue=? AND priority=? AND scheduled_at<?)"
                    ],
                    "{statistics} statistics"
                );

                let claimed = claim(&mut connection, &params).await.unwrap();
                assert_eq!(claimed.len(), 10);
                assert!(claimed.into_iter().all(|job| job.unwrap().priority == 2));
            }
        }
    }

    // With a busy timeout, which sqlx sets by default, a claim has to wait for its
    // turn to write instead of failing, and never claim a job that another client
    // already has.
    #[tokio::test]
    async fn concurrent_clients_claim_each_job_once() {
        let path = std::env::temp_dir().join(format!(
            "river-concurrent-claims-{}-{}.sqlite3",
            std::process::id(),
            jiff::Timestamp::now().as_nanosecond()
        ));
        let pool = SqlitePoolOptions::new()
            .max_connections(4)
            .connect(&format!("sqlite://{}?mode=rwc", path.display()))
            .await
            .unwrap();
        sqlx::raw_sql("PRAGMA journal_mode = WAL")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::raw_sql(SCHEMA).execute(&pool).await.unwrap();
        insert_numbered_jobs(
            &mut pool.acquire().await.unwrap(),
            200,
            1,
            "available",
            "-1 hour",
        )
        .await;

        let mut clients = tokio::task::JoinSet::new();
        for client in 0..4 {
            let pool = pool.clone();
            clients.spawn(async move {
                let client_id = format!("client-{client}");
                let mut connection = pool.acquire().await.unwrap();
                let mut ids = Vec::new();
                loop {
                    let claimed = claim(
                        &mut connection,
                        &ClaimJobs {
                            client_id: &client_id,
                            kinds: None,
                            limit: 3,
                            max_attempted_by: 100,
                            now: None,
                            queue: "default",
                        },
                    )
                    .await
                    .unwrap();
                    if claimed.is_empty() {
                        return ids;
                    }
                    for job in claimed {
                        let job = job.unwrap();
                        assert_eq!(job.attempt, 1);
                        assert_eq!(job.attempted_by, [client_id.as_str()]);
                        ids.push(job.id);
                    }
                }
            });
        }
        let mut ids = clients.join_all().await.concat();
        ids.sort_unstable();
        assert_eq!(ids, (1..=200).collect::<Vec<i64>>());

        pool.close().await;
        for suffix in ["", "-shm", "-wal"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }

    async fn database_time(connection: &mut SqliteConnection) -> Timestamp {
        let text: String = sqlx::query_scalar("SELECT datetime('now', 'subsec')")
            .fetch_one(connection)
            .await
            .unwrap();
        format!("{}Z", text.replace(' ', "T")).parse().unwrap()
    }

    fn is_near(time: Timestamp, expected: Timestamp) -> bool {
        time.duration_since(expected).abs() < SignedDuration::from_secs(60)
    }

    // Without a time from the caller, queries use the database's clock. SQLite's
    // can't be shifted, so these tests write rows relative to it, and an
    // injected time stands in for a client whose clock is wrong.
    // Another connection's lock delays each write after its caller has bound its
    // parameters, so a time from after the wait can only be the database's.
    #[tokio::test]
    async fn default_times_come_from_the_database() {
        let path = std::env::temp_dir().join(format!(
            "river-database-clock-{}-{}.sqlite3",
            std::process::id(),
            jiff::Timestamp::now().as_nanosecond()
        ));
        let pool = SqlitePoolOptions::new()
            .max_connections(2)
            .connect(&format!("sqlite://{}?mode=rwc", path.display()))
            .await
            .unwrap();
        sqlx::raw_sql(SCHEMA).execute(&pool).await.unwrap();
        let mut writer = pool.acquire().await.unwrap();
        let mut blocker = pool.acquire().await.unwrap();
        let past = database_time(&mut writer).await - SignedDuration::from_hours(1);
        insert_test_job(&mut writer, JobState::Available, past).await;

        for query in ["claim", "elect", "upsert"] {
            sqlx::raw_sql("BEGIN IMMEDIATE")
                .execute(&mut *blocker)
                .await
                .unwrap();
            let write = async {
                match query {
                    "claim" => {
                        let params = ClaimJobs {
                            client_id: "worker",
                            kinds: None,
                            limit: 1,
                            max_attempted_by: 100,
                            now: None,
                            queue: "default",
                        };
                        let claimed = claim(&mut writer, &params).await.unwrap().remove(0);
                        claimed.unwrap().attempted_at.unwrap()
                    }
                    "elect" => {
                        leader_elect(&mut writer, "leader", None, Duration::from_secs(60))
                            .await
                            .unwrap()
                            .unwrap()
                            .elected_at
                    }
                    _ => {
                        queue_upsert(&mut writer, "clock", &Map::new(), None, None)
                            .await
                            .unwrap()
                            .updated_at
                    }
                }
            };
            let release = async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                let released_at = database_time(&mut blocker).await;
                sqlx::raw_sql("COMMIT")
                    .execute(&mut *blocker)
                    .await
                    .unwrap();
                released_at
            };
            let (written, released_at) = tokio::join!(write, release);
            assert!(written >= released_at, "{query}");
        }

        drop((writer, blocker));
        pool.close().await;
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn leader_queries_use_the_database_clock() {
        let pool = setup().await;
        let mut connection = pool.acquire().await.unwrap();
        let database_time = database_time(&mut connection).await;
        let near = |time: Timestamp| is_near(time, database_time);
        let ahead = database_time + SignedDuration::from_hours(1);
        let behind = database_time - SignedDuration::from_hours(1);
        let ttl = Duration::from_secs(60);

        let leader = leader_elect(&mut connection, "current", None, ttl)
            .await
            .unwrap()
            .unwrap();
        assert!(near(leader.elected_at));
        assert_eq!(
            leader.expires_at.duration_since(leader.elected_at),
            SignedDuration::from_secs(60)
        );
        assert_eq!(
            leader_delete_expired(&mut connection, None).await.unwrap(),
            0
        );
        assert!(
            leader_reelect(&mut connection, "current", leader.elected_at, None, ttl)
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(
            leader_delete_expired(&mut connection, Some(ahead))
                .await
                .unwrap(),
            1
        );
        let expired = leader_elect(&mut connection, "expired", Some(behind), ttl)
            .await
            .unwrap()
            .unwrap();
        assert!(
            leader_reelect(&mut connection, "expired", expired.elected_at, None, ttl)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            leader_delete_expired(&mut connection, None).await.unwrap(),
            1
        );
    }

    #[tokio::test]
    async fn job_queries_use_the_database_clock() {
        let pool = setup().await;
        let mut connection = pool.acquire().await.unwrap();
        let database_time = database_time(&mut connection).await;
        let near = |time: Timestamp| is_near(time, database_time);
        let ahead = database_time + SignedDuration::from_hours(1);
        let behind = database_time - SignedDuration::from_hours(1);

        let due = insert_test_job(&mut connection, JobState::Available, behind).await;
        let later = insert_test_job(&mut connection, JobState::Available, ahead).await;
        let claimed = claim(
            &mut connection,
            &ClaimJobs {
                client_id: "worker",
                kinds: None,
                limit: 10,
                max_attempted_by: 100,
                now: None,
                queue: "default",
            },
        )
        .await
        .unwrap()
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
        assert_eq!(
            claimed.iter().map(|job| job.id).collect::<Vec<_>>(),
            [due.id]
        );
        assert!(near(claimed[0].attempted_at.unwrap()));
        // Not due yet, so a retry makes it available now.
        let retried = retry(&mut connection, later.id, None)
            .await
            .unwrap()
            .unwrap();
        assert!(near(retried.scheduled_at));
        let cancelled = cancel(&mut connection, later.id, None)
            .await
            .unwrap()
            .unwrap();
        assert!(near(cancelled.finalized_at.unwrap()));
    }

    #[tokio::test]
    async fn queue_queries_use_the_database_clock() {
        let pool = setup().await;
        let mut connection = pool.acquire().await.unwrap();
        let database_time = database_time(&mut connection).await;
        let near = |time: Timestamp| is_near(time, database_time);
        let behind = database_time - SignedDuration::from_hours(1);

        let queue = queue_upsert(&mut connection, "clock", &Map::new(), None, None)
            .await
            .unwrap();
        assert!(near(queue.created_at) && near(queue.updated_at));
        for change in ["pause", "resume", "update"] {
            queue_upsert(&mut connection, "clock", &Map::new(), None, Some(behind))
                .await
                .unwrap();
            let queue = match change {
                "pause" => queue_pause(&mut connection, "clock", None)
                    .await
                    .unwrap()
                    .remove(0),
                "resume" => queue_resume(&mut connection, "clock", None)
                    .await
                    .unwrap()
                    .remove(0),
                _ => queue_update(&mut connection, "clock", None, None)
                    .await
                    .unwrap()
                    .unwrap(),
            };
            assert!(near(queue.updated_at), "{change}");
            assert_eq!(queue.paused_at.is_some_and(near), change == "pause");
        }
    }

    fn retryable_completion(id: i64, error: &AttemptError, now: Timestamp) -> CompleteJob<'_> {
        CompleteJob {
            attempt: None,
            error: Some(error),
            expected_attempt: AttemptIdentity::default(),
            finalized_at: None,
            id,
            metadata_updates: None,
            now,
            scheduled_at: Some(now + SignedDuration::from_hours(1)),
            state: JobState::Retryable,
        }
    }

    // A claimed job whose row can't be decoded is returned separately with the
    // fields that could be decoded, without failing the others.
    #[tokio::test]
    async fn claim_returns_undecodable_rows_separately() {
        let pool = setup().await;
        let mut connection = pool.acquire().await.unwrap();
        let now = "2026-01-02T03:04:05Z".parse::<jiff::Timestamp>().unwrap();
        let job1 = insert_test_job(&mut connection, JobState::Available, now).await;
        let job2 = insert_test_job(&mut connection, JobState::Available, now).await;
        let job3 = insert_test_job(&mut connection, JobState::Available, now).await;
        set_json_column(&mut connection, job2.id, "errors", r#"{"not":"an array"}"#).await;
        set_json_column(&mut connection, job2.id, "tags", r#"{"not":"an array"}"#).await;

        let claimed = claim(
            &mut connection,
            &ClaimJobs {
                client_id: "client",
                kinds: None,
                limit: 10,
                max_attempted_by: 100,
                now: Some(now),
                queue: "default",
            },
        )
        .await
        .unwrap();
        assert_eq!(claimed.len(), 3);
        let decoded = claimed
            .iter()
            .filter_map(|job| job.as_ref().ok().map(|job| job.id))
            .collect::<Vec<_>>();
        assert_eq!(decoded, [job1.id, job3.id]);

        let undecodable = claimed
            .into_iter()
            .find_map(Result::err)
            .expect("undecodable job");
        assert!(
            undecodable.error.contains("error unmarshaling `errors`"),
            "{}",
            undecodable.error
        );
        assert!(
            undecodable.error.contains("error unmarshaling `tags`"),
            "{}",
            undecodable.error
        );
        let row = undecodable.row.expect("partially decoded row");
        assert_eq!(row.id, job2.id);
        assert_eq!(row.attempt, 1);
        assert_eq!(row.attempted_by, ["client"]);
        assert_eq!(row.kind, "undecodable");
        assert_eq!(row.state, JobState::Running);
        assert_eq!(row.errors, []);
        assert_eq!(row.tags, Vec::<String>::new());
    }

    // A job whose row can't be fully decoded still has its state set and is
    // returned with the fields that could be decoded, so it doesn't fail the
    // other jobs completed in the same transaction. The undecodable value is
    // left as it was.
    #[tokio::test]
    async fn complete_returns_undecodable_rows_partially() {
        let pool = setup().await;
        let mut connection = pool.acquire().await.unwrap();
        let now = "2026-01-02T03:04:05Z".parse::<jiff::Timestamp>().unwrap();
        let job1 = insert_test_job(&mut connection, JobState::Running, now).await;
        let job2 = insert_test_job(&mut connection, JobState::Running, now).await;
        set_json_column(&mut connection, job2.id, "tags", r#"{"not":"an array"}"#).await;
        let error = AttemptError::new(now, 1, "fake error");

        let row1 = complete_decoded(&mut connection, &retryable_completion(job1.id, &error, now))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(row1.state, JobState::Retryable);
        let undecodable =
            complete_decoded(&mut connection, &retryable_completion(job2.id, &error, now))
                .await
                .unwrap()
                .unwrap()
                .unwrap_err();
        let row2 = undecodable.row.expect("partially decoded row");
        assert_eq!(row2.id, job2.id);
        assert_eq!(row2.state, JobState::Retryable);
        assert_eq!(row2.errors, [error]);
        assert_eq!(row2.tags, Vec::<String>::new());

        let strict = get(&mut connection, job2.id).await.unwrap_err();
        assert!(
            strict.to_string().contains("error unmarshaling `tags`"),
            "{strict}"
        );
        let tags: String = sqlx::query_scalar("SELECT json(tags) FROM river_job WHERE id = ?")
            .bind(job2.id)
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        assert_eq!(tags, r#"{"not":"an array"}"#);
    }

    // `errors` that isn't an array is wrapped in one so the new error can be
    // appended without losing the existing value, like River Go.
    #[tokio::test]
    async fn complete_wraps_a_non_array_errors_value() {
        let pool = setup().await;
        let mut connection = pool.acquire().await.unwrap();
        let now = "2026-01-02T03:04:05Z".parse::<jiff::Timestamp>().unwrap();
        let job = insert_test_job(&mut connection, JobState::Running, now).await;
        set_json_column(
            &mut connection,
            job.id,
            "errors",
            r#"{"error":"existing value"}"#,
        )
        .await;
        let error = AttemptError::new(now, 1, "fake error");

        let row = complete_decoded(&mut connection, &retryable_completion(job.id, &error, now))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(row.state, JobState::Retryable);
        assert_eq!(
            row.errors
                .iter()
                .map(|error| error.error.as_str())
                .collect::<Vec<_>>(),
            ["existing value", "fake error"]
        );
    }

    // A stuck job whose row can't be fully decoded is still returned so that
    // it can be rescued.
    #[tokio::test]
    async fn stuck_jobs_include_undecodable_rows() {
        let pool = setup().await;
        let mut connection = pool.acquire().await.unwrap();
        let now = "2026-01-02T03:04:05Z".parse::<jiff::Timestamp>().unwrap();
        let job1 = insert_test_job(&mut connection, JobState::Running, now).await;
        let job2 = insert_test_job(&mut connection, JobState::Running, now).await;
        set_json_column(&mut connection, job1.id, "tags", r#"{"not":"an array"}"#).await;

        let stuck = stuck_jobs(&mut connection, 0, now, 10).await.unwrap();
        assert_eq!(
            stuck.iter().map(|job| job.id).collect::<Vec<_>>(),
            [job1.id, job2.id]
        );
        assert_eq!(stuck[0].tags, Vec::<String>::new());
        assert_eq!(stuck[1].tags, ["tag"]);
    }

    #[tokio::test]
    async fn late_completion_merges_metadata_without_changing_terminal_state() {
        let pool = setup().await;
        let mut connection = pool.acquire().await.unwrap();
        let now = "2026-01-02T03:04:05Z".parse::<jiff::Timestamp>().unwrap();
        let inserted = insert(
            &mut connection,
            &InsertJob {
                attempt: 1,
                attempted_at: Some(now),
                attempted_by: &["client".to_owned()],
                created_at: Some(now),
                encoded_args: &serde_json::value::to_raw_value(&json!({})).unwrap(),
                errors: &[],
                finalized_at: None,
                id: None,
                kind: "late_completion",
                max_attempts: 25,
                metadata: &JobMetadata::from(Map::from_iter([("winner".to_owned(), json!(true))])),
                priority: 1,
                queue: "default",
                scheduled_at: Some(now),
                state: JobState::Running,
                tags: &[],
                unique_key: None,
                unique_nonce: None,
                unique_states: None,
            },
        )
        .await
        .unwrap()
        .job;
        for terminal in [JobState::Completed, JobState::Discarded] {
            sqlx::query("UPDATE river_job SET state = ?, metadata = jsonb('{\"winner\":true}') WHERE id = ?")
                .bind(terminal.as_str())
                .bind(inserted.id)
                .execute(&mut *connection)
                .await
                .unwrap();
            let completion = complete(
                &mut connection,
                &CompleteJob {
                    attempt: Some(1),
                    error: None,
                    expected_attempt: AttemptIdentity::default(),
                    finalized_at: Some(now),
                    id: inserted.id,
                    metadata_updates: Some(&Map::from_iter([("stale".to_owned(), json!(true))])),
                    now,
                    scheduled_at: None,
                    state: JobState::Completed,
                },
            )
            .await
            .unwrap();
            assert!(completion.is_none());
            let completion = merge_metadata_if_not_running(
                &mut connection,
                inserted.id,
                AttemptIdentity::default(),
                &Map::from_iter([("stale".to_owned(), json!(true))]),
            )
            .await
            .unwrap()
            .unwrap()
            .unwrap();
            assert_eq!(completion.state, terminal);
            let row = get(&mut connection, inserted.id).await.unwrap().unwrap();
            assert_eq!(row.state, terminal);
            assert_eq!(row.metadata.get::<bool>("winner").unwrap(), Some(true));
            assert_eq!(row.metadata.get::<bool>("stale").unwrap(), Some(true));
        }
    }

    #[tokio::test]
    async fn timestamp_bounds_round_trip() {
        let pool = setup().await;
        for (time, encoded) in [
            (Timestamp::MIN, "-9999-01-02 01:59:59.000"),
            (Timestamp::MAX, "9999-12-30 22:00:00.999"),
        ] {
            assert_eq!(sqlite_time(time), encoded);
            let row = sqlx::query("SELECT ? AS time")
                .bind(encoded)
                .fetch_one(&pool)
                .await
                .unwrap();
            let decoded = sqlite_timestamp_required(&row, "time").unwrap();
            assert_eq!(decoded.as_millisecond(), time.as_millisecond());
        }
    }

    #[tokio::test]
    async fn timestamp_columns_accept_existing_sqlite_representations() {
        let pool = setup().await;
        for (stored, expected) in [
            ("0001-01-01 00:00:00.000", "0001-01-01T00:00:00Z"),
            ("1969-12-31 23:59:59.999", "1969-12-31T23:59:59.999Z"),
            ("2026-01-02 03:04:05.123", "2026-01-02T03:04:05.123Z"),
            (
                "2026-01-02T03:04:05.123456789Z",
                "2026-01-02T03:04:05.123456789Z",
            ),
            ("2026-01-02 03:04:05.123+02:00", "2026-01-02T01:04:05.123Z"),
        ] {
            let row = sqlx::query("SELECT ? AS time")
                .bind(stored)
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(
                sqlite_timestamp(&row, "time").unwrap(),
                Some(expected.parse::<Timestamp>().unwrap()),
                "{stored}"
            );
        }
        for sql in ["SELECT 0 AS time", "SELECT 2440587.5 AS time"] {
            let row = sqlx::query(sqlx::AssertSqlSafe(sql))
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(
                sqlite_timestamp(&row, "time").unwrap(),
                Some(Timestamp::UNIX_EPOCH)
            );
        }
        let row = sqlx::query("SELECT NULL AS time")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(sqlite_timestamp(&row, "time").unwrap(), None);
        let error = sqlite_timestamp_required(&row, "time").unwrap_err();
        assert!(matches!(
            error,
            sqlx::Error::ColumnDecode { index, source }
                if index == "time" && source.is::<sqlx::error::UnexpectedNullError>()
        ));
        let row = sqlx::query("SELECT 'invalid' AS time")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(sqlite_timestamp(&row, "time").is_err());
    }

    #[test]
    fn wire_encoders_match_go_sqlite() {
        for (input, expected) in [
            ("0001-01-01T00:00:00Z", "0001-01-01 00:00:00.000"),
            ("1969-12-31T23:59:59.9994Z", "1969-12-31 23:59:59.999"),
            ("1969-12-31T23:59:59.9995Z", "1970-01-01 00:00:00.000"),
            ("2026-01-02T03:04:05.1234Z", "2026-01-02 03:04:05.123"),
            ("2026-01-02T03:04:05.1235Z", "2026-01-02 03:04:05.124"),
            ("2026-01-02T03:04:05.1238Z", "2026-01-02 03:04:05.124"),
            ("2026-01-02T03:04:05.9998Z", "2026-01-02 03:04:06.000"),
        ] {
            assert_eq!(sqlite_time(input.parse().unwrap()), expected, "{input}");
        }
        assert_eq!(sqlite_ttl(Duration::from_millis(3_255)), "3.255 seconds");
    }
}
