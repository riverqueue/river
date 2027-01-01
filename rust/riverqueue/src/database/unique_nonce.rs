//! Tells inserted jobs from existing ones that a unique key matched, for
//! databases without `xmax`, like SQLite and YugabyteDB.

use serde_json::Value;

use crate::{InsertContext, JobRow, METADATA_KEY_UNIQUE_NONCE};

/// Marks the rows that an insert wrote. A returned row without it existed
/// already.
///
/// It must not repeat across processes. Client IDs and counters can (a
/// restarted container keeps its hostname and PID), so it's eight random bytes
/// in lowercase hex, the format of River Go's `randutil.Hex(8)`.
pub(crate) struct UniqueNonce(String);

impl UniqueNonce {
    /// Adds a new nonce to the metadata of jobs that are about to be inserted.
    pub(crate) fn mark(jobs: &mut [InsertContext]) -> Result<Self, serde_json::Error> {
        let nonce = format!("{:016x}", rand::random::<u64>());
        for job in jobs {
            job.opts
                .metadata
                .insert(METADATA_KEY_UNIQUE_NONCE, Value::String(nonce.clone()))?;
        }
        Ok(Self(nonce))
    }

    /// Whether a returned row existed before the insert.
    pub(crate) fn is_missing(&self, row: &JobRow) -> bool {
        row.metadata
            .get::<String>(METADATA_KEY_UNIQUE_NONCE)
            .ok()
            .flatten()
            .is_none_or(|stored| stored != self.0)
    }
}
