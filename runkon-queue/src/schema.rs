//! Schema versioning for a queue store's backend.
//!
//! runkon-queue defines its own `SchemaStore`, by the same convention as runkon-flow's and
//! runkon-pool's, so a database backend versions its queue tables on their own.

use crate::error::QueueError;

/// The queue schema version this build of runkon-queue expects: the highest version
/// [`migrate`](SchemaStore::migrate) records for the queue's tables.
///
/// - 1: the queue tables (items, parks, `after` holds, claims, attempts).
/// - 2: the runner tables (the runner's lease and the dead-run resume counts).
/// - 3: the runner pause, kept in its own table so it exists with no runner.
/// - 4: the remembered results of phases, by subject and phase.
/// - 5: the gate deaths: which dead runs waited for a person.
/// - 6: columns for whether a pause lets started runs go on, whether a stop was delivered
///   to the runner, and whether it was asked to drop its holds.
/// - 7: the items' unique key, and a unique index on it over the items that aren't done.
/// - 8: a column for the items whose start the host holds, as the runner last reported them.
/// - 9: the wake counter, `runkon_wake`, which the stores raise when an item can start (the
///   pool and workflow migrations create the same table).
/// - 10: the items' base conflicts, which the host sets for its merge to resolve.
/// - 11: the hold log: when the runner held each pool, as its heartbeats stored the holds.
/// - 12: a column for the phase an `after` hold keeps back.
/// - 13: the items' send-backs to an earlier phase, with the host's reasons.
/// - 14: an index on the open holds of the hold log.
pub const QUEUE_SCHEMA_VERSION: i64 = 14;

/// The schema version a build expects and the one a store holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchemaVersions {
    /// The version this build expects ([`QUEUE_SCHEMA_VERSION`]).
    pub expected: i64,
    /// The highest version recorded in the store, or `None` when the store has never been
    /// migrated (no version table).
    pub stored: Option<i64>,
}

impl SchemaVersions {
    /// Whether the store was migrated by a newer build. A store refuses to open such a
    /// schema, and [`migrate`](SchemaStore::migrate) refuses to touch it.
    pub fn is_newer(&self) -> bool {
        self.stored.is_some_and(|stored| stored > self.expected)
    }

    /// Whether the store holds exactly the version this build expects, so
    /// [`migrate`](SchemaStore::migrate) has nothing to do.
    pub fn is_current(&self) -> bool {
        self.stored == Some(self.expected)
    }
}

/// A backend's schema version and its migrations.
///
/// Opening a store never migrates it: the host calls [`migrate`](Self::migrate)
/// explicitly at startup. A store whose stored schema is newer than this build's is
/// refused, both when it is opened and by `migrate`.
pub trait SchemaStore: Send + Sync {
    /// The version this build expects and the version the store holds.
    fn schema_version(&self) -> Result<SchemaVersions, QueueError>;

    /// Bring the store's schema up to [`QUEUE_SCHEMA_VERSION`]. Idempotent: running it on
    /// a current schema changes nothing. Returns [`QueueError::NewerSchema`], and changes
    /// nothing, when the stored schema is newer than this build's.
    fn migrate(&self) -> Result<(), QueueError>;
}

/// The error for a store whose schema is newer than this build's.
#[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
pub(crate) fn newer_schema_error(versions: SchemaVersions) -> QueueError {
    QueueError::NewerSchema {
        stored: versions.stored.unwrap_or_default(),
        expected: versions.expected,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn versions(stored: Option<i64>) -> SchemaVersions {
        SchemaVersions {
            expected: QUEUE_SCHEMA_VERSION,
            stored,
        }
    }

    #[test]
    fn unmigrated_store_is_neither_newer_nor_current() {
        let v = versions(None);
        assert!(!v.is_newer());
        assert!(!v.is_current());
    }

    #[test]
    fn current_store_is_current() {
        let v = versions(Some(QUEUE_SCHEMA_VERSION));
        assert!(!v.is_newer());
        assert!(v.is_current());
    }

    #[test]
    fn newer_store_is_newer() {
        let v = versions(Some(QUEUE_SCHEMA_VERSION + 1));
        assert!(v.is_newer());
        assert!(!v.is_current());
    }

    #[test]
    fn newer_schema_error_names_both_versions() {
        let err = newer_schema_error(versions(Some(QUEUE_SCHEMA_VERSION + 1)));
        assert!(matches!(
            err,
            QueueError::NewerSchema { stored, expected }
                if stored == QUEUE_SCHEMA_VERSION + 1 && expected == QUEUE_SCHEMA_VERSION
        ));
    }
}
