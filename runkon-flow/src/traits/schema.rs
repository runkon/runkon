//! Schema versioning for a workflow store's backend.
//!
//! Each runkon crate that persists data defines its own `SchemaStore` with these two
//! methods, by convention rather than through a shared crate, so a crate such as
//! runkon-pool needn't depend on runkon-flow to version its tables.

use crate::engine_error::EngineError;

/// The workflow schema version this build of runkon-flow expects: the highest version
/// [`migrate`](SchemaStore::migrate) records in `runkon_flow_schema_versions`.
pub const FLOW_SCHEMA_VERSION: i64 = 10;

/// The schema version a build expects and the one a store holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchemaVersions {
    /// The version this build expects ([`FLOW_SCHEMA_VERSION`]).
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
///
/// Not part of [`WorkflowPersistence`](crate::traits::persistence::WorkflowPersistence):
/// a host that owns the workflow tables itself keeps using its own migrations.
///
/// # What a host may add
///
/// A host may keep columns (nullable, or with a default), indexes and triggers of its
/// own in a backend's workflow tables, under the rules in
/// `docs/storage/workflow-tables.md` ("What a host may add"). It adds no constraint on
/// runkon-flow's columns, doesn't change or drop them, and starts its own columns with
/// a prefix of its own. `migrate` only adds columns, tables and indexes, or rebuilds a
/// table in place keeping what the host added, and never drops a column it doesn't
/// know. It runs outside a transaction, before the host's own later migrations of those
/// tables. A backend refuses, with `EngineError::Persistence` and without recording a
/// version, a table whose constraints would refuse a value runkon-flow writes.
pub trait SchemaStore: Send + Sync {
    /// The version this build expects and the version the store holds.
    fn schema_version(&self) -> Result<SchemaVersions, EngineError>;

    /// Bring the store's schema up to [`FLOW_SCHEMA_VERSION`]. Idempotent: running it on a
    /// current schema changes nothing. Returns `EngineError::Persistence`, and changes
    /// nothing, when the stored schema is newer than this build's, or when a table's
    /// constraint would refuse a value runkon-flow writes (the SQLite store: a CHECK on
    /// `workflow_runs.status`, `workflow_run_steps.status` or `workflow_run_steps.role`
    /// that lacks one of runkon-flow's values or isn't a list of values).
    fn migrate(&self) -> Result<(), EngineError>;
}

/// The error for a store whose schema is newer than this build's.
#[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
pub(crate) fn newer_schema_error(versions: SchemaVersions) -> EngineError {
    EngineError::Persistence(format!(
        "database schema version {} is newer than this build's {}; upgrade runkon-flow",
        versions.stored.unwrap_or_default(),
        versions.expected
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn versions(stored: Option<i64>) -> SchemaVersions {
        SchemaVersions {
            expected: FLOW_SCHEMA_VERSION,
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
    fn older_store_is_neither_newer_nor_current() {
        let v = versions(Some(FLOW_SCHEMA_VERSION - 1));
        assert!(!v.is_newer());
        assert!(!v.is_current());
    }

    #[test]
    fn current_store_is_current() {
        let v = versions(Some(FLOW_SCHEMA_VERSION));
        assert!(!v.is_newer());
        assert!(v.is_current());
    }

    #[test]
    fn newer_store_is_newer() {
        let v = versions(Some(FLOW_SCHEMA_VERSION + 1));
        assert!(v.is_newer());
        assert!(!v.is_current());
    }

    #[test]
    fn newer_schema_error_names_both_versions() {
        let err = newer_schema_error(versions(Some(FLOW_SCHEMA_VERSION + 1)));
        let msg = err.to_string();
        assert!(
            msg.contains(&(FLOW_SCHEMA_VERSION + 1).to_string()),
            "{msg}"
        );
        assert!(msg.contains(&FLOW_SCHEMA_VERSION.to_string()), "{msg}");
    }
}
