//! runkon's configuration of the query plan check ([`runkon_sql_check`]): the tables that grow
//! with the history, their broad and id columns, the empty database the crates' own migrations
//! make, and the exceptions file. The `check-query-plans` binary runs it; how to use it is in
//! docs/development.md, "Query plan check".

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use runkon_flow::traits::schema::SchemaStore as FlowSchemaStore;
use runkon_flow::SqliteWorkflowPersistence;
use runkon_pool::{SchemaStore as PoolSchemaStore, SqlitePoolStore};
use runkon_queue::{SchemaStore as QueueSchemaStore, SqliteQueueStore};
use runkon_sql_check::{BoxError, CheckConfig};
use rusqlite::Connection;

/// The variable the tests record their SQL with: `runkon_test_support::sql::SQL_RECORD_VAR`.
pub const RECORD_VAR: &str = "RUNKON_SQL_RECORD_DIR";

/// The tables that grow with the history: the runs, their steps and their waits (pool waits
/// among them), and the queue's tables that keep the rows of finished items, their ended
/// attempts and the runner's ended pool holds. runkon-pool's own tables keep no ended rows: a
/// place and a waiter are deleted when they end.
pub const BIG_TABLES: [&str; 6] = [
    "workflow_runs",
    "workflow_run_steps",
    "workflow_run_waits",
    "runkon_queue_items",
    "runkon_queue_attempts",
    "runkon_queue_hold_log",
];

/// Columns with few different values. An index that starts with one of them
/// (`idx_workflow_runs_status`, `idx_workflow_runs_status_id`, `idx_steps_status_gate`,
/// `idx_workflow_runs_workflow_name_id`) can still match most of a table.
pub const BROAD_COLUMNS: [&str; 8] = [
    "status",
    "gate_type",
    "workflow_name",
    "kind",
    "phase_state",
    "reason_kind",
    "end_kind",
    "claimant_kind",
];

/// The id columns of each big table that has more than `id`: its parent's id.
const ID_COLUMNS: [(&str, &[&str]); 5] = [
    ("workflow_runs", &["id", "parent_workflow_run_id"]),
    ("workflow_run_steps", &["id", "workflow_run_id"]),
    ("workflow_run_waits", &["id", "run_id"]),
    ("runkon_queue_attempts", &["item_id"]),
    ("runkon_queue_hold_log", &["id"]),
];

/// The workspace root, where this crate's manifest folder is.
pub fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."))
}

/// The checked-in exceptions file under `root`.
pub fn exceptions_path(root: &Path) -> PathBuf {
    root.join("runkon-query-plans/query-plan-exceptions.toml")
}

/// runkon's configuration, with the sources and the exceptions file under `root`.
pub fn config(root: &Path) -> CheckConfig {
    let mut config = CheckConfig::new(empty_database)
        .big_tables(BIG_TABLES)
        .broad_columns(BROAD_COLUMNS)
        .exceptions(exceptions_path(root))
        .sources(root)
        // runkon-flow's and others' test helpers, compiled for other crates' tests too.
        .test_attribute("#[cfg(any(test, feature = \"test-utils\"))]")
        .test_crate("runkon-test-support")
        .record_var(RECORD_VAR);
    for (table, columns) in ID_COLUMNS {
        config = config.id_columns(table, columns.iter().copied());
    }
    config
}

/// An error as the text `BoxError` takes.
fn text(e: impl std::fmt::Display) -> String {
    e.to_string()
}

/// An in-memory database with the tables of runkon-flow, runkon-pool and runkon-queue, made by
/// their own migrations on one connection, as a host that shares one database does.
pub fn empty_database() -> Result<Connection, BoxError> {
    let conn = Arc::new(Mutex::new(Connection::open_in_memory()?));
    {
        let flow = SqliteWorkflowPersistence::open_checked(Arc::clone(&conn)).map_err(text)?;
        FlowSchemaStore::migrate(&flow).map_err(text)?;
        let pool = SqlitePoolStore::open_checked(Arc::clone(&conn), vec![]).map_err(text)?;
        PoolSchemaStore::migrate(&pool).map_err(text)?;
        let queue = SqliteQueueStore::open_checked(Arc::clone(&conn)).map_err(text)?;
        QueueSchemaStore::migrate(&queue).map_err(text)?;
    }
    let conn = Arc::try_unwrap(conn)
        .map_err(|_| "a store kept the connection after its migration")?
        .into_inner()
        .map_err(|_| "the connection's mutex is poisoned")?;
    Ok(conn)
}
