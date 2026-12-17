//! SQLite store setup shared by the unit tests in `src/sqlite.rs` and the integration
//! tests. The declaring module brings the three items below into scope.

use std::sync::{Arc, Mutex};

use rusqlite::Connection;

use super::{SchemaStore, SqliteQueueStore, QUEUE_SCHEMA_VERSION};

/// A new in-memory database, to share between stores.
pub fn in_memory() -> Arc<Mutex<Connection>> {
    Arc::new(Mutex::new(
        Connection::open_in_memory().expect("open in-memory database"),
    ))
}

/// A store on `conn`, opened as a host does and migrated.
pub fn migrated(conn: &Arc<Mutex<Connection>>) -> SqliteQueueStore {
    let store = SqliteQueueStore::open_checked(Arc::clone(conn)).expect("open_checked");
    store.migrate().expect("migrate");
    store
}

/// Add the version row a newer build would record.
pub fn record_newer_version(conn: &Connection) {
    conn.execute(
        "INSERT INTO runkon_queue_schema_versions (version, description, applied_at) \
         VALUES (?1, 'from a newer build', '2031-01-01T00:00:00.000000Z')",
        [QUEUE_SCHEMA_VERSION + 1],
    )
    .expect("record a newer version");
}
