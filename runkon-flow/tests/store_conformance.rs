//! The workflow store conformance suite (`runkon_test_support::flow_store_conformance!`)
//! run against both backends: the backend contract in `runkon_flow::traits::persistence`.

mod in_memory {
    use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;

    runkon_test_support::flow_store_conformance!(
        InMemoryWorkflowPersistence::new(),
        dismiss: |s: &InMemoryWorkflowPersistence, id: &str| s.set_run_dismissed(id, true)
    );
}

#[cfg(feature = "sqlite")]
mod sqlite {
    use std::sync::{Arc, Mutex};

    use runkon_flow::engine_error::EngineError;
    use runkon_flow::traits::schema::{SchemaStore, FLOW_SCHEMA_VERSION};
    use runkon_flow::{create_canonical_schema, SqliteWorkflowPersistence};

    /// A migrated in-memory database with foreign keys on, opened as a host does.
    fn sqlite_store() -> SqliteWorkflowPersistence {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch("PRAGMA foreign_keys = ON;").unwrap();
        let conn = Arc::new(Mutex::new(conn));
        let store = SqliteWorkflowPersistence::open_checked(Arc::clone(&conn)).unwrap();
        store.migrate().unwrap();
        runkon_test_support::sql::record_shared(&conn);
        store
    }

    /// A database that a newer build migrated: `open_checked`'s result, and the same
    /// database opened without the check.
    fn sqlite_newer_schema() -> (
        Result<SqliteWorkflowPersistence, EngineError>,
        SqliteWorkflowPersistence,
    ) {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        create_canonical_schema(&conn).unwrap();
        conn.execute(
            "INSERT INTO runkon_flow_schema_versions (version, description, applied_at) \
             VALUES (?1, 'from a newer build', '2031-01-01 00:00:00')",
            [FLOW_SCHEMA_VERSION + 1],
        )
        .unwrap();
        let conn = Arc::new(Mutex::new(conn));
        (
            SqliteWorkflowPersistence::open_checked(conn.clone()),
            SqliteWorkflowPersistence::from_shared_connection(conn),
        )
    }

    runkon_test_support::flow_store_conformance!(
        sqlite_store(),
        newer_schema: sqlite_newer_schema,
        dismiss: |s: &SqliteWorkflowPersistence, id: &str| s.set_run_dismissed(id, true)
    );
}
