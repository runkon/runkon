//! The pool store conformance suite (`runkon_test_support::pool_store_conformance!`) run
//! against both backends: the backend contract in `runkon_pool::store`.

mod in_memory {
    use runkon_pool::{InMemoryPoolStore, PoolSpec};

    fn store(specs: Vec<PoolSpec>) -> InMemoryPoolStore {
        InMemoryPoolStore::new(specs).expect("valid specs")
    }

    runkon_test_support::pool_store_conformance!(store);
}

#[cfg(feature = "sqlite")]
mod sqlite {
    use std::sync::{Arc, Mutex};

    use runkon_pool::{PoolError, PoolSpec, SchemaStore, SqlitePoolStore, POOL_SCHEMA_VERSION};

    /// A migrated in-memory database, opened as a host does.
    fn sqlite_store(specs: Vec<PoolSpec>) -> SqlitePoolStore {
        let conn = rusqlite::Connection::open_in_memory().expect("open in-memory database");
        let store =
            SqlitePoolStore::open_checked(Arc::new(Mutex::new(conn)), specs).expect("open_checked");
        store.migrate().expect("migrate");
        store
    }

    /// A store opened on a migrated database, which a newer build then records its version
    /// in; and the result of opening that database again the checked way.
    fn sqlite_newer_schema() -> (Result<SqlitePoolStore, PoolError>, SqlitePoolStore) {
        let specs = || vec![PoolSpec::new("agent", 1)];
        let conn = Arc::new(Mutex::new(
            rusqlite::Connection::open_in_memory().expect("open in-memory database"),
        ));
        let raw = SqlitePoolStore::open_checked(Arc::clone(&conn), specs()).expect("open_checked");
        raw.migrate().expect("migrate");
        conn.lock()
            .expect("connection mutex")
            .execute(
                "INSERT INTO runkon_pool_schema_versions (version, description, applied_at) \
                 VALUES (?1, 'from a newer build', '2031-01-01T00:00:00.000000Z')",
                [POOL_SCHEMA_VERSION + 1],
            )
            .expect("record a newer version");
        (SqlitePoolStore::open_checked(conn, specs()), raw)
    }

    runkon_test_support::pool_store_conformance!(
        sqlite_store,
        newer_schema: sqlite_newer_schema
    );

    /// Two stores on one database file, each with its own connection: concurrent
    /// `acquire`s through both still take exactly `capacity` places, because each runs in
    /// a `BEGIN IMMEDIATE` transaction.
    #[test]
    fn two_connections_share_capacity() {
        use chrono::Duration;
        use runkon_pool::{Holder, PoolKey, PoolStore};

        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("pools.db");
        let specs = || vec![PoolSpec::new("agent", 2)];
        let first = SqlitePoolStore::open(&path, specs()).expect("open");
        first.migrate().expect("migrate");
        let stores = [
            Arc::new(first),
            Arc::new(SqlitePoolStore::open(&path, specs()).expect("open")),
        ];
        let now = runkon_test_support::FakeClock::new().now();

        let handles: Vec<_> = (0..8)
            .map(|i| {
                let store = Arc::clone(&stores[i % 2]);
                std::thread::spawn(move || {
                    store
                        .acquire(
                            &PoolKey::new("agent"),
                            &Holder::run(format!("run-{i}"), "step"),
                            0,
                            Duration::seconds(60),
                            now,
                        )
                        .expect("acquire")
                })
            })
            .collect();
        let granted = handles
            .into_iter()
            .filter_map(|h| h.join().expect("acquire thread"))
            .count();
        assert_eq!(granted, 2);
        let status = stores[0].status().expect("status");
        assert_eq!(status[0].places.len(), 2);
        assert_eq!(status[0].waiters.len(), 6);
    }
}
