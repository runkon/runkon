//! The pool store conformance suite (`runkon_test_support::pool_store_conformance!`) run
//! against both backends: the backend contract in `runkon_pool::store`.

mod in_memory {
    use runkon_pool::{InMemoryPoolStore, PoolSpec};

    fn store(specs: Vec<PoolSpec>) -> InMemoryPoolStore {
        InMemoryPoolStore::new(specs).expect("valid specs")
    }

    /// Another store on the same data, as a second process opening it.
    fn reopen(store: &InMemoryPoolStore, specs: Vec<PoolSpec>) -> InMemoryPoolStore {
        store.reopen(specs).expect("reopen")
    }

    runkon_test_support::pool_store_conformance!(store, reopen: reopen);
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

    /// Another store on the same database, as a second process opening it.
    fn sqlite_reopen(store: &SqlitePoolStore, specs: Vec<PoolSpec>) -> SqlitePoolStore {
        store.reopen(specs).expect("reopen")
    }

    runkon_test_support::pool_store_conformance!(
        sqlite_store,
        reopen: sqlite_reopen,
        newer_schema: sqlite_newer_schema
    );

    /// Two stores on one database file, each with its own connection and its own specs,
    /// as two processes: both enforce the stored capacity (the later open's default), and
    /// a live `set_capacity` through one is enforced by the other's next call.
    #[test]
    fn two_connections_enforce_the_stored_capacity() {
        use chrono::Duration;
        use runkon_pool::{Holder, PoolKey, PoolStore};

        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("pools.db");
        let first = SqlitePoolStore::open(&path, vec![PoolSpec::new("agent", 1)]).expect("open");
        first.migrate().expect("migrate");
        let second = SqlitePoolStore::open(&path, vec![PoolSpec::new("agent", 2)]).expect("open");
        let agent = PoolKey::new("agent");
        let now = runkon_test_support::FakeClock::new().now();
        let acquire = |store: &SqlitePoolStore, id: &str| {
            store
                .acquire(
                    &agent,
                    &Holder::run(id, "step"),
                    0,
                    Duration::seconds(60),
                    now,
                )
                .expect("acquire")
        };

        assert!(acquire(&first, "a").is_some());
        assert!(acquire(&first, "b").is_some(), "the stored default is 2");
        assert!(acquire(&second, "c").is_none());
        assert_eq!(
            first.status(now).expect("status"),
            second.status(now).expect("status")
        );

        second
            .set_capacity(&agent, 3, None, now)
            .expect("set_capacity");
        assert_eq!(
            first.grantable(&agent, now).expect("grantable"),
            vec![Holder::run("c", "step")]
        );
        assert!(acquire(&first, "c").is_some());

        first
            .set_capacity(&agent, 0, None, now)
            .expect("set_capacity");
        assert!(acquire(&second, "d").is_none(), "0 holds every new acquire");
        assert!(second.reset_capacity(&agent, now).expect("reset_capacity"));
        let status = first.status(now).expect("status");
        assert_eq!(status[0].capacity, Some(2));
        assert_eq!(status[0].default_capacity, Some(2));
        assert_eq!(status[0].override_capacity, None);
        assert_eq!(status[0].places.len(), 3, "no place is taken back");
    }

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
        let status = stores[0].status(now).expect("status");
        assert_eq!(status[0].places.len(), 2);
        assert_eq!(status[0].waiters.len(), 6);
    }
}
