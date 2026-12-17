//! The queue store conformance suite (`runkon_test_support::queue_store_conformance!`) run
//! against every backend: the backend contract in `runkon_queue::store`.

mod in_memory {
    use runkon_queue::InMemoryQueueStore;

    runkon_test_support::queue_store_conformance!(InMemoryQueueStore::new);
}

#[cfg(feature = "sqlite")]
mod sqlite {
    use std::sync::{Arc, Mutex};

    use runkon_queue::{QueueError, SchemaStore, SqliteQueueStore, QUEUE_SCHEMA_VERSION};

    /// A migrated in-memory database, opened as a host does.
    fn sqlite_store() -> SqliteQueueStore {
        let conn = rusqlite::Connection::open_in_memory().expect("open in-memory database");
        let store =
            SqliteQueueStore::open_checked(Arc::new(Mutex::new(conn))).expect("open_checked");
        store.migrate().expect("migrate");
        store
    }

    /// A store opened on a migrated database, which a newer build then records its version
    /// in; and the result of opening that database again the checked way.
    fn sqlite_newer_schema() -> (Result<SqliteQueueStore, QueueError>, SqliteQueueStore) {
        let conn = Arc::new(Mutex::new(
            rusqlite::Connection::open_in_memory().expect("open in-memory database"),
        ));
        let raw = SqliteQueueStore::open_checked(Arc::clone(&conn)).expect("open_checked");
        raw.migrate().expect("migrate");
        conn.lock()
            .expect("connection mutex")
            .execute(
                "INSERT INTO runkon_queue_schema_versions (version, description, applied_at) \
                 VALUES (?1, 'from a newer build', '2031-01-01T00:00:00.000000Z')",
                [QUEUE_SCHEMA_VERSION + 1],
            )
            .expect("record a newer version");
        (SqliteQueueStore::open_checked(conn), raw)
    }

    runkon_test_support::queue_store_conformance!(
        sqlite_store,
        newer_schema: sqlite_newer_schema
    );

    /// Two stores on one database file, each with its own connection: concurrent `claim`s
    /// on one item through both grant exactly one, because each runs in a
    /// `BEGIN IMMEDIATE` transaction.
    #[test]
    fn two_connections_grant_one_claim() {
        use chrono::Duration;
        use runkon_queue::{Claimant, NewItem, QueueStore};

        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("queue.db");
        let first = SqliteQueueStore::open(&path).expect("open");
        first.migrate().expect("migrate");
        let stores = [
            Arc::new(first),
            Arc::new(SqliteQueueStore::open(&path).expect("open")),
        ];
        let now = runkon_test_support::FakeClock::new().now();
        let item = stores[0]
            .enqueue(
                NewItem::new(serde_json::json!({ "n": 1 }), vec!["run".into()]),
                now,
            )
            .expect("enqueue");

        let handles: Vec<_> = (0..8)
            .map(|i| {
                let store = Arc::clone(&stores[i % 2]);
                let id = item.id;
                std::thread::spawn(move || {
                    store
                        .claim(
                            &id,
                            &Claimant::agent(format!("runner-{i}")),
                            Duration::seconds(60),
                            now,
                        )
                        .expect("claim")
                })
            })
            .collect();
        let granted = handles
            .into_iter()
            .map(|h| h.join().expect("claim thread"))
            .filter(|claimed| claimed.granted().is_some())
            .count();
        assert_eq!(granted, 1);
        let stored = stores[1].get(&item.id).expect("get").expect("stored");
        assert_eq!(stored.claim_generation, 1);
    }
}
