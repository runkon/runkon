//! The queue store conformance suite (`runkon_test_support::queue_store_conformance!`) run
//! against every backend: the backend contract in `runkon_queue::store`; and the runner
//! store suite (`runkon_test_support::runner_store_conformance!`), the contract in
//! `runkon_queue::runner_store`.

mod in_memory {
    use runkon_queue::InMemoryQueueStore;

    runkon_test_support::queue_store_conformance!(InMemoryQueueStore::new);
    runkon_test_support::runner_store_conformance!(InMemoryQueueStore::new);
}

// What `support/sqlite.rs` takes from the module that declares it.
#[cfg(feature = "sqlite")]
use runkon_queue::{SchemaStore, SqliteQueueStore, QUEUE_SCHEMA_VERSION};

#[cfg(feature = "sqlite")]
#[path = "support/sqlite.rs"]
mod support;

#[cfg(feature = "sqlite")]
mod sqlite {
    use std::sync::Arc;

    use runkon_queue::{QueueError, SqliteQueueStore};

    use crate::support::{in_memory, migrated, record_newer_version};

    /// A migrated in-memory database, opened as a host does.
    fn sqlite_store() -> SqliteQueueStore {
        migrated(&in_memory())
    }

    /// A store opened on a migrated database, which a newer build then records its version
    /// in; and the result of opening that database again the checked way.
    fn sqlite_newer_schema() -> (Result<SqliteQueueStore, QueueError>, SqliteQueueStore) {
        let conn = in_memory();
        let raw = migrated(&conn);
        record_newer_version(&conn.lock().expect("connection mutex"));
        (SqliteQueueStore::open_checked(Arc::clone(&conn)), raw)
    }

    runkon_test_support::queue_store_conformance!(
        sqlite_store,
        newer_schema: sqlite_newer_schema
    );
    runkon_test_support::runner_store_conformance!(sqlite_store);

    /// Two runners on one database file, each with its own connection: the second is
    /// refused while the first is live, because both read the one runner row.
    #[test]
    fn a_second_runner_on_another_connection_is_refused() {
        use chrono::Duration;
        use runkon_queue::{RunnerClaim, RunnerInfo, RunnerStore, SchemaStore};

        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("queue.db");
        let first = SqliteQueueStore::open(&path).expect("open");
        first.migrate().expect("migrate");
        let second = SqliteQueueStore::open(&path).expect("open");
        let now = runkon_test_support::FakeClock::new().now();
        let a = RunnerInfo {
            id: "a".into(),
            label: "host-a".into(),
        };
        let b = RunnerInfo {
            id: "b".into(),
            label: "host-b".into(),
        };
        assert!(matches!(
            first.acquire_runner(&a, Duration::seconds(60), now),
            Ok(RunnerClaim::Granted(_))
        ));
        match second.acquire_runner(&b, Duration::seconds(60), now) {
            Ok(RunnerClaim::Held(record)) => assert_eq!(record.runner_id, "a"),
            other => panic!("expected the second runner to be refused: {other:?}"),
        }
    }

    /// A remembered result is in the database, so it is there when the file is opened again.
    #[test]
    fn a_remembered_result_is_kept_when_the_file_is_reopened() {
        use runkon_queue::{QueueStore, RememberedOutcome, RememberedResult, SchemaStore};

        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("queue.db");
        let result = RememberedResult {
            subject: "ticket-1".into(),
            phase: "check".into(),
            fingerprint: "v1".into(),
            outcome: RememberedOutcome::Advance {
                note: Some("read the body".into()),
            },
            run_id: Some("run-1".into()),
            recorded_at: runkon_test_support::FakeClock::new().now(),
        };
        {
            let store = SqliteQueueStore::open(&path).expect("open");
            store.migrate().expect("migrate");
            store.remember(&result).expect("remember");
        }
        let store = SqliteQueueStore::open(&path).expect("reopen");
        let stored = store.remembered("ticket-1", &"check".into());
        assert_eq!(stored.expect("remembered"), Some(result));
    }

    /// Two stores on one database file, each with its own connection: concurrent `claim`s
    /// on one item through both grant exactly one, because each runs in a
    /// `BEGIN IMMEDIATE` transaction.
    #[test]
    fn two_connections_grant_one_claim() {
        use chrono::Duration;
        use runkon_queue::{Claimant, NewItem, QueueStore, SchemaStore};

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

/// A `reposition` on one connection is seen whole or not at all from others: while one
/// store moves a block to the front and back (renumbering the queue the first time),
/// another connection's `list` only ever sees the old order or the new one, and a third's
/// fenced `update`s of a moved item apply or are stale, never fail. Each `reposition` is
/// one `BEGIN IMMEDIATE` transaction.
#[cfg(feature = "sqlite")]
#[test]
fn a_reposition_is_seen_whole_or_not_at_all_from_another_connection() {
    use runkon_queue::{ItemId, NewItem, Placement, QueueStore, SchemaStore, SqliteQueueStore};

    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("queue.db");
    let mover = SqliteQueueStore::open(&path).expect("open");
    mover.migrate().expect("migrate");
    let reader = SqliteQueueStore::open(&path).expect("open");
    let writer = SqliteQueueStore::open(&path).expect("open");
    let now = runkon_test_support::FakeClock::new().now();

    // Consecutive positions, so the first move has no room and renumbers every item.
    let ids: Vec<ItemId> = (0..6)
        .map(|_| {
            mover
                .enqueue(
                    NewItem::new(serde_json::json!({ "n": 1 }), vec!["run".into()]),
                    now,
                )
                .expect("enqueue")
                .id
        })
        .collect();
    let old = ids.clone();
    let new: Vec<ItemId> = [ids[4], ids[5], ids[0], ids[1], ids[2], ids[3]].to_vec();
    let block = [ids[4], ids[5]];
    let order = |store: &SqliteQueueStore| -> Vec<ItemId> {
        store
            .list()
            .expect("list")
            .into_iter()
            .map(|i| i.id)
            .collect()
    };

    std::thread::scope(|scope| {
        scope.spawn(|| {
            for _ in 0..25 {
                let moved = mover
                    .reposition(&block, Placement::First, now)
                    .expect("reposition first");
                assert!(moved.iter().all(|i| i.position >= 0));
                mover
                    .reposition(&block, Placement::Last, now)
                    .expect("reposition last");
            }
        });
        scope.spawn(|| {
            for _ in 0..100 {
                let seen = order(&reader);
                assert!(seen == old || seen == new, "a partial move: {seen:?}");
            }
        });
        scope.spawn(|| {
            for _ in 0..50 {
                let item = writer.get(&ids[4]).expect("get").expect("stored");
                // Applied or stale, never an error; an applied update writes the position
                // it read, so the order stays whole.
                let _ = writer.update(&item, now).expect("update");
            }
        });
    });
    assert_eq!(order(&reader), old, "the block ends where it started");
}
