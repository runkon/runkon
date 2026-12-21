//! A host that keeps its workflow runs, pools and queue in one SQLite file opens
//! runkon-flow's, runkon-pool's and runkon-queue's SQLite stores on one shared connection.
//!
//! Each store creates and versions its own tables (`runkon_flow_*`, `runkon_pool_*`,
//! `runkon_queue_*`) and runs each method in its own transaction. Nothing here relies on a
//! transaction across stores: the host orders the calls itself.
#![cfg(feature = "sqlite")]

use std::path::Path;
use std::sync::{Arc, Mutex};

use chrono::Duration;
use runkon_flow::SqliteWorkflowPersistence;
use runkon_pool::{Holder, PoolKey, PoolSpec, PoolStore, SqlitePoolStore};
use runkon_queue::{ClaimEnd, Claimant, NewItem, QueueStore, SqliteQueueStore};
use runkon_test_support::FakeClock;
use rusqlite::Connection;

// The three crates each define a trait named `SchemaStore`; call each by its own path.
use runkon_flow::traits::schema::SchemaStore as FlowSchemaStore;
use runkon_pool::SchemaStore as PoolSchemaStore;
use runkon_queue::SchemaStore as QueueSchemaStore;

fn pools() -> Vec<PoolSpec> {
    vec![PoolSpec::new("agent", 1)]
}

/// One connection to the file at `path`, as a host opens it to share between stores.
fn shared_connection(path: &Path) -> Arc<Mutex<Connection>> {
    let conn = Connection::open(path).expect("open the database");
    conn.pragma_update(None, "journal_mode", "WAL")
        .expect("set journal_mode");
    conn.pragma_update(None, "foreign_keys", true)
        .expect("set foreign_keys");
    conn.pragma_update(None, "busy_timeout", 5000)
        .expect("set busy_timeout");
    Arc::new(Mutex::new(conn))
}

fn version_tables(conn: &Arc<Mutex<Connection>>) -> Vec<String> {
    let conn = conn.lock().expect("connection mutex");
    let mut stmt = conn
        .prepare(
            "SELECT name FROM sqlite_master \
             WHERE type = 'table' AND name LIKE 'runkon_%_schema_versions' ORDER BY name",
        )
        .expect("prepare");
    let names = stmt
        .query_map([], |r| r.get::<_, String>(0))
        .expect("query")
        .collect::<Result<Vec<_>, _>>()
        .expect("read table names");
    names
}

#[test]
fn flow_pool_and_queue_stores_share_one_connection_to_one_file() {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("host.db");
    let now = FakeClock::new().now();

    let (item_id, place) = {
        let conn = shared_connection(&path);
        let flow = SqliteWorkflowPersistence::open_checked(Arc::clone(&conn))
            .expect("open the flow store");
        let pool =
            SqlitePoolStore::open_checked(Arc::clone(&conn), pools()).expect("open the pool store");
        let queue =
            SqliteQueueStore::open_checked(Arc::clone(&conn)).expect("open the queue store");

        FlowSchemaStore::migrate(&flow).expect("migrate the flow tables");
        PoolSchemaStore::migrate(&pool).expect("migrate the pool tables");
        QueueSchemaStore::migrate(&queue).expect("migrate the queue tables");

        assert!(FlowSchemaStore::schema_version(&flow)
            .expect("flow schema version")
            .is_current());
        assert!(PoolSchemaStore::schema_version(&pool)
            .expect("pool schema version")
            .is_current());
        assert!(QueueSchemaStore::schema_version(&queue)
            .expect("queue schema version")
            .is_current());
        assert_eq!(
            version_tables(&conn),
            vec![
                "runkon_flow_schema_versions",
                "runkon_pool_schema_versions",
                "runkon_queue_schema_versions",
            ]
        );
        // The three migrations create one wake counter between them.
        let wake_rows: (i64, i64) = conn
            .lock()
            .expect("connection mutex")
            .query_row("SELECT COUNT(*), MAX(count) FROM runkon_wake", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .expect("read the wake counter");
        assert_eq!(wake_rows, (1, 0));

        // Use the queue and the pool, one after the other, as a host does.
        let item = queue
            .enqueue(
                NewItem::new(serde_json::json!({ "ticket": 286 }), vec!["run".into()]),
                now,
            )
            .expect("enqueue");
        let claim = queue
            .claim(
                &item.id,
                &Claimant::agent("runner"),
                Duration::minutes(10),
                now,
            )
            .expect("claim")
            .into_granted()
            .expect("the item is free");
        let place = pool
            .acquire(
                &PoolKey::new("agent"),
                &Holder::queue_item(item.id.to_string(), "run"),
                item.position,
                Duration::minutes(10),
                now,
            )
            .expect("acquire")
            .expect("the pool has a free place");
        assert!(queue
            .end_claim(&claim, ClaimEnd::Succeeded, now)
            .expect("end_claim")
            .is_applied());
        (item.id, place)
    };

    // Everything was written to the one file: fresh stores on their own connections read it
    // back.
    let queue = SqliteQueueStore::open(&path).expect("reopen the queue store");
    let pool = SqlitePoolStore::open(&path, pools()).expect("reopen the pool store");
    let flow = SqliteWorkflowPersistence::open(&path).expect("reopen the flow store");

    let item = queue
        .get(&item_id)
        .expect("get")
        .expect("the item is stored");
    assert_eq!(item.payload, serde_json::json!({ "ticket": 286 }));
    assert_eq!(item.claim, None);
    assert_eq!(item.claim_generation, 1);

    let status = pool.status(now).expect("pool status");
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].places, vec![place]);

    assert!(FlowSchemaStore::schema_version(&flow)
        .expect("flow schema version")
        .is_current());
}
