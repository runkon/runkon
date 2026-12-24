//! What the host tests (`host_options.rs`, `host_queue.rs`) share: the payload, the stores on
//! each backend and the helpers to run a case on every store. Each test file keeps its own
//! host, which is what it tests.

#![allow(dead_code)] // Each test file uses part of it.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_ops::{OpError, OpsHost, QueueOps, Refusal};
use runkon_pool::{InMemoryPoolStore, PoolSpec, PoolStore, SqlitePoolStore};
use runkon_queue::{
    InMemoryQueueStore, Phases, QueueStore, RunnerStore, RunnerStores, SqliteQueueStore,
};
use runkon_test_support::FakeClock;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Ticket {
    pub number: u32,
}

/// The stores of one backend, and the host the tests' operations use.
pub struct Setup<H> {
    pub queue: Arc<dyn QueueStore>,
    pub runner: Arc<dyn RunnerStore>,
    pub pools: Arc<dyn PoolStore>,
    pub runs: Arc<InMemoryWorkflowPersistence>,
    pub host: H,
    _dir: Option<tempfile::TempDir>,
}

/// Opens a case's stores.
pub type Open<H> = fn() -> Setup<H>;

impl<H> Setup<H> {
    pub fn in_memory(host: H, specs: Vec<PoolSpec>) -> Self {
        let queue = Arc::new(InMemoryQueueStore::new());
        Setup {
            queue: queue.clone(),
            runner: queue,
            pools: Arc::new(InMemoryPoolStore::new(specs).expect("valid specs")),
            runs: Arc::new(InMemoryWorkflowPersistence::new()),
            host,
            _dir: None,
        }
    }

    pub fn sqlite(host: H, specs: Vec<PoolSpec>) -> Self {
        use runkon_pool::SchemaStore as _;
        use runkon_queue::SchemaStore as _;

        let dir = tempfile::tempdir().expect("a temporary directory");
        // Each store on a connection as its `open` makes it, whose SQL the query plan check
        // records.
        let file = |name: &str| runkon_test_support::sql::file_shared(&dir.path().join(name));
        let queue = SqliteQueueStore::open_checked(file("queue.db")).expect("open");
        queue.migrate().expect("migrate");
        let pools = SqlitePoolStore::open_checked(file("pools.db"), specs).expect("open");
        pools.migrate().expect("migrate");
        let queue = Arc::new(queue);
        Setup {
            queue: queue.clone(),
            runner: queue,
            pools: Arc::new(pools),
            runs: Arc::new(InMemoryWorkflowPersistence::new()),
            host,
            _dir: Some(dir),
        }
    }
}

impl<H: OpsHost<Ticket> + Clone> Setup<H> {
    /// The queue operations over these stores, with `phases`.
    pub fn ops_with(&self, phases: Phases) -> QueueOps<Ticket, H> {
        let stores = RunnerStores {
            queue: Arc::clone(&self.queue),
            runner: Arc::clone(&self.runner),
            pools: Arc::clone(&self.pools),
            runs: self.runs.clone(),
        };
        QueueOps::new(stores, phases, self.host.clone())
    }
}

pub fn now() -> DateTime<Utc> {
    FakeClock::new().now()
}

/// The refusal of `result`, which must be one.
#[track_caller]
pub fn refusal<T: std::fmt::Debug>(result: Result<T, OpError>) -> Refusal {
    match result {
        Err(OpError::Refused(refusal)) => refusal,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// Runs each case on every store: the file's `in_memory` and `sqlite` open them.
macro_rules! on_every_store {
    ($($case:ident),* $(,)?) => {
        mod in_memory {
            $(#[test] fn $case() { super::$case(super::in_memory); })*
        }
        mod sqlite {
            $(#[test] fn $case() { super::$case(super::sqlite); })*
        }
    };
}
