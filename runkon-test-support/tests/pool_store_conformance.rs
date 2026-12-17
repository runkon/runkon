//! The pool conformance suite run against the in-memory store, so that its tests exist in
//! the crate that defines them and `cargo nextest -p runkon-test-support` can select them.
//! `runkon-pool/tests/pool_store_conformance.rs` runs it against every backend.

use runkon_pool::{InMemoryPoolStore, PoolSpec};

fn store(specs: Vec<PoolSpec>) -> InMemoryPoolStore {
    InMemoryPoolStore::new(specs).expect("valid specs")
}

runkon_test_support::pool_store_conformance!(store);
