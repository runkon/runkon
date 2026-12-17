//! The queue conformance suite run against the in-memory store, so that its tests exist in
//! the crate that defines them and `cargo nextest -p runkon-test-support` can select them.
//! `runkon-queue/tests/queue_store_conformance.rs` runs it against every backend.

use runkon_queue::InMemoryQueueStore;

runkon_test_support::queue_store_conformance!(InMemoryQueueStore::new);
