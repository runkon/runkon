//! The conformance suite run against the in-memory store, so that its tests exist in the
//! crate that defines them and `cargo nextest -p runkon-test-support` can select them.
//! `runkon-flow/tests/store_conformance.rs` runs it against every backend.

use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;

runkon_test_support::flow_store_conformance!(InMemoryWorkflowPersistence::new());
