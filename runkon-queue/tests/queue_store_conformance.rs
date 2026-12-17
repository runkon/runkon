//! The queue store conformance suite (`runkon_test_support::queue_store_conformance!`) run
//! against every backend: the backend contract in `runkon_queue::store`.

mod in_memory {
    use runkon_queue::InMemoryQueueStore;

    runkon_test_support::queue_store_conformance!(InMemoryQueueStore::new);
}
