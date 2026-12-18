# runkon-pool pool tables

This describes the data a runkon-pool store keeps, without any one database's syntax. A backend for another database (Postgres, a hosted store) writes its own schema from this page, implements `runkon_pool::PoolStore` and `runkon_pool::SchemaStore`, and is done when `runkon_test_support::pool_store_conformance!` passes against it. The SQLite backend's DDL (`POOL_SCHEMA_DDL` in `runkon-pool/src/sqlite.rs`, behind the `sqlite` feature) is one rendering of these tables.

`runkon-test-support` is not published to crates.io. To run the suite, depend on it from the runkon repository, at the tag of the runkon-pool release you use, along with the `chrono` and `ulid` crates that the macro's expansion names:

```toml
[dev-dependencies]
runkon-test-support = { git = "https://github.com/runkon/runkon", tag = "runkon-pool-v<version>" }
chrono = "0.4"
ulid = "1"
```

The guarantees every backend gives (atomic methods, fencing by token and generation, grant order, idempotent calls, times from the caller, crate-made tokens) are in the *Backend contract* section of `runkon_pool::store`.

## Logical types

| Type | Meaning |
|---|---|
| key | Text. A concrete pool key such as `agent` or `merge:conductor-ai/release/0.34.0`, never a pattern. |
| id | Text. A ULID (26 characters) made by the crate, never by the database. |
| timestamp | A UTC time with microsecond precision, always the caller's `now` (or `now` plus a lease); a backend never fills one from its own clock. It must order the same way the times do. The SQLite backend stores fixed-width text, `YYYY-MM-DDTHH:MM:SS.ffffffZ`, which sorts lexicographically in time order. |
| text | Free text. |
| integer | A 64-bit signed integer. |
| enum | Text from a fixed set of values, given per column. A backend may enforce the set (SQLite uses a `CHECK`). |

No column is nullable, and no column has a default: the crate names every column on insert.

## Holders

A holder is a workflow run (`holder_kind` `run`, `holder_id` its run id, `holder_part` its step) or a queue item (`queue_item`, its item id, its phase). Its identity is `(holder_kind, holder_id)`; `holder_part` is carried but is not part of the identity, so a holder has at most one place and at most one waiter row per pool.

## `runkon_pool_places`

One row per place taken.

| Column | Type | Meaning |
|---|---|---|
| `pool` | key | The pool. |
| `holder_kind` | enum | `run` or `queue_item`. |
| `holder_id` | text | The run id or queue item id. |
| `holder_part` | text | The step or phase that took the place. |
| `token` | id | Made on every grant. Fences `renew` and `release`. |
| `generation` | integer | One more than the highest generation among the pool's places at the grant, or 1 in an empty pool. Fences `renew` and `release` with the token. |
| `lease_until` | timestamp | The lease holds until this time, inclusive. Set to `now + lease` by `acquire` and `renew`. |
| `granted_at` | timestamp | The `now` of the `acquire` that granted the place. Informational. |

Primary key: `(pool, holder_kind, holder_id)`.

Index: `lease_until`, for `reap_expired`, which finds the places in every pool whose `lease_until` is before `now`.

**Capacity.** A pool holds at most `capacity` rows, enforced inside `acquire` rather than by the schema: in one atomic step (`BEGIN IMMEDIATE` on SQLite; a serializable transaction or a lock on another database) `acquire` counts the pool's rows, ranks the holder among the waiters and inserts its row only when a place is free and fewer than that many waiters rank ahead of it. Rows whose lease ran out still count until `reap_expired` removes them.

**Capacity isn't stored.** It comes from the `PoolSpec`s a host passes when it opens the store: an exact key's spec, else the longest matching pattern (`merge:*` gives each `merge:…` key its own capacity). Changing the specs needs no migration.

## `runkon_pool_waiters`

One row per holder waiting for a place.

| Column | Type | Meaning |
|---|---|---|
| `pool` | key | The pool. |
| `holder_kind` | enum | `run` or `queue_item`. |
| `holder_id` | text | The run id or queue item id. |
| `holder_part` | text | The step or phase that asked. |
| `priority` | integer | Lower values are granted first (the queue passes an item's position). Changed only by `set_priority`, which the queue runner calls each poll to keep it equal to the item's current position after the queue is reordered; `waiting_since` never changes. |
| `waiting_since` | timestamp | The `now` of the `acquire` that first added the row. A repeated `acquire` keeps the row as it is. |

Primary key: `(pool, holder_kind, holder_id)`.

Index: `(pool, priority, waiting_since)`, for grant order. Waiters are granted by `priority`, then `waiting_since`, then `holder_id`, then `holder_kind`, so the order is total; `acquire`, `grantable` and `status` all use it.

A row is removed when its holder is granted a place or calls `cancel_wait`.

## `runkon_pool_schema_versions`

One row per schema migration applied to the store.

| Column | Type | Meaning |
|---|---|---|
| `version` | integer | Primary key. |
| `description` | text | |
| `applied_at` | timestamp | Written by the crate from the wall clock when the migration is recorded. Informational: no contract compares it. |

The store's pool schema version is the highest `version`. This build expects `runkon_pool::POOL_SCHEMA_VERSION`. `SchemaStore::schema_version` reports both, with no stored version when the table is missing. Opening a store refuses a stored version newer than the build's, and never migrates. `SchemaStore::migrate` is explicit, run by the host at startup, and idempotent. A backend with no persisted schema (the in-memory store) reports the expected version as stored, and its `migrate` does nothing.

These tables are versioned apart from runkon-flow's (`runkon_flow_schema_versions`), so the two crates migrate independently. No pool store method joins a transaction of another store.
