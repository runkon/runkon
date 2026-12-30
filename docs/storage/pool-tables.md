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
| key | Text. A concrete pool key such as `agent` or `merge:conductor-ai/release/0.34.0`, never a pattern (except in `runkon_pool_specs.key`, which may also be a pattern such as `merge:*`). |
| id | Text. A ULID (26 characters) made by the crate, never by the database. |
| timestamp | A UTC time with microsecond precision, always the caller's `now` (or `now` plus a lease), or an override's `until` as the caller gave it; a backend never fills one from its own clock. It must order the same way the times do. The SQLite backend stores fixed-width text, `YYYY-MM-DDTHH:MM:SS.ffffffZ`, which sorts lexicographically in time order. |
| text | Free text. |
| integer | A 64-bit signed integer. |
| enum | Text from a fixed set of values, given per column. A backend may enforce the set (SQLite uses a `CHECK`). |

No column is nullable, except the two capacity columns and `override_until` of `runkon_pool_specs` and `lease_until` of `runkon_pool_waiters`, and no column has a default except `unlimited` and `external` of `runkon_pool_specs` (0, so a row an older build or `set_capacity` inserts is limited): the crate names every other column on insert.

## Holders

A holder is a workflow run (`holder_kind` `run`, `holder_id` its run id, `holder_part` its step), a queue item (`queue_item`, its item id, its phase) or a process outside any run (`process`, an id the host chose, its label, such as the command it runs). Its identity is `(holder_kind, holder_id)`; `holder_part` is carried but is not part of the identity, so a holder has at most one place and at most one waiter row per pool.

## `runkon_pool_places`

One row per place taken.

| Column | Type | Meaning |
|---|---|---|
| `pool` | key | The pool. |
| `holder_kind` | enum | `run`, `queue_item` or `process` (`process` from version 6). |
| `holder_id` | text | The run id, queue item id or process id. |
| `holder_part` | text | The step or phase that uses the place, or a process's label: the one that took it, until `reacquire` keeps the place for another. Not part of the key. |
| `token` | id | Made on every grant. Fences `renew` and `release`. |
| `generation` | integer | One more than the highest generation among the pool's places at the grant, or 1 in an empty pool. Fences `renew` and `release` with the token. |
| `lease_until` | timestamp | The lease holds until this time, inclusive. Set to `now + lease` by `acquire`, `reinstate`, a `reacquire` that grants a place, `renew` and `transfer`. |
| `granted_at` | timestamp | The `now` of the `acquire`, `reacquire`, `reinstate` or `transfer` that granted the place; a renewal keeps it, and so does a `reinstate` or `reacquire` of a place still held. Returned as `Place::granted_at`. Informational: nothing is decided by it. |

Primary key: `(pool, holder_kind, holder_id)`.

Index: `lease_until`, for `reap_expired`, which finds the places in every pool whose `lease_until` is before `now`.

**Capacity.** `acquire` adds a row only while the pool holds fewer than `capacity`, enforced inside the call rather than by the schema: in one atomic step (`BEGIN IMMEDIATE` on SQLite; a serializable transaction or a lock on another database) `acquire` reads the pool's capacity from `runkon_pool_specs`, counts the pool's rows, ranks the holder among the waiters and inserts its row only when a place is free and fewer than that many waiters rank ahead of it. Rows whose lease ran out still count until `reap_expired` removes them. Capacity must be read in the same atomic step as the count, so a change made by another process is enforced at once; `join` and `set_priority` read it the same way, in their own atomic writing step. `grantable`, `status` and `sizes` only read: they read capacity in the same snapshot as the rows, which needs no write lock (a deferred transaction on SQLite; a repeatable-read, read-only transaction on another database). Lowering capacity below the count deletes no row by itself: holders keep their places and new holders wait. `reacquire`, which a holder calls before its next piece of work, reads the capacity and counts the rows in one atomic writing step like `acquire`. When the holder has a row and the count is at most the capacity, it sets `holder_part` and changes nothing else. When the count is above the capacity, it deletes the holder's row and adds its waiter row in the same step, so of several holders that ask at once only as many lose their row as are over the capacity. When the holder has no row, it does what `acquire` does. `reinstate` may also take a pool over its capacity, so a schema must not enforce the limit: in one atomic step it checks that the pool is known, sets `lease_until` on the holder's row if it has one (keeping `token`, `generation`, `holder_part` and `granted_at`) or else inserts a row whatever the count and the waiters, and deletes the holder's waiter row.

## `runkon_pool_waiters`

One row per holder waiting for a place.

| Column | Type | Meaning |
|---|---|---|
| `pool` | key | The pool. |
| `holder_kind` | enum | `run`, `queue_item` or `process` (`process` from version 6). |
| `holder_id` | text | The run id, queue item id or process id. |
| `holder_part` | text | The step or phase that asked, or a process's label. |
| `priority` | integer | Lower values are granted first (the queue passes an item's position). Changed only by `set_priority`, which the queue runner calls each poll to keep it equal to the item's current position after the queue is reordered; `waiting_since` never changes. |
| `waiting_since` | timestamp | The `now` of the `acquire`, `join` or `reacquire` that added the row. A repeated call keeps the row as it is. |
| `lease_until` | timestamp, nullable | Null for runs and queue items. A process waiter's lease: `now + lease` from the `join`, `acquire` or `reacquire` that added the row, moved on by each repeated one and by `renew_wait`, which change nothing else in the row. `reap_expired` removes the row once `now` is past it. Added in version 6. |

Primary key: `(pool, holder_kind, holder_id)`.

Index: `(pool, priority, waiting_since)`, for grant order. Waiters are granted by `priority`, then `waiting_since`, then `holder_id`, then `holder_kind`, so the order is total; `acquire`, `grantable` and `status` all use it.

A row is removed when its holder is granted a place or calls `cancel_wait`, and a process's row when `reap_expired` runs after its `lease_until`: in the same atomic step as the expired places, it deletes every row whose `lease_until` is before `now`, and never a row whose `lease_until` is null.

## `runkon_pool_specs`

One row per key or pattern with a stored capacity: a default, an override, or both.

| Column | Type | Meaning |
|---|---|---|
| `key` | text | A concrete key (`agent`) or a pattern ending in `*` (`merge:*`), which sizes each concrete key it matches on its own. Primary key. |
| `default_capacity` | integer, nullable | The default: the capacity in the specs of the latest open (or `migrate`) that listed this key. Null when only an override was set. Between 0 and 4294967295 (a `u32`). |
| `override_capacity` | integer, nullable | The override written by `set_capacity`, or null when there is none. Between 0 and 4294967295. |
| `override_until` | timestamp, nullable | When the override stops counting, truncated to whole microseconds, or null for no time limit. Means nothing when `override_capacity` is null. Added in version 3. |
| `unlimited` | integer, 0 or 1 | 1 when the pools the row sizes have no limit: every `acquire` is granted at once and nobody waits. `default_capacity` is then 0 (an older build wrote whatever the spec gave) and means nothing, and the row has no override. Default 0. Added in version 5. |
| `external` | integer, 0 or 1 | 1 when the pools the row sizes are external: holding a place is a wait for an outside source. A row with `external` 1 has `unlimited` 1 too. Default 0. Added in version 5. |

Every row has at least one of the two capacities (a `CHECK` in SQLite). These two, `override_until` and `runkon_pool_waiters.lease_until` are the only nullable columns in the pool tables.

**Writing defaults.** Opening a store and `migrate` record the specs they were given as defaults, an upsert per spec that sets `default_capacity`, `unlimited` and `external`, and never touches `override_capacity` or `override_until` except to set both to null on a row it records as unlimited: the last open wins. An open with no specs records nothing and takes no write lock, so a process that only reads the pools can open the store that way. A row whose key a later open no longer lists is kept, with its default still in force. Opening a store records defaults only when this table exists; it never creates it. On a database not yet migrated to version 2, the store sizes pools by the specs it was opened with.

**Writing overrides.** `set_capacity` upserts `override_capacity` and `override_until` together (inserting a row with a null default for a key with none), so a call with no `until` sets `override_until` to null. It refuses an `until` that isn't after `now`, or is past the year 9999, before it writes, and so do it and `reset_capacity` (with `PoolError::Unlimited`) for a key whose own row is unlimited, or a concrete key whose sizing row (below) is unlimited. `reset_capacity` sets both back to null, and deletes the row when its default is null. It returns whether the override counted at its `now`, read in the same atomic step, and removes one past its time limit all the same.

**The override counts** at the caller's `now` (truncated to microseconds) when `override_capacity` is not null and `override_until` is null or after `now`. At exactly `override_until` it no longer does. Nothing needs to clear an expired override: every method works this out from the stored value, and `grantable`, `status` and `sizes` must not write.

**The capacity in force** for a key or pattern is unlimited when `unlimited` is 1, else `override_capacity` when it counts, else `default_capacity`. A row with neither in force is passed over, as if it weren't there. A concrete pool is sized by its exact key's row, else by the row of the longest pattern whose prefix (the key without its `*`) the pool's key starts with. A pool no row matches is unknown (`PoolError::UnknownPool`); a pattern key is never a concrete pool. An exact key's row wins whatever the two rows hold, also when it has only a default and the pattern's has an override. `status` lists every exact key whose row has a capacity in force, and every pool with places or waiters, with the capacity in force, the `key` of the row that sizes it (`sized_by`), and that row's default, override and time limit, the last two only while the override counts. For an unlimited row it reports a size of kind unlimited (or external), with no places, default or override, and for a pool no row matches a size of kind not configured. The rows are read into that size in one place, `Entry::from_row` in `runkon-pool/src/spec.rs`, and the table's form doesn't change with it. Every place a method returns has `external` set from its pool's sizing row in the same atomic step; the place rows don't store it.

**`sizes`** returns every row with a capacity in force, exact keys and patterns alike, ordered by `key`: the key, the capacity in force, the default, and the override with its time limit while it counts. It leaves out a row with neither in force, and doesn't say which pools are in use. It reads the whole table in one snapshot, so it never mixes two committed states.

## `runkon_wake`

The database's wake counter: a count that only goes up, one per database whichever crates' tables it holds. A process waiting for something to start (the queue runner) reads it a few times a second and polls when it changed.

| Column | Type | Meaning |
|---|---|---|
| `id` | integer | Primary key. Always 1: the table has one row. |
| `count` | integer | Raised by one in the same transaction as each write that can let something start, and only when that write changed a row. Starts at 0. |

A pool store raises it when `release` deletes a place, when `reap_expired` deletes any place or waiter row, on every `set_capacity`, and when `reset_capacity` clears an override in force. `acquire`, `reacquire`, `reinstate`, `renew`, `join`, `renew_wait`, `transfer`, `cancel_wait` and `set_priority` don't. The queue and workflow stores raise it for their own events (see `storage/queue-tables.md` and `storage/workflow-tables.md`), and a host that writes these tables itself raises it in its own transaction. A reader reads it in a transaction that takes no write lock. A database without the table reads as 0, and a write there raises nothing. The pool, queue and workflow migrations each create the table with its row, if missing, so it exists once.

## `runkon_pool_schema_versions`

One row per schema migration applied to the store.

| Column | Type | Meaning |
|---|---|---|
| `version` | integer | Primary key. |
| `description` | text | |
| `applied_at` | timestamp | Written by the crate from the wall clock when the migration is recorded. Informational: no contract compares it. |

| Version | Description | Adds |
|---|---|---|
| 1 | pool tables | `runkon_pool_places`, `runkon_pool_waiters`, `runkon_pool_schema_versions` |
| 2 | pool capacities | `runkon_pool_specs`, seeded with the migrating store's specs as defaults |
| 3 | capacity time limits | the column `runkon_pool_specs.override_until`, null in existing rows, so their overrides have no time limit |
| 4 | the wake counter | `runkon_wake`, with its one row at 0, unless the queue or workflow migration created it already |
| 5 | unlimited and external pools | the columns `runkon_pool_specs.unlimited` and `runkon_pool_specs.external`, 0 in existing rows, so every pool stays limited until an open records it otherwise |
| 6 | process holders and waiter leases | `process` among the values of `holder_kind` in `runkon_pool_places` and `runkon_pool_waiters`, and the column `runkon_pool_waiters.lease_until`, null in existing rows. SQLite can't change a `CHECK` in place, so it rebuilds both tables: a new table, every row copied, the old one dropped, the new one renamed and its index made again, all in `migrate`'s transaction |

**Databases not yet migrated.** Opening never changes the schema, so a store must still read an older one. On version 2 it reads `override_until` as null; on version 1, with no `runkon_pool_specs`, it sizes pools by the specs it was opened with. `set_capacity` and `reset_capacity` fail on both until `migrate` has run. On versions 2 to 4 it reads `unlimited` and `external` as 0, and an open records only the defaults, so every pool is limited there, an unlimited or external spec included, until `migrate` runs. On versions 1 to 5 it reads every waiter's `lease_until` as null, `reap_expired` removes no waiter, and every call with a process holder fails with a clear error naming `migrate`; runs and queue items work as before. A process on an older build that opened the database before the migration keeps running: it ignores `override_until`, and its `set_capacity` leaves an old value there. A build older than version 6 refuses a version 6 database, so it never reads a `process` row. So upgrade every process that opens the database before migrating.

The store's pool schema version is the highest `version`. This build expects `runkon_pool::POOL_SCHEMA_VERSION`. `SchemaStore::schema_version` reports both, with no stored version when the table is missing. Opening a store refuses a stored version newer than the build's, and never migrates. `SchemaStore::migrate` is explicit, run by the host at startup, and idempotent. A backend with no persisted schema (the in-memory store) reports the expected version as stored, and its `migrate` does nothing.

These tables are versioned apart from runkon-flow's (`runkon_flow_schema_versions`), so the two crates migrate independently. No pool store method joins a transaction of another store.
