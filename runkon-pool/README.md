# runkon-pool

Pools of places that runs and queue items take and give back, with leases and fencing, so one mechanism limits agent steps, simulators and merge lanes.

[![crates.io](https://img.shields.io/crates/v/runkon-pool.svg)](https://crates.io/crates/runkon-pool)
[![docs.rs](https://docs.rs/runkon-pool/badge.svg)](https://docs.rs/runkon-pool)
[![CI](https://github.com/runkon/runkon/actions/workflows/ci.yml/badge.svg)](https://github.com/runkon/runkon/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT%2FApache--2.0-blue.svg)](#license)

## What it is

- **Pools and specs.** A `PoolKey` names a pool, with an optional scope (`agent`, `simulator`, `merge:conductor-ai/release/0.34.0`). A `PoolSpec` sizes a key, or a pattern such as `merge:*` that gives every concrete key it matches its own capacity. Capacity is stored: each open records its specs as defaults (the last open wins), and `set_capacity` / `reset_capacity` set and clear an override live, so every process on one database enforces the same capacity. An override may have a time limit ("2 places for an hour"), after which every call ignores it. `status` shows each pool's size as one `PoolCapacity` (limited with the places in force, the default and the live size with its time limit; unlimited; external; or not configured), and the key or pattern that sizes the pool. `sizes` lists every stored key and pattern, also one no pool uses. A spec can make its pools unlimited (every holder gets a place at once, and the size can't be set) or external (unlimited, and holding a place is a wait for an outside source, which each `Place` reports).
- **Pool ids.** `PoolKey::id` gives a `PoolId`, a reversible id that fits in a URL path: `merge:shop/main` is `merge:shop~2Fmain`.
- **Holders and places.** A `Holder` is a workflow run at a step or a queue item in a phase. `acquire` gives it a `Place` when the pool has room and nobody ranked ahead of it is waiting, and otherwise adds it to the pool's waiters. A place has the time it was granted, a lease, a token and a generation: `renew` and `release` are fenced by both, so a holder whose place was reaped can't touch the next one. Between two pieces of work a holder calls `reacquire`: it keeps its place, now named after the new step or phase, unless the pool has more holders than its size; then it gives the place back and waits in line.
- **`PoolStore`**, the whole interface to a backend, with each method's guarantees (atomicity, fencing, grant order, idempotency, time from the caller) in its rustdoc. Waiters are granted lowest priority value first, then by waiting time, then by holder id.
- **Backends:** `InMemoryPoolStore`, and `SqlitePoolStore` behind the `sqlite` feature. `SchemaStore::migrate` creates the SQLite tables (including `runkon_pool_specs`, which holds capacities) and records the defaults; opening never migrates, and a database with a newer pool schema is refused.

The crate depends on no other runkon crate. The tables are described in neutral terms in [docs/storage/pool-tables.md](../docs/storage/pool-tables.md), for hosts writing a backend for another database. To let people list pools and change their sizes, with labels, checks and refusals, use [`runkon-ops`](../runkon-ops/).

## Install

```toml
[dependencies]
runkon-pool = "0.30.0-alpha"
```

Optional features:

- `sqlite` — `SqlitePoolStore`, a SQLite backend (bundled SQLite via `rusqlite`)
- `utoipa` — OpenAPI schemas (`utoipa::ToSchema`) for the serializable types

## Usage

```rust
use chrono::{Duration, Utc};
use runkon_pool::{Holder, InMemoryPoolStore, PoolError, PoolKey, PoolSpec, PoolStore};

fn merge_lane() -> Result<(), PoolError> {
    let store = InMemoryPoolStore::new(vec![
        PoolSpec::new("agent", 4),
        PoolSpec::new("merge:*", 1),
    ])?;
    let lane = PoolKey::scoped("merge", "my-repo/main");
    let holder = Holder::queue_item("item-1", "merge");

    match store.acquire(&lane, &holder, 0, Duration::minutes(10), Utc::now())? {
        Some(place) => {
            // ... merge, renewing the lease while it runs ...
            let _ = store.renew(&place, Duration::minutes(10), Utc::now())?;
            let _ = store.release(&place)?;
        }
        None => {
            // Waiting: the host grants it later, when `grantable(&lane, now)` names it.
        }
    }
    Ok(())
}
```

## License

Dual-licensed under either:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or http://www.apache.org/licenses/LICENSE-2.0)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or http://opensource.org/licenses/MIT)

at your option.
