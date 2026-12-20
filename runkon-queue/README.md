# runkon-queue

A queue of work items that move through host-defined phases, one workflow run per phase, with parking, retry options, `after` holds, fenced claims and waits: the milestone queue as a library, with no host types.

[![crates.io](https://img.shields.io/crates/v/runkon-queue.svg)](https://crates.io/crates/runkon-queue)
[![docs.rs](https://docs.rs/runkon-queue/badge.svg)](https://docs.rs/runkon-queue)
[![CI](https://github.com/runkon/runkon/actions/workflows/ci.yml/badge.svg)](https://github.com/runkon/runkon/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT%2FApache--2.0-blue.svg)](#license)

## What it is

- **Items.** A `QueueItem<P>` carries the host's data `P` (stored as JSON), its position (its order, and its priority in pools), its own phase plan, its phase state, what it depends on, an optional `after` hold, a park when a person must act, and its claim and attempts. `reposition` moves a block of items before or after another, or to the front or the end, in one atomic step, and `enqueue_at` places a batch of new items the same way. `Placement::BeforeUnstarted` puts them ahead of every item that hasn't started, and leaves the started ones ahead of that point where they are.
- **Unique keys.** An item may carry a key for the work it stands for (`with_unique_key`). At most one item that isn't done has a given key: enqueuing another stores nothing and returns the one that has it.
- **Removing.** `remove_unchanged` removes several items in one atomic step, or none when any of them changed since the host read it, is gone or is claimed, and says which and why. `remove` removes one item whatever its state.
- **Phases.** The host defines `Phases`, each with a workflow and the pool its start needs (for example `check` in the `check` pool, `run` in `agent`, `finish` in `merge:<repo>/<base>`). An item may skip the optional ones. An item goes pending → each phase (waiting, running, gated, done) → done, or is parked. The transition methods take the caller's time, refuse illegal moves and return `queue.*` events.
- **Parking.** A typed `ParkReason` and `RetryOption`s with the recommended one first: resume from a step, run the phase again, start over, close as done. A being-fixed mark says someone is fixing the cause until it runs out.
- **Remembered phases.** A phase marked `remembered()` has its completed run's ending (advance, with an optional note for people, or park for a person) stored by the host's subject and fingerprint. The host can let an item go on without storing the ending, when the run gave no answer worth keeping. The same input reuses a stored ending with no run, and an item parked on it goes back to the phase when the input changes. A person's retry always runs the phase. A host that lists its queue reads the stored endings of many subjects in one call (`QueueStore::remembered_many`).
- **Places at gates.** An item keeps its pool place for the whole phase, unless the phase runs agents or is marked `yielding_at_gates()`: then it gives the place back while its run waits at a gate for a person, and the answered run waits for a place again, ahead of the items still to start. The host can exempt an item (`keeps_place_at_gates`).
- **`after` holds.** An item waits until another item is done. The hold ends with a reason when the other item fails, leaves or needs a person, and the waiting item's park keeps a copy of the other item's own park reason.
- **Claims.** One claimant per item, with a lease and fencing. A failed or expired claim counts as an attempt; at the item's cap (1 by default) the item goes to a person with the attempts, their runs and why each ended. An agent's claim goes through the host's admission check.
- **Waits.** `wait_for` says what an item waits for, in this order: a person, a blocker, its `after` hold, the runner's pause, the host's hold on its start, a pool place (with its place in line), a stopped runner, the usage hold. The host's hold on a start, with its reason, is in the runner's record (`RunnerRecord::start_holds_at`), so a process without the runner can show it.
- **`QueueHost`**, what the queue asks of the host: what an item is, each phase's workflow and inputs, the pool an item takes its place in for a phase (`pool`, such as one merge at a time per repository and branch), whether an item keeps that place at gates (`keeps_place_at_gates`), blocker lookups, whether one item may start now (`may_start`), admission for pools that run agents, notifications, setup before a run, and what to do when a phase's run ends (`run_ended`: advance, park, fail or wait for the run to come back) or is missing (`run_missing`) or can't be started (`start_failed`: try again, fail, park or skip the phase), and, for remembered phases, what the item works on (`subject`) and a fingerprint of its input (`fingerprint`).

The crate depends on `runkon-flow` (for gate waits) and `runkon-pool` (for pool keys and lines).

## Storage

`QueueStore`, with `SchemaStore`, is the whole interface to a backend. The backend contract (atomicity, fencing by revision and by claim token and generation, ordering, idempotent writes, time from the caller, ULID ids, JSON payloads) is in the `runkon_queue::store` module docs and each method's rustdoc. `InMemoryQueueStore` implements it, and so does `SqliteQueueStore` behind the `sqlite` feature. `runkon_test_support::queue_store_conformance!(make_store)` checks a backend against the contract; `runkon-test-support` is not published to crates.io, so add it as a git dev-dependency.

`SqliteQueueStore` keeps the queue in tables prefixed `runkon_queue_` (`QUEUE_SCHEMA_DDL`). Open it with `SqliteQueueStore::open(path)`, or with `SqliteQueueStore::open_checked(conn)` on an `Arc<Mutex<rusqlite::Connection>>` the host shares with runkon-flow's and runkon-pool's SQLite stores in one file. Opening refuses a newer queue schema and never migrates; call `SchemaStore::migrate` at startup, which is idempotent. [docs/storage/queue-tables.md](../docs/storage/queue-tables.md) describes the tables in neutral terms, for a backend on another database.

## Install

```toml
[dependencies]
runkon-queue = "0.20.0-alpha"
```

Optional features:

- `sqlite` — `SqliteQueueStore`, a SQLite backend (bundled SQLite via `rusqlite`)
- `utoipa` — OpenAPI schemas (`utoipa::ToSchema`) for the serializable types

## Usage

```rust
use chrono::{Duration, Utc};
use runkon_queue::{
    ClaimEnd, Claimant, InMemoryQueueStore, NewItem, PhaseDef, Phases, QueueError, QueueStore,
};

fn run_one() -> Result<(), QueueError> {
    let phases = Phases::new(vec![
        PhaseDef::new("check", "check-ticket", "check").optional(),
        PhaseDef::new("run", "ticket-to-pr", "agent").running_agents(),
        PhaseDef::new("finish", "verify-and-merge", "merge:my-repo/main"),
    ])?;
    let store = InMemoryQueueStore::new();
    let now = Utc::now();
    let item = store.enqueue(
        NewItem::new(serde_json::json!({ "ticket": 42 }), phases.plan(&["check".into()])?),
        now,
    )?;

    if let Some(claim) = store
        .claim(&item.id, &Claimant::agent("runner-1"), Duration::minutes(10), now)?
        .into_granted()
    {
        // ... start the phase's run, attach it, renew the lease while it runs ...
        let _ = store.attach_run(&claim, "run-1", Utc::now())?;
        let _ = store.end_claim(&claim, ClaimEnd::Succeeded, Utc::now())?;
    }
    Ok(())
}
```

## License

Dual-licensed under either:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or http://www.apache.org/licenses/LICENSE-2.0)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or http://opensource.org/licenses/MIT)

at your option.
