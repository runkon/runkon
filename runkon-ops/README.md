# runkon-ops

What people do with runkon from a CLI, a terminal UI or a web app, as functions with a typed request, result and refusal. It covers the pools (list them, set and reset their sizes), the queue (list its items, each with what it waits for, and change it: add, move, remove, retry, hold, pause, stop) and the workflow runs (list and read them, cancel and resume them, answer their gates, and list what needs a person), and finds out when they changed.

[![crates.io](https://img.shields.io/crates/v/runkon-ops.svg)](https://crates.io/crates/runkon-ops)
[![docs.rs](https://docs.rs/runkon-ops/badge.svg)](https://docs.rs/runkon-ops)
[![CI](https://github.com/runkon/runkon/actions/workflows/ci.yml/badge.svg)](https://github.com/runkon/runkon/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT%2FApache--2.0-blue.svg)](#license)

## What it is

`PoolOps` works over any [`runkon-pool`](../runkon-pool/) store, from any process: no runner has to be live.

| Operation | What it returns | Refusals |
|---|---|---|
| `list(now)` | every pool in use, and every configured key and pattern, each once | none |
| `get(pool, now)` | one pool or pattern, also an idle one | `unknown_pool`, `invalid_pool_id` |
| `set_capacity(pool, request, now)` | the pool or pattern, then the pools in use that it sizes, after the change | `unknown_pool`, `invalid_pool_id`, `invalid_until`, `capacity_too_large` |
| `reset_capacity(pool, now)` | the same, and whether there was an override | `unknown_pool`, `invalid_pool_id` |

- **`pool` is a pool's id**, the text of a `runkon_pool::PoolId`. Every view has the `id` to pass back.
- **Views.** A `PoolView` has its `size` (a `runkon_pool::PoolCapacity`: limited with the places in force, the default and the size set live with when it ends; unlimited; external; or not configured), the key or pattern the size comes from (`sized_by`), whether it is a pattern, and the holders and waiters, each with a label and since when. Its JSON also has the older `capacity`, `unlimited`, `external`, `default_capacity`, `override_capacity` and `override_until`, with the values they always had, deprecated in the schema; a later release removes them. A client must accept a `size.kind` it doesn't know and show such a pool without a size.
- **Labels** come from the host through `with_labels`. Without one, a holder is shown by its kind and id, such as `run 01J…`. The hook runs for every row, so it must not use the network.
- **Refusals.** `OpError::Refused` means nothing changed and the caller can act on it. Its `Refusal` has a stable `code`, a message for a person and the ids involved. `code.kind()` says whether something isn't there, the state doesn't allow it, or the request can't be right. `OpError::Failed` is a store or host error.
- **Typos.** A pool that is neither configured nor in use is refused as `unknown_pool`, so a typo doesn't create one. A name that a pattern covers is accepted: giving `merge:mian` a size of its own works while `merge:*` is configured, and that size stays until it is reset.
- **Lowering a size takes no place back at once.** The result shows more holders than places until they leave, and a run over the size gives its place up at its next step. 0 holds the pool. `with_max_capacity` sets an upper limit; there is none by default.
- **Several steps.** The check that a pool is known and the write are separate steps in the store. At worst, a size is set for a pool that was just forgotten.

### The queue

`QueueOps` reads a runner's stores (`runkon_queue::RunnerStores`) from any process, with no runner in it.

| Operation | What it returns | Refusals |
|---|---|---|
| `list(filter, now)` | a `QueueView`: the runner, whether the queue is `busy`, the pause while it holds, and the open items (`ItemFilter::Open`) or all of them (`All`), in queue order | none |
| `get(item, now)` | one item's `ItemView`, open or done | `item_not_found`, `invalid_item_id` |

- **What each item waits for.** An `ItemView` has runkon's fields (phase, dependencies, `after` hold, park, claim, attempts), a `wait` and the host's `detail`. The wait is `runkon_queue::wait_for`'s answer, from facts gathered here: the item's open blockers, its `after` hold, the runner's pause, the host's hold on its start, its place in its pool's line, the runner, and a usage hold. A host writes none of that.
- **The host's part is `OpsHost`**, apart from its `QueueHost`, which only the runner's process has. Only `item` must be written: a label, a link and the host's own detail, whose type the host chooses. `blocker` resolves a dependency outside the queue (by default it can't tell, so it blocks, shown by its kind and id), and `pool` the pool of a phase (by default the phase's own). Each is called for every row, so it must read local data only, never the network.
- **The pool of an item's next phase** is the one the runner put it in, as a holder or a waiter. For an item not in a pool yet, it is `OpsHost::pool`'s answer. A host whose `QueueHost::pool` answers otherwise gives the same answer there.
- **With no runner live**, an item that could start waits for `RunnerStopped`: its place in a pool's line doesn't count, since nothing would start it.
- **The cost of a call is fixed.** `list` reads the items once, the pools once and the runner once (and the pause when no runner ever started), plus the active runs once for `busy`, however many items there are. Only a run that ended before the runner noticed is read on its own.
- **No claim token** is shown, nor a lease's generation.
- An item whose data isn't the host's type fails the whole call, as a store error does.

### Changing the queue

`QueueOps` also changes the queue, from any process. Each result has the changed item or items as an `ItemView`, and `runner_live`: with no runner live, the change is stored but nothing acts on it until one starts.

| Operation | What it does | Refusals, apart from `invalid_item_id`, `item_not_found` and the host's |
|---|---|---|
| `add(requests, place, now)` | adds the host's items as one block at `place`; a request whose item is queued already returns that item, `already_queued` | `anchor_not_found`, `invalid_placement` |
| `move_items(items, place, now)` | moves the items, as one block, to `place` | `anchor_not_found`, `invalid_placement` |
| `remove(items, now)` | removes the items, all or none | `item_in_flight`, `changed_meanwhile` |
| `retry(item, option, now)` | retries a parked item with one of its park's options, by default the first | `item_not_parked`, `option_not_offered`, `changed_meanwhile` |
| `set_after(item, request, now)` | holds the item until `request.other` is done; a parked item is retried with `request.option` then. With `request.phase`, the item runs its earlier phases and waits only before that one (a parked item is retried now and keeps a plain hold on it); with `request.accept_done`, an `other` already done is accepted and the hold released at the runner's next poll | `item_done`, `invalid_after`, `item_not_parked`, `option_not_offered`, `changed_meanwhile` |
| `release_after(item, now)` | ends the item's `after` hold | `item_parked`, `item_done`, `no_after_hold`, `changed_meanwhile` |
| `mark_being_fixed(item, request, by, now)` | marks a parked item as being fixed by `by`, until a time | `item_not_parked`, `invalid_until`, `changed_meanwhile` |
| `clear_being_fixed(item, now)` | clears the mark, and says whether there was one | `item_not_parked`, `changed_meanwhile` |
| `pause(request, now)` | pauses the queue: no item starts, apart from what `allow` lets go on | `invalid_pause` |
| `resume(now)` | lifts the pause, and returns it if one held | none |
| `stop_runner(now)` | asks the live runner to stop after its current poll | none |
| `cancel_stop(now)` | withdraws a stop the runner hasn't been told of yet | `stop_already_delivered` |
| `drop_holds(now)` | drops the host's holds on starts, until the runner's next heartbeat sets them again | none |

- **Adding is the host's.** `OpsHost::AddRequest` is what a caller sends, and `new_item` makes the item from it, with a unique key so the same work isn't queued twice. A host that adds nothing here writes `type AddRequest = NoAdd;`, which no request can be, and keeps the default `new_item`.
- **The host may say no.** `OpsHost::may(item, action)` is asked before each change of an item, with the `ItemAction`, after runkon's own checks. It refuses with its own `Refusal`, such as `not_allowed`; by default it allows everything.
- **The host's own edit goes in the same write.** `OpsHost::change(action, before, after)` edits the item that a person retries, holds, releases or marks (the payload, or the phase, park, hold and marks through `QueueItem`'s transitions), after runkon's change and `may`, and the operation stores both in one fenced write. An error stores nothing. It may not change the item's id, revision, creation time or claim, and it runs again on each try, so it must have no side effects. By default it changes nothing.
- **The host says which retries a parked item offers.** `OpsHost::retry_options(item)` answers `None` for the options stored with the park, or a list that replaces them, the recommended one first; an empty list offers none. Every place that reads the options uses it: the views, `retry`, `set_after` of a parked item, `RunOps::resume` of a queued run and `needs_person`. It is never stored, and it is called for every parked row, so it must be quick and read local data only.
- **The host takes part in pause, stop and drop holds.** `OpsHost::may_change_queue(action)` is asked about a `QueueAction` (`Pause { request }`, `Resume`, `StopRunner`, `CancelStop`, `DropHolds`) after runkon's own checks and before the write, and can only add a refusal. `OpsHost::queue_changed(action)` is told once after the write was stored, for the host's own notes and wake-ups; not after a refusal, nor when nothing was written (a resume with no pause, a stop, cancel or drop with no runner live, a cancel with no stop to withdraw). By default both do nothing.
- **Lost races.** A change of one item writes only if the item didn't change since it was read. When another process wrote first, it reads again and decides again, up to 5 times, then refuses `changed_meanwhile`. A refusal changes nothing.
- **Remove only what is over.** An item whose run hasn't ended is refused as `item_in_flight`, naming the item and its run: a run still going, also one whose engine died (the runner resumes it), and an item the runner has claimed to start or to open a run again. A claim on a run that ended after it was granted is one the runner hasn't noticed: the operation ends that claim and removes the item. A runner that claims an item while it is being removed keeps it.
- **Who is fixing an item** is the caller, given as `by`, never part of the request.
- `QueueChanges` has the same changes with the detail and the add requests as JSON, for a caller that isn't generic over the host, such as `runkon-http`.

### Runs

`RunOps::new(runs, pools)` works on the workflow store and the pool store the engines use, from any process. `with_queue(queue_ops)` adds the queue, for `resume` of queued runs, for whether a runner is live, and for parked items in `needs_person`. `with_resume(hook)` adds the host's resume of any other run: `RunOps` checks the run, and the hook starts its engine. `with_person_answers(allowed)` lets a person answer gates a resolver decides. `with_planned_resume(plans)` takes the host's `PlannedResume`, which says whether a resume of a failed or stopped run is planned (a usage limit that resets later, say) and drops the plan once `cancel` ended the run.

| Operation | What it returns | Refusals |
|---|---|---|
| `list(query, now)` | a `RunPage`: runs newest first by the query's statuses, workflow and roots only, and the `next` cursor when the page is full | `invalid_cursor`, `invalid_limit` |
| `get(run, now)` | a `RunDetail`: the `RunView`, its `StepView`s and its child runs | `run_not_found` |
| `inputs(run)`, `definition(run)` | the run's inputs, its definition snapshot | `run_not_found` |
| `cancel(run, reason, now)` | `Cancelled`: the run as it is now, and `runner_live` | `run_not_found`, `run_ended`, `changed_meanwhile` (a resume holds a failed run the host plans to resume and doesn't reopen it), the `PlannedResume` hook's |
| `resume(run, request, now)` | `RunResumed`: `Runner { changed }`, the queue item that will resume it as `retry` returns it, or `Host { run }`, the root run after the host's hook started it | `run_not_found`; queued: `invalid_request` for a `host` value, `run_not_resumable`, the retry's; any other: `run_not_queued` without a hook, `run_ended`, `run_not_resumable` while cancelling, `run_held`, `step_not_found`, the hook's |
| `gate(run, step)` | a `GateView` of a waiting gate: prompt, options, earlier answers | `step_id_missing`, `run_not_found`, `gate_not_found`, `gate_not_waiting` |
| `answer_gate(run, step, answer, by, now)` | `GateAnswered`: the gate with its answer, the run, and what it waits for next (`NextWait`) | `step_id_missing`, `run_not_found`, `gate_not_for_person`, `unknown_selection`, `gate_of_other_run`, `gate_not_found`, `gate_not_waiting` |
| `needs_person(now)` | each gate waiting for a person and each parked item nobody is fixing, oldest first | none |

- **The lease token is never shown.** A `RunView` is a chosen set of fields, without the lease token, generation, inputs or definition snapshot; a `StepView` leaves out the step's outputs.
- **An answer names its run and step.** The store checks that the step is a waiting gate of that run in the same write, so of two answers the first is kept and the second refused as `gate_not_waiting`, with the gate's `status` in the refusal. An answer to another run's step, or to an earlier gate of the same run, changes nothing.
- **Only a person's gate is answered, unless the host allows more.** A `pr_approval`, `pr_checks` or `quality` gate is decided by its resolver, so an answer to it is refused as `gate_not_for_person`. With `with_person_answers(allowed)` a host lets a person answer such gates too: `ResolverGateAnswers::All`, or `ResolverGateAnswers::only([GateKind::PrChecks])` for the kinds it names. The answer is then written as a person's gate's is: whichever of the person's and the resolver's answers is stored first is kept, the other changes nothing, `gate_approved_by` names the person, and the engine goes on from it or fails the gate. `needs_person` still doesn't list such a gate, which waits for its resolver. A `quality` gate never waits, so an answer to it is refused as `gate_not_waiting`.
- **Who answers** is the caller's `by`, recorded as the gate's `approved_by`, never part of the request.
- **`cancel`** writes `cancelling` with the reason. An engine holding the run, in any process, ends it at its next step boundary or gate poll, and a live runner ends one that no engine holds. With neither, the operation ends the run and the runs under it itself, and frees their pool places, through `runkon_queue::cancel::RunEnder`. A `failed` or `stopped` run has ended and is refused as `run_ended`, unless it is a root whose resume the host's `PlannedResume` says is planned. Then one guarded store write, `RunStore::cancel_ended_run`, makes it `cancelled` while no engine holds it, and the hook's `drop_plan` is called after it (its error is logged, and the cancel stands). A plan that fires first finds the run `cancelled`, which no resume reopens. A resume that took the run first wins the write, and the run is cancelled as a run under way once the resume reopened it; `changed_meanwhile` only when the resume holds the run for over about a second without reopening it. A queue item whose run is cancelled so ends at the runner's next poll as for any cancelled run. A run under another one keeps `run_ended`: the plan is the root's.
- **`resume`: runkon owns the rules, the host owns the process.** A run resumes through the root of its tree. When the root is an open queue item's current run, the resume is a retry of the parked item with `ResumeFrom`, and the runner resumes it; a `host` value is refused as `invalid_request`. Any other run goes to the hook given with `with_resume`, with the stored root run and the `ResumeRun` as it came, `host` included, once `RunOps` has checked it:

  | The root run | Answer |
  |---|---|
  | `failed` or `stopped` | the hook |
  | not ended, held by no engine (no owner, or its lease ran out) | the hook: its engine is gone |
  | the same, held by an engine | `run_held` (409) |
  | `cancelling` | `run_not_resumable` |
  | `completed` or `cancelled` | `run_ended`, with the status |

  A `step` the root run doesn't have is refused as `step_not_found` (422). The hook starts the engine (a process, a thread, a job) and returns without waiting; the engine takes the lease through its own `resume`, so of two resumes one starts. Its error reaches the caller as it is. Without a hook such a run is refused as `run_not_queued`. There is no `force`: a host with a check of its own to skip passes that in `host`.
- **`needs_person`** lists a gate once, under its own run and step, also when a parent run shows its wait.

### Live updates

`ChangeWatcher::poll(now)` reads the pools, the queue when it was given one with `with_queue`, and the runs that haven't ended when it was given a `RunOps` with `with_runs`, compares them with its last reading and returns the topics that differ: `pools`, `queue` and `runs`, with the ids of the runs that changed. It sees changes by any process, and what no write announces, such as a size whose time limit ran out or a pause that ran out. A renewed lease or a runner's heartbeat is no change. The first poll only records, and a failed one keeps the last reading. It has no thread or timer, so call it in your own loop:

```rust
use runkon_ops::{ChangeWatcher, OpError, PoolOps};

fn watch(pools: PoolOps) -> Result<(), OpError> {
    let mut watcher = ChangeWatcher::new(pools.clone());
    watcher.poll(chrono::Utc::now())?; // Only records, so nothing after it is missed.
    loop {
        println!("{} pools", pools.list(chrono::Utc::now())?.len());
        while watcher.poll(chrono::Utc::now())?.is_empty() {
            std::thread::sleep(std::time::Duration::from_secs(2));
        }
    }
}
```

Labels are compared too. The hook runs for every row at every poll, and a label with a running time in it, such as "for 5 min", is reported each time it moves.

The crate has no async runtime and no HTTP. Calls block on the store, so an async host runs them on a blocking thread. For a web or phone app, [`runkon-http`](../runkon-http/) has the routes. The design is in [docs/design/operations-and-http.md](../docs/design/operations-and-http.md).

## Install

```toml
[dependencies]
runkon-ops = "0.28.1-alpha"
```

Optional features:

- `utoipa` — OpenAPI schemas (`utoipa::ToSchema`) for the views, results, requests, changes and refusals. `QueueView<D>`, `ItemView<D>` and the results with an item (`Added<D>`, `Removed<D>`, `ItemChanged<D>`, `BeingFixedCleared<D>`) are named without `D`, and their `detail` refers to `D`'s own schema. `NoAdd` has a schema no value matches

## Usage

```rust
use std::sync::Arc;

use chrono::{Duration, Utc};
use runkon_ops::{OpError, PoolOps, SetCapacity};
use runkon_pool::PoolStore;

fn two_merges_for_an_hour(store: Arc<dyn PoolStore>) -> Result<(), OpError> {
    let pools = PoolOps::new(store).with_max_capacity(8);
    let now = Utc::now();
    let request = SetCapacity { capacity: 2, until: Some(now + Duration::hours(1)) };
    match pools.set_capacity("merge:*", &request, now) {
        Ok(set) => {
            for pool in set.pools {
                // An unlimited or external pool has no limit.
                let capacity = pool.size.limit().map_or("unlimited".to_string(), |c| c.to_string());
                println!("{}: {} of {capacity} taken", pool.key, pool.holders.len());
            }
            Ok(())
        }
        Err(OpError::Refused(refusal)) => {
            println!("{} ({})", refusal.message, refusal.code);
            Ok(())
        }
        Err(failed) => Err(failed),
    }
}
```

[`examples/pools.rs`](examples/pools.rs) is a small command that lists the pools in a SQLite database and sets their sizes:

```bash
cargo run -p runkon-ops --example pools -- pools.db list
cargo run -p runkon-ops --example pools -- pools.db set 'merge:*' 2 60
cargo run -p runkon-ops --example pools -- pools.db reset 'merge:*'
```

With no arguments it shows the same on a temporary database.

## License

Dual-licensed under either:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or http://www.apache.org/licenses/LICENSE-2.0)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or http://opensource.org/licenses/MIT)

at your option.
