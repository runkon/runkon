# The queue runner

`runkon_queue::Runner` is the one scheduler for a database. It takes items through their
phases, starts each phase's run, grants places in pools, resumes runs that suspended on a
full pool or whose engine died, and reaps what ran out. It makes no model calls: it polls
three stores and calls the host. This page is for hosts embedding runkon-queue. Pools and
suspension are in [`resource-pools.md`](resource-pools.md), the tables in
[`storage/queue-tables.md`](storage/queue-tables.md), and the design in
[`design/queue-and-pools.md`](design/queue-and-pools.md).

## Wiring the stores

The runner is given three stores, usually on one SQLite file:

```rust
let stores = RunnerStores {
    queue: queue_store.clone(),   // Arc<dyn QueueStore>
    runner: queue_store.clone(),  // Arc<dyn RunnerStore>: the same queue store
    pools: pool_store.clone(),    // Arc<dyn PoolStore> (runkon-pool)
    runs: flow_store.clone(),     // Arc<dyn WorkflowPersistence> (runkon-flow)
};
let runner = Runner::<MyPayload, _>::start(
    stores,
    host.clone(),
    RunnerInfo::new(format!("{hostname} pid {pid}")),
    RunnerConfig::default(),
    Utc::now(),
)?;
let stop = runner.stop_handle();
runner.run()?; // polls until stopped, then gives the runner lease up
```

`RunnerStore` holds the runner's lease and stop flag and the resume counts of dead runs.
`InMemoryQueueStore` and `SqliteQueueStore` implement it. It came with queue schema
version 2: call `SchemaStore::migrate` at startup, as for version 1. Migrating a version-1
database adds the two runner tables and keeps its items.

`run` polls every `poll_interval`. A host with its own loop calls `poll_once(now)` and
reads the `PollReport` it returns, and calls `shutdown(now)` when it is done.

## One runner per database

`Runner::start` takes the runner lease. While another runner holds it, `start` fails with
`QueueError::RunnerHeld`, which names that runner (its id, label and heartbeat), so a
command can say "a runner is already running". Each poll renews the lease. A runner whose
lease another runner took over (it stalled past `runner_lease`) stops with `RunnerHeld`.

A runner stops at its next poll when:

- the process calls `RunnerStop::stop` on its stop handle, or
- another process calls `RunnerStore::request_stop` (a `queue stop` command); the runner
  sees the flag at its next heartbeat.

Stopping gives the lease up and emits `queue.runner_stopped`. It never cancels a run and
never releases a place a run holds: runs keep going, and the next runner picks them up.

Items are claimed as `Claimant::agent(RUNNER_CLAIMANT)`, the same for every runner, so a
restarted runner goes on with the claims the last one held.

## The host's run methods

The runner starts and resumes runs only through `QueueHost`:

- `create_run(item, phase, launch)` creates the run record (`pending`, no process) and
  returns its id. The runner records the run on the item before it starts it, so a crash
  in between leaves a pending run that is started again, never a second run.
- `start_run(item, phase, run_id, start)` starts the run in a new process or thread and
  returns at once. Call `start.apply(&mut exec_config)` on the run's `WorkflowExecConfig`.
  The runner calls it again for a run still pending and unleased after `start_grace`, so it
  must be idempotent per run id.
- `resume_run(run_id, resume)` resumes the run with `FlowEngine::resume`, in a new process
  or thread, and returns at once. Call `resume.apply(&mut exec_config)`. `resume.reason`
  says why: `Granted { pool }` (a suspended run's place was granted), `Died` (its engine
  died) or `Retried { step }` (a person's retry resumes the run).
- `admit_run(run_id, pool, now)` admits a run that belongs to no item (a run started
  outside the queue) into an agent-running pool. It defaults to `Admitted`. A run that
  belongs to an item is asked about with `admit(item, pool, now)`.

`RunStart::apply` and `RunResume::apply` set the run's `pool_priority` (the item's
position), its `agent_pool` (the phase's pool, for a phase that runs agents) and its
`start_place`. With a `start_place`, the engine takes the item's place over before the
run's first step, so the run never finds its pool full of its own item's place.

### Resume the root

A run that suspended inside a child workflow waits as the child, but the runner always
resumes the **root** of the run tree: `resume_run` gets the root's id, and
`FlowEngine::resume` on the root finds the child's grant. A host resumes only the run id it
is given.

## Phases and places

For a phase whose `PhaseDef::runs_agents` is true, the runner grants the item a place in
the phase's pool, then hands it to the run as `start_place`; the run keeps it while it
runs. Any other phase (a `merge:*` pool, say) keeps the place on the item for the whole
phase: the runner renews it each poll and releases it when the phase ends.

Items line up in queue order. In each pool the runner grants in priority order and stops at
the first holder it can't grant, so a later item never overtakes an earlier one.

## Reordering the queue

A host reorders the queue with `QueueStore::reposition(items, place, now)`: the items end up
as a block, in the order given, `Placement::Before` or `After` an anchor item, or `First` or
`Last` in the queue, in one atomic step. `QueueStore::enqueue_at(items, place, now)` adds a
batch of new items the same way. Use `First` and `Last` rather than `Before` the item you
last saw first: the runner may claim or finish that item between your read and your write.
Moving ahead of a claimed or running item changes nothing for it; order only decides which
unclaimed item is granted next. A move bumps the revision of each item whose position
changed, so a runner write from an older copy is stale and is made again from a fresh read
next poll, as after any `update`.

A waiter keeps the priority it joined with, so each poll, before granting, the runner sets
the priority of every pool waiter that belongs to a queue item (the item's own waiter, or a
suspended run of its phase) to the item's current position with `PoolStore::set_priority`.
The queue and pool stores share no transaction: a `reposition` made after the poll read the
queue is followed by the next poll. A suspended run's `pool_priority` stays what it was when
the run was started or last resumed, so a later suspension may join with an old priority;
the next poll corrects it.

## Admission and holds

Before a phase that runs agents starts, and before a run resumes in such a pool, the
runner asks admission (`admit`, or `admit_run`). `Admission::Held { until, reason }` holds
that pool's grants and resumes until `until`; every other pool goes on. The runner keeps
its holds (`Runner::holds`) and writes them with each heartbeat, so a status command can
read them from `RunnerStore::runner`. A new runner starts with none and asks again.

## Dead runs and `NeedsResume`

A run whose lease has run out while it was running, pending or waiting is dead: its
process is gone. The runner sets it (and its tree) to `NeedsResume` and resumes the root
with `ResumeReason::Died`, including runs started outside the queue. A `NeedsResume` run
left by a previous runner is resumed the same way.

Each run tree is resumed at most `max_resumes` times (3 by default). The count is kept in
the runner store, so it holds across runner restarts, and is cleared when the item's phase
completes. Past the cap, the runner fails the runs and parks the item with
`ParkReason::RunDied`, whose `last_error` says why the host's last resume failed, if it did.

A host that ran its own watchdog for dead runs, or resumed `NeedsResume` runs itself at
startup, drops that code: two of them would resume a run twice.

## Reaping

Each poll first reaps places and claims whose leases ran out (`PoolStore::reap_expired`,
`QueueStore::reap_expired_claims`). A suspended run that no engine holds and that has
neither a place nor a waiter row (its granted place was reaped, or putting it back failed)
joins the pool's waiters again, and the next waiter is granted.

## Events

The runner sends every event through `QueueHost::notify`, after the store change it
reports:

| Event | Name |
|---|---|
| `RunnerStarted`, `RunnerStopped` | `queue.runner_started`, `queue.runner_stopped` |
| `PoolWaiting`, `PoolGranted` | `pool.waiting`, `pool.granted` |
| `RunSuspended`, `RunResumed` | `run.suspended`, `run.resumed` |
| the item's own events | `queue.phase_started`, `queue.item_gated`, `queue.item_parked`, … |
| `Empty` | `queue.empty`, once each time every item is done or parked |

`run.suspended` is reported at most once per suspension per runner. A run's own process
still emits runkon-flow's `EngineEvent::RunSuspended`.
