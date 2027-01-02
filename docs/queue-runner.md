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

`RunnerStore` holds the runner's lease and stop flag, and the resume counts and gate deaths of dead
runs.
`InMemoryQueueStore` and `SqliteQueueStore` implement it. It came with queue schema
version 2: call `SchemaStore::migrate` at startup, as for version 1. Migrating a version-1
database adds the two runner tables and keeps its items.

`run` polls every `poll_interval`, and sooner when a wake signal it watches goes up (see
[Waking the runner](#waking-the-runner)). A host with its own loop calls `poll_once(now)` and
reads the `PollReport` it returns, and calls `shutdown(now)` when it is done.

## Waking the runner

A runner that only polls finds out about everything up to a whole `poll_interval` late. So
each database has a wake counter, the one-row table `runkon_wake`, that the stores raise in
the same transaction as each event that can let something start, and only when the event
changed a row:

| Store | Raises the counter when |
|---|---|
| pools (`SqlitePoolStore`, `InMemoryPoolStore`) | a place is released (also by an engine at a step boundary) or reaped; a pool's size is set (`set_capacity`) or its override reset |
| queue (`SqliteQueueStore`, `InMemoryQueueStore`) | an item is added (`enqueue`, `enqueue_at`), moved (`reposition`) or removed (`remove`, `remove_unchanged`); an `update` clears a park (a retry), clears or changes an `after` hold, reopens a done item, changes the dependencies or the position; a pause is set, changed or ended; the runner is asked to drop its holds |
| runs (`SqliteWorkflowPersistence`, `InMemoryWorkflowPersistence`) | a run ends (a terminal status is written) or suspends (`set_run_waiting`), or a gate is answered (`approve_gate`, `reject_gate`) |

The heartbeat, claims and their renewals, a phase starting or moving on, and a run's lease
raise nothing, so an idle poll leaves the counter alone.

`run` reads the counters before each poll and, after it, waits for one of them to change or for
`poll_interval`, whichever comes first. Give the runner one signal per database its stores use:

```rust
// SQLite: one signal per file, each reading on a connection of its own.
let runner = Runner::<MyPayload, _>::start(stores, host, info, config, Utc::now())?
    .watch(Arc::new(SqliteWakeSignal::open(&db_path)?));

// In memory: one counter the stores share.
let wake = Arc::new(WakeCounter::new());
let queue = Arc::new(InMemoryQueueStore::new().with_wake(wake.clone()));
let pools = Arc::new(InMemoryPoolStore::new(specs)?.with_wake(wake.clone()));
let runs = Arc::new(InMemoryWorkflowPersistence::new().with_wake(wake.clone()));
let runner = Runner::<MyPayload, _>::start(stores, host, info, config, Utc::now())?
    .watch(wake);
```

A read of `SqliteWakeSignal` is one small deferred transaction, so it takes no write lock
and engines that write don't wait for it. `SqliteWakeSignal::open_checked` reads through a
connection a host shares between its stores instead, waiting for that connection's mutex.

**Stores of the host's own.** A host that writes run state, items or places itself (its own
`WorkflowPersistence`, or SQL it runs on these tables) raises the counter in the same
transaction, after a write that changed a row: `runkon_pool::raise_wake(&conn)` on SQLite,
which does nothing on a database with no `runkon_wake`, or `WakeCounter::raise` in memory.
A store that raises nothing still works: the runner learns of its events at the next interval.
`runkon_pool::create_wake_table` creates the table for a host that runs its own migrations;
the pool (version 4), queue (version 9) and workflow (version 7) migrations create it too.

**A loop of the host's own.** Take `runner.wake_mark()` right before each `poll_once`, then
call `runner.wait_for_next_poll(&mark, poll_started)`, which returns `true` when a stop was
asked for. It is the wait `run` uses.

**Settings** (`RunnerConfig`):

- `wake_check` (250 ms): how often the signals are read while the runner waits, never more
  than once every 10 ms.
- `min_poll_gap` (1 s): the shortest time from the start of one poll to the start of the next
  when a signal ends the wait. The interval wins when it is shorter.
- `max_rounds` (10): the most rounds of grant and advance in one poll. After advance moved an
  item (its phase ended, it parked, or it left a run that never started), the poll grants
  again, so the place the run gave back and the item's next phase are granted in the same
  poll. 1 gives one round, as before. Each round reads the open items and pool
  statuses again and goes over every item, so a busy poll can cost up to `max_rounds` times
  a quiet one.

**The rules.**

- No signal is lost: the counters are read before a poll, so an event during it, at any step,
  starts the next poll at once.
- No busy loop: any number of events during a poll give one more poll, at least
  `min_poll_gap` after the last one started. What the runner writes itself (a place it gives
  back, an `after` hold it releases) gives at most one more poll, which writes nothing.
- Order doesn't change: a woken poll is an ordinary poll, with the same queue order, pauses,
  holds and admission. Only the runner starts things.
- The interval stays for what has no event: leases that run out, time limits, holds that end.
  A signal that can't be read counts as unchanged, and is logged once until it reads again.
- The count is stored, so an event while no runner is live is still there for the next one,
  whose first poll comes at its start anyway.

## One runner per database

`Runner::start` takes the runner lease. While another runner holds it, `start` fails with
`QueueError::RunnerHeld`, which names that runner (its id, label and heartbeat), so a
command can say "a runner is already running". Each poll renews the lease, at its start and
then every third of `runner_lease` until it ends, so a slow host call doesn't outlive it.

A runner can still lose its lease, for example because the machine slept past `runner_lease`
and another runner took over. So right before it records, starts or resumes a run, the runner
checks that it holds the lease. When it doesn't, it starts nothing, leaves the item's claim,
place and attempts to the new runner, and stops with `RunnerHeld`.

A host call that hangs keeps the lease for as long as it hangs, and no other runner can start.
Give a call that can hang, such as a fetch in `prepare`, a timeout of its own.

A runner stops at its next poll when:

- the process calls `RunnerStop::stop` on its stop handle, or
- another process calls `RunnerStore::request_stop` (a `queue stop` command); the runner
  sees the flag at its next heartbeat.

`RunnerStore::cancel_stop(now)` takes such a request back, from any process, as long as the
runner hasn't seen it. It returns `true` when it withdrew one: the runner goes on as if it was
never asked. `false` changes nothing: no runner is live, no stop was pending, or a heartbeat
already delivered the stop and the runner is stopping. A stop made with `RunnerStop::stop` isn't
stored and can't be taken back. So a `queue start` command:

1. calls `cancel_stop(now)`, and is done when it returns `true`;
2. otherwise reads `RunnerStore::runner()`. A record that is live, with `stop_delivered`
   false, is a runner that goes on;
3. when it is live with `stop_delivered` true, waits until it isn't live any more;
4. starts a runner.

Stopping gives the lease up and emits `queue.runner_stopped`. Stopping never cancels a run and
never releases a place a run holds: runs keep going, and the next runner picks them up.
A stopped runner keeps no books, though: ended runs aren't recorded and items don't move
until a runner starts again. To start nothing new but keep the books, pause the runner
instead (see [Pausing vs stopping](#pausing-vs-stopping)). A pause is kept apart from the
lease, so it survives a restart.

## Pausing vs stopping

`RunnerStore::set_paused(Some(pause), now)` pauses the runner, from any process, whether
or not a runner is live; `set_paused(None, now)` clears it, and `RunnerStore::pause()`
reads it. A `Pause` has a `reason`, a `since`, an optional `until` and an `allow`:

```rust
let pause = Pause::new("cutting release 1.4", now)
    .until(now + Duration::hours(1))
    .allowing(PauseAllow::FinishPhases);
store.set_paused(Some(pause), now)?;
```

While paused, the runner keeps polling and does everything but start new work:

- it renews its lease, renews the claims and places of running and gated items (or takes
  them again), reaps expired places and claims, and resumes dead runs, in the
  queue or outside it (a resume continues work already started);
- it records runs that ended and moves their items on, and restarts a run stuck in
  `pending`;
- it ends the being-fixed marks of parked items that ran out and sends
  `queue.being_fixed_ended`, which starts nothing;
- it takes **no new claim** and **grants no place to a suspended run**, except what
  `allow` permits. `PauseAllow::Nothing` (the default) starts nothing.
  `PauseAllow::FinishPhases` still starts phases marked `PhaseDef::finishing` (a host's
  merge phase, built with `.finishing()`) and still grants places to their suspended
  runs, so approved work drains. `PauseAllow::StartedRuns` starts no phase, not even a
  finishing one, but grants places to suspended runs that already started and resumes them, in
  the queue or outside it, so what is running goes on to its end.
  `PauseAllow::StartedRunsAndFinishPhases` does both.

Under `StartedRuns`, what counts as started is a run that exists and is suspended. An item's
next phase, another attempt, a person's retry (also one that resumes an earlier run) and an item
that holds a place but has no run yet are starts, and stay held. Resumes still go through
admission.

A run already going keeps going: when it reaches its next step, its engine may take a
free place itself, as it does unpaused. Waiters the pause holds (items about to start a
phase, suspended runs) leave their pool's line, so they block neither finishing work nor
those engines, and line up again, in queue order, once the pause clears. An item that
held its place when the pause began isn't started; its place is reaped when its lease
runs out.

The pause is stored apart from the runner's lease: `acquire_runner` and `release_runner`
keep it and `request_stop` leaves it alone, so it survives a restart until someone clears
it or its `until` passes. An expired pause counts as cleared everywhere. `RunnerRecord`
carries the stored pause (`pause_at(now)` says whether it holds), each heartbeat's
`RunnerBeat` carries the pause active then, and `Runner::pause()` returns the one the
runner last saw.

`set_paused` only writes the record. The runner announces what it sees: `queue.paused`
at its start or at the next poll after a pause is set or changed, and `queue.resumed` at
the poll that sees it cleared or its `until` passed. A pause set while no runner was live
is announced when one starts.

An item held by the pause waits on `Wait::Paused { reason, since }`: a host building
`WaitFacts` sets `pause` when the pause holds the item's next phase (`Pause::holds`), and
it ranks above the host's own hold and a pool wait.

To do something exclusive (install a new build of the host, say), pause, then wait until
`Runner::busy(now)` (or `runkon_queue::queue_busy(queue, runs, now)` from a process with
no runner) is false: no item's phase run is `pending`, `running` or `cancelling`, or dead
and awaiting a resume. Runs at a gate or suspended for a pool place don't count; they
wait. A suspended run stays put only while the pause holds it: under `PauseAllow::StartedRuns`
or `StartedRunsAndFinishPhases` the runner may resume it at a later poll, and `FinishPhases`
still starts finishing phases, so "not busy" doesn't mean the queue stays idle. For exclusive
work, pause with `PauseAllow::Nothing`.

Items are claimed as `Claimant::agent(RUNNER_CLAIMANT)`, the same for every runner, so a
restarted runner goes on with the claims the last one held.

## The host's run methods

The runner starts and resumes runs only through `QueueHost`:

- `prepare(item, phase)` sets up before a run starts (a branch, a worktree) and returns extra
  inputs for it. It may take longer than `runner_lease`, but it runs on the runner's poll: every
  other item waits for it, and so does a stop. It must be idempotent. If the runner lost its
  lease meanwhile, no run starts, and the new runner calls `prepare` again for the same item,
  possibly while the first call still runs.
- `create_run(item, phase, launch)` creates the run record (`pending`, no process) and
  returns its id. The runner records the run on the item before it starts it, so a crash
  in between leaves a pending run that is started again, never a second run. Return
  `QueueError::Transient` from it only when no run was created: the next poll calls it again.
  A run created by a runner that then lost its lease is cancelled, not recorded.
- `start_run(item, phase, run_id, start)` starts the run in a new process or thread and
  returns at once. Call `start.apply(&mut exec_config)` on the run's `WorkflowExecConfig`.
  The runner calls it again for a run still pending and unleased after `start_grace`, so it
  must be idempotent per run id. Set `start_grace` above the time your slowest start takes to
  lease its run: a run still pending after it counts as a
  [failed start](#when-a-phases-run-cant-start).
- `resume_run(run_id, resume)` resumes the run with `FlowEngine::resume`, in a new process
  or thread, and returns at once. Call `resume.apply(&mut exec_config)`. `resume.reason`
  says why: `Granted { pool }` (a suspended run's place was granted), `Died` (its engine
  died) or `Retried { step }` (a person's retry resumes the run).
- `admit_run(run_id, pool, now)` admits a run that belongs to no item (a run started
  outside the queue) into an agent-running pool. It defaults to `Admitted`. A run that
  belongs to an item is asked about with `admit(item, pool, now)`.

`RunStart::apply` and `RunResume::apply` set the run's `pool_priority` (the host's
[`pool_priority`](#choosing-a-waiters-priority) for the item, its position by default), its
`agent_pool` and its `start_place`. With a `start_place`, the engine takes the
item's place over before the run's first step, so the run never finds its pool full of its own
item's place.

The `agent_pool` is the item's pool for a phase that runs agents. For any other phase it is
`NO_AGENT_POOL` (`runkon_flow::types::NO_AGENT_POOL`, an empty key that names no pool): agent
steps in such a run take no place beyond the one the item holds, so a merge and another item's
agent run go on side by side. A step with its own `resource` still takes a place in that pool.
Only a resumed run that belongs to no item gets `None`, which means the engine's agent pool.
A host that resumes a run itself, after `RunVerdict::Wait`, sets `exec_config.agent_pool` the
same way.

### Resume the root

A run that suspended inside a child workflow waits as the child, but the runner always
resumes the **root** of the run tree: `resume_run` gets the root's id, and
`FlowEngine::resume` on the root finds the child's grant. A host resumes only the run id it
is given.

## When a phase's run ends

Before the runner acts on a phase's run that is `completed`, `failed`, `cancelled` or
`stopped`, it asks the host with `run_ended(item, phase, run)`. The `RunVerdict` it returns
decides what happens to the item:

| Verdict | What the runner does |
|---|---|
| `Default` | Moves the item on when the run completed. When it failed or was cancelled, records a failed attempt and runs the phase again, up to the item's `max_attempts`. When it stopped, parks the item as `ParkReason::NeedsPerson` with the kind `stopped`. |
| `Advance { note, remember }` | Moves the item to its next phase, or finishes it, whatever the run's status. The optional `note` is stored with a [remembered](#what-is-stored) result, and ignored otherwise. `remember: false` keeps a remembered phase from storing the ending. Build it with `RunVerdict::advance()`, `advance_with_note(note)` or `advance_unremembered()`. |
| `Park { kind, reason }` | Parks the item as `ParkReason::NeedsPerson { kind, message: reason }`. Items waiting for it with `after` end as `OtherNeedsPerson`. |
| `Fail { error }` | Parks the item as `ParkReason::Failed { error }`, with no retry. Items waiting for it with `after` end as `OtherFailed`. |
| `Wait` | Keeps the item in its phase with its claim and place, starts no other run, and asks again at the next poll. |
| `SendBack { phase, reason }` | Sends the item back to the earlier `phase`, where it waits with no run, never parked on the way, with a record of `reason`. See [Sending an item back to an earlier phase](#sending-an-item-back-to-an-earlier-phase). |

An item whose `after` hold ends this way is parked as `ParkReason::AfterEnded`, and its
`reason` is a copy of the other item's `ParkReason` at that moment, also in the
`queue.item_parked` event. So a host can say why the other item ended, even when that item
has since been retried or removed. It is `None` when the other item left the queue. In JSON
the field is `other_reason`.

The default method returns `Default`. `kind` is the host's own label (`already_fixed`,
`no_approved_review`, `hold_merge`), so the host can offer the right action without parsing
the reason.

```rust
fn run_ended(
    &self,
    _item: &QueueItem<MyPayload>,
    phase: &PhaseDef,
    run: &WorkflowRun,
) -> Result<RunVerdict, QueueError> {
    Ok(match run.status {
        WorkflowRunStatus::Completed if phase.name.as_str() == "run" && !self.approved(run)? => {
            RunVerdict::Park {
                kind: "no_approved_review".into(),
                reason: "the PR has no approved review".into(),
            }
        }
        WorkflowRunStatus::Failed if self.resumes_later(run)? => RunVerdict::Wait,
        WorkflowRunStatus::Failed => RunVerdict::Fail {
            error: run.error.clone().unwrap_or_else(|| "the run failed".into()),
        },
        _ => RunVerdict::Default,
    })
}
```

`Park` and `Fail` keep the phase's run on the item and record no attempt. The park offers
to resume the run only when it can be resumed, so after a failed or stopped run; after a
completed or cancelled one it offers to run the phase again, start over or close as done.
A run that can't be started at all is another question: see
[When a phase's run can't start](#when-a-phases-run-cant-start).

A workflow can stop itself on purpose: a merge that needs a sign-off, a check that found
nothing to do. Answer `Park` with your own `kind` to tell these apart, or `Advance` to let
the item go on. An answer that doesn't look at `run.status` applies to stopped runs too.

When the store no longer has the phase's run, there is no run to pass, so the runner asks
`run_missing(item, phase, run_id)` instead. Its default, `Default`, records a failed attempt
and runs the phase again, up to `max_attempts`. Answer `Park` or `Fail` for a phase whose
side effects make that unsafe: the item parks at once, with no attempt recorded and no offer
to resume the run. `Advance` and `Wait` act as in the table.

The runner doesn't ask about a run it gave up resuming (`ParkReason::RunDied`). After a
person's retry resumes a failed or stopped run, it doesn't ask for `start_grace`, while the
run still shows its old ending. It does ask, and acts on the answer, while it is paused.

Both methods run on the runner's poll, so keep them quick: a slow answer delays every item.
They must also be repeatable, since the runner asks at every poll while the answer is `Wait`,
and again when it couldn't store the outcome.

An error is logged and counts as `Wait`, so a host bug never retries a run or moves an item
the host didn't approve. An item payload that can't be decoded counts as an error too.

### Sending an item back to an earlier phase

A phase's run can end with "this item has to go through an earlier phase again": a merge
finds the base moved and the item has to be prepared again, or a run finds the ticket
unclear. Answer `RunVerdict::SendBack { phase, reason }`, naming the earlier phase:

```rust
WorkflowRunStatus::Completed if phase.name.as_str() == "merge" && self.base_moved(run)? => {
    RunVerdict::SendBack {
        phase: "prepare".into(),
        reason: SendBackReason::new("base_moved", "main moved since the merge was prepared")
            .with_details(serde_json::json!({ "conflicts": ["src/cart.rs"] }))
            .starting(SendBackStart::Continue),
    }
}
```

`RunVerdict::send_back(phase, kind, text)` builds one with no details. The item goes
straight to waiting, with no run and nothing to resume, in the named phase. It is never
parked in between, so no view shows it as needing a person, and the host never edits the
item's phase itself.

**The record.** Every send-back stores a `SendBack` on the item, in
`QueueItem::send_backs`, oldest first. The queue fills in where it came from: `from`, `to`,
the `run_id` that sent it back and the time `at`. The host gives the `SendBackReason`:

- `kind`, a short label code can act on, and `text`, for people and agents. Neither may be
  empty.
- `details`, JSON of the host's own, such as the files in conflict. The queue stores it and
  hands it on, and never reads it.
- `start`, `SendBackStart::Continue` (the default) or `Fresh`: whether the phase goes on
  from the work that is there or starts fresh. The queue only hands it on.

The host gets the records on the item it is handed when it creates the phase's next run, in
`prepare`, `launch` and `create_run`, and passes them to the run, so the run knows why it
runs again. `QueueItem::send_backs_to(phase)` gives the records for one phase. They stay on
the item through a failed start, a failed run that runs again and a restart of the runner.
runkon-ops' `ItemView` shows them as `send_backs`, and runkon-http's `GET /queue` and
`GET /queue/{item}` with it.

**The rules.**

- The phase must be one of the item's phases and come before the current one; it may be
  any earlier one. A phase that isn't the item's, the current phase or a later one is
  `QueueError::InvalidSendBack`, as is an empty kind or text. The runner then parks the item
  as `ParkReason::Failed` with that error in the text, so it isn't left running, and logs a
  warning. No record is stored.
- It isn't a failed attempt. The claim ends with no attempt, and the earlier phase starts
  with fresh attempts.
- The phases that run again, from the one sent back to up to the one that sent it back,
  reuse no [remembered](#remembering-a-phases-ending) result on this pass, or the item would
  skip the phase it was sent back to. Nothing is stored for the ending of the run that sent
  it back. Once the item is past that phase, results are reused as before.
- The item keeps its position, its dependencies, its `after` hold and its base conflict.
  It counts as started for `Placement::BeforeUnstarted`, so new items placed ahead of those
  that haven't started go after it.

**The limit.** `PhaseDef::max_send_backs` limits how many times an item may be sent back to
a phase, so it can't go back and forth for ever; set it with
`PhaseDef::with_max_send_backs(n)`. It is per phase, because one phase can be cheap to run
again and another expensive. The default is `DEFAULT_MAX_SEND_BACKS`, 3. The send-back past
the limit parks the item for a person instead, as `ParkReason::NeedsPerson` with the
record's `kind` as its kind and `text` as its message, in the phase that sent it back, which
keeps its run. The record is kept. A limit of 0 parks the item at every send-back to the
phase.

**A person's retry** keeps the records, but no longer counts them (`SendBack::counted`
becomes false), so the limits start again. That holds for `retry`, `retry_after` and
`retry_after_hold`, with or without a phase; a refused call changes nothing. A retry the host
makes by itself, with nobody asking (a merge that failed on an outage, say), is
`QueueItem::retry_automatically(option, now)`: the same checks, errors and effects as
`retry`, but the records keep counting as they did, so the limits go on and an item can't be
sent back without end.

**The retry's event.** `QueueEvent::ItemRetried { item, option, by_person }`, named
`queue.item_retried`, says who retried: `by_person` is `false` for `retry_automatically` and
`true` otherwise. An event stored without the field reads as `true`.

**The event.** `QueueEvent::ItemSentBack { item, from, to, record }`, named
`queue.item_sent_back`, reports each send-back, through `QueueHost::notify`. A send-back
past the limit sends `queue.item_parked` instead.

**A waiting item.** The host can also find out while the item waits for its phase that it
must go back. Call `QueueItem::send_back(phases, to, reason, now)` on the stored item and
write it with `QueueStore::update`, or, from a process with `runkon_ops::QueueOps`,
`ops.send_back(item, to, reason, now)`, which returns the event for the host to deliver. The
same rules and limit apply, and the record has no `run_id`. It is refused, changing nothing,
for an item that is parked or done (`InvalidTransition`), and for one that isn't waiting in
a phase or has a live claim, since the runner may be starting it (`InvalidSendBack`). The
`QueueOps` call is the host's own: it doesn't ask `OpsHost::may`, and no HTTP route makes it.

**For a host that matches on `RunVerdict`.** `RunVerdict` is `#[non_exhaustive]`, so a
`match` on it already has a wildcard arm and needs no change. `QueueItem::send_backs` and
`PhaseDef::max_send_backs` are new fields: a struct literal of either needs them
(`send_backs: Vec::new()`, `max_send_backs: DEFAULT_MAX_SEND_BACKS`), while
`NewItem::into_item` and `PhaseDef::new` set them.

The SQLite store keeps the records in `runkon_queue_send_backs`, added by queue schema
version 13: run `SchemaStore::migrate` at startup.

### Waiting for a run to come back

`Wait` is for a failed or stopped run the host will resume itself with `FlowEngine::resume` (one that
hit a usage limit, say). Once the run is running again the runner follows it as before, and
asks again when it next ends. Only a failed or stopped run can come back: `Wait` on a
completed, cancelled or missing run just holds the item until the host answers otherwise.

While an item waits:

- it holds its claim, and its place in a pool such as `merge:*`, for as long as the host
  answers `Wait` or fails to answer. Nothing times it out.
- in a phase that runs agents, the run gave its place up when it ended, and takes one again
  when it resumes.
- `queue_busy` doesn't count its ended run, and `queue.empty` doesn't fire, since the item
  is neither done nor parked.

## When a phase's run can't start

When a start fails, the runner asks the host with `start_failed(item, phase, error)`. It asks
when:

- `prepare`, `launch` or `create_run` returned an error, so there is no run;
- `start_run` returned an error;
- a run it started is still `pending` with no engine after `start_grace`. The error is then
  `QueueError::StartTimedOut { run_id }`.

It doesn't ask about a [transient error](#transient-start-errors), nor about an error from
`resume_run`. The `StartVerdict` decides what happens to the item:

| Verdict | What the runner does |
|---|---|
| `Default` | Counts the failure and tries again, until the count reaches the item's `max_attempts`; then parks the item. |
| `Fail { error }` | Parks the item as `ParkReason::Failed { error }` now. |
| `Park { kind, reason }` | Parks the item as `ParkReason::NeedsPerson { kind, message: reason }` now. |
| `Skip { note }` | Moves the item to its next phase, or finishes it, without the phase. |

The default method returns `Default`. `Fail`, `Park` and `Skip` record no attempt, and give
the item's claim and place back. Answer `Fail` or `Park` for a start that can never work, so a
person hears about it at once, and `Skip` for a phase the item can do without:

```rust
fn start_failed(
    &self,
    _item: &QueueItem<MyPayload>,
    phase: &PhaseDef,
    error: &QueueError,
) -> Result<StartVerdict, QueueError> {
    Ok(match error {
        _ if phase.optional => StartVerdict::Skip {
            note: Some(format!("{} could not be started", phase.name)),
        },
        // The run was started but nothing took it: worth another try.
        QueueError::StartTimedOut { .. } => StartVerdict::Default,
        _ => StartVerdict::Fail {
            error: error.to_string(),
        },
    })
}
```

A skip emits `queue.phase_skipped`, with the error and the `note`, instead of
`queue.phase_done`. The note is also logged, and stored nowhere. Nothing is stored for a
[remembered](#remembering-a-phases-ending) phase either, so it runs the next time it comes up.

Keep the method quick and repeatable: it runs on the runner's poll, and is asked again when
the runner couldn't act on the answer. An error from it is logged and counts as `Default`.

### What counts

`Default` counts in one of two places:

- With no run created, the failure is an ordinary attempt of the item, which carries over to
  later phases.
- Failed starts of a created run have their own count, stored with the item's phase
  (`PhaseMemo::starts`). It isn't added to the item's attempts, and another runner goes on from
  it. Below `max_attempts` the same run is started again after `start_grace`. At
  `max_attempts` the item parks as `ParkReason::Failed`. The count is dropped once an engine
  takes the run or the item leaves the phase.

An error from `start_run` and the `start_grace` after it are one failed start, not two. A
runner that died between recording a run and starting it leaves a pending run too, which
counts as one. **`max_attempts` is 1 by default, so one failed start parks the item**: raise it
for items whose starts are worth another try.

A restart calls `prepare` and `launch` again. If one of them fails, the runner asks about that
error as if there were no run, and the item leaves its pending run whatever the answer: on
`Default`, an attempt is counted and the phase waits to start with a new run.

### A run that never started is cancelled

When the item parks, moves on or gives its run up, the runner first cancels a run that was
created and never started, so it can't start later. The park doesn't offer to resume it. The
runner takes the run's lease to cancel it. If an engine holds the run after all (`start_run`
failed, but its process did start), the run is left alone, the verdict is dropped and the item
stays with its run.

## Remembering a phase's ending

A host often runs a cheap first phase that decides whether an item's input is complete
enough to work on: is the ticket specific, is every field there? Running it again on an
input that hasn't changed wastes a run, and asking a person again wastes their time. Mark
such a phase `remembered()`, and the queue keeps its ending by subject and fingerprint:

```rust
PhaseDef::new("check", "check-ticket", "check").running_agents().remembered()
```

Any phase can be remembered, and a host may have several. Nothing is remembered until the
host also answers `fingerprint`:

```rust
/// The lasting name of what the item works on. Defaults to the item's id.
fn subject(&self, item: &QueueItem<MyPayload>) -> String {
    item.payload.ticket_id.clone()
}

/// What the phase reads, hashed. Defaults to `None`: remember and reuse nothing.
fn fingerprint(
    &self,
    item: &QueueItem<MyPayload>,
    _phase: &PhaseDef,
) -> Result<Option<String>, QueueError> {
    let ticket = self.ticket(&item.payload.ticket_id)?;
    Ok(Some(hash(&[&ticket.title, &ticket.body])))
}
```

Results are kept by subject, not item, so they survive a runner restart, the item being
removed and the subject being queued again. With the default subject, only the item itself
reuses its result.

Put in the fingerprint everything the phase reads that you can name, and **leave out what
the phase itself writes**. If the check adds a label and the label is in the fingerprint,
every run changes its own input, and a parked item is checked again and again. State that
changes on its own, such as a blocker or a branch existing, belongs in `blocker`,
`may_start` or `admit`.

### What is stored

The fingerprint is taken when the phase's run starts and kept with the item, so a resumed
run keeps the one its start saw. When the run ends:

| The run and the verdict | Stored |
|---|---|
| completed, `Default` | advance, with no note |
| completed, `Advance { note, remember: true }` | advance, with the `note` if there is one |
| completed, `Advance { remember: false, .. }` | nothing |
| completed, `Park { kind, reason }` | park, with the `kind` and `reason` |
| `Fail`, `Wait` | nothing |
| failed, cancelled, stopped or missing, whatever the verdict | nothing |

A new result replaces the earlier one for the same subject and phase. An input that changed
during the run no longer matches the stored fingerprint, so it is checked again.

An advance's `note` is text for people, such as a summary of what the check looked at or
what it assumed. The queue never acts on it. Read it with `QueueStore::remembered(subject,
phase)` to show it, or with `remembered_many` for
[a whole list](#importing-and-forgetting-results).

Answer `RunVerdict::advance_unremembered()` when a run completed but gave no answer worth
keeping, such as a check that ended without a verdict. The item goes on, and the same input
runs the check next time instead of counting as passed. A result stored earlier stays as it
was and is still reused for its own fingerprint. That includes a stored park whose phase a
person ran again: the same subject queued again with the same input parks on it.
`QueueStore::forget(subject)` removes all of a subject's results.

### Reuse

When an item is ready to start a remembered phase, after `may_start` lets it go, the runner
asks for the fingerprint. If the stored result has the same one, no run starts, and the item
takes no claim, pool place or attempt:

- an advance completes the phase, and the next one lines up at the next poll;
- a park parks the item as `ParkReason::NeedsPerson` with the stored `kind` and `reason`. It
  offers to run the phase again, start over or close as done.

Either way the runner emits `queue.phase_reused` with the subject, the fingerprint, the
outcome and the run that first gave it. A reuse waits for a pause, as a start does.

An error from `fingerprint` at this point, or a stored result that can't be read, is logged
and holds the item for this poll, as an error from `may_start` does. It shows in
`Runner::start_holds()`.

### When the input changes

For each item parked on a remembered answer, whether its own run gave it or it was reused,
the runner asks for the fingerprint at every poll, also while paused. When it differs, the
item goes back to the phase with no attempt counted, and the runner emits
`queue.phase_rechecked`. On `None` or an error the item stays parked. Every other park is
left alone: a `Fail`, and any park on a failed, cancelled, stopped or missing run.

So `fingerprint` is asked often. Keep it quick and repeatable, like `may_start`.

### A person's retry

A person's retry runs the phase it lands on whatever is stored: `RunPhaseAgain` and
`ResumeFrom` the current phase, `StartOver` the first one. If that run fails below the
item's `max_attempts`, the phase runs again rather than reuse the answer the person
overrode. Later remembered phases use their stored results as usual.

Two items for one subject can be parked on the same answer. A retry of one replaces the
stored result but doesn't unpark the other, which waits for its input to change or for its
own retry.

### Importing and forgetting results

`QueueStore::remember(&result)` is public, so a host that kept its own answers can bring
them along, with `run_id: None` when there is no run to name. `QueueStore::forget(subject)`
removes every phase's result for a subject that was deleted, and `remembered(subject,
phase)` reads one.

To list a queue with each item's stored answer, call `remembered_many(subjects, phase)`
once instead of `remembered` per item. It returns a map by subject. A subject with nothing
stored has no entry, and one given twice has one entry. A stored result that can't be read
is an `Err` in its own subject's entry, so show that item without its answer and use the
rest; the call itself fails only when the whole read does. A store that keeps the trait's
default method reads once per subject and reports every error in the entries.

## Phases and places

For a phase whose `PhaseDef::runs_agents` is true, the runner grants the item a place in
its pool for the phase, then hands it to the run as `start_place`; the run keeps it while it
runs. Any other phase (a `merge:*` pool, say) keeps the place on the item for the whole
phase: the runner renews it each poll and releases it when the phase ends. A phase can
[give it back while its run waits for a person](#giving-the-place-back-at-a-gate).

When such a place is gone while the item's run is still going (it ran out and was reaped, say),
the runner takes it again at the next poll with `PoolStore::reinstate`, ahead of the line and
whatever the capacity, because the work is already happening. The pool may then hold more
places than its capacity, as after a lowered one. Nothing else starts in it until the count is
below the capacity.

A smaller size, 0 included, doesn't stop a run between steps in such a phase: the item holds the
place until the phase ends. The runs of a phase that runs agents, and of one marked to
[give its place back](#giving-the-place-back-at-a-gate), wait at their next step when the pool
has more holders than its size (see [`resource-pools.md`](resource-pools.md#the-step-boundary)),
and the runner resumes them when there is room.

Items line up in queue order, unless the host [ranks them](#choosing-a-waiters-priority)
otherwise. In each pool the runner grants in priority order and stops at the first holder it
can't grant, so a later item never overtakes an earlier one it ranks behind, except an item
the host holds or whose start failed (see
[Holding one item's start](#holding-one-items-start) and
[When a phase's run can't start](#when-a-phases-run-cant-start)).

### Choosing an item's pool

A phase's `PhaseDef::pool` is the same for every item. To give items their own, such as one
merge at a time per repository and branch, answer `pool(item, phase)`:

```rust
fn pool(
    &self,
    item: &QueueItem<MyPayload>,
    phase: &PhaseDef,
) -> Result<PoolKey, QueueError> {
    Ok(match phase.name.as_str() {
        "finish" => PoolKey::scoped(
            "merge",
            format!("{}/{}", item.payload.repo, item.payload.base),
        ),
        _ => phase.pool.clone(),
    })
}
```

Size the keys with a pattern, `PoolSpec::new("merge:*", 1)`: each key gets its own place.
The answer is a concrete key, never a pattern. The default is the phase's pool.

Pools are independent. A full pool, or an admission hold on one, holds back only the items
that resolve to it, and the other items in the phase go on.

**Keep the answer stable while an item is in a phase.** A place already held is renewed and
released under the key it was taken with, whatever the host answers later, and an item still
in line moves to the new pool's line. But a run that is already going may be resumed with
the new key as its `agent_pool`.

The runner asks at every poll about each item that is otherwise ready to start, before
`may_start`, and before it resumes a suspended or dead run of a phase that runs agents. Keep
the method quick and repeatable. An error is logged, holds only that item or run until the
next poll and counts no attempt. An item it keeps from starting shows in
`Runner::start_holds()`.

In a phase that runs agents, the item's pool counts as an agent pool: its starts and resumes
go through admission. The runner learns these keys from the host's answers, for the items
already in such a phase when it starts too. If runs outside the queue also wait in such
pools, list the pattern (`agent:*`) in `RunnerConfig::extra_agent_pools`, so that a key no
item has used since the runner started counts as well.

To show what an item waits for, pass the host's answer to `pool_line(&statuses, &pool,
&item.id)` and set the result as `WaitFacts::pool_line`. `wait_for` then names the concrete
pool, even one nobody uses yet.

`runkon_ops::QueueOps` gathers this and every other `WaitFacts` field for a host that shows its
queue in another process. That process has no `QueueHost`, so it takes the pool the runner put
the item in, and for an item not in a pool yet asks `OpsHost::pool`. A host that overrides
`QueueHost::pool` gives the same answer there.

### Choosing a waiter's priority

A pool grants its waiters by priority, lower first, and among equal priorities in the order
they started to wait. By default an item's waiters rank by its queue position. To rank them
otherwise, such as an approved ticket whose merge holds the base's merge lane ahead of tickets
still starting, answer `pool_priority(item, phase, waiting_since, now)`. Ranking by phase, then
by position:

```rust
fn pool_priority(
    &self,
    item: &QueueItem<MyPayload>,
    phase: &PhaseDef,
    _waiting_since: Option<DateTime<Utc>>,
    _now: DateTime<Utc>,
) -> i64 {
    let rank: i64 = match phase.name.as_str() {
        "finish" => 0,
        "run" => 1,
        _ => 2,
    };
    rank << 32 | item.position
}
```

The runner asks about every pool waiter it creates for a queue item:

- the item's own wait for a place to start a phase, with that phase, as it lines the item up;
- the run a phase starts, whose answer is `RunStart::pool_priority`, and a run the runner
  resumes (a granted place, a dead engine, a person's retry), whose answer is
  `RunResume::pool_priority`, with the phase the item is in. The run's own waits, an agent
  step's say, join with it;
- at every poll, before granting, each waiter of the item: its own, or a suspended run of its
  phase's, with the phase the item is in. Where the answer differs from the waiter's priority,
  the runner sets it with `PoolStore::set_priority`, once; an unchanged answer writes nothing.
  So a ranking that changes while a run waits takes effect at the next poll.

`waiting_since` is when the waiter started to wait. It is given at the per-poll re-rank only,
and is `None` as an item lines up and as a run starts or resumes, when nothing waits yet.
With `now`, it lets a host move up a wait that has gone on long:

```rust
match waiting_since {
    Some(since) if now - since > Duration::hours(2) => rank_ahead(item),
    _ => usual_rank(item, phase),
}
```

Some waiters aren't the host's to rank:

- A run whose gate was answered, and that waits for the place it
  [gave back at the gate](#giving-the-place-back-at-a-gate), isn't asked about: it waits with
  `i64::MIN` plus its item's position, and resumes with the position. To keep it ahead of
  every answer, the runner raises an answer below `HOST_PRIORITY_MIN` (`i64::MIN / 2`) to it,
  so a host that answers `i64::MIN` still ranks behind such runs.
- Waiters of runs started outside the queue keep their own priority; the host isn't asked.

A priority only orders the waiters: a holder is never preempted. A running run's
`pool_priority` stays what it was given when it started or resumed, so a later suspension may
join with an old priority until the next poll re-ranks it.

The runner asks for every waiter at every poll, so keep the method cheap, with no I/O. It
can't fail.

### Giving the place back at a gate

By default an item keeps its place while its run waits at a gate, so one merge that waits for
a sign-off blocks every other merge in its pool. Mark the phase to give the place back
meanwhile:

```rust
PhaseDef::new("finish", "verify-and-merge", "merge:main")
    .finishing()
    .yielding_at_gates()
```

- While the run, or a run nested in it, waits at a gate **for a person** (`human_approval`,
  `human_review`), the engine gives the item's place back and other items can start the phase.
  An automatic gate, such as `pr_checks`, keeps the place. So does a parallel `foreach` while
  any of its child runs still works.
- Once the gate is answered, the run does nothing until the item has a place again. If the pool
  has room, the engine takes it and goes on. If not, the run suspends, and the runner resumes
  it when the place is free.
- An answered run goes **ahead of every item that hasn't started the phase**, whatever their
  positions. Several answered runs go in queue order. The runner keeps the item's turn from the
  poll that sees the answer, also while the run's engine is dead.
- A pool made smaller, to 0 for example, stops the run at its next step in the same way: the
  item's place goes back, the run suspends, and it goes on ahead of the items still to start
  once there is room.
- The run still counts as the item's phase run: the item keeps its claim, and a suspended run
  isn't a failure.

**The workflow must cope with what happened meanwhile.** Other items may have merged, so the
steps after the gate start from a base branch that moved: check, or rebase, again after the
gate. For an item whose workflow can't, answer `true` from `keeps_place_at_gates(item, phase)`.
The runner asks, about marked phases only, when the phase's run starts and when a person's
retry resumes one. The answer is stored with the item (`PhaseMemo::gate_pool`) and holds for
that run. An error is logged, and the item keeps its place. A run that was already going when
the phase was marked keeps its place too.

What the host must do:

- Call `start.apply(&mut exec_config)` and `resume.apply(&mut exec_config)`, which set
  `WorkflowExecConfig::gate_place`, and give the engine the runner's pool store. Without
  either, the place is never given back, as in an unmarked phase.
- When it resumes a run itself, after `RunVerdict::Wait`, set
  `exec_config.gate_place = item.gate_place()`. Without it the run goes on after a gate while
  another item has the place. Set `exec_config.agent_pool` to
  `Some(PoolKey::new(NO_AGENT_POOL))` as well. Without it the run's agent steps take places in
  the engine's agent pool.
- Resume child runs with `FlowEngine::resume_child`, not `resume` (see
  `docs/resource-pools.md`).

Under a pause that holds the phase, a suspended answered run leaves the line and joins it again
when the pause clears; `PauseAllow::FinishPhases` lets it go on in a finishing phase, and
`PauseAllow::StartedRuns` in any phase. If the
place of such a run is lost while a step runs, the run takes it again at its next step: the
runner never takes one over the pool's capacity for it. The mark has no effect on a phase that
runs agents, whose runs give their own places back at every gate.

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

Position is also the priority for pool places, so a block put `First` takes the next place
from an item that is halfway. To go ahead of the items that haven't started and leave the
others where they are, use `Placement::BeforeUnstarted`. It puts the block directly ahead of
the first item in the queue that hasn't started, or last when there is none. The store finds
that item in the same atomic step as the move. Don't look it up yourself and place `Before`
it: the runner may start it in between.

Every phase counts as a start, unless you mark it as preparatory, such as a phase that only
checks a ticket before work begins. `Phases::before_unstarted()` builds the placement from the
marks:

```rust
let phases = Phases::new(vec![
    PhaseDef::new("check", "check-ticket", "check").preparatory(),
    PhaseDef::new("run", "ticket-to-pr", "agent").running_agents(),
])?;
store.enqueue_at(items, phases.before_unstarted(), now)?;
```

The runner treats a preparatory phase as any other. Whether an item has started
(`QueueItem::has_started`) depends on what is stored at that moment, not on its history:

- Not started: a pending item, one in a preparatory phase at any step, and one that waits in
  its first phase that counts with no run and nothing to resume. So an item a person started
  over hasn't started, nor has one put back to waiting after a failed start.
- Started: an item with a live claim for a phase that counts, a run or a gate in such a phase,
  a chosen resume, any later phase, and a done item. For a moment after its last preparatory
  phase ends, an item still has that phase's claim and counts as started.
- A parked item follows the phase state it keeps.

A started item that stands behind an unstarted one ends up behind the block too. Started items
you don't move keep their order among themselves.

A waiter keeps the priority it joined with, so each poll, before granting, the runner sets
the priority of every pool waiter that belongs to a queue item (the item's own waiter, or a
suspended run of its phase) to the host's current
[`pool_priority`](#choosing-a-waiters-priority) answer, the item's current position by
default, with `PoolStore::set_priority`.
The queue and pool stores share no transaction: a `reposition` made after the poll read the
queue is followed by the next poll. A suspended run's `pool_priority` stays what it was when
the run was started or last resumed, so a later suspension may join with an old priority;
the next poll corrects it.

## Removing items and unique keys

To remove items that may be about to start, or to clear the queue, read them and call
`QueueStore::remove_unchanged(items, now)` with the revision read for each
(`ItemRevision::of(&item)`). In one atomic step it removes them all, or none when any of them
changed, is gone or has a live claim, and `RemoveOutcome::Blocked` names each item in the way
and why. The runner claims an item before it creates its run, so an item removed this way
can't be started any more. `QueueStore::remove` removes one item whatever its state: a run it
has goes on with no item. Only a live claim blocks `remove_unchanged`. When the runner was
stopped or the machine slept, an item's claim may have run out while its run goes on, so a
host that must not remove such an item also checks the `phase` in the copy it read.

To keep the same piece of work from being queued twice, give each item a key with
`NewItem::with_unique_key`, such as the ticket's id. At most one item that isn't done has a
given key. A second `enqueue` or `enqueue_at` with the key stores nothing and returns the item
that has it, so compare the returned id with your own to see whether yours was added. The key
is free again once the item is done or removed. To give a key to an item stored before, set
its `unique_key` and call `update`. When two open items already stand for the same work, the
second `update` returns `QueueError::KeyTaken` with the item that has the key, and the host
decides which one to keep.

## `after` holds

An item can wait for another item with `QueueItem::set_after` (or, parked, `retry_after`, which
retries it once the other item is done). The runner releases the hold when the other item is
done, applying the retry option chosen with it, and parks the item as `ParkReason::AfterEnded`
when the other item fails, needs a person or leaves the queue. A hold may not close a cycle.

`set_after_hold` and `retry_after_hold` take an `AfterHold`:

- **A hold on one phase.** `AfterHold::on(other).at_phase("merge")` lets the item run its
  earlier phases as usual and holds only `merge`: the hold applies once the item's next phase
  is that phase or a later one (`QueueItem::after_applies`), and `Wait::After { item, phase }`
  names it. Before then, a hold whose other item is done is released at once, and one that
  ended doesn't stop the earlier phases: the item is parked as `AfterEnded` when it reaches the
  held phase. A phase the item doesn't have, one it is running or gated in, and one it is past
  are refused with `QueueError::InvalidAfter`; waiting in the phase with no run counts as
  before it. A parked item given a phase is retried now, with the retry's `queue.item_retried`
  event (`by_person: true`), and keeps a plain hold on that phase; its send-backs no longer
  count, as after `retry`. The cycle check covers holds with a phase too.
- **A target already done.** A done item is refused unless the hold accepts one
  (`AfterHold::accepting_done()`). The hold is then stored, and the runner's next poll
  releases it the usual way, as when the other item finishes after the hold is set: a parked
  item's retry applies then, with its `queue.item_retried` event, and a plain hold ends with no
  event. An item that isn't in the queue is always refused.

## Admission and holds

Before a phase that runs agents starts, and before a run resumes in such a pool, the
runner asks admission (`admit`, or `admit_run`). `Admission::Held { until, reason }` holds
that pool's grants and resumes until `until`; every other pool goes on. The runner keeps
its holds (`Runner::holds`) and writes them with each heartbeat, so a status command can
read them from `RunnerStore::runner`. A new runner starts with none and asks again.

When the reason for a hold is gone before its time, for example because the user switched
accounts, call `RunnerStore::drop_holds(now)` from any process. The live runner drops all its
holds at its next poll and asks admission again in that poll; a pool the host refuses again is
held again. It returns `false`, changing nothing, when no runner is live. The items the host
holds with `may_start` are left alone: the runner asks about them at every poll anyway.

## Holding one item's start

`may_start(item, phase, now)` lets the host say "not this item yet" without a failure and
without touching other items. `StartGate::Go`, the default, lets the item start.
`StartGate::NotYet { reason }` skips it this poll: it isn't claimed, has no attempt
recorded, and stays out of its pool's line, while later items start in the same poll. It
keeps its place in the queue order, so it goes ahead of them at the first poll after the
host answers `Go`. If an interrupted start left it a claim or a place, the runner gives both
back.

For example, an item shouldn't start while another item for the same repository is merging,
because its worktree would be cut from a base that misses that PR:

```rust
fn may_start(
    &self,
    item: &QueueItem<MyPayload>,
    phase: &PhaseDef,
    _now: DateTime<Utc>,
) -> Result<StartGate, QueueError> {
    if phase.name.as_str() == "run" {
        if let Some(pr) = self.merging_in(&item.payload.repo)? {
            return Ok(StartGate::NotYet {
                reason: format!("PR #{pr} is merging"),
            });
        }
    }
    Ok(StartGate::Go)
}
```

Choose by what the refusal concerns:

| The host returns | What waits | Attempt |
|---|---|---|
| `NotYet` from `may_start` | this item | none |
| `Held` from `admit` | every start and resume in the pool, until the host's time | none |
| `QueueError::Transient` from `prepare`, `launch` or `create_run` | this item, until the next poll | none |
| `QueueError::Transient` from `start_run` | this item, with its run, until `start_grace` passes | none |
| any other error from them | this item | as [`start_failed`](#when-a-phases-run-cant-start) says |

The runner asks `may_start` at every poll, for every item that is otherwise ready, whether
or not its pool has room, and again just before it claims the item, so a rule such as "one
start per repository" sees the starts made earlier in the same poll. Keep the method quick,
since a slow answer delays every item, and repeatable. It isn't asked about items that are
parked, blocked, held by an `after` hold that applies to the phase, claimed by someone else or
paused, nor before a suspended or dead run resumes. An item whose hold names a later phase is
asked about its earlier phases, which it runs as usual.

An error from `may_start` is logged and holds the item, with the error as the reason.

`Runner::start_holds()` lists the items held at the last poll with their reasons, among them
the items whose [`pool`](#choosing-an-items-pool) or
[`fingerprint`](#remembering-a-phases-ending) failed. Set an item's reason as
`WaitFacts::host_hold`, and `wait_for` reports `Wait::Host { reason }`, after a pause and
before a pool wait.

Another process, such as a web server or a status command, reads the same list from the
store. The runner reports it with every heartbeat:

```rust
let record = runner_store.runner()?;
let held = record.as_ref().map_or(&[][..], |r| r.start_holds_at(now));
facts.host_hold = held
    .iter()
    .find(|hold| hold.item == item.id && Some(&hold.phase) == item.next_phase())
    .map(|hold| hold.reason.clone());
```

- `start_holds_at(now)` is empty unless the runner is live. The list is cleared when the runner
  gives its lease up and when another takes it over, but one that crashed leaves it in the
  record until then.
- A poll's heartbeat comes before its starts, so the stored list may be one poll old. A hold
  shows from the next heartbeat on, and an item may still be listed just after it started, so
  match the phase as well as the item. A heartbeat later in the same poll, such as the one
  before a run starts, already carries the new list.
- A stored reason has at most 500 characters; a longer one is cut and ends in `…`.
  `Runner::start_holds()` has it whole.
- The store writes the list only when it changed. Avoid a reason that differs at every poll,
  such as a countdown: each change is a write of the whole list.

`runkon_ops::QueueOps` does this for each item it lists, with the other facts, from one read of
the runner record.

### Transient start errors

When a start fails for a reason that should pass on its own (a fetch that timed out),
return `QueueError::transient` or `QueueError::transient_source`. The runner never asks
`start_failed` about it and counts nothing:

- From `prepare`, `launch` or `create_run`, it gives the claim and place back, goes on to the
  next item in line, and tries the item again next poll. `create_run` may answer this only
  when it created no run.
- From `start_run`, the item stays with its run, which is started again after each
  `start_grace`.

From any other method it is an error like any other.

**Nothing limits the tries.** A `start_run` that always answers `Transient` is called forever,
on purpose: the host says what is transient. A host that wants a limit stops answering
`Transient`.

There is no backoff: during an outage, every waiting item in the pool may try to start once
per poll, and each try emits its claim and pool events again (`pool.waiting`,
`pool.granted`, and the claim's start and end). A host that wants to wait longer answers
`NotYet` from `may_start`.

## A base conflict to resolve at its turn

The host may find, before an approved item's turn, that merging the new base into its work
conflicts, and mean to let its own merge resolve that when the item's turn comes, with no
person. Parking the item would ask a person for nothing, and leaving it as it is hides the
conflict from anyone looking at the queue. Mark it instead: a `BaseConflict` with the
conflicting files and when the host found them.

```rust
let mut item = queue_store.get(&id)?.expect("stored");
item.set_base_conflict(vec!["src/cart.rs".into(), "Cargo.lock".into()], now)?;
queue_store.update(&item, now)?;
```

or, from a process with `runkon_ops::QueueOps`, `ops.set_base_conflict(item, files, now)`.
`clear_base_conflict` removes it, in either form. The `QueueOps` calls are the host's own:
they don't ask `OpsHost::may`, and no HTTP route makes them.

- **It changes nothing about the item's turn.** The item keeps its place, phase, claim and
  pool line. The runner doesn't read the mark: it starts the item as it would without one,
  and the host's merge workflow resolves the conflict when it runs.
- **It is the host's.** No queue transition sets or clears it, not a park, a retry, a phase
  that ends nor closing the item. Setting it is refused on a done or a parked item (a parked
  item waits for a person already); clearing it works in any state. Setting it again
  replaces the files and the time.
- **It shows as a wait.** `wait_for` reports `Wait::BaseConflict` for an item about to start
  a phase, after the item's own waits (a person, a blocker, an `after` hold) and before the
  queue's (the pause, the host's hold on its start, a pool place, a stopped runner, a usage
  hold), so a view tells "approved, with a base conflict to resolve at its turn" from plain
  "approved". A running item, or one with a live claim, waits for nothing here, as before.
  runkon-ops' `ItemView` carries the mark as `base_conflict`, and runkon-http's `GET /queue`
  and `GET /queue/{item}` show it.
- **It needs no person.** `RunOps::needs_person` lists parked items only, so it leaves the
  item out.

When the host's merge fails to resolve the conflict, park the item as for any failure, with
the files in the reason, and clear the mark in the same write:

```rust
item.clear_base_conflict();
item.park(
    ParkReason::NeedsPerson {
        phase: item.current_phase().cloned(),
        run_id: Some(run_id),
        kind: "base_conflict".into(),
        message: format!("merging the base conflicts in {}", files.join(", ")),
    },
    now,
)?;
queue_store.update(&item, now)?;
```

The SQLite store keeps the mark in `runkon_queue_base_conflicts`, added by queue schema
version 10: run `SchemaStore::migrate` at startup.

## Dead runs and `NeedsResume`

A run whose lease has run out while it was running, pending or waiting is dead: its
process is gone. The runner sets it (and its tree) to `NeedsResume` and resumes the root
with `ResumeReason::Died`, including runs started outside the queue. A `NeedsResume` run
left by a previous runner is resumed the same way.

Each run tree is resumed at most `max_resumes` times (3 by default). The count is kept in
the runner store, so it holds across runner restarts, and is cleared when the item's phase
completes. Past the cap, the runner fails the runs and parks the item with
`ParkReason::RunDied`, whose `last_error` says why the host's last resume failed, if it did.

A resume doesn't count when the tree was waiting at a gate for a person as its engine died:
every run of the tree that hadn't ended was waiting, at least one of them for a person, in the
root or a nested run. So a run can wait for days across restarts of the machine. The resume
has to bring the tree back to a gate: if the engine dies again before that, or never starts,
the resume is counted after all, and a run that can't be resumed still parks. Deaths while a
step was running, or while the tree waited only for a pool or an automatic gate, always count.

The runs of one tree renew their own leases, which run out at different times. The runner
resumes a tree once all of them have run out, or at most one lease after it found the first
run dead, so one death is one resume. This holds wherever the tree died, in a step or at a
gate. A dead run with no other run in its tree is resumed at once, and other trees and items
don't wait.

A dead run whose root has ended is never resumed. When the root is `completed`, `failed`,
`cancelled` or `stopped`, the runner ends the dead runs under it, with an error that says their
parent run had ended, and gives their places back. Once no engine holds any run of the tree, its
suspended and pending runs end with them. This counts no resume and doesn't touch the item. Under
a `failed` or `stopped` root the runs become `failed`, so a later retry of the root can still
resume them; under a `completed` or `cancelled` one, which is final, they become `cancelled`. A
root that a retry is just resuming, or whose engine still has its lease, is left for a later poll.

The suspended and pending runs under an ended root end in the same way when no run of the tree is
dead, once no engine holds any run of the tree. A pending run then ends only once it is older than
`start_grace`, since an engine may be about to take it. A suspended root, and a suspended run whose
root hasn't ended, still wait for their place.

A `cancelling` run that no engine holds, because its engine died or it was suspended, is finished
as `cancelled`, after the runs under it that no engine holds. Their places and waiter rows go too.
Its item then goes on as for any cancelled run: the host's `run_ended` is asked, and by default it
is a failed attempt. This holds for runs outside the queue as well. A `cancelling` run whose engine
is alive is left to finish by itself. Before it ends a run, the runner takes the run's lease, so it
never ends one an engine holds. This code is `runkon_queue::cancel::RunEnder`, which
`runkon_ops::RunOps::cancel` also calls to end a run when no runner is live.

A host that ran its own watchdog for dead runs, or resumed `NeedsResume` runs itself at
startup, drops that code: two of them would resume a run twice.

## A paused run

A person can pause the run of an item's phase (`RunOps::pause`, see runkon-flow's
`docs/resource-pools.md`, *Pausing*). The item is not parked and keeps its phase. Its run
is `waiting` on `WaitingOn::Paused` with its places given back, so while the pause request
stands the item gives back any place it holds itself and leaves any line: another item
takes the place. `wait_for` shows `Wait::RunPaused`, ahead of a gate and of any place.

The runner never resumes a run whose root has a pause request:

- a suspended run granted its place leaves the line instead, and is paused at once;
- a tree whose engine died is paused at once (`runkon_flow::pause::pause_now`) instead of
  being resumed, and no resume is counted.

Once a person resumes it (`RunOps::resume`, which clears the request and answers
`RunResumed::Unpaused`), the runner resumes the root at its next poll with
`ResumeReason::Unpaused`, after the agent pool's admission, as for a dead run. The engine
then asks its pools for places again, and suspends on a full one as at any step.

## Reaping

Each poll first renews what the runner's live items hold: the claim of every item whose phase
is running or gated, and the place the item itself holds. What is gone is taken again, except
the place of a run that [gives it back at gates](#giving-the-place-back-at-a-gate). Only
then does it reap the places and claims whose leases ran out (`PoolStore::reap_expired`,
`QueueStore::reap_expired_claims`). So a gap in polling longer than `claim_lease` or
`place_lease`, because the machine slept or the runner was stopped, costs a live item neither,
counts no attempt, and lets no other item start in its pool. An item whose run ended during the
gap moves on as usual.

Still reaped are:

- the places of runs and other holders the runner doesn't renew for (a run renews its own);
- the claim of another claimant, and the place of an item such a claimant holds;
- the claim and place of an item that is parked, or whose start was interrupted before its run
  was recorded.

When the queue's items or the pools can't be read, that poll reaps no places or claims, since a
live item may hold them.
When a store fails to renew a live item's claim, that poll reaps no claims, and when it fails
to renew or take again a place, it reaps no places.

A host may put an item in a running phase itself, with the id of its run, for example when it
moves its data onto runkon-queue. The runner claims the item at its next poll and, in a phase
that runs no agents, takes its place. A later failure of that run counts as an attempt.

A suspended run that no engine holds and that has
neither a place nor a waiter row (its granted place was reaped, or putting it back failed)
joins the pool's waiters again, and the next waiter is granted.

## Events

The runner sends every event through `QueueHost::notify`, after the store change it
reports:

| Event | Name |
|---|---|
| `RunnerStarted`, `RunnerStopped` | `queue.runner_started`, `queue.runner_stopped` |
| `Paused`, `Resumed` | `queue.paused`, `queue.resumed`, when the runner sees the pause set, changed or cleared |
| `PoolWaiting`, `PoolGranted` | `pool.waiting`, `pool.granted` |
| `RunSuspended`, `RunResumed` | `run.suspended`, `run.resumed` |
| `PhaseSkipped` | `queue.phase_skipped`, when the host's `start_failed` lets an item go on without a phase that can't start, instead of `queue.phase_done` |
| `PhaseReused` | `queue.phase_reused`, when a remembered result ends a phase with no run, before the `queue.phase_done` or `queue.item_parked` it causes |
| `PhaseRechecked` | `queue.phase_rechecked`, when an item parked on a remembered answer goes back to its phase because its fingerprint changed |
| `ItemSentBack` | `queue.item_sent_back`, when an item is sent back to an earlier phase, with the phases and the record |
| `BeingFixedEnded` | `queue.being_fixed_ended`, when a parked item's being-fixed mark runs out: the runner clears it at its first poll at or after the mark's `until`, also while paused, and sends the mark with the park's `reason` and `options`, as `queue.item_parked` has them. A mark renewed meanwhile stays. Not sent when a person clears the mark, or a retry, close or removal ends it |
| the item's own events | `queue.phase_started`, `queue.item_gated`, `queue.item_parked`, … |
| `Empty` | `queue.empty`, once each time every item is done or parked |

`queue.item_gated` is sent once for each gate the item's run waits at, also when a second
gate opens before the runner saw the first one answered. A gate is its step row
(`GateWait::step_id`), so a later round of the same step is another gate, and a run resumed
at its gate after its engine died is still at the same one.

`run.suspended` is reported at most once per suspension per runner. A run's own process
still emits runkon-flow's `EngineEvent::RunSuspended`.
