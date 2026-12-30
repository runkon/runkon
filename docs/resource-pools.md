# Resource pools in runkon-flow

A host can make workflow runs take and give back places in resource pools (runkon-pool's
`PoolStore`) as they move from step to step. A run whose next step needs a place in a
full pool doesn't block: it **suspends**, and the host resumes it once the place has been
granted. This page is for hosts embedding runkon-flow. The design is in
[`design/queue-and-pools.md`](design/queue-and-pools.md).

## Declaring a resource

`resource = "<pool key>"` names the pool a step needs a place in:

```
call implement { resource = "agent" }
script merge { run = "merge.sh"  resource = "merge:{{repo}}/{{base}}" }
call workflow release { resource = "simulator" }
parallel { resource = "simulator"
  call ios_tests
  call android_tests
}
foreach tickets { over = tickets  max_parallel = 3  workflow = fix  resource = "lane" }
```

- It is allowed on `call`, `script`, `call workflow`, `parallel` and `foreach`. Anywhere
  else (a gate, a loop, `meta`, a call inside `parallel`) it is a parse error that says
  where it is allowed.
- The key may use the workflow's inputs (`{{repo}}`); they are filled in when the step
  runs. A key left with an unresolved `{{…}}` fails the run.
- **Defaults** when a step declares none:

  | Step | Needs |
  |---|---|
  | `call` | the host's agent pool |
  | `parallel` | one place in the agent pool, for the whole block |
  | `script`, `call workflow`, `foreach` | nothing |
  | gates | nothing: a waiting gate never sits on a place |

  The agent pool is the run's `agent_pool`, or the engine's when the run sets none. A run
  with [`NO_AGENT_POOL`](#starting-a-run-with-a-place) has none: its `call` and `parallel`
  steps then need nothing.

  `if`, `unless`, `while`, `do`, `always` and `stop` take no place themselves; the steps
  inside them do.

A workflow with no `resource` keys behaves as before, except that its agent steps pass
through the agent pool.

## Configuring the engine

```rust
let store: Arc<dyn runkon_pool::PoolStore> = Arc::new(InMemoryPoolStore::new(specs)?);
let engine = FlowEngineBuilder::new()
    .pool_store(store)
    .agent_pool("agent") // the default
    .build()?;
```

- Without a pool store, steps take no places and `resource` keys are ignored, so a host
  that doesn't use pools keeps working unchanged.
- The engine that runs child workflows (the one your `ChildWorkflowRunner` uses) needs
  the same pool store.
- `WorkflowExecConfig::pool_priority` (default 0) is the priority every `acquire` of the
  run asks with: lower values are granted first. Children inherit it with the rest of the
  config. runkon-queue sets it from the item's position.
- A place's lease is the run's `lease_ttl_secs`.

## Pool capacity: stored defaults and live changes

A pool store keeps each key's or pattern's capacity as a stored **default** and an
optional **override**, so a host can change capacity while it runs and every process on
the store enforces the same number.

- **Defaults come from config.** The `PoolSpec`s given to `InMemoryPoolStore::new`,
  `SqlitePoolStore::open` or `open_checked` are recorded as defaults every time a store
  is opened: the last open wins. A changed config applies when the next process starts.
  A process started with an old config puts its old defaults back, so **restart every
  process that opens the store after a config change**, as you already must after a
  schema change.
- **A default stays until you change it.** When a later open no longer lists a key or
  pattern, its default is kept and stays in force (`status()` shows it), because another
  process may still use it. Override it, or set it to 0, if it should no longer apply.
- **Live changes.** `set_capacity(key_or_pattern, capacity, until, now)` writes the
  override, which wins over the default; `reset_capacity(key_or_pattern, now)` clears it, so
  the stored default applies again everywhere. An open never touches an override, so it survives
  restarts. Every call (`acquire`, `reacquire`, `reinstate`, `join`, `set_priority`, `grantable`,
  `status`, `sizes`) reads the capacity in force inside its own atomic step.

```rust
let now = Utc::now();

// Allow a second agent place for an hour. The default applies again after it by itself.
let until = now + Duration::hours(1);
store.set_capacity(&PoolKey::new("agent"), 2, Some(until), now)?;

// Hold all new merge work while a release runs, until someone resets it.
store.set_capacity(&PoolKey::new("merge:*"), 0, None, now)?;
// ... later ...
store.reset_capacity(&PoolKey::new("merge:*"), Utc::now())?;
```

- **A time limit** (`until`) ends the override by itself. It counts while `now` is before
  `until`, and no longer at exactly `until`. From then on every call, in every process, works
  as if the override were cleared: no runner and no reset is needed. The configured size then
  counts at each run's next [step boundary](#the-step-boundary). `now` is the time the caller
  passes, so hosts on one store should have clocks that agree.
  - Each `set_capacity` replaces the whole override, so `until: None` removes an earlier
    limit.
  - An `until` that isn't after `now` is refused (`PoolError::InvalidUntil`) and changes
    nothing.
  - `reset_capacity` after the limit has passed returns `false`: there was no override left to
    clear.

- **Raising** capacity makes waiters grantable at once, in grant order: the host's next
  `grantable` (or the queue runner's next pass) names them, and `acquire` grants them.
- **Lowering** capacity takes no place back at once. Current holders keep their places and can
  renew them; new holders wait until the count is below the new capacity. A run over the new
  size gives its place back at its next step, and only as many runs do as are over it (see
  [the step boundary](#the-step-boundary)).
- **`reinstate(pool, holder, lease, now)`** can put a pool over its capacity too. It is for a
  holder whose work is already going but whose place may have run out: it renews the place,
  or grants a new one whatever the capacity and the line. Don't start work with it; that is
  what `acquire` is for.
- **0** is allowed: every new `acquire` waits, and a run in the pool finishes the step it is in
  and doesn't start another one there. So 0 lets the work that goes on finish its step and
  starts nothing new, until the size is raised.
- An override on a pattern (`merge:*`) sizes each concrete key it matches. **An exact key
  wins over any pattern, whatever each has:** when `merge:main` has only a default and
  `merge:*` has an override, the default of `merge:main` sizes it. Among patterns the longest
  wins.
- `set_capacity` on a key with no default makes it known. `reset_capacity`, or the end of its
  time limit, makes such a key unknown again unless a pattern matches it.
- `status(now)` reports, per pool, its `size`, one `PoolCapacity`: `Limited` with the
  `places` in force, the `default` and the `live` size with its `until`, so it says which
  applies and how long; `Unlimited`; `External`; or `NotConfigured` when nothing sizes the
  pool. `sized_by` is the key or pattern the size comes from, and so the one to pass to
  `set_capacity` or
  `reset_capacity`: for the pool `merge:a` it may be `merge:*`, and changing that resizes
  every pool it sizes. It is `None` when nothing matches the pool.
- `sizes(now)` reports every stored key and pattern with the same `size`, also when no
  pool uses it. `status` shows a pattern only through the pools in use, so use `sizes` to show
  or find `merge:*` while nothing merges. `PoolSize::sizing` picks the entry that sizes a pool.
- A `Place` has `granted_at`, when its holder got it. A renewal keeps it, and a `transfer` sets
  it, so it says how long the current holder has had the place.
- To let people see and change pools from a CLI, a terminal UI or a web app, use
  [`runkon-ops`](../runkon-ops/README.md): its `PoolOps` adds labels, the check for a mistyped
  key, a capacity limit and refusals with stable codes. For a web or phone app,
  [`runkon-http`](../runkon-http/README.md) has the same as routes to mount in your server.
- **SQLite needs `migrate`.** Capacity lives in the `runkon_pool_specs` table, added by
  pool schema version 2; version 3 added the time limit to it. `migrate` brings a database to
  the current version, keeping its places, waiters and capacities, and records the store's
  specs as defaults. Overrides set before version 3 have no time limit. Opening a database
  never changes its schema. Until a host migrates, `set_capacity` and `reset_capacity` fail,
  and a store sizes pools by the stored capacities (version 2) or by the specs it was opened
  with (version 1).
- **Upgrade every process that opens the database** along with the migration. An older build
  refuses to open a migrated database, but one that already had it open goes on: it ignores
  time limits, and its `set_capacity` leaves an earlier override's time limit in place.

## Unlimited and external pools

Some pools need no limit: their holders wait on something outside the host, such as a pull
request's CI checks, a network service or another system's answer, and a pool is how a host
shows who waits on what. A spec can make its key or pattern **unlimited**, or **external**,
which implies unlimited:

```rust
let specs = vec![
    PoolSpec::new("agent", 4),
    // Steps that wait on outside sources.
    PoolSpec::new("ci:*", 0).external(),
    // No limit, and nothing outside: holders are only listed.
    PoolSpec::new("lane:*", 0).unlimited(),
];
```

- **Every holder gets a place at once.** `acquire` and `reacquire` grant at once, nobody
  waits, and a holder keeps its place however many others hold one. The pool still lists its
  holders, so `status` shows each one, its step and since when it holds (`granted_at`).
  `grantable` names every waiter left in line, as from when the pool was limited.
- **Statuses say so.** `PoolStatus` and `PoolSize` report a `size` of kind
  `PoolCapacity::Unlimited`, or `PoolCapacity::External` for an external pool, which has no
  places, default or live size. A host can label an
  external pool's card "Waiting on outside sources". Every `Place` a store returns has
  `external` set, from the specs in force.
- **Its size can't be set.** `set_capacity` and `reset_capacity` refuse a key or pattern
  stored as unlimited, and a concrete key an unlimited pattern sizes, with
  `PoolError::Unlimited` ("pool … is unlimited: its size can't be set"), and change nothing. A
  limited key under an unlimited pattern, or a new pattern, can still be sized. runkon-ops
  refuses the same as `pool_unlimited`.
- **The spec decides.** The last open wins here too: an open that records a key as unlimited
  clears the override it had, which could neither count nor be reset there, and a later open
  that lists it as limited makes it limited again, with no override. A spec's `size` is one
  `SpecCapacity` (limited with its places, unlimited or external); `PoolSpec::new(key, 0)` then
  `.unlimited()` or `.external()` builds one, and the places given to `new` are dropped.
- **SQLite needs `migrate`** to pool schema version 5, which adds the `unlimited` and
  `external` columns to `runkon_pool_specs`. Until then every pool there is limited, an
  unlimited or external spec included.

**The external wait.** A run whose own place is in an external pool waits on an outside
source, not working, so runkon-flow records it as an `external` wait of the run in
`workflow_run_waits`, the table [`runkon-stats`](../runkon-stats/README.md) reads to take waits
out of a run's working time:

- Each step that uses the place gets a wait of its own, with the step's row and the pool's
  key as its detail. It opens when the step's row is written, after its
  [boundary](#the-step-boundary), and closes at the next boundary (also when that step keeps
  the place) or when the run gives the place back: a gate, the run's end or suspension, a
  cancel. A step's retries share its wait.
- A wait an engine that died left open is closed when the run starts again, so that downtime
  counts as waiting outside.
- A place a host acquires itself (a queue item's phase), the gate place and a place a child
  run inherits from its parent record nothing: only the run that holds the place does. Nor do
  gates that wait on outside sources (PR checks and the like): their gate rows already give
  their time.
- A failed write is logged and never fails the step, as for every wait.

## A process outside any run

A host may want a process that isn't a workflow run to take a place: a script that wraps one
command (a UI test suite that needs the one simulator, say), started by an agent's tool call
or by a person in a terminal. It waits in line with the runs, holds the place while the
command runs, and loses it when the process dies. Its holder is `Holder::process(id, label)`:
`id` is the host's (unique among live processes), and `label`, such as the command, is shown
with it and isn't part of its identity.

```rust
let me = Holder::process(process_id, "make ui-test");
let simulator = PoolKey::new("simulator");
let lease = Duration::seconds(30);
pools.join(&simulator, &me, priority, Some(lease), now)?;
let place = loop {
    if let Some(place) = pools.acquire(&simulator, &me, priority, lease, now)? {
        break place;
    }
    sleep(5s);
    if !pools.renew_wait(&simulator, &me, lease, now)? {
        // Reaped from the line (it slept past its lease): ask again, or stop.
    }
};
// Run the command, renewing the place every few seconds, then give it back.
```

- **It lives by its leases.** A process waiter has a lease too (`Waiter::lease_until`):
  `join` needs `Some(lease)` for a process (and `None` for a run or queue item), and
  `renew_wait` and each `acquire` while it waits move it on, keeping its priority and
  `waiting_since`. `reap_expired` removes a waiter whose lease ran out, in the same step as the
  expired places, so a process that dies leaves the line. A run or queue item waiter has no
  lease and is never removed this way.
- **It takes its place itself.** `acquire` grants it only when fewer waiters than the free
  places rank ahead of it, by priority and then `waiting_since`, as for any holder. Its
  wrapper polls `acquire` every few seconds.
- **The queue runner leaves it alone.** Its grant pass never grants, drops or ends a process.
  When it reaches a process waiter it grants nobody behind it in that pool, and leaves the
  free place for the process's next `acquire`.
- **A reaped place stays lost.** A process that slept past its place's lease gets
  `Fenced::Stale` from `renew`, which never takes a place, so the pool never holds more than
  its capacity because of it. It waits in line again with `acquire`, or stops: the host
  decides. `reinstate` is for work already going inside a run, not for this.
- **Views show it.** runkon-ops and runkon-http show it as `kind: "process"` with its `id` and
  `label`, labelled by its own label unless the host's label hook names it.
- **SQLite needs `migrate`** to pool schema version 6, which rebuilds the place and waiter
  tables so `holder_kind` allows `process`, and adds the waiters' `lease_until`. Until then
  every call with a process holder fails with an error naming `migrate`.

## Pool ids

A pool key is whatever the host chose and may contain a `/`, so it can't go into a URL path as
it is. `PoolKey::id()` gives a `PoolId` that can, and `PoolId::key()` gives the key back:

```rust
let id = PoolKey::new("merge:shop/release/1.2").id();
assert_eq!(id.as_str(), "merge:shop~2Frelease~2F1.2");
assert_eq!(PoolId::parse("merge:shop~2Frelease~2F1.2")?.key(), PoolKey::new("merge:shop/release/1.2"));
```

- ASCII letters, digits and `:`, `.`, `_`, `-`, `*` stay. Every other byte of the UTF-8 text,
  `~` included, becomes `~` and two upper-case hex digits.
- Each key has exactly one id. Parsing (and deserializing) refuses anything else with
  `PoolError::InvalidPoolId`, such as `a~2fb` or `a/b`.
- Nothing is stored: the id is worked out from the key.
- Don't name a pool `.` or `..`: URL clients collapse those path segments.

## Starting a run with a place

Two `WorkflowExecConfig` fields let a scheduler hand a run what it needs at start.
runkon-queue's runner sets both (see `docs/queue-runner.md`).

- **`start_place: Option<Place>`.** Once the run's lease is taken and before its first
  step, the engine hands the place to the run with the pool store's fenced `transfer`
  (as `Holder::Run { run_id, step: "<start>" }`) and makes it the run's own place. The
  first step that needs that pool keeps it (unless the pool has more holders than its size by
  then), and the place takes that step's name, so the run never waits behind the place its
  own queue item held. A stale place (released or reaped meanwhile) or a store error is
  logged and the run goes on, taking places as usual. Only the run it is given to adopts
  it: children never do. Without a pool store it is ignored.
- **`agent_pool: Option<PoolKey>`.** Overrides the engine's agent pool for this run and
  its children: a `call` or `parallel` with no `resource` takes its place there. A
  queue's `check` phase sets it to `check`, so a check's agent steps never wait for the
  `agent` pool. Two values don't name a pool for the run:
  - `None`, the default, means the engine's agent pool, **not** "no pool". That holds for a
    run with a `gate_place` too.
  - `Some(PoolKey::new(NO_AGENT_POOL))` (`runkon_flow::types::NO_AGENT_POOL`, the empty key)
    means no pool: the run's agent steps take no place. runkon-queue passes it for a phase
    that doesn't run agents, whose item already holds the phase's place.

  A step's own `resource` takes a place in the pool it names in every case.

## A place held for the whole run tree

`WorkflowExecConfig::gate_place: Option<GatePlace>` names a place somebody else holds while the
run works, such as the queue item whose phase it is: the `pool`, the `holder` and the
`priority` to ask with. The run and its children work only while that holder has the place:

- Before a step that does anything (`call`, `script`, `parallel`, `foreach`, a new
  `call workflow` child, a quality gate, an automatic gate), the engine calls `reacquire` for the
  holder, which keeps the place it has or grants one. When the pool is full the run suspends,
  with the **holder** in the pool's line, not the run. In `always` it waits in-process.
- The pool's size counts here too, as at [the step boundary](#the-step-boundary): when the pool
  has more holders than its size, the holder's place goes back and the run suspends. That
  happens only while no other run of the tree works, because such a run works under the place.
  So a parallel `foreach` whose child runs always overlap may keep the place past a smaller size
  until the fan-out ends.
- While no run of the tree works and one waits at a gate for a person, the gate's poll loop
  releases the place. A child that works, beside another that waits at its gate, keeps it.
- A `call workflow` step that resumes its child asks for nothing itself, so a tree whose engine
  died at a gate gets back to the gate without a place. A `foreach` step asks for the place
  first, also when it resumes its children.
- A step whose `resource` is the same pool uses this place and takes none of its own.
- It says nothing about the agent pool: a `call` or `parallel` with no `resource` still takes a
  place there as well, unless the run's `agent_pool` is `NO_AGENT_POOL` or this same pool.

The engine doesn't renew the place, nor release it when the run ends or suspends: its owner
does. Set the field on every start **and resume** of the root run; without it the run goes on
after a gate with no place. It does nothing without a pool store.

The runs of a tree share the place through `ChildWorkflowContext::gate_hold`, an opaque
`GateHold` that `FlowEngine::run_child` and `FlowEngine::resume_child` copy into the child. It
works within one process only.

## The step boundary

Before a step runs (after its resume skip check, so a completed step takes nothing), the
engine compares the pool the step needs with the one place the run holds:

1. **The same pool:** keep the place, while the pool has no more holders than its size now.
   Consecutive steps on one pool share it, and it takes the name of the step that uses it, so
   `status` shows the step that runs. When the pool has more holders than its size, give the
   place back and go on as in 3: the run waits in line and suspends.
2. **No pool:** release the place, if any.
3. **Another pool:** release the place, then `acquire` the next. Granted: go on in the
   same process. Not granted: suspend.

Rule 1 is one call, `PoolStore::reacquire`, which counts the holders and keeps the place or
gives it back in one atomic step. With three holders and the size lowered to 2, exactly one run
gives way, the first to reach a boundary, also when all three get there together. It waits with
its `pool_priority`, from that moment on, in the pool's normal order.

- **A running step is never stopped.** A smaller size counts only at the next boundary.
- A holder whose lease ran out counts until it is reaped, so a run may give way to a dead one and
  go on after the reap.
- A pool can also be over its size because of `reinstate`. A run in it then gives way just the
  same.
- If the store fails, the step fails as it does when asking for a place fails.

A step whose place is in an [external pool](#unlimited-and-external-pools) gets an `external`
wait from its row until the next boundary.

A `parallel` or `foreach` step's place is taken before the block and kept until the next
step's check, so it is held for the whole block. The calls in a `parallel` block take no
place of their own. A `parallel` block with no call left to run, because each one completed
before a resume or is skipped by its `if`, takes no place.

Places are renewed by the run's lease-refresh thread and released when the run ends,
whatever the outcome (completed, failed, stopped, cancelled), and when it suspends. A run
that dies holding a place leaves it to expire with its lease; call `reap_expired` to free
it. A place reaped while its run is still alive is logged, and the next step that needs
the pool takes a place again.

A run cancelled while a script step runs stops the script (see
[script steps](script-steps.md#cancel-and-timeout)), so it frees the step's place within the
10 s grace period, not when the script would have ended.

## Giving the place back during long tool calls

An agent step holds its place for the whole step, also while its agent only waits for a
tool call, such as a test suite that runs for minutes. A place in the agent pool usually
stands for model use, and a waiting agent uses none. With this setting on, the step gives
its place back while its agent waits for long tool calls, and takes it back the moment the
agent works again. It is off by default.

```rust
use runkon_flow::LongToolCalls;
let engine = FlowEngineBuilder::new()
    .pool_store(store)
    .long_tool_calls(LongToolCalls::GiveBackAfter(Duration::from_secs(60)))
    .build()?;
```

`WorkflowExecConfig::long_tool_calls` overrides the engine's setting for one run and its
children: `Some(LongToolCalls::Hold)` keeps the places, `Some(GiveBackAfter(d))` gives
them back, `None` (the default) uses the engine's. No pool name or tool name is built in.

**When.** The place is given back while every open tool call of the step's agent has gone on
longer than the threshold and none runs a subagent: a subagent counts as working, so a call
that runs one never gives the place back. It comes back as soon as that stops being true:
a call ends, or a new one starts. The run takes it with `PoolStore::reinstate`, whatever the
pool's size and whoever waits, so the agent is never stopped or delayed: making it wait could
outlast its tool's timeout and the model's prompt cache.

**Which places.** Only a place the run holds itself for one agent: that of an agent `call`
step, in the pool the step needs. A `parallel` block's place (one place for several agents),
a parent's or `foreach`'s place a child uses, and the gate place are never given back. Nor
is anything for scripts, gates and `call workflow` steps, nor a place in an
[unlimited pool](#unlimited-and-external-pools): giving it back frees nothing, and for an
external pool it would split the step's external wait.

**The host's part.** The engine only hears about tool calls the agent executor reports. For
such a step it puts a `ToolCallReporter` in `ActionParams.extensions`; an executor reports
each call's start (with whether it runs a subagent) and end to it. For an agent run through
runkon-runtimes, wrap the runtime's event sink with `runkon_flow_executors::with_tool_call_reporter`:

```rust
let ctx = ClaudeAgentContext {
    event_sink: with_tool_call_reporter(host_sink, &params.extensions),
    // ...
};
```

The Claude runtime reports its agent's tool calls (`RuntimeEvent::ToolCallStarted` and
`ToolCallEnded`, with `Task` and `Agent` calls as subagents). A runtime that can't tell
reports none, and its steps keep their place as before.

**Going over the size.** While a place is away, the pool may grant it to another run. When
the first run takes its place back, the pool holds more places than its size, for a while.
That is bounded by the runs in flight: each extra holder is a run whose agent was granted a
place inside the size. While a pool is at or over its size the store grants nobody new
(`acquire`, `reacquire`, `grantable`), and at their next step boundary the runs over the size
give way through `reacquire` (rule 1 above), so the pool drains back to its size by itself.
A run gives its place back, and takes it back, whatever the pool's count: giving it back
lowers the count and grants nobody who shouldn't have it.

**`status`.** While a run's place is away, `status` doesn't list the run as a holder: the
place is really released.

**Races.**

- When the step ends, however it ends (completed, failed, cancelled, timed out), no later
  report changes anything. A place given back by then stays given back: the run holds none,
  `release_all` has nothing to release, and the next step that needs the pool asks for one
  at its boundary, as any run does (and may wait or suspend). A retry of the step asks for
  it before it starts.
- After a cancel or a timeout, or when the run lost its lease, a call that ends doesn't take
  the place back.
- An engine that dies while the place is away leaves nothing behind: the store has no place
  for the run. A resumed run takes places at its boundaries as usual. One that dies after
  taking it back leaves a place with the run's lease, which expires and is reaped as any
  other.
- A store error while giving the place back or taking it back is logged, and tried again a
  moment later (every quarter of the threshold, at most every second).

## Child runs inherit places

A `call workflow` or `foreach` child that needs a pool its run tree already holds (the
parent's step resource, or an ancestor's) uses that place instead of taking its own, so
a parent holding a capacity-1 pool never blocks its own child. It takes places only in
pools no ancestor holds.

The parent's place stays held until the child ends, because the parent reaches no step boundary
before that. So the child's steps in that pool go on also when its size is set to 0 meanwhile.
The parent gives the place back at its own next step.

The pools travel in `ChildWorkflowContext::held_pools`. `FlowEngine::run_child` copies
them into a new child. To resume a child, a `ChildWorkflowRunner::resume_child`
implementation calls **`FlowEngine::resume_child(def, state, parent_ctx)`**, not
`FlowEngine::resume`: `resume` doesn't carry them, and the child could suspend on a pool
its parent holds, or go on after a gate without the run tree's
[gate place](#a-place-held-for-the-whole-run-tree).

## Suspending

When the next pool is full the run suspends. Suspending is not an ending:

- the run goes `waiting` with `WaitingOn::Resource { run_id, pool, step, since }`, and the
  pool keeps the run's waiter row (with the run's priority);
- its `always` block does not run;
- its places and its lease are released, so any engine can resume it;
- `EngineEvent::RunSuspended { run_id, pool, step }` is emitted;
- the engine returns `Ok(WorkflowResult)` with `suspended: Some(RunSuspension)` and
  `all_succeeded: false`. Check `suspended` before `all_succeeded`.

A run that is already `cancelling` when it would suspend finishes `cancelled` instead.

**In a run tree** the suspension travels up. The child suspends; its `call workflow` or
`foreach` step goes `waiting` and its parent suspends too, releasing its own lease and
places, and so on up to the root. Every run in the chain is `waiting` with the child's
`WaitingOn::Resource` (its `run_id` names the run that actually waits). A `foreach` lets
its children that are already running finish first; children not started yet start
after the resume. When several children suspend, the first one is reported.

## Resuming

1. Your scheduler grants the place: when `grantable(pool)` names the waiting run's
   holder (`Holder::Run { run_id, .. }`), call `acquire` for it, so the place is held for
   the run. A run that waits for its `gate_place` is in line as that place's holder.
2. Resume the **root** of the run tree with `FlowEngine::resume`. It takes a new lease,
   skips completed steps and goes on from the waiting step, which keeps the granted place.
   If the pool has more holders than its size by then, the run gives the place back and
   suspends again. A `call workflow` or `foreach` step whose child suspended
   reuses its waiting step row and resumes the child.
3. Pass the run's inputs on resume as for any resume: the store doesn't keep them, and a
   templated `resource` needs them.

A run never waits while holding a place. If the resumed root must take a pool of its own
again (its `call workflow` step's `resource`, say) and that pool is full, it gives back
the place granted to its descendant and suspends on its own pool. The engine finds that
place in the pool store and the run store, so it is given back also when the host set the
root to `running` before the resume, which clears its `waiting_on`. Fairness across such
bounces is not handled yet.

## Pausing

A person can pause a run tree at its next step (`RunStore::request_pause` on the root, or
`RunOps::pause` in runkon-ops). The engine reads the request at each step boundary, at each
poll of a waiting gate, before a retry, and between the branches of `parallel` and the
items of `foreach`; it never stops a step that is running. A pause is a suspension of its
own kind:

- the run goes `waiting` with `WaitingOn::Paused { run_id, by, reason, step, since }`,
  where `step` is the step it paused before; the root of a paused tree shows `Paused`
  (it ranks ahead of every other wait);
- `RunSuspension::kind` is `SuspensionKind::Paused { by, reason }` (`RunSuspension::pool()`
  is `None`), and `EngineEvent::RunPaused { run_id, by, reason, step }` is emitted;
- as for a pool, its places and lease are released, and its `always` block, `on_fail` and
  retries don't run because of it. A pool suspension seen while a request stands becomes a
  pause at the same step, and the run leaves the pool's line: a paused run waits in no line.
- a gate that waited keeps its waiting step row, so it can still be answered; the answer
  is read when the run resumes.
- `parallel` and `foreach` let the branches or items already running finish and start no
  more. A `call workflow` child pauses at its own boundary, and its parents with it.
- the `always` block is never paused: once the body has ended the run ends, and its
  terminal write clears the request.

A tree no engine holds (suspended on a pool, at a gate with no engine, or whose engine
died) is paused at once by `runkon_flow::pause::pause_now`, which takes each run's lease
in turn, takes it out of every pool's line, gives back its places and sets it `Paused`.

Nothing resumes a run with a pause request by itself: a host's pool grant and a queue
runner's dead-engine resume skip it. To continue it, resume the root with
`FlowEngine::resume`: it clears the request, emits `RunUnpaused { by }` after
`RunResumed`, and goes on from the step it paused before, asking its pools again. A request
cleared before it took effect (`clear_pause_request`) is simply taken back.

## `always` never suspends

A step in an `always` block (or a child run started from one) that needs a full pool
waits in-process instead: it asks again every `poll_interval`, with the run's lease kept
alive by the refresh thread. It also waits when the pool has more holders than its size, so
with the size at 0 it waits until the size is raised or the run is cancelled. Cancelling the
run ends the wait and removes its waiter row. So does setting the host's shutdown flag
(`WorkflowExecConfig::shutdown`), within 50 ms: the run then ends cancelled with
`CancellationReason::EngineShutdown`, and a cancelled run can't be resumed. The engine only reads
the flag, so cancelling one run doesn't affect others that share it.
An `always` step in a child run may wait while its ancestors hold places.

## What the host owns

- **Granting places** to waiting runs (`grantable`, then `acquire`) and resuming them.
- **Reaping**: call `reap_expired` periodically so a dead run's place is freed, and a dead
  process's waiter row with it.
- **Cancelling a suspended run**: no engine owns it, so `FlowEngine::cancel_run` can't
  reach it. Set its status yourself and call `cancel_wait` for its waiter row.
