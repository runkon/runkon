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

## Starting a run with a place

Two `WorkflowExecConfig` fields let a scheduler hand a run what it needs at start.
runkon-queue's runner sets both (see `docs/queue-runner.md`).

- **`start_place: Option<Place>`.** Once the run's lease is taken and before its first
  step, the engine hands the place to the run with the pool store's fenced `transfer`
  (as `Holder::Run { run_id, step: "<start>" }`) and makes it the run's own place. The
  first step that needs that pool keeps it, so the run never waits behind the place its
  own queue item held. A stale place (released or reaped meanwhile) or a store error is
  logged and the run goes on, taking places as usual. Only the run it is given to adopts
  it: children never do. Without a pool store it is ignored.
- **`agent_pool: Option<PoolKey>`.** Overrides the engine's agent pool for this run and
  its children: a `call` or `parallel` with no `resource` takes its place there. A
  queue's `check` phase sets it to `check`, so a check's agent steps never wait for the
  `agent` pool.

## The step boundary

Before a step runs (after its resume skip check, so a completed step takes nothing), the
engine compares the pool the step needs with the one place the run holds:

1. **The same pool:** keep the place. Consecutive steps on one pool share it.
2. **No pool:** release the place, if any.
3. **Another pool:** release the place, then `acquire` the next. Granted: go on in the
   same process. Not granted: suspend.

A `parallel` or `foreach` step's place is taken before the block and kept until the next
step's check, so it is held for the whole block. The calls in a `parallel` block take no
place of their own.

Places are renewed by the run's lease-refresh thread and released when the run ends,
whatever the outcome (completed, failed, stopped, cancelled), and when it suspends. A run
that dies holding a place leaves it to expire with its lease; call `reap_expired` to free
it. A place reaped while its run is still alive is logged, and the next step that needs
the pool takes a place again.

## Child runs inherit places

A `call workflow` or `foreach` child that needs a pool its run tree already holds (the
parent's step resource, or an ancestor's) uses that place instead of taking its own, so
a parent holding a capacity-1 pool never blocks its own child. It takes places only in
pools no ancestor holds.

The pools travel in `ChildWorkflowContext::held_pools`. `FlowEngine::run_child` copies
them into a new child. To resume a child, a `ChildWorkflowRunner::resume_child`
implementation calls **`FlowEngine::resume_child(def, state, parent_ctx)`**, not
`FlowEngine::resume`: `resume` doesn't carry them, and the child could suspend on a pool
its parent holds.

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
   the run.
2. Resume the **root** of the run tree with `FlowEngine::resume`. It takes a new lease,
   skips completed steps and goes on from the waiting step; the step's first `acquire`
   returns the granted place. A `call workflow` or `foreach` step whose child suspended
   reuses its waiting step row and resumes the child.
3. Pass the run's inputs on resume as for any resume: the store doesn't keep them, and a
   templated `resource` needs them.

A run never waits while holding a place. If the resumed root must take a pool of its own
again (its `call workflow` step's `resource`, say) and that pool is full, it gives back
the place granted to its descendant and suspends on its own pool. Fairness across such
bounces is not handled yet.

## `always` never suspends

A step in an `always` block (or a child run started from one) that needs a full pool
waits in-process instead: it asks again every `poll_interval`, with the run's lease kept
alive by the refresh thread. Cancelling the run ends the wait and removes its waiter row.
An `always` step in a child run may wait while its ancestors hold places.

## What the host owns

- **Granting places** to waiting runs (`grantable`, then `acquire`) and resuming them.
- **Reaping**: call `reap_expired` periodically so a dead run's place is freed.
- **Cancelling a suspended run**: no engine owns it, so `FlowEngine::cancel_run` can't
  reach it. Set its status yourself and call `cancel_wait` for its waiter row.
