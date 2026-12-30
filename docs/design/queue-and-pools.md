# Design: resource pools, suspendable runs and the queue library

Status: **agreed** (owner review, 2026-12-17). Sub-tickets 1-4 shipped in runkon 0.16.0-alpha, with #279 in 0.17.0-alpha; 5-9 are filed. Covers #264 (the queue library), #267 (resource pools) and the engine changes from the #266 read that both depend on. Once agreed, the work splits into the numbered sub-tickets at the end.

## Problem

A host runs each queued item's whole workflow inside one slot. In conductor, the queue's single slot is held for the full `ticket-to-pr` run, so while one run spends 10 minutes in an iOS UI suite (one measured implement step: 14m45s in commands, 42s of model time), the agent budget sits idle and nothing else can start. Each scarce resource is limited in its own way today:

| Resource | Today's limit | Size |
|---|---|---|
| Agent steps (one account's usage window) | the queue's `max_concurrent`, plus a usage admission check | 1 |
| A device simulator | a file lock in a repo's test script | 1 per simulator |
| Merges | a merge lane per repo and base branch | 1 per base |
| A person's answer | gates, which free the queue slot while they wait | — |
| CI | `pr_checks` gates, polled | — |

The goal is one mechanism, **pools**, that every one of these uses, so that runs overlap where their resources differ: run B's agent step while run A's tests hold the simulator and run C merges elsewhere.

## Goals and non-goals

Goals:

- A step declares the resource it needs; a run holds a pool place only while its steps need that resource.
- A run that can't get its next resource lets go of its process and is resumed later, possibly by another process.
- The queue library schedules items through the same pools; its "slot" is just the agent pool.
- conductor moves onto the library without its CLI, MCP or `/api/queue` changing shape (conductor-ai#3915). switchboard can adopt it later.
- Storage stays behind traits with a written contract, so a host can use a database other than SQLite (see *Storage boundary*).

Non-goals for the first version:

- Several machines sharing one queue. The design leaves room for it (claims are leases, pools are keyed), but the first version is one runner per database.
- Parallel steps inside one run. Steps of one run stay in order; the parallelism is across runs.
- Changing what a gate is. Gates keep their semantics; only how the engine reports waits changes.

## Decisions (owner, 2026-12-16)

1. **Pools live in their own crate,** `runkon-pool`: the pool types, a `PoolStore` trait and a SQLite store. runkon-flow asks it at step boundaries; runkon-queue uses it for its lanes and slots.
2. **A run holds a place for a run of same-resource steps.** Consecutive steps that need the same resource hold one place together and release it when the next step needs a different one. Build, unit tests and UI tests stay on one simulator, with no rebuild, and nothing new to write in a `.wf` file.
3. **Pool sizes come from the host's config, per machine.** Workers announcing their own pools come later, with several machines.
4. **A queue item carries host data as `QueueItem<P>`,** with `P: Serialize + DeserializeOwned`, stored as JSON.

## Decisions from review (owner, 2026-12-17)

These were the open questions; each proposed answer was accepted, with one addition (6).

5. **A run releases its process only when the next pool is full.** It keeps its process when the next pool has room (*The step boundary*, step 3, "Granted"), and suspends only when it must wait, so a restart is paid only where waiting would idle a place anyway.
6. **Pool sizes and the usage window.** A pool's capacity comes from the host's config. The host's admission check (conductor's usage check) is consulted on each grant from a pool that runs agents, and a refused admission holds that pool's grants until the window resets. **Ready checks get their own `check` pool** (capacity 1 by default), apart from the `agent` pool, so a check never waits for a running ticket and a ticket run never waits for a check. In general, a phase names its pool the way a step names its resource. A check costs about 1-3% of a ticket run ($0.14 on average over 77 checks, 2026-12-16/17), so separate pools are enough and no cost weighting is needed yet.
7. **One runner per database** for the first version, which today means one per machine. Several machines come later (*Several machines, later*), through claims as leases.
8. **Event names:** `queue.*` for items, keeping conductor's names, and `pool.granted`, `pool.waiting`, `run.suspended`, `run.resumed` for pools and runs.
9. **`NeedsResume` stays, and runkon-queue's runner owns it.** The runner already reaps dead runs and resumes those whose engine died (*The runner is the scheduler*, step 1), so `NeedsResume` is its state for "found dead, resume pending", and hosts don't each re-implement that watchdog.

## Layers

```
host (conductor, switchboard)
  ├─ runkon-queue   items, order, dependencies, holds, parking, phases, the runner/scheduler
  ├─ runkon-flow    workflows, steps, gates; asks pools at step boundaries; can suspend a run
  └─ runkon-pool    pools, places, leases, waiters; PoolStore (+ SQLite)
```

`runkon-pool` depends on nothing else in runkon. runkon-flow and runkon-queue both depend on it. runkon-queue depends on runkon-flow, to start, resume and read runs.

## Storage boundary

Each crate reaches storage only through its store traits, so that a host can use another database (Postgres, a hosted store) without changing the libraries. SQLite is the first backend, not an assumption.

**The traits are the whole interface.**

- `PoolStore`, `QueueStore` and runkon-flow's stores (`RunStore`, `StepStore`, `FanOutStore`, `LeaseStore`, `GateDecisionStore`) are the only way the libraries read or write state. No other code issues queries.
- No backend types cross the boundary: no `rusqlite::Connection`, SQL strings, row types or `ToSql` in a trait, a public type or an error. Errors are each crate's own enum, with the backend's error as a boxed `source`. runkon-flow already keeps its `ToSql`/`FromSql` impls behind the `sqlite` feature (`status.rs`); the new crates do the same.
- The traits are synchronous, as runkon-flow's are. A backend over an async driver, or an async host, wraps them (for example `spawn_blocking`); the sync `postgres` crate needs no wrapper.

**The contract is written down, not left to SQLite's behaviour.** Each trait method's documentation states what every backend must guarantee:

- **Atomicity:** each method is atomic on its own. `acquire` either takes a place or joins the waiters, never both, even with concurrent callers.
- **Fencing:** writes by a holder are compare-and-set on `token` and `generation`. A stale holder's `renew` or `release` changes nothing and says so in its result.
- **Ordering:** waiters are granted by priority, then by when they started waiting; ties break by holder id.
- **Idempotency:** joining a pool's waiters twice, releasing twice, or re-running a migration changes nothing the second time.
- **Time comes from the caller.** Methods take `now` where they compare times, and no backend reads the database's clock (no `strftime('now')`). Backends then agree with each other and with tests that use a fake clock.
- **Ids and payloads are the crate's.** Ids are ULIDs made by the crate, not database sequences or `ROWID`. A queue item's payload is stored as JSON text, which every backend can hold.

**No transactions across stores.** The pool, queue and run stores may live in different databases, so no operation needs a transaction that spans two of them. Where the runner changes several stores, it does it in a fixed order with idempotent, fenced steps, and recovers after a crash from what each store says. For example, a place granted to a run that never resumed returns to the pool when its lease runs out, and the reaper reports it. A host that keeps all three stores in one SQLite file can still use one connection, as conductor does today (`from_shared_connection`). That's an optimisation, not something the design relies on.

**Each backend owns its schema and migrations.**

- A backend is a module behind a feature (`sqlite` first, as in runkon-flow) that holds all of its SQL: table definitions, queries and migrations. Nothing outside it knows the tables exist.
- Every store exposes the same schema calls, through a small `SchemaStore` trait. **Each crate defines its own `SchemaStore` with the same two methods, by convention,** rather than sharing one from a common crate, so that runkon-pool keeps depending on nothing; the shared part is the conformance helpers in `runkon-test-support`:

  ```rust
  pub trait SchemaStore {
      /// The version this build's backend expects, and the one the database holds.
      fn schema_version(&self) -> Result<SchemaVersions>;
      /// Run forward migrations up to the expected version. Idempotent.
      fn migrate(&self) -> Result<()>;
  }
  ```

- Versions are per crate (`runkon_pool_schema_versions`, `runkon_queue_schema_versions`, as runkon-flow has `runkon_flow_schema_versions`), so the crates migrate independently and a host never copies their DDL. That avoids #131's two-definitions problem.
- A store refuses to open a database whose schema is newer than its own, as conductor's binaries do, so an older build can't write a newer layout. The host calls `migrate` at startup, explicitly; opening a store never migrates by surprise.
- The tables are also described in this doc in neutral terms (columns, keys, uniqueness, what each index is for), so that a new backend writes its own DDL from the description and not from SQLite's.

**Conformance tests prove a backend.** `runkon-test-support` gets one test suite per store trait, written against the trait only: `pool_store_conformance!(make_store)`, `queue_store_conformance!(…)`, and one for runkon-flow's stores. The in-memory and SQLite stores both run it; a new backend is done when it passes. The suite covers the contract above: concurrent `acquire` on a full pool, stale-holder fencing, grant order, expired leases, idempotent migration, and refusing a newer schema.

## runkon-pool

### Types

```rust
/// A pool's key: a name, optionally with a scope, e.g. "agent", "simulator", "merge:conductor-ai/release/0.33.2".
pub struct PoolKey(String);

pub struct PoolSpec {
    pub key: PoolKey,        // or a key pattern like "merge:*", sized per concrete key
    pub size: SpecCapacity,  // Limited { places }, Unlimited or External (#506)
}

/// Who holds or waits for a place: a workflow run (and the step it holds for), a queue item's phase, or a
/// process outside any run, such as a script that wraps one command (#408).
pub enum Holder {
    Run { run_id: String, step: String },
    QueueItem { item_id: String, phase: String },
    Process { id: String, label: String },   // label stored in holder_part; not part of the identity
}

pub struct Place {
    pub pool: PoolKey,
    pub holder: Holder,
    pub token: String,       // fences every later write by this holder
    pub generation: u64,
    pub lease_until: DateTime<Utc>,
}
```

### `PoolStore`

```rust
pub trait PoolStore: Send + Sync {
    /// Take a place now if one is free; otherwise join the pool's waiters (idempotent) and return None.
    fn acquire(&self, pool: &PoolKey, holder: &Holder, priority: i64, lease: Duration) -> Result<Option<Place>>;
    /// Between two pieces of work: keep the holder's place, under its new step's name, or, when the pool has more
    /// places taken than its capacity, give it back and join the waiters (#386). With no place: as `acquire`.
    fn reacquire(&self, pool: &PoolKey, holder: &Holder, priority: i64, lease: Duration) -> Result<Option<Place>>;
    /// For a holder whose work is already going: renew its place, or take one again whatever the capacity and line (#329).
    fn reinstate(&self, pool: &PoolKey, holder: &Holder, lease: Duration) -> Result<Place>;
    fn renew(&self, place: &Place, lease: Duration) -> Result<()>;        // fenced by token + generation
    fn release(&self, place: &Place) -> Result<()>;                        // fenced; a stale holder's release is a no-op
    fn cancel_wait(&self, pool: &PoolKey, holder: &Holder) -> Result<()>;
    /// Join the line without a grant. A process gives a waiter lease (`Some`), a run or queue item none (#408).
    fn join(&self, pool: &PoolKey, holder: &Holder, priority: i64, lease: Option<Duration>, now: DateTime<Utc>) -> Result<bool>;
    /// Keep a waiting process in line: extend its waiter lease. `false` once it no longer waits (#408).
    fn renew_wait(&self, pool: &PoolKey, holder: &Holder, lease: Duration, now: DateTime<Utc>) -> Result<bool>;
    /// For the scheduler: holders that are next in line in a pool with a free place.
    fn grantable(&self, pool: &PoolKey, now: DateTime<Utc>) -> Result<Vec<Holder>>;
    /// Places whose lease ran out: returned to the pool, holders reported so the host can resume or fail them.
    /// Process waiters whose waiter lease ran out leave the line in the same step.
    fn reap_expired(&self, now: DateTime<Utc>) -> Result<Vec<Place>>;
    /// Per pool: its size (a `PoolCapacity`: limited with the places in force, the default and the live size
    /// with its time limit, unlimited, external or not configured), what sizes it, holders, waiters.
    fn status(&self, now: DateTime<Utc>) -> Result<Vec<PoolStatus>>;
    /// Change capacity live: an override that wins over the default, for every process on the store, until `until`.
    fn set_capacity(&self, key: &PoolKey, capacity: u32, until: Option<DateTime<Utc>>, now: DateTime<Utc>) -> Result<()>;
    fn reset_capacity(&self, key: &PoolKey, now: DateTime<Utc>) -> Result<bool>;  // back to the default
}
```

- **Capacity** is stored per key or pattern as a default and an optional override (#302, which updates decision 3). The `PoolSpec`s the host passes in from its config are recorded as defaults at each open (the last open wins); `set_capacity` and `reset_capacity` change the override live. An override may have a time limit, after which every call ignores it (#367). The capacity in force is the override, else the default, read inside each call's atomic step so every process agrees. A key that matches a pattern (`merge:*`) gets that pattern's size.
- **Fairness:** waiters are granted in priority order, then by when they started waiting. The queue passes its item order as the priority, so a pool never lets a later ticket overtake an earlier one.
- **Leases and fencing** copy the model runkon-flow already uses for runs (`owner_token`, `lease_until`, `generation`, the #193 fence). A holder that dies stops renewing, its place returns to the pool by `reap_expired`, and a late `release` or `renew` from it does nothing.
- **A process outside any run** (`Holder::Process`, #408) waits in line with the runs and takes its place itself with `acquire`, which it polls while renewing its waiter lease with `renew_wait`. The queue runner never grants, drops or ends it: its grant pass stops at a process waiter, granting nobody behind it in that pool. It lives by its leases, so a process that dies leaves the line, or its place, at the next `reap_expired`. A `renew` after its place was reaped is `Stale` and takes no place: it waits in line again or stops.
- **The first backend is SQLite,** behind the `sqlite` feature, with its tables (`runkon_pool_places`, `runkon_pool_waiters`, `runkon_pool_specs`) and migrations inside it (see *Storage boundary*).

### Tables (backend-neutral)

| Table | Columns | Keys and rules |
|---|---|---|
| `runkon_pool_places` | `pool`, `holder_kind` (`run`, `queue_item` or `process`), `holder_id`, `holder_part` (step, phase or label), `token`, `generation`, `lease_until`, `granted_at` | unique (`pool`, `holder_kind`, `holder_id`); `acquire` adds a row only below `capacity` per `pool`, checked inside the call; `reinstate` may go over it |
| `runkon_pool_waiters` | `pool`, `holder_kind`, `holder_id`, `holder_part`, `priority`, `waiting_since`, `lease_until` (null except for a process) | unique (`pool`, `holder_kind`, `holder_id`); index on (`pool`, `priority`, `waiting_since`) for grant order; a row whose `lease_until` passed is reaped |
| `runkon_pool_specs` | `key` (a key or a pattern), `default_capacity`, `override_capacity`, `override_until` | unique (`key`); at least one capacity set; the capacity in force is the override while it has no `override_until` or that is after `now`, else the default |
| `runkon_pool_schema_versions` | `version`, `description`, `applied_at` | one row per applied migration |

Capacity is stored in `runkon_pool_specs` (schema version 2, #302): each open records the host's `PoolSpec`s as defaults, and `set_capacity` writes an override. Schema version 3 (#367) added `override_until`. Before #302 it came only from the specs given at open (decision 3).

## runkon-flow changes

These come from the #266 read. File references are to `runkon-flow/src` at `4000936`, before 0.16.0-alpha. *Reporting waits*, *Run-status fixes* and *Splitting `WorkflowPersistence`* shipped in 0.16.0-alpha (#270, #271, #272, #269), and a stopped run became resumable again in 0.17.0-alpha (#279). They stay here for the reasoning. *Declaring a resource*, *The step boundary* and *Suspending a run* are sub-ticket 6, which shipped in #284: the outcome is `WorkflowResult::suspended` (there is no `RunOutcome` type), `resource` is also allowed on `parallel` and `foreach`, and hosts read [`docs/resource-pools.md`](../resource-pools.md).

### Declaring a resource

- A new optional `resource = "<pool key>"` on `call`, `script` and `call workflow` steps. It's added to `CALL_KEYS`, `SCRIPT_KEYS` and the call-workflow keys, and to the node structs (`dsl/types.rs`). `Parser::reject_unknown` keeps rejecting anything else.
- **Defaults:** an agent `call` step needs the host's agent pool (`agent` unless the host says otherwise); a `script` step needs nothing unless it declares a resource. A `merge:{{repo}}/{{base}}` key can use the workflow's inputs.
- A workflow with no `resource` keys behaves as today, except that its agent steps pass through the agent pool.

### The step boundary

The engine moves between steps at `engine.rs:1013-1028` (`execute_nodes` → `execute_single_node`). Before each step it now works out the step's resource and compares it with the place the run holds:

1. **Same resource:** keep the place and go on (decision 2), while the pool has no more holders than its size. Otherwise give it back and ask again, as in 3 (#386).
2. **No resource:** release the place, if any, and go on.
3. **A different resource:** release the current place, then `acquire` the next one.
   - **Granted:** go on in the same process. No restart when the pool has room.
   - **Not granted:** **suspend** the run (below).

A place is renewed alongside the run's own lease refresh (`flow_engine.rs:80-110`) and released when the run ends, whatever the outcome.

Loops, `parallel` and `foreach` have their own inner loops in `executors/*`. The first version applies the check to top-level steps and to each step of a loop body. Inside `parallel`/`foreach`, a declared resource is acquired before the block and held until it ends.

### Suspending a run

Today every return from `run_workflow_engine` writes a terminal status (`engine.rs:852-924`); only `LeaseLost` exits without one. A suspend is a new, deliberate non-terminal exit:

1. Write `waiting` with `Waiting { on: Resource { pool, step } }` (below).
2. Release the run's lease with a new `LeaseStore::release_lease` (today only a memory-store test helper clears one).
3. Return `RunOutcome::Suspended { pool, step }` to the caller.

Resuming is the existing `FlowEngine::resume` (`flow_engine.rs:642-692`): it takes a new lease (bumping `generation`), clears the waiting status, and `ResumeContext` skips the completed steps. The resumed engine starts by acquiring the step's pool, which the scheduler has already granted to it, so the first acquire succeeds.

### Reporting waits: `Waiting { on }`

`BlockedOn` (`types.rs:21-50`) has gate variants only. It becomes:

```rust
pub enum WaitingOn {
    Person(GateWait),                         // today's HumanApproval, HumanReview, Gate
    Automatic(GateWait),                      // today's PrApproval, PrChecks: a resolver decides
    Resource { pool: PoolKey, step: String }, // a suspended run, or an answered gate held for a place
}
```

The same shape matches the host's wait model (conductor's `Wait::Person` / `Wait::Resource`, conductor-ai#3922), so a host maps it without guessing.

### Answered, but held

The gate executor clears the wait only after `GateApprovalStore::get_gate_approval` returns (`gate.rs:225-250`, `504-551`). A host that must hold the run after the answer (conductor's "answered, waiting for a slot", or a merge waiting behind another merge) can only block inside that read. Meanwhile `approve_gate` has already marked the step `completed` (`persistence_sqlite.rs:838-845`), so the step reads completed while the run reads waiting on it.

With pools, this hold disappears: the step after the gate declares its resource, and the boundary check above suspends the run as `Waiting { on: Resource }`. The host stops blocking in a read. Gates keep only the person's or the resolver's decision.

### Run-status fixes the read found

These are needed for a scheduler to trust run status, and are small on their own:

- The engine writes `Running` when it starts or resumes a run. Today it never does (`persistence_sqlite.rs:912` creates `Pending`; only `clear_run_waiting` writes `running`).
- Run-status writes are fenced by generation, as step writes are, and `update_run_status` refuses to leave a terminal status.
- A cancel at a gate, and a lease lost at a gate, settle the gate's step row, so a resumed run never has two `waiting` rows for one step.
- `approve_gate` / `reject_gate` check that the step is still waiting.
- Whether a child run's wait marks its parent as waiting (today it doesn't, `call_workflow.rs`). Proposed: yes, as `WaitingOn` of the child's kind, so a host sees one wait per run tree.

### Splitting `WorkflowPersistence`

Its 15 methods plus the gate supertrait (`traits/persistence.rs:277-370`) split into `RunStore` (including the wait methods), `StepStore`, `FanOutStore`, `LeaseStore` (gaining `release_lease`) and `GateDecisionStore`, with a blanket `WorkflowPersistence` so that hosts keep compiling. Also from the read: rename runkon-runtimes' `EventSink` to `RuntimeEventSink`, and emit `StepStarted`/`StepCompleted` from every step kind, not only `call`.

## runkon-queue

### Items and phases

```rust
pub struct QueueItem<P> {
    pub id: String,
    pub position: i64,             // queue order; also the pool priority
    pub payload: P,                // the host's data (decision 4)
    pub phase: PhaseState,         // which phase, and its state
    pub depends_on: Vec<ItemRef>,  // blockers, from the host's lookup
    pub after: Option<ItemRef>,    // "wait until that item is done" (retry --after, hold)
    pub park: Option<Park>,        // typed reason + retry options
    pub claim: Option<Claim>,      // who is fixing it, or which worker runs it
}
```

**Claims** (scope moved here from conductor-ai#3941): a claim is a fenced write with a lease, so an item has at most one claimant and a second is refused. A claim that fails or whose lease runs out ends and counts as an attempt. Attempts are capped per item (1 by default, from config); at the cap, the item goes back to a person with what was tried (the attempts, their run ids, why each ended). A claim by an agent goes through the host's admission check first, like any run. Who may claim what (a person, an agent or either) is the host's rule; conductor's `who` field on requests (#3941) feeds it.

An item goes through the phases its host defines, each a workflow with a pool for its start:

| Phase | conductor | switchboard (later) |
|---|---|---|
| `check` | the ticket's ready check (`qualify-ticket`), `check` pool of size 1 (decision 6) | none |
| `run` | `ticket-to-pr`, agent pool, with its steps using other pools inside | the agent run for an inbox item |
| `finish` | `verify-and-merge`, pool `merge:<repo>/<base>` of size 1 | none |

This answers two of #264's open questions: the optional finish phase and the readiness check are both phases, with nothing special about either. The merge lane is a pool keyed by repo and base.

### What the library owns, and what the host supplies

| runkon-queue | `QueueHost` (the host) |
|---|---|
| Order, dependencies, `after` holds, the state machine | What an item is (`P`), and the phases' workflows and inputs |
| Parking with typed reasons, retry options, being-fixed marks, claims | Blocker lookups (a PR merged, a Jira issue done) |
| The runner: lease, heartbeat, stop, grants from pools, starting and resuming runs, reaping dead ones | Admission for the agent pool (the usage check), and anything else that sizes a pool at run time |
| `Wait` for each item, and the queue events | Delivering notifications; worktree and credential setup before a run |
| `QueueStore` trait + an in-memory and a SQLite backend, each with its own tables and migrations (see *Storage boundary*) | CLI, MCP and API surfaces |

`QueueHost` carries no conductor types. Its methods take `&QueueItem<P>` and runkon-flow types, never `Repo`, `Worktree` or `Config`.

### The runner is the scheduler

One runner per database (the first version). Each poll:

1. Renew the claims and places of items whose phase is running or gated, or take them again (#329). Then reap expired pool places and dead runs; resume runs whose engine died, as today.
2. For each pool with a free place, take its `grantable` holders in priority order:
   - a **suspended run**: resume it (in a new process);
   - an **item whose run gave its place back at a gate for a person** (a phase marked `yielding_at_gates`, #335): resume the run. Such items go ahead of every item still to start the phase;
   - an **item waiting to start a phase**: check its dependencies and holds, ask the host for admission when the pool runs agents (`agent`, `check`), then start the phase's workflow.
3. Move items whose runs ended to their next phase, `done`, or parked.

A run that suspends returns to step 2's waiters. The runner never holds a place itself; runs and item phases do. A run the runner finds dead is marked `NeedsResume` until it resumes it (decision 9).

### Waits

An item's `Wait` is worked out from its state, as conductor does today (`item_wait.rs`): a person request wins, then a blocker, then `after`, then a pool (`Slot { pool }`, with its place in line), then a stopped runner, then the usage hold. A run's `Wait` comes from runkon-flow's `WaitingOn`.

## Schema and migration

- `runkon-pool` and `runkon-queue` each own and migrate their tables through `SchemaStore`, with prefixed names and their own schema version (#264 decision 2, and *Storage boundary*). A host calls `migrate`; it doesn't copy the DDL, which avoids #131's two-definitions problem. runkon-queue's tables get the same backend-neutral description as the pool's, in its sub-ticket.
- conductor moves its queue tables (`queue_items`, `queue_runner`, ticket checks) onto runkon-queue's schema in one migration, keeping every item, state, park reason and history row (conductor-ai#3915). That's a conductor minor release.

## Several machines, later

Nothing in the first version assumes one machine except the single runner per database:

- Places and claims are already leases with fencing.
- Pool keys can name a machine's resources (`simulator@mac-mini`).
- A worker would register the pools it offers (the later form of decision 3) and claim holders from a shared store.

What that still needs (#264's claims note): queue and pool state every worker can reach, a worktree and credentials story per worker, and per-worker usage limits.

## Sub-tickets

In dependency order. Engine items first, because both libraries build on them. 1-4 shipped in runkon 0.16.0-alpha (2026-12-17).

1. **runkon-flow: run status fixes, #270.** Write `Running`; fence run-status writes by generation and guard terminal statuses; settle gate rows on cancel and lease loss; `approve_gate`/`reject_gate` check the step is waiting. (#266 items 6, d)
2. **runkon-flow: `WaitingOn` replaces `BlockedOn`, #271,** with `Person`, `Automatic` and `Resource`; a child run's wait marks its parent. Breaking. (#266 items 1, 3)
3. **runkon-flow: split `WorkflowPersistence`, #272,** into the five stores with a blanket trait; add `release_lease`; rename `RuntimeEventSink`; step events from every step kind. (#266 items 4, 5)
4. **runkon-flow: storage boundary for workflow stores, #269.** After 3: the written contract in each store trait's docs, no database-clock reads (the lease takeover check at `persistence_sqlite.rs:1412` compares `lease_until` with SQLite's `datetime('now')`), `SchemaStore` with the newer-schema refusal, a conformance suite run against the in-memory and SQLite backends, and the workflow tables described in neutral terms. The new crates build the same boundary in from the start (5 and 8).
5. **runkon-pool: the crate, #283.** Types, `PoolStore`, the in-memory store, the SQLite backend and its migrations, and its conformance suite.
6. **runkon-flow: `resource` on steps and the boundary check, #284.** The DSL key, defaults, acquire and release at boundaries, holds across same-resource steps, suspend as a non-terminal exit (`RunOutcome::Suspended`).
7. **runkon-queue: the core, #285.** Items, phases, dependencies, `after` holds, parking and retry, claims (with the attempt cap), `Wait`; an in-memory `QueueStore`.
8. **runkon-queue: the SQLite backend, #286: its migrations, its backend-neutral table description and its conformance suite.**
9. **runkon-queue: the runner as scheduler, #287.** Grants, resume of suspended runs, reaping and `NeedsResume`, admission through the host, the `check` pool.
10. **Release:** 0.18.0-alpha with 5-9 (milestone 0.18.0-alpha), and the changelog.
11. **conductor-ai#3915:** conductor adopts runkon-queue and runkon-pool, migrates its queue tables, declares `resource = "simulator"` in its iOS pipeline steps, and keeps its CLI, MCP and API shapes.

Items 1-4 can start before this design is fully settled; they fix what the read found, or bring runkon-flow's storage up to the boundary, and are needed whichever way the pools land.
