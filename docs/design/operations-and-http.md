# Design: shared operations and an HTTP layer

Status: **agreed** (owner review, 2026-12-19). Covers #355. Signatures are sketches: they fix what goes in and out, not the exact Rust.

## Problem

runkon has the stores and the rules for a queue, its pools and its runs. A host that wants people to see and control them still writes the layer between the stores and its screens: gathering what an item waits for, repeating a write that lost a race, wording refusals, routes, live updates and an API description. Each host does it a little differently and can get the same details wrong.

What exists today, on `main` at 0.20.0-alpha:

| Area | In runkon | What a host still writes |
|---|---|---|
| Pools | `PoolStore::status`, `set_capacity`, `reset_capacity`, each one step | labels for holders and waiters, the routes |
| Queue writes | `enqueue_at`, `reposition`, `remove_unchanged`, `set_paused`, `request_stop`, `cancel_stop`, each one step | the read-change-write loop around `update` (retry, `after`, being fixed), the checks before a removal |
| Why an item waits | `wait_for(item, facts, now)` | gathering `WaitFacts`: blockers, `after`, the pool line, the runner, its holds and pause |
| Runs | `get_run`, `get_steps`, `list_active_runs`, gate answers as a compare-and-set on the step | a list with ended runs, a cancel from another process, the check that a step belongs to the run named |

## Goals and non-goals

Goals:

- One function per thing a person does, with a typed request, result and refusal. A CLI, a terminal UI and an MCP server call them directly.
- An HTTP layer over the same functions that a host mounts in its own server.
- Everything works from a process that isn't the queue runner.
- A host can't expose a changing route without deciding who may call it.

Non-goals:

- A server or a binary. The host owns the process, the port, TLS and login.
- Starting runs and adding a runner. The runner and `QueueHost` keep that.
- The text of step logs. Where an executor writes them is the host's.
- MCP tools (decision 5).

## Decisions (owner, 2026-12-19)

1. **Two new crates:** `runkon-ops` for the operations and `runkon-http` for the routes.
2. **Order: pools, then queue, then runs.** Each part ships by itself.
3. **Changing routes need an authorizer.** Without one a host gets a router with the reads only. Cross-origin writes are refused by default.
4. **Live updates say what changed, and the client fetches it again.**
5. **No MCP crate yet.** A host's MCP tools call `runkon-ops`. Revisit when the operations have settled.
6. **Under `with_changes` the authorizer is asked about reads too,** so one login covers everything.
7. **A pool's size can only be set when the pool is in the host's config or in use.** Anything else is refused as `unknown_pool`.
8. **The reason a host holds an item's start is stored in `RunnerRecord`,** so another process can read it.
9. **`runkon-pool` stores a size's time limit** ("2 places for an hour") with the override, so it ends on time with no runner live.
10. **Every pool has an id that fits in a URL path** (*Pool ids*), so its routes are like those of items and runs.

## Layers

```
host (CLI, TUI, MCP server)      host's web server
  │                                │
  │                              runkon-http   router, authorizer, origin and host checks, events, OpenAPI
  │                                │
  └──────────── runkon-ops ────────┘           operations, views, refusals, the change watcher
                  │
   runkon-queue · runkon-flow · runkon-pool
```

- `runkon-ops` depends on `runkon-queue`, `runkon-flow` and `runkon-pool`, and has no async runtime and no HTTP dependency. It needs its own crate because gate answers and wait reasons use all three. Until the queue operations arrive (part 6) it has `PoolOps` only and depends on `runkon-pool` only.
- It has one struct per area, so a host takes what it uses: `PoolOps`, `QueueOps`, `RunOps`. A host with no queue can use `PoolOps` and `RunOps`.
- `runkon-http` depends on `runkon-ops`, `axum` and, behind a `utoipa` feature, the OpenAPI types. The same feature goes on `runkon-pool`, `runkon-queue` and `runkon-ops`; `runkon-flow` and `runkon-runtimes` have it.

## What the host supplies

```rust
/// What runkon-ops asks a host about its own things. Everything but `item` has a default.
pub trait OpsHost<P>: Send + Sync {
    /// What the API shows of an item, beside the fields runkon knows.
    type ItemDetail: Serialize;
    /// What a caller sends to add an item.
    type AddRequest: DeserializeOwned;

    fn item(&self, item: &QueueItem<P>) -> ItemText<Self::ItemDetail>; // label, url, detail
    fn new_item(&self, request: Self::AddRequest) -> Result<NewItem<P>, Refusal>;
    fn blocker(&self, item: &QueueItem<P>, blocker: &ItemRef) -> BlockerStatus;
    fn may(&self, item: &QueueItem<P>, action: ItemAction) -> Result<(), Refusal>;
    fn run_label(&self, run: &WorkflowRun) -> Option<String>;
    fn retry_options(&self, item: &QueueItem<P>) -> Option<Vec<RetryOption>>;
    fn may_change_queue(&self, action: &QueueAction) -> Result<(), Refusal>;
    fn queue_changed(&self, action: &QueueAction);
}
```

It is a trait of its own and not part of `QueueHost`, because the two are used in different processes: the runner calls `QueueHost`, which starts and resumes runs, and a web server or a CLI command calls `OpsHost`.

**Reads must be quick.** `item`, `blocker` and `run_label` are called for every row of a list, so they read the host's own database and never the network. A host whose blockers live in a remote tracker answers from what it last stored.

`may` is where a host refuses an action on an item for its own reasons (don't remove an item while its PR is open, say). runkon's own checks run as well; a host can add a refusal but not lift one.

`retry_options` says which retries a parked item offers now, when that depends on what happened since the park (a run that can no longer be resumed, a sign-off still missing). `None` keeps the stored options; a list replaces them, the recommended one first, wherever they are read: the views, `retry`, `set_after` of a parked item, `RunOps::resume` of a queued run and `needs_person`. It is never stored, and it is called for every parked row, so it reads local data only, as `item` does.

`may_change_queue` is asked about a person's change of the whole queue, a `QueueAction` (`Pause { request }`, `Resume`, `StopRunner`, `CancelStop`, `DropHolds`), after runkon's own checks and before the write, and can only add a refusal: a pause too long, say. `queue_changed` is told once after the write was stored, for the host's own notes and wake-ups, and not after a refusal or when nothing was written.

## Operations

Conventions for all of them:

- **Time is passed in** as `now`, as in the stores.
- **A refusal isn't an error.** Each returns `Result<T, OpError>`, where `OpError` is `Refused(Refusal)` (nothing changed, and the caller can act on it) or `Failed(…)` (a store or host error). A `Refusal` has a stable `code`, a `message` for a person and the ids involved.
- **Lost races are retried inside.** An operation that reads, decides and writes does it again when the write is `Stale`, at most 5 times, and then refuses with `changed_meanwhile`. Each try checks everything again, so a retry never acts on an old reading.
- **Every operation works with no runner live.** A change that only a runner acts on returns `runner_live: bool`, so the caller can say that nothing starts until one runs.

### Pools (`PoolOps`)

| Operation | Request | Result | Refusals |
|---|---|---|---|
| `list` | none | `Vec<PoolView>`: id, key, whether it is a pattern, capacity, default and override with its `until`, `sized_by`, holders and waiters with label, step or phase, and since. Every pool in use and every stored key and pattern, each once, by key | none |
| `get` | pool id | `PoolView`, also of an idle pool or a pattern | `unknown_pool`, `invalid_pool_id` |
| `set_capacity` | pool id, capacity, until (optional) | the key or pattern set, then the pools in use that it sizes, after the change | `unknown_pool`, `invalid_pool_id`, `invalid_until`, `capacity_too_large` |
| `reset_capacity` | pool id | the same pools, and whether there was an override | `unknown_pool`, `invalid_pool_id` |

- **`sized_by` is new in `runkon-pool`.** A concrete pool such as `merge:a` may get its size from the pattern `merge:*`, and `PoolStatus` doesn't say which key that is. Without it a caller can't tell which key to reset, or that a change also resizes other pools.
- `PoolStore::set_capacity` accepts a key nothing knows, and makes it known. The operation refuses that as `unknown_pool`, so a typo doesn't create a pool.
- A capacity of 0 is allowed: it holds the pool. No place is taken back at once: the result shows more holders than places until they leave, and a run gives its place up at its next step.
- **An override may have an `until`.** The stores stop counting it once that passes, whichever process asks, as a pause does, so nothing has to reset it.
- `capacity_too_large` is a limit the host sets when it builds `PoolOps`, with no default limit.
- **`PoolStore::sizes` is new in `runkon-pool`.** It returns every stored key and pattern with its default, its override and the `until`, also when no pool uses it. `PoolStatus` lists a pattern only through the pools in use, so without it `merge:*` could be neither shown nor set while nothing merges.
- **A pool is known** when it is in use, when its key or pattern is stored, or when a stored pattern sizes it. So `get` on an idle `merge:b` shows the size `merge:*` gives it, with no holders or waiters, and `set_capacity` can give it a size of its own. `merg:*` is refused. A typo that a pattern covers, such as `merge:mian`, isn't caught.
- **A pattern's view** has its own size, names itself in `sized_by` and never has holders or waiters. `PoolView` says that it is a pattern.
- **`since`** is a holder's `granted_at`, new in `Place`: a renewal keeps it and a `transfer` sets it. For a waiter it is `waiting_since`.
- **The pools a change returns** are the key or pattern named first, if it is still known, then every other pool in use that it sizes now or sized before, by key. All are shown as they are after the change. So resetting a pattern with no default still shows the pools that lost their size.
- **The check and the write are two steps** in the store, as are the reads of pools and sizes. At worst a size is set for a pool that was just forgotten, or a view misses a change that the next call shows.
- A holder's label comes from a small hook the host gives `PoolOps`, which gets the `Holder`. Without one, or when it returns none, the label is the holder's kind and id.

#### Pool ids

A queue item's id is a ULID, made by `runkon-queue`. A pool has no id, only the key its host chose (`agent`, `merge:shop/release/1.2`), and a key can contain `/`, so it can't be used in a path as it is.

The proposal is a `PoolId` worked out from the key: letters, digits and `:`, `.`, `_`, `-` and `*` stay, and every other byte becomes `~` and two hex digits.

| Key | Id |
|---|---|
| `agent` | `agent` |
| `merge:*` | `merge:*` |
| `merge:shop/release/1.2` | `merge:shop~2Frelease~2F1.2` |

- It reads like the key, it can be turned back into it, and two keys never share an id.
- It needs no storage, and it stays the same when a pool empties and fills again. A made-up id would not: a pool that exists only through a pattern has no row of its own when nobody uses it.
- A pattern has an id too, because it can be resized: `PUT /pools/merge:*/capacity` sizes every merge pool without an override of its own.
- Hosts keep choosing keys freely. Clients use the `id` they were given and don't build one.

### Queue (`QueueOps`)

| Operation | Request | Result | Refusals |
|---|---|---|---|
| `list` | open items only, or all | `QueueView`: the runner, `busy`, and an `ItemView` per item | none |
| `get` | item id | `ItemView` | `item_not_found` |
| `add` | the host's `AddRequest`s, a `Placement` | per request: added, or already queued as which item | the host's, `anchor_not_found`, `invalid_placement` |
| `move_items` | item ids, a `Placement` | the new order | `item_not_found`, `anchor_not_found`, `invalid_placement` |
| `remove` | item ids; all or none | the removed items | `item_not_found`, `item_in_flight` (with its run), the host's |
| `retry` | item id, a `RetryOption` or the recommended one | the item | `item_not_found`, `item_not_parked`, `option_not_offered` (with those that are) |
| `set_after`, `release_after` | item id, the other item, and for `set_after` the phase to hold and whether a done item is accepted | the item | `item_not_found`, `item_not_parked`, `invalid_after` (a cycle, itself, a done item without `accept_done`, a phase the item doesn't have, is in or is past) |
| `mark_being_fixed`, `clear_being_fixed` | item id, by whom, until | the item | `item_not_found`, `item_not_parked` |
| `set_base_conflict`, `clear_base_conflict` (the host's own, no route) | item id, the conflicting files | the item; whether there was a mark | `item_not_found`, `item_done`, `item_parked` (set only) |
| `send_back` (the host's own, no route) | item id, the earlier phase, the host's reason | the item; the `queue.item_sent_back` event (or the park's, past the phase's limit) for the host to deliver | `item_not_found`, `item_done`, `item_parked`, `invalid_send_back` |
| `pause`, `resume` | reason, until, `PauseAllow` | the pause in force, or the one cleared | `invalid_pause`, the host's |
| `stop_runner`, `cancel_stop` | none | whether a runner was live; whether a stop was withdrawn | `stop_already_delivered`, the host's |
| `drop_holds` | none | whether a runner was live | the host's |

`ItemView` has the fields runkon knows (id, position, phase, step, run, attempts, park with its options, `base_conflict`, `wait`, claim times) and one `detail` field with the host's `ItemDetail`. `base_conflict` is the host's mark that merging the new base conflicts, for its merge to resolve at the item's turn: the files and when they were found. It shows as the `base_conflict` wait, needs no person, and changes neither the item's place nor its turn. Setting and clearing it are the host's calls, so they don't ask `OpsHost::may`. `send_backs` lists every time the item was sent back to an earlier phase, oldest first, with the phases, the run, the time and the host's reason; `send_back` sends a waiting item back, as the host's call too.

`remove` refuses an item whose run hasn't ended. An item whose run ended but that the runner hasn't noticed yet is removed: the operation ends the claim it read, and no newer one, and tries again.

As built, every change's result also has `runner_live`, so a screen can say that nothing acts on the change until a runner starts. The changes of one item read, decide and write fenced by the item's revision, up to 5 times, then refuse `changed_meanwhile`. Beyond the codes above they refuse `invalid_item_id`, `item_parked`, `item_done` and `no_after_hold`, `invalid_until` for a mark that has run out already, and `invalid_request` for an add request that isn't the host's type. The requests the routes take are `MoveItems`, `RemoveItems`, `RetryItem`, `SetAfter`, `MarkBeingFixed` and `PauseRequest`, and `AddItems` in `runkon-http`, with the host's `AddRequest` for each item. Who is fixing an item is the caller, not part of `MarkBeingFixed`.

**Why a host holds an item's start is in the runner's record.** When `QueueHost::may_start` holds an item, the runner reports the item, its phase and the reason at the heartbeat, next to its pool holds, and the store keeps them in `RunnerRecord::start_holds` (decision 8). `list` reads them with `start_holds_at(now)`, which counts them only while the runner is live, so it can fill `WaitFacts` fully. They may be one poll old, so `list` matches the phase as well as the item.

### Runs (`RunOps`)

| Operation | Request | Result | Refusals |
|---|---|---|---|
| `list` | statuses, workflow, roots only, a cursor and a limit | a page of `RunView`s and the next cursor | `invalid_cursor` |
| `get` | run id | `RunView` with its steps and child runs | `run_not_found` |
| `cancel` | run id, reason | the status it has now | `run_not_found`, `run_ended`, `changed_meanwhile` |
| `resume` | run id, step, host | `RunResumed`: the item that will resume it, or the run the host's hook resumed | `run_not_found`, `invalid_request`, `run_not_resumable`, `run_not_queued`, `run_ended`, `run_held`, `step_not_found` |
| `pause` | run id, by, reason | `RunPaused`: the root, whether the pause is in effect, whether one was asked already | `run_not_found`, `run_ended`, `run_cancelling` |
| `gate` | run id, step id | the gate: prompt, options, feedback so far | `gate_not_waiting` |
| `answer_gate` | run id, step id, approve or reject, feedback, selections | recorded, and what the run waits for next | `step_id_missing`, `gate_not_waiting` (with its status), `gate_of_other_run`, `gate_not_for_person`, `unknown_selection` |
| `needs_person` | none | open gates and parked items a person must act on, oldest first | none |

- **`list` needs a new read in `runkon-flow`.** `RunStore` can list active runs only. Add `list_runs(filter, after, limit)`, newest first by id: run ids are ULIDs, so the id is the cursor.
- **`cancel` needs no new mechanism.** `FlowEngine::cancel_run` only knows runs of its own process, but an engine also watches the stored status, and the queue runner finishes a `cancelling` run that has no engine. The operation writes `cancelling` with the reason. When no runner is live and no engine holds the run, it ends the run itself, with the code the runner uses, which moves where both can call it.
- **`cancel` of a run the host plans to resume (#446).** A run that failed on a usage limit can have a resume planned for when the window resets. The host keeps that plan, and runkon asks for it: `with_planned_resume` takes a `PlannedResume` with `is_planned` (a read, no side effects) and `drop_plan`. For a `failed` or `stopped` root with a plan, one guarded write, `RunStore::cancel_ended_run`, makes the run `cancelled`; it applies only while the run is still `failed` or `stopped` and no engine holds its lease, so `can_transition_to` stays as it is, and it is the only way out of an ended status besides `reopen_ended_run`. `drop_plan` comes after it; its error is logged and the cancel stands. The races end in a cancelled run: a plan that fires before it is dropped finds `cancelled`, which neither the engine's resume nor `reopen_ended_run` leaves; a resume that took the lease first wins the write, and `cancel` reads the run again and cancels it as a run under way once the resume has reopened it, after a short bounded wait (about a second, then `changed_meanwhile`). A queue item gets the outcome of any cancelled run at the runner's next poll. A child keeps `run_ended`: the plan is the root's.
- **`resume`: runkon owns the rules, the host owns the process.** For a run of the queue the runner does it: the operation is a `retry` with `ResumeFrom`. Resuming a run outside the queue means starting a process, which is the host's: `RunOps` decides whether the run can be resumed, and a hook the host gives (`with_resume`) starts it. By the root run of the tree:

  | The run | Answer |
  |---|---|
  | `failed` or `stopped` | resumed |
  | not ended, held by no engine (no owner, or its lease has run out) | resumed: its engine is gone |
  | the same, held by an engine | refused: `run_held` (409) |
  | `cancelling` | refused: `run_not_resumable` |
  | `completed` or `cancelled` | refused: `run_ended`, with the status |

  The hook is called after every check, with the root run and the request, and returns without waiting for the run. The engine it starts takes the lease through its own `resume`, so of two resumes one starts.
- **An answer names its step,** so it can't land on a later gate of the same run. The check that the step belongs to the run and the write are one step.
- **`RunView` is a chosen set of fields.** A `WorkflowRun` also has the definition snapshot, inputs, host extensions and lease token. Inputs and the snapshot are separate reads; the lease token is never returned.

As built (#375): `list` also refuses `invalid_limit` (1 to 500, 50 by default); `get` returns `RunDetail` (the `RunView`, its `StepView`s and child runs); `gate` refuses `run_not_found`, `gate_not_found` and `gate_not_waiting`; `answer_gate` also refuses `run_not_found` and `gate_not_found`, and returns `GateAnswered` with `next`, a `NextWait`: another `gate` of the run's tree, the `engine` that holds the run, the `runner`, `runner_stopped` when the run is queued but no runner is live, or the `host`. `resume` refuses `run_not_queued` also when `RunOps` has no queue, and resumes a child through the root of its tree. `answer_gate` answers only a gate that waits for a person: a `pr_approval`, `pr_checks` or `quality` gate is its resolver's to decide, and is refused as `gate_not_for_person`. Every refusal may carry `status`, the status of what it is about. The guarded write is a breaking change of `GateApprovalStore`: `approve_gate` and `reject_gate` take the run id, and return `GateAnswer::OtherRun` or `GateAnswer::NoGate` instead of writing, also for a step that doesn't exist. The cancel code the runner used is `runkon_queue::cancel::RunEnder`, which the runner and `RunOps::cancel` both call. The runs topic of the live updates carries the ids of the runs that changed.

As built (#404): `RunOps::resume` takes a `ResumeRun` and returns `RunResumed`, tagged `by`: `runner` with the `changed` queue item, or `host` with the root `run` as read after the hook returned. `ResumeRun` has an opaque `host` value, passed to the hook as it came; on the queue path it is refused as `invalid_request`, since the runner has nowhere to pass it. A `step` the root run doesn't have is refused as `step_not_found` (422), on the hook path only. Without a hook, a run outside the queue is still refused as `run_not_queued`. An error from the hook is returned as it is. There is no `force`: taking over a run whose lease still holds could put two engines on one run, so a host with a check of its own to skip passes that in `host`. `POST /runs/{run}/resume` takes the same body and gives the same answers.

As built (#445): a host may let a person answer a gate a resolver decides, with `RunOps::with_person_answers(ResolverGateAnswers::All)` or `ResolverGateAnswers::only([...])` for the kinds it names. `answer_gate` then writes the answer through the same guarded write as a person's gate's, so whichever of the person's and the resolver's answers is stored first is kept and the other changes nothing; `gate_approved_by` names the person, and the engine, which reads a stored decision before it records its resolver's, goes on from it or fails the gate. Without the opt-in, or for a kind not named, the answer is still refused as `gate_not_for_person`. `needs_person` still doesn't list such a gate, and a `quality` gate, which never waits, is refused as `gate_not_waiting`. `POST /runs/{run}/gates/{step}` follows the `RunOps` it is given.

As built (#447): `RunOps::pause(run, by, reason, now)` stores a pause request on the root of the run's tree (`RunStore::request_pause`) and returns `RunPaused { run, in_effect, already_requested }`. A second request keeps the first. A root no engine holds is paused at once (`runkon_flow::pause::pause_now`); one an engine holds pauses at its next step boundary, and `in_effect` is `false` until then. An ended root is refused as `run_ended`, a `cancelling` one as `run_cancelling`. `RunView::pause` is the request, so "asked, not in effect yet" (`waiting_on` isn't `Paused`) and "paused" can be told apart. `resume` of a root whose pause hasn't taken effect takes the request back (`RunResumed::PauseTakenBack`); of a paused root that is a queue item's run, it clears the request and the runner resumes the run (`RunResumed::Unpaused`, with the item); any other paused root resumes through the hook, and its engine ends the pause. `cancel` ends a paused run as any run no engine holds. A gate open under a paused run is still listed by `needs_person`. `answer_gate` says `NextWait::Paused` for an answer given while the run is paused. `POST /runs/{run}/pause` takes a `PauseRun { reason }` body; who pauses is the caller the authorizer named (`runs.pause`).

### Stats (later)

`runkon-stats` (#393) computes figures from run history when they are asked for: usual times, time left, slow steps, rank, and the working time of a set of runs. It has no routes of its own yet. Later, and not part of #393:

- **runkon-ops:** `StatsOps`, with `usual_time`, `run_stats` and `run_set_times`.
- **runkon-http:**
  - `GET /runs/{run}/stats`: time left, slow steps and rank;
  - `GET /workflows/{workflow}/stats?scope_input=..&scope=..`: usual times per step;
  - `POST /runs/times`: a body of at most 200 run ids.

## HTTP

```rust
// Reads only. No authorizer is asked.
let api = runkon_http::read_only(ops, http_config);

// Reads and changes. Doesn't compile without an authorizer, which is asked about both.
let api = runkon_http::with_changes(ops, http_config, authorizer);

let app = Router::new().nest("/api", api).merge(my_routes);
```

| Method and path | Operation |
|---|---|
| `GET /pools`, `GET /pools/{pool}` | `pools.list`, `pools.get` |
| `PUT /pools/{pool}/capacity`, `DELETE /pools/{pool}/capacity` | `set_capacity`, `reset_capacity` |
| `GET /queue`, `GET /queue/{item}` | `queue.list`, `queue.get` |
| `POST /queue` | `add` |
| `POST /queue/move`, `POST /queue/remove` | `move_items`, `remove` |
| `POST /queue/{item}/retry`, `/after`, `/fixing` | `retry`, `set_after`, `mark_being_fixed`; `DELETE` on the last two clears |
| `PUT /queue/pause`, `DELETE /queue/pause` | `pause`, `resume` |
| `POST /queue/runner/stop`, `/cancel-stop`, `/drop-holds` | the runner's |
| `GET /runs`, `GET /runs/{run}` | `runs.list`, `runs.get` |
| `POST /runs/{run}/cancel`, `/resume`, `/pause` | `cancel`, `resume`, `pause` |
| `GET` and `POST /runs/{run}/gates/{step}` | `gate`, `answer_gate` |
| `GET /needs-person` | `needs_person` |
| `GET /events` | live updates |

`{pool}` is the pool's id, not its key (*Pool ids*).

**Refusals** map to one status per kind: 404 for something that isn't there, 409 when the state doesn't allow it, 422 for a request that can't be right. The body has the same `code` and `message` as the operation, and the ids. A `Failed` is a 500 with a generic message, and the detail goes to the log. `RefusalCode::kind()` in `runkon-ops` gives the kind, so a new code can't go without a status. The router's own errors have a body of the same shape: 400 `malformed_body`, 401 `unauthenticated`, 403 `forbidden`, `foreign_host` and `foreign_origin`, 413 `body_too_large`, 415 `unsupported_media_type` and 422 `invalid_body`.

**`ops` is `impl Into<Ops>`.** A `PoolOps` is enough to make an `Ops`, so the queue and the runs can join later without a change for a host that has only pools.

**All routes come from one table** through one dispatcher. The checks, the authorizer, the OpenAPI description and the tests follow from the table, so none of them can miss a route.

**The stores block,** so each handler runs its operation on tokio's blocking pool. The host sets how many run at once (default 8), so a slow store can't use every blocking thread its server has.

### Who may do what

```rust
pub trait Authorizer: Send + Sync {
    /// Who is calling, or a refusal. Asked before the body is read.
    fn authorize(&self, request: &Parts, action: &Action) -> Result<Actor, Denied>;
}
```

- `Action` names the operation and the item, run or pool from the path, and says whether it is a read. The id is the caller's text, not yet checked. A pool has one id and the operation refuses any other spelling, so a host can compare the text.
- It is called on the async runtime and must be quick. A slow login check belongs in the host's own middleware, which leaves its result in the request's extensions.
- **The `Actor` is what gets recorded,** as the gate's `approved_by` for example. A request body can't name who is acting.
- `runkon-http` has no "allow everyone" authorizer. A host that wants one writes it, in its own code, where a reviewer sees it.

**Browsers.** A local server is reachable by any page the user has open, whether or not it has a login. Two checks run before the authorizer:

- A request other than `GET`, `HEAD` or `OPTIONS` is refused when its `Origin` isn't in the host's list (empty by default), or when `Sec-Fetch-Site` is `cross-site`. A request with neither header isn't from a browser and passes to the authorizer.
- Every request, reads and events included, is refused when its `Host` isn't in the host's list, which defaults to the loopback names. This stops a page that points its own domain name at the local machine, and it matters most for `read_only`.

A listed host without a port allows any port, and one with a port only that one. `cross-site` is refused also for a listed origin, so the list is for pages of the same site on another port or subdomain. The list is empty by default, so a page that the host serves itself must be in it to make changes.

### Live updates

`GET /events` is a stream of server-sent events with one kind of message:

```
event: changed
data: {"topics": ["queue", "pools"]}
```

The topics are `queue`, `pools` and `runs`; for `runs` the message also lists the run ids. The client fetches what it shows again. A new connection first gets `changed` with every topic, so nothing is replayed after a reconnect, and a client that falls behind gets the same message. The first message waits until the watcher has read the state, so whatever changes after the client's fetch is reported.

**What drives it** is `ChangeWatcher` in `runkon-ops`. It reads the pools, the queue and the active runs at an interval (2 seconds by default), compares them with the last reading and reports the topics that differ. It ignores fields that move at every poll, such as heartbeats and lease times. Comparing readings works when the runner is another process, and it notices a pause that runs out, which no write announces. The runner's `QueueEvent`s can't do this, because they only exist in the runner's process.

**What is compared** is what the operations show, so `GET /pools` for the pools. The host's labels are part of that, so a label shouldn't have a running time in it. A change that is undone between two readings isn't seen.

The watcher has no HTTP in it, so a terminal UI can use it too. One watcher serves every connection, and it can be shared with the host's own events. In `runkon-http` that is `LiveUpdates`, which polls only while someone listens.

**At shutdown the host calls `LiveUpdates::close()`,** which ends every stream. axum's graceful shutdown waits for open responses and doesn't tell them, so the crate can't do it by itself.

## How two hosts mount it

**A host whose items are tickets** (conductor):

- `ItemDetail` has the repo, the ticket and its link, the PR, and the state of its ticket check. `AddRequest` is a list of tickets or a milestone.
- `blocker` answers from the tickets table, `may` refuses to remove an item while its merge runs.
- The authorizer checks the bearer token, allows changes from loopback only, and returns the caller's name.
- Its routes for repos, worktrees, sessions and step logs stay beside the router. So do its own item actions: closing a ticket as already fixed, and the sign-off for old merge workflows.

**A host whose items are messages to sort:**

- `ItemDetail` has the channel, the sender and a link. There is no `AddRequest` from people, because a listener adds items, so `AddRequest` is an empty enum and `add` can't be called.
- `blocker` keeps its default, as nothing depends on anything.
- It has two pools, one for model calls and one for sending. It uses `read_only` at first, and `PoolOps` from its CLI to change sizes.

The second host is a check on paper. The API isn't called stable until a host like it runs.

## Versions

While the crates are alpha, the HTTP API has the crate's version. The OpenAPI description states it, breaking changes are allowed in a breaking release, and the release notes list them. There is no `/v1` in the paths; a host that needs one nests the router under it. Enums can gain values in any release, so a client must accept ones it doesn't know.

## Testing

- Each operation is tested against the in-memory and the SQLite stores with the same cases, as the stores' conformance tests are.
- Every operation that retries has a test where another writer gets in between, and one where it keeps losing.
- For `runkon-http`: every changing route refuses without the authorizer's yes, and refuses a foreign `Origin` and a foreign `Host`. The test goes through the route table, so a new route is covered without adding it by hand.

## Sub-tickets

To be filed after review, in this order. Each is one PR.

1. **runkon-pool:** `PoolId`, `sized_by` in `PoolStatus`, an override's `until`; the `utoipa` feature.
2. **`runkon-ops` with `PoolOps`:** the crate, `OpError` and `Refusal`, holder labels.
3. **`runkon-http` with the pool routes:** the router, `Authorizer`, the `Origin` and `Host` checks, OpenAPI.
4. **`ChangeWatcher` and `GET /events`,** for pools.
5. **runkon-queue:** report start holds at the heartbeat; the `utoipa` feature.
6. **`QueueOps` reads:** `list`, `get`, gathering `WaitFacts`, and their routes and topic.
7. **`QueueOps` changes,** and their routes.
8. **runkon-flow:** `list_runs` with a cursor.
9. **`RunOps`,** including `needs_person`, and its routes and topic.

1 to 4 are a release by themselves: conductor can then show pools and change their sizes live (devinrosen/conductor-ai#4038). 5 to 7 replace its queue routes, and 8 and 9 its run and gate routes.
