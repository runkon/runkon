# Changelog — runkon-ops

## 0.25.0 — Breaking

- **Added:** `RunOps::with_resume`, a host hook that resumes a run outside the queue once `RunOps` has checked it: a `failed` or `stopped` run, or one that hasn't ended and that no engine holds. The hook gets the root run of the tree and the `ResumeRun`, starts the engine, and returns; its error reaches the caller as it is. New refusals `run_held` (an engine holds the run, 409) and `step_not_found` (the run has no such step, 422); a `cancelling` run is refused as `run_not_resumable`, a `completed` or `cancelled` one as `run_ended`. Without a hook such a run is refused as `run_not_queued`, as before.
- **Changed (breaking):** `RunOps::resume` takes a `&ResumeRun` instead of the step, and returns `RunResumed`: `Runner { changed }` for a queued run (the `ItemChanged` it returned before), or `Host { run }`, the root run as read after the hook returned. Pass `&ResumeRun { step, host: None }` and match on the result where you used the `ItemChanged`.
- **Changed (breaking):** `ResumeRun` has a new field `host: Option<serde_json::Value>`, opaque to runkon and passed to the hook as it came; for a queued run it is refused as `invalid_request`. Add `host: None` to struct literals, or use `..Default::default()`.

## 0.24.0 — Breaking

- **Added:** pool views show a process outside any run as a holder or waiter: `HolderView::holder` is `{"kind": "process", "id": …, "label": …}`, and its default label is the process's own label (`process <id>` when that is empty) unless the host's label hook names it. The `Holder` schema has the `process` variant, and `Waiter` a nullable `lease_until`.

- **Changed (breaking):** `PoolView::capacity` is `Option<u32>`, `None` (`null` in JSON) for an unlimited pool. Read `Some(n)` where you read `n`.
- **Added:** `PoolView::unlimited` and `PoolView::external`, so a host can label an external pool's card "Waiting on outside sources", and the refusal code `pool_unlimited` (`RefusalCode::PoolUnlimited`, kind invalid): `set_capacity` and `reset_capacity` return it for an unlimited pool, a pattern stored as unlimited, or a pool an unlimited pattern sizes.

## 0.23.0 — Breaking

- **Added:** `ItemView::base_conflict`, the host's mark that merging the new base into the item's work conflicts, for its merge to resolve at the item's turn: the files and when they were found. Its `wait` is `Wait::BaseConflict` while it waits to start a phase. The `utoipa` schema of `ItemView` has the field.
- **Added:** `QueueOps::set_base_conflict(item, files, now)` and `QueueOps::clear_base_conflict(item, now)`, the host's own calls to set and clear the mark. They don't ask `OpsHost::may`, and `QueueChanges` doesn't have them. Setting refuses `item_done` and `item_parked`; both refuse `invalid_item_id`, `item_not_found` and `changed_meanwhile`. The item keeps its place and turn. `clear_base_conflict` returns a `BaseConflictCleared` (`item`, `cleared`, `runner_live`). `RunOps::needs_person` doesn't list an item with the mark.

## 0.22.0 — Breaking

- **Added:** `QueueOps`, the queue's reads, over a runner's `RunnerStores` from any process with no runner in it. `list(filter, now)` returns a `QueueView` (the runner as a `RunnerView`, whether the queue is `busy`, the pause while it holds, and the open items or, with `ItemFilter::All`, all of them), and `get(item, now)` one item's `ItemView`. An `ItemView` has runkon's fields, what the item waits for (`wait`, worked out by `runkon_queue::wait_for` from facts gathered here) and the host's own `detail`. A call reads the items, the pools and the runner once each, however many items there are. With no runner live, an item that could start waits for `RunnerStopped`. No claim token or lease generation is shown.
- **Added:** `OpsHost<P>`, what the operations ask of the host about its items, apart from `QueueHost`: `item` (a label, a link and the host's `ItemDetail`, as an `ItemText`) and, with defaults, `blocker`, `pool` (the pool of a phase for an item the runner hasn't put in a pool yet, by default the phase's own) and `run_label`. Each is called for every row, so it must read local data only.
- **Added:** `QueueReads`, the queue's reads with the detail as JSON, for a caller that isn't generic over the host. `QueueOps` and `Arc<T>` implement it.
- **Added:** `Topic::Queue` (`queue`) and `ChangeWatcher::with_queue`. The watcher then reports the queue's changes, a pause that runs out included, but not a heartbeat or a renewed lease.
- **Added:** the refusal codes `item_not_found` and `invalid_item_id`, and `IdKind::Item`.
- **Changed:** the crate depends on `runkon-queue` and `runkon-flow`, and its `utoipa` feature turns on theirs.

- **Added:** the queue's changes on `QueueOps`, from any process: `add`, `move_items`, `remove`, `retry`, `set_after`, `release_after`, `mark_being_fixed`, `clear_being_fixed`, `pause`, `resume`, `stop_runner`, `cancel_stop` and `drop_holds`. Each result has the changed items as `ItemView`s and `runner_live`. A change of one item that loses a race reads and decides again, up to 5 times, then refuses `changed_meanwhile`; a refusal changes nothing.
- **Added:** `remove` removes all the items or none, and refuses an item whose run hasn't ended (`item_in_flight`, naming the item and its run): a run still going, also when its engine died, and an item the runner claimed to start or to open a run again. A claim on a run that ended after it was granted is ended, and the item removed.
- **Added:** the requests `MoveItems`, `RemoveItems`, `RetryItem`, `SetAfter`, `MarkBeingFixed` and `PauseRequest`, and the results `Added`, `AddedItem`, `Moved`, `Removed`, `ItemChanged`, `BeingFixedCleared`, `Paused`, `Resumed`, `StopAsked`, `StopCancelled` and `HoldsDropped`, with OpenAPI schemas under `utoipa`.
- **Added:** `QueueChanges`, the changes with the detail and the add requests as JSON, for a caller that isn't generic over the host. `QueueOps` implements it.
- **Added:** the refusal codes `anchor_not_found`, `changed_meanwhile`, `item_in_flight`, `item_not_parked`, `item_parked`, `item_done`, `no_after_hold`, `option_not_offered`, `stop_already_delivered`, `not_allowed`, `invalid_placement`, `invalid_after`, `invalid_pause` and `invalid_request`, `IdKind::Run`, and `Refusal::about_all`, which names several ids at once.
- **Added:** `ItemAction`, what `OpsHost::may` is asked about, and `NoAdd`, the `AddRequest` of a host that adds no items through the operations.
- **Changed (breaking):** `OpsHost` has an associated type `AddRequest`, what a caller sends to add an item, and `new_item` makes the item from it. A host that adds nothing writes `type AddRequest = NoAdd;` and keeps the default `new_item`, which refuses. `may(item, action)` lets the host refuse a change of an item; by default it allows everything.

- **Added:** `RunOps`, what a person does with workflow runs, from any process on the stores the engines use: `list` a page of runs newest first (`RunQuery`, `RunPage`, with a cursor), `get` one with its steps and child runs (`RunDetail`), read its `inputs` and `definition`, `cancel` and `resume` it, read a `gate` and `answer_gate` it, and list what `needs_person`. `with_queue` adds the queue and `with_labels` the host's words for a run.
- **Added:** the views `RunView`, `StepView` (with `StepGate` and `FanOutView`), `GateView` (with `GateChoice` and `GateAnswerView`) and the results `Cancelled`, `GateAnswered`, `NextWait`, `NeedsPerson` and `PersonTask`, and the requests `AnswerGate` (with `GateDecision`), `CancelRun` and `ResumeRun`, with OpenAPI schemas under `utoipa`. No view has the run's lease token or generation; its inputs and definition snapshot are separate reads.
- **Added:** `answer_gate` names its run and step, and the store checks that the step is a waiting gate of that run in the same write: of two answers the first is kept and the second is refused as `gate_not_waiting` with the gate's status, and an answer for another run's step or an earlier gate changes nothing. The caller's `by` is recorded as the gate's `approved_by`, and the result says what the run waits for next.
- **Added:** `cancel` writes `cancelling` with the reason, which engines in any process and the queue runner act on. With no runner live and no engine holding the run, it ends the run and the runs under it itself and frees their pool places. `resume` resumes a queued run through a retry with `ResumeFrom`; a run outside the queue is refused as `run_not_queued`.
- **Added:** the refusal codes `run_not_found`, `run_ended`, `run_not_resumable`, `run_not_queued`, `invalid_cursor`, `invalid_limit`, `gate_not_found`, `gate_not_waiting`, `gate_of_other_run`, `gate_not_for_person`, `step_id_missing` and `unknown_selection`; `IdKind::Step`; and `Refusal::status`, set with `with_status`, the status of what a refusal is about (a gate's for `gate_not_waiting`, a run's for `run_ended`), left out of the JSON when unset.
- **Added:** `Topic::Runs` and `Changes::runs`, the ids of the runs that changed, which `ChangeWatcher::with_runs` reports. A renewed lease is no change.
- **Added:** `answer_gate` answers only a gate that waits for a person; an answer to one a resolver decides (`pr_approval`, `pr_checks`, `quality`) is refused as `gate_not_for_person` and changes nothing.

## 0.21.0 — Breaking

- **Added:** the crate, with the operations on pools that a CLI, a terminal UI or a web app offers. `PoolOps` works over any `runkon_pool::PoolStore`, from any process, with no runner live: `list`, `get`, `set_capacity` (with an optional end time) and `reset_capacity`. A `PoolView` has the pool's id, its size and where that comes from, and its holders and waiters with a label and since when. The host may give labels (`with_labels`) and a capacity limit (`with_max_capacity`).
- **Added:** `OpError`, which is `Refused` with a `Refusal` (a stable `code`, a message and the ids involved; nothing changed) or `Failed` with the store's or host's error. The codes are `unknown_pool`, `invalid_pool_id`, `invalid_until` and `capacity_too_large`.
- **Added:** a `utoipa` feature that derives `ToSchema` on the views, results, request and refusals.

- **Added:** `RefusalCode::kind()`, which returns a `RefusalKind`: `NotFound`, `Conflict` or `Invalid`. A caller that answers with its own status, such as an HTTP layer, can map the kind and so also handles codes that later releases add. `RefusalKind` is exhaustive.

- **Added:** `ChangeWatcher`, which tells a screen when to read again. Each `poll(now)` reads the pools, compares them with the last reading and returns `Changes` with the `Topic`s that differ, so far only `pools`. It sees changes by any process and a size whose time limit ran out; a renewed lease is no change. The first poll only records, and a failed one keeps the last reading. It has no thread or timer of its own.

