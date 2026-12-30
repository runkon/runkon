//! What people do with runkon, as functions: each has a typed request, a result to show and
//! typed refusals. A CLI, a terminal UI, a web app and an MCP server call the same ones, so
//! none of them writes the checks and the wording again.
//!
//! The crate covers pools ([`PoolOps`]): list them with who holds and who waits, and set or
//! reset a size; the queue ([`QueueOps`]): list its items, each with what it waits for, and
//! [change](#changing-the-queue) it; and [runs](#runs) ([`RunOps`]): list and read them,
//! cancel and resume them, answer their gates, and list what needs a person.
//! [`ChangeWatcher`] tells a screen when to read them again.
//!
//! - **Any process.** Operations work on the store, so no runner has to be live.
//! - **Time is passed in** as `now`, as in the stores.
//! - **A refusal isn't a failure.** [`OpError::Refused`] has a [`Refusal`] with a stable
//!   [`code`](Refusal::code), a message for a person and the ids involved; nothing changed.
//!   [`OpError::Failed`] is a store or host error.
//! - **No async runtime and no HTTP.** Operations block on the store. The `runkon-http` crate
//!   has the routes.
//!
//! ```
//! use std::sync::Arc;
//!
//! use chrono::{Duration, Utc};
//! use runkon_ops::{OpError, PoolOps, RefusalCode, SetCapacity};
//! use runkon_pool::{Holder, InMemoryPoolStore, PoolKey, PoolSpec, PoolStore};
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let store = Arc::new(InMemoryPoolStore::new(vec![
//!     PoolSpec::new("agent", 1),
//!     PoolSpec::new("merge:*", 1),
//! ])?);
//! let now = Utc::now();
//! let lane = PoolKey::new("merge:shop/main");
//! store.acquire(&lane, &Holder::run("r1", "merge"), 0, Duration::minutes(5), now)?;
//!
//! let pools = PoolOps::new(store)
//!     .with_labels(|holder| (holder.id() == "r1").then(|| "Fix the cart".to_string()))
//!     .with_max_capacity(8);
//!
//! // The pattern is listed beside the pool it sizes.
//! let keys: Vec<String> = pools.list(now)?.iter().map(|p| p.key.to_string()).collect();
//! assert_eq!(keys, ["agent", "merge:*", "merge:shop/main"]);
//!
//! // Two places in every merge lane, for an hour.
//! let request = SetCapacity { capacity: 2, until: Some(now + Duration::hours(1)) };
//! let set = pools.set_capacity("merge:*", &request, now)?;
//! assert_eq!(set.pools[1].id.as_str(), "merge:shop~2Fmain");
//! assert_eq!(set.pools[1].size.limit(), Some(2));
//! assert_eq!(set.pools[1].holders[0].label, "Fix the cart");
//!
//! // A typo is refused, and creates no pool.
//! match pools.set_capacity("merg:*", &request, now) {
//!     Err(OpError::Refused(refusal)) => assert_eq!(refusal.code, RefusalCode::UnknownPool),
//!     other => panic!("expected a refusal, got {other:?}"),
//! }
//! # Ok(())
//! # }
//! ```
//!
//! # The queue
//!
//! [`QueueOps`] reads a runner's stores ([`RunnerStores`](runkon_queue::RunnerStores)) from
//! any process, with no runner in it. [`list`](QueueOps::list) gives the runner, whether the
//! queue is [busy](QueueView::busy), the pause, and the open items (or all of them); and
//! [`get`](QueueOps::get) one item. Each [`ItemView`] has runkon's fields, what it waits for
//! ([`Wait`](runkon_queue::Wait)) and the host's own `detail`.
//!
//! The host says how to show its items through [`OpsHost`], apart from its `QueueHost`, which
//! only the runner's process has. Only [`OpsHost::item`] must be written: a label, a link and
//! the detail. [`OpsHost::blocker`] resolves an outside dependency, and [`OpsHost::pool`] the
//! pool of a phase. Each is called for every row, so it reads local data only.
//!
//! - **The waits are gathered here,** from one read each of the items, the pools and the
//!   runner, however many items there are, and then
//!   [`wait_for`](runkon_queue::wait_for) works each out. A host writes none of it.
//! - **The pool of an item's next phase** is the one the runner put it in, as a holder or a
//!   waiter. For an item not in a pool yet, it is what [`OpsHost::pool`] answers: by default the
//!   phase's own. A host whose `QueueHost::pool` answers otherwise gives the same answer there.
//! - **With no runner live,** an item that could start waits for
//!   [`RunnerStopped`](runkon_queue::Wait::RunnerStopped): its place in a pool's line doesn't
//!   count, since nothing would start it.
//! - **No claim token** is shown, nor a lease's generation.
//!
//! ```
//! use std::sync::Arc;
//!
//! use chrono::Utc;
//! use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
//! use runkon_ops::{ItemFilter, ItemText, NoAdd, OpsHost, QueueOps};
//! use runkon_pool::{InMemoryPoolStore, PoolSpec};
//! use runkon_queue::{
//!     InMemoryQueueStore, NewItem, PhaseDef, Phases, QueueItem, QueueStore, RunnerStores, Wait,
//! };
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Serialize, Deserialize)]
//! struct Ticket {
//!     number: u32,
//! }
//!
//! /// Shows a ticket by its number, with the number as its detail.
//! struct Tickets;
//!
//! impl OpsHost<Ticket> for Tickets {
//!     type ItemDetail = u32;
//!     // It adds no items through the operations.
//!     type AddRequest = NoAdd;
//!
//!     fn item(&self, item: &QueueItem<Ticket>) -> ItemText<u32> {
//!         let number = item.payload.number;
//!         ItemText::new(format!("Ticket {number}"), number)
//!     }
//! }
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let queue = Arc::new(InMemoryQueueStore::new());
//! let stores = RunnerStores {
//!     queue: queue.clone(),
//!     runner: queue.clone(),
//!     pools: Arc::new(InMemoryPoolStore::new(vec![PoolSpec::new("agent", 1)])?),
//!     runs: Arc::new(InMemoryWorkflowPersistence::new()),
//! };
//! let phases = Phases::new(vec![PhaseDef::new("run", "ticket-to-pr", "agent")])?;
//! let now = Utc::now();
//! let new = NewItem::new(Ticket { number: 7 }, phases.plan(&[])?);
//! queue.enqueue(new.encode()?, now)?;
//!
//! let ops = QueueOps::new(stores, phases, Tickets);
//! let view = ops.list(ItemFilter::Open, now)?;
//! assert_eq!(view.items[0].label, "Ticket 7");
//! assert_eq!(view.items[0].detail, 7);
//! // No runner is live, so nothing would start it.
//! assert_eq!(view.items[0].wait, Some(Wait::RunnerStopped));
//! # Ok(())
//! # }
//! ```
//!
//! # Changing the queue
//!
//! [`QueueOps`] changes the queue too, from any process: [`add`](QueueOps::add),
//! [`move_items`](QueueOps::move_items), [`remove`](QueueOps::remove),
//! [`retry`](QueueOps::retry), [`set_after`](QueueOps::set_after) and
//! [`release_after`](QueueOps::release_after),
//! [`mark_being_fixed`](QueueOps::mark_being_fixed) and
//! [`clear_being_fixed`](QueueOps::clear_being_fixed), [`pause`](QueueOps::pause) and
//! [`resume`](QueueOps::resume), and the runner's [`stop_runner`](QueueOps::stop_runner),
//! [`cancel_stop`](QueueOps::cancel_stop) and [`drop_holds`](QueueOps::drop_holds).
//!
//! - **The host adds the items.** A caller sends the host's own
//!   [`AddRequest`](OpsHost::AddRequest), and [`OpsHost::new_item`] makes the item of it. A
//!   host that adds none writes `type AddRequest = NoAdd;`.
//! - **The host can refuse, never allow.** [`OpsHost::may`] is asked about each
//!   [`ItemAction`] after runkon's own checks passed.
//! - **The host's own changes go in the same write.** [`OpsHost::change`] edits the item
//!   that a person retries, holds, releases or marks, after runkon's change, and both are
//!   stored in one fenced write. See [below](#the-hosts-own-changes-in-the-same-write).
//! - **The host says which retries a parked item offers,** with
//!   [`OpsHost::retry_options`], and takes part in a pause, a resume, a stop and a drop of
//!   holds with [`OpsHost::may_change_queue`] and [`OpsHost::queue_changed`]. See
//!   [below](#the-hosts-retry-options-and-its-part-in-queue-wide-changes).
//! - **Lost races are tried again,** at most 5 times, each try reading and checking
//!   everything again. Then the refusal is `changed_meanwhile`.
//! - **`remove` is all or none,** and refuses an item whose run hasn't ended
//!   (`item_in_flight`, naming the run). A run whose engine died hasn't ended: the runner
//!   resumes it.
//! - **Every result says whether a runner is live** (`runner_live`). With none, the change is
//!   stored, but nothing starts until one runs.
//! - **The host's own calls.** [`set_base_conflict`](QueueOps::set_base_conflict) and
//!   [`clear_base_conflict`](QueueOps::clear_base_conflict) mark and unmark an item whose
//!   base conflicts, for the host's merge to resolve at its turn. They are the host's, not a
//!   person's: they don't ask [`OpsHost::may`], no HTTP route makes them, and
//!   [`QueueChanges`] doesn't have them. The item keeps its place and turn, its view shows
//!   [`base_conflict`](ItemView::base_conflict) and the
//!   [`BaseConflict`](runkon_queue::Wait::BaseConflict) wait, and
//!   [`needs_person`](RunOps::needs_person) doesn't list it.
//!   [`send_back`](QueueOps::send_back) sends an item that waits for its phase back to an
//!   earlier one, as the host's own call too; every item's view shows its
//!   [`send_backs`](ItemView::send_backs).
//!
//! ```
//! use std::sync::Arc;
//!
//! use chrono::Utc;
//! use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
//! use runkon_ops::{ItemText, OpError, OpsHost, QueueOps, Refusal, RefusalCode};
//! use runkon_pool::{InMemoryPoolStore, PoolSpec};
//! use runkon_queue::{
//!     InMemoryQueueStore, NewItem, ParkReason, PhaseDef, Phases, Placement, QueueItem,
//!     QueueStore, RunnerStores,
//! };
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Serialize, Deserialize)]
//! struct Ticket {
//!     number: u32,
//! }
//!
//! /// Adds a ticket by its number, once.
//! struct Tickets(Phases);
//!
//! impl OpsHost<Ticket> for Tickets {
//!     type ItemDetail = u32;
//!     type AddRequest = Ticket;
//!
//!     fn item(&self, item: &QueueItem<Ticket>) -> ItemText<u32> {
//!         ItemText::new(format!("Ticket {}", item.payload.number), item.payload.number)
//!     }
//!
//!     fn new_item(&self, ticket: Ticket) -> Result<NewItem<Ticket>, Refusal> {
//!         let plan = self.0.plan(&[]).map_err(|error| {
//!             Refusal::new(RefusalCode::InvalidRequest, error.to_string())
//!         })?;
//!         let key = format!("ticket-{}", ticket.number);
//!         Ok(NewItem::new(ticket, plan).with_unique_key(key))
//!     }
//! }
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let queue = Arc::new(InMemoryQueueStore::new());
//! let stores = RunnerStores {
//!     queue: queue.clone(),
//!     runner: queue.clone(),
//!     pools: Arc::new(InMemoryPoolStore::new(vec![PoolSpec::new("agent", 1)])?),
//!     runs: Arc::new(InMemoryWorkflowPersistence::new()),
//! };
//! let phases = Phases::new(vec![PhaseDef::new("run", "ticket-to-pr", "agent")])?;
//! let ops = QueueOps::new(stores, phases.clone(), Tickets(phases));
//! let now = Utc::now();
//!
//! let added = ops.add(vec![Ticket { number: 7 }], Placement::Last, now)?;
//! // Stored, but no runner is live to start it.
//! assert!(!added.runner_live);
//! let id = added.items[0].item.id.to_string();
//!
//! // Only a parked item can be retried.
//! match ops.retry(&id, None, now) {
//!     Err(OpError::Refused(refusal)) => assert_eq!(refusal.code, RefusalCode::ItemNotParked),
//!     other => panic!("expected a refusal, got {other:?}"),
//! }
//! let mut item = queue.get(&added.items[0].item.id)?.expect("stored");
//! item.park(ParkReason::Held { note: "wait".into() }, now)?;
//! assert!(queue.update(&item, now)?.is_applied());
//! ops.retry(&id, None, now)?;
//!
//! // Its run hasn't started, so it can go.
//! let removed = ops.remove(&[id], now)?;
//! assert_eq!(removed.items[0].label, "Ticket 7");
//! # Ok(())
//! # }
//! ```
//!
//! ## The host's own changes in the same write
//!
//! A host whose retry changes more than runkon's (a field of its payload, a mark, the phase)
//! writes [`OpsHost::change`]. It runs in the write of [`retry`](QueueOps::retry),
//! [`set_after`](QueueOps::set_after), [`release_after`](QueueOps::release_after),
//! [`mark_being_fixed`](QueueOps::mark_being_fixed) and
//! [`clear_being_fixed`](QueueOps::clear_being_fixed), after runkon's change and
//! [`OpsHost::may`], so a runner never reads the item with one change and not the other. An
//! error stores nothing. It may not change the item's id, revision, creation time or claim.
//!
//! It runs again on each try, when another process wrote the item in between, with the item
//! as that try read it. So it must have no side effects.
//!
//! ```
//! use std::sync::Arc;
//!
//! use chrono::{Duration, Utc};
//! use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
//! use runkon_ops::{
//!     ItemAction, ItemText, MarkBeingFixed, OpError, OpsHost, QueueOps, Refusal, RefusalCode,
//! };
//! use runkon_pool::{InMemoryPoolStore, PoolSpec};
//! use runkon_queue::{
//!     InMemoryQueueStore, NewItem, ParkReason, PhaseDef, Phases, Placement, QueueItem,
//!     QueueStore, RunnerStores,
//! };
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Serialize, Deserialize)]
//! struct Ticket {
//!     number: u32,
//!     retried: u32,
//! }
//!
//! /// Counts the retries in the payload, and keeps a mark's note short.
//! struct Tickets(Phases);
//!
//! impl OpsHost<Ticket> for Tickets {
//!     type ItemDetail = u32;
//!     type AddRequest = Ticket;
//!
//!     fn item(&self, item: &QueueItem<Ticket>) -> ItemText<u32> {
//!         ItemText::new(format!("Ticket {}", item.payload.number), item.payload.number)
//!     }
//!
//!     fn new_item(&self, ticket: Ticket) -> Result<NewItem<Ticket>, Refusal> {
//!         let plan = self.0.plan(&[]).map_err(|error| {
//!             Refusal::new(RefusalCode::InvalidRequest, error.to_string())
//!         })?;
//!         Ok(NewItem::new(ticket, plan))
//!     }
//!
//!     fn change(
//!         &self,
//!         action: &ItemAction,
//!         _before: &QueueItem<Ticket>,
//!         after: &mut QueueItem<Ticket>,
//!     ) -> Result<(), OpError> {
//!         match action {
//!             ItemAction::Retry { .. } => after.payload.retried += 1,
//!             ItemAction::MarkBeingFixed { note, .. } if note.len() > 80 => {
//!                 let refusal = Refusal::new(RefusalCode::NotAllowed, "the note is too long");
//!                 return Err(refusal.into());
//!             }
//!             _ => {}
//!         }
//!         Ok(())
//!     }
//! }
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let queue = Arc::new(InMemoryQueueStore::new());
//! let stores = RunnerStores {
//!     queue: queue.clone(),
//!     runner: queue.clone(),
//!     pools: Arc::new(InMemoryPoolStore::new(vec![PoolSpec::new("agent", 1)])?),
//!     runs: Arc::new(InMemoryWorkflowPersistence::new()),
//! };
//! let phases = Phases::new(vec![PhaseDef::new("run", "ticket-to-pr", "agent")])?;
//! let ops = QueueOps::new(stores, phases.clone(), Tickets(phases));
//! let now = Utc::now();
//!
//! let ticket = Ticket { number: 7, retried: 0 };
//! let added = ops.add(vec![ticket], Placement::Last, now)?;
//! let item_id = added.items[0].item.id;
//! let id = item_id.to_string();
//! let mut item = queue.get(&item_id)?.expect("stored");
//! item.park(ParkReason::Held { note: "wait".into() }, now)?;
//! assert!(queue.update(&item, now)?.is_applied());
//!
//! // Too long a note: refused, and nothing is stored.
//! let mark = MarkBeingFixed { note: "x".repeat(81), until: now + Duration::hours(1) };
//! match ops.mark_being_fixed(&id, &mark, None, now) {
//!     Err(OpError::Refused(refusal)) => assert_eq!(refusal.code, RefusalCode::NotAllowed),
//!     other => panic!("expected a refusal, got {other:?}"),
//! }
//!
//! // The retry clears the park, and the host's count goes up, in the same write.
//! ops.retry(&id, None, now)?;
//! let stored: QueueItem<Ticket> = queue.get(&item_id)?.expect("stored").decode()?;
//! assert!(!stored.is_parked());
//! assert_eq!(stored.payload.retried, 1);
//! # Ok(())
//! # }
//! ```
//!
//! ## The host's retry options, and its part in queue-wide changes
//!
//! A host whose retries depend on what happened since an item was parked (a run that can no
//! longer be resumed, a sign-off still missing) writes [`OpsHost::retry_options`]. Its list
//! replaces the options stored with the park, the recommended one first, wherever they are
//! read: the views, [`retry`](QueueOps::retry), [`set_after`](QueueOps::set_after) of a
//! parked item, [`RunOps::resume`] of a queued run and [`RunOps::needs_person`]. It is
//! never stored. It is called for every parked row of a view, so it must be quick and read
//! local data only, as [`OpsHost::item`].
//!
//! [`OpsHost::may_change_queue`] is asked about a [`QueueAction`] after runkon's own checks
//! and before the write, and can only add a refusal. [`OpsHost::queue_changed`] is told once
//! after the write was stored, for the host's own notes and wake-ups; not after a refusal,
//! nor when nothing was written. A host that writes neither behaves as before.
//!
//! ```
//! use std::sync::{Arc, Mutex};
//!
//! use chrono::{Duration, Utc};
//! use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
//! use runkon_ops::{
//!     ItemText, OpError, OpsHost, PauseRequest, QueueAction, QueueOps, Refusal, RefusalCode,
//! };
//! use runkon_pool::{InMemoryPoolStore, PoolSpec};
//! use runkon_queue::{
//!     InMemoryQueueStore, NewItem, ParkReason, PauseAllow, PhaseDef, Phases, Placement,
//!     QueueItem, QueueStore, RetryOption, RunnerStores,
//! };
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Serialize, Deserialize)]
//! struct Ticket {
//!     number: u32,
//! }
//!
//! /// Closes tickets in its tracker, never by a retry; pauses for a day at most; and notes
//! /// each change of the queue.
//! struct Tickets {
//!     phases: Phases,
//!     changes: Arc<Mutex<Vec<QueueAction>>>,
//! }
//!
//! impl OpsHost<Ticket> for Tickets {
//!     type ItemDetail = u32;
//!     type AddRequest = Ticket;
//!
//!     fn item(&self, item: &QueueItem<Ticket>) -> ItemText<u32> {
//!         ItemText::new(format!("Ticket {}", item.payload.number), item.payload.number)
//!     }
//!
//!     fn new_item(&self, ticket: Ticket) -> Result<NewItem<Ticket>, Refusal> {
//!         let plan = self.phases.plan(&[]).map_err(|error| {
//!             Refusal::new(RefusalCode::InvalidRequest, error.to_string())
//!         })?;
//!         Ok(NewItem::new(ticket, plan))
//!     }
//!
//!     fn retry_options(&self, item: &QueueItem<Ticket>) -> Option<Vec<RetryOption>> {
//!         let park = item.park.as_ref()?;
//!         let options = park.options.iter().filter(|option| {
//!             **option != RetryOption::CloseAsDone
//!         });
//!         Some(options.cloned().collect())
//!     }
//!
//!     fn may_change_queue(&self, action: &QueueAction) -> Result<(), Refusal> {
//!         match action {
//!             QueueAction::Pause { request } => match request.until {
//!                 Some(until) if until <= Utc::now() + Duration::days(1) => Ok(()),
//!                 _ => Err(Refusal::new(RefusalCode::NotAllowed, "a pause lasts a day at most")),
//!             },
//!             _ => Ok(()),
//!         }
//!     }
//!
//!     fn queue_changed(&self, action: &QueueAction) {
//!         // A host logs its own failure here: the change stands.
//!         if let Ok(mut changes) = self.changes.lock() {
//!             changes.push(action.clone());
//!         }
//!     }
//! }
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let queue = Arc::new(InMemoryQueueStore::new());
//! let stores = RunnerStores {
//!     queue: queue.clone(),
//!     runner: queue.clone(),
//!     pools: Arc::new(InMemoryPoolStore::new(vec![PoolSpec::new("agent", 1)])?),
//!     runs: Arc::new(InMemoryWorkflowPersistence::new()),
//! };
//! let phases = Phases::new(vec![PhaseDef::new("run", "ticket-to-pr", "agent")])?;
//! let changes = Arc::new(Mutex::new(Vec::new()));
//! let host = Tickets { phases: phases.clone(), changes: Arc::clone(&changes) };
//! let ops = QueueOps::new(stores, phases, host);
//! let now = Utc::now();
//!
//! let added = ops.add(vec![Ticket { number: 7 }], Placement::Last, now)?;
//! let item_id = added.items[0].item.id;
//! let id = item_id.to_string();
//! let mut item = queue.get(&item_id)?.expect("stored");
//! item.park(ParkReason::Held { note: "wait".into() }, now)?;
//! assert!(queue.update(&item, now)?.is_applied());
//!
//! // The park stores starting over and closing; the host offers only starting over.
//! let view = ops.get(&id, now)?;
//! assert_eq!(view.park.expect("parked").options, vec![RetryOption::StartOver]);
//! match ops.retry(&id, Some(RetryOption::CloseAsDone), now) {
//!     Err(OpError::Refused(refusal)) => {
//!         assert_eq!(refusal.code, RefusalCode::OptionNotOffered);
//!     }
//!     other => panic!("expected a refusal, got {other:?}"),
//! }
//! ops.retry(&id, None, now)?;
//!
//! // A pause with no end is refused, and nothing is stored; one for an hour is noted.
//! let forever = PauseRequest {
//!     reason: "freeze".into(),
//!     until: None,
//!     allow: PauseAllow::Nothing,
//! };
//! assert!(matches!(ops.pause(&forever, now), Err(OpError::Refused(_))));
//! assert!(changes.lock().expect("not poisoned").is_empty());
//! let hour = PauseRequest { until: Some(now + Duration::hours(1)), ..forever };
//! ops.pause(&hour, now)?;
//! let noted = changes.lock().expect("not poisoned").clone();
//! assert_eq!(noted, vec![QueueAction::Pause { request: hour }]);
//! # Ok(())
//! # }
//! ```
//!
//! [`QueueChanges`] has the same changes with the add requests and the detail as JSON, for a
//! caller that isn't generic over the host, such as `runkon-http`.
//!
//! # Runs
//!
//! [`RunOps`] works on the workflow store and the pool store the engines use, from any
//! process: [`list`](RunOps::list) a page of runs, [`get`](RunOps::get) one with its steps
//! and child runs, [`cancel`](RunOps::cancel), [`pause`](RunOps::pause) and
//! [`resume`](RunOps::resume) one, read a
//! [`gate`](RunOps::gate) and [answer](RunOps::answer_gate) it, and list what
//! [needs a person](RunOps::needs_person).
//!
//! - **A view never has the lease token.** [`RunView`] is a chosen set of a run's fields;
//!   its inputs and definition snapshot are separate reads.
//! - **An answer names its run and step,** and the store checks that the step is a waiting
//!   gate of that run in the same write. So of two answers the first is kept, and the second
//!   is refused as `gate_not_waiting` with the gate's [`status`](Refusal::status).
//! - **Who answers** is the caller's `by`, recorded as the gate's `approved_by`; a request
//!   can't name it.
//! - **`cancel` writes `cancelling`,** which an engine in any process and the queue runner act
//!   on. With no runner live and no engine holding the run, it ends the run and the runs
//!   under it itself. An ended run is refused as `run_ended`, but for a `failed` or
//!   `stopped` root that the host plans to resume, given with
//!   [`with_planned_resume`](RunOps::with_planned_resume): that one is cancelled, and the
//!   host drops its plan.
//! - **`resume`: runkon owns the rules, the host owns the process.** A run whose tree's root
//!   is a queue item's current run, given [`with_queue`](RunOps::with_queue), is resumed by a
//!   retry with `ResumeFrom`, and the runner resumes it ([`RunResumed::Runner`]). Any other
//!   run goes to the host's hook, given with [`with_resume`](RunOps::with_resume), once
//!   `RunOps` has checked it: `failed`, `stopped`, or not ended and held by no engine. The
//!   hook starts the engine and returns ([`RunResumed::Host`]). Without a hook such a run is
//!   refused as `run_not_queued`; a held one as `run_held`, an ended one as `run_ended`, a
//!   step it doesn't have as `step_not_found`.
//! - **`pause` stores a request on the root of the run's tree.** An engine pauses at its
//!   next step boundary, and a tree no engine holds is paused at once ([`RunPaused`]). The
//!   run is then `waiting` on `WaitingOn::Paused`. `resume` takes back a request that
//!   hasn't taken effect ([`RunResumed::PauseTakenBack`]), lets the runner resume a paused
//!   queued run ([`RunResumed::Unpaused`]), and otherwise resumes through the hook.
//!
//! ```
//! use std::sync::Arc;
//!
//! use chrono::Utc;
//! use runkon_flow::dsl::GateKind;
//! use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
//! use runkon_flow::status::WorkflowStepStatus;
//! use runkon_flow::traits::persistence::{
//!     GateStepInfo, NewRun, NewStep, RunStore, StepStore, StepUpdate,
//! };
//! use runkon_ops::{AnswerGate, NextWait, OpError, RefusalCode, RunOps};
//! use runkon_pool::InMemoryPoolStore;
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let store = Arc::new(InMemoryWorkflowPersistence::new());
//! let now = Utc::now();
//! // A run waiting at a gate for a person, with no engine left: as a host leaves it.
//! let run = store.create_run(
//!     NewRun {
//!         workflow_name: "release".into(),
//!         parent_run_id: String::new(),
//!         dry_run: false,
//!         trigger: "manual".into(),
//!         definition_snapshot: None,
//!         parent_workflow_run_id: None,
//!     },
//!     now,
//! )?;
//! let gate = NewStep {
//!     generation: run.generation,
//!     workflow_run_id: run.id.clone(),
//!     step_name: "sign_off".into(),
//!     role: "gate".into(),
//!     can_commit: false,
//!     position: 0,
//!     iteration: 0,
//!     retry_count: None,
//!     gate: Some(GateStepInfo {
//!         gate_type: GateKind::HumanApproval,
//!         prompt: Some("Ship it?".into()),
//!         timeout_secs: None,
//!         options: vec![],
//!     }),
//!     script: None,
//! };
//! let step = store.insert_step(gate, now)?;
//! let waiting = StepUpdate {
//!     generation: run.generation,
//!     status: WorkflowStepStatus::Waiting,
//!     child_run_id: None,
//!     result_text: None,
//!     context_out: None,
//!     markers_out: None,
//!     retry_count: None,
//!     structured_output: None,
//!     step_error: None,
//!     output_file: None,
//!     failure_cause: None,
//! };
//! store.update_step(&step, waiting, now)?;
//!
//! let runs = RunOps::new(store, Arc::new(InMemoryPoolStore::new(vec![])?));
//! assert_eq!(runs.gate(&run.id, &step)?.prompt.as_deref(), Some("Ship it?"));
//!
//! let answer = AnswerGate::approve().with_feedback("looks good");
//! let answered = runs.answer_gate(&run.id, &step, &answer, "ann", now)?;
//! assert_eq!(answered.gate.answer.unwrap().by.as_deref(), Some("ann"));
//! // No engine holds the run and it isn't queued: its host resumes it, through the hook
//! // given with `RunOps::with_resume`.
//! assert_eq!(answered.next, NextWait::Host);
//!
//! // A second answer is refused, with the gate's status.
//! match runs.answer_gate(&run.id, &step, &AnswerGate::reject(), "bob", now) {
//!     Err(OpError::Refused(refusal)) => {
//!         assert_eq!(refusal.code, RefusalCode::GateNotWaiting);
//!         assert_eq!(refusal.status.as_deref(), Some("completed"));
//!     }
//!     other => panic!("expected a refusal, got {other:?}"),
//! }
//! # Ok(())
//! # }
//! ```
//!
//! # Live updates
//!
//! [`ChangeWatcher::poll`] reads the pools, and the queue when it has one
//! ([`with_queue`](ChangeWatcher::with_queue)), and the runs that haven't ended when it has
//! them ([`with_runs`](ChangeWatcher::with_runs)), compares them with its last reading and returns
//! the [`Topic`]s that differ. Heartbeats and renewed leases are no change. It sees changes
//! by any process, and it has no thread of its own, so a terminal UI calls it in its loop:
//!
//! ```no_run
//! use runkon_ops::{ChangeWatcher, OpError, PoolOps};
//!
//! fn watch(pools: PoolOps) -> Result<(), OpError> {
//!     let mut watcher = ChangeWatcher::new(pools.clone());
//!     watcher.poll(chrono::Utc::now())?; // Only records, so nothing after it is missed.
//!     loop {
//!         println!("{} pools", pools.list(chrono::Utc::now())?.len());
//!         while watcher.poll(chrono::Utc::now())?.is_empty() {
//!             std::thread::sleep(std::time::Duration::from_secs(2));
//!         }
//!     }
//! }
//! ```
//!
//! # Features
//!
//! - `utoipa`: OpenAPI schemas (`utoipa::ToSchema`) for the views, results, requests,
//!   changes and refusals, the runs' among them, and for [`NoAdd`].

pub mod changes;
pub mod error;
pub mod host;
pub mod pools;
pub mod queue;
pub mod queue_changes;
pub mod runs;

pub use changes::{ChangeWatcher, Changes, Topic};
pub use error::{IdKind, OpError, Refusal, RefusalCode, RefusalKind, RefusedId};
pub use host::{ItemAction, ItemText, NoAdd, OpsHost, QueueAction};
pub use pools::{CapacityReset, CapacitySet, HolderView, PoolOps, PoolRef, PoolView, SetCapacity};
pub use queue::{ClaimView, ItemFilter, ItemView, QueueOps, QueueReads, QueueView, RunnerView};
pub use queue_changes::{
    Added, AddedItem, BaseConflictCleared, BeingFixedCleared, HoldsDropped, ItemChanged,
    MarkBeingFixed, MoveItems, Moved, PauseRequest, Paused, QueueChanges, RemoveItems, Removed,
    Resumed, RetryItem, SentBack, SetAfter, StopAsked, StopCancelled,
};
pub use runs::{
    AnswerGate, CancelRun, Cancelled, FanOutView, GateAnswerView, GateAnswered, GateChoice,
    GateDecision, GateView, NeedsPerson, NextWait, PauseRun, PersonTask, PlannedResume,
    ResolverGateAnswers, ResumeRun, RunDetail, RunOps, RunPage, RunPaused, RunQuery, RunResumed,
    RunView, StepGate, StepView, DEFAULT_RUN_PAGE,
};
