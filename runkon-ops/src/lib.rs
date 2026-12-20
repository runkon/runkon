//! What people do with runkon, as functions: each has a typed request, a result to show and
//! typed refusals. A CLI, a terminal UI, a web app and an MCP server call the same ones, so
//! none of them writes the checks and the wording again.
//!
//! So far the crate covers pools ([`PoolOps`]): list them with who holds and who waits, and
//! set or reset a size; and the queue ([`QueueOps`]): list its items, each with what it waits
//! for. [`ChangeWatcher`] tells a screen when to read them again.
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
//! assert_eq!(set.pools[1].capacity, 2);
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
//! use runkon_ops::{ItemFilter, ItemText, OpsHost, QueueOps};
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
//! # Live updates
//!
//! [`ChangeWatcher::poll`] reads the pools, and the queue when it has one
//! ([`with_queue`](ChangeWatcher::with_queue)), compares them with its last reading and returns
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
//! - `utoipa`: OpenAPI schemas (`utoipa::ToSchema`) for the views, results, request,
//!   changes and refusals.

pub mod changes;
pub mod error;
pub mod host;
pub mod pools;
pub mod queue;

pub use changes::{ChangeWatcher, Changes, Topic};
pub use error::{IdKind, OpError, Refusal, RefusalCode, RefusalKind, RefusedId};
pub use host::{ItemText, OpsHost};
pub use pools::{CapacityReset, CapacitySet, HolderView, PoolOps, PoolRef, PoolView, SetCapacity};
pub use queue::{ClaimView, ItemFilter, ItemView, QueueOps, QueueReads, QueueView, RunnerView};
