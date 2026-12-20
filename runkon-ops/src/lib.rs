//! What people do with runkon, as functions: each has a typed request, a result to show and
//! typed refusals. A CLI, a terminal UI, a web app and an MCP server call the same ones, so
//! none of them writes the checks and the wording again.
//!
//! So far the crate covers pools ([`PoolOps`]): list them with who holds and who waits, and
//! set or reset a size. [`ChangeWatcher`] tells a screen when to read them again.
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
//! # Live updates
//!
//! [`ChangeWatcher::poll`] reads the pools, compares them with its last reading and returns the
//! [`Topic`]s that differ. It sees changes by any process, and it has no thread of its own, so
//! a terminal UI calls it in its loop:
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
pub mod pools;

pub use changes::{ChangeWatcher, Changes, Topic};
pub use error::{IdKind, OpError, Refusal, RefusalCode, RefusalKind, RefusedId};
pub use pools::{CapacityReset, CapacitySet, HolderView, PoolOps, PoolRef, PoolView, SetCapacity};
