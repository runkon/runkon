//! Routes over [`runkon_ops`], as an axum [`Router`] that a host mounts in its own server.
//! The crate opens no port: the process, TLS and login are the host's.
//!
//! - [`read_only`] has the reads, and asks nobody.
//! - [`with_changes`] also has the changes. It can't be built without an [`Authorizer`],
//!   which it asks about every operation, reads included.
//!
//! ```
//! use std::sync::Arc;
//!
//! use axum::http::request::Parts;
//! use axum::Router;
//! use runkon_http::{Action, Actor, Authorizer, Denied, HttpConfig, RequestChecks};
//! use runkon_ops::PoolOps;
//! use runkon_pool::{InMemoryPoolStore, PoolSpec};
//!
//! struct Login;
//!
//! impl Authorizer for Login {
//!     fn authorize(&self, request: &Parts, _action: &Action) -> Result<Actor, Denied> {
//!         match request.headers.get("authorization") {
//!             Some(value) if value == "Bearer secret" => Ok(Actor::new("ann")),
//!             _ => Err(Denied::unauthenticated("log in first")),
//!         }
//!     }
//! }
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let store = InMemoryPoolStore::new(vec![PoolSpec::new("merge:*", 1)])?;
//! let pools = PoolOps::new(Arc::new(store)).with_max_capacity(8);
//! let config = HttpConfig::default();
//! let api = runkon_http::with_changes(pools, config.clone(), Login);
//!
//! // `GET /api/pools` and the rest, beside the host's own routes, all of them behind the
//! // `Host` and `Origin` checks.
//! let app: Router = Router::new()
//!     .nest("/api", api)
//!     .layer(RequestChecks::new(&config));
//! # Ok(())
//! # }
//! ```
//!
//! Without an authorizer it doesn't compile:
//!
//! ```compile_fail
//! # use std::sync::Arc;
//! # use runkon_http::HttpConfig;
//! # use runkon_ops::PoolOps;
//! # use runkon_pool::{InMemoryPoolStore, PoolSpec};
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! # let store = InMemoryPoolStore::new(vec![PoolSpec::new("merge:*", 1)])?;
//! # let pools = PoolOps::new(Arc::new(store)).with_max_capacity(8);
//! let api = runkon_http::with_changes(pools, HttpConfig::default());
//! # Ok(())
//! # }
//! ```
//!
//! A host whose own router has a state mounts `api.with_state(())`.
//!
//! # Routes
//!
//! | Route | Operation | Body of the 200 |
//! |---|---|---|
//! | `GET /pools` | [`PoolOps::list`] | [`PoolList`] |
//! | `GET /pools/{pool}` | [`PoolOps::get`] | [`PoolView`] |
//! | `PUT /pools/{pool}/capacity` | [`PoolOps::set_capacity`] with a [`SetCapacity`] | [`CapacitySet`] |
//! | `DELETE /pools/{pool}/capacity` | [`PoolOps::reset_capacity`] | [`CapacityReset`] |
//! | `GET /queue` | [`QueueOps::list`], `?items=open` (the default) or `?items=all` | [`QueueView`] |
//! | `GET /queue/{item}` | [`QueueOps::get`] | [`ItemView`] |
//! | `POST /queue` | [`QueueOps::add`] with an [`AddItems`] | [`Added`] |
//! | `POST /queue/move` | [`QueueOps::move_items`] with a [`MoveItems`] | [`Moved`] |
//! | `POST /queue/remove` | [`QueueOps::remove`] with a [`RemoveItems`] | [`Removed`] |
//! | `POST /queue/{item}/retry` | [`QueueOps::retry`] with a [`RetryItem`] | [`ItemChanged`] |
//! | `POST /queue/{item}/after` | [`QueueOps::set_after`] with a [`SetAfter`] | [`ItemChanged`] |
//! | `DELETE /queue/{item}/after` | [`QueueOps::release_after`] | [`ItemChanged`] |
//! | `POST /queue/{item}/fixing` | [`QueueOps::mark_being_fixed`] with a [`MarkBeingFixed`], by the [`Actor`] | [`ItemChanged`] |
//! | `DELETE /queue/{item}/fixing` | [`QueueOps::clear_being_fixed`] | [`BeingFixedCleared`] |
//! | `PUT /queue/pause` | [`QueueOps::pause`] with a [`PauseRequest`] | [`Paused`] |
//! | `DELETE /queue/pause` | [`QueueOps::resume`] | [`Resumed`] |
//! | `POST /queue/runner/stop` | [`QueueOps::stop_runner`] | [`StopAsked`] |
//! | `POST /queue/runner/cancel-stop` | [`QueueOps::cancel_stop`] | [`StopCancelled`] |
//! | `POST /queue/runner/drop-holds` | [`QueueOps::drop_holds`] | [`HoldsDropped`] |
//! | `GET /runs` | [`RunOps::list`], with `?status=`, `?workflow=`, `?roots=true`, `?after=` and `?limit=` | [`RunPage`] |
//! | `GET /runs/{run}` | [`RunOps::get`] | [`RunDetail`] |
//! | `POST /runs/{run}/cancel` | [`RunOps::cancel`] with a [`CancelRun`] | [`Cancelled`] |
//! | `POST /runs/{run}/resume` | [`RunOps::resume`] with a [`ResumeRun`] | [`RunResumed`] |
//! | `POST /runs/{run}/pause` | [`RunOps::pause`] with a [`PauseRun`], by the [`Actor`] | [`RunPaused`] |
//! | `GET /runs/{run}/gates/{step}` | [`RunOps::gate`] | [`GateView`] |
//! | `POST /runs/{run}/gates/{step}` | [`RunOps::answer_gate`] with an [`AnswerGate`], by the [`Actor`] | [`GateAnswered`] |
//! | `GET /needs-person` | [`RunOps::needs_person`] | [`NeedsPerson`] |
//! | `GET /events` | [live updates](#live-updates) | a stream of [`Changes`] |
//!
//! `{pool}` is the pool's id, which every view has as `id`, and not its key:
//! `merge:shop/main` is at `/pools/merge:shop~2Fmain`, and the pattern `merge:*` at
//! `/pools/merge:*`.
//!
//! **Pools named exactly `.` or `..` can't be reached** by a path. Their ids are the same
//! text, and URL clients drop such a segment, also when it is written `%2E`. They are in
//! `GET /pools`, but give pools other names.
//!
//! The queue's routes are there only when the [`Ops`] have a queue, given with
//! [`Ops::with_queue`]. `{item}` is the item's id, `id` in its view. Each item has what it
//! waits for, as `wait`, and the host's own fields, as `detail`, whose type the host's
//! [`OpsHost`](runkon_ops::OpsHost) chooses. An item whose base the host found conflicting,
//! for its merge to resolve at the item's turn, has the files and when they were found as
//! `base_conflict`, and waits for `base_conflict` until its phase starts; `GET /needs-person`
//! doesn't list it. The host sets and clears the mark with
//! [`QueueOps::set_base_conflict`](runkon_ops::QueueOps::set_base_conflict) and
//! [`clear_base_conflict`](runkon_ops::QueueOps::clear_base_conflict); no route does:
//!
//! ```
//! use std::sync::Arc;
//!
//! use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
//! use runkon_http::{HttpConfig, Ops};
//! use runkon_ops::{ItemText, NoAdd, OpsHost, PoolOps, QueueOps};
//! use runkon_pool::{InMemoryPoolStore, PoolSpec, PoolStore};
//! use runkon_queue::{InMemoryQueueStore, PhaseDef, Phases, QueueItem, RunnerStores};
//!
//! /// Shows an item by its JSON, with no detail of its own.
//! struct Plain;
//!
//! impl OpsHost<serde_json::Value> for Plain {
//!     type ItemDetail = String;
//!     type AddRequest = NoAdd;
//!
//!     fn item(&self, item: &QueueItem<serde_json::Value>) -> ItemText<String> {
//!         ItemText::new(item.payload.to_string(), String::new())
//!     }
//! }
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let pools = InMemoryPoolStore::new(vec![PoolSpec::new("agent", 1)])?;
//! let pools: Arc<dyn PoolStore> = Arc::new(pools);
//! let queue = Arc::new(InMemoryQueueStore::new());
//! let stores = RunnerStores {
//!     queue: queue.clone(),
//!     runner: queue,
//!     pools: Arc::clone(&pools),
//!     runs: Arc::new(InMemoryWorkflowPersistence::new()),
//! };
//! let phases = Phases::new(vec![PhaseDef::new("run", "build", "agent")])?;
//! let ops = Ops::from(PoolOps::new(pools)).with_queue(QueueOps::new(stores, phases, Plain));
//! let _api = runkon_http::read_only(ops, HttpConfig::default());
//! # Ok(())
//! # }
//! ```
//!
//! The runs' routes are there only when the [`Ops`] have runs, given with [`Ops::with_runs`].
//! `{run}` is a run's id, and `{step}` the id of a gate's step row, `id` in its view.
//!
//! - **No response has a run's lease token.** A run is shown as a [`RunView`], a chosen set
//!   of its fields; its inputs and definition snapshot aren't in any route.
//! - **Who answers a gate** is the [`Actor`] the authorizer named, recorded as the gate's
//!   `approved_by`. The body has no field for it, so a gate is answered only through
//!   [`with_changes`].
//! - **A second answer** to a gate gets 409 `gate_not_waiting`, with the gate's `status` in
//!   the [`ErrorBody`]. An answer naming a step of another run gets 422
//!   `gate_of_other_run`, and changes nothing. So does an answer to a gate a resolver
//!   decides, such as `pr_checks`, with 422 `gate_not_for_person`, unless the
//!   [`RunOps`](runkon_ops::RunOps) was built with
//!   [`with_person_answers`](runkon_ops::RunOps::with_person_answers) for its kind: the
//!   answer is then recorded as the caller's, and the first answer stored is kept.
//! - **`GET /runs?status=`** takes the statuses repeated (`?status=running&status=waiting`)
//!   or comma-separated.
//!
//! Changing the queue:
//!
//! - **The changes** are in [`with_changes`] only. Each result has `runner_live`, whether a
//!   runner is live to act on it: with none, the change is stored, but nothing starts.
//! - **`POST /queue`** takes the host's [`AddRequest`](runkon_ops::OpsHost::AddRequest)s as
//!   `items`. One it can't read is `invalid_request`, and nothing is added. A host whose
//!   request is [`NoAdd`](runkon_ops::NoAdd) adds nothing this way.
//! - **`POST /queue/remove`** removes all the items or none, and refuses one whose run
//!   hasn't ended (`item_in_flight`, 409, naming the run).
//! - **Who is fixing an item** is the [`Actor`] the authorizer named. The body has no field
//!   for it.
//! - **The items of `POST /queue/move` and `/remove` are in the body,** which the authorizer
//!   doesn't see: [`Action::item`] is `None` for them.
//!
//! # Live updates
//!
//! `GET /events` is a stream of server-sent events with one kind of message, which names the
//! [`Topic`]s that changed (`pools`, `queue` when there is a queue, and `runs` when there are
//! runs), so a screen knows when to fetch them again. With `runs` it has the ids of the runs
//! that changed; without ids, any run may have:
//!
//! ```text
//! event: changed
//! data: {"topics":["pools"]}
//!
//! event: changed
//! data: {"topics":["runs"],"runs":["01J…"]}
//! ```
//!
//! - **The first message names every topic.** It comes once the store was read, so a client that
//!   fetches after it misses no later change. One that fell behind gets the same message.
//!   Nothing is replayed.
//! - **A change is found by comparing readings,** every 2 seconds, as [`ChangeWatcher`] does.
//!   So it doesn't matter which process made it, and one that was undone before the next
//!   reading isn't seen. All connections share the readings, and there are none while nobody
//!   is connected.
//! - **A store that fails** doesn't end the stream. It is logged and read again.
//! - A silent stream gets a comment every 15 seconds.
//!
//! [`LiveUpdates`], given to [`HttpConfig::with_live_updates`], sets another interval, and lets
//! the host [listen](LiveUpdates::subscribe) too, for an event stream of its own. Make it from
//! [`Ops::watcher`], so it watches the queue too.
//!
//! **A host that shuts down gracefully must call [`LiveUpdates::close`]** when it begins to.
//! Otherwise the server waits for the open streams, which don't end by themselves.
//!
//! The [`Authorizer`] is asked once, when the stream opens: a login that ends later doesn't end
//! the stream. A browser's `EventSource` can't send an `Authorization` header, so use a cookie
//! or read the stream with `fetch`. A timeout or compression layer that the host puts around
//! the router acts on this stream too, and may cut it or hold messages back.
//!
//! # What is checked, in order
//!
//! 1. **`Host`.** Every request must name a host in [`HttpConfig::with_hosts`], by default
//!    the loopback names. This stops a page that points its own domain at the local machine.
//! 2. **`Origin`.** A request other than `GET`, `HEAD` or `OPTIONS` is refused when its
//!    `Origin` isn't in [`HttpConfig::with_origins`], which is empty by default, or when it
//!    has `Sec-Fetch-Site: cross-site`. One with neither header isn't from a browser's page
//!    and goes on.
//! 3. **The [`Authorizer`]**, under [`with_changes`]. The body isn't read before its yes.
//!
//! The router checks its own routes only. To give the host's other routes the same checks,
//! put [`RequestChecks`], built from the same [`HttpConfig`], around the host's whole router.
//! It refuses with the same 403s, `foreign_host` and `foreign_origin`. A request to this
//! router is then checked twice, with the same answer.
//!
//! [`read_only`] shows the
//! pools, with their holders' labels, the queue, with its items' labels and details, and the
//! runs, with their steps, errors and gates, to anyone who can reach the server under an
//! allowed name. The crate sends no CORS headers: a host whose pages are on another origin adds that
//! layer itself.
//!
//! # Errors
//!
//! Every error has an [`ErrorBody`], except the 404 and 405 for a path or method with no
//! route, which are axum's or the host's fallback.
//!
//! | Status | `code` |
//! |---|---|
//! | 400 | `malformed_body` |
//! | 401 | `unauthenticated`, with `WWW-Authenticate` |
//! | 403 | `forbidden`, `foreign_host`, `foreign_origin` |
//! | 404, 409, 422 | the operation's [refusal](runkon_ops::RefusalCode), by its [kind](runkon_ops::RefusalKind) |
//! | 413 | `body_too_large`: over 64 KiB |
//! | 415 | `unsupported_media_type`: not `application/json` |
//! | 422 | `invalid_body`: JSON with wrong, missing or unknown fields |
//! | 422 | `invalid_query`: a query string with a wrong value, such as `?items=done` |
//! | 500 | `failed` |
//!
//! A 500 says nothing about the cause. That goes to the log, through `tracing`. So does each
//! change, at `info`, with the [`Actor`], the operation, and the pool, item, run or step from
//! the path.
//!
//! # Blocking
//!
//! Operations block on the store, so each runs on one of tokio's blocking threads, at most
//! [`HttpConfig::with_max_blocking`] at once (8 by default). An operation whose caller has
//! gone still finishes. The readings for the live updates come on top, one at a time. The
//! router must be served on a tokio runtime, with its timer enabled.
//!
//! # Features
//!
//! - `utoipa`: the module `openapi` with the OpenAPI description of both routers. The host's
//!   item detail and add request must then have a schema too ([`DetailSchema`]).
//!
//! [`PoolOps::list`]: runkon_ops::PoolOps::list
//! [`PoolOps::get`]: runkon_ops::PoolOps::get
//! [`PoolOps::set_capacity`]: runkon_ops::PoolOps::set_capacity
//! [`PoolOps::reset_capacity`]: runkon_ops::PoolOps::reset_capacity
//! [`PoolView`]: runkon_ops::PoolView
//! [`SetCapacity`]: runkon_ops::SetCapacity
//! [`CapacitySet`]: runkon_ops::CapacitySet
//! [`CapacityReset`]: runkon_ops::CapacityReset
//! [`ChangeWatcher`]: runkon_ops::ChangeWatcher
//! [`Changes`]: runkon_ops::Changes
//! [`Topic`]: runkon_ops::Topic
//! [`QueueOps::list`]: runkon_ops::QueueOps::list
//! [`QueueOps::get`]: runkon_ops::QueueOps::get
//! [`QueueView`]: runkon_ops::QueueView
//! [`ItemView`]: runkon_ops::ItemView
//! [`QueueOps::add`]: runkon_ops::QueueOps::add
//! [`QueueOps::move_items`]: runkon_ops::QueueOps::move_items
//! [`QueueOps::remove`]: runkon_ops::QueueOps::remove
//! [`QueueOps::retry`]: runkon_ops::QueueOps::retry
//! [`QueueOps::set_after`]: runkon_ops::QueueOps::set_after
//! [`QueueOps::release_after`]: runkon_ops::QueueOps::release_after
//! [`QueueOps::mark_being_fixed`]: runkon_ops::QueueOps::mark_being_fixed
//! [`QueueOps::clear_being_fixed`]: runkon_ops::QueueOps::clear_being_fixed
//! [`QueueOps::pause`]: runkon_ops::QueueOps::pause
//! [`QueueOps::resume`]: runkon_ops::QueueOps::resume
//! [`QueueOps::stop_runner`]: runkon_ops::QueueOps::stop_runner
//! [`QueueOps::cancel_stop`]: runkon_ops::QueueOps::cancel_stop
//! [`QueueOps::drop_holds`]: runkon_ops::QueueOps::drop_holds
//! [`Added`]: runkon_ops::Added
//! [`MoveItems`]: runkon_ops::MoveItems
//! [`Moved`]: runkon_ops::Moved
//! [`RemoveItems`]: runkon_ops::RemoveItems
//! [`Removed`]: runkon_ops::Removed
//! [`RetryItem`]: runkon_ops::RetryItem
//! [`SetAfter`]: runkon_ops::SetAfter
//! [`ItemChanged`]: runkon_ops::ItemChanged
//! [`MarkBeingFixed`]: runkon_ops::MarkBeingFixed
//! [`BeingFixedCleared`]: runkon_ops::BeingFixedCleared
//! [`PauseRequest`]: runkon_ops::PauseRequest
//! [`Paused`]: runkon_ops::Paused
//! [`Resumed`]: runkon_ops::Resumed
//! [`StopAsked`]: runkon_ops::StopAsked
//! [`StopCancelled`]: runkon_ops::StopCancelled
//! [`HoldsDropped`]: runkon_ops::HoldsDropped
//! [`RunOps::list`]: runkon_ops::RunOps::list
//! [`RunOps::get`]: runkon_ops::RunOps::get
//! [`RunOps::cancel`]: runkon_ops::RunOps::cancel
//! [`RunOps::resume`]: runkon_ops::RunOps::resume
//! [`RunOps::pause`]: runkon_ops::RunOps::pause
//! [`RunOps::gate`]: runkon_ops::RunOps::gate
//! [`RunOps::answer_gate`]: runkon_ops::RunOps::answer_gate
//! [`RunOps::needs_person`]: runkon_ops::RunOps::needs_person
//! [`RunPage`]: runkon_ops::RunPage
//! [`RunDetail`]: runkon_ops::RunDetail
//! [`RunView`]: runkon_ops::RunView
//! [`CancelRun`]: runkon_ops::CancelRun
//! [`Cancelled`]: runkon_ops::Cancelled
//! [`ResumeRun`]: runkon_ops::ResumeRun
//! [`RunResumed`]: runkon_ops::RunResumed
//! [`PauseRun`]: runkon_ops::PauseRun
//! [`RunPaused`]: runkon_ops::RunPaused
//! [`GateView`]: runkon_ops::GateView
//! [`AnswerGate`]: runkon_ops::AnswerGate
//! [`GateAnswered`]: runkon_ops::GateAnswered
//! [`NeedsPerson`]: runkon_ops::NeedsPerson

mod auth;
mod config;
mod dispatch;
mod error;
mod guard;
mod live;
#[cfg(feature = "utoipa")]
pub mod openapi;
mod routes;

use std::fmt;
use std::sync::Arc;

use axum::Router;
use runkon_ops::{ChangeWatcher, OpError, OpsHost, PoolOps, QueueChanges, QueueOps, RunOps};
use serde::de::DeserializeOwned;
use serde::Serialize;

pub use auth::{Action, Actor, Authorizer, Denied, Operation};
pub use config::{ConfigError, HttpConfig, LOOPBACK_HOSTS};
pub use error::ErrorBody;
pub use guard::{RequestChecks, RequestChecksService};
pub use live::{LiveUpdates, Subscription};
pub use routes::{AddItems, PoolList};

/// The operations behind the routes. Made from a [`PoolOps`], with the queue's added by
/// [`with_queue`](Self::with_queue) and the runs' by [`with_runs`](Self::with_runs).
#[derive(Debug, Clone)]
pub struct Ops {
    pub(crate) pools: PoolOps,
    pub(crate) queue: Option<QueueRoutes>,
    pub(crate) runs: Option<RunOps>,
}

impl From<PoolOps> for Ops {
    fn from(pools: PoolOps) -> Self {
        Self {
            pools,
            queue: None,
            runs: None,
        }
    }
}

impl Ops {
    /// The operations, with the queue's too: `GET /queue` and `GET /queue/{item}`, the
    /// queue's changes (see [Routes](crate#routes)), and the `queue` topic of the live
    /// updates. Without this there are no queue routes.
    ///
    /// The host's [`ItemDetail`](OpsHost::ItemDetail) is each item's `detail` in the JSON,
    /// and its [`AddRequest`](OpsHost::AddRequest) each item of the body of `POST /queue`.
    /// With this crate's `utoipa` feature both must have a schema too ([`DetailSchema`]),
    /// which the OpenAPI description shows.
    #[must_use]
    pub fn with_queue<P, H>(mut self, queue: QueueOps<P, H>) -> Self
    where
        P: Serialize + DeserializeOwned + 'static,
        H: OpsHost<P> + 'static,
        H::ItemDetail: DetailSchema,
        H::AddRequest: DetailSchema,
    {
        self.queue = Some(QueueRoutes {
            ops: Arc::new(queue),
            #[cfg(feature = "utoipa")]
            schemas: openapi::QueueSchemas::of::<H::ItemDetail, H::AddRequest>(),
        });
        self
    }

    /// The operations, with the runs': `GET /runs`, `GET /runs/{run}`, the cancel, the
    /// resume, the gates and `GET /needs-person` (see [Routes](crate#routes)), and the `runs`
    /// topic of the live updates. Without this there are no run routes.
    ///
    /// Give `runs` the queue too ([`RunOps::with_queue`]) for the resume of queued runs and
    /// for parked items in `GET /needs-person`, and a resume hook ([`RunOps::with_resume`])
    /// for the resume of any other run.
    #[must_use]
    pub fn with_runs(mut self, runs: RunOps) -> Self {
        self.runs = Some(runs);
        self
    }

    /// A watcher of everything these operations show: the pools, and the queue and the runs
    /// when there are some. The routers make one when [`HttpConfig::with_live_updates`] gives
    /// none. A host that makes its own [`LiveUpdates`] makes it from this.
    pub fn watcher(&self) -> ChangeWatcher {
        let mut watcher = ChangeWatcher::new(self.pools.clone());
        if let Some(queue) = &self.queue {
            watcher = watcher.with_queue(Arc::clone(&queue.ops));
        }
        if let Some(runs) = &self.runs {
            watcher = watcher.with_runs(runs.clone());
        }
        watcher
    }

    /// The runs' operations. The run routes are mounted only when there are some.
    pub(crate) fn runs(&self) -> Result<&RunOps, OpError> {
        self.runs
            .as_ref()
            .ok_or_else(|| OpError::failed("these operations have no runs"))
    }

    /// The queue's reads and changes. The queue routes are mounted only when there are some.
    pub(crate) fn queue(&self) -> Result<&dyn QueueChanges, OpError> {
        match &self.queue {
            Some(queue) => Ok(queue.ops.as_ref()),
            None => Err(OpError::failed("these operations have no queue")),
        }
    }
}

/// The queue's reads and changes, and what the description says of them.
#[derive(Clone)]
pub(crate) struct QueueRoutes {
    ops: Arc<dyn QueueChanges>,
    #[cfg(feature = "utoipa")]
    pub(crate) schemas: openapi::QueueSchemas,
}

impl fmt::Debug for QueueRoutes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueueRoutes")
            .field("ops", &self.ops)
            .finish_non_exhaustive()
    }
}

/// What the host's item detail and add request need, beyond serde, to be used by the routes:
/// with the `utoipa` feature, a schema (`utoipa::ToSchema`), for the OpenAPI description;
/// without it, nothing. Every type that has what it needs has it, and
/// [`NoAdd`](runkon_ops::NoAdd) has one.
///
/// So turning the feature on asks a schema of the host's detail and add request types. Only
/// the host builds this crate, so it is the host's choice.
#[cfg(feature = "utoipa")]
pub trait DetailSchema: utoipa::ToSchema {}

#[cfg(feature = "utoipa")]
impl<T: utoipa::ToSchema> DetailSchema for T {}

/// What the host's item detail and add request need, beyond serde, to be used by the routes:
/// with the `utoipa` feature, a schema (`utoipa::ToSchema`), for the OpenAPI description;
/// without it, nothing. Every type that has what it needs has it, and
/// [`NoAdd`](runkon_ops::NoAdd) has one.
///
/// So turning the feature on asks a schema of the host's detail and add request types. Only
/// the host builds this crate, so it is the host's choice.
#[cfg(not(feature = "utoipa"))]
pub trait DetailSchema {}

#[cfg(not(feature = "utoipa"))]
impl<T: ?Sized> DetailSchema for T {}

/// The reads. Nobody is asked who is calling: only the `Host` check stands between the pools
/// and the queue and whoever can reach the server.
pub fn read_only(ops: impl Into<Ops>, config: HttpConfig) -> Router {
    dispatch::router(ops.into(), config, None)
}

/// The reads and the changes. `authorizer` is asked about both.
pub fn with_changes(
    ops: impl Into<Ops>,
    config: HttpConfig,
    authorizer: impl Authorizer + 'static,
) -> Router {
    dispatch::router(ops.into(), config, Some(Arc::new(authorizer)))
}
