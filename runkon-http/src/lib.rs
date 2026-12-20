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
//! use runkon_http::{Action, Actor, Authorizer, Denied, HttpConfig};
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
//! let api = runkon_http::with_changes(pools, HttpConfig::default(), Login);
//!
//! // `GET /api/pools` and the rest, beside the host's own routes.
//! let app: Router = Router::new().nest("/api", api);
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
//! [`OpsHost`](runkon_ops::OpsHost) chooses:
//!
//! ```
//! use std::sync::Arc;
//!
//! use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
//! use runkon_http::{HttpConfig, Ops};
//! use runkon_ops::{ItemText, OpsHost, PoolOps, QueueOps};
//! use runkon_pool::{InMemoryPoolStore, PoolSpec, PoolStore};
//! use runkon_queue::{InMemoryQueueStore, PhaseDef, Phases, QueueItem, RunnerStores};
//!
//! /// Shows an item by its JSON, with no detail of its own.
//! struct Plain;
//!
//! impl OpsHost<serde_json::Value> for Plain {
//!     type ItemDetail = String;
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
//! # Live updates
//!
//! `GET /events` is a stream of server-sent events with one kind of message, which names the
//! [`Topic`]s that changed (`pools`, and `queue` when there is a queue), so a screen knows when
//! to fetch them again:
//!
//! ```text
//! event: changed
//! data: {"topics":["pools"]}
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
//! The checks cover this router only, not the host's other routes. [`read_only`] shows the
//! pools, with their holders' labels, and the queue, with its items' labels and details, to
//! anyone who can reach the server under an allowed name. The crate sends no CORS headers: a host whose pages are on another origin adds that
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
//! change, at `info`, with the [`Actor`], the operation and the pool.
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
//!   item detail must then have a schema too ([`DetailSchema`]).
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
use runkon_ops::{ChangeWatcher, OpError, OpsHost, PoolOps, QueueOps, QueueReads};
use serde::de::DeserializeOwned;

pub use auth::{Action, Actor, Authorizer, Denied, Operation};
pub use config::{ConfigError, HttpConfig, LOOPBACK_HOSTS};
pub use error::ErrorBody;
pub use live::{LiveUpdates, Subscription};
pub use routes::PoolList;

/// The operations behind the routes. Made from a [`PoolOps`], with the queue's added by
/// [`with_queue`](Self::with_queue).
#[derive(Debug, Clone)]
pub struct Ops {
    pub(crate) pools: PoolOps,
    pub(crate) queue: Option<QueueRoutes>,
}

impl From<PoolOps> for Ops {
    fn from(pools: PoolOps) -> Self {
        Self { pools, queue: None }
    }
}

impl Ops {
    /// The operations, with the queue's too: `GET /queue` and `GET /queue/{item}`, and the
    /// `queue` topic of the live updates. Without this there are no queue routes.
    ///
    /// The host's [`ItemDetail`](OpsHost::ItemDetail) is each item's `detail` in the JSON.
    /// With this crate's `utoipa` feature it must have a schema too ([`DetailSchema`]), which
    /// the OpenAPI description shows.
    #[must_use]
    pub fn with_queue<P, H>(mut self, queue: QueueOps<P, H>) -> Self
    where
        P: DeserializeOwned + 'static,
        H: OpsHost<P> + 'static,
        H::ItemDetail: DetailSchema,
    {
        self.queue = Some(QueueRoutes {
            reads: Arc::new(queue),
            #[cfg(feature = "utoipa")]
            schemas: openapi::QueueSchemas::of::<H::ItemDetail>(),
        });
        self
    }

    /// A watcher of everything these operations show: the pools, and the queue when there
    /// is one. The routers make one when [`HttpConfig::with_live_updates`] gives none. A host
    /// that makes its own [`LiveUpdates`] makes it from this.
    pub fn watcher(&self) -> ChangeWatcher {
        let watcher = ChangeWatcher::new(self.pools.clone());
        match &self.queue {
            Some(queue) => watcher.with_queue(Arc::clone(&queue.reads)),
            None => watcher,
        }
    }

    /// The queue's reads. The queue routes are mounted only when there are some.
    pub(crate) fn queue(&self) -> Result<&dyn QueueReads, OpError> {
        match &self.queue {
            Some(queue) => Ok(queue.reads.as_ref()),
            None => Err(OpError::failed("these operations have no queue")),
        }
    }
}

/// The queue's reads, and what the description says of them.
#[derive(Clone)]
pub(crate) struct QueueRoutes {
    reads: Arc<dyn QueueReads>,
    #[cfg(feature = "utoipa")]
    pub(crate) schemas: openapi::QueueSchemas,
}

impl fmt::Debug for QueueRoutes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueueRoutes")
            .field("reads", &self.reads)
            .finish_non_exhaustive()
    }
}

/// What the host's item detail needs, beyond `Serialize`, to be shown by the routes: with the
/// `utoipa` feature, a schema (`utoipa::ToSchema`), for the OpenAPI description; without it,
/// nothing. Every type that has what it needs has it.
///
/// So turning the feature on asks a schema of the host's detail type. Only the host builds
/// this crate, so it is the host's choice.
#[cfg(feature = "utoipa")]
pub trait DetailSchema: utoipa::ToSchema {}

#[cfg(feature = "utoipa")]
impl<T: utoipa::ToSchema> DetailSchema for T {}

/// What the host's item detail needs, beyond `Serialize`, to be shown by the routes: with the
/// `utoipa` feature, a schema (`utoipa::ToSchema`), for the OpenAPI description; without it,
/// nothing. Every type that has what it needs has it.
///
/// So turning the feature on asks a schema of the host's detail type. Only the host builds
/// this crate, so it is the host's choice.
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
