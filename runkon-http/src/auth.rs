//! [`Authorizer`], which the host writes to decide who may do what.

use std::fmt;
use std::sync::Arc;

use axum::http::request::Parts;
use axum::http::HeaderValue;

/// Decides who is calling and whether they may do what they ask.
///
/// [`with_changes`](crate::with_changes) asks it about every operation, reads included,
/// after the `Host` and `Origin` checks and before the body is read. The crate has none that
/// allows everyone: a host that wants that writes it, where a reviewer sees it.
///
/// It runs on the async runtime, so it must be quick: compare a token, read a map. A host
/// whose login check is slow does it in a middleware of its own around the router and leaves
/// the result in the request's extensions, which `request` carries.
///
/// When the router is nested, `request.uri` is without the prefix. The whole one is in the
/// extensions as `axum::extract::OriginalUri`, with axum's `original-uri` feature.
///
/// ```
/// use axum::http::{header::AUTHORIZATION, request::Parts};
/// use runkon_http::{Action, Actor, Authorizer, Denied};
///
/// /// Names the callers with their tokens. Anyone named may read, and `admin` may change.
/// struct Tokens(Vec<(String, String)>);
///
/// impl Authorizer for Tokens {
///     fn authorize(&self, request: &Parts, action: &Action) -> Result<Actor, Denied> {
///         let token = request
///             .headers
///             .get(AUTHORIZATION)
///             .and_then(|value| value.to_str().ok())
///             .and_then(|value| value.strip_prefix("Bearer "));
///         // A real host compares in constant time: see `examples/token_host.rs`.
///         let caller = self.0.iter().find(|(_, theirs)| Some(theirs.as_str()) == token);
///         match caller {
///             None => Err(Denied::unauthenticated("a valid token is needed")),
///             Some((name, _)) if action.is_read() || name == "admin" => Ok(Actor::new(name)),
///             Some(_) => Err(Denied::forbidden("only admin may change pools")),
///         }
///     }
/// }
/// ```
pub trait Authorizer: Send + Sync {
    /// Who is calling, or a denial. `request` is the request without its body.
    fn authorize(&self, request: &Parts, action: &Action) -> Result<Actor, Denied>;
}

impl<T: Authorizer + ?Sized> Authorizer for Arc<T> {
    fn authorize(&self, request: &Parts, action: &Action) -> Result<Actor, Denied> {
        (**self).authorize(request, action)
    }
}

/// What a request asks to do: the operation and the ids from the path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Action {
    operation: Operation,
    pool: Option<String>,
    item: Option<String>,
    run: Option<String>,
    step: Option<String>,
}

impl Action {
    /// `operation`, with no ids. The router makes the actions; this is for a host's tests of
    /// its authorizer.
    pub fn new(operation: Operation) -> Self {
        Self {
            operation,
            pool: None,
            item: None,
            run: None,
            step: None,
        }
    }

    /// The action on the pool with this id.
    #[must_use]
    pub fn with_pool(mut self, id: impl Into<String>) -> Self {
        self.pool = Some(id.into());
        self
    }

    /// The action on the queue item with this id.
    #[must_use]
    pub fn with_item(mut self, id: impl Into<String>) -> Self {
        self.item = Some(id.into());
        self
    }

    /// The action on the workflow run with this id.
    #[must_use]
    pub fn with_run(mut self, id: impl Into<String>) -> Self {
        self.run = Some(id.into());
        self
    }

    /// The action on the step with this id, of the run [`run`](Self::run) names.
    #[must_use]
    pub fn with_step(mut self, id: impl Into<String>) -> Self {
        self.step = Some(id.into());
        self
    }

    /// The operation.
    pub fn operation(&self) -> Operation {
        self.operation
    }

    /// The pool's id from the path, if the route has one.
    ///
    /// It is the caller's text, so it may be no pool's id: the operation checks that later.
    /// Each pool has one id and the operation refuses any other spelling, so comparing this
    /// with the text of a `PoolId` is safe. A pattern such as `merge:*` is an id too, and a
    /// change to it changes every pool it sizes.
    pub fn pool(&self) -> Option<&str> {
        self.pool.as_deref()
    }

    /// The queue item's id from the path, if the route has one. It is the caller's text, so
    /// it may be no item's id: the operation checks that later.
    ///
    /// Routes that act on several items, `POST /queue`, `POST /queue/move` and
    /// `POST /queue/remove`, have them in the body, which isn't read before the authorizer
    /// says yes. So for those this is `None`: decide by the operation, or check the items in
    /// [`OpsHost::may`](runkon_ops::OpsHost::may).
    pub fn item(&self) -> Option<&str> {
        self.item.as_deref()
    }

    /// The workflow run's id from the path, if the route has one. It is the caller's text,
    /// so it may be no run's id: the operation checks that later.
    pub fn run(&self) -> Option<&str> {
        self.run.as_deref()
    }

    /// The step's id from the path, for a gate's routes. It is the caller's text: the
    /// operation checks that it is a gate of [`run`](Self::run).
    pub fn step(&self) -> Option<&str> {
        self.step.as_deref()
    }

    /// Whether the operation only reads.
    pub fn is_read(&self) -> bool {
        self.operation.is_read()
    }
}

/// The operations the routes offer. A release may add some, so decide about one you don't
/// know by [`is_read`](Self::is_read), or deny it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Operation {
    /// `GET /pools`.
    ListPools,
    /// `GET /pools/{pool}`.
    GetPool,
    /// `PUT /pools/{pool}/capacity`.
    SetPoolCapacity,
    /// `DELETE /pools/{pool}/capacity`.
    ResetPoolCapacity,
    /// `GET /events`. It is asked about once, when the stream opens.
    WatchEvents,
    /// `GET /queue`.
    ListQueue,
    /// `GET /queue/{item}`.
    GetItem,
    /// `POST /queue`.
    AddItems,
    /// `POST /queue/move`.
    MoveItems,
    /// `POST /queue/remove`.
    RemoveItems,
    /// `POST /queue/{item}/retry`.
    RetryItem,
    /// `POST /queue/{item}/after`.
    SetAfter,
    /// `DELETE /queue/{item}/after`.
    ReleaseAfter,
    /// `POST /queue/{item}/fixing`.
    MarkBeingFixed,
    /// `DELETE /queue/{item}/fixing`.
    ClearBeingFixed,
    /// `PUT /queue/pause`.
    PauseQueue,
    /// `DELETE /queue/pause`.
    ResumeQueue,
    /// `POST /queue/runner/stop`.
    StopRunner,
    /// `POST /queue/runner/cancel-stop`.
    CancelStop,
    /// `POST /queue/runner/drop-holds`.
    DropHolds,
    /// `GET /runs`.
    ListRuns,
    /// `GET /runs/{run}`.
    GetRun,
    /// `POST /runs/{run}/cancel`.
    CancelRun,
    /// `POST /runs/{run}/resume`.
    ResumeRun,
    /// `POST /runs/{run}/pause`.
    PauseRun,
    /// `GET /runs/{run}/gates/{step}`.
    GetGate,
    /// `POST /runs/{run}/gates/{step}`.
    AnswerGate,
    /// `GET /needs-person`.
    NeedsPerson,
}

impl Operation {
    /// The operation's stable text, such as `pools.list`. It is also the `operationId` in
    /// the OpenAPI description.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ListPools => "pools.list",
            Self::GetPool => "pools.get",
            Self::SetPoolCapacity => "pools.set_capacity",
            Self::ResetPoolCapacity => "pools.reset_capacity",
            Self::WatchEvents => "events.watch",
            Self::ListQueue => "queue.list",
            Self::GetItem => "queue.get",
            Self::AddItems => "queue.add",
            Self::MoveItems => "queue.move",
            Self::RemoveItems => "queue.remove",
            Self::RetryItem => "queue.retry",
            Self::SetAfter => "queue.set_after",
            Self::ReleaseAfter => "queue.release_after",
            Self::MarkBeingFixed => "queue.mark_being_fixed",
            Self::ClearBeingFixed => "queue.clear_being_fixed",
            Self::PauseQueue => "queue.pause",
            Self::ResumeQueue => "queue.resume",
            Self::StopRunner => "queue.stop_runner",
            Self::CancelStop => "queue.cancel_stop",
            Self::DropHolds => "queue.drop_holds",
            Self::ListRuns => "runs.list",
            Self::GetRun => "runs.get",
            Self::CancelRun => "runs.cancel",
            Self::ResumeRun => "runs.resume",
            Self::PauseRun => "runs.pause",
            Self::GetGate => "runs.gate",
            Self::AnswerGate => "runs.answer_gate",
            Self::NeedsPerson => "runs.needs_person",
        }
    }

    /// Whether it only reads.
    pub fn is_read(self) -> bool {
        match self {
            Self::ListPools
            | Self::GetPool
            | Self::WatchEvents
            | Self::ListQueue
            | Self::GetItem
            | Self::ListRuns
            | Self::GetRun
            | Self::GetGate
            | Self::NeedsPerson => true,
            Self::SetPoolCapacity
            | Self::ResetPoolCapacity
            | Self::AddItems
            | Self::MoveItems
            | Self::RemoveItems
            | Self::RetryItem
            | Self::SetAfter
            | Self::ReleaseAfter
            | Self::MarkBeingFixed
            | Self::ClearBeingFixed
            | Self::PauseQueue
            | Self::ResumeQueue
            | Self::StopRunner
            | Self::CancelStop
            | Self::DropHolds
            | Self::CancelRun
            | Self::ResumeRun
            | Self::PauseRun
            | Self::AnswerGate => false,
        }
    }
}

impl fmt::Display for Operation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Who is calling, as the [`Authorizer`] knows them. A change is recorded under this name; a
/// request's body can't give another. `POST /queue/{item}/fixing` records it as who is
/// fixing the item, and `POST /runs/{run}/gates/{step}` as who answered the gate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Actor {
    name: String,
}

impl Actor {
    /// The caller called `name`.
    pub fn new(name: impl Into<String>) -> Self {
        Self { name: name.into() }
    }

    /// The name.
    pub fn name(&self) -> &str {
        &self.name
    }
}

/// An [`Authorizer`]'s no. The caller gets the message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Denied {
    pub(crate) reason: Reason,
    pub(crate) message: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Reason {
    Unauthenticated { challenge: HeaderValue },
    Forbidden,
}

impl Denied {
    /// The caller isn't known: 401, with `WWW-Authenticate: Bearer` unless
    /// [`with_challenge`](Self::with_challenge) gives another.
    pub fn unauthenticated(message: impl Into<String>) -> Self {
        Self {
            reason: Reason::Unauthenticated {
                challenge: HeaderValue::from_static("Bearer"),
            },
            message: message.into(),
        }
    }

    /// The caller is known and may not do this: 403.
    pub fn forbidden(message: impl Into<String>) -> Self {
        Self {
            reason: Reason::Forbidden,
            message: message.into(),
        }
    }

    /// Send this as `WWW-Authenticate`. Only a 401 has that header, so it does nothing to a
    /// [`forbidden`](Self::forbidden).
    #[must_use]
    pub fn with_challenge(mut self, value: HeaderValue) -> Self {
        if let Reason::Unauthenticated { challenge } = &mut self.reason {
            *challenge = value;
        }
        self
    }
}
