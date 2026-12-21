//! The one way to a route's handler: [`router`] mounts every route of the table behind the
//! same checks, and only [`dispatch`] makes the [`Call`] a handler needs, after the
//! authorizer said yes.

use std::collections::HashMap;
use std::error::Error;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::rejection::PathRejection;
use axum::extract::{DefaultBodyLimit, FromRequest, FromRequestParts, Path, Query, Request};
use axum::middleware::from_fn_with_state;
use axum::response::sse::{Event, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::on;
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use futures_util::stream;
use runkon_ops::{OpError, Refusal, RefusalCode};
use serde::de::DeserializeOwned;
use serde::Serialize;
use tokio::sync::Semaphore;

use crate::auth::{Action, Actor, Authorizer};
use crate::config::HttpConfig;
use crate::error::{ApiCode, ApiError};
use crate::guard::guard;
use crate::live::{LiveUpdates, Subscription};
use crate::routes::{mounted, Route};
use crate::Ops;

/// The largest body read, in bytes.
const BODY_LIMIT: usize = 64 * 1024;

/// How long an event stream may be silent before it sends a comment. Proxies cut a silent
/// connection, and only a write tells that a client is gone.
const KEEP_ALIVE: Duration = Duration::from_secs(15);

struct Shared {
    ops: Ops,
    authorizer: Option<Arc<dyn Authorizer>>,
    permits: Arc<Semaphore>,
    live: LiveUpdates,
}

/// The routes behind their checks. Without an authorizer there are only the reads.
pub(crate) fn router(
    ops: Ops,
    config: HttpConfig,
    authorizer: Option<Arc<dyn Authorizer>>,
) -> Router {
    // `Semaphore::new` panics above its maximum.
    let permits = config.max_blocking().min(Semaphore::MAX_PERMITS);
    let with_changes = authorizer.is_some();
    let has_queue = ops.queue.is_some();
    let has_runs = ops.runs.is_some();
    let live = match config.live_updates() {
        Some(live) => live.clone(),
        None => LiveUpdates::new(ops.watcher()),
    };
    let shared = Arc::new(Shared {
        ops,
        authorizer,
        permits: Arc::new(Semaphore::new(permits)),
        live,
    });
    mounted(with_changes, has_queue, has_runs)
        .fold(Router::new(), |router, route| {
            let shared = Arc::clone(&shared);
            let handler = move |request: Request| dispatch(route, shared, request);
            router.route(route.path, on(route.method.filter(), handler))
        })
        .layer(DefaultBodyLimit::max(BODY_LIMIT))
        // A `layer`, as a `route_layer` would skip the 405 answers.
        .layer(from_fn_with_state(Arc::new(config), guard))
}

async fn dispatch(route: &'static Route, shared: Arc<Shared>, request: Request) -> Response {
    match handle(route, shared, request).await {
        Ok(response) => response,
        Err(error) => error.into_response(),
    }
}

async fn handle(
    route: &'static Route,
    shared: Arc<Shared>,
    request: Request,
) -> Result<Response, ApiError> {
    let (mut parts, body) = request.into_parts();
    let mut action = Action::new(route.operation);
    if route.path.contains('{') {
        // By name: a host may nest the router under a prefix with parameters of its own.
        let Path(mut ids) = Path::<HashMap<String, String>>::from_request_parts(&mut parts, &())
            .await
            .map_err(|rejection| unreadable_path(route, rejection))?;
        if let Some(pool) = ids.remove("pool") {
            action = action.with_pool(pool);
        }
        if let Some(item) = ids.remove("item") {
            action = action.with_item(item);
        }
        if let Some(run) = ids.remove("run") {
            action = action.with_run(run);
        }
        if let Some(step) = ids.remove("step") {
            action = action.with_step(step);
        }
    }
    let actor = match &shared.authorizer {
        Some(authorizer) => Some(authorizer.authorize(&parts, &action)?),
        None => None,
    };
    let call = Call {
        shared,
        action,
        actor,
        request: Request::from_parts(parts, body),
    };
    (route.handler)(call).await
}

fn unreadable_path(route: &Route, rejection: PathRejection) -> ApiError {
    match rejection {
        PathRejection::FailedToDeserializePathParams(_) => {
            let code = if route.path.contains("{item}") {
                RefusalCode::InvalidItemId
            } else if route.path.contains("{step}") {
                RefusalCode::GateNotFound
            } else if route.path.contains("{run}") {
                RefusalCode::RunNotFound
            } else {
                RefusalCode::InvalidPoolId
            };
            Refusal::new(code, "the path isn't UTF-8 text once it is percent-decoded").into()
        }
        other => {
            tracing::error!(error = %other, "runkon-http couldn't read the path of a request");
            ApiError::new(ApiCode::Failed)
        }
    }
}

/// An authorized request. Its fields are private to this module, so a handler can't run
/// without one that [`dispatch`] made.
pub(crate) struct Call {
    shared: Arc<Shared>,
    action: Action,
    actor: Option<Actor>,
    request: Request,
}

impl Call {
    /// The pool's id from the path. A route without one gets the empty text, which is no
    /// pool's id.
    pub(crate) fn pool(&self) -> String {
        self.action.pool().unwrap_or_default().to_string()
    }

    /// The queue item's id from the path. A route without one gets the empty text, which is
    /// no item's id.
    pub(crate) fn item(&self) -> String {
        self.action.item().unwrap_or_default().to_string()
    }

    /// The workflow run's id from the path. A route without one gets the empty text, which
    /// is no run's id.
    pub(crate) fn run_id(&self) -> String {
        self.action.run().unwrap_or_default().to_string()
    }

    /// The step's id from the path. A route without one gets the empty text, which the
    /// operation refuses as `step_id_missing`.
    pub(crate) fn step(&self) -> String {
        self.action.step().unwrap_or_default().to_string()
    }

    /// The name of the caller the authorizer said yes to, or `None` without an authorizer.
    pub(crate) fn actor(&self) -> Option<String> {
        self.actor.as_ref().map(|actor| actor.name().to_string())
    }

    /// The query string, as `T`. A value it can't read is `invalid_query`; a name it doesn't
    /// know is ignored.
    pub(crate) fn query<T: DeserializeOwned>(&self) -> Result<T, ApiError> {
        let Query(query) = Query::<T>::try_from_uri(self.request.uri())?;
        Ok(query)
    }

    /// The body. It can be read once.
    pub(crate) async fn json<T: DeserializeOwned>(&mut self) -> Result<T, ApiError> {
        let request = std::mem::take(&mut self.request);
        let Json(body) = Json::<T>::from_request(request, &()).await?;
        Ok(body)
    }

    /// Answer with the live updates, as server-sent events that go on until the client leaves
    /// or the host closes them.
    pub(crate) fn events(self) -> Response {
        let subscription = self.shared.live.subscribe();
        Sse::new(stream::unfold(subscription, next_event)).into_response()
    }

    /// Run `operation` on a blocking thread, once there is room for it, and answer with what
    /// it returns. It gets the time at which it starts.
    pub(crate) async fn run<T, F>(self, operation: F) -> Result<Response, ApiError>
    where
        T: Serialize + Send + 'static,
        F: FnOnce(&Ops, DateTime<Utc>) -> Result<T, OpError> + Send + 'static,
    {
        let Self {
            shared,
            action,
            actor,
            request,
        } = self;
        drop(request);
        let name = action.operation();
        let permit = match Arc::clone(&shared.permits).acquire_owned().await {
            Ok(permit) => permit,
            // Can't happen: nothing closes the semaphore.
            Err(error) => {
                tracing::error!(%error, operation = %name, "an operation couldn't start");
                return Err(ApiError::new(ApiCode::Failed));
            }
        };
        let span = tracing::Span::current();
        let work = tokio::task::spawn_blocking(move || {
            // Kept until the operation ends, also when the caller has gone by then. So is the
            // logging.
            let _permit = permit;
            span.in_scope(|| {
                let result = operation(&shared.ops, Utc::now());
                finish(result, &action, actor.as_ref())
            })
        });
        match work.await {
            Ok(result) => result.map(|value| Json(value).into_response()),
            Err(error) => {
                tracing::error!(%error, operation = %name, "an operation panicked");
                Err(ApiError::new(ApiCode::Failed))
            }
        }
    }
}

/// The next message of an event stream, or a comment when there is none for a while.
async fn next_event(
    mut subscription: Subscription,
) -> Option<(Result<Event, axum::Error>, Subscription)> {
    let event = match tokio::time::timeout(KEEP_ALIVE, subscription.next()).await {
        Ok(changes) => Event::default().event("changed").json_data(changes?),
        Err(_) => Ok(Event::default().comment("keep-alive")),
    };
    Some((event, subscription))
}

/// Log a change or a failure, and leave out of the answer what only the log may say.
fn finish<T>(
    result: Result<T, OpError>,
    action: &Action,
    actor: Option<&Actor>,
) -> Result<T, ApiError> {
    let operation = action.operation();
    let pool = action.pool();
    let item = action.item();
    let run = action.run();
    let step = action.step();
    let actor = actor.map(Actor::name);
    match result {
        Ok(value) => {
            if !action.is_read() {
                tracing::info!(actor, %operation, pool, item, run, step, "changed");
            }
            Ok(value)
        }
        Err(OpError::Refused(refusal)) => Err(refusal.into()),
        Err(failed) => {
            let error = cause(&failed);
            tracing::error!(error, actor, %operation, pool, item, run, step, "an operation failed");
            Err(ApiError::new(ApiCode::Failed))
        }
    }
}

/// What the log says of an operation's error.
pub(crate) fn cause(error: &OpError) -> String {
    match error {
        // Its own text repeats the source's.
        OpError::Failed(source) => chain(&**source),
        other => chain(other),
    }
}

/// The error and each of its sources.
fn chain(error: &dyn Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(error) = source {
        text.push_str(": ");
        text.push_str(&error.to_string());
        source = error.source();
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_error_is_told_with_its_sources() {
        #[derive(Debug, thiserror::Error)]
        #[error("can't write")]
        struct Outer(#[source] std::io::Error);

        let error = Outer(std::io::Error::other("the disk is full"));
        assert_eq!(chain(&error), "can't write: the disk is full");
    }
}
