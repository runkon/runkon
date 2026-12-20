//! A router over pools in memory, and a way to call it.

// Each test binary uses a part of this.
#![allow(dead_code)]

use std::sync::{Arc, Mutex};

use axum::body::{to_bytes, Body, BodyDataStream};
use axum::http::request::{Builder, Parts};
use axum::http::{HeaderMap, Request};
use axum::Router;
use chrono::{DateTime, Duration, Utc};
use futures_util::StreamExt;
use runkon_http::{Action, Actor, Authorizer, Denied};
use runkon_ops::PoolOps;
use runkon_pool::{
    Fenced, Holder, InMemoryPoolStore, Place, PoolError, PoolKey, PoolSize, PoolSpec, PoolStatus,
    PoolStore,
};
use serde_json::Value;
use tower::ServiceExt;

/// Called at each `status`, which every operation reads first.
type Hook = Box<dyn Fn() -> Result<(), PoolError> + Send + Sync>;

/// Pools in memory, with a hook to fail, panic or wait in.
pub struct HookedStore {
    inner: InMemoryPoolStore,
    hook: Hook,
}

/// `agent` and `merge:*` with one place each. In `merge:shop/main`, `r1` has the place and an
/// item waits. Sizes up to 8 are allowed.
pub fn ops(hook: impl Fn() -> Result<(), PoolError> + Send + Sync + 'static) -> PoolOps {
    ops_and_store(hook).0
}

/// [`ops`], with another handle on its pools to change them behind its back.
pub fn ops_and_store(
    hook: impl Fn() -> Result<(), PoolError> + Send + Sync + 'static,
) -> (PoolOps, InMemoryPoolStore) {
    let specs = vec![PoolSpec::new("agent", 1), PoolSpec::new("merge:*", 1)];
    let inner = InMemoryPoolStore::new(specs.clone()).expect("valid specs");
    let other = inner.reopen(specs).expect("reopen");
    let lane = PoolKey::new("merge:shop/main");
    let lease = Duration::minutes(5);
    let now = Utc::now();
    inner
        .acquire(&lane, &Holder::run("r1", "merge"), 0, lease, now)
        .expect("acquire")
        .expect("a place is free");
    inner
        .join(&lane, &Holder::queue_item("i2", "merge"), 0, now)
        .expect("join");
    let hook = Box::new(hook);
    let ops = PoolOps::new(Arc::new(HookedStore { inner, hook })).with_max_capacity(8);
    (ops, other)
}

pub fn working_ops() -> PoolOps {
    ops(|| Ok(()))
}

/// A store's error whose text must not get out.
pub fn disk_error() -> PoolError {
    PoolError::Backend {
        message: "can't open /secret/pools.db".to_string(),
        source: None,
    }
}

/// Gives every request the same answer, and records what it was asked.
pub struct Fixed {
    pub answer: Result<Actor, Denied>,
    pub asked: Mutex<Vec<Action>>,
}

impl Fixed {
    pub fn new(answer: Result<Actor, Denied>) -> Arc<Self> {
        Arc::new(Self {
            answer,
            asked: Mutex::default(),
        })
    }

    pub fn yes() -> Arc<Self> {
        Self::new(Ok(Actor::new("ann")))
    }

    /// What it was asked since the last call.
    pub fn take_asked(&self) -> Vec<Action> {
        std::mem::take(&mut *self.asked.lock().unwrap())
    }
}

impl Authorizer for Fixed {
    fn authorize(&self, _: &Parts, action: &Action) -> Result<Actor, Denied> {
        self.asked.lock().unwrap().push(action.clone());
        self.answer.clone()
    }
}

#[derive(Debug)]
pub struct Reply {
    pub status: u16,
    pub headers: HeaderMap,
    /// The JSON body, or null when it isn't JSON. Also null for an event stream, which has no
    /// end to read to: see [`Events`].
    pub body: Value,
}

impl Reply {
    pub fn code(&self) -> &str {
        self.body["code"].as_str().unwrap_or_default()
    }
}

/// A request for `path` at `localhost`.
pub fn request(method: &str, path: &str) -> Builder {
    Request::builder()
        .method(method)
        .uri(path)
        .header("host", "localhost")
}

/// `body` as JSON, sent to `path` with `method`.
pub fn json_request(method: &str, path: &str, body: &Value) -> Request<Body> {
    request(method, path)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .expect("a valid request")
}

pub fn empty(request: Builder) -> Request<Body> {
    request.body(Body::empty()).expect("a valid request")
}

pub async fn send(router: &Router, request: Request<Body>) -> Reply {
    let response = router.clone().oneshot(request).await.expect("infallible");
    let status = response.status().as_u16();
    let headers = response.headers().clone();
    if is_event_stream(&headers) {
        return Reply {
            status,
            headers,
            body: Value::Null,
        };
    }
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("a whole body");
    Reply {
        status,
        headers,
        body: serde_json::from_slice(&body).unwrap_or_default(),
    }
}

fn is_event_stream(headers: &HeaderMap) -> bool {
    headers
        .get("content-type")
        .is_some_and(|value| value == "text/event-stream")
}

/// An open `GET /events`. Dropping it is what a client does that leaves.
pub struct Events {
    body: BodyDataStream,
    /// What was received and not returned yet.
    received: String,
}

impl Events {
    pub async fn open(router: &Router) -> Self {
        let request = empty(request("GET", "/events"));
        let response = router.clone().oneshot(request).await.expect("infallible");
        assert_eq!(response.status(), 200);
        assert!(is_event_stream(response.headers()));
        Self {
            body: response.into_body().into_data_stream(),
            received: String::new(),
        }
    }

    /// The next block of lines, a comment or a message, or `None` at the end of the stream.
    pub async fn block(&mut self) -> Option<String> {
        loop {
            if let Some(end) = self.received.find("\n\n") {
                let rest = self.received.split_off(end + 2);
                let mut block = std::mem::replace(&mut self.received, rest);
                block.truncate(end);
                return Some(block);
            }
            let chunk = self.body.next().await?.expect("a chunk");
            let text = std::str::from_utf8(&chunk).expect("text");
            self.received.push_str(text);
        }
    }

    /// The `data` of the next message, which must be a `changed`. Skips comments.
    pub async fn next(&mut self) -> Option<Value> {
        loop {
            let block = self.block().await?;
            if block.starts_with(':') {
                continue;
            }
            let data = block
                .strip_prefix("event: changed\ndata: ")
                .unwrap_or_else(|| panic!("not a changed message: {block}"));
            return Some(serde_json::from_str(data).expect("JSON"));
        }
    }
}

impl PoolStore for HookedStore {
    fn acquire(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        priority: i64,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Option<Place>, PoolError> {
        self.inner.acquire(pool, holder, priority, lease, now)
    }

    fn reacquire(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        priority: i64,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Option<Place>, PoolError> {
        self.inner.reacquire(pool, holder, priority, lease, now)
    }

    fn reinstate(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Place, PoolError> {
        self.inner.reinstate(pool, holder, lease, now)
    }

    fn renew(
        &self,
        place: &Place,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Fenced<Place>, PoolError> {
        self.inner.renew(place, lease, now)
    }

    fn release(&self, place: &Place) -> Result<Fenced<()>, PoolError> {
        self.inner.release(place)
    }

    fn join(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        priority: i64,
        now: DateTime<Utc>,
    ) -> Result<bool, PoolError> {
        self.inner.join(pool, holder, priority, now)
    }

    fn transfer(
        &self,
        place: &Place,
        to: &Holder,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Fenced<Place>, PoolError> {
        self.inner.transfer(place, to, lease, now)
    }

    fn cancel_wait(&self, pool: &PoolKey, holder: &Holder) -> Result<bool, PoolError> {
        self.inner.cancel_wait(pool, holder)
    }

    fn set_priority(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        priority: i64,
        now: DateTime<Utc>,
    ) -> Result<bool, PoolError> {
        self.inner.set_priority(pool, holder, priority, now)
    }

    fn grantable(&self, pool: &PoolKey, now: DateTime<Utc>) -> Result<Vec<Holder>, PoolError> {
        self.inner.grantable(pool, now)
    }

    fn reap_expired(&self, now: DateTime<Utc>) -> Result<Vec<Place>, PoolError> {
        self.inner.reap_expired(now)
    }

    fn status(&self, now: DateTime<Utc>) -> Result<Vec<PoolStatus>, PoolError> {
        (self.hook)()?;
        self.inner.status(now)
    }

    fn sizes(&self, now: DateTime<Utc>) -> Result<Vec<PoolSize>, PoolError> {
        self.inner.sizes(now)
    }

    fn set_capacity(
        &self,
        key: &PoolKey,
        capacity: u32,
        until: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Result<(), PoolError> {
        self.inner.set_capacity(key, capacity, until, now)
    }

    fn reset_capacity(&self, key: &PoolKey, now: DateTime<Utc>) -> Result<bool, PoolError> {
        self.inner.reset_capacity(key, now)
    }
}
