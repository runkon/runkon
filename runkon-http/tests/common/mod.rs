//! A router over pools in memory, and a way to call it.

// Each test binary uses a part of this.
#![allow(dead_code)]

use std::str::FromStr;
use std::sync::{Arc, Mutex};

use axum::body::{to_bytes, Body, BodyDataStream};
use axum::http::request::{Builder, Parts};
use axum::http::{HeaderMap, Request};
use axum::Router;
use chrono::{DateTime, Duration, Utc};
use futures_util::StreamExt;
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_http::{Action, Actor, Authorizer, Denied, Ops};
use runkon_ops::{
    ItemAction, ItemText, OpsHost, PoolOps, QueueAction, QueueOps, Refusal, RefusalCode,
};
use runkon_pool::{
    Fenced, Holder, InMemoryPoolStore, Place, PoolError, PoolKey, PoolSize, PoolSpec, PoolStatus,
    PoolStore,
};
use runkon_queue::{
    AfterTarget, Claimant, GateDeath, InMemoryQueueStore, ItemId, NewItem, ParkReason, Pause,
    PhaseDef, Phases, PoolHold, QueueError, QueueItem, QueueStore, RetryOption, RunnerBeat,
    RunnerClaim, RunnerInfo, RunnerLease, RunnerRecord, RunnerStore, RunnerStores, StartHold,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tower::ServiceExt;

/// Called at each `status`, which every operation reads first.
type Hook = Box<dyn Fn() -> Result<(), PoolError> + Send + Sync>;

/// Pools in memory, with a hook to fail, panic or wait in.
pub struct HookedStore {
    inner: InMemoryPoolStore,
    hook: Hook,
}

/// `agent` and `merge:*` with one place each, and the external pattern `wait:*`. In
/// `merge:shop/main`, `r1` has the place and an item waits, and `r3` holds `wait:ci`. Sizes
/// up to 8 are allowed.
pub fn ops(hook: impl Fn() -> Result<(), PoolError> + Send + Sync + 'static) -> PoolOps {
    ops_and_store(hook).0
}

/// [`ops`], with another handle on its pools to change them behind its back.
pub fn ops_and_store(
    hook: impl Fn() -> Result<(), PoolError> + Send + Sync + 'static,
) -> (PoolOps, InMemoryPoolStore) {
    let (pools, other) = hooked(hook);
    (PoolOps::new(pools).with_max_capacity(8), other)
}

/// The pools of [`ops`], with another handle on them.
fn hooked(
    hook: impl Fn() -> Result<(), PoolError> + Send + Sync + 'static,
) -> (Arc<dyn PoolStore>, InMemoryPoolStore) {
    let specs = vec![
        PoolSpec::new("agent", 1),
        PoolSpec::new("merge:*", 1),
        PoolSpec::new("wait:*", 0).external(),
    ];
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
        .join(&lane, &Holder::queue_item("i2", "merge"), 0, None, now)
        .expect("join");
    let checks = PoolKey::new("wait:ci");
    inner
        .acquire(&checks, &Holder::run("r3", "checks"), 0, lease, now)
        .expect("acquire")
        .expect("an external pool grants at once");
    let hook = Box::new(hook);
    (Arc::new(HookedStore { inner, hook }), other)
}

/// A ticket, the test host's item, and what a caller sends to add one.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct Ticket {
    pub number: u32,
}

/// What the test host shows of a ticket.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct TicketDetail {
    pub repo: String,
    pub number: u32,
}

/// The test host: tickets of the repository `shop`. It adds a ticket once, by its number, but
/// not ticket 0. It allows nothing on ticket 2, nor closing an item by hand, nor a pause
/// longer than [`MAX_PAUSE_HOURS`] or with a reason longer than [`MAX_PAUSE_REASON`].
pub struct Tickets;

/// The test host's refusal.
/// The longest note [`Tickets`] takes on a being-fixed mark, in characters.
pub const MAX_NOTE: usize = 200;

/// How long a being-fixed mark of [`Tickets`] may last, in days.
pub const MAX_MARK_DAYS: i64 = 7;

/// How long a pause of [`Tickets`] may last, in hours.
pub const MAX_PAUSE_HOURS: i64 = 24;

/// The longest reason [`Tickets`] takes on a pause, in characters.
pub const MAX_PAUSE_REASON: usize = 200;

pub fn not_allowed(why: &str) -> Refusal {
    Refusal::new(RefusalCode::NotAllowed, why)
}

impl OpsHost<Ticket> for Tickets {
    type ItemDetail = TicketDetail;
    type AddRequest = Ticket;

    fn new_item(&self, ticket: Ticket) -> Result<NewItem<Ticket>, Refusal> {
        if ticket.number == 0 {
            return Err(not_allowed("there is no ticket 0"));
        }
        let plan = phases().plan(&[]).expect("a plan");
        let key = format!("shop#{}", ticket.number);
        Ok(NewItem::new(ticket, plan).with_unique_key(key))
    }

    fn may(&self, item: &QueueItem<Ticket>, action: &ItemAction) -> Result<(), Refusal> {
        let closes = |option: &RetryOption| *option == RetryOption::CloseAsDone;
        match action {
            _ if item.payload.number == 2 => Err(not_allowed("ticket 2 stays as it is")),
            ItemAction::Retry { option } if closes(option) => {
                Err(not_allowed("tickets are closed in the tracker"))
            }
            ItemAction::SetAfter {
                then: Some(option), ..
            } if closes(option) => Err(not_allowed("tickets are closed in the tracker")),
            ItemAction::MarkBeingFixed { note, .. } if note.chars().count() > MAX_NOTE => Err(
                not_allowed(&format!("a note is at most {MAX_NOTE} characters")),
            ),
            ItemAction::MarkBeingFixed { until, .. }
                if *until > Utc::now() + Duration::days(MAX_MARK_DAYS) =>
            {
                Err(not_allowed(&format!(
                    "a mark lasts at most {MAX_MARK_DAYS} days"
                )))
            }
            _ => Ok(()),
        }
    }

    fn may_change_queue(&self, action: &QueueAction) -> Result<(), Refusal> {
        let QueueAction::Pause { request } = action else {
            return Ok(());
        };
        if request
            .until
            .is_some_and(|until| until > Utc::now() + Duration::hours(MAX_PAUSE_HOURS))
        {
            return Err(not_allowed(&format!(
                "a pause lasts at most {MAX_PAUSE_HOURS} hours"
            )));
        }
        if request.reason.chars().count() > MAX_PAUSE_REASON {
            return Err(not_allowed(&format!(
                "a pause's reason is at most {MAX_PAUSE_REASON} characters"
            )));
        }
        Ok(())
    }

    fn item(&self, item: &QueueItem<Ticket>) -> ItemText<TicketDetail> {
        let number = item.payload.number;
        let detail = TicketDetail {
            repo: "shop".to_string(),
            number,
        };
        ItemText::new(format!("shop#{number}"), detail)
            .with_link(format!("https://example.com/shop/issues/{number}"))
    }
}

/// The open item of [`queue_ops`]: ticket 1, pending.
pub const OPEN_ITEM: &str = "01JA0000000000000000000001";
/// The done item of [`queue_ops`]: ticket 2, closed.
pub const DONE_ITEM: &str = "01JA0000000000000000000002";
/// The id of no item.
pub const NO_ITEM: &str = "01JA0000000000000000000003";
/// The parked item of [`full_queue_ops`]: ticket 4, held by a person, with nothing to resume.
pub const PARKED_ITEM: &str = "01JA0000000000000000000004";
/// The busy item of [`full_queue_ops`]: ticket 5, claimed and being started, holding on
/// [`OPEN_ITEM`] with `after`.
pub const BUSY_ITEM: &str = "01JA0000000000000000000005";

/// The phases of the test host.
pub fn phases() -> Phases {
    Phases::new(vec![
        PhaseDef::new("run", "ticket-to-pr", "agent").running_agents(),
        PhaseDef::new("merge", "verify-and-merge", "merge:shop/main"),
    ])
    .expect("valid phases")
}

/// The operations of [`ops`], with a queue in memory: [`OPEN_ITEM`] and [`DONE_ITEM`], and
/// no runner. The queue reads the same pools, so `hook` fails it too. Also returns the
/// queue's store, to change it behind the operations' back.
pub fn queue_ops(
    hook: impl Fn() -> Result<(), PoolError> + Send + Sync + 'static,
) -> (Ops, Arc<InMemoryQueueStore>) {
    let hook = Arc::new(hook);
    let (pools, _) = hooked({
        let hook = Arc::clone(&hook);
        move || (*hook)()
    });
    let queue = Arc::new(InMemoryQueueStore::new());
    let now = Utc::now();
    for (id, number) in [(OPEN_ITEM, 1), (DONE_ITEM, 2)] {
        let id = ItemId::from_str(id).expect("a valid id");
        let plan = phases().plan(&[]).expect("a plan");
        let new = NewItem::new(Ticket { number }, plan).with_id(id);
        queue
            .enqueue(new.encode().expect("encode"), now)
            .expect("enqueue");
    }
    let done = ItemId::from_str(DONE_ITEM).expect("a valid id");
    let mut item = queue.get(&done).expect("get").expect("stored");
    item.close_as_done(now).expect("close");
    assert!(queue.update(&item, now).expect("update").is_applied());

    let runner = HookedRunner {
        inner: Arc::clone(&queue),
        hook: Box::new(move || (*hook)()),
    };
    let stores = RunnerStores {
        queue: queue.clone(),
        runner: Arc::new(runner),
        pools: Arc::clone(&pools),
        runs: Arc::new(InMemoryWorkflowPersistence::new()),
    };
    let ops = Ops::from(PoolOps::new(pools).with_max_capacity(8)).with_queue(QueueOps::new(
        stores,
        phases(),
        Tickets,
    ));
    (ops, queue)
}

pub fn working_queue_ops() -> Ops {
    queue_ops(|| Ok(())).0
}

/// The operations of [`queue_ops`] with more in the queue: also [`PARKED_ITEM`] and
/// [`BUSY_ITEM`], and a live runner that was told to stop.
pub fn full_queue_ops() -> Ops {
    full_queue_ops_with(|| Ok(()))
}

/// [`full_queue_ops`], with `hook` as in [`queue_ops`].
pub fn full_queue_ops_with(
    hook: impl Fn() -> Result<(), PoolError> + Send + Sync + 'static,
) -> Ops {
    let (ops, queue) = queue_ops(hook);
    let now = Utc::now();
    let lease = Duration::hours(1);
    for (id, number) in [(PARKED_ITEM, 4), (BUSY_ITEM, 5)] {
        let id = ItemId::from_str(id).expect("a valid id");
        let plan = phases().plan(&[]).expect("a plan");
        let new = NewItem::new(Ticket { number }, plan).with_id(id);
        queue
            .enqueue(new.encode().expect("encode"), now)
            .expect("enqueue");
    }
    let parked = ItemId::from_str(PARKED_ITEM).expect("a valid id");
    let mut item = queue.get(&parked).expect("get").expect("stored");
    let reason = ParkReason::Held {
        note: "wait for the release".to_string(),
    };
    item.park(reason, now).expect("park");
    assert!(queue.update(&item, now).expect("update").is_applied());

    let busy = ItemId::from_str(BUSY_ITEM).expect("a valid id");
    let open = ItemId::from_str(OPEN_ITEM).expect("a valid id");
    let mut item = queue.get(&busy).expect("get").expect("stored");
    let lookup = |id: &ItemId| -> Result<Option<AfterTarget>, QueueError> {
        Ok(queue.get(id)?.map(|other| AfterTarget::of(&other)))
    };
    item.set_after(open, lookup, now).expect("set_after");
    assert!(queue.update(&item, now).expect("update").is_applied());
    let claimant = Claimant::agent("runner");
    let claimed = queue.claim(&busy, &claimant, lease, now).expect("claim");
    assert!(claimed.granted().is_some());

    let RunnerClaim::Granted(runner) = queue
        .acquire_runner(&RunnerInfo::new("host-1"), lease, now)
        .expect("acquire_runner")
    else {
        panic!("a runner is live already");
    };
    assert!(queue.request_stop(now).expect("request_stop"));
    let beat = queue.heartbeat(&runner, lease, &[], &[], now);
    assert!(beat.expect("heartbeat").is_applied());
    ops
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

/// The runner's store of [`queue_ops`], with the same hook as its pools at every read and
/// every change that an operation makes.
pub struct HookedRunner {
    inner: Arc<InMemoryQueueStore>,
    hook: Hook,
}

impl HookedRunner {
    fn hook(&self) -> Result<(), QueueError> {
        (self.hook)().map_err(|error| QueueError::backend(error.to_string()))
    }
}

impl RunnerStore for HookedRunner {
    fn acquire_runner(
        &self,
        info: &RunnerInfo,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<RunnerClaim, QueueError> {
        self.inner.acquire_runner(info, lease, now)
    }

    fn heartbeat(
        &self,
        lease: &RunnerLease,
        ttl: Duration,
        holds: &[PoolHold],
        start_holds: &[StartHold],
        now: DateTime<Utc>,
    ) -> Result<Fenced<RunnerBeat>, QueueError> {
        self.inner.heartbeat(lease, ttl, holds, start_holds, now)
    }

    fn request_stop(&self, now: DateTime<Utc>) -> Result<bool, QueueError> {
        self.hook()?;
        self.inner.request_stop(now)
    }

    fn cancel_stop(&self, now: DateTime<Utc>) -> Result<bool, QueueError> {
        self.hook()?;
        self.inner.cancel_stop(now)
    }

    fn drop_holds(&self, now: DateTime<Utc>) -> Result<bool, QueueError> {
        self.hook()?;
        self.inner.drop_holds(now)
    }

    fn release_runner(
        &self,
        lease: &RunnerLease,
        now: DateTime<Utc>,
    ) -> Result<Fenced<()>, QueueError> {
        self.inner.release_runner(lease, now)
    }

    fn runner(&self) -> Result<Option<RunnerRecord>, QueueError> {
        self.hook()?;
        self.inner.runner()
    }

    fn set_paused(
        &self,
        paused: Option<Pause>,
        now: DateTime<Utc>,
    ) -> Result<Option<Pause>, QueueError> {
        self.hook()?;
        self.inner.set_paused(paused, now)
    }

    fn pause(&self) -> Result<Option<Pause>, QueueError> {
        self.hook()?;
        self.inner.pause()
    }

    fn run_resumes(&self, run_id: &str) -> Result<u32, QueueError> {
        self.inner.run_resumes(run_id)
    }

    fn record_resume(&self, run_id: &str, now: DateTime<Utc>) -> Result<u32, QueueError> {
        self.inner.record_resume(run_id, now)
    }

    fn clear_resumes(&self, run_id: &str) -> Result<bool, QueueError> {
        self.inner.clear_resumes(run_id)
    }

    fn gate_death(&self, run_id: &str) -> Result<Option<GateDeath>, QueueError> {
        self.inner.gate_death(run_id)
    }

    fn set_gate_death(
        &self,
        run_id: &str,
        death: Option<GateDeath>,
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        self.inner.set_gate_death(run_id, death, now)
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
        lease: Option<Duration>,
        now: DateTime<Utc>,
    ) -> Result<bool, PoolError> {
        self.inner.join(pool, holder, priority, lease, now)
    }

    fn renew_wait(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<bool, PoolError> {
        self.inner.renew_wait(pool, holder, lease, now)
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
