//! [`QueueOps`]: list the queue and read one item, each with what it waits for.

use std::collections::HashMap;
use std::fmt;
use std::marker::PhantomData;
use std::str::FromStr;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use runkon_pool::PoolStatus;
use runkon_queue::{
    after_status, find_after_target, holds_or_waits, pool_line, queue_busy_in, wait_for, After,
    Attempt, BaseConflict, Blocker, BlockerStatus, Claim, Claimant, ItemId, ItemRef, Park, Pause,
    PersonRequest, PhaseName, PhaseState, Phases, PoolHold, PoolKey, QueueItem, RetryOption,
    RunnerRecord, RunnerState, RunnerStores, SendBack, StartHold, StoredItem, Wait, WaitFacts,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::error::{IdKind, OpError, Refusal, RefusalCode};
use crate::host::{ItemText, OpsHost};

/// What a person sees of the queue, over a runner's stores.
///
/// It works from any process on the stores: no runner has to be live, and it starts
/// nothing. Each call blocks on the stores, so an async host runs it on a blocking thread.
///
/// Each item comes with what it waits for ([`Wait`]), worked out by
/// [`wait_for`](runkon_queue::wait_for) from facts gathered here: its blockers, its `after`
/// hold, the runner's pause, the host's hold on its start, its place in its pool's line, the
/// runner, and a usage hold.
///
/// # Cost
///
/// A call reads the stores a fixed number of times, however many items there are:
/// [`list`](Self::list) reads the items once, the pools once ([`PoolStore::status`]), the
/// runner once (and the pause once more when no runner ever started), and the runs once for
/// [`busy`](QueueView::busy). After that it works from what it read, and asks the
/// [`OpsHost`] about each row, and [`OpsHost::retry_options`] about each parked one, whose
/// answer both its park and its wait for a person show.
///
/// One exception: when the list of active runs is as long as a store's cap on it, `busy`
/// reads each run the list left out on its own, as it may have been cut off. See
/// [`queue_busy_in`](runkon_queue::queue_busy_in).
///
/// # The pool of an item's next phase
///
/// An item that holds a place or waits in a pool for its next phase is shown in that pool:
/// it is where the runner put it. One that isn't in a pool yet is shown in the pool that
/// [`OpsHost::pool`] answers, by default the phase's own.
///
/// # With no runner live
///
/// An item's place in its pool's line counts only while a runner is live. With none, an item
/// that could start waits for [`Wait::RunnerStopped`], since nothing would start it. A pause
/// and the host's hold still come first, as [`wait_for`](runkon_queue::wait_for) orders
/// them, and the host's holds and the usage holds of a runner that isn't live aren't shown.
///
/// # Several steps
///
/// The items, the pools and the runner are separate reads, and another process may change
/// something in between. A view may then show an item in a state a moment older than its
/// pool's line, which the next call puts right.
///
/// [`PoolStore::status`]: runkon_pool::PoolStore::status
pub struct QueueOps<P, H> {
    pub(crate) stores: RunnerStores,
    pub(crate) phases: Phases,
    pub(crate) host: Arc<H>,
    payload: PhantomData<fn() -> P>,
}

impl<P, H> Clone for QueueOps<P, H> {
    fn clone(&self) -> Self {
        Self {
            stores: self.stores.clone(),
            phases: self.phases.clone(),
            host: Arc::clone(&self.host),
            payload: PhantomData,
        }
    }
}

impl<P, H> fmt::Debug for QueueOps<P, H> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueueOps")
            .field("phases", &self.phases)
            .finish_non_exhaustive()
    }
}

impl<P, H> QueueOps<P, H>
where
    P: DeserializeOwned,
    H: OpsHost<P>,
{
    /// The queue in `stores`, whose items go through `phases`, shown through `host`.
    ///
    /// `stores` are the runner's ([`RunnerStores`]): the same queue, runner, pool and run
    /// stores. `phases` are the host's, as its
    /// [`QueueHost::phases`](runkon_queue::QueueHost::phases) gives them.
    pub fn new(stores: RunnerStores, phases: Phases, host: H) -> Self {
        Self {
            stores,
            phases,
            host: Arc::new(host),
            payload: PhantomData,
        }
    }

    /// The runner, whether the queue is busy, the pause, and the items `filter` selects, in
    /// queue order, each with what it waits for.
    ///
    /// Never refused. Errors: [`OpError::Failed`] when a store can't be read, or when an
    /// item's data isn't a `P`: one such item fails the whole list.
    pub fn list(
        &self,
        filter: ItemFilter,
        now: DateTime<Utc>,
    ) -> Result<QueueView<H::ItemDetail>, OpError> {
        let items = match filter {
            ItemFilter::Open => self.stores.queue.list_open(),
            ItemFilter::All => self.stores.queue.list(),
        }
        .map_err(OpError::failed)?;
        let reading = self.read(items, now)?;
        // Done items have no run, so the whole list will do.
        let busy = queue_busy_in(&reading.items, self.stores.runs.as_ref(), now)
            .map_err(OpError::failed)?;
        let decoded = reading.decode::<P>()?;
        let items = reading
            .items
            .iter()
            .zip(&decoded)
            .map(|(stored, item)| self.view(stored, item, &reading, &decoded, now))
            .collect();
        Ok(QueueView {
            runner: reading
                .record
                .as_ref()
                .map(|record| runner_view(record, now)),
            busy,
            pause: reading.pause.clone(),
            items,
        })
    }

    /// One item, open or done, with what it waits for.
    ///
    /// `item` is the text of its [`ItemId`]. A done item waits for nothing, so reading one
    /// reads only the item.
    ///
    /// Refusals: `invalid_item_id`, `item_not_found`. Errors: as [`list`](Self::list).
    pub fn get(&self, item: &str, now: DateTime<Utc>) -> Result<ItemView<H::ItemDetail>, OpError> {
        let id = parse_item_id(item)?;
        let stored = self.stored(&id, item)?;
        let mut views = self.views(std::slice::from_ref(&stored), now)?;
        // One item in, one view out.
        views
            .pop()
            .ok_or_else(|| OpError::failed(format!("no view of item {item}")))
    }

    /// The item with `id`, or `item_not_found` naming it as `given`.
    pub(crate) fn stored(&self, id: &ItemId, given: &str) -> Result<StoredItem, OpError> {
        self.stores
            .queue
            .get(id)
            .map_err(OpError::failed)?
            .ok_or_else(|| not_found(&[given]).into())
    }

    /// The views of `items`, as stored, each with what it waits for, in the order given.
    /// Done items wait for nothing, so when every one is done only the items are read.
    pub(crate) fn views(
        &self,
        items: &[StoredItem],
        now: DateTime<Utc>,
    ) -> Result<Vec<ItemView<H::ItemDetail>>, OpError> {
        let decoded = items
            .iter()
            .map(decode::<P>)
            .collect::<Result<Vec<_>, _>>()?;
        if items.iter().all(StoredItem::is_done) {
            return Ok(items
                .iter()
                .zip(&decoded)
                .map(|(stored, item)| self.item_view(stored, item, None))
                .collect());
        }
        let open = self.stores.queue.list_open().map_err(OpError::failed)?;
        let reading = self.read(open, now)?;
        let others = reading.decode::<P>()?;
        Ok(items
            .iter()
            .zip(&decoded)
            .map(|(stored, item)| {
                if stored.is_done() {
                    self.item_view(stored, item, None)
                } else {
                    self.view(stored, item, &reading, &others, now)
                }
            })
            .collect())
    }

    /// The view of `stored`, decoded as `item`, with `wait`: the host's text, and its park
    /// with the options the host offers ([`offered`](Self::offered)). A wait for a person
    /// about the park ([`PersonRequest::Parked`]) offers the same options as the park: the
    /// host is asked once, and its answer is shown in both.
    fn item_view(
        &self,
        stored: &StoredItem,
        item: &QueueItem<P>,
        mut wait: Option<Wait>,
    ) -> ItemView<H::ItemDetail> {
        let park = self.park_view(stored, item);
        if let (Some(Wait::Person(PersonRequest::Parked { options, .. })), Some(shown)) =
            (&mut wait, &park)
        {
            options.clone_from(&shown.options);
        }
        item_view(stored, self.host.item(item), park, wait)
    }

    /// The retry options `item`'s `park` offers now: the host's
    /// ([`OpsHost::retry_options`]), or the ones stored with the park when it answers `None`.
    pub(crate) fn offered(&self, item: &QueueItem<P>, park: &Park) -> Vec<RetryOption> {
        self.host
            .retry_options(item)
            .unwrap_or_else(|| park.options.clone())
    }

    /// `stored`'s park as shown, with the options it offers now in place of the stored ones.
    pub(crate) fn park_view(&self, stored: &StoredItem, item: &QueueItem<P>) -> Option<Park> {
        stored.park.as_ref().map(|park| {
            let mut shown = park.clone();
            shown.options = self.offered(item, park);
            shown
        })
    }

    /// The view of `stored` with no wait, for an item that is no longer in the queue.
    pub(crate) fn view_without_wait(
        &self,
        stored: &StoredItem,
    ) -> Result<ItemView<H::ItemDetail>, OpError> {
        let item = decode::<P>(stored)?;
        Ok(self.item_view(stored, &item, None))
    }

    /// The pools and the runner at `now`, beside `items`.
    fn read(&self, items: Vec<StoredItem>, now: DateTime<Utc>) -> Result<Reading, OpError> {
        let pools = self.stores.pools.status(now).map_err(OpError::failed)?;
        let record = self.stores.runner.runner().map_err(OpError::failed)?;
        let stored_pause = match &record {
            Some(record) => record.paused.clone(),
            None => self.stores.runner.pause().map_err(OpError::failed)?,
        };
        let run_pauses = self.run_pauses(&items);
        Ok(Reading {
            run_pauses,
            index: items
                .iter()
                .enumerate()
                .map(|(at, item)| (item.id, at))
                .collect(),
            items,
            pools,
            pause: stored_pause.filter(|pause| pause.is_active(now)),
            record,
        })
    }

    fn view(
        &self,
        stored: &StoredItem,
        item: &QueueItem<P>,
        reading: &Reading,
        decoded: &[QueueItem<P>],
        now: DateTime<Utc>,
    ) -> ItemView<H::ItemDetail> {
        let facts = self.facts(item, reading, decoded, now);
        let wait = wait_for(item, &facts, now);
        self.item_view(stored, item, wait)
    }

    /// Everything [`wait_for`] needs about `item`, from `reading` and the host.
    fn facts(
        &self,
        item: &QueueItem<P>,
        reading: &Reading,
        decoded: &[QueueItem<P>],
        now: DateTime<Utc>,
    ) -> WaitFacts {
        let next = item.next_phase();
        let def = next.and_then(|name| self.phases.get(name));
        let live = reading.record.as_ref().filter(|record| record.is_live(now));
        let pool = next.zip(def).map(|(name, def)| {
            lined_up(&reading.pools, &item.id, name).unwrap_or_else(|| self.host.pool(item, def))
        });
        let mut facts = WaitFacts {
            blockers: self.blockers(item, reading, decoded),
            after: item.after.as_ref().map(|after| {
                // `reading` has the open items only: read a missing target directly, so a
                // done one reads as released, as the runner reads it, and not as gone. A
                // failed read can't reach the caller here, so it is logged and the target
                // counts as gone.
                let other = find_after_target(reading.get(&after.item), || {
                    self.stores.queue.get(&after.item)
                })
                .unwrap_or_else(|error| {
                    tracing::warn!(item = %after.item, %error, "failed to read the after target");
                    None
                });
                after_status(after, other.as_deref(), now)
            }),
            runner: reading
                .record
                .as_ref()
                .map_or(RunnerState::Stopped, |record| record.state_at(now)),
            pause: def.and_then(|def| reading.pause.clone().filter(|pause| pause.holds(def))),
            run_paused: match &item.phase {
                PhaseState::InPhase {
                    run_id: Some(run_id),
                    ..
                } => reading.run_pauses.get(run_id).cloned(),
                _ => None,
            },
            ..WaitFacts::default()
        };
        if let (Some(record), Some(next)) = (live, next) {
            facts.host_hold = record
                .start_holds_at(now)
                .iter()
                .find(|hold| hold.item == item.id && hold.phase == *next)
                .map(|hold| hold.reason.clone());
        }
        if let (Some(record), Some(pool)) = (live, &pool) {
            facts.pool_line = pool_line(&reading.pools, pool, &item.id);
            if def.is_some_and(|def| def.runs_agents) {
                facts.usage_hold = record
                    .holds
                    .iter()
                    .find(|hold| hold.pool == *pool && hold.until.is_none_or(|until| until > now))
                    .map(PoolHold::usage_hold);
            }
        }
        facts
    }

    /// The pause of each paused run among the phase runs of `items`, by run id: one read of
    /// all the runs for a listing. A read that fails shows no pause.
    fn run_pauses(&self, items: &[StoredItem]) -> HashMap<String, runkon_queue::RunPause> {
        let run_ids: Vec<String> = items
            .iter()
            .filter_map(|item| item.phase_run().map(str::to_string))
            .collect();
        if run_ids.is_empty() {
            return HashMap::new();
        }
        let runs = match self.stores.runs.get_runs(&run_ids) {
            Ok(runs) => runs,
            Err(e) => {
                tracing::warn!("could not read the runs to see whether any is paused: {e}");
                return HashMap::new();
            }
        };
        runs.into_iter()
            .filter(|run| run.status == runkon_flow::status::WorkflowRunStatus::Waiting)
            .filter_map(|run| {
                let pause = run
                    .waiting_on
                    .as_ref()
                    .and_then(runkon_queue::RunPause::of)?;
                Some((run.id, pause))
            })
            .collect()
    }

    /// `item`'s open blockers: other items in `reading` that aren't done, and what the host
    /// doesn't say is done.
    fn blockers(
        &self,
        item: &QueueItem<P>,
        reading: &Reading,
        decoded: &[QueueItem<P>],
    ) -> Vec<Blocker> {
        let mut blockers = Vec::new();
        for blocker in &item.depends_on {
            let label = match blocker {
                // One that isn't in the reading is done or gone, and blocks no more: the
                // runner's rule.
                ItemRef::Item(id) => match reading.index.get(id).and_then(|at| decoded.get(*at)) {
                    Some(other) if !other.is_done() => Some(self.host.item(other).label),
                    _ => None,
                },
                ItemRef::External { kind, id } => match self.host.blocker(item, blocker) {
                    BlockerStatus::Done => None,
                    BlockerStatus::Open { label } => Some(label),
                    BlockerStatus::Unknown => Some(format!("{kind} {id}")),
                },
            };
            if let Some(label) = label {
                blockers.push(Blocker {
                    item: blocker.clone(),
                    label,
                });
            }
        }
        blockers
    }
}

/// The stores at one `now`.
struct Reading {
    items: Vec<StoredItem>,
    /// Where each item is in `items`.
    index: HashMap<ItemId, usize>,
    pools: Vec<PoolStatus>,
    record: Option<RunnerRecord>,
    /// The pause, while it holds.
    pause: Option<Pause>,
    /// The pause of each paused phase run of `items`, by run id.
    run_pauses: HashMap<String, runkon_queue::RunPause>,
}

impl Reading {
    fn get(&self, id: &ItemId) -> Option<&StoredItem> {
        self.index.get(id).and_then(|at| self.items.get(*at))
    }

    fn decode<P: DeserializeOwned>(&self) -> Result<Vec<QueueItem<P>>, OpError> {
        self.items.iter().map(decode::<P>).collect()
    }
}

pub(crate) fn decode<P: DeserializeOwned>(stored: &StoredItem) -> Result<QueueItem<P>, OpError> {
    stored.decode().map_err(OpError::failed)
}

/// `item` as an [`ItemId`], or `invalid_item_id`.
pub(crate) fn parse_item_id(item: &str) -> Result<ItemId, OpError> {
    ItemId::from_str(item).map_err(|_| {
        item_refusal(
            RefusalCode::InvalidItemId,
            format!("invalid item id {item:?}: it isn't the id of a queue item"),
            item,
        )
    })
}

/// A refusal with `code` about the one queue item `item`.
pub(crate) fn item_refusal(code: RefusalCode, message: impl Into<String>, item: &str) -> OpError {
    Refusal::new(code, message).about(IdKind::Item, item).into()
}

/// `item_not_found`, naming each of `given` as the caller gave it.
pub(crate) fn not_found(given: &[&str]) -> Refusal {
    let message = match given {
        [one] => format!("no queue item has the id {one}"),
        many => format!("no queue item has the ids {}", many.join(", ")),
    };
    Refusal::new(RefusalCode::ItemNotFound, message).about_all(IdKind::Item, given.iter().copied())
}

/// The pool where the runner put `item` for `phase`, as a holder or a waiter.
fn lined_up(pools: &[PoolStatus], item: &ItemId, phase: &PhaseName) -> Option<PoolKey> {
    pools
        .iter()
        .find(|status| holds_or_waits(status, item, Some(phase)))
        .map(|status| status.pool.clone())
}

fn item_view<D>(
    stored: &StoredItem,
    text: ItemText<D>,
    park: Option<Park>,
    wait: Option<Wait>,
) -> ItemView<D> {
    ItemView {
        id: stored.id,
        position: stored.position,
        label: text.label,
        link: text.link,
        phases: stored.phases.clone(),
        phase: stored.phase.clone(),
        next_phase: stored.next_phase().cloned(),
        depends_on: stored.depends_on.clone(),
        after: stored.after.clone(),
        park,
        base_conflict: stored.base_conflict.clone(),
        send_backs: stored.send_backs.clone(),
        claim: stored.claim.as_ref().map(ClaimView::of),
        attempts: stored.attempts.clone(),
        max_attempts: stored.max_attempts,
        created_at: stored.created_at,
        updated_at: stored.updated_at,
        wait,
        detail: text.detail,
    }
}

fn runner_view(record: &RunnerRecord, now: DateTime<Utc>) -> RunnerView {
    let live = record.is_live(now);
    RunnerView {
        id: record.runner_id.clone(),
        label: record.label.clone(),
        live,
        started_at: record.started_at,
        heartbeat_at: record.heartbeat_at,
        lease_until: record.lease_until,
        stopped_at: record.stopped_at,
        stop_requested: record.stop_requested,
        stop_delivered: record.stop_delivered,
        drop_holds_requested: record.drop_holds_requested,
        holds: if live {
            record.holds.clone()
        } else {
            Vec::new()
        },
        start_holds: record.start_holds_at(now).to_vec(),
    }
}

/// Which items [`QueueOps::list`] shows. Serialized as `open` or `all`. A client must accept
/// a value it doesn't know.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ItemFilter {
    /// The items that aren't done.
    #[default]
    Open,
    /// Every item, done ones included.
    All,
}

/// The queue as a person sees it, from [`QueueOps::list`]. `D` is the host's
/// [`ItemDetail`](OpsHost::ItemDetail).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct QueueView<D> {
    /// The runner's record, or `None` when no runner ever started.
    pub runner: Option<RunnerView>,
    /// Whether a phase run of an item that isn't done is working, as
    /// [`queue_busy`](runkon_queue::queue_busy) says: so a paused queue is idle once it is
    /// `false`.
    pub busy: bool,
    /// The runner's pause, while it holds. It is gone once its `until` passes.
    pub pause: Option<Pause>,
    /// The items, in queue order.
    pub items: Vec<ItemView<D>>,
}

/// The runner, as its record in the store says. Its lease's token and generation aren't
/// shown.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct RunnerView {
    /// The runner's id.
    pub id: String,
    /// The host's label for it, such as a machine name and a pid.
    pub label: String,
    /// Whether it is live: not released, and its lease holds. A runner that isn't live
    /// starts nothing.
    pub live: bool,
    /// When it took the lease.
    pub started_at: DateTime<Utc>,
    /// Its last heartbeat.
    pub heartbeat_at: DateTime<Utc>,
    /// Its lease holds up to and including this time.
    pub lease_until: DateTime<Utc>,
    /// When it released the lease, if it did.
    pub stopped_at: Option<DateTime<Utc>>,
    /// Whether a stop was asked for and not yet seen through.
    pub stop_requested: bool,
    /// Whether the runner was told of that stop, so it acts on it.
    pub stop_delivered: bool,
    /// Whether the runner was asked to drop its holds and hasn't beaten since.
    pub drop_holds_requested: bool,
    /// The pools it holds back agent work in, as of its last heartbeat. Empty unless live.
    pub holds: Vec<PoolHold>,
    /// The items whose start the host holds, with why, as of its last heartbeat. Empty
    /// unless live.
    pub start_holds: Vec<StartHold>,
}

/// One queue item as a person sees it, with what it waits for. `D` is the host's
/// [`ItemDetail`](OpsHost::ItemDetail).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ItemView<D> {
    /// The item's id, to pass back to an operation.
    pub id: ItemId,
    /// Its place in the queue, lower first.
    pub position: i64,
    /// The host's label for it.
    pub label: String,
    /// Where to see it in the host, if anywhere.
    pub link: Option<String>,
    /// Its phases, in order.
    pub phases: Vec<PhaseName>,
    /// Which phase it is in, how far it got, and the phase's run.
    pub phase: PhaseState,
    /// The phase it works in next, or `None` when it is done or finished its last phase.
    pub next_phase: Option<PhaseName>,
    /// What must be done before it starts.
    pub depends_on: Vec<ItemRef>,
    /// Another item it waits for.
    pub after: Option<After>,
    /// Why it is parked and what a person may do, when it is parked.
    pub park: Option<Park>,
    /// The host's mark that merging the new base conflicts, for its merge to resolve at the
    /// item's turn, with no person: the conflicting files and when it was found. While the
    /// item waits to start a phase, its [`wait`](Self::wait) is
    /// [`Wait::BaseConflict`](runkon_queue::Wait::BaseConflict).
    pub base_conflict: Option<BaseConflict>,
    /// Every time it was sent back to an earlier phase, oldest first: from and to which
    /// phase, the run, when, and the host's reason
    /// ([`RunVerdict::SendBack`](runkon_queue::RunVerdict::SendBack)).
    #[serde(default)]
    pub send_backs: Vec<SendBack>,
    /// Who has claimed it, while someone has.
    pub claim: Option<ClaimView>,
    /// The claims that failed or expired since it was enqueued or last retried, oldest first.
    pub attempts: Vec<Attempt>,
    /// How many failed or expired claims park it.
    pub max_attempts: u32,
    /// When it was enqueued.
    pub created_at: DateTime<Utc>,
    /// When it was last written.
    pub updated_at: DateTime<Utc>,
    /// What it waits for, or `None` when it waits for nothing here: it is done or running, or
    /// is about to start.
    pub wait: Option<Wait>,
    /// The host's own fields.
    pub detail: D,
}

/// A claim on an item. Its token and generation, which fence the claimant's writes, aren't
/// shown.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct ClaimView {
    /// Who holds it.
    pub claimant: Claimant,
    /// When it was granted.
    pub since: DateTime<Utc>,
    /// The lease holds up to and including this time.
    pub lease_until: DateTime<Utc>,
    /// The run the claimant started under it, once attached.
    pub run_id: Option<String>,
}

impl ClaimView {
    fn of(claim: &Claim) -> Self {
        Self {
            claimant: claim.claimant.clone(),
            since: claim.since,
            lease_until: claim.lease_until,
            run_id: claim.run_id.clone(),
        }
    }
}

/// The reads of [`QueueOps`] with the host's detail as JSON, so a caller that isn't generic
/// over the host can keep them: an HTTP router, or [`ChangeWatcher`](crate::ChangeWatcher).
///
/// [`QueueOps`] implements it. Its own [`list`](QueueOps::list) and
/// [`get`](QueueOps::get) are the ones a call on a `QueueOps` reaches.
pub trait QueueReads: Send + Sync + fmt::Debug {
    /// As [`QueueOps::list`]. Errors: also [`OpError::Failed`] when a detail doesn't
    /// serialize.
    fn list(
        &self,
        filter: ItemFilter,
        now: DateTime<Utc>,
    ) -> Result<QueueView<serde_json::Value>, OpError>;

    /// As [`QueueOps::get`]. Errors: also [`OpError::Failed`] when the detail doesn't
    /// serialize.
    fn get(&self, item: &str, now: DateTime<Utc>) -> Result<ItemView<serde_json::Value>, OpError>;
}

impl<P, H> QueueReads for QueueOps<P, H>
where
    P: DeserializeOwned,
    H: OpsHost<P>,
{
    fn list(
        &self,
        filter: ItemFilter,
        now: DateTime<Utc>,
    ) -> Result<QueueView<serde_json::Value>, OpError> {
        QueueOps::list(self, filter, now)?
            .map_details(|detail| serde_json::to_value(detail).map_err(OpError::failed))
    }

    fn get(&self, item: &str, now: DateTime<Utc>) -> Result<ItemView<serde_json::Value>, OpError> {
        as_json(QueueOps::get(self, item, now)?)
    }
}

impl<T: QueueReads + ?Sized> QueueReads for Arc<T> {
    fn list(
        &self,
        filter: ItemFilter,
        now: DateTime<Utc>,
    ) -> Result<QueueView<serde_json::Value>, OpError> {
        (**self).list(filter, now)
    }

    fn get(&self, item: &str, now: DateTime<Utc>) -> Result<ItemView<serde_json::Value>, OpError> {
        (**self).get(item, now)
    }
}

/// `view` with its detail as JSON.
pub(crate) fn as_json<D: Serialize>(
    view: ItemView<D>,
) -> Result<ItemView<serde_json::Value>, OpError> {
    view.map_detail(|detail| serde_json::to_value(detail).map_err(OpError::failed))
}

impl<D> ItemView<D> {
    /// This view with `f` applied to its detail, the one place the other fields are carried
    /// over.
    pub(crate) fn map_detail<E>(
        self,
        f: impl FnOnce(D) -> Result<E, OpError>,
    ) -> Result<ItemView<E>, OpError> {
        let ItemView {
            id,
            position,
            label,
            link,
            phases,
            phase,
            next_phase,
            depends_on,
            after,
            park,
            base_conflict,
            send_backs,
            claim,
            attempts,
            max_attempts,
            created_at,
            updated_at,
            wait,
            detail,
        } = self;
        Ok(ItemView {
            id,
            position,
            label,
            link,
            phases,
            phase,
            next_phase,
            depends_on,
            after,
            park,
            base_conflict,
            send_backs,
            claim,
            attempts,
            max_attempts,
            created_at,
            updated_at,
            wait,
            detail: f(detail)?,
        })
    }
}

impl<D> QueueView<D> {
    /// This view with `f` applied to each item's detail.
    fn map_details<E>(self, f: impl Fn(D) -> Result<E, OpError>) -> Result<QueueView<E>, OpError> {
        let QueueView {
            runner,
            busy,
            pause,
            items,
        } = self;
        Ok(QueueView {
            runner,
            busy,
            pause,
            items: items
                .into_iter()
                .map(|item| item.map_detail(&f))
                .collect::<Result<_, _>>()?,
        })
    }
}

/// The schemas of the views that carry the host's detail, written by hand: each is named
/// without the detail's type, and its `detail` refers to that type's own schema.
#[cfg(feature = "utoipa")]
pub(crate) mod schema {
    use std::borrow::Cow;

    use utoipa::openapi::schema::{
        ArrayBuilder, KnownFormat, ObjectBuilder, Schema, SchemaFormat, Type,
    };
    use utoipa::openapi::{Ref, RefOr};
    use utoipa::{PartialSchema, ToSchema};

    use super::*;

    pub(crate) type Schemas = Vec<(String, RefOr<Schema>)>;

    pub(crate) fn reference<T: ToSchema>() -> RefOr<Schema> {
        Ref::from_schema_name(T::name()).into()
    }

    /// `schema` or `null`, as `anyOf`: a field written as `null` when it is `None`.
    pub(crate) fn nullable(schema: RefOr<Schema>) -> RefOr<Schema> {
        runkon_pool::__openapi::nullable(schema)
    }

    pub(crate) fn array(items: RefOr<Schema>) -> RefOr<Schema> {
        ArrayBuilder::new().items(items).into()
    }

    fn date_time() -> RefOr<Schema> {
        ObjectBuilder::new()
            .schema_type(Type::String)
            .format(Some(SchemaFormat::KnownFormat(KnownFormat::DateTime)))
            .into()
    }

    /// The schema of `T` and of every type in it.
    pub(crate) fn collect<T: ToSchema>(schemas: &mut Schemas) {
        schemas.push((T::name().into_owned(), T::schema()));
        T::schemas(schemas);
    }

    impl<D: ToSchema> PartialSchema for ItemView<D> {
        fn schema() -> RefOr<Schema> {
            let fields: [(&str, RefOr<Schema>, bool); 19] = [
                ("id", reference::<ItemId>(), true),
                ("position", i64::schema(), true),
                ("label", String::schema(), true),
                ("link", nullable(String::schema()), false),
                ("phases", array(reference::<PhaseName>()), true),
                ("phase", reference::<PhaseState>(), true),
                ("next_phase", nullable(reference::<PhaseName>()), false),
                ("depends_on", array(reference::<ItemRef>()), true),
                ("after", nullable(reference::<After>()), false),
                ("park", nullable(reference::<Park>()), false),
                (
                    "base_conflict",
                    nullable(reference::<BaseConflict>()),
                    false,
                ),
                ("send_backs", array(reference::<SendBack>()), true),
                ("claim", nullable(reference::<ClaimView>()), false),
                ("attempts", array(reference::<Attempt>()), true),
                ("max_attempts", u32::schema(), true),
                ("created_at", date_time(), true),
                ("updated_at", date_time(), true),
                ("wait", nullable(reference::<Wait>()), false),
                ("detail", reference::<D>(), true),
            ];
            let description = "One queue item as a person sees it, with what it waits for. \
                `detail` has the host's own fields.";
            object(fields, description)
        }
    }

    impl<D: ToSchema> ToSchema for ItemView<D> {
        fn name() -> Cow<'static, str> {
            Cow::Borrowed("ItemView")
        }

        fn schemas(schemas: &mut Schemas) {
            collect::<ItemId>(schemas);
            collect::<PhaseName>(schemas);
            collect::<PhaseState>(schemas);
            collect::<ItemRef>(schemas);
            collect::<After>(schemas);
            collect::<Park>(schemas);
            collect::<BaseConflict>(schemas);
            collect::<SendBack>(schemas);
            collect::<ClaimView>(schemas);
            collect::<Attempt>(schemas);
            collect::<Wait>(schemas);
            collect::<D>(schemas);
        }
    }

    impl<D: ToSchema> PartialSchema for QueueView<D> {
        fn schema() -> RefOr<Schema> {
            let fields = [
                ("runner", nullable(reference::<RunnerView>()), false),
                ("busy", bool::schema(), true),
                ("pause", nullable(reference::<Pause>()), false),
                ("items", array(reference::<ItemView<D>>()), true),
            ];
            object(
                fields,
                "The queue as a person sees it: the runner, and the items.",
            )
        }
    }

    impl<D: ToSchema> ToSchema for QueueView<D> {
        fn name() -> Cow<'static, str> {
            Cow::Borrowed("QueueView")
        }

        fn schemas(schemas: &mut Schemas) {
            collect::<RunnerView>(schemas);
            collect::<Pause>(schemas);
            collect::<ItemView<D>>(schemas);
        }
    }

    /// An object with `fields`, each a name, its schema and whether it is required.
    pub(crate) fn object<const N: usize>(
        fields: [(&str, RefOr<Schema>, bool); N],
        description: &str,
    ) -> RefOr<Schema> {
        let mut object = ObjectBuilder::new()
            .schema_type(Type::Object)
            .description(Some(description));
        for (name, schema, required) in fields {
            object = object.property(name, schema);
            if required {
                object = object.required(name);
            }
        }
        object.into()
    }
}
