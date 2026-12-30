//! [`ChangeWatcher`]: which topics changed since the last look.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::OpError;
use crate::pools::{PoolOps, PoolView};
use crate::queue::{ItemFilter, QueueReads, QueueView};
use crate::runs::{RunFingerprint, RunOps};

/// Something a screen shows, that a [`ChangeWatcher`] can report as changed. Serialized as
/// its [`as_str`](Self::as_str) text.
///
/// A release may add topics, so ignore one you don't know. A client must accept a value it
/// doesn't know.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Topic {
    /// The pools, as [`PoolOps::list`] shows them.
    Pools,
    /// The queue, as [`QueueOps::list`](crate::QueueOps::list) shows its open items, and
    /// each open item as [`QueueOps::get`](crate::QueueOps::get) shows it.
    Queue,
    /// The runs, as [`RunOps`] shows them, with the ids of those that changed in
    /// [`Changes::runs`].
    Runs,
}

impl Topic {
    /// The topic's stable text, such as `pools`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pools => "pools",
            Self::Queue => "queue",
            Self::Runs => "runs",
        }
    }
}

impl fmt::Display for Topic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What changed. It doesn't say how: read what you show again.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct Changes {
    /// The topics that changed, each once.
    pub topics: Vec<Topic>,
    /// With [`Topic::Runs`], the ids of the runs that changed: new, changed, or ended or
    /// gone. Empty with `Runs` among the topics means any run may have changed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub runs: Vec<String>,
}

impl Changes {
    /// Whether nothing changed.
    pub fn is_empty(&self) -> bool {
        self.topics.is_empty()
    }
}

/// Finds out what changed by comparing what the operations show with the last reading.
///
/// So it works in any process on the store, whoever made the change, and it notices what no
/// write announces, such as a size whose time limit ran out. It has no thread and no timer:
/// call [`poll`](Self::poll) as often as a change should be seen, for example every 2
/// seconds.
///
/// ```
/// use std::sync::Arc;
///
/// use chrono::{Duration, Utc};
/// use runkon_ops::{ChangeWatcher, PoolOps, Topic};
/// use runkon_pool::{Holder, InMemoryPoolStore, PoolKey, PoolSpec, PoolStore};
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let store = Arc::new(InMemoryPoolStore::new(vec![PoolSpec::new("agent", 1)])?);
/// let mut watcher = ChangeWatcher::new(PoolOps::new(store.clone()));
/// let now = Utc::now();
/// assert!(watcher.poll(now)?.is_empty()); // The first poll only records.
///
/// let holder = Holder::run("r1", "build");
/// store.acquire(&PoolKey::new("agent"), &holder, 0, Duration::minutes(5), now)?;
/// assert_eq!(watcher.poll(now)?.topics, [Topic::Pools]);
/// assert!(watcher.poll(now)?.is_empty());
/// # Ok(())
/// # }
/// ```
///
/// # What counts as a change
///
/// Whatever [`PoolOps::list`] shows differently: a holder, a waiter, a size or its end time.
/// A renewed lease isn't in there, so it is no change. A change that was undone before the
/// next poll isn't seen.
///
/// **Labels count too.** The hook of [`PoolOps::with_labels`] runs for every holder and waiter
/// at every poll, and a label with a running time in it, such as "for 5 min", is reported as
/// a change each time it moves.
///
/// # The queue
///
/// With [`with_queue`](Self::with_queue) it also reports [`Topic::Queue`]: whatever
/// [`QueueOps::list`](crate::QueueOps::list) shows differently of the open items, the runner
/// and the pause, including what an item waits for and the host's
/// [`item`](crate::OpsHost::item) text.
///
/// What moves at every heartbeat or renewal is left out: the runner's `heartbeat_at` and
/// `lease_until`, and each claim's `lease_until` and the item's `updated_at`, which a renewal
/// moves too. A runner whose lease runs out does count, since it is no longer `live`. A pause
/// that runs out counts too: it is gone from the view, and the items it held wait for
/// something else.
///
/// # The runs
///
/// With [`with_runs`](Self::with_runs) it also reports [`Topic::Runs`], with the ids of the
/// runs that changed in [`Changes::runs`]. It reads each run that hasn't ended and the ids
/// and statuses of its steps, so one read of the steps per run at each poll: fine for tens
/// of runs. A run counts as changed when what [`RunView`](crate::RunView) shows of it moves,
/// or a step is added or changes status; a renewed lease, or one that runs out, doesn't. A
/// run that ends is reported once, when it leaves the runs that haven't ended.
#[derive(Debug)]
pub struct ChangeWatcher {
    pools: PoolOps,
    queue: Option<Arc<dyn QueueReads>>,
    runs: Option<RunOps>,
    last: Option<Reading>,
}

/// What a poll read.
#[derive(Debug, PartialEq)]
struct Reading {
    pools: Vec<PoolView>,
    queue: Option<QueueView<serde_json::Value>>,
    runs: Option<BTreeMap<String, RunFingerprint>>,
}

impl ChangeWatcher {
    /// A watcher of `pools` that has read nothing yet.
    pub fn new(pools: PoolOps) -> Self {
        Self {
            pools,
            queue: None,
            runs: None,
            last: None,
        }
    }

    /// The watcher, watching `queue` too, as [`Topic::Queue`]. Pass the
    /// [`QueueOps`](crate::QueueOps) the screens read. The next poll only records the queue.
    #[must_use]
    pub fn with_queue(mut self, queue: impl QueueReads + 'static) -> Self {
        self.queue = Some(Arc::new(queue));
        self.last = None;
        self
    }

    /// The watcher, watching the runs `runs` shows too, as [`Topic::Runs`]. The next poll
    /// only records the runs.
    #[must_use]
    pub fn with_runs(mut self, runs: RunOps) -> Self {
        self.runs = Some(runs);
        self.last = None;
        self
    }

    /// Read the state at `now` and return the topics that differ from the last reading. The
    /// first poll has nothing to compare with, so it returns none.
    ///
    /// It blocks on the store, so an async host calls it on a blocking thread.
    ///
    /// Errors: [`OpError::Failed`] when a store can't be read. The last reading stays, of
    /// the pools and the queue both, so the next poll that works reports what changed in
    /// between.
    pub fn poll(&mut self, now: DateTime<Utc>) -> Result<Changes, OpError> {
        // Nothing is stored before every read has returned, so a failure or a panic in one,
        // as from the host's hooks, keeps the whole last reading.
        let pools = self.pools.list(now)?;
        let queue = match &self.queue {
            Some(queue) => Some(steady(queue.list(ItemFilter::Open, now)?)),
            None => None,
        };
        let runs = match &self.runs {
            Some(runs) => Some(runs.active_fingerprints(now)?),
            None => None,
        };
        let reading = Reading { pools, queue, runs };
        let mut changes = Changes::default();
        if let Some(last) = &self.last {
            if last.pools != reading.pools {
                changes.topics.push(Topic::Pools);
            }
            if last.queue != reading.queue {
                changes.topics.push(Topic::Queue);
            }
            if let (Some(before), Some(after)) = (&last.runs, &reading.runs) {
                changes.runs = changed_runs(before, after);
                if !changes.runs.is_empty() {
                    changes.topics.push(Topic::Runs);
                }
            }
        }
        self.last = Some(reading);
        Ok(changes)
    }

    /// Every topic this watcher covers, for someone who has seen nothing yet or may have
    /// missed something.
    pub fn every_topic(&self) -> Changes {
        let mut topics = vec![Topic::Pools];
        if self.queue.is_some() {
            topics.push(Topic::Queue);
        }
        if self.runs.is_some() {
            topics.push(Topic::Runs);
        }
        Changes {
            topics,
            runs: Vec::new(),
        }
    }
}

/// The ids of the runs that are new in `after`, differ from `before`, or are gone from it,
/// in order.
fn changed_runs(
    before: &BTreeMap<String, RunFingerprint>,
    after: &BTreeMap<String, RunFingerprint>,
) -> Vec<String> {
    let mut ids: Vec<String> = after
        .iter()
        .filter(|(id, print)| before.get(*id) != Some(*print))
        .map(|(id, _)| id.clone())
        .chain(before.keys().filter(|id| !after.contains_key(*id)).cloned())
        .collect();
    ids.sort();
    ids
}

/// `view` without what moves at every heartbeat and renewal.
fn steady(mut view: QueueView<serde_json::Value>) -> QueueView<serde_json::Value> {
    let never = DateTime::<Utc>::UNIX_EPOCH;
    if let Some(runner) = &mut view.runner {
        runner.heartbeat_at = never;
        runner.lease_until = never;
    }
    for item in &mut view.items {
        item.updated_at = never;
        if let Some(claim) = &mut item.claim {
            claim.lease_until = never;
        }
    }
    view
}
