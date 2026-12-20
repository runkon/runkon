//! [`ChangeWatcher`]: which topics changed since the last look.

use std::fmt;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::OpError;
use crate::pools::{PoolOps, PoolView};

/// Something a screen shows, that a [`ChangeWatcher`] can report as changed. Serialized as
/// its [`as_str`](Self::as_str) text.
///
/// A release may add topics, so ignore one you don't know.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Topic {
    /// The pools, as [`PoolOps::list`] shows them.
    Pools,
}

impl Topic {
    /// The topic's stable text, such as `pools`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pools => "pools",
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
#[derive(Debug)]
pub struct ChangeWatcher {
    pools: PoolOps,
    last: Option<Vec<PoolView>>,
}

impl ChangeWatcher {
    /// A watcher of `pools` that has read nothing yet.
    pub fn new(pools: PoolOps) -> Self {
        Self { pools, last: None }
    }

    /// Read the state at `now` and return the topics that differ from the last reading. The
    /// first poll has nothing to compare with, so it returns none.
    ///
    /// It blocks on the store, so an async host calls it on a blocking thread.
    ///
    /// Errors: [`OpError::Failed`] when the store can't be read. The last reading stays, so
    /// the next poll that works reports what changed in between.
    pub fn poll(&mut self, now: DateTime<Utc>) -> Result<Changes, OpError> {
        // Nothing is stored before the read has returned, so a panic in it, as from the
        // host's label hook, keeps the last reading too.
        let pools = self.pools.list(now)?;
        let mut changes = Changes::default();
        if self.last.as_ref().is_some_and(|last| *last != pools) {
            changes.topics.push(Topic::Pools);
        }
        self.last = Some(pools);
        Ok(changes)
    }

    /// Every topic this watcher covers, for someone who has seen nothing yet or may have
    /// missed something.
    pub fn every_topic(&self) -> Changes {
        Changes {
            topics: vec![Topic::Pools],
        }
    }
}
