//! [`OpsHost`]: what the operations ask of the application that shows its queue.

use runkon_flow::types::WorkflowRun;
use runkon_queue::{BlockerStatus, ItemRef, PhaseDef, PoolKey, QueueItem};
use serde::Serialize;

/// What the operations ask of the host about its queue items, whose data `P` only the host
/// can read.
///
/// It is apart from [`QueueHost`](runkon_queue::QueueHost) because it is used in other
/// processes: a CLI, a terminal UI or a web server that shows the queue has no runner and
/// starts nothing. Only [`item`](Self::item) must be written.
///
/// **Every method is called for every row,** each time a queue is shown, after the store was
/// read. So each must be quick and read local data only, never the network. A host whose
/// blockers live in a remote tracker answers from what it last stored there.
pub trait OpsHost<P>: Send + Sync {
    /// The host's own fields of an item, in [`ItemView::detail`](crate::ItemView::detail):
    /// a repository, a ticket number, whatever its screens show. With the `utoipa` feature of
    /// `runkon-http`, it needs a schema too.
    type ItemDetail: Serialize;

    /// How to show `item`: a label, a link, and the host's own detail.
    fn item(&self, item: &QueueItem<P>) -> ItemText<Self::ItemDetail>;

    /// Whether `blocker`, an [`ItemRef::External`] among `item`'s
    /// [`depends_on`](QueueItem::depends_on), is done. The queue resolves
    /// [`ItemRef::Item`] itself.
    ///
    /// It answers as [`QueueHost::blocker`](runkon_queue::QueueHost::blocker) does, but
    /// can't fail: a host that can't tell answers [`BlockerStatus::Unknown`], which counts as
    /// open and is shown by its kind and id. That is the default.
    fn blocker(&self, item: &QueueItem<P>, blocker: &ItemRef) -> BlockerStatus {
        let _ = (item, blocker);
        BlockerStatus::Unknown
    }

    /// The pool `item` takes its place in for `phase`, for an item the runner hasn't put in
    /// a pool's line yet. An item that holds a place or waits for one is shown in that pool,
    /// whatever this answers.
    ///
    /// A host that overrides [`QueueHost::pool`](runkon_queue::QueueHost::pool) gives the
    /// same answer here, but without an error: this process has no `QueueHost`. The default
    /// is the phase's own [`pool`](PhaseDef::pool), as `QueueHost::pool`'s is.
    fn pool(&self, item: &QueueItem<P>, phase: &PhaseDef) -> PoolKey {
        let _ = item;
        phase.pool.clone()
    }

    /// The host's label for `run`, such as the step it is at in words, or `None` for the
    /// default. The operations on runs use it; the queue's views don't read runs.
    fn run_label(&self, run: &WorkflowRun) -> Option<String> {
        let _ = run;
        None
    }
}

/// How to show an item, from [`OpsHost::item`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ItemText<D> {
    /// A short title, such as the ticket's.
    pub label: String,
    /// Where to see it in the host, if anywhere: a URL, or a path in the host's own app.
    pub link: Option<String>,
    /// The host's own fields.
    pub detail: D,
}

impl<D> ItemText<D> {
    /// `label` and `detail`, with no link.
    pub fn new(label: impl Into<String>, detail: D) -> Self {
        Self {
            label: label.into(),
            link: None,
            detail,
        }
    }

    /// The text with `link`.
    #[must_use]
    pub fn with_link(mut self, link: impl Into<String>) -> Self {
        self.link = Some(link.into());
        self
    }
}
