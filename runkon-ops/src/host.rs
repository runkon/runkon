//! [`OpsHost`]: what the operations ask of the application that shows its queue.

use chrono::{DateTime, Utc};
use runkon_flow::types::WorkflowRun;
use runkon_queue::{
    BlockerStatus, ItemId, ItemRef, NewItem, PhaseDef, PhaseName, PoolKey, QueueItem, RetryOption,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::error::{OpError, Refusal, RefusalCode};

/// What the operations ask of the host about its queue items, whose data `P` only the host
/// can read.
///
/// It is apart from [`QueueHost`](runkon_queue::QueueHost) because it is used in other
/// processes: a CLI, a terminal UI or a web server that shows the queue has no runner and
/// starts nothing. Only [`item`](Self::item) and the type
/// [`AddRequest`](Self::AddRequest) must be written.
///
/// **The reads are called for every row,** each time a queue is shown, after the store was
/// read: [`item`](Self::item), [`blocker`](Self::blocker), [`pool`](Self::pool) and
/// [`run_label`](Self::run_label). So each must be quick and read local data only, never the
/// network. A host whose blockers live in a remote tracker answers from what it last stored
/// there.
///
/// **A host can add a refusal, never lift one.** [`new_item`](Self::new_item) and
/// [`may`](Self::may) are asked when a person changes the queue, and runkon's own checks run
/// as well. [`change`](Self::change) adds the host's own edit of an item to a person's change,
/// in the same write.
pub trait OpsHost<P>: Send + Sync {
    /// The host's own fields of an item, in [`ItemView::detail`](crate::ItemView::detail):
    /// a repository, a ticket number, whatever its screens show. With the `utoipa` feature of
    /// `runkon-http`, it needs a schema too.
    type ItemDetail: Serialize;

    /// What a caller sends to add an item, such as a repository and a ticket number:
    /// [`new_item`](Self::new_item) makes the item of it. A host that adds no items through
    /// the operations writes `type AddRequest = NoAdd;`, which no request can be. With the
    /// `utoipa` feature of `runkon-http`, it needs a schema too.
    type AddRequest: DeserializeOwned;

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

    /// The item to add for `request`, with its payload, its phase plan and, usually, a
    /// unique key, so that adding the same work twice finds the item already queued. A
    /// refusal adds nothing, also when it is one of several requests.
    ///
    /// The default refuses with `not_allowed`: a host that adds items writes this.
    fn new_item(&self, request: Self::AddRequest) -> Result<NewItem<P>, Refusal> {
        let _ = request;
        Err(Refusal::new(
            RefusalCode::NotAllowed,
            "this host doesn't add items through these operations",
        ))
    }

    /// Whether a person may do `action` to `item`, for the host's own reasons: don't remove
    /// an item while its pull request is open, say. Asked after runkon's own checks passed,
    /// on each try of an operation that tries again, with the item as that try read it.
    ///
    /// It can only add a refusal: runkon's checks run whatever this answers. The default
    /// allows everything. To edit the item as well, write [`change`](Self::change).
    fn may(&self, item: &QueueItem<P>, action: &ItemAction) -> Result<(), Refusal> {
        let _ = (item, action);
        Ok(())
    }

    /// The host's own edit of an item that a person changes with `action`, stored in the same
    /// fenced write as runkon's change: a runner that reads the item sees both or neither.
    /// `before` is the item as read, and `after` the item with runkon's change, which this
    /// edits.
    ///
    /// **Which operations call it:** those a person makes on one item,
    /// [`retry`](crate::QueueOps::retry), [`set_after`](crate::QueueOps::set_after),
    /// [`release_after`](crate::QueueOps::release_after),
    /// [`mark_being_fixed`](crate::QueueOps::mark_being_fixed) and
    /// [`clear_being_fixed`](crate::QueueOps::clear_being_fixed), and so
    /// [`RunOps::resume`](crate::RunOps::resume) of a queued run, which retries it. Not
    /// [`add`](crate::QueueOps::add) (the host makes the item in [`new_item`](Self::new_item)),
    /// [`move_items`](crate::QueueOps::move_items) (it changes the order, not an item),
    /// [`remove`](crate::QueueOps::remove), nor the host's own
    /// [`set_base_conflict`](crate::QueueOps::set_base_conflict) and
    /// [`clear_base_conflict`](crate::QueueOps::clear_base_conflict).
    ///
    /// **When:** after runkon's checks and change, and after [`may`](Self::may) allowed
    /// `action`, before the item is stored. When runkon changes nothing, as a clear with no
    /// mark to clear, it isn't called and nothing is written.
    ///
    /// **What it may change:** the payload, and the phase, park, `after` hold and marks
    /// through `QueueItem`'s own public transitions
    /// ([`set_base_conflict`](QueueItem::set_base_conflict), say). The item's
    /// [`id`](QueueItem::id), [`revision`](QueueItem::revision),
    /// [`created_at`](QueueItem::created_at) and [`claim`](QueueItem::claim) (with
    /// [`claim_generation`](QueueItem::claim_generation)) must stay as they are: if one
    /// changes, the operation fails with [`OpError::Failed`] and nothing is stored.
    ///
    /// **Errors** refuse the change, and nothing is stored: [`OpError::Refused`] for a
    /// refusal, which the caller gets as it is, any other error for a failure of the host's
    /// own, such as a read of its database.
    ///
    /// **It runs again** on each try: when another process wrote the item in between, the
    /// operation reads it again, checks it again, asks `may` again and calls this again,
    /// with the item as that try read it. So it must have no side effects: no writes
    /// elsewhere, no calls to the network.
    ///
    /// The default changes nothing.
    fn change(
        &self,
        action: &ItemAction,
        before: &QueueItem<P>,
        after: &mut QueueItem<P>,
    ) -> Result<(), OpError> {
        let _ = (action, before, after);
        Ok(())
    }
}

/// What a person asks to do to one item, for [`OpsHost::may`] and [`OpsHost::change`]. A
/// release may add actions, so a host decides about one it doesn't know.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ItemAction {
    /// Move it in the queue.
    Move,
    /// Remove it from the queue.
    Remove,
    /// Retry it, parked, with `option`.
    Retry {
        /// The option chosen, or the recommended one when the caller chose none.
        option: RetryOption,
    },
    /// Hold it until `other` is done.
    SetAfter {
        /// The item it waits for.
        other: ItemId,
        /// For a parked item, the retry option: applied once `other` is done, or now when
        /// the hold names a `phase`. `None` for an item that isn't parked, which carries on
        /// where it is.
        then: Option<RetryOption>,
        /// The phase the hold keeps back, or `None` for whichever phase it starts next.
        phase: Option<PhaseName>,
        /// Whether an `other` that is already done is accepted.
        accept_done: bool,
    },
    /// Release it from its `after` hold now.
    ReleaseAfter,
    /// Mark it, parked, as being fixed, as asked.
    MarkBeingFixed {
        /// Who is fixing it, as [`mark_being_fixed`](crate::QueueOps::mark_being_fixed) got
        /// it: an HTTP layer's authorized caller.
        by: Option<String>,
        /// What is being done.
        note: String,
        /// When the mark runs out.
        until: DateTime<Utc>,
    },
    /// Clear its being-fixed mark.
    ClearBeingFixed,
}

/// The [`AddRequest`](OpsHost::AddRequest) of a host that adds no items through the
/// operations: no value has this type, so no request reads as one and none is added.
/// `POST /queue` in `runkon-http` refuses every item with `invalid_request`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum NoAdd {}

/// Written by hand: the derive takes no empty enum. An empty `enum` matches no value.
#[cfg(feature = "utoipa")]
impl utoipa::PartialSchema for NoAdd {
    fn schema() -> utoipa::openapi::RefOr<utoipa::openapi::schema::Schema> {
        use utoipa::openapi::schema::{ObjectBuilder, SchemaType};

        ObjectBuilder::new()
            .schema_type(SchemaType::AnyValue)
            .description(Some("This host adds no items here, so no value is valid."))
            .enum_values(Some(Vec::<serde_json::Value>::new()))
            .into()
    }
}

#[cfg(feature = "utoipa")]
impl utoipa::ToSchema for NoAdd {
    fn name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("NoAdd")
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
