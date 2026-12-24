//! The table of routes, and the handler of each. A route in the table gets every check, a
//! place in the OpenAPI description, and the tests below.

use std::future::Future;
use std::pin::Pin;

use axum::response::Response;
use axum::routing::MethodFilter;
use runkon_ops::{
    AnswerGate, CancelRun, ItemFilter, MarkBeingFixed, MoveItems, PauseRequest, PauseRun, PoolView,
    RemoveItems, ResumeRun, RetryItem, RunQuery, SetAfter, SetCapacity,
};
#[cfg(feature = "utoipa")]
use runkon_ops::{
    Cancelled, CapacityReset, CapacitySet, Changes, GateAnswered, GateView, HoldsDropped, Moved,
    Paused, RefusalCode, Resumed, RunDetail, RunPage, RunPaused, StopAsked, StopCancelled,
};
use runkon_queue::Placement;
use serde::{Deserialize, Serialize};

use crate::auth::Operation;
use crate::dispatch::Call;
use crate::error::{ApiCode, ApiError};
#[cfg(feature = "utoipa")]
use crate::openapi::{Body, Docs, QueryDocs, SchemaOf, Success};

pub(crate) struct Route {
    pub(crate) operation: Operation,
    pub(crate) method: Verb,
    pub(crate) path: &'static str,
    pub(crate) handler: fn(Call) -> Handling,
    /// What the operations must have for it to be mounted.
    pub(crate) requires: Requires,
    #[cfg(feature = "utoipa")]
    pub(crate) docs: Docs,
}

pub(crate) type Handling = Pin<Box<dyn Future<Output = Result<Response, ApiError>> + Send>>;

/// What the operations must have for a route to be mounted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Requires {
    /// Nothing more than they all have.
    Nothing,
    /// A queue.
    Queue,
    /// Runs.
    Runs,
}

/// The methods routes use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Verb {
    Get,
    Post,
    Put,
    Delete,
}

impl Verb {
    pub(crate) fn filter(self) -> MethodFilter {
        match self {
            Self::Get => MethodFilter::GET,
            Self::Post => MethodFilter::POST,
            Self::Put => MethodFilter::PUT,
            Self::Delete => MethodFilter::DELETE,
        }
    }
}

static ROUTES: &[Route] = &[
    Route {
        operation: Operation::ListPools,
        method: Verb::Get,
        path: "/pools",
        handler: list_pools,
        requires: Requires::Nothing,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Every pool in use, and every configured key and pattern",
            request: None,
            success: Success::Json(SchemaOf::of::<PoolList>()),
            refusals: &[],
            query: &[],
        },
    },
    Route {
        operation: Operation::GetPool,
        method: Verb::Get,
        path: "/pools/{pool}",
        handler: get_pool,
        requires: Requires::Nothing,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "One pool or pattern",
            request: None,
            success: Success::Json(SchemaOf::of::<PoolView>()),
            refusals: &[RefusalCode::InvalidPoolId, RefusalCode::UnknownPool],
            query: &[],
        },
    },
    Route {
        operation: Operation::SetPoolCapacity,
        method: Verb::Put,
        path: "/pools/{pool}/capacity",
        handler: set_pool_capacity,
        requires: Requires::Nothing,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Set the size of a pool or pattern, for good or until a time",
            request: Some(Body::Json(SchemaOf::of::<SetCapacity>())),
            success: Success::Json(SchemaOf::of::<CapacitySet>()),
            refusals: &[
                RefusalCode::InvalidPoolId,
                RefusalCode::CapacityTooLarge,
                RefusalCode::UnknownPool,
                RefusalCode::InvalidUntil,
                RefusalCode::PoolUnlimited,
            ],
            query: &[],
        },
    },
    Route {
        operation: Operation::ResetPoolCapacity,
        method: Verb::Delete,
        path: "/pools/{pool}/capacity",
        handler: reset_pool_capacity,
        requires: Requires::Nothing,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Clear the size set on a pool or pattern, so its default applies again",
            request: None,
            success: Success::Json(SchemaOf::of::<CapacityReset>()),
            refusals: &[
                RefusalCode::InvalidPoolId,
                RefusalCode::UnknownPool,
                RefusalCode::PoolUnlimited,
            ],
            query: &[],
        },
    },
    Route {
        operation: Operation::WatchEvents,
        method: Verb::Get,
        path: "/events",
        handler: watch_events,
        requires: Requires::Nothing,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Live updates: what changed, as it changes",
            request: None,
            success: Success::Events(SchemaOf::of::<Changes>()),
            refusals: &[],
            query: &[],
        },
    },
    Route {
        operation: Operation::ListQueue,
        method: Verb::Get,
        path: "/queue",
        handler: list_queue,
        requires: Requires::Queue,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "The runner, and the queue's items with what each waits for",
            request: None,
            success: Success::QueueView,
            refusals: &[],
            query: &[QueryDocs {
                name: "items",
                description: "`open` for the items that aren't done, the default, or `all`",
                values: &["open", "all"],
                default: "open",
            }],
        },
    },
    Route {
        operation: Operation::GetItem,
        method: Verb::Get,
        path: "/queue/{item}",
        handler: get_item,
        requires: Requires::Queue,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "One queue item, open or done, with what it waits for",
            request: None,
            success: Success::ItemView,
            refusals: &[RefusalCode::InvalidItemId, RefusalCode::ItemNotFound],
            query: &[],
        },
    },
    Route {
        operation: Operation::AddItems,
        method: Verb::Post,
        path: "/queue",
        handler: add_items,
        requires: Requires::Queue,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Add items, made by the host from its own requests, as one block",
            request: Some(Body::AddItems),
            success: Success::Added,
            refusals: &[
                RefusalCode::InvalidRequest,
                RefusalCode::NotAllowed,
                RefusalCode::AnchorNotFound,
                RefusalCode::InvalidPlacement,
            ],
            query: &[],
        },
    },
    Route {
        operation: Operation::MoveItems,
        method: Verb::Post,
        path: "/queue/move",
        handler: move_items,
        requires: Requires::Queue,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Move items as one block, in the order given",
            request: Some(Body::Json(SchemaOf::of::<MoveItems>())),
            success: Success::Json(SchemaOf::of::<Moved>()),
            refusals: &[
                RefusalCode::InvalidItemId,
                RefusalCode::ItemNotFound,
                RefusalCode::NotAllowed,
                RefusalCode::AnchorNotFound,
                RefusalCode::InvalidPlacement,
            ],
            query: &[],
        },
    },
    Route {
        operation: Operation::RemoveItems,
        method: Verb::Post,
        path: "/queue/remove",
        handler: remove_items,
        requires: Requires::Queue,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Remove items, all or none; not one whose run hasn't ended",
            request: Some(Body::Json(SchemaOf::of::<RemoveItems>())),
            success: Success::Removed,
            refusals: &[
                RefusalCode::InvalidItemId,
                RefusalCode::ItemNotFound,
                RefusalCode::ItemInFlight,
                RefusalCode::NotAllowed,
                RefusalCode::ChangedMeanwhile,
            ],
            query: &[],
        },
    },
    Route {
        operation: Operation::RetryItem,
        method: Verb::Post,
        path: "/queue/{item}/retry",
        handler: retry_item,
        requires: Requires::Queue,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Retry a parked item, with an option its park offers or the recommended one",
            request: Some(Body::Json(SchemaOf::of::<RetryItem>())),
            success: Success::ItemChanged,
            refusals: &[
                RefusalCode::InvalidItemId,
                RefusalCode::ItemNotFound,
                RefusalCode::ItemNotParked,
                RefusalCode::OptionNotOffered,
                RefusalCode::NotAllowed,
                RefusalCode::ChangedMeanwhile,
            ],
            query: &[],
        },
    },
    Route {
        operation: Operation::SetAfter,
        method: Verb::Post,
        path: "/queue/{item}/after",
        handler: set_after,
        requires: Requires::Queue,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Hold an item until another is done; a parked one is retried then",
            request: Some(Body::Json(SchemaOf::of::<SetAfter>())),
            success: Success::ItemChanged,
            refusals: &[
                RefusalCode::InvalidItemId,
                RefusalCode::ItemNotFound,
                RefusalCode::ItemDone,
                RefusalCode::InvalidAfter,
                RefusalCode::ItemNotParked,
                RefusalCode::OptionNotOffered,
                RefusalCode::NotAllowed,
                RefusalCode::ChangedMeanwhile,
            ],
            query: &[],
        },
    },
    Route {
        operation: Operation::ReleaseAfter,
        method: Verb::Delete,
        path: "/queue/{item}/after",
        handler: release_after,
        requires: Requires::Queue,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Release an item from its hold on another now",
            request: None,
            success: Success::ItemChanged,
            refusals: &[
                RefusalCode::InvalidItemId,
                RefusalCode::ItemNotFound,
                RefusalCode::ItemParked,
                RefusalCode::ItemDone,
                RefusalCode::NoAfterHold,
                RefusalCode::NotAllowed,
                RefusalCode::ChangedMeanwhile,
            ],
            query: &[],
        },
    },
    Route {
        operation: Operation::MarkBeingFixed,
        method: Verb::Post,
        path: "/queue/{item}/fixing",
        handler: mark_being_fixed,
        requires: Requires::Queue,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Mark a parked item as being fixed by the caller, until a time",
            request: Some(Body::Json(SchemaOf::of::<MarkBeingFixed>())),
            success: Success::ItemChanged,
            refusals: &[
                RefusalCode::InvalidItemId,
                RefusalCode::ItemNotFound,
                RefusalCode::ItemNotParked,
                RefusalCode::InvalidUntil,
                RefusalCode::NotAllowed,
                RefusalCode::ChangedMeanwhile,
            ],
            query: &[],
        },
    },
    Route {
        operation: Operation::ClearBeingFixed,
        method: Verb::Delete,
        path: "/queue/{item}/fixing",
        handler: clear_being_fixed,
        requires: Requires::Queue,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Clear a parked item's being-fixed mark",
            request: None,
            success: Success::BeingFixedCleared,
            refusals: &[
                RefusalCode::InvalidItemId,
                RefusalCode::ItemNotFound,
                RefusalCode::ItemNotParked,
                RefusalCode::NotAllowed,
                RefusalCode::ChangedMeanwhile,
            ],
            query: &[],
        },
    },
    Route {
        operation: Operation::PauseQueue,
        method: Verb::Put,
        path: "/queue/pause",
        handler: pause_queue,
        requires: Requires::Queue,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Pause the runner: nothing new starts but what the pause allows",
            request: Some(Body::Json(SchemaOf::of::<PauseRequest>())),
            success: Success::Json(SchemaOf::of::<Paused>()),
            refusals: &[RefusalCode::InvalidPause, RefusalCode::NotAllowed],
            query: &[],
        },
    },
    Route {
        operation: Operation::ResumeQueue,
        method: Verb::Delete,
        path: "/queue/pause",
        handler: resume_queue,
        requires: Requires::Queue,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Clear the pause",
            request: None,
            success: Success::Json(SchemaOf::of::<Resumed>()),
            refusals: &[RefusalCode::NotAllowed],
            query: &[],
        },
    },
    Route {
        operation: Operation::StopRunner,
        method: Verb::Post,
        path: "/queue/runner/stop",
        handler: stop_runner,
        requires: Requires::Queue,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Ask the live runner to stop at its next poll; runs go on",
            request: None,
            success: Success::Json(SchemaOf::of::<StopAsked>()),
            refusals: &[RefusalCode::NotAllowed],
            query: &[],
        },
    },
    Route {
        operation: Operation::CancelStop,
        method: Verb::Post,
        path: "/queue/runner/cancel-stop",
        handler: cancel_stop,
        requires: Requires::Queue,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Withdraw a stop the runner wasn't told of yet",
            request: None,
            success: Success::Json(SchemaOf::of::<StopCancelled>()),
            refusals: &[RefusalCode::StopAlreadyDelivered, RefusalCode::NotAllowed],
            query: &[],
        },
    },
    Route {
        operation: Operation::DropHolds,
        method: Verb::Post,
        path: "/queue/runner/drop-holds",
        handler: drop_holds,
        requires: Requires::Queue,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Ask the live runner to drop its holds on pools and ask the host again",
            request: None,
            success: Success::Json(SchemaOf::of::<HoldsDropped>()),
            refusals: &[RefusalCode::NotAllowed],
            query: &[],
        },
    },
    Route {
        operation: Operation::ListRuns,
        method: Verb::Get,
        path: "/runs",
        handler: list_runs,
        requires: Requires::Runs,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "A page of workflow runs, newest first",
            request: None,
            success: Success::Json(SchemaOf::of::<RunPage>()),
            refusals: &[RefusalCode::InvalidCursor, RefusalCode::InvalidLimit],
            query: &[
                QueryDocs {
                    name: "status",
                    description: "Only runs with one of these statuses, repeated or \
                        comma-separated: `pending`, `running`, `waiting`, `needs_resume`, \
                        `cancelling`, `completed`, `failed`, `cancelled`, `stopped`. Any \
                        status by default",
                    values: &[],
                    default: "",
                },
                QueryDocs {
                    name: "workflow",
                    description: "Only runs of the workflow with this name",
                    values: &[],
                    default: "",
                },
                QueryDocs {
                    name: "roots",
                    description: "`true` for only the runs no other run started",
                    values: &["true", "false"],
                    default: "false",
                },
                QueryDocs {
                    name: "after",
                    description: "The cursor: `next` of the page before",
                    values: &[],
                    default: "",
                },
                QueryDocs {
                    name: "limit",
                    description: "How many runs at most, between 1 and 500",
                    values: &[],
                    default: "50",
                },
            ],
        },
    },
    Route {
        operation: Operation::GetRun,
        method: Verb::Get,
        path: "/runs/{run}",
        handler: get_run,
        requires: Requires::Runs,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "One run, with its steps and the runs it started",
            request: None,
            success: Success::Json(SchemaOf::of::<RunDetail>()),
            refusals: &[RefusalCode::RunNotFound],
            query: &[],
        },
    },
    Route {
        operation: Operation::CancelRun,
        method: Verb::Post,
        path: "/runs/{run}/cancel",
        handler: cancel_run,
        requires: Requires::Runs,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Cancel a run and the runs under it, or a failed or stopped run the host \
                      plans to resume",
            request: Some(Body::Json(SchemaOf::of::<CancelRun>())),
            success: Success::Json(SchemaOf::of::<Cancelled>()),
            refusals: &[
                RefusalCode::RunNotFound,
                RefusalCode::RunEnded,
                RefusalCode::ChangedMeanwhile,
            ],
            query: &[],
        },
    },
    Route {
        operation: Operation::ResumeRun,
        method: Verb::Post,
        path: "/runs/{run}/resume",
        handler: resume_run,
        requires: Requires::Runs,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Resume a run: a queued one through a retry of its parked item, any other \
                through the host",
            request: Some(Body::Json(SchemaOf::of::<ResumeRun>())),
            success: Success::RunResumed,
            refusals: &[
                RefusalCode::RunNotQueued,
                RefusalCode::RunNotFound,
                RefusalCode::InvalidRequest,
                RefusalCode::RunNotResumable,
                RefusalCode::RunEnded,
                RefusalCode::RunHeld,
                RefusalCode::StepNotFound,
                RefusalCode::ChangedMeanwhile,
                RefusalCode::NotAllowed,
            ],
            query: &[],
        },
    },
    Route {
        operation: Operation::PauseRun,
        method: Verb::Post,
        path: "/runs/{run}/pause",
        handler: pause_run,
        requires: Requires::Runs,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Pause a run's tree at its next step, as the caller",
            request: Some(Body::Json(SchemaOf::of::<PauseRun>())),
            success: Success::Json(SchemaOf::of::<RunPaused>()),
            refusals: &[
                RefusalCode::RunNotFound,
                RefusalCode::RunEnded,
                RefusalCode::RunCancelling,
            ],
            query: &[],
        },
    },
    Route {
        operation: Operation::GetGate,
        method: Verb::Get,
        path: "/runs/{run}/gates/{step}",
        handler: get_gate,
        requires: Requires::Runs,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "A gate that waits: its prompt, options and earlier answers",
            request: None,
            success: Success::Json(SchemaOf::of::<GateView>()),
            refusals: &[
                RefusalCode::StepIdMissing,
                RefusalCode::RunNotFound,
                RefusalCode::GateNotFound,
                RefusalCode::GateNotWaiting,
            ],
            query: &[],
        },
    },
    Route {
        operation: Operation::AnswerGate,
        method: Verb::Post,
        path: "/runs/{run}/gates/{step}",
        handler: answer_gate,
        requires: Requires::Runs,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Approve or reject a gate, as the caller",
            request: Some(Body::Json(SchemaOf::of::<AnswerGate>())),
            success: Success::Json(SchemaOf::of::<GateAnswered>()),
            refusals: &[
                RefusalCode::StepIdMissing,
                RefusalCode::RunNotFound,
                RefusalCode::UnknownSelection,
                RefusalCode::GateOfOtherRun,
                RefusalCode::GateNotForPerson,
                RefusalCode::GateNotFound,
                RefusalCode::GateNotWaiting,
            ],
            query: &[],
        },
    },
    Route {
        operation: Operation::NeedsPerson,
        method: Verb::Get,
        path: "/needs-person",
        handler: needs_person,
        requires: Requires::Runs,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "The gates and parked items a person must act on, oldest first",
            request: None,
            success: Success::NeedsPerson,
            refusals: &[],
            query: &[],
        },
    },
];

/// The routes of a router: all of them, or only the reads; and those of the queue and of the
/// runs only when there are some.
pub(crate) fn mounted(
    with_changes: bool,
    has_queue: bool,
    has_runs: bool,
) -> impl Iterator<Item = &'static Route> {
    ROUTES
        .iter()
        .filter(move |route| with_changes || route.operation.is_read())
        .filter(move |route| match route.requires {
            Requires::Nothing => true,
            Requires::Queue => has_queue,
            Requires::Runs => has_runs,
        })
}

/// The body of `GET /pools`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct PoolList {
    /// Every pool in use, and every key and pattern with a size, each once, ordered by key.
    pub pools: Vec<PoolView>,
}

fn list_pools(call: Call) -> Handling {
    Box::pin(call.run(|ops, now| {
        Ok(PoolList {
            pools: ops.pools.list(now)?,
        })
    }))
}

fn get_pool(call: Call) -> Handling {
    let pool = call.pool();
    Box::pin(call.run(move |ops, now| ops.pools.get(&pool, now)))
}

fn set_pool_capacity(mut call: Call) -> Handling {
    Box::pin(async move {
        let request: SetCapacity = call.json().await?;
        let pool = call.pool();
        call.run(move |ops, now| ops.pools.set_capacity(&pool, &request, now))
            .await
    })
}

fn reset_pool_capacity(call: Call) -> Handling {
    let pool = call.pool();
    Box::pin(call.run(move |ops, now| ops.pools.reset_capacity(&pool, now)))
}

fn watch_events(call: Call) -> Handling {
    Box::pin(std::future::ready(Ok(call.events())))
}

/// The query of `GET /queue`.
#[derive(Debug, Default, Deserialize)]
struct QueueQuery {
    #[serde(default)]
    items: ItemFilter,
}

fn list_queue(call: Call) -> Handling {
    Box::pin(async move {
        let QueueQuery { items } = call.query()?;
        call.run(move |ops, now| ops.queue()?.list(items, now))
            .await
    })
}

fn get_item(call: Call) -> Handling {
    let item = call.item();
    Box::pin(call.run(move |ops, now| ops.queue()?.get(&item, now)))
}

/// The body of `POST /queue`.
///
/// Unknown fields are refused, as for every body.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AddItems {
    /// The host's add requests, each the JSON of its
    /// [`AddRequest`](runkon_ops::OpsHost::AddRequest). One that isn't is `invalid_request`,
    /// and nothing is added.
    pub items: Vec<serde_json::Value>,
    /// Where the items go, as one block in the order given. By default behind every item.
    #[serde(default = "behind_every_item")]
    pub place: Placement,
}

fn behind_every_item() -> Placement {
    Placement::Last
}

fn add_items(mut call: Call) -> Handling {
    Box::pin(async move {
        let AddItems { items, place } = call.json().await?;
        call.run(move |ops, now| ops.queue()?.add(items, place, now))
            .await
    })
}

fn move_items(mut call: Call) -> Handling {
    Box::pin(async move {
        let MoveItems { items, place } = call.json().await?;
        call.run(move |ops, now| ops.queue()?.move_items(&items, place, now))
            .await
    })
}

fn remove_items(mut call: Call) -> Handling {
    Box::pin(async move {
        let RemoveItems { items } = call.json().await?;
        call.run(move |ops, now| ops.queue()?.remove(&items, now))
            .await
    })
}

fn retry_item(mut call: Call) -> Handling {
    Box::pin(async move {
        let RetryItem { option } = call.json().await?;
        let item = call.item();
        call.run(move |ops, now| ops.queue()?.retry(&item, option, now))
            .await
    })
}

fn set_after(mut call: Call) -> Handling {
    Box::pin(async move {
        let request: SetAfter = call.json().await?;
        let item = call.item();
        call.run(move |ops, now| ops.queue()?.set_after(&item, &request, now))
            .await
    })
}

fn release_after(call: Call) -> Handling {
    let item = call.item();
    Box::pin(call.run(move |ops, now| ops.queue()?.release_after(&item, now)))
}

fn mark_being_fixed(mut call: Call) -> Handling {
    Box::pin(async move {
        let request: MarkBeingFixed = call.json().await?;
        let item = call.item();
        // Who is fixing it is the caller the authorizer named, never a name in the body.
        let by = call.actor();
        call.run(move |ops, now| ops.queue()?.mark_being_fixed(&item, &request, by, now))
            .await
    })
}

fn clear_being_fixed(call: Call) -> Handling {
    let item = call.item();
    Box::pin(call.run(move |ops, now| ops.queue()?.clear_being_fixed(&item, now)))
}

fn pause_queue(mut call: Call) -> Handling {
    Box::pin(async move {
        let request: PauseRequest = call.json().await?;
        call.run(move |ops, now| ops.queue()?.pause(&request, now))
            .await
    })
}

fn resume_queue(call: Call) -> Handling {
    Box::pin(call.run(|ops, now| ops.queue()?.resume(now)))
}

fn stop_runner(call: Call) -> Handling {
    Box::pin(call.run(|ops, now| ops.queue()?.stop_runner(now)))
}

fn cancel_stop(call: Call) -> Handling {
    Box::pin(call.run(|ops, now| ops.queue()?.cancel_stop(now)))
}

fn drop_holds(call: Call) -> Handling {
    Box::pin(call.run(|ops, now| ops.queue()?.drop_holds(now)))
}

/// `GET /runs`'s query as [`RunQuery`]: `status` repeated or comma-separated, `workflow`,
/// `roots`, `after` and `limit`. A name it doesn't know is ignored.
fn run_query(pairs: Vec<(String, String)>) -> Result<RunQuery, ApiError> {
    let mut statuses = Vec::new();
    let mut fields = serde_json::Map::new();
    for (name, value) in pairs {
        match name.as_str() {
            "status" => statuses.extend(
                value
                    .split(',')
                    .map(str::trim)
                    .filter(|status| !status.is_empty())
                    .map(|status| serde_json::Value::String(status.to_string())),
            ),
            "workflow" | "after" => {
                fields.insert(name, serde_json::Value::String(value));
            }
            "roots" => {
                let roots = match value.as_str() {
                    "true" => true,
                    "false" => false,
                    _ => return Err(ApiError::invalid_query("`roots` is `true` or `false`")),
                };
                fields.insert("roots_only".into(), roots.into());
            }
            "limit" => {
                let limit: u64 = value
                    .parse()
                    .map_err(|_| ApiError::invalid_query("`limit` is a whole number"))?;
                fields.insert(name, limit.into());
            }
            _ => {}
        }
    }
    fields.insert("statuses".into(), statuses.into());
    serde_json::from_value(fields.into())
        .map_err(|error| ApiError::invalid_query(format!("the query has a wrong value: {error}")))
}

fn list_runs(call: Call) -> Handling {
    Box::pin(async move {
        let query = run_query(call.query()?)?;
        call.run(move |ops, now| ops.runs()?.list(&query, now))
            .await
    })
}

fn get_run(call: Call) -> Handling {
    let run = call.run_id();
    Box::pin(call.run(move |ops, now| ops.runs()?.get(&run, now)))
}

fn cancel_run(mut call: Call) -> Handling {
    Box::pin(async move {
        let CancelRun { reason } = call.json().await?;
        let run = call.run_id();
        call.run(move |ops, now| ops.runs()?.cancel(&run, &reason, now))
            .await
    })
}

fn resume_run(mut call: Call) -> Handling {
    Box::pin(async move {
        let request: ResumeRun = call.json().await?;
        let run = call.run_id();
        call.run(move |ops, now| ops.runs()?.resume(&run, &request, now))
            .await
    })
}

fn pause_run(mut call: Call) -> Handling {
    Box::pin(async move {
        let PauseRun { reason } = call.json().await?;
        let run = call.run_id();
        // Who pauses is the caller the authorizer named, never a name in the body. Only
        // `with_changes` mounts this route, and it always has an authorizer.
        let Some(by) = call.actor() else {
            tracing::error!("runkon-http: a pause came without an actor");
            return Err(ApiError::new(ApiCode::Failed));
        };
        call.run(move |ops, now| ops.runs()?.pause(&run, &by, reason.as_deref(), now))
            .await
    })
}

fn get_gate(call: Call) -> Handling {
    let run = call.run_id();
    let step = call.step();
    Box::pin(call.run(move |ops, _| ops.runs()?.gate(&run, &step)))
}

fn answer_gate(mut call: Call) -> Handling {
    Box::pin(async move {
        let answer: AnswerGate = call.json().await?;
        let run = call.run_id();
        let step = call.step();
        // Who answers is the caller the authorizer named, never a name in the body. Only
        // `with_changes` mounts this route, and it always has an authorizer.
        let Some(by) = call.actor() else {
            tracing::error!("runkon-http: a gate answer came without an actor");
            return Err(ApiError::new(ApiCode::Failed));
        };
        call.run(move |ops, now| ops.runs()?.answer_gate(&run, &step, &answer, &by, now))
            .await
    })
}

fn needs_person(call: Call) -> Handling {
    Box::pin(call.run(|ops, now| ops.runs()?.needs_person(now)))
}

/// These walk the table, so a new route is covered as it is added.
#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use axum::body::{to_bytes, Body};
    use axum::http::request::{Builder, Parts};
    use axum::http::{Request, StatusCode};
    use axum::Router;
    use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
    use runkon_ops::{ItemText, NoAdd, OpsHost, PoolOps, QueueOps, RunOps};
    use runkon_pool::{InMemoryPoolStore, PoolSpec, PoolStore};
    use runkon_queue::{InMemoryQueueStore, PhaseDef, Phases, QueueItem, RunnerStores};
    use serde_json::Value;
    use tower::ServiceExt;

    use super::*;
    use crate::{read_only, with_changes, Action, Actor, Authorizer, Denied, HttpConfig, Ops};

    /// Denies everything, and records what it was asked.
    #[derive(Default)]
    struct DenyAll(Mutex<Vec<Action>>);

    impl Authorizer for DenyAll {
        fn authorize(&self, _: &Parts, action: &Action) -> Result<Actor, Denied> {
            self.0.lock().unwrap().push(action.clone());
            Err(Denied::forbidden("nobody may"))
        }
    }

    /// Shows an item by its JSON.
    struct Host;

    impl OpsHost<Value> for Host {
        type ItemDetail = String;
        type AddRequest = NoAdd;

        fn item(&self, item: &QueueItem<Value>) -> ItemText<String> {
            ItemText::new("an item", item.payload.to_string())
        }
    }

    /// The pools, a queue and runs, so every route is mounted.
    fn ops() -> Ops {
        let store = InMemoryPoolStore::new(vec![PoolSpec::new("agent", 1)]).unwrap();
        let pools: Arc<dyn PoolStore> = Arc::new(store);
        let queue = Arc::new(InMemoryQueueStore::new());
        let stores = RunnerStores {
            queue: queue.clone(),
            runner: queue,
            pools: Arc::clone(&pools),
            runs: Arc::new(InMemoryWorkflowPersistence::new()),
        };
        let phases = Phases::new(vec![PhaseDef::new("run", "build", "agent")]).unwrap();
        let runs = RunOps::new(Arc::clone(&stores.runs), Arc::clone(&pools));
        Ops::from(PoolOps::new(pools))
            .with_queue(QueueOps::new(stores, phases, Host))
            .with_runs(runs)
    }

    /// A request for `route`, with every `{…}` of its path filled in.
    fn request(route: &Route) -> Builder {
        let path: Vec<&str> = route
            .path
            .split('/')
            .map(|part| if part.starts_with('{') { "agent" } else { part })
            .collect();
        let method = match route.method {
            Verb::Get => "GET",
            Verb::Post => "POST",
            Verb::Put => "PUT",
            Verb::Delete => "DELETE",
        };
        Request::builder().method(method).uri(path.join("/"))
    }

    async fn send(router: &Router, request: Builder) -> (StatusCode, String) {
        let request = request.body(Body::empty()).unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let code = serde_json::from_slice::<serde_json::Value>(&body)
            .ok()
            .and_then(|body| body["code"].as_str().map(str::to_string))
            .unwrap_or_default();
        (status, code)
    }

    #[test]
    fn every_path_parameter_is_known() {
        for route in ROUTES {
            for part in route.path.split('/') {
                if let Some(name) = part.strip_prefix('{') {
                    let known = ["pool}", "item}", "run}", "step}"];
                    assert!(known.contains(&name), "{}", route.path);
                }
            }
        }
    }

    #[test]
    fn a_route_is_mounted_only_with_what_it_requires() {
        for (has_queue, has_runs) in [(false, false), (true, false), (false, true), (true, true)] {
            let found: Vec<Operation> = mounted(true, has_queue, has_runs)
                .map(|route| route.operation)
                .collect();
            for route in ROUTES {
                let expected = match route.requires {
                    Requires::Nothing => true,
                    Requires::Queue => has_queue,
                    Requires::Runs => has_runs,
                };
                let name = route.operation;
                assert_eq!(found.contains(&name), expected, "{name}");
            }
        }
    }

    #[test]
    fn the_table_is_consistent() {
        for (at, route) in ROUTES.iter().enumerate() {
            // So a change can't be marked as a read and get into `read_only`.
            let name = route.operation;
            assert_eq!(route.method == Verb::Get, name.is_read(), "{name}");
            let before = &ROUTES[..at];
            assert!(before.iter().all(|other| other.operation != name), "{name}");
        }
        assert!(ROUTES.iter().any(|route| route.operation.is_read()));
        assert!(ROUTES.iter().any(|route| !route.operation.is_read()));
    }

    #[tokio::test]
    async fn every_route_refuses_a_foreign_host() {
        let asked = Arc::new(DenyAll::default());
        let changing = with_changes(ops(), HttpConfig::default(), Arc::clone(&asked));
        let reading = read_only(ops(), HttpConfig::default());
        for route in ROUTES {
            let foreign = || request(route).header("host", "evil.example");
            let refused = (StatusCode::FORBIDDEN, "foreign_host".to_string());
            let name = route.operation;
            assert_eq!(send(&changing, foreign()).await, refused, "{name}");
            if name.is_read() {
                assert_eq!(send(&reading, foreign()).await, refused, "{name}");
            }
        }
        assert!(asked.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn every_changing_route_refuses_a_foreign_origin() {
        let asked = Arc::new(DenyAll::default());
        let router = with_changes(ops(), HttpConfig::default(), Arc::clone(&asked));
        for route in ROUTES.iter().filter(|route| !route.operation.is_read()) {
            for (header, value) in [
                ("origin", "http://evil.example"),
                ("sec-fetch-site", "cross-site"),
            ] {
                let request = request(route)
                    .header("host", "localhost")
                    .header(header, value);
                assert_eq!(
                    send(&router, request).await,
                    (StatusCode::FORBIDDEN, "foreign_origin".to_string()),
                    "{} with {header}",
                    route.operation
                );
            }
        }
        assert!(asked.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn every_route_needs_the_authorizers_yes() {
        let asked = Arc::new(DenyAll::default());
        let router = with_changes(ops(), HttpConfig::default(), Arc::clone(&asked));
        for route in ROUTES {
            let name = route.operation;
            let answer = send(&router, request(route).header("host", "localhost")).await;
            let denied = (StatusCode::FORBIDDEN, "forbidden".to_string());
            assert_eq!(answer, denied, "{name}");

            let mut expected = Action::new(name);
            if route.path.contains("{pool}") {
                expected = expected.with_pool("agent");
            }
            if route.path.contains("{item}") {
                expected = expected.with_item("agent");
            }
            if route.path.contains("{run}") {
                expected = expected.with_run("agent");
            }
            if route.path.contains("{step}") {
                expected = expected.with_step("agent");
            }
            let asked = std::mem::take(&mut *asked.0.lock().unwrap());
            assert_eq!(asked, [expected], "{name}");
        }
    }

    #[tokio::test]
    async fn read_only_has_no_changing_route() {
        let router = read_only(ops(), HttpConfig::default());
        for route in ROUTES.iter().filter(|route| !route.operation.is_read()) {
            let (status, _) = send(&router, request(route).header("host", "localhost")).await;
            assert!(
                [StatusCode::NOT_FOUND, StatusCode::METHOD_NOT_ALLOWED].contains(&status),
                "{}: {status}",
                route.operation
            );
        }
    }
}
