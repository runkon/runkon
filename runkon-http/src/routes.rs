//! The table of routes, and the handler of each. A route in the table gets every check, a
//! place in the OpenAPI description, and the tests below.

use std::future::Future;
use std::pin::Pin;

use axum::response::Response;
use axum::routing::MethodFilter;
#[cfg(feature = "utoipa")]
use runkon_ops::{
    CapacityReset, CapacitySet, Changes, HoldsDropped, Moved, Paused, RefusalCode, Resumed,
    StopAsked, StopCancelled,
};
use runkon_ops::{
    ItemFilter, MarkBeingFixed, MoveItems, PauseRequest, PoolView, RemoveItems, RetryItem,
    SetAfter, SetCapacity,
};
use runkon_queue::Placement;
use serde::{Deserialize, Serialize};

use crate::auth::Operation;
use crate::dispatch::Call;
use crate::error::ApiError;
#[cfg(feature = "utoipa")]
use crate::openapi::{Body, Docs, QueryDocs, SchemaOf, Success};

pub(crate) struct Route {
    pub(crate) operation: Operation,
    pub(crate) method: Verb,
    pub(crate) path: &'static str,
    pub(crate) handler: fn(Call) -> Handling,
    /// Whether it is mounted only when the operations have a queue.
    pub(crate) needs_queue: bool,
    #[cfg(feature = "utoipa")]
    pub(crate) docs: Docs,
}

pub(crate) type Handling = Pin<Box<dyn Future<Output = Result<Response, ApiError>> + Send>>;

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
        needs_queue: false,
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
        needs_queue: false,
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
        needs_queue: false,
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
            ],
            query: &[],
        },
    },
    Route {
        operation: Operation::ResetPoolCapacity,
        method: Verb::Delete,
        path: "/pools/{pool}/capacity",
        handler: reset_pool_capacity,
        needs_queue: false,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Clear the size set on a pool or pattern, so its default applies again",
            request: None,
            success: Success::Json(SchemaOf::of::<CapacityReset>()),
            refusals: &[RefusalCode::InvalidPoolId, RefusalCode::UnknownPool],
            query: &[],
        },
    },
    Route {
        operation: Operation::WatchEvents,
        method: Verb::Get,
        path: "/events",
        handler: watch_events,
        needs_queue: false,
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
        needs_queue: true,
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
        needs_queue: true,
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
        needs_queue: true,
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
        needs_queue: true,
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
        needs_queue: true,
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
        needs_queue: true,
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
        needs_queue: true,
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
        needs_queue: true,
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
        needs_queue: true,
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
        needs_queue: true,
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
        needs_queue: true,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Pause the runner: nothing new starts but what the pause allows",
            request: Some(Body::Json(SchemaOf::of::<PauseRequest>())),
            success: Success::Json(SchemaOf::of::<Paused>()),
            refusals: &[RefusalCode::InvalidPause],
            query: &[],
        },
    },
    Route {
        operation: Operation::ResumeQueue,
        method: Verb::Delete,
        path: "/queue/pause",
        handler: resume_queue,
        needs_queue: true,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Clear the pause",
            request: None,
            success: Success::Json(SchemaOf::of::<Resumed>()),
            refusals: &[],
            query: &[],
        },
    },
    Route {
        operation: Operation::StopRunner,
        method: Verb::Post,
        path: "/queue/runner/stop",
        handler: stop_runner,
        needs_queue: true,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Ask the live runner to stop at its next poll; runs go on",
            request: None,
            success: Success::Json(SchemaOf::of::<StopAsked>()),
            refusals: &[],
            query: &[],
        },
    },
    Route {
        operation: Operation::CancelStop,
        method: Verb::Post,
        path: "/queue/runner/cancel-stop",
        handler: cancel_stop,
        needs_queue: true,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Withdraw a stop the runner wasn't told of yet",
            request: None,
            success: Success::Json(SchemaOf::of::<StopCancelled>()),
            refusals: &[RefusalCode::StopAlreadyDelivered],
            query: &[],
        },
    },
    Route {
        operation: Operation::DropHolds,
        method: Verb::Post,
        path: "/queue/runner/drop-holds",
        handler: drop_holds,
        needs_queue: true,
        #[cfg(feature = "utoipa")]
        docs: Docs {
            summary: "Ask the live runner to drop its holds on pools and ask the host again",
            request: None,
            success: Success::Json(SchemaOf::of::<HoldsDropped>()),
            refusals: &[],
            query: &[],
        },
    },
];

/// The routes of a router: all of them, or only the reads; and those of the queue only when
/// there is one.
pub(crate) fn mounted(with_changes: bool, has_queue: bool) -> impl Iterator<Item = &'static Route> {
    ROUTES
        .iter()
        .filter(move |route| with_changes || route.operation.is_read())
        .filter(move |route| has_queue || !route.needs_queue)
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
        let SetAfter { other, option } = call.json().await?;
        let item = call.item();
        call.run(move |ops, now| ops.queue()?.set_after(&item, &other, option, now))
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

/// These walk the table, so a new route is covered as it is added.
#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use axum::body::{to_bytes, Body};
    use axum::http::request::{Builder, Parts};
    use axum::http::{Request, StatusCode};
    use axum::Router;
    use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
    use runkon_ops::{ItemText, NoAdd, OpsHost, PoolOps, QueueOps};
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

    /// The pools and a queue, so every route is mounted.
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
        Ops::from(PoolOps::new(pools)).with_queue(QueueOps::new(stores, phases, Host))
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
                    assert!(["pool}", "item}"].contains(&name), "{}", route.path);
                }
            }
            assert_eq!(
                route.path.starts_with("/queue"),
                route.needs_queue,
                "{}",
                route.path
            );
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
