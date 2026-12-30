//! The pool routes, from the request to the answer.

mod common;

use std::convert::Infallible;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use axum::body::Body;
use axum::Router;
use common::{
    disk_error, empty, json_request, ops, ops_and_store, request, send, working_ops, Fixed,
};
use futures_util::stream::poll_fn;
use runkon_http::{
    read_only, with_changes, Action, Actor, Denied, ErrorBody, HttpConfig, Operation, PoolList,
};
use runkon_ops::{CapacityReset, CapacitySet, PoolView};
use serde_json::{json, Value};

const LANE: &str = "/pools/merge:shop~2Fmain";

fn api() -> Router {
    with_changes(working_ops(), HttpConfig::default(), Fixed::yes())
}

/// The routes with `authorizer`, which the test asks about later.
fn api_asking(authorizer: &Arc<Fixed>) -> Router {
    let authorizer = Arc::clone(authorizer);
    with_changes(working_ops(), HttpConfig::default(), authorizer)
}

fn get(path: &str) -> axum::http::Request<Body> {
    empty(request("GET", path))
}

fn keys(pools: &[PoolView]) -> Vec<&str> {
    pools.iter().map(|pool| pool.key.as_str()).collect()
}

fn read<T: serde::de::DeserializeOwned>(body: Value) -> T {
    serde_json::from_value(body).expect("the route's type")
}

#[tokio::test]
async fn the_pools_are_listed() {
    for router in [api(), read_only(working_ops(), HttpConfig::default())] {
        let reply = send(&router, get("/pools")).await;
        assert_eq!(reply.status, 200);
        assert_eq!(reply.headers["content-type"], "application/json");
        let list: PoolList = read(reply.body);
        assert_eq!(
            keys(&list.pools),
            ["agent", "merge:*", "merge:shop/main", "wait:*", "wait:ci"]
        );
        assert_eq!(list.pools[2].holders[0].label, "run r1");
        assert_eq!(list.pools[2].waiters[0].label, "queue_item i2");
        let checks = &list.pools[4];
        assert_eq!(checks.size, runkon_pool::PoolCapacity::External);
        assert_eq!(checks.holders[0].label, "run r3");
    }
}

#[tokio::test]
async fn a_process_holder_is_shown_with_its_kind_and_label() {
    use runkon_pool::{Holder, PoolKey, PoolStore};

    let (ops, store) = ops_and_store(|| Ok(()));
    store
        .acquire(
            &PoolKey::new("agent"),
            &Holder::process("p1", "ui tests"),
            0,
            chrono::Duration::minutes(5),
            chrono::Utc::now(),
        )
        .expect("acquire")
        .expect("a place is free");
    let router = read_only(ops, HttpConfig::default());
    let reply = send(&router, get("/pools/agent")).await;
    assert_eq!(reply.status, 200);
    let holder = &reply.body["holders"][0];
    assert_eq!(
        holder["holder"],
        json!({ "kind": "process", "id": "p1", "label": "ui tests" })
    );
    assert_eq!(holder["label"], "ui tests");
}

#[tokio::test]
async fn a_pool_and_a_pattern_are_found_by_their_ids() {
    let nested = Router::new().nest("/api", api());
    let tenants = Router::new().nest("/t/{tenant}", api());
    for (router, prefix) in [(&api(), ""), (&nested, "/api"), (&tenants, "/t/acme")] {
        for (id, key) in [
            ("merge:shop~2Fmain", "merge:shop/main"),
            ("merge%3Ashop%7E2Fmain", "merge:shop/main"),
            ("merge:*", "merge:*"),
            ("merge%3A%2A", "merge:*"),
        ] {
            let path = format!("{prefix}/pools/{id}");
            let reply = send(router, get(&path)).await;
            assert_eq!(reply.status, 200, "{path}: {}", reply.body);
            let pool: PoolView = read(reply.body);
            assert_eq!(pool.key.as_str(), key, "{path}");

            let body = json!({ "capacity": 2 });
            let set = json_request("PUT", &format!("{path}/capacity"), &body);
            let reply = send(router, set).await;
            assert_eq!(reply.status, 200, "{path}: {}", reply.body);
            let set: CapacitySet = read(reply.body);
            assert_eq!(set.pools[0].key.as_str(), key, "{path}");
        }
    }
}

#[tokio::test]
async fn a_router_with_a_state_can_mount_the_routes() {
    let app: Router = Router::<u8>::new()
        .nest("/api", api().with_state(()))
        .with_state(1);
    assert_eq!(send(&app, get("/api/pools")).await.status, 200);
}

#[tokio::test]
async fn a_size_is_set_and_reset() {
    let router = api();
    let until = chrono::Utc::now() + chrono::Duration::hours(1);
    let body = json!({ "capacity": 2, "until": until });
    let set = json_request("PUT", "/pools/merge:*/capacity", &body);
    let reply = send(&router, set).await;
    assert_eq!(reply.status, 200);
    let set: CapacitySet = read(reply.body);
    assert_eq!(keys(&set.pools), ["merge:*", "merge:shop/main"]);
    assert!(set.pools.iter().all(|pool| pool.size.limit() == Some(2)));
    assert!(set.pools[0].size.live().and_then(|l| l.until).is_some());

    for had_override in [true, false] {
        let reset = empty(request("DELETE", "/pools/merge:*/capacity"));
        let reply = send(&router, reset).await;
        assert_eq!(reply.status, 200);
        let reset: CapacityReset = read(reply.body);
        assert_eq!(reset.had_override, had_override);
        assert!(reset.pools.iter().all(|pool| pool.size.limit() == Some(1)));
    }
}

#[tokio::test]
async fn an_unlimited_pool_has_a_null_capacity_and_no_size_to_set() {
    let router = api();
    let reply = send(&router, get("/pools/wait:ci")).await;
    assert_eq!(reply.status, 200);
    assert_eq!(reply.body["size"], json!({ "kind": "external" }));
    // The deprecated fields keep their values.
    assert_eq!(reply.body["capacity"], Value::Null);
    assert_eq!(reply.body["unlimited"], true);
    assert_eq!(reply.body["external"], true);

    for (method, path) in [
        ("PUT", "/pools/wait:*/capacity"),
        ("PUT", "/pools/wait:ci/capacity"),
        ("DELETE", "/pools/wait:ci/capacity"),
    ] {
        let call = if method == "PUT" {
            json_request(method, path, &json!({ "capacity": 2 }))
        } else {
            empty(request(method, path))
        };
        let reply = send(&router, call).await;
        assert_eq!(reply.body["code"], "pool_unlimited", "{method} {path}");
        assert_eq!(reply.status, 422, "{method} {path}");
    }
}

#[tokio::test]
async fn head_answers_as_get_without_the_body() {
    let reply = send(&api(), empty(request("HEAD", "/pools"))).await;
    assert_eq!(reply.status, 200);
    assert_eq!(reply.body, Value::Null);
}

#[tokio::test]
async fn a_refusal_has_its_status_code_message_and_ids() {
    let router = api();
    let past = json!({ "capacity": 2, "until": "2020-01-01T00:00:00Z" });
    let set = |path: &str, body: Value| json_request("PUT", path, &body);
    for (request, status, code, id) in [
        (get("/pools/merg:*"), 404, "unknown_pool", "merg:*"),
        (get("/pools/a~2"), 422, "invalid_pool_id", "a~2"),
        (
            set("/pools/agent/capacity", json!({ "capacity": 9 })),
            422,
            "capacity_too_large",
            "agent",
        ),
        (
            set("/pools/agent/capacity", past),
            422,
            "invalid_until",
            "agent",
        ),
    ] {
        let reply = send(&router, request).await;
        assert_eq!((reply.status, reply.code()), (status, code));
        assert_eq!(reply.body["ids"], json!([{ "kind": "pool", "id": id }]));
        let error: ErrorBody = read(reply.body);
        assert!(!error.message.is_empty());
    }
}

#[tokio::test]
async fn a_path_that_is_not_text_is_refused_before_the_authorizer() {
    let authorizer = Fixed::yes();
    let router = api_asking(&authorizer);
    let reply = send(&router, get("/pools/a%FFb")).await;
    assert_eq!((reply.status, reply.code()), (422, "invalid_pool_id"));
    assert!(authorizer.take_asked().is_empty());
}

#[tokio::test]
async fn a_body_that_is_not_the_request_is_refused() {
    let path = "/pools/agent/capacity";
    let json = |body: &str| {
        request("PUT", path)
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap()
    };
    let untyped = request("PUT", path)
        .body(Body::from(r#"{"capacity":2}"#))
        .unwrap();
    for (request, status, code) in [
        (json("{"), 400, "malformed_body"),
        (json(""), 400, "malformed_body"),
        (json(&" ".repeat(64 * 1024 + 1)), 413, "body_too_large"),
        (untyped, 415, "unsupported_media_type"),
        (json("{}"), 422, "invalid_body"),
        (json(r#"{"capacity":-1}"#), 422, "invalid_body"),
        // Who acts comes from the authorizer, so a body can't say it.
        (json(r#"{"capacity":2,"actor":"eve"}"#), 422, "invalid_body"),
    ] {
        let reply = send(&api(), request).await;
        assert_eq!((reply.status, reply.code()), (status, code));
    }
}

#[tokio::test]
async fn a_request_without_browser_headers_reaches_the_authorizer() {
    let authorizer = Fixed::yes();
    let router = api_asking(&authorizer);
    let set = json_request(
        "PUT",
        &format!("{LANE}/capacity"),
        &json!({ "capacity": 2 }),
    );
    assert_eq!(send(&router, set).await.status, 200);
    let action = Action::new(Operation::SetPoolCapacity).with_pool("merge:shop~2Fmain");
    assert_eq!(authorizer.take_asked(), [action]);

    assert_eq!(send(&router, get("/pools")).await.status, 200);
    let action = Action::new(Operation::ListPools);
    assert_eq!(authorizer.take_asked(), [action]);
}

#[tokio::test]
async fn the_body_is_read_only_after_the_authorizers_yes() {
    let no = Err(Denied::unauthenticated("log in first"));
    for (answer, status, read) in [(no, 401, false), (Ok(Actor::new("ann")), 400, true)] {
        let router = with_changes(working_ops(), HttpConfig::default(), Fixed::new(answer));
        let polled = Arc::new(AtomicBool::new(false));
        let body = Body::from_stream(poll_fn({
            let polled = Arc::clone(&polled);
            move |_| {
                polled.store(true, Ordering::SeqCst);
                Poll::Ready(None::<Result<String, Infallible>>)
            }
        }));
        let set = request("PUT", "/pools/agent/capacity")
            .header("content-type", "application/json")
            .body(body)
            .unwrap();
        let reply = send(&router, set).await;
        assert_eq!(reply.status, status);
        assert_eq!(polled.load(Ordering::SeqCst), read);
        assert_eq!(reply.headers.contains_key("www-authenticate"), !read);
    }
}

#[tokio::test]
async fn a_failure_does_not_tell_the_caller_why() {
    let broken = ops(|| Err(disk_error()));
    let panicking = ops(|| panic!("at /secret/pools.db"));
    for ops in [broken, panicking] {
        let router = with_changes(ops, HttpConfig::default(), Fixed::yes());
        let reply = send(&router, get("/pools")).await;
        assert_eq!((reply.status, reply.code()), (500, "failed"));
        assert!(!reply.body.to_string().contains("secret"));
    }
}

/// A read of the pools, in a task of its own.
fn start(router: &Router) -> tokio::task::JoinHandle<u16> {
    let router = router.clone();
    tokio::spawn(async move { send(&router, get("/pools")).await.status })
}

#[tokio::test]
async fn no_more_operations_run_at_once_than_the_limit() {
    let (started, mut starts) = tokio::sync::mpsc::unbounded_channel();
    // Each message lets one operation go on. If the test fails, the sender is dropped and
    // they all do.
    let (go_on, wait) = mpsc::channel::<()>();
    let wait = Mutex::new(wait);
    let running = AtomicUsize::new(0);
    let most = Arc::new(AtomicUsize::new(0));
    let ops = ops({
        let most = Arc::clone(&most);
        move || {
            let now = running.fetch_add(1, Ordering::SeqCst) + 1;
            most.fetch_max(now, Ordering::SeqCst);
            let _ = started.send(());
            let _ = wait.lock().unwrap().recv();
            running.fetch_sub(1, Ordering::SeqCst);
            Ok(())
        }
    });
    let two = NonZeroUsize::new(2).unwrap();
    let router = read_only(ops, HttpConfig::default().with_max_blocking(two));

    let first = start(&router);
    let second = start(&router);
    starts.recv().await.unwrap();
    starts.recv().await.unwrap();

    // The first caller goes away, but its operation still runs, so there is no room yet.
    // Nothing tells that the third doesn't start, so this waits a little; a slow machine
    // can't make it fail.
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    let third = start(&router);
    let early = tokio::time::timeout(Duration::from_millis(100), starts.recv()).await;
    assert!(early.is_err(), "a third operation started");

    for _ in 0..3 {
        go_on.send(()).unwrap();
    }
    starts.recv().await.unwrap();
    assert_eq!(second.await.unwrap(), 200);
    assert_eq!(third.await.unwrap(), 200);
    assert_eq!(most.load(Ordering::SeqCst), 2);
}
