//! `RequestChecks` around a host's own routes, and around a router that mounts runkon's.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use axum::http::header::CONTENT_TYPE;
use axum::routing::get;
use axum::Router;
use common::{empty, send, working_ops, Fixed, Reply};
use runkon_http::{read_only, with_changes, HttpConfig, RequestChecks};
use runkon_ops::PoolOps;

const RESET: (&str, &str) = ("DELETE", "/pools/agent/capacity");

/// Sends a request with these headers and no other.
async fn call(router: &Router, (method, uri): (&str, &str), headers: &[(&str, &str)]) -> Reply {
    let mut request = axum::http::Request::builder().method(method).uri(uri);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    send(router, empty(request)).await
}

/// The host's own route, `GET` and `POST /mine`, which counts its calls, behind the checks.
fn host_route(config: &HttpConfig) -> (Router, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let handler = move || {
        let counted = Arc::clone(&counted);
        async move {
            counted.fetch_add(1, Ordering::SeqCst);
            "mine"
        }
    };
    let router = Router::new()
        .route("/mine", get(handler.clone()).post(handler))
        .layer(RequestChecks::new(config));
    (router, calls)
}

/// The host's route and runkon's routes under `/api`, behind the checks of `outer`.
fn host_with_api(outer: &HttpConfig, inner: HttpConfig) -> Router {
    host_with_api_over(working_ops(), outer, inner)
}

fn host_with_api_over(ops: PoolOps, outer: &HttpConfig, inner: HttpConfig) -> Router {
    Router::new()
        .route("/mine", get(|| async { "mine" }))
        .nest("/api", with_changes(ops, inner, Fixed::yes()))
        .layer(RequestChecks::new(outer))
}

#[track_caller]
fn same_answer(got: &Reply, expected: &Reply, what: &str) {
    assert_eq!(got.status, expected.status, "{what}");
    assert_eq!(
        got.headers.get(CONTENT_TYPE),
        expected.headers.get(CONTENT_TYPE),
        "{what}"
    );
    assert_eq!(got.body, expected.body, "{what}");
}

#[tokio::test]
async fn a_host_route_refuses_a_foreign_host_as_the_routes_do() {
    let config = HttpConfig::default();
    let (router, calls) = host_route(&config);
    let theirs = read_only(working_ops(), config.clone());
    let headers = [("host", "example.com")];
    let expected = call(&theirs, ("GET", "/pools"), &headers).await;
    assert_eq!((expected.status, expected.code()), (403, "foreign_host"));
    for method in ["GET", "POST"] {
        let reply = call(&router, (method, "/mine"), &headers).await;
        same_answer(&reply, &expected, method);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_host_route_refuses_a_foreign_write_as_the_routes_do() {
    let config = HttpConfig::default()
        .with_origins(["http://localhost:3000"])
        .unwrap();
    let (router, calls) = host_route(&config);
    let theirs = with_changes(working_ops(), config.clone(), Fixed::yes());
    for headers in [
        &[("host", "localhost"), ("sec-fetch-site", "cross-site")][..],
        &[
            ("host", "localhost"),
            ("origin", "http://localhost:3000"),
            ("sec-fetch-site", "cross-site"),
        ][..],
        &[("host", "localhost"), ("origin", "https://evil.example")][..],
    ] {
        let expected = call(&theirs, RESET, headers).await;
        assert_eq!((expected.status, expected.code()), (403, "foreign_origin"));
        let reply = call(&router, ("POST", "/mine"), headers).await;
        same_answer(&reply, &expected, &format!("{headers:?}"));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn an_allowed_request_reaches_the_host_route_once() {
    let config = HttpConfig::default()
        .with_origins(["http://localhost:3000"])
        .unwrap();
    let (router, calls) = host_route(&config);
    let requests: [(&str, &[(&str, &str)]); 4] = [
        ("GET", &[("host", "localhost")]),
        // A read may come from any origin.
        (
            "GET",
            &[
                ("host", "localhost"),
                ("origin", "https://evil.example"),
                ("sec-fetch-site", "cross-site"),
            ],
        ),
        ("POST", &[("host", "localhost")]),
        (
            "POST",
            &[
                ("host", "localhost:3000"),
                ("origin", "http://localhost:3000"),
            ],
        ),
    ];
    for (count, (method, headers)) in requests.into_iter().enumerate() {
        let reply = call(&router, (method, "/mine"), headers).await;
        assert_eq!(reply.status, 200, "{method} {headers:?}");
        assert_eq!(
            calls.load(Ordering::SeqCst),
            count + 1,
            "{method} {headers:?}"
        );
    }
}

#[tokio::test]
async fn a_mounted_router_answers_an_allowed_request_as_it_does_alone() {
    let config = HttpConfig::default();
    // One set of pools behind both, so the `since` times in the answers are the same.
    let ops = working_ops();
    let bare = with_changes(ops.clone(), config.clone(), Fixed::yes());
    let app = host_with_api_over(ops, &config, config.clone());
    let headers = [("host", "localhost")];
    let expected = call(&bare, ("GET", "/pools"), &headers).await;
    assert_eq!(expected.status, 200, "{}", expected.body);
    let reply = call(&app, ("GET", "/api/pools"), &headers).await;
    same_answer(&reply, &expected, "GET /api/pools");
}

#[tokio::test]
async fn a_mounted_router_refuses_as_it_does_alone() {
    let config = HttpConfig::default();
    let bare = with_changes(working_ops(), config.clone(), Fixed::yes());
    let app = host_with_api(&config, config.clone());
    let reset_api = ("DELETE", "/api/pools/agent/capacity");
    let requests: [(_, _, &[(&str, &str)]); 3] = [
        (
            ("GET", "/pools"),
            ("GET", "/api/pools"),
            &[("host", "example.com")],
        ),
        (
            RESET,
            reset_api,
            &[("host", "localhost"), ("origin", "https://evil.example")],
        ),
        (
            RESET,
            reset_api,
            &[("host", "localhost"), ("sec-fetch-site", "cross-site")],
        ),
    ];
    for (alone, mounted, headers) in requests {
        let expected = call(&bare, alone, headers).await;
        assert_eq!(expected.status, 403, "{headers:?}");
        let reply = call(&app, mounted, headers).await;
        same_answer(&reply, &expected, &format!("{mounted:?} {headers:?}"));
    }
}

#[tokio::test]
async fn a_path_with_no_route_is_checked_too() {
    let config = HttpConfig::default();
    let app = host_with_api(&config, config.clone());
    let reply = call(&app, ("GET", "/api/nope"), &[("host", "example.com")]).await;
    assert_eq!((reply.status, reply.code()), (403, "foreign_host"));
    let reply = call(&app, ("GET", "/api/nope"), &[("host", "localhost")]).await;
    assert_eq!(reply.status, 404);
}

#[tokio::test]
async fn a_request_under_two_configs_must_pass_both() {
    let outer = HttpConfig::default()
        .with_hosts(["localhost", "other.example"])
        .unwrap();
    let app = host_with_api(&outer, HttpConfig::default());
    let other = [("host", "other.example")];
    let reply = call(&app, ("GET", "/mine"), &other).await;
    assert_eq!(reply.status, 200);
    let reply = call(&app, ("GET", "/api/pools"), &other).await;
    assert_eq!((reply.status, reply.code()), (403, "foreign_host"));
    let reply = call(&app, ("GET", "/api/pools"), &[("host", "localhost")]).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
}
