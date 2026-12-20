//! The `Host`, `Origin` and `Sec-Fetch-Site` checks.

mod common;

use axum::http::HeaderValue;
use axum::Router;
use common::{empty, send, working_ops, Fixed, Reply};
use runkon_http::{read_only, with_changes, HttpConfig};

const RESET: (&str, &str) = ("DELETE", "/pools/agent/capacity");

/// Sends a request with these headers and no other.
async fn call(router: &Router, (method, uri): (&str, &str), headers: &[(&str, &str)]) -> Reply {
    let mut request = axum::http::Request::builder().method(method).uri(uri);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    send(router, empty(request)).await
}

fn reads(config: HttpConfig) -> Router {
    read_only(working_ops(), config)
}

fn changes(config: HttpConfig) -> Router {
    with_changes(working_ops(), config, Fixed::yes())
}

#[track_caller]
fn check(reply: &Reply, refusal: Option<&str>, what: &str) {
    match refusal {
        None => assert_eq!(reply.status, 200, "{what}: {}", reply.body),
        Some(code) => assert_eq!((reply.status, reply.code()), (403, code), "{what}"),
    }
}

#[tokio::test]
async fn only_loopback_hosts_are_allowed_by_default() {
    let router = reads(HttpConfig::default());
    for (host, refusal) in [
        ("localhost", None),
        ("LocalHost:3000", None),
        ("127.0.0.1:8080", None),
        ("[::1]", None),
        ("[::1]:8080", None),
        ("example.com", Some("foreign_host")),
        ("localhost.example.com", Some("foreign_host")),
        ("127.0.0.2", Some("foreign_host")),
        ("me@localhost", Some("foreign_host")),
        ("localhost:99999", Some("foreign_host")),
        ("localhost/x", Some("foreign_host")),
        ("", Some("foreign_host")),
    ] {
        let reply = call(&router, ("GET", "/pools"), &[("host", host)]).await;
        check(&reply, refusal, host);
    }
}

#[tokio::test]
async fn a_listed_host_replaces_the_default_and_may_have_a_port() {
    let config = HttpConfig::default()
        .with_hosts(["Runkon.example", "other.example:3000"])
        .unwrap();
    let router = reads(config);
    for (host, refusal) in [
        ("runkon.example", None),
        ("runkon.example:8443", None),
        ("other.example:3000", None),
        ("other.example", Some("foreign_host")),
        ("other.example:3001", Some("foreign_host")),
        ("localhost", Some("foreign_host")),
    ] {
        let reply = call(&router, ("GET", "/pools"), &[("host", host)]).await;
        check(&reply, refusal, host);
    }
}

#[tokio::test]
async fn every_host_a_request_names_must_be_allowed() {
    let router = reads(HttpConfig::default());
    let none: &[(&str, &str)] = &[];
    let local: &[(&str, &str)] = &[("host", "localhost")];
    let foreign: &[(&str, &str)] = &[("host", "example.com")];
    let twice: &[(&str, &str)] = &[("host", "localhost"), ("host", "localhost")];
    for (uri, headers, refusal) in [
        // As HTTP/2 has it: in the URI only.
        ("http://localhost/pools", none, None),
        ("http://example.com/pools", none, Some("foreign_host")),
        ("http://localhost/pools", local, None),
        ("http://localhost/pools", foreign, Some("foreign_host")),
        ("http://example.com/pools", local, Some("foreign_host")),
        ("/pools", none, Some("foreign_host")),
        ("/pools", twice, Some("foreign_host")),
    ] {
        let reply = call(&router, ("GET", uri), headers).await;
        check(&reply, refusal, &format!("{uri} {headers:?}"));
    }
}

#[tokio::test]
async fn a_host_that_is_not_text_is_refused() {
    let request = axum::http::Request::builder()
        .uri("/pools")
        .header("host", HeaderValue::from_bytes(b"localhost\xff").unwrap());
    let reply = send(&reads(HttpConfig::default()), empty(request)).await;
    check(&reply, Some("foreign_host"), "bytes");
}

#[tokio::test]
async fn a_change_needs_a_listed_origin_if_it_has_one() {
    let config = HttpConfig::default()
        .with_origins([
            "http://localhost:3000",
            "HTTPS://App.example:443",
            "tauri://localhost",
        ])
        .unwrap();
    let router = changes(config);
    for (origin, refusal) in [
        ("http://localhost:3000", None),
        ("https://app.example", None),
        ("tauri://localhost", None),
        ("http://localhost", Some("foreign_origin")),
        ("http://localhost:3001", Some("foreign_origin")),
        ("https://localhost:3000", Some("foreign_origin")),
        ("http://app.example", Some("foreign_origin")),
        ("https://evil.example", Some("foreign_origin")),
        ("null", Some("foreign_origin")),
        ("", Some("foreign_origin")),
    ] {
        let headers = [("host", "localhost"), ("origin", origin)];
        check(&call(&router, RESET, &headers).await, refusal, origin);
    }
    let twice = [
        ("host", "localhost"),
        ("origin", "http://localhost:3000"),
        ("origin", "http://localhost:3000"),
    ];
    let reply = call(&router, RESET, &twice).await;
    check(&reply, Some("foreign_origin"), "two origins");
}

#[tokio::test]
async fn no_origin_is_listed_by_default() {
    let headers = [("host", "localhost"), ("origin", "http://localhost")];
    let reply = call(&changes(HttpConfig::default()), RESET, &headers).await;
    check(&reply, Some("foreign_origin"), "the host's own origin");
}

#[tokio::test]
async fn a_cross_site_change_is_refused_also_from_a_listed_origin() {
    let origin = "http://localhost:3000";
    let router = changes(HttpConfig::default().with_origins([origin]).unwrap());
    for (site, refusal) in [
        ("same-origin", None),
        ("same-site", None),
        ("none", None),
        ("cross-site", Some("foreign_origin")),
    ] {
        let headers = [
            ("host", "localhost"),
            ("origin", origin),
            ("sec-fetch-site", site),
        ];
        check(&call(&router, RESET, &headers).await, refusal, site);
        // Also with no origin at all.
        let headers = [("host", "localhost"), ("sec-fetch-site", site)];
        check(&call(&router, RESET, &headers).await, refusal, site);
    }
}

#[tokio::test]
async fn a_read_may_come_from_any_origin() {
    let router = changes(HttpConfig::default());
    let headers = [
        ("host", "localhost"),
        ("origin", "https://evil.example"),
        ("sec-fetch-site", "cross-site"),
    ];
    for method in ["GET", "HEAD"] {
        let reply = call(&router, (method, "/pools"), &headers).await;
        check(&reply, None, method);
    }
}

#[tokio::test]
async fn a_method_with_no_route_is_checked_too() {
    let router = reads(HttpConfig::default());
    let foreign = [("host", "example.com")];
    let reply = call(&router, ("POST", "/pools"), &foreign).await;
    check(&reply, Some("foreign_host"), "POST");
    let local = [("host", "localhost")];
    let reply = call(&router, ("POST", "/pools"), &local).await;
    assert_eq!(reply.status, 405);
}
