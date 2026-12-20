//! The checks that run before everything else, the authorizer included. They keep a page in
//! a browser on the same machine from using a local server.

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::header::{HOST, ORIGIN};
use axum::http::{HeaderMap, HeaderValue, Method, Uri};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

use crate::config::HttpConfig;
use crate::error::{ApiCode, ApiError};

pub(crate) async fn guard(
    State(config): State<Arc<HttpConfig>>,
    request: Request,
    next: Next,
) -> Response {
    match check(&config, request.method(), request.uri(), request.headers()) {
        Ok(()) => next.run(request).await,
        Err(code) => ApiError::new(code).into_response(),
    }
}

fn check(
    config: &HttpConfig,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
) -> Result<(), ApiCode> {
    if !host_allowed(config, uri, headers) {
        return Err(ApiCode::ForeignHost);
    }
    let changes = ![Method::GET, Method::HEAD, Method::OPTIONS].contains(method);
    if changes && (is_cross_site(headers) || !origin_allowed(config, headers)) {
        return Err(ApiCode::ForeignOrigin);
    }
    Ok(())
}

/// HTTP/1 names the host in `Host`, and HTTP/2 in the URI. Every one that is there must be
/// allowed, and there must be one.
fn host_allowed(config: &HttpConfig, uri: &Uri, headers: &HeaderMap) -> bool {
    let mut named = headers.get_all(HOST).iter();
    let header = named.next();
    if named.next().is_some() {
        return false;
    }
    let authority = uri.authority();
    (header.is_some() || authority.is_some())
        && header.is_none_or(|host| text(host).is_some_and(|host| config.allows_host(host)))
        && authority.is_none_or(|host| config.allows_host(host.as_str()))
}

/// A request with no `Origin` isn't from a browser's page.
fn origin_allowed(config: &HttpConfig, headers: &HeaderMap) -> bool {
    let mut origins = headers.get_all(ORIGIN).iter();
    match (origins.next(), origins.next()) {
        (None, _) => true,
        (Some(origin), None) => text(origin).is_some_and(|origin| config.allows_origin(origin)),
        _ => false,
    }
}

fn is_cross_site(headers: &HeaderMap) -> bool {
    headers
        .get_all("sec-fetch-site")
        .iter()
        .any(|site| site.as_bytes().eq_ignore_ascii_case(b"cross-site"))
}

fn text(value: &HeaderValue) -> Option<&str> {
    value.to_str().ok()
}
