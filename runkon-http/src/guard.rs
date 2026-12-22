//! The checks that run before everything else, the authorizer included. They keep a page in
//! a browser on the same machine from using a local server.
//!
//! [`RequestChecks`] is the one implementation: the routers put it around their routes, and a
//! host puts it around its own.

use std::future::{ready, Ready};
use std::sync::Arc;
use std::task::{Context, Poll};

use axum::http::header::{HOST, ORIGIN};
use axum::http::{HeaderMap, HeaderValue, Method, Request, Uri};
use axum::response::{IntoResponse, Response};
use futures_util::future::Either;
use tower_layer::Layer;
use tower_service::Service;

use crate::config::{Allowed, HttpConfig};
use crate::error::{ApiCode, ApiError};

/// The `Host`, `Origin` and `Sec-Fetch-Site` checks of the routers, as a tower layer for a
/// host's own routes. Build it from the same [`HttpConfig`] the router gets, and put it
/// around the host's whole router:
///
/// ```
/// use std::sync::Arc;
///
/// use axum::routing::get;
/// use axum::Router;
/// use runkon_http::{HttpConfig, RequestChecks};
/// use runkon_ops::PoolOps;
/// use runkon_pool::{InMemoryPoolStore, PoolSpec};
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let store = InMemoryPoolStore::new(vec![PoolSpec::new("merge:*", 1)])?;
/// let pools = PoolOps::new(Arc::new(store)).with_max_capacity(8);
/// let config = HttpConfig::default().with_origins(["http://localhost:3000"])?;
///
/// let app: Router = Router::new()
///     .route("/settings", get(|| async { "the host's own route" }))
///     .nest("/api", runkon_http::read_only(pools, config.clone()))
///     .layer(RequestChecks::new(&config));
/// # Ok(())
/// # }
/// ```
///
/// A refused request gets the same answer as from the routers: a 403 with an [`ErrorBody`]
/// whose code is `foreign_host` or `foreign_origin`, and the inner service isn't called.
///
/// Put it on with `layer`, not `route_layer`, so that it also covers the 404 and 405 answers
/// for a path or method with no route.
///
/// A request to runkon's routes under this layer is checked twice, once by each. With the
/// same config, the second check gives the same answer as the first. With two different
/// configs, the request must pass both.
///
/// The layer keeps a copy of the config's hosts and origins, taken when it is built.
///
/// [`ErrorBody`]: crate::ErrorBody
#[derive(Debug, Clone)]
pub struct RequestChecks {
    allowed: Arc<Allowed>,
}

impl RequestChecks {
    /// The checks with the hosts and origins of `config`.
    pub fn new(config: &HttpConfig) -> Self {
        Self {
            allowed: Arc::new(config.allowed()),
        }
    }
}

impl<S> Layer<S> for RequestChecks {
    type Service = RequestChecksService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        RequestChecksService {
            inner,
            allowed: Arc::clone(&self.allowed),
        }
    }
}

/// The service that [`RequestChecks`] puts around `S`: it answers a refused request itself,
/// and passes the rest to `S`.
#[derive(Debug, Clone)]
pub struct RequestChecksService<S> {
    inner: S,
    allowed: Arc<Allowed>,
}

impl<S, B> Service<Request<B>> for RequestChecksService<S>
where
    S: Service<Request<B>, Response = Response>,
{
    type Response = Response;
    type Error = S::Error;
    type Future = Either<Ready<Result<Response, S::Error>>, S::Future>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: Request<B>) -> Self::Future {
        match check(
            &self.allowed,
            request.method(),
            request.uri(),
            request.headers(),
        ) {
            Ok(()) => Either::Right(self.inner.call(request)),
            Err(code) => Either::Left(ready(Ok(ApiError::new(code).into_response()))),
        }
    }
}

fn check(
    allowed: &Allowed,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
) -> Result<(), ApiCode> {
    if !host_allowed(allowed, uri, headers) {
        return Err(ApiCode::ForeignHost);
    }
    let changes = ![Method::GET, Method::HEAD, Method::OPTIONS].contains(method);
    if changes && (is_cross_site(headers) || !origin_allowed(allowed, headers)) {
        return Err(ApiCode::ForeignOrigin);
    }
    Ok(())
}

/// HTTP/1 names the host in `Host`, and HTTP/2 in the URI. Every one that is there must be
/// allowed, and there must be one.
fn host_allowed(allowed: &Allowed, uri: &Uri, headers: &HeaderMap) -> bool {
    let mut named = headers.get_all(HOST).iter();
    let header = named.next();
    if named.next().is_some() {
        return false;
    }
    let authority = uri.authority();
    (header.is_some() || authority.is_some())
        && header.is_none_or(|host| text(host).is_some_and(|host| allowed.allows_host(host)))
        && authority.is_none_or(|host| allowed.allows_host(host.as_str()))
}

/// A request with no `Origin` isn't from a browser's page.
fn origin_allowed(allowed: &Allowed, headers: &HeaderMap) -> bool {
    let mut origins = headers.get_all(ORIGIN).iter();
    match (origins.next(), origins.next()) {
        (None, _) => true,
        (Some(origin), None) => text(origin).is_some_and(|origin| allowed.allows_origin(origin)),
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
