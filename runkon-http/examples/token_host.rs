//! A host with the pool routes and live updates at `/api`, behind a token, beside a route
//! of its own.
//!
//! ```bash
//! RUNKON_TOKEN=secret cargo run -p runkon-http --example token_host
//! ```
//!
//! It listens on 127.0.0.1 only and prints commands to try. Ctrl-C stops it.

use std::error::Error;
use std::sync::Arc;

use axum::http::header::AUTHORIZATION;
use axum::http::request::Parts;
use axum::routing::get;
use axum::Router;
use chrono::{Duration, Utc};
use runkon_http::{with_changes, Action, Actor, Authorizer, Denied, HttpConfig, LiveUpdates};
use runkon_ops::{ChangeWatcher, PoolOps};
use runkon_pool::{Holder, InMemoryPoolStore, PoolKey, PoolSpec, PoolStore};

const ADDRESS: &str = "127.0.0.1:3000";

/// Lets in whoever has the token, to read and to change.
struct TokenAuthorizer {
    token: String,
}

impl Authorizer for TokenAuthorizer {
    fn authorize(&self, request: &Parts, _action: &Action) -> Result<Actor, Denied> {
        let given = request
            .headers
            .get(AUTHORIZATION)
            .and_then(|value| value.as_bytes().strip_prefix(b"Bearer "));
        match given {
            Some(given) if same(given, self.token.as_bytes()) => Ok(Actor::new("token")),
            _ => Err(Denied::unauthenticated("a valid token is needed")),
        }
    }
}

/// Whether the texts are equal, in a time that doesn't tell how much of them is. It does tell
/// whether the lengths are equal.
fn same(given: &[u8], expected: &[u8]) -> bool {
    let differences = given
        .iter()
        .zip(expected)
        .fold(0u8, |found, (a, b)| found | (a ^ b));
    given.len() == expected.len() && std::hint::black_box(differences) == 0
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let token = std::env::var("RUNKON_TOKEN").unwrap_or_default();
    if token.is_empty() {
        return Err("set RUNKON_TOKEN to the token that callers must send".into());
    }

    let pools = pools()?;
    let live = LiveUpdates::new(ChangeWatcher::new(pools.clone()));
    let config = HttpConfig::default()
        // A page served from here sends this origin with its changes.
        .with_origins([format!("http://{ADDRESS}")])?
        .with_live_updates(live.clone());
    let api = with_changes(pools, config, TokenAuthorizer { token });
    let app = Router::new()
        .route("/", get(|| async { "The pools are at /api/pools.\n" }))
        .nest("/api", api);

    let listener = tokio::net::TcpListener::bind(ADDRESS).await?;
    println!("Listening on http://{ADDRESS}. Try:");
    for (path, options) in [
        ("/pools", ""),
        ("/pools/merge:shop~2Fmain", ""),
        (
            "/pools/merge:*/capacity",
            " -X PUT --json '{\"capacity\": 2}'",
        ),
        ("/pools/merge:*/capacity", " -X DELETE"),
        // Stays open: change a size in another terminal.
        ("/events", " -N"),
    ] {
        let login = r#"-H "Authorization: Bearer $RUNKON_TOKEN""#;
        println!("  curl {login} 'http://{ADDRESS}/api{path}'{options}");
    }
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            if let Err(error) = tokio::signal::ctrl_c().await {
                eprintln!("Can't wait for Ctrl-C, so stopping: {error}");
            }
            // The server waits for open responses, and `/events` doesn't end by itself.
            live.close();
        })
        .await?;
    Ok(())
}

/// Pools in memory, with a run in a merge lane. A real host opens its SQLite store.
fn pools() -> Result<PoolOps, Box<dyn Error>> {
    let specs = vec![PoolSpec::new("agent", 2), PoolSpec::new("merge:*", 1)];
    let store = InMemoryPoolStore::new(specs)?;
    let lane = PoolKey::new("merge:shop/main");
    let holder = Holder::run("run-1", "merge");
    store.acquire(&lane, &holder, 0, Duration::hours(1), Utc::now())?;
    Ok(PoolOps::new(Arc::new(store)).with_max_capacity(8))
}
