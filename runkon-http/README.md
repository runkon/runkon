# runkon-http

The operations of [`runkon-ops`](../runkon-ops/) as an [axum](https://crates.io/crates/axum) router that a host mounts in its own web server. So far it covers the pools (list them, and set and reset their sizes) and the queue (list its items, each with what it waits for, and change it), and tells a screen when they changed.

[![crates.io](https://img.shields.io/crates/v/runkon-http.svg)](https://crates.io/crates/runkon-http)
[![docs.rs](https://docs.rs/runkon-http/badge.svg)](https://docs.rs/runkon-http)
[![CI](https://github.com/runkon/runkon/actions/workflows/ci.yml/badge.svg)](https://github.com/runkon/runkon/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT%2FApache--2.0-blue.svg)](#license)

## What it is

| Route | What it does | Refusals |
|---|---|---|
| `GET /pools` | every pool in use, and every configured key and pattern | none |
| `GET /pools/{pool}` | one pool or pattern | `unknown_pool`, `invalid_pool_id` |
| `PUT /pools/{pool}/capacity` | set a size: `{"capacity": 2, "until": "2027-01-01T12:00:00Z"}`, where `until` is optional | `unknown_pool`, `invalid_pool_id`, `invalid_until`, `capacity_too_large`, `pool_unlimited` |
| `DELETE /pools/{pool}/capacity` | clear it, so the default applies again | `unknown_pool`, `invalid_pool_id`, `pool_unlimited` |
| `GET /queue` | the runner, whether the queue is busy, the pause, and the open items with what each waits for; `?items=all` for done items too | none (`invalid_query` for another `items`) |
| `GET /queue/{item}` | one item, open or done | `item_not_found`, `invalid_item_id` |
| `POST /queue` | add the host's items as one block: `{"items": [...], "place": "first"}`, where `place` is optional (by default behind every item) | `invalid_request`, `anchor_not_found`, `invalid_placement` |
| `POST /queue/move` | move items as one block: `{"items": ["01J…"], "place": {"before": "01J…"}}` | `anchor_not_found`, `invalid_placement` |
| `POST /queue/remove` | remove items, all or none: `{"items": ["01J…"]}` | `item_in_flight`, `changed_meanwhile` |
| `POST /queue/{item}/retry` | retry a parked item: `{"option": {"option": "start_over"}}`, where `option` is optional | `item_not_parked`, `option_not_offered`, `changed_meanwhile` |
| `POST /queue/{item}/after` | hold an item until another is done: `{"other": "01J…"}`, and for a parked item an `option` to retry with then; `"phase": "merge"` holds only that phase, and `"accept_done": true` accepts an item already done (released at the runner's next poll) | `item_done`, `invalid_after`, `item_not_parked`, `option_not_offered`, `changed_meanwhile` |
| `DELETE /queue/{item}/after` | end the hold | `item_parked`, `item_done`, `no_after_hold`, `changed_meanwhile` |
| `POST /queue/{item}/fixing` | mark a parked item as being fixed by the caller: `{"note": "…", "until": "…"}` | `item_not_parked`, `invalid_until`, `changed_meanwhile` |
| `DELETE /queue/{item}/fixing` | clear the mark | `item_not_parked`, `changed_meanwhile` |
| `PUT /queue/pause` | pause the queue: `{"reason": "…", "until": "…", "allow": "finish_phases"}`, where `until` and `allow` are optional | `invalid_pause`, your `OpsHost::may_change_queue`'s |
| `DELETE /queue/pause` | resume it | your `OpsHost::may_change_queue`'s |
| `POST /queue/runner/stop` | ask the live runner to stop | your `OpsHost::may_change_queue`'s |
| `POST /queue/runner/cancel-stop` | withdraw the stop before the runner is told | `stop_already_delivered`, your `OpsHost::may_change_queue`'s |
| `POST /queue/runner/drop-holds` | drop the host's holds on starts | your `OpsHost::may_change_queue`'s |
| `GET /runs` | a page of workflow runs, newest first: `?status=waiting,failed&workflow=…&roots=true&after=01J…&limit=50` | `invalid_cursor`, `invalid_limit` (`invalid_query` for a value it can't read) |
| `GET /runs/{run}` | one run, with its steps and the runs it started | `run_not_found` |
| `POST /runs/{run}/cancel` | cancel a run and the runs under it, or a `failed` or `stopped` run your `RunOps::with_planned_resume` hook plans to resume: `{"reason": "…"}`, where `reason` is optional | `run_not_found`, `run_ended`, `changed_meanwhile` |
| `POST /runs/{run}/resume` | resume a run: a queued one through a retry of its parked item (`{"by": "runner", "changed": …}`), any other through your `RunOps::with_resume` hook (`{"by": "host", "run": …}`). Body `{"step": "…", "host": …}`, both optional; `host` is passed to the hook as it is | `run_not_queued`, `run_not_found`, `invalid_request`, `run_not_resumable`, `run_ended`, `run_held`, `step_not_found`, `changed_meanwhile` |
| `POST /runs/{run}/pause` | pause the run's tree at its next step, as the caller: `RunOps::pause`. Body `{"reason": "…"}`, optional. A tree no engine holds pauses at once; the result says whether the pause is in effect (`in_effect`). `POST /runs/{run}/resume` takes the pause back, or continues the paused run | `run_not_found`, `run_ended`, `run_cancelling` |
| `GET /runs/{run}/gates/{step}` | a gate: its prompt, options and earlier answers | `run_not_found`, `gate_not_found`, `step_id_missing` |
| `POST /runs/{run}/gates/{step}` | answer a gate as the caller: `{"decision": "approve", "feedback": "…", "selections": ["…"]}` | `run_not_found`, `gate_not_found`, `gate_not_waiting`, `gate_of_other_run`, `gate_not_for_person`, `unknown_selection`, `step_id_missing` |
| `GET /needs-person` | the waiting gates, and the parked items nobody is fixing, oldest first | none |
| `GET /events` | live updates: what changed, as it changes | none |

- **`{pool}` is the pool's id**, which every pool in an answer has as `id`. `merge:shop/main` is at `/pools/merge:shop~2Fmain`, and the pattern `merge:*` at `/pools/merge:*`. Pools named exactly `.` or `..` can't be reached, because URL clients drop such a path segment, also when it is written `%2E`.
- **The queue's routes** are there when the operations have a queue: `Ops::from(pools).with_queue(QueueOps::new(stores, phases, host))`, where `host` is your `runkon_ops::OpsHost`. Each item has runkon's fields, what it waits for as `wait`, and your own fields as `detail`. `{item}` is the item's id. A change of an item can also be refused with `invalid_item_id`, `item_not_found` and your host's own codes, such as `not_allowed`.
- **Changing the queue.** Each answer has the items changed and `runner_live`: with no runner live, the change is stored but nothing acts on it until one starts. What `POST /queue` takes for each item is your `OpsHost::AddRequest`; a host that adds nothing has `NoAdd`, and every request is refused. Who is fixing an item is the `Actor` your authorizer returned, never part of the body. A change that loses a race with the runner five times is refused as `changed_meanwhile`, and can be sent again.
- **The runs' routes** are there when the operations have runs: `ops.with_runs(RunOps::new(runs, pools))`, and `.with_queue(queue_ops)` on the `RunOps` to resume queued runs and list parked items. `.with_resume(hook)` on the `RunOps` resumes any other run: a `failed` or `stopped` run, or one no engine holds, reaches your hook, which starts its engine; a run an engine holds is refused as `run_held`, an ended one as `run_ended`, and a step the run doesn't have as `step_not_found`. No answer has a run's lease token. Who answers a gate is the `Actor` your authorizer returned, never part of the body; of two answers to the same gate the second is refused as `gate_not_waiting`, with the gate's `status` in the error. Only a gate that waits for a person is answered; one a resolver decides, such as `pr_checks`, is refused as `gate_not_for_person`, unless the `RunOps` was built with `.with_person_answers(allowed)` for its kind, and the answer is then recorded as the caller's. The answer says what the run waits for next as `next`. A cancel writes `cancelling`; with no runner live and no engine holding the run, it ends the run itself. `.with_planned_resume(plans)` on the `RunOps` lets a cancel also end a `failed` or `stopped` run that your host plans to resume, for example after a usage limit; without it such a run is refused as `run_ended`, and a resume that holds the run without reopening it is refused as `changed_meanwhile`.
- **Two routers.** `read_only(ops, config)` has the reads, `/events` included, and asks nobody. `with_changes(ops, config, authorizer)` has all routes, and doesn't compile without an authorizer.
- **It opens no port.** The process, TLS, login and CORS are the host's.

## Live updates

`GET /events` is a stream of server-sent events with one kind of message. It names the topics that changed, and the client fetches what it shows again:

```
event: changed
data: {"topics":["pools","queue"]}
```

The topics are `pools`, `queue` when there is a queue, and `runs` when there are runs; a `runs` message also lists the ids of the runs that changed as `runs`. A runner's heartbeat or a renewed lease is no change, but a pause that runs out is.

- **The first message names every topic,** and so does one to a client that fell behind. Nothing is replayed.
- **One watcher serves every connection.** It reads the pools, and the queue, every 2 seconds, compares them with the last reading, and stops while nobody is connected. It sees changes by any process, and a size whose time limit ran out. It doesn't see a change that was undone between two readings.
- **`LiveUpdates`** sets another interval, and lets you feed the changes into your own event stream with `subscribe()`. Pass it with `HttpConfig::with_live_updates`, and make it from `Ops::watcher()`, which watches the queue too.
- **Close it when you shut down.** axum's graceful shutdown waits for open responses, and these don't end by themselves. Call `LiveUpdates::close()` when the shutdown begins:

```rust
use axum::Router;
use runkon_http::{HttpConfig, LiveUpdates, Ops};

async fn serve(listener: tokio::net::TcpListener, ops: Ops) -> std::io::Result<()> {
    let live = LiveUpdates::new(ops.watcher());
    let config = HttpConfig::default().with_live_updates(live.clone());
    let app = Router::new().nest("/api", runkon_http::read_only(ops, config));
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = tokio::signal::ctrl_c().await;
            live.close();
        })
        .await
}
```

The authorizer is asked once, when the stream opens, so a login that ends later doesn't end the stream. A browser's `EventSource` can't send an `Authorization` header: use a cookie, or read the stream with `fetch`. A timeout or compression layer around the router acts on this stream too, and may cut it or hold messages back.

## Who may do what

**The authorizer** is yours to write. It gets the request without its body and the `Action` (the operation, the pool's, item's, run's or step's id from the path, and whether it is a read), and returns the `Actor` who is calling or a denial. It is asked about reads too. There is none in the crate that allows everyone. It runs on the async runtime, so a slow login check belongs in your own middleware.

Two checks run before it, because any page open in a browser on the same machine can reach a local server:

- **`Host`:** every request must name an allowed host. By default those are `localhost`, `127.0.0.1` and `[::1]`, on any port. `HttpConfig::with_hosts` replaces the list.
- **`Origin`:** a change is refused when its `Origin` isn't in the list, or when the browser marks it `Sec-Fetch-Site: cross-site`. The list is empty by default, so **add the origin of your own pages** with `HttpConfig::with_origins(["http://localhost:3000"])`. A request with neither header, as from `curl`, goes on to the authorizer.

They cover this router only. To give your own routes the same checks, put `RequestChecks` around your whole router, built from the same `HttpConfig`:

```rust
let config = HttpConfig::default().with_origins(["http://localhost:3000"])?;
let app = Router::new()
    .route("/settings", get(settings))
    .nest("/api", runkon_http::read_only(ops, config.clone()))
    .layer(runkon_http::RequestChecks::new(&config));
```

Your routes then refuse a foreign `Host` or `Origin` with the same 403 and body as runkon-http's (`foreign_host`, `foreign_origin`). A request to runkon-http's routes is checked twice, with the same answer. Put it on with `layer`, not `route_layer`, so that it covers the 404s and 405s too.

## Errors

Every error has a body with a stable `code`, a `message` for a person and the `ids` involved:

```json
{"code": "unknown_pool", "message": "unknown pool \"merg:*\": it is neither configured nor in use", "ids": [{"kind": "pool", "id": "merg:*"}]}
```

A refusal of the operation is a 404, 409 or 422. A failure is a 500 with the code `failed` that doesn't say why: the cause goes to the log, through `tracing`. Each change is logged too, with who made it. The [crate docs](https://docs.rs/runkon-http) list all codes.

## Install

```toml
[dependencies]
runkon-http = "0.26.0-alpha"
```

It works with axum 0.8, whose `Router` and request types are part of its API. The router must run on a tokio runtime: operations block on the store, so they run on tokio's blocking threads, at most 8 at once unless `HttpConfig::with_max_blocking` says otherwise. The readings for the live updates come on top, one at a time.

Optional features:

- `utoipa` — the OpenAPI description, as `runkon_http::openapi::read_only(&ops)` and `with_changes(&ops)`, with the routes those `ops` mount. Your item detail type and your `AddRequest` then need a schema (`utoipa::ToSchema`), which the description shows as each item's `detail` and as the items `POST /queue` takes. Nest the description under the prefix you mount the router at, and add your security scheme.

## Usage

```rust
use axum::http::request::Parts;
use axum::Router;
use runkon_http::{Action, Actor, Authorizer, Denied, HttpConfig};
use runkon_ops::PoolOps;

struct Login { /* … */ }

impl Authorizer for Login {
    fn authorize(&self, request: &Parts, action: &Action) -> Result<Actor, Denied> {
        let Some(user) = self.user_of(&request.headers) else {
            return Err(Denied::unauthenticated("log in first"));
        };
        if action.is_read() || user.is_admin {
            Ok(Actor::new(user.name))
        } else {
            Err(Denied::forbidden("only an admin may change pools"))
        }
    }
}

fn app(pools: PoolOps, login: Login) -> Router {
    let api = runkon_http::with_changes(pools, HttpConfig::default(), login);
    Router::new().nest("/api", api)
}
```

[`examples/token_host.rs`](examples/token_host.rs) is a whole server with a token:

```bash
RUNKON_TOKEN=secret cargo run -p runkon-http --example token_host
```

## License

Dual-licensed under either:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or http://www.apache.org/licenses/LICENSE-2.0)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or http://opensource.org/licenses/MIT)

at your option.
