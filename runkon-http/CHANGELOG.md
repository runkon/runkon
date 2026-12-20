# Changelog — runkon-http

## 0.21.0 — Breaking

- **Added:** the crate, with the pool operations of `runkon-ops` as an axum 0.8 router that a host mounts in its own server: `GET /pools`, `GET /pools/{pool}`, and `PUT` and `DELETE /pools/{pool}/capacity`, where `{pool}` is the pool's id. `read_only` has the reads. `with_changes` also has the changes and needs an `Authorizer`, which it asks about every operation before the body is read. The crate has no authorizer that allows everyone.
- **Added:** checks that run before the authorizer. A request whose `Host` isn't in the host's list (the loopback names by default) is refused, and so is a change with an `Origin` that isn't in the host's list (empty by default) or with `Sec-Fetch-Site: cross-site`. `HttpConfig` has both lists, and how many operations run at once (8 by default).
- **Added:** `ErrorBody`, the body of every error, with a stable `code`, a message and the ids involved. An operation's refusal is a 404, 409 or 422. A failure is a 500 that doesn't say why; the cause goes to the log.
- **Added:** a `utoipa` feature with the OpenAPI description of both routers, `openapi::read_only()` and `openapi::with_changes()`.

- **Added:** `GET /events`, live updates as server-sent events, in both routers and behind the same checks as the other reads (`Operation::WatchEvents`). The one kind of message, `changed`, names the topics to fetch again, as in `{"topics":["pools"]}`. A new connection, and a client that fell behind, gets every topic; nothing is replayed.
- **Added:** `LiveUpdates`, which shares one `runkon_ops::ChangeWatcher` between all connections. It polls every 2 seconds, or at the interval the host sets, and only while someone listens. Pass it with `HttpConfig::with_live_updates`; `subscribe()` gives the host the same changes for its own event stream. **A host that shuts down gracefully must call `LiveUpdates::close()`** when the shutdown begins, or an open `/events` holds it up.

