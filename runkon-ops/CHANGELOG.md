# Changelog — runkon-ops

## 0.21.0 — Breaking

- **Added:** the crate, with the operations on pools that a CLI, a terminal UI or a web app offers. `PoolOps` works over any `runkon_pool::PoolStore`, from any process, with no runner live: `list`, `get`, `set_capacity` (with an optional end time) and `reset_capacity`. A `PoolView` has the pool's id, its size and where that comes from, and its holders and waiters with a label and since when. The host may give labels (`with_labels`) and a capacity limit (`with_max_capacity`).
- **Added:** `OpError`, which is `Refused` with a `Refusal` (a stable `code`, a message and the ids involved; nothing changed) or `Failed` with the store's or host's error. The codes are `unknown_pool`, `invalid_pool_id`, `invalid_until` and `capacity_too_large`.
- **Added:** a `utoipa` feature that derives `ToSchema` on the views, results, request and refusals.

- **Added:** `RefusalCode::kind()`, which returns a `RefusalKind`: `NotFound`, `Conflict` or `Invalid`. A caller that answers with its own status, such as an HTTP layer, can map the kind and so also handles codes that later releases add. `RefusalKind` is exhaustive.

- **Added:** `ChangeWatcher`, which tells a screen when to read again. Each `poll(now)` reads the pools, compares them with the last reading and returns `Changes` with the `Topic`s that differ, so far only `pools`. It sees changes by any process and a size whose time limit ran out; a renewed lease is no change. The first poll only records, and a failed one keeps the last reading. It has no thread or timer of its own.

