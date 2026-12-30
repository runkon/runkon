# Changelog — runkon-http

## 0.29.0 — Breaking

- **Changed:** the API description takes the new shapes of the schemas of runkon-flow, runkon-pool, runkon-queue and runkon-ops: each tagged enum is a `oneOf` of named variant schemas (such as `HolderRun`, `HolderQueueItem` and `HolderProcess`, or `RunResumedRunner` and `RunResumedHost`) with a `discriminator`, each object variant of `ItemRef` and `Placement` is a named schema, an optional field of a named type is `anyOf` that schema or `null`, and every enum's description says a client must accept a value it doesn't know. Those crates' changelogs list the new schema names. The routes and their JSON don't change; a client generated from the description gets the new type names.

## 0.26.0 — Breaking

- **Added:** the item views of `GET /queue` and `GET /queue/{item}` (and every result with an item) show `send_backs`: every time the item was sent back to an earlier phase, oldest first, with the phases, the run, the time and the host's reason. The API description has the field. No route sends an item back; the host does with `QueueOps::send_back`.

- **Added:** `POST /queue/{item}/after` takes two optional body fields: `phase`, to hold only that phase while the item runs its earlier ones, and `accept_done`, to accept an `other` that is already done (the hold is released at the runner's next poll). A body without them works as before.

- **Added:** `POST /runs/{run}/gates/{step}` answers a gate a resolver decides, such as `pr_checks`, as the caller when the `RunOps` was built with `with_person_answers` for its kind. Otherwise it is still refused with 422 `gate_not_for_person`.

- **Changed:** `POST /runs/{run}/cancel` also ends a `failed` or `stopped` run that the host's `RunOps::with_planned_resume` plans to resume, and may refuse `changed_meanwhile` (409) when a resume holds such a run without reopening it. Its description says both.

- **Added:** `POST /runs/{run}/pause` pauses a run's tree at its next step (`RunOps::pause`, operation `runs.pause`), as the caller the authorizer named; the body is `{"reason": "…"}`, optional, and can't name who pauses. It returns a `RunPaused`, and refuses `run_not_found` (404), `run_ended` and `run_cancelling` (409). `POST /runs/{run}/resume` takes back a pause that hasn't taken effect, or continues a paused run. Mounted with the other changes (`with_changes`); `Operation::PauseRun` is new.

- **Changed:** `PUT` and `DELETE /queue/pause`, `POST /queue/runner/stop`, `/queue/runner/cancel-stop` and `/queue/runner/drop-holds` may answer your `OpsHost::may_change_queue`'s refusal, and their API description lists `not_allowed` (409). A parked item's options in every answer are your `OpsHost::retry_options`', when it gives them. A host doesn't have to change.

## 0.25.0 — Breaking

- **Added:** `POST /runs/{run}/resume` resumes a run outside the queue through the `RunOps` hook (`RunOps::with_resume`), with the refusals `run_held` (409), `step_not_found` (422), `run_ended` (409) and `run_not_resumable` (409) for a `cancelling` run. The body takes an optional `host` value, passed to the hook as it is.
- **Changed (breaking):** a 200 from `POST /runs/{run}/resume` is a `RunResumed`: `{"by": "runner", "changed": {…}}` for a queued run, where `changed` is the `ItemChanged` the route returned before, or `{"by": "host", "run": {…}}`. Read the item from `changed`. A queued run's resume with `host` set is refused as `invalid_request` (422).

## 0.24.0 — Breaking

- **Added:** the pool endpoints show a process outside any run among a pool's holders and waiters, as `{"kind": "process", "id": …, "label": …}` labelled by its own label, and the API description's `Holder` schema has the `process` variant.

- **Changed:** a pool's body has `unlimited` and `external`, and its `capacity` is `null` for an unlimited pool. `PUT` and `DELETE /pools/{pool}/capacity` may refuse with `pool_unlimited` (422), and the API description lists it.

## 0.23.0 — Breaking

- **Added:** the item views of `GET /queue` and `GET /queue/{item}` (and every result with an item) show an item's base conflict as `base_conflict`, with the conflicting files and when they were found, and its wait as `base_conflict` until its phase starts; `GET /needs-person` doesn't list it. The API description has the field and the wait. The host sets and clears the mark with `QueueOps`; no route does.

- **Added:** `RequestChecks`, the `Host` and `Origin` checks of the routers as a tower layer that a host puts around its whole router, its own routes included: `app.layer(RequestChecks::new(&config))`, with the same `HttpConfig` it gives the router. It refuses with the same 403 and `ErrorBody` (`foreign_host`, `foreign_origin`) as the routes do, and the routers use it themselves, so a request under both is checked twice with the same result.

## 0.22.0 — Breaking

- **Added:** `GET /queue` (`?items=open`, the default, or `?items=all`) and `GET /queue/{item}`, with what each item waits for and the host's `detail`, mounted when the operations have a queue: `Ops::with_queue(QueueOps)`. Their operations are `queue.list` and `queue.get`, and `Action::item()` has the item's id from the path. A wrong `items` value is a 422 with the code `invalid_query`; an unknown or malformed item is `item_not_found` or `invalid_item_id`.
- **Added:** the `queue` topic on `GET /events`, when the operations have a queue. `Ops::watcher()` makes the watcher of the pools and the queue, for a host that makes its own `LiveUpdates`.
- **Added:** `DetailSchema`, what the host's item detail needs to be shown: with the `utoipa` feature, a schema (`utoipa::ToSchema`), which the OpenAPI description shows as each item's `detail`; without it, nothing.
- **Changed (breaking):** `openapi::read_only()` and `openapi::with_changes()` take `&Ops`, since the description depends on which routes the operations mount and on the host's detail type. Pass the same `Ops` you give the router, such as `openapi::read_only(&Ops::from(pools.clone()))`.

- **Added:** the queue's changes, in `with_changes` when the operations have a queue: `POST /queue` (add), `POST /queue/move`, `POST /queue/remove`, `POST /queue/{item}/retry`, `POST` and `DELETE /queue/{item}/after`, `POST` and `DELETE /queue/{item}/fixing`, `PUT` and `DELETE /queue/pause`, and `POST /queue/runner/stop`, `/cancel-stop` and `/drop-holds`, with their `Operation`s (`queue.add` … `queue.drop_holds`) and their OpenAPI descriptions. Each answer has `runner_live`.
- **Added:** `AddItems`, the body of `POST /queue`: the host's add requests and an optional `place`.
- **Added:** who is fixing an item is the `Actor` the authorizer returned, never part of the body; each change's log line names the item.
- **Changed (breaking):** `Ops::with_queue` needs a payload that serializes (`P: Serialize`), and with the `utoipa` feature a schema of the host's `AddRequest` too (`NoAdd` has one).
- **Changed:** `runkon-queue` and `serde_json` are no longer optional or dev-only dependencies.

- **Added:** the runs' routes, mounted when the operations have runs (`Ops::with_runs`): `GET /runs` (a page, with `status`, `workflow`, `roots`, `after` and `limit`), `GET /runs/{run}`, `POST /runs/{run}/cancel`, `POST /runs/{run}/resume`, `GET /runs/{run}/gates/{step}`, `POST /runs/{run}/gates/{step}` and `GET /needs-person`, in the OpenAPI descriptions too. A gate is answered as the `Actor` the authorizer returned; the body can't name who answers.
- **Added:** the `Operation` variants `ListRuns`, `GetRun`, `CancelRun`, `ResumeRun`, `GetGate`, `AnswerGate` and `NeedsPerson`, and the run's and step's ids from the path in `Action` (`Action::run`, `Action::step`).
- **Added:** with runs, `GET /events` has the `runs` topic, and a message lists the ids of the runs that changed as `runs`.
- **Added:** `ErrorBody::status`, the status of what a refusal is about, such as the gate's for `gate_not_waiting`; left out when there is none.

## 0.21.0 — Breaking

- **Added:** the crate, with the pool operations of `runkon-ops` as an axum 0.8 router that a host mounts in its own server: `GET /pools`, `GET /pools/{pool}`, and `PUT` and `DELETE /pools/{pool}/capacity`, where `{pool}` is the pool's id. `read_only` has the reads. `with_changes` also has the changes and needs an `Authorizer`, which it asks about every operation before the body is read. The crate has no authorizer that allows everyone.
- **Added:** checks that run before the authorizer. A request whose `Host` isn't in the host's list (the loopback names by default) is refused, and so is a change with an `Origin` that isn't in the host's list (empty by default) or with `Sec-Fetch-Site: cross-site`. `HttpConfig` has both lists, and how many operations run at once (8 by default).
- **Added:** `ErrorBody`, the body of every error, with a stable `code`, a message and the ids involved. An operation's refusal is a 404, 409 or 422. A failure is a 500 that doesn't say why; the cause goes to the log.
- **Added:** a `utoipa` feature with the OpenAPI description of both routers, `openapi::read_only()` and `openapi::with_changes()`.

- **Added:** `GET /events`, live updates as server-sent events, in both routers and behind the same checks as the other reads (`Operation::WatchEvents`). The one kind of message, `changed`, names the topics to fetch again, as in `{"topics":["pools"]}`. A new connection, and a client that fell behind, gets every topic; nothing is replayed.
- **Added:** `LiveUpdates`, which shares one `runkon_ops::ChangeWatcher` between all connections. It polls every 2 seconds, or at the interval the host sets, and only while someone listens. Pass it with `HttpConfig::with_live_updates`; `subscribe()` gives the host the same changes for its own event stream. **A host that shuts down gracefully must call `LiveUpdates::close()`** when the shutdown begins, or an open `/events` holds it up.

