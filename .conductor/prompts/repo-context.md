## Repository context

### All reviewers

runkon is a Rust workspace of crates published to crates.io: `runkon-flow` is the embeddable core (the workflow DSL, the engine and its trait surface, optional SQLite persistence behind the `sqlite` feature); `runkon-runtimes`, `runkon-flow-executors`, `runkon-anthropic`, `runkon-google` and `runkon-notify` build on top; `runkon-pool` holds the resource pools, `runkon-queue` the queue on top of both, and `runkon-ops` the operations people run from a CLI or web app (pools so far, so it depends on `runkon-pool` only; no async runtime, no HTTP), and `runkon-http` an axum router over those operations that a host mounts in its own server; `runkon-stats` computes figures from run history (usual times, time left, slow steps, rank, working time of a set of runs), with no async code, reading through a trait, and depends on `runkon-flow` and `runkon-pool`; `runkon-events` holds the typed events a running script step reports (progress and waits), the `jsonl-1` format they are written in and read from, and the `RUNKON_EVENTS_FILE` / `RUNKON_EVENTS_FORMAT` channel, with no runkon dependencies, so a script's helper program needn't pull in the engine; `runkon-sql-check` is a query plan check for tests and CI (it records the SQL a test suite runs and fails on a full read of a big table; it has no runkon dependencies and names no host table), `runkon-query-plans` (unpublished) is runkon's own configuration of it with the `check-query-plans` binary, and `runkon-test-support` holds shared test helpers, including the SQL recording helpers the SQLite tests open their connections with. conductor and other hosts embed it. The SQLite schema lives in Rust source (`runkon-flow/src/persistence_sqlite.rs`), not in migration files.

### Architecture

- Layer violations: consumers reaching into another crate's internal types, executors depending on runtime internals.
- Crate boundaries: `runkon-flow` stays the neutral core; consumer-specific shape belongs in the downstream crate or the host. Generic types in `runkon-flow` must not take a host's (conductor's) domain shape.
- API surface consistency across `runkon-flow/src/traits/` (`WorkflowPersistence`, the union of the five stores `RunStore`, `StepStore`, `FanOutStore`, `LeaseStore` and `GateDecisionStore`; `RunContext`, `ActionExecutor`, `ItemProvider`, `WorkflowResolver`, `GateResolver`, `ScriptEnvProvider`).
- **Published trait surface (semver discipline):** a breaking change to `runkon-flow`'s public traits and shared types is a semver-major. In `runkon-flow/src/traits/`, flag new concrete `*Context` structs on per-step traits, new consumer-specific fields on shared types (`ActionOutput`, `ActionParams`, `WorkflowRun`, `WorkflowRunStep`), and new non-storage methods on the store traits behind `WorkflowPersistence`. The keystone direction is `&dyn RunContext` plus `metadata: HashMap<String, String>`; harness-neutral lifecycle fields (e.g. `generation: i64`) are fine. Domain-shaped additions on the published surface lock consumers into a breaking-change cycle.
- **Changelog fragment:** a change that users of a published crate can see (a new or changed public item, a behaviour change, a fix) with no `<crate>/changelog.d/<issue>.md` fragment in the diff is a finding, and so is a breaking change whose fragment isn't led by `**Changed (breaking):**`. CI only checks the format of fragments that exist, so a missing one passes it. Internal refactors and test-only changes need none. Which crate's `changelog.d` takes the entry, and the fragment format, are in `.conductor/prompts/developer-context.md` (Changelog fragments); don't restate them in the finding.

### Security

- SQL in `runkon-flow/src/persistence_sqlite.rs` uses bound parameters.
- Script steps and agent runtimes spawn processes: command injection through workflow inputs, variables or step output reaching a shell or `Command` argument.
- `runkon-http`: every route comes from the table in `runkon-http/src/routes.rs` and goes through the dispatcher in `runkon-http/src/dispatch.rs`, which asks the authorizer before the body is read; the `Host` and `Origin` checks run before both. A route mounted another way skips them.
- Unsafe deserialization of workflow files, step output (FLOW_OUTPUT) and provider API responses.

### Test coverage

- New public functions or methods in any runkon crate without unit tests; new trait implementations without tests against the trait's contract; new SQLite queries or persistence code in `runkon-flow/src/persistence_sqlite.rs` without tests (they run under the `sqlite` feature).
- Rust test markers are `#[test]`, `#[cfg(test)]` and `#[tokio::test]`.

### Duplication and abstraction

- Duplication across executor or runtime implementations, and across persistence backends, is in scope.

### Error handling

- `unwrap()` or `expect()` in non-test library code: runkon is a library, so a panic takes down the host. Errors go through the crate's error types.
