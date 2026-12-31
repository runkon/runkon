# runkon

[![CI](https://github.com/runkon/runkon/actions/workflows/ci.yml/badge.svg)](https://github.com/runkon/runkon/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT%2FApache--2.0-blue.svg)](#license)

Portable workflow execution engine and supporting harness crates for building agentic pipelines. Engine and harness primitives are vendor-neutral; vendor integrations live in dedicated sibling crates so consumers pull in only what they use.

## Crates

| Crate | Purpose |
|---|---|
| [`runkon-flow`](runkon-flow/) [![crates.io](https://img.shields.io/crates/v/runkon-flow.svg)](https://crates.io/crates/runkon-flow) [![docs.rs](https://docs.rs/runkon-flow/badge.svg)](https://docs.rs/runkon-flow) | Workflow DSL, traits, engine core. In-memory + SQLite persistence. Reference impls per trait. |
| [`runkon-runtimes`](runkon-runtimes/) [![crates.io](https://img.shields.io/crates/v/runkon-runtimes.svg)](https://crates.io/crates/runkon-runtimes) [![docs.rs](https://docs.rs/runkon-runtimes/badge.svg)](https://docs.rs/runkon-runtimes) | Spawn-poll-cancel agent runtime harness. Built-in runtimes: `cli`, `script`. Vendor runtimes (Claude, Gemini, …) live in their respective vendor crates. |
| [`runkon-flow-executors`](runkon-flow-executors/) [![crates.io](https://img.shields.io/crates/v/runkon-flow-executors.svg)](https://crates.io/crates/runkon-flow-executors) [![docs.rs](https://docs.rs/runkon-flow-executors/badge.svg)](https://docs.rs/runkon-flow-executors) | Vendor-neutral executor primitives (event sinks, env providers, output parsing, agent loader). |
| [`runkon-anthropic`](runkon-anthropic/) [![crates.io](https://img.shields.io/crates/v/runkon-anthropic.svg)](https://crates.io/crates/runkon-anthropic) [![docs.rs](https://docs.rs/runkon-anthropic/badge.svg)](https://docs.rs/runkon-anthropic) | Anthropic API client + Claude agent executor (API and CLI subprocess modes). |
| [`runkon-google`](runkon-google/) [![crates.io](https://img.shields.io/crates/v/runkon-google.svg)](https://crates.io/crates/runkon-google) [![docs.rs](https://docs.rs/runkon-google/badge.svg)](https://docs.rs/runkon-google) | Google Gemini API client + agent executor (API and generic subprocess modes). |
| [`runkon-pool`](runkon-pool/) [![crates.io](https://img.shields.io/crates/v/runkon-pool.svg)](https://crates.io/crates/runkon-pool) [![docs.rs](https://docs.rs/runkon-pool/badge.svg)](https://docs.rs/runkon-pool) | Pools of places with leases and fencing, to limit how many runs use an agent, simulator or merge lane at once. In-memory + SQLite stores. Depends on no other runkon crate. |
| [`runkon-ops`](runkon-ops/) [![crates.io](https://img.shields.io/crates/v/runkon-ops.svg)](https://crates.io/crates/runkon-ops) [![docs.rs](https://docs.rs/runkon-ops/badge.svg)](https://docs.rs/runkon-ops) | What people do with runkon from a CLI, a terminal UI or a web app, as functions with typed results and refusals. So far the pools (list them with who holds and who waits, set and reset sizes) and the queue (list its items, each with what it waits for, gathered from the stores), and find out when they changed. No async runtime, no HTTP. Depends on `runkon-pool`, `runkon-queue` and `runkon-flow`. |
| [`runkon-stats`](runkon-stats/) [![crates.io](https://img.shields.io/crates/v/runkon-stats.svg)](https://crates.io/crates/runkon-stats) [![docs.rs](https://docs.rs/runkon-stats/badge.svg)](https://docs.rs/runkon-stats) | Figures from run history, computed when asked: how long a run or step usually takes, how much time a running run has left, which steps are slower than usual or show no progress, where a run's time and cost rank, and the working time of a set of runs. Waits (person gates, outside sources, pool places, usage limits, the gap before a resume) are taken out. No async code; reads through a trait, with an implementation for runkon-flow's stores. Depends on `runkon-flow` and `runkon-pool`. |
| [`runkon-http`](runkon-http/) [![crates.io](https://img.shields.io/crates/v/runkon-http.svg)](https://crates.io/crates/runkon-http) [![docs.rs](https://docs.rs/runkon-http/badge.svg)](https://docs.rs/runkon-http) | The operations of `runkon-ops` as an axum router that a host mounts in its own web server. So far the pools and the queue, with live updates as server-sent events. Changes need an authorizer the host writes, and `Origin` and `Host` checks keep other pages in a browser out. OpenAPI description behind a feature. Depends on `runkon-ops`. |
| [`runkon-queue`](runkon-queue/) [![crates.io](https://img.shields.io/crates/v/runkon-queue.svg)](https://crates.io/crates/runkon-queue) [![docs.rs](https://docs.rs/runkon-queue/badge.svg)](https://docs.rs/runkon-queue) | A queue of work items that move through host-defined phases, with parking and retry options, `after` holds, fenced claims with an attempt cap, and the wait of each item. A runner schedules it: it starts and resumes runs through the host, grants pool places, resumes dead runs and asks admission ([docs/queue-runner.md](docs/queue-runner.md)). In-memory and SQLite stores. Depends on `runkon-flow` and `runkon-pool`. |
| [`runkon-events`](runkon-events/) [![crates.io](https://img.shields.io/crates/v/runkon-events.svg)](https://crates.io/crates/runkon-events) [![docs.rs](https://docs.rs/runkon-events/badge.svg)](https://docs.rs/runkon-events) | Typed events a running script step reports: how far it is, and that it waits for a person or expects to be quiet. A replaceable format as a writer and reader pair, the first one `jsonl-1`, and the channel the engine gives a step (`RUNKON_EVENTS_FILE`, `RUNKON_EVENTS_FORMAT`). Several processes of one script can write at the same time. No runkon dependencies, so a script's helper program needn't pull in the engine. |
| [`runkon-sql-check`](runkon-sql-check/) [![crates.io](https://img.shields.io/crates/v/runkon-sql-check.svg)](https://crates.io/crates/runkon-sql-check) [![docs.rs](https://docs.rs/runkon-sql-check/badge.svg)](https://docs.rs/runkon-sql-check) | A query plan check for tests and CI: records each distinct SQL statement a test suite runs on its `rusqlite` connections, explains each one on an empty database the host makes, and fails on a full read of a big table, or on a search by a broad column although the statement gives ids. Exceptions come from a checked-in file, each with a reason. The host gives its big tables, broad columns, database and sources; nothing about a host is built in. runkon checks its own SQL with it in CI ([docs/development.md](docs/development.md)). No runkon dependencies. |

Future vendor integrations (`runkon-openai`, `runkon-codex`, etc.) follow the same shape — depend on `runkon-flow`/`runkon-flow-executors`/`runkon-runtimes`, export vendor-specific executors.

## Storage

runkon-flow keeps workflow state behind store traits, with in-memory and SQLite backends. [docs/storage/workflow-tables.md](docs/storage/workflow-tables.md) describes the workflow tables in neutral terms, for hosts writing a backend for another database; the backend contract is in `runkon_flow::traits::persistence`, and `runkon_test_support::flow_store_conformance!` checks a backend against it. `runkon-test-support` is not published to crates.io; the page shows how to add it as a git dev-dependency.

runkon-pool keeps its pools behind `PoolStore` the same way. [docs/storage/pool-tables.md](docs/storage/pool-tables.md) describes the pool tables, the backend contract is in `runkon_pool::store`, and `runkon_test_support::pool_store_conformance!` checks a backend against it.

runkon-queue keeps its items behind `QueueStore` the same way, with in-memory and SQLite (`sqlite` feature) backends. [docs/storage/queue-tables.md](docs/storage/queue-tables.md) describes the queue tables, the backend contract is in `runkon_queue::store`, and `runkon_test_support::queue_store_conformance!` checks a backend against it. A host can keep the workflow, pool and queue tables in one SQLite file and open the three stores on one shared connection; nothing relies on a transaction across stores.

## Recipes

- **Gemini CLI** — see [docs/recipes/gemini-cli.md](docs/recipes/gemini-cli.md) for a ready-to-use `CliRuntime` binding and the Phase 2 `GeminiRuntime` (stream-json, per-turn telemetry).
- **Claude CLI via Anthropic-compatible proxy (e.g. Gemini through LiteLLM)** — see [docs/recipes/claude-cli-via-gemini-proxy.md](docs/recipes/claude-cli-via-gemini-proxy.md) for a TOML recipe routing the Claude CLI through any Anthropic-Messages-compatible proxy.

Status: pre-1.0 alpha. APIs may change between minor versions until 0.1.0 stable.

## Build

```bash
cargo build --workspace
cargo test --workspace --features runkon-flow/test-utils
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo fmt --all --check
```

## Examples

Each runnable trait reference impl lives under `runkon-flow/examples/`. The end-to-end engine wiring is `full_engine_minimal.rs`:

```bash
cargo run --example full_engine_minimal --features test-utils
```

Anthropic-specific composition lives in `runkon-anthropic/examples/standalone_flow.rs`.

Google Gemini composition lives in `runkon-google/examples/standalone_flow.rs`.

`runkon-ops/examples/pools.rs` lists the pools in a SQLite database and sets their sizes, from a process with no runner. With no arguments it uses a temporary database:

```bash
cargo run -p runkon-ops --example pools
```

`runkon-http/examples/token_host.rs` is a small web server with the pool routes and their live updates behind a token:

```bash
RUNKON_TOKEN=secret cargo run -p runkon-http --example token_host
```

## Releasing

A release is `conductor workflow run release` from a worktree of the release branch (`release/X.Y.Z-alpha`): conductor's `release` workflow with runkon's release hooks in `.conductor/workflows/`. [docs/releasing.md](docs/releasing.md) has the commands, what each hook does, and the steps by hand. [docs/milestones.md](docs/milestones.md) says how a ticket is split and its umbrella marked.

## License

Dual-licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or http://www.apache.org/licenses/LICENSE-2.0)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or http://opensource.org/licenses/MIT)

at your option.
