# runkon-flow

Portable workflow execution engine — DSL, traits, and in-memory reference implementations.

[![crates.io](https://img.shields.io/crates/v/runkon-flow.svg)](https://crates.io/crates/runkon-flow)
[![docs.rs](https://docs.rs/runkon-flow/badge.svg)](https://docs.rs/runkon-flow)
[![CI](https://github.com/runkon/runkon/actions/workflows/ci.yml/badge.svg)](https://github.com/runkon/runkon/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT%2FApache--2.0-blue.svg)](#license)

## What it is

`runkon-flow` is the engine core for the runkon workflow ecosystem:

- **A workflow DSL** — `.wf` text files describing scripted, branching, and parallel agentic work
- **Trait-based extension points** — `ActionExecutor`, `ItemProvider`, `GateResolver`, `WorkflowResolver`, `ScriptEnvProvider`, `ChildWorkflowRunner`, `EventSink`, `WorkflowPersistence`
- **Reference implementations** — in-memory persistence, in-memory workflow resolver, plus runnable per-trait examples under `examples/`

The crate is harness-neutral: no Anthropic-specific, GitHub-specific, or otherwise vendor-coupled code. Vendor integrations live in sibling crates (`runkon-anthropic`, etc.).

## Install

```toml
[dependencies]
runkon-flow = "0.22.0-alpha"
```

Optional features:

- `sqlite` — SQLite-backed `WorkflowPersistence`
- `diagnostics` — per-run engine log + panic capture (pulls in `tracing-subscriber`)
- `test-utils` — additional test fixtures (`test_helpers`, `CountingPersistence`) for downstream integration tests. The in-memory persistence backend (`persistence_memory::InMemoryWorkflowPersistence`) is available without this feature.
- `utoipa` — OpenAPI schema derives on shared types

## Minimal example

See [`examples/full_engine_minimal.rs`](examples/full_engine_minimal.rs) for an end-to-end engine wiring with an `EchoExecutor`. Single-trait reference impls live alongside it (one file per trait).

```bash
cargo run --example full_engine_minimal --features test-utils
```

## Loop limits

`while step.marker { … }` and `do { … } while step.marker` take their options at the
top of the block:

```
do {
  max_iterations = 10        // required
  stuck_after    = 3         // optional
  on_max_iter    = fail      // fail (default) | continue
  max_cost_usd   = 8         // optional; or "7.50", or "{{budget}}"
  on_max_cost    = continue  // fail | continue; default: on_max_iter
  call review
} while review.blocking

if review.over_budget {
  gate human_review { prompt = "The review loop ran out of budget. Go on?" }
}
```

- **`max_iterations`** caps the number of iterations. When the loop would start one
  more, `on_max_iter = fail` ends the run, and `continue` leaves the loop and goes on.
- **`stuck_after = N`** fails the run when the condition step has returned the same
  markers for `N` iterations in a row.
- **`max_cost_usd`** caps what the loop spends, in US dollars: the cost every step
  inside it reports, child runs (`call workflow`) included. The spend is checked at
  each iteration boundary, never in the middle of a step, so the iteration that crosses
  the ceiling finishes and the next one doesn't start; a loop can overshoot the ceiling
  by up to one iteration. Steps that report no cost add nothing, so on a host without
  LLM metrics the ceiling never fires. A whole number can be written bare; quote a
  decimal (`"7.50"`). The value can be an input template (`"{{budget}}"`), resolved
  when the loop starts; a template that resolves to an empty string means no ceiling.
- **`on_max_cost`** says what reaching the ceiling does, and follows `on_max_iter`
  when absent. `fail` ends the run with a reason giving the ceiling and the spend, for
  example `do review.blocking reached max_cost_usd ($8.00): spent $8.42`. `continue`
  leaves the loop and adds the marker `over_budget` to the loop's condition step, so a
  later `if review.over_budget` or gate can act on it. The engine records the stop as a
  completed step row named `review.blocking:over_budget` with role `loop`, so a resumed
  run doesn't enter the loop again.

On resume, a loop that failed on `max_iterations` starts a fresh iteration budget once
the cause is fixed. The cost ceiling works the same way: only steps that run again count
toward it, so a resumed loop that failed on `max_cost_usd` gets a fresh cost budget.

## Gate timeouts

A gate waits 24 hours unless it says otherwise. `timeout` sets the limit, and
`on_timeout` says what reaching it does:

```
gate pr_checks {
  timeout    = "2h"
  on_timeout = continue   // fail (default) | continue
}

gate human_approval {
  prompt  = "Ship it?"
  timeout = none          // no limit: wait until a person answers
}
```

- **`on_timeout = fail`** ends the run when the limit is reached, and **`continue`**
  goes on to the next step.
- **`timeout = none`** removes the limit. It is accepted only on `human_approval` and
  `human_review` gates: the gate waits until it is approved or rejected, the run is
  cancelled, or the run's lease is lost. It still has no limit after a resume. Other
  gates wait for a machine, where no answer within the limit usually means something
  is stuck, so the parser refuses `none` there. It also refuses `none` together with
  `on_timeout`, which could never apply.
- **`timeout = "0s"`** is a zero limit, not "no limit": the gate times out at once.
- **Across resumes**, the limit still counts from when the gate began to wait, so time with
  no engine running counts too. A gate whose limit passed meanwhile times out right after
  the resume, by its `on_timeout` rule. An approval or rejection recorded before then is
  used instead.
- **A limit is applied only after the gate's decision was read.** If reading it keeps
  failing once the limit has passed, the gate returns that error instead of applying
  `on_timeout`.

A gate with no limit has `timeout_secs: None` on `GateNode`, `GateParams` and
`GateStepInfo`, and its step row's `gate_timeout` column is `NULL`.

## Resource pools

Give the engine a runkon-pool `PoolStore` (`FlowEngineBuilder::pool_store`) and steps
take and give back places in resource pools as the run moves from step to step:

```
call implement                                   // the host's agent pool
script merge { run = "merge.sh"  resource = "merge:{{repo}}" }
```

`resource` is allowed on `call`, `script`, `call workflow`, `parallel` and `foreach`; a
`call` and a `parallel` block default to the agent pool. Consecutive steps on one pool
share a place, and child runs use the places their parents hold. When the next pool is
full the run **suspends**: it goes `waiting` with `WaitingOn::Resource`, releases its
lease and places, and returns a `WorkflowResult` whose `suspended` is set. Resume it with
`FlowEngine::resume` once the place is granted. `always` steps wait in-process instead.
Without a pool store nothing changes. See
[`docs/resource-pools.md`](../docs/resource-pools.md).

## Script steps

A `script` step's `run` is a shell command or a script file, searched for in the
worktree, the repo and the fallback roots. A file can be named without its ending
(`run = "scripts/verify"` finds `scripts/verify.sh`, `scripts/verify.py` or a compiled
`scripts/verify`), so a repo can override a shared script in another language. See
[Finding the script](../docs/script-steps.md#finding-the-script).

## Usage and cost

The engine stores each agent step attempt's tokens and cost in the flow store
(`workflow_step_usage`): the model the step asked for, input, output, cache-read and
cache-write tokens, and `cost_usd`, as the executor reported them. Prices stay with the
executor; runkon keeps no price table, and a row's cost is `None` when the executor
reports tokens but no price. Only attempts that completed are recorded: a failed attempt,
a script, a gate and a `call workflow` step write nothing (the child run's own agents
record theirs).

- `StepStore::step_usage(run_id)`: a run's rows.
- `StepStore::run_usage(run_id, include_children)`: a run's sums, and with
  `include_children` its child runs' too. `None` when there are no rows, so no usage and
  a usage of 0 differ.
- `RunSummary::cost_usd` and the token totals from `list_runs`: each run's own sums,
  its children's not included.

A host store that doesn't implement the three methods gets their defaults: nothing is
written and the reads give nothing. A host that mirrors `CANONICAL_SCHEMA_DDL` in its own
migrations adds the `workflow_step_usage` table and its index (schema version 8). See
[`docs/storage/workflow-tables.md`](../docs/storage/workflow-tables.md#workflow_step_usage).

## License

Dual-licensed under either:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or http://www.apache.org/licenses/LICENSE-2.0)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or http://opensource.org/licenses/MIT)

at your option.
