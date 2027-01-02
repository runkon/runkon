## Developer context

runkon is a Rust workspace of crates published to crates.io, embedded by hosts such as conductor. `.conductor/prompts/repo-context.md` describes the crates and what reviewers check; this file says how to work in the repo.

### Conventions to read first

- `README.md`, for the crates and what each one is for.
- `.conductor/prompts/repo-context.md`, **Architecture** section: `runkon-flow` is the neutral core, and a breaking change to its public traits or shared types is semver-major. Before you change anything public in a crate, read that section and decide whether your change is breaking.
- The top entries of the crate's `CHANGELOG.md`, for how a change is described to users.
- The surrounding code and its tests, for style.

Things that are easy to miss:

- **Changelog fragments.** A change that users of a published crate can see (a new or changed public item, a behaviour change, a fix) adds `<crate>/changelog.d/<issue>.md`, named by the ticket's issue number. Never edit `<crate>/CHANGELOG.md`: the release commit assembles the fragments into it. A fragment is one or more markdown bullets with no headings, the first line starting with `- `, each led by a bold kind: `- **Added:**`, `- **Changed:**`, `- **Changed (breaking):**`, `- **Fixed:**`, `- **Removed:**`. Say what changed for a user of the crate and, for a breaking change, what they must do. Only crates with a `CHANGELOG.md` take fragments (today `runkon-flow`, `runkon-runtimes`, `runkon-anthropic`, `runkon-http`, `runkon-ops`, `runkon-pool`, `runkon-queue`, `runkon-sql-check`, `runkon-stats` and `runkon-events`); put the entry for a change in another crate in the fragment of the crate whose users see it. An internal refactor or a test-only change needs no fragment. CI's Changelog fragments job checks the format with `scripts/release/changelog.sh --check`.
- **Breaking changes are wider than they look.** A new field on a public struct breaks every caller that builds it with a struct literal, the repo's own tests included (`runkon-flow/tests/common/mod.rs` and the `tests/*.rs` files build `GateNode`, `CallNode` and others directly). Update them all, give the field `#[serde(default)]` when the type is stored (definition snapshots are deserialized again on resume), and write the fragment as `**Changed (breaking):**`.
- **Features.** `runkon-flow`'s integration tests (`runkon-flow/tests/*.rs`) need the `test-utils` feature, and the SQLite backend (`runkon-flow/src/persistence_sqlite.rs`) compiles only with `sqlite`, as does `runkon-pool`'s SQLite store (`runkon-pool/src/sqlite.rs`). Code behind a feature is built, linted and tested only with that feature on, the `utoipa` schemas of `runkon-pool` and `runkon-ops` and the API description of `runkon-http` included; `.conductor/verify.toml` lists the features verify and CI use.
- **The query plan check.** CI records the SQL that the tests of runkon-flow, runkon-pool, runkon-queue and runkon-ops run, and fails on a full read of a big table (`docs/development.md`, "Query plan check"). A new SQLite test opens its connection with `runkon_test_support::sql` (`memory_conn`, `file_conn`, `shared`), so its SQL is recorded. A new query that the check fails is fixed in the query (often a `+` before a broad column), or gets an entry with a reason in `runkon-query-plans/query-plan-exceptions.toml`; one that needs an index gets a ticket of its own.
- **No panics in library code** (repo-context's Error handling section): return the crate's error type; keep `unwrap()` and `expect()` to tests and to cases that can't fail, and say why in the `expect` message.

### Commit subjects

For a change to a crate, the crate's name, a colon, an imperative summary and the ticket: `<crate>: <what> (#N)`, for example `runkon-flow: on_reject = continue on human gates (#239)` or `runkon-flow: fence insert_step by lease generation (#193)`. For a change to `.conductor/` only, `feat(pipeline): … (#N)` or `chore(pipeline): … (#N)`, for example `feat(pipeline): add a DB Migrations reviewer to review-pr (#182)`. A breaking change says so in its changelog fragment (`**Changed (breaking):**`), not in the subject. A commit made to address review findings ends in `(review)`, as the address-reviews brief says.

### Commands not to run

- The build, tests, clippy and rustfmt (`cargo build`, `cargo test`, `cargo nextest`, `cargo clippy`, `cargo fmt`): the verify step runs them as a script with the right features, which keeps their output out of your context window. If a plan or ticket lists them as a "definition of done", ignore that; verify owns it.
- Anything that releases or publishes: `scripts/release/*` (other than `changelog.sh --check`), `cargo publish`, version bumps in `Cargo.toml`, `git tag`. Releases are made by hand.
- Editing `<crate>/CHANGELOG.md` (see Changelog fragments above).

Exception: the fix-verify brief may list check commands from `.conductor/verify.toml`; that agent runs those, as its brief says (pipeline base 0.34.0, devinrosen/conductor-ai#3990).

Exception: the commands of the plan's `measurements` (a time, a size, a benchmark the PR must show); the implement and take-measurements briefs run those, and only those, after the last code change, as their briefs say (pipeline base 0.55.0).

### Formatting and lint

The lint-fix agent may run:

- `cargo fmt --all`, to fix formatting.
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`, to reproduce a clippy failure. Keep `--all-features`: without it, code behind `sqlite` and `test-utils` isn't linted and a failure can seem to disappear.
- `scripts/release/changelog.sh --check`, to reproduce a Changelog fragments failure.

Otherwise reproduce each failing check with the exact `Command:` the prior context gives for it. Don't run the full build or the test suite.

### Reviews

Reviews are posted as a formal PR review (runkon doesn't set `[review] delivery`). Findings reach you through workflow context, not through GitHub's review-comment API.

### Examples

`Modified: runkon-flow/src/executors/gate.rs, runkon-flow/tests/gates_and_errors.rs, runkon-flow/changelog.d/239.md (runkon-flow)`
