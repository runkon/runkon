#!/usr/bin/env bash
# Tests for .conductor/scripts/detect-db-migrations.sh, on throwaway git repos
# with a stubbed pipeline base.
#
# Usage: .conductor/scripts/tests/detect-db-migrations.test.sh
#
# Requires: bash, git, jq.
set -euo pipefail

script="$(cd "$(dirname "$0")/.." && pwd)/detect-db-migrations.sh"

tmp=$(mktemp -d)
trap 'rm -rf "${tmp}"' EXIT

# The script sources lib-path.sh and lib-diff-range.sh from the pipeline base,
# which neither this repo nor CI has. These stubs follow the contract of the
# base's .conductor/scripts/lib-path.sh and lib-diff-range.sh (pipeline base
# 0.34.0): lib_path prints the library's path, resolve_diff_range sets
# DIFF_ARGS and DIFF_DESC, and changed_files_to writes the NUL-separated
# changed names to its argument and fails when git fails. Here the range is
# always SINCE..HEAD. The script prefers a lib-path.sh next to itself, so the
# stub is used only while .conductor/scripts/lib-path.sh doesn't exist.
mkdir -p "${tmp}/base/scripts"
cat >"${tmp}/base/scripts/lib-path.sh" <<'STUB'
lib_path() {
  printf '%s\n' "${CONDUCTOR_PIPELINE_BASE}/scripts/$1"
}
STUB
cat >"${tmp}/base/scripts/lib-diff-range.sh" <<'STUB'
resolve_diff_range() {
  DIFF_ARGS=("${SINCE}" HEAD)
  DIFF_DESC="commits since ${SINCE:0:8}"
}
changed_files_to() {
  if ! git diff "${DIFF_ARGS[@]}" --name-only -z > "$1"; then
    echo "ERROR: git diff ${DIFF_ARGS[*]} failed." >&2
    return 1
  fi
}
STUB

export CONDUCTOR_PIPELINE_BASE="${tmp}/base"
export BASE_BRANCH=main
export SCOPE=incremental
# Keep the user's git config (diff.noprefix, a diff driver, signing) out of
# the fixture repos.
export GIT_CONFIG_GLOBAL=/dev/null
export GIT_CONFIG_NOSYSTEM=1
unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE

failures=0
case_name=""
case_ok=1
out=""
status=0
repo=""
since=""
repos=0

fail() {
  echo "  $*"
  case_ok=0
}

# start NAME: a fresh, empty fixture repo for the case.
start() {
  case_name=$1
  case_ok=1
  out=""
  status=0
  since=""
  repos=$((repos + 1))
  repo="${tmp}/repo-${repos}"
  mkdir -p "${repo}"
  git -C "${repo}" init -q
  git -C "${repo}" config user.name "detect test"
  git -C "${repo}" config user.email "detect-test@example.invalid"
  git -C "${repo}" config commit.gpgsign false
}

# put PATH: writes stdin to PATH in the case's repo.
put() {
  mkdir -p "$(dirname "${repo}/$1")"
  cat >"${repo}/$1"
}

# base: commits the files written so far; the script diffs from here.
base() {
  git -C "${repo}" add -A
  git -C "${repo}" commit -q -m base
  since=$(git -C "${repo}" rev-parse HEAD)
}

# run: commits the change and runs the script on base..HEAD.
run() {
  git -C "${repo}" add -A
  git -C "${repo}" commit -q -m change
  status=0
  out=$(cd "${repo}" && SINCE="${since}" "${script}" 2>&1) || status=$?
}

markers() {
  printf '%s\n' "${out}" \
    | sed -n '/^<<<FLOW_OUTPUT>>>$/,/^<<<END_FLOW_OUTPUT>>>$/p' \
    | sed '1d;$d' \
    | jq -c '.markers'
}

assert_markers() {
  local want=$1 got
  if [[ $status -ne 0 ]]; then
    fail "expected exit 0, got ${status}"
    return
  fi
  if ! got=$(markers); then
    fail "no FLOW_OUTPUT JSON with markers"
    return
  fi
  [[ "${got}" == "${want}" ]] || fail "expected markers ${want}, got ${got}"
}

assert_emits() {
  assert_markers '["has_db_migrations"]'
}

assert_silent() {
  assert_markers '[]'
}

finish() {
  if [[ $case_ok -eq 1 ]]; then
    echo "ok   ${case_name}"
  else
    echo "FAIL ${case_name}"
    echo "  output: ${out}"
    failures=$((failures + 1))
  fi
}

# --- runkon-queue: a lower-case query line naming runkon_queue_items.
start "queue: a query line on runkon_queue_items with no upper-case keyword"
put runkon-queue/src/sqlite.rs <<'RS'
impl SqliteQueueStore {
    fn item(&self, key: &str) -> Result<Option<Item>, QueueError> {
        let conn = self.lock()?;
        let sql = format!(
            "select {ITEM_COLUMNS} \
             from runkon_queue_items where id = ?1"
        );
        query_item(&conn, &sql, key)
    }
}
RS
base
put runkon-queue/src/sqlite.rs <<'RS'
impl SqliteQueueStore {
    fn item(&self, key: &str) -> Result<Option<Item>, QueueError> {
        let conn = self.lock()?;
        let sql = format!(
            "select {ITEM_COLUMNS} \
             from runkon_queue_items where id = ?1 and phase is not null"
        );
        query_item(&conn, &sql, key)
    }
}
RS
run
assert_emits
finish

# --- runkon-pool: a lower-case query line naming runkon_pool_waiters.
start "pool: a query line on a runkon_pool_* table with no upper-case keyword"
put runkon-pool/src/sqlite.rs <<'RS'
impl SqlitePoolStore {
    fn waiters(&self, pool: &str) -> Result<Vec<Waiter>, PoolError> {
        let conn = self.lock()?;
        let sql = format!(
            "select {WAITER_COLUMNS} \
             from runkon_pool_waiters where pool = ?1"
        );
        query_waiters(&conn, &sql, pool)
    }
}
RS
base
put runkon-pool/src/sqlite.rs <<'RS'
impl SqlitePoolStore {
    fn waiters(&self, pool: &str) -> Result<Vec<Waiter>, PoolError> {
        let conn = self.lock()?;
        let sql = format!(
            "select {WAITER_COLUMNS} \
             from runkon_pool_waiters where pool = ?1 order by priority"
        );
        query_waiters(&conn, &sql, pool)
    }
}
RS
run
assert_emits
finish

# --- runkon-queue: a change inside SqliteQueueStore::migrate. Only the hunk
# header (the impl line) names it.
start "queue: a change inside the SQLite store's migrate"
put runkon-queue/src/sqlite.rs <<'RS'
impl SchemaStore for SqliteQueueStore {
    fn schema_version(&self) -> Result<SchemaVersions, QueueError> {
        let conn = self.lock()?;
        schema_versions(&conn, "schema_version")
    }

    fn migrate(&self) -> Result<(), QueueError> {
        let op = "migrate";
        self.write(op, |conn| {
            conn.execute_batch(ddl()).map_err(db_err(op, "create the tables"))?;
            Ok(())
        })
    }
}
RS
base
put runkon-queue/src/sqlite.rs <<'RS'
impl SchemaStore for SqliteQueueStore {
    fn schema_version(&self) -> Result<SchemaVersions, QueueError> {
        let conn = self.lock()?;
        schema_versions(&conn, "schema_version")
    }

    fn migrate(&self) -> Result<(), QueueError> {
        let op = "migrate";
        self.write(op, |conn| {
            conn.execute_batch(ddl()).map_err(db_err(op, "create the queue tables"))?;
            Ok(())
        })
    }
}
RS
run
assert_emits
finish

# --- runkon-pool: a change inside SqlitePoolStore::migrate.
start "pool: a change inside the SQLite store's migrate"
put runkon-pool/src/sqlite.rs <<'RS'
impl SchemaStore for SqlitePoolStore {
    fn schema_version(&self) -> Result<SchemaVersions, PoolError> {
        let conn = self.lock()?;
        schema_versions(&conn, "schema_version")
    }

    fn migrate(&self) -> Result<(), PoolError> {
        let op = "migrate";
        let conn = self.lock()?;
        let tx = immediate(&conn, op)?;
        tx.execute_batch(ddl()).map_err(db_err(op, "create the tables"))?;
        tx.commit().map_err(db_err(op, "commit"))
    }
}
RS
base
put runkon-pool/src/sqlite.rs <<'RS'
impl SchemaStore for SqlitePoolStore {
    fn schema_version(&self) -> Result<SchemaVersions, PoolError> {
        let conn = self.lock()?;
        schema_versions(&conn, "schema_version")
    }

    fn migrate(&self) -> Result<(), PoolError> {
        let op = "migrate";
        let conn = self.lock()?;
        let tx = immediate(&conn, op)?;
        tx.execute_batch(ddl()).map_err(db_err(op, "create the pool tables"))?;
        tx.commit().map_err(db_err(op, "commit"))
    }
}
RS
run
assert_emits
finish

# --- schema version bumps.
start "queue: a QUEUE_SCHEMA_VERSION bump"
put runkon-queue/src/schema.rs <<'RS'
pub const QUEUE_SCHEMA_VERSION: i64 = 2;
RS
base
put runkon-queue/src/schema.rs <<'RS'
pub const QUEUE_SCHEMA_VERSION: i64 = 3;
RS
run
assert_emits
finish

start "pool: a POOL_SCHEMA_VERSION bump"
put runkon-pool/src/schema.rs <<'RS'
pub const POOL_SCHEMA_VERSION: i64 = 1;
RS
base
put runkon-pool/src/schema.rs <<'RS'
pub const POOL_SCHEMA_VERSION: i64 = 2;
RS
run
assert_emits
finish

# --- non-schema code in the two crates: no marker.
start "queue and pool: non-schema changes"
put runkon-queue/src/phase.rs <<'RS'
pub fn next_phase(phases: &[String], current: usize) -> Option<&String> {
    phases.get(current + 1)
}
RS
put runkon-pool/src/types.rs <<'RS'
pub fn is_expired(lease_until: i64, now: i64) -> bool {
    lease_until < now
}
RS
base
put runkon-queue/src/phase.rs <<'RS'
pub fn next_phase(phases: &[String], current: usize) -> Option<&String> {
    phases.get(current.saturating_add(1))
}
RS
put runkon-pool/src/types.rs <<'RS'
pub fn is_expired(lease_until: i64, now: i64) -> bool {
    lease_until <= now
}
RS
run
assert_silent
finish

start "queue: the in-memory store's migrate"
put runkon-queue/src/memory.rs <<'RS'
impl SchemaStore for InMemoryQueueStore {
    fn migrate(&self) -> Result<(), QueueError> {
        let mut state = self.lock()?;
        state.migrated = true;
        Ok(())
    }
}
RS
base
put runkon-queue/src/memory.rs <<'RS'
impl SchemaStore for InMemoryQueueStore {
    fn migrate(&self) -> Result<(), crate::QueueError> {
        let mut state = self.lock()?;
        state.migrated = state.version > 0;
        Ok(())
    }
}
RS
run
assert_silent
finish

# --- runkon-flow: unchanged behaviour.
start "flow: a column line inside CANONICAL_SCHEMA_DDL"
put runkon-flow/src/persistence_sqlite.rs <<'RS'
pub const CANONICAL_SCHEMA_DDL: &str = "
    create table if not exists workflow_runs (
        id text primary key,
        label text
    );
";
RS
base
put runkon-flow/src/persistence_sqlite.rs <<'RS'
pub const CANONICAL_SCHEMA_DDL: &str = "
    create table if not exists workflow_runs (
        id text primary key,
        label text,
        note text
    );
";
RS
run
assert_emits
finish

start "flow: an upper-case SQL line"
put runkon-flow/src/persistence_sqlite.rs <<'RS'
fn load_label(conn: &Connection, id: &str) -> Result<String> {
    conn.query_row(
        "SELECT label FROM workflow_runs WHERE id = ?1",
        params![id],
        |row| row.get(0),
    )
}
RS
base
put runkon-flow/src/persistence_sqlite.rs <<'RS'
fn load_label(conn: &Connection, id: &str) -> Result<String> {
    conn.query_row(
        "SELECT label, status FROM workflow_runs WHERE id = ?1",
        params![id],
        |row| row.get(0),
    )
}
RS
run
assert_emits
finish

start "flow: a RUN_COLUMNS change"
put runkon-flow/src/constants.rs <<'RS'
pub const RUN_COLUMNS: &str = "id, status";
RS
base
put runkon-flow/src/constants.rs <<'RS'
pub const RUN_COLUMNS: &str = "id, status, label";
RS
run
assert_emits
finish

start "flow: a logic change"
put runkon-flow/src/engine.rs <<'RS'
fn max_retries() -> u32 {
    3
}
RS
base
put runkon-flow/src/engine.rs <<'RS'
fn max_retries() -> u32 {
    4
}
RS
run
assert_silent
finish

# --- outside the crates' src: tests/ stays out of scope.
start "queue: a runkon_queue_items line under tests/"
put runkon-queue/tests/store.rs <<'RS'
fn count_items(conn: &Connection) -> i64 {
    count(conn, "select count(*) from runkon_queue_items")
}
RS
base
put runkon-queue/tests/store.rs <<'RS'
fn count_items(conn: &Connection) -> i64 {
    count(conn, "select count(id) from runkon_queue_items")
}
RS
run
assert_silent
finish

if [[ $failures -gt 0 ]]; then
  echo "${failures} case(s) failed"
  exit 1
fi
echo "all cases passed"
