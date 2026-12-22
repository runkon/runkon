#!/usr/bin/env bash
set -euo pipefail

# Emits has_db_migrations when the diff changes a SQLite schema or the SQL
# that runs against it (#182, #298). runkon has no migrations directory: each
# crate's schema lives in Rust source.
#
# - runkon-flow: CANONICAL_SCHEMA_DDL, create_canonical_schema and the
#   migrate_v* functions in runkon-flow/src/persistence_sqlite.rs, and the
#   shared column lists in constants.rs.
# - runkon-pool: POOL_SCHEMA_DDL and SqlitePoolStore::migrate in
#   runkon-pool/src/sqlite.rs, POOL_SCHEMA_VERSION in schema.rs.
# - runkon-queue: QUEUE_SCHEMA_DDL, MIGRATIONS and SqliteQueueStore::migrate in
#   runkon-queue/src/sqlite.rs, QUEUE_SCHEMA_VERSION in schema.rs.
#
# Matching those files by path would run the reviewer on nearly every
# persistence PR, so detection reads the changed content of each crate's src
# instead. `fn migrate` is matched only in the two sqlite.rs files: the
# in-memory stores (memory.rs) have a migrate too, with no schema behind it.
#
# This is a keyword heuristic. A false positive (SQL in a test fixture) costs
# one reviewer run. A miss is possible when a changed line inside a multi-line
# SQL string carries no keyword and its hunk header is an `impl` line.
#
# BASE_BRANCH, SCOPE, SINCE and SCOPE_PATHS are injected by the workflow (see
# detect-workflow-changes.sh). lib-diff-range.sh's resolve_diff_range and
# changed_files_to read SCOPE_PATHS: a conflict-resolution re-review limits the
# changed files to it (#4211), and the per-file diffs below follow that list.
# lib-diff-range.sh comes from the pipeline base; lib_path finds it (conductor 0.25.0+).
# shellcheck source=lib-path.sh
source "$(d=$(dirname "${BASH_SOURCE[0]}"); [ -f "$d/lib-path.sh" ] && echo "$d/lib-path.sh" \
  || echo "${CONDUCTOR_PIPELINE_BASE:-/nonexistent}/scripts/lib-path.sh")"
# shellcheck source=lib-diff-range.sh
source "$(lib_path lib-diff-range.sh)"
resolve_diff_range

# runkon-flow's schema identifiers, then upper-case SQL (word-bounded, so
# DEFAULT_TIMEOUT and similar constants don't match).
readonly SCHEMA_PATTERN='(CANONICAL_SCHEMA_DDL|SCHEMA_HISTORY_DDL|create_canonical_schema|migrate_v[0-9]+|record_version|runkon_flow_schema_versions|step_roles!|role_check!|ROLE_CHECK|RUN_COLUMNS|STEP_COLUMNS|sqlite_master)'
readonly SQL_PATTERN='\b((CREATE|ALTER|DROP) +(TABLE|INDEX|UNIQUE|TRIGGER|VIEW)|PRAGMA|INSERT( OR [A-Z]+)? +INTO|UPDATE +[a-z_]+ +SET|DELETE +FROM|SELECT|FROM|WHERE|JOIN|SET|REFERENCES|CHECK *\(|ON +CONFLICT|NOT +NULL|PRIMARY +KEY|TEXT|INTEGER|REAL|BLOB)\b'
# runkon-pool's and runkon-queue's tables (by prefix, so a new table needs no
# edit here), DDL, version constants and column lists. Word-bounded, so a name
# that only contains one (MIGRATIONS_FOO) doesn't match.
readonly POOL_QUEUE_PATTERN='\b(runkon_(pool|queue)_[a-z_]+|POOL_SCHEMA_DDL|QUEUE_SCHEMA_DDL|POOL_SCHEMA_VERSION|QUEUE_SCHEMA_VERSION|MIGRATIONS|refuse_newer_schema|stored_schema_version|PLACE_COLUMNS|WAITER_COLUMNS|RUNNER_COLUMNS|ITEM_COLUMNS|CHILD_TABLES)\b'
# The SQLite stores' migrate, in their sqlite.rs only. migrate is an indented
# method, so for a change inside its body git's hunk header shows the enclosing
# `impl SchemaStore for Sqlite...Store {` line, not `fn migrate`.
readonly SQLITE_MIGRATE_PATTERN='\bfn migrate\b|impl SchemaStore for Sqlite(Pool|Queue)Store\b'

# -z gives NUL-separated, unquoted names. Command substitution would drop the
# NULs, so go through a temp file.
diff_tmp=$(mktemp)
hunk_tmp=$(mktemp)
trap 'rm -f "$diff_tmp" "$hunk_tmp"' EXIT
changed_files_to "$diff_tmp"

matched=()
while IFS= read -r -d '' file; do
  [[ -z "$file" ]] && continue
  case "$file" in
    runkon-flow/src/*.rs|runkon-flow/src/**/*.rs) ;;
    runkon-pool/src/*.rs|runkon-queue/src/*.rs) ;;
    *) continue ;;
  esac
  # Never an empty alternative: `a|` would match every line.
  pattern="${SCHEMA_PATTERN}|${POOL_QUEUE_PATTERN}|${SQL_PATTERN}"
  case "$file" in
    runkon-pool/src/sqlite.rs|runkon-queue/src/sqlite.rs)
      pattern="${pattern}|${SQLITE_MIGRATE_PATTERN}" ;;
  esac
  # A failed diff must fail the step, so the reviewer is never skipped
  # silently; hence a temp file rather than a pipe.
  if ! git diff -U0 --no-color "${DIFF_ARGS[@]}" -- "$file" > "$hunk_tmp"; then
    echo "ERROR: git diff ${DIFF_ARGS[*]} -- $file failed." >&2
    exit 1
  fi
  # Changed lines, plus hunk headers: git puts the enclosing column-0 line
  # (the CREATE TABLE of a DDL string, an fn, a const) after the second @@,
  # which catches a bare column line edited inside the DDL.
  # The last grep must read all its input (no -q): under pipefail an early
  # exit would SIGPIPE an upstream grep and a real match would read as none.
  # Every stage failing to match is a plain "no match", which is what the
  # `if` wants.
  if grep -E '^([+-]|@@ )' "$hunk_tmp" | grep -vE '^(\+\+\+|---) ' \
      | grep -E "${pattern}" > /dev/null; then
    matched+=("$file")
  fi
done < "$diff_tmp"

# jq escapes every character in the file names; a hand-built JSON string would
# be invalid for names with quotes or backslashes and the engine would drop the
# markers without any error.
emit() {
  echo "<<<FLOW_OUTPUT>>>"
  jq -cn --argjson markers "$1" --arg ctx "$2" '{markers: $markers, context: $ctx}'
  echo "<<<END_FLOW_OUTPUT>>>"
}

count=${#matched[@]}
if [ "$count" -gt 0 ]; then
  file_list=$(IFS=", "; echo "${matched[*]}")
  emit '["has_db_migrations"]' "Found schema/SQL changes in ${count} file(s) in ${DIFF_DESC}: ${file_list}"
else
  emit '[]' "No schema or SQL changes in ${DIFF_DESC}"
fi
