#!/usr/bin/env bash
# Run the tests with their SQL recorded, then check the query plan of every recorded statement
# (docs/development.md, "Query plan check"). CI's Test job does the same in its own steps.
#
# Usage: scripts/check-query-plans.sh [-p CRATE]...
#   Without -p it runs the whole suite, with CI's features, and an exception that matches no
#   recorded statement is an error. With -p it tests those crates only, with the features
#   .conductor/verify.toml gives them, and leaves that check out.
# Exit: 0 every plan passes, 1 a violation or a stale exception, 2 the check couldn't run (a usage
# error, failing tests or a failed build).
set -uo pipefail

usage() {
  echo "usage: $0 [-p CRATE]..." >&2
  exit 2
}

# The features of each crate's tests, as in .conductor/verify.toml's [features].
features_of() {
  case "$1" in
    runkon-flow) echo "runkon-flow/test-utils,runkon-flow/sqlite,runkon-flow/utoipa" ;;
    runkon-http) echo "runkon-http/utoipa" ;;
    runkon-ops) echo "runkon-ops/utoipa" ;;
    runkon-pool) echo "runkon-pool/sqlite,runkon-pool/utoipa" ;;
    runkon-queue) echo "runkon-queue/sqlite,runkon-queue/utoipa" ;;
    runkon-runtimes) echo "runkon-runtimes/utoipa" ;;
    runkon-anthropic | runkon-flow-executors | runkon-google | runkon-notify) echo "$1/test-utils" ;;
    *) echo "" ;;
  esac
}

select=()
features=""
while [ $# -gt 0 ]; do
  [ "$1" = -p ] && [ $# -ge 2 ] || usage
  select+=(-p "$2")
  f=$(features_of "$2")
  if [ -n "$f" ]; then features="${features:+$features,}$f"; fi
  shift 2
done
full=()
if [ ${#select[@]} -eq 0 ]; then
  select=(--workspace)
  # As CI's Test job runs the suite.
  features="runkon-flow/test-utils,runkon-flow/sqlite,runkon-http/utoipa,runkon-ops/utoipa,runkon-pool/sqlite,runkon-pool/utoipa,runkon-queue/sqlite,runkon-queue/utoipa,runkon-runtimes/utoipa"
  full=(--full)
fi
feature_args=()
if [ -n "$features" ]; then feature_args=(--features "$features"); fi

cd "$(dirname "$0")/.." || exit 2
target=$(cargo metadata --no-deps --format-version 1 |
  sed -n 's/.*"target_directory":"\([^"]*\)".*/\1/p')
if [ -z "$target" ]; then
  echo "error: check-query-plans: cannot read the target directory from cargo metadata" >&2
  exit 2
fi
out="$target/query-plans"
mkdir -p "$out" || exit 2
records=$(mktemp -d "${TMPDIR:-/tmp}/check-query-plans.XXXXXX") || exit 2
trap 'rm -rf "$records"' EXIT

echo "Running the tests with their SQL recorded (log: $out/test.log)"
# "${x[@]+…}": bash 3.2 (macOS) treats an empty array as unset under `set -u`.
if ! RUNKON_SQL_RECORD_DIR="$records" cargo test --locked "${select[@]}" \
  ${feature_args[@]+"${feature_args[@]}"} >"$out/test.log" 2>&1; then
  tail -n 60 "$out/test.log"
  echo "error: check-query-plans: the tests failed, so the plans were not checked (log: $out/test.log)" >&2
  exit 2
fi

# A full run built the binary with the tests. Otherwise build it; it needs no features.
if [ ${#full[@]} -eq 0 ]; then
  cargo build --locked -p runkon-query-plans --bin check-query-plans || exit 2
fi

"$target/debug/check-query-plans" --records "$records" \
  --report "$out/report.txt" ${full[@]+"${full[@]}"}
status=$?
[ "$status" -eq 2 ] || echo "Full report: $out/report.txt"
exit "$status"
