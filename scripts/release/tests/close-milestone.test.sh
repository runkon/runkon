#!/usr/bin/env bash
# Tests for scripts/release/close-milestone.sh, with a stubbed gh on PATH.
#
# Usage: scripts/release/tests/close-milestone.test.sh
#
# Requires: bash, jq.
set -euo pipefail

script="$(cd "$(dirname "$0")/.." && pwd)/close-milestone.sh"

tmp=$(mktemp -d)
trap 'rm -rf "${tmp}"' EXIT

# The stub logs each call's arguments on one line and answers by API path:
# milestones list -> $FIXTURE_MILESTONES, issues list -> $FIXTURE_ISSUES,
# PATCH -> {}. It fails every call when STUB_FAIL=1.
mkdir -p "${tmp}/bin"
cat >"${tmp}/bin/gh" <<'STUB'
#!/usr/bin/env bash
echo "$*" >>"${STUB_LOG}"
if [[ "${STUB_FAIL:-0}" == "1" ]]; then
  echo "gh: HTTP 500: stubbed failure" >&2
  exit 1
fi
for arg in "$@"; do
  case "$arg" in
    PATCH) echo '{}'; exit 0 ;;
    */milestones\?*) cat "${FIXTURE_MILESTONES}"; exit 0 ;;
    */issues\?*) cat "${FIXTURE_ISSUES}"; exit 0 ;;
  esac
done
echo "gh stub: unexpected call: $*" >&2
exit 1
STUB
chmod +x "${tmp}/bin/gh"

export PATH="${tmp}/bin:${PATH}"
export GITHUB_REPOSITORY=runkon/runkon
export STUB_LOG="${tmp}/gh.log"
export GITHUB_STEP_SUMMARY="${tmp}/summary.md"
export FIXTURE_MILESTONES="${tmp}/milestones.json"
export FIXTURE_ISSUES="${tmp}/issues.json"

failures=0
case_name=""
case_ok=1
out=""
status=0

fail() {
  echo "  $*"
  case_ok=0
}

start() {
  case_name=$1
  case_ok=1
  : >"${STUB_LOG}"
  : >"${GITHUB_STEP_SUMMARY}"
  echo '[]' >"${FIXTURE_MILESTONES}"
  echo '[]' >"${FIXTURE_ISSUES}"
  unset STUB_FAIL
}

run() {
  status=0
  out=$("${script}" "$@" 2>&1) || status=$?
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

assert_status() {
  [[ $status -eq $1 ]] || fail "expected exit $1, got ${status}"
}

assert_output_contains() {
  [[ "$out" == *"$1"* ]] || fail "expected output to contain: $1"
}

assert_log_contains() {
  grep -qF -- "$1" "${STUB_LOG}" || fail "expected a gh call containing: $1"
}

assert_log_lacks() {
  if grep -qF -- "$1" "${STUB_LOG}"; then fail "expected no gh call containing: $1"; fi
}

assert_summary_contains() {
  grep -qF -- "$1" "${GITHUB_STEP_SUMMARY}" || fail "expected the summary to contain: $1"
}

assert_summary_empty() {
  [[ ! -s "${GITHUB_STEP_SUMMARY}" ]] || fail "expected an empty summary"
}

# --- open with no open issues: closed. The match is on the second page, beside
# near-miss titles, so this also checks pagination and exact matching.
start "closes an open milestone with no open issues"
cat >"${FIXTURE_MILESTONES}" <<'JSON'
[{"number": 16, "title": "0.17.0-alpha", "state": "closed", "open_issues": 0},
 {"number": 20, "title": "0.18.0-alpha.1", "state": "open", "open_issues": 3}]
[{"number": 21, "title": "0.18.0", "state": "open", "open_issues": 0},
 {"number": 17, "title": "0.18.0-alpha", "state": "open", "open_issues": 0}]
JSON
run 0.18.0-alpha
assert_status 0
assert_output_contains "closed milestone 0.18.0-alpha (#17)"
assert_log_contains "--paginate repos/runkon/runkon/milestones?state=all&per_page=100"
assert_log_contains "-X PATCH repos/runkon/runkon/milestones/17 -f state=closed"
assert_log_lacks "milestones/20"
assert_log_lacks "milestones/21"
assert_log_lacks "issues?"
assert_summary_empty
finish

# --- already closed: reported, nothing sent.
start "reports an already-closed milestone"
cat >"${FIXTURE_MILESTONES}" <<'JSON'
[{"number": 17, "title": "0.18.0-alpha", "state": "closed", "open_issues": 0}]
JSON
run 0.18.0-alpha
assert_status 0
assert_output_contains "already closed"
assert_log_lacks "PATCH"
assert_summary_empty
finish

# --- open issues remain: left open, listed in the summary, warned.
start "leaves a milestone with open issues open and lists them"
cat >"${FIXTURE_MILESTONES}" <<'JSON'
[{"number": 17, "title": "0.18.0-alpha", "state": "open", "open_issues": 2}]
JSON
cat >"${FIXTURE_ISSUES}" <<'JSON'
[{"number": 294, "title": "release.yml: close the milestone"}]
[{"number": 300, "title": "a pull request", "pull_request": {"url": "x"}}]
JSON
run 0.18.0-alpha
assert_status 0
assert_output_contains "::warning::"
assert_log_contains "--paginate repos/runkon/runkon/issues?milestone=17&state=open&per_page=100"
assert_log_lacks "PATCH"
assert_summary_contains "### Milestone 0.18.0-alpha left open"
assert_summary_contains "- #294 release.yml: close the milestone"
assert_summary_contains "- #300 a pull request (PR)"
finish

# --- no milestone with that title: warned, nothing else.
start "warns when no milestone has the title"
cat >"${FIXTURE_MILESTONES}" <<'JSON'
[{"number": 16, "title": "0.17.0-alpha", "state": "closed", "open_issues": 0}]
JSON
run 0.18.0-alpha
assert_status 0
assert_output_contains "::warning::"
assert_output_contains "0.18.0-alpha"
assert_log_lacks "PATCH"
assert_log_lacks "issues?"
assert_summary_empty
finish

# --- a failing gh call: non-zero exit.
start "exits non-zero when a gh call fails"
export STUB_FAIL=1
run 0.18.0-alpha
[[ $status -ne 0 ]] || fail "expected a non-zero exit, got 0"
assert_log_lacks "PATCH"
finish

# --- missing argument: usage, exit 2.
start "exits 2 without a version"
run
assert_status 2
assert_output_contains "usage:"
[[ ! -s "${STUB_LOG}" ]] || fail "expected no gh calls"
finish

if [[ $failures -gt 0 ]]; then
  echo "${failures} case(s) failed"
  exit 1
fi
echo "all cases passed"
