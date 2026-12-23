#!/usr/bin/env bash
# Tests for runkon's release hook scripts (#410): release-check-runkon.sh, the changelog label
# in lib-runkon-release.sh, release-version-commit.sh, release-publish.sh and the
# release-test-*.sh steps. They run on throwaway git repos with stubbed gh and cargo on PATH.
#
# Usage: .conductor/tests/release-hooks.test.sh
#
# Requires: bash, git, jq.
set -euo pipefail

root="$(cd "$(dirname "$0")/../.." && pwd)"
scripts="${root}/.conductor/scripts"

tmp=$(mktemp -d)
trap 'rm -rf "${tmp}"' EXIT

# The gh stub logs each call's arguments on one line and answers by subcommand:
#   api (milestones)         $FIXTURE_MILESTONES, titles one per line (gh's --jq output)
#   issue list / pr list     $FIXTURE_ISSUES / $FIXTURE_PRS (JSON)
#   release view --json isDraft
#                            $FIXTURE_RELEASE: "none" is not found, else the isDraft value
#   release view --json url  the release's URL
#   workflow run             ok
#   run list                 $FIXTURE_RUNS_BEFORE until a `workflow run` call, then $FIXTURE_RUNS
#   run view                 the run's URL
#   run watch                exits $FIXTURE_WATCH_STATUS
#   release edit             ok
# It fails every call when GH_FAIL=1.
mkdir -p "${tmp}/bin"
cat >"${tmp}/bin/gh" <<'STUB'
#!/usr/bin/env bash
echo "$*" >>"${STUB_LOG}"
if [[ "${GH_FAIL:-0}" == "1" ]]; then
  echo "gh: HTTP 500: stubbed failure" >&2
  exit 1
fi
case "$1 $2" in
  "api "*) cat "${FIXTURE_MILESTONES}" ;;
  "issue list") cat "${FIXTURE_ISSUES}" ;;
  "pr list") cat "${FIXTURE_PRS}" ;;
  "release view")
    if [[ "$*" == *isDraft* ]]; then
      if [[ "${FIXTURE_RELEASE}" == none ]]; then echo "release not found" >&2; exit 1; fi
      echo "${FIXTURE_RELEASE}"
    else
      echo "https://github.com/runkon/runkon/releases/tag/$3"
    fi ;;
  "workflow run") ;;
  "run list")
    if grep -q '^workflow run' "${STUB_LOG}"; then cat "${FIXTURE_RUNS}"; else cat "${FIXTURE_RUNS_BEFORE}"; fi ;;
  "run view") echo "https://github.com/runkon/runkon/actions/runs/$3" ;;
  "run watch") exit "${FIXTURE_WATCH_STATUS:-0}" ;;
  "release edit") ;;
  *) echo "gh stub: unexpected call: $*" >&2; exit 1 ;;
esac
STUB
# The cargo stub logs each call. It fails unless CARGO_OK=1, so a dry run that calls it fails.
cat >"${tmp}/bin/cargo" <<'STUB'
#!/usr/bin/env bash
echo "$*" >>"${CARGO_LOG}"
if [[ "${CARGO_OK:-0}" != "1" ]]; then
  echo "cargo stub: stubbed failure" >&2
  exit 101
fi
echo "test result: ok. 3 passed; 0 failed; 0 ignored"
echo "test result: ok. 2 passed; 0 failed; 0 ignored"
STUB
chmod +x "${tmp}/bin/gh" "${tmp}/bin/cargo"

export PATH="${tmp}/bin:${PATH}"
export STUB_LOG="${tmp}/gh.log"
export CARGO_LOG="${tmp}/cargo.log"
export SCRIPTS_LOG="${tmp}/scripts.log"
export FIXTURE_MILESTONES="${tmp}/milestones.txt"
export FIXTURE_ISSUES="${tmp}/issues.json"
export FIXTURE_PRS="${tmp}/prs.json"
export FIXTURE_RUNS_BEFORE="${tmp}/runs-before.json"
export FIXTURE_RUNS="${tmp}/runs.json"
export RR_POLL_SECONDS=0
export RR_POLL_TRIES=2
# Keep the user's git config (signing, hooks, a default branch) out of the fixture repos.
export GIT_CONFIG_GLOBAL=/dev/null
export GIT_CONFIG_NOSYSTEM=1
export GIT_AUTHOR_NAME=fixture GIT_AUTHOR_EMAIL=fixture@example.com
export GIT_COMMITTER_NAME=fixture GIT_COMMITTER_EMAIL=fixture@example.com
unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE

failures=0
case_name=""
case_ok=1
out=""
status=0
repo=""
repos=0

fail() {
  echo "  $*"
  case_ok=0
}

# start NAME: reset the stubs and the hook inputs for a case.
start() {
  case_name=$1
  case_ok=1
  out=""
  status=0
  : >"${STUB_LOG}"
  : >"${CARGO_LOG}"
  : >"${SCRIPTS_LOG}"
  printf '0.23.0-alpha\n0.24.0-alpha\n' >"${FIXTURE_MILESTONES}"
  echo '[]' >"${FIXTURE_ISSUES}"
  echo '[]' >"${FIXTURE_PRS}"
  echo '[]' >"${FIXTURE_RUNS_BEFORE}"
  echo '[]' >"${FIXTURE_RUNS}"
  export FIXTURE_RELEASE=none
  export VERSION=0.24.0-alpha
  export RELEASE_BRANCH=release/0.24.0-alpha
  export DEFAULT_BRANCH=main
  export REPO=runkon/runkon
  export MERGE_COMMIT=""
  export DRY_RUN=false
  unset GH_FAIL CARGO_OK FIXTURE_WATCH_STATUS FIXTURE_BUMP_FAIL
}

# make_repo KIND: a fresh fixture repo in $repo with one crate, runkon-flow, and its
# CHANGELOG.md. KIND "real" copies the real scripts/release/changelog.sh; "stub" puts stubs of
# changelog.sh and bump.sh there that log their arguments to $SCRIPTS_LOG and edit a file
# (bump.sh fails with FIXTURE_BUMP_FAIL=1). Fragments are added with fragment.
make_repo() {
  repos=$((repos + 1))
  repo="${tmp}/repo${repos}"
  mkdir -p "${repo}/scripts/release" "${repo}/runkon-flow"
  git -C "${repo}" init -q -b release/0.24.0-alpha
  printf '# Changelog\n\n## 0.23.0 — Breaking\n\n- **Added:** x.\n' >"${repo}/runkon-flow/CHANGELOG.md"
  printf '[workspace.package]\nversion = "0.23.0-alpha"\n' >"${repo}/Cargo.toml"
  if [[ $1 == real ]]; then
    cp "${root}/scripts/release/changelog.sh" "${repo}/scripts/release/changelog.sh"
  else
    cat >"${repo}/scripts/release/changelog.sh" <<'STUB'
#!/usr/bin/env bash
echo "changelog.sh $*" >>"${SCRIPTS_LOG}"
printf '\n## %s — %s\n' "$1" "$2" >>runkon-flow/CHANGELOG.md
STUB
    cat >"${repo}/scripts/release/bump.sh" <<'STUB'
#!/usr/bin/env bash
echo "bump.sh $*" >>"${SCRIPTS_LOG}"
printf '[workspace.package]\nversion = "%s"\n' "$1" >Cargo.toml
if [[ "${FIXTURE_BUMP_FAIL:-0}" == "1" ]]; then
  echo "error: stubbed bump failure" >&2
  exit 1
fi
STUB
  fi
  chmod +x "${repo}"/scripts/release/*.sh
  git -C "${repo}" add -A
  git -C "${repo}" commit -q -m "base"
}

# fragment ISSUE CONTENT: add runkon-flow/changelog.d/ISSUE.md to $repo, committed.
fragment() {
  mkdir -p "${repo}/runkon-flow/changelog.d"
  printf '%s\n' "$2" >"${repo}/runkon-flow/changelog.d/$1.md"
  git -C "${repo}" add -A
  git -C "${repo}" commit -q -m "fragment $1"
}

# run SCRIPT: run .conductor/scripts/SCRIPT in $repo, stdout and stderr in $out.
run() {
  status=0
  out=$(cd "${repo}" && "${scripts}/$1" 2>&1) || status=$?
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

# assert_refused TEXT: exit 1 and a last line `FLOW_STOP: release: …` containing TEXT.
assert_refused() {
  local last
  last=$(tail -n 1 <<<"${out}")
  assert_status 1
  [[ "${last}" == "FLOW_STOP: release: "* ]] || fail "expected the last line to be FLOW_STOP, got: ${last}"
  [[ "${last}" == *"$1"* ]] || fail "expected the FLOW_STOP line to contain: $1"
}

# flow_field FIELD: FIELD of the FLOW_OUTPUT block in $out.
flow_field() {
  sed -n '/^<<<FLOW_OUTPUT>>>$/,/^<<<END_FLOW_OUTPUT>>>$/p' <<<"${out}" | sed '1d;$d' \
    | jq -r --arg f "$1" '.[$f] // empty' 2>/dev/null || true
}

assert_field_contains() {
  local v
  v=$(flow_field "$1")
  [[ "$v" == *"$2"* ]] || fail "expected FLOW_OUTPUT .$1 to contain: $2 (got: $v)"
}

assert_log_contains() {
  grep -qF -- "$2" "$1" || fail "expected a call in $(basename "$1") containing: $2"
}

assert_log_lacks() {
  if grep -qF -- "$2" "$1"; then fail "expected no call in $(basename "$1") containing: $2"; fi
}

assert_log_empty() {
  [[ ! -s "$1" ]] || fail "expected no calls in $(basename "$1"), got: $(cat "$1")"
}

assert_clean_tree() {
  [[ -z "$(git -C "${repo}" status --porcelain)" ]] \
    || fail "expected a clean tree, got: $(git -C "${repo}" status --porcelain | tr '\n' ' ')"
}

head_subject() { git -C "${repo}" log -1 --format=%s; }

label_of() { bash -c 'source "$1"; rr_changelog_label "$2"' _ "${scripts}/lib-runkon-release.sh" "$1"; }

# ---------------------------------------------------------------------------------------------
# hook-release-check

start "check: passes with no open issue, no open PR and good fragments"
make_repo real
fragment 410 "- **Added:** release hooks."
run release-check-runkon.sh
assert_status 0
assert_field_contains context "milestone 0.24.0-alpha: no open issues"
assert_field_contains context "no PRs into release/0.24.0-alpha"
assert_field_contains context "1 fragment(s) OK"
assert_log_contains "${STUB_LOG}" "issue list --repo runkon/runkon --milestone 0.24.0-alpha --state open"
assert_log_contains "${STUB_LOG}" "pr list --repo runkon/runkon --base release/0.24.0-alpha --state open"
finish

start "check: refuses with an open milestone issue, naming it"
make_repo real
fragment 410 "- **Added:** release hooks."
echo '[{"number": 426, "title": "refuse what a paired host has not validated"}]' >"${FIXTURE_ISSUES}"
run release-check-runkon.sh
assert_refused "milestone 0.24.0-alpha has open issues: #426 refuse what a paired host has not validated"
finish

start "check: refuses with a PR open into the release branch"
make_repo real
echo '[{"number": 430, "title": "a late fix"}]' >"${FIXTURE_PRS}"
run release-check-runkon.sh
assert_refused "PRs open into release/0.24.0-alpha: #430 a late fix"
finish

start "check: refuses with a broken changelog fragment"
make_repo real
fragment 410 "- **Added:** release hooks."
fragment 411 $'# A heading\nno bullet'
run release-check-runkon.sh
assert_refused "scripts/release/changelog.sh --check failed"
assert_refused "runkon-flow/changelog.d/411.md: first line must start with '- '"
finish

start "check: refuses when no milestone has the version's title"
make_repo real
printf '0.23.0-alpha\n0.24.0\n' >"${FIXTURE_MILESTONES}"
run release-check-runkon.sh
assert_refused "no milestone titled 0.24.0-alpha"
assert_log_lacks "${STUB_LOG}" "issue list"
finish

start "check: a failed gh call refuses, never passes"
make_repo real
export GH_FAIL=1
run release-check-runkon.sh
assert_refused "could not list the milestones"
assert_refused "could not list the PRs into release/0.24.0-alpha"
finish

start "check: reports every reason at once"
make_repo real
fragment 411 "no bullet"
echo '[{"number": 426, "title": "open"}]' >"${FIXTURE_ISSUES}"
echo '[{"number": 430, "title": "a late fix"}]' >"${FIXTURE_PRS}"
run release-check-runkon.sh
assert_refused "has open issues: #426 open; PRs open into release/0.24.0-alpha: #430 a late fix; scripts/release/changelog.sh --check failed"
finish

# ---------------------------------------------------------------------------------------------
# The changelog label and version

start "label: Breaking exactly when a fragment has a Changed (breaking) entry"
d="${tmp}/label-breaking"
mkdir -p "${d}/runkon-flow/changelog.d" "${d}/runkon-pool/changelog.d"
printf -- '- **Fixed:** a fix.\n' >"${d}/runkon-flow/changelog.d/1.md"
printf -- '- **Added:** a thing.\n- **Changed (breaking):** `Foo` has a new field; set it.\n' \
  >"${d}/runkon-pool/changelog.d/2.md"
[[ "$(label_of "${d}")" == Breaking ]] || fail "expected Breaking, got $(label_of "${d}")"
finish

start "label: not Breaking for Changed, or for the word in prose"
d="${tmp}/label-changed"
mkdir -p "${d}/runkon-flow/changelog.d"
printf -- '- **Changed:** no longer breaking anything.\n  A Changed (breaking) note in prose.\n' \
  >"${d}/runkon-flow/changelog.d/1.md"
printf -- '- **Fixed:** - **Changed (breaking):** quoted mid-line.\n' >"${d}/runkon-flow/changelog.d/2.md"
[[ "$(label_of "${d}")" == Added ]] || fail "expected Added, got $(label_of "${d}")"
finish

start "label: Fixed when every entry is Fixed"
d="${tmp}/label-fixed"
mkdir -p "${d}/runkon-flow/changelog.d" "${d}/runkon-queue/changelog.d"
printf -- '- **Fixed:** one.\n- **Fixed:** two.\n' >"${d}/runkon-flow/changelog.d/1.md"
printf -- '- **Fixed:** three.\n' >"${d}/runkon-queue/changelog.d/2.md"
[[ "$(label_of "${d}")" == Fixed ]] || fail "expected Fixed, got $(label_of "${d}")"
finish

start "label: Added for a mix of non-breaking entries"
d="${tmp}/label-added"
mkdir -p "${d}/runkon-flow/changelog.d"
printf -- '- **Fixed:** one.\n' >"${d}/runkon-flow/changelog.d/1.md"
printf -- '- **Added:** two.\n' >"${d}/runkon-flow/changelog.d/2.md"
[[ "$(label_of "${d}")" == Added ]] || fail "expected Added, got $(label_of "${d}")"
finish

start "version: the changelog version drops the pre-release suffix"
v=$(bash -c 'source "$1"; rr_changelog_version 0.24.0-alpha' _ "${scripts}/lib-runkon-release.sh")
[[ "$v" == 0.24.0 ]] || fail "expected 0.24.0, got $v"
v=$(bash -c 'source "$1"; rr_changelog_version 0.24.0' _ "${scripts}/lib-runkon-release.sh")
[[ "$v" == 0.24.0 ]] || fail "expected 0.24.0, got $v"
if bash -c 'source "$1"; rr_changelog_version 0.24' _ "${scripts}/lib-runkon-release.sh" >/dev/null; then
  fail "expected 0.24 to be refused"
fi
finish

# ---------------------------------------------------------------------------------------------
# hook-release-version

start "version: skips when release: <version> is already HEAD"
make_repo stub
fragment 410 "- **Changed (breaking):** x."
git -C "${repo}" commit -q --allow-empty -m "release: 0.24.0-alpha"
before=$(git -C "${repo}" rev-parse HEAD)
run release-version-commit.sh
assert_status 0
assert_field_contains context "already HEAD"
assert_field_contains context "nothing to do"
[[ "$(git -C "${repo}" rev-parse HEAD)" == "${before}" ]] || fail "expected no new commit"
assert_log_empty "${SCRIPTS_LOG}"
finish

start "version: runs changelog.sh and bump.sh and commits release: <version>"
make_repo stub
fragment 410 "- **Added:** a thing."
fragment 411 $'- **Fixed:** a fix.\n- **Changed (breaking):** `Foo` changed; do this.'
run release-version-commit.sh
assert_status 0
assert_log_contains "${SCRIPTS_LOG}" "changelog.sh 0.24.0 Breaking"
assert_log_contains "${SCRIPTS_LOG}" "bump.sh 0.24.0-alpha"
[[ "$(head_subject)" == "release: 0.24.0-alpha" ]] || fail "expected HEAD 'release: 0.24.0-alpha', got '$(head_subject)'"
[[ -n "$(git -C "${repo}" diff --name-only HEAD~1 HEAD -- Cargo.toml)" ]] || fail "expected the commit to hold bump.sh's edit"
assert_clean_tree
assert_field_contains context "Made the version commit 'release: 0.24.0-alpha'"
assert_field_contains release_gate_note "Changelog label: Breaking (2 fragment(s))"
finish

start "version: a second run makes no second commit"
before=$(git -C "${repo}" rev-parse HEAD)
run release-version-commit.sh
assert_status 0
assert_field_contains context "nothing to do"
[[ "$(git -C "${repo}" rev-parse HEAD)" == "${before}" ]] || fail "expected no new commit"
assert_log_empty "${SCRIPTS_LOG}"
finish

start "version: the label is not Breaking without a Changed (breaking) entry"
make_repo stub
fragment 410 "- **Fixed:** a fix."
run release-version-commit.sh
assert_status 0
assert_log_contains "${SCRIPTS_LOG}" "changelog.sh 0.24.0 Fixed"
finish

start "version: a failing script refuses and leaves a clean tree"
make_repo stub
fragment 410 "- **Fixed:** a fix."
before=$(git -C "${repo}" rev-parse HEAD)
export FIXTURE_BUMP_FAIL=1
run release-version-commit.sh
assert_refused "scripts/release/bump.sh 0.24.0-alpha failed: error: stubbed bump failure"
[[ "$(git -C "${repo}" rev-parse HEAD)" == "${before}" ]] || fail "expected no new commit"
assert_clean_tree
finish

start "version: a dry run makes the commit locally"
make_repo stub
fragment 410 "- **Fixed:** a fix."
export DRY_RUN=true
run release-version-commit.sh
assert_status 0
[[ "$(head_subject)" == "release: 0.24.0-alpha" ]] || fail "expected HEAD 'release: 0.24.0-alpha', got '$(head_subject)'"
assert_field_contains context "[dry run]"
assert_log_empty "${STUB_LOG}"
finish

start "version: refuses an invalid version"
make_repo stub
export VERSION="{{release_version}}"
run release-version-commit.sh
assert_refused "no valid version"
assert_log_empty "${SCRIPTS_LOG}"
finish

# ---------------------------------------------------------------------------------------------
# hook-release-after-merge

start "after-merge: a dry run calls nothing"
make_repo stub
export DRY_RUN=true
run release-publish.sh
assert_status 0
assert_field_contains context "[dry run] Would start release.yml on main with version 0.24.0-alpha"
assert_log_empty "${STUB_LOG}"
finish

start "after-merge: starts release.yml, waits for it and marks the release the latest"
make_repo stub
export MERGE_COMMIT=abc1234def
cat >"${FIXTURE_RUNS}" <<'JSON'
[{"databaseId": 6, "createdAt": "2099-01-01T00:00:00Z", "headSha": "0ther", "status": "queued"},
 {"databaseId": 7, "createdAt": "2099-01-01T00:00:05Z", "headSha": "abc1234def", "status": "queued"}]
JSON
run release-publish.sh
assert_status 0
assert_log_contains "${STUB_LOG}" "workflow run release.yml --ref main -f version=0.24.0-alpha --repo runkon/runkon"
assert_log_contains "${STUB_LOG}" "run watch 7 --exit-status --repo runkon/runkon"
assert_log_contains "${STUB_LOG}" "release edit runkon-flow-v0.24.0-alpha --prerelease=false --latest --repo runkon/runkon"
assert_log_lacks "${STUB_LOG}" "run watch 6"
assert_field_contains context "https://github.com/runkon/runkon/actions/runs/7"
assert_field_contains context "Marked runkon-flow-v0.24.0-alpha the latest release"
assert_field_contains release_manual_step "milestone 0.24.0-alpha is closed"
finish

start "after-merge: a failed release.yml refuses with the run's URL and edits nothing"
make_repo stub
echo '[{"databaseId": 8, "createdAt": "2099-01-01T00:00:00Z", "headSha": "x", "status": "queued"}]' >"${FIXTURE_RUNS}"
export FIXTURE_WATCH_STATUS=1
run release-publish.sh
assert_refused "release.yml failed for 0.24.0-alpha: https://github.com/runkon/runkon/actions/runs/8"
assert_log_lacks "${STUB_LOG}" "release edit"
finish

start "after-merge: an existing release is not published again"
make_repo stub
export FIXTURE_RELEASE=false
run release-publish.sh
assert_status 0
assert_log_lacks "${STUB_LOG}" "workflow run"
assert_log_lacks "${STUB_LOG}" "run watch"
assert_log_contains "${STUB_LOG}" "release edit runkon-flow-v0.24.0-alpha --prerelease=false --latest"
assert_field_contains context "already exists"
finish

start "after-merge: waits on a release.yml run already going on the merge commit"
make_repo stub
export MERGE_COMMIT=abc1234def
echo '[{"databaseId": 5, "createdAt": "2026-12-22T10:00:00Z", "headSha": "abc1234def", "status": "in_progress"}]' \
  >"${FIXTURE_RUNS_BEFORE}"
run release-publish.sh
assert_status 0
assert_log_lacks "${STUB_LOG}" "workflow run"
assert_log_contains "${STUB_LOG}" "run watch 5 --exit-status"
assert_log_contains "${STUB_LOG}" "release edit"
finish

start "after-merge: refuses when the started run can't be found"
make_repo stub
run release-publish.sh
assert_refused "found no run of it"
assert_log_lacks "${STUB_LOG}" "release edit"
finish

# ---------------------------------------------------------------------------------------------
# hook-release-test

start "test: a dry run runs no cargo"
make_repo stub
export DRY_RUN=true
run release-test-suite.sh
assert_status 0
assert_field_contains context "[dry run]"
run release-test-publish.sh
assert_status 0
assert_field_contains context "[dry run]"
assert_log_empty "${CARGO_LOG}"
finish

start "test: runs the workspace tests with release.yml's features"
make_repo stub
export CARGO_OK=1
run release-test-suite.sh
assert_status 0
assert_log_contains "${CARGO_LOG}" "test --locked --workspace --features runkon-flow/test-utils,runkon-flow/sqlite,"
assert_field_contains context "5 workspace tests passed"
features=$(grep -oE -- '--features [^ ]+' "${root}/.github/workflows/release.yml" | head -n 1)
assert_log_contains "${CARGO_LOG}" "${features}"
finish

start "test: runs cargo publish --dry-run, and a failure fails the step"
make_repo stub
export CARGO_OK=1
run release-test-publish.sh
assert_status 0
assert_log_contains "${CARGO_LOG}" "publish --locked --workspace --dry-run"
unset CARGO_OK
run release-test-publish.sh
assert_status 1
assert_output_contains "the publish dry run failed"
finish

if [[ $failures -gt 0 ]]; then
  echo "${failures} case(s) failed"
  exit 1
fi
echo "all cases passed"
