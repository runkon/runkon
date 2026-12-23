#!/usr/bin/env bash
# release-publish.sh — runkon's hook-release-after-merge (#410): after the release PR is merged,
# publish the release the way it is done by hand.
#
#   1. Start .github/workflows/release.yml on DEFAULT_BRANCH with the version. It tests, tags,
#      publishes the crates, creates the GitHub release and closes the milestone.
#   2. Wait for it, and stop the run with the run's URL when it fails.
#   3. Mark the GitHub release runkon-flow-v<VERSION> as the latest and not a pre-release:
#      gh-release.sh creates every -alpha release as a pre-release.
#
# Safe to resume: when the release already exists (published, not a draft), release.yml isn't
# started again; when a release.yml run on MERGE_COMMIT is still going, it is waited on instead
# of starting another. Exports release_manual_step: check that the milestone closed, since
# release.yml's Close milestone step only warns. A dry run calls nothing.
#
# Env: VERSION, DEFAULT_BRANCH, REPO (owner/name; "" lets gh use the worktree's remote),
#      MERGE_COMMIT, DRY_RUN. RR_POLL_SECONDS and RR_POLL_TRIES (5 and 24) set how long the
#      script looks for the run it started; the fixture tests set them.
set -uo pipefail

# shellcheck source=lib-runkon-release.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib-runkon-release.sh"

VERSION=$(rr_clean VERSION)
DEFAULT_BRANCH=$(rr_clean DEFAULT_BRANCH)
REPO=$(rr_clean REPO)
MERGE_COMMIT=$(rr_clean MERGE_COMMIT)
DRY_RUN=$(rr_clean DRY_RUN)
[ -n "${DEFAULT_BRANCH}" ] || DEFAULT_BRANCH=main
POLL_SECONDS="${RR_POLL_SECONDS:-5}"
POLL_TRIES="${RR_POLL_TRIES:-24}"

TAG="runkon-flow-v${VERSION}"
MANUAL_STEP="Check that milestone ${VERSION} is closed: release.yml's Close milestone step only warns when it can't close it (rerun scripts/release/close-milestone.sh ${VERSION})."

if [ "${DRY_RUN}" = "true" ]; then
  rr_emit "[dry run] Would start release.yml on ${DEFAULT_BRANCH} with version ${VERSION:-?}, wait for it, and mark ${TAG} the latest release; nothing was called."
  exit 0
fi

rr_valid_version "${VERSION}" || rr_refuse "no valid version (got '${VERSION}')"

REPO_ARGS=()
[ -z "${REPO}" ] || REPO_ARGS=(--repo "${REPO}")
gh_r() { gh "$@" ${REPO_ARGS[@]+"${REPO_ARGS[@]}"}; }

# run_url ID — the run's URL, or its id when gh can't say.
run_url() { gh_r run view "$1" --json url --jq .url 2>/dev/null || echo "release.yml run $1"; }

# 1. Already published? Then release.yml has run (its last steps create the release).
RUN_ID=""
RUN_NOTE=""
SKIP_DISPATCH=""
if view=$(gh_r release view "${TAG}" --json isDraft --jq .isDraft 2>&1); then
  [ "${view}" = "true" ] || SKIP_DISPATCH=1
elif ! grep -qi 'not found' <<< "${view}"; then
  rr_refuse "could not read the GitHub release ${TAG}: $(tail -n 1 <<< "${view}")"
fi

LIST=(run list --workflow release.yml --branch "${DEFAULT_BRANCH}" --event workflow_dispatch
      --limit 20 --json databaseId,createdAt,headSha,status)

if [ -n "${SKIP_DISPATCH}" ]; then
  RUN_NOTE="The release ${TAG} already exists; release.yml was not started again."
else
  # 2. A release.yml run on the merge commit still going (a resumed run): wait on it.
  if [ -n "${MERGE_COMMIT}" ]; then
    runs=$(gh_r "${LIST[@]}" 2>&1) || rr_refuse "could not list the release.yml runs: $(tail -n 1 <<< "${runs}")"
    RUN_ID=$(jq -r --arg sha "${MERGE_COMMIT}" \
      '[.[] | select(.headSha == $sha and .status != "completed")] | sort_by(.createdAt) | last | .databaseId // empty' \
      <<< "${runs}" 2>/dev/null)
    [ -z "${RUN_ID}" ] || RUN_NOTE="release.yml run ${RUN_ID}, already started on ${MERGE_COMMIT:0:7}, passed"
  fi

  # 3. Start it, then find the run it made: the first created since, preferring the merge commit.
  if [ -z "${RUN_ID}" ]; then
    # A minute's margin for a local clock ahead of GitHub's.
    T0=$(jq -rn --argjson t "$(( $(date +%s) - 60 ))" '$t | todate')
    out=$(gh_r workflow run release.yml --ref "${DEFAULT_BRANCH}" -f "version=${VERSION}" 2>&1) \
      || rr_refuse "could not start release.yml on ${DEFAULT_BRANCH} (gh needs the actions: write scope): $(tail -n 1 <<< "${out}")"
    for ((try = 0; try < POLL_TRIES; try++)); do
      [ "${try}" -eq 0 ] || sleep "${POLL_SECONDS}"
      runs=$(gh_r "${LIST[@]}" 2>/dev/null) || continue
      RUN_ID=$(jq -r --arg t0 "${T0}" --arg sha "${MERGE_COMMIT}" '
        [.[] | select(.createdAt >= $t0)] | sort_by(.createdAt)
        | ((map(select($sha != "" and .headSha == $sha)) | first) // first) | .databaseId // empty
      ' <<< "${runs}" 2>/dev/null)
      [ -z "${RUN_ID}" ] || break
    done
    [ -n "${RUN_ID}" ] \
      || rr_refuse "started release.yml on ${DEFAULT_BRANCH} with version ${VERSION}, but found no run of it; watch it in the Actions tab, then mark ${TAG} the latest release by hand"
    RUN_NOTE="release.yml run ${RUN_ID} on ${DEFAULT_BRANCH} with version ${VERSION} passed"
  fi

  # 4. Wait for it.
  URL=$(run_url "${RUN_ID}")
  echo "Waiting for ${URL}" >&2
  if ! gh_r run watch "${RUN_ID}" --exit-status >&2; then
    rr_refuse "release.yml failed for ${VERSION}: ${URL}. Rerun its failed jobs (gh run rerun ${RUN_ID} --failed); once it passes, resume this run"
  fi
  RUN_NOTE="${RUN_NOTE}: ${URL}."
fi

# 5. Mark it the latest release, not a pre-release.
out=$(gh_r release edit "${TAG}" --prerelease=false --latest 2>&1) \
  || rr_refuse "release.yml passed, but marking ${TAG} the latest release failed: $(tail -n 1 <<< "${out}")"
REL_URL=$(gh_r release view "${TAG}" --json url --jq .url 2>/dev/null || echo "${TAG}")

rr_emit "${RUN_NOTE} Marked ${TAG} the latest release (not a pre-release): ${REL_URL}." \
  --arg release_manual_step "${MANUAL_STEP}"
