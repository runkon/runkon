#!/usr/bin/env bash
# release-check-runkon.sh — runkon's hook-release-check (#410). Refuses the release when:
#   - the milestone titled VERSION has an open issue, or there is no such milestone;
#   - a PR is open into RELEASE_BRANCH;
#   - scripts/release/changelog.sh --check fails.
# Every reason is collected before refusing, and a failed gh call is a reason, never a pass.
# The base's check-release-ready makes the first two checks too; this hook repeats them so
# runkon's own checks are tested here without the base. Read-only, so it also runs in a dry run.
#
# Env: VERSION, RELEASE_BRANCH, REPO (owner/name; "" lets gh use the worktree's remote),
#      DRY_RUN.
set -uo pipefail

# shellcheck source=lib-runkon-release.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib-runkon-release.sh"

VERSION=$(rr_clean VERSION)
RELEASE_BRANCH=$(rr_clean RELEASE_BRANCH)
REPO=$(rr_clean REPO)

rr_valid_version "${VERSION}" || rr_refuse "no valid version (got '${VERSION}')"
[ -n "${RELEASE_BRANCH}" ] || RELEASE_BRANCH="release/${VERSION}"

ROOT=$(git rev-parse --show-toplevel) || rr_refuse "not in a git worktree"
cd "${ROOT}" || exit 1

REPO_ARGS=()
API_REPO='repos/{owner}/{repo}' # gh fills these from the worktree's remote
if [ -n "${REPO}" ]; then
  REPO_ARGS=(--repo "${REPO}")
  API_REPO="repos/${REPO}"
fi

# join SEP LINES — LINES (newline-separated) on one line, separated by SEP.
join() { awk -v sep="$1" 'NF { printf "%s%s", (n++ ? sep : ""), $0 } END { if (n) print "" }' <<< "$2"; }

reasons=()
passed=()

# 1. The milestone: it must exist, and have no open issue. gh issue list --milestone with an
#    unknown title fails, so the milestone's existence is checked on its own first.
if ! milestones=$(gh api --paginate "${API_REPO}/milestones?state=all&per_page=100" \
       --jq '.[].title' 2>&1); then
  reasons+=("could not list the milestones: $(printf '%s' "${milestones}" | tail -n 1)")
elif ! grep -qxF -- "${VERSION}" <<< "${milestones}"; then
  reasons+=("no milestone titled ${VERSION}")
elif ! issues=$(gh issue list ${REPO_ARGS[@]+"${REPO_ARGS[@]}"} --milestone "${VERSION}" \
         --state open --limit 200 --json number,title 2>&1); then
  reasons+=("could not list milestone ${VERSION}'s open issues: $(printf '%s' "${issues}" | tail -n 1)")
elif ! open=$(jq -r '.[] | "#\(.number) \(.title)"' <<< "${issues}" 2>/dev/null); then
  reasons+=("could not read milestone ${VERSION}'s open issues")
elif [ -n "${open}" ]; then
  reasons+=("milestone ${VERSION} has open issues: $(join ', ' "${open}")")
else
  passed+=("milestone ${VERSION}: no open issues")
fi

# 2. No PR open into the release branch.
if ! prs=$(gh pr list ${REPO_ARGS[@]+"${REPO_ARGS[@]}"} --base "${RELEASE_BRANCH}" \
       --state open --limit 200 --json number,title 2>&1); then
  reasons+=("could not list the PRs into ${RELEASE_BRANCH}: $(printf '%s' "${prs}" | tail -n 1)")
elif ! open=$(jq -r '.[] | "#\(.number) \(.title)"' <<< "${prs}" 2>/dev/null); then
  reasons+=("could not read the PRs into ${RELEASE_BRANCH}")
elif [ -n "${open}" ]; then
  reasons+=("PRs open into ${RELEASE_BRANCH}: $(join ', ' "${open}")")
else
  passed+=("no PRs into ${RELEASE_BRANCH}")
fi

# 3. The changelog fragments, as CI's Changelog fragments job checks them.
if check=$(bash scripts/release/changelog.sh --check 2>&1); then
  passed+=("changelog fragments: $(printf '%s' "${check}" | tail -n 1)")
else
  why=$(join '; ' "$(printf '%s\n' "${check}" | grep '^error:' | head -n 5)")
  [ -n "${why}" ] || why=$(join ' ' "$(printf '%s\n' "${check}" | tail -n 3)")
  reasons+=("scripts/release/changelog.sh --check failed: ${why}")
fi

if [ "${#reasons[@]}" -gt 0 ]; then
  printf '%s\n' "${reasons[@]}" >&2
  rr_refuse "$(join '; ' "$(printf '%s\n' "${reasons[@]}")")"
fi

rr_emit "$(join '; ' "$(printf '%s\n' "${passed[@]}")")."
