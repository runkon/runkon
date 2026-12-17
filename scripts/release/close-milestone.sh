#!/usr/bin/env bash
# Close the GitHub milestone titled exactly <version>, after the release has
# shipped. Looks across open and closed milestones, reading every page.
#
#   - open, no open issues or PRs: closes it.
#   - already closed: says so and does nothing.
#   - open issues or PRs remain: leaves it open, lists them in the job summary
#     ($GITHUB_STEP_SUMMARY, or stdout when unset) and emits a ::warning::.
#   - no milestone with that title: emits a ::warning:: and nothing else.
#
# Exits 0 in all four cases: the release has already shipped. Exits non-zero
# only when a gh call fails; re-run this script by hand to recover.
#
# Usage: scripts/release/close-milestone.sh <version>
#
# Requires: gh authenticated, jq. Takes the repo from GITHUB_REPOSITORY, or
# from the current checkout when unset.
set -euo pipefail

usage() {
  echo "usage: $0 <version>" >&2
  exit 2
}

[[ $# -eq 1 && -n "$1" ]] || usage
version=$1

repo=${GITHUB_REPOSITORY:-}
if [[ -z "$repo" ]]; then
  repo=$(gh repo view --json nameWithOwner -q .nameWithOwner)
fi

summary=${GITHUB_STEP_SUMMARY:-/dev/stdout}

# Capture gh's output first so a failed call aborts under set -e instead of
# being hidden inside a pipeline. --paginate prints one array per page.
milestones=$(gh api --paginate "repos/${repo}/milestones?state=all&per_page=100")
match=$(jq -r --arg v "$version" \
  '.[] | select(.title == $v) | "\(.number)\t\(.state)\t\(.open_issues)"' \
  <<<"$milestones" | head -n 1)

if [[ -z "$match" ]]; then
  echo "::warning::no milestone titled ${version} in ${repo}"
  exit 0
fi

IFS=$'\t' read -r number state open_issues <<<"$match"

if [[ "$state" == "closed" ]]; then
  echo "milestone ${version} (#${number}) is already closed"
  exit 0
fi

if [[ "$open_issues" -eq 0 ]]; then
  gh api -X PATCH "repos/${repo}/milestones/${number}" -f state=closed >/dev/null
  echo "closed milestone ${version} (#${number})"
  exit 0
fi

# The issues endpoint includes PRs, as the milestone's open_issues count does.
issues=$(gh api --paginate "repos/${repo}/issues?milestone=${number}&state=open&per_page=100")
list=$(jq -r '.[] | "- #\(.number) \(.title)\(if .pull_request then " (PR)" else "" end)"' <<<"$issues")

{
  echo "### Milestone ${version} left open"
  echo
  echo "${open_issues} open issue(s) or PR(s) remain in milestone ${version}:"
  echo
  echo "$list"
  echo
} >>"$summary"

echo "::warning::milestone ${version} left open: ${open_issues} open issue(s) or PR(s) remain"
