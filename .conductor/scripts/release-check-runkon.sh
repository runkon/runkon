#!/usr/bin/env bash
# release-check-runkon.sh — runkon's hook-release-check (#410, #426). Refuses the release when:
#   - the milestone titled VERSION has an open issue, or there is no such milestone;
#   - a PR is open into RELEASE_BRANCH;
#   - scripts/release/changelog.sh --check fails;
#   - a host in .conductor/release-hosts.toml has no success commit status with its
#     status_context on the released commit: HEAD, or HEAD~1 when HEAD is `release: VERSION`;
#   - an issue in the milestone blocks no issue of a listed host in a milestone whose
#     description says `Pairs with runkon VERSION`, unless it is labelled no-host-use or named
#     in the allow list.
# Every reason is collected before refusing, and a failed gh call is a reason, never a pass.
# The base's check-release-ready makes the first two checks too; this hook repeats them so
# runkon's own checks are tested here without the base. Read-only, so it also runs in a dry run.
#
# Exports release_gate_note: the host statuses, the no-host-use issues and the issues published
# before a host uses them. The base copies it into the release PR's description, so statuses of
# hosts the file doesn't list (a private host's) go only into the context.
#
# Env: VERSION, RELEASE_BRANCH, REPO (owner/name; "" lets gh use the worktree's remote),
#      DRY_RUN, ALLOW_UNVALIDATED (issue numbers, separated by whitespace or commas, `#`
#      optional). The allow list also takes the numbers in the file release-allow-unvalidated in
#      the worktree's git directory, since a `release` run passes its hooks only five inputs.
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
milestone_missing=0  # set by check 1 when the milestone list has no such title; check 5 reads it

# 1. The milestone: it must exist, and have no open issue. gh issue list --milestone with an
#    unknown title fails, so the milestone's existence is checked on its own first.
if ! milestones=$(gh api --paginate "${API_REPO}/milestones?state=all&per_page=100" \
       --jq '.[].title' 2>&1); then
  reasons+=("could not list the milestones: $(printf '%s' "${milestones}" | tail -n 1)")
elif ! grep -qxF -- "${VERSION}" <<< "${milestones}"; then
  milestone_missing=1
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

# 4. The paired hosts' commit statuses on the released commit. The combined status holds the
#    latest state per context. Only the listed hosts' contexts are required; any other context
#    (a private host's) is shown in the context, never in the gate note, which goes into the
#    public PR description.
HOSTS_FILE=".conductor/release-hosts.toml"
gate_parts=""
hosts=""
if ! err=$(rr_release_hosts "${HOSTS_FILE}" 2>&1 >/dev/null); then
  reasons+=("could not read ${HOSTS_FILE}: $(printf '%s' "${err}" | tail -n 1)")
elif ! hosts=$(rr_release_hosts "${HOSTS_FILE}" 2>/dev/null) || [ -z "${hosts}" ]; then
  hosts=""
  reasons+=("no hosts in ${HOSTS_FILE}")
fi

host_repos=()
host_ctxs=()
if [ -n "${hosts}" ]; then
  while IFS=$'\t' read -r h_repo h_ctx; do
    host_repos+=("${h_repo}")
    host_ctxs+=("${h_ctx}")
  done <<< "${hosts}"
fi

if [ "${#host_repos[@]}" -gt 0 ]; then
  if ! sha=$(rr_released_sha "${VERSION}" 2>&1); then
    reasons+=("could not find the released commit: $(printf '%s' "${sha}" | tail -n 1)")
  else
    short="${sha:0:12}"
    if ! st=$(gh api "${API_REPO}/commits/${sha}/status?per_page=100" </dev/null 2>&1); then
      reasons+=("could not read the commit statuses on ${short}: $(printf '%s' "${st}" | tail -n 1)")
    elif ! jq -e '.statuses | type == "array"' >/dev/null 2>&1 <<< "${st}"; then
      reasons+=("could not read the commit statuses on ${short}")
    else
      host_ok=""
      i=0
      while [ "${i}" -lt "${#host_repos[@]}" ]; do
        h_repo="${host_repos[$i]}"
        h_ctx="${host_ctxs[$i]}"
        state=$(jq -r --arg c "${h_ctx}" \
          '[.statuses[] | select(.context == $c) | .state][0] // "missing"' <<< "${st}")
        case "${state}" in
          success) host_ok+="${h_repo} ${h_ctx} success"$'\n' ;;
          missing) reasons+=("host ${h_repo} has no status ${h_ctx} on ${short}") ;;
          *) reasons+=("host ${h_repo}: status ${h_ctx} is ${state} on ${short}") ;;
        esac
        i=$((i + 1))
      done
      if [ -n "${host_ok}" ]; then
        line="Host statuses on ${short}: $(join ', ' "${host_ok}")"
        passed+=("${line}")
        gate_parts+="${line}"$'\n'
      fi
      ctxs_json=$(printf '%s\n' "${host_ctxs[@]}" | jq -R . | jq -s .)
      others=$(jq -r --argjson ctxs "${ctxs_json}" \
        '.statuses[] | select(.context as $c | $ctxs | index($c) | not) | "\(.context)=\(.state)"' \
        <<< "${st}" 2>/dev/null || true)
      [ -z "${others}" ] || passed+=("other statuses on ${short} (not required): $(join ', ' "${others}")")
    fi
  fi
fi

# 5. Pairing: every issue in the milestone, open or closed, blocks (a native blocked-by link) an
#    issue of a listed host whose milestone description says `Pairs with runkon VERSION`. An
#    issue labelled no-host-use, or named in the allow list, is exempt and needs no call. Skipped
#    when the milestone doesn't exist (check 1's reason) or no host could be read (check 4's).
allow_raw=$(rr_clean ALLOW_UNVALIDATED)
if git_dir=$(git rev-parse --absolute-git-dir 2>/dev/null) \
    && [ -f "${git_dir}/release-allow-unvalidated" ]; then
  allow_raw+=" $(cat "${git_dir}/release-allow-unvalidated")"
fi
if ! allowed=$(rr_issue_numbers "${allow_raw}" 2>&1); then
  reasons+=("could not read allow_unvalidated: $(printf '%s' "${allowed}" | tail -n 1)")
  allowed=""
fi
allowed=$(printf '%s\n' "${allowed}" | awk 'NF && !seen[$0]++')

if [ "${#host_repos[@]}" -gt 0 ] && [ "${milestone_missing}" -eq 0 ]; then
  if ! all=$(gh issue list ${REPO_ARGS[@]+"${REPO_ARGS[@]}"} --milestone "${VERSION}" \
         --state all --limit 200 --json number,title,labels </dev/null 2>&1); then
    reasons+=("could not list milestone ${VERSION}'s issues: $(printf '%s' "${all}" | tail -n 1)")
  elif ! rows=$(jq -r '.[] | [(.number | tostring), .title,
         (if ([.labels[]?.name] | index("no-host-use")) != null then "1" else "0" end)] | @tsv' \
         <<< "${all}" 2>/dev/null); then
    reasons+=("could not read milestone ${VERSION}'s issues")
  else
    repos_json=$(printf '%s\n' "${host_repos[@]}" | jq -R 'ascii_downcase' | jq -s .)
    # The version, regex-escaped, then the end, a character that can't continue a version, or a
    # `.` that ends a sentence: 0.24.0-alpha doesn't match 0.24.0-alpha.1.
    pairs_re="Pairs with runkon ${VERSION//./\\.}([^0-9A-Za-z.-]|\\.([^0-9A-Za-z]|\$)|\$)"
    numbers=""
    no_host=""
    published=""
    paired=""
    unpaired=""
    while IFS=$'\t' read -r n title exempt; do
      [ -n "${n}" ] || continue
      numbers+="${n}"$'\n'
      if [ "${exempt}" = 1 ]; then
        no_host+="#${n} ${title}"$'\n'
      elif grep -qxF -- "${n}" <<< "${allowed}"; then
        published+="#${n} ${title}"$'\n'
      elif ! blk=$(gh api --paginate "${API_REPO}/issues/${n}/dependencies/blocking" \
               </dev/null 2>&1); then
        reasons+=("could not read the issues #${n} blocks: $(printf '%s' "${blk}" | tail -n 1)")
      elif ! pair=$(jq -rs --argjson hosts "${repos_json}" --arg re "${pairs_re}" '
               add // [] | map(select(
                 ((.repository_url // "") | ascii_downcase) as $u
                 | any($hosts[]; . as $h | $u | endswith("/repos/" + $h))
                 and ((.milestone.description // "") | test($re))
               )) | first // empty
               | "\(.repository_url | sub(".*/repos/"; ""))#\(.number)"' \
               <<< "${blk}" 2>/dev/null); then
        reasons+=("could not read the issues #${n} blocks")
      elif [ -n "${pair}" ]; then
        paired+="#${n} ← ${pair}"$'\n'
      else
        unpaired+="#${n} ${title}"$'\n'
      fi
    done <<< "${rows}"

    while read -r a; do
      [ -n "${a}" ] || continue
      grep -qxF -- "${a}" <<< "${numbers}" \
        || reasons+=("allow_unvalidated names #${a}, which is not in milestone ${VERSION}")
    done <<< "${allowed}"

    if [ -n "${unpaired}" ]; then
      reasons+=("no paired host issue for: $(join ', ' "${unpaired}")")
    fi
    [ -z "${paired}" ] || passed+=("paired host issues: $(join ', ' "${paired}")")
    if [ -n "${no_host}" ]; then
      line="No host use (label no-host-use): $(join ', ' "${no_host}")"
      passed+=("${line}")
      gate_parts+="${line}"$'\n'
    fi
    if [ -n "${published}" ]; then
      line="Published before a host uses it: $(join ', ' "${published}")"
      passed+=("${line}")
      gate_parts+="${line}"$'\n'
    fi
  fi
fi

if [ "${#reasons[@]}" -gt 0 ]; then
  printf '%s\n' "${reasons[@]}" >&2
  rr_refuse "$(join '; ' "$(printf '%s\n' "${reasons[@]}")")"
fi

note_args=()
[ -z "${gate_parts}" ] || note_args=(--arg release_gate_note "$(join '; ' "${gate_parts}")")
rr_emit "$(join '; ' "$(printf '%s\n' "${passed[@]}")")." ${note_args[@]+"${note_args[@]}"}
