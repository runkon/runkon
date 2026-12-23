#!/usr/bin/env bash
# lib-runkon-release.sh — helpers shared by runkon's release hook scripts (#410):
# release-check-runkon.sh, release-test-*.sh, release-version-commit.sh and release-publish.sh.
# Sourced, never run. Sources nothing from the pipeline base, so its fixture tests
# (.conductor/tests/release-hooks.test.sh) need no stubbed base.

# rr_clean VAR — VAR's value, or "" when it is unset or holds an unfilled {{...}}: in a
# `conductor workflow validate --dry-run` smoke the hook inputs arrive as literal text.
rr_clean() {
  local v="${!1:-}"
  [[ "${v}" == *"{{"* ]] && v=""
  printf '%s' "${v}"
}

# rr_emit CONTEXT [JQ_ARGS...] — print the FLOW_OUTPUT block with CONTEXT. Extra fields come
# as jq --arg pairs: `rr_emit "ctx" --arg release_gate_note "…"` adds release_gate_note. Only
# release_gate_note and release_manual_step may be exported: any other release_* field would
# replace the parent run's value.
rr_emit() {
  local context="$1"
  shift
  jq -n --arg context "${context}" "$@" '$ARGS.named | {markers: []} + .' \
    | { printf '<<<FLOW_OUTPUT>>>\n'; cat; printf '<<<END_FLOW_OUTPUT>>>\n'; }
}

# rr_refuse MSG — stop the run: `FLOW_STOP: release: MSG` on one line as the last line on
# stderr, then exit 1.
rr_refuse() {
  local msg
  msg=$(printf '%s' "$1" | tr '\r\n\t' '   ')
  printf 'FLOW_STOP: release: %s\n' "${msg}" >&2
  exit 1
}

# rr_valid_version V — succeeds for X.Y.Z or X.Y.Z-<pre-release> (0.24.0-alpha), as bump.sh
# accepts.
rr_valid_version() {
  [[ "${1:-}" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]
}

# rr_changelog_version V — the version changelog.sh takes: 0.24.0-alpha -> 0.24.0; a plain
# X.Y.Z passes through. Fails, printing nothing, for anything else.
rr_changelog_version() {
  rr_valid_version "${1:-}" || return 1
  printf '%s\n' "${1%%-*}"
}

# rr_changelog_label [ROOT] — the label of the release's `## X.Y.Z — <label>` headings, from
# the fragments in ROOT/*/changelog.d/*.md (ROOT defaults to the current directory):
#   Breaking  any fragment has a `- **Changed (breaking):**` entry;
#   Fixed     every entry is `- **Fixed:**`;
#   Added     anything else (a non-breaking release with additions or changes).
# Only an entry, a line starting with the bold kind, counts: the word "breaking" in prose, or
# `**Changed:**`, doesn't make a release Breaking.
rr_changelog_label() {
  local root="${1:-.}" f kinds=""
  local -a frags=()
  shopt -s nullglob
  frags=("${root}"/*/changelog.d/*.md)
  shopt -u nullglob
  for f in ${frags[@]+"${frags[@]}"}; do
    kinds+=$(grep -oE '^- \*\*[^*]+:\*\*' "${f}" || true)
    kinds+=$'\n'
  done
  if grep -qxF -- '- **Changed (breaking):**' <<< "${kinds}"; then
    echo Breaking
  elif grep -q . <<< "${kinds}" && ! grep -qvE -e '^$' -e '^- \*\*Fixed:\*\*$' <<< "${kinds}"; then
    echo Fixed
  else
    echo Added
  fi
}

# rr_fragment_count [ROOT] — how many changelog fragments ROOT holds.
rr_fragment_count() {
  local root="${1:-.}"
  local -a frags=()
  shopt -s nullglob
  frags=("${root}"/*/changelog.d/*.md)
  shopt -u nullglob
  echo "${#frags[@]}"
}

# rr_release_hosts FILE — the hosts in FILE (.conductor/release-hosts.toml, #426), one
# `repo<TAB>status_context` line per [[host]] table. Reads only what the file needs: [[host]]
# tables, `key = "string"` lines, comments and blank lines. Fails, with an error on stderr, on
# a missing file, an unknown table or key, an entry missing repo or status_context, or a repo
# that isn't owner/name. A file with no [[host]] prints nothing and succeeds.
rr_release_hosts() {
  local file="$1"
  [ -f "${file}" ] || { echo "error: ${file} not found" >&2; return 1; }
  awk '
    function fail(msg) { printf "error: %s:%d: %s\n", FILENAME, NR, msg > "/dev/stderr"; bad = 1; exit 1 }
    function flush() {
      if (!open) return
      if (repo == "") { printf "error: %s: a [[host]] has no repo\n", FILENAME > "/dev/stderr"; bad = 1; exit 1 }
      if (ctx == "") { printf "error: %s: host %s has no status_context\n", FILENAME, repo > "/dev/stderr"; bad = 1; exit 1 }
      printf "%s\t%s\n", repo, ctx
      open = 0; repo = ""; ctx = ""
    }
    {
      line = $0
      sub(/^[ \t]+/, "", line); sub(/[ \t\r]+$/, "", line)
      if (line == "" || line ~ /^#/) next
      if (line ~ /^\[\[[ \t]*host[ \t]*\]\]([ \t]*#.*)?$/) { flush(); open = 1; next }
      if (line ~ /^\[/) fail("unknown table: " line)
      if (line !~ /^[A-Za-z0-9_-]+[ \t]*=[ \t]*"[^"\\]*"([ \t]*#.*)?$/) fail("not a key = \"string\" line: " line)
      if (!open) fail("a key outside a [[host]] table: " line)
      key = line; sub(/[ \t]*=.*/, "", key)
      val = line; sub(/^[^"]*"/, "", val); sub(/".*/, "", val)
      if (key == "repo") {
        if (val !~ /^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/) fail("repo is not owner/name: " val)
        repo = val
      } else if (key == "status_context") {
        if (val == "") fail("status_context is empty")
        ctx = val
      } else fail("unknown key: " key)
    }
    END { if (!bad) flush(); exit bad }
  ' "${file}"
}

# rr_issue_numbers TEXT — the issue numbers in TEXT, one per line: tokens separated by
# whitespace or commas, each a number with an optional leading `#` (`#12, 13 #14`). Fails on a
# token that isn't one.
rr_issue_numbers() {
  local tok
  for tok in $(printf '%s' "${1:-}" | tr ',\r\n\t' '    '); do
    tok="${tok#\#}"
    [[ "${tok}" =~ ^[0-9]+$ ]] || { echo "error: not an issue number: ${tok}" >&2; return 1; }
    printf '%s\n' "$((10#${tok}))"
  done
}

# rr_released_sha VERSION — the commit being released: HEAD, or HEAD~1 when HEAD is the
# version commit `release: VERSION`, which only changes versions. Fails when that HEAD has no
# parent.
rr_released_sha() {
  local subject
  subject=$(git log -1 --format=%s HEAD 2>/dev/null) || return 1
  if [ "${subject}" = "release: ${1:-}" ]; then
    git rev-parse --verify -q 'HEAD~1^{commit}' || { echo "error: HEAD is 'release: ${1:-}' with no commit before it" >&2; return 1; }
  else
    git rev-parse --verify -q 'HEAD^{commit}'
  fi
}
