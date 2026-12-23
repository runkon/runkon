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
