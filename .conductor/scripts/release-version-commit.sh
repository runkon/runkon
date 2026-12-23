#!/usr/bin/env bash
# release-version-commit.sh — runkon's hook-release-version (#410): the `release: <version>`
# commit, made in the worktree; the release workflow's push-release pushes it.
#
#   1. scripts/release/changelog.sh <X.Y.Z> <label> assembles the changelog fragments into each
#      crate's CHANGELOG.md. <X.Y.Z> is VERSION without its pre-release suffix, and the label is
#      Breaking exactly when a fragment has a `- **Changed (breaking):**` entry
#      (rr_changelog_label).
#   2. scripts/release/bump.sh <VERSION> bumps the workspace version, the install snippets and
#      Cargo.lock.
#   3. Everything is committed as `release: <VERSION>`.
#
# Idempotent: when HEAD's subject is already `release: <VERSION>` (a resume, a second run, or a
# run after a dry run in the same worktree), nothing happens. On a failure the worktree is reset
# to HEAD and the run stops with the script's error lines. A dry run makes the commit too: it
# stays in the worktree, since push-release pushes nothing in a dry run.
#
# Env: VERSION, DRY_RUN.
set -uo pipefail

# shellcheck source=lib-runkon-release.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib-runkon-release.sh"

VERSION=$(rr_clean VERSION)
DRY_RUN=$(rr_clean DRY_RUN)
CV=$(rr_changelog_version "${VERSION}") || rr_refuse "no valid version (got '${VERSION}')"

ROOT=$(git rev-parse --show-toplevel) || rr_refuse "not in a git worktree"
cd "${ROOT}" || exit 1

SUBJECT="release: ${VERSION}"
if [ "$(git log -1 --format=%s)" = "${SUBJECT}" ]; then
  rr_emit "The version commit '${SUBJECT}' is already HEAD ($(git rev-parse --short HEAD)); nothing to do."
  exit 0
fi

LABEL=$(rr_changelog_label "${ROOT}")
COUNT=$(rr_fragment_count "${ROOT}")

# run_or_refuse WHAT COMMAND... — run COMMAND; on a failure put the worktree back at HEAD and
# stop the run with its error lines.
run_or_refuse() {
  local what="$1" out rc why
  shift
  out=$("$@" 2>&1)
  rc=$?
  printf '%s\n' "${out}" >&2
  [ "${rc}" -eq 0 ] && return 0
  git reset -q --hard HEAD >&2 || true
  why=$(printf '%s\n' "${out}" | grep -E '^(error|invalid|usage|nothing)' | head -n 3 | tr '\n' ' ')
  [ -n "${why}" ] || why=$(printf '%s\n' "${out}" | sed '/^[[:space:]]*$/d' | tail -n 3 | tr '\n' ' ')
  rr_refuse "${what} failed: ${why% }"
}

run_or_refuse "scripts/release/changelog.sh ${CV} ${LABEL}" bash scripts/release/changelog.sh "${CV}" "${LABEL}"
run_or_refuse "scripts/release/bump.sh ${VERSION}" bash scripts/release/bump.sh "${VERSION}"

git add -A || { git reset -q --hard HEAD; rr_refuse "git add failed"; }
run_or_refuse "git commit" git commit -q -m "${SUBJECT}"
[ "$(git log -1 --format=%s)" = "${SUBJECT}" ] \
  || rr_refuse "the commit was made but HEAD is not '${SUBJECT}'"

SHA=$(git rev-parse --short HEAD)
CONTEXT="Made the version commit '${SUBJECT}' (${SHA}): changelog '## ${CV} — ${LABEL}' from ${COUNT} fragment(s), versions bumped to ${VERSION}."
[ "${DRY_RUN}" != "true" ] \
  || CONTEXT="[dry run] ${CONTEXT} It stays in this worktree: a dry run pushes nothing."
rr_emit "${CONTEXT}" --arg release_gate_note "Changelog label: ${LABEL} (${COUNT} fragment(s))"
