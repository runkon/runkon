#!/usr/bin/env bash
# release-test-publish.sh — runkon's release-test-publish step (hook-release-test, #410):
# `cargo publish --locked --workspace --dry-run`, as CI's "Publish dry run" job runs it. It
# packages every crate and builds each from its packaged sources, as the Release workflow's
# publish does, so a packaging break stops the run before anything is pushed. It uploads
# nothing. The log goes to the git dir; on a failure the command and the log's tail go to stderr.
#
# Env: DRY_RUN ("true" runs nothing).
set -uo pipefail

# shellcheck source=lib-runkon-release.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib-runkon-release.sh"

if [ "$(rr_clean DRY_RUN)" = "true" ]; then
  rr_emit "[dry run] cargo publish --dry-run did not run."
  exit 0
fi

ROOT=$(git rev-parse --show-toplevel) || { echo "release: not in a git worktree" >&2; exit 1; }
cd "${ROOT}" || exit 1
LOG="$(git rev-parse --absolute-git-dir)/release-test-publish.log"
: > "${LOG}"

CMD=(cargo publish --locked --workspace --dry-run)
echo "== ${CMD[*]}" >> "${LOG}"
if ! "${CMD[@]}" >> "${LOG}" 2>&1; then
  echo "release-test-publish: \`${CMD[*]}\` failed; the last lines of ${LOG}:" >&2
  tail -n 40 "${LOG}" >&2
  echo "release: the publish dry run failed: \`${CMD[*]}\`" >&2
  exit 1
fi

rr_emit "cargo publish --dry-run passed for the workspace."
