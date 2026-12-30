#!/usr/bin/env bash
# release-test-suite.sh — runkon's release-test-suite step (hook-release-test, #410): the
# workspace tests with the features the Release workflow's "Pre-flight build & test" step uses,
# so a failure stops the run before the version commit is pushed, not mid-release. The log goes
# to the git dir; on a failure the command and the log's tail go to stderr. The context is the
# one-line result the release PR and the gate show.
#
# Env: DRY_RUN ("true" runs nothing).
set -uo pipefail

# shellcheck source=lib-runkon-release.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib-runkon-release.sh"

# Keep in step with .github/workflows/release.yml's "Pre-flight build & test" step.
FEATURES="runkon-flow/test-utils,runkon-flow/sqlite,runkon-http/utoipa,runkon-ops/utoipa,runkon-pool/sqlite,runkon-pool/utoipa,runkon-queue/sqlite,runkon-queue/utoipa,runkon-runtimes/utoipa"

if [ "$(rr_clean DRY_RUN)" = "true" ]; then
  rr_emit "[dry run] the workspace tests did not run."
  exit 0
fi

ROOT=$(git rev-parse --show-toplevel) || { echo "release: not in a git worktree" >&2; exit 1; }
cd "${ROOT}" || exit 1
LOG="$(git rev-parse --absolute-git-dir)/release-test-suite.log"
: > "${LOG}"

CMD=(cargo test --locked --workspace --features "${FEATURES}")
echo "== ${CMD[*]}" >> "${LOG}"
if ! "${CMD[@]}" >> "${LOG}" 2>&1; then
  echo "release-test-suite: \`${CMD[*]}\` failed; the last lines of ${LOG}:" >&2
  tail -n 40 "${LOG}" >&2
  echo "release: the workspace tests failed: \`${CMD[*]}\`" >&2
  exit 1
fi

TESTS=$(grep -oE '^test result: ok\. [0-9]+ passed' "${LOG}" | awk '{ n += $4 } END { print n + 0 }')
rr_emit "${TESTS} workspace tests passed (features: ${FEATURES})."
