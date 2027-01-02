# Releasing runkon

A runkon release is `conductor workflow run release` from a worktree of the release branch,
`release/X.Y.Z-alpha`. The run is conductor's pipeline-base `release` workflow with runkon's
four hook workflows in `.conductor/workflows/` (#410). It checks the release is ready, tests it,
makes the version commit, opens the release PR, and waits at a gate for a person's approval.
After the approval it merges the PR and publishes the release.

> **conductor version.** runkon pins pipeline base 0.55.0, so every machine that runs runkon
> workflows needs conductor 0.55.0 or later: an older one refuses runkon's `pipeline.toml`,
> which sets `[release] tag` and `[queue.agent] fixes`. The queue counts a release as shipped once that tag,
> `runkon-flow-v<version>`, is on `main`, and reads the setting from the registered checkout.

## Making a release

Once every issue in the version's milestone is closed and every PR into the release branch is
merged:

```bash
conductor worktree create runkon chore-release-0.24.0-alpha --from release/0.24.0-alpha
conductor workflow run release runkon chore-release-0.24.0-alpha
```

The version comes from the branch name. `gh` must be logged in with the `actions: write` scope,
since the run starts `.github/workflows/release.yml`.

### A dry run first

```bash
conductor workflow run release runkon chore-release-0.24.0-alpha --dry-run
```

A dry run runs the checks and makes the version commit in the worktree, but runs no cargo,
pushes nothing, opens no PR and publishes nothing. The version commit stays in that worktree,
so make the real run from a fresh worktree: delete the dry run's worktree and create it again
(or reset it to `origin/release/<version>`).

## What the run does

The base `release` workflow does the generic steps: it checks the release branch and its
milestone, pushes, opens the release PR, drafts its description, waits for CI and the gate, and
merges the PR with a rebase merge. runkon's hooks fill in the rest:

| Hook | Step | What it does |
|---|---|---|
| `hook-release-check` | `release-check-runkon` | Refuses when the milestone titled with the version is missing or has an open issue, when a PR is open into the release branch, when `scripts/release/changelog.sh --check` fails, when a paired host hasn't posted a success status on the released commit, or when an issue in the milestone has no paired host issue (see [Paired hosts](#paired-hosts)). It reports every reason at once. |
| `hook-release-test` | `release-test-suite` | The workspace tests with the features the Release workflow's pre-flight uses. |
| | `release-test-publish` | `cargo publish --locked --workspace --dry-run`, as CI's Publish dry run job runs it. |
| `hook-release-version` | `release-version-commit` | `scripts/release/changelog.sh X.Y.Z <label>` and `scripts/release/bump.sh X.Y.Z-alpha`, committed as `release: X.Y.Z-alpha`. Skipped when that commit is already HEAD. The label is `Breaking` when any fragment has a `- **Changed (breaking):**` entry, `Fixed` when every entry is a fix, and `Added` otherwise. |
| `hook-release-after-merge` | `release-publish` | Starts `release.yml` on `main` with the version, waits for it, and marks the GitHub release `runkon-flow-vX.Y.Z-alpha` as the latest, not a pre-release. |

A failed check or test stops the run before anything is pushed. The test logs are in the
worktree's git directory (`release-test-suite.log`, `release-test-publish.log`).

### At the gate

The gate shows the release PR, its CI and the changelog label. The PR's description is the
upgrade notes, drafted by the run's `write-release-notes` step: read them, edit the PR's
description if they need it, then approve. A rejection stops the run with your note on the PR.

### After the merge

`release.yml` tests, tags each crate, publishes to crates.io, creates the GitHub release and
closes the milestone. The run's last step lists what is left by hand: check that the milestone
closed (release.yml's Close milestone step only warns), and remove the worktree.

## Paired hosts

runkon publishes crates that hosts embed, so a release must not publish what no host has built
and run. The rule: every issue in the version's milestone is used by an issue in a paired host
milestone, and each paired host's suite passes against the release branch's head.
`hook-release-check` enforces both halves.

### Host statuses

`.conductor/release-hosts.toml` lists the hosts whose validation a release needs:

```toml
[[host]]
repo = "devinrosen/conductor-ai"
status_context = "conductor/paired-integration"
```

For each host, the check reads the GitHub commit status with that `status_context` on the
commit being released. That is the worktree's HEAD, or the commit before it when HEAD is the
`release: X.Y.Z-alpha` version commit, which only changes versions. A missing, pending, failed
or error status refuses the release, naming the host, the context and the commit. A status
belongs to one commit: any new commit on the release branch needs a new status from each host.

A host posts the status from its own integration run against the release branch's head
(conductor-ai's paired-release workflow, devinrosen/conductor-ai#4288), with a token that may
write statuses on runkon/runkon. The check reads commit *statuses*, not check runs: a host that
reports only as a GitHub Actions check run isn't seen.

The file lists public hosts only, and a test checks that each repo in it is public. A private
host may post its own status context on runkon's commits. The check shows it in the step's
output, but never requires it and never puts it in the release PR's description.

### Pairing

Each issue in the milestone, open or closed, needs at least one issue in a listed host that it
blocks, through GitHub's native blocked-by link, in a host milestone whose description says
`Pairs with runkon X.Y.Z-alpha`. The check refuses and lists the issues that have none. To link
a host issue to the runkon issue it uses:

```bash
gh api -X POST repos/devinrosen/conductor-ai/issues/<host-issue>/dependencies/blocked_by \
  -F issue_id=$(gh api repos/runkon/runkon/issues/<runkon-issue> --jq .id)
```

Two kinds of issue are exempt:

- **`no-host-use`:** label an issue that changes no published crate (pipeline, release tooling,
  docs) `no-host-use`. The check lists these issues, and the gate and the release PR's
  "Release checks" show them, so a person sees each one.
- **`allow_unvalidated`:** for an issue a person decides to publish before any host uses it.
  `hook-release-check`'s `allow_unvalidated` input takes issue numbers, separated by
  whitespace or commas (`#393, 408`). The base `release` workflow passes its hooks only their
  five inputs, so in a `release` run write the numbers to `release-allow-unvalidated` in the
  worktree's git directory before you start or resume the run:

  ```bash
  echo "393 408" >"$(git rev-parse --git-dir)/release-allow-unvalidated"
  ```

  The check refuses a number that isn't in the milestone, and lists the allowed issues in the
  release PR's description, under "Release checks", as "Published before a host uses it: …".

## When a step fails

- **A check or a test:** fix it on the release branch (a PR into `release/X.Y.Z-alpha`), pull
  it into the worktree, and resume the run with `conductor workflow resume <run-id>`.
- **`release.yml`:** the run stops with the Actions run's URL. Rerun its failed jobs
  (`gh run rerun <id> --failed`), and once it passes, resume the conductor run. A resume waits
  on a `release.yml` run still going on the merge commit, and doesn't start `release.yml` again
  once the GitHub release exists.

## By hand

The steps the run automates, for when it can't be used:

1. On the release branch: `scripts/release/changelog.sh X.Y.Z <label>` and
   `scripts/release/bump.sh X.Y.Z-alpha`, committed as `release: X.Y.Z-alpha`.
2. Open the release PR from `release/X.Y.Z-alpha` into `main`, and rebase-merge it.
3. Start `release.yml` on `main` with the version:
   `gh workflow run release.yml --ref main -f version=X.Y.Z-alpha`, and wait for it.
4. Mark the release as the latest:
   `gh release edit runkon-flow-vX.Y.Z-alpha --prerelease=false --latest`.
5. Check that the milestone closed.
