# Releasing runkon

A runkon release is `conductor workflow run release` from a worktree of the release branch,
`release/X.Y.Z-alpha`. The run is conductor's pipeline-base `release` workflow with runkon's
four hook workflows in `.conductor/workflows/` (#410). It checks the release is ready, tests it,
makes the version commit, opens the release PR, and waits at a gate for a person's approval.
After the approval it merges the PR and publishes the release.

> **Not yet end to end.** Pipeline base 0.40.1, which runkon pins, accepts only `release/X.Y`
> and `release/X.Y.Z` branch names, so a `release` run in runkon, dry or real, stops at its
> first step (`check-release-ready`). The base fix is devinrosen/conductor-ai#4294, in
> conductor-ai 0.42.0. Until runkon pins a base with it, release by hand (see
> [By hand](#by-hand)).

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
| `hook-release-check` | `release-check-runkon` | Refuses when the milestone titled with the version is missing or has an open issue, when a PR is open into the release branch, or when `scripts/release/changelog.sh --check` fails. It reports every reason at once. |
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
