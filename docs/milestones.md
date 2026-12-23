# Milestones and split tickets

Each runkon release has a GitHub milestone titled with its version (`X.Y.Z-alpha`) and a
`release/X.Y.Z-alpha` branch. Every PR for one of its issues targets that branch. Making the
release is in [releasing.md](releasing.md).

## A ticket too big for one PR

Split it into numbered sub-tickets (`Part 1/3 of #N`), one PR each, with their own acceptance
criteria. The original stays open as their umbrella: nobody builds it, and it is closed when the
last part has merged and its own criteria are met. Mark it so that nobody takes it for a
forgotten ticket:

- Give it the `umbrella` label, and take off `qualified` and `needs-work`.
- Put it in the milestone of its last part.
- Link each part as a GitHub sub-issue, so that the umbrella shows its progress ("1 of 2").
  `sub_issue_id` is the part's REST id, not its number:

  ```bash
  gh api -X POST repos/runkon/runkon/issues/<umbrella>/sub_issues \
    -F sub_issue_id=$(gh api repos/runkon/runkon/issues/<part> --jq .id)
  ```

A sub-issue link doesn't order the parts. Give each part a "blocked by" link to the one it needs:

```bash
gh api -X POST repos/runkon/runkon/issues/<part>/dependencies/blocked_by \
  -F issue_id=$(gh api repos/runkon/runkon/issues/<blocker> --jq .id)
```

Before the release, the umbrella counts like any other issue in its milestone: an open one
refuses the release, and so does one with no paired host issue. Label it `no-host-use` as well,
since it changes no crate itself. Its parts still need their own [pairing](releasing.md#pairing).
