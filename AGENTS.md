# Agent instructions

## Changes

Read [README.md](README.md) and [docs/configuration.md](docs/configuration.md)
before changing behavior. Keep unrelated behavior unchanged. Document the
user-facing contract in the repository; an issue or chat is not a substitute
for documentation.

## Verification and review

- Verify findings against the code and evidence before acting on them. Before
  fixing a confirmed bug, reduce it to the smallest case that still reproduces
  the failure. Keep that case as a regression test: it must fail for the
  expected reason before the fix and pass afterward.
- Run `uv run --locked python -m unittest discover -s tests -v` for code
  changes. Report what you actually verified: mocked or skipped tests do not
  establish live Colab, SSH, or rclone behavior. For changes that depend on
  those integrations, run a focused live check when available and state what
  remains unverified.

### Cold review

For each review, spawn a new reviewer subagent with no prior chat context.
Give it the task requirements and the review target, without implementation
hints or findings from earlier reviews.

Review findings do not override decisions agreed with the author. Never
change agreed behavior to resolve a review finding or obtain approval. If a
reviewer misreads correct behavior, clarify it without changing it: improve
names or structure, add a targeted comment, or document the agreed contract.
Then rerun the cold review without coaching the new reviewer.

1. **Before committing:** review the complete intended local change, including
   staged edits and any new files that belong in the commit. Fix confirmed
   blockers and repeat until the reviewer explicitly returns `APPROVE`.
2. **After publishing:** give a separate reviewer the PR URL. Require an
   explicit `APPROVE` on the actual PR diff at the final head SHA. If changes
   are needed, return to step 1 before committing and publishing the fix.
   If the head or PR diff changes after approval, repeat the PR review.

Do not call a PR ready to merge until both approvals are in and CI has passed
on the approved PR head. Merge only at the author's explicit request.

#### Reviewer prompt

```
Privately review [complete local changes or PR URL] against the task
requirements. Do not edit code or send or post anything on the author's
behalf. For a PR, report the exact head SHA reviewed.

Look for actionable bugs and regressions. For each finding, give its location,
a minimal reproduction, and the user impact. Assess whether the code can be
simpler without losing functionality or performance.

Assess whether the tests are minimal. For bug fixes, check that the minimal
repro fails for the expected reason before the fix and passes after it. If
tests can be removed or combined without losing meaningful coverage, explain
what would still cover the behavior. If none can, say so.

Summarize the overall impact and verification limits. Separate blockers from
suggestions. End with APPROVE or REQUEST CHANGES.
```

## Releases

Follow [docs/releases.md](docs/releases.md) for versioning and publication.
Do not publish manually in place of the release workflow.
