# Agent instructions

## Changes

Read [README.md](README.md) and [docs/configuration.md](docs/configuration.md)
before changing behavior. Keep unrelated behavior unchanged. Document the
user-facing contract in the repository, not just in issues or chat.

Run external commands through nonblocking launch APIs in application code,
scripts and tests. PTY tests may launch children with `pty.fork()` and read
their exit status after the terminal session ends.

## Verification and review

- Verify findings against the code and evidence before acting on them. Before
  fixing a confirmed bug, reduce it to the smallest case that still reproduces
  the failure. Keep that case as a regression test: it must fail for the
  expected reason before the fix and pass afterward.
- For code changes, run `uv run --locked python -m unittest discover -s tests -v`.
  Run focused live checks when changes depend on Colab, SSH, or rclone and
  those services are available. State what remains unverified; mocked or
  skipped tests are not live evidence.

### Cold review

For each review, spawn a new reviewer subagent with no prior chat context.
Give it the task requirements and the review target, without implementation
hints or findings from earlier reviews.

Never change behavior agreed with the author to satisfy a review finding or
obtain approval. If a reviewer misreads correct behavior, clarify it without
changing it: improve names or structure, add a targeted comment, or document
the agreed contract.

1. **Before committing:** review the complete intended local change, including
   staged edits and any new files that belong in the commit. Fix confirmed
   blockers and repeat until the reviewer explicitly returns `APPROVE`.
2. **After publishing:** give a separate reviewer the PR URL. Require an
   explicit `APPROVE` on the actual PR diff. If fixes are needed, return to
   step 1 before committing and publishing them. Repeat the PR review if the
   target branch, merge-base SHA, or head SHA changes after approval.

A PR is ready only after both approvals and green CI on the approved head.
Merge only at the author's explicit request.

#### Reviewer prompt

```
Privately review [complete local changes or PR URL] against the task
requirements. Do not edit code or send or post anything on the author's
behalf. For a PR, report the target branch and the exact merge-base and head
SHAs of the diff you reviewed.

Look for actionable bugs and regressions. For each finding, give its location,
a minimal reproduction, and the user impact. Assess whether the code can be
simpler without losing functionality or performance.

Assess whether the tests are minimal and whether regression tests isolate the
original failure. Flag redundant tests only when you can explain how coverage
would be preserved.

Summarize the overall impact and verification limits. Separate blockers from
suggestions. End with APPROVE or REQUEST CHANGES.
```

## Releases

Follow [docs/releases.md](docs/releases.md) for versioning and publication.
Do not publish manually in place of the release workflow.
