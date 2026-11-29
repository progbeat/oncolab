# Contributor and agent instructions

## Changes

Read [README.md](README.md) and [docs/configuration.md](docs/configuration.md)
before changing behavior. Keep unrelated behavior unchanged. Document the
user-facing contract in the repository; an issue or chat is not a substitute
for documentation.

## Verification and review

- Verify findings against the code and evidence before acting on them. For each
  confirmed behavioral bug you fix, keep a focused regression test and show
  that it fails before the fix and passes afterward.
- Run `uv run --locked python -m unittest discover -s tests -v` for code
  changes. Report what you actually verified: mocked or skipped tests do not
  establish live Colab, SSH, or rclone behavior. For changes that depend on
  those integrations, run a focused live check when available and state what
  remains unverified.
- Before calling a PR ready to merge, obtain explicit approval from a fresh
  reviewer who has not seen the implementation discussion, and verify that CI
  passed. Both must cover the exact final PR commit. If the head changes,
  obtain fresh approval and verify CI again. Merge only at the author's
  explicit request.

## Releases

Follow [docs/releases.md](docs/releases.md) for versioning and publication.
Do not publish manually in place of the release workflow.
