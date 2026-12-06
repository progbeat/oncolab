# Releases

For changes to distributed Python code, package configuration or locked
dependencies, bump the version in the same PR. Changes limited to
documentation, examples, tests or CI keep the existing version and release notes.

1. Choose one patch, minor or major increment from the current `master`.
2. Update `[project].version` in `pyproject.toml` and run `uv lock`.
3. Replace `RELEASES.md` with the version, bump type and user-facing changes.
   Earlier notes are in GitHub Releases.

   ```markdown
   # 0.2.0
   <!-- Bump: minor -->
   - Describe the change for users.
   ```

Merge one version bump at a time. Update the next package PR against
`master` and wait for a fresh `release-policy` check. Require that up-to-date
check in branch protection if multiple maintainers merge releases.

Merging triggers publication to GitHub Releases and PyPI. Enable GitHub
Immutable Releases before merging and protect version tags. The workflow can
detect disabled immutability only after publication.

Before retrying a failed release, verify that any existing tag points to the
exact commit that passed tests. Never move a published tag or replace a published asset.
If the `release` job fails after publishing an immutable GitHub release, rerun
that job on the original tested commit to verify and reuse the published distributions.
If PyPI upload fails after GitHub publication, fix the cause and rerun **only the
failed job** on the original workflow run. It needs the manifest digest from
the successful release job. Investigate a digest mismatch before retrying.

## One-time PyPI setup

In GitHub **Settings → Environments**, create the `pypi` environment before
merging the first release. Restrict deployments to the `master` branch and
exclude tags. Set required reviewers if you want to approve uploads.

On PyPI, add a [pending Trusted Publisher](https://docs.pypi.org/trusted-publishers/creating-a-project-through-oidc/).
For an existing project, use its **Publishing** settings.

| Field | Value |
| --- | --- |
| PyPI project name | `oncolab` |
| GitHub owner | `progbeat` |
| Repository name | `oncolab` |
| Workflow filename | `tests.yml` |
| Environment name | `pypi` |

A pending publisher does not reserve the project name. After the first upload,
verify a fresh installation with
`uv tool run --no-cache --from "oncolab==<version>" oncolab --version`.
