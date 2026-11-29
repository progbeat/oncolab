# oncolab demo media

This branch publishes the terminal recording embedded in the project README and the PyPI description. Its history contains exactly two commits:

1. A root commit containing only this README.
2. One media commit containing the current `demo.webp`.

## Replace the recording

Start from a fresh checkout of `origin/demo-media`. Keep the name `demo.webp` and use a validated, real recording of `oncolab --gpu T4 nvidia-smi` without speeding up the terminal output. Replace the file and amend the media commit; do not append another commit or retain a remote branch or tag for the superseded media.

```sh
git fetch origin demo-media
old_tip=$(git rev-parse refs/remotes/origin/demo-media)
test "$(git rev-parse HEAD)" = "$old_tip" || exit 1
test "$(git rev-list --count HEAD)" = 2 || exit 1

# Replace demo.webp with the new recording.
git add -- demo.webp
test "$(git diff --cached --name-only)" = demo.webp || exit 1
git commit --amend --no-edit
git push --force-with-lease="refs/heads/demo-media:$old_tip" origin HEAD:refs/heads/demo-media
```

If the lease fails, inspect the new branch tip before retrying. After publishing, verify that the branch still has two commits and that the same `demo.webp` URL serves the new file. Link to the branch path, not a commit hash: the media commit is intentionally replaced. This keeps old binaries out of the branch's reachable history; GitHub caches and existing clones may retain old objects.
