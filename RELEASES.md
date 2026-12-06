# 0.8.1
<!-- Bump: patch -->
- VM creation can recover when Colab asks oncolab to resubmit an allocation request.
- SSH failures can retry on the allocated VM before setup. OpenSSH status 255 permits one retry at most, even with `--attempts 0`. When the command exits, the VM schedules shutdown. An SSH failure or interrupted launch triggers a local stop request.
- When updating profiles, put a `skip_if` on costly prerequisites you want to skip. Each job now checks its condition after its dependencies run.
- File uploads and streamed task input can overlap independent setup work.
- Profiles that relied on teardown after a partial setup failure must now arrange their own cleanup for external resources. Teardown hooks run only after the foreground command exits.
- Local directory mounts require rclone 1.76.0 or newer with NFS support. Verify host writes even after command exit 0. The previous reconnect and cache recovery workflow has been removed.
