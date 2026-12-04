# 0.8.1
<!-- Bump: patch -->
- VM creation can recover when Colab asks oncolab to resubmit an allocation request.
- Recoverable SSH failures retry on the allocated VM before setup. When the command exits, the VM schedules shutdown. An SSH failure or interrupted launch triggers a local stop request.
- When updating profiles, put a `skip_if` on costly prerequisites you want to skip. Each job now checks its condition after its dependencies run.
- File uploads and streamed task input can overlap independent setup work.
- Local directory mounts require rclone 1.76.0 or newer with NFS support.
