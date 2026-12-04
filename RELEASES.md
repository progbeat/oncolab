# 0.8.1
<!-- Bump: patch -->
- VM creation can recover when Colab asks oncolab to resubmit an allocation request.
- Recoverable SSH failures retry on the allocated VM before setup. When the command exits, the VM schedules shutdown. An SSH failure or interrupted launch triggers a local stop request.
- File uploads and streamed task input can overlap independent setup work.
- Local directory mounts require rclone 1.76.0 or newer with NFS support.
