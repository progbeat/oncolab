# 0.8.1
<!-- Bump: patch -->
- Retry VM creation with the fresh token returned by Colab, as `colab new` does. The spinner shows the remaining wait and the error that caused it.
- Retry recoverable SSH failures before setup. After setup may have started, a failure or interruption stops the allocated VM and preserves the exit status.
- Stream files and task input over SSH, including while independent setup tasks run.
- Mount local directories through the rclone NFS API. Local volumes use session-scoped storage and require rclone 1.76.0 or newer with NFS support.
