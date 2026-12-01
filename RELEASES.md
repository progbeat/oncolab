# 0.8.1
<!-- Bump: patch -->
- Retry recoverable SSH connection failures before command launch and keep the final SSH outcome in `--timings`.
- Stop and verify release from the launcher when the session fails, without repeating a command after connection loss. Normal shutdown is requested inside the VM.
- Start local volumes through rclone's API and keep the local cache when writeback is unconfirmed. Local volumes require NFS-enabled rclone 1.76.0 or newer.
