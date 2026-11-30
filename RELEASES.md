# 0.8.1
<!-- Bump: patch -->
- Verify Colab VM release against the server and identify the VM when release is unconfirmed.
- Start local NFS volumes through rclone's control API and retain recovery data if writeback cannot be verified. Local volumes require NFS-enabled rclone 1.76.0 or newer.
