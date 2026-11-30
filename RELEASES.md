# 0.8.1
<!-- Bump: patch -->
- Automatically stop a Colab VM when SSH or setup fails before the command can start, and confirm that the VM was released.
- Keep a potentially active command and unconfirmed writes recoverable, and include the VM ID when manual recovery is needed.
- Retain the SSH timing on connection failure.
- Start local NFS volumes through rclone's control API. Local volumes require NFS-enabled rclone 1.76.0 or newer.
