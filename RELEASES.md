# 0.5.0
<!-- Bump: minor -->
- Mount local directories on Colab with `-v LOCAL:TARGET[:ro|rw]` or named setup volumes. Setup jobs can opt into mount dependencies.
- For writable local volumes, sync and unmount the VM-side mount and confirm rclone's host writeback before releasing the VM. Preserve the local cache if writeback cannot be confirmed and keep a still-live transport available briefly for recovery.
- Extend existing VM environment values in `[env]` with `${NAME}`, without a shell entrypoint. Existing literal references like `${NAME}` must be written as `$${NAME}` after upgrading.
