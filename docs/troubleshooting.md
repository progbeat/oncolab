# Troubleshooting

- If Colab needs credentials, run `colab sessions` in a terminal and complete sign-in. `oncolab`
  does not hold your command's input open for a hidden login prompt.
- Creating a VM can take several attempts. The progress view shows the requested runtime and
  current attempt both during allocation and while waiting to retry. The wait also shows a
  countdown and reason, with the reason highlighted in yellow on color terminals. Timers use one decimal and switch from seconds to minutes, hours, and
  days as they grow. Use
  `--attempts N` to set the total (default 4), `--attempts 1` to disable retries, or
  `--attempts 0` to keep retrying transient failures until Ctrl+C. A rejected accelerator, session limit, or rate limit ends that run with a
  distinct error. Temporary connection errors can be retried during either the lookup or the
  allocation request. The initial retry delay is one second and increases on subsequent attempts.
  The server's Retry-After is never shortened. On a retryable response, a bounded run reports server holdoffs longer than two
  minutes and exits rather than retrying early. With `--attempts 0`, it shows the countdown and
  waits for that holdoff to finish or for Ctrl+C. The existing `COLAB_CLI_REQUEST_TIMEOUT`,
  `COLAB_CLI_RETRY_BACKOFF`, and `COLAB_CLI_ASSIGN_RETRIES` environment settings still apply;
  `--attempts` overrides the last one.
- Eligible setup steps can start while the Drive configuration is still transferring. The command
  uses its own channel on the same SSH connection and starts only once setup is ready.
- Interactive preparation, including `Setting up…` and its running jobs, disappears before the
  command starts by default. Add `--timings` to keep completed phase timings on stderr,
  with only the setup jobs that determined when setup could finish. If OpenSSH may
  need a key passphrase or password, it owns the terminal during authentication. With redirected
  stdout there is no live display. After allocation, SSH connection failures without a definite
  cause are retried against the same VM, with a fresh `--attempts` budget. Key or host verification
  failures stop immediately. After starting remote execution, `oncolab` never reruns your command
  on a connection loss. `oncolab` explains its own failures separately, without
  adding a completion message for the remote command. Use `--debug` for internal diagnostic
  locations without raw credential data. The main command's output is unchanged. Configured setup
  commands report captured output only on failure, service and readiness output stays quiet, and
  teardown output goes to stderr.
- **Command not found:** run `uv tool update-shell` and reopen your terminal.
- **SSH fails:** check [key selection](https://github.com/progbeat/oncolab/blob/master/docs/configuration.md#ssh); `oncolab`
  doesn't read `~/.ssh/config` for the Colab connection. If OpenSSH may need to
  ask for a passphrase, its prompt takes precedence over the live SSH timer.
- **VM cleanup wasn't confirmed:** check the VM endpoint in `colab sessions`.
  The temporary SSH session name isn't saved in the default Colab CLI config.
  Use Colab's Manage sessions view to stop that VM only once you know no writes are pending.
