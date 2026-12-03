# Troubleshooting

### The shell can't find `oncolab` or `colab`

Check `uv tool list`. If the missing tool is installed, run
`uv tool update-shell`, open a new terminal, and try `oncolab --version` or
`colab --help`. If it isn't installed, run `uv tool install oncolab` or
`uv tool install google-colab-cli`.

### Colab asks you to sign in

Run `colab sessions` in a terminal and complete Google sign-in. Then retry
`oncolab echo hello`. Sign in before piping a script to oncolab; it won't
read a sign-in response from the command's stdin.

### Colab can't create the VM

- **The accelerator was rejected:** try a different GPU or TPU, or remove
  `--gpu` / `--tpu` for a CPU VM.
- **Colab reports a session limit:** run `colab sessions` and end an idle
  session if you no longer need it. First check that it has no pending writes.
- **Colab reports a rate limit:** wait before starting another run.
- **The progress says `Waiting to retry…`:** the countdown shows the time
  left before the next attempt. The error that caused the wait appears in
  yellow when color is enabled, for example `503 unavailable` or
  `request timed out`.
  For transient failures, `--attempts N` sets the number of attempts
  (default: 4), `--attempts 1` disables retries, and `--attempts 0` retries
  until you press Ctrl+C. If Colab asks for a wait longer than two minutes, a
  bounded run reports the delay and exits rather than retrying early. If
  Colab may already have accepted a creation request, oncolab checks the
  same notebook ID first. It uses the VM if Colab returns one. If Colab
  returns a fresh allocation token, oncolab submits it for that same ID.

### SSH fails or asks for a passphrase

Follow the [SSH key selection guide](configuration.md#ssh). The key you use
for other hosts in `~/.ssh/config` is not selected automatically for Colab.
If OpenSSH asks for a passphrase, respond in the terminal; the prompt takes
precedence over progress. If host verification fails, verify the host key
before reconnecting.

### Setup seems slow or an expected command never starts

Run `oncolab --timings echo hello` with the same profile to see whether VM
creation, SSH, or a setup job is taking the time. The progress is temporary by
default and doesn't appear when stdout is redirected. If a setup job fails,
read its error and captured output; fix that job before rerunning. For an
internal failure, retry with `--debug` for diagnostic details. Redact sensitive
profile values and command output before sharing them.

### A VM service doesn't open on localhost

Check that the service is still running and listening on the remote port
you passed to `-p LOCAL:REMOTE`. Open the *local* port in your browser while
oncolab is running. See [port forwarding](configuration.md#local-access-to-vm-ports)
for a loopback example.

### SSH dropped while the command was running

oncolab asks Colab to stop the VM if the connection cannot continue. It
never retries a command that may have started. Check any expected outputs
before running it again.

OpenSSH cannot resume a running command after the connection drops. Exit
255 triggers local VM release, including when the command itself returns
255. Use a different exit code for an application error.

### oncolab could not confirm VM release

`[VM release unconfirmed]` includes the VM ID if the remote shutdown helper
could not start or Colab did not acknowledge a local stop. Check that ID in
Colab's Manage sessions view and stop it there if it is still assigned.
With `--debug`, a failed local stop also reports the worker's failure category.
