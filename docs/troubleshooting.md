# Troubleshooting

### The shell can't find `oncolab` or `colab`

Run `uv tool list`. If the tool is installed, run `uv tool update-shell` and
open a new terminal. Otherwise install the missing tool with
`uv tool install oncolab` or `uv tool install google-colab-cli`.

### Colab asks you to sign in

Run `colab sessions` in an interactive terminal and complete Google sign-in.
Do this before piping a script or other input to oncolab.

### Colab can't create the VM

- If the accelerator is unavailable, choose another model or omit `--gpu` or
  `--tpu` to use a CPU VM.
- If you've reached your session limit, run `colab sessions`. Save any pending
  work before stopping an idle VM to free a slot.
- If Colab rate-limits creation, wait for the requested interval. For repeated
  transient failures, set the [number of attempts](configuration.md#retry-and-progress-reference).

### SSH fails or asks for a passphrase

Check which [SSH key oncolab selects](configuration.md#ssh), even if the key
in your usual SSH configuration works for other hosts. Enter a key passphrase
in the terminal when prompted. If you pin host keys, verify the VM's key
independently before updating your known-hosts file.

### VM creation fails or SSH closes before the command starts

Try creating a separate CPU VM and connecting with the official Colab CLI.
This command stops the test VM when the check finishes.

```sh
(
  name="oncolab-check-$(python3 -c 'import uuid; print(uuid.uuid4().hex)')" || exit
  trap 'colab stop -s "$name"' EXIT
  trap 'exit 130' INT
  colab new -s "$name" && colab ssh -s "$name" -- echo ok
)
```

If the official CLI also fails, use its diagnostic before changing your
Oncolab profile or SSH keys. If it prints `ok`, compare the identity used
by each launcher.

### Setup seems slow or an expected command never starts

To time preparation, keep the same profile and setup options and replace
the payload with `true`, as in `oncolab --timings -- true`. Setup jobs
will run again. The rows under setup identify the dependency chain to
investigate. If a setup job fails, use its captured
output to diagnose the command in that job. For an internal launcher failure,
rerun with `--debug`. Remove credentials from profiles and command output
before sharing a log.

### A VM service doesn't open on localhost

Check that the service is running on the VM and listening on the remote port
in `-p LOCAL:REMOTE`. Open the local port on the computer running oncolab
while the session is active. [Port forwarding example](configuration.md#local-access-to-vm-ports)

### SSH dropped while the command was running

A dropped connection cannot resume the command. Oncolab requests VM release.
Check which outputs were saved before rerunning a command with side effects.

### oncolab could not confirm VM release

Look up the reported VM ID in Colab's **Manage sessions** view. Stop that VM
if it is still assigned.
