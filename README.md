# oncolab

[![CI: passing](https://img.shields.io/github/actions/workflow/status/progbeat/oncolab/tests.yml?branch=master&event=push&label=CI)](https://github.com/progbeat/oncolab/actions/workflows/tests.yml)
[![Latest release](https://img.shields.io/github/v/release/progbeat/oncolab)](https://github.com/progbeat/oncolab/releases/latest)
[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-blue)](https://github.com/progbeat/oncolab/blob/master/pyproject.toml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/progbeat/oncolab/blob/master/LICENSE)

Run a command on a fresh Google Colab VM from your terminal. No notebook needed.
Use a GPU for a script, open a remote shell, or preview a remote server on localhost.
oncolab creates the VM. The remote runner requests shutdown after the
command and cleanup. If SSH reports a remote exit status, oncolab returns
without waiting for release; a background check can still stop a leftover
VM, even if the remote runner did not start. If the launcher fails, is
interrupted locally, or loses the SSH result, it attempts to stop the VM
before exiting.
It never repeats a command that may have started.

[Quick start](https://github.com/progbeat/oncolab/blob/master/README.md#quick-start) · [Run a command](https://github.com/progbeat/oncolab/blob/master/README.md#run-a-command) · [Configure the VM](https://github.com/progbeat/oncolab/blob/master/README.md#configure-the-vm)

![Live T4 run: oncolab prepares Git, FUSE, and rclone in parallel, then nvidia-smi reports a Tesla T4.](https://raw.githubusercontent.com/progbeat/oncolab/demo-media/demo.webp)

[Open the terminal demo](https://github.com/progbeat/oncolab/blob/demo-media/demo.webp)

## Quick start

On macOS or Linux, you need [uv](https://docs.astral.sh/uv/), OpenSSH, and a Colab account.

1. Install the official Colab CLI if needed: `uv tool install google-colab-cli`.
2. Run `colab sessions` to sign in. Make sure you have a
   [supported SSH key](https://github.com/progbeat/oncolab/blob/master/docs/configuration.md#ssh).
3. Run your first command:

   ```sh
   uv tool install oncolab
   oncolab echo hello
   ```

Expect `hello`. No profile or Drive mount is needed. Update with `uv tool upgrade oncolab`.

## Run a command

```sh
oncolab bash                              # open an interactive shell
oncolab --gpu T4 nvidia-smi                # request a GPU, subject to availability
oncolab --copy train.py python3 train.py  # send and run a local script
oncolab --timings echo hello              # keep a breakdown of startup time
```

Forward a port to preview a server from your browser:

```sh
oncolab -p 8000:8000 -- python3 -m http.server 8000 --bind 127.0.0.1
```

Open `http://localhost:8000` while the command is running. That port is not public.
The VM's disk is temporary. Save anything you want to keep before the command exits.

## Configure the VM

Save a profile in `~/.config/oncolab/config.toml` or select one with `--config`.

- [Set up tools before your command](https://github.com/progbeat/oncolab/blob/master/examples/setup.toml).
- [Mount a Google Drive folder](https://github.com/progbeat/oncolab/blob/master/examples/work.toml).
  The example selects a [dedicated rclone config](https://github.com/progbeat/oncolab/blob/master/docs/configuration.md#google-drive-mounts).
  Create it beside the profile with `rclone --config ./rclone-colab.conf config`.
  oncolab sends the **entire selected file** to the VM, including any other
  remotes or credentials in it.
- [Mount a local directory](https://github.com/progbeat/oncolab/blob/master/docs/configuration.md#local-volumes) with `-v`.
- [Browse more profiles](https://github.com/progbeat/oncolab/blob/master/docs/configuration.md#examples)
  for environment variables, multiple mounts, and custom setup.

## Troubleshooting

- **Command not found:** run `uv tool update-shell` and reopen your terminal.
- **Can't sign in:** run `colab sessions` to finish signing in.
- **SSH authentication failed:** check your [SSH key](https://github.com/progbeat/oncolab/blob/master/docs/configuration.md#ssh).
- **GPU unavailable:** try another model or omit `--gpu` to use a CPU VM.
- **Setup failed or cleanup was unconfirmed:** see the relevant symptom in the guide below.

[Full troubleshooting guide](https://github.com/progbeat/oncolab/blob/master/docs/troubleshooting.md) ·
[Configuration reference](https://github.com/progbeat/oncolab/blob/master/docs/configuration.md) ·
[Development](https://github.com/progbeat/oncolab/blob/master/docs/configuration.md#development)

[MIT license](https://github.com/progbeat/oncolab/blob/master/LICENSE) · Unofficial; not affiliated with Google.
