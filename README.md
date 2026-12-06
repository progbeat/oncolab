# oncolab

[![CI](https://img.shields.io/github/actions/workflow/status/progbeat/oncolab/tests.yml?branch=master&event=push&label=CI)](https://github.com/progbeat/oncolab/actions/workflows/tests.yml)
[![Latest release](https://img.shields.io/github/v/release/progbeat/oncolab)](https://github.com/progbeat/oncolab/releases/latest)
[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-blue)](https://github.com/progbeat/oncolab/blob/master/pyproject.toml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/progbeat/oncolab/blob/master/LICENSE)

Run a terminal command on a fresh Google Colab VM and get its exit status.
The VM schedules shutdown when the command exits. Save results you need to keep on
a mounted drive or in a local directory mounted with `-v`.

![Terminal demo of a script running on a Colab T4 GPU](https://raw.githubusercontent.com/progbeat/oncolab/demo-media/demo.webp)

## Quick start

On macOS or Linux, install [uv](https://docs.astral.sh/uv/) and OpenSSH.
You need a Colab account and a [supported SSH key](https://github.com/progbeat/oncolab/blob/master/docs/configuration.md#ssh).

```sh
uv tool install google-colab-cli
uv tool install oncolab
colab sessions                  # sign in before the first run
oncolab echo hello
```

A profile is optional. To upgrade, run `uv tool upgrade oncolab`.

## Run a command

```sh
oncolab bash                              # open an interactive shell
oncolab --gpu T4 nvidia-smi               # request a T4 GPU
oncolab --copy train.py python3 train.py  # send and run a local script
oncolab --timings echo hello              # see which setup steps delayed launch
```

`--copy` is a one-way upload, so save output to a [mounted directory](https://github.com/progbeat/oncolab/blob/master/docs/configuration.md#local-volumes).

To open a VM service at `http://localhost:8000` on your computer, forward its
port for the duration of the command.

```sh
oncolab -p 8000:8000 -- python3 -m http.server 8000 --bind 127.0.0.1
```

## Configure the VM

Save defaults in `~/.config/oncolab/config.toml`, or pass a file with `--config`.

- [Run setup jobs in dependency order](https://github.com/progbeat/oncolab/blob/master/examples/setup.toml).
- [Mount a Google Drive folder](https://github.com/progbeat/oncolab/blob/master/docs/configuration.md#google-drive-mounts). The VM receives the entire selected rclone config. Use a dedicated file containing only the remotes it needs.
- [Mount a local directory](https://github.com/progbeat/oncolab/blob/master/docs/configuration.md#local-volumes) for inputs or results.
- [Choose a sample profile](https://github.com/progbeat/oncolab/blob/master/docs/configuration.md#examples) for multiple mounts, environment variables, or a managed service.

## Troubleshooting

[Troubleshooting guide](https://github.com/progbeat/oncolab/blob/master/docs/troubleshooting.md) ·
[Configuration reference](https://github.com/progbeat/oncolab/blob/master/docs/configuration.md) ·
[Development](https://github.com/progbeat/oncolab/blob/master/docs/configuration.md#development)

Unofficial project, independent of Google.
