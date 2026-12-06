# oncolab reference

## Command execution

Put oncolab options before the command. Use `--` to mark the boundary and
`bash -c '…'` to evaluate shell syntax on the VM. Commands start in the
profile's `workdir`, which defaults to `/content`. SSH allocates a remote
terminal when both local stdin and stdout are terminals.

## SSH

Install the official Colab CLI as `colab` on your PATH. Oncolab looks for
`~/.ssh/id_ed25519.pub` first, then `~/.ssh/id_ecdsa.pub`. It uses the
matching identity when available and falls back to the Colab CLI's key
selection if neither public key exists. Host entries in `~/.ssh/config`
do not apply. [Colab CLI SSH key guide](https://github.com/googlecolab/google-colab-cli/blob/main/docs/06_ssh_access.md)

By default, oncolab trusts the authenticated Colab bridge. To pin a host key,
set `[ssh].known_hosts` to a local known-hosts file with an independently
verified key for `colab-runtime`. Use `-A` to forward your local SSH agent only
when the remote command needs it and you trust the VM and its software.

## Retry and progress reference

`--attempts N` sets separate attempt budgets for VM allocation and SSH
connection to that VM. The default is four attempts each. Use `--attempts 1`
to disable retries or `--attempts 0` to remove the configured limit. If Colab
requests a delay longer than two minutes, a run with a finite budget stops.
Wait the requested interval before starting again. Proxy errors without a
clear temporary cause stop the launch.

OpenSSH uses status 255 for timeouts and permanent failures such as rejected
keys. Oncolab allows one retry after status 255 and stops after the second
such failure, including with `--attempts 0`.

| Environment variable | Controls | Default |
| --- | --- | --- |
| `COLAB_CLI_ASSIGN_RETRIES` | Extra attempts after the first, overridden by `--attempts` | 3 |
| `COLAB_CLI_RETRY_BACKOFF` | Initial retry delay in seconds | 1 |
| `COLAB_CLI_REQUEST_TIMEOUT` | Colab API request timeout in seconds | 120 |

Oncolab retries only before sending the setup plan, while the command’s input
is safe to send.
If SSH can prompt directly on the command’s terminal (for example, with stdout
redirected), a failed attempt ends the launch. Load the key into `ssh-agent`
to allow retries without a passphrase prompt. Check for side effects before
rerunning a command after a disconnect.

When stdin and stdout are terminals, live progress clears before command output
or a final launch error. If Ctrl+C interrupts preparation, progress stays visible
through cleanup. Oncolab then clears it and prints `[cancelled]`. Once the command
owns the terminal, Ctrl+C goes to the command as ordinary terminal input.
Use `--timings` to keep the setup critical path on stderr, including failed
steps. Setup time starts at SSH connection and includes runner startup and
delivery of the plan.

## Local volumes

Mount an existing directory from your computer with
`-v LOCAL:TARGET[:ro|rw]` (or `--volume`). Volumes are writable by default.
Use `:ro` for inputs. For a Google Drive remote, use [a Drive mount](#google-drive-mounts).

```sh
mkdir -p data results
oncolab -v ./data:/content/data:ro -v ./results:/content/results -- python3 -c \
  'from pathlib import Path; print(list(Path("data").iterdir())); Path("results/hello.txt").write_text("hello")'
```

Install rclone 1.76.0 or newer with NFS support on the local computer.
You can export a directory without local root access or FUSE. The NFS export uses loopback and
does not authenticate clients. Use trusted hosts and commands, keep the NFS
port private, and avoid cross-machine locking or concurrent writers to the
same directory.

If a setup job needs the volume, declare the dependency explicitly.

```toml
[setup.input]
volume = { source = "./data", target = "/content/data", readonly = true }

[setup.inspect]
needs = ["input"]
run = ["ls", "/content/data"]
```

CLI sources are relative to the current local directory. Profile sources are
relative to the TOML file. Choose a target below `/content`, `/mnt`, `/home`
or `/root` that does not overlap another mount or copy. The target must not
already be mounted. If your command replaces the mount, teardown leaves the
replacement in place.

Exports last for the lifetime of the launcher. Writes are cached locally and
may take time to reach the source directory. On orderly exit, oncolab waits
for rclone's write queue to drain while rclone responds. An interruption or
an unresponsive rclone can leave writes unconfirmed. Verify important results
in the local source directory even if the command exits 0 or calls `fsync`.
The previous recovery workflow that retained the cache or let you reconnect
to the VM has been removed.

## Profiles

Oncolab loads `$XDG_CONFIG_HOME/oncolab/config.toml` (usually
`~/.config/oncolab/config.toml`). Pass `--config FILE` to use a project file.
Use only trusted profiles and scripts, since setup can execute code.

`--profile NAME` selects a named profile. Omit it to use the base configuration.

### Choosing setup jobs

```toml
[launch]
needs = ["git"]

[setup.git]
run = "command -v git >/dev/null"

[setup.node]
run = "apt-get update -qq && apt-get install -y -qq nodejs npm"

[profiles.web]
ports = ["5173:5173"]

[profiles.web.launch]
needs = ["git", "node"]

[profiles.web.launch.env]
NODE_ENV = "development"
```

With this file, `oncolab -- git --version` selects the git job. Add Node for
one invocation with `oncolab --needs node -- npx --version`. To use the web
profile's jobs, port and environment together, try
`oncolab --profile web -- node -p process.env.NODE_ENV`.

Omit `[launch].needs` to select all configured jobs. Set `needs = []` to
start with none. `--needs` adds jobs to the selection and accepts comma-separated
names and shell globs such as `--needs 'apt-*'`. Each selected job and its
dependencies run once. A selector must match at least one job. CLI copies,
Drive mounts and local volumes apply regardless of job selection.

### Standard setup jobs

Use these names in `needs`, `[launch].needs` or `--needs`. On the CLI,
specify the full `std:` name. Unprefixed names select your own tasks.

| Job | When to select it |
| --- | --- |
| `std:fusermount3` | A command needs the `fusermount3` executable. Install the full `fuse3` package separately if required. |
| `std:rclone` | A command needs the `rclone` executable without mounting Drive or transferring credentials. |

Drive mounts already select their installers. If you set `PATH` in TOML,
include the install directory and system paths, for example
`PATH = "${HOME}/.local/bin:${PATH}"`.

### Profile overrides

A named profile can override `workdir`, `ports`, shared `env`, and the
command's `needs`, `entrypoint` or `env`. Setup job definitions are shared.
Omitted fields inherit the base value. Lists replace the base list (use
`[]` to clear it), and environment tables merge by key. Select one profile
per run. CLI `--needs` and `--publish` add to the selected configuration.

### Working directory and environment

```toml
workdir = "/content/project"

[env]
MODE = "train"
PATH = "/content/tools/bin:${PATH}"
```

Put `workdir` before the first TOML table. Use an absolute VM path. Oncolab
creates it if needed and starts setup and the entrypoint there.

| Setting | Receives the values |
| --- | --- |
| `[env]` | Setup, including rclone, teardown, entrypoint and command |
| `[launch.env]` or `[profiles.<name>.launch.env]` | Entrypoint and command |
| `-e` / `--env` | Entrypoint and command, overriding both tables |

In TOML, `${NAME}` expands once from the VM environment before configured
values are applied. Command-only references can use oncolab's mount variables.
References to unset variables fail. An empty reference in `PATH` also fails.
Use `$${NAME}` for a literal `${NAME}`. Bare `$NAME` and shell expressions
are literal.

Use `-e NAME` to forward an exported local variable. If it is absent locally,
the command sees it as unset even if the profile or VM supplied it.
`-e NAME=` sets an empty value. `-e NAME=VALUE` passes the value literally.
Repeat the flag as needed, with the last occurrence taking precedence.
Keep secrets out of command-line values and plaintext profiles.

Drive helpers search `$HOME/.local/bin`, the profile's `PATH`, then the VM's
original paths. Your own commands use the configured `PATH`. Rclone backend
options can go in `[env]`. Oncolab reserves rclone's control connection settings.

### Copy local files

Use `--copy LOCAL[:REMOTE]` for a one-way upload, or a [setup task](#setup-tasks)
for recurring copies. To write results back to your computer, use a [local volume](#local-volumes).

```sh
oncolab --copy train.py -- python3 train.py
oncolab --copy ./project:code -- ls code
oncolab --copy-to 'train:today.py' ./ -- ls 'train:today.py'
```

CLI sources resolve from the local working directory. The default destination
is the source basename under the VM's `workdir`. Relative destinations also
resolve there. A trailing slash names a containing directory. Otherwise the
destination is the new file or directory name. Use `--copy-to LOCAL REMOTE`
for literal paths containing a colon.

The copied file or directory must have a new, non-overlapping destination
outside any mount. Directories include hidden files. Symlinks and special
files are rejected. Keep the source tree unchanged during upload.

A CLI upload can overlap setup. If a setup job needs the file, put the copy
in that job or name the copying job in `needs`. Use a CLI copy to create
`workdir` or one of its parents before setup. The main command waits for all
copies and selected setup jobs.

### Setup tasks

Define each job under `[setup.<name>]`. Use `description` to label it in the
progress display. List prerequisite jobs in `needs`. The whole job, including
its copy, waits for them. Independent jobs run concurrently regardless of TOML
order. Unknown dependencies and cycles in the selected jobs fail before allocation.

Use `run` for a command that must finish successfully. Use `start` for a
foreground service that should live through the session. Add a `ready` probe
if dependents must wait until the service can accept work. The probe has
30 seconds to succeed and stops running after startup.

For `run`, `start`, `ready` and `teardown`, a string runs in Bash with
`-e -o pipefail`. Use an array for exact arguments without shell expansion.
Each hook has its own process. Put shared values in `[env]` so later
hooks and the command see them.

```toml
[setup.install]
copy = "install.sh:-"
run = ["bash", "-e", "-o", "pipefail", "-s"]

[setup.input]
needs = ["install"]
copy = { source = "input.txt", target = "data/input.txt", chmod = 0o644 }
```

Task `copy` accepts a short path, a table with `source`, optional `target`
and optional `chmod`, or a list of either. Local sources resolve relative to the
profile. Selected tasks need their local sources to exist before allocation,
even when a VM-side `skip_if` would skip the upload. Relative VM targets use
`workdir`. Omit `run` and `start` for a copy-only job. Target `-` streams
one file into the task's stdin, leaving the main command's stdin available.
A ready service can continue reading that stream after the command starts.
A local read failure can interrupt the running command.

On orderly exit, each started task's `teardown` runs before its service stops
and its dependencies are released. Set a timeout in the hook if you need one.
If a hook fails, the remaining hooks still run and the command keeps its exit
status. Hooks are skipped if setup fails or the main command cannot start.
Ctrl+C can also interrupt cleanup. Save critical results before teardown.

For older profiles, rename `depends` to `needs`. Migrate a local `script`
using the `copy` and Bash options in the install task above.

#### Skip setup when it is already satisfied

Set `skip_if` to a shell string or an argv array. The check runs in the job's
environment and working directory after its dependencies complete and before
its own copy, mount or command.

```toml
[setup.tools]
run = "./install-project-tools"

[setup.git]
needs = ["tools"]
skip_if = "command -v git >/dev/null"
run = "./install-git"
```

Exit 0 skips the job and its teardown and allows dependents to proceed.
Exit 1 runs the job. Any other exit or failure to start the check fails setup.
To avoid an expensive prerequisite, put a `skip_if` on that prerequisite too.
Skipping every Drive mount skips credential transfer and implicit installers.
Explicitly selected installers still run. A local volume export can start
before its `skip_if` is checked.

### Google Drive mounts

1. Create a dedicated file with `rclone --config ./rclone-colab.conf config`.
   Add only the remotes the VM should access. **The VM receives the entire
   file, including credentials for other remotes.** When authorizing a
   read-only remote for existing files, choose the `drive.readonly` OAuth
   scope. The `drive.file` scope covers only files accessible to the app.
   [Install rclone](https://rclone.org/install/)
2. Copy the [one-folder profile](../examples/work.toml) beside that file,
   replacing `gdrive` in `gdrive:work` with your remote name and `work` with
   a path in that remote. Run `oncolab --config work.toml -- ls /mnt/work`.

If your profile leaves `[rclone].config` unset, select the dedicated file for
a one-off mount from its directory.

```sh
RCLONE_CONFIG=./rclone-colab.conf oncolab \
  --mount source=gdrive:work,target=/content/work,readonly -- ls /content/work
```

Mounts default to read/write. Use `,readonly` on the CLI or `readonly = true`
in TOML to restrict writes through the mount. This leaves the credential's
OAuth permissions intact. Writing requires both a writable mount and a
write-capable credential. Use TOML for paths containing literal commas.
Choose empty, non-overlapping target directories below `/content`, `/mnt`,
`/home` or `/root`.

Declare a named `mount` task and use `needs` in jobs that access it. A target
variable can exist before mounting. The variable is `ONCOLAB_MOUNT_<NAME>`,
with the name uppercased and hyphens replaced by underscores. A mount named
`work` also sets `COLAB_DRIVE`. Skipping the mount removes its target from
the environment of later jobs and the command. An explicit CLI request for
the same mount still attaches it.

All Drive mounts use one rclone config. Oncolab looks for it in this order.

1. `[rclone].config` accepts `~` and resolves relative paths beside the profile.
2. `RCLONE_CONFIG` resolves relative paths from the invocation directory
   and treats a quoted `~` literally.
3. With local rclone 1.66 or newer, oncolab asks rclone for its active path.
   For older versions, set the path explicitly.
4. Without local rclone, oncolab can use a single existing config among
   `$XDG_CONFIG_HOME/rclone/rclone.conf`, `~/.config/rclone/rclone.conf`
   and `~/.rclone.conf`. If several exist, select the one the VM should receive.

A preconfigured Drive mount can run without rclone installed locally.
Oncolab installs the VM tools it needs. An encrypted config must unlock
noninteractively on the VM. Local password helpers stay on your computer,
and command-only `-e RCLONE_CONFIG_PASS` cannot unlock a setup mount.
The staged config is removed before the command starts. Rclone config
changes on the VM are not saved back to your local file.

When migrating from `[mounts.<name>]`, move each mount to `[setup.<name>].mount`
and rename `read_only` to `readonly`. Remove `[rclone].allow_full_drive` and
per-mount config overrides. Review every remote and OAuth grant in the selected
file before running an old profile under the new full-file transfer behavior.

### Local access to VM ports

Use repeatable `-p LOCAL_PORT:REMOTE_PORT` (or `--publish`) or set top-level
`ports = ["8080:8765"]` before the TOML table headers. In that example, open
`127.0.0.1:8080` locally to reach a service listening on `127.0.0.1:8765`
on the VM. Forwarded ports accept local loopback TCP connections for the
duration of the session.

### Entrypoint

Set `[launch].entrypoint` to an argument array to prefix the requested command.
For example, this runs `oncolab -- python train.py` as `nice -n 10 python train.py`.

```toml
[launch]
entrypoint = ["nice", "-n", "10"]
```

A top-level `entrypoint` is an alternative to `[launch].entrypoint`. Specify
it in one place. Override it with `[profiles.<name>.launch].entrypoint`.
Setup runs before the entrypoint, so it can install a wrapper script. An
entrypoint that changes users may lose access to root-owned FUSE mounts.

## Examples

| Profile | Use it for |
| --- | --- |
| [setup.toml](../examples/setup.toml) | Two ordered setup jobs without storage mounts |
| [work.toml](../examples/work.toml) | One read-only Drive folder |
| [drive.toml](../examples/drive.toml) | Two Drive folders with different write permissions |
| [git-on.toml](../examples/git-on.toml) | Git and Git-on with a Drive mount |
| [path.toml](../examples/path.toml) | Prepending a tool directory to the VM's PATH |
| [showcase.toml](../examples/showcase.toml) | A service with task-local copies, readiness and teardown. Supply the referenced input files. |

## Security and cleanup

The VM schedules shutdown when the command exits and can still appear in
Colab briefly afterward. A failed local copy turns a successful command into
exit 1. A nonzero SSH status takes precedence.
Reserve status 255 for SSH failures. If your command exits 255,
SSH drops, or the local launch is interrupted, oncolab requests release
directly from Colab. If release is unconfirmed, [check the VM in Colab](troubleshooting.md#oncolab-could-not-confirm-vm-release).

In an interactive session Ctrl+C reaches the foreground command. To let SSH
return after a command starts a background process, detach that process's
standard streams. An open stdout or stderr can keep the session alive.

## Development

```sh
uv --no-config sync --locked
uv --no-config run --locked python -m unittest discover -s tests -v
uv build
```
