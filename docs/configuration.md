# oncolab reference

## Command execution

Commands start in the profile's `workdir` (`/content` by default). A remote terminal is allocated when both stdin and
stdout are terminals. Put `oncolab` options before the command; `--` explicitly
marks the boundary. The remaining arguments are passed to the command. Use
`bash -c '…'` when you want shell syntax evaluated on the VM.

## SSH

The public installer uses HTTPS; no GitHub SSH key is needed. The connection
to Colab does not read `~/.ssh/config`. `oncolab`
looks for `~/.ssh/id_ed25519.pub` first, then `~/.ssh/id_ecdsa.pub`, and uses the
matching identity if found. Otherwise it falls back to the official CLI's
selection. For a new key, see the [Colab CLI SSH guide](https://github.com/googlecolab/google-colab-cli/blob/main/docs/06_ssh_access.md).

`-A` forwards your SSH agent; leave it off unless the command needs it and you
trust the VM and the software running there. The official Colab CLI must be
available as `colab` on PATH. Version 0.8.0 was used to test this release; the
dependency is not pinned.

## Retry and progress reference

See [troubleshooting](troubleshooting.md) for fixes to common problems.
Allocation retries temporary failures in lookup or creation, starting with a
one-second delay. A server-provided `Retry-After` is never shortened.
`COLAB_CLI_REQUEST_TIMEOUT`, `COLAB_CLI_RETRY_BACKOFF`, and
`COLAB_CLI_ASSIGN_RETRIES` still apply; `--attempts` overrides the last one.
Once the VM has been allocated, retryable SSH failures receive a fresh
attempt budget on that VM. Key and host verification failures are not retried.

Use `--timings` to retain finished phases on stderr. The SSH row includes
any connection retries and shows a check mark on success or a cross on
failure. The setup summary keeps only the jobs on the dependency chain that
determined when setup ended.
Command output is unchanged. Setup commands show captured output on failure,
service and readiness output stays quiet, and teardown output goes to stderr.

## Local volumes

Local volumes require an NFS-enabled rclone 1.76.0 or newer on the host.

To mount a directory from the machine running oncolab, use repeatable
`-v LOCAL:TARGET[:ro|rw]` (or `--volume`). This is separate from
`--mount`, which mounts an rclone remote such as Google Drive.

```sh
mkdir -p results
oncolab -v ./data:/content/data:ro -v ./results:/content/results -- python3 -c \
  'from pathlib import Path; print(list(Path("data").iterdir())); Path("results/hello.txt").write_text("hello")'
```

Install a recent rclone with `rclone serve nfs` on the local computer. The VM
uses its native NFS client; the local computer needs neither root nor FUSE.
Only the selected directories are exported, through a loopback SSH reverse
forward. The NFS server does not authenticate clients; only use this on a
trusted local computer with a trusted VM and command. Never expose the NFS
port publicly. Volumes are not POSIX-equivalent to local bind mounts: do not
rely on cross-machine file locking or allow concurrent writers to the same
directory from different sessions.

For setup steps that need the volume, declare it as a named dependency:

```toml
[setup.input]
volume = { source = "./data", target = "/content/data", readonly = true }

[setup.inspect]
needs = ["input"]
run = ["ls", "/content/data"]
```

CLI sources are relative to the current local directory; profile sources
are relative to the profile. Use existing directories. The default is
read/write; request read-only explicitly for inputs. Copies cannot target
a mounted directory. Setup jobs without a dependency can run concurrently
with mounting; the command starts after setup succeeds.

Writable volumes use a local rclone cache. On orderly teardown, oncolab
syncs and unmounts the VM's filesystem, then drains the host's pending writes
before releasing the VM. A command-side `fsync` is not a confirmation of
host writeback. Once the user command may have started, the Ctrl+C wait
allows teardown time for each local volume. A second Ctrl+C skips the
remaining writeback wait, including in an interactive SSH terminal. If the
connection cannot report that interruption, oncolab falls back to a bounded
wait. In a terminal, a command exit status of 130 counts as the first
interruption. If oncolab cannot confirm the flush, it reports a failure and
retains its cache and recovery information. If the SSH connection is still
usable, oncolab keeps the original transport and local exports available for
up to ten minutes and prints a reconnect command. Use that command to stop
processes still using the mount, then run `sync -f /path/to/mount` followed by
`umount /path/to/mount` on the VM. On the host, check the VFS queue and stats
over the rclone socket recorded in `transport.json`; only stop the VM after
confirming the writes are on the host. If the transport is already lost or
expires, the local cache can only contain bytes already received.

The reported cache directory may contain private file data. Do not remove
it until you have recovered or discarded those writes. When a volume contains
oncolab's private writeback directory, rclone hides that subtree automatically.
You cannot export the private directory itself or one of its subdirectories.
This filter does not protect the cache if a parent directory is renamed on a
writable volume. Mount your whole home only into an environment you trust.

## Profiles

No profile is loaded from the current project automatically. The default is
`$XDG_CONFIG_HOME/oncolab/config.toml` (usually
`~/.config/oncolab/config.toml`); `--config` selects a file explicitly.
Profiles can execute code. Use only profiles and scripts you trust.

`--config FILE` chooses a TOML file. `--profile NAME` chooses one named launch
profile inside it. Without `--profile`, oncolab uses the base configuration.
Use `[launch]` for settings that control how the command runs. The command
itself still comes from the CLI.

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

`oncolab -- git --version` selects only the git job. Add Node for one run with
`oncolab --needs node -- npx --version`, or use the named profile with
`oncolab --profile web -- npm run dev` when the working directory has the app.
`--needs` accepts comma-separated names and shell-style globs (quote them, as in
`--needs 'apt-*'`). Names are the short names under `[setup.*]`. A selector
that matches nothing is an error before VM allocation.

`[launch].needs` selects baseline jobs; `--needs` adds to that selection.
Each job's dependencies are included automatically, and every job runs once.
Omit the baseline to keep running all configured jobs, or set `needs = []`
to run only explicitly requested jobs and their dependencies. CLI copies,
Drive mounts, and local volumes
requested with `--copy`, `--mount`, or `--volume` are independent of this
selection.

### Standard setup jobs

Use the `std:` prefix in setup `needs`, `[launch].needs` (including named
profiles), or as an exact `--needs` name:

```toml
[profiles.tools.launch]
needs = ["std:fusermount3", "std:rclone"]
```

| Job | Provides on the VM |
| --- | --- |
| `std:fusermount3` | The `fusermount3` executable, not necessarily the full `fuse3` package. |
| `std:rclone` | The `rclone` executable, without copying credentials, starting a daemon, or mounting storage. |

These jobs are opt-in unless another feature needs them. Drive mounts reuse
the same preparation; each job runs at most once per invocation. An unprefixed name
still refers to a user-defined setup step. If you replace `PATH`, retain
`~/.local/bin` and the system directories to use the prepared executables.

### Profile overrides

A profile can override `workdir`, `ports`, shared `env`, and the command's
`needs`, `entrypoint`, or `env`. Setup job definitions remain shared.
Omitted fields inherit the base value. Lists replace the base list when
specified; use an empty list to clear it. Environment tables merge by key.
Profiles do not stack or inherit from one another. After selecting a profile,
CLI options work as usual; for example, `--needs` adds to the selected
profile's baseline and `--publish` adds a port mapping.

### Working directory and environment

```toml
workdir = "/content/project"

[env]
MODE = "train"
PATH = "/content/tools/bin:${PATH}"
```

Put `workdir` before any table header. It must be an absolute path on the VM
filesystem. It is created if needed and is the starting directory for setup
and the command, before any `cd` in the entrypoint. The `[env]` table sets
values for setup (including Drive preparation and rclone), task teardown,
the entrypoint, and the command.

Use `[launch.env]` (or `[profiles.<name>.launch.env]`) for values that
should reach the entrypoint and command but not setup or teardown. For the
command, CLI `--env` takes precedence over `[launch.env]`, which takes
precedence over shared `[env]`. Command-only references use the same syntax, but expand against the command’s
SSH environment, including oncolab-provided mount variables, before
applying configured environment values.

`${NAME}` expands once from the VM's environment before any values in `[env]`
are applied. For example, the PATH above prepends a directory without a shell
entrypoint. References do not use local variables, other entries in `[env]`,
or CLI overrides. An unset reference is an error; for `PATH`, an empty
referenced value is also an error to avoid inserting the current directory.
Write `$${NAME}` for literal `${NAME}`. Bare `$NAME` and shell expressions are
not evaluated. CLI `--env NAME=VALUE` values remain literal.

Drive helpers search their
installation directory (`$HOME/.local/bin`), then the profile's `PATH`,
then the VM's original paths. The profile's own commands keep their
`PATH` unchanged. oncolab reserves rclone's private control transport
settings; backend options still reach rclone. Use
`-e NAME=VALUE` (or `--env NAME=VALUE`) to set an explicit value. With
`-e NAME`, `oncolab` takes the value from the exported local environment;
if it is absent locally, the variable is unset for the command even if the
profile or VM supplied it. CLI overrides apply to the entrypoint and command,
not to setup. `-e NAME=` sets an empty value. Repeat the option
as needed; the last occurrence wins. Forward only values you intend to
expose to the remote command. Avoid putting secrets in command-line values
or plaintext profiles.

### Copy local files

For recurring copies, set `copy` in a [named setup task](#setup-tasks).

For one-off copies, repeat `--copy` as needed:

```sh
oncolab --copy train.py -- python3 train.py
oncolab --copy ./project:code -- ls code
oncolab --copy data.csv:/tmp/input.csv -- wc -l /tmp/input.csv
```

Relative CLI sources resolve from the current local directory. Without a
destination, copy under the source basename into the VM working directory.
A relative destination is resolved against the same VM directory. A trailing
slash sets a containing directory; otherwise the destination is the exact new
file or directory path. If a local name contains a colon, pass separate literal
paths, for example `--copy-to 'train:today.py' ./` to copy it into the working
directory. Destinations must not exist or overlap a Drive mount.
Directories include hidden files; symlinks and other special entries are
rejected rather than followed. Copy only trusted local paths and keep the
source tree unchanged during upload. Changes on the VM are not copied back.

CLI copies stream over the same SSH connection while independent setup runs.
If a setup task needs a file, put its copy in that task or in another named
setup task and reference it with `needs`. If a CLI copy supplies the working
directory or one of its parents, setup also waits for it to establish the
working directory. The final command starts only after copy and setup succeed.

### Setup tasks

Name each task under `[setup.<name>]`. The optional `description` is displayed
during setup. `needs` lists task names. Dependencies gate the whole task,
including any file copy; independent tasks run concurrently and declaration
order is irrelevant. Unknown dependencies and cycles are rejected before
allocation.

Use `run` for a command that must exit successfully, or `start` for a process
managed through the end of the session. An optional `ready` probe on a
started process is retried until it succeeds or times out. Dependencies and
the main command wait for readiness; the probe is not a continuous health
check. Use a foreground process with `start`.

For `run`, `start`, `ready`, and `teardown`, a string runs in Bash with
`-e -o pipefail`; an array passes exact executable arguments without a
shell. Shell exports in one command do not carry to another.

```toml
[setup.install]
copy = "install.sh:-"
run = ["bash", "-e", "-o", "pipefail", "-s"]

[setup.input]
needs = ["install"]
copy = { source = "input.txt", target = "data/input.txt", chmod = 0o644 }
```

Task-local `copy` accepts the same short path form as `--copy`, a table with
`source`, optional `target` and optional `chmod`, or a list of these. Sources
are relative to the profile; relative VM targets use `workdir`. Use
`--copy` instead if the destination is the working directory itself or one
of its parents. A task can only copy, or copy before its `run` or `start`. The special target `-`
feeds one file into that task's stdin instead of copying to its destination
filesystem. It does not consume the main command's input. A ready service
can keep receiving its input after the main command starts; it may need the
main command to connect before consuming the rest. Late failures are reported
without interrupting the command or its cleanup.

On orderly cleanup, an optional `teardown` runs for a task that began,
even if it only partially completed, before releasing its dependencies.
If teardown fails, its dependencies and the VM stay running. On
[Ctrl+C during setup](#security-and-cleanup), teardown is not guaranteed.
Use `needs` for dependencies and `run` for commands. Older `depends` and
`script` fields are not supported. To run a local script, stream it into the
step with `copy = "prepare.sh:-"` and run `["bash", "-s"]`.

#### Skip setup when it is already satisfied

Set `skip_if` to a shell string or an argv array. oncolab checks it on the VM
in the setup environment before running any selected setup jobs. It must not
rely on files, mounts, or tools created by another setup job. During this check,
Drive path variables can describe candidate mounts; they do not confirm that a
mount exists.

```toml
[launch]
needs = ["fuse3"]

[setup.apt-update]
run = "apt-get update -qq"

[setup.fuse3]
needs = ["apt-update"]
skip_if = "command -v fusermount3 >/dev/null"
run = ["apt-get", "install", "-y", "-qq", "fuse3"]
```

Exit 0 marks the job satisfied without running its setup or teardown. Exit 1
runs the job normally. Other statuses or failure to start the predicate fail
setup. Dependencies needed only by skipped jobs do not run. Dependencies
requested directly or still required by another job run once. Select roots
explicitly as above: without `[launch].needs`, every configured job is
requested directly.

The predicate skips remote jobs, not local preparation. Local files must
still pass validation, local volumes can start their host-side exports,
and Drive credentials can be sent to the VM before the predicate runs.
Do not use `skip_if` to prevent credentials from reaching the VM.

### Google Drive mounts

1. If you do not already have a config, [install rclone](https://rclone.org/install/)
   locally and run [`rclone config`](https://rclone.org/commands/rclone_config/).
   For a separate file, use
   `rclone --config ./rclone-colab.conf config`, and add the Google Drive
   remotes you want to use on the VM. Choose OAuth scopes that grant only the
   access you need. `drive.file` is limited to files the app can access; use
   `drive.readonly` for read-only access to existing files.
2. Copy [the one-folder profile](../examples/work.toml) beside your
   `rclone-colab.conf`. It selects that file explicitly. Substitute your remote
   and folder, then run `oncolab --config work.toml -- ls /mnt/work`. Change
   `[rclone].config` to select a different file, or omit it to use the default.
3. To write through a mount, use `readonly = false` (the default) **and** a remote
   whose OAuth grant permits writing to the intended files.

Declare `mount` as a named setup task so other tasks can wait for it with
`needs`. For a one-off mount with your local default config, use:

```sh
oncolab --mount source=gdrive:work,target=/content/work,readonly -- ls /content/work
```

CLI mounts are read/write by default, subject to the remote’s permissions.
Add `,readonly` (or `,readonly=true`) to mount without write access.

`source` uses rclone's `remote:path` notation. The part before the colon
names a section in the selected rclone config. One session can mount paths
from several named remotes in that file. If a source or target contains a
literal comma, declare the mount in TOML instead of using `--mount`.
Targets must be empty,
non-overlapping directories below `/content`, `/mnt`, `/home`, or `/root`.
For Drive mounts that run, the tool exports `ONCOLAB_MOUNT_<NAME>` to setup jobs
and the command (uppercased, with hyphens replaced by underscores). A mount named
`work` also sets `COLAB_DRIVE`. If `skip_if` skips a named mount but an identical `--mount` is requested,
jobs that need the named mount still wait for it to be ready. Otherwise, a
mount pruned by `skip_if` provides neither variable.

All mounts in the session share one rclone config. If `[rclone].config` is
set, use that file; `~` is expanded and relative paths resolve beside the
TOML profile. Otherwise use the local rclone default. oncolab honors
`RCLONE_CONFIG` first, using rclone's literal path interpretation: relative
paths are relative to the invocation directory, and a quoted `~` is not
expanded. If the variable is unset, oncolab asks the installed
`rclone config file` for its path. If rclone is not installed locally,
oncolab checks `$XDG_CONFIG_HOME/rclone/rclone.conf`,
`~/.config/rclone/rclone.conf`, and `~/.rclone.conf` in order. Once the config exists,
you do not need a local rclone executable to run oncolab. oncolab installs
rclone and FUSE on the VM if needed. No mounts means no rclone config is
read. The selected file is sent in full, without section filtering.
Use an unencrypted config unless rclone can unlock it noninteractively on the
VM. Local password helpers do not follow the config, and `-e RCLONE_CONFIG_PASS`
only affects the main command, not the mount. VFS cache settings use rclone defaults.

If you're upgrading a profile with `[mounts.<name>]`:

1. Move each mount to a `mount` entry under `[setup.<name>]`. Rename
   `read_only` to `readonly` and refer to the task by name in `needs`.
2. Remove `[rclone].allow_full_drive` and any per-mount `config` overrides.
   Create one dedicated rclone config containing only the named remotes
   needed for this session, and set `[rclone].config` explicitly.
3. Review the selected file and its OAuth scopes before running. The previous
   version transferred only selected sections and rejected full-scope Drive
   credentials unless you opted in. The new version sends the entire
   selected file without that scope check; `readonly` is not an OAuth scope.

### Local access to VM ports

Use repeatable `-p LOCAL_PORT:REMOTE_PORT` (or `--publish`) or set a
top-level `ports = ["8080:8765"]` before any table headers. The mapping in
that example makes a service listening on the VM's `127.0.0.1:8765`
available at `127.0.0.1:8080` on the local machine. Ports are TCP, bind to
local loopback only, and are released when the session ends. This is not a
public URL.

### Entrypoint

An optional `[launch].entrypoint` array prefixes the command arguments, like
[Docker's exec form](https://docs.docker.com/reference/dockerfile/#entrypoint).
To set or extend environment variables, use
[`[env]` or `[launch.env]`](#working-directory-and-environment) instead.

For a profile that runs CPU-heavy jobs at a lower scheduling priority:

```toml
[launch]
entrypoint = ["nice", "-n", "10"]
```

With that profile, `oncolab -- python train.py` runs
`nice -n 10 python train.py` on the VM. This applies to the requested command,
not to SSH or the setup steps.

Set the base entrypoint either as a top-level `entrypoint` before the first TOML
table or as `[launch].entrypoint`, not both. A named profile can override either
with `[profiles.<name>.launch].entrypoint`.

For custom launch logic, the entrypoint can point to a script installed by setup.

An entrypoint that switches users may lose access to root-owned FUSE mounts.
Changing only `HOME` does not change the UID.

## Examples

| Profile | What it does |
| --- | --- |
| [setup.toml](../examples/setup.toml) | Runs two ordered steps without Drive. Try `oncolab --config examples/setup.toml -- cat /tmp/oncolab-sample/value` from the checkout. |
| [work.toml](../examples/work.toml) | Mounts one Drive folder read-only. |
| [drive.toml](../examples/drive.toml) | Mounts two folders with distinct read/write settings. Create `rclone-colab.conf` beside the profile or set `[rclone].config` to an existing file. |
| [git-on.toml](../examples/git-on.toml) | Prepares Git and Git-on alongside a Drive mount, as in the demo. Set `[rclone].config` as in the two-folder example, adapt the mount, and review the install commands before use. |
| [path.toml](../examples/path.toml) | Prepends a tool directory to the VM PATH using `[env]`. |
| [showcase.toml](../examples/showcase.toml) | Demonstrates the configuration format, including per-task copies, a managed process, readiness, and teardown. The input files are illustrative and not bundled. |

## Security and cleanup

- A read-only mount limits filesystem operations, not the credential.
  Use a separately authorized read-only remote if the credential must be
  read-only. Use a trusted VM and trusted setup; avoid credentials in TOML,
  command arguments, or setup commands.
- The entire selected config travels byte for byte over SSH stdin and is
  staged in a private RAM-backed directory. Use a dedicated config and do
  not include credentials that should not be sent to the VM. After mounting,
  rclone's config save path is
  set to `/dev/null`, and the staging directory is removed before the
  entrypoint or command. The daemon stays alive to serve FUSE. Removing the
  Unix socket blocks new pathname connections, not already open ones.
- SSH normally trusts the authenticated Colab bridge. If you have independently
  verified host keys, set `[ssh].known_hosts` to a local file that pins
  `colab-runtime`. Do not use a key copied from an unverified connection.
- On a failed unmount or ambiguous SSH disconnect after command start,
  `oncolab` does not force-stop the VM. A release request does not prove the
  VM has gone away. oncolab briefly checks active assignments using the
  original Colab sign-in. If release cannot be confirmed, use
  `colab sessions` with the VM ID from the diagnostic.
- **Ctrl+C during setup.** Setup prepares the disposable VM. Do not rely on
  setup to make durable changes outside it. If oncolab knows the user command
  could not have started, Ctrl+C requests that Colab stop the VM without
  waiting for teardown. Setup teardown hooks and pending writes are not
  guaranteed, and changes already made are not rolled back. Once the command
  may have started, oncolab gives teardown time to finish. If an outstanding
  volume write cannot be confirmed, its local cache is retained.
- **Signal delivery.** Ctrl+C in an interactive remote terminal goes to its
  foreground process group. A signal sent to the local launcher reaches the
  admitted command only if an authenticated SSH path can carry it. If both
  the shared SSH channel and a non-interactive reconnect are unavailable,
  oncolab falls back to disconnect cleanup instead of prompting or sending
  control bytes. The launcher's status records its own interruption, not
  proof that the remote command received the signal.
- If the allocation request may have reached Colab but did not return a clear
  result, retries look for that allocation instead of sending another create
  request. With `--attempts 0`, Ctrl+C stops that wait.

### Live smoke test for local volumes

This opt-in check allocates a disposable CPU VM. Use rclone 1.76.0 and
two empty local directories; keep rclone's default writeback delay.

1. Mount them with `-v "$ro:/mnt/check-ro:ro" -v "$rw:/mnt/check-rw:rw"`.
   Put a fixture file in the read-only directory before launch and read it
   from Colab. From the VM, use `findmnt -o OPTIONS /mnt/check-ro` to find
   the allocated NFS port. Mount that same export at a second target with
   the same NFS port options and `rw,nosharecache`: a write must still fail
   with “Read-only file system”. Unmount the second target afterward.
2. Set `XDG_STATE_HOME="$ro/.state"` before launch and verify that
   `/mnt/check-ro/.state/oncolab/volumes` is not visible in Colab.
3. Write a known byte string to `/mnt/check-rw/fixture`, fsync and close
   it, then pause without exiting. On the host, use
   `rclone rc --unix-socket PATH vfs/queue` on that run's writable export
   socket under `/tmp/oc-vol-*/` and verify that the fixture is queued.
4. Exit normally and immediately compare the local file with the bytes
   written on Colab. There should be no release warning, and the endpoint
   should be absent from `colab sessions`. Repeat with Ctrl+C while the
   fixture is queued; expect exit status 130.

## Development

```sh
uv --no-config sync --locked
uv --no-config run --locked python -m unittest discover -s tests -v
uv build
```
