"""Execute a prepared setup plan inside the VM and unwind its resources.

Runtime dependency checks, starting services, teardown order, and
invoking hooks belong here. Volume-specific operations live in their
hooks. The SSH shell schedules VM shutdown after this runner exits.
"""

import asyncio
import socket
import json
import os
import shutil
import sys
import time
from asyncio.subprocess import DEVNULL
from contextlib import asynccontextmanager, suppress
from functools import partial
from pathlib import Path
from signal import SIGTTOU, SIG_BLOCK, SIG_SETMASK, pthread_sigmask

if __package__:
    from .diagnostics import Diagnostics, diagnostic_bytes_async, outcome, safe_subprocess_details
    from .env import expand_profile_env
    from .processes import ProcessResult, command_result, run_until_signal, start_group, stop_group


_ONCOLAB_COLOR = False


def remote_outcome(label, message):
    return outcome(label, message, color=_ONCOLAB_COLOR)


async def report_async(label, message):
    await diagnostic_bytes_async((remote_outcome(label, message) + "\n").encode())


async def run_teardown(hook, environment):
    # Wait for the hook itself. A detached descendant can keep stderr open.
    reader, writer = os.pipe()
    os.set_blocking(reader, False)
    tail = bytearray()
    loop = asyncio.get_running_loop()

    def drain():
        try:
            chunk = os.read(reader, 65536)
        except BlockingIOError:
            return False
        tail.extend(chunk)
        del tail[:-4096]
        return bool(chunk)

    loop.add_reader(reader, drain)
    try:
        child = await start_group(hook, environment, DEVNULL, stderr=writer)
        try:
            status = await child.wait()
        finally:
            await stop_group(child)
        if status:
            for _ in range(16):  # Only drain queued bytes, even with a surviving writer.
                if not drain():
                    break
        return status, tail.decode(errors="replace").strip()
    finally:
        loop.remove_reader(reader)
        os.close(reader)
        os.close(writer)


# On Ubuntu 24.04 x86-64, rclone only needs the mount helper, not an apt upgrade.
FUSE = r'''
command -v fusermount3 >/dev/null && exit 0
. /etc/os-release
if [ "$ID:$VERSION_ID:$(uname -m)" = "ubuntu:24.04:x86_64" ]; then
    tmp=$(mktemp -d)
    trap 'rm -rf "$tmp"' EXIT
    if curl -fsSL --max-time 12 https://archive.ubuntu.com/ubuntu/pool/main/f/fuse3/fuse3_3.14.0-5build1_amd64.deb -o "$tmp/fuse.deb" &&
       printf '%s  %s\n' 1e5580eeb72e830f0b242254b2438669a94c9912abf1e2f188b2992f188cc995 "$tmp/fuse.deb" | sha256sum -c --status &&
       dpkg-deb -x "$tmp/fuse.deb" "$tmp/root"; then
        helper=$(find "$tmp/root" -type f -name fusermount3 -print -quit)
        if [ -n "$helper" ] && "$helper" --version >/dev/null; then
            install -D -m 755 "$helper" "$HOME/.local/bin/fusermount3"
            exit 0
        fi
    fi
fi
apt-get update -qq && apt-get install -y -qq fuse3
'''
RCLONE = r'''
rclone rc --help 2>/dev/null | grep -q -- --unix-socket && exit 0
case "$(uname -m)" in
    x86_64) arch=amd64 ;;
    aarch64) arch=arm64 ;;
    *) echo "Unsupported rclone architecture" >&2; exit 1 ;;
esac
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
version=v1.76.0
case "$arch" in
    amd64) sha=b00f00b3266c3764413afe599d3ec316f6f43b3e0ea8a0bc1d186d2133e46df7 ;;
    arm64) sha=ee169016675e23a69d77240565133ff7dbc9b33d16fa8f7053d4af39f1eaeb78 ;;
esac
archive="rclone-$version-linux-$arch"
curl -fsSL "https://downloads.rclone.org/$version/$archive.zip" -o "$tmp/rclone.zip"
printf '%s  %s\n' "$sha" "$tmp/rclone.zip" | sha256sum -c --status
unzip -p "$tmp/rclone.zip" "$archive/rclone" > "$tmp/rclone"
install -D -m 755 "$tmp/rclone" "$HOME/.local/bin/rclone"
'''

def drive_environment(profile):
    # Backend settings are useful, but the control socket belongs to the runner.
    client_options = {"RCLONE_LOOPBACK", "RCLONE_URL", "RCLONE_USER", "RCLONE_PASS",
                      "RCLONE_UNIX_SOCKET", "RCLONE_JSON"}
    env = {key: value for key, value in profile.items()
           if not (key == "RCLONE_RC" or key.startswith("RCLONE_RC_") or key in client_options)}
    managed = f"{env.get('HOME', str(Path.home()))}/.local/bin"
    paths = [managed, *env.get("PATH", "").split(os.pathsep),
             *os.environ.get("PATH", os.defpath).split(os.pathsep)]
    env["PATH"] = os.pathsep.join(dict.fromkeys(filter(None, paths)))
    return env


class DriveMounts:
    def __init__(self, directory):
        self.directory = Path(directory)
        self.config = self.directory / "active.conf"
        self.socket = self.directory / "rc.sock"
        self.attached = []
        self.server = None
        self.environment = None

    async def receive_config(self, plan):
        async with file_reader(plan, plan.pop("drive_key")) as reader:
            try:
                remaining = int.from_bytes(await reader.readexactly(8), "big")
                fd = os.open(self.config, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                with os.fdopen(fd, "wb") as config:
                    while remaining:
                        block = await reader.readexactly(min(remaining, 65536))
                        config.write(block)
                        remaining -= len(block)
                if await reader.read(1):
                    raise RuntimeError("Unexpected trailing Drive configuration data")
            except asyncio.IncompleteReadError:
                raise RuntimeError("Incomplete Drive configuration transfer") from None

    async def rc(self, method, **parameters):
        command = ["rclone", "--config", "/dev/null", "rc", "--unix-socket", str(self.socket),
                   method, "--json", json.dumps(parameters)]
        try:
            result = await command_result(command, self.environment, timeout=45)
        except TimeoutError as exc:
            raise RuntimeError(f"rclone {method} timed out") from exc
        if result.returncode:
            raise RuntimeError(f"rclone {method} failed (exit {result.returncode})")

    async def start(self):
        argv = ["rclone", "--config", str(self.config), "rcd", "--rc-addr", str(self.socket), "--rc-no-auth"]
        self.server = await start_group(argv, self.environment, DEVNULL)
        for _ in range(150):
            if self.socket.is_socket():
                return
            if self.server.returncode is not None:
                break
            await asyncio.sleep(.1)
        raise RuntimeError("rclone did not open its private control socket")

    async def attach(self, mount):
        target = Path(mount["target"])
        target.mkdir(parents=True, exist_ok=True)
        if target.resolve() != target or any(target.iterdir()):
            raise RuntimeError(f"Mount target must be an empty directory without symlinks: {target}")
        await self.rc("mount/mount", fs=mount["source"], mountPoint=str(target),
                      vfsOpt={"ReadOnly": mount["read_only"]})
        self.attached.append(target)

    def seal(self):
        try:
            shutil.rmtree(self.directory)
        except FileNotFoundError:
            pass

    async def detach(self, target):
        target = Path(target)
        if target in self.attached:
            child = await asyncio.create_subprocess_exec(
                "umount", "--", target, stderr=DEVNULL, start_new_session=True)
            if await child.wait():
                await report_async("Cleanup incomplete", f"Could not unmount {target}.")
                return False
            self.attached.remove(target)
        return True



@asynccontextmanager
async def file_stream(plan, key):
    loop = asyncio.get_running_loop()
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stream:
        stream.setblocking(False)
        await loop.sock_connect(stream, plan["copy_socket"])
        await loop.sock_sendall(stream, (key + "\n").encode("ascii"))
        stream.setblocking(True)  # The consuming subprocess owns reads on this socket.
        yield stream


@asynccontextmanager
async def file_reader(plan, key):
    async with file_stream(plan, key) as stream:
        reader, writer = await asyncio.open_connection(sock=stream)
        try:
            yield reader
        finally:
            writer.close()
            await writer.wait_closed()


async def receive_json(plan, key):
    async with file_reader(plan, key) as reader:
        return json.loads(await reader.read())


async def receive_files(plan, archive):
    key, targets, modes = archive
    async with file_stream(plan, key) as stream:
        return await command_result([sys.executable, "-I", "-c", plan["copy_helper"],
                                     "receive", json.dumps([targets, modes])], stdin=stream)


def enter_workdir(plan):
    workdir = Path(plan.get("workdir", "/content"))
    workdir.mkdir(parents=True, exist_ok=True)
    os.chdir(workdir)


class SetupError(RuntimeError):
    pass


class Lifecycle:
    def __init__(self):
        self.environment = None
        self.profile_environment = None
        self.nodes = {}
        self.began = set()
        self.services = {}
        self.setup_output = None
        self.diagnostics = Diagnostics()

    def configure_environment(self, mounts, profile):
        self.mounts = dict(mounts)
        self.profile_environment = profile
        self.inherited_environment = dict(os.environ)
        for name, mount in mounts.items():
            var = name.removeprefix("mounts.").upper().replace("-", "_")
            self.inherited_environment[f"ONCOLAB_MOUNT_{var}"] = mount["target"]
        if work := mounts.get("mounts.work"):
            self.inherited_environment["COLAB_DRIVE"] = work["target"]
        self.environment = self.inherited_environment | expand_profile_env(profile, self.inherited_environment)

    async def write_setup_output(self, data):
        if self.setup_output is not None:
            self.setup_output.append(data)
        else:
            await self.diagnostics.write_async(data if isinstance(data, bytes) else (data + "\n").encode())

    async def flush_setup_output(self):
        deferred, self.setup_output = self.setup_output, None
        for data in deferred or ():
            await self.write_setup_output(data)

    async def prepare(self, run, plan, drive):
        setup_event = getattr(run, "setup_event", None)
        status = 1
        try:
            if setup_event:
                setup_event("setup-start", time.monotonic())
            result = 1
            try:
                result = await setup_all(run, plan, drive, self)
            finally:
                self.check_services(setup_event, required=result == 0)
            status = result
            return status
        except SetupError as exc:
            await self.write_setup_output(remote_outcome("Setup failed", str(exc)))
            return status
        except asyncio.CancelledError:
            status = None
            raise
        finally:
            if setup_event:
                setup_event("setup-finish", time.monotonic(), status)

    async def start(self, name, step, stdin):
        argv = step["start"]
        service = self.services[name] = await start_group(argv, self.environment, stdin)
        # Give an immediate exit a chance to become observable before admission.
        await asyncio.sleep(.05)
        if service.returncode is None:
            if not (probe := step.get("ready")):
                return

            async def readiness():
                while (await command_result(probe, self.environment)).returncode:
                    await asyncio.sleep(.1)

            tasks = asyncio.create_task(readiness()), asyncio.create_task(service.wait())
            try:
                async with asyncio.timeout(30):
                    await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                    if service.returncode is None:
                        return tasks[0].result()
            except TimeoutError:
                raise RuntimeError(f"{step['description']} timed out waiting for readiness") from None
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
        raise RuntimeError(f"{step['description']} exited before readiness (exit {service.returncode})")

    async def skip(self, name, step, explicit_mounts):
        label = f"setup.{name.removeprefix('setup:')}.skip_if"
        try:
            result = await command_result(step["skip_if"], self.environment)
        except OSError as exc:
            raise SetupError(f"{label} could not start: {exc.strerror}.") from None
        if result.returncode == 1:
            return False
        if result.returncode:
            raise SetupError(f"{label} failed (exit {result.returncode}).")
        mount = step.get("mount")
        if mount and mount in explicit_mounts:
            # The user separately requested this attachment on the CLI. Only
            # that mount owns cleanup when the named action was skipped.
            self.nodes[name] = {"description": step["description"], "mount_target": step["mount_target"]}
            return False
        if mount and self.profile_environment is not None:
            self.mounts.pop(mount)
            self.configure_environment(self.mounts, self.profile_environment)
        return True

    async def run_step(self, name, step, plan):
        if archive := step.get("archive"):
            result = await receive_files(plan, archive)
            if result.returncode:
                return result

        async def launch(stdin=DEVNULL):
            if "start" in step:
                await self.start(name, step, stdin)
            elif argv := step.get("argv"):
                return await command_result(argv, self.environment, stdin)

        if "input" not in step:
            return await launch()
        async with file_stream(plan, step["input"]) as stream:
            result = await launch(stream)
        if result is None or result.returncode == 0:
            # EOF on an SSH forward can also mean that its producer or transport failed.
            # Ready services may still be consuming stdin; check for failure without waiting for EOF.
            try:
                async with file_stream(plan, "input-status") as stream:
                    stream.setblocking(False)
                    if await asyncio.get_running_loop().sock_recv(stream, 1) == b"1":
                        return result
            except OSError:
                pass
            raise SetupError("Could not confirm local task input.")
        return result

    def check_services(self, setup_event=None, *, required=True):
        exited = [(name, child.returncode) for name, child in self.services.items() if child.returncode is not None]
        if exited:
            if setup_event:
                ended = time.monotonic()
                for name, status in exited:
                    setup_event("service-exit", name, ended, status or 1)
            if not required:
                return
            name, _ = exited[0]
            raise RuntimeError(f"{self.nodes[name]['description']} exited before the main command")

    async def cleanup(self, drive):
        failures = []
        complete = True
        for name in reversed(self.nodes):
            if name not in self.began:
                continue
            step = self.nodes[name]
            if hook := step.get("teardown"):
                try:
                    status, tail = await run_teardown(hook, self.environment)
                    if status:
                        message = f"Teardown of {name.removeprefix('setup:')} failed (exit {status})."
                        failures.append(message + ("\n" + tail if tail else ""))
                except OSError as exc:
                    failures.append(f"Teardown of {name.removeprefix('setup:')} failed: {exc.strerror}.")
            try:
                if service := self.services.get(name):
                    await stop_group(service)
                    del self.services[name]
                if (target := step.get("mount_target")) and not await drive.detach(target):
                    complete = False
            except OSError as exc:
                await report_async("Cleanup incomplete", f"Could not release {step['description']}: {exc.strerror}.")
                complete = False
        if failures:
            await report_async("Cleanup incomplete", "\n".join(failures))
        return complete and not failures


async def setup_all(run, plan, drive, lifecycle=None):
    lifecycle = lifecycle or Lifecycle()
    reports = asyncio.Queue()

    async def write_reports():
        while (transcript := await reports.get()) is not None:
            for data in transcript:
                await lifecycle.write_setup_output(data)

    writer = asyncio.create_task(write_reports())
    try:
        try:
            result = await run_setup_jobs(run, plan, drive, lifecycle, reports.put_nowait)
        except Exception:
            # A normal setup error doesn't erase completed reports. Task
            # cancellation bypasses this drain and stops the writer instead.
            reports.put_nowait(None)
            await asyncio.gather(writer, return_exceptions=True)
            raise
        reports.put_nowait(None)
        await writer
        return result
    finally:
        writer.cancel()
        await asyncio.gather(writer, return_exceptions=True)


class SetupExit(Exception):
    def __init__(self, status):
        self.status = status


async def run_setup_jobs(run, plan, drive, lifecycle, report):
    tasks = {}
    setup_event = getattr(run, "setup_event", None)

    async def execute(name, step, command, dependencies):
        description = step["description"]
        await asyncio.gather(*(tasks[dep] for dep in dependencies))
        guard = step.get("mount_guard")
        if guard and not step["skip_mount"]:
            drive_ready = schedule("rcd", after=(guard,))
            if setup_event:
                setup_event("setup-job", name, description, (*dependencies, "rcd"))
            await drive_ready
        if setup_event:
            setup_event("setup-active", name, time.monotonic())
        status = 1
        try:
            if step.get("skip_mount") or (not guard and step.get("skip_if")
                                          and await lifecycle.skip(name, step, plan.get("explicit_mounts", ()))):
                status = 0
                return
            lifecycle.began.add(name)
            result = await run(description, command) if command else None
            status = 0 if result is None else result.returncode
        except asyncio.CancelledError:
            status = None
            raise
        finally:
            if setup_event:
                setup_event("setup-done", name, time.monotonic(), status)
        if status:
            transcript = []
            if name in ("fuse", "rclone"):
                # Built-in installers are managed commands, not profile
                # hooks. Their free-form output may contain internal traces.
                if plan.get("debug"):
                    text = b"\n".join((result.stdout or b"", result.stderr or b"")).decode(errors="replace")
                    transcript.extend(safe_subprocess_details(text))
            else:
                transcript.extend(data for data in (result.stdout, result.stderr) if data)
            transcript.append(remote_outcome("Setup failed", f"{description} (exit {result.returncode})."))
            # Publishing the result to its dependents never waits for
            # this or another job's diagnostic output.
            report(transcript)
            raise SetupExit(status)

    def schedule(name, after=()):
        if name not in tasks:
            step, command, deps = pipeline[name]
            for dep in deps:
                schedule(dep, after)
            dependencies = (*deps, *after)
            if setup_event:
                setup_event("setup-job", name, step["description"], dependencies)
            tasks[name] = group.create_task(execute(name, step, command, dependencies))
        return tasks[name]

    try:
        pipeline, selected = build_setup(plan, drive, lifecycle)
        lifecycle.nodes.update((name, step) for name, (step, _, _) in pipeline.items())
        async with asyncio.TaskGroup() as group:
            for name in selected:
                schedule(name)
    except ExceptionGroup as errors:
        failure = errors.exceptions[0]
        if isinstance(failure, SetupExit):
            return failure.status
        raise failure from None
    finally:
        if drive:
            drive.seal()  # Also scrub after a failed or cancelled prerequisite.
    return 0


def build_setup(plan, drive, lifecycle):
    """Declare jobs and prerequisites before executing any remote setup."""
    jobs = {}
    selected = []

    def add(name, description, command, *dependencies, step=None, implicit=False):
        if step is None or "description" not in step:
            step = {**(step or {}), "description": description}
        jobs[name] = (step, command, dependencies)
        if not implicit:
            selected.append(name)

    root = ()
    if initialize := getattr(lifecycle, "initialize", None):
        add("plan", "Starting remote setup…", initialize)
        root = ("plan",)

    env_ready = ()
    if plan.get("fetch_env"):
        async def load_env():
            lifecycle.configure_environment(plan["mounts"], await receive_json(plan, "env"))
        add("env", "Receiving setup environment…", load_env, *root)
        env_ready = ("env",)
    if plan.get("fetch_command"):
        async def load_command():
            plan["command_data"] = await receive_json(plan, "command")
        add("command", "Receiving command data…", load_command, *root)

    archive = plan.get("archive")
    copy_supplies_workdir = plan.get("copy_supplies_workdir", False)
    if archive:
        async def copy():
            result = await receive_files(plan, archive)
            if copy_supplies_workdir and not result.returncode:
                enter_workdir(plan)
            return result
        add("copy", "Copying files…", copy, *root)

    workdir_ready = ("copy",) if copy_supplies_workdir else root
    setup = plan["setup"]
    drive_tasks = []
    bash = ["bash", "-eo", "pipefail", "-c"]
    mounts = plan.get("mounts", {})
    named_mounts = {step["mount"] for step in setup.values() if "mount" in step}
    cli_mounts = [name for name in mounts if name not in named_mounts]
    use_drive = drive is not None and bool(mounts)

    def installer_env():
        env = lifecycle.environment if lifecycle.environment is not None else os.environ
        return drive_environment(env)

    async def install(script, executable=None):
        result = await command_result([*bash, script], installer_env())
        if executable and not result.returncode and not shutil.which(executable, path=(lifecycle.environment or os.environ).get("PATH", os.defpath)):
            raise RuntimeError(f"{executable} is not on the setup PATH; include ~/.local/bin and the system paths.")
        return result

    standards = {"std:fusermount3": ("fuse", "Preparing FUSE…", FUSE),
                 "std:rclone": ("rclone", "Preparing rclone…", RCLONE)}

    def setup_key(name):
        return standards[name][0] if name in standards else f"setup:{name}"

    for name, (key, description, script) in standards.items():
        if use_drive or name in setup:
            executable = name.removeprefix("std:") if name in setup else None
            add(key, description, partial(install, script, executable), *workdir_ready, *env_ready, implicit=name not in setup)

    if use_drive:
        async def start_drive():
            drive.environment = installer_env()
            await drive.start()
        add("drive-config", "Receiving Drive config…", partial(drive.receive_config, plan), *root, implicit=True)
        add("rcd", "Starting Drive mounts…", start_drive, "fuse", "rclone", "drive-config", implicit=True)
        for name in cli_mounts:
            mount = plan["mounts"][name]

            add(name, f"Mounting {name.removeprefix('mounts.')}…", partial(drive.attach, mount), "rcd",
                   step={"mount_target": mount["target"]})
            drive_tasks.append(name)

    async def forward_volume(step):
        key, target, mode = step["volume"]
        async with file_stream(plan, key) as stream:
            stream.setblocking(False)
            reply = bytearray()
            while len(reply) < 1024:
                chunk = await asyncio.get_running_loop().sock_recv(stream, 1024 - len(reply))
                if not chunk:
                    break
                reply.extend(chunk)
        # The host replies with a port on success, or an exit status and diagnostic.
        status, separator, reason = reply.partition(b" ")
        if separator and status.isdigit() and len(status) <= 3 and 0 < int(status) <= 255:
            return ProcessResult(None, int(status), b"", bytes(reason) + b"\n")
        if not (reply.isdigit() and len(reply) <= 5 and 0 < int(reply) <= 65535):
            raise SetupError(f"Missing SSH port for {target}.")
        hook = ["/usr/bin/python3", "-I", "-c", plan["volume_helper"]]
        args = [target, reply.decode(), mode]
        step.update(argv=[*hook, "mount", *args], teardown=[*hook, "unmount", *args])

    for name, step in setup.items():
        if name in standards:
            continue
        dependencies = [setup_key(dep) for dep in step["needs"]]
        if copy_supplies_workdir:
            dependencies.append("copy")
        elif not dependencies:
            dependencies.extend(root)
        if any(key in step for key in ("argv", "start", "skip_if", "volume")):
            dependencies.extend(env_ready)
        key = setup_key(name)
        if volume := step.get("volume"):
            port_key = f"forward:{name}"
            add(port_key, f"Connecting NFS export for {volume[1]}…", partial(forward_volume, step), *root)
            dependencies.append(port_key)
        if mount_key := step.get("mount"):
            mount = mounts[mount_key]
            command = partial(drive.attach, mount)
            drive_tasks.append(key)
            step = {**step, "mount_target": mount["target"]}
        else:
            command = partial(lifecycle.run_step, key, step, plan)
        if source := step.get("action_source"):
            async def load_actions(step=step, source=source):
                step.update(await receive_json(plan, source))
            add(source, "Receiving setup commands…", load_actions, *root)
            dependencies.append(source)
        if mount_key:
            if "skip_if" in step and mount_key not in plan.get("explicit_mounts", ()):
                async def check_mount(step=step, key=key):
                    step["skip_mount"] = await lifecycle.skip(key, step, ())
                guard = step["mount_guard"] = f"guard:{name}"
                add(guard, f"Checking {name}…", check_mount, *dependencies)
                dependencies = [guard]
            else:
                dependencies.append("rcd")
        add(key, step["description"], command, *dependencies, step=step)

    async def seal_drive():
        try:
            if drive.socket.exists():
                await drive.rc("config/setpath", path="/dev/null")
        finally:
            drive.seal()

    if use_drive:
        add("drive-seal", "Removing temporary Drive config…", seal_drive, *drive_tasks)
    return jobs, selected


async def bootstrap():
    prefix, color = sys.argv[1:]
    path = prefix + "-plan.sock"
    global _ONCOLAB_COLOR
    _ONCOLAB_COLOR = color == "1"
    reader, writer = await asyncio.open_unix_connection(path)
    try:
        size = int(await reader.readline())
        plan = json.loads(await reader.readexactly(size))
        os.unlink(path)  # Arm the exit trap before acknowledging the plan.
        writer.write(b"1")
        await writer.drain()
        plan["copy_socket"] = prefix + "-copies.sock"
        plan["drive_directory"] = prefix + "-drive"
        events = (reader, writer) if plan["progress"] else (None, None)
        status = await run_remote(plan, events=events)
        if status == 255 and plan.get("terminal_handoff"):
            # SSH uses the same status for a lost connection. On an orderly
            # exit the terminal can finish delivering already written output.
            with suppress(OSError, asyncio.IncompleteReadError):
                writer.write(b'["exit",255]\n')
                await writer.drain()
                await reader.readexactly(1)
        return status
    finally:
        writer.close()
        with suppress(OSError):
            await writer.wait_closed()


@asynccontextmanager
async def setup_events(reader, writer):
    async def run(_description, command):
        return await command()

    pending = False

    def emit(kind, *fields):
        nonlocal pending
        if not writer.is_closing():
            writer.write(json.dumps((kind, *fields)).encode() + b"\n")
            pending = True

    async def flush():
        nonlocal pending
        if pending:
            pending = False
            try:
                writer.write(b"null\n")
                await writer.drain()
                await reader.readexactly(1)
            except (OSError, asyncio.IncompleteReadError):
                writer.transport.abort()

    if writer is not None:
        run.setup_event = emit
    try:
        yield run, flush
    except Exception:
        if writer is not None:
            emit("setup-finish", time.monotonic(), 1)
        await flush()
        raise
    else:
        await flush()


async def run_remote(plan, *, events=(None, None)):
    ssh_path = os.environ["PATH"]
    os.environ["PATH"] = str(Path.home() / ".local/bin") + ":" + ssh_path
    drive = None
    lifecycle = Lifecycle()

    async def initialize():
        if not plan.get("copy_supplies_workdir"):
            enter_workdir(plan)
        if not plan.get("fetch_env"):
            lifecycle.configure_environment(plan["mounts"], plan.get("env", {}))

    lifecycle.initialize = initialize
    status = 1
    try:
        try:
            try:
                async with setup_events(*events) as (run, flush):
                    if plan["mounts"]:
                        directory = Path(plan["drive_directory"])
                        directory.mkdir(mode=0o700)
                        drive = DriveMounts(directory)
                    if getattr(run, "setup_event", None):
                        lifecycle.setup_output = []
                    status = await lifecycle.prepare(run, plan, drive)
                    if not status and lifecycle.services:
                        await flush()
                        lifecycle.check_services(getattr(run, "setup_event", None))
            finally:
                await lifecycle.flush_setup_output()
            if status:
                return 128 - status if status < 0 else status
            if marker := plan.get("terminal_handoff"):
                os.write(1, marker.encode())
            command, command_env, profile_command_env = plan.pop("command_data")
            status = await start_payload(lifecycle, command,
                                         ssh_path, profile_command_env, command_env)
        except SetupExit as exc:
            return exc.status
        except (OSError, RuntimeError) as exc:
            await report_async("Remote preparation failed", str(exc))
            return 1
        except Exception as exc:
            await internal_error("remote preparation", exc, plan.get("debug"))
            return 1
        await lifecycle.cleanup(drive)
        return status
    finally:
        children = list(lifecycle.services.values())
        if drive:
            drive.seal()
            if drive.server:
                children.append(drive.server)
        await asyncio.gather(*(stop_group(child, grace=0) for child in children))


async def start_payload(lifecycle, argv, ssh_path, profile_env, cli_env):
    try:
        expanded = expand_profile_env(profile_env, lifecycle.inherited_environment | {"PATH": ssh_path}, "launch.env")
    except RuntimeError as exc:
        await report_async("Command could not start", str(exc))
        raise SetupExit(1) from None
    environment = {key: value for key, value in (lifecycle.environment | expanded | cli_env).items()
                   if value is not None}
    try:
        code = await run_payload(argv, environment)
    except OSError as exc:
        await report_async("Command could not start", f"{argv[0]}: {exc.strerror}.")
        raise SetupExit(127 if isinstance(exc, FileNotFoundError) else 126) from None
    return code if code >= 0 else 128 - code


def set_foreground_group(group):
    mask = pthread_sigmask(SIG_BLOCK, {SIGTTOU})
    try:
        os.tcsetpgrp(0, group)
    finally:
        pthread_sigmask(SIG_SETMASK, mask)


async def run_payload(argv, environment):
    foreground = None
    if sys.stdin.isatty():
        with suppress(OSError):
            foreground = os.tcgetpgrp(0)
    # On a PTY the child must own the terminal before its first read.
    # Colab's runner is Linux; these two POSIX calls run before exec.
    def claim_terminal():
        set_foreground_group(os.getpgrp())

    child = await asyncio.create_subprocess_exec(
        *argv, env=environment, process_group=0, preexec_fn=claim_terminal if foreground is not None else None)
    try:
        return await child.wait()
    finally:
        if child.returncode != 0:
            await stop_group(child, grace=0)
        if foreground is not None:
            with suppress(OSError):
                set_foreground_group(foreground)


async def internal_error(operation, exc, debug):
    await report_async("oncolab failed", f"Unexpected internal error during {operation}. Use --debug for details.")
    if debug:
        from traceback import extract_tb
        details = [type(exc).__name__, *(f"  {Path(frame.filename).name}:{frame.lineno} in {frame.name}"
                                         for frame in extract_tb(exc.__traceback__))]
        await diagnostic_bytes_async(("\n".join(details) + "\n").encode())


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(run_until_signal(bootstrap())))
    except Exception as exc:
        asyncio.run(internal_error("remote execution", exc, globals().get("_ONCOLAB_DEBUG", False)))
        raise SystemExit(1) from None
