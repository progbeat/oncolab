"""Execute a prepared setup plan inside the VM and unwind its resources.

Runtime dependency checks, starting services, teardown order, and
invoking hooks belong here. Volume-specific operations live in their
hooks. Request the normal VM shutdown after remote teardown; leave
allocation, local failure recovery, and the SSH transport to the launcher.
"""

import asyncio
import socket
import json
import os
import shutil
import stat
import sys
import time
from asyncio.subprocess import DEVNULL
from contextlib import asynccontextmanager, redirect_stderr, suppress
from functools import partial
from pathlib import Path
from signal import SIGTTOU, SIG_BLOCK, SIG_SETMASK, pthread_sigmask
from tempfile import TemporaryFile

if __package__:
    from .diagnostics import Diagnostics, diagnostic_bytes_async, outcome, safe_subprocess_details
    from .env import expand_profile_env
    from .processes import command_result, run_until_signal, start_group, stop_group


_ONCOLAB_COLOR = False


def remote_outcome(label, message):
    return outcome(label, message, color=_ONCOLAB_COLOR)


async def report_async(label, message):
    await diagnostic_bytes_async((remote_outcome(label, message) + "\n").encode())


@asynccontextmanager
async def spool_diagnostics(diagnostics):
    """Keep optional hook output off a possibly blocked terminal during teardown."""
    try:
        spool = TemporaryFile(mode="w+", encoding="utf-8")
    except OSError:
        yield None
        return
    with spool:
        try:
            with redirect_stderr(spool):
                yield spool.buffer
        finally:
            spool.seek(0)
            while diagnostics.remaining > 0 and (chunk := spool.buffer.read(65536)):
                await diagnostics.write_async(chunk)


TEARDOWN_LOG_LIMIT = 4 * 1024 * 1024


async def run_teardown_group(argv, environment, output):
    group = await start_group(argv, environment, DEVNULL, output=output)
    try:
        return await group.wait() == 0
    finally:
        await stop_group(group)


async def run_teardown(hook, environment, *, spool):
    if spool is None:
        return await run_teardown_group(hook, environment, DEVNULL)

    # Drain a bounded transcript independently of the child's exit. A
    # detached descendant can inherit the writer but cannot delay cleanup.
    sink = spool.fileno()
    try:
        remaining = max(0, TEARDOWN_LOG_LIMIT - os.fstat(sink).st_size)
    except OSError:
        remaining = 0
    loop = asyncio.get_running_loop()
    reader, writer = os.pipe()
    os.set_blocking(reader, False)

    def drain():
        nonlocal remaining
        try:
            block = os.read(reader, 65536)
        except BlockingIOError:
            return
        if not block:
            loop.remove_reader(reader)
        block = block[:remaining]
        while block:
            try:
                written = os.write(sink, block)
            except OSError:
                written = 0
            if not written:
                remaining = 0
                return
            remaining -= written
            block = block[written:]

    loop.add_reader(reader, drain)
    try:
        result = await run_teardown_group(hook, environment, writer)
        # Drain bytes already queued without following anyone who inherited the writer.
        for _ in range(16):
            drain()
        return result
    finally:
        os.close(writer)
        loop.remove_reader(reader)
        os.close(reader)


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
        ticket = self.directory / "request"
        key = ticket.read_text("ascii")
        ticket.unlink()
        async with file_stream(plan, key) as stream:
            stream.setblocking(False)
            remaining = plan["drive_config_size"]
            fd = os.open(self.config, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "wb") as config:
                while block := await asyncio.get_running_loop().sock_recv(stream, 65536):
                    remaining -= len(block)
                    if remaining < 0:
                        break
                    config.write(block)
        if remaining:
            raise RuntimeError("Incomplete Drive configuration transfer")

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


async def receive_files(plan, archive):
    key, targets, modes = archive
    async with file_stream(plan, key) as stream:
        return await command_result([sys.executable, "-I", str(Path(plan["jobdir"]) / "copy.py"),
                                     "receive", json.dumps([targets, modes])], stdin=stream)


def enter_workdir(plan):
    workdir = Path(plan.get("workdir", "/content"))
    workdir.mkdir(parents=True, exist_ok=True)
    os.chdir(workdir)


class SetupPreflightError(RuntimeError):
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
        except SetupPreflightError as exc:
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

        if "input" in step:
            async with file_stream(plan, step["input"]) as stream:
                return await launch(stream)
        return await launch()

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

    async def cleanup(self, drive, *, run_hook=None):
        run_hook = run_hook or partial(run_teardown, spool=None)
        for name in reversed(self.nodes):
            if name not in self.began:
                continue
            step = self.nodes[name]
            try:
                if hook := step.get("teardown"):
                    if not await run_hook(hook, self.environment):
                        await report_async("Cleanup incomplete", f"Teardown of {step['description']} failed.")
                        return False
                if service := self.services.get(name):
                    await stop_group(service)
                    del self.services[name]
                if (target := step.get("mount_target")) and not await drive.detach(target):
                    return False
            except OSError as exc:
                await report_async("Cleanup incomplete", f"Teardown of {step['description']} failed: {exc.strerror}.")
                return False
        return True


async def active_setup(setup, roots, environment, setup_event=None, dependencies=()):
    """Resolve guards before admitting the dependencies of a skipped job."""
    active, seen = {}, set()
    pending = list(roots)
    while pending:
        wave = [name for name in dict.fromkeys(pending) if name not in seen]
        seen.update(wave)

        async def needed(name):
            if not (check := setup[name].get("skip_if")):
                return True
            started = time.monotonic()
            try:
                result = await command_result(check, environment)
            except OSError as exc:
                status, reason = 1, f"could not start: {exc.strerror}"
            else:
                status = result.returncode
                if status in (0, 1):
                    return bool(status)
                reason = f"failed (exit {status})"
            if setup_event:
                key = f"skip_if:{name}"
                setup_event("setup-job", key, setup[name]["description"] + " (skip_if)", dependencies)
                setup_event("setup-active", key, started)
                setup_event("setup-done", key, time.monotonic(), status)
            raise SetupPreflightError(f"setup.{name}.skip_if {reason}.")

        probes = [asyncio.create_task(needed(name)) for name in wave]
        try:
            outcomes = await asyncio.gather(*probes)
        except BaseException:
            for probe in probes:
                probe.cancel()
            await asyncio.gather(*probes, return_exceptions=True)
            raise
        pending = []
        for name, outcome in zip(wave, outcomes):
            if outcome:
                active[name] = setup[name]
                pending.extend(setup[name]["needs"])
    return {name: step for name, step in setup.items() if name in active}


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
    try:
        async with asyncio.TaskGroup() as jobs:
            await schedule_setup(jobs, run, plan, drive, lifecycle, report)
    except ExceptionGroup as errors:
        failure = errors.exceptions[0]
        if isinstance(failure, SetupExit):
            return failure.status
        raise failure from None
    return 0


async def schedule_setup(jobs, run, plan, drive, lifecycle, report):
    tasks = {}
    setup_event = getattr(run, "setup_event", None)

    def submit(name, description, command, *dependencies, step=None):
        step = step if step is not None else {}
        if "description" not in step:
            step = {**step, "description": description}
        lifecycle.nodes[name] = step
        if setup_event:
            setup_event("setup-job", name, description, dependencies)

        async def execute():
            await asyncio.gather(*(tasks[dep] for dep in dependencies))
            lifecycle.began.add(name)
            if setup_event:
                setup_event("setup-active", name, time.monotonic())
            status = 1
            try:
                result = await run(description, command)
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

        tasks[name] = jobs.create_task(execute())

    archive = plan.get("archive")
    copy_supplies_workdir = plan.get("copy_supplies_workdir", False)
    if archive:
        async def copy():
            result = await receive_files(plan, archive)
            if copy_supplies_workdir and not result.returncode:
                enter_workdir(plan)
            return result
        submit("copy", "Copying files…", copy)

    workdir_ready = ("copy",) if copy_supplies_workdir else ()
    configured = plan["setup"]
    setup = configured
    if "setup_roots" in plan:
        if copy_supplies_workdir:
            await tasks["copy"]
        setup = await active_setup(configured, plan["setup_roots"], lifecycle.environment, setup_event, workdir_ready)

    drive_tasks = []
    bash = ["bash", "-eo", "pipefail", "-c"]
    setup_mounts = {step.get("mount") for step in configured.values()}
    active_mounts = {step["mount"] for step in setup.values() if "mount" in step}
    explicit_mounts = set(plan.get("explicit_mounts", ()))
    cli_mounts = [name for name in plan.get("mounts", {})
                  if name not in active_mounts and (name not in setup_mounts or name in explicit_mounts)]
    mounts = plan.get("mounts", {})
    selected_mounts = {name: mount for name, mount in mounts.items()
                       if name in active_mounts or name in cli_mounts}
    use_drive = drive is not None and bool(selected_mounts)
    if lifecycle.profile_environment is not None and selected_mounts != mounts:
        try:
            lifecycle.configure_environment(selected_mounts, lifecycle.profile_environment)
        except RuntimeError as exc:
            raise SetupPreflightError(str(exc)) from exc
    environment = lifecycle.environment if lifecycle.environment is not None else os.environ

    installer_environment = drive_environment(environment)

    async def install(script, executable=None):
        result = await command_result([*bash, script], installer_environment)
        if executable and not result.returncode and not shutil.which(executable, path=environment.get("PATH", os.defpath)):
            raise RuntimeError(f"{executable} is not on the setup PATH; include ~/.local/bin and the system paths.")
        return result

    standards = {"std:fusermount3": ("fuse", "Preparing FUSE…", FUSE),
                 "std:rclone": ("rclone", "Preparing rclone…", RCLONE)}

    def setup_key(name):
        return standards[name][0] if name in standards else f"setup:{name}"

    for name, (key, description, script) in standards.items():
        if use_drive or name in setup:
            executable = name.removeprefix("std:") if name in setup else None
            submit(key, description, partial(install, script, executable), *workdir_ready)

    if use_drive:
        drive.environment = installer_environment
        submit("drive-config", "Receiving Drive config…", partial(drive.receive_config, plan))
        submit("rcd", "Starting Drive mounts…", drive.start, "fuse", "rclone", "drive-config")
        drive_tasks.append("rcd")
        for name in cli_mounts:
            mount = plan["mounts"][name]

            submit(name, f"Mounting {name.removeprefix('mounts.')}…", partial(drive.attach, mount), "rcd",
                   step={"mount_target": mount["target"]})
            drive_tasks.append(name)

    # A skipped named mount can still be provided by an identical --mount.
    cli_mount_keys = {name: step["mount"] for name, step in configured.items()
                      if step.get("mount") in cli_mounts}

    for name, step in setup.items():
        if name in standards:
            continue
        dependencies = [setup_key(dep) if dep in setup else cli_mount_keys[dep]
                        for dep in step["needs"] if dep in setup or dep in cli_mount_keys]
        if copy_supplies_workdir:
            dependencies.append("copy")
        key = setup_key(name)
        if mount_key := step.get("mount"):
            mount = plan["mounts"][mount_key]

            command = partial(drive.attach, mount)
            dependencies.append("rcd")
            drive_tasks.append(key)
            step = {**step, "mount_target": mount["target"]}
        else:
            command = partial(lifecycle.run_step, key, step, plan)
        submit(key, step["description"], command, *dependencies, step=step)

    # Sealing the config can finish after an unrelated setup job. Model it
    # as a non-display prerequisite so its mount dependencies are not lost.
    if use_drive and setup_event:
        setup_event("setup-job", "drive-seal", None, drive_tasks)
        setup_event("setup-active", "drive-seal", time.monotonic())
    async def seal_drive():
        try:
            await asyncio.gather(*(tasks[name] for name in drive_tasks))
            if drive.socket.exists():
                await drive.rc("config/setpath", path="/dev/null")
        finally:
            drive.seal()
        if setup_event:
            setup_event("setup-done", "drive-seal", time.monotonic(), 0)

    if use_drive:
        jobs.create_task(seal_drive())
    elif drive:
        drive.seal()


def main():
    return asyncio.run(run_until_signal(run_remote()))


def load_staged_json(directory, key, label):
    # The bootstrap only removes the original name, not claimed data.
    claimed = directory / f"active-{key}.json"
    try:
        (directory / f"{key}.json").rename(claimed)
    except FileNotFoundError:
        raise RuntimeError(f"Staged {label} is missing; refusing to run without it") from None
    try:
        with claimed.open() as file:
            claimed.unlink()
            return json.load(file)
    finally:
        claimed.unlink(missing_ok=True)


@asynccontextmanager
async def setup_events(path):
    """Stream changes to the launcher. Only handoff waits for the display."""
    reader = writer = None
    if path:
        with suppress(OSError):
            reader, writer = await asyncio.open_unix_connection(path)
        with suppress(OSError):
            os.unlink(path)  # Claim this launch even when progress forwarding is unavailable.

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
    finally:
        if writer is not None:
            # All normal events were acknowledged. On cancellation, discard
            # outstanding events without waiting for a stalled connection.
            writer.transport.abort()
            with suppress(OSError):
                await writer.wait_closed()



async def run_remote():
    global _ONCOLAB_COLOR
    directory, color, raw_plan, *command = sys.argv[1:]
    _ONCOLAB_COLOR = color == "1"
    plan = json.loads(raw_plan)
    ssh_path = os.environ["PATH"]
    os.environ["PATH"] = str(Path.home() / ".local/bin") + ":" + ssh_path
    drive = None
    jobdir = Path(plan["jobdir"]) if "jobdir" in plan else None
    setup_env, command_env, profile_command_env = {}, {}, {}
    lifecycle = Lifecycle()
    status = 1
    try:
        try:
            try:
                async with setup_events(plan.get("progress_socket")) as (run, flush):
                    if plan["mounts"]:
                        path = Path(directory)
                        check_private_dir(path)
                        drive = DriveMounts(directory)
                    if jobdir:
                        check_private_dir(jobdir)
                        if plan.get("has_env"):
                            setup_env, command_env, profile_command_env = load_staged_json(jobdir, "env", "environment")
                        if plan.get("has_argv"):
                            command = load_staged_json(jobdir, "argv", "command arguments")
                    if not plan.get("copy_supplies_workdir"):
                        enter_workdir(plan)
                    lifecycle.configure_environment(plan["mounts"], setup_env)
                    if getattr(run, "setup_event", None):
                        lifecycle.setup_output = []
                    status = await lifecycle.prepare(run, plan, drive)
                    if not status and lifecycle.services:
                        await flush()
                        lifecycle.check_services(getattr(run, "setup_event", None))
            finally:
                await lifecycle.flush_setup_output()
            if not status:
                if marker := plan.get("terminal_handoff"):
                    os.write(1, marker.encode())
                status = await start_payload(lifecycle, [*plan["entrypoint"], *command],
                                             ssh_path, profile_command_env, command_env)
        except (OSError, RuntimeError) as exc:
            await report_async("Remote preparation failed", str(exc))
            status = status or 1
        except Exception as exc:
            await internal_error("remote preparation", exc, plan.get("debug"))
            status = status or 1
        if status:
            return 128 - status if status < 0 else status
        async with spool_diagnostics(lifecycle.diagnostics) as spool:
            if not await lifecycle.cleanup(drive, run_hook=partial(run_teardown, spool=spool)):
                endpoint = plan.get("vm_endpoint")
                vm_name = f"VM {endpoint!r}" if endpoint else "The VM"
                await report_async("VM release unconfirmed", f"{vm_name} may still be running after incomplete cleanup.")
                return 125
        try:
            await queue_vm_release(grace=10 if lifecycle.diagnostics.remaining <= 0 else 1)
        except OSError:
            endpoint = plan.get("vm_endpoint")
            vm_name = f"VM {endpoint!r}" if endpoint else "The VM"
            await report_async("VM shutdown could not start", f"{vm_name} may still be running.")
            return 125
        return 0
    finally:
        if jobdir:
            shutil.rmtree(jobdir, ignore_errors=True)
        children = list(lifecycle.services.values())
        if drive:
            drive.seal()
            if drive.server:
                children.append(drive.server)
        await asyncio.gather(*(stop_group(child, grace=0) for child in children))


def check_private_dir(path):
    st = path.lstat()
    if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.geteuid() or st.st_mode & 0o077:
        raise RuntimeError(f"Staging directory {path.name!r} is not private")


async def start_payload(lifecycle, argv, ssh_path, profile_env, cli_env):
    try:
        expanded = expand_profile_env(profile_env, lifecycle.inherited_environment | {"PATH": ssh_path}, "launch.env")
    except RuntimeError as exc:
        await report_async("Command could not start", str(exc))
        return 1
    environment = {key: value for key, value in (lifecycle.environment | expanded | cli_env).items()
                   if value is not None}
    try:
        code = await run_payload(argv, environment)
    except OSError as exc:
        await report_async("Command could not start", f"{argv[0]}: {exc.strerror}.")
        return 127 if isinstance(exc, FileNotFoundError) else 126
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


async def queue_vm_release(*, grace=1):
    # Give SSH a moment to deliver the exit status. The helper must not
    # hold a channel open or wait for the launcher to close one.
    program = r'''
import os, sys
from time import sleep
from google.colab.runtime import unassign
key = b"TBE_RUNTIME_ADDR"
if key not in os.environb:
    os.environb[key] = next(
        entry.partition(b"=")[2] for entry in open("/proc/1/environ", "rb").read().split(b"\0")
        if entry.startswith(key + b"=")
    )
if os.fork():
    sys.exit(0)
sleep(int(sys.argv[1]))
unassign()
'''
    # The short-lived parent reports a failed exec or fork. Its child
    # survives the end of asyncio.run and the closing SSH channel.
    launcher = await asyncio.create_subprocess_exec(
        sys.executable, "-P", "-c", program, str(grace),
        cwd="/", stdin=DEVNULL, stdout=DEVNULL, stderr=DEVNULL, start_new_session=True)
    if await launcher.wait():
        raise OSError("Could not start the VM shutdown helper")


async def internal_error(operation, exc, debug):
    await report_async("oncolab failed", f"Unexpected internal error during {operation}. Use --debug for details.")
    if debug:
        from traceback import extract_tb
        details = [type(exc).__name__, *(f"  {Path(frame.filename).name}:{frame.lineno} in {frame.name}"
                                         for frame in extract_tb(exc.__traceback__))]
        await diagnostic_bytes_async(("\n".join(details) + "\n").encode())


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        asyncio.run(internal_error("remote execution", exc, globals().get("_ONCOLAB_DEBUG", False)))
        raise SystemExit(1) from None
