"""Execute a prepared setup plan inside the VM and unwind its resources.

Runtime dependency checks, starting services, teardown order, and
invoking hooks belong here. Volume-specific operations live in their
hooks. Request the normal VM shutdown after remote teardown; leave
allocation, local failure recovery, and the SSH transport to the launcher.
"""

import asyncio
import base64
import fcntl
import json
import os
import shutil
import stat
import sys
import time
from asyncio.subprocess import DEVNULL, PIPE
from contextlib import ExitStack, contextmanager, nullcontext
from functools import partial
from pathlib import Path
from signal import SIGHUP, SIGINT, SIGTERM, signal
from tempfile import TemporaryFile

if __package__:
    from .diagnostics import (DIAGNOSTIC_SECONDS, Diagnostics, diagnostic_bytes, diagnostic_bytes_async,
                              outcome, safe_subprocess_details)
    from .env import expand_profile_env
    from .processes import ManagedGroup, ProcessResult, command_result, finish_spawn, spawn_with_fds
    from .progress import progress_async
    from .ssh_pipeline import (SETUP_LISTENING, CommandStateUnknown, SetupGate,
                               receive, stdin_packets, staging_directories)


_ONCOLAB_COLOR = False
_ONCOLAB_TERMINAL = None


def remote_outcome(label, message):
    return outcome(label, message, color=_ONCOLAB_COLOR, terminal=_ONCOLAB_TERMINAL)


def report(label, message):
    diagnostic_bytes((remote_outcome(label, message) + "\n").encode())


async def report_async(label, message):
    await diagnostic_bytes_async((remote_outcome(label, message) + "\n").encode())


@contextmanager
def spool_diagnostics(diagnostics):
    """Let cleanup finish before trying to display its optional output."""
    with ExitStack() as files:
        try:
            fd = sys.stderr.fileno()
            spool = files.enter_context(TemporaryFile())
            original = files.enter_context(os.fdopen(os.dup(fd), "wb"))
            sys.stderr.flush()
            os.dup2(spool.fileno(), fd)
        except (AttributeError, OSError, ValueError):
            # Optional diagnostic capture must never skip actual cleanup.
            yield None
            return
        try:
            yield spool
        finally:
            os.dup2(original.fileno(), fd)
            spool.seek(0)
            while diagnostics.remaining > 0 and (chunk := spool.read(65536)):
                diagnostics.write(chunk)


TEARDOWN_LOG_LIMIT = 4 * 1024 * 1024


class TeardownUnconfirmed(RuntimeError):
    """The VM cannot confirm that a hook stopped using its dependencies."""


async def run_teardown_group(argv, environment, output):
    group = ManagedGroup(argv, environment, DEVNULL, output=output)
    try:
        await group.wait_started(argv)
        return await group.wait() == 0
    finally:
        try:
            stopped = await group.stop()
        except OSError as exc:
            raise TeardownUnconfirmed(str(exc)) from exc
        if not stopped:
            raise TeardownUnconfirmed(f"Could not stop process group {group.pid}.")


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
        self.uncertain = False

    async def rc(self, method, **parameters):
        command = ["rclone", "--config", "/dev/null", "rc", "--unix-socket", str(self.socket),
                   method, "--json", json.dumps(parameters)]
        try:
            result = await command_result(command, self.environment, timeout=45)
        except TimeoutError as exc:
            if method == "mount/mount":
                # A timed-out client is not proof that the daemon did not mount.
                self.uncertain = True
            raise RuntimeError(f"rclone {method} timed out") from exc
        if result.returncode:
            raise RuntimeError(f"rclone {method} failed (exit {result.returncode})")

    async def start(self):
        argv = ["rclone", "--config", str(self.config), "rcd", "--rc-addr", str(self.socket), "--rc-no-auth"]
        self.server = ManagedGroup(argv, self.environment, DEVNULL)
        await self.server.wait_started(argv)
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

        async def mount_and_record():
            try:
                await self.rc("mount/mount", fs=mount["source"], mountPoint=str(target),
                              vfsOpt={"ReadOnly": mount["read_only"]})
            except RuntimeError:
                if target.is_mount():
                    self.attached.append(target)
                raise
            self.attached.append(target)

        operation = asyncio.create_task(mount_and_record())
        try:
            await asyncio.shield(operation)
        except asyncio.CancelledError:
            # Record a mount completed concurrently with cancellation.
            await asyncio.gather(operation, return_exceptions=True)
            raise

    def seal(self):
        try:
            shutil.rmtree(self.directory)
        except FileNotFoundError:
            pass

    async def detach(self, target):
        target = Path(target)
        if target in self.attached:
            child = await asyncio.create_subprocess_exec("umount", "--", target, start_new_session=True)
            if await child.wait():
                await report_async("Cleanup incomplete", f"Could not unmount {target}.")
                return False
            self.attached.remove(target)
        return True

    async def close(self, preserve=(), *, keep_daemon=False):
        self.seal()
        results = [await self.detach(path) for path in reversed(self.attached[:]) if path not in preserve]
        if self.uncertain:
            await report_async("Cleanup incomplete", "Drive mount state is uncertain; the mount daemon is still running.")
        if not all(results) or self.attached or keep_daemon or self.uncertain:
            return False
        if self.server is not None:
            if not await stop_managed_group(self.server):
                return False
        return True


async def wait_copy(result, *, start_timeout=30, broker=None, input_pipe=None):
    path = Path(result)
    pid_path = path.with_name("copy-pid")
    loop = asyncio.get_running_loop()
    deadline = loop.time() + start_timeout
    admission_deadline = None

    def read(path):
        try:
            return path.read_text()
        except FileNotFoundError:
            return ""

    statuses = ("ok", "failed", "short") if input_pipe else ("ok", "failed")
    while True:
        if input_pipe and path.with_name("writer-ready").exists():
            input_pipe.writer_attached()
        status = read(path)
        if status in statuses:
            if input_pipe:
                input_pipe.release("keeper")
            return ProcessResult([], int(status == "failed"), None, None)

        pid_text = read(pid_path)
        try:
            broker_text = read(broker) if broker else ""
            broker_alive = broker_text.endswith("\n")
            if broker_alive:
                os.kill(int(broker_text), 0)
                heartbeat = Path(broker).with_name("broker-heartbeat")
                try:
                    if time.time() - heartbeat.stat().st_mtime > max(5, start_timeout):
                        raise ProcessLookupError
                except FileNotFoundError:
                    # Startup writes the heartbeat before publishing the PID.
                    if loop.time() >= deadline:
                        raise ProcessLookupError
            if pid_text.endswith("\n"):
                os.kill(int(pid_text), 0)
            elif broker_alive and path.with_name("admitted").exists():
                if admission_deadline is None:
                    admission_deadline = loop.time() + start_timeout
                elif loop.time() >= admission_deadline:
                    raise ProcessLookupError
            elif not broker_alive and loop.time() >= deadline:
                raise ProcessLookupError
        except ProcessLookupError:
            if read(path) in statuses:
                continue  # Receiver may have published just before exiting.
            if broker:
                try:
                    path.with_name("cancelled").touch()
                except FileNotFoundError:
                    pass
            return ProcessResult([], 1, None, b"oncolab: copy receiver exited or did not start\n")
        await asyncio.sleep(.10)


async def quiesce_archive(result, deadline):
    lock = Path(result).with_name("publication-lock")
    with lock.open("a") as publication:
        while True:
            try:
                fcntl.flock(publication, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return True
            except BlockingIOError:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                await asyncio.sleep(min(.05, remaining))


def enter_workdir(plan):
    workdir = Path(plan.get("workdir", "/content"))
    workdir.mkdir(parents=True, exist_ok=True)
    os.chdir(workdir)


async def stop_managed_group(group):
    if await group.stop():
        return True
    await report_async("Process still running", f"Could not stop process group {group.pid}.")
    return False


class TaskInput:
    """One producer, one task, and no access to the session's command stdin."""

    def __init__(self, result, broker):
        self.result = Path(result)
        self.broker = broker
        self.fifo = self.result.with_name("stdin")
        self.reader = self.keeper = None
        self.attached = asyncio.Event()

    def release(self, name):
        fd = getattr(self, name)
        if fd is not None:
            setattr(self, name, None)
            os.close(fd)

    def launched(self):
        # The child now owns stdin. Keep only a writer until the remote
        # sender joins the FIFO, so the child cannot see premature EOF.
        self.release("reader")
        self.result.with_name("requested").touch()

    def writer_attached(self):
        self.release("keeper")
        self.attached.set()

    async def run(self, command, *, service):
        process = delivery = attachment = None
        detached = False
        self.fifo.parent.mkdir(mode=0o700, exist_ok=True)
        os.mkfifo(self.fifo, 0o600)
        try:
            self.reader = os.open(self.fifo, os.O_RDONLY | os.O_NONBLOCK)
            self.keeper = os.open(self.fifo, os.O_WRONLY | os.O_NONBLOCK)
            os.set_blocking(self.reader, True)
            process = asyncio.create_task(command(self.reader, self.launched))
            delivery = asyncio.create_task(wait_copy(self.result, broker=self.broker, input_pipe=self))
            await asyncio.wait((process, delivery), return_when=asyncio.FIRST_COMPLETED)
            if process.done():
                result = process.result()
                if result is not None and result.returncode:
                    return result
                if not delivery.done():
                    if service:
                        attachment = asyncio.create_task(self.attached.wait())
                        await asyncio.wait((delivery, attachment), return_when=asyncio.FIRST_COMPLETED)
                        if not delivery.done():
                            # A ready service may consume input only once the main
                            # command connects. The SSH helper now owns the
                            # unnamed pipe's writer; do not wait for it to see EOF.
                            detached = True
                            return result
                    else:
                        try:
                            await asyncio.wait_for(asyncio.shield(delivery), 3)
                        except TimeoutError:
                            # A successful finite command can intentionally stop
                            # reading before its writer has even started.
                            return result
            transferred = await delivery
            if transferred.returncode:
                return transferred
            return await process
        finally:
            try:
                if not detached and (delivery is None or not delivery.done()):
                    self.result.with_name("cancelled").touch()
            finally:
                self.release("reader")
                self.release("keeper")
                self.fifo.unlink(missing_ok=True)
                tasks = [task for task in (process, delivery, attachment) if task is not None]
                for task in tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)


class SetupPreflightError(RuntimeError):
    pass


class Lifecycle:
    def __init__(self):
        self.setup = None
        self.command = None
        self.interrupted = 0
        self.environment = None
        self.profile_environment = None
        self.nodes = {}
        self.began = set()
        self.services = {}
        self.setup_output = None
        self.diagnostics = Diagnostics()
        self.setup_sink = None

    def configure_environment(self, mounts, profile):
        self.profile_environment = profile
        self.inherited_environment = dict(os.environ)
        for name, mount in mounts.items():
            var = name.removeprefix("mounts.").upper().replace("-", "_")
            self.inherited_environment[f"ONCOLAB_MOUNT_{var}"] = mount["target"]
        if work := mounts.get("mounts.work"):
            self.inherited_environment["COLAB_DRIVE"] = work["target"]
        self.setup_environment = expand_profile_env(profile, self.inherited_environment)
        self.environment = self.inherited_environment | self.setup_environment

    async def write_setup_output(self, data):
        if self.setup_sink is not None:
            await self.setup_sink(data)
        elif self.setup_output is not None:
            self.setup_output.append(data)
        else:
            await self.diagnostics.write_async(data if isinstance(data, bytes) else (data + "\n").encode())

    def flush_setup_output(self):
        deferred, self.setup_output = self.setup_output, None
        for data in deferred or ():
            self.diagnostics.write(data if isinstance(data, bytes) else (data + "\n").encode())

    def interrupt(self, number, _):
        if not self.interrupted:
            self.interrupted = number
            if (task := self.setup) is not None:
                def cancel_setup():
                    if self.setup is task:
                        task.cancel()
                task.get_loop().call_soon_threadsafe(cancel_setup)
            elif self.command is not None and number != SIGINT:
                try:
                    self.command.send_signal(number)
                except ProcessLookupError:
                    pass

    async def prepare(self, run, plan, drive, drive_config=None):
        self.setup = asyncio.current_task()
        setup_event = getattr(run, "setup_event", None)
        status = 1
        try:
            if setup_event:
                setup_event("setup-start", time.monotonic())
            if self.interrupted:
                return 128 + self.interrupted
            result = await setup_all(run, plan, drive, self, drive_config)
            if self.interrupted:
                result = 128 + self.interrupted
            elif result == 0:
                self.check_services()
            status = result
            return status
        except SetupPreflightError as exc:
            await self.write_setup_output(remote_outcome("Setup failed", str(exc)))
            return status
        except asyncio.CancelledError:
            if not self.interrupted:
                raise
            return 128 + self.interrupted
        finally:
            self.setup = None
            if setup_event:
                setup_event("setup-finish", time.monotonic(), status)

    async def start(self, name, step, stdin, on_start=None):
        argv = step["start"]
        service = self.services[name] = ManagedGroup(argv, self.environment, stdin)
        await service.wait_started(argv)
        if on_start:
            on_start()
        probe = step.get("ready")
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 30
        # Give an immediate exit a chance to become observable even without a probe.
        await asyncio.sleep(.05)
        while service.returncode is None:
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise RuntimeError(f"{step['description']} timed out waiting for readiness")
            if not probe:
                return
            attempt = asyncio.create_task(command_result(probe, self.environment, timeout=remaining))
            try:
                while service.returncode is None and not attempt.done():
                    await asyncio.wait((attempt,), timeout=.05)
                if service.returncode is not None:
                    break
                try:
                    result = attempt.result()
                except TimeoutError:
                    pass
                else:
                    if not result.returncode:
                        return
            finally:
                if not attempt.done():
                    attempt.cancel()
                await asyncio.gather(attempt, return_exceptions=True)
            await asyncio.sleep(min(.1, max(deadline - loop.time(), 0)))
        raise RuntimeError(f"{step['description']} exited before readiness (exit {service.returncode})")

    def check_services(self):
        for name, service in self.services.items():
            if service.returncode is not None:
                raise RuntimeError(f"{self.nodes[name][0]['description']} exited before the main command")

    async def cleanup(self, drive, *, run_hook=None):
        run_hook = run_hook or partial(run_teardown, spool=None)
        held = {}  # Whether a dependent may still be writing.
        failed = False

        def hold(name, *, may_write=False):
            may_write = may_write or name in self.services or "mount_target" in self.nodes[name][0]
            if name not in held or (may_write and not held[name]):
                held[name] = may_write
                for dep in self.nodes[name][1]:
                    hold(dep, may_write=may_write)

        archives = {}
        for name in self.began:
            if result := self.nodes[name][0].get("copy_result"):
                try:
                    Path(result).with_name("cancelled").touch()
                    archives[name] = result
                except OSError as exc:
                    await report_async("Cleanup incomplete", f"Could not cancel copy for {self.nodes[name][0]['description']}: "
                           f"{exc.strerror}.")
                    hold(name, may_write=True)
                    failed = True
        deadline = time.monotonic() + 5
        for name, result in archives.items():
            try:
                idle = await quiesce_archive(result, deadline)
            except OSError:
                idle = False
            if not idle:
                await report_async("Cleanup incomplete", f"Copy for {self.nodes[name][0]['description']} did not stop.")
                hold(name, may_write=True)
                failed = True

        for name in reversed(self.nodes):
            if name not in self.began:
                continue
            step, _ = self.nodes[name]
            # The VM can stop even after a failed user hook.
            # Give writable host volumes a chance to sync and unmount before
            # then if managed writers are stopped. Never force an unmount.
            if name in held and (held[name] or not step.get("local_volume_writeback")):
                continue
            try:
                ok = True
                if hook := step.get("teardown"):
                    ok = await run_hook(hook, self.environment)
                if ok and (service := self.services.get(name)) is not None:
                    ok = await stop_managed_group(service)
                if ok and (target := step.get("mount_target")) is not None:
                    ok = await drive.detach(target)
                if ok:
                    continue
                await report_async("Cleanup incomplete", f"Teardown of {step['description']} failed.")
            except TeardownUnconfirmed as exc:
                await report_async("Cleanup incomplete", f"Teardown of {step['description']} failed: {exc}")
                failed = True
                hold(name, may_write=True)
                continue
            except OSError as exc:
                await report_async("Cleanup incomplete", f"Teardown of {step['description']} failed: {exc.strerror}.")
            failed = True
            hold(name)
        preserve = {Path(step["mount_target"]) for name, (step, _) in self.nodes.items()
                    if name in held and "mount_target" in step}
        drive_ok = await drive.close(preserve, keep_daemon="rcd" in held) if drive else True
        return drive_ok and not failed


async def active_setup(setup, roots, environment):
    """Resolve guards before admitting the dependencies of a skipped job."""
    active, seen = {}, set()
    pending = list(roots)
    while pending:
        wave = [name for name in dict.fromkeys(pending) if name not in seen]
        seen.update(wave)

        async def needed(name):
            if check := setup[name].get("skip_if"):
                try:
                    result = await command_result(check, environment)
                except OSError as exc:
                    raise SetupPreflightError(f"setup.{name}.skip_if could not start: {exc.strerror}.") from exc
                if result.returncode not in (0, 1):
                    raise SetupPreflightError(f"setup.{name}.skip_if failed (exit {result.returncode}).")
                return bool(result.returncode)
            return True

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


async def setup_all(run, plan, drive, lifecycle=None, drive_config=None):
    lifecycle = lifecycle or Lifecycle()
    reports = asyncio.Queue()

    async def write_reports():
        while (transcript := await reports.get()) is not None:
            for data in transcript:
                await lifecycle.write_setup_output(data)

    writer = asyncio.create_task(write_reports())
    try:
        try:
            result = await run_setup_jobs(run, plan, drive, lifecycle, drive_config, reports.put_nowait)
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


async def run_setup_jobs(run, plan, drive, lifecycle, drive_config, report):
    tasks = {}
    setup_event = getattr(run, "setup_event", None)

    def submit(name, description, command, *dependencies, step=None):
        step = step if step is not None else {}
        if "description" not in step:
            step = {**step, "description": description}
        lifecycle.nodes[name] = (step, dependencies)
        if setup_event:
            setup_event("setup-job", name, description, dependencies)
        reserve = getattr(run, "reserve", None)
        if reserve is not None:
            reserve(description)

        async def execute():
            results = await asyncio.gather(*(tasks[dep] for dep in dependencies))
            if any(result for result in results):
                return 1
            lifecycle.began.add(name)
            if setup_event:
                setup_event("setup-active", name, time.monotonic())
            status = 1
            try:
                result = await run(description, command)
                status = 0 if result is None else result.returncode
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
                if name != "copy":  # The local transfer reports its concrete error.
                    transcript.append(remote_outcome("Setup failed", f"{description} (exit {result.returncode})."))
                # Publishing the result to its dependents never waits for
                # this or another job's diagnostic output.
                if transcript:
                    report(transcript)
                return result.returncode
            return 0
        tasks[name] = asyncio.create_task(execute())

    copy_result = plan.get("copy_result")
    copy_supplies_workdir = plan.get("copy_supplies_workdir", False)
    if copy_result:
        async def copy():
            result = await wait_copy(copy_result)
            if copy_supplies_workdir and not result.returncode:
                enter_workdir(plan)
            return result
        submit("copy", "Copying files…", copy, step={"copy_result": copy_result})

    configured = plan["setup"]
    setup = configured
    if "setup_roots" in plan:
        try:
            if copy_supplies_workdir and (copy_status := await tasks["copy"]):
                return copy_status
            setup = await active_setup(configured, plan["setup_roots"], lifecycle.environment)
        except BaseException:
            for task in tasks.values():
                task.cancel()
            await asyncio.gather(*tasks.values(), return_exceptions=True)
            raise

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
            for task in tasks.values():
                task.cancel()
            await asyncio.gather(*tasks.values(), return_exceptions=True)
            raise SetupPreflightError(str(exc)) from exc
    environment = lifecycle.environment if lifecycle.environment is not None else os.environ
    workdir_ready = ("copy",) if copy_supplies_workdir else ()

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
        drive_dependencies = ("fuse", "rclone")
        if drive_config is not None:
            submit("drive-config", "Receiving Drive config…", drive_config)
            drive_dependencies += ("drive-config",)
        submit("rcd", "Starting Drive mounts…", drive.start, *drive_dependencies)
        drive_tasks.extend(("fuse", "rclone", "rcd"))
        for name in cli_mounts:
            mount = plan["mounts"][name]

            async def attach(mount=mount):
                await drive.attach(mount)
            submit(name, f"Mounting {name.removeprefix('mounts.')}…", attach, "rcd",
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

            async def command(mount=mount):
                await drive.attach(mount)

            dependencies.append("rcd")
            drive_tasks.append(key)
            step = {**step, "mount_target": mount["target"]}
        elif lifecycle.environment is not None or {"copy_result", "stdin_result", "start"} & step.keys():
            async def command(step=step, key=key):
                broker = Path(plan.get("jobdir", "/dev/null")) / "broker-pid"
                if result_path := step.get("copy_result"):
                    Path(result_path).with_name("requested").touch()
                    result = await wait_copy(result_path, broker=broker)
                    if result.returncode:
                        return result

                async def launch(stdin=DEVNULL, on_start=None):
                    if "start" in step:
                        await lifecycle.start(key, step, stdin, on_start)
                        return None
                    if argv := step.get("argv"):
                        return await command_result(argv, lifecycle.environment, stdin, on_start=on_start)
                    return None

                if input_result := step.get("stdin_result"):
                    service = "start" in step
                    result = await TaskInput(input_result, broker).run(launch, service=service)
                    if service and result is None and lifecycle.services[key].returncode is not None:
                        raise RuntimeError(f"{step['description']} exited while opening task input")
                    return result
                return await launch()
        else:
            command = step.get("argv", lambda: None)
        submit(key, step["description"], command, *dependencies, step=step)

    # Sealing the config can finish after an unrelated setup job. Model it
    # as a non-display prerequisite so its mount dependencies are not lost.
    if use_drive and setup_event:
        setup_event("setup-job", "drive-seal", None, drive_tasks)
        setup_event("setup-active", "drive-seal", time.monotonic())
    try:
        if use_drive:
            try:
                mount_results = ()
                try:
                    mount_results = await asyncio.gather(*(tasks[name] for name in drive_tasks),
                                                         return_exceptions=True)
                finally:
                    if drive.socket.exists():
                        # Allow the initial OAuth refresh to save to the private tmpfs
                        # file; an empty path makes rclone retry a failed save.
                        try:
                            await drive.rc("config/setpath", path="/dev/null")
                        except RuntimeError:
                            if not (any(mount_results) or lifecycle.interrupted):
                                raise
                            report([remote_outcome(
                                "Drive cleanup incomplete", "Could not detach rclone from its staging path.",
                            )])
            finally:
                drive.seal()
            if setup_event:
                setup_event("setup-done", "drive-seal", time.monotonic(), 0)
        elif drive:
            drive.seal()
        results = await asyncio.gather(*tasks.values(), return_exceptions=True)
    finally:
        for task in tasks.values():
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks.values(), return_exceptions=True)
    for result in results:
        if isinstance(result, BaseException):
            raise result
    return next((result for result in results if result), 0)


async def stream_setup_diag(gate, data):
    # Drain each chunk before encoding more. Progress events stay synchronous.
    if isinstance(data, str):
        data = (data + "\n").encode("utf-8", "backslashreplace")
    for offset in range(0, len(data), 65536):
        gate.send("diag", base64.b64encode(data[offset:offset + 65536]).decode())
        await asyncio.wait_for(gate.setup_queue.join(), DIAGNOSTIC_SECONDS + 5)


async def send_setup_output(gate, lifecycle):
    messages, lifecycle.setup_output = lifecycle.setup_output or [], None
    lifecycle.setup_sink = None
    for data in messages:
        await stream_setup_diag(gate, data)
    gate.send("end-output")


async def pipeline_setup(run, lifecycle, plan, drive, gate):
    stream, transport = await stdin_packets()
    accepted = asyncio.create_task(gate.accept())
    gate.setup_queue = asyncio.Queue()
    loop = asyncio.get_running_loop()
    watching = sender = None
    descriptor = None
    try:
        setup_env, command_env, profile_command_env = json.loads(await stream.readline())
        lifecycle.configure_environment(plan["mounts"], setup_env)

        async def receive_drive():
            raw = base64.b64decode(json.loads(await stream.readline()), validate=True)
            with os.fdopen(os.open(drive.config, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as file:
                file.write(raw)

        run.setup_event = gate.send

        async def detect_disconnect():
            nonlocal descriptor
            try:
                await accepted
            except (OSError, TimeoutError):
                lifecycle.interrupt(SIGTERM, None)
                return
            descriptor = gate.peer.fileno()

            def disconnected():
                loop.remove_reader(descriptor)
                lifecycle.interrupt(SIGTERM, None)

            loop.add_reader(descriptor, disconnected)

        async def send_setup_packets():
            try:
                await accepted
                await gate.send_setup_packets()
            except (OSError, TimeoutError):
                lifecycle.interrupt(SIGTERM, None)
                raise

        watching = asyncio.create_task(detect_disconnect())
        sender = asyncio.create_task(send_setup_packets())
        status = None
        try:
            status = await lifecycle.prepare(run, plan, drive, receive_drive if drive is not None else None)
        finally:
            if status is not None or gate.peer is not None:
                # An admitted peer also needs the final result on a setup
                # exception, after the runner has finished teardown.
                await send_setup_output(gate, lifecycle)
                gate.setup_queue.put_nowait(None)
                await sender
                gate.peer.setblocking(True)  # Remaining protocol runs between async phases.
        inherited = {key: value for key, value in lifecycle.inherited_environment.items()
                     if key in ("PATH", "COLAB_DRIVE") or key.startswith("ONCOLAB_MOUNT_")}
        return status, inherited, lifecycle.setup_environment | command_env, profile_command_env
    finally:
        transport.close()
        if watching is not None:
            watching.cancel()
            await asyncio.gather(watching, return_exceptions=True)
        if descriptor is not None:
            loop.remove_reader(descriptor)
        if sender is not None:
            if not sender.done():
                sender.cancel()
            await asyncio.gather(sender, return_exceptions=True)
            if sender.cancelled() or sender.exception() is not None:
                if gate.peer is not None:
                    gate.peer.close()
                    gate.peer = None
        if gate.peer is not None and sender is None:
            gate.peer.setblocking(True)  # Failed before the setup sender was started.
        gate.setup_queue = None
        if not accepted.done():
            accepted.cancel()
        await asyncio.gather(accepted, return_exceptions=True)


def main():
    # Keep service and Drive children on the same loop across setup, payload,
    # and cleanup. The command owner's synchronous protocol is between phases.
    with asyncio.Runner() as runner:
        return run_remote(runner)


def run_remote(runner):
    global _ONCOLAB_COLOR, _ONCOLAB_TERMINAL
    directory, color, raw_plan, *command = sys.argv[1:]
    _ONCOLAB_COLOR = color == "1"
    plan = json.loads(raw_plan)
    owner = plan.get("pipeline_role") == "setup"
    _ONCOLAB_TERMINAL = plan.get("pipeline_terminal") if owner else None
    control_dir = Path(plan["pipeline_control"]).parent if owner else None
    gate = None
    owner_reports = None
    saved_stderr = None
    sent_result = False
    command_stopped = True
    live = sys.stdout.isatty() and os.environ.get("TERM", "dumb") != "dumb"
    handoff = plan.get("terminal_handoff")

    def takeover_frame(erase):
        nonlocal handoff
        if handoff:
            handoff = None
            return b"\x1b[A\r" + (b"\x1b[K" if erase else b"")

    def takeover():
        if data := takeover_frame(True):
            diagnostic_bytes(data, sys.stdout)

    async def takeover_live():
        if data := takeover_frame(False):
            await diagnostic_bytes_async(data, sys.stdout)

    ssh_path = os.environ["PATH"]
    os.environ["PATH"] = str(Path.home() / ".local/bin") + ":" + ssh_path
    drive = None
    jobdir = Path(plan["jobdir"]) if "jobdir" in plan else None
    setup_env, command_env, profile_command_env = {}, {}, {}
    lifecycle = Lifecycle()
    status = 1
    previous = {n: signal(n, lifecycle.interrupt) for n in (SIGINT, SIGHUP, SIGTERM)}
    try:
        if owner:
            staging_directories(plan["pipeline_dirs"])
            control_dir.mkdir(mode=0o700)
            gate = SetupGate(plan["pipeline_control"])
            owner_reports = TemporaryFile(dir=control_dir)
            saved_stderr = os.dup(sys.stderr.fileno())
            os.dup2(owner_reports.fileno(), sys.stderr.fileno())
            lifecycle.setup_output = []
            if not plan.get("pipeline_terminal"):
                lifecycle.setup_sink = partial(stream_setup_diag, gate)
        if plan["mounts"]:
            path = Path(directory)
            st = path.lstat()
            if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.geteuid() or st.st_mode & 0o077:
                raise RuntimeError("Drive staging directory is not private")
            drive = DriveMounts(directory)
            if not owner:
                (path / "rclone.conf").rename(drive.config)
        if jobdir:
            st = jobdir.lstat()
            if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.geteuid() or st.st_mode & 0o077:
                raise RuntimeError("Job staging directory is not private")
            if plan.get("has_env") and not owner:
                claimed = jobdir / "active-env.json"
                try:
                    (jobdir / "env.json").rename(claimed)
                except FileNotFoundError:
                    raise RuntimeError("Staged environment is missing; refusing to run without it") from None
                try:
                    with claimed.open() as file:
                        claimed.unlink()
                        setup_env, command_env, profile_command_env = json.load(file)
                finally:
                    claimed.unlink(missing_ok=True)
        if not plan.get("copy_supplies_workdir"):
            enter_workdir(plan)
        if not owner:
            lifecycle.configure_environment(plan["mounts"], setup_env)
        options = {"labels": plan["progress_labels"]} if "progress_labels" in plan else {}
        # Replaying hook diagnostics while the live renderer owns the
        # cursor can overwrite their first line (or leave stale timer text).
        if live:
            lifecycle.setup_output = []
        if owner:
            # The command side must never connect to a setup gate whose
            # synchronous preflight already failed.
            sys.stdout.buffer.write(SETUP_LISTENING)
            sys.stdout.buffer.flush()
            status, runtime_env, command_env, profile_command_env = runner.run(progress_async(
                lambda run: pipeline_setup(run, lifecycle, plan, drive, gate), False, False, capture=True,
            ))
        else:
            try:
                status = runner.run(progress_async(lambda run: lifecycle.prepare(run, plan, drive), live, color == "1",
                                  capture=True, idle=handoff, takeover=takeover_live,
                                  setup=True, timings=plan.get("timings", False),
                                  summary_path=plan.get("summary_path"), **options))
            finally:
                lifecycle.flush_setup_output()
        if lifecycle.interrupted:
            status = 128 + lifecycle.interrupted
        elif not status:
            lifecycle.check_services()
            argv = [*plan["entrypoint"], *command]
            try:
                if owner:
                    gate.send("run", os.getcwd(), runtime_env, command_env, profile_command_env)
                    sent_result = True
                    status = gate.receive_status(lambda: lifecycle.interrupted)
                else:
                    takeover()
                    try:
                        expanded = expand_profile_env(profile_command_env, lifecycle.inherited_environment | {"PATH": ssh_path},
                                                      "launch.env")
                    except RuntimeError as exc:
                        report("Command could not start", str(exc))
                        status = 1
                    else:
                        environment = {name: value for name, value in
                                       (lifecycle.environment | expanded | command_env).items()
                                       if value is not None}
                        code = runner.run(run_payload(argv, environment, lifecycle))
                        status = code if code >= 0 else 128 - code
            except OSError as exc:
                if owner:
                    raise
                report("Command could not start", f"{argv[0]}: {exc.strerror}.")
                status = 127 if isinstance(exc, FileNotFoundError) else 126
    except (OSError, RuntimeError) as exc:
        takeover()
        if owner and isinstance(exc, CommandStateUnknown):
            command_stopped = False
            report("Cleanup incomplete", str(exc))
        elif lifecycle.interrupted and isinstance(exc, OSError):
            status = 128 + lifecycle.interrupted
        else:
            report("Remote preparation failed", str(exc))
        status = status or 1
    except Exception as exc:
        takeover()
        internal_error("remote preparation", exc, plan.get("debug"))
        status = status or 1
    finally:
        lifecycle.command = None
        if gate is not None and gate.peer is not None and not sent_result:
            try:
                if lifecycle.setup_output is not None:
                    gate.send("end-output")
                gate.send("failed")
            except (OSError, ValueError):
                pass
        with spool_diagnostics(lifecycle.diagnostics) if gate is None else nullcontext(owner_reports) as spool:
            try:
                cleanup_ok = command_stopped and runner.run(
                    lifecycle.cleanup(drive, run_hook=partial(run_teardown, spool=spool)),
                )
                if jobdir and command_stopped:
                    shutil.rmtree(jobdir, ignore_errors=True)
            except OSError as exc:
                report("Cleanup incomplete", f"Cleanup failed: {exc.strerror}.")
                cleanup_ok = False
            except Exception as exc:
                internal_error("remote cleanup", exc, plan.get("debug"))
                cleanup_ok = False
    final_status = (status if status >= 0 else 128 - status) if cleanup_ok else 125

    if gate is not None:
        try:
            if owner_reports is not None:
                sys.stderr.flush()
                os.dup2(saved_stderr, sys.stderr.fileno())
                os.close(saved_stderr)
                owner_reports.seek(0)
            if gate.peer is not None:
                while owner_reports is not None and (data := owner_reports.read(65536)):
                    gate.send("diag", base64.b64encode(data).decode())
                # Teardown writes to the user's stderr. Respect its
                # backpressure and do not release the VM while it is writing.
                gate.send("end-diagnostics")
                if receive(gate.peer, bytearray()) != ["drained"]:
                    raise ValueError("Invalid teardown acknowledgement")
            elif owner_reports is not None:
                shutil.copyfileobj(owner_reports, sys.stderr.buffer)
                sys.stderr.buffer.flush()
        except (OSError, ValueError):
            pass
    shutdown_warning = None
    # A failed teardown after a confirmed command exit can still have
    # payload output queued by SSH. Let the launcher recover after SSH
    # drains it instead of starting a shutdown timer here.
    if cleanup_ok or not command_stopped:
        try:
            queue_vm_release()
        except OSError:
            shutdown_warning = remote_outcome("VM shutdown could not start", "The VM may still be running.")
    if gate is not None:
        try:
            if gate.peer is not None:
                gate.peer.settimeout(.5)
                if shutdown_warning:
                    gate.send("diag", base64.b64encode((shutdown_warning + "\n").encode()).decode())
                gate.send("status", final_status)
        except OSError:
            pass
        finally:
            gate.close()
            if owner_reports is not None:
                owner_reports.close()
    elif shutdown_warning:
        diagnostic_bytes((shutdown_warning + "\n").encode())
    if control_dir is not None:
        shutil.rmtree(control_dir, ignore_errors=True)
    for number, handler in previous.items():
        signal(number, handler)
    return final_status


async def run_payload(argv, environment, lifecycle):
    if lifecycle.interrupted:
        return 128 + lifecycle.interrupted
    command = await asyncio.create_subprocess_exec(*argv, env=environment)
    lifecycle.command = command
    try:
        # A stop can arrive while the child is starting, before the signal
        # handler could forward it. SIGINT is delivered by the native PTY.
        if (number := lifecycle.interrupted) and number != SIGINT:
            try:
                command.send_signal(number)
            except ProcessLookupError:
                pass
        return await command.wait()
    finally:
        lifecycle.command = None


def queue_vm_release():
    # Give SSH a moment to deliver the exit status. The helper must not
    # hold a channel open or wait for the launcher to close one.
    program = r'''
import os
from time import sleep
from google.colab import runtime
key = b"TBE_RUNTIME_ADDR"
if key not in os.environb:
    os.environb[key] = next(
        entry.partition(b"=")[2] for entry in open("/proc/1/environ", "rb").read().split(b"\0")
        if entry.startswith(key + b"=")
    )
sleep(1)
runtime.unassign()
'''
    files = [(os.POSIX_SPAWN_OPEN, fd, os.devnull, mode, 0)
             for fd, mode in ((0, os.O_RDONLY), (1, os.O_WRONLY), (2, os.O_WRONLY))]
    # Switch directories before interpreter startup, not from within Python.
    command = ["/bin/sh", "-c", 'cd / && exec "$@"', "oncolab-release", sys.executable, "-P", "-c", program]
    spawn_with_fds(command, file_actions=files, setsid=True)


def internal_error(operation, exc, debug):
    report("oncolab failed", f"Unexpected internal error during {operation}. Use --debug for details.")
    if debug:
        from traceback import extract_tb
        details = [type(exc).__name__, *(f"  {Path(frame.filename).name}:{frame.lineno} in {frame.name}"
                                         for frame in extract_tb(exc.__traceback__))]
        diagnostic_bytes(("\n".join(details) + "\n").encode())


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        internal_error("remote execution", exc, globals().get("_ONCOLAB_DEBUG", False))
        raise SystemExit(1) from None
