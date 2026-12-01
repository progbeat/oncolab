"""Execute a prepared setup plan inside the VM and unwind its resources.

Runtime dependency checks, starting services, teardown order, and
invoking hooks belong here. Volume-specific operations live in their
hooks. Request the normal VM shutdown after remote teardown; leave
allocation, local failure recovery, and the SSH transport to the launcher.
"""

import asyncio
import fcntl
import json
import os
import shutil
import stat
import sys
import time
from asyncio.subprocess import DEVNULL
from contextlib import ExitStack, asynccontextmanager, redirect_stderr, suppress
from functools import partial
from pathlib import Path
from signal import SIGHUP, SIGINT, SIGQUIT, SIGTERM, SIGTTOU, SIG_IGN, signal
from tempfile import TemporaryFile

if __package__:
    from .diagnostics import Diagnostics, diagnostic_bytes_async, outcome, safe_subprocess_details
    from .env import expand_profile_env
    from .processes import (
        CHILD_SIGNALS, ManagedGroup, ProcessResult, command_result, exec_error_pipe, exec_in_group, finish_spawn,
        read_exec_errno, spawn_with_fds,
    )
    from .progress import progress_async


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


class TeardownUnconfirmed(RuntimeError):
    """The VM cannot confirm that a hook stopped using its dependencies."""


async def run_teardown_group(argv, environment, output):
    group = ManagedGroup(argv, environment, DEVNULL, output=output)
    try:
        await group.confirm_exec()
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
        try:
            await self.server.confirm_exec()
        except OSError:
            if self.server.pid is None:
                self.server = None
            raise
        for _ in range(150):
            if self.socket.is_socket():
                return
            if self.server.returncode is not None:
                break
            await asyncio.sleep(.1)
        raise RuntimeError("rclone did not open its private control socket")

    async def attach(self, mount, *, setup_interrupted):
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
            # Preserve mount bookkeeping for ordinary failure cleanup, not
            # for an interrupted setup whose VM will be discarded.
            if setup_interrupted():
                operation.cancel()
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
            child = await asyncio.create_subprocess_exec(
                "umount", "--", target, stderr=DEVNULL, start_new_session=True)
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
        self.setup = self.payload = None
        self.payload_completed = self.payload_lost = False
        self.interrupted = 0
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
        self.setup_environment = expand_profile_env(profile, self.inherited_environment)
        self.environment = self.inherited_environment | self.setup_environment

    async def write_setup_output(self, data):
        if self.setup_output is not None:
            self.setup_output.append(data)
        else:
            await self.diagnostics.write_async(data if isinstance(data, bytes) else (data + "\n").encode())

    async def flush_setup_output(self):
        deferred, self.setup_output = self.setup_output, None
        for data in deferred or ():
            await self.diagnostics.write_async(data if isinstance(data, bytes) else (data + "\n").encode())

    def interrupt(self, number, _):
        if not self.interrupted:
            self.interrupted = number
            if task := self.setup or self.payload:
                def cancel_active():
                    if task in (self.setup, self.payload):
                        task.cancel()
                task.get_loop().call_soon_threadsafe(cancel_active)

    async def prepare(self, run, plan, drive):
        self.setup = asyncio.current_task()
        setup_event = getattr(run, "setup_event", None)
        status = 1
        try:
            if setup_event:
                setup_event("setup-start", time.monotonic())
            if self.interrupted:
                return 128 + self.interrupted
            result = await setup_all(run, plan, drive, self)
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
        try:
            await service.confirm_exec()
        except OSError:
            if service.pid is None:
                del self.services[name]
            raise
        if on_start:
            on_start()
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


async def run_setup_jobs(run, plan, drive, lifecycle, report):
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
    def setup_interrupted():
        return lifecycle.interrupted

    if use_drive:
        drive.environment = installer_environment
        submit("rcd", "Starting Drive mounts…", drive.start, "fuse", "rclone")
        drive_tasks.extend(("fuse", "rclone", "rcd"))
        for name in cli_mounts:
            mount = plan["mounts"][name]

            async def attach(mount=mount):
                await drive.attach(mount, setup_interrupted=setup_interrupted)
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
                await drive.attach(mount, setup_interrupted=setup_interrupted)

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
                    if not lifecycle.interrupted and drive.socket.exists():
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


def main():
    return asyncio.run(run_remote())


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


async def run_remote():
    global _ONCOLAB_COLOR
    directory, color, raw_plan, *command = sys.argv[1:]
    _ONCOLAB_COLOR = color == "1"
    plan = json.loads(raw_plan)
    live = sys.stdout.isatty() and os.environ.get("TERM", "dumb") != "dumb"
    handoff = plan.get("terminal_handoff")

    async def takeover(erase=True):
        nonlocal handoff
        if handoff:
            handoff = None
            await diagnostic_bytes_async(b"\x1b[A\r" + (b"\x1b[K" if erase else b""), sys.stdout)

    ssh_path = os.environ["PATH"]
    os.environ["PATH"] = str(Path.home() / ".local/bin") + ":" + ssh_path
    drive = None
    jobdir = Path(plan["jobdir"]) if "jobdir" in plan else None
    setup_env, command_env, profile_command_env = {}, {}, {}
    lifecycle = Lifecycle()
    status = 1
    previous = {n: signal(n, lifecycle.interrupt) for n in (SIGINT, SIGQUIT, SIGHUP, SIGTERM)}
    try:
        try:
            if plan["mounts"]:
                path = Path(directory)
                check_private_dir(path)
                drive = DriveMounts(directory)
                (path / "rclone.conf").rename(drive.config)
            if jobdir:
                check_private_dir(jobdir)
                if plan.get("has_env"):
                    setup_env, command_env, profile_command_env = load_staged_json(jobdir, "env", "environment")
                if plan.get("has_argv"):
                    command = load_staged_json(jobdir, "argv", "command arguments")
            if not plan.get("copy_supplies_workdir"):
                enter_workdir(plan)
            lifecycle.configure_environment(plan["mounts"], setup_env)
            options = {"labels": plan["progress_labels"]} if "progress_labels" in plan else {}
            if live:
                lifecycle.setup_output = []
            try:
                status = await progress_async(
                    lambda run: lifecycle.prepare(run, plan, drive), live, _ONCOLAB_COLOR,
                    capture=True, idle=handoff or plan.get("terminal_idle"), takeover=partial(takeover, False), setup=True,
                    timings=plan.get("timings", False), summary_path=plan.get("summary_path"), **options,
                )
            finally:
                await lifecycle.flush_setup_output()
            if lifecycle.interrupted:
                status = 128 + lifecycle.interrupted
            elif not status:
                lifecycle.check_services()
                await takeover()
                status = await start_payload(lifecycle, [*plan["entrypoint"], *command],
                                             ssh_path, profile_command_env, command_env)
        except (OSError, RuntimeError) as exc:
            await takeover()
            if lifecycle.interrupted and isinstance(exc, OSError):
                status = 128 + lifecycle.interrupted
            else:
                await report_async("Remote preparation failed", str(exc))
            status = status or 1
        except Exception as exc:
            await takeover()
            await internal_error("remote preparation", exc, plan.get("debug"))
            status = status or 1
        finally:
            cleanup_ok = False
            if lifecycle.payload_lost:
                await report_async("Cleanup incomplete", "The command was interrupted outside its terminal; writeback was not confirmed.")
            elif not lifecycle.interrupted or lifecycle.payload_completed:
                # Before command completion, Ctrl+C need not run or finish
                # teardown. After a normal command exit, keep the writeback path.
                if not lifecycle.payload_completed:
                    lifecycle.setup = asyncio.current_task()
                try:
                    if not lifecycle.interrupted or lifecycle.payload_completed:
                        async with spool_diagnostics(lifecycle.diagnostics) as spool:
                            cleanup_ok = await lifecycle.cleanup(drive, run_hook=partial(run_teardown, spool=spool))
                            if jobdir:
                                shutil.rmtree(jobdir, ignore_errors=True)
                except asyncio.CancelledError:
                    if not lifecycle.interrupted:
                        raise
                except OSError as exc:
                    await report_async("Cleanup incomplete", f"Cleanup failed: {exc.strerror}.")
                except Exception as exc:
                    await internal_error("remote cleanup", exc, plan.get("debug"))
                finally:
                    lifecycle.setup = None
        interrupted = 0 if lifecycle.payload_completed else lifecycle.interrupted
        endpoint = plan.get("vm_endpoint")
        vm_name = f"VM {endpoint!r}" if endpoint else "The VM"
        if cleanup_ok or interrupted:
            try:
                if lifecycle.payload_completed and lifecycle.diagnostics.remaining <= 0:
                    # SSH may still be draining payload output behind an
                    # unread diagnostic stream. Do not hold the runner open.
                    queue_vm_release(grace=10)
                else:
                    queue_vm_release()
            except OSError:
                await report_async("VM shutdown could not start", f"{vm_name} may still be running.")
        else:
            await report_async("VM release unconfirmed", f"{vm_name} may still be running after incomplete cleanup.")
        return 128 + interrupted if interrupted else status if cleanup_ok else 125
    finally:
        for number, handler in previous.items():
            signal(number, handler)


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
        code = await run_payload(argv, environment, lifecycle)
    except OSError as exc:
        await report_async("Command could not start", f"{argv[0]}: {exc.strerror}.")
        return 127 if isinstance(exc, FileNotFoundError) else 126
    return code if code >= 0 else 128 - code


def set_foreground_group(group):
    previous = signal(SIGTTOU, SIG_IGN)
    try:
        os.tcsetpgrp(0, group)
    finally:
        signal(SIGTTOU, previous)


async def run_payload(argv, environment, lifecycle):
    lifecycle.payload = asyncio.current_task()
    command = foreground = exec_error = None
    resources = ExitStack()
    if sys.stdin.isatty():
        with suppress(OSError):
            foreground = os.tcgetpgrp(0)
    def own(process):
        nonlocal command
        command = process

    async def spawn():
        nonlocal exec_error
        # A queued signal can run after finish_spawn schedules this coroutine.
        if lifecycle.interrupted:
            raise asyncio.CancelledError
        if foreground is None or not argv[0]:
            return await asyncio.create_subprocess_exec(*argv, env=environment, process_group=0)
        # The child claims the terminal before exec, without a parent-side
        # race or a synthetic SIGCONT delivered to the user's command.
        reader, writer = exec_error_pipe()
        exec_error = resources.enter_context(os.fdopen(reader, "rb"))
        try:
            with exec_in_group(argv, environment, "terminal", CHILD_SIGNALS, error_fd=writer) as (child_argv, fd):
                return await asyncio.create_subprocess_exec(
                    *child_argv, env={}, pass_fds=(fd, writer), process_group=0,
                )
        finally:
            os.close(writer)

    try:
        await finish_spawn(spawn(), own)
        if exec_error is not None:
            number = await read_exec_errno(exec_error)
            if number is not None:
                raise OSError(number, os.strerror(number), argv[0])
        code = await command.wait()
        lifecycle.payload_lost = bool(lifecycle.interrupted)
        lifecycle.payload_completed = not lifecycle.payload_lost
        return -lifecycle.interrupted if lifecycle.payload_lost else code
    except asyncio.CancelledError:
        lifecycle.payload_lost = command is not None
        if not lifecycle.interrupted:
            raise
        if command is not None:
            try:
                command.send_signal(lifecycle.interrupted)
            except ProcessLookupError:
                pass
        return -lifecycle.interrupted
    finally:
        lifecycle.payload = None
        if foreground is not None and command is not None:
            with suppress(OSError):
                set_foreground_group(foreground)
        resources.close()


def queue_vm_release(*, grace=1):
    # Give SSH a moment to deliver the exit status. The helper must not
    # hold a channel open or wait for the launcher to close one.
    program = r'''
import os, sys
from time import sleep
from google.colab import runtime
key = b"TBE_RUNTIME_ADDR"
if key not in os.environb:
    os.environb[key] = next(
        entry.partition(b"=")[2] for entry in open("/proc/1/environ", "rb").read().split(b"\0")
        if entry.startswith(key + b"=")
    )
sleep(int(sys.argv[1]))
runtime.unassign()
'''
    files = [(os.POSIX_SPAWN_OPEN, fd, os.devnull, mode, 0)
             for fd, mode in ((0, os.O_RDONLY), (1, os.O_WRONLY), (2, os.O_WRONLY))]
    # Switch directories before interpreter startup, not from within Python.
    command = ["/bin/sh", "-c", 'cd / && exec "$@"', "oncolab-release", sys.executable, "-P", "-c", program, str(grace)]
    spawn_with_fds(command, file_actions=files, setsid=True)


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
