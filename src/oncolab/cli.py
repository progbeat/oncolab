"""Assemble the local launch and run the user's command through native SSH.

CLI parsing, SSH options and channels, forwarding, and copying into a
running session belong here. Report the SSH outcome to the local recovery
scope in vm.py. Do not implement Colab API calls or run remote teardown.
"""

import argparse
import asyncio
import base64
import inspect
import json
import math
import os
import re
import secrets
import shlex
import socket
import sys
import termios
import zlib
from asyncio.subprocess import DEVNULL, PIPE
from concurrent.futures import ThreadPoolExecutor
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager, nullcontext, suppress
from importlib.metadata import version
from importlib.resources import files
from pathlib import Path
from signal import SIGINT, SIGTTOU, SIG_BLOCK, SIG_SETMASK, pthread_sigmask
from tempfile import TemporaryDirectory, TemporaryFile
from threading import Event, Lock
from time import monotonic

from . import diagnostics, processes, ssh_pipeline
from .allocation import (AllocationError, AllocationLabel, run_allocator, write_diagnostic, write_diagnostic_async,
                         write_diagnostics, write_diagnostics_async)
from .config import plan, read_rclone_config
from .copy import COPY_FAILED, INPUT_CLOSED, copy_plan, send_archive, send_input
from .diagnostics import diagnostic_bytes_async, outcome, safe_subprocess_details
from .processes import ProcessResult, finish_spawn
from .duration import format_duration
from .env import expand_profile_env, parse_env
from .volumes import LocalVolumes
from .progress import (
    ALLOCATING, CONNECTING, STARTING_RUNNER, WAITING, SetupTimeline, completed_rows, completed_steps, display_label, preparation_labels,
    progress, progress_async, run_step, setup_summary_socket,
)
from .vm import VMSession


@contextmanager
def terminal_settings(enabled, *, restore_if=None):
    fd = sys.stdin.fileno() if enabled and sys.stdin.isatty() else None
    original = termios.tcgetattr(fd) if fd is not None else None
    try:
        yield fd, original
    finally:
        if original is not None and (restore_if is None or restore_if()):
            # Do not change settings owned by a foreground job, or let
            # SIGTTOU suspend cleanup if the foreground changes concurrently.
            foreground = True
            with suppress(OSError):
                foreground = os.tcgetpgrp(fd) == os.getpgrp()
            if foreground:
                previous = pthread_sigmask(SIG_BLOCK, {SIGTTOU})
                try:
                    with suppress(OSError, termios.error):
                        termios.tcsetattr(fd, termios.TCSANOW, original)
                finally:
                    pthread_sigmask(SIG_SETMASK, previous)


@contextmanager
def without_echo(enabled):
    with terminal_settings(enabled) as (fd, original):
        if original is None:
            yield False
            return
        quiet = original.copy()
        quiet[3] &= ~(termios.ECHO | termios.ECHONL)
        termios.tcsetattr(fd, termios.TCSANOW, quiet)
        yield bool(original[3] & termios.ECHO)


def colab_command(store):
    return ["colab", "--config", str(store)] if store is not None else ["colab"]


async def allocate(args, terminal, color, store, labels):
    name = "oncolab-" + secrets.token_hex(6)
    started = monotonic()
    with without_echo(terminal) as echo_was_on:
        try:
            status = await run_allocator(args, store, name, terminal, color, labels)
        except asyncio.CancelledError:
            status = 130
    if status == 130:
        await write_diagnostic_async(cancel_footer(echo_was_on, color))
        return None, 130
    if status == 0 and getattr(args, "timings", False):
        await diagnostic_bytes_async(completed_rows([(0, ALLOCATING, started, monotonic())], labels, color))
    return (name, 0) if status == 0 else (None, status)


def cancel_footer(echo, color):
    tty = sys.stderr is not None and sys.stderr.isatty() and os.environ.get("TERM", "dumb") != "dumb"
    prefix = "^C\n" if echo and tty else ""
    label = "\x1b[31m[cancelled]\x1b[0m" if tty and color else "[cancelled]"
    return prefix + label


def ssh_options(name, store=None):
    proxy = [*colab_command(store), "ssh", "--proxy-mode"]
    if store is None:
        proxy += ["-s", name]
    # With a private one-entry store, let the proxy resolve its sole entry.
    # A missing explicit name would make colab ssh auto-create another VM.
    for filename in ("id_ed25519.pub", "id_ecdsa.pub"):
        public = Path.home() / ".ssh" / filename
        if public.is_file():
            proxy += ["--identity", str(public)]
            private = public.with_suffix("")
            return proxy, ["-o", "IdentitiesOnly=yes", "-i", str(private if private.is_file() else public)], public
    return proxy, [], None


# File contents and runtime environment values travel via SSH stdin, not argv.
STAGE = """import base64, json, os, sys
from pathlib import Path
os.umask(0o077)
try:
    staging = json.load(sys.stdin)
    if isinstance(staging, list):
        clear, staging = staging
        for file in clear:
            Path(file).unlink(missing_ok=True)
    for directory, entries in staging.items():
        path = Path(directory)
        path.mkdir(mode=0o700)
        for name, encoded in entries.items():
            with (path / name).open("xb") as file:
                file.write(base64.b64decode(encoded))
except Exception as exc:
    print("oncolab-stage: " + type(exc).__name__, file=sys.stderr)
    raise SystemExit(1) from None
"""


def copy_detail(diagnostic):
    for line in diagnostic:
        if not line.startswith(b"oncolab-copy: "):
            continue
        try:
            message = json.loads(line.removeprefix(b"oncolab-copy: "))
        except ValueError:
            continue
        if isinstance(message, str):
            return "".join(c if c.isprintable() else " " for c in message)
    return ""


def copy_helper(debug):
    return f"_ONCOLAB_DEBUG = {debug!r}\n" + files("oncolab").joinpath("copy.py").read_text()


class CopyChannels:
    """Cancel transfer channels without tearing down the shared SSH master."""

    def __init__(self):
        self.cancelled = Event()
        self.lock = Lock()
        self.stops = set()
        self.failure = Event()
        self.unreported = {}

    @contextmanager
    def track(self, stop):
        with self.lock:
            if self.cancelled.is_set():
                with suppress(OSError):
                    stop()
            else:
                self.stops.add(stop)
        try:
            yield
        finally:
            with self.lock:
                self.stops.discard(stop)

    @property
    def failed(self):
        return self.failure.is_set()

    def record_failure(self, detail=None):
        # A producer awakened by deliberate shutdown is not a new error.
        with self.lock:
            if not self.cancelled.is_set():
                self.failure.set()
                if detail:
                    self.unreported.setdefault(str(detail), None)

    def reported(self, detail):
        with self.lock:
            self.unreported.pop(detail, None)

    def pending_diagnostics(self):
        with self.lock:
            return tuple(self.unreported)

    def cancel(self):
        with self.lock:
            self.cancelled.set()
            for stop in tuple(self.stops):
                with suppress(OSError):
                    stop()


def copy_channel(channels, stop):
    return channels.track(stop) if channels else nullcontext()


@asynccontextmanager
async def copy_process(*argv, **stdio):
    # Own both the child and its pipes. An escaped helper can hold a pipe
    # open even after SSH exits, which is not a reason to delay VM release.
    loop = asyncio.get_running_loop()
    transport = proc = None

    def own(channel):
        nonlocal transport, proc
        transport, protocol = channel
        proc = asyncio.subprocess.Process(transport, protocol, loop)

    try:
        await finish_spawn(loop.subprocess_exec(
            lambda: asyncio.subprocess.SubprocessStreamProtocol(limit=64 * 1024, loop=loop),
            *argv, **stdio,
        ), own)
        yield proc
    finally:
        if transport is not None:
            for fd in (0, 1, 2):
                if (pipe := transport.get_pipe_transport(fd)) is not None:
                    pipe.close()
            if proc.returncode is None:
                await finish_ssh_cleanup(terminate_ssh(proc))
            transport.close()


def write_archive(writer, sources, channels=None):
    source_error = None

    def record_source_error(exc):
        nonlocal source_error
        source_error = exc
        if channels is not None:
            channels.record_failure(exc)

    try:
        with writer:
            send_archive(writer, sources, record_source_error)
    except (OSError, ValueError) as exc:
        if source_error is not None:
            return source_error
        # The pipe may close deliberately, but an independent local
        # archive error does not need the receiver's SSH status.
        if channels is not None and not isinstance(exc, BrokenPipeError):
            channels.record_failure(exc)
        return exc


async def upload(ssh, target, result, sources=(), targets=(), modes=None, *,
                 debug=False, executor=None, channels=None):
    helper = copy_helper(debug)
    channel = [*ssh, "-T", "-o", "ProxyCommand=false", "-o", "ControlMaster=no", target]
    args = [json.dumps(targets)]
    if modes is not None:
        args.append(json.dumps(modes))
    command = shlex.join(["python3", "-c", helper, result, *args])
    notified = False
    try:
        with TemporaryFile() as diagnostic:
            read_fd, write_fd = os.pipe()
            with os.fdopen(read_fd, "rb") as reader:
                writer = os.fdopen(write_fd, "wb")
                try:
                    async with copy_process(*channel, command, stdin=reader, stdout=DEVNULL,
                                            stderr=diagnostic) as process:
                        reader.close()
                        # The worker owns the real file and tar I/O, not the SSH
                        # process. Cancelling the channel never waits for a disk read.
                        archive = asyncio.get_running_loop().run_in_executor(
                            executor, write_archive, writer, sources, channels)
                        writer = None
                        local_error = await asyncio.shield(archive)
                        status = await process.wait()
                        diagnostic.seek(0)
                        detail = copy_detail(diagnostic)
                finally:
                    if writer is not None:
                        writer.close()
        if not status and not local_error:
            return None, True
        # A closed pipe is usually a symptom of the receiver's error.
        if isinstance(local_error, BrokenPipeError) and detail:
            local_error = None
        error = (str(local_error) if local_error is not None else detail) or f"copy channel exited with status {status}"
        notified = status in (0, COPY_FAILED)
    except OSError as exc:
        error = str(exc)
    # Record the known failure before trying to notify the remote runner.
    if channels is not None:
        channels.record_failure(error)
    if notified:
        return error, True
    # If the receiver never launched, wake the remote runner as a failure.
    mark = shlex.join(["python3", "-c", helper, result, "--failed"])
    try:
        async with copy_process(*channel, mark, stdin=DEVNULL, stdout=DEVNULL, stderr=DEVNULL) as process:
            notified = await process.wait() == 0
    except OSError:
        notified = False
    return error, notified


async def finish_ssh_cleanup(cleanup):
    # A signal can arrive after cleanup has started. Do not abandon the
    # SSH process on cancellation; propagate it once cleanup is complete.
    task = asyncio.create_task(cleanup)
    try:
        await asyncio.shield(task)
    except asyncio.CancelledError:
        await task
        raise


async def terminate_ssh(process):
    with suppress(ProcessLookupError):
        process.terminate()
    try:
        await asyncio.wait_for(process.wait(), timeout=1)
    except TimeoutError:
        with suppress(ProcessLookupError):
            process.kill()
        await process.wait()


async def ssh_cleanup(argv, *, timeout=5):
    """Run a bounded, noninteractive mux cleanup command."""
    try:
        async with asyncio.timeout(timeout):
            process = await asyncio.create_subprocess_exec(
                *argv, stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
            try:
                return await process.wait()
            finally:
                if process.returncode is None:
                    await finish_ssh_cleanup(terminate_ssh(process))
    except (OSError, TimeoutError):
        return 255


async def call_with_upload(argv, transfer=None, *, on_interrupt=None):
    process = await asyncio.create_subprocess_exec(*argv)
    try:
        if transfer is None:
            return await process.wait()
        async with asyncio.TaskGroup() as tasks:
            finished = tasks.create_task(process.wait())
            copied = asyncio.wrap_future(transfer)
            # SSH may finish first; run_session owns the copy task and
            # will clean it up independently of any blocked file read.
            copied.add_done_callback(lambda future: None if future.cancelled() else future.exception())
            try:
                await asyncio.wait((finished, copied), return_when=asyncio.FIRST_COMPLETED)
                if process.returncode is None and not copied.result()[1]:
                    # The runner may already be sending its native exit.
                    # Keep the existing short window to deliver it and its output.
                    await asyncio.wait((finished,), timeout=.2)
                    if process.returncode is None:
                        return 255
                return await finished
            finally:
                finished.cancel()
    finally:
        if process.returncode is None:
            if on_interrupt is not None:
                on_interrupt()
            await finish_ssh_cleanup(terminate_ssh(process))


async def show_remote_handoff(color):
    # Give startup diagnostics their own row even if SSH dies before
    # Python takes over. The remote runner reuses this row on success.
    columns = os.get_terminal_size(sys.stdout.fileno()).columns or 80
    encoding = sys.stdout.encoding or "utf-8"
    marker, ellipsis = "⠛", "…"
    try:
        (marker + ellipsis).encode(encoding)
    except UnicodeEncodeError:
        marker, ellipsis = "o", "..."
    label = f"{marker} Waiting for remote setup to start{ellipsis}"
    width = max(1, columns - 1)
    if len(label) > width:
        label = label[:max(0, width - len(ellipsis))] + ellipsis[:width]
    if color:
        # Match the spinner (ansigray) and label (dim) of live progress.
        label = "\x1b[37m" + label[:1] + "\x1b[0;2m" + label[1:] + "\x1b[0m"
    return await write_diagnostic_async(label, stream=sys.stdout)


async def erase_remote_handoff():
    await write_diagnostic_async("\x1b[A\r\x1b[K", stream=sys.stdout, end="")


async def show_owner_errors(stream, debug):
    stream.seek(0)
    messages = []
    for line in stream.read(16_384).decode(errors="replace").splitlines():
        if line.removeprefix("\x1b[31m").startswith(
            ("[Remote preparation failed]", "[oncolab failed]", "[Check VM state]",
             "[Cleanup incomplete]"),
        ):
            messages.append(line)
        elif debug and messages and re.fullmatch(r"(?:[A-Za-z_]+(?:Error|Exception)|"
                                              r"  [A-Za-z0-9_.<>-]+:\d+ in [A-Za-z0-9_<>.]+)", line):
            messages.append(line)
    await write_diagnostics_async(messages)
    return bool(messages)


def ssh_exit_confirmed(status, log):
    # OpenSSH also uses 255 when it did not receive an exit status.
    return status is not None and status >= 0 and (
        status != 255 or b"Received exit status from master 255" in log)


def session_open_refused(log):
    # OpenSSH reports this MUX_S_FAILURE before sending the remote command.
    # A broken pipe or missing reply does not establish that boundary.
    return (b"master session id:" not in log and b"Received exit status from master" not in log
            and any(re.search(rb"mux_client_request_session(?:\(\))?:.*"
                              rb"session request failed: Session open refused by peer\s*$", line)
                    for line in log.splitlines()))


def control_master_unavailable(log):
    # The owner disables direct fallback. These local connect and hello
    # failures happen before the mux client can request a remote session.
    if b"master session id:" in log or b"Received exit status from master" in log:
        return False
    return any(re.fullmatch(rb'(?:(?:.*muxclient(?:\(\))?:.*)?Control socket connect\(.+\): Connection refused'
                            rb'|.*muxclient(?:\(\))?:.*(?:master hello exchange failed|'
                            rb'Control socket ".+" does not exist))\s*', line)
               for line in log.splitlines())


async def call_command_ssh(argv, log_path, transfer, owner, *, terminal=False, on_wait_cancel=None):
    status = None
    interrupted = False

    def interrupt_terminal():
        nonlocal interrupted
        interrupted = True

    # Preserve SSH's own restore on ordinary exit, including suspend/resume.
    with terminal_settings(terminal, restore_if=lambda: interrupted or status is None or status < 0):
        for pause in (1, 2, None):
            log_path.unlink(missing_ok=True)
            status = None
            status = await call_with_upload(argv, transfer, on_interrupt=interrupt_terminal)
            log = log_tail(log_path) if status == 255 else b""
            refused = session_open_refused(log)
            if not refused or owner is None or pause is None or owner.returncode is not None:
                return status, log, refused
            try:
                await asyncio.sleep(pause)
            except (KeyboardInterrupt, asyncio.CancelledError):
                if on_wait_cancel:
                    await on_wait_cancel()
                raise
            if owner.returncode is not None:
                return status, log, refused


def upload_stream(endpoint, key, source, *, channels=None):
    # Unlike an SSH exec channel, each streamlocal forward is not counted
    # against MaxSessions. Keep data off the control channel and payload stdin.
    local_error = None

    def stream_error(detail):
        return f"could not stream {source.name} to task stdin: {detail}"

    def record(detail):
        if channels:
            channels.record_failure(detail)

    try:
        with socket.socket(socket.AF_UNIX) as link:
            link.connect(str(endpoint))
            with copy_channel(channels, lambda: link.shutdown(socket.SHUT_RDWR)):
                link.sendall(key.encode("ascii") + b"\n")
                try:
                    with link.makefile("wb") as stream:
                        send_input(stream, source, on_source_error=lambda exc: record(stream_error(exc)))
                except (OSError, ValueError) as exc:
                    local_error = exc
                    if not isinstance(exc, BrokenPipeError):
                        record(stream_error(exc))
                try:
                    link.shutdown(socket.SHUT_WR)
                except OSError:
                    pass
                reply = link.recv(1)
    except OSError as exc:
        error = f"could not open task stdin for {source.name}: {exc}"
        record(error)
        return error, False
    status = reply[0] if reply else None
    if status == 0 and local_error is None:
        return None, True
    if status == INPUT_CLOSED and (local_error is None or isinstance(local_error, BrokenPipeError)):
        return None, True
    notified = status in (0, COPY_FAILED, INPUT_CLOSED)
    detail = str(local_error) if local_error else ("stream interrupted" if notified else "connection lost")
    error = stream_error(detail)
    record(error)
    return error, notified


async def upload_tasks(ssh, target, jobdir, groups, endpoint=None, *, debug=False, channels=None,
                       executor=None):
    channel = [*ssh, "-T", "-o", "ProxyCommand=false", "-o", "ControlMaster=no", target]
    helper = copy_helper(debug)
    types = {key: source is not None for key, (_, source) in groups.items()}
    command = shlex.join(["python3", "-c", helper, "--broker", jobdir, json.dumps(types)])
    jobs = []

    async def report_failure(error):
        if channels:
            channels.record_failure(error)
        await write_diagnostic_async(outcome("Copy failed", error))
        if channels:
            channels.reported(error)

    # A service can wait on another input stream. Keep stream workers
    # independent from the archive pool and allow all admitted streams to run.
    streams = ThreadPoolExecutor(max_workers=max(1, sum(types.values())))
    try:
        with TemporaryFile() as diagnostic:
            async with copy_process(*channel, command, stdin=DEVNULL, stdout=PIPE,
                                    stderr=diagnostic) as broker:
                async def copy_job(key, entries, input_source):
                    notified = False
                    try:
                        if input_source is None:
                            sources, targets, modes = zip(*entries)
                            error, notified = await upload(ssh, target, f"{jobdir}/{key}/copy-result", sources,
                                                           targets, modes, debug=debug, executor=executor, channels=channels)
                        else:
                            error, notified = await asyncio.wrap_future(streams.submit(
                                upload_stream, endpoint, key, input_source, channels=channels))
                        if error:
                            # Ready services can receive stdin after the command starts.
                            await report_failure(error)
                        return error
                    except Exception:
                        if channels:
                            channels.record_failure()
                        raise
                    finally:
                        if not notified and broker.returncode is None:
                            # Dropping just the broker wakes remote copy waiters.
                            with suppress(ProcessLookupError):
                                broker.terminate()

                while line := await broker.stdout.readline():
                    key = line.rstrip(b"\n").decode("ascii", "replace")
                    if key in groups:
                        jobs.append(asyncio.create_task(copy_job(key, *groups.pop(key))))
                if await broker.wait():
                    diagnostic.seek(0)
                    error = copy_detail(diagnostic) or "task copy channel disconnected"
                    await report_failure(error)
                    return [error]
                return [error for error in await asyncio.gather(*jobs) if error]
    except OSError as exc:
        error = str(exc)
        await report_failure(error)
        return [error]
    finally:
        for job in jobs:
            job.cancel()
        await asyncio.gather(*jobs, return_exceptions=True)
        # Stream shutdown closes the socket. A stalled local read itself
        # cannot be interrupted, and must not delay foreground VM release.
        streams.shutdown(wait=False, cancel_futures=True)


def prepare_copies(config, specs, explicit):
    mounts = [Path(mount["target"]) for mount in (*config["mounts"].values(), *config.get("volumes", {}).values())]
    workdir = config["workdir"]
    cli_copies = copy_plan(specs, workdir, mounts, explicit=explicit)
    task_groups = {}
    targets = [Path(target) for _, target in cli_copies]
    for name, step in config.get("setup", {}).items():
        entries = step.pop("copies", ())
        group = []
        for local, target, mode in entries:
            if target == "-":
                source = Path(local)
                if source.is_symlink() or not source.is_file():
                    raise ValueError(f"setup.{name}.copy: stdin source must be a regular file: {local}")
                group.append((source.resolve(), "-", 0o600))
                step["input"] = True
                continue
            [(source, destination)] = copy_plan([], workdir, mounts, explicit=[(local, target)])
            dest = Path(destination)
            if Path(workdir).is_relative_to(dest):
                raise ValueError(f"setup.{name}.copy: destination cannot contain workdir: {destination}")
            if any(dest.is_relative_to(other) or other.is_relative_to(dest) for other in targets):
                raise ValueError(f"Overlapping --copy destination: {destination}")
            targets.append(dest)
            group.append((source, destination, mode))
        if group:
            task_groups[name] = group
    return cli_copies, task_groups


async def bootstrap_ssh(argv, data):
    # Stay in the caller's foreground process group so OpenSSH can still read
    # a password or key passphrase from /dev/tty. Own cancellation explicitly:
    # a signal may reach oncolab alone rather than the whole process group.
    loop = asyncio.get_running_loop()
    spawn = asyncio.create_task(loop.subprocess_exec(
        lambda: asyncio.subprocess.SubprocessStreamProtocol(limit=64 * 1024, loop=loop),
        *argv, stdin=PIPE, stdout=PIPE, stderr=PIPE,
    ))
    transport = exchange = None
    try:
        transport, protocol = await asyncio.shield(spawn)
        proc = asyncio.subprocess.Process(transport, protocol, loop)
        exchange = asyncio.create_task(proc.communicate(data))
        stdout, stderr = await asyncio.shield(exchange)
        return ProcessResult(argv, proc.returncode, stdout, stderr)
    except asyncio.CancelledError:
        # Shield the short spawn so even Ctrl+C during startup cannot leave
        # an unowned SSH process. OpenSSH's exit handler closes its proxy.
        transport = transport or (await spawn)[0]
        with suppress(ProcessLookupError):
            transport.terminate()
        try:
            if exchange is not None:
                await asyncio.wait_for(asyncio.shield(exchange), timeout=1)
        except asyncio.TimeoutError:
            # Helpers may keep either end of the exchange open after SSH
            # exits. Closing stdin normally tries to flush buffered writes.
            pipe = transport.get_pipe_transport(0)
            if pipe is not None and pipe.get_write_buffer_size():
                pipe.abort()
            with suppress(ProcessLookupError):
                transport.kill()
            transport.close()
            exchange.cancel()
            await asyncio.gather(exchange, return_exceptions=True)
            with suppress(asyncio.TimeoutError):
                await asyncio.wait_for(proc.wait(), timeout=.5)
        finally:
            transport.close()
        raise


def log_tail(path):
    try:
        with path.open("rb") as log:
            log.seek(max(0, path.stat().st_size - 16_384))
            return log.read(16_384)
    except OSError:
        return b""


async def read_setup_summary(path, labels, color, before_rows=None):
    while True:
        try:
            stream, peer = await asyncio.open_unix_connection(path, limit=ssh_pipeline.CONTROL_LIMIT)
            try:
                raw = await stream.readuntil(b"\n")
                rows = json.loads(raw)
                if not isinstance(rows, list) or any(
                    not isinstance(row, list) or len(row) != 4 or type(row[0]) is not int or row[0] not in (0, 2)
                    or not isinstance(row[1], str)
                    or any(type(n) not in (int, float) or not math.isfinite(n) for n in row[2:])
                    or row[2] > row[3] for row in rows
                ):
                    return
                try:
                    if before_rows is not None:
                        await before_rows()
                    await diagnostic_bytes_async(completed_rows(rows, labels, color))
                finally:
                    peer.write(b"1")
                    await peer.drain()
                return
            finally:
                peer.close()
                await peer.wait_closed()
        except asyncio.LimitOverrunError:
            return
        except (OSError, asyncio.IncompleteReadError, OverflowError, ValueError):
            await asyncio.sleep(.12)


async def wait_setup_listener(process):
    total = 0
    try:
        while line := await process.stdout.readline():
            if line == ssh_pipeline.SETUP_LISTENING:
                return True
            total += len(line)
            if total > 65536:
                break
    except ValueError:  # The subprocess stream's line limit was exceeded.
        pass
    return False


def pack_runner(source):
    # SSH forwards this source and the profile in one command argument.
    # Keep the static part small enough for Linux's per-argument limit.
    encoded = base64.b64encode(zlib.compress(source.encode("utf-8"))).decode("ascii")
    return f"import base64,zlib;exec(zlib.decompress(base64.b64decode({encoded!r})))"


def embedded_gate(protocol, render_source):
    return "\n".join((*render_source, inspect.getsource(diagnostics), inspect.getsource(processes), inspect.getsource(expand_profile_env), protocol,
                      "raise SystemExit(command_gate_main(progress))"))


async def reverse_port(ssh, target, port):
    argv = [*ssh, "-o", "ProxyCommand=false", "-O", "forward",
            "-R", f"127.0.0.1:0:127.0.0.1:{port}", target]
    try:
        async with asyncio.timeout(10):
            result = await bootstrap_ssh(argv, b"")
    except TimeoutError:
        raise SSHBootstrapError(255, b"Connection timed out") from None
    if result.returncode:
        stderr = result.stderr or b""
        refused = b"remote port forwarding failed" in stderr.lower()
        raise SSHBootstrapError(255, b"SSH reverse port forwarding failed.\n" + stderr,
                                retry=False if refused else None)
    value = result.stdout.strip()
    if not 1 <= len(value) <= 5 or not value.isdigit() or not 1 <= int(value) <= 65535:
        raise SSHBootstrapError(255, b"SSH reverse port forwarding returned an invalid port.", retry=False)
    return int(value)


async def run_session(name, config, rclone_ini, known_hosts, command, forward, terminal, color, attempted, *,
                copies=(), task_copies=None, store=None, debug=False, connect_label=CONNECTING, unclaimed=None, timings=False, finish_connect=None,
                volumes=None, transfers=None, on_remote_exit=None, check_interrupted=lambda: None):
    proxy, identity, public = ssh_options(name, store)
    target = "root@colab-runtime"
    drive_stage = "/dev/shm/oncolab-" + secrets.token_hex(12)
    render_source = tuple(inspect.getsource(item) for item in
                          (format_duration, display_label, SetupTimeline, completed_rows, completed_steps, setup_summary_socket, progress_async, progress))
    remote = "\n".join((f"_ONCOLAB_DEBUG = {debug!r}", *render_source, inspect.getsource(diagnostics), inspect.getsource(processes),
                        inspect.getsource(expand_profile_env), files("oncolab").joinpath("remote.py").read_text()))
    jobdir = drive_stage + "-job"
    result = jobdir + "/copy-result"
    labels = preparation_labels(config, bool(copies))
    config = dict(config)
    env = config.pop("env", {})
    command_env = config.pop("command_env", {})
    profile_command_env = config.pop("profile_command_env", {})
    has_env = bool(env or command_env or profile_command_env)
    ports = config.pop("ports", ())
    task_copies = task_copies or {}
    groups = {}
    config["setup"] = {name: dict(step) for name, step in config["setup"].items()}
    markers = {"copy-result": "", "copy-ok": "ok", "copy-failed": "failed"}
    sources, targets = zip(*copies) if copies else ((), ())
    if has_env or sources or task_copies:
        config["jobdir"] = jobdir
    if has_env:
        config["has_env"] = True
    if sources:
        config["copy_result"] = result
        config["copy_supplies_workdir"] = any(Path(config["workdir"]).is_relative_to(path) for path in targets)
    staging = {}
    if rclone_ini is not None:
        staging[drive_stage] = {"rclone.conf": rclone_ini}
    if has_env or sources or task_copies:
        staging[jobdir] = {"env.json": json.dumps([env, command_env, profile_command_env])} if has_env else {}
    if sources:
        staging[jobdir].update(markers)
    for number, (task, entries) in enumerate(task_copies.items()):
        key = f"task-{number}"
        copies_in_task = [entry for entry in entries if entry[1] != "-"]
        if copies_in_task:
            directory = f"{jobdir}/{key}"
            staging[directory] = markers
            config["setup"][task]["copy_result"] = f"{directory}/copy-result"
            groups[key] = (copies_in_task, None)
        source = next((source for source, destination, _ in entries if destination == "-"), None)
        config["setup"][task].pop("input", None)
        if source is not None:
            key += "-input"
            directory = f"{jobdir}/{key}"
            staging[directory] = {**markers, "copy-short": "short"}
            config["setup"][task]["stdin_result"] = f"{directory}/copy-result"
            groups[key] = ((), source)
    # The bootstrap channel must never read the command's stdin.
    tty = "-t" if sys.stdin.isatty() and sys.stdout.isatty() else "-T"
    live_payload = terminal and tty == "-t"
    timings = timings and sys.stderr is not None
    summary_path = drive_stage + "-summary.sock" if timings else None
    if summary_path:
        config["summary_path"] = summary_path
    config.update(debug=debug, timings=timings, progress_labels=labels)
    parallel = os.environ.get("ONCOLAB_PARALLEL_SETUP", "1") == "1"
    python = ["uv", "run", "--no-project", "python3", "-c"]
    if parallel:
        control = drive_stage + "-gate/control.sock"
        protocol = files("oncolab").joinpath("ssh_pipeline.py").read_text()
        remote = protocol + "\n" + remote
        gate_code = pack_runner(embedded_gate(protocol, render_source))
        command_plan = {key: config[key] for key in ("progress_labels", "timings", "summary_path") if key in config}
        command_plan.update(pipeline_role="command")
        config.update(pipeline_role="setup", pipeline_control=control, pipeline_terminal=live_payload,
                      pipeline_dirs={path: {name: value for name, value in entries.items()
                                           if name not in ("env.json", "rclone.conf")}
                                     for path, entries in staging.items()})
        # The setup channel is detached; mirror the TERM that OpenSSH sends
        # on the command's PTY without overriding a profile value.
        setup_env = {"TERM": os.environ.get("TERM", "dumb"), **env} if tty == "-t" else env
        staged_input = ssh_pipeline.packet(setup_env, command_env, profile_command_env)
        if rclone_ini is not None:
            data = rclone_ini.encode() if isinstance(rclone_ini, str) else rclone_ini
            staged_input += (json.dumps(base64.b64encode(data).decode()) + "\n").encode()
    else:
        encoded_staging = {
            directory: {name: base64.b64encode(value.encode() if isinstance(value, str) else value).decode("ascii")
                        for name, value in entries.items()}
            for directory, entries in staging.items()
        }
        if unclaimed:
            # A previous attempt can lose its acknowledgement after writing
            # credentials. Scrub only the old unclaimed paths.
            staged_input = json.dumps([sorted(unclaimed), encoded_staging]).encode()
        else:
            staged_input = json.dumps(encoded_staging).encode() if staging else b""
    remote = pack_runner(remote)
    trust = (["-o", "StrictHostKeyChecking=yes", "-o", f"UserKnownHostsFile={known_hosts}"]
             if known_hosts else ["-o", "StrictHostKeyChecking=no", "-o", f"UserKnownHostsFile={os.devnull}"])
    async with AsyncExitStack() as resources:
        tmp = resources.enter_context(TemporaryDirectory(prefix="oc-", dir="/tmp"))
        owner_errors = resources.enter_context(TemporaryFile()) if parallel else None
        ssh = ["ssh", "-F", os.devnull, "-S", f"{tmp}/ssh", "-o", "LogLevel=ERROR", "-A" if forward else "-a"]
        # ControlPersist can hide ProxyCommand stderr before SSH exits,
        # including Colab's definitive authentication diagnostics.
        proxy_log = Path(tmp) / "proxy-ssh.log"
        proxy_log.touch(mode=0o600)
        proxy_command = f"{shlex.join(proxy)} 2> {shlex.quote(str(proxy_log))}"
        connect_options = [*identity, "-M", "-T", "-o", "ControlPersist=60",
                           "-o", "ConnectTimeout=30", "-o", "ConnectionAttempts=1",
                           "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3",
                           "-o", "ProxyCommand=" + proxy_command.replace("%", "%%"), *trust]
        endpoint = f"{tmp}/stdin.sock" if any(source is not None for _, source in groups.values()) else None
        if ports or endpoint:
            connect_options.extend(("-o", "ExitOnForwardFailure=yes"))
        if endpoint:
            connect_options.extend(("-L", f"{endpoint}:{jobdir}/stdin.sock"))
        summary_reader = None
        local_summary = f"{tmp}/summary.sock" if summary_path else None
        if local_summary:
            connect_options.extend(("-L", f"{local_summary}:{summary_path}"))
        for local, remote_port in ports:
            connect_options.extend(("-L", f"127.0.0.1:{local}:127.0.0.1:{remote_port}"))
        terminal_connect = False
        if terminal and public:
            advertised = public.read_bytes().split()[:2]
            try:
                async with asyncio.timeout(2):
                    keys = (await bootstrap_ssh(["ssh-add", "-L"], b"")).stdout.splitlines()
                terminal_connect = bool(advertised) and any(key.split()[:2] == advertised for key in keys)
            except (OSError, TimeoutError):
                pass  # Let the native SSH prompt handle unavailable agent keys.
            private = public.with_suffix("")
            if not terminal_connect and private.is_file():
                try:
                    async with asyncio.timeout(2):
                        key = await bootstrap_ssh(["ssh-keygen", "-y", "-P", "", "-f", str(private)], b"")
                    terminal_connect = key.returncode == 0
                except (OSError, TimeoutError):
                    pass
        if terminal_connect:
            connect_options.extend(("-o", "BatchMode=yes"))
        pending = [f"{directory}/{file}" for directory, file in
                   ((drive_stage, "rclone.conf"), (jobdir, "env.json")) if file in staging.get(directory, {})]
        if parallel:
            pending = []  # The setup owner directly claims its staged files.
        owner = None
        owner_transport = None
        remote_exit = False

        channels = CopyChannels() if sources or groups else None
        transfer = task_upload = None
        normal_release = False

        async def close_master():
            try:
                if pending:
                    # The runner claims these names by rename; never remove active files.
                    command = shlex.join(["rm", "-f", "--", *pending])
                    status = await ssh_cleanup([*ssh, "-T", "-o", "ProxyCommand=false", "-o",
                                                "ControlMaster=no", target, command], timeout=5)
                    if status and unclaimed is not None:
                        unclaimed.update(pending)
            finally:
                await ssh_cleanup([*ssh, "-O", "exit", target])

        async def reap_owner():
            if owner is None:
                return
            try:
                # Give the child watcher first chance to reap after mux
                # shutdown; closing a live transport can reap it out of band.
                await asyncio.wait_for(owner.communicate(), timeout=.1 if remote_exit else 5)
            except TimeoutError:
                with suppress(ProcessLookupError):
                    owner.kill()
                with suppress(TimeoutError):
                    await asyncio.wait_for(owner.wait(), timeout=1)
            finally:
                owner_transport.close()

        async def close_owner():
            await finish_ssh_cleanup(reap_owner())

        resources.push_async_callback(close_owner)
        resources.push_async_callback(lambda: finish_ssh_cleanup(close_master()))

        def stop_transfers():
            if volumes:
                volumes.close_mount_admission()
            if channels:
                channels.cancel()

        stage = shlex.join(["python3", "-c", STAGE]) if staged_input else "true"

        async def connect():
            # Authenticate without dispatching a runner in parallel mode.
            # A failed connection is then safe to retry on the same VM.
            if parallel:
                return await bootstrap_ssh([*ssh, *connect_options, "-N", "-f", target], b"")
            return await bootstrap_ssh([*ssh, *connect_options, target, stage], staged_input)

        owner_log = Path(tmp) / "owner-ssh.log"

        def dispatch():
            check_interrupted()
            # A signal can interrupt either subprocess launch or cleanup.
            # Preserve possibly dirty local caches before remote work starts.
            if volumes:
                volumes.dispatched = True
            attempted.set()

        def refuse_dispatch():
            attempted.clear()
            if volumes:
                volumes.dispatched = False

        async def start_owner():
            nonlocal owner, owner_transport
            # The first exec publishes its socket; setup can then overlap the
            # config transfer and the second exec as before.
            dispatch()
            owner_code = shlex.join([*python, remote, drive_stage, str(int(color)), json.dumps(config)])
            try:
                loop = asyncio.get_running_loop()
                owner_transport, protocol = await loop.subprocess_exec(
                    lambda: asyncio.subprocess.SubprocessStreamProtocol(limit=64 * 1024, loop=loop),
                    *ssh, "-E", str(owner_log), "-T", "-o", "ProxyCommand=false",
                    "-o", "ControlMaster=no", "-o", "IgnoreUnknown=LogVerbose",
                    "-o", "LogVerbose=*:mux_client_request_session():*,*:muxclient():*", target, owner_code,
                    stdin=PIPE, stdout=PIPE, stderr=owner_errors,
                )
            except OSError:
                refuse_dispatch()
                raise
            owner = asyncio.subprocess.Process(owner_transport, protocol, loop)
            owner.stdin.write(staged_input)
            owner.stdin.close()
            try:
                async with asyncio.timeout(45):
                    return await wait_setup_listener(owner)
            except TimeoutError:
                return False

        async def connect_and_prepare():
            connected = await connect()
            check_interrupted()
            if connected.returncode:
                return connected, False
            if volumes:
                config["setup"] = await volumes.setup(
                    lambda port: reverse_port(ssh, target, port), config["setup"], drive_stage + "-volumes",
                    conditional="setup_roots" in config,
                )
            return connected, await start_owner() if parallel and terminal_connect else True

        try:
            connect_started = monotonic()
            with without_echo(terminal_connect):
                connected, ready = await run_step(connect_label, connect_and_prepare, terminal_connect, color,
                                            labels=labels, started_at=connect_started)
            check_interrupted()
            if connected.returncode:
                if connected.returncode in (-SIGINT, 130):
                    raise KeyboardInterrupt
                diagnostic = (connected.stderr or b"") + b"\n" + log_tail(proxy_log)
                failure = SSHBootstrapError(connected.returncode, diagnostic)
                if failure.rejected:
                    pending.clear()
                raise failure
            with suppress(OSError):
                proxy_log.unlink(missing_ok=True)
            if unclaimed is not None and not parallel:
                unclaimed.clear()
            if parallel:
                if not terminal_connect:
                    # Native prompts own the terminal during authentication.
                    # Once they are done, continue the same SSH phase.
                    ready = await run_step(connect_label, start_owner, live_payload, color,
                                     labels=labels, started_at=connect_started)
                check_interrupted()
                if not ready:
                    try:
                        status = await asyncio.wait_for(owner.wait(), timeout=1)
                    except TimeoutError:
                        status = None
                    log = log_tail(owner_log)
                    if session_open_refused(log) or (status == 255 and control_master_unavailable(log)):
                        refuse_dispatch()
                        raise SSHBootstrapError(status or 255, log)
                    remote_exit = ssh_exit_confirmed(status, log)
                    if on_remote_exit is not None and remote_exit:
                        on_remote_exit()
                    status = status or 255
                    if finish_connect is not None:
                        await finish_connect(False)
                    if not await show_owner_errors(owner_errors, debug):
                        owner_errors.seek(0)
                        startup = owner_errors.read(16_384).decode(errors="replace")
                        if status == 127 and re.search(r"(?m)^(?:[^\n]*: )?uv: (?:command )?not found\s*$",
                                                       startup):
                            refuse_dispatch()
                            await write_diagnostic_async(outcome("Setup could not start",
                                                     "uv is not available on the Colab VM.", color=color))
                            return 127
                        await show_ssh_error(log, debug, status=status)
                    return status
            # Once independent file transfers can have published, a
            # refused command channel is not evidence the launch is safe to retry.
            serial_retry = not parallel and not sources and not groups
            if not serial_retry and finish_connect is not None:
                await finish_connect(True)
            connected_at = monotonic()

            async def serial_connected():
                if serial_retry and finish_connect is not None:
                    await finish_connect(True, connected_at)

            handoff = live_payload and await show_remote_handoff(color)
            if local_summary:
                summary_reader = asyncio.create_task(read_setup_summary(local_summary, labels, color, serial_connected))
            if parallel:
                if handoff:
                    command_plan["terminal_handoff"] = STARTING_RUNNER
                payload = shlex.join([*python, gate_code, control, str(int(color)), json.dumps(command_plan),
                                      *config["entrypoint"], *command])
            else:
                if handoff:
                    config["terminal_handoff"] = STARTING_RUNNER
                payload = shlex.join([*python, remote, drive_stage, str(int(color)), json.dumps(config), *command])
            # No replay after dispatch becomes possible: a lost mux response
            # does not establish whether the remote runner launched.
            dispatch()
            transfer = asyncio.create_task(upload(
                ssh, target, result, sources, targets, debug=debug, executor=transfers,
                channels=channels)) if sources else None
            task_upload = asyncio.create_task(
                upload_tasks(ssh, target, jobdir, groups, endpoint, debug=debug,
                             channels=channels, executor=transfers)) if groups else None
            # Keep native SSH errors separate from the command's stderr.
            # Mux and payload failures can both return 255; only a captured
            # SSH error is evidence for reporting a connection failure.
            ssh_log = Path(tmp) / "payload-ssh.log"
            # Force only mux-status logging. Globally raising LogLevel
            # would make OpenSSH print its TTY close footer to the user.
            mux_status_logging = ["-o", "IgnoreUnknown=LogVerbose",
                                  "-o", "LogVerbose=*:mux_client_request_session():*,*:muxclient():*"]
            argv = [*ssh, *mux_status_logging, "-E", str(ssh_log), "-o", "ProxyCommand=false",
                    "-o", "ControlMaster=no", tty, target, payload]
            status, ssh_error, refused = await call_command_ssh(
                argv, ssh_log, transfer, owner, terminal=tty == "-t",
                on_wait_cancel=erase_remote_handoff if handoff else None,
            )
            if serial_retry and status == 255 and (refused or control_master_unavailable(ssh_error)):
                if handoff:
                    await erase_remote_handoff()
                refuse_dispatch()
                raise SSHBootstrapError(status, ssh_error)
            await serial_connected()
            if handoff and refused:
                await erase_remote_handoff()
            if status == 255 and (error := ssh_transport_error(ssh_error)):
                await show_ssh_error(error, debug)
            remote_exit = not refused and ssh_exit_confirmed(status, ssh_error)
            if owner is not None and refused:
                # A rejected payload can't join the gate. Let the owner
                # time out and clean up before closing its transport.
                with suppress(TimeoutError):
                    await asyncio.wait_for(owner.wait(), timeout=25)
            if owner is not None and status:
                # The runner can fail before the display channel connects.
                # Never replay raw first-channel ProxyCommand diagnostics.
                await show_owner_errors(owner_errors, debug)
            wait_for_copies = status == 0
            if wait_for_copies:
                pending.clear()
            elif any(future is not None and not future.done() for future in (transfer, task_upload)):
                stop_transfers()
            local_failure = False
            if transfer and (wait_for_copies or transfer.done()):
                error, _ = await transfer
                if error:
                    channels.record_failure(error)
                    local_failure = True
                    status = status or 1
            if task_upload and (wait_for_copies or task_upload.done()):
                try:
                    transfer_errors = await asyncio.wait_for(task_upload, timeout=3)
                except TimeoutError:
                    # Local filesystem I/O may outlive a cancelled SSH copy.
                    stop_transfers()
                    await write_diagnostic_async(outcome("Copy failed", "A local transfer did not finish.", color=color))
                    return status or 125
                if transfer_errors:
                    local_failure = True
                    status = status or 1
            if volumes and attempted.is_set() and volumes.has_unflushed_writes:
                local_failure = True
                status = status or 125
            # A native exit status does not make a failed local transfer
            # an orderly launch. Recover this VM before joining host I/O.
            normal_release = remote_exit and not local_failure
            return status
        finally:
            if summary_reader is not None:
                summary_reader.cancel()
                with suppress(asyncio.CancelledError):
                    await summary_reader
            if volumes:
                volumes.close_mount_admission()
            if channels:
                channels.cancel()
            pending_copies = [job for job in (transfer, task_upload) if job is not None]
            for job in pending_copies:
                job.cancel()
            await asyncio.gather(*pending_copies, return_exceptions=True)
            if channels and (errors := channels.pending_diagnostics()):
                messages = [outcome("Copy failed", error, color=color) for error in errors]
                if len(messages) == 1:
                    await write_diagnostic_async(messages[0])
                else:
                    await write_diagnostics_async(messages)
            if normal_release and on_remote_exit is not None and not (channels and channels.failed):
                on_remote_exit()


def ssh_transport_error(log):
    # OpenSSH uses 255 for a missing exit packet as well as a valid 255
    # in an exit packet. Ignore progress/debug chatter on valid exits.
    if b"Received exit status from master" in log:
        return b""
    if control_master_unavailable(log):
        return log  # Mux connection diagnostics can be prefixed with "debug".
    lost = b"Control master terminated unexpectedly"
    if lost in log:
        return lost
    errors = (b"mux_client_request_session:", b"mux_client_request_session():",
              b"mux_client_read_packet:", b"Connection closed",
              b"Connection timed out", b"Connection refused", b"Permission denied", b"proxy dialer failed")
    return b"\n".join(line for line in log.splitlines()
                      if not line.startswith(b"debug") and any(marker in line for marker in errors))


def ssh_failure_reason(text):
    permanent = (
        ("no SSH public key found", "No SSH public key was found; create one with ssh-keygen -t ed25519."),
        ("[colab] failed to derive public key", "Colab could not read the SSH public key; check your SSH key."),
        ("[colab] ssh-keygen produced no key for ", "Colab could not read the SSH public key; check your SSH key."),
        ("[colab] Server rejected request: missing pubkey header", "Colab did not receive an SSH public key."),
        ("[colab] Server rejected pubkey: unsupported key type", "Colab rejected your SSH key type; use Ed25519 or ECDSA."),
        ("[colab] Server rejected pubkey:", "Colab rejected your public key; check your SSH key."),
        ("[colab] Server rejected pubkey (HTTP 400)", "Colab rejected your public key; check your SSH key."),
        ("[colab] Authentication failed (HTTP 401)", "Colab rejected the connection credentials for this VM."),
        ("To authorize colab-cli, visit this URL in any browser:", "Sign in to Colab with 'colab sessions' and try again."),
        ("No valid default credentials found.", "Sign in to Colab with 'colab sessions' and try again."),
        ("[colab] Forbidden (HTTP 403)", "Colab did not authorize SSH access to this VM."),
        ("[colab] Endpoint not found (HTTP 404)", "This Colab runtime does not expose an SSH endpoint."),
        ("[colab] Error: No active sessions found.", "Colab no longer has an active session for this VM."),
        ("Host key verification failed", "SSH host key verification failed; check the trusted host key."),
        ("REMOTE HOST IDENTIFICATION HAS CHANGED", "SSH host key changed; verify it before reconnecting."),
        ("Port forwarding is disabled to avoid man-in-the-middle attacks",
         "SSH host key checks disabled port forwarding; verify the trusted host key."),
        ("Address already in use", "A local port is already in use; choose a different port with -p."),
        ("Could not request local forwarding", "SSH could not set up local port forwarding."),
        ("Bad configuration option:", "OpenSSH rejected a local connection option."),
        ("Too many authentication failures", "SSH permission denied; check your SSH key."),
    )
    for marker, message in permanent:
        if marker in text:
            return message, True
    if re.search(r"(?m)^\[colab\] --identity [^\n]+: file not found\.", text):
        return "Colab could not find the configured SSH key.", True
    if re.search(r"(?mi)^Unable to negotiate with [^\n]*: no matching (?:host key type|key exchange method|cipher|MAC) found", text):
        return "OpenSSH and the VM could not agree on an SSH algorithm.", True
    if re.search(r"(?mi)^\[colab\] session '[^'\n]+' not found\.", text):
        return "Colab no longer has an active session for this VM.", True
    # A ProxyCommand may itself report a generic permission error; only
    # recognize a positive OpenSSH authentication rejection here.
    if re.search(r"(?m)^(?:[^\s]+: )?Permission denied(?:[.!]?$| \(|, please try again)", text):
        return "SSH permission denied; check your SSH key.", True
    if control_master_unavailable(text.encode()):
        return "SSH lost its control connection before opening the command channel.", False
    transient = (
        ("Already-active SSH session", "Colab already has an active SSH connection to this VM."),
        ("SSH session limit reached", "This VM has reached the Colab SSH session limit."),
        ("Bad gateway (HTTP 502)", "Colab could not reach the VM's SSH server."),
        ("Connection timed out", "SSH connection timed out."),
        ("SSH reverse port forwarding failed.", "SSH could not open a reverse port."),
        ("SSH reverse port forwarding returned an invalid port.", "OpenSSH did not report a valid reverse port."),
        ("Connection refused", "SSH connection was refused."),
        ("Connection reset", "The SSH connection was reset."),
        ("Connection closed", "The SSH connection closed."),
        ("Session open refused by peer", "The VM refused to open the SSH command channel."),
        ("mux_client_request_session:", "The SSH session could not be opened."),
        ("mux_client_request_session():", "The SSH session could not be opened."),
        ("mux_client_read_packet:", "The SSH connection closed."),
        ("Control master terminated unexpectedly", "The SSH connection closed before reporting an exit status."),
    )
    return next((message for marker, message in transient if marker in text), None), False


def staging_error(text):
    return re.search(r"^oncolab-stage: ([A-Za-z]+)$", text, re.MULTILINE)


class SSHBootstrapError(Exception):
    def __init__(self, status, stderr, *, retry=None):
        self.status = status
        self.stderr = stderr
        text = (stderr or b"").decode(errors="replace")
        self.reason, self.rejected = ssh_failure_reason(text)
        # Non-255 positive exits report a remote stage failure. A generic
        # 255 gives no such evidence; reconnect to the same allocated VM.
        self.retry = ((status == 255 or status < 0) and not self.rejected and not staging_error(text)
                      if retry is None else retry)


async def show_ssh_error(stderr, debug, *, status=255):
    text = (stderr or b"").decode(errors="replace")
    # Never replay free-form ProxyCommand output. OpenSSH diagnostics and
    # the staging protocol can be reported without exposing URLs or tokens.
    stage = staging_error(text)
    if stage or 0 < status < 255:
        message = ("Could not stage setup files on the Colab VM." if stage
                   else f"The SSH bootstrap command on the Colab VM exited with status {status}.")
        await write_diagnostic_async(outcome("Setup could not start", message))
        if debug and stage:
            await write_diagnostic_async(f"oncolab: staging exception: {stage[1]}")
        return
    hint, _ = ssh_failure_reason(text)
    message = hint or "OpenSSH could not complete the session."
    await write_diagnostic_async(outcome("SSH connection failed", message))
    if debug:
        # Standard Python frame locations are useful without dumping source,
        # rich traceback locals, or a remote request's headers.
        await write_diagnostics_async(safe_subprocess_details(text))


def debug_details(exc):
    from traceback import extract_tb
    return [type(exc).__name__, *(
        f"  {Path(frame.filename).name}:{frame.lineno} in {frame.name}"
        for frame in extract_tb(exc.__traceback__)
    )]


def main():
    args = None
    try:
        parser, args, command = parse_args()
        return command_line(parser, args, command)
    except KeyboardInterrupt:
        write_diagnostic(cancel_footer(False, not os.environ.get("NO_COLOR")))
        return 130
    except Exception as exc:
        # Includes failures that occur before an allocation can exist.
        write_diagnostic(outcome("oncolab failed", "Unexpected internal error. Use --debug for details."))
        if args is not None and args.debug:
            write_diagnostics(debug_details(exc))
        return 1


def parse_args():
    parser = argparse.ArgumentParser(description="Run a terminal command on a fresh Google Colab VM.")
    parser.add_argument("--version", action="version", version=f"oncolab {version('oncolab')}")
    parser.add_argument("--copy", action="append", default=[], metavar="LOCAL[:REMOTE]",
                        help="Copy a file or directory to the VM before running; repeatable")
    parser.add_argument("--copy-to", action="append", nargs=2, default=[], metavar=("LOCAL", "REMOTE"),
                        help="Copy using separate literal paths; repeatable")
    parser.add_argument("--mount", action="append", default=[], metavar="source=REMOTE:PATH,target=PATH[,readonly]",
                        help="Mount an rclone remote path; read/write by default, add ,readonly for read-only; repeatable")
    parser.add_argument("-v", "--volume", action="append", default=[], metavar="LOCAL:TARGET[:ro|rw]",
                        help="Mount a local directory over SSH; read/write by default; repeatable")
    parser.add_argument("-p", "--publish", action="append", default=[], metavar="LOCAL_PORT:REMOTE_PORT",
                        help="Forward a local loopback TCP port to the VM; repeatable")
    parser.add_argument("-e", "--env", action="append", default=[], metavar="NAME[=VALUE]",
                        help="Set a value or forward a named local variable; repeatable")
    parser.add_argument("--config", type=Path, help="Use an explicit local TOML configuration")
    parser.add_argument("--profile", action="append", default=[], metavar="NAME",
                        help="Select one named launch profile from the configuration")
    parser.add_argument("--needs", action="append", default=[], metavar="JOBS",
                        help="Add comma-separated setup jobs or glob patterns to the command's setup")
    hardware = parser.add_mutually_exclusive_group()
    hardware.add_argument("--gpu", metavar="MODEL",
                          help="Request a GPU: T4, L4, G4, A100, H100 (subject to availability)")
    hardware.add_argument("--tpu", metavar="MODEL",
                          help="Request a TPU: V5E1, V6E1 (subject to availability)")
    parser.add_argument("--attempts", type=int, metavar="N",
                        help="Attempts per VM allocation and SSH connection (default 4; 0 until cancelled)")
    parser.add_argument("--timings", action="store_true", help="Show preparation timings and the steps that delayed launch")
    parser.add_argument("--debug", action="store_true", help="Show internal diagnostic details")
    parser.add_argument("--high-mem", action="store_true", help="Request a high-memory VM")
    parser.add_argument("-A", "--forward-agent", action="store_true", help="Forward the local SSH agent")
    parser.add_argument("command", nargs=argparse.REMAINDER, metavar="COMMAND")
    args = parser.parse_args()
    if len(args.profile) > 1:
        parser.error("--profile may only be specified once")
    def retry_setting(name, parse, fallback, minimum, maximum):
        try:
            value = parse(os.environ.get(name) or fallback)
            if not minimum <= value <= maximum:
                raise ValueError
            return value
        except ValueError:
            parser.error(f"{name} must be between {minimum} and {maximum}")

    if args.attempts is None:
        args.attempts = 1 + retry_setting("COLAB_CLI_ASSIGN_RETRIES", lambda x: max(0, int(x)), "3", 0, 10_000)
    args.request_timeout = retry_setting("COLAB_CLI_REQUEST_TIMEOUT", float, "120", .1, 3600)
    args.retry_backoff = retry_setting("COLAB_CLI_RETRY_BACKOFF", lambda x: max(float(x), 0), "1", 0, 120)
    if args.attempts < 0:
        parser.error("--attempts must be nonnegative")
    for option, models in (("gpu", ("T4", "L4", "G4", "A100", "H100")), ("tpu", ("V5E1", "V6E1"))):
        if value := getattr(args, option):
            if value.upper() not in models:
                parser.error(f"--{option} must be one of {', '.join(models)}")
            setattr(args, option, value.upper())
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command:
        parser.error("a command is required")
    return parser, args, command


def command_line(parser, args, command):
    try:
        config, rclone_path, known_hosts = plan(
            args.config, cli_mounts=args.mount, cli_ports=args.publish, cli_volumes=args.volume,
            profile=args.profile[0] if args.profile else None, cli_needs=args.needs)
        config["command_env"] = parse_env(args.env)
        if profile_command_env := config.get("profile_command_env"):
            for name in config["command_env"]:
                profile_command_env.pop(name, None)
        copies, task_groups = prepare_copies(config, args.copy, args.copy_to)
        ini = read_rclone_config(rclone_path) if rclone_path is not None else None
    except (ValueError, OSError) as exc:
        parser.error(str(exc))
    color = not os.environ.get("NO_COLOR")
    terminal = sys.stdout.isatty() and os.environ.get("TERM", "dumb") != "dumb"
    return execute(args, command, config, ini, known_hosts, copies, task_groups,
                   terminal, color, None, volumes=config.pop("volumes", {}))


async def retry_ssh(name, args, config, ini, known_hosts, command, copies, task_groups, terminal, color, store, attempted,
              *, volumes=None, transfers=None, on_remote_exit=None, check_interrupted=lambda: None):
    labels = preparation_labels(config, bool(copies))
    unclaimed = set()
    connection = AllocationLabel()
    wait = AllocationLabel()
    number = 0
    started = monotonic()
    settled = False

    async def finish_connect(ok, ended=None):
        nonlocal settled
        if args.timings and not settled:
            settled = True
            await diagnostic_bytes_async(completed_rows(
                [(0, CONNECTING, started, monotonic() if ended is None else ended)], labels, color, failed=not ok))

    try:
        while True:
            check_interrupted()
            number += 1
            count = f"{number}/{args.attempts}" if args.attempts else str(number)
            prefix = f"SSH · attempt {count}"
            connection.state = (CONNECTING, "", None, prefix)
            try:
                return await run_session(name, config, ini, known_hosts, command,
                                   args.forward_agent, terminal, color, attempted, copies=copies,
                                   store=store, debug=args.debug, task_copies=task_groups,
                                   connect_label=connection, unclaimed=unclaimed, timings=args.timings, finish_connect=finish_connect,
                                   **({"volumes": volumes} if volumes else {}),
                                   **({"transfers": transfers} if transfers is not None else {}),
                                   on_remote_exit=on_remote_exit, check_interrupted=check_interrupted)
            except SSHBootstrapError as exc:
                if attempted.is_set():
                    raise
                if not exc.retry or (args.attempts and number >= args.attempts):
                    await finish_connect(False)
                    await show_ssh_error(exc.stderr, args.debug, status=exc.status)
                    return exc.status
                delay = min(120, args.retry_backoff * 2 ** min(number - 1, 16))
                if delay:
                    reason = exc.reason or "OpenSSH could not complete the session."
                    wait.state = (WAITING, reason, monotonic() + delay, prefix)

                    async def backoff():
                        await asyncio.sleep(delay)

                    with without_echo(terminal):
                        await run_step(wait, backoff, terminal, color, labels=labels)
    finally:
        await finish_connect(False)


def execute(args, command, config, ini, known_hosts, copies, task_groups, terminal, color, store, *,
            volumes=None):
    return asyncio.run(execute_async(args, command, config, ini, known_hosts, copies, task_groups,
                                     terminal, color, store, volumes=volumes))


async def finish_local_cleanup(vm, close):
    # Blocking local file/volume scopes may outlive a cancelled SSH command.
    # Keep the asyncio launcher free to stop the VM without waiting for them.
    cleanup = asyncio.create_task(close())
    try:
        vm.check_interrupted()
        await asyncio.shield(cleanup)
    except asyncio.CancelledError:
        try:
            await vm.release(failed=True)
        finally:
            await cleanup
        raise


async def execute_async(args, command, config, ini, known_hosts, copies, task_groups, terminal, color, store, *,
                        volumes=None):
    directory = TemporaryDirectory(prefix="oncolab-session-") if store is None else None
    if directory is not None:
        store = Path(directory.name) / "sessions.json"
    vm = VMSession(store, color, debug=args.debug)
    attempted = Event()
    status = 1
    launcher_failed = False
    async with vm:
        local = AsyncExitStack()
        if directory is not None:
            local.push_async_callback(asyncio.to_thread, directory.cleanup)
        try:
            if volumes:
                try:
                    volumes = await local.enter_async_context(LocalVolumes(volumes, color))
                except OSError as exc:
                    vm.check_interrupted()
                    await write_diagnostic_async(outcome("Local volume setup failed", str(exc), color=color))
                    return 1
            pool = ThreadPoolExecutor(3)
            transfers = pool.__enter__()
            local.push_async_callback(asyncio.to_thread, pool.__exit__, None, None, None)
            try:
                vm.check_interrupted()
                name, status = await allocate(args, terminal, color, store, preparation_labels(config, bool(copies)))
                if name:
                    vm.check_interrupted()
                    vm.capture()
                    status = await retry_ssh(name, args, config, ini, known_hosts, command, copies,
                                       task_groups, terminal, color, store, attempted, transfers=transfers, on_remote_exit=vm.finish,
                                       check_interrupted=vm.check_interrupted,
                                       **({"volumes": volumes} if volumes else {}))
                    if attempted.is_set() and status < 0:
                        await write_diagnostic_async(outcome("SSH outcome unconfirmed",
                                                 "The remote command may have run; it was not retried.", color=color))
            except (AllocationError, OSError) as exc:
                launcher_failed = True
                await write_diagnostic_async(outcome("Could not start session", str(exc), color=color))
                status = 1
            except Exception as exc:
                launcher_failed = True
                await write_diagnostic_async(outcome("oncolab failed", "Unexpected internal error. Use --debug for details.", color=color))
                if args.debug:
                    await write_diagnostics_async(debug_details(exc))
                status = 1
        except (KeyboardInterrupt, asyncio.CancelledError):
            launcher_failed = True
            await write_diagnostic_async(cancel_footer(False, color))
            status = 130
        finally:
            # Do not let a local file read keep a failed VM running, and
            # keep the root task responsive to signals while joining.
            try:
                await vm.release(failed=launcher_failed)
            finally:
                try:
                    await finish_local_cleanup(vm, local.aclose)
                except asyncio.CancelledError:
                    if status != 130:
                        await write_diagnostic_async(cancel_footer(False, color))
                    status = 130
    if vm.termination_signal is not None:
        return 128 + vm.termination_signal
    if vm.unconfirmed:
        status = status or 125
    return status if status >= 0 else 128 - status
