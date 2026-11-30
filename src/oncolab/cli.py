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
import subprocess as sp
import sys
import termios
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext, suppress
from enum import Enum, auto
from importlib.metadata import version
from importlib.resources import files
from pathlib import Path
from select import POLLHUP, POLLIN, POLLOUT, poll
from signal import SIGHUP, SIGINT, SIGKILL, SIGTERM, SIG_IGN, getsignal, signal
from tempfile import TemporaryDirectory, TemporaryFile
from threading import Event, Lock, Thread
from time import monotonic, sleep

from . import diagnostics, ssh_pipeline
from .allocation import AllocationError, AllocationLabel, Cancellation, colab_python, run_allocator, write_diagnostic
from .config import plan, read_rclone_config
from .copy import ARCHIVE_WORKERS, COPY_FAILED, INPUT_CLOSED, copy_plan, send_archive, send_input
from .diagnostics import outcome, safe_subprocess_details
from .duration import format_duration
from .env import expand_profile_env, parse_env
from .volumes import LocalVolumes, RECOVERY_SECONDS
from .progress import (
    ALLOCATING, CONNECTING, STARTING_RUNNER, WAITING, SetupTimeline, completed_steps, display_label, preparation_labels,
    progress, run_step, setup_summary_socket,
)


# Grace for remote teardown other than local volume hooks.
CANCEL_CLEANUP_SECONDS = 120


@contextmanager
def without_echo(enabled):
    if not (enabled and sys.stdin.isatty()):
        yield False
        return
    fd = sys.stdin.fileno()
    original = termios.tcgetattr(fd)
    quiet = original.copy()
    quiet[3] &= ~(termios.ECHO | termios.ECHONL)
    termios.tcsetattr(fd, termios.TCSANOW, quiet)
    try:
        yield bool(original[3] & termios.ECHO)
    finally:
        termios.tcsetattr(fd, termios.TCSANOW, original)


def colab_command(store):
    return ["colab", "--config", str(store)] if store is not None else ["colab"]


def stored_session_name(store):
    try:
        state = json.loads(store.read_text())
        if isinstance(state, dict) and len(state) == 1:
            name = next(iter(state))
            if re.fullmatch(r"oncolab-[0-9a-f]{12}", name):
                return name
    except (OSError, ValueError):
        pass
    return None


def vm_record(name, store):
    try:
        record = json.loads(store.read_text())[name] if store else {}
        endpoint = record["endpoint"]
        if isinstance(endpoint, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", endpoint):
            return endpoint, record.get("_release_grant")
    except (OSError, ValueError, KeyError, TypeError):
        pass
    return None, None


def endpoint_hint(endpoint):
    return f"Check 'colab sessions' for VM {endpoint!r}" if endpoint else "Check 'colab sessions' for the VM"


def allocation_hint(name, store):
    return endpoint_hint(vm_record(name, store)[0])


def release(name, store, *, debug=False):
    # The launcher stops a VM when the user command cannot have started. The poll is separate:
    # neither a successful stop request nor translated stdout proves release.
    previous = signal(SIGINT, lambda *_: None)
    try:
        result = sp.run([*colab_command(store), "stop", "-s", name], capture_output=True,
                        stdin=sp.DEVNULL, timeout=12, start_new_session=True)
        if debug and result.returncode:
            for line in safe_subprocess_details((result.stderr or b"").decode(errors="replace")):
                write_diagnostic(line)
    except (sp.TimeoutExpired, OSError) as exc:
        if debug:
            debug_internal(exc)
    finally:
        signal(SIGINT, previous)


def release_status(endpoint, grant):
    """True for absent, False for observed active, None if not verified."""
    if not endpoint or not isinstance(grant, str):
        return None
    try:
        worker = str(files("oncolab").joinpath("allocation_worker.py"))
        code = sp.run([*colab_python(), "-I", worker, "--confirm-release", endpoint], input=grant.encode(),
                      stdout=sp.DEVNULL, stderr=sp.DEVNULL, timeout=9).returncode
        return {0: True, 3: False}.get(code)
    except (AllocationError, OSError, ValueError, sp.TimeoutExpired, KeyboardInterrupt):
        return None


def confirm_release(endpoint, grant):
    return release_status(endpoint, grant) is True


def allocate(args, terminal, color, store, labels):
    cancellation = Cancellation()
    name = "oncolab-" + secrets.token_hex(6)
    try:
        previous = signal(SIGINT, cancellation.request)
        try:
            started = monotonic()
            with without_echo(terminal) as echo_was_on:
                status = run_allocator(args, store, name, terminal, color, cancellation, labels)
        finally:
            # Stop recording cancellation before choosing the outcome.
            # A subsequent Ctrl+C reaches execute's pre-SSH cleanup.
            signal(SIGINT, previous)
        if cancellation.requested or status == 130:
            cancel_footer(echo_was_on, color)
            status = 130
        if status == 0 and getattr(args, "timings", False):
            completed_steps([(0, ALLOCATING, started, monotonic())], labels, color)
        return (name if status == 0 or store.is_file() else None), status
    finally:
        cancellation.close()


def cancel_footer(echo, color):
    tty = sys.stderr.isatty() and os.environ.get("TERM", "dumb") != "dumb"
    prefix = "^C\n" if echo and tty else ""
    if tty and color:
        from prompt_toolkit import print_formatted_text
        from prompt_toolkit.formatted_text import FormattedText

        print_formatted_text(FormattedText([("", prefix), ("class:aborting", "[cancelled]")]),
                             file=sys.stderr, flush=True)
    else:
        write_diagnostic(prefix + "[cancelled]")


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

    def cancel(self):
        with self.lock:
            self.cancelled.set()
            for stop in tuple(self.stops):
                with suppress(OSError):
                    stop()


def copy_channel(channels, stop):
    return channels.track(stop) if channels else nullcontext()


def upload(ssh, target, result, sources=(), targets=(), modes=None, *, debug=False, channels=None):
    helper = copy_helper(debug)
    channel = [*ssh, "-T", "-o", "ProxyCommand=false", "-o", "ControlMaster=no", target]
    args = [json.dumps(targets)]
    if modes is not None:
        args.append(json.dumps(modes))
    command = shlex.join(["python3", "-c", helper, result, *args])
    try:
        with TemporaryFile() as diagnostic, sp.Popen(
            [*channel, command], stdin=sp.PIPE, stdout=sp.DEVNULL, stderr=diagnostic,
        ) as process, copy_channel(channels, lambda: process.terminate()):
            try:
                with process.stdin:
                    send_archive(process.stdin, sources)
            except (OSError, ValueError) as exc:
                local_error = exc
            else:
                local_error = None
            status = process.wait()
            diagnostic.seek(0)
            detail = copy_detail(diagnostic)
        if not status and not local_error:
            return None, True
        # A closed pipe is usually a symptom of the receiver's error.
        if isinstance(local_error, BrokenPipeError) and detail:
            local_error = None
        error = (str(local_error) if local_error is not None else detail) or f"copy channel exited with status {status}"
        if status in (0, COPY_FAILED):
            return error, True
    except OSError as exc:
        error = str(exc)
    # If the receiver never launched, wake the remote runner as a failure.
    mark = shlex.join(["python3", "-c", helper, result, "--failed"])
    if channels:
        if channels.cancelled.is_set():
            return error, False
        try:
            with sp.Popen([*channel, mark], stdin=sp.DEVNULL, stdout=sp.DEVNULL,
                          stderr=sp.DEVNULL) as process, channels.track(process.terminate):
                notified = process.wait() == 0
        except OSError:
            notified = False
    else:
        notified = sp.run([*channel, mark], stdin=sp.DEVNULL, stdout=sp.DEVNULL,
                          stderr=sp.DEVNULL).returncode == 0
    return error, notified


def relay_terminal_input(source, sink, stopped, ready=None):
    # The foreground launcher, not the detached SSH master, reads the
    # controlling terminal. A suspended/background job cannot consume input.
    try:
        if ready is not None:
            admitted = poll()
            admitted.register(ready, POLLIN)
            while not stopped.is_set():
                if admitted.poll(100):
                    if os.read(ready.fileno(), 1) != ssh_pipeline.COMMAND_GATE_READY:
                        return
                    break
        fd = sink.fileno()
        os.set_blocking(fd, False)
        readable, writable = poll(), poll()
        readable.register(source, POLLIN)
        readable.register(fd, POLLHUP)
        writable.register(fd, POLLOUT)
        pending = b""
        while not stopped.is_set():
            if pending:
                if writable.poll(100) and not stopped.is_set():
                    with suppress(BlockingIOError):
                        pending = pending[os.write(fd, pending):]
            else:
                ready = readable.poll(100)
                if any(descriptor == fd for descriptor, _ in ready):
                    return
                if ready and not stopped.is_set():
                    pending = os.read(source, 65536)
                    if not pending:
                        return
    except OSError:
        pass
    finally:
        # True input EOF closes the pipe. Pausing the relay on cancellation
        # must not send EOF to a payload that has yet to receive its signal.
        if not stopped.is_set():
            sink.close()


def foreground_ssh(argv):
    if getsignal(SIGTERM) is ignore_termination:
        # This transport is part of the caller's foreground job, not a
        # detached helper. Pass on the caller's original TERM immunity.
        return ["/bin/sh", "-c", 'trap "" TERM; exec "$@"', "oncolab-ssh", *argv]
    return argv


class SSHResultDuringCancel(KeyboardInterrupt):
    """The payload SSH client finished while the launcher was cancelling."""


def call_with_upload(argv, transfer, *, cancel=None, terminal_ready=None):
    detached = cancel is not None and "-T" in argv
    source = sys.stdin.fileno() if detached and terminal_ready is not None and sys.stdin.isatty() else None
    stopped = Event() if source is not None else None
    options = {"start_new_session": True} if detached else {}
    if stopped is not None:
        options.update(stdin=sp.PIPE, bufsize=0)
    process = sp.Popen(argv if detached else foreground_ssh(argv), **options)
    input_relay = None

    def close_payload():
        if process.poll() is None:
            try:
                process.terminate()
                process.wait(timeout=2)
            except (sp.TimeoutExpired, KeyboardInterrupt) as exc:
                # A foreground mux client can still ignore TERM before admission.
                process.kill()
                process.wait()
                if isinstance(exc, KeyboardInterrupt):
                    raise

    try:
        if stopped is not None:
            input_relay = Thread(target=relay_terminal_input,
                                 args=(source, process.stdin, stopped, terminal_ready), daemon=True)
            input_relay.start()
        if transfer is None:
            return process.wait()
        while not transfer.done():
            try:
                return process.wait(timeout=.2)
            except sp.TimeoutExpired:
                continue
        _, notified = transfer.result()
        # Otherwise the remote runner could wait for a marker that cannot arrive.
        return 255 if not notified and process.poll() is None else process.wait()
    except KeyboardInterrupt:
        if stopped is not None:
            stopped.set()
        if cancel is not None:
            remaining = cancel(close_payload)
            result = process.poll()
            if result is None and remaining is not None:
                with suppress(sp.TimeoutExpired):
                    result = process.wait(timeout=remaining)
            if result is not None:
                raise SSHResultDuringCancel(result) from None
        raise
    finally:
        if stopped is not None:
            stopped.set()
        try:
            close_payload()
        finally:
            if input_relay is not None and input_relay.ident is not None:
                input_relay.join(.25)
            if stopped is not None:
                process.stdin.close()


def show_remote_handoff(color):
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
    sys.stdout.buffer.write((label + "\n").encode(encoding))
    sys.stdout.buffer.flush()


def erase_remote_handoff():
    sys.stdout.write("\x1b[A\r\x1b[K")
    sys.stdout.flush()


def show_owner_errors(stream, debug):
    stream.seek(0)
    shown = False
    for line in stream.read(16_384).decode(errors="replace").splitlines():
        if line.removeprefix("\x1b[31m").startswith(
            ("[Remote preparation failed]", "[oncolab failed]", "[Check VM state]",
             "[VM left running]", "[VM release unconfirmed]"),
        ):
            write_diagnostic(line)
            shown = True
        elif debug and shown and re.fullmatch(r"(?:[A-Za-z_]+(?:Error|Exception)|"
                                              r"  [A-Za-z0-9_.<>-]+:\d+ in [A-Za-z0-9_<>.]+)", line):
            write_diagnostic(line)
    return shown


# Capture mux admission without increasing LogLevel for the SSH session.
MUX_STATUS_LOGGING = ["-o", "IgnoreUnknown=LogVerbose", "-o", "LogVerbose=*:mux_client_request_session():*"]


def session_open_refused(log):
    # OpenSSH reports this MUX_S_FAILURE before sending the remote command.
    # A broken pipe or missing reply does not establish that boundary.
    return (b"master session id:" not in log and b"Received exit status from master" not in log
            and any(re.search(rb"mux_client_request_session(?:\(\))?:.*"
                              rb"session request failed: Session open refused by peer\s*$", line)
                    for line in log.splitlines()))


# The fallback reuses the current VM's runtime grant. Do not run the CLI's
# session selector: it reads the keyring and can ask for a new OAuth login.
FRESH_SIGNAL_PROXY = """\
import json, sys
from pathlib import Path
from colab_cli.commands.ssh import _bridge_proxy_mode, _build_ws_url, _connect_websocket
from colab_cli.state import SessionState

store, name, endpoint, public_key = sys.argv[1:]
session = SessionState.model_validate(json.loads(Path(store).read_text())[name])
key = Path(public_key).read_text().strip()
if session.name != name or session.endpoint != endpoint or len(key.split()) < 2 or len(key.splitlines()) != 1:
    raise SystemExit(1)
raise SystemExit(_bridge_proxy_mode(_connect_websocket(_build_ws_url(session), key)))
"""


# Keep the session leader alive after publishing SSH's result, so the
# launcher can reap its still-owned group even if a ProxyCommand lingers.
FRESH_SIGNAL_PROCESS = """\
import os, subprocess, sys
status = subprocess.call(sys.argv[1:], stdin=subprocess.DEVNULL,
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
os.write(1, (str(status) + "\\n").encode("ascii"))
sys.stdin.buffer.read(1)
"""


def run_fresh_signal_ssh(argv, timeout):
    # Defer interruptions until the entire helper group is gone.
    previous = {}
    deferred = {}
    process = None

    def defer(number, frame):
        deferred.setdefault(number, frame)

    try:
        for number in (SIGINT, SIGTERM, SIGHUP):
            handler = getsignal(number)
            if callable(handler) and handler is not ignore_termination:
                previous[number] = handler
                signal(number, defer)
        deadline = monotonic() + timeout
        environment = os.environ | {"SSH_ASKPASS_REQUIRE": "never"}
        process = sp.Popen([sys.executable, "-I", "-c", FRESH_SIGNAL_PROCESS, *argv],
                           stdin=sp.PIPE, stdout=sp.PIPE, stderr=sp.DEVNULL,
                           env=environment, start_new_session=True)
        ready = poll()
        ready.register(process.stdout, POLLIN | POLLHUP)
        while not deferred:
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise sp.TimeoutExpired(argv, timeout)
            if ready.poll(math.ceil(min(.1, remaining) * 1000)):
                result = process.stdout.readline()
                return int(result) if result else None
        raise KeyboardInterrupt
    finally:
        try:
            if process is not None:
                # The leader has not been reaped, so its PGID cannot be reused.
                with suppress(ProcessLookupError):
                    os.killpg(process.pid, SIGKILL)
                process.wait()
                process.stdin.close()
                process.stdout.close()
        finally:
            for number, handler in previous.items():
                signal(number, handler)
            for number, frame in deferred.items():
                previous[number](number, frame)


def call_command_ssh(argv, log_path, transfer, owner, *, on_wait_cancel=None, cancel=None):
    # The setup owner acknowledges the remote gate over its private stdout.
    # Until then, the relay cannot consume input a refused attempt might lose.
    ready = owner.stdout if owner is not None and cancel is not None else None

    def cancel_payload(close):
        if on_wait_cancel and session_open_refused(log_tail(log_path)):
            on_wait_cancel()
        return cancel(close)

    for pause in (1, 2, None):
        log_path.unlink(missing_ok=True)
        status = (call_with_upload(argv, transfer, cancel=cancel_payload if cancel is not None else None, terminal_ready=ready)
                  if transfer or cancel else sp.call(foreground_ssh(argv)))
        log = log_tail(log_path) if status == 255 else b""
        refused = session_open_refused(log)
        if not refused or owner is None or pause is None or owner.poll() is not None:
            return status, log, refused
        try:
            sleep(pause)
        except KeyboardInterrupt:
            if on_wait_cancel:
                on_wait_cancel()
            raise
        if owner.poll() is not None:
            return status, log, refused


def upload_stream(endpoint, key, source, *, channels=None):
    # Unlike an SSH exec channel, each streamlocal forward is not counted
    # against MaxSessions. Keep data off the control channel and payload stdin.
    local_error = None
    try:
        with socket.socket(socket.AF_UNIX) as link:
            link.connect(str(endpoint))
            with copy_channel(channels, lambda: link.shutdown(socket.SHUT_RDWR)):
                link.sendall(key.encode("ascii") + b"\n")
                try:
                    with link.makefile("wb") as stream:
                        send_input(stream, source)
                except (OSError, ValueError) as exc:
                    local_error = exc
                try:
                    link.shutdown(socket.SHUT_WR)
                except OSError:
                    pass
                reply = link.recv(1)
    except OSError as exc:
        return f"could not open task stdin for {source.name}: {exc}", False
    status = reply[0] if reply else None
    if status == 0 and local_error is None:
        return None, True
    if status == INPUT_CLOSED and (local_error is None or isinstance(local_error, BrokenPipeError)):
        return None, True
    notified = status in (0, COPY_FAILED, INPUT_CLOSED)
    detail = str(local_error) if local_error else ("stream interrupted" if notified else "connection lost")
    return f"could not stream {source.name} to task stdin: {detail}", notified


def upload_tasks(ssh, target, jobdir, groups, endpoint=None, *, debug=False, channels=None):
    channel = [*ssh, "-T", "-o", "ProxyCommand=false", "-o", "ControlMaster=no", target]
    helper = copy_helper(debug)
    types = {key: source is not None for key, (_, source) in groups.items()}
    command = shlex.join(["python3", "-c", helper, "--broker", jobdir, json.dumps(types)])
    jobs, errors = [], []
    with (
        ThreadPoolExecutor(max_workers=ARCHIVE_WORKERS) as archives,
        ThreadPoolExecutor(max_workers=max(1, sum(types.values()))) as streams,
        TemporaryFile() as diagnostic,
        sp.Popen([*channel, command], stdin=sp.DEVNULL, stdout=sp.PIPE,
                 stderr=diagnostic, text=True) as broker,
        copy_channel(channels, lambda: broker.terminate()),
    ):
        def report_result(job):
            if job.cancelled():
                return
            if job.exception() is not None:
                notified = False
            else:
                error, notified = job.result()
                if error:
                    # Ready services can finish receiving stdin after the command starts.
                    # Report late failures now, without cutting off SSH or teardown.
                    write_diagnostic(outcome("Copy failed", error))
            if not notified and broker.poll() is None:
                # Dropping only the broker wakes the remote copy waiters.
                broker.terminate()

        for line in broker.stdout:
            key = line.rstrip("\n")
            if key not in groups:
                continue
            entries, input_source = groups.pop(key)
            if input_source is None:
                sources, targets, modes = zip(*entries)
                job = archives.submit(upload, ssh, target, f"{jobdir}/{key}/copy-result",
                                      sources, targets, modes, debug=debug,
                                      **({"channels": channels} if channels else {}))
            else:
                job = streams.submit(upload_stream, endpoint, key, input_source,
                                     **({"channels": channels} if channels else {}))
            jobs.append(job)
            job.add_done_callback(report_result)
        if broker.wait():
            diagnostic.seek(0)
            error = copy_detail(diagnostic) or "task copy channel disconnected"
            write_diagnostic(outcome("Copy failed", error))
            errors.append(error)
            for job in jobs:
                job.cancel()
        for job in jobs:
            if job.cancelled():
                continue
            error, _ = job.result()
            if error:
                errors.append(error)
    return errors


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
        *foreground_ssh(argv), stdin=sp.PIPE, stdout=sp.PIPE, stderr=sp.PIPE,
    ))
    transport = exchange = None
    try:
        transport, protocol = await asyncio.shield(spawn)
        proc = asyncio.subprocess.Process(transport, protocol, loop)
        exchange = asyncio.create_task(proc.communicate(data))
        stdout, stderr = await asyncio.shield(exchange)
        return sp.CompletedProcess(argv, proc.returncode, stdout, stderr)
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
            # SSH helpers may still have inherited stderr open even when
            # SSH itself exits. Do not wait on their pipe indefinitely.
            transport.close()
            await asyncio.gather(exchange, return_exceptions=True)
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


def feed_staging(stream, plan, data, arm_ready, staging_ready, dispatch):
    with stream:
        try:
            stream.write(plan)
            stream.flush()
            arm_ready.wait()
            if not dispatch.owner_arming or dispatch.local_stop_requested:
                return
            stream.write(ssh_pipeline.ARM_SETUP)
            stream.flush()
            staging_ready.wait()
            if dispatch.owner_stop and not dispatch.local_stop_requested:
                stream.write(data)
        except BrokenPipeError:
            pass


def read_setup_summary(path, stop, labels, color):
    while not stop.is_set():
        try:
            with socket.socket(socket.AF_UNIX) as peer:
                peer.settimeout(.25)
                peer.connect(path)
                buffer = bytearray()
                while not stop.is_set():
                    try:
                        data = peer.recv(65536)
                    except TimeoutError:
                        continue
                    if not data:
                        break  # The remote listener may not be up yet.
                    buffer.extend(data)
                    if len(buffer) > ssh_pipeline.CONTROL_LIMIT:
                        return
                    if buffer.endswith(b"\n"):
                        rows = json.loads(buffer)
                        if not isinstance(rows, list) or any(
                            not isinstance(row, list) or len(row) != 4 or type(row[0]) is not int or row[0] not in (0, 2)
                            or not isinstance(row[1], str)
                            or any(type(n) not in (int, float) or not math.isfinite(n) for n in row[2:])
                            or row[2] > row[3] for row in rows
                        ):
                            return
                        try:
                            completed_steps(rows, labels, color)
                        finally:
                            peer.sendall(b"1")
                        return
        except (OSError, OverflowError, ValueError):
            pass
        stop.wait(.12)


def owner_reports_cancelled_setup(process, nonce, messages=None):
    messages = bytearray() if messages is None else messages
    try:
        fd = process.stdout.fileno()
        ready = poll()
        ready.register(fd, POLLIN)
        if ready.poll(0):
            blocking = os.get_blocking(fd)
            os.set_blocking(fd, False)
            try:
                messages.extend(os.read(fd, 16_384))
            finally:
                os.set_blocking(fd, blocking)
    except (OSError, TypeError, ValueError):
        pass
    return ssh_pipeline.cancelled_setup_frame(nonce) in messages.splitlines()


async def wait_setup_marker(process, marker=ssh_pipeline.SETUP_LISTENING):
    loop = asyncio.get_running_loop()
    fd = process.stdout.fileno()
    pending = loop.create_future()
    partial = b""

    def read():
        nonlocal partial
        if pending.done():
            return
        try:
            data = os.read(fd, 65536)
            if not data:
                pending.set_result(False)
            else:
                partial += data
                if marker in partial.splitlines(keepends=True):
                    pending.set_result(True)
                elif len(partial) > 65536:
                    pending.set_result(False)
        except OSError:
            pending.set_result(False)

    loop.add_reader(fd, read)
    try:
        return await pending
    finally:
        loop.remove_reader(fd)


def embedded_gate(protocol, render_source):
    return "\n".join((*render_source, inspect.getsource(expand_profile_env), protocol,
                      "raise SystemExit(command_gate_main(progress))"))


def ignore_termination(*_):
    pass


def ssh_step(label, operation, *args, **kwargs):
    async def run():
        previous = {number: handler for number in (SIGHUP, SIGTERM)
                    if callable(handler := getsignal(number)) and handler is not ignore_termination}
        if getsignal(SIGINT) != SIG_IGN or not previous:
            return await operation()
        # asyncio intentionally leaves inherited SIGINT=SIG_IGN alone.
        # Still cancel its task cooperatively on termination or terminal hangup.
        task, loop = asyncio.current_task(), asyncio.get_running_loop()

        def terminate(number, frame):
            task.cancel()
            loop.call_soon_threadsafe(lambda: None)
            with suppress(KeyboardInterrupt):
                previous[number](number, frame)

        for number in previous:
            signal(number, terminate)
        try:
            return await operation()
        except asyncio.CancelledError:
            raise KeyboardInterrupt from None
        finally:
            for number, handler in previous.items():
                signal(number, handler)

    return run_step(label, run, *args, **kwargs)


class Phase(Enum):
    LOCAL = auto()
    SETUP = auto()
    COMMAND = auto()


class Dispatch:
    def __init__(self, volumes=None, cancel_signal=lambda: SIGINT):
        self.cancel_signal = cancel_signal
        self.phase = Phase.LOCAL
        self.volumes = volumes
        self.result = None
        self.owner_arming = False
        self.owner_stop = False
        self.local_stop_requested = False
        self.setup_stop_confirmed = False

    def mark(self, phase):
        self.phase = phase
        if phase is Phase.LOCAL:
            self.owner_arming = self.owner_stop = False
        if self.volumes:
            self.volumes.dispatched = self.remote

    @property
    def remote(self):
        return self.phase is not Phase.LOCAL


def run_session(name, config, rclone_ini, known_hosts, command, forward, terminal, color, dispatch, *,
                copies=(), task_copies=None, store=None, debug=False, connect_label=CONNECTING, unclaimed=None, timings=False,
                ssh_finished=None, volumes=None):
    proxy, identity, public = ssh_options(name, store)
    target = "root@colab-runtime"
    drive_stage = "/dev/shm/oncolab-" + secrets.token_hex(12)
    release_nonce = secrets.token_hex(16)
    render_source = tuple(inspect.getsource(item) for item in
                          (format_duration, display_label, SetupTimeline, completed_steps, setup_summary_socket, progress))
    remote = "\n".join((f"_ONCOLAB_DEBUG = {debug!r}", *render_source, inspect.getsource(diagnostics),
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
    def cleanup_timeout():
        return CANCEL_CLEANUP_SECONDS + (volumes.teardown_budget if volumes else 0)

    # The bootstrap channel must never read the command's stdin.
    tty = "-t" if sys.stdin.isatty() and sys.stdout.isatty() else "-T"
    live_payload = terminal and tty == "-t"
    timings = timings and sys.stderr is not None
    summary_path = drive_stage + "-summary.sock" if timings else None
    if summary_path:
        config["summary_path"] = summary_path
    config.update(debug=debug, timings=timings, progress_labels=labels, recovery_hint=allocation_hint(name, store))
    if live_payload:
        config["terminal_handoff"] = STARTING_RUNNER
    parallel = os.environ.get("ONCOLAB_PARALLEL_SETUP", "1") == "1"
    python = ["uv", "run", "--no-project", "python3"]
    if parallel:
        control = drive_stage + "-gate/control.sock"
        protocol = files("oncolab").joinpath("ssh_pipeline.py").read_text()
        remote = protocol + "\n" + remote
        gate_path = str(Path(control).with_name("command.py"))
        command_plan = {key: config[key] for key in ("terminal_handoff", "progress_labels", "recovery_hint", "timings", "summary_path") if key in config}
        command_plan.update(pipeline_role="command", cleanup_timeout=cleanup_timeout())
        config.pop("terminal_handoff", None)
        config.update(pipeline_role="setup", pipeline_control=control, pipeline_terminal=live_payload,
                      pipeline_gate_source=embedded_gate(protocol, render_source),
                      pipeline_relay_terminal=tty == "-T" and sys.stdin.isatty(),
                      pipeline_release_nonce=release_nonce,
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
    trust = (["-o", "StrictHostKeyChecking=yes", "-o", f"UserKnownHostsFile={known_hosts}"]
             if known_hosts else ["-o", "StrictHostKeyChecking=no", "-o", f"UserKnownHostsFile={os.devnull}"])
    runtime_directory = volumes.transport_directory() if volumes and volumes.tokens else TemporaryDirectory(
        prefix="oc-", dir="/tmp",
    )
    with (runtime_directory as tmp,
          ThreadPoolExecutor(3 if parallel else 2) as transfers,
          (TemporaryFile() if parallel else nullcontext()) as owner_errors):
        ssh = ["ssh", "-F", os.devnull, "-S", f"{tmp}/ssh", "-o", "LogLevel=ERROR", "-A" if forward else "-a"]
        # ControlPersist can hide ProxyCommand stderr before SSH exits,
        # including Colab's definitive authentication diagnostics.
        proxy_log = Path(tmp) / "proxy-ssh.log"
        proxy_log.touch(mode=0o600)
        signal_endpoint = vm_record(name, store)[0] if store is not None and public else None
        if parallel:
            # OpenSSH starts the proxy before its shared master detaches.
            isolate = "import os,sys; os.setsid(); os.execvp(sys.argv[1], sys.argv[1:])"
            proxy = [sys.executable, "-I", "-c", isolate, *proxy]
        proxy_command = f"{shlex.join(proxy)} 2> {shlex.quote(str(proxy_log))}"
        persist = RECOVERY_SECONDS if volumes and volumes.tokens else 60
        connect_options = [*identity, "-M", "-T", "-o", f"ControlPersist={persist}",
                           "-o", "ConnectTimeout=30", "-o", "ConnectionAttempts=1",
                           "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3",
                           "-o", "ProxyCommand=" + proxy_command.replace("%", "%%"), *trust]
        endpoint = f"{tmp}/stdin.sock" if any(source is not None for _, source in groups.values()) else None
        if ports or endpoint:
            connect_options.extend(("-o", "ExitOnForwardFailure=yes"))
        if endpoint:
            connect_options.extend(("-L", f"{endpoint}:{jobdir}/stdin.sock"))
        summary_stop = Event()
        summary_reader = None
        local_summary = f"{tmp}/summary.sock" if summary_path else None
        if local_summary:
            connect_options.extend(("-L", f"{local_summary}:{summary_path}"))
        for local, remote_port in ports:
            connect_options.extend(("-L", f"127.0.0.1:{local}:127.0.0.1:{remote_port}"))
        terminal_connect = False
        if terminal and public:
            keys = sp.run(["ssh-add", "-L"], capture_output=True).stdout.splitlines()
            advertised = public.read_bytes().split()[:2]
            terminal_connect = bool(advertised) and any(key.split()[:2] == advertised for key in keys)
            private = public.with_suffix("")
            if not terminal_connect and private.is_file():
                try:
                    terminal_connect = not sp.run(
                        ["ssh-keygen", "-y", "-P", "", "-f", str(private)], stdin=sp.DEVNULL,
                        stdout=sp.DEVNULL, stderr=sp.DEVNULL, timeout=2,
                    ).returncode
                except (OSError, sp.TimeoutExpired):
                    pass
        if terminal_connect:
            connect_options.extend(("-o", "BatchMode=yes"))
        pending = [f"{directory}/{file}" for directory, file in
                   ((drive_stage, "rclone.conf"), (jobdir, "env.json")) if file in staging.get(directory, {})]
        if parallel:
            pending = []  # The setup owner directly claims its staged files.
        master_closed = False
        bootstrap_ready = False
        owner = None
        arm_ready, staging_ready = Event(), Event()

        channels = CopyChannels() if sources or groups else None
        channel_options = {"channels": channels} if channels else {}

        def close_master(*, recover=False, released=False):
            nonlocal master_closed
            if master_closed:
                return
            if recover and volumes and volumes.defer_transport(ssh, target, tmp, close_master):
                return
            master_closed = True
            try:
                if pending and not released:
                    # The runner claims these names by rename; never remove active files.
                    command = shlex.join(["rm", "-f", "--", *pending])
                    try:
                        cleanup = sp.run(
                            [*ssh, "-T", "-o", "ProxyCommand=false", "-o", "ControlMaster=no", target, command],
                            stdin=sp.DEVNULL, stdout=sp.DEVNULL, stderr=sp.DEVNULL, timeout=5,
                        )
                        confirmed = cleanup.returncode == 0
                    except (OSError, sp.TimeoutExpired):
                        confirmed = False
                    if not confirmed:
                        if not bootstrap_ready and unclaimed is not None:
                            unclaimed.update(pending)
                        else:
                            unclaimed_credentials(name, color)
            finally:
                try:
                    sp.run([*ssh, "-O", "exit", target], stdout=sp.DEVNULL, stderr=sp.DEVNULL, timeout=5)
                except (OSError, sp.TimeoutExpired):
                    pass

        def stop_transfers():
            if volumes:
                volumes.close_mount_admission()
            if channels and volumes and dispatch.remote and volumes.has_unflushed_writes:
                channels.cancel()
            else:
                close_master()

        stage = shlex.join(["python3", "-c", STAGE]) if staged_input else "true"

        async def connect():
            # Authenticate without dispatching a runner in parallel mode.
            # A failed connection is then safe to retry on the same VM.
            if parallel:
                return await bootstrap_ssh([*ssh, *connect_options, "-N", "-f", target], b"")
            return await bootstrap_ssh([*ssh, *connect_options, target, stage], staged_input)

        owner_log = Path(tmp) / "owner-ssh.log"

        cancel_attempted = False
        transfer = task_upload = None
        owner_messages = bytearray()
        payload_problem = b""
        owner_outcome_unconfirmed = False

        def owner_confirmed_setup_stop():
            if not dispatch.setup_stop_confirmed:
                dispatch.setup_stop_confirmed = owner_reports_cancelled_setup(owner, release_nonce, owner_messages)
            return dispatch.setup_stop_confirmed

        def wait_for_cancelled_owner():
            deadline = monotonic() + cleanup_timeout()
            while (remaining := deadline - monotonic()) > 0:
                if owner_confirmed_setup_stop():
                    return 0
                try:
                    owner.wait(timeout=min(1, remaining))
                except sp.TimeoutExpired:
                    continue
                return max(0, deadline - monotonic())
            return 0

        def wait_for_owner_after_payload(status, refused):
            short_grace = 25 if refused else 2
            if not volumes or not volumes.has_unflushed_writes:
                return owner.wait(timeout=short_grace)
            deadline = monotonic() + cleanup_timeout()
            while (remaining := deadline - monotonic()) > 0:
                if (
                    volumes.abandoned_cleanup.is_set()
                    or (status in (130, 255) and owner_confirmed_setup_stop())
                    or (status == 130 and volumes.gate_handles_cleanup.is_set())
                ):
                    return owner.wait(timeout=min(remaining, short_grace))
                # A delayed acknowledgement should still end the grace;
                # never infer abandonment from an uncorroborated SSH loss.
                try:
                    return owner.wait(timeout=min(1, remaining))
                except sp.TimeoutExpired:
                    pass
            return None

        def cancel_owner(close_payload=None):
            nonlocal cancel_attempted
            signum = dispatch.cancel_signal()
            if cancel_attempted or (signum == SIGINT and dispatch.phase is Phase.SETUP):
                # The launcher stops a definitely pre-command VM itself.
                return None
            cancel_attempted = True
            script = ("import os, signal as signals, sys, time\nfrom pathlib import Path\n"
                      + inspect.getsource(ssh_pipeline.signal_owner) + "\nsignal_owner(sys.argv[1], int(sys.argv[2]))")
            command = shlex.join(["python3", "-I", "-c", script, control, str(signum)])

            cancel_log = Path(tmp) / "cancel-ssh.log"
            mux = [*ssh, *MUX_STATUS_LOGGING, "-E", str(cancel_log), "-T",
                   "-o", "ProxyCommand=false", "-o", "ControlMaster=no"]

            def send_cancel(argv, timeout):
                try:
                    return sp.run([*argv, target, command], stdin=sp.DEVNULL, stdout=sp.DEVNULL,
                                  stderr=sp.DEVNULL, timeout=timeout).returncode
                except (OSError, sp.TimeoutExpired):
                    return None

            sent = send_cancel(mux, 4)
            if signal_endpoint and sent == 255 and session_open_refused(log_tail(cancel_log)):
                # MaxSessions is per SSH connection. A new, signal-only
                # connection avoids closing the command before signaling it.
                try:
                    proxy_argv = [*colab_python(), "-I", "-c", FRESH_SIGNAL_PROXY,
                                  str(store), name, signal_endpoint, str(public)]
                    proxy_option = "ProxyCommand=" + shlex.join(proxy_argv).replace("%", "%%")
                    direct = ["ssh", "-F", os.devnull, "-S", "none", "-a", "-T",
                              "-o", "BatchMode=yes", "-o", proxy_option, *identity, *trust]
                    sent = run_fresh_signal_ssh([*direct, target, command], 10)
                except (AllocationError, OSError, sp.TimeoutExpired):
                    sent = None
            if sent != 0:
                # Let a lost payload channel trigger teardown. Start the
                # grace wait only if closing the channel wasn't interrupted.
                if close_payload is not None:
                    close_payload()
                    # Two occupied mux slots can refuse the auxiliary
                    # signal. Closing the payload frees one for this retry.
                    if signum == SIGINT and owner.poll() is None:
                        send_cancel(mux, 2)
                if volumes:
                    volumes.close_mount_admission()
                wait_for_cancelled_owner()
                return None
            # A payload channel can disappear independently. Wait for the
            # owner while the shared transport and remaining forwards live.
            return wait_for_cancelled_owner()

        async def start_owner():
            nonlocal owner
            # The first exec publishes its socket; setup can then overlap the
            # config transfer and the second exec as before.
            plan_bytes = json.dumps(config).encode()
            owner_code = shlex.join([*python, "-c", remote, drive_stage, str(int(color)), f"stdin:{len(plan_bytes)}"])
            dispatch.mark(Phase.SETUP)
            try:
                owner = sp.Popen(
                    [*ssh, "-E", str(owner_log), "-T", "-o", "ProxyCommand=false",
                     "-o", "ControlMaster=no", target, owner_code],
                    stdin=sp.PIPE, stdout=sp.PIPE, stderr=owner_errors, start_new_session=True,
                )
            except OSError:
                dispatch.mark(Phase.LOCAL)
                raise
            transfers.submit(feed_staging, owner.stdin, plan_bytes, staged_input, arm_ready, staging_ready, dispatch)
            try:
                async with asyncio.timeout(45):
                    if not await wait_setup_marker(owner):
                        return False
                    dispatch.owner_arming = True
                    arm_ready.set()
                    dispatch.owner_stop = await wait_setup_marker(owner, ssh_pipeline.SETUP_ARMED)
                    if dispatch.owner_stop:
                        staging_ready.set()
                    return dispatch.owner_stop
            except TimeoutError:
                return False

        async def connect_and_prepare():
            nonlocal bootstrap_ready
            connected = await connect()
            if connected.returncode:
                return connected, False
            bootstrap_ready = True
            if volumes:
                # Do not make asyncio.run join this on cancellation before
                # the launcher can request stop.
                config["setup"] = await asyncio.wrap_future(transfers.submit(
                    volumes.setup, ssh, target, config["setup"], drive_stage + "-volumes",
                    conditional="setup_roots" in config,
                ))
            return connected, await start_owner() if parallel and terminal_connect else True

        try:
            connect_started = monotonic()
            with without_echo(terminal_connect):
                connected, ready = ssh_step(connect_label, connect_and_prepare, terminal_connect, color,
                                            labels=labels, started_at=connect_started)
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
                    ready = ssh_step(connect_label, start_owner, live_payload, color,
                                     labels=labels, started_at=connect_started)
                if not ready:
                    log = log_tail(owner_log)
                    try:
                        status = owner.wait(timeout=1) or 255
                    except sp.TimeoutExpired:
                        status = 255
                    arming = dispatch.owner_arming
                    # No ARM acknowledgement means no staging or payload.
                    dispatch.mark(Phase.LOCAL)
                    if not arming and (status == 255 or status < 0 or session_open_refused(log)):
                        # The listener never armed, so it cannot start setup
                        # or release the VM underneath this retry.
                        raise SSHBootstrapError(status, log)
                    if ssh_finished is not None:
                        ssh_finished(False)
                    if arming:
                        # Arm may have arrived, but no staging or payload was
                        # sent. Stop the VM without replaying the handoff.
                        dispatch.local_stop_requested = True
                        release(name, store, debug=debug)
                    if not show_owner_errors(owner_errors, debug):
                        owner_errors.seek(0)
                        startup = owner_errors.read(16_384).decode(errors="replace")
                        if status == 127 and re.search(r"(?m)^(?:[^\n]*: )?uv: (?:command )?not found\s*$",
                                                       startup):
                            write_diagnostic(outcome("Setup could not start",
                                                     "uv is not available on the Colab VM.", color=color))
                            return 127
                        show_ssh_error(log, debug, recovery=allocation_hint(name, store), status=status)
                    return status
            if ssh_finished is not None:
                ssh_finished(True)
            elif timings:
                completed_steps([(0, CONNECTING, connect_started, monotonic())], labels, color)
            if live_payload:
                show_remote_handoff(color)
            if local_summary:
                summary_reader = Thread(target=read_setup_summary,
                                        args=(local_summary, summary_stop, labels, color), daemon=True)
                summary_reader.start()
            if parallel:
                if volumes and volumes.forwarded_flush_port:
                    command_plan["cleanup_notice"] = [volumes.forwarded_flush_port, volumes.cleanup_notice_token]
                payload = shlex.join([*python, gate_path, control, str(int(color)), json.dumps(command_plan),
                                      *config["entrypoint"], *command])
            else:
                payload = shlex.join([*python, "-c", remote, drive_stage, str(int(color)), json.dumps(config), *command])
            # Staging copies can also cause remote side effects before exec.
            if not dispatch.remote and (sources or groups):
                dispatch.mark(Phase.SETUP)
            transfer = transfers.submit(upload, ssh, target, result, sources, targets,
                                        debug=debug, **channel_options) if sources else None
            task_upload = transfers.submit(upload_tasks, ssh, target, jobdir, groups, endpoint,
                                           debug=debug, **channel_options) if groups else None
            # Keep native SSH errors separate from the command's stderr.
            # Mux and payload failures can both return 255; only a captured
            # SSH error is evidence for reporting a connection failure.
            ssh_log = Path(tmp) / "payload-ssh.log"
            argv = [*ssh, *MUX_STATUS_LOGGING, "-E", str(ssh_log), "-o", "ProxyCommand=false",
                    "-o", "ControlMaster=no", tty, target, payload]
            before_command = dispatch.phase

            def command_refused():
                dispatch.mark(before_command)
                if live_payload:
                    erase_remote_handoff()

            dispatch.mark(Phase.COMMAND)
            status, ssh_error, refused = call_command_ssh(
                argv, ssh_log, transfer, owner, on_wait_cancel=command_refused,
                cancel=cancel_owner if owner is not None else None,
            )
            checked_130 = status == 130
            if refused:
                command_refused()
            if status == 255:
                payload_problem = ssh_transport_error(ssh_error)
            if owner is not None:
                if volumes:
                    volumes.close_mount_admission()
                try:
                    # Give the detached owner a chance to finish on the
                    # still-working transport even after payload channel loss.
                    owner_status = wait_for_owner_after_payload(status, refused)
                except sp.TimeoutExpired:
                    owner_status = None
                except KeyboardInterrupt:
                    if status != 130:
                        raise
                    owner_status = None
                if owner_status != status:
                    checked_130 = False
                    owner_outcome_unconfirmed = True
                    status = status or 125
            # Further transfer checks cannot replace a nonzero payload status.
            if checked_130:
                dispatch.result = 130
            if owner is not None and status:
                # The runner can fail before the display channel connects.
                # Never replay raw first-channel ProxyCommand diagnostics.
                show_owner_errors(owner_errors, debug)
            if status == 0:
                pending.clear()
            if status and ((transfer and not transfer.done()) or (task_upload and not task_upload.done())):
                stop_transfers()
            if transfer:
                error, _ = transfer.result()
                if error:
                    write_diagnostic(outcome("Copy failed", error, color=color))
                    status = status or 1
            if task_upload:
                try:
                    transfer_errors = task_upload.result(timeout=3)
                except TimeoutError:
                    # The payload has exited; no remote teardown can still be waiting on this broker.
                    stop_transfers()
                    transfer_errors = task_upload.result()
                if transfer_errors:
                    status = status or 1
            if volumes and dispatch.remote and volumes.has_unflushed_writes:
                status = status or 125
            return status
        except KeyboardInterrupt as exc:
            if ssh_finished is not None:
                ssh_finished(False)
            if (isinstance(exc, SSHResultDuringCancel) and exc.args == (130,)
                    and owner is not None and owner.poll() == 130):
                dispatch.result = 130
            if dispatch.phase is not Phase.COMMAND and (
                not dispatch.owner_stop or dispatch.cancel_signal() == SIGINT
            ):
                # Local Ctrl+C during known setup needs neither SSH signal
                # delivery nor a successful assignment check to request stop.
                if parallel and not dispatch.owner_stop:
                    dispatch.mark(Phase.LOCAL)
                dispatch.local_stop_requested = True
                release(name, store, debug=debug)
                if channels:
                    channels.cancel()
            elif owner is not None and owner.poll() is None:
                cancel_owner()
            raise
        finally:
            summary_stop.set()
            if volumes:
                volumes.close_mount_admission()
            if channels and volumes and volumes.unconfirmed:
                channels.cancel()
            try:
                close_master(recover=True)
            finally:
                # An interrupted listener wait is not an ordinary staging EOF:
                # request the local stop before closing the owner's input.
                arm_ready.set()
                staging_ready.set()
                try:
                    if owner is not None:
                        try:
                            owner.wait(timeout=5)
                        except sp.TimeoutExpired:
                            owner.kill()
                            owner.wait()
                        owner_confirmed_setup_stop()
                        owner.stdout.close()
                finally:
                    if summary_reader is not None:
                        summary_reader.join(.3)
                    if (payload_problem or owner_outcome_unconfirmed) and not (
                        status in (130, 255) and dispatch.setup_stop_confirmed
                    ):
                        if payload_problem:
                            show_ssh_error(payload_problem, debug, recovery=allocation_hint(name, store))
                        if owner_outcome_unconfirmed:
                            write_diagnostic(outcome("SSH setup outcome unconfirmed",
                                                     allocation_hint(name, store) + ".", color=color))


def ssh_transport_error(log):
    # OpenSSH uses 255 for a missing exit packet as well as a valid 255
    # in an exit packet. Ignore progress/debug chatter on valid exits.
    if b"Received exit status from master" in log:
        return b""
    lost = b"Control master terminated unexpectedly"
    if lost in log:
        return lost
    errors = (b"mux_client_request_session:", b"mux_client_request_session():",
              b"mux_client_read_packet:", b"Connection closed",
              b"Connection timed out", b"Connection refused", b"Permission denied", b"proxy dialer failed")
    return b"\n".join(line for line in log.splitlines()
                      if not line.startswith(b"debug") and any(marker in line for marker in errors))


def unclaimed_credentials(name, color):
    write_diagnostic(outcome("VM cleanup unconfirmed",
                             f"Could not confirm cleanup of unclaimed credentials for {name!r}.",
                             color=color))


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
    transient = (
        ("Already-active SSH session", "Colab already has an active SSH connection to this VM."),
        ("SSH session limit reached", "This VM has reached the Colab SSH session limit."),
        ("Bad gateway (HTTP 502)", "Colab could not reach the VM's SSH server."),
        ("Connection timed out", "SSH connection timed out."),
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
    def __init__(self, status, stderr):
        self.status = status
        self.stderr = stderr
        self.finished_at = monotonic()
        text = (stderr or b"").decode(errors="replace")
        self.reason, self.rejected = ssh_failure_reason(text)
        # Non-255 positive exits report a remote stage failure. A generic
        # 255 gives no such evidence; reconnect to the same allocated VM.
        self.retry = (status == 255 or status < 0) and not self.rejected and not staging_error(text)


def show_ssh_error(stderr, debug, *, recovery=None, status=255):
    text = (stderr or b"").decode(errors="replace")
    # Never replay free-form ProxyCommand output. OpenSSH diagnostics and
    # the staging protocol can be reported without exposing URLs or tokens.
    stage = staging_error(text)
    if stage or 0 < status < 255:
        message = ("Could not stage setup files on the Colab VM." if stage
                   else f"The SSH bootstrap command on the Colab VM exited with status {status}.")
        write_diagnostic(outcome("Setup could not start", message))
        if debug and stage:
            write_diagnostic(f"oncolab: staging exception: {stage[1]}")
        return
    hint, _ = ssh_failure_reason(text)
    message = hint or "OpenSSH could not complete the session."
    if recovery:
        message += " " + recovery + "."
    write_diagnostic(outcome("SSH connection failed", message))
    if debug:
        # Standard Python frame locations are useful without dumping source,
        # rich traceback locals, or a remote request's headers.
        for detail in safe_subprocess_details(text):
            write_diagnostic(detail)


def debug_internal(exc):
    from traceback import extract_tb
    write_diagnostic(type(exc).__name__)
    for frame in extract_tb(exc.__traceback__):
        write_diagnostic(f"  {Path(frame.filename).name}:{frame.lineno} in {frame.name}")


def main():
    args = None
    interrupted_by = SIGINT

    def terminate(number, frame):
        # Detached SSH channels do not receive the shell job’s signal.
        nonlocal interrupted_by
        interrupted_by = number
        handler = getsignal(SIGINT)
        if callable(handler):
            handler(SIGINT, frame)
        else:
            raise KeyboardInterrupt

    def cancellation_status():
        return 128 + interrupted_by

    # Honor an ignored TERM in the launcher, but do not leak that
    # disposition into exec'd private SSH clients: they must be stoppable.
    terminate_handler = ignore_termination if getsignal(SIGTERM) == SIG_IGN else terminate
    previous = {SIGTERM: signal(SIGTERM, terminate_handler)}
    if getsignal(SIGHUP) != SIG_IGN:
        previous[SIGHUP] = signal(SIGHUP, terminate)
    try:
        parser, args, command = parse_args()
        return command_line(parser, args, command, cancellation_status)
    except KeyboardInterrupt:
        cancel_footer(False, not os.environ.get("NO_COLOR"))
        return cancellation_status()
    except Exception as exc:
        # Includes failures that occur before an allocation can exist.
        write_diagnostic(outcome("oncolab failed", "Unexpected internal error. Use --debug for details."))
        if args is not None and args.debug:
            debug_internal(exc)
        return 1
    finally:
        for number, handler in previous.items():
            signal(number, handler)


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


def command_line(parser, args, command, cancellation_status):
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
    volumes = config.pop("volumes", {})
    status = None
    try:
        with TemporaryDirectory(prefix="oncolab-session-") as directory:
            store = Path(directory) / "sessions.json"
            try:
                with (LocalVolumes(volumes, color) if volumes else nullcontext()) as local:
                    status = execute(args, command, config, ini, known_hosts, copies, task_groups,
                                     terminal, color, store, cancellation_status, volumes=local)
            except OSError as exc:
                if not volumes:
                    raise
                write_diagnostic(outcome("Local volume setup failed", str(exc), color=color))
                return 1
    except KeyboardInterrupt:
        if status != 130:
            raise
    return status


def retry_ssh(name, args, config, ini, known_hosts, command, copies, task_groups, terminal, color, store, dispatch,
              *, volumes=None):
    labels = preparation_labels(config, bool(copies))
    unclaimed = set()
    connection = AllocationLabel()
    wait = AllocationLabel()
    number = 0
    started = monotonic()
    shown = False

    def ssh_finished(ok, finished_at=None):
        nonlocal shown
        if args.timings and not shown:
            shown = True
            ended = monotonic() if finished_at is None else finished_at
            completed_steps([(0, CONNECTING, started, ended)], labels, color, failed=not ok)

    try:
        while True:
            number += 1
            count = f"{number}/{args.attempts}" if args.attempts else str(number)
            prefix = f"SSH · attempt {count}"
            connection.state = (CONNECTING, "", None, prefix)
            try:
                return run_session(name, config, ini, known_hosts, command,
                                   args.forward_agent, terminal, color, dispatch, copies=copies,
                                   store=store, debug=args.debug, task_copies=task_groups,
                                   connect_label=connection, unclaimed=unclaimed, timings=args.timings,
                                   ssh_finished=ssh_finished, **({"volumes": volumes} if volumes else {}))
            except SSHBootstrapError as exc:
                if dispatch.remote:
                    raise
                if not exc.retry or (args.attempts and number >= args.attempts):
                    ssh_finished(False, exc.finished_at)
                    show_ssh_error(exc.stderr, args.debug, recovery=allocation_hint(name, store), status=exc.status)
                    return exc.status
                delay = min(120, args.retry_backoff * 2 ** min(number - 1, 16))
                if delay:
                    reason = exc.reason or "OpenSSH could not complete the session."
                    wait.state = (WAITING, reason, monotonic() + delay, prefix)

                    async def backoff():
                        await asyncio.sleep(delay)

                    with without_echo(terminal):
                        ssh_step(wait, backoff, terminal, color, labels=labels)
    finally:
        ssh_finished(False)
        if unclaimed:
            unclaimed_credentials(name, color)


def execute(args, command, config, ini, known_hosts, copies, task_groups, terminal, color, store,
            cancellation_status, *, volumes=None):
    name = None
    vm = None
    dispatch = Dispatch(volumes, lambda: cancellation_status() - 128)
    cancelled = False
    try:
        name, status = allocate(args, terminal, color, store, preparation_labels(config, bool(copies)))
        if status == 130:
            status = cancellation_status()
        if name and not status:
            # colab stop or ssh can replace the session file.
            vm = vm_record(name, store)
            status = retry_ssh(name, args, config, ini, known_hosts, command, copies,
                               task_groups, terminal, color, store, dispatch, volumes=volumes)
            if dispatch.remote and status < 0:
                label = "SSH setup outcome unconfirmed" if dispatch.phase is Phase.SETUP else "SSH outcome unconfirmed"
                write_diagnostic(outcome(label, endpoint_hint(vm[0]), color=color))
    except KeyboardInterrupt:
        cancelled = dispatch.result is None
        status = cancellation_status() if cancelled else dispatch.result
    except (AllocationError, OSError) as exc:
        status = 1
        write_diagnostic(outcome("Could not start session", str(exc), color=color))
    except Exception as exc:
        status = 1
        write_diagnostic(outcome("oncolab failed", "Unexpected internal error. Use --debug for details.", color=color))
        if args.debug:
            debug_internal(exc)
    setup_cancel_lost_transport = status == 255 and dispatch.setup_stop_confirmed
    if setup_cancel_lost_transport:
        # The SSH exit packet can be lost when Colab stops the VM.
        status = 130
    name = name or stored_session_name(store)
    if name:
        endpoint, grant = vm if vm else vm_record(name, store)
        if not (dispatch.owner_stop or dispatch.local_stop_requested) and (not dispatch.remote or (
            cancelled and status == 130 and dispatch.phase is Phase.SETUP
        )):
            release(name, store, debug=args.debug)
        if status == 130 and dispatch.setup_stop_confirmed and not dispatch.local_stop_requested:
            verified = release_status(endpoint, grant)
            # The known setup cannot have launched a command. If the
            # owner is gone and the original VM is still assigned, take
            # over the stop; an unverified list is not positive evidence.
            if verified is False:
                release(name, store, debug=args.debug)
                verified = confirm_release(endpoint, grant)
        else:
            verified = confirm_release(endpoint, grant)
        if verified:
            if volumes:
                volumes.vm_released = True
        else:
            with suppress(KeyboardInterrupt):
                write_diagnostic(outcome("VM release unconfirmed", endpoint_hint(endpoint), color=color))
    if cancelled or setup_cancel_lost_transport:
        cancel_footer(False, color)
    return status if status >= 0 else 128 - status
