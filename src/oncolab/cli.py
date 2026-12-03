"""Assemble the local launch and run the user's command through native SSH.

CLI parsing, SSH options and channels, forwarding, and copying into a
running session belong here. Report the SSH outcome to the local recovery
scope in vm.py. Do not implement Colab API calls or run remote teardown.
"""

import argparse
import asyncio
import base64
import errno
import fcntl
import inspect
import json
import os
import re
import secrets
import shlex
import socket
import sys
import termios
import tty
import zlib
from contextlib import AsyncExitStack, ExitStack, closing, contextmanager, suppress
from importlib.metadata import version
from importlib.resources import files
from pathlib import Path
from signal import SIGINT, SIGWINCH, SIGTTOU, SIG_BLOCK, SIG_SETMASK, getsignal, pthread_sigmask, signal
from tempfile import TemporaryDirectory
from asyncio import Event
from time import monotonic

from . import diagnostics, processes
from .allocation import (AllocationError, AllocationLabel, run_allocator, write_diagnostic, write_diagnostic_async,
                         write_diagnostics, write_diagnostics_async)
from .config import default_rclone_config, parse_plan, read_rclone_config
from .copy import copy_plan
from .transfers import FileTransfers
from .diagnostics import diagnostic_bytes_async, outcome, safe_subprocess_details
from .processes import command_result, run_until_signal, stop_process
from .env import expand_profile_env, parse_env
from .volumes import LocalVolumeError, exporting_volumes
from .progress import (
    ALLOCATING, CONNECTING, WAITING, completed_rows, preparation_labels,
    progress_async, run_step,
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


def colab_command(store):
    return ["colab", "--config", str(store)] if store is not None else ["colab"]


async def allocate(args, terminal, color, store, labels):
    name = "oncolab-" + secrets.token_hex(6)
    started = monotonic()
    status = 1
    try:
        status = await run_allocator(args, store, name, terminal, color, labels)
    except asyncio.CancelledError:
        status = 130
        raise
    finally:
        if status != 130 and getattr(args, "timings", False):
            rows = [(0, ALLOCATING, started, monotonic(), status)]
            await diagnostic_bytes_async(completed_rows(rows, labels, color))
    if status == 130:
        echo = terminal and sys.stdin.isatty() and termios.tcgetattr(sys.stdin)[3] & termios.ECHO
        await write_diagnostic_async(cancel_footer(echo, color))
        return None, 130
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


async def finish_cleanup(cleanup):
    # Finish the owned cleanup before propagating cancellation.
    task = asyncio.ensure_future(cleanup)
    try:
        await asyncio.shield(task)
    except asyncio.CancelledError:
        await task
        raise


async def call_with_upload(argv, transfer=None, *, on_interrupt=None):
    process = await asyncio.create_subprocess_exec(*argv)
    return await wait_with_upload(process, transfer, on_interrupt)


async def wait_with_upload(process, transfer, on_interrupt=None):
    copy_failure = None
    try:
        if transfer is None:
            return await process.wait()
        finished = asyncio.create_task(process.wait())
        try:
            await asyncio.wait((finished, transfer), return_when=asyncio.FIRST_COMPLETED)
            if not transfer.done():
                return finished.result()
            copy_failure = transfer.result()
        finally:
            finished.cancel()
            await asyncio.gather(finished, return_exceptions=True)
        # Sample immediately before the decision to stop SSH.
        return process.returncode
    finally:
        if process.returncode is None:
            if on_interrupt:
                on_interrupt()
            await stop_process(process, grace=1)
        if copy_failure is not None:
            await write_diagnostic_async(outcome("Copy failed", copy_failure))


def session_refused(log):
    # A channel-open refusal precedes SSH reading stdin. Other disconnects
    # after authentication may have already consumed pipe input or typeahead.
    return re.search(rb"mux_client_request_session(?:\(\))?:.*session request failed: "
                     rb"Session open refused by peer\s*$", log, re.MULTILINE) is not None


def ssh_outcome(status, log_path, on_final_ssh_exit=None):
    log = log_tail(log_path) if status is not None and (status == 255 or status < 0) else b""
    if on_final_ssh_exit:
        on_final_ssh_exit(status)
    return 1 if status is None else status, log



async def call_command_ssh(argv, log_path, transfer, *, terminal=False, on_final_ssh_exit=None):
    status = None
    interrupted = False

    def interrupt_terminal():
        nonlocal interrupted
        interrupted = True

    # Preserve OpenSSH's own restore on ordinary exit, including suspend/resume.
    with terminal_settings(terminal, restore_if=lambda: interrupted or status is None or status < 0):
        status = await call_with_upload(argv, transfer, on_interrupt=interrupt_terminal)
    return ssh_outcome(status, log_path, on_final_ssh_exit)


def open_progress_terminal(resources):
    """Reserve an isolated SSH terminal when the caller's tty can be reopened."""
    handles = resources.enter_context(ExitStack())

    def own(fd):
        handles.callback(os.close, fd)
        return fd

    try:
        flags = os.O_NONBLOCK | os.O_NOCTTY
        output = own(os.open(os.ttyname(1), os.O_WRONLY | flags))
        master, slave = os.openpty()
        master_tty = handles.enter_context(os.fdopen(master, "rb", buffering=0))
        slave = handles.enter_context(os.fdopen(slave, "rb", buffering=0))
        os.set_blocking(master, False)
        return output, master_tty, slave
    except OSError:
        handles.close()
        return None


async def interactive_ssh(argv, transfer, marker, run, channels, log_path, on_final_ssh_exit, input_forwarded):
    """Keep the launcher and OpenSSH from drawing on the terminal concurrently."""
    loop = asyncio.get_running_loop()

    async def ready(fd, *, writing=False, until=None):
        future = loop.create_future()

        def wake(*_):
            if not future.done():
                future.set_result(None)

        add, remove = (loop.add_writer, loop.remove_writer) if writing else (loop.add_reader, loop.remove_reader)
        add(fd, wake)
        if until is not None:
            until.add_done_callback(wake)
        try:
            await future
        finally:
            remove(fd)
            if until is not None:
                until.remove_done_callback(wake)

    async def read(fd, *, until=None):
        while True:
            try:
                return os.read(fd, 65536)
            except BlockingIOError:
                # After SSH exits, drain queued bytes without waiting for an
                # unrelated holder of the private terminal to close its fd.
                if until is not None and until.done():
                    return b""
                await ready(fd, until=until)
            except OSError as exc:
                if exc.errno == errno.EIO:  # Last slave descriptor closed.
                    return b""
                raise

    async def write(fd, data, *, abort=None):
        data = memoryview(data)
        while data:
            try:
                data = data[os.write(fd, data):]
            except BlockingIOError:
                if abort is not None and abort.done():
                    return
                await ready(fd, writing=True, until=abort)

    output, master_tty, slave = channels
    master = master_tty.fileno()
    with terminal_settings(True) as (user_fd, modes):
        def copy_window_size():
            # struct winsize includes pixel width and height after rows and columns.
            size = fcntl.ioctl(user_fd, termios.TIOCGWINSZ, bytes(8))
            fcntl.ioctl(master, termios.TIOCSWINSZ, size)

        try:
            termios.tcsetattr(slave, termios.TCSANOW, modes)
            copy_window_size()
            shared_stderr = sys.stderr is not None and sys.stderr.isatty() and os.path.samestat(os.fstat(1), os.fstat(2))
            # Make this the SSH client's controlling tty as well as its stdin.
            attach = ("import fcntl, os, sys, termios\n"
                      "try:\n"
                      "    fcntl.ioctl(0, termios.TIOCSCTTY, 0)\n"
                      "    os.execvp(sys.argv[1], sys.argv[1:])\n"
                      "except OSError:\n"
                      "    sys.exit(255)")
            child = await asyncio.create_subprocess_exec(sys.executable, "-I", "-S", "-c", attach, *argv,
                                                         stdin=slave, stdout=slave, stderr=slave if shared_stderr else None,
                                                         start_new_session=True)
        finally:
            slave.close()

        previous_winch = getsignal(SIGWINCH)

        def resize(number, frame):
            if not master_tty.closed:
                with suppress(OSError, termios.error):
                    copy_window_size()
                    os.kill(child.pid, SIGWINCH)
            if callable(previous_winch):
                previous_winch(number, frame)

        attached = False

        def attach_terminal():
            nonlocal attached
            if not attached:
                attached = True
                # Preserve normal input and signals until SSH takes ownership.
                # Then pass bytes unchanged, including the last bytes of output.
                with suppress(termios.error):
                    tty.setraw(user_fd, termios.TCSANOW)
                    raw = termios.tcgetattr(user_fd)
                    raw[6][termios.VMIN] = 0  # A terminal flush may race readiness.
                    termios.tcsetattr(user_fd, termios.TCSANOW, raw)

        async def forward_input():
            # Preserve canonical typeahead until SSH takes over. A caller
            # already in raw mode needs immediate byte-for-byte forwarding.
            while not attached and modes[3] & termios.ICANON and termios.tcgetattr(master) == modes:
                await asyncio.sleep(.02)
            attach_terminal()
            while True:
                await ready(user_fd)
                data = await read(user_fd)
                if not data:
                    return
                input_forwarded.set()
                await write(master, data)

        active = False

        async def startup_output(data):
            if data:
                run.pause_display()
                await write(output, data, abort=disconnected)
                if data.endswith(b"\n"):
                    run.resume_after_line()

        async def forward_output():
            nonlocal active
            tail = b""
            while data := await read(master, until=session):
                attach_terminal()
                if not active:
                    data = tail + data
                    prefix, found, remainder = data.partition(marker)
                    if not found:
                        start = data.rfind(marker[:1])
                        if start >= 0 and marker.startswith(data[start:]):
                            data, tail = data[:start], data[start:]
                        else:
                            tail = b""
                        await startup_output(data)
                        continue
                    await startup_output(prefix)
                    active = True
                    run.end_setup(0)
                    await run.finish_display()
                    data = remainder
                await write(output, data, abort=disconnected)
            if not active:
                await startup_output(tail)

        disconnected = loop.create_future()

        async def wait_for_ssh():
            status = await wait_with_upload(child, transfer)
            outcome = ssh_outcome(status, log_path, on_final_ssh_exit)
            _, log = outcome
            # Keep output from an orderly exit available even while the VM is
            # being released. A lost session must not hang on a full terminal.
            # The exit-status packet can precede both channel close and transport loss.
            closed = b"mux_master_session_cleanup_cb" in log and b"Received exit status from master 255" in log
            if status is None or status < 0 or status == 255 and not closed:
                disconnected.set_result(None)
            return outcome

        session = asyncio.create_task(wait_for_ssh())
        console = asyncio.create_task(forward_output())
        keyboard = asyncio.create_task(forward_input())
        signal(SIGWINCH, resize)
        try:
            try:
                await asyncio.gather(session, console)
            except OSError as exc:
                if exc.errno != errno.EIO or not console.done() or console.exception() is not exc:
                    raise
                # Propagate the output hangup to OpenSSH and its mux master.
                # Only SSH can report whether the remote command already exited.
                keyboard.cancel()
                await asyncio.gather(keyboard, return_exceptions=True)
                master_tty.close()
                await session
            outcome = session.result()
            if not active:
                run.end_setup(outcome[0])
                await run.finish_display()
            return outcome
        finally:
            signal(SIGWINCH, previous_winch)
            tasks = (session, console, keyboard)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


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


def log_tail(path):
    try:
        with path.open("rb") as log:
            log.seek(max(0, path.stat().st_size - 16_384))
            return log.read(16_384)
    except OSError:
        return b""


async def serve_plan(listener, plan, attempted, claimed, run):
    peer, _ = await asyncio.get_running_loop().sock_accept(listener)
    listener.close()
    stream, replies = await asyncio.open_unix_connection(sock=peer, limit=16 * 1024 * 1024)
    try:
        data = json.dumps(plan, separators=(",", ":")).encode()
        attempted.set()  # Once these bytes leave the launcher the pipeline may run.
        replies.write(str(len(data)).encode() + b"\n" + data)
        await replies.drain()
        claimed.set_result(await stream.read(1) == b"1")
        if not claimed.result():
            return
        while line := await stream.readline():
            event = json.loads(line)
            if event is None:
                await run.finish_display()
                replies.write(b"1")
                await replies.drain()
            else:
                run.setup_event(*event)
    finally:
        if not claimed.done():
            claimed.set_result(False)
        replies.close()
        with suppress(OSError):
            await replies.wait_closed()


def with_remote_shutdown(payload, endpoint, prefix=None, *, drive=False):
    shutdown = shlex.join(["python3", "-P", "-c", files("oncolab").joinpath("shutdown.py").read_text()])
    warning = outcome("VM release unconfirmed", f"Could not start the shutdown helper for VM {endpoint!r}.")
    on_exit = f'(cd / && {shutdown} "$PPID") </dev/null >/dev/null 2>&1 || echo {shlex.quote(warning)} >&2'
    if prefix:
        plan_socket = shlex.quote(prefix + "-plan.sock")
        cleanup = ["rm", "-rf", "--", prefix + "-copies.sock"]
        if drive:
            cleanup.append(prefix + "-drive")
        # Scrub owned data even if the runner was killed. Its removed plan
        # socket marks the point at which this shell took over VM shutdown.
        on_exit = (shlex.join(cleanup) + f'\nif [ -S {plan_socket} ]; then rm -f -- {plan_socket}; '
                   f'else {on_exit}; fi')
    return "trap " + shlex.quote(on_exit) + " 0\n" + payload


def pack_runner(source):
    # OpenSSH passes the static runner to the login shell in one argument.
    # Keep the static part small enough for Linux's per-argument limit.
    encoded = base64.b64encode(zlib.compress(source.encode("utf-8"))).decode("ascii")
    return f"import base64,zlib;exec(zlib.decompress(base64.b64decode({encoded!r})))"


async def reverse_port(ssh, target, port):
    argv = [*ssh, "-o", "ProxyCommand=false", "-O", "forward",
            "-R", f"127.0.0.1:0:127.0.0.1:{port}", target]
    try:
        async with asyncio.timeout(10):
            result = await command_result(argv)
    except TimeoutError:
        raise SSHBootstrapError(255, b"Connection timed out") from None
    except OSError as exc:
        raise SSHBootstrapError(255, b"SSH reverse port forwarding failed.", retry=False) from exc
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
                      copies=(), task_copies=None, store=None, debug=False, connect_label=CONNECTING,
                      timings=False, finish_connect=None, volumes=None, on_connect_end=lambda _when: None, vm=None):
    proxy, identity, public = ssh_options(name, store)
    ssh_host = "root@colab-runtime"
    remote_prefix = "/dev/shm/oncolab-" + secrets.token_hex(12)
    remote = "\n".join((f"_ONCOLAB_DEBUG = {debug!r}", inspect.getsource(diagnostics), inspect.getsource(processes),
                        inspect.getsource(expand_profile_env), files("oncolab").joinpath("remote.py").read_text()))
    labels = preparation_labels(config, bool(copies), volumes.plans if volumes else None)
    config = dict(config)
    ports = config.pop("ports", ())
    config["setup"] = {name: dict(step) for name, step in config["setup"].items()}
    transfers = FileTransfers()
    def stream_large(key, value):
        encoded = json.dumps(value, separators=(",", ":")).encode()
        if len(encoded) <= 16384:
            return False
        transfers.sources[key] = encoded
        return True

    if stream_large("env", config.get("env", {})):
        del config["env"]
        config["fetch_env"] = True
    command_data = [[*config.pop("entrypoint", ()), *command], config.pop("command_env", {}),
                    config.pop("profile_command_env", {})]
    if stream_large("command", command_data):
        config["fetch_command"] = True
    else:
        config["command_data"] = command_data
    for number, step in enumerate(config["setup"].values()):
        key = f"actions-{number}"
        actions = {k: step[k] for k in ("argv", "start", "ready", "skip_if", "teardown") if k in step}
        if stream_large(key, actions):
            step.update(dict.fromkeys(actions), action_source=key)
    if copies:
        config["archive"] = transfers.archive([(source, target, None) for source, target in copies])
        config["copy_supplies_workdir"] = any(Path(config["workdir"]).is_relative_to(target) for _, target in copies)
    for task_name, entries in (task_copies or {}).items():
        step = config["setup"][task_name]
        archives = [entry for entry in entries if entry[1] != "-"]
        if archives:
            step["archive"] = transfers.archive(archives)
        for source, target, _ in entries:
            if target == "-":
                step["input"] = transfers.input_file(source)
    has_archives = "archive" in config or any("archive" in step for step in config["setup"].values())
    if has_archives:
        config["copy_helper"] = files("oncolab").joinpath("copy.py").read_text()
    if rclone_ini is not None:
        async def drive_config():
            data = await rclone_ini() if callable(rclone_ini) else rclone_ini
            if isinstance(data, str):
                data = data.encode()
            return len(data).to_bytes(8, "big") + data
        drive_key = secrets.token_hex(24)
        config["drive_key"] = drive_key
        transfers.sources[drive_key] = drive_config
    if volumes:
        config["volume_helper"] = files("oncolab").joinpath("volume_hook.py").read_text()
        for number, (volume_name, volume) in enumerate(volumes.plans.items()):
            key = f"volume-{number}"
            async def open_port(volume_name=volume_name):
                local_port = await asyncio.shield(volumes.ports[volume_name])
                if isinstance(local_port, str):
                    return f"1 {local_port}".encode()
                try:
                    port = await reverse_port(ssh, ssh_host, local_port)
                except SSHBootstrapError as exc:
                    return f"{exc.status} {exc.reason}".encode()
                return str(port).encode()
            transfers.sources[key] = open_port
            config["setup"][volume_name]["volume"] = [key, volume["target"], "ro" if volume["read_only"] else "rw"]
    tty = "-t" if sys.stdin.isatty() and sys.stdout.isatty() else "-T"
    live_payload = terminal and tty == "-t"
    timings = timings and sys.stderr is not None
    config["debug"] = debug
    trust = (["-o", "StrictHostKeyChecking=yes", "-o", f"UserKnownHostsFile={known_hosts}"]
             if known_hosts else ["-o", "StrictHostKeyChecking=no", "-o", f"UserKnownHostsFile={os.devnull}"])
    async with AsyncExitStack() as resources:
        tmp = resources.enter_context(TemporaryDirectory(prefix="oc-", dir="/tmp"))
        ssh = ["ssh", "-F", os.devnull, "-S", f"{tmp}/ssh", "-o", "LogLevel=ERROR", "-A" if forward else "-a"]
        # Keep proxy diagnostics out of the user command’s stderr.
        proxy_log = Path(tmp) / "proxy-ssh.log"
        proxy_log.touch(mode=0o600)
        proxy_command = f"{shlex.join(proxy)} 2> {shlex.quote(str(proxy_log))}"
        # Let the command client exit even if a forwarded TCP connection is
        # still open. Its local master owns the forwards until launch cleanup.
        async def close_forwards():
            if Path(f"{tmp}/ssh").exists():
                with suppress(OSError, TimeoutError):
                    await command_result([*ssh, "-O", "exit", ssh_host], timeout=3)
        resources.push_async_callback(close_forwards)
        connect_options = [*identity, "-M", "-o", "ControlPersist=1",
                           "-o", "ConnectTimeout=30", "-o", "ConnectionAttempts=1",
                           "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3",
                           "-o", "ProxyCommand=" + proxy_command.replace("%", "%%"), *trust]
        connect_options.extend(("-o", "ExitOnForwardFailure=yes"))
        if transfers.sources:
            local_socket = f"{tmp}/copies.sock"
            await transfers.start(local_socket)
            resources.push_async_callback(transfers.close)
            connect_options.extend(("-R", f"{remote_prefix}-copies.sock:{local_socket}"))
        local_socket = f"{tmp}/plan.sock"
        plan_socket = remote_prefix + "-plan.sock"
        listener = resources.enter_context(closing(socket.socket(socket.AF_UNIX)))
        listener.bind(local_socket)
        listener.listen(1)
        listener.setblocking(False)
        connect_options.extend(("-R", f"{plan_socket}:{local_socket}"))

        # OpenSSH runs LocalCommand after authentication and forward setup.
        # It signals locally without an extra round trip or reading SSH stdin.
        connected = asyncio.get_running_loop().create_future()
        pipe = f"{tmp}/connected"
        os.mkfifo(pipe, 0o600)
        fd = os.open(pipe, os.O_RDWR | os.O_NONBLOCK)
        resources.callback(os.close, fd)
        loop = asyncio.get_running_loop()

        def authenticated():
            loop.remove_reader(fd)
            connected.set_result(monotonic())

        loop.add_reader(fd, authenticated)
        resources.callback(loop.remove_reader, fd)
        connect_options.extend(("-o", "PermitLocalCommand=yes", "-o", f"LocalCommand=echo > {pipe}"))
        for local, remote_port in ports:
            connect_options.extend(("-L", f"127.0.0.1:{local}:127.0.0.1:{remote_port}"))
        terminal_connect = False
        if terminal and public:
            advertised = public.read_bytes().split()[:2]
            try:
                async with asyncio.timeout(2):
                    keys = (await command_result(["ssh-add", "-L"])).stdout.splitlines()
                terminal_connect = bool(advertised) and any(key.split()[:2] == advertised for key in keys)
            except (OSError, TimeoutError):
                pass  # Let the native SSH prompt handle unavailable agent keys.
            private = public.with_suffix("")
            if not terminal_connect and private.is_file():
                try:
                    async with asyncio.timeout(2):
                        key = await command_result(["ssh-keygen", "-y", "-P", "", "-f", str(private)])
                    terminal_connect = key.returncode == 0
                except (OSError, TimeoutError):
                    pass
        if terminal_connect:
            connect_options.extend(("-o", "BatchMode=yes"))
        channels = open_progress_terminal(resources) if live_payload else None
        config["progress"] = bool(channels) or timings
        if channels:
            config["terminal_handoff"] = "\x1e" + secrets.token_hex(24).upper() + "\x1f"
        payload = shlex.join(["uv", "run", "--no-project", "python3", "-c", pack_runner(remote),
                              remote_prefix, str(int(color))])
        payload = ("command -v uv >/dev/null || { echo '[Setup could not start] uv is not available on the Colab VM.' >&2; exit 127; }\n"
                   + payload)
        payload = with_remote_shutdown(payload, vm.endpoint if vm and vm.endpoint else name, remote_prefix,
                                       drive=bool(config.get("mounts")))
        ssh_log = Path(tmp) / "ssh.log"
        argv = [*ssh, *connect_options, "-o", "IgnoreUnknown=LogVerbose",
                "-o", "LogVerbose=*:mux_client_request_session():*,*:mux_master_session_cleanup_cb():*", "-E", str(ssh_log), tty, ssh_host, payload]

        claimed = loop.create_future()
        input_forwarded = Event()

        def finish_ssh(status):
            if vm and attempted.is_set():
                if status is None or not 0 <= status < 255:
                    vm.finish()
                else:
                    claimed.add_done_callback(lambda ack: vm.finish(status if ack.result() else None))

        async def launch(run):
            if channels:
                call = interactive_ssh(argv, transfers.failure, config["terminal_handoff"].encode(), run,
                                       channels, ssh_log, finish_ssh, input_forwarded)
            else:
                call = call_command_ssh(argv, ssh_log, transfers.failure, terminal=tty == "-t",
                                        on_final_ssh_exit=finish_ssh)
            session = asyncio.create_task(call)
            serving = None
            try:
                await run_step(connect_label, lambda: asyncio.wait((connected, session), return_when=asyncio.FIRST_COMPLETED),
                               terminal_connect, color, labels=labels)
                if connected.done():
                    when = connected.result()
                    on_connect_end(when)
                    if finish_connect:
                        await finish_connect(True, when)
                    run.begin_setup(when)
                    serving = asyncio.create_task(serve_plan(listener, config, attempted, claimed, run))
                    await asyncio.wait((session, serving), return_when=asyncio.FIRST_COMPLETED)
                    if not session.done() and not attempted.is_set():
                        serving.result()  # SSH is still waiting for the plan.
                status, log = await session
                if not attempted.is_set() and status in (-SIGINT, 130):
                    raise KeyboardInterrupt
                if attempted.is_set() and 0 <= status < 255:
                    await claimed  # Drain the acknowledgement even when SSH exits immediately.
                if not connected.done() or (status == 255 and not attempted.is_set() and session_refused(log)):
                    raise SSHBootstrapError(status, log + b"\n" + log_tail(proxy_log),
                                            retry=False if input_forwarded.is_set() else None)
                if status == 255:
                    run.end_setup(status)
                    await run.finish_display()
                    await show_ssh_error(log, debug)
                elif status:
                    run.end_setup(status)
                return status
            finally:
                pending = [session] + ([serving] if serving else [])
                for task in pending:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)

        return await progress_async(launch, bool(channels), color, labels=labels, setup=True, timings=timings)


def ssh_failure_reason(text, status):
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
    if bridge := re.search(r"(?m)^\[colab\] WebSocket upgrade rejected \(HTTP (\d{3})\):", text):
        return f"Colab SSH bridge returned HTTP {bridge[1]}.", False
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
    )
    fallback = (f"OpenSSH terminated by signal {-status}." if status < 0 else f"OpenSSH exited with status {status}.")
    return next((message for marker, message in transient if marker in text), fallback), False


class SSHBootstrapError(Exception):
    def __init__(self, status, stderr, *, retry=None):
        self.status = status
        self.stderr = stderr
        text = (stderr or b"").decode(errors="replace")
        self.reason, self.rejected = ssh_failure_reason(text, status)
        # Non-255 positive exits report a remote stage failure. A generic
        # 255 gives no such evidence; reconnect to the same allocated VM.
        self.retry = ((status == 255 or status < 0) and not self.rejected
                      if retry is None else retry)


async def show_ssh_error(stderr, debug, *, status=255):
    text = (stderr or b"").decode(errors="replace")
    message, _ = ssh_failure_reason(text, status)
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
        return asyncio.run(run_until_signal(command_line(parser, args, command)))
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


async def command_line(parser, args, command):
    try:
        config, rclone_path, known_hosts = parse_plan(
            args.config, cli_mounts=args.mount, cli_ports=args.publish, cli_volumes=args.volume,
            profile=args.profile[0] if args.profile else None, cli_needs=args.needs)
        config["command_env"] = parse_env(args.env)
        if profile_command_env := config.get("profile_command_env"):
            for name in config["command_env"]:
                profile_command_env.pop(name, None)
        copies, task_groups = prepare_copies(config, args.copy, args.copy_to)
        ini = None
        if config["mounts"]:
            async def load_config():
                path = rclone_path or await default_rclone_config()
                return await asyncio.to_thread(read_rclone_config, path)

            guarded = {step.get("mount") for step in config["setup"].values() if "skip_if" in step}
            ini = await load_config() if args.mount or config["mounts"].keys() - guarded else load_config
    except (ValueError, OSError) as exc:
        parser.error(str(exc))
    color = not os.environ.get("NO_COLOR")
    terminal = sys.stdout.isatty() and os.environ.get("TERM", "dumb") != "dumb"
    return await execute_async(args, command, config, ini, known_hosts, copies, task_groups,
                   terminal, color, None, volumes=config.pop("volumes", {}))


async def retry_ssh(name, args, config, ini, known_hosts, command, copies, task_groups, terminal, color, store, attempted,
              *, volumes=None, vm=None):
    labels = preparation_labels(config, bool(copies), volumes.plans if volumes else None)
    connection = AllocationLabel()
    wait = AllocationLabel()
    number = 0
    had_ssh_failure = False
    started = monotonic()
    timing_output = None
    connect_end = None

    def record_connect_end(when):
        nonlocal connect_end
        connect_end = when

    async def finish_connect(ok, connected_at=None):
        nonlocal timing_output
        if not args.timings:
            return
        if timing_output is None:
            end = connect_end if connected_at is None else connected_at
            rows = completed_rows(
                [(0, CONNECTING, started, monotonic() if end is None else end, int(not ok))],
                labels, color)
            timing_output = asyncio.create_task(diagnostic_bytes_async(rows))
        # Preserve the retained row if cancellation interrupts its writer.
        await asyncio.shield(timing_output)

    try:
        while True:
            number += 1
            count = f"{number}/{args.attempts}" if args.attempts else str(number)
            prefix = f"SSH · attempt {count}"
            connection.state = (CONNECTING, "", None, prefix)
            try:
                return await run_session(name, config, ini, known_hosts, command,
                                   args.forward_agent, terminal, color, attempted, copies=copies,
                                   store=store, debug=args.debug, task_copies=task_groups,
                                   connect_label=connection, timings=args.timings, finish_connect=finish_connect,
                                   **({"volumes": volumes} if volumes else {}),
                                   on_connect_end=record_connect_end, vm=vm)
            except SSHBootstrapError as exc:
                had_ssh_failure = True
                if attempted.is_set():
                    raise
                if not exc.retry or (args.attempts and number >= args.attempts):
                    await finish_connect(False)
                    await show_ssh_error(exc.stderr, args.debug, status=exc.status)
                    return exc.status
                delay = min(120, args.retry_backoff * 2 ** min(number - 1, 16))
                if delay:
                    wait.state = (WAITING, exc.reason, monotonic() + delay, prefix)

                    async def backoff():
                        try:
                            await asyncio.sleep(delay)
                        finally:
                            record_connect_end(monotonic())

                    await run_step(wait, backoff, terminal, color, labels=labels)
    except asyncio.CancelledError:
        # A sibling may cancel a healthy first attempt. Only retain an SSH
        # outcome already observed (including a failed attempt in backoff).
        if had_ssh_failure or timing_output is not None:
            await finish_connect(False)
        raise
    except BaseException:
        await finish_connect(False)
        raise


def execute(args, command, config, ini, known_hosts, copies, task_groups, terminal, color, store, *,
            volumes=None):
    return asyncio.run(run_until_signal(execute_async(
        args, command, config, ini, known_hosts, copies, task_groups, terminal, color, store, volumes=volumes)))


async def execute_async(args, command, config, ini, known_hosts, copies, task_groups, terminal, color, store, *,
                        volumes=None):
    attempted = Event()
    allocating = True
    status = 1
    labels = preparation_labels(config, bool(copies), volumes)
    try:
        async with exporting_volumes(volumes, color, attempted) as exports, AsyncExitStack() as resources:
            if store is None:
                directory = resources.enter_context(TemporaryDirectory(prefix="oncolab-session-"))
                store = Path(directory) / "sessions.json"
            vm = VMSession(store, color, debug=args.debug)
            try:
                name, allocation_status = await allocate(args, terminal, color, store, labels)
                allocating = False
                if not name:
                    return allocation_status
                vm.capture()
                status = await retry_ssh(name, args, config, ini, known_hosts, command, copies, task_groups, terminal,
                                         color, store, attempted, volumes=exports, vm=vm)
                if attempted.is_set() and status < 0:
                    await write_diagnostic_async(outcome("SSH outcome unconfirmed",
                        "The remote command may have run; it was not retried.", color=color))
            finally:
                await finish_cleanup(vm.finish())
    except asyncio.CancelledError:
        echo = allocating and terminal and sys.stdin.isatty() and termios.tcgetattr(sys.stdin)[3] & termios.ECHO
        await write_diagnostic_async(cancel_footer(echo, color))
        raise
    except LocalVolumeError as exc:
        for name, (reason, started, ended) in exc.failures.items():
            if args.timings:
                label = f"Starting local NFS export {name}…" if name else "Starting local NFS exports…"
                await diagnostic_bytes_async(completed_rows([(0, label, started, ended, 1)], labels, color))
            await write_diagnostic_async(outcome("Local volume setup failed", reason, color=color))
    except (AllocationError, OSError) as exc:
        await write_diagnostic_async(outcome("Could not start session", str(exc), color=color))
    except Exception as exc:
        await write_diagnostic_async(outcome("oncolab failed", "Unexpected internal error. Use --debug for details.", color=color))
        if args.debug:
            await write_diagnostics_async(debug_details(exc))
    return status if status >= 0 else 128 - status
