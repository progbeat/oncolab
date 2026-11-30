"""Private control socket for a setup owner and a native SSH command channel."""

import asyncio
import base64
import http.client
import json
import os
from pathlib import Path
import socket
import select
import signal as signals
import subprocess as sp
import sys
import termios
from threading import Event, Thread
import time

if __package__:
    from .env import expand_profile_env


SETUP_LISTENING = b"oncolab-setup-listening\n"
ARM_SETUP = b"oncolab-setup-arm\n"
SETUP_ARMED = b"oncolab-setup-armed\n"
COMMAND_GATE_READY = b"1"
CONTROL_LIMIT = 16 * 1024 * 1024


def cancelled_setup_frame(nonce):
    return b"oncolab-setup-cancelled:" + nonce.encode("ascii")


def signal_owner(path, signum):
    # Pin the process while checking its identity from the private setup directory.
    identity = Path(path).with_name("owner")
    deadline = time.monotonic() + 2
    while not identity.exists() and time.monotonic() < deadline:
        time.sleep(.05)
    pid, start = identity.read_text().split()
    pid = int(pid)
    fd = os.pidfd_open(pid)
    try:
        if Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[19] != start:
            raise ProcessLookupError("Setup owner is no longer running")
        signals.pidfd_send_signal(fd, signum)
    finally:
        os.close(fd)


def packet(*fields):
    return (json.dumps(fields, separators=(",", ":")) + "\n").encode()


async def stdin_packets():
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader(limit=CONTROL_LIMIT)
    transport, _ = await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader), sys.stdin.buffer)
    return reader, transport


class SetupGate:
    def __init__(self, path):
        self.listener = socket.socket(socket.AF_UNIX)
        self.listener.setblocking(False)
        try:
            self.listener.bind(str(path))
            self.listener.listen(1)
        except BaseException:
            self.listener.close()
            raise
        self.peer = None
        self.command_admitted = False
        self.pending = []

    async def accept(self):
        loop = asyncio.get_running_loop()
        ready = asyncio.Event()
        fd = self.listener.fileno()
        loop.add_reader(fd, ready.set)
        try:
            await asyncio.wait_for(ready.wait(), 20)
            self.accept_pending()
        finally:
            loop.remove_reader(fd)

    def accept_pending(self):
        # Keep the queued connection available if SIGINT interrupts the wait.
        self.peer, _ = self.listener.accept()
        self.peer.setblocking(True)
        for item in self.pending:
            self.peer.sendall(item)
        self.pending.clear()

    def send(self, *fields):
        item = packet(*fields)
        if self.peer is not None:
            self.peer.sendall(item)
        else:
            self.pending.append(item)

    def close(self):
        self.listener.close()
        if self.peer is not None:
            self.peer.close()

    def finish_diagnostics(self, interrupted):
        self.send("end-diagnostics")
        buffer = bytearray()
        ack = receive(self.peer, buffer)
        if interrupted and ack == ["exit", 130]:
            # A cancellation acknowledgement can cross the payload's own exit.
            ack = receive(self.peer, buffer)
        if ack != ["drained"]:
            raise ValueError("Invalid teardown acknowledgement")

    def receive_status(self, interrupted, *, on_cancel=None):
        buffer = bytearray()
        child = None
        exited = False
        interactive_admitted = False
        cancel_at = None
        try:
            while True:
                if (signum := interrupted()) and cancel_at is None:
                    if on_cancel is not None:
                        on_cancel()
                    cancel_at = time.monotonic()
                    if self.command_admitted:
                        self.send("cancel", signum)
                    else:
                        self.send("cancel")
                if cancel_at is not None and time.monotonic() - cancel_at >= 4:
                    raise ConnectionError("SSH command did not acknowledge cancellation")
                data = receive(self.peer, buffer, .1)
                if data is None:
                    continue
                kind, value = data
                if kind == "started" and child is None:
                    pid, interactive = value
                    if type(interactive) is not bool:
                        raise ValueError("Invalid command terminal state")
                    child = CommandHandle(pid)
                    if cancel_at is None:
                        # Only "go" can start the command. Close the early
                        # stop window before the last interrupt check.
                        self.command_admitted = True
                        if interrupted():
                            self.command_admitted = False
                        else:
                            interactive_admitted = interactive
                            self.send("go")
                elif kind == "exit" and type(value) is int and 0 <= value <= 255:
                    exited = True
                    return (128 + interrupted()) if interrupted() else value
                elif kind == "unconfirmed":
                    raise CommandStateUnknown("Could not confirm that the command stopped")
                else:
                    raise ValueError("Invalid command status")
        finally:
            if child is not None:
                try:
                    if not exited:
                        child.stop()
                        if interactive_admitted:
                            # Killing the shell's group does not establish
                            # that other terminal job-control groups stopped.
                            raise CommandStateUnknown("Could not confirm that the interactive command stopped")
                finally:
                    child.close()


class CommandStateUnknown(RuntimeError):
    """Do not release mounts or the VM while a command might still be using them."""


class CommandHandle:
    def __init__(self, pid):
        if type(pid) is not int or pid <= 0:
            raise ValueError("Invalid command process")
        self.pid = pid
        self.fd = None
        self.gone = False
        try:
            self.fd = os.pidfd_open(pid)
        except ProcessLookupError:
            self.gone = True
        except (AttributeError, OSError):
            # Non-Linux tests or a kernel lacking pidfds: don't guess about
            # process identity if the supervising channel disappears.
            pass

    def stop(self):
        if self.gone:
            return
        if self.fd is None:
            raise CommandStateUnknown("Could not confirm that the command stopped")
        try:
            # The admitted process is its own group leader. Stop its
            # descendants in that group as well, not just the leader.
            signal_command_group(self.pid, signals.SIGTERM)
            if not select.select([self.fd], [], [], 1)[0]:
                signal_command_group(self.pid, signals.SIGKILL)
            else:
                # The leader may exit before children that ignored TERM.
                signal_command_group(self.pid, signals.SIGKILL)
            if select.select([self.fd], [], [], 2)[0]:
                return
        except OSError as exc:
            raise CommandStateUnknown("Could not confirm that the command stopped") from exc
        raise CommandStateUnknown("Could not confirm that the command stopped")

    def close(self):
        if self.fd is not None:
            os.close(self.fd)


def receive(peer, buffer, timeout=None):
    deadline = None if timeout is None else time.monotonic() + timeout
    while b"\n" not in buffer:
        remaining = None if deadline is None else max(0, deadline - time.monotonic())
        if not select.select([peer], [], [], remaining)[0]:
            return None
        block = peer.recv(65536)
        if not block:
            raise ConnectionError("SSH setup control socket closed")
        buffer.extend(block)
        if len(buffer) > CONTROL_LIMIT:
            raise ValueError("SSH setup message too large")
    i = buffer.index(b"\n")
    line = bytes(buffer[:i])
    del buffer[:i+1]
    return json.loads(line)


async def observe_setup(run, peer, buffer, live):
    loop = asyncio.get_running_loop()
    output = []
    finished = None

    async def read():
        while b"\n" not in buffer:
            block = await loop.sock_recv(peer, 65536)
            if not block:
                raise ConnectionError("SSH setup channel closed")
            buffer.extend(block)
            if len(buffer) > CONTROL_LIMIT:
                raise ValueError("SSH setup message too large")
        i = buffer.index(b"\n")
        line = bytes(buffer[:i])
        del buffer[:i + 1]
        return json.loads(line)

    while True:
        kind, *fields = await read()
        if kind == "setup-finish":
            finished = fields
        elif kind.startswith("setup-"):
            run.setup_event(kind, *fields)
        elif kind == "diag":
            if live:
                output.append(fields[0])
            else:
                pipeline_stderr(base64.b64decode(fields[0]))
        elif kind == "end-output":
            result = await read()
            if finished is not None:
                ended, status = finished
                run.setup_event("setup-finish", ended, status if result[0] == "run" else status or 1)
            return output, result
        else:
            raise ValueError("Invalid setup event")


class CleanupAbandoned(Exception):
    """The interactive gate stopped waiting for the owner."""


def pipeline_stderr(data, *, deadline=None, wait_on_block=False):
    try:
        pending = memoryview(data)
        fd = sys.stderr.fileno()
        blocking = deadline is not None and os.get_blocking(fd)
        if blocking:
            os.set_blocking(fd, False)
        try:
            while pending:
                if deadline is not None:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0 or not select.select([], [fd], [], remaining)[1]:
                        raise CleanupAbandoned("[Cleanup wait timed out]")
                try:
                    written = os.write(fd, pending)
                except BlockingIOError:
                    if deadline is None:
                        if not wait_on_block:
                            raise
                        select.select([], [fd], [])
                    continue
                if not written:
                    break
                pending = pending[written:]
        finally:
            if blocking:
                os.set_blocking(fd, True)
    except (OSError, ValueError):
        pass


def cancellation_notice(message):
    try:
        pipeline_stderr((message + "\n").encode(), deadline=time.monotonic() + .05)
    except CleanupAbandoned:
        pass


def write_cleanup_diagnostic(data, done):
    try:
        pipeline_stderr(data, wait_on_block=True)
    finally:
        done.set()


class CleanupInterrupts:
    """Carry native SIGINT state from the PTY handoff through cleanup."""

    def __init__(self, seconds):
        self.seconds = seconds
        self.deadline = None
        self.abandoned = False
        self.previous = None

    def note(self, *_):
        if self.deadline is None:
            self.deadline = time.monotonic() + self.seconds
        else:
            self.abandoned = True

    def start(self, status=0):
        if self.seconds is not None and self.previous is None:
            if status == 130:
                self.note()
            self.previous = signals.signal(signals.SIGINT, self.note)

    def stop(self):
        if self.previous is not None:
            signals.signal(signals.SIGINT, self.previous)
            self.previous = None

    def timeout(self):
        if self.seconds is None:
            return None
        if self.abandoned:
            raise CleanupAbandoned("[cancelled]")
        if self.deadline is None:
            return .1
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise CleanupAbandoned("[Cleanup wait timed out]")
        return min(.1, remaining)


def receive_cleanup(peer, buffer, *, cancelling=False, interrupt_timeout=None, interrupted=False,
                    cleanup_notice=None, interrupts=None):
    owns_interrupts = interrupts is None
    if owns_interrupts:
        interrupts = CleanupInterrupts(interrupt_timeout)
    interrupts.start(130 if interrupted or cancelling else 0)
    try:
        if interrupts.seconds is not None and cleanup_notice is not None:
            announce_gate_cleanup(cleanup_notice)
        while True:
            data = receive(peer, buffer, interrupts.timeout())
            if data is None:
                continue
            kind, *fields = data
            if kind == "status":
                return fields[0]
            if kind == "diag":
                stderr_bytes = base64.b64decode(fields[0])
                if interrupts.seconds is None:
                    pipeline_stderr(stderr_bytes)
                else:
                    written = Event()
                    Thread(target=write_cleanup_diagnostic, args=(stderr_bytes, written), daemon=True).start()
                    while not written.wait(interrupts.timeout()):
                        pass
            elif kind == "end-diagnostics":
                peer.sendall(packet("drained"))
            elif kind == "cancel":
                if fields:
                    command_signum(fields)
                if cancelling:  # The gate was interrupted before it could send an exit status.
                    peer.sendall(packet("exit", 130))
            elif not cancelling:
                raise ValueError("Invalid cleanup result")
    finally:
        if owns_interrupts:
            interrupts.stop()


COMMAND_ENTRY = r"""
import json, os, signal, sys
with os.fdopen(int(sys.argv[1]), "rb") as admission:
    raw = admission.read()
if not raw:
    raise SystemExit(130)
cwd, env, color = json.loads(raw)
args = sys.argv[2:]
try:
    os.chdir(cwd)
    # This Python trampoline reinstalls ignored signals after Popen resets
    # them. Restore the dispositions a direct Popen gives the user's command.
    for name in ("SIGPIPE", "SIGXFZ", "SIGXFSZ"):
        if (signum := getattr(signal, name, None)) is not None:
            signal.signal(signum, signal.SIG_DFL)
    os.execvpe(args[0], args, env)
except OSError as exc:
    heading = "[Command could not start]"
    if color and sys.stderr.isatty():
        heading = "\x1b[31m" + heading + "\x1b[0m"
    print(f"{heading} {args[0]}: {exc.strerror}.", file=sys.stderr)
    raise SystemExit(127 if isinstance(exc, FileNotFoundError) else 126) from None
"""


def signal_command_group(pid, signum):
    try:
        os.killpg(pid, signum)
    except ProcessLookupError:
        pass


def command_signum(fields):
    if (len(fields) != 1 or type(fields[0]) is not int
            or fields[0] not in (signals.SIGINT, signals.SIGHUP, signals.SIGTERM)):
        raise ValueError("Invalid command cancellation signal")
    return fields[0]


def stop_gate_command(child, signum):
    signal_command_group(child.pid, signum)
    try:
        child.wait(timeout=1)
    except sp.TimeoutExpired:
        pass
    # Even if the group leader exited, a child could still have ignored the signal.
    signal_command_group(child.pid, signals.SIGKILL)
    try:
        child.wait(timeout=2)
    except sp.TimeoutExpired as exc:
        raise CommandStateUnknown("Could not confirm that the command stopped") from exc


def foreground_group(fd, group, attrs=None):
    handler = signals.signal(signals.SIGTTOU, signals.SIG_IGN)
    try:
        os.tcsetpgrp(fd, group)
        if attrs is not None:
            termios.tcsetattr(fd, termios.TCSANOW, attrs)
    finally:
        signals.signal(signals.SIGTTOU, handler)


def gated_command(peer, buffer, workdir, environment, command, *, color=False, on_admitted=None, on_finished=None):
    read_fd, write_fd = os.pipe()
    child = None
    terminal = None
    terminal_state = None
    finished = False
    stop_signal = signals.SIGTERM
    try:
        # Python and its loader must not see user variables or cwd until
        # admission; PYTHONHOME can otherwise break non-Python commands.
        child = sp.Popen([sys.executable, "-I", "-S", "-c", COMMAND_ENTRY, str(read_fd), *command],
                         cwd="/", env={"PATH": os.defpath}, pass_fds=(read_fd,), process_group=0)
        os.close(read_fd)
        read_fd = -1
        peer.sendall(packet("started", [child.pid, sys.stdin.isatty()]))
        reply = receive(peer, buffer)
        if reply == ["cancel"]:
            return 130
        if reply != ["go"]:
            raise ValueError("SSH setup owner did not admit the command")
        if on_admitted is not None:
            on_admitted()
        if sys.stdin.isatty():
            terminal = sys.stdin.fileno()
            try:
                terminal_state = os.tcgetpgrp(terminal), termios.tcgetattr(terminal)
                foreground_group(terminal, child.pid)
            except (OSError, termios.error):
                terminal_state = None
        admission = os.fdopen(write_fd, "wb")
        write_fd = -1
        with admission:
            admission.write(json.dumps([workdir, environment, color]).encode())
        while child.poll() is None:
            try:
                event = receive(peer, buffer, .1)
                if event and event[0] == "cancel":
                    # Deliver the original OS signal to the process group,
                    # rather than substituting TERM or emulating a keypress.
                    stop_signal = command_signum(event[1:])
                    return 128 + stop_signal
                if event is not None:
                    raise ValueError("Invalid command control request")
            except KeyboardInterrupt:
                # A native PTY delivers Ctrl+C to the command itself too.
                continue
        finished = True
        result = child.returncode if child.returncode >= 0 else 128 - child.returncode
        if on_finished is not None:
            on_finished(result)  # Before restoring the PTY foreground to the gate.
        return result
    finally:
        if read_fd >= 0:
            os.close(read_fd)
        if write_fd >= 0:
            os.close(write_fd)
        try:
            if child is not None and not finished:
                stop_gate_command(child, stop_signal)
                if terminal_state is not None:
                    # Interactive shells can move jobs into other process
                    # groups. Do not tear down mounts on an external abort
                    # unless we can prove the whole terminal session is idle.
                    raise CommandStateUnknown("Could not confirm that the interactive command stopped")
        finally:
            if terminal_state is not None:
                try:
                    # The payload may leave the PTY in a mode that no longer signals Ctrl+C.
                    foreground_group(terminal, *terminal_state)
                except (OSError, termios.error):
                    pass


def command_gate(path, plan, color, command, render, takeover):
    with socket.socket(socket.AF_UNIX) as peer:
        connected = False
        status = None
        waiting_for_cleanup = False
        setup_only = True
        buffer = bytearray()
        interrupt_timeout = plan.get("cleanup_timeout") if sys.stdin.isatty() else None
        cleanup_notice = plan.get("cleanup_notice")
        interrupts = CleanupInterrupts(interrupt_timeout)
        def admitted():
            nonlocal setup_only
            setup_only = False

        try:
            deadline = time.monotonic() + 20
            while True:
                try:
                    peer.connect(path)
                    break
                except (FileNotFoundError, ConnectionRefusedError):
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(.025)
            connected = True
            peer.setblocking(False)
            live = sys.stdout.isatty() and os.environ.get("TERM", "dumb") != "dumb"
            if not live:
                takeover()
            output, result = render(lambda run: observe_setup(run, peer, buffer, live), live, color,
                                    labels=plan.get("progress_labels", ()),
                                    idle=plan.get("terminal_handoff"), takeover=lambda: takeover(erase=False),
                                    setup=True, timings=plan.get("timings", False),
                                    summary_path=plan.get("summary_path"))
            peer.setblocking(True)
            kind, *args = result
            for data in output:
                pipeline_stderr(base64.b64decode(data))
            if kind == "run":
                workdir, runtime_env, env, profile_env = args
                # References to PATH see this SSH session's original value.
                references = os.environ | {k: v for k, v in runtime_env.items() if k != "PATH"}
                try:
                    expanded = expand_profile_env(profile_env, references, "launch.env")
                except RuntimeError as exc:
                    takeover()
                    pipeline_stderr(f"[Command could not start] {exc}\n".encode())
                    peer.sendall(packet("exit", 1))
                    return receive_cleanup(peer, buffer)
                else:
                    environment = {k: v for k, v in (references | runtime_env | env | expanded).items()
                                   if v is not None}
                    try:
                        status = gated_command(peer, buffer, workdir, environment, command, color=color and live,
                                               on_admitted=admitted, on_finished=interrupts.start)
                    except CommandStateUnknown:
                        peer.sendall(packet("unconfirmed", None))
                    else:
                        peer.sendall(packet("exit", status))
            elif kind == "failed":
                return receive_cleanup(peer, buffer)
            else:
                raise ValueError("Invalid setup result")
            waiting_for_cleanup = True
            return receive_cleanup(peer, buffer, interrupted=status == 130,
                                   cleanup_notice=cleanup_notice, interrupts=interrupts)
        except KeyboardInterrupt:
            if waiting_for_cleanup and interrupt_timeout is None:
                raise
            if status == 130:
                raise CleanupAbandoned("[cancelled]") from None
            # Keep a single stop owner. A native signal tells the owner to
            # skip setup-only teardown; the launcher must not also stop it.
            try:
                try:
                    signal_owner(path, signals.SIGINT)
                except OSError as exc:
                    if connected and not (setup_only and isinstance(exc, (FileNotFoundError, ProcessLookupError))):
                        raise
                takeover()
                cancellation_notice("[cancelled]")
                if setup_only:
                    # Only the owner can confirm that admission did not
                    # happen. It may stop the VM before replying here.
                    return 130
                peer.setblocking(True)
                return receive_cleanup(peer, buffer, cancelling=True,
                                       cleanup_notice=cleanup_notice, interrupts=interrupts)
            except KeyboardInterrupt:
                raise CleanupAbandoned("[cancelled]") from None
        finally:
            interrupts.stop()


def announce_gate_cleanup(notice, *, abandoned=False):
    if notice is None:
        return
    port, token = notice
    client = http.client.HTTPConnection("127.0.0.1", port, timeout=.5)
    try:
        # Establish that the native gate owns its cleanup wait. No signal
        # is relayed here and no additional SSH exec is opened.
        action = "gate-abandoned" if abandoned else "gate-ready"
        client.request("POST", f"/{action}/{token}")
        client.getresponse().close()
    except (OSError, http.client.HTTPException):
        pass
    finally:
        client.close()


def command_gate_main(render):
    path, color, raw_plan, *command = sys.argv[1:]
    plan = json.loads(raw_plan)
    handoff = bool(plan.get("terminal_handoff"))

    def takeover(*, erase=True):
        nonlocal handoff
        if handoff:
            handoff = False
            print("\x1b[A\r" + ("\x1b[K" if erase else ""), end="", flush=True)

    try:
        return command_gate(path, plan, color == "1", command, render, takeover)
    except CleanupAbandoned as exc:
        try:
            announce_gate_cleanup(plan.get("cleanup_notice"), abandoned=True)
            cancellation_notice(str(exc))
        except KeyboardInterrupt:
            pass
        return 130
    except KeyboardInterrupt:
        takeover()
        pipeline_stderr(b"[cancelled]\n")
        return 130
    except (OSError, ValueError):
        takeover()
        hint = plan.get("recovery_hint", "Setup runner disconnected")
        pipeline_stderr(f"[Setup channel closed] {hint}.\n".encode())
        return 1


def staging_directories(directories):
    for directory, entries in directories.items():
        path = Path(directory)
        path.mkdir(mode=0o700)
        for name, value in entries.items():
            with (path / name).open("xb") as file:
                file.write(value.encode())
