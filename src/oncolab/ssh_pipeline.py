"""Coordinate setup and command admission inside the VM.

Messages between the VM-side setup runner and the command channel, and the
command's foreground process handling, belong here. Setup job execution
and normal VM shutdown belong to remote.py; local SSH and failure recovery
belong to cli.py and vm.py.
"""

import asyncio
import base64
import json
import os
from pathlib import Path
import socket
import struct
from contextlib import ExitStack, contextmanager, suppress
import select
import signal as signals
import sys
import time

if __package__:
    from .diagnostics import DIAGNOSTIC_SECONDS, Diagnostics, diagnostic_bytes, diagnostic_bytes_async
    from .env import expand_profile_env
    from .processes import spawn_with_fds


SETUP_LISTENING = b"oncolab-setup-listening\n"
CONTROL_LIMIT = 16 * 1024 * 1024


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
        self.setup_queue = None

    async def accept(self):
        loop = asyncio.get_running_loop()
        self.peer, _ = await asyncio.wait_for(loop.sock_accept(self.listener), 20)
        self.peer.setblocking(False)

    async def send_setup_packets(self):
        loop = asyncio.get_running_loop()
        while True:
            item = await self.setup_queue.get()
            try:
                if item is None:
                    return
                # Optional stderr has its own budget at the foreground.
                await asyncio.wait_for(loop.sock_sendall(self.peer, item), DIAGNOSTIC_SECONDS + 5)
            finally:
                self.setup_queue.task_done()

    def send(self, *fields):
        item = packet(*fields)
        if self.setup_queue is not None:
            self.setup_queue.put_nowait(item)
        elif self.peer is not None:
            self.peer.sendall(item)

    def close(self):
        self.listener.close()
        if self.peer is not None:
            self.peer.close()

    def receive_status(self, interrupted):
        buffer = bytearray()
        child = None
        exited = False
        interactive_admitted = False
        cancel_at = None
        try:
            while True:
                if interrupted() and cancel_at is None:
                    cancel_at = time.monotonic()
                    self.send("cancel")
                if cancel_at is not None and time.monotonic() - cancel_at >= 4:
                    raise ConnectionError("SSH command did not acknowledge cancellation")
                data = receive(self.peer, buffer, .1)
                if data is None:
                    continue
                kind, value = data
                if kind == "cancelled" and child is None:
                    return 130
                if kind == "started" and child is None:
                    pid, interactive = value
                    if type(interactive) is not bool:
                        raise ValueError("Invalid command terminal state")
                    child = CommandHandle(pid)
                    interactive_admitted = interactive and cancel_at is None
                    if cancel_at is None:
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
    """The setup runner cannot safely tear down mounts still in use."""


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

    diagnostics = Diagnostics()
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
                await diagnostics.write_async(base64.b64decode(fields[0]))
        elif kind == "end-output":
            result = await read()
            if finished is not None:
                ended, status = finished
                run.setup_event("setup-finish", ended, status if result[0] == "run" else status or 1)
            return output, result
        else:
            raise ValueError("Invalid setup event")



def receive_cleanup(peer, buffer):
    diagnostics = Diagnostics()
    while True:
        kind, *fields = receive(peer, buffer)
        if kind == "status":
            return fields[0]
        if kind == "diag":
            diagnostics.write(base64.b64decode(fields[0]))
        elif kind == "end-diagnostics":
            peer.sendall(packet("drained"))
        else:
            raise ValueError("Invalid cleanup result")


COMMAND_ENTRY = r"""
import json, os, signal, sys
os.chdir("/")
with os.fdopen(int(sys.argv[1]), "rb") as admission:
    raw = admission.read()
if not raw:
    raise SystemExit(130)
cwd, env, color = json.loads(raw)
args = sys.argv[2:]
try:
    os.chdir(cwd)
    # The Python trampoline ignores these; restore default dispositions
    # before replacing it with the admitted command.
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


def wait_gate_child(pid, timeout):
    deadline = time.monotonic() + timeout
    while True:
        reaped, _ = os.waitpid(pid, os.WNOHANG)
        if reaped:
            return True
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        time.sleep(min(.02, remaining))


def stop_gate_command(pid):
    signal_command_group(pid, signals.SIGTERM)
    stopped = wait_gate_child(pid, 1)
    # Even if the group leader exited, a child could still have ignored TERM.
    signal_command_group(pid, signals.SIGKILL)
    if not stopped and not wait_gate_child(pid, 2):
        raise CommandStateUnknown("Could not confirm that the command stopped")


def foreground_group(fd, group):
    handler = signals.signal(signals.SIGTTOU, signals.SIG_IGN)
    try:
        os.tcsetpgrp(fd, group)
    finally:
        signals.signal(signals.SIGTTOU, handler)


def gated_command(peer, buffer, workdir, environment, command, terminal_scope, *, color=False):
    read_fd, write_fd = os.pipe()
    child = None
    terminal = None
    old_group = None
    finished = False
    try:
        # Python and its loader must not see user variables or cwd until
        # admission; PYTHONHOME can otherwise break non-Python commands.
        inherited = os.dup(read_fd)
        try:
            child = spawn_with_fds(
                [sys.executable, "-I", "-S", "-c", COMMAND_ENTRY, str(inherited), *command],
                env={"PATH": os.defpath}, file_actions=[(os.POSIX_SPAWN_DUP2, read_fd, inherited)],
                keep=(inherited,), setpgroup=0,
            )
        finally:
            os.close(inherited)
        os.close(read_fd)
        read_fd = -1
        peer.sendall(packet("started", [child, sys.stdin.isatty()]))
        reply = receive(peer, buffer)
        if reply == ["cancel"]:
            return 130
        if reply != ["go"]:
            raise ValueError("SSH setup owner did not admit the command")
        if sys.stdin.isatty():
            terminal = sys.stdin.fileno()
            try:
                old_group = os.tcgetpgrp(terminal)
                foreground_group(terminal, child)
            except OSError:
                old_group = None
        admission = os.fdopen(write_fd, "wb")
        write_fd = -1
        with admission:
            admission.write(json.dumps([workdir, environment, color]).encode())
        while True:
            reaped, status = os.waitpid(child, os.WNOHANG)
            if reaped:
                break
            try:
                event = receive(peer, buffer, .1)
                if event == ["cancel"]:
                    return 130
                if event is not None:
                    raise ValueError("Invalid command control request")
            except KeyboardInterrupt:
                # A native PTY delivers Ctrl+C to the command itself too.
                continue
        finished = True
        code = os.waitstatus_to_exitcode(status)
        return code if code >= 0 else 128 - code
    finally:
        if read_fd >= 0:
            os.close(read_fd)
        if write_fd >= 0:
            os.close(write_fd)
        try:
            if child is not None and not finished:
                stop_gate_command(child)
                if old_group is not None:
                    # Interactive shells can move jobs into other process
                    # groups. Do not tear down mounts on an external abort
                    # unless we can prove the whole terminal session is idle.
                    raise CommandStateUnknown("Could not confirm that the interactive command stopped")
        finally:
            if old_group is not None:
                if finished:
                    # Teardown diagnostics need a foreground terminal even
                    # with TOSTOP. Install the guard before restoring it.
                    previous = signals.signal(signals.SIGINT, signals.SIG_IGN)
                    terminal_scope.callback(signals.signal, signals.SIGINT, previous)
                with suppress(OSError):
                    foreground_group(terminal, old_group)


@contextmanager
def setup_interrupt(peer):
    # Ask the kernel for the peer of this private socket, not the protocol.
    # On Colab (Linux), pin the process so a reused PID cannot be signalled.
    fd = None
    interrupt = lambda: None
    try:
        if sys.platform == "linux":
            pid, _, _ = struct.unpack("3i", peer.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
            send = signals.pidfd_send_signal
            fd = os.pidfd_open(pid)
            interrupt = lambda: send(fd, signals.SIGINT)
        elif sys.platform == "darwin":
            pid, = struct.unpack("i", peer.getsockopt(0, 2, 4))  # SOL_LOCAL, LOCAL_PEERPID
            interrupt = lambda: os.kill(pid, signals.SIGINT)
    except (AttributeError, OSError):
        # Older/restricted kernels can still stop setup by closing the gate.
        pass
    try:
        yield interrupt
    finally:
        if fd is not None:
            os.close(fd)


def command_gate(path, plan, color, command, render, takeover, takeover_live):
    with socket.socket(socket.AF_UNIX) as peer, ExitStack() as terminal_scope:
        deadline = time.monotonic() + 20
        while True:
            try:
                peer.connect(path)
                break
            except (FileNotFoundError, ConnectionRefusedError):
                if time.monotonic() >= deadline:
                    raise
                time.sleep(.025)
        peer.setblocking(False)
        buffer = bytearray()
        live = sys.stdout.isatty() and os.environ.get("TERM", "dumb") != "dumb"

        if not live:
            takeover()
        with setup_interrupt(peer) as interrupt:
            try:
                output, result = render(lambda run: observe_setup(run, peer, buffer, live), live, color,
                                        labels=plan.get("progress_labels", ()),
                                        idle=plan.get("terminal_handoff"), takeover=takeover_live,
                                        setup=True, timings=plan.get("timings", False),
                                        summary_path=plan.get("summary_path"))
            except KeyboardInterrupt:
                takeover()
                try:
                    interrupt()
                except OSError:
                    pass
                diagnostic_bytes(b"[cancelled]\n")
                return 130
        peer.setblocking(True)
        diagnostics = Diagnostics()
        for data in output:
            diagnostics.write(base64.b64decode(data))
        kind, *args = result
        if kind == "run":
            workdir, runtime_env, env, profile_env = args
            # The setup PATH is still the launch default, but references to
            # PATH must see the command SSH session's original value.
            references = os.environ | {k: v for k, v in runtime_env.items() if k != "PATH"}
            try:
                expanded = expand_profile_env(profile_env, references, "launch.env")
            except RuntimeError as exc:
                takeover()
                diagnostic_bytes(f"[Command could not start] {exc}\n".encode())
                peer.sendall(packet("exit", 1))
                return receive_cleanup(peer, buffer)
            environment = {k: v for k, v in (references | runtime_env | env | expanded).items() if v is not None}
            try:
                status = gated_command(peer, buffer, workdir, environment, command, terminal_scope, color=color and live)
            except CommandStateUnknown:
                peer.sendall(packet("unconfirmed", None))
            else:
                peer.sendall(packet("exit", status))
        elif kind != "failed":
            raise ValueError("Invalid setup result")
        # Keep the channel alive until the setup owner has completed cleanup.
        return receive_cleanup(peer, buffer)


def command_gate_main(render):
    path, color, raw_plan, *command = sys.argv[1:]
    plan = json.loads(raw_plan)
    handoff = bool(plan.get("terminal_handoff"))

    def takeover_frame(erase):
        nonlocal handoff
        if handoff:
            handoff = False
            return b"\x1b[A\r" + (b"\x1b[K" if erase else b"")

    def takeover():
        if data := takeover_frame(True):
            diagnostic_bytes(data, sys.stdout)

    async def takeover_live():
        if data := takeover_frame(False):
            await diagnostic_bytes_async(data, sys.stdout)

    try:
        return command_gate(path, plan, color == "1", command, render, takeover, takeover_live)
    except KeyboardInterrupt:
        takeover()
        diagnostic_bytes(b"[cancelled]\n")
        return 130
    except (OSError, ValueError):
        takeover()
        diagnostic_bytes(b"[Setup channel closed] Setup runner disconnected.\n")
        return 1


def staging_directories(directories):
    for directory, entries in directories.items():
        path = Path(directory)
        path.mkdir(mode=0o700)
        for name, value in entries.items():
            with (path / name).open("xb") as file:
                file.write(value.encode())
