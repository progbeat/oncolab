"""Own child process lifetimes and inherited descriptors."""
import asyncio
import os
from collections import namedtuple
from contextlib import suppress
from errno import ENOENT
from signal import SIGKILL, SIGTERM


ProcessResult = namedtuple("ProcessResult", "args returncode stdout stderr")


async def finish_spawn(awaitable, own):
    """Transfer ownership even if cancellation lands while a child starts."""
    spawn = asyncio.create_task(awaitable)
    try:
        child = await asyncio.shield(spawn)
    except asyncio.CancelledError:
        with suppress(OSError):
            own(await spawn)
        raise
    own(child)
    return child


async def command_result(argv, env=None, stdin=asyncio.subprocess.DEVNULL, *, timeout=None, on_start=None, capture=True):
    # Own the capture transports so cancellation does not wait for EOF
    # from an escaped descendant that inherited the command's output.
    loop = asyncio.get_running_loop()
    output = asyncio.subprocess.PIPE if capture else None
    proc = transport = None

    def own(channel):
        nonlocal transport, proc
        transport, protocol = channel
        proc = asyncio.subprocess.Process(transport, protocol, loop)

    try:
        await finish_spawn(loop.subprocess_exec(
            lambda: asyncio.subprocess.SubprocessStreamProtocol(limit=64 * 1024, loop=loop),
            *argv, env=env, stdin=stdin, stdout=output, stderr=output, start_new_session=True,
        ), own)
        if on_start:
            on_start()
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout)
    except (asyncio.CancelledError, OSError):  # Includes TimeoutError.
        if proc is None:
            raise
        for fd in (1, 2):
            if (pipe := transport.get_pipe_transport(fd)) is not None:
                pipe.close()
        for number in (SIGTERM, SIGKILL):
            try:
                os.killpg(proc.pid, number)
            except ProcessLookupError:
                pass
            if number == SIGTERM:
                await asyncio.sleep(.1)
        await proc.wait()
        raise
    return ProcessResult(argv, proc.returncode, stdout, stderr)


def spawn_with_fds(argv, *, env=None, file_actions=(), keep=(), **options):
    """Admit only the listed descriptors to an intentionally native spawn."""
    # Python-created descriptors already close on exec. The caller, however,
    # may have inherited arbitrary open files from its own parent.
    directory = "/proc/self/fd" if os.path.isdir("/proc/self/fd") else "/dev/fd"
    actions = list(file_actions)
    for name in os.listdir(directory):
        if name.isdecimal() and (fd := int(name)) > 2 and fd not in keep:
            with suppress(OSError):  # The directory's own descriptor is already closed.
                if os.get_inheritable(fd):
                    actions.append((os.POSIX_SPAWN_CLOSE, fd))
    return os.posix_spawnp(argv[0], argv, os.environ if env is None else env, file_actions=actions, **options)


_GROUP_CHILD = r"""
import os
import signal
import sys

# The group leader must stay alive even when TERM kills its member. A
# caught disposition, unlike SIG_IGN, is restored to default on exec.
signal.signal(signal.SIGTERM, lambda *_: None)
argv = sys.argv[1:]
defaults = tuple(getattr(signal, name) for name in ("SIGPIPE", "SIGXFZ", "SIGXFSZ")
                 if hasattr(signal, name))
try:
    child = os.posix_spawnp(argv[0], argv, os.environ, setsigdef=defaults,
                            file_actions=[(os.POSIX_SPAWN_OPEN, 1, os.devnull, os.O_WRONLY, 0)])
except OSError as exc:
    os.write(1, f"error:{exc.errno}\n".encode())
else:
    # A supervisor copy of a managed service's FIFO must not keep it open.
    os.close(0)
    os.write(1, b"started\n")
    _, status = os.waitpid(child, 0)
    os.write(1, f"exit:{os.waitstatus_to_exitcode(status)}\n".encode())
os.close(1)
while True:
    signal.pause()
"""


class ManagedGroup:
    """Keep ownership of one numeric process group until the final signal."""

    def __init__(self, argv, env, stdin):
        import sys

        # Small, atomic status messages travel on a nonblocking pipe.
        reader, writer = os.pipe()
        self.status = os.fdopen(reader, "rb", buffering=0)
        self.started = False
        self.code = None
        self.error = None
        os.set_blocking(reader, False)
        try:
            actions = [
                (os.POSIX_SPAWN_DUP2, writer, 1),
                (os.POSIX_SPAWN_OPEN, 2, os.devnull, os.O_WRONLY, 0),
            ]
            if stdin == asyncio.subprocess.DEVNULL:
                actions.append((os.POSIX_SPAWN_OPEN, 0, os.devnull, os.O_RDONLY, 0))
            elif stdin is not None:
                actions.append((os.POSIX_SPAWN_DUP2, stdin, 0))
            self.pid = spawn_with_fds(
                [sys.executable, "-I", "-S", "-c", _GROUP_CHILD, *argv],
                env=env, file_actions=actions, setsid=True,
            )
        except BaseException:
            self.status.close()
            raise
        finally:
            os.close(writer)

    def poll(self):
        if self.status.closed:
            return
        try:
            data = os.read(self.status.fileno(), 64)
        except BlockingIOError:
            return
        if not data:
            self.status.close()
            if self.code is None:
                self.code = 125
        for line in data.splitlines():
            if line == b"started":
                self.started = True
            elif line.startswith(b"exit:"):
                self.code = int(line[5:])
            elif line.startswith(b"error:"):
                self.error = int(line[6:])
                self.code = 127 if self.error == ENOENT else 126

    @property
    def returncode(self):
        self.poll()
        return self.code

    async def wait_started(self, argv):
        async with asyncio.timeout(5):
            while not self.started and self.returncode is None:
                await asyncio.sleep(.01)
        if not self.started:
            if self.error is not None:
                raise OSError(self.error, os.strerror(self.error), argv[0])
            raise RuntimeError("Managed process could not start.")

    async def stop(self):
        if self.pid is None:
            return True
        # No watcher can reap this leader. Even if it died unexpectedly,
        # its unreaped PID still pins the original process group number.
        with suppress(ProcessLookupError):
            os.killpg(self.pid, SIGTERM)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 5
        while self.returncode is None and loop.time() < deadline:
            await asyncio.sleep(.05)
        with suppress(ProcessLookupError):
            os.killpg(self.pid, SIGKILL)
        deadline = loop.time() + 5
        while True:
            if os.waitpid(self.pid, os.WNOHANG)[0]:
                self.pid = None
                self.status.close()
                return True
            if loop.time() >= deadline:
                return False
            await asyncio.sleep(.05)
