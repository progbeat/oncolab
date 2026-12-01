"""Own child process lifetimes and inherited descriptors."""
import asyncio
import os
import sys
from collections import namedtuple
from contextlib import suppress
from errno import ENOENT
from signal import SIGKILL, SIGTERM, SIGUSR1


ProcessResult = namedtuple("ProcessResult", "args returncode stdout stderr")


async def open_process(*argv, **options):
    """Return the asyncio process and the transport that owns its pipes."""
    loop = asyncio.get_running_loop()
    transport, protocol = await loop.subprocess_exec(
        lambda: asyncio.subprocess.SubprocessStreamProtocol(limit=64 * 1024, loop=loop),
        *argv, **options,
    )
    return transport, asyncio.subprocess.Process(transport, protocol, loop)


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
    output = asyncio.subprocess.PIPE if capture else None
    proc = transport = None

    def own(channel):
        nonlocal transport, proc
        transport, proc = channel

    try:
        await finish_spawn(open_process(
            *argv, env=env, stdin=stdin, stdout=output, stderr=output, start_new_session=True), own)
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


def spawn_with_fds(argv, *, env=None, file_actions=(), keep=(), setsid=False, **options):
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
    env = os.environ if env is None else env
    try:
        return os.posix_spawnp(argv[0], argv, env, file_actions=actions, setsid=setsid, **options)
    except NotImplementedError:
        if not setsid:
            raise
    # Some Python/libc builds lack POSIX_SPAWN_SETSID. The child can
    # create the same session before exec without creating another PID.
    trampoline = "import os, sys; os.setsid(); os.execvpe(sys.argv[1], sys.argv[1:], os.environ)"
    command = [sys.executable, "-I", "-S", "-c", trampoline, *argv]
    return os.posix_spawn(command[0], command, env, file_actions=actions, **options)


_GROUP_CHILD = r"""
import os
import signal
import sys

# The group leader must stay alive even when TERM kills its member. A
# caught disposition, unlike SIG_IGN, is restored to default on exec.
signal.signal(signal.SIGTERM, lambda *_: None)
report_fd = int(sys.argv[1])
os.set_inheritable(report_fd, False)
argv = sys.argv[2:]
defaults = tuple(getattr(signal, name) for name in ("SIGPIPE", "SIGXFZ", "SIGXFSZ")
                 if hasattr(signal, name))
try:
    child = os.posix_spawnp(argv[0], argv, os.environ, setsigdef=defaults)
except OSError as exc:
    os.write(report_fd, f"error:{exc.errno}\n".encode())
else:
    status = None

    def hard_stop(*_):
        global status
        try:
            # A live child remains ours until waitpid reaps it. If the
            # main wait already reaped it, ECHILD forbids signalling.
            waited, observed = os.waitpid(child, os.WNOHANG)
            if waited:
                status = observed
            else:
                os.kill(child, signal.SIGKILL)
        except (ChildProcessError, ProcessLookupError):
            pass

    signal.signal(signal.SIGUSR1, hard_stop)
    # A supervisor copy of a managed service's FIFO must not keep it open.
    os.close(0)
    os.write(report_fd, b"started\n")
    try:
        _, status = os.waitpid(child, 0)
    except ChildProcessError:
        if status is None:
            raise
    os.write(report_fd, f"exit:{os.waitstatus_to_exitcode(status)}\n".encode())
os.close(report_fd)
while True:
    signal.pause()
"""


class ManagedGroup:
    """Keep ownership of one numeric process group until the final signal."""

    def __init__(self, argv, env, stdin, *, output=asyncio.subprocess.DEVNULL):
        # Small, atomic status messages travel on a nonblocking pipe.
        reader, writer = os.pipe()
        self.status = os.fdopen(reader, "rb", buffering=0)
        self.started = False
        self.exited = False
        self.stopped = False
        self.code = None
        self.error = None
        os.set_blocking(reader, False)
        try:
            report_fd = os.dup(writer)
            try:
                output_actions = [(os.POSIX_SPAWN_OPEN, fd, os.devnull, os.O_WRONLY, 0)
                                  if output == asyncio.subprocess.DEVNULL else (os.POSIX_SPAWN_DUP2, output, fd)
                                  for fd in (1, 2)]
                actions = [(os.POSIX_SPAWN_DUP2, writer, report_fd), *output_actions]
                if stdin == asyncio.subprocess.DEVNULL:
                    actions.append((os.POSIX_SPAWN_OPEN, 0, os.devnull, os.O_RDONLY, 0))
                elif stdin is not None:
                    actions.append((os.POSIX_SPAWN_DUP2, stdin, 0))
                self.pid = spawn_with_fds(
                    [sys.executable, "-I", "-S", "-c", _GROUP_CHILD, str(report_fd), *argv],
                    env=env, file_actions=actions, keep=(report_fd,), setsid=True,
                )
            finally:
                os.close(report_fd)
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
                self.exited = True
                self.code = int(line[5:])
            elif line.startswith(b"error:"):
                self.exited = True  # The member was never spawned.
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

    async def wait(self):
        if (code := self.returncode) is not None:
            return code
        loop = asyncio.get_running_loop()
        result = loop.create_future()
        fd = self.status.fileno()

        def exited():
            if not result.done() and (code := self.returncode) is not None:
                result.set_result(code)

        loop.add_reader(fd, exited)
        try:
            return await result
        finally:
            loop.remove_reader(fd)

    async def stop(self, *, grace=5):
        if self.pid is None:
            return self.stopped
        # No watcher can reap this leader. Even if it died unexpectedly,
        # its unreaped PID still pins the original process group number.
        with suppress(ProcessLookupError, PermissionError):
            os.killpg(self.pid, SIGTERM)
        loop = asyncio.get_running_loop()

        async def member_stopped(deadline):
            with suppress(TimeoutError):
                async with asyncio.timeout_at(deadline):
                    await self.wait()
            return self.exited

        confirmed = await member_stopped(loop.time() + grace)
        deadline = loop.time() + grace
        if not confirmed and self.started and not self.status.closed:
            # Ask the actual parent to hard-stop and reap the member. A
            # group SIGKILL would also kill our only witness of its exit.
            with suppress(ProcessLookupError, PermissionError):
                os.kill(self.pid, SIGUSR1)
            confirmed = await member_stopped(deadline)
        try:
            os.killpg(self.pid, SIGKILL)
        except ProcessLookupError:
            pass
        except PermissionError:
            # macOS also reports EPERM for an already-dead anchor with
            # no members. Without proof, do not allow dependent writeback.
            confirmed = False
        while True:
            if os.waitpid(self.pid, os.WNOHANG)[0]:
                self.pid = None
                self.status.close()
                self.stopped = confirmed
                return confirmed
            if loop.time() >= deadline:
                return False
            await asyncio.sleep(min(.05, deadline - loop.time()))
