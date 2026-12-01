"""Own child process lifetimes and inherited descriptors."""
import asyncio
import os
import sys
from collections import namedtuple
from contextlib import suppress
from signal import SIGKILL, SIGTERM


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


def spawn_with_fds(argv, *, env=None, file_actions=(), keep=(), setsid=False, executable=None, **options):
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
    if executable is not None:
        # VM-side hooks need synchronous exec errors for the PATH search.
        return os.posix_spawn(executable, argv, env, file_actions=actions, setsid=setsid, **options)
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


def child_status(pid):
    """Read the exit status without reaping the group's original PID."""
    flags = os.WEXITED | os.WNOHANG | os.WNOWAIT
    if hasattr(os, "waitid"):
        event = os.waitid(os.P_PID, pid, flags)
        if event is None:
            return None
        return event.si_status if event.si_code == os.CLD_EXITED else -event.si_status

    # Older macOS Python builds omit waitid, although Darwin provides it.
    from ctypes import (CDLL, Structure, byref, c_int, c_long, c_uint, c_ulong, c_void_p, get_errno)

    class SigInfo(Structure):
        _fields_ = [("signo", c_int), ("errno", c_int), ("code", c_int), ("pid", c_int),
                    ("uid", c_uint), ("status", c_int), ("addr", c_void_p), ("value", c_void_p),
                    ("band", c_long), ("reserved", c_ulong * 7)]

    event = SigInfo()
    if CDLL(None, use_errno=True).waitid(os.P_PID, pid, byref(event), flags):
        error = get_errno()
        raise OSError(error, os.strerror(error))
    if event.pid:
        return event.status if event.code == os.CLD_EXITED else -event.status


class ManagedGroup:
    """A native child whose PID pins its process group until teardown."""

    def __init__(self, argv, env, stdin, *, output=asyncio.subprocess.DEVNULL):
        devnull = asyncio.subprocess.DEVNULL
        actions = [(os.POSIX_SPAWN_OPEN, fd, os.devnull, os.O_WRONLY, 0)
                   if output == devnull else (os.POSIX_SPAWN_DUP2, output, fd) for fd in (1, 2)]
        if stdin == devnull:
            actions.append((os.POSIX_SPAWN_OPEN, 0, os.devnull, os.O_RDONLY, 0))
        elif stdin is not None:
            actions.append((os.POSIX_SPAWN_DUP2, stdin, 0))
        import signal
        defaults = tuple(getattr(signal, name) for name in ("SIGPIPE", "SIGXFZ", "SIGXFSZ")
                         if hasattr(signal, name))
        paths = ("",) if "/" in argv[0] else os.get_exec_path(env)
        denied = None
        for path in paths:
            try:
                self.pid = spawn_with_fds(argv, env=env, file_actions=actions,
                                          executable=os.path.join(path, argv[0]), setsid=True, setsigdef=defaults)
                break
            except (FileNotFoundError, NotADirectoryError):
                pass
            except PermissionError as exc:
                denied = exc
        else:
            from errno import ENOENT
            raise denied or FileNotFoundError(ENOENT, os.strerror(ENOENT), argv[0])
        self.code = None

    @property
    def returncode(self):
        if self.code is None and self.pid is not None:
            self.code = child_status(self.pid)
        return self.code

    async def wait(self):
        while (status := self.returncode) is None:
            await asyncio.sleep(.02)
        return status

    def signal(self, number):
        try:
            os.killpg(self.pid, number)
        except ProcessLookupError:
            pass
        except PermissionError:
            # Darwin returns EPERM for a group containing only its dead leader.
            if sys.platform != "darwin" or self.returncode is None:
                raise

    async def stop(self, *, grace=5):
        if self.pid is None:
            return True
        self.signal(SIGTERM)
        with suppress(TimeoutError):
            await asyncio.wait_for(self.wait(), grace)
        # Finish descendants before reaping the PID that holds the group ID.
        self.signal(SIGKILL)
        try:
            await asyncio.wait_for(self.wait(), grace)
        except TimeoutError:
            return False
        os.waitpid(self.pid, 0)
        self.pid = None
        return True
