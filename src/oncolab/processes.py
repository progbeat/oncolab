"""Own child process lifetimes and inherited descriptors."""
import asyncio
import fcntl
import json
import os
import signal
import sys
from base64 import b64encode
from collections import namedtuple
from contextlib import contextmanager, suppress
from signal import SIGKILL, SIGTERM
from tempfile import TemporaryFile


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


CHILD_SIGNALS = tuple(getattr(signal, name) for name in ("SIGPIPE", "SIGXFZ", "SIGXFSZ")
                      if hasattr(signal, name))
EXEC_IN_GROUP = r"""
import errno, json, os, signal, sys
from base64 import b64decode
# Keep native Ctrl+C semantics even between terminal handoff and exec.
if signal.getsignal(signal.SIGINT) is signal.default_int_handler:
    signal.signal(signal.SIGINT, signal.SIG_DFL)
mode, defaults, fd, error_fd = sys.argv[1:]
fd, error_fd = int(fd), int(error_fd)
if error_fd >= 0:
    os.set_inheritable(error_fd, False)
with os.fdopen(fd) as source:
    arguments, variables = json.load(source)
argv = list(map(b64decode, arguments))
environment = {b64decode(key): b64decode(value) for key, value in variables.items()}
try:
    if mode == "terminal":
        previous = signal.signal(signal.SIGTTOU, signal.SIG_IGN)
        os.tcsetpgrp(0, os.getpgrp())
        signal.signal(signal.SIGTTOU, previous)
    else:
        os.setsid()
    for number in defaults.split():
        signal.signal(int(number), signal.SIG_DFL)
    if mode == "session" and error_fd >= 0:
        # Managed launch skips missing/non-executable candidates, but an
        # invalid executable must not silently select another hook.
        denied = None
        for path in (b"",) if b"/" in argv[0] else map(os.fsencode, os.get_exec_path(environment)):
            try:
                os.execve(os.path.join(path, argv[0]), argv, environment)
            except (FileNotFoundError, NotADirectoryError):
                pass
            except PermissionError as exc:
                denied = exc
        raise denied or FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), argv[0])
    os.execvpe(argv[0], argv, environment)
except OSError as exc:
    # Leave diagnostics to the owner, never block before exiting.
    if error_fd >= 0:
        try:
            os.write(error_fd, str(exc.errno).encode())
        except BrokenPipeError:
            pass
    raise SystemExit(127 if isinstance(exc, FileNotFoundError) else 126) from None
"""


def private_fd(fd):
    if fd > 2:
        return fd
    try:
        return fcntl.fcntl(fd, fcntl.F_DUPFD_CLOEXEC, 3)
    finally:
        os.close(fd)


def exec_error_pipe():
    reader, writer = os.pipe()
    try:
        reader = private_fd(reader)
    except OSError:
        os.close(writer)
        raise
    try:
        return reader, private_fd(writer)
    except OSError:
        os.close(reader)
        raise


@contextmanager
def exec_in_group(argv, environment, mode, defaults=(), *, error_fd=-1):
    # Start the bootstrap without payload loader/locale settings. The
    # private descriptor carries the exact argv and environment, and closes
    # on exec. The small error pipe is also closed by a successful exec.
    try:
        stream = os.fdopen(os.memfd_create("oncolab-exec", os.MFD_CLOEXEC), "w+")
    except (AttributeError, OSError):
        stream = TemporaryFile(mode="w+")
    with stream:
        def encode(value):
            return b64encode(os.fsencode(value)).decode("ascii")
        json.dump((list(map(encode, argv)), {encode(key): encode(value) for key, value in environment.items()}), stream)
        stream.seek(0)
        fd = stream.fileno()
        duplicate = fcntl.fcntl(fd, fcntl.F_DUPFD_CLOEXEC, 3) if fd <= 2 else None
        try:
            inherited = fd if duplicate is None else duplicate
            command = [sys.executable, "-I", "-S", "-c", EXEC_IN_GROUP, mode,
                       " ".join(str(number) for number in defaults), str(inherited), str(error_fd)]
            yield command, inherited
        finally:
            if duplicate is not None:
                os.close(duplicate)


async def read_exec_errno(pipe):
    loop = asyncio.get_running_loop()
    stream = asyncio.StreamReader()
    transport, _ = await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(stream), pipe)
    try:
        error = await stream.read()
    finally:
        transport.close()
    return int(error) if error else None


def spawn_with_fds(argv, *, env=None, file_actions=(), keep=(), setsid=False, executable=None,
                   exec_status=None, **options):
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
        if executable is not None:
            return os.posix_spawn(executable, argv, env, file_actions=actions, setsid=setsid, **options)
        return os.posix_spawnp(argv[0], argv, env, file_actions=actions, setsid=setsid, **options)
    except NotImplementedError:
        if not setsid:
            raise
    # Some Python/libc builds lack POSIX_SPAWN_SETSID. An exec-only
    # bootstrap preserves the native PID that pins the group's identity.
    # The bootstrap searches the supplied environment's full PATH instead of
    # the single candidate that happened to trigger this fallback.
    reader = None
    writer = -1
    if exec_status is not None:
        read_fd, writer = exec_error_pipe()
        reader = os.fdopen(read_fd, "rb")
    try:
        with exec_in_group(argv, env, "session", options.get("setsigdef", ()), error_fd=writer) as (command, fd):
            for inherited in (fd, writer) if writer >= 0 else (fd,):
                os.set_inheritable(inherited, True)
            pid = os.posix_spawn(command[0], command, {}, file_actions=actions, **options)
    except BaseException:
        if reader is not None:
            reader.close()
        raise
    finally:
        if writer >= 0:
            os.close(writer)
    if reader is not None:
        exec_status.append(reader)
    return pid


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
        self.executable, self.exec_status = argv[0], []
        paths = ("",) if "/" in argv[0] else os.get_exec_path(env)
        denied = None
        for path in paths:
            try:
                self.pid = spawn_with_fds(argv, env=env, file_actions=actions,
                                          executable=os.path.join(path, argv[0]), setsid=True,
                                          setsigdef=CHILD_SIGNALS, exec_status=self.exec_status)
                break
            except (FileNotFoundError, NotADirectoryError):
                pass
            except PermissionError as exc:
                denied = exc
        else:
            from errno import ENOENT
            raise denied or FileNotFoundError(ENOENT, os.strerror(ENOENT), argv[0])
        self.code = None

    async def confirm_exec(self):
        if not self.exec_status:
            return  # Native posix_spawn already confirmed exec.
        with self.exec_status.pop() as pipe:
            number = await read_exec_errno(pipe)
        if number is not None:
            # This bootstrap has positively rejected exec. Reap it so it
            # cannot be mistaken for a service that might have written.
            with suppress(OSError):
                await self.stop()
            raise OSError(number, os.strerror(number), self.executable)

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
            # The fallback can still be between spawn and setsid. Its
            # unreaped PID is uniquely ours even before its group exists.
            with suppress(ProcessLookupError):
                os.kill(self.pid, number)
        except PermissionError:
            # Darwin returns EPERM for a group containing only its dead leader.
            if sys.platform != "darwin" or self.returncode is None:
                raise

    async def stop(self, *, grace=5):
        if self.exec_status:
            self.exec_status.pop().close()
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
        # A fallback child can create its session and fork between the
        # failed group signal and its direct PID signal. Recheck while its
        # unreaped leader still pins the group.
        self.signal(SIGKILL)
        os.waitpid(self.pid, 0)
        self.pid = None
        return True
