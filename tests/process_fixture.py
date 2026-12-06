"""Launch real commands in integration tests and reap them on failure."""
import asyncio
import errno
import pty
import select
import signal
import socket
import sys
import termios
import time
import os
from asyncio.subprocess import PIPE
from contextlib import asynccontextmanager, contextmanager, suppress

from oncolab.processes import ProcessResult


async def wait_file(path, timeout=8):
    async with asyncio.timeout(timeout):
        while not path.exists():
            await asyncio.sleep(.02)


async def wait_pty_exit(pid):
    async with asyncio.timeout(8):
        while True:
            child, status = os.waitpid(pid, os.WNOHANG)
            if child:
                return os.waitstatus_to_exitcode(status)
            await asyncio.sleep(.01)


@contextmanager
def forked_pty(args, *, inherit=None, size=None, env=None):
    pid, fd = pty.fork()
    if not pid:
        if inherit is not None:
            os.set_inheritable(inherit.fileno(), True)
        if size is not None:
            termios.tcsetwinsize(0, size)
        os.execve(sys.executable, [sys.executable, *args], os.environ if env is None else env)
    try:
        yield pid, fd
    finally:
        os.close(fd)
        with suppress(ChildProcessError, ProcessLookupError):
            # WNOHANG also prevents signalling a PID the test already reaped.
            if not os.waitpid(pid, os.WNOHANG)[0]:
                os.kill(pid, signal.SIGKILL)
                asyncio.run(wait_pty_exit(pid))


def read_pty(fd, marker=None, timeout=3):
    output = bytearray()
    deadline = time.monotonic() + timeout
    while (marker is None or marker not in output) and time.monotonic() < deadline:
        if select.select([fd], [], [], .1)[0]:
            try:
                chunk = os.read(fd, 65536)
            except OSError as exc:
                if exc.errno != errno.EIO:
                    raise
                break
            if not chunk:
                break
            output.extend(chunk)
    if marker is None and time.monotonic() >= deadline:
        raise TimeoutError("PTY did not close")
    return output


@asynccontextmanager
async def capture_output(target):
    if target != PIPE:
        yield target, None
        return
    reader, child_fd = socket.socketpair()
    with reader, child_fd:
        stream, owner = await asyncio.open_connection(sock=reader)
        try:
            yield child_fd, stream
        finally:
            owner.close()
            await owner.wait_closed()


class FixtureProcess:
    def __init__(self, process, stdout, stderr):
        self.process, self.stdout, self.stderr = process, stdout, stderr

    def __getattr__(self, name):
        return getattr(self.process, name)

    async def communicate(self, input=None):
        async def read(stream):
            return await stream.read() if stream is not None else None
        _, out, err = await asyncio.gather(self.process.communicate(input), read(self.stdout), read(self.stderr))
        return out, err


@asynccontextmanager
async def running_process(argv, *, stdin=None, stdout=None, stderr=None, **options):
    async with capture_output(stdout) as (out_fd, out), capture_output(stderr) as (err_fd, err):
        child = await asyncio.create_subprocess_exec(*argv, stdin=stdin, stdout=out_fd, stderr=err_fd, **options)
        for fd, stream in ((out_fd, out), (err_fd, err)):
            if stream is not None:
                fd.close()
        try:
            yield FixtureProcess(child, out, err)
        finally:
            if child.returncode is None:
                with suppress(ProcessLookupError):
                    child.kill()
            await child.wait()


async def run_command(argv, *, input=None, timeout=None, check=False, text=False,
                      stdin=None, stdout=PIPE, stderr=PIPE, **options):
    async with running_process(argv, stdin=PIPE if input is not None else stdin,
                               stdout=stdout, stderr=stderr, **options) as child:
        async with asyncio.timeout(timeout):
            out, err = await child.communicate(input.encode() if isinstance(input, str) else input)
    if check and child.returncode:
        raise AssertionError(f"{argv!r} exited with {child.returncode}: {err!r}")
    if text:
        out = out.decode() if out is not None else None
        err = err.decode() if err is not None else None
    return ProcessResult(argv, child.returncode, out, err)
