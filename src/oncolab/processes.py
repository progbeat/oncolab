"""Own child process lifetimes and inherited descriptors."""
import asyncio
import os
import signal
from collections import namedtuple
from contextlib import contextmanager, suppress
from signal import SIGKILL, SIGTERM


ProcessResult = namedtuple("ProcessResult", "args returncode stdout stderr")


class OutputTail:
    def __init__(self):
        self.data = bytearray()

    def write(self, data):
        self.data.extend(data)
        del self.data[:-4096]

    def text(self):
        return self.data.decode(errors="replace").strip()


class CommandStreams(asyncio.SubprocessProtocol):
    def __init__(self, tail):
        self.tail = tail
        self.stdout, self.stderr = bytearray(), bytearray()
        self.closed = asyncio.get_running_loop().create_future()
        self.pipe_error = None
        self.transport = None

    def connection_made(self, transport):
        self.transport = transport
        # command_result has no input to write to a requested stdin pipe.
        if (stdin := transport.get_pipe_transport(0)) is not None:
            stdin.close()

    def pipe_data_received(self, fd, data):
        if self.tail is not None:
            self.tail.write(data)
        else:
            (self.stdout if fd == 1 else self.stderr).extend(data)

    def pipe_connection_lost(self, fd, exc):
        if exc is not None:
            self.pipe_error = exc

    def process_exited(self):
        # A failed setup shell can leave children holding its captured output.
        if self.transport.get_returncode():
            with suppress(ProcessLookupError):
                os.killpg(self.transport.get_pid(), SIGKILL)

    def connection_lost(self, exc):
        # Normal completion includes EOF from successful commands' descendants.
        self.closed.set_result(self.pipe_error or exc)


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


async def command_result(argv, env=None, stdin=asyncio.subprocess.DEVNULL, *, timeout=None, tail=None):
    streams = CommandStreams(tail)
    spawn = asyncio.create_task(asyncio.get_running_loop().subprocess_exec(
        lambda: streams, *argv, env=env, stdin=stdin, stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE if tail is None else asyncio.subprocess.STDOUT, start_new_session=True))
    try:
        await asyncio.shield(spawn)
        async with asyncio.timeout(timeout):
            if error := await asyncio.shield(streams.closed):
                raise error
    except (asyncio.CancelledError, OSError):
        # Acquire a concurrently starting child before delivering cancellation.
        with suppress(OSError):
            await spawn
        transport = streams.transport
        if transport is not None:
            for fd in (1, 2):
                if (pipe := transport.get_pipe_transport(fd)) is not None:
                    pipe.close()
            for number in (SIGTERM, SIGKILL):
                try:
                    os.killpg(transport.get_pid(), number)
                except ProcessLookupError:
                    pass
                if number == SIGTERM:
                    await asyncio.sleep(.1)
            await streams.closed
        raise
    finally:
        if streams.transport is not None:
            streams.transport.close()
    status = streams.transport.get_returncode()
    return ProcessResult(argv, status, None if tail is not None else bytes(streams.stdout),
                         None if tail is not None else bytes(streams.stderr))


async def run_until_signal(work):
    """Cancel the launch once and give its finally blocks time to finish."""
    loop = asyncio.get_running_loop()
    task = asyncio.create_task(work)
    received = None
    previous = {}

    def stop(number):
        nonlocal received
        if received is None:
            received = number
            task.cancel()

    try:
        for number in (signal.SIGINT, signal.SIGQUIT, signal.SIGHUP, signal.SIGTERM):
            handler = signal.getsignal(number)
            if handler != signal.SIG_IGN:
                previous[number] = handler
                loop.add_signal_handler(number, stop, number)
        try:
            result = await task
        except asyncio.CancelledError:
            if received is None:
                raise
            result = 128 + received
        return 128 + received if received is not None else result
    finally:
        for number, handler in previous.items():
            loop.remove_signal_handler(number)
            signal.signal(number, handler)


@contextmanager
def stderr_tail():
    """Capture the last 4 KiB without waiting for EOF from inherited writers."""
    reader, writer = os.pipe()
    os.set_blocking(reader, False)
    tail = OutputTail()
    loop = asyncio.get_running_loop()

    def drain():
        try:
            chunk = os.read(reader, 65536)
        except BlockingIOError:
            return False
        tail.write(chunk)
        return bool(chunk)

    def read_tail():
        for _ in range(16):  # Drain queued bytes without waiting for a surviving writer.
            if not drain():
                break
        return tail.text()

    loop.add_reader(reader, drain)
    try:
        yield writer, read_tail
    finally:
        loop.remove_reader(reader)
        os.close(reader)
        os.close(writer)


async def start_group(argv, environment, stdin, *, stdout=asyncio.subprocess.DEVNULL,
                      stderr=asyncio.subprocess.DEVNULL):
    return await asyncio.create_subprocess_exec(
        *argv, env=environment, stdin=stdin, stdout=stdout, stderr=stderr, start_new_session=True)


async def completed_status(child):
    """Read an already-exited child's status without racing asyncio to reap it."""
    if child.returncode is not None:
        return child.returncode
    try:
        if hasattr(os, "waitid"):
            if os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is None:
                return None
        else:  # Darwin's getpgid returns ESRCH for zombies, including before waitpid.
            os.getpgid(child.pid)
            return None
    except (ChildProcessError, ProcessLookupError):
        pass  # The watcher reaped the child before publishing its result.
    return await child.wait()


async def stop_process(child, *, grace=5):
    if child.returncode is not None:
        return
    try:
        with suppress(ProcessLookupError):
            child.terminate()
        with suppress(TimeoutError):
            await asyncio.wait_for(child.wait(), grace)
    finally:
        if child.returncode is None:
            with suppress(ProcessLookupError):
                child.kill()
            await child.wait()


async def stop_group(child, *, grace=5):
    try:
        if grace and child.returncode is None:
            with suppress(ProcessLookupError):
                os.killpg(child.pid, SIGTERM)
            with suppress(TimeoutError):
                await asyncio.wait_for(child.wait(), grace)
    finally:
        # A service leader can exit while its workers still use dependencies.
        with suppress(ProcessLookupError):
            os.killpg(child.pid, SIGKILL)
        await child.wait()
