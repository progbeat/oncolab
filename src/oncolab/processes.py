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


class CommandStreams(asyncio.subprocess.SubprocessStreamProtocol):
    def process_exited(self):
        # A failed setup shell can leave children holding its captured output.
        # Terminate that group at shell exit, while the pipes are still draining.
        if self._transport.get_returncode():
            with suppress(ProcessLookupError):
                os.killpg(self._transport.get_pid(), SIGKILL)
        super().process_exited()


async def open_process(*argv, stream_protocol=asyncio.subprocess.SubprocessStreamProtocol, **options):
    """Return the asyncio process and the transport that owns its pipes."""
    loop = asyncio.get_running_loop()
    transport, protocol = await loop.subprocess_exec(
        lambda: stream_protocol(limit=64 * 1024, loop=loop),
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


async def command_result(argv, env=None, stdin=asyncio.subprocess.DEVNULL, *, timeout=None, tail=None):
    # Own the capture transports so cancellation does not wait for EOF
    # from an escaped descendant that inherited the command's output.
    proc = transport = None

    def own(channel):
        nonlocal transport, proc
        transport, proc = channel

    try:
        await finish_spawn(open_process(
            *argv, env=env, stdin=stdin, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE if tail is None else asyncio.subprocess.STDOUT, start_new_session=True,
            stream_protocol=CommandStreams), own)
        async with asyncio.timeout(timeout):
            if tail is None:
                stdout, stderr = await proc.communicate()
            else:
                while data := await proc.stdout.read(65536):
                    tail.write(data)
                await proc.wait()
                stdout = stderr = None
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
