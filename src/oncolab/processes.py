"""Own child process lifetimes and inherited descriptors."""
import asyncio
import fcntl
import os
import signal
import termios
from array import array
from collections import namedtuple
from contextlib import suppress
from signal import SIGKILL, SIGTERM


ProcessResult = namedtuple("ProcessResult", "args returncode stdout stderr")


class CommandStreams(asyncio.subprocess.SubprocessStreamProtocol):
    def process_exited(self):
        # A failed setup shell can leave children holding its captured output.
        # Terminate that group at shell exit, while the pipes are still draining.
        if self._transport.get_returncode():
            with suppress(ProcessLookupError):
                os.killpg(self._transport.get_pid(), SIGKILL)
            # A detached descendant can retain a writer. Deliver all bytes
            # already in each pipe without waiting for that descendant's EOF.
            for fd in (1, 2):
                pipe = self._transport.get_pipe_transport(fd)
                if pipe is not None and not pipe.is_closing():
                    reader = pipe.get_extra_info("pipe").fileno()
                    available = array("i", [0])
                    fcntl.ioctl(reader, termios.FIONREAD, available)
                    remaining = available[0]
                    while remaining:
                        data = os.read(reader, remaining)
                        if not data:
                            break
                        # The transport may have already queued earlier bytes.
                        self._loop.call_soon(self.pipe_data_received, fd, data)
                        remaining -= len(data)
                    pipe.close()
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


async def command_result(argv, env=None, stdin=asyncio.subprocess.DEVNULL, *, timeout=None, capture=True):
    # Own the capture transports so cancellation does not wait for EOF
    # from an escaped descendant that inherited the command's output.
    output = asyncio.subprocess.PIPE if capture else None
    proc = transport = None

    def own(channel):
        nonlocal transport, proc
        transport, proc = channel

    try:
        await finish_spawn(open_process(
            *argv, env=env, stdin=stdin, stdout=output, stderr=output, start_new_session=True,
            stream_protocol=CommandStreams), own)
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


async def run_until_signal(work, signals):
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
        for number in signals:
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


async def start_group(argv, environment, stdin, *, output=asyncio.subprocess.DEVNULL):
    return await asyncio.create_subprocess_exec(
        *argv, env=environment, stdin=stdin, stdout=output, stderr=output, start_new_session=True)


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
