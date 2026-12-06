"""Serialize terminal output and manage the tty used for live status."""

import asyncio
import os
import sys
import termios
from collections import deque
from contextlib import suppress
from signal import SIG_BLOCK, SIG_SETMASK, SIGTTOU, pthread_sigmask

from .diagnostics import diagnostic_bytes_async, diagnostic_line


def same_terminal(first, second):
    with suppress(OSError):
        if os.path.samestat(os.fstat(first), os.fstat(second)):
            return True
        # /dev/tty and the named slave have different stat identities.
        return os.tcgetpgrp(first) == os.tcgetpgrp(second) == os.getpgrp()
    return False


class TerminalOutput:
    """Keep durable writes and a temporary status area ordered on the caller's tty."""

    def __init__(self, live):
        self.fd = None
        if live and sys.stdout is not None:
            with suppress(OSError, ValueError):
                self.fd = os.open(os.ttyname(sys.stdout.fileno()), os.O_WRONLY | os.O_NONBLOCK | os.O_NOCTTY)
        self.height = 0
        self.pending = b""
        self.pending_height = 0
        self.deferred = deque()
        self.echo = 0
        self.line_open = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        try:
            await self.finish()
        finally:
            self.close()

    async def finish(self):
        if self.fd is not None:
            await self.finish_status()
            self.close()

    async def finish_status(self):
        self.resume_terminal_output()
        await self.clear(wait=True, closing=True)

    def close(self):
        if self.fd is not None:
            self.release_input()
            os.close(self.fd)
            self.fd = None
        self.pending = b""
        self.height = 0
        self.deferred.clear()

    def set_echo(self, enabled):
        if self.fd is None:
            return
        # Keep canonical editing and signals. Kernel echo would be another
        # terminal writer and could move the cursor before we erase the frame.
        # The output terminal can echo keys even when stdin is redirected.
        previous = pthread_sigmask(SIG_BLOCK, {SIGTTOU})
        try:
            with suppress(OSError, termios.error):
                if os.tcgetpgrp(self.fd) != os.getpgrp():
                    return
                modes = termios.tcgetattr(self.fd)
                mask = termios.ECHO | termios.ECHONL
                echo = (modes[3] & mask) if not enabled else 0
                if echo or self.echo:
                    modes[3] = (modes[3] & ~mask) | (self.echo if enabled else 0)
                    termios.tcsetattr(self.fd, termios.TCSANOW, modes)
                    self.echo = echo
        finally:
            pthread_sigmask(SIG_SETMASK, previous)

    def resume_terminal_output(self):
        if self.fd is None or not (self.height or self.pending or self.deferred):
            return
        # Finish the display even if software flow control had
        # stopped its output. Leave another foreground job's tty alone.
        previous = pthread_sigmask(SIG_BLOCK, {SIGTTOU})
        try:
            with suppress(OSError, termios.error):
                if os.tcgetpgrp(self.fd) == os.getpgrp():
                    termios.tcflow(self.fd, termios.TCOON)
        finally:
            pthread_sigmask(SIG_SETMASK, previous)

    def release_input(self):
        if self.echo:
            self.set_echo(True)

    def owns_echo(self, fd):
        if self.echo:
            with suppress(OSError):
                return os.tcgetpgrp(fd) == os.getpgrp()
        return False

    def restore_echo_in(self, fd, modes):
        if self.owns_echo(fd):
            modes[3] |= self.echo

    def handoff_input(self, fd):
        # SSH's terminal scope now owns restoring the original input modes.
        if self.owns_echo(fd):
            self.echo = 0

    def write_frame(self, data, height):
        try:
            written = os.write(self.fd, data)
        except BlockingIOError:
            return False
        except OSError:
            self.close()
            return False
        self.pending = data[written:]
        self.pending_height = height
        if not self.pending:
            self.height = height
        return not self.pending

    def flush(self):
        return not self.pending or self.write_frame(self.pending, self.pending_height)

    def ready_for_status(self):
        if self.deferred and not self.drain():
            return False
        return self.flush() and self.fd is not None and not self.line_open

    def draw_status(self, lines, columns):
        frame = self.erase() if self.height or lines else ""
        if lines:
            if not self.echo:
                self.set_echo(False)
            frame += "\r\n".join(lines)
            # Leave the cursor at the right edge without arming line wrap.
            if columns > 1:
                frame += f"\r\x1b[{columns - 1}C"
        if frame:
            self.write_frame(frame.encode(), len(lines))

    def erase(self):
        up = "" if self.height < 2 else ("\x1b[A" if self.height == 2 else f"\x1b[{self.height - 1}A")
        return "\r" + up + "\x1b[J"

    def drain(self):
        if not self.flush():
            return False
        if self.height and not self.write_frame(self.erase().encode(), 0):
            return False
        while self.deferred:
            render, native = self.deferred[0]
            if not native and self.line_open:
                written = self.write_frame(self.terminal_newlines(b"\n"), 0)
                if written or self.pending:
                    self.line_open = False
                if not written:
                    return False
            data = render()
            written = not data or self.write_frame(data, 0)
            if written or self.pending:
                self.deferred.popleft()
                if native and data:
                    self.line_open = not data.endswith(b"\n")
            if not written:
                return False
        return True

    async def clear(self, *, wait=False, closing=False, until=None):
        try:
            # Each drain attempt runs synchronously on the event loop.
            # A blocked tty cannot stop other tasks from updating progress.
            deadline = .2 if closing or asyncio.current_task().cancelling() else None
            async with asyncio.timeout(deadline):
                while not self.drain():
                    if self.fd is None or not wait or until is not None and until.done():
                        return False
                    await asyncio.sleep(.01)
        except TimeoutError:
            # The owner can finish draining on exit. Keep the erase ahead of
            # any report submitted while the tty is still blocked.
            return False
        finally:
            if not self.height and not self.pending:
                self.release_input()
        return True

    async def write_startup(self, data, until):
        if not self.defer_terminal(data):
            return False
        await self.clear(wait=True, until=until)
        return self.fd is not None

    @property
    def at_line_boundary(self):
        return not (self.line_open or self.pending or self.deferred)

    def shares_stderr(self):
        return (self.fd is not None and sys.stderr is not None and sys.stderr.isatty()
                and same_terminal(self.fd, sys.stderr.fileno()))

    def terminal_newlines(self, data):
        data = data.replace(b"\r\n", b"\n")
        with suppress(OSError, termios.error):
            flags = termios.tcgetattr(self.fd)[1]
            if flags & termios.OPOST and flags & termios.ONLCR:
                return data
        return data.replace(b"\n", b"\r\n")

    async def report_in_order(self, render):
        if self.shares_stderr():
            # Format for the terminal mode when bytes are actually written.
            self.deferred.append((lambda: self.terminal_newlines(render()), False))
            await self.clear()
        else:
            await diagnostic_bytes_async(render())

    async def report(self, data):
        if data:
            await self.report_in_order(lambda: data)

    def defer_terminal(self, data):
        if self.fd is None:
            return False
        self.deferred.append((lambda: data, True))
        return True

    async def report_message(self, message):
        await self.report(diagnostic_line(message, sys.stderr))
