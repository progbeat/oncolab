"""Serialize terminal output and manage the tty used for live status."""

import asyncio
import os
import sys
import termios
from collections import deque
from contextlib import suppress
from signal import SIG_BLOCK, SIG_SETMASK, SIGTTOU, pthread_sigmask

from .diagnostics import diagnostic_bytes_async, diagnostic_line

PREPARATION_INPUT = termios.ECHO | termios.ECHONL | termios.NOFLSH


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
        self.saved_input = None
        self.line_open = False

    async def __aenter__(self):
        self.set_quiet_input(True)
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
            self.set_quiet_input(False)
            os.close(self.fd)
            self.fd = None
        self.pending = b""
        self.height = 0
        self.deferred.clear()

    def set_quiet_input(self, quiet):
        if self.fd is None or quiet == (self.saved_input is not None):
            return
        # Keep canonical editing and signals while keeping the tty from
        # echoing keys or discarding a partially written frame on Ctrl+C.
        previous = pthread_sigmask(SIG_BLOCK, {SIGTTOU})
        try:
            with suppress(OSError, termios.error):
                if os.tcgetpgrp(self.fd) != os.getpgrp():
                    return
                modes = termios.tcgetattr(self.fd)
                original = modes[3] & PREPARATION_INPUT
                modes[3] = (modes[3] & ~PREPARATION_INPUT) | (termios.NOFLSH if quiet else self.saved_input)
                termios.tcsetattr(self.fd, termios.TCSANOW, modes)
                self.saved_input = original if quiet else None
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

    def discard_cancelled_input(self):
        if self.fd is None or self.saved_input is None or self.saved_input & termios.NOFLSH:
            return
        # NOFLSH protects the drawing commands in the output queue. Discard
        # the interrupted input separately so the caller cannot read it.
        previous = pthread_sigmask(SIG_BLOCK, {SIGTTOU})
        try:
            with suppress(OSError, termios.error):
                if os.tcgetpgrp(self.fd) == os.getpgrp():
                    termios.tcflush(self.fd, termios.TCIFLUSH)
        finally:
            pthread_sigmask(SIG_SETMASK, previous)

    def ssh_input_modes(self, fd, modes):
        # The private SSH tty advertises the caller's original modes to the VM.
        if self.fd is not None and self.saved_input is not None and same_terminal(self.fd, fd):
            modes = modes.copy()
            modes[3] = (modes[3] & ~PREPARATION_INPUT) | self.saved_input
        return modes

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
        return True

    async def write_startup(self, data):
        if not self.defer_terminal(data):
            return False
        # Continue reading the SSH handoff marker even if the tty is paused.
        await self.clear()
        return self.fd is not None

    def finish_startup_line(self):
        if (self.fd is not None and (self.line_open or self.deferred or self.pending)
                and (not self.deferred or self.deferred[-1][1])):
            # A durable write ends a partial native line, even with no text.
            self.deferred.append((lambda: b"", False))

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
