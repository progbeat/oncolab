"""Render progress from events supplied by the running operation.

Live rows, elapsed times, and retained summaries belong here. Progress
must not decide whether a command ran or whether a VM was released.
"""

import asyncio
import os
import sys
import termios
from collections import deque
from contextlib import suppress
from itertools import islice
from signal import SIG_BLOCK, SIG_SETMASK, SIGTTOU, pthread_sigmask
from time import monotonic

from wcwidth import clip, width, wrap

from .diagnostics import diagnostic_bytes_async, diagnostic_line
from .duration import format_duration
from .standard import STANDARD_SETUP

ALLOCATING = "Creating Colab VM…"
CHECKING_LOGIN = "Checking Colab sign-in…"
WAITING = "Waiting to retry…"
CONNECTING = "Connecting via SSH…"
SETTING_UP = "Setting up…"
STARTING_SETUP = "Starting remote setup…"
COPYING = "Copying files…"


def display_label(label):
    return "".join(char if char.isprintable() else " " if char.isspace() else ascii(char)[1:-1]
                   for char in label)


def preparation_labels(plan, has_copy=False, volumes=None):
    labels = [ALLOCATING, CHECKING_LOGIN, WAITING, CONNECTING, SETTING_UP, "  " + STARTING_SETUP,
              "  Receiving setup environment…", "  Receiving command data…"]
    if has_copy:
        labels.append("  " + COPYING)
    setup = plan.get("setup", {})
    labels.extend("  " + display_label(step["description"]) for step in setup.values())
    if mounts := plan.get("mounts"):
        labels.extend("  " + label for label, _ in STANDARD_SETUP.values())
        labels.extend(("  Starting Drive mounts…", "  Receiving Drive config…", "  Removing temporary Drive config…"))
        claimed = {step.get("mount") for step in setup.values()}
        labels.extend(display_label(f"  Mounting {name.removeprefix('mounts.')}…") for name in mounts if name not in claimed)
    for name, volume in (volumes or {}).items():
        labels.extend((display_label(f"Starting local NFS export {name}…"),
                       display_label(f"  Connecting NFS export for {volume['target']}…")))
    return labels


class SetupTimeline:
    """Track readiness through the actual graph, not job duration estimates."""

    def __init__(self, local_start=None):
        self.local_start = local_start
        self.local_end = self.plan_ready = None
        self.started = self.finished = None
        self.status = None
        self.jobs = {}
        self.starts = {}
        self.ends = {}
        self.ready_at = {}

    def event(self, kind, *fields):
        if kind == "setup-start":
            self.started, = fields
        elif kind == "setup-job":
            key, label, dependencies = fields
            self.jobs[key] = (display_label(label) if label is not None else None, dependencies)
        elif kind == "setup-active":
            key, started = fields
            self.starts[key] = started
        elif kind == "setup-done":
            key, ended, status = fields
            self.ends[key] = (ended, status)
            if status == 0:
                self.ready_at[key] = ended
        elif kind == "service-exit":
            key, ended, status = fields
            if key in self.ready_at:
                self.ends[key] = (ended, status)
        elif kind == "setup-finish":
            self.finished, self.status = fields
        else:
            raise ValueError("Invalid setup progress event")

    def candidates(self):
        def blockers(keys):
            # An unfinished prerequisite necessarily becomes ready no earlier
            # than the observed completed ones. At a resolved join, the last
            # successful prerequisite determines readiness.
            outstanding = [key for key in keys if key not in self.ends]
            if outstanding or not keys:
                return outstanding
            return [max(keys, key=lambda key: self.ready_at.get(key, self.ends[key][0]))]

        failures = [key for key, (_, status) in self.ends.items() if status]
        todo = failures or blockers(self.jobs)
        visited = set()
        while todo:
            key = todo.pop()
            if key in visited:
                continue
            visited.add(key)
            todo.extend(blockers(self.jobs[key][1]))
        return {key for key in visited if key in self.ends and self.ends[key][1] is not None}

    def rows(self, timings, offset=0):
        if self.started is None and self.local_start is None:
            return []
        if self.finished is not None and (not timings or self.status is None):
            return []
        if self.local_start is None:
            rows = [(0, SETTING_UP, self.started + offset,
                     self.finished + offset if self.finished is not None else None, self.status)]
        else:
            rows = [(0, SETTING_UP, self.local_start, self.local_end, self.status)]
        keep = self.candidates() if timings else set()
        jobs = [key for key in self.starts if key in keep or self.finished is None and key not in self.ends]
        for key in jobs:
            label, _ = self.jobs[key]
            if label:
                ended, status = self.ends.get(key, (None, None))
                if key == "plan" and self.local_start is not None:
                    rows.append((2, label, self.local_start, self.plan_ready, status))
                else:
                    rows.append((2, label, self.starts[key] + offset,
                                 ended + offset if ended is not None else None, status))
        if self.local_start is not None and self.started is None and (self.local_end is None or self.status):
            rows.append((2, STARTING_SETUP, self.local_start, self.local_end, self.status))
        return rows


def styled(value, code, color):
    return f"\x1b[{code}m{value}\x1b[0m" if color and value else value


def format_row(row, label_width, columns, now, color, height=1):
    indent, source, started, ended, status = row
    label = source() if callable(source) else source
    waiting = label == WAITING
    timer = format_duration((now if ended is None else ended) - started).rjust(6)
    available = max(1, columns - indent - len(timer) - 5)
    if width(label) > available:
        label = clip(label, 0, available - 1).rstrip() + "…"
    padding = " " * max(0, min(available, label_width - indent) - width(label))
    if ended is None:
        frames = "⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏"
        mark = frames[int(now * 10) % len(frames)]
    else:
        mark = styled("✗" if status else "✓", 31 if status else 32, color)
    line = " " * indent + mark + " " + styled(label, 2, color) + padding + "  " + styled(timer, 36, color)
    if callable(source):
        prefix, detail = source.details()
        extra = styled(display_label(prefix), 2, color) + styled(display_label(detail), 33 if waiting else 2, color)
        if extra:
            if width(line) + 2 + width(extra) < columns:
                return [line + "  " + extra]
            details = wrap(extra, max(1, columns - 1), break_on_hyphens=False)
            return [*details[:height - 1], line]
    return [line]


def completed_rows(rows, labels, color):
    stream = sys.stderr
    if stream is None:
        return b""
    tty = stream.isatty() and os.environ.get("TERM", "dumb") != "dumb"
    columns = sys.maxsize
    newline = "\n"
    if stream.isatty():
        with suppress(OSError, ValueError, termios.error):
            fd = stream.fileno()
            flags = termios.tcgetattr(fd)[1]
            if not (flags & termios.OPOST and flags & termios.ONLCR):
                newline = "\r\n"
            if tty:
                columns = os.get_terminal_size(fd).columns or 80
    label_width = max(map(width, labels), default=1)
    return "".join(line + newline for row in rows
                   for line in format_row(row, label_width, columns, 0, color and tty)).encode()


def same_terminal(first, second):
    with suppress(OSError):
        if os.path.samestat(os.fstat(first), os.fstat(second)):
            return True
        # /dev/tty and the named slave have different stat identities.
        return os.tcgetpgrp(first) == os.tcgetpgrp(second) == os.getpgrp()
    return False


class LiveDisplay:
    """Own the preparation display until the terminal goes to SSH."""

    def __init__(self, live, labels, color):
        self.fd = None
        if live and sys.stdout is not None:
            with suppress(OSError, ValueError):
                self.fd = os.open(os.ttyname(sys.stdout.fileno()), os.O_WRONLY | os.O_NONBLOCK | os.O_NOCTTY)
        self.labels = labels
        self.color = color
        self.label_width = max(map(width, labels), default=1)
        self.rows = []
        self.height = 0
        self.pending = b""
        self.pending_height = 0
        self.deferred = deque()
        self.echo = 0
        self.timer = None
        self.paused = False
        self.line_open = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        try:
            self.resume_terminal_output()
            await self.clear(wait=True, closing=True)
        finally:
            self.close()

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

    def schedule(self, delay=0):
        if self.timer:
            self.timer.cancel()
        if self.fd is not None and not self.paused and not self.line_open:
            self.timer = asyncio.get_running_loop().call_later(delay, self.draw)

    def draw(self):
        self.timer = None
        if self.fd is None:
            return
        if not self.flush():
            self.schedule(.1)
            return
        if self.fd is None:
            return
        try:
            columns, height = os.get_terminal_size(self.fd)
        except OSError:
            return
        columns, height = columns or 80, height or 24
        now = monotonic()
        visible = (line for row in self.rows for line in
                   format_row(row, self.label_width, columns, now, self.color, height))
        lines = list(islice(visible, height))
        # Leave the cursor to the right of the spinner without writing into
        # the last cell, which would arm an automatic line wrap.
        frame = self.erase() if self.height or lines else ""
        if lines:
            if not self.echo:
                self.set_echo(False)
            lines = [clip(line, 0, columns - 1) if width(line) >= columns else line for line in lines]
            frame += "\r\n".join(lines)
            if columns > 1:
                frame += f"\r\x1b[{columns - 1}C"
        if frame:
            self.write_frame(frame.encode(), len(lines))
        if lines or self.height or self.pending:
            self.schedule(.1)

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
        if self.timer:
            self.timer.cancel()
            self.timer = None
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
            self.close()
            return False
        finally:
            if not self.height and not self.pending:
                self.release_input()
        return True

    async def pause(self, until=None):
        self.paused = True
        return await self.clear(wait=True, until=until)

    def resume(self, *, after_line=False):
        self.paused = False
        if self.rows:
            self.schedule(.1 if after_line else 0)

    async def write_startup(self, data, until=None):
        if not self.defer_terminal(data):
            return False
        if await self.pause(until) and not self.line_open:
            self.resume(after_line=True)
        return self.fd is not None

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

    async def retain(self, rows):
        await self.report_in_order(lambda: completed_rows(rows, self.labels, self.color))

    async def step(self, label, command, *, live=True):
        if not live or self.fd is None:
            return await command()
        self.label_width = max(self.label_width, width(label() if callable(label) else label))
        row = (0, label, monotonic(), None, None)
        self.rows = [row]
        self.schedule()
        try:
            return await command()
        finally:
            self.rows = []
            await self.clear()


async def progress_async(work, live, color, *, labels=(), setup=False, timings=False, display=None):
    if display is None:
        async with LiveDisplay(live, labels, color) as owned:
            return await progress_async(work, live, color, setup=setup, timings=timings, display=owned)
    if not setup:
        return await work(display.step)

    timeline = SetupTimeline() if live or timings else None
    clock_offset = float("inf")
    published = set()
    finished = False

    def setup_event(kind, *fields):
        nonlocal clock_offset
        received = monotonic()
        if kind == "setup-finish":
            timeline.local_end = received
        elif kind == "setup-done" and fields[0] == "plan":
            timeline.plan_ready = received
        timeline.event(kind, *fields)
        if not live or finished:
            return
        if kind == "setup-job":
            if fields[1]:
                display.label_width = max(display.label_width, 2 + width(display_label(fields[1])))
        else:
            when = fields[0] if kind in ("setup-start", "setup-finish") else fields[1]
            clock_offset = min(clock_offset, received - when)
            display.rows = timeline.rows(timings, clock_offset)
            display.schedule()

    async def finish_display():
        nonlocal finished
        finished = True
        display.rows = []
        await display.clear()
        if timings and timeline is not None and timeline.status is not None:
            # A ready service may fail before handoff. Publish only new outcomes.
            rows = [row for row in timeline.rows(True) if row not in published]
            if rows:
                published.update(rows)
                await display.retain(rows)

    def end_setup(status):
        if timeline is not None and timeline.local_start is not None and timeline.finished is None:
            timeline.status = status
            timeline.finished = timeline.local_end = monotonic()

    def begin_setup(when):
        if timeline is not None:
            timeline.local_start = when
            if live:
                display.rows = timeline.rows(timings)
                display.schedule()

    async def run(_label, command):
        return await command()

    run.step = display.step
    run.begin_setup = begin_setup
    run.pause_display = display.pause
    run.write_startup = display.write_startup
    run.defer_terminal = display.defer_terminal
    run.restore_echo_in = display.restore_echo_in
    run.handoff_input = display.handoff_input
    run.report = display.report
    run.finish_display = finish_display
    run.end_setup = end_setup
    if timeline is not None:
        run.setup_event = setup_event
    try:
        return await work(run)
    except (Exception, KeyboardInterrupt) as exc:
        end_setup(getattr(exc, "status", 1))
        raise
    finally:
        try:
            await finish_display()
        finally:
            display.resume()
