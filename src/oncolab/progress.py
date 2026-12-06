"""Render progress from events supplied by the running operation.

Live rows, elapsed times, and retained summaries belong here. Progress
must not decide whether a command ran or whether a VM was released.
"""

import asyncio
import os
import sys
import termios
from contextlib import suppress
from itertools import islice
from time import monotonic

from wcwidth import clip, width, wrap

from .duration import format_duration
from .standard import STANDARD_SETUP
from .terminal import TerminalOutput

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
        labels.append("Reading Drive configuration…")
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


class LiveDisplay:
    """Render preparation progress and clear it when its scope exits."""

    def __init__(self, output, labels, color):
        self.output = output
        self.labels = labels
        self.color = color
        self.label_width = max(map(width, labels), default=1)
        self.rows = []
        self.timer = None
        self.paused = False
        self.setting_up = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        await self.stop(closing=True)

    async def stop(self, *, closing=False):
        self.rows = []
        self.pause()
        if closing:
            await self.output.finish_status()
        else:
            await self.output.clear()

    def schedule(self, delay=0):
        if self.timer:
            self.timer.cancel()
        if (self.output.fd is not None and not self.paused
                and (self.setting_up or not self.output.line_open or self.output.deferred)):
            self.timer = asyncio.get_running_loop().call_later(delay, self.draw)

    def draw(self):
        self.timer = None
        if self.output.fd is None:
            return
        if self.setting_up and self.output.line_open:
            # After authentication, setup can start progress on a fresh line.
            self.output.finish_startup_line()
        if not self.output.ready_for_status():
            self.schedule(.1)
            return
        try:
            columns, height = os.get_terminal_size(self.output.fd)
        except OSError:
            return
        columns, height = columns or 80, height or 24
        now = monotonic()
        visible = (line for row in self.rows for line in
                   format_row(row, self.label_width, columns, now, self.color, height))
        lines = [clip(line, 0, columns - 1) if width(line) >= columns else line
                 for line in islice(visible, height)]
        self.output.draw_status(lines, columns)
        if lines or self.output.height or self.output.pending:
            self.schedule(.1)

    def pause(self):
        self.paused = True
        if self.timer:
            self.timer.cancel()
            self.timer = None

    def resume(self, *, after_line=False):
        self.paused = False
        if self.rows:
            self.schedule(.1 if after_line else 0)

    async def retain(self, rows):
        await self.output.report_in_order(lambda: completed_rows(rows, self.labels, self.color))

    def show(self, label):
        if self.output.fd is None:
            return
        self.label_width = max(self.label_width, width(label() if callable(label) else label))
        self.rows = [(0, label, monotonic(), None, None)]
        self.schedule()

    async def step(self, label, command):
        self.show(label)
        return await command()

    def cleaning_up(self):
        if self.rows and self.output.fd is not None:
            self.output.finish_startup_line()
            self.show("Cleaning up…")
            self.resume()


async def progress_async(work, live, color, *, labels=(), setup=False, timings=False, display=None):
    if display is None:
        async with TerminalOutput(live) as output, LiveDisplay(output, labels, color) as owned:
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
            display.rows = timeline.rows(timings, clock_offset) or [
                (0, SETTING_UP, timeline.local_start or received, None, None)]
            display.schedule()

    async def finish_display(*, handoff=False):
        nonlocal finished
        if handoff:
            finished = True
            display.output.finish_startup_line()
            await display.stop()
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
                display.setting_up = True
                display.rows = timeline.rows(timings)
                display.schedule()

    async def run(_label, command):
        return await command()

    run.begin_setup = begin_setup
    run.pause_display = display.pause
    run.resume_display = lambda: display.resume(after_line=True)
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
            display.setting_up = False
            if not finished:
                display.resume()
