"""Render progress from events supplied by the running operation.

Live rows, elapsed times, and retained summaries belong here. Progress
must not decide whether a command ran or whether a VM was released.
"""

import asyncio
import os
import select
import sys
import termios
from contextlib import suppress
from itertools import islice
from time import monotonic

from wcwidth import clip, width, wrap

from .diagnostics import diagnostic_bytes_async
from .duration import format_duration

ALLOCATING = "Creating Colab VM…"
CHECKING_LOGIN = "Checking Colab sign-in…"
WAITING = "Waiting to retry…"
CONNECTING = "Connecting via SSH…"
SETTING_UP = "Setting up…"
STARTING_SETUP = "Starting remote setup…"
COPYING = "Copying files…"
DRIVE_PREPARATION = ("Preparing FUSE…", "Preparing rclone…", "Starting Drive mounts…")


def display_label(label):
    return "".join(char if char.isprintable() else " " if char.isspace() else ascii(char)[1:-1]
                   for char in label)


def preparation_labels(plan, has_copy=False, volumes=None):
    labels = [ALLOCATING, CHECKING_LOGIN, WAITING, CONNECTING, SETTING_UP, "  " + STARTING_SETUP,
              "  Starting remote runner…", "  Receiving launch data…"]
    if has_copy:
        labels.append("  " + COPYING)
    setup = plan.get("setup", {})
    labels.extend("  " + display_label(step["description"]) for step in setup.values())
    if mounts := plan.get("mounts"):
        labels.extend("  " + label for label in (*DRIVE_PREPARATION, "Receiving Drive config…", "Removing temporary Drive config…"))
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
        self.local_end = None
        self.wait_started = local_start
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
                rows.append((2, label, self.starts[key] + offset,
                             ended + offset if ended is not None else None, status))
        # Before the runner reports, live waiting follows any completed receipt.
        # Delivery overlaps VM work and is retained only on early failure.
        if self.local_start is not None and self.started is None and (self.local_end is None or self.status):
            if "launch-data" not in self.starts or self.ends.get("launch-data", (None, None))[1] == 0:
                rows.append((2, STARTING_SETUP, self.wait_started, self.local_end, self.status))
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
    """Animate only while preparation owns the terminal. Never consume its input."""
    def __init__(self, live, labels, color):
        self.fd = None
        self.poll = select.poll()
        if live:
            with suppress(OSError, ValueError):
                self.fd = os.open(os.ttyname(sys.stdout.fileno()), os.O_WRONLY | os.O_NONBLOCK | os.O_NOCTTY)
                self.poll.register(self.fd, select.POLLOUT)
        self.color = color
        self.label_width = max(map(width, labels), default=1)
        self.rows = []
        self.height = 0
        self.timer = None
        self.paused = False

    def write(self, frame):
        if self.fd is None:
            return False
        data = frame.encode()
        try:
            if os.write(self.fd, data) == len(data):
                return True
        except BlockingIOError:
            return False  # No bytes reached the terminal; retry from the last drawn frame.
        except OSError:
            pass
        # A partial frame makes further relative cursor moves unreliable.
        os.close(self.fd)
        self.fd = None
        return False

    def schedule(self, delay=0):
        if self.timer:
            self.timer.cancel()
        if self.fd is not None and not self.paused:
            self.timer = asyncio.get_running_loop().call_later(delay, self.draw)

    def draw(self):
        self.timer = None
        if self.fd is None:
            return
        if not self.poll.poll(0):
            self.schedule(.1)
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
        # Clear and replace in a single write. Leave the cursor at the right
        # edge, so native echo cannot cover the spinner between frames.
        frame = self.erase() if self.height or lines else ""
        if lines:
            lines = [clip(line, 0, columns - 1) if width(line) >= columns else line for line in lines]
            frame += "\r\n".join(lines)
            frame += f"\r\x1b[{columns - 1}C " if columns > 1 else " "
        if frame and self.write(frame):
            self.height = len(lines)
        if lines or self.height:
            self.schedule(.1)

    def erase(self):
        up = "" if self.height < 2 else ("\x1b[A" if self.height == 2 else f"\x1b[{self.height - 1}A")
        return "\r" + up + "\x1b[J"

    def pause(self):
        if self.timer:
            self.timer.cancel()
            self.timer = None
        if self.height:
            self.write(self.erase())
        self.height = 0
        self.paused = True

    def resume(self, *, after_line=False):
        if self.paused and self.fd is not None:
            if not after_line and self.timer is None:
                self.write("\r\n")
            self.paused = False
            self.schedule(.1 if after_line else 0)

    def close(self):
        self.pause()
        if self.fd is not None:
            os.close(self.fd)
            self.fd = None


async def progress_async(work, live, color, *, labels=(), setup=False, timings=False, setup_started=None):
    timeline = SetupTimeline(setup_started) if setup and (live or timings) else None
    display = LiveDisplay(live, labels, color)
    clock_offset = float("inf")
    published = set()

    async def run(label, command):
        if setup or display.fd is None:
            return await command()
        display.label_width = max(display.label_width, width(label() if callable(label) else label))
        row = (0, label, monotonic(), None, None)
        display.rows.append(row)
        display.schedule()
        try:
            return await command()
        finally:
            display.rows.remove(row)
            display.schedule()

    def setup_event(kind, *fields):
        nonlocal clock_offset
        received = monotonic()
        display.resume()
        if kind == "setup-finish":
            timeline.local_end = received
        if kind == "setup-done" and fields[0] == "launch-data":
            timeline.wait_started = received
        timeline.event(kind, *fields)
        if display.fd is None:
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
        display.close()
        if timings and timeline is not None and timeline.status is not None:
            # A ready service may fail before handoff. Publish only new outcomes.
            rows = [row for row in timeline.rows(True) if row not in published]
            if rows:
                published.update(rows)
                await diagnostic_bytes_async(completed_rows(rows, labels, color))

    def end_setup(status, *, require_remote_start=False):
        if (timeline is not None and setup_started is not None and timeline.finished is None
                and (not require_remote_start or timeline.started is not None)):
            timeline.status = status
            timeline.finished = timeline.local_end = monotonic()

    run.pause_display = display.pause
    run.resume_after_line = lambda: display.resume(after_line=True)
    run.finish_display = finish_display
    run.end_setup = end_setup
    run.invalidate = display.schedule if display.fd is not None else None
    if timeline is not None:
        run.setup_event = setup_event
        if setup_started is not None:
            display.rows = timeline.rows(timings)
            display.schedule()
    try:
        return await work(run)
    except Exception as exc:
        end_setup(getattr(exc, "status", 1))
        raise
    finally:
        await finish_display()


async def run_step(label, command, live, color, *, labels=()):
    return await progress_async(lambda run: run(label, command), live, color, labels=labels)
