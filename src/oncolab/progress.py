"""Render progress from events supplied by the running operation.

Live rows, elapsed times, and retained summaries belong here. Progress
must not decide whether a command ran or whether a VM was released.
"""

import sys

from .diagnostics import diagnostic_bytes, diagnostic_bytes_async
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


def preparation_labels(plan, has_copy=False):
    labels = [ALLOCATING, CHECKING_LOGIN, WAITING, CONNECTING, SETTING_UP, "  " + STARTING_SETUP]
    if has_copy:
        labels.append("  " + COPYING)
    setup = plan.get("setup", {})
    labels.extend("  " + display_label(step["description"]) for step in setup.values())
    if mounts := plan.get("mounts"):
        labels.extend("  " + label for label in (*DRIVE_PREPARATION, "Receiving Drive config…"))
        claimed = {step.get("mount") for step in setup.values()}
        labels.extend(display_label(f"  Mounting {name.removeprefix('mounts.')}…") for name in mounts if name not in claimed)
    return labels


class SetupTimeline:
    """Track readiness through the actual graph, not job duration estimates."""

    def __init__(self, local_start=None):
        self.local_start = local_start
        self.remote_ready = self.local_end = None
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
            if timings or self.remote_ready is None:
                rows.append((2, STARTING_SETUP, self.local_start,
                             self.remote_ready if self.remote_ready is not None else self.local_end,
                             0 if self.remote_ready is not None else self.status))
        keep = self.candidates() if timings else set()
        jobs = [key for key in self.starts if key in keep or self.finished is None and key not in self.ends]
        for key in jobs:
            label, _ = self.jobs[key]
            if label:
                ended, status = self.ends.get(key, (None, None))
                rows.append((2, label, self.starts[key] + offset,
                             ended + offset if ended is not None else None, status))
        return rows


def completed_steps(rows, labels, color):
    diagnostic_bytes(completed_rows(rows, labels, color))


def completed_rows(rows, labels, color):
    """Write the retained transcript apart from both live UI and stdout."""
    import os
    import termios
    from contextlib import suppress

    from prompt_toolkit.utils import get_cwidth

    stream = sys.stderr
    if stream is None:
        return b""
    terminal = stream.isatty()
    tty = terminal and os.environ.get("TERM", "dumb") != "dumb"
    color = color and tty
    width = max((get_cwidth(label) for label in labels), default=1)
    try:
        fd = stream.fileno()
    except (AttributeError, OSError, ValueError):
        fd = None
    newline = "\n"
    if terminal and fd is not None:
        # Local OpenSSH puts a shared terminal in raw mode while the remote
        # relay sends these rows back. Raw LF advances without returning to
        # column zero; supply CR only if the terminal won't add it itself.
        with suppress(OSError, termios.error):
            flags = termios.tcgetattr(fd)[1]
            if not (flags & termios.OPOST and flags & termios.ONLCR):
                newline = "\r\n"
    lines = bytearray()
    with suppress(OSError, ValueError):
        for indent, label, started, ended, status in rows:
            label = display_label(label)
            duration = format_duration(ended - started)
            padding = width - indent - get_cwidth(label)
            if tty:
                columns = os.get_terminal_size(stream.fileno()).columns
                available = max(1, columns - indent - 3 - 2 - max(6, len(duration)))
                if get_cwidth(label) > available:
                    prefix = ""
                    for char in label:
                        if get_cwidth(prefix) + get_cwidth(char) >= available:
                            break
                        prefix += char
                    label = prefix + "…"
                padding = min(padding, available - get_cwidth(label))
            mark = "✗" if status else "✓"
            if color:
                mark = f"\x1b[{31 if status else 32}m{mark}\x1b[0m"
            timer = f"{duration:>6}"
            if color:
                label = f"\x1b[2m{label}\x1b[0m"
                timer = f"\x1b[36m{timer}\x1b[0m"
            line = f"{' ' * indent}{mark} {label}{' ' * max(0, padding)}  {timer}{newline}"
            lines.extend(line.encode("utf-8"))
    return bytes(lines)


async def progress_async(work, live, color, *, labels=(), setup=False, timings=False, setup_started=None):
    import asyncio
    import os
    from contextlib import ExitStack, suppress
    from time import monotonic

    refresh_interval = 0.1
    timeline = SetupTimeline(setup_started) if setup and (live or timings) else None
    clock_offset = float("inf")
    with ExitStack() as stack:
        bar = None
        paused = False
        refresh = None
        if live:
            native_input = sys.stdin is not None and sys.stdin.isatty()
            from prompt_toolkit.data_structures import Point
            from prompt_toolkit.filters import Condition
            from prompt_toolkit.layout import ConditionalContainer, Dimension, FormattedTextControl, HSplit, Window
            from prompt_toolkit.utils import get_cwidth
            from prompt_toolkit.formatted_text import to_formatted_text
            from prompt_toolkit.input import create_pipe_input
            from prompt_toolkit.output.vt100 import Vt100_Output
            from prompt_toolkit.shortcuts import ProgressBar
            from prompt_toolkit.shortcuts.progress_bar import Formatter, ProgressBarCounter, SpinningWheel, Text
            from prompt_toolkit.styles import Style

            class Dots(SpinningWheel):
                frames = "⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏"

                def format(self, progress_bar, progress, width):
                    frame = self.frames[int(monotonic() / refresh_interval) % len(self.frames)]
                    return [("class:spinning-wheel", frame)]

            planned_width = max((get_cwidth(label) for label in labels), default=1)

            def reserve(label):
                nonlocal planned_width
                width = get_cwidth(label if isinstance(label, str) else label())
                planned_width = max(planned_width, width)

            def clipped(value, width):
                if get_cwidth(value) <= width:
                    return value
                cells = 1
                end = 0
                for char in value:
                    cells += get_cwidth(char)
                    if cells > width:
                        break
                    end += 1
                return value[:end] + "…" if width else ""

            class ActiveLabel(Formatter):
                def get_width(self, progress_bar):
                    remaining = output.get_size().columns - 5 - timer.get_width(progress_bar).preferred
                    return Dimension.exact(max(1, min(planned_width, remaining)))

                def format(self, progress_bar, counter, width):
                    value = "".join(t for _, t, *_ in to_formatted_text(counter.label))
                    return [("class:label", clipped(value, width))]

            class Timer(Formatter):
                def __init__(self):
                    self.width = 6

                @staticmethod
                def value(counter):
                    ended = getattr(counter, "ended", None)
                    return format_duration((monotonic() if ended is None else ended) - counter.started)

                def get_width(self, progress_bar):
                    self.width = max([self.width, *(len(self.value(c)) for c in progress_bar.counters)])
                    return Dimension.exact(self.width)

                def format(self, progress_bar, counter, width):
                    return [("class:timer", self.value(counter).rjust(width))]

            class SetupLabel(ActiveLabel):
                def get_width(self, progress_bar):
                    return Dimension.exact(super().get_width(progress_bar).preferred + 2)

                def format(self, progress_bar, counter, width):
                    indent = getattr(counter, "indent", 0)
                    ended = getattr(counter, "ended", None)
                    if ended is None:
                        icon = Dots().format(progress_bar, counter, 1)
                    elif counter.status:
                        icon = [("class:failed", "✗")]
                    else:
                        icon = [("class:check", "✓")]
                    return [("", " " * indent), *icon, ("", " "),
                            *super().format(progress_bar, counter, max(0, width - 2 - indent))]

            timer = Timer()
            active_label = ActiveLabel()

            def detail_parts(progress_bar):
                for counter in progress_bar.counters:
                    if parts := getattr(counter.label, "detail_parts", None):
                        return parts()
                    if detail := getattr(counter.label, "detail", None):
                        return [("class:label", detail())]
                return []

            def detail_inline(progress_bar, detail):
                remaining = (output.get_size().columns - 3 - 2
                             - active_label.get_width(progress_bar).preferred
                             - timer.get_width(progress_bar).preferred)
                cells = sum(get_cwidth(value) for _, value in detail)
                return cells and cells + 2 <= remaining

            class Details(Formatter):
                def get_width(self, progress_bar):
                    if detail_inline(progress_bar, detail_parts(progress_bar)):
                        return Dimension(min=0, weight=1)
                    return Dimension.exact(0)

                def format(self, progress_bar, counter, width):
                    parts = detail_parts(progress_bar)
                    return [("class:label", "  "), *parts] if width else []

            class ProgressRows(HSplit):
                def write_to_screen(self, screen, mouse_handlers, write_position, parent_style, erase_bg, z_index):
                    super().write_to_screen(screen, mouse_handlers, write_position, parent_style, erase_bg, z_index)
                    # Leave the visible terminal cursor after the status, also
                    # when the first spinner has focus in a multi-row setup.
                    window = bar.app.layout.current_window
                    if rows := screen.visible_windows_to_write_positions.get(window):
                        screen.set_cursor_position(window, Point(
                            write_position.width - 1, rows.ypos + rows.height - 1))

            class PreparationBar(ProgressBar):
                @property
                def app(self):
                    return self._preparation_app

                @app.setter
                def app(self, application):
                    # ProgressBar starts the renderer immediately after assigning
                    # its app; set the interval before it starts the refresh task.
                    application.refresh_interval = refresh_interval
                    if not setup:
                        application.min_redraw_interval = 0
                    application.erase_when_done = True
                    if native_input:
                        application.before_render += self.clear_frame
                        application.after_render += self.finish_frame
                    self._preparation_app = application
                    # ProgressBar's built-in title has a fixed one-row height.
                    details = ConditionalContainer(
                        Window(FormattedTextControl(self.wrapped_detail),
                               dont_extend_height=True, wrap_lines=True),
                        filter=Condition(lambda: bool(self.wrapped_detail())),
                    )
                    application.layout.container = ProgressRows([details, application.layout.container])

                @staticmethod
                def clear_frame(app):
                    output.drawing = True
                    if app.renderer.last_rendered_screen is not None:
                        app.renderer.erase()

                @staticmethod
                def finish_frame(app):
                    if app.renderer.last_rendered_screen is not None:
                        # Native echo starts beyond the last cell, as in uv.
                        output.write(" ")
                    output.drawing = False
                    output.flush()

                def wrapped_detail(self):
                    detail = detail_parts(self)
                    if not detail or detail_inline(self, detail):
                        return []
                    width = max(1, output.get_size().columns - 1)
                    spans = []
                    cells = 0
                    space = False
                    for style, value in detail:
                        for word in value.split(" "):
                            if not word:
                                space = True
                                continue
                            length = get_cwidth(word)
                            if cells and space:
                                if cells + 1 + length > width:
                                    spans.append(("class:label", "\n"))
                                    cells = 0
                                else:
                                    spans.append(("class:label", " "))
                                    cells += 1
                            spans.append((style, word))
                            cells += length
                            space = True
                    # Window can wrap a single word longer than the terminal.
                    return spans

            class ProgressOutput:
                # Reopen the TTY so a busy progress display cannot block
                # cleanup, without making the caller's stdout nonblocking.
                encoding = sys.stdout.encoding or "utf-8"

                def __init__(self):
                    self.source = sys.stdout.fileno()
                    self.writer = None
                    with suppress(OSError, ValueError):
                        self.writer = os.open(os.ttyname(self.source),
                                              os.O_WRONLY | os.O_NONBLOCK | os.O_NOCTTY)
                        stack.callback(os.close, self.writer)

                def fileno(self):
                    return self.source

                def isatty(self):
                    return True

                def write(self, value):
                    if self.writer is not None:
                        data = value.encode(self.encoding, "replace")
                        try:
                            complete = os.write(self.writer, data) == len(data)
                        except OSError:
                            complete = False
                        if not complete:
                            # Further incremental frames would address rows
                            # the terminal may not have drawn.
                            self.writer = None
                    return len(value)

                def flush(self):
                    pass

            class ProgressTerminal(Vt100_Output):
                drawing = False

                def flush(self):
                    # Publish the erase and replacement together when native
                    # terminal input requires a full repaint.
                    if not self.drawing:
                        super().flush()

                # A best-effort frame can be dropped. Never rely on a
                # later frame to restore a persistent terminal mode.
                def leave_mode(self):
                    pass

                def erase_down(self):
                    if native_input:
                        self.write_raw("\r")
                    super().erase_down()

                hide_cursor = show_cursor = leave_mode
                enable_bracketed_paste = disable_bracketed_paste = leave_mode
                enable_autowrap = disable_autowrap = leave_mode

            keys = stack.enter_context(create_pipe_input())
            output = ProgressTerminal.from_pty(ProgressOutput())
            output.enable_cpr = False
            display = stack.enter_context(ExitStack())

            def start_display():
                nonlocal bar
                bar = PreparationBar(
                    formatters=[*([SetupLabel()] if setup else [Dots(), Text(" "), active_label]),
                                Text("  "), timer, Details()],
                    style=Style.from_dict({"spinning-wheel": "ansigray", "label": "dim", "timer": "ansicyan",
                                           "retry-reason": "ansiyellow", "check": "ansigreen", "failed": "ansired"} if color else {}),
                    input=keys, output=output,
                )
                # The renderer thread can draw before __enter__ returns.
                display.enter_context(bar)

            start_display()

        async def run(label, command):
            if bar is None or setup:
                return await command()
            reserve(label)
            # Publish the counter only after its monotonic timestamp is
            # initialized; the renderer runs in its own thread.
            counter = ProgressBarCounter(bar, None, label, remove_when_done=True)
            counter.started = monotonic()
            bar.counters.append(counter)
            bar.invalidate()
            try:
                return await command()
            finally:
                counter.done = True
                bar.invalidate()

        def redraw_setup():
            if bar is None:
                return
            counters = []
            for indent, label, started, ended, status in timeline.rows(timings, clock_offset):
                counter = ProgressBarCounter(bar, None, label, False, None)
                counter.started, counter.ended = started, ended
                counter.indent, counter.status = indent, status
                counters.append(counter)
            bar.counters[:] = counters
            bar.invalidate()

        def cancel_refresh():
            nonlocal refresh
            if refresh is not None:
                refresh.cancel()
                refresh = None

        def pause_display():
            nonlocal bar, paused
            cancel_refresh()
            if bar is not None:
                display.close()
                bar, paused = None, True

        def resume_display(*, newline=False):
            nonlocal bar, paused
            if paused:
                if newline and refresh is None:
                    output.write_raw("\r\n")
                    output.flush()
                cancel_refresh()
                start_display()
                paused = False
                redraw_setup()

        def resume_after_line():
            nonlocal refresh
            if paused:
                cancel_refresh()
                refresh = asyncio.get_running_loop().call_later(refresh_interval, resume_display)

        def setup_event(kind, *fields):
            nonlocal clock_offset
            received = monotonic()
            resume_display(newline=True)
            if kind == "setup-start":
                timeline.remote_ready = received
            elif kind == "setup-finish":
                timeline.local_end = received
            if bar is not None and kind != "setup-job":
                # Each receipt bounds the offset between the two clocks. A
                # delayed earlier event must not put a new start in the future.
                when = fields[0] if kind in ("setup-start", "setup-finish") else fields[1]
                clock_offset = min(clock_offset, received - when)
            timeline.event(kind, *fields)
            if kind == "setup-job":
                if bar is not None and fields[1]:
                    reserve("  " + display_label(fields[1]))
            else:
                redraw_setup()

        published = set()

        async def finish_display():
            nonlocal bar, paused
            cancel_refresh()
            stack.close()
            bar, paused = None, False
            if timings and timeline is not None and timeline.status is not None:
                # A ready service may fail before handoff. Publish new outcomes
                # to the same stderr stream without repeating unchanged rows.
                rows = [row for row in timeline.rows(True) if row not in published]
                if rows:
                    published.update(rows)
                    await diagnostic_bytes_async(completed_rows(rows, labels, color))

        def end_local_setup(status, *, require_remote_start=False):
            if (timeline is not None and setup_started is not None and timeline.finished is None
                    and (not require_remote_start or timeline.started is not None)):
                timeline.status = status
                timeline.finished = timeline.local_end = monotonic()

        run.pause_display = pause_display
        run.resume_after_line = resume_after_line
        run.finish_display = finish_display
        run.end_setup = end_local_setup
        run.invalidate = bar.invalidate if bar else None
        if timeline is not None:
            run.setup_event = setup_event
            if setup_started is not None:
                redraw_setup()
        try:
            return await work(run)
        except Exception as exc:
            end_local_setup(getattr(exc, "status", 1))
            raise
        finally:
            await finish_display()


def progress(*args, **kwargs):
    import asyncio

    return asyncio.run(progress_async(*args, **kwargs))


async def run_step(label, command, live, color, *, labels=()):
    return await progress_async(lambda run: run(label, command), live, color, labels=labels)
