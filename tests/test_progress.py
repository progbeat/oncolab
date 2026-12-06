import asyncio
import os
import pty
import re
import socket
import sys
import termios
import unittest
from unittest.mock import patch

from pyte import ByteStream, Screen
from wcwidth import width

from oncolab.diagnostics import outcome
from oncolab.duration import format_duration
from oncolab.progress import WAITING, LiveDisplay, SetupTimeline, display_label
from oncolab.remote import Lifecycle
from oncolab.terminal import TerminalOutput

from process_fixture import forked_pty, read_pty, run_command, wait_pty_exit


class Progress(unittest.IsolatedAsyncioTestCase):
    def test_durations_use_one_decimal_and_switch_units(self):
        for seconds, expected in (
            (-1, "0.0s"), (0, "0.0s"), (59.9, "59.9s"), (60, "1.0m"),
            (90, "1.5m"), (3594, "59.9m"), (3600, "1.0h"), (5400, "1.5h"),
            (86040, "23.9h"), (86400, "1.0d"), (129600, "1.5d"),
        ):
            with self.subTest(seconds=seconds):
                self.assertEqual(format_duration(seconds), expected)

    def test_rounded_elapsed_time_carries_to_the_next_unit(self):
        for seconds, expected in (
            (59.94, "59.9s"), (59.95, "1.0m"),
            (3596.9, "59.9m"), (3597, "1.0h"),
            (86219, "23.9h"), (86220, "1.0d"),
        ):
            with self.subTest(seconds=seconds):
                self.assertEqual(format_duration(seconds), expected)

    def test_rounded_remaining_time_never_understates_the_wait(self):
        for seconds, expected in (
            (0, "0.0s"), (0.001, "0.1s"),
            (59.9, "59.9s"), (59.91, "1.0m"), (60.01, "1.1m"),
            (3594, "59.9m"), (3594.1, "1.0h"), (3601, "1.1h"),
            (86040, "23.9h"), (86041, "1.0d"), (86401, "1.1d"),
            (90000, "1.1d"), (95040, "1.1d"), (95040.01, "1.2d"),
        ):
            with self.subTest(seconds=seconds):
                self.assertEqual(format_duration(seconds, round_up=True), expected)

    def test_outcome_only_colors_the_heading_on_a_terminal(self):
        with patch("sys.stderr.isatty", return_value=True), patch.dict(os.environ, TERM="xterm"):
            self.assertEqual(outcome("VM creation failed", "Unavailable.", color=True),
                             "\x1b[31m[VM creation failed]\x1b[0m Unavailable.")
            self.assertEqual(outcome("VM creation failed", "Unavailable.", color=False),
                             "[VM creation failed] Unavailable.")

    def test_deferred_setup_output_tolerates_a_closed_terminal(self):
        lifecycle = Lifecycle()
        lifecycle.setup_output = [b"fixture\n"]
        reader, writer = os.pipe()
        os.close(reader)
        with os.fdopen(writer, "w") as closed, patch("sys.stderr", closed):
            asyncio.run(lifecycle.flush_setup_output())
        self.assertIsNone(lifecycle.setup_output)

    def test_completed_rows_return_to_column_zero_in_raw_and_cooked_terminals(self):
        from oncolab.progress import completed_rows

        reader, writer = pty.openpty()
        with os.fdopen(reader, "rb", buffering=0) as output, os.fdopen(writer, "wb", buffering=0) as tty:
            rows = [(0, "Setting up…", 0, 2, 0), (2, "Mounting Drive…", 1, 2, 0)]
            for flags in (0, termios.OPOST | termios.ONLCR):
                with self.subTest(flags=flags), patch("sys.stderr", tty):
                    attrs = termios.tcgetattr(writer)
                    attrs[1] = flags
                    termios.tcsetattr(writer, termios.TCSANOW, attrs)
                    tty.write(completed_rows(rows, ["Setting up…", "  Mounting Drive…"], False))
                    saved = read_pty(output.fileno(), b"1.0s\r\n")
                    self.assertRegex(saved.decode(), r"^✓ Setting up… +2\.0s\r\n  ✓ Mounting Drive… +1\.0s\r\n$")

    async def test_unwritable_timings_preserve_command_output_and_exit(self):
        from contextlib import ExitStack
        from oncolab.progress import completed_rows

        with patch("sys.stderr", None):
            self.assertEqual(completed_rows([], [], False), b"")
        program = """import asyncio
from oncolab.progress import completed_rows
from oncolab.diagnostics import diagnostic_bytes_async
asyncio.run(diagnostic_bytes_async(completed_rows([(0, "Setting up…", 0, 1, 0)], [], False)))
print("command output")
raise SystemExit(37)
"""
        for sink in ("closed pipe", "full pipe", "full socket", "full terminal"):
            with self.subTest(sink=sink), ExitStack() as stack:
                if sink == "full socket":
                    reader, writer = (stack.enter_context(sock).fileno() for sock in socket.socketpair())
                else:
                    reader, writer = pty.openpty() if sink == "full terminal" else os.pipe()
                    stack.callback(os.close, writer)
                    if sink == "closed pipe":
                        os.close(reader)
                    else:
                        stack.callback(os.close, reader)
                if sink != "closed pipe":
                    os.set_blocking(writer, False)
                    with self.assertRaises(BlockingIOError):
                        while True:
                            os.write(writer, b"x" * 512)
                    os.set_blocking(writer, True)
                result = await run_command([sys.executable, "-c", program], stderr=writer, timeout=5)
                self.assertEqual((result.returncode, result.stdout), (37, b"command output\n"))

    async def test_progress_erase_stays_ahead_of_the_cli_message_during_backpressure(self):
        reader, writer = pty.openpty()
        self.addCleanup(os.close, reader)
        tty = self.enterContext(os.fdopen(writer, "wb", buffering=0))
        written = []
        writable = False

        def write(_fd, data):
            if not writable:
                raise BlockingIOError
            written.append(data)
            return len(data)

        async with TerminalOutput(False) as output:
            output.fd = os.dup(writer)
            with (patch("sys.stderr", tty), patch("oncolab.terminal.os.write", side_effect=write),
                  patch("oncolab.terminal.diagnostic_bytes_async") as fallback):
                async with LiveDisplay(output, (), False):
                    output.height = 2
                writable = True
                await output.report_message("[cancelled]")

        self.assertEqual(written, [b"\r\x1b[A\x1b[J", b"[cancelled]\n"])
        fallback.assert_not_awaited()

    def test_control_characters_in_job_labels_stay_on_one_line(self):
        self.assertEqual(display_label("line 1\nline 2\tfoo\x1b[31m"), "line 1 line 2 foo\\x1b[31m")

    async def test_diagnostic_writer_is_not_interrupted_by_the_terminal_group(self):
        program = r"""
import asyncio, os, signal
from oncolab.diagnostics import diagnostic_bytes_async

signal.signal(signal.SIGINT, lambda *_: None)
spawn = asyncio.create_subprocess_exec
assert os.getpid() == os.getpgrp()
async def interrupt_after_spawn(*args, **kwargs):
    child = await spawn(*args, **kwargs)
    os.killpg(os.getpgrp(), signal.SIGINT)
    return child

asyncio.create_subprocess_exec = interrupt_after_spawn
assert asyncio.run(diagnostic_bytes_async(b'diagnostic\n'))
"""
        result = await run_command([sys.executable, "-c", program],
                                start_new_session=True, timeout=5)
        self.assertEqual((result.returncode, result.stderr), (0, b"diagnostic\n"))

    def test_timings_retain_allocation_errors_before_a_status_is_returned(self):
        from types import SimpleNamespace
        from oncolab import cli

        output = TerminalOutput(False)
        with patch.object(cli, "run_allocator", side_effect=cli.AllocationError("no session")), patch(
            "oncolab.terminal.diagnostic_bytes_async"
        ) as write:
            with self.assertRaisesRegex(cli.AllocationError, "no session"):
                asyncio.run(cli.allocate(SimpleNamespace(timings=True), False, None, LiveDisplay(output, (), False),
                                         output, []))
        self.assertRegex(write.await_args.args[0].decode(), r"✗ Creating Colab VM… +\d+\.\ds")

    def test_setup_checks_follow_readiness_and_drop_eliminated_branches(self):
        timeline = SetupTimeline()
        event = timeline.event
        event("setup-start", 0)
        for name, dependencies in (("rclone", ()), ("config", ()), ("git", ()),
                                   ("mount", ("rclone", "config")), ("seal", ("mount",))):
            event("setup-job", name, name if name != "seal" else None, dependencies)
        for name in ("rclone", "config", "git"):
            event("setup-active", name, 0)
        event("setup-done", "rclone", 4, 0)
        self.assertEqual(timeline.candidates(), set())
        event("setup-done", "config", 6, 0)
        event("setup-active", "mount", 6)
        self.assertEqual(timeline.candidates(), {"config"})
        self.assertEqual([name for _, name, *_ in timeline.rows(False)], ["Setting up…", "git", "mount"])
        event("setup-done", "mount", 7, 0)
        event("setup-active", "seal", 7)
        event("setup-done", "git", 8, 0)
        event("setup-done", "seal", 9, 0)
        event("setup-finish", 9, 0)
        self.assertEqual(timeline.rows(True), [(0, "Setting up…", 0, 9, 0), (2, "config", 0, 6, 0), (2, "mount", 6, 7, 0)])
        self.assertEqual(timeline.rows(False), [])
        # A service that passed readiness can still exit before setup ends.
        from types import SimpleNamespace
        lifecycle = Lifecycle()
        lifecycle.nodes = {name: {"description": name} for name in ("rclone", "mount")}
        lifecycle.services = {name: (SimpleNamespace(returncode=status), lambda: "")
                              for name, status in (("rclone", 7), ("mount", 0))}
        with patch("time.monotonic", return_value=9), self.assertRaisesRegex(RuntimeError, "rclone exited"):
            lifecycle.check_services(event)
        event("setup-finish", 9, 1)
        self.assertEqual(timeline.rows(True), [(0, "Setting up…", 0, 9, 1), (2, "rclone", 0, 9, 7),
                                              (2, "config", 0, 6, 0), (2, "mount", 6, 9, 1)])

    def test_retained_drive_path_follows_the_last_ready_prerequisite(self):
        for last in ("Receiving Drive config…", "Preparing rclone…", "Preparing FUSE…"):
            with self.subTest(last=last):
                timeline = SetupTimeline(local_start=10)
                self.assertEqual(timeline.rows(True)[1][1], "Starting remote setup…")
                event = timeline.event
                event("setup-start", 1000)
                prerequisites = ("Receiving Drive config…", "Preparing rclone…", "Preparing FUSE…")
                for job in prerequisites:
                    event("setup-job", job, job, ())
                    event("setup-active", job, 1000)
                for job in sorted(prerequisites, key=lambda job: job == last):
                    event("setup-done", job, 1001.851 if job == last else 1001, 0)
                for job, deps, start, end in (
                    ("Starting Drive mounts…", prerequisites, 1001.851, 1001.902),
                    ("Mounting gdrive:work…", ("Starting Drive mounts…",), 1001.902, 1002.853),
                ):
                    event("setup-job", job, job, deps)
                    event("setup-active", job, start)
                    event("setup-done", job, end, 0)
                timeline.local_end = 14.6
                event("setup-finish", 1003, 0)
                rows = timeline.rows(True)
                self.assertEqual([row[1] for row in rows],
                                 ["Setting up…", last, "Starting Drive mounts…", "Mounting gdrive:work…"])
                self.assertAlmostEqual(rows[0][3] - rows[0][2], 4.6)

    def test_tty_setup_has_a_parent_in_both_modes_and_retains_only_timings_checks(self):
        script = """
import asyncio
from time import monotonic
from oncolab.progress import progress_async

async def exercise(run):
    event = run.setup_event
    started = monotonic()
    event("setup-start", started)
    event("setup-job", "first", "First job…", ())
    event("setup-job", "next", "Next job…", ("first",))
    event("setup-active", "first", started)
    if not TIMINGS:
        event("setup-job", "brief", "Brief job…", ())
        event("setup-active", "brief", started)
    await asyncio.sleep(.25)
    if not TIMINGS:
        event("setup-done", "brief", monotonic(), 0)
    event("setup-done", "first", monotonic(), 0)
    event("setup-active", "next", monotonic())
    await asyncio.sleep(.25)
    event("setup-done", "next", monotonic(), 0)
    event("setup-finish", monotonic(), 0)
    if TIMINGS:
        await asyncio.sleep(.45)  # The handoff can arrive later than the status.

asyncio.run(progress_async(exercise, True, False, setup=True, timings=TIMINGS,
                           labels=["Setting up…", "  First job…", "  Next job…"]))
print("COMMAND_OUTPUT")
"""
        for timings in (False, True):
            with self.subTest(timings=timings):
                raw = self.render_progress(script.replace("TIMINGS", repr(timings)), 60).decode()
                plain = self.without_ansi(raw)
                self.assertIn("Setting up…", plain)
                self.assertRegex(plain, r"  [⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏] First job…")
                self.assertIn("Next job…", plain)
                bottom = "First job…" if timings else "Brief job…"
                self.assertRegex(raw, bottom + r"[^\n]*?\x1b\[59C")
                if timings:
                    live = re.findall(r"[⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏] Setting up… +(\d+\.\d)s", plain)
                    final = re.findall(r"✓ Setting up… +(\d+\.\d)s", plain)
                    self.assertLessEqual(max(map(float, live)), float(final[-1]) + .1)
                    self.assertRegex(plain, r"✓ Setting up… +0\.\ds\r?\n  ✓ First job… +0\.\ds\r?\n"
                                            r"  ✓ Next job… +0\.\ds\r?\nCOMMAND_OUTPUT")
                else:
                    self.assertNotIn("✓", plain)
                    # Two rows remain after the brief job exits. Cleanup
                    # moves up one row from the visible bottom status.
                    self.assertRegex(raw, r"\x1b\[A\r?\x1b\[J[^\n]*COMMAND_OUTPUT")

    def test_tty_setup_steps_share_elapsed_column_and_leave_no_final_row(self):
        script = """
import asyncio
from time import monotonic
from oncolab.allocation import AllocationLabel
from oncolab.progress import progress_async
allocation = AllocationLabel()
allocation.state = ("Waiting…", "time out", monotonic() + 3 * 86400, "CPU · attempt 2/4")
labels = ["Short…", "Long planned step with 漢", "Waiting…"]
async def wait():
    await asyncio.sleep(.55)
asyncio.run(progress_async(lambda run: run(allocation, wait), True, True, labels=labels))
asyncio.run(progress_async(lambda run: run("Short…", wait), True, True, labels=labels))
print("READY_FOR_COMMAND")
"""
        rendered = self.render_progress(script, 40)
        self.assertNotIn(b"Traceback", rendered)
        for mode in (b"\x1b[?2004", b"\x1b[?25", b"\x1b[?7"):
            self.assertNotIn(mode, rendered)
        text = rendered.decode()

        def column(label):
            match = re.search(label + r"[^\r\n]*?(?=\x1b\[(?:0;)?36m\s*\d\.\ds)", text)
            self.assertIsNotNone(match, rendered)
            prefix = re.sub(r"\x1b\[(\d*)C", lambda m: " " * int(m[1] or 1), match[0])
            return width(self.without_ansi(prefix))

        expected_column = width("Long planned step with 漢") + 2
        self.assertEqual(column("Waiting"), expected_column)
        self.assertEqual(column("Short"), expected_column)
        self.assertRegex(self.without_ansi(text), r"CPU · attempt 2/4 · 3\.0d · time out[^\r\n]*[\r\n]")
        self.assertRegex(rendered, rb"\x1b\[J[^\r\n]*READY_FOR_COMMAND")

    def test_tty_retry_wait_wraps_target_attempt_countdown_and_reason(self):
        script = """
import asyncio
from time import monotonic
from oncolab.allocation import AllocationLabel
from oncolab.progress import WAITING, preparation_labels, progress_async

async def wait():
    await asyncio.sleep(1.35)
async def exercise(run):
    allocation = AllocationLabel()
    allocation.state = (WAITING, "Colab request timed out while checking the requested accelerator",
                        monotonic() + 10.8, "CPU High-RAM · attempt 2/4")
    await run(allocation, wait)
asyncio.run(progress_async(exercise, True, True, labels=preparation_labels({})))
print("READY_FOR_COMMAND")
"""
        short = self.render_progress(script, 32, height=3)
        self.assertIn(WAITING, self.without_ansi(short.decode()))
        for width in (32, 40):
            with self.subTest(width=width):
                rendered = self.render_progress(script, width)
                plain = self.without_ansi(rendered.decode())
                lines = [line.strip() for line in plain.splitlines() if line.strip()]
                start = next(i for i, line in enumerate(lines) if line.startswith("CPU High-RAM"))
                end = next(i for i in range(start, len(lines)) if "accelerator" in lines[i])
                self.assertGreaterEqual(end - start, 2, rendered)
                self.assertRegex(" ".join(lines[start:end + 1]),
                                 r"^CPU High-RAM · attempt 2/4 · 10\.\ds · Colab request timed out "
                                 r"while checking the requested accelerator$")
                self.assertRegex(rendered, rb"\x1b\[(?:0;)?33mColab")
                self.assertNotRegex(rendered, rb"\x1b\[(?:0;)?33mCPU")
                self.assertRegex(plain, r"9\.\ds\b")
                self.assertRegex(plain, r"[⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏] Waiting to retry…[^\r\n]*\d\.\ds")
                self.assertRegex(rendered, rb"\x1b\[J[^\r\n]*READY_FOR_COMMAND")

    def test_preparation_preserves_typeahead_and_restores_echo(self):
        script = """
import asyncio, os, sys, termios
from unittest.mock import patch
from oncolab.progress import LiveDisplay
from oncolab.terminal import TerminalOutput

original = termios.tcgetattr(0)
async def prepare():
    await asyncio.sleep(.2)
    modes = termios.tcgetattr(0)
    assert modes[3] == (original[3] & ~(termios.ECHO | termios.ECHONL)) | termios.NOFLSH
    await asyncio.sleep(.3)
async def exercise():
    async with TerminalOutput(True) as output, LiveDisplay(output, (), False) as display:
        await display.step("Waiting to retry…", prepare)
frames = []
write = os.write
def record(fd, data):
    if os.isatty(fd):
        frames.append(data)
    return write(fd, data)

with patch.object(os, "write", record):
    asyncio.run(exercise())
assert termios.tcgetattr(0) == original
visible = [i for i, frame in enumerate(frames) if b"Waiting to retry" in frame]
assert frames[visible[0]].startswith(b"\\r\\x1b[J")
assert len(visible) >= 2
for frame in frames[visible[0]:visible[-1]]:
    assert b"\\x1b[J" not in frame or b"Waiting to retry" in frame, frame
print("COMMAND READ", repr(sys.stdin.readline()))
"""
        rendered = self.render_progress(script, 100, type_after=(b"Waiting to retry", b"old\x15typed-before-command\n"))
        self.assertNotIn(b"typed-before-command\r\n", rendered)
        self.assertIn(b"\x1b[JCOMMAND READ 'typed-before-command\\n'", rendered)

    def test_setup_erases_before_native_output_after_terminal_backpressure(self):
        script = """
import asyncio, termios
from time import monotonic
from oncolab.progress import LiveDisplay, progress_async
from oncolab.terminal import TerminalOutput

async def main():
    async with TerminalOutput(True) as output, LiveDisplay(output, ["Setting up…"], False) as display:
        async def work(run):
            run.begin_setup(monotonic())
            await asyncio.sleep(.15)
            resumed = asyncio.Event()

            def resume_output():
                termios.tcflow(1, termios.TCOON)
                resumed.set()

            termios.tcflow(1, termios.TCOOFF)
            resume = asyncio.get_running_loop().call_later(.3, resume_output)
            try:
                run.pause_display()
                await output.write_startup(b"native error\\n")
                await resumed.wait()
                run.resume_display()
                await asyncio.sleep(.15)
            finally:
                resume.cancel()
                termios.tcflow(1, termios.TCOON)

        await progress_async(work, True, False, setup=True, display=display)

asyncio.run(main())
print("command")
"""
        rendered = self.render_progress(script, 80)
        self.assertIn(b"Starting remote setup", rendered)
        terminal = Screen(80, 24)
        ByteStream(terminal).feed(rendered)
        self.assertEqual([line.strip() for line in terminal.display if line.strip()], ["native error", "command"])

    @staticmethod
    def without_ansi(value):
        return re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", value)

    def render_progress(self, script, width, *, height=24, type_after=None):
        with forked_pty(["-c", script], size=(height, width), env=dict(os.environ, TERM="xterm-256color")) as (pid, fd):
            output = bytearray()
            if type_after:
                marker, data = type_after
                output.extend(read_pty(fd, marker))
                self.assertIn(marker, output)
                os.write(fd, data)
            output.extend(read_pty(fd, timeout=8))
            self.assertEqual(asyncio.run(wait_pty_exit(pid)), 0, output)
            self.assertNotIn(b"Traceback", output)
            return bytes(output)
