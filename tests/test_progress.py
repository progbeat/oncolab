import asyncio
import errno
import fcntl
import os
import pty
import re
import select
import signal
import struct
import socket
import subprocess
import sys
import termios

from prompt_toolkit.utils import get_cwidth
import time
import unittest
from unittest.mock import patch

from oncolab.diagnostics import outcome
from oncolab.duration import format_duration
from oncolab.progress import SetupTimeline, display_label, progress_async
from oncolab.remote import Lifecycle

from process_fixture import run_command, wait_pty_exit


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

    async def test_closed_summary_destination_does_not_replace_command_exit(self):
        reader, writer = os.pipe()
        os.close(reader)
        try:
            result = await run_command(
                [sys.executable, "-c", "from oncolab.progress import completed_steps; "
                 "completed_steps([(0, 'Setting up…', 0, 1, 0)], ['Setting up…'], False); "
                 "print('command output'); raise SystemExit(37)"],
                stdout=subprocess.PIPE, stderr=writer, timeout=5,
            )
        finally:
            os.close(writer)
        self.assertEqual((result.returncode, result.stdout), (37, b"command output\n"))

    async def test_completed_rows_return_to_column_zero_in_raw_and_cooked_terminals(self):
        code = """
from oncolab.progress import completed_steps
completed_steps([(0, "Setting up…", 0, 2, 0), (2, "Mounting Drive…", 1, 2, 0)],
                ["Setting up…", "  Mounting Drive…"], False)
"""
        for output_flags in (0, termios.OPOST | termios.ONLCR):
            with self.subTest(output_flags=output_flags):
                reader, writer = pty.openpty()
                try:
                    attrs = termios.tcgetattr(writer)
                    attrs[1] = output_flags
                    termios.tcsetattr(writer, termios.TCSANOW, attrs)
                    process = await run_command([sys.executable, "-c", code], stderr=writer,
                                             env=dict(os.environ, TERM="dumb"), timeout=5)
                    self.assertEqual(process.returncode, 0)
                    saved = bytearray()
                    while (await asyncio.to_thread(select.select, [reader], [], [], .1))[0]:
                        saved.extend(os.read(reader, 8192))
                    self.assertRegex(saved.decode(), r"^✓ Setting up… +2\.0s\r\n"
                                                     r"  ✓ Mounting Drive… +1\.0s\r\n$")
                finally:
                    os.close(writer)
                    os.close(reader)

    def test_missing_standard_error_is_ignored(self):
        from oncolab.progress import completed_steps

        with patch("sys.stderr", None):
            completed_steps([(0, "Setting up…", 0, 1, 0)], ["Setting up…"], False)

    async def test_full_summary_pipe_does_not_block_command(self):
        reader, writer = os.pipe()
        try:
            os.set_blocking(writer, False)
            with self.assertRaises(BlockingIOError):
                while True:
                    os.write(writer, b"x" * 512)
            os.set_blocking(writer, True)
            result = await run_command(
                [sys.executable, "-c", "from oncolab.progress import completed_steps; "
                 "completed_steps([(0, 'Setting up…', 0, 1, 0)], ['Setting up…'], False); "
                 "print('command output'); raise SystemExit(37)"],
                stdout=subprocess.PIPE, stderr=writer, timeout=5,
            )
            self.assertEqual((result.returncode, result.stdout), (37, b"command output\n"))
        finally:
            os.close(reader)
            os.close(writer)

    async def test_full_stderr_socket_does_not_block_command(self):
        connector, sink = socket.socketpair()
        with connector, sink:
            sink.setblocking(False)
            with self.assertRaises(BlockingIOError):
                while True:
                    sink.send(b"x" * 512)
            sink.setblocking(True)
            result = await run_command(
                [sys.executable, "-c", "from oncolab.progress import completed_steps; "
                 "completed_steps([(0, 'Setting up…', 0, 1, 0)], ['Setting up…'], False); "
                 "print('command output'); raise SystemExit(37)"],
                stdout=subprocess.PIPE, stderr=sink, timeout=5,
            )
        self.assertEqual((result.returncode, result.stdout), (37, b"command output\n"))

    async def test_stopped_stderr_terminal_does_not_block_command(self):
        reader, writer = pty.openpty()
        try:
            os.set_blocking(writer, False)
            with self.assertRaises(BlockingIOError):
                while True:
                    os.write(writer, b"x" * 512)
            os.set_blocking(writer, True)
            result = await run_command(
                [sys.executable, "-c", "from oncolab.progress import completed_steps; "
                 "completed_steps([(0, 'Setting up…', 0, 1, 0)], ['Setting up…'], False); "
                 "print('command output'); raise SystemExit(37)"],
                stdout=subprocess.PIPE, stderr=writer, timeout=5, env=dict(os.environ, TERM="xterm"),
            )
            self.assertEqual((result.returncode, result.stdout), (37, b"command output\n"))
        finally:
            os.close(reader)
            os.close(writer)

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

        with patch.object(cli, "run_allocator", side_effect=cli.AllocationError("no session")), patch.object(
            cli, "diagnostic_bytes_async"
        ) as write:
            with self.assertRaisesRegex(cli.AllocationError, "no session"):
                asyncio.run(cli.allocate(SimpleNamespace(timings=True), False, False, None, ()))
        self.assertRegex(write.await_args.args[0].decode(), r"✗ Creating Colab VM… +\d+\.\ds")

    def test_headless_timings_confirm_ssh_before_setup(self):
        seen = []

        async def send(rows):
            seen.append(rows)

        def summary(_):
            yield send

        async def setup(_):
            self.assertEqual(seen, [None])
            return 1

        with patch("oncolab.progress.setup_summary_socket", summary):
            self.assertEqual(asyncio.run(progress_async(
                setup, False, False, setup=True, timings=True, summary_path="fixture",
            )), 1)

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
        lifecycle.services = {"rclone": SimpleNamespace(returncode=7), "mount": SimpleNamespace(returncode=0)}
        with patch("time.monotonic", return_value=9), self.assertRaisesRegex(RuntimeError, "rclone exited"):
            lifecycle.check_services(event)
        event("setup-finish", 9, 1)
        self.assertEqual(timeline.rows(True), [(0, "Setting up…", 0, 9, 1), (2, "rclone", 0, 9, 7),
                                              (2, "config", 0, 6, 0), (2, "mount", 6, 9, 1)])

    def test_tty_setup_has_a_parent_in_both_modes_and_retains_only_timings_checks(self):
        script = """
import asyncio
from time import monotonic
from oncolab.progress import progress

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

progress(exercise, True, False, setup=True, timings=TIMINGS,
         labels=["Setting up…", "  First job…", "  Next job…"])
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
import inspect
import sys
from time import monotonic
from oncolab.allocation import AllocationLabel
from oncolab.duration import format_duration as installed_format_duration
from oncolab.progress import progress as installed_progress, progress_async
# The VM gets these functions' source, not the installed modules.
exec(inspect.getsource(installed_format_duration))
exec(inspect.getsource(progress_async))
exec(inspect.getsource(installed_progress))
allocation = AllocationLabel()
allocation.state = ("Waiting…", "time out", monotonic() + 3 * 86400, "CPU · attempt 2/4")
labels = ["Short…", "Long planned step with 漢", "Waiting…"]
async def wait():
    await asyncio.sleep(.55)
progress(lambda run: run(allocation, wait), True, True, labels=labels)
progress(lambda run: run("Short…", wait), True, True, labels=labels)
print("READY_FOR_COMMAND")
"""
        rendered = self.render_progress(script, 40)
        for mode in (b"\x1b[?2004", b"\x1b[?25", b"\x1b[?7"):
            self.assertNotIn(mode, rendered)
        text = rendered.decode()

        def column(label):
            match = re.search(label + r"[^\r\n]*?(?=\x1b\[0;36m\s*\d\.\ds)", text)
            self.assertIsNotNone(match, rendered)
            prefix = re.sub(r"\x1b\[(\d*)C", lambda m: " " * int(m[1] or 1), match[0])
            return get_cwidth(self.without_ansi(prefix))

        expected_column = get_cwidth("Long planned step with 漢") + 2
        self.assertEqual(column("Waiting"), expected_column)
        self.assertEqual(column("Short"), expected_column)
        self.assertRegex(self.without_ansi(text), r"CPU · attempt 2/4 · 3\.0d · time out[^\r\n]*[\r\n]")
        self.assertRegex(rendered, rb"\x1b\[J[^\r\n]*READY_FOR_COMMAND")

    def test_tty_retry_wait_wraps_target_attempt_countdown_and_reason(self):
        script = """
import asyncio
from time import monotonic
from oncolab.allocation import AllocationLabel
from oncolab.progress import WAITING, preparation_labels, progress

async def wait():
    await asyncio.sleep(1.35)
async def exercise(run):
    allocation = AllocationLabel()
    allocation.state = (WAITING, "Colab request timed out while checking the requested accelerator",
                        monotonic() + 10.8, "CPU High-RAM · attempt 2/4")
    await run(allocation, wait)
progress(exercise, True, True, labels=preparation_labels({}))
print("READY_FOR_COMMAND")
"""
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

    def test_preparation_preserves_native_typeahead_and_repaints_the_status(self):
        script = """
import asyncio, os, sys, termios
from types import SimpleNamespace
from unittest.mock import patch
from oncolab import cli
from oncolab.progress import run_step

original = termios.tcgetattr(0)
async def allocator(*args):
    async def prepare():
        assert termios.tcgetattr(0) == original
        await asyncio.sleep(.6)
        return 0
    return await run_step("Waiting to retry…", prepare, True, False)
frames = []
write = os.write
def record(fd, data):
    if os.isatty(fd):
        frames.append(data)
    return write(fd, data)

with patch.object(cli, "run_allocator", allocator), patch.object(os, "write", record):
    asyncio.run(cli.allocate(SimpleNamespace(timings=False), True, False, None, ()))
visible = [i for i, frame in enumerate(frames) if b"Waiting to retry" in frame]
assert len(visible) >= 2
for frame in frames[visible[0]:visible[-1]]:
    assert b"\\x1b[J" not in frame or b"Waiting to retry" in frame, frame
print("COMMAND READ", repr(sys.stdin.readline()))
"""
        rendered = self.render_progress(script, 100, type_after=(b"Waiting to retry", b"old\x15typed-before-command\n"))
        echoed, subsequent_frames = rendered.split(b"typed-before-command\r\n", 1)
        self.assertIn(b"Waiting to retry", echoed)
        self.assertIn(b"Waiting to retry", subsequent_frames)
        self.assertIn(b"COMMAND READ 'typed-before-command\\n'", subsequent_frames)

    def test_setup_repaints_the_live_status_after_echo_wraps(self):
        script = """
import asyncio, sys
from time import monotonic
from oncolab.progress import progress
async def work(run):
    run.setup_event("setup-start", monotonic())
    await asyncio.sleep(.5)
progress(work, True, False, setup=True, labels=["Setting up…"])
print("READ", sys.stdin.readline().strip())
"""
        rendered = self.render_progress(script, 40, type_after=(b"Setting up", b"ab\n"))
        subsequent = rendered.split(b"ab\r\n", 1)[1]
        self.assertIn(b"Setting up", subsequent)
        self.assertIn(b"READ ab", subsequent)

    @staticmethod
    def without_ansi(value):
        return re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", value)

    def render_progress(self, script, width, *, type_after=None):
        pid, fd = pty.fork()
        if not pid:
            fcntl.ioctl(0, termios.TIOCSWINSZ, struct.pack("HHHH", 24, width, 0, 0))
            os.execve(sys.executable, [sys.executable, "-c", script],
                      dict(os.environ, TERM="xterm-256color"))
        output = bytearray()
        try:
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline:
                if not select.select([fd], [], [], .1)[0]:
                    continue
                try:
                    data = os.read(fd, 8192)
                except OSError as exc:
                    if exc.errno != errno.EIO:
                        raise
                    break
                if not data:
                    break
                output.extend(data)
                if type_after and type_after[0] in output:
                    os.write(fd, type_after[1])
                    type_after = None
            else:
                self.fail("timed progress did not exit")
            status = asyncio.run(wait_pty_exit(pid))
            pid = None
            self.assertEqual(status, 0, bytes(output))
            self.assertNotIn(b"Traceback", output)
            return bytes(output)
        finally:
            os.close(fd)
            if pid is not None:
                os.kill(pid, signal.SIGKILL)
                asyncio.run(wait_pty_exit(pid))
