"""Format and deliver best-effort messages, not lifecycle decisions.

Safe diagnostic formatting and bounded output belong here. The component
that encounters a failure decides its outcome, retry, or cleanup.
"""

import asyncio
import os
import sys
import re

DIAGNOSTIC_SECONDS = 5


def diagnostic_bytes(data, stream=None, *, deadline=None):
    return asyncio.run(diagnostic_bytes_async(data, stream, deadline=deadline))


async def diagnostic_bytes_async(data, stream=None, *, deadline=None):
    """Best-effort output without changing the caller's descriptor flags."""
    from contextlib import suppress
    from io import UnsupportedOperation
    from time import monotonic

    stream = sys.stderr if stream is None else stream
    if stream is None or not data:
        return False
    try:
        try:
            fd = stream.fileno()
        except (AttributeError, UnsupportedOperation):
            stream.write(data.decode("utf-8", "replace"))
            stream.flush()
            return True
        timeout = .2 if deadline is None else deadline - monotonic()
        if timeout <= 0:
            return False
        # Do not change the inherited terminal/pipe flags, or leave a blocked
        # writer alive when the deadline expires or the launcher is cancelled.
        # The owner, not the caller's terminal signal group, cancels the writer.
        proc = await asyncio.create_subprocess_exec(
            sys.executable, "-I", "-S", "-c",
            "import shutil, sys; shutil.copyfileobj(sys.stdin.buffer, sys.stdout.buffer)",
            stdin=asyncio.subprocess.PIPE, stdout=fd, stderr=asyncio.subprocess.DEVNULL, start_new_session=True,
        )
        try:
            await asyncio.wait_for(proc.communicate(data), timeout)
        finally:
            if proc.returncode is None:
                with suppress(ProcessLookupError):
                    proc.kill()
                await proc.wait()
        return proc.returncode == 0
    except (OSError, ValueError):
        return False


class Diagnostics:
    """Display a transcript only while its sink accepts it within the budget."""
    def __init__(self):
        self.remaining = DIAGNOSTIC_SECONDS

    def write(self, data):
        from time import monotonic

        if self.remaining > 0:
            started = monotonic()
            if diagnostic_bytes(data, deadline=started + self.remaining):
                self.remaining -= monotonic() - started
            else:
                self.remaining = 0

    async def write_async(self, data):
        from time import monotonic

        if self.remaining > 0:
            started = monotonic()
            if await diagnostic_bytes_async(data, deadline=started + self.remaining):
                self.remaining -= monotonic() - started
            else:
                self.remaining = 0


def outcome(label, message, *, color=None, terminal=None):
    if color is None:
        color = not os.environ.get("NO_COLOR")
    heading = f"[{label}]"
    if terminal is None:
        terminal = sys.stderr is not None and sys.stderr.isatty() and os.environ.get("TERM", "dumb") != "dumb"
    if color and terminal:
        heading = f"\x1b[31m{heading}\x1b[0m"
    return f"{heading} {message}"


def safe_subprocess_details(text):
    text = re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", text)
    for filename, number, function in re.findall(
            r'^\s*File "[^"\n]*/([A-Za-z0-9_.-]+)", line (\d+), in ([A-Za-z0-9_<>.]+)[ \t]*$',
            text, re.MULTILINE):
        yield f"  {filename}:{number} in {function}"
    for filename, number, function in re.findall(
            r"(?m)^│[ \t]*(?:[^│\n]*/)?([A-Za-z0-9_.-]+):([0-9]+) in ([A-Za-z0-9_<>.]+)[ \t]*│$", text):
        yield f"  {filename}:{number} in {function}"
    for kind in re.findall(r"(?m)^\s*(\w+(?:Error|Exception)):", text):
        yield f"  {kind}"
    for marker, summary in (
        ("can't open file", "Python could not open the worker file"),
        ("No module named", "a Python module could not be imported"),
        ("Fatal Python error", "Python reported a fatal startup error"),
    ):
        if marker in text:
            yield f"  {summary}"
