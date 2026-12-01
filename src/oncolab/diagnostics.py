"""Format and deliver best-effort messages, not lifecycle decisions.

Safe diagnostic formatting and bounded output belong here. The component
that encounters a failure decides its outcome, retry, or cleanup.
"""

import os
import sys
import re

DIAGNOSTIC_SECONDS = 5

def diagnostic_bytes(data, stream=None, *, deadline=None):
    """Best-effort output without changing the caller's descriptor flags."""
    from io import UnsupportedOperation
    from subprocess import DEVNULL, TimeoutExpired, run
    from time import monotonic

    stream = sys.stderr if stream is None else stream
    if stream is None:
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
        return run(["/bin/cat"], input=data, stdout=fd, stderr=DEVNULL, timeout=timeout).returncode == 0
    except (OSError, ValueError, TimeoutExpired):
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
