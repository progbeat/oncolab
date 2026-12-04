"""Adapt the launcher to the installed Colab CLI and allocation worker.

Interpreter discovery, allocation subprocess supervision, and translating
worker events into local progress belong here. API requests and decisions
about retrying a Colab operation belong to allocation_worker.py.
"""

import asyncio
import json
import os
import re
import shlex
import shutil
import socket
import sys
from asyncio.subprocess import DEVNULL
from contextlib import suppress
from functools import partial
from importlib.resources import files
from pathlib import Path
from signal import SIGINT, SIGKILL
from tempfile import TemporaryFile
from time import monotonic

from .diagnostics import diagnostic_bytes, diagnostic_bytes_async, outcome, safe_subprocess_details
from .allocation_worker import ALLOCATION_FAILED
from .duration import format_duration
from .progress import CHECKING_LOGIN, progress_async

CHECK = "Colab did not confirm the VM ID; no identified VM could be stopped."
CANCEL_GRACE = 11
DIAGNOSTIC_LIMIT = 16_384


class AllocationError(Exception):
    pass


class AllocationLabel:
    state = (CHECKING_LOGIN, "", None, None)

    def __init__(self, invalidate=None):
        self.invalidate = invalidate

    def __call__(self):
        return self.state[0]

    def details(self):
        _, detail, deadline, prefix = self.state
        remaining = "" if deadline is None else format_duration(deadline - monotonic(), round_up=True)
        plain = " · ".join(part for part in (prefix, remaining) if part)
        if plain and detail:
            plain += " · "
        return plain, detail


def colab_python():
    """Use the interpreter of the uv-installed Colab launcher, not ours."""
    colab = shutil.which("colab")
    if not colab:
        raise AllocationError("Colab CLI not found. Run 'uv tool install google-colab-cli'.")
    bin_dir = Path(colab).resolve().parent
    python = bin_dir / "python"
    if (bin_dir.parent / "pyvenv.cfg").is_file() and os.access(python, os.X_OK):
        return [str(python)]
    with open(colab, "rb") as script:
        first = script.readline(4096).decode("utf-8", "replace").strip()
    if first.startswith("#!"):
        command = shlex.split(first[2:])
        if command[:2] == ["/usr/bin/env", "-S"]:
            command = [command[0], *command[2:]]
        if command and re.fullmatch(r"python(?:[0-9]+(?:\.[0-9]+)?t?)?", Path(command[-1]).name):
            return command
    raise AllocationError("Cannot identify the Colab CLI's Python. Install it with 'uv tool install google-colab-cli'.")


def diagnostic_line(message, stream, end):
    return (message + end).encode(getattr(stream, "encoding", None) or "utf-8", "replace")


def write_diagnostic(message, *, stream=None, end="\n"):
    return diagnostic_bytes(diagnostic_line(message, stream or sys.stderr, end), stream)


async def write_diagnostic_async(message, *, stream=None, end="\n"):
    return await diagnostic_bytes_async(diagnostic_line(message, stream or sys.stderr, end), stream)


def diagnostic_batch(messages):
    # One budget for replaying a diagnostic transcript, not one per line.
    encoding = getattr(sys.stderr, "encoding", None) or "utf-8"
    batch = bytearray()
    for message in messages:
        data = message.encode(encoding, "replace")
        batch.extend(data[:DIAGNOSTIC_LIMIT - len(batch) - 1] + b"\n")
        if len(batch) == DIAGNOSTIC_LIMIT:
            break
    return bytes(batch)


def write_diagnostics(messages):
    diagnostic_bytes(diagnostic_batch(messages))


async def write_diagnostics_async(messages):
    await diagnostic_bytes_async(diagnostic_batch(messages))


async def launch(argv, label, diagnostics, *, debug, budget):
    events, output = socket.socketpair()
    with events, output, TemporaryFile() as error_stream:
        events.setblocking(False)
        read = partial(asyncio.get_running_loop().sock_recv, events, 4096)
        spawn = asyncio.create_task(asyncio.create_subprocess_exec(
            *argv, stdin=DEVNULL, stdout=output, stderr=error_stream, start_new_session=True))
        interrupted = False
        try:
            proc = await asyncio.shield(spawn)
        except asyncio.CancelledError:
            # The worker can already have made a request. Acquire its
            # subprocess before delivering the cooperative cancellation.
            proc = await spawn
            interrupted = True
        output.close()

        async def abort():
            # Reaping the worker is independent of descendants holding its stdout.
            with suppress(ProcessLookupError):
                os.killpg(proc.pid, SIGKILL)
            await proc.wait()

        try:
            return await supervise(proc, read, label, diagnostics, abort, budget=budget,
                                   interrupted=interrupted)
        finally:
            if proc.returncode is None:
                # Give the allocator a bounded chance to reconcile an in-flight write.
                with suppress(ProcessLookupError):
                    proc.send_signal(SIGINT)
                try:
                    async with asyncio.timeout(CANCEL_GRACE):
                        while await read():
                            pass
                        await proc.wait()
                except TimeoutError:
                    await abort()
                    diagnostics.append(("VM status unconfirmed", CHECK))
            if proc.returncode != 0:
                # Show the worker diagnostic for an expected failure. Other exits may contain third-party tracebacks.
                end = error_stream.seek(0, os.SEEK_END)
                error_stream.seek(max(0, end - DIAGNOSTIC_LIMIT))
                text = error_stream.read(DIAGNOSTIC_LIMIT).decode(errors="replace")
                if proc.returncode in (ALLOCATION_FAILED, 130) and text:
                    diagnostics.extend(text.splitlines())
                elif debug:
                    diagnostics.extend(safe_subprocess_details(text))


async def supervise(proc, read, label, diagnostics, abort, *, budget, interrupted=False):
    loop = asyncio.get_running_loop()
    data = b""

    async def read_events(timeout=None):
        nonlocal data
        while block := await read():
            data += block
            while b"\n" in data:
                line, data = data.split(b"\n", 1)
                try:
                    event = json.loads(line)
                except ValueError:
                    continue
                if not isinstance(event, dict):
                    continue
                if message := event.get("label"):
                    deadline = event.get("deadline")
                    label.state = (message, event.get("detail", ""), deadline, event.get("prefix"))
                    if label.invalidate:
                        label.invalidate()
                    if timeout is not None:
                        timeout.reschedule(loop.time() + (deadline - monotonic() if deadline else 0) + budget)
    async def cancel_worker():
        # A cancelled request may already have allocated a VM. Let the worker
        # reconcile it, but never wait indefinitely for its pipes.
        label.state = ("Cancelling allocation…", "checking Colab", None, None)
        with suppress(ProcessLookupError):
            proc.send_signal(SIGINT)
        try:
            async with asyncio.timeout(CANCEL_GRACE):
                await read_events()
                if await proc.wait() >= 0:
                    return
        except TimeoutError:
            await abort()
        diagnostics.append(("VM status unconfirmed", CHECK))

    try:
        if interrupted:
            raise asyncio.CancelledError
        async with asyncio.timeout(budget) as deadline:
            await read_events(deadline)
    except TimeoutError:
        cleanup = asyncio.create_task(cancel_worker())
        try:
            await asyncio.shield(cleanup)
        except asyncio.CancelledError:
            await cleanup
            raise
        diagnostics.append(("VM creation timed out", "The allocation deadline expired."))
        return 124
    except asyncio.CancelledError:
        await cancel_worker()
        raise

    try:
        status = await asyncio.wait_for(proc.wait(), timeout=1)
    except TimeoutError:
        await abort()
        diagnostics.append(("VM status unconfirmed", CHECK))
        return 1
    if status == ALLOCATION_FAILED:
        return 1
    if status not in (0, 130):
        diagnostics.append(("VM creation failed", f"The Colab allocator exited unexpectedly (status {status}). {CHECK}"))
    return status if status >= 0 else 1


async def run_allocator(args, store, name, terminal, color, labels):
    script = str(files("oncolab").joinpath("allocation_worker.py"))
    accelerator = args.gpu or args.tpu or "NONE"
    variant = "GPU" if args.gpu else "TPU" if args.tpu else "DEFAULT"
    argv = [*colab_python(), "-I", script, str(store), name, accelerator, variant,
            str(int(args.high_mem)), str(args.attempts), str(int(args.debug)),
            str(args.request_timeout), str(args.retry_backoff),
            str(int(bool(color and sys.stderr and sys.stderr.isatty() and os.environ.get("TERM", "dumb") != "dumb")))]
    # One attempt can perform both a lookup and an allocation POST.
    budget = max(45, 2 * args.request_timeout + 5)
    diagnostics = []
    async def allocate(run):
        label = AllocationLabel(run.invalidate)
        return await run(label, partial(launch, argv, label, diagnostics, debug=args.debug, budget=budget))

    try:
        status = await progress_async(allocate, terminal, color, labels=labels)
    finally:
        # Do not write diagnostics over the live display.
        await write_diagnostics_async(outcome(*message, color=color) if isinstance(message, tuple) else message
                          for message in diagnostics)
    if status == 0 and not store.is_file():
        raise AllocationError("The Colab allocator did not store the new session. " + CHECK)
    return status
