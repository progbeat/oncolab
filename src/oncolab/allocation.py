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
import subprocess as sp
import sys
from contextlib import contextmanager, nullcontext, suppress
from importlib.resources import files
from pathlib import Path
from signal import SIGINT, SIGKILL
from tempfile import TemporaryFile
from time import monotonic

from .diagnostics import diagnostic_bytes, outcome, safe_subprocess_details
from .duration import format_duration
from .progress import CHECKING_LOGIN, WAITING, run_step

CHECK = "Colab did not confirm the VM ID; no identified VM could be stopped."
CANCEL_GRACE = 11


class AllocationError(Exception):
    pass


class Cancellation:
    """Wake the allocation monitor, including in the middle of a retry wait."""
    def __init__(self):
        self.number = None
        self.wake = None

    @property
    def requested(self):
        return self.number is not None

    def request(self, number=SIGINT, *_):
        if not self.requested:
            self.number = number
            if self.wake is not None:
                self.wake()

    @contextmanager
    def listen(self):
        event = asyncio.Event()
        loop = asyncio.get_running_loop()
        self.wake = lambda: loop.call_soon_threadsafe(event.set)
        try:
            if self.requested:
                event.set()
            yield event
        finally:
            self.wake = None


class AllocationLabel:
    state = (CHECKING_LOGIN, "", None, None)

    def __call__(self):
        return self.state[0]

    def detail(self):
        return "".join(value for _, value in self.detail_parts())

    def detail_parts(self):
        label, detail, deadline, prefix = self.state
        remaining = "" if deadline is None else format_duration(deadline - monotonic(), round_up=True)
        plain = " · ".join(part for part in (prefix, remaining) if part)
        if plain and detail:
            plain += " · "
        return [("class:label", plain), ("class:retry-reason" if label == WAITING else "class:label", detail)]


def colab_python():
    """Use the interpreter of the uv-installed Colab launcher, not ours."""
    colab = shutil.which("colab")
    if not colab:
        raise AllocationError("Colab CLI not found. Run 'uv tool install google-colab-cli'.")
    with open(colab, "rb") as script:
        lines = [script.readline(4096).decode("utf-8", "replace").strip() for _ in range(3)]
    if lines[0].startswith("#!"):
        command = shlex.split(lines[0][2:])
        if command in (["/bin/sh"], ["/bin/bash"]) and lines[1].startswith("'''exec' "):
            # uv uses a shell trampoline for interpreter paths containing spaces.
            command = shlex.split(lines[1][len("'''exec' "):].split(' "$0" "$@"', 1)[0])
        elif command[:2] == ["/usr/bin/env", "-S"]:
            command = [command[0], *command[2:]]
        if command and re.fullmatch(r"python(?:[0-9]+(?:\.[0-9]+)?t?)?", Path(command[-1]).name):
            return command
    raise AllocationError("Cannot identify the Colab CLI's Python. Install it with 'uv tool install google-colab-cli'.")


def write_diagnostic(message, *, stream=None, end="\n"):
    stream = sys.stderr if stream is None else stream
    if stream is None:
        return False
    data = (message + end).encode(getattr(stream, "encoding", None) or "utf-8", "replace")
    return diagnostic_bytes(data if len(data) <= 512 else data[:511] + b"\n", stream)


def write_diagnostics(messages):
    # One budget for replaying a diagnostic transcript, not one per line.
    stream = sys.stderr
    if stream is None:
        return
    encoding = getattr(stream, "encoding", None) or "utf-8"
    batch = bytearray()
    for message in messages:
        data = message.encode(encoding, "replace")
        batch.extend(data[:511] + b"\n")
        if len(batch) >= 16_384:
            break
    if batch:
        diagnostic_bytes(bytes(batch), stream)


async def launch(argv, label, cancellation, diagnostics, *, debug, budget):
    if cancellation.requested:
        return 130
    debug_stream = TemporaryFile() if debug else nullcontext(None)
    with debug_stream as error_stream:
        loop = asyncio.get_running_loop()
        transport, protocol = await loop.subprocess_exec(
            lambda: asyncio.subprocess.SubprocessStreamProtocol(limit=64 * 1024, loop=loop),
            *argv, stdin=sp.DEVNULL, stdout=sp.PIPE,
            stderr=error_stream if error_stream is not None else sp.DEVNULL, start_new_session=True,
        )
        proc = asyncio.subprocess.Process(transport, protocol, loop)

        async def abort():
            # Closing our pipes cannot wait for EOF from an inherited descriptor.
            with suppress(ProcessLookupError):
                os.killpg(proc.pid, SIGKILL)
            transport.close()
            await proc.wait()

        try:
            return await supervise(proc, label, cancellation, diagnostics, abort, debug=debug, budget=budget)
        finally:
            if proc.returncode is None:
                # Give the allocator a bounded chance to reconcile an in-flight write.
                with suppress(ProcessLookupError):
                    proc.send_signal(SIGINT)
                try:
                    await asyncio.wait_for(proc.communicate(), timeout=CANCEL_GRACE)
                except TimeoutError:
                    await abort()
                    diagnostics.append(("VM status unconfirmed", CHECK))
            transport.close()
            if error_stream is not None:
                # Native launcher/import failures precede the JSON protocol.
                end = error_stream.seek(0, os.SEEK_END)
                error_stream.seek(max(0, end - 16_384))
                text = error_stream.read(16_384).decode(errors="replace")
                diagnostics.extend(safe_subprocess_details(text))


async def supervise(proc, label, cancellation, diagnostics, abort, *, debug, budget):
    with cancellation.listen() as event:
        wake = asyncio.create_task(event.wait())
        read = asyncio.create_task(proc.stdout.read(4096))
        hard_deadline = monotonic() + budget
        interrupt_at = None
        explained = False
        data = b""
        try:
            while True:
                now = monotonic()
                if (cancellation.requested or now >= hard_deadline) and interrupt_at is None:
                    interrupt_at = now
                    label.state = ("Cancelling allocation…", "checking Colab", None, None)
                    with suppress(ProcessLookupError):
                        proc.send_signal(SIGINT)
                if interrupt_at is not None and now - interrupt_at >= CANCEL_GRACE:
                    await abort()
                    if cancellation.requested:
                        diagnostics.append(("VM status unconfirmed", CHECK))
                        return 130
                    diagnostics.append(("VM creation timed out", CHECK))
                    return 124
                deadline = hard_deadline if interrupt_at is None else interrupt_at + CANCEL_GRACE
                tasks = (read, wake) if interrupt_at is None else (read,)
                done, _ = await asyncio.wait(tasks, timeout=min(3600, max(0, deadline - monotonic())),
                                             return_when=asyncio.FIRST_COMPLETED)
                if wake in done:
                    # Cancel before processing any status already queued.
                    continue
                if read not in done:
                    continue
                block = read.result()
                if not block:
                    break
                read = asyncio.create_task(proc.stdout.read(4096))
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
                        hard_deadline = (deadline or monotonic()) + budget
                    if message := event.get("error"):
                        explained = True
                        delay = event.get("retry_after")
                        if type(delay) in (int, float) and 0 < delay < float("inf"):
                            message += f"; retry after {format_duration(delay, round_up=True)}"
                        if event.get("unconfirmed"):
                            # Group the original refusal and the next action, not
                            # two separate failure messages for the same request.
                            for idx, item in enumerate(diagnostics):
                                if isinstance(item, tuple) and item[0] == "VM creation failed":
                                    diagnostics[idx] = ("VM creation unconfirmed", f"{item[1].rstrip('.')}. {message}")
                                    break
                            else:
                                diagnostics.append(("VM status unconfirmed", message))
                        else:
                            diagnostics.append(("VM creation failed", message))
                    if debug and (message := event.get("debug")):
                        diagnostics.append(message)
        finally:
            for task in (read, wake):
                task.cancel()
            await asyncio.gather(read, wake, return_exceptions=True)
        try:
            status = await asyncio.wait_for(proc.wait(), timeout=1)
        except TimeoutError:
            await abort()
            diagnostics.append(("VM status unconfirmed", CHECK))
            return 130 if cancellation.requested else 1
        if interrupt_at is not None and not cancellation.requested:
            diagnostics.append(("VM creation timed out", "The allocation deadline expired."))
            if status < 0:
                diagnostics.append(("VM status unconfirmed", CHECK))
            return 124
        elif status < 0 and cancellation.requested:
            diagnostics.append(("VM status unconfirmed", CHECK))
        elif status and not (cancellation.requested or explained):
            diagnostics.append(("VM creation failed", f"The Colab allocator exited unexpectedly (status {status}). {CHECK}"))
        return status if status >= 0 else (130 if cancellation.requested else 1)


def run_allocator(args, store, name, terminal, color, cancellation, labels):
    script = str(files("oncolab").joinpath("allocation_worker.py"))
    accelerator = args.gpu or args.tpu or "NONE"
    variant = "GPU" if args.gpu else "TPU" if args.tpu else "DEFAULT"
    argv = [*colab_python(), "-I", script, str(store), name, accelerator, variant,
            str(int(args.high_mem)), str(args.attempts), str(int(args.debug)),
            str(args.request_timeout), str(args.retry_backoff)]
    # One attempt can perform both a lookup and an allocation POST.
    budget = max(45, 2 * args.request_timeout + 5)
    label = AllocationLabel()
    diagnostics = []
    async def allocate():
        return await launch(argv, label, cancellation, diagnostics, debug=args.debug, budget=budget)

    try:
        status = run_step(label, allocate, terminal, color, labels=labels)
    finally:
        # Do not write diagnostics over the live prompt-toolkit renderer.
        write_diagnostics(outcome(*message, color=color) if isinstance(message, tuple) else message
                          for message in diagnostics)
    if status == 0 and not store.is_file():
        raise AllocationError("The Colab allocator did not store the new session. " + CHECK)
    return status
