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
import sys
from asyncio.subprocess import DEVNULL, PIPE
from contextlib import nullcontext, suppress
from importlib.resources import files
from pathlib import Path
from signal import SIGINT, SIGKILL
from tempfile import TemporaryFile
from time import monotonic

from .diagnostics import diagnostic_bytes, diagnostic_bytes_async, outcome, safe_subprocess_details
from .duration import format_duration
from .progress import CHECKING_LOGIN, WAITING, run_step

CHECK = "Colab did not confirm the VM ID; no identified VM could be stopped."
CANCEL_GRACE = 11


class AllocationError(Exception):
    pass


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


def diagnostic_line(message, stream, end):
    data = (message + end).encode(getattr(stream, "encoding", None) or "utf-8", "replace")
    return data if len(data) <= 512 else data[:511] + b"\n"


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
        batch.extend(data[:511] + b"\n")
        if len(batch) >= 16_384:
            break
    return bytes(batch)


def write_diagnostics(messages):
    diagnostic_bytes(diagnostic_batch(messages))


async def write_diagnostics_async(messages):
    await diagnostic_bytes_async(diagnostic_batch(messages))


async def launch(argv, label, diagnostics, *, debug, budget):
    debug_stream = TemporaryFile() if debug else nullcontext(None)
    with debug_stream as error_stream:
        loop = asyncio.get_running_loop()
        spawn = asyncio.create_task(loop.subprocess_exec(
            lambda: asyncio.subprocess.SubprocessStreamProtocol(limit=64 * 1024, loop=loop),
            *argv, stdin=DEVNULL, stdout=PIPE,
            stderr=error_stream if error_stream is not None else DEVNULL, start_new_session=True,
        ))
        interrupted = False
        try:
            transport, protocol = await asyncio.shield(spawn)
        except asyncio.CancelledError:
            # The worker can already have made a request. Acquire its
            # subprocess before delivering the cooperative cancellation.
            transport, protocol = await spawn
            interrupted = True
        proc = asyncio.subprocess.Process(transport, protocol, loop)

        async def abort():
            # Closing our pipes cannot wait for EOF from an inherited descriptor.
            with suppress(ProcessLookupError):
                os.killpg(proc.pid, SIGKILL)
            transport.close()
            await proc.wait()

        try:
            return await supervise(proc, label, diagnostics, abort, debug=debug, budget=budget,
                                   interrupted=interrupted)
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


async def supervise(proc, label, diagnostics, abort, *, debug, budget, interrupted=False):
    loop = asyncio.get_running_loop()
    explained = False
    data = b""

    async def read_events(timeout=None):
        nonlocal data, explained
        while block := await proc.stdout.read(4096):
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
                    if timeout is not None:
                        timeout.reschedule(loop.time() + (deadline - monotonic() if deadline else 0) + budget)
                if message := event.get("error"):
                    explained = True
                    delay = event.get("retry_after")
                    if type(delay) in (int, float) and 0 < delay < float("inf"):
                        message += f"; retry after {format_duration(delay, round_up=True)}"
                    if event.get("unconfirmed"):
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
    if status and not explained:
        diagnostics.append(("VM creation failed", f"The Colab allocator exited unexpectedly (status {status}). {CHECK}"))
    return status if status >= 0 else 1


async def run_allocator(args, store, name, terminal, color, labels):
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
        return await launch(argv, label, diagnostics, debug=args.debug, budget=budget)

    try:
        status = await run_step(label, allocate, terminal, color, labels=labels)
    finally:
        # Do not write diagnostics over the live prompt-toolkit renderer.
        await write_diagnostics_async(outcome(*message, color=color) if isinstance(message, tuple) else message
                          for message in diagnostics)
    if status == 0 and not store.is_file():
        raise AllocationError("The Colab allocator did not store the new session. " + CHECK)
    return status
