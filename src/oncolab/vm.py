"""The local launcher owns release; neither SSH nor remote setup owns the VM."""
import asyncio
import json
import re
import subprocess as sp
from contextlib import nullcontext, suppress
from importlib.resources import files
from os import SEEK_END
from signal import SIGHUP, SIGINT, SIGTERM, SIG_IGN, getsignal, signal
from tempfile import TemporaryFile

from .allocation import AllocationError, colab_python, write_diagnostic, write_diagnostics
from .async_scope import cancel_active
from .diagnostics import outcome, safe_subprocess_details


async def stop_vm(endpoint, grant, *, debug=False):
    script = str(files("oncolab").joinpath("allocation_worker.py"))
    errors = None
    if debug:
        # Diagnostics must not prevent the stop attempt (e.g. /tmp is full).
        with suppress(OSError):
            errors = TemporaryFile()
    with errors if errors is not None else nullcontext():
        proc = await asyncio.create_subprocess_exec(
            *colab_python(), "-I", script, "--stop", endpoint, stdin=sp.PIPE,
            stdout=sp.DEVNULL, stderr=errors if errors is not None else sp.DEVNULL, start_new_session=True,
        )
        try:
            await asyncio.wait_for(proc.communicate((grant or "").encode()), timeout=14)
        except (TimeoutError, asyncio.CancelledError):
            with suppress(ProcessLookupError):
                proc.kill()
            await proc.wait()
            raise
        finally:
            if debug and proc.returncode:
                details = ()
                if errors is not None:
                    with suppress(OSError):
                        end = errors.seek(0, SEEK_END)
                        errors.seek(max(0, end - 16_384))
                        details = safe_subprocess_details(errors.read(16_384).decode(errors="replace"))
                write_diagnostics((f"  Colab release worker exited with status {proc.returncode}", *details))
        return proc.returncode


class VMSession:
    def __init__(self, store, color, *, debug=False):
        self.store, self.color, self.debug = store, color, debug
        self.record = None
        self.unconfirmed = False
        self.termination_signal = None
        self.closing = False
        self.handlers = {}

    def __enter__(self):
        # Preserve an inherited ignore (e.g. nohup). Otherwise use the
        # same unwind path as Ctrl+C, even for a signal sent only to us.
        for number in (SIGINT, SIGTERM, SIGHUP):
            if getsignal(number) != SIG_IGN:
                self.handlers[number] = signal(number, self.interrupt)
        return self

    def interrupt(self, number, _):
        if self.termination_signal is None:
            self.termination_signal = number
            if not self.closing and not cancel_active():
                raise KeyboardInterrupt

    def capture(self):
        # Snapshot before handing the file to colab ssh, which can update it.
        try:
            state = json.loads(self.store.read_text())
            record, = state.values()
            endpoint, grant = record["endpoint"], record.get("_release_grant")
            if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", endpoint):
                self.record = (endpoint, grant)
        except (OSError, ValueError, AttributeError, KeyError, TypeError):
            pass

    def __exit__(self, *_):
        self.closing = True
        try:
            if self.record is None:
                self.capture()  # SIGINT can race the allocator's atomic handoff.
            if self.record is None:
                return
            endpoint, grant = self.record
            self.unconfirmed = True
            if grant is None or isinstance(grant, str) and re.fullmatch(r"[0-9a-f]{64}", grant):
                try:
                    status = asyncio.run(stop_vm(endpoint, grant, debug=self.debug))
                    self.unconfirmed = status != 0
                except (AllocationError, OSError) as exc:
                    if self.debug:
                        write_diagnostic(f"  Colab release worker: {type(exc).__name__}")
            if self.unconfirmed:
                write_diagnostic(outcome("VM release unconfirmed",
                                         f"Could not verify that VM {endpoint!r} stopped.", color=self.color))
        finally:
            for number, handler in self.handlers.items():
                signal(number, handler)
