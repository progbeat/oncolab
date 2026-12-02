"""Stop the allocated Colab VM when the local launch fails."""

import asyncio
import json
import re
from asyncio.subprocess import DEVNULL, PIPE
from contextlib import suppress
from importlib.resources import files

from .allocation import AllocationError, colab_python, write_diagnostic_async
from .allocation_worker import STOP_DETAILS
from .diagnostics import outcome


def release_command(endpoint):
    script = str(files("oncolab").joinpath("allocation_worker.py"))
    return [*colab_python(), "-I", script, "--stop", endpoint]


async def stop_vm(endpoint, grant):
    proc = await asyncio.create_subprocess_exec(
        *release_command(endpoint), stdin=PIPE,
        stdout=DEVNULL, stderr=DEVNULL, start_new_session=True,
    )
    try:
        await asyncio.wait_for(proc.communicate((grant or "").encode()), timeout=14)
    except (TimeoutError, asyncio.CancelledError):
        with suppress(ProcessLookupError):
            proc.kill()
        await proc.wait()
        raise
    return proc.returncode


def valid_grant(grant):
    return grant is None or isinstance(grant, str) and re.fullmatch(r"[0-9a-f]{64}", grant)


class VMSession:
    def __init__(self, store, color, *, debug=False):
        self.store, self.color, self.debug = store, color, debug
        self.record = None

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

    async def report_unconfirmed(self, endpoint, detail):
        await write_diagnostic_async(outcome(
            "VM release unconfirmed", f"Could not verify that VM {endpoint!r} stopped.",
            color=self.color))
        if self.debug:
            await write_diagnostic_async(f"  {detail}")

    async def stop(self):
        if self.record is None:
            self.capture()
        if self.record is None:
            return
        endpoint, grant = self.record
        try:
            status = await stop_vm(endpoint, grant) if valid_grant(grant) else 2
        except (AllocationError, OSError) as exc:
            detail = f"Could not start or wait for the release worker ({type(exc).__name__})"
        else:
            if status == 0:
                return
            reason = STOP_DETAILS.get(status, "Could not open the release worker" if status == 2 else "Unexpected worker exit")
            detail = f"Worker status {status}: {reason}"
        await self.report_unconfirmed(endpoint, detail)
