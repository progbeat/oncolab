"""Release the allocated Colab VM from the local launcher."""

import asyncio
import json
from asyncio.subprocess import DEVNULL
from contextlib import suppress
from importlib.resources import files

from .allocation import AllocationError, colab_python, write_diagnostic_async
from .allocation_worker import STOP_DETAILS, valid_endpoint
from .diagnostics import outcome


def release_command(endpoint):
    script = str(files("oncolab").joinpath("allocation_worker.py"))
    return [*colab_python(), "-I", script, "--stop", endpoint]


async def stop_vm(endpoint):
    proc = await asyncio.create_subprocess_exec(
        *release_command(endpoint), stdin=DEVNULL,
        stdout=DEVNULL, stderr=DEVNULL, start_new_session=True,
    )
    try:
        await asyncio.wait_for(proc.wait(), timeout=14)
    except (TimeoutError, asyncio.CancelledError):
        with suppress(ProcessLookupError):
            proc.kill()
        await proc.wait()
        raise
    return proc.returncode


class VMSession:
    def __init__(self, store, color, *, debug=False):
        self.store, self.color, self.debug = store, color, debug
        self.endpoint = None
        self.stopping = None

    def capture(self):
        # Snapshot before handing the file to colab ssh, which can update it.
        try:
            state = json.loads(self.store.read_text())
            record, = state.values()
            if valid_endpoint(endpoint := record["endpoint"]):
                self.endpoint = endpoint
        except (OSError, ValueError, AttributeError, KeyError, TypeError):
            pass

    async def report_unconfirmed(self, endpoint, detail):
        await write_diagnostic_async(outcome(
            "VM release unconfirmed", f"Colab did not acknowledge the release request for VM {endpoint!r}.",
            color=self.color))
        if self.debug:
            await write_diagnostic_async(f"  {detail}")

    def finish(self, ssh_status=None):
        if self.stopping is None:
            self.stopping = asyncio.create_task(self.stop(ssh_status))
        return self.stopping

    async def stop(self, ssh_status=None):
        if ssh_status is not None and 0 <= ssh_status < 255:
            return
        if self.endpoint is None:
            self.capture()
        if self.endpoint is None:
            return
        try:
            status = await stop_vm(self.endpoint)
        except (AllocationError, OSError) as exc:
            detail = f"Could not start or wait for the release worker ({type(exc).__name__})"
        else:
            if status == 0:
                return
            reason = STOP_DETAILS.get(status, "Could not open the release worker" if status == 2 else "Unexpected worker exit")
            detail = f"Worker status {status}: {reason}"
        await self.report_unconfirmed(self.endpoint, detail)
