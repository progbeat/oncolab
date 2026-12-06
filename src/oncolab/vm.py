"""Release the allocated Colab VM from the local launcher."""

import asyncio
import json
from asyncio.subprocess import DEVNULL
from contextlib import suppress
from importlib.resources import files

from .allocation import AllocationError, colab_python, write_diagnostic_async
from .allocation_worker import STOP_DETAILS, check_vm, valid_endpoint
from .diagnostics import outcome
from .processes import stderr_tail


async def stop_vm(endpoint):
    script = str(files("oncolab").joinpath("allocation_worker.py"))
    with stderr_tail() as (fd, read_detail):
        proc = await asyncio.create_subprocess_exec(
            *colab_python(), "-I", script, "--stop", endpoint, str(fd), pass_fds=(fd,),
            stdin=DEVNULL, stdout=DEVNULL, stderr=DEVNULL, start_new_session=True,
        )
        try:
            await asyncio.wait_for(proc.wait(), timeout=14)
        except (TimeoutError, asyncio.CancelledError):
            with suppress(ProcessLookupError):
                proc.kill()
            await proc.wait()
            raise
        if proc.returncode and (detail := read_detail()):
            raise AllocationError(detail)
        return proc.returncode


class VMSession:
    def __init__(self, store, color, *, debug=False, report=write_diagnostic_async):
        self.store, self.color, self.debug = store, color, debug
        self.report = report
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
        except TimeoutError:
            detail = "Release worker timed out after 14 seconds."
        except (AllocationError, OSError) as exc:
            detail = str(exc) or type(exc).__name__
        else:
            if status == 0:
                return
            detail = ""
            if self.debug:
                detail = f"Worker status {status}"
                if reason := STOP_DETAILS.get(status):
                    detail += f": {reason}"
        message = check_vm(self.endpoint)
        if detail:
            message += f"\n  {detail}"
        await self.report(outcome("VM release unconfirmed", message, color=self.color))
