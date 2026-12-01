"""Track the allocated VM for local failure recovery.

Request and verify release when the launch does not finish normally or
the launcher is interrupted. The VM-side runner owns normal shutdown;
check for a leftover VM in the background without delaying SSH exit.
Delegate Colab API calls to allocation_worker.py.
"""

import asyncio
import json
import os
import re
from asyncio.subprocess import DEVNULL, PIPE
from contextlib import suppress
from importlib.resources import files
from os import WNOHANG, waitpid, waitstatus_to_exitcode
from signal import SIGHUP, SIGINT, SIGTERM, SIG_IGN, getsignal, signal
from tempfile import TemporaryFile

from .allocation import AllocationError, colab_python, write_diagnostic_async
from .allocation_worker import STOP_DETAILS
from .diagnostics import outcome
from .processes import spawn_with_fds


def release_command(action, endpoint):
    script = str(files("oncolab").joinpath("allocation_worker.py"))
    return [*colab_python(), "-I", script, action, endpoint]


def check_release_in_background(endpoint, grant):
    credentials = TemporaryFile()
    try:
        credentials.write((grant or "").encode())
        credentials.seek(0)
        argv = release_command("--stop-if-assigned", endpoint)
        # The fallback deliberately outlives the launcher and its event loop.
        return spawn_with_fds(argv, setsid=True, file_actions=[
            (os.POSIX_SPAWN_DUP2, credentials.fileno(), 0),
            (os.POSIX_SPAWN_OPEN, 1, os.devnull, os.O_WRONLY, 0),
            (os.POSIX_SPAWN_DUP2, 1, 2),
        ])
    finally:
        # A parent-side close must not erase ownership of an already started child.
        with suppress(OSError):
            credentials.close()


async def wait_for_backup(pid):
    # A normal exit must not wait. On interrupt, observe the worker that
    # already owns the stop instead of sending a second request. On timeout
    # it can still finish; the launcher reports release as unconfirmed.
    async with asyncio.timeout(18):  # Includes the worker's initial 3s delay.
        while True:
            done, status = waitpid(pid, WNOHANG)
            if done:
                return waitstatus_to_exitcode(status)
            await asyncio.sleep(.05)


async def stop_vm(endpoint, grant):
    proc = await asyncio.create_subprocess_exec(
        *release_command("--stop", endpoint), stdin=PIPE,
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
        self.unconfirmed = False
        self.remote_finished = False
        self.termination_signal = None
        self.cancellation_delivered = False
        self.closing = False
        self.closed = False
        self.release_started = False
        self.backup_attempted = False
        self.backup_pid = None
        self.handlers = {}

    async def __aenter__(self):
        self.task = asyncio.current_task()
        # Preserve an inherited ignore (e.g. nohup). Otherwise use the
        # same unwind path as Ctrl+C, even for a signal sent only to us.
        for number in (SIGINT, SIGTERM, SIGHUP):
            if getsignal(number) != SIG_IGN:
                self.handlers[number] = signal(number, self.interrupt)
        return self

    def interrupt(self, number, _):
        if not self.closed and self.termination_signal is None:
            self.termination_signal = number
            if not self.closing:
                self.task.get_loop().call_soon_threadsafe(self.cancel)

    def cancel(self):
        if not self.closing and not self.cancellation_delivered:
            self.cancellation_delivered = True
            self.task.cancel()

    def check_interrupted(self):
        # Do not cross a launch boundary even if a nested await caught cancellation.
        if self.termination_signal is not None:
            # An immediate checkpoint may run before the queued callback.
            self.cancellation_delivered = True
            raise asyncio.CancelledError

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

    def finish(self):
        self.remote_finished = True

    async def report_unconfirmed(self, endpoint, detail):
        await write_diagnostic_async(outcome(
            "VM release unconfirmed", f"Could not verify that VM {endpoint!r} stopped.",
            color=self.color))
        if self.debug:
            await write_diagnostic_async(f"  {detail}")

    async def release(self, *, failed=False):
        if self.release_started:
            return
        self.closing = True
        try:
            if self.record is None:
                self.capture()  # SIGINT can race the allocator's atomic handoff.
            if self.record is None:
                return
            endpoint, grant = self.record
            if self.remote_finished and self.termination_signal is None and not failed:
                # Start the optional backup before joining host I/O, which
                # may wait indefinitely. Never spawn a second owner.
                if not self.backup_attempted and valid_grant(grant):
                    self.backup_attempted = True
                    with suppress(AllocationError, OSError):
                        self.backup_pid = check_release_in_background(endpoint, grant)
                if self.termination_signal is None:
                    return

            self.release_started = True
            self.unconfirmed = True
            detail = "Invalid release credentials"
            if self.backup_pid is not None or valid_grant(grant):
                try:
                    if self.backup_pid is not None:
                        status = await wait_for_backup(self.backup_pid)
                    else:
                        status = await stop_vm(endpoint, grant)
                except TimeoutError:
                    detail = "Release worker timed out"
                except (AllocationError, OSError) as exc:
                    detail = f"Could not start or wait for the release worker ({type(exc).__name__})"
                else:
                    self.unconfirmed = status != 0
                    reason = STOP_DETAILS.get(status, "Could not open the release worker" if status == 2
                                              else "Unexpected worker exit")
                    detail = f"Worker status {status}: {reason}"
            if self.unconfirmed:
                await self.report_unconfirmed(endpoint, detail)
        finally:
            self.closing = False

    async def __aexit__(self, exc_type, *_):
        try:
            await self.release(failed=exc_type is not None)
            # End local signal ownership before making the final decision
            # so a recorded interrupt and the stop path cannot diverge.
            self.closed = True
            if self.termination_signal is not None:
                await self.release()
        finally:
            for number, handler in self.handlers.items():
                signal(number, handler)
