"""Deliver a local cancellation request to the active async operation.

Register and wake the active operation here. Process shutdown, pipe
cleanup, and VM release belong to the scopes that acquired those resources.
"""

import asyncio

_active = {}


class _Scope:
    def __init__(self):
        self.task = asyncio.current_task()
        self.cancelled = False


async def run_interruptible(operation):
    loop = asyncio.get_running_loop()
    scope = _active[loop] = _Scope()
    try:
        return await operation()
    finally:
        _active.pop(loop, None)
        # A nested await can swallow CancelledError. A recorded launcher
        # signal must not become either phase success or a retryable error.
        if scope.cancelled:
            raise asyncio.CancelledError from None


def cancel_active():
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return False
    if (scope := _active.get(loop)) is None:
        return False
    scope.cancelled = True
    scope.task.cancel()
    loop.call_soon_threadsafe(lambda: None)
    return True
