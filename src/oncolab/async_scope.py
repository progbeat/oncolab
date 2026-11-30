"""Route launcher cancellation to the active async operation."""
import asyncio

_active = {}


async def run_interruptible(operation):
    loop = asyncio.get_running_loop()
    _active[loop] = asyncio.current_task()
    try:
        return await operation()
    finally:
        _active.pop(loop, None)


def cancel_active():
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return False
    if (task := _active.get(loop)) is None:
        return False
    # This handler runs on the loop thread. Cancel now so a coroutine
    # cannot return a successful result before a queued cancel runs.
    task.cancel()
    loop.call_soon_threadsafe(lambda: None)
    return True
