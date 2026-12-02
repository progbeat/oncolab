"""Launch real commands in integration tests and reap them on failure."""
import asyncio
import os
from asyncio.subprocess import PIPE
from contextlib import asynccontextmanager

from oncolab.processes import ProcessResult, open_process


async def wait_pty_exit(pid):
    async with asyncio.timeout(8):
        while True:
            child, status = os.waitpid(pid, os.WNOHANG)
            if child:
                return os.waitstatus_to_exitcode(status)
            await asyncio.sleep(.01)


@asynccontextmanager
async def running_process(argv, *, stdin=None, stdout=None, stderr=None, **options):
    transport, child = await open_process(*argv, stdin=stdin, stdout=stdout, stderr=stderr, **options)
    try:
        yield child
    finally:
        transport.close()
        await child.wait()


async def run_command(argv, *, input=None, timeout=None, check=False, text=False,
                      stdin=None, stdout=PIPE, stderr=PIPE, **options):
    async with running_process(argv, stdin=PIPE if input is not None else stdin,
                               stdout=stdout, stderr=stderr, **options) as child:
        async with asyncio.timeout(timeout):
            out, err = await child.communicate(input.encode() if isinstance(input, str) else input)
    if check and child.returncode:
        raise AssertionError(f"{argv!r} exited with {child.returncode}: {err!r}")
    if text:
        out = out.decode() if out is not None else None
        err = err.decode() if err is not None else None
    return ProcessResult(argv, child.returncode, out, err)
