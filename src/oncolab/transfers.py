"""Serve requested files over one SSH stream-local forward."""

import asyncio
import os
import signal
import socket
import sys
from asyncio.subprocess import DEVNULL
from contextlib import suppress
from importlib.resources import files
from tempfile import TemporaryFile

from .processes import finish_spawn


class FileTransfers:
    def __init__(self):
        self.sources = {}
        self.active = set()
        self.failure = asyncio.get_running_loop().create_future()

    def archive(self, entries):
        sources, targets, modes = zip(*entries)
        key = str(len(self.sources))
        self.sources[key] = [sys.executable, "-I", str(files("oncolab").joinpath("copy.py")),
                             "send", *map(os.fspath, sources)]
        return key, targets, modes

    def input_file(self, source):
        key = str(len(self.sources))
        self.sources[key] = ["cat", str(source)]
        return key

    async def start(self, path):
        self.listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            self.listener.bind(str(path))
            self.listener.listen()
            self.listener.setblocking(False)
        except OSError:
            self.listener.close()
            raise
        self.accepting = asyncio.create_task(self.accept())

    async def accept(self):
        loop = asyncio.get_running_loop()
        while True:
            try:
                stream, _ = await loop.sock_accept(self.listener)
            except OSError as exc:
                self.fail(exc)
                return
            task = asyncio.create_task(self.send(stream))
            self.active.add(task)
            task.add_done_callback(self.active.discard)
            task.add_done_callback(lambda _, sock=stream: sock.close())

    async def send(self, stream):
        child = None
        try:
            # A request is one source ID and a newline. The rest of
            # the socket is the producer's stdout, with native backpressure.
            key = b""
            while not key.endswith(b"\n"):
                block = await asyncio.get_running_loop().sock_recv(stream, 64)
                if not block:
                    return
                key += block
                if len(key) > 64:
                    raise ValueError("Invalid copy request")
            key = key.decode("ascii").strip()
            if key == "input-status":
                if not self.failure.done():
                    await asyncio.get_running_loop().sock_sendall(stream, b"1")
                return
            source = self.sources.get(key)
            if source is None:
                return
            if isinstance(source, bytes) or callable(source):
                del self.sources[key]
                data = await source() if callable(source) else source
                await asyncio.get_running_loop().sock_sendall(stream, data)
                return
            argv = source
            stream.setblocking(True)

            def own(proc):
                nonlocal child
                child = proc

            with TemporaryFile() as diagnostic:
                await finish_spawn(asyncio.create_subprocess_exec(*argv, stdin=DEVNULL, stdout=stream,
                                                                  stderr=diagnostic), own)
                status = await child.wait()
                if status not in (0, -signal.SIGPIPE):
                    diagnostic.seek(0)
                    raise OSError(diagnostic.read(4096).decode(errors="replace").strip() or "Local copy failed")
        except (BrokenPipeError, ConnectionResetError):
            pass  # A setup command may intentionally close its stdin early.
        except (OSError, KeyError, ValueError) as exc:
            self.fail(exc)
        finally:
            if child is not None and child.returncode is None:
                with suppress(ProcessLookupError):
                    child.kill()
                await child.wait()

    def fail(self, exc):
        if not self.failure.done():
            self.failure.set_result(str(exc))

    async def close(self):
        self.accepting.cancel()
        self.listener.close()
        tasks = [self.accepting, *self.active]
        for task in self.active:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
