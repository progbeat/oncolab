"""Export local directories over NFS for the lifetime of a launch."""

import asyncio
import http.client
import json
import os
import shutil
import socket
import stat
from asyncio.subprocess import DEVNULL, PIPE
from contextlib import AsyncExitStack, closing, suppress
from pathlib import Path
from tempfile import TemporaryDirectory

from .diagnostics import diagnostic_bytes_async, outcome
from .processes import finish_spawn, stop_process

PRIVATE_ROOT = Path("/tmp").resolve() / f"oc-volumes-{os.geteuid()}"
EXPORT_FAILED = "Could not start local NFS export. Install rclone 1.76.0 or newer with NFS support on this computer."


def rclone_rc(control, method, *, timeout=None, **options):
    with socket.socket(socket.AF_UNIX) as stream, closing(http.client.HTTPConnection("localhost")) as client:
        stream.settimeout(timeout)
        stream.connect(str(control))
        client.sock = stream
        client.request("POST", "/" + method, json.dumps(options), {"Content-Type": "application/json"})
        response = client.getresponse()
        if response.status != 200:
            raise OSError(EXPORT_FAILED if method == "serve/start" else f"rclone {method} failed (HTTP {response.status})")
        return json.load(response)


class LocalVolumes:
    def __init__(self, plans, color):
        self.plans = plans
        self.color = color
        self.ports = {}
        self.exports = {}
        self.resources = AsyncExitStack()

    async def __aenter__(self):
        if not (rclone := shutil.which("rclone")):
            raise OSError("Local volumes require rclone on this computer. Install rclone and try again.")
        try:
            PRIVATE_ROOT.mkdir(mode=0o700, exist_ok=True)
            info = PRIVATE_ROOT.lstat()
            if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
                raise OSError("Local volume state directory is not private.")
            temporary = Path(self.resources.enter_context(TemporaryDirectory(dir=PRIVATE_ROOT)))
            environment = {k: v for k, v in os.environ.items() if not k.startswith("RCLONE_")}

            async def start(number, name, volume):
                control = temporary / f"{number}.sock"
                # Run the RC server for the lifetime of an empty stdin pipe.
                # hashsum waits for EOF, so even a killed launcher ends the export.
                args = [rclone, "hashsum", "CRC32", "--rc", "--config", os.devnull, "--rc-no-auth",
                        "--rc-addr", f"unix://{control}", "--cache-dir", str(temporary / str(number))]
                source = Path(volume["source"])
                if any(entry.samefile(PRIVATE_ROOT) for entry in (source, *source.parents)):
                    raise OSError("A local volume cannot export private volume state.")
                for parent in PRIVATE_ROOT.parents:
                    if source.samefile(parent):
                        args.extend(["--exclude", f"/{PRIVATE_ROOT.relative_to(parent)}/**"])
                        break
                child = await finish_spawn(asyncio.create_subprocess_exec(
                    *args, stdin=PIPE, stdout=DEVNULL, stderr=DEVNULL,
                    env=environment, start_new_session=True),
                    lambda proc: self.resources.push_async_callback(stop_process, proc))
                options = {"type": "nfs", "fs": volume["source"], "addr": "127.0.0.1:0"}
                if volume["read_only"]:
                    options["read_only"] = True
                else:
                    options["vfs_cache_mode"] = "full"
                async with asyncio.timeout(8):
                    while child.returncode is None:
                        try:
                            reply = await asyncio.to_thread(rclone_rc, control, "serve/start", timeout=8, **options)
                            self.ports[name] = int(reply["addr"].rsplit(":", 1)[1])
                            self.exports[name] = (child, None if volume["read_only"] else control)
                            return
                        except (FileNotFoundError, ConnectionRefusedError):
                            await asyncio.sleep(.025)
                raise OSError(EXPORT_FAILED)

            try:
                async with asyncio.TaskGroup() as exports:
                    for number, (name, volume) in enumerate(self.plans.items()):
                        exports.create_task(start(number, name, volume))
            except ExceptionGroup as failures:
                raise failures.exceptions[0] from None
            return self
        except BaseException:
            await self.resources.aclose()
            raise

    async def setup(self, forward_port, steps, jobdir):
        hook = ["/usr/bin/python3", "-I", f"{jobdir}/volume_hook.py"]
        result = dict(steps)
        for name, volume in self.plans.items():
            port = await forward_port(self.ports[name])
            target = volume["target"]
            mode = "ro" if volume["read_only"] else "rw"
            result[name] = {**steps[name], "argv": [*hook, "mount", target, str(port), mode],
                            "teardown": [*hook, "unmount", target, str(port), mode]}
        return result

    async def finish_writes(self, name, child, control):
        async def queue():
            while True:
                try:
                    entries = (await asyncio.to_thread(rclone_rc, control, "vfs/queue"))["queue"]
                    if not isinstance(entries, list):
                        raise ValueError("Invalid rclone write queue")
                    return entries
                except (OSError, http.client.HTTPException):
                    # Losing the control socket doesn't stop a healthy writer.
                    if child.returncode is not None:
                        raise
                    await asyncio.sleep(.25)

        try:
            pending = await queue()
            if not pending:
                return
            # Start fresh writes now. rclone owns retry backoff and keeps active
            # uploads in the queue until they finish.
            for item in pending:
                if item["tries"] == 0 and item["expiry"] > 0:
                    with suppress(OSError, http.client.HTTPException):  # An item may have finished already.
                        await asyncio.to_thread(rclone_rc, control, "vfs/queue-set-expiry", id=item["id"], expiry=-1e9)
            delay = .01
            while await queue():
                await asyncio.sleep(delay)
                delay = min(1, delay * 2)
        except (OSError, http.client.HTTPException, ValueError, KeyError, TypeError):
            message = outcome("Local volume writeback unconfirmed", f"Could not verify writes for {name!r}.", color=self.color)
            await diagnostic_bytes_async((message + "\n").encode())

    async def close_export(self, name, child, control):
        if control:
            await self.finish_writes(name, child, control)
        child.stdin.close()
        await child.wait()

    async def __aexit__(self, exc_type, *_):
        try:
            if exc_type is None:
                await asyncio.gather(*(self.close_export(name, *export) for name, export in self.exports.items()))
        finally:
            await self.resources.aclose()
