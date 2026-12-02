"""Export local directories over NFS for the lifetime of a launch."""

import asyncio
import http.client
import json
import os
import shutil
import socket
from asyncio.subprocess import DEVNULL, PIPE
from contextlib import AsyncExitStack, closing
from pathlib import Path
from tempfile import TemporaryDirectory

from .processes import finish_spawn, stop_process

EXPORT_FAILED = "Could not start local NFS export. Install rclone 1.76.0 or newer with NFS support on this computer."


def serve_nfs(control, options):
    with socket.socket(socket.AF_UNIX) as stream, closing(http.client.HTTPConnection("localhost")) as client:
        stream.settimeout(8)
        stream.connect(str(control))
        client.sock = stream
        client.request("POST", "/serve/start", json.dumps(options), {"Content-Type": "application/json"})
        response = client.getresponse()
        if response.status != 200:
            raise OSError(EXPORT_FAILED)
        return int(json.load(response)["addr"].rsplit(":", 1)[1])


class LocalVolumes:
    def __init__(self, plans, color):
        self.plans = plans
        self.ports = {}
        self.resources = AsyncExitStack()

    async def __aenter__(self):
        if not (rclone := shutil.which("rclone")):
            raise OSError("Local volumes require rclone on this computer. Install rclone and try again.")
        try:
            temporary = Path(self.resources.enter_context(TemporaryDirectory(prefix="oc-vol-", dir="/tmp"))).resolve()
            environment = {k: v for k, v in os.environ.items() if not k.startswith("RCLONE_")}

            async def start(number, name, volume):
                control = temporary / f"{number}.sock"
                # Run the RC server for the lifetime of an empty stdin pipe.
                # hashsum waits for EOF, so even a killed launcher ends the export.
                args = [rclone, "hashsum", "CRC32", "--rc", "--config", os.devnull, "--rc-no-auth",
                        "--rc-addr", f"unix://{control}", "--cache-dir", str(temporary / str(number))]
                if temporary.is_relative_to(source := Path(volume["source"])):
                    args.extend(["--exclude", f"/{temporary.relative_to(source)}/**"])
                child = await finish_spawn(asyncio.create_subprocess_exec(
                    *args, stdin=PIPE, stdout=DEVNULL, stderr=DEVNULL,
                    env=environment, start_new_session=True),
                    lambda proc: self.resources.push_async_callback(stop_process, proc))
                options = {"type": "nfs", "fs": volume["source"], "addr": "127.0.0.1:0"}
                if volume["read_only"]:
                    options["read_only"] = True
                else:
                    options.update(vfs_cache_mode="full", vfs_write_back="0s")
                async with asyncio.timeout(8):
                    while child.returncode is None:
                        try:
                            self.ports[name] = await asyncio.to_thread(serve_nfs, control, options)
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

    async def __aexit__(self, *exc):
        await self.resources.aclose()
