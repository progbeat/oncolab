"""Export local directories over NFS for the lifetime of a launch."""

import asyncio
import json
import os
import shutil
from asyncio.subprocess import DEVNULL, PIPE
from contextlib import AsyncExitStack
from importlib.resources import files
from pathlib import Path
from tempfile import TemporaryDirectory

from .processes import command_result, finish_spawn, stop_process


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
            for number, (name, volume) in enumerate(self.plans.items()):
                socket = temporary / f"{number}.sock"
                # Run the RC server for the lifetime of an empty stdin pipe.
                # hashsum waits for EOF, so even a killed launcher ends the export.
                args = [rclone, "hashsum", "CRC32", "--rc", "--config", os.devnull, "--rc-no-auth",
                        "--rc-addr", f"unix://{socket}", "--cache-dir", str(temporary / str(number))]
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
                    while not socket.is_socket() and child.returncode is None:
                        await asyncio.sleep(.05)
                    reply = await command_result([rclone, "rc", "--config", os.devnull, "--unix-socket", str(socket),
                                                  "serve/start", "--json", json.dumps(options)], environment)
                if reply.returncode:
                    raise OSError("Could not start local NFS export. Install rclone 1.76.0 or newer with NFS support on this computer.")
                self.ports[name] = int(json.loads(reply.stdout)["addr"].rsplit(":", 1)[1])
            return self
        except BaseException:
            await self.resources.aclose()
            raise

    async def setup(self, forward_port, steps):
        helper = files("oncolab").joinpath("volume_hook.py").read_text()
        result = dict(steps)
        for name, volume in self.plans.items():
            port = await forward_port(self.ports[name])
            target = volume["target"]
            mode = "ro" if volume["read_only"] else "rw"
            hook = ["/usr/bin/python3", "-I", "-c", helper]
            result[name] = {**steps[name], "argv": [*hook, "mount", target, str(port), mode],
                            "teardown": ["/usr/bin/umount", "--", target]}
        return result

    async def __aexit__(self, *exc):
        await self.resources.aclose()
