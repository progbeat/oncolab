"""Export local directories over NFS for the lifetime of a launch."""

import asyncio
import json
import os
import shutil
import stat
from asyncio.subprocess import DEVNULL, PIPE
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic

from .diagnostics import diagnostic_bytes_async, outcome
from .processes import finish_spawn, stop_process

PRIVATE_ROOT = Path("/tmp").resolve() / f"oc-volumes-{os.geteuid()}"
EXPORT_FAILED = "Could not start local NFS export. Install rclone 1.76.0 or newer with NFS support on this computer."
RC_TIMEOUT = 8


async def rclone_rc(control, method, **options):
    async with asyncio.timeout(RC_TIMEOUT):
        reader, writer = await asyncio.open_unix_connection(control)
        try:
            body = json.dumps(options).encode()
            # HTTP/1.0 delimits rclone's JSON response by EOF, without chunked encoding.
            writer.write(f"POST /{method} HTTP/1.0\r\nHost: localhost\r\nContent-Type: application/json\r\n"
                         f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode() + body)
            await writer.drain()
            header, separator, data = (await reader.read()).partition(b"\r\n\r\n")
            if not separator or header.split(b" ", 2)[1:2] != [b"200"]:
                raise OSError(EXPORT_FAILED if method == "serve/start" else f"rclone {method} failed")
            return json.loads(data)
        finally:
            writer.close()


class LocalVolumeError(OSError):
    def __init__(self, reason, started, name=None):
        super().__init__(reason)
        self.failures = {name: (reason, started, monotonic())}


class LocalVolumes:
    def __init__(self, plans, color):
        self.plans = plans
        self.color = color
        self.ports = {}
        self.exports = {}
        self.resources = AsyncExitStack()

    def start(self, jobs, dispatched):
        if not (rclone := shutil.which("rclone")):
            raise OSError("Local volumes require rclone on this computer. Install rclone and try again.")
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
            async with asyncio.timeout(RC_TIMEOUT):
                while child.returncode is None:
                    try:
                        reply = await rclone_rc(control, "serve/start", **options)
                        address = reply.get("addr") if isinstance(reply, dict) else None
                        if not isinstance(address, str):
                            raise OSError(EXPORT_FAILED)
                        port = int(address.rpartition(":")[2])
                        self.exports[name] = (child, None if volume["read_only"] else control)
                        return port
                    except (FileNotFoundError, ConnectionRefusedError):
                        await asyncio.sleep(.025)
            raise OSError(EXPORT_FAILED)

        async def export(number, name, volume):
            started = monotonic()
            try:
                return await start(number, name, volume)
            except (OSError, ValueError) as exc:
                reason = str(exc) if isinstance(exc, OSError) and str(exc) else EXPORT_FAILED
                if dispatched is not None and dispatched.is_set():
                    # The VM graph now owns this forward. Let that job report
                    # the failure before the SSH session and its display close.
                    return reason
                raise LocalVolumeError(reason, started, name) from exc

        for number, (name, volume) in enumerate(self.plans.items()):
            self.ports[name] = jobs.create_task(export(number, name, volume))

    async def finish_writes(self, name, child, control):
        async def queue():
            async with asyncio.timeout(RC_TIMEOUT):
                while True:
                    try:
                        entries = (await rclone_rc(control, "vfs/queue"))["queue"]
                        if not isinstance(entries, list):
                            raise ValueError("Invalid rclone write queue")
                        return entries
                    except OSError:
                        # Let a briefly unavailable RC recover while rclone keeps writing.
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
                    try:
                        await rclone_rc(control, "vfs/queue-set-expiry", id=item["id"], expiry=-1e9)
                    except OSError:
                        break  # Recheck the queue; the item may already have finished.
            delay = .01
            while await queue():
                await asyncio.sleep(delay)
                delay = min(1, delay * 2)
        except (OSError, ValueError, KeyError, TypeError):
            message = outcome("Local volume writeback unconfirmed", f"Could not verify writes for {name!r}.", color=self.color)
            await diagnostic_bytes_async((message + "\n").encode())
            await stop_process(child)

    async def close_export(self, name, child, control):
        if control:
            await self.finish_writes(name, child, control)
        child.stdin.close()
        await child.wait()


@asynccontextmanager
async def exporting_volumes(plans, color, dispatched=None):
    if not plans:
        yield None
        return
    volumes = LocalVolumes(plans, color)
    async with volumes.resources:
        failure = None
        try:
            async with asyncio.TaskGroup() as jobs:
                started = monotonic()
                try:
                    volumes.start(jobs, dispatched)
                except OSError as exc:
                    raise LocalVolumeError(str(exc), started) from exc
                try:
                    yield volumes
                finally:
                    for task in volumes.ports.values():
                        task.cancel()
        except ExceptionGroup as errors:
            failure = errors.exceptions[0]
            if isinstance(failure, LocalVolumeError):
                for sibling in errors.exceptions[1:]:
                    if isinstance(sibling, LocalVolumeError):
                        failure.failures.update(sibling.failures)
        # A ready sibling may already have accepted writes when another export fails.
        await asyncio.gather(*(volumes.close_export(name, *export) for name, export in volumes.exports.items()))
        if failure is not None:
            raise failure
