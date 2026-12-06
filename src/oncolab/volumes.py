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
from .processes import command_result, finish_spawn, stderr_tail, stop_process
from .progress import display_label

# Unix sockets need the short /tmp spelling even where it is a symlink.
PRIVATE_ROOT = Path("/tmp") / f"oc-volumes-{os.geteuid()}"
RC_TIMEOUT = 8


def private_directory():
    """Create launcher state under the directory excluded from local exports."""
    PRIVATE_ROOT.mkdir(mode=0o700, exist_ok=True)
    info = PRIVATE_ROOT.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise OSError(f"Oncolab state directory {PRIVATE_ROOT} must be private to the current user.")
    return TemporaryDirectory(dir=PRIVATE_ROOT)


class RcloneError(OSError):
    """The running rclone process returned an error."""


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
            fields = header.partition(b"\r\n")[0].split()
            if not separator or len(fields) < 2 or len(fields[1]) != 3 or not fields[1].isdigit():
                raise OSError(f"rclone {method}: invalid HTTP response")
            try:
                reply = json.loads(data)
            except ValueError as exc:
                if fields[1] == b"200":
                    raise ValueError(f"rclone {method}: invalid JSON: {exc}") from exc
                reply = None
            if fields[1] != b"200":
                message = f"rclone {method}: HTTP {fields[1].decode()}"
                detail = reply.get("error") if isinstance(reply, dict) else None
                if isinstance(detail, str) and detail:
                    message += ": " + display_label(detail[:1024])
                raise RcloneError(message)
            return reply
        finally:
            writer.close()


async def lacks_nfs(rclone, env):
    """Query capabilities only after an export fails. Older builds lack serve/types itself."""
    rc = [rclone, "--config", os.devnull, "rc", "--loopback"]
    try:
        async with asyncio.timeout(2):
            result = await command_result([*rc, "serve/types"], env)
            if result.returncode == 0:
                types = json.loads(result.stdout)["types"]
                return isinstance(types, list) and "nfs" not in types
            result = await command_result([*rc, "rc/list"], env)
            if result.returncode == 0:
                commands = json.loads(result.stdout)["commands"]
                return isinstance(commands, list) and all(command["Path"] != "serve/start" for command in commands)
    except (OSError, ValueError, KeyError, TypeError):
        pass
    return False


class LocalVolumeError(OSError):
    def __init__(self, reason, started, name=None, check_nfs=None):
        super().__init__(reason)
        self.name = name
        self.started, self.ended = started, monotonic()
        self.check_nfs = check_nfs
        self.siblings = []

    async def diagnostic(self):
        if self.check_nfs and await self.check_nfs():
            return f"{self}\nInstall rclone 1.76.0 or newer with NFS support on this computer."
        return str(self)


class LocalVolumes:
    def __init__(self, plans, color, *, report=None):
        self.plans = plans
        self.color = color
        self.report = report
        self.ports = {}
        self.exports = {}
        self.resources = AsyncExitStack()

    def start(self, jobs, dispatched):
        if not (rclone := shutil.which("rclone")):
            raise OSError("Local volumes require rclone on this computer. Install rclone and try again.")
        temporary = Path(self.resources.enter_context(private_directory()))
        private_tree = PRIVATE_ROOT.resolve()
        environment = {k: v for k, v in os.environ.items() if not k.startswith("RCLONE_")}
        unsupported = None
        checking = asyncio.Lock()

        async def check_nfs():
            nonlocal unsupported
            async with checking:
                if unsupported is None:
                    unsupported = await lacks_nfs(rclone, environment)
                return unsupported

        async def start(number, name, volume, writer):
            control = temporary / f"{number}.sock"
            # Run the RC server for the lifetime of an empty stdin pipe.
            # hashsum waits for EOF, so even a killed launcher ends the export.
            args = [rclone, "hashsum", "CRC32", "--rc", "--config", os.devnull, "--rc-no-auth",
                    "--rc-addr", f"unix://{control}", "--cache-dir", str(temporary / str(number))]
            source = Path(volume["source"])
            if any(entry.samefile(private_tree) for entry in (source, *source.parents)):
                raise OSError("A local volume cannot export private volume state.")
            for parent in private_tree.parents:
                if source.samefile(parent):
                    args.extend(["--exclude", f"/{private_tree.relative_to(parent)}/**"])
                    break
            child = await finish_spawn(asyncio.create_subprocess_exec(
                *args, stdin=PIPE, stdout=DEVNULL, stderr=writer,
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
                        port = address.rpartition(":")[2] if isinstance(address, str) else ""
                        if not (port.isascii() and port.isdigit() and len(port) <= 5 and 1 <= int(port) <= 65535):
                            raise OSError("rclone serve/start returned an invalid NFS port.")
                        self.exports[name] = (child, None if volume["read_only"] else control)
                        return int(port)
                    except (FileNotFoundError, ConnectionRefusedError):
                        await asyncio.sleep(.025)
            status = child.returncode
            detail = f"terminated by signal {-status}" if status < 0 else f"exited with status {status}"
            raise RcloneError(f"rclone {detail} before starting the NFS export.")

        async def export(number, name, volume):
            started = monotonic()
            read_tail = None
            try:
                writer, read_tail = self.resources.enter_context(stderr_tail())
                return await start(number, name, volume, writer)
            except (OSError, ValueError) as exc:
                reason = ("Timed out starting the local NFS export." if isinstance(exc, TimeoutError)
                          else str(exc) or "Could not start local NFS export.")
                if read_tail and (tail := read_tail()):
                    reason += "\n" + "\n".join(map(display_label, tail.splitlines()))
                failure = LocalVolumeError(f"{name!r} ({volume['source']!r}): {reason}", started, name,
                                           check_nfs if isinstance(exc, RcloneError) else None)
                if dispatched is not None and dispatched.is_set():
                    # The VM graph now owns this forward. Let that job report
                    # the failure before the SSH session and its display close.
                    return await failure.diagnostic()
                raise failure from exc

        for number, (name, volume) in enumerate(self.plans.items()):
            self.ports[name] = jobs.create_task(export(number, name, volume))

    async def finish_writes(self, name, child, control):
        last_error = None
        async def queue():
            nonlocal last_error
            last_error = None
            async with asyncio.timeout(RC_TIMEOUT):
                while True:
                    try:
                        entries = (await rclone_rc(control, "vfs/queue"))["queue"]
                        if not isinstance(entries, list):
                            raise ValueError("Invalid rclone write queue")
                        return entries
                    except OSError as exc:
                        # Let a briefly unavailable RC recover while rclone keeps writing.
                        if child.returncode is not None:
                            raise
                        last_error = str(exc)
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
        except (OSError, ValueError, KeyError, TypeError) as exc:
            detail = str(exc)
            if isinstance(exc, TimeoutError):
                detail = "rclone vfs/queue timed out."
                if last_error:
                    detail += f" Last RC error: {last_error}"
            message = outcome("Local volume writeback unconfirmed", f"Could not verify writes for {name!r}. {detail}", color=self.color)
            await (self.report or diagnostic_bytes_async)((message + "\n").encode())
            await stop_process(child)

    async def close_export(self, name, child, control):
        if control:
            await self.finish_writes(name, child, control)
        child.stdin.close()
        await child.wait()


@asynccontextmanager
async def exporting_volumes(plans, color, dispatched=None, *, report=None):
    if not plans:
        yield None
        return
    volumes = LocalVolumes(plans, color, report=report)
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
                failure.siblings = [exc for exc in errors.exceptions[1:] if isinstance(exc, LocalVolumeError)]
        # A ready sibling may already have accepted writes when another export fails.
        await asyncio.gather(*(volumes.close_export(name, *export) for name, export in volumes.exports.items()))
        if failure is not None:
            raise failure
