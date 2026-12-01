"""Own the host side of local-directory volumes.

Local NFS exports, mount admission, cache retention, and confirming host
writeback belong here. Describe the corresponding VM hooks; execute remote
mount operations in volume_hook.py. Do not decide when to stop the VM.
"""

import asyncio
import http.client
import http.server
import json
import os
import re
import secrets
import shutil
import signal
import socket
import sys
import time
import unicodedata
from contextlib import AsyncExitStack, ExitStack, suppress
from math import isfinite
from importlib.resources import files
from pathlib import Path
from tempfile import mkdtemp
from threading import Lock, Thread

from .allocation import write_diagnostic
from .config import directory_span
from .diagnostics import outcome
from .processes import finish_spawn


# Internal hooks run on the Colab VM, independently of the user's PATH.
SYSTEM_PYTHON = "/usr/bin/python3"
SUPERVISE = """import asyncio, sys
from contextlib import suppress

async def supervise():
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader()
    transport, _ = await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader), sys.stdin.buffer)
    try:
        child = await asyncio.create_subprocess_exec(*sys.argv[1:], stdin=asyncio.subprocess.DEVNULL)
        done = asyncio.create_task(child.wait())
        owner = asyncio.create_task(reader.read(1))
        try:
            await asyncio.wait((owner, done), return_when=asyncio.FIRST_COMPLETED)
            if not done.done():
                with suppress(ProcessLookupError):
                    child.terminate()
                try:
                    await asyncio.wait_for(asyncio.shield(done), 4)
                except TimeoutError:
                    with suppress(ProcessLookupError):
                        child.kill()
            return await done
        finally:
            owner.cancel()
    finally:
        transport.close()

sys.exit(asyncio.run(supervise()))
"""


async def finish_io(call):
    """Join an in-flight blocking filesystem/listener operation before unwinding."""
    task = asyncio.create_task(asyncio.to_thread(call))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        with suppress(Exception):
            await task
        raise


class UnixHTTP(http.client.HTTPConnection):
    def __init__(self, path):
        super().__init__("localhost", timeout=4)
        self.path = path

    def connect(self):
        client = socket.socket(socket.AF_UNIX)
        try:
            client.settimeout(self.timeout)
            client.connect(str(self.path))
        except OSError:
            client.close()
            raise
        self.sock = client


def stored_directory_name(path):
    # Python's resolve() may preserve an APFS case or Unicode spelling alias.
    # rclone filters the names returned by the directory listing.
    target = path.stat()
    with os.scandir(path.parent) as entries:
        for entry in entries:
            if entry.name != path.name and entry.inode() != target.st_ino:
                continue
            candidate = entry.stat(follow_symlinks=False)
            if (candidate.st_dev, candidate.st_ino) == (target.st_dev, target.st_ino):
                return entry.name
    raise OSError("Could not identify the on-disk name of oncolab's private writeback state directory.")


def state_filter(root, source):
    root_id, root_ancestors = directory_span(root)
    source_id, source_ancestors = directory_span(source)
    if root_id == source_id or root_id in source_ancestors:
        raise OSError("A local volume cannot export oncolab's private writeback state directory.")
    if source_id not in root_ancestors:
        return []
    for ancestor in root.parents:
        if ancestor.samefile(source):
            depth = len(root.relative_to(ancestor).parts)
            directories = [root, *root.parents[:depth - 1]]
            relative = "/".join(stored_directory_name(path) for path in reversed(directories))
            # Only use spellings that rclone's local/standard filename
            # encoders leave unchanged. Never export an unfilterable cache.
            if any(ch not in "/ ._-[]{}()" and unicodedata.category(ch)[0] not in "LMN"
                   for ch in relative):
                raise OSError("Cannot hide oncolab's private writeback state: "
                              "its path contains unsupported filename characters.")
            literal = re.sub(r"([\[\]{}])", r"\\\1", relative)
            return ["--exclude", f"/{literal}/**"]
    raise OSError("Could not locate oncolab's private writeback state directory relative to the export.")


def counter(value):
    return type(value) is int and value >= 0


def valid_upload(item):
    if not isinstance(item, dict):
        return False
    expiry = item.get("expiry")
    return (counter(item.get("id")) and counter(item.get("tries"))
            and type(item.get("uploading")) is bool
            and (type(expiry) is int or type(expiry) is float and isfinite(expiry)))


class Export:
    def __init__(self, volume, temporary, cache):
        self.volume = volume
        self.temporary = temporary
        self.rc_path = temporary / "rc.sock"
        self.cache = cache
        self.flushed = False
        self.lock = Lock()
        self.process = None

    async def start(self, rclone, filter_args):
        options = ["--cache-dir", str(self.cache)] if self.cache is not None else []
        with (self.temporary / "server.log").open("wb") as output:
            try:
                await finish_spawn(asyncio.create_subprocess_exec(
                    sys.executable, "-I", "-S", "-c", SUPERVISE, rclone, "rcd", "--config", os.devnull,
                    "--rc-no-auth", "--rc-addr", "unix://" + str(self.rc_path), *options, *filter_args,
                    stdin=asyncio.subprocess.PIPE, stdout=output, stderr=asyncio.subprocess.STDOUT,
                    # Keep the host cache alive while the foreground command handles Ctrl+C.
                    start_new_session=True,
                    env={key: value for key, value in os.environ.items() if not key.startswith("RCLONE_")},
                ), lambda child: setattr(self, "process", child))
            except asyncio.CancelledError:
                # Shut down through the owner pipe, including if rclone is starting.
                if self.process is not None:
                    await self.close()
                raise

    async def wait_ready(self):
        params = {"type": "nfs", "fs": self.volume["source"], "addr": "127.0.0.1:0"}
        if self.cache is None:
            params["read_only"] = True
        else:
            params["vfs_cache_mode"] = "full"
        deadline = time.monotonic() + 8
        problem = "RC socket did not become available"
        while self.process.returncode is None and time.monotonic() < deadline:
            try:
                server = await asyncio.to_thread(self.rc, "serve/start", params)
            except (FileNotFoundError, ConnectionRefusedError):
                await asyncio.sleep(.05)
                continue
            except (OSError, ValueError, http.client.HTTPException) as exc:
                problem = str(exc)
                break
            addr = server.get("addr")
            match = re.fullmatch(r"127\.0\.0\.1:([0-9]{1,5})", addr) if isinstance(addr, str) else None
            if match and 0 < int(match[1]) <= 65535 and isinstance(server.get("id"), str) and server["id"]:
                self.port = int(match[1])
                return
            problem = "invalid serve/start response"
            break
        raise OSError(f"Could not start local NFS export ({problem}). "
                      "Install rclone 1.76.0 or newer with NFS support on this computer.")

    def rc(self, method, payload=None):
        client = UnixHTTP(self.rc_path)
        try:
            client.request("POST", "/" + method, json.dumps(payload or {}),
                           {"Content-Type": "application/json"})
            response = client.getresponse()
            if response.status != 200:
                raise OSError(f"rclone {method} returned HTTP {response.status}")
            data = json.load(response)
            if not isinstance(data, dict):
                raise OSError(f"rclone {method} returned an invalid response")
            return data
        finally:
            client.close()

    def drain(self):
        with self.lock:
            self.flushed = False
            deadline = time.monotonic() + 110
            accelerated = set()
            while time.monotonic() < deadline:
                queue = self.rc("vfs/queue").get("queue")
                if not isinstance(queue, list) or not all(valid_upload(item) for item in queue):
                    raise OSError("rclone vfs/queue returned invalid queue information")
                for item in queue:
                    key = item["id"], item["tries"]
                    if (not item["uploading"] and item["tries"] == 0
                            and item["expiry"] > 0 and key not in accelerated):
                        accelerated.add(key)
                        try:
                            self.rc("vfs/queue-set-expiry", {"id": item["id"], "expiry": -1e9})
                        except OSError:
                            # An upload may finish between reading and moving the item.
                            pass
                disk = self.rc("vfs/stats").get("diskCache")
                counters = ("uploadsQueued", "uploadsInProgress", "erroredFiles")
                if (not isinstance(disk, dict) or type(disk.get("outOfSpace")) is not bool
                        or not all(counter(disk.get(key)) for key in counters)):
                    raise OSError("rclone vfs/stats returned invalid disk cache information")
                if not queue and not disk["outOfSpace"] and not any(disk[key] for key in counters):
                    self.flushed = True
                    return
                time.sleep(.2)
            raise TimeoutError("rclone did not confirm writeback to the source directory")

    async def close(self):
        self.process.stdin.close()
        try:
            await asyncio.wait_for(self.process.wait(), 6)
        except TimeoutError:
            with suppress(ProcessLookupError):
                os.killpg(self.process.pid, signal.SIGKILL)
            await self.process.wait()


class LocalVolumes:
    def __init__(self, plans, color):
        self.plans = plans
        self.color = color
        self.exports = {}
        self.tokens = {}
        self.mount_admission = Lock()
        self.conditional_mounts = {}
        self.dispatched = False
        self.state = None
        self.temporary = None
        self.stack = ExitStack()
        self.processes = AsyncExitStack()

    def prepare(self):
        rclone = shutil.which("rclone")
        if not rclone:
            raise OSError("Local volumes require rclone on this computer. Install rclone and try again.")
        root = Path(os.environ.get("XDG_STATE_HOME") or Path.home() / ".local/state") / "oncolab/volumes"
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
        root = root.resolve()
        filters = {name: state_filter(root, Path(volume["source"]))
                   for name, volume in self.plans.items()}
        tmp = self.temporary = Path(mkdtemp(prefix="oc-vol-", dir="/tmp"))
        if any(not volume["read_only"] for volume in self.plans.values()):
            self.state = Path(mkdtemp(prefix="session-", dir=root))
        for number, (name, volume) in enumerate(self.plans.items()):
            directory = tmp / str(number)
            directory.mkdir()
            cache = self.state / str(number) if not volume["read_only"] else None
            if cache is not None:
                cache.mkdir(mode=0o700)
            self.exports[name] = Export(volume, directory, cache)
        if self.state:
            (self.state / "recovery.json").write_text(json.dumps({
                name: {**export.volume, "cache": export.cache.name}
                for name, export in self.exports.items() if export.cache is not None
            }, indent=2) + "\n")
        return rclone, filters

    async def __aenter__(self):
        if not self.plans:
            return self
        try:
            rclone, filters = await finish_io(self.prepare)
            for name, export in self.exports.items():
                await export.start(rclone, filters[name])
                self.processes.push_async_callback(export.close)
            # Join every startup even if one fails, without treating errors as
            # concurrently raised exceptions with a different public message.
            startup = [asyncio.create_task(export.wait_ready()) for export in self.exports.values()]
            try:
                await asyncio.gather(*startup)
            finally:
                for task in startup:
                    task.cancel()
                await asyncio.gather(*startup, return_exceptions=True)
            if self.state:
                for ex in self.exports.values():
                    if not ex.volume["read_only"]:
                        self.tokens[secrets.token_hex(24)] = ex
                await finish_io(self.start_flush_listener)
            return self
        except BaseException:
            await self.__aexit__(None, None, None)
            raise

    def start_flush_listener(self):
        volumes = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                path = self.path.removeprefix("/")
                arm, token = path.startswith("arm/"), path.removeprefix("arm/")
                export = volumes.tokens.get(token)
                if export is None:
                    self.send_error(404)
                    return
                try:
                    with volumes.mount_admission:
                        phase = volumes.conditional_mounts.get(token)
                        if arm:
                            if phase != "pending":
                                raise OSError("Mount admission is closed")
                            volumes.conditional_mounts[token] = "armed"
                            export.flushed = False
                        elif phase == "pending":
                            volumes.conditional_mounts[token] = "unused"
                    if not arm and phase not in ("pending", "unused"):
                        export.drain()
                except (OSError, ValueError, KeyError, http.client.HTTPException):
                    self.send_error(503, "Host did not admit the mount" if arm else "Host writeback not confirmed")
                else:
                    self.send_response(204)
                    self.end_headers()

            def log_message(self, *_):
                pass

        server = self.stack.enter_context(http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler))
        self.flush_port = server.server_port
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.stack.callback(thread.join)
        self.stack.callback(server.shutdown)

    async def setup(self, forward_port, steps, private_dir, *, conditional=False):
        if not self.exports:
            return steps
        setup_name = "local-volume-hooks"
        while setup_name in steps:
            setup_name += "-internal"
        helper = private_dir + "/volume.py"
        source = files("oncolab").joinpath("volume_hook.py").read_text()
        create = ("import sys; from pathlib import Path; p=Path(sys.argv[1]); "
                  "p.parent.mkdir(mode=0o700); p.write_text(sys.argv[2])")
        changed = {setup_name: {
            "description": "Preparing local volume mounts…", "needs": [],
            "argv": [SYSTEM_PYTHON, "-I", "-c", create, helper, source],
            "teardown": [SYSTEM_PYTHON, "-I", "-c", "import shutil, sys; shutil.rmtree(sys.argv[1], ignore_errors=True)", private_dir],
        }}
        flush_port = await forward_port(self.flush_port) if self.tokens else 0
        tokens = {export: token for token, export in self.tokens.items()}
        for name, step in steps.items():
            if export := self.exports.get(name):
                port = await forward_port(export.port)
                volume = export.volume
                args = [volume["target"], str(port), "ro" if volume["read_only"] else "rw",
                        str(flush_port), tokens.get(export, "")]
                step = {**step, "needs": [setup_name, *step["needs"]],
                        "local_volume_writeback": not volume["read_only"],
                        "argv": [SYSTEM_PYTHON, "-I", helper, "mount", *args],
                        "teardown": [SYSTEM_PYTHON, "-I", helper, "unmount", *args]}
                if conditional and export in tokens:
                    # No writes are possible until the remote mount hook arms
                    # this export. Untouched exports need no cleanup request.
                    with self.mount_admission:
                        self.conditional_mounts[tokens[export]] = "pending"
                        export.flushed = True
                    step["argv"].append("arm")
            changed[name] = step
        return changed

    def close_mount_admission(self):
        with self.mount_admission:
            for token, phase in self.conditional_mounts.items():
                if phase == "pending":
                    self.conditional_mounts[token] = "unused"

    @property
    def has_unflushed_writes(self):
        return any(not ex.flushed for ex in self.tokens.values())

    @property
    def unconfirmed(self):
        return self.dispatched and self.has_unflushed_writes

    async def __aexit__(self, *exc):
        try:
            try:
                await finish_io(self.stack.close)
            finally:
                await self.processes.aclose()
        finally:
            await finish_io(self.remove_state)

    def remove_state(self):
        if self.temporary:
            shutil.rmtree(self.temporary, ignore_errors=True)
        if self.state:
            if self.unconfirmed:
                write_diagnostic(outcome("Volume writes unconfirmed", f"Kept the local cache at {self.state}.",
                                         color=self.color))
            else:
                shutil.rmtree(self.state, ignore_errors=True)
