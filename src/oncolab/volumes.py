"""Serve local directories and compile them into ordinary remote setup jobs."""
import http.client
import http.server
import json
import os
import re
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import time
from contextlib import ExitStack
from importlib.resources import files
from pathlib import Path
from tempfile import TemporaryDirectory, mkdtemp
from threading import Lock, Thread

from .allocation import write_diagnostic
from .diagnostics import outcome


# EOF on this pipe closes the export even if oncolab is killed without cleanup.
SUPERVISE = """import select, subprocess, sys
with subprocess.Popen(sys.argv[1:], stdin=subprocess.DEVNULL) as child:
    while child.poll() is None:
        if select.select([sys.stdin], [], [], .2)[0]:
            child.terminate()
            try:
                child.wait(timeout=4)
            except subprocess.TimeoutExpired:
                child.kill()
            break
sys.exit(child.returncode)
"""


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


class Export:
    def __init__(self, rclone, volume, temporary, cache):
        self.volume = volume
        self.rc_path = temporary / "rc.sock"
        self.cache = cache
        self.flushed = False
        self.lock = Lock()
        options = ["--read-only"] if volume["read_only"] else [
            "--cache-dir", str(cache), "--vfs-cache-mode", "full",
            "--rc", "--rc-no-auth", "--rc-addr", "unix://" + str(self.rc_path),
        ]
        log = temporary / "server.log"
        with log.open("wb") as output:
            self.process = subprocess.Popen(
                [sys.executable, "-c", SUPERVISE, rclone, "serve", "nfs",
                 "--config", os.devnull, "--addr", "127.0.0.1:0", *options, volume["source"]],
                stdin=subprocess.PIPE, stdout=output, stderr=subprocess.STDOUT,
                # Keep the host cache alive while the foreground command handles Ctrl+C.
                start_new_session=True,
                env={key: value for key, value in os.environ.items() if not key.startswith("RCLONE_")},
            )
        self.log = log

    def wait_ready(self):
        deadline = time.monotonic() + 8
        while self.process.poll() is None and time.monotonic() < deadline:
            if match := re.search(r"NFS Server running at 127\.0\.0\.1:(\d+)",
                                  self.log.read_text(errors="replace")):
                if self.volume["read_only"] or self.rc_path.exists():
                    self.port = int(match[1])
                    return
            time.sleep(.05)
        raise OSError("Could not start the local rclone NFS server. Check rclone serve nfs support.")

    def rc(self, method, payload=None):
        client = UnixHTTP(self.rc_path)
        try:
            client.request("POST", "/" + method, json.dumps(payload or {}),
                           {"Content-Type": "application/json"})
            response = client.getresponse()
            if response.status != 200:
                raise OSError(f"rclone {method} returned HTTP {response.status}")
            return json.load(response)
        finally:
            client.close()

    def drain(self):
        with self.lock:
            if self.flushed:
                return
            deadline = time.monotonic() + 110
            accelerated = set()
            while time.monotonic() < deadline:
                queue = self.rc("vfs/queue").get("queue") or []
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
                disk = self.rc("vfs/stats")["diskCache"]
                if not queue and not any(disk[k] for k in
                                         ("uploadsQueued", "uploadsInProgress", "erroredFiles", "outOfSpace")):
                    self.flushed = True
                    return
                time.sleep(.2)
            raise TimeoutError("rclone did not confirm writeback to the source directory")

    def close(self):
        self.process.stdin.close()
        try:
            self.process.wait(timeout=6)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(self.process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            self.process.wait()


def reverse_port(ssh, target, port):
    result = subprocess.run(
        [*ssh, "-o", "ProxyCommand=false", "-O", "forward",
         "-R", f"127.0.0.1:0:127.0.0.1:{port}", target],
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=10,
    )
    value = result.stdout.strip()
    if result.returncode or not value.isascii() or not value.isdecimal() or not 1 <= int(value) <= 65535:
        raise OSError("SSH could not establish a reverse port for a local volume.")
    return int(value)


class LocalVolumes:
    def __init__(self, plans, color):
        self.plans = plans
        self.color = color
        self.exports = {}
        self.tokens = {}
        self.dispatched = False
        self.state = None
        self.stack = ExitStack()

    def __enter__(self):
        if not self.plans:
            return self
        rclone = shutil.which("rclone")
        if not rclone:
            raise OSError("Local volumes require rclone on this computer. Install rclone and try again.")
        try:
            tmp = Path(self.stack.enter_context(TemporaryDirectory(prefix="oc-vol-", dir="/tmp")))
            if any(not volume["read_only"] for volume in self.plans.values()):
                root = Path(os.environ.get("XDG_STATE_HOME") or Path.home() / ".local/state") / "oncolab/volumes"
                root.mkdir(parents=True, exist_ok=True)
                self.state = Path(mkdtemp(prefix="session-", dir=root))
            for number, (name, volume) in enumerate(self.plans.items()):
                directory = tmp / str(number)
                directory.mkdir()
                cache = self.state / str(number) if not volume["read_only"] else None
                if cache is not None:
                    cache.mkdir(mode=0o700)
                export = self.exports[name] = Export(rclone, volume, directory, cache)
                self.stack.callback(export.close)
            if self.state:
                (self.state / "recovery.json").write_text(json.dumps({
                    name: {**export.volume, "cache": export.cache.name}
                    for name, export in self.exports.items() if export.cache is not None
                }, indent=2) + "\n")
            for export in self.exports.values():
                export.wait_ready()
            if self.state:
                for ex in self.exports.values():
                    if not ex.volume["read_only"]:
                        self.tokens[secrets.token_hex(24)] = ex
                self.start_flush_listener()
            return self
        except BaseException:
            self.__exit__(None, None, None)
            raise

    def start_flush_listener(self):
        tokens = self.tokens

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                export = tokens.get(self.path.removeprefix("/"))
                if export is None:
                    self.send_error(404)
                    return
                try:
                    export.drain()
                except (OSError, ValueError, KeyError, http.client.HTTPException):
                    self.send_error(503, "Host writeback not confirmed")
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

    def setup(self, ssh, target, steps, private_dir):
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
            "argv": ["python3", "-c", create, helper, source],
            "teardown": ["python3", "-c", "import shutil, sys; shutil.rmtree(sys.argv[1], ignore_errors=True)", private_dir],
        }}
        flush_port = reverse_port(ssh, target, self.flush_port) if self.tokens else 0
        tokens = {export: token for token, export in self.tokens.items()}
        for name, step in steps.items():
            if export := self.exports.get(name):
                port = reverse_port(ssh, target, export.port)
                volume = export.volume
                args = [volume["target"], str(port), "ro" if volume["read_only"] else "rw",
                        str(flush_port), tokens.get(export, "")]
                step = {**step, "needs": [setup_name, *step["needs"]],
                        "argv": ["python3", helper, "mount", *args],
                        "teardown": ["python3", helper, "unmount", *args]}
            changed[name] = step
        return changed

    def __exit__(self, *exc):
        try:
            self.stack.close()
        finally:
            if self.state:
                if self.dispatched and any(not ex.flushed for ex in self.tokens.values()):
                    write_diagnostic(outcome("Volume writes unconfirmed", f"Kept the local cache at {self.state}.",
                                             color=self.color))
                else:
                    shutil.rmtree(self.state, ignore_errors=True)
