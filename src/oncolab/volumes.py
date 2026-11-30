"""Serve local directories and compile them into ordinary remote setup jobs."""
import http.client
import http.server
import json
import os
import re
import secrets
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import time
import unicodedata
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from importlib.resources import files
from math import isfinite
from pathlib import Path
from tempfile import mkdtemp
from threading import Event, Lock, Thread

from .allocation import write_diagnostic
from .config import directory_span
from .diagnostics import outcome
from .volume_hook import HOST_WRITEBACK_TIMEOUT, KERNEL_TEARDOWN_TIMEOUT


# Internal hooks run on the Colab VM, independently of the user's PATH.
SYSTEM_PYTHON = "/usr/bin/python3"
RECOVERY_SECONDS = 600
# Keep exporters alive until the independently timed mux close has run.
EXPORT_GRACE_SECONDS = 30
CLOSE_TRANSPORT = """import json, os, subprocess, sys, time
deadline = time.monotonic() + int(sys.argv[1])
forwards = json.loads(sys.argv[2])
target, mux = sys.argv[3], sys.argv[4:]
def control(*args):
    try:
        return subprocess.run(mux + list(args) + [target], stdin=subprocess.DEVNULL,
                              timeout=5).returncode == 0
    except (OSError, subprocess.SubprocessError):
        return False
while time.monotonic() < deadline:
    for pid, bindings in forwards[:]:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            if not any(control("cancel", "-R", binding) for binding in bindings):
                control("exit")
                sys.exit(1)
            forwards.remove([pid, bindings])
    if not forwards:
        break
    time.sleep(1)
control("exit")
"""

# A closed owner pipe ends the export, unless an orderly exit granted it a
# short recovery lease alongside the matching SSH control connection.
SUPERVISE = """import select, subprocess, sys
with subprocess.Popen(sys.argv[1:], stdin=subprocess.DEVNULL) as child:
    while child.poll() is None:
        if select.select([sys.stdin], [], [], .2)[0]:
            lease = sys.stdin.buffer.readline().strip()
            if lease.isdigit():
                try:
                    child.wait(timeout=int(lease))
                except subprocess.TimeoutExpired:
                    pass
            if child.poll() is None:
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
    def __init__(self, rclone, volume, temporary, cache, filter_args):
        self.volume = volume
        self.rc_path = temporary / "rc.sock"
        self.cache = cache
        self.flushed = False
        self.leased = False
        self.lock = Lock()
        options = ["--cache-dir", str(cache)] if cache is not None else []
        with (temporary / "server.log").open("wb") as output:
            self.process = subprocess.Popen(
                [sys.executable, "-c", SUPERVISE, rclone, "rcd", "--config", os.devnull,
                 "--rc-no-auth", "--rc-addr", "unix://" + str(self.rc_path), *options, *filter_args],
                stdin=subprocess.PIPE, stdout=output, stderr=subprocess.STDOUT,
                # Keep the host cache alive while the foreground command handles Ctrl+C.
                start_new_session=True,
                env={key: value for key, value in os.environ.items() if not key.startswith("RCLONE_")},
            )

    def wait_ready(self):
        params = {"type": "nfs", "fs": self.volume["source"], "addr": "127.0.0.1:0"}
        if self.cache is None:
            params["read_only"] = True
        else:
            params["vfs_cache_mode"] = "full"
        deadline = time.monotonic() + 8
        problem = "RC socket did not become available"
        while self.process.poll() is None and time.monotonic() < deadline:
            try:
                server = self.rc("serve/start", params)
            except (FileNotFoundError, ConnectionRefusedError):
                time.sleep(.05)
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

    def lease(self):
        if self.process.poll() is not None:
            raise OSError("The local volume server has already stopped.")
        self.process.stdin.write(f"{RECOVERY_SECONDS + EXPORT_GRACE_SECONDS}\n".encode())
        self.process.stdin.flush()
        self.leased = True

    def close(self):
        self.process.stdin.close()
        if self.leased:
            return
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
        self.mount_admission = Lock()
        self.conditional_mounts = {}
        self.dispatched = False
        self.state = None
        self.temporary = None
        self.pending_transport = None
        self.vm_released = False
        self.kept_transport = None
        self.forwarded_flush_port = None
        self.cleanup_notice_token = secrets.token_urlsafe(24)
        self.gate_handles_cleanup = Event()
        self.abandoned_cleanup = Event()
        self.forwarded_exports = {}
        self.recovery_command = None
        self.stack = ExitStack()

    def __enter__(self):
        if not self.plans:
            return self
        rclone = shutil.which("rclone")
        if not rclone:
            raise OSError("Local volumes require rclone on this computer. Install rclone and try again.")
        try:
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
                export = self.exports[name] = Export(rclone, volume, directory, cache, filters[name])
                self.stack.callback(export.close)
            if self.state:
                (self.state / "recovery.json").write_text(json.dumps({
                    name: {**export.volume, "cache": export.cache.name}
                    for name, export in self.exports.items() if export.cache is not None
                }, indent=2) + "\n")
            # serve/start waits for readiness; overlap independent exports.
            with ThreadPoolExecutor(max_workers=min(8, len(self.exports))) as pool:
                try:
                    list(pool.map(Export.wait_ready, self.exports.values()))
                except BaseException:
                    self.stack.close()  # Close RC servers before joining their waiters.
                    raise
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
        volumes = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                path = self.path.removeprefix("/")
                action, _, notice_token = path.partition("/")
                if action in {"gate-ready", "gate-abandoned"}:
                    if not secrets.compare_digest(notice_token.encode(), volumes.cleanup_notice_token.encode()):
                        self.send_error(404)
                        return
                    (volumes.abandoned_cleanup if action == "gate-abandoned" else volumes.gate_handles_cleanup).set()
                    self.send_response(204)
                    self.end_headers()
                    return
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

    def setup(self, ssh, target, steps, private_dir, *, conditional=False):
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
        flush_port = reverse_port(ssh, target, self.flush_port) if self.tokens else 0
        self.forwarded_flush_port = flush_port or None
        tokens = {export: token for token, export in self.tokens.items()}
        self.forwarded_exports = {}
        for name, step in steps.items():
            if export := self.exports.get(name):
                port = reverse_port(ssh, target, export.port)
                self.forwarded_exports[name] = port
                volume = export.volume
                args = [volume["target"], str(port), "ro" if volume["read_only"] else "rw",
                        str(flush_port), tokens.get(export, "")]
                step = {**step, "needs": [setup_name, *step["needs"]],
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
    def teardown_budget(self):
        # The owner tears down mounts serially. Include exports that might
        # still be mounting when cancellation arrives.
        return sum(KERNEL_TEARDOWN_TIMEOUT if export.volume["read_only"]
                   else 2 * KERNEL_TEARDOWN_TIMEOUT + HOST_WRITEBACK_TIMEOUT
                   for export in self.exports.values())

    @property
    def has_unflushed_writes(self):
        return any(not ex.flushed for ex in self.tokens.values())

    @property
    def unconfirmed(self):
        return self.dispatched and self.has_unflushed_writes

    @contextmanager
    def transport_directory(self):
        directory = Path(mkdtemp(prefix="oc-", dir="/tmp"))
        try:
            yield str(directory)
        finally:
            if self.pending_transport is None and directory != self.kept_transport:
                shutil.rmtree(directory, ignore_errors=True)

    def defer_transport(self, ssh, target, directory, close):
        if not self.unconfirmed:
            return False
        # Keep the mux path and the host exports until the launcher checks
        # whether this VM was released. Do not publish a recovery lease yet.
        self.pending_transport = (ssh, target, directory, close)
        return True

    def _finish_transport(self):
        if self.pending_transport is None:
            return
        ssh, target, directory, close = self.pending_transport
        self.pending_transport = None
        try:
            if not self.vm_released:
                self.keep_transport(ssh, target, directory)
        finally:
            if self.kept_transport != Path(directory):
                try:
                    close(released=self.vm_released)
                finally:
                    shutil.rmtree(directory, ignore_errors=True)

    def keep_transport(self, ssh, target, directory):
        if not self.unconfirmed:
            return False
        mux = [*ssh, "-o", "ProxyCommand=false", "-O"]
        quiet = {"stdin": subprocess.DEVNULL, "stdout": subprocess.DEVNULL, "stderr": subprocess.DEVNULL}

        def cancel_bindings(remote, local):
            # Some OpenSSH builds retain the requested port (zero) in the
            # mux table; others match the allocated port on cancellation.
            return [f"127.0.0.1:{port}:127.0.0.1:{local}" for port in (0, remote)]

        def cancel(remote, local):
            return any(subprocess.run([*mux, "cancel", "-R", binding, target], timeout=4, **quiet).returncode == 0
                       for binding in cancel_bindings(remote, local))

        leased = {}
        try:
            if subprocess.run([*mux, "check", target], timeout=2, **quiet).returncode:
                return False
            if self.forwarded_flush_port and not cancel(self.forwarded_flush_port, self.flush_port):
                return False  # The in-process flush listener does not outlive oncolab.
            for name, export in self.exports.items():
                try:
                    export.lease()
                except OSError:
                    if not cancel(self.forwarded_exports[name], export.port):
                        return False
                else:
                    leased[name] = export
            if not any(not ex.flushed and ex.cache is not None for ex in leased.values()):
                return False

            # A new recovery shell can reset the mux idle timer. Close it at
            # the original deadline; cancel individual ports if an exporter dies.
            bindings = [[ex.process.pid, cancel_bindings(self.forwarded_exports[name], ex.port)]
                        for name, ex in leased.items()]
            control = Path(directory) / "ssh"
            command = shlex.join(["ssh", "-F", os.devnull, "-S", str(control),
                                  "-o", "ProxyCommand=false", "root@colab-runtime"])
            (self.state / "transport.json").write_text(json.dumps({
                "ssh": command, "recovery_seconds": RECOVERY_SECONDS,
                "rclone_sockets": {name: str(ex.rc_path) for name, ex in leased.items() if ex.cache is not None},
            }, indent=2) + "\n")
            subprocess.Popen([sys.executable, "-c", CLOSE_TRANSPORT, str(RECOVERY_SECONDS),
                              json.dumps(bindings), target, *mux], start_new_session=True, **quiet)
        except (OSError, subprocess.SubprocessError):
            return False
        self.kept_transport = Path(directory)
        self.recovery_command = command
        return True

    def __exit__(self, *exc):
        try:
            self._finish_transport()
        finally:
            self._close_exports()

    def _close_exports(self):
        try:
            if self.recovery_command is not None:
                write_diagnostic(outcome("Volume recovery available",
                                         f"Connection retained for up to {RECOVERY_SECONDS // 60} minutes. "
                                         f"Reconnect with: {self.recovery_command}", color=self.color))
            else:
                for export in self.exports.values():
                    export.leased = False
                if self.state:
                    (self.state / "transport.json").unlink(missing_ok=True)
        finally:
            try:
                self.stack.close()
            finally:
                if self.temporary and self.kept_transport is None:
                    shutil.rmtree(self.temporary, ignore_errors=True)
                if self.state:
                    if self.unconfirmed:
                        write_diagnostic(outcome("Volume writes unconfirmed", f"Kept the local cache at {self.state}.",
                                                 color=self.color))
                    else:
                        shutil.rmtree(self.state, ignore_errors=True)
