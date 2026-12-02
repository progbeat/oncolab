import asyncio
import errno
import json
import os
import pty
import select
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import contextmanager, suppress
from pathlib import Path

from oncolab.remote import run_teardown

from process_fixture import run_command, running_process, wait_pty_exit


@contextmanager
def forked_pty(args, *, inherit=None):
    pid, fd = pty.fork()
    if not pid:
        if inherit is not None:
            os.set_inheritable(inherit.fileno(), True)
        os.execv(sys.executable, [sys.executable, *args])
    try:
        yield pid, fd
    finally:
        os.close(fd)
        with suppress(ChildProcessError, ProcessLookupError):
            # WNOHANG also prevents signalling a PID the test already reaped.
            if not os.waitpid(pid, os.WNOHANG)[0]:
                os.kill(pid, signal.SIGKILL)
                asyncio.run(wait_pty_exit(pid))


def read_pty(fd, marker, timeout=3):
    output = bytearray()
    deadline = time.monotonic() + timeout
    while marker not in output and time.monotonic() < deadline:
        if select.select([fd], [], [], .1)[0]:
            try:
                chunk = os.read(fd, 65536)
            except OSError as exc:
                if exc.errno != errno.EIO:
                    raise
                break
            if not chunk:
                break
            output.extend(chunk)
    return output


def teardown_plan(directory, hook):
    return {"mounts": {}, "workdir": directory, "entrypoint": [], "setup": {
        "job": {"description": "fixture", "needs": [], "argv": ["true"],
                "teardown": [sys.executable, "-c", hook]},
    }}


def wait_file(path):
    deadline = time.monotonic() + 8
    while not path.exists() and time.monotonic() < deadline:
        time.sleep(.02)
    if not path.exists():
        raise AssertionError(f"{path.name} did not appear")



NO_VM_RUNNER = (
    "from unittest.mock import AsyncMock; from oncolab import remote; remote.queue_vm_release = AsyncMock(); "
    "raise SystemExit(remote.main())"
)


class RemoteSSH(unittest.IsolatedAsyncioTestCase):
    async def test_failed_command_releases_output_inherited_by_background_children(self):
        script = "sleep 15 & echo failed >&2; exit 7"
        for path in ("setup", "payload"):
            with self.subTest(path=path):
                code = """
import asyncio, os, sys
from oncolab.processes import command_result
from oncolab.remote import run_payload
argv = ["sh", "-c", sys.argv[2]]
if sys.argv[1] == "setup":
    result = asyncio.run(command_result(argv))
    sys.stderr.buffer.write(result.stderr)
    sys.exit(result.returncode)
sys.exit(asyncio.run(run_payload(argv, os.environ)))
"""
                result = await run_command([sys.executable, "-c", code, path, script],
                                        timeout=2)
                self.assertEqual((result.returncode, result.stderr), (7, b"failed\n"))

    async def test_release_worker_starts_python_outside_the_command_workdir(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            work = root / "work"
            modules = root / "modules"
            work.mkdir()
            (modules / "google" / "colab").mkdir(parents=True)
            (modules / "google" / "__init__.py").touch()
            (modules / "google" / "colab" / "__init__.py").touch()
            (work / "sitecustomize.py").write_text(
                f"from pathlib import Path; Path({str(root / 'started-in-workdir')!r}).touch()")
            (modules / "google" / "colab" / "runtime.py").write_text(
                f"from pathlib import Path\ndef unassign(): Path({str(root / 'released')!r}).touch()")
            worker = """
import asyncio, os
from oncolab import remote
os.chdir(os.environ["TEST_WORKDIR"])
os.environ["PYTHONPATH"] = os.pathsep.join((".", os.environ["TEST_MODULES"]))
asyncio.run(remote.queue_vm_release(grace=0))
"""
            env = dict(os.environ, TEST_WORKDIR=str(work), TEST_MODULES=str(modules), TBE_RUNTIME_ADDR="fixture")
            await run_command([sys.executable, "-c", worker], check=True, timeout=8, env=env)
            wait_file(root / "released")
            self.assertFalse((root / "started-in-workdir").exists())
            (modules / "google" / "colab" / "runtime.py").write_text("raise ImportError('missing runtime')")
            failed = await run_command([sys.executable, "-c", worker], timeout=8, env=env)
            self.assertNotEqual(failed.returncode, 0)

    async def test_external_payload_stop_does_not_run_teardown(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            plan = teardown_plan(directory, "from pathlib import Path; Path('teardown').touch()")
            script = ("import os, signal, time; from pathlib import Path; "
                      "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                      "Path('pid').write_text(str(os.getpid())); time.sleep(20)")
            runner = "from oncolab import remote; remote.queue_vm_release = lambda: None; raise SystemExit(remote.main())"
            async with running_process([sys.executable, "-c", runner, "/unused", "0", json.dumps(plan),
                                   sys.executable, "-c", script], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE) as proc:
                try:
                    await asyncio.to_thread(wait_file, root / "pid")
                    proc.send_signal(signal.SIGTERM)
                    self.assertEqual(await asyncio.wait_for(proc.wait(), 3), 143)
                    self.assertFalse((root / "teardown").exists())
                    self.assertNotIn(b"Traceback", await proc.stderr.read())
                finally:
                    if (root / "pid").exists():
                        with suppress(ProcessLookupError):
                            os.kill(int((root / "pid").read_text()), signal.SIGKILL)

    async def test_headless_payload_can_signal_its_group_without_cancelling_runner(self):
        with tempfile.TemporaryDirectory() as directory:
            plan = teardown_plan(directory, "from pathlib import Path; Path('teardown').touch()")
            command = ("import os, signal, sys; "
                       "signal.signal(signal.SIGINT, lambda *_: sys.exit(42)); "
                       "os.killpg(os.getpgrp(), signal.SIGINT)")
            result = await run_command(
                [sys.executable, "-c", NO_VM_RUNNER, "/unused", "0", json.dumps(plan),
                 sys.executable, "-c", command],
                stdin=subprocess.DEVNULL, start_new_session=True, timeout=6,
            )
            self.assertEqual(result.returncode, 42, result.stderr)
            self.assertFalse(Path(directory, "teardown").exists())

    def test_foreground_payload_can_read_tty_and_signal_its_group(self):
        with tempfile.TemporaryDirectory() as directory:
            plan = teardown_plan(directory, "from pathlib import Path; Path('teardown').touch()")
            command = """
trap '' TTIN
status=0
read -r line || status=$?
touch read-attempted
test "$status" = 0 && test "$line" = fixture || exit 43
trap "exit 42" TERM
kill -TERM 0
exit 99
"""
            # Force the child to try reading before the parent resumes from spawn.
            runner = """
import asyncio
from pathlib import Path
spawn = asyncio.create_subprocess_exec
async def delayed_spawn(*args, **kwargs):
    child = await spawn(*args, **kwargs)
    if kwargs.get("pass_fds") or "read-attempted" in args[-1]:
        async with asyncio.timeout(3):
            while not Path("read-attempted").exists():
                await asyncio.sleep(.01)
    return child
asyncio.create_subprocess_exec = delayed_spawn
""" + NO_VM_RUNNER
            argv = ["-c", runner, "/unused", "0", json.dumps(plan), "sh", "-ec", command]
            with forked_pty(argv) as (pid, fd):
                os.write(fd, b"fixture\n")
                self.assertEqual(asyncio.run(wait_pty_exit(pid)), 42)

    def test_tty_bootstrap_preserves_the_payload_environment(self):
        runner = """
import asyncio
from oncolab.remote import run_payload
environment = {"PATH": "/usr/bin:/bin", "LANG": "C", "PYTHONHOME": "/unused"}
exit(asyncio.run(run_payload(["/usr/bin/env"], environment)))
"""
        with forked_pty(["-c", runner]) as (pid, fd):
            output = read_pty(fd, b"never", timeout=3)
            self.assertEqual(set(output.decode().splitlines()), {
                "PATH=/usr/bin:/bin", "LANG=C", "PYTHONHOME=/unused",
            })
            self.assertEqual(asyncio.run(wait_pty_exit(pid)), 0)

    def test_tty_exec_error_does_not_wait_for_blocked_stderr(self):
        runner = """
import asyncio, os, sys
from oncolab.remote import Lifecycle, start_payload
with os.fdopen(int(sys.argv[1]), "wb") as pipe:
    os.dup2(pipe.fileno(), 2)
state = Lifecycle()
state.configure_environment({}, {})
status = asyncio.run(start_payload(state, [sys.argv[2]], "/usr/bin:/bin", {}, {}))
print(f"payload-start-status={status}", flush=True)
"""
        reader, writer = os.pipe()
        try:
            with os.fdopen(writer, "wb", buffering=0) as pipe:
                os.set_blocking(writer, False)
                with suppress(BlockingIOError):
                    while True:
                        os.write(writer, bytes(4096))
                os.set_blocking(writer, True)
                for executable, status in (("not-an-oncolab-fixture-command", 127), ("", 126)):
                    with self.subTest(executable=executable), forked_pty(
                        ["-c", runner, str(writer), executable], inherit=pipe,
                    ) as (pid, fd):
                        marker = f"payload-start-status={status}".encode()
                        self.assertIn(marker, read_pty(fd, marker))
                        self.assertEqual(asyncio.run(wait_pty_exit(pid)), 0)
        finally:
            os.close(reader)

    def test_native_quit_goes_to_the_payload_and_keeps_teardown(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            plan = teardown_plan(directory, "from pathlib import Path; Path('teardown').touch()")
            command = ("import signal, sys; from pathlib import Path; "
                       "signal.signal(signal.SIGQUIT, lambda *_: sys.exit(42)); "
                       "Path('ready').touch(); signal.pause()")
            argv = ["-m", "oncolab.remote", "/unused", "0", json.dumps(plan), sys.executable, "-c", command]
            with forked_pty(argv) as (pid, fd):
                wait_file(root / "ready")
                os.write(fd, b"\x1c")
                self.assertEqual(asyncio.run(wait_pty_exit(pid)), 42)

    def test_teardown_does_not_inherit_the_payload_controlling_terminal(self):
        with tempfile.TemporaryDirectory() as directory:
            hook = """
import os
try:
    tty = os.open("/dev/tty", os.O_RDONLY)
except OSError:
    print("teardown has no controlling terminal", flush=True)
else:
    os.read(tty, 1)
"""
            argv = ["-c", NO_VM_RUNNER, "/unused", "0", json.dumps(teardown_plan(directory, hook)), "true"]
            with forked_pty(argv) as (pid, fd):
                marker = b"teardown has no controlling terminal"
                self.assertIn(marker, read_pty(fd, marker, timeout=3))
                self.assertEqual(asyncio.run(wait_pty_exit(pid)), 0)

    def test_native_payload_returns_the_foreground_group_before_teardown(self):
        with tempfile.TemporaryDirectory() as directory:
            plan = teardown_plan(directory, "print('teardown visible', flush=True)")
            job_control = """
import os, signal, termios
from pathlib import Path
signal.signal(signal.SIGTTOU, signal.SIG_IGN)
os.tcsetpgrp(0, os.getpgrp())
settings = termios.tcgetattr(0)
settings[3] |= termios.TOSTOP
termios.tcsetattr(0, termios.TCSANOW, settings)
Path("claimed-tty").touch()
while not Path("spawn-observed").exists():
    os.sched_yield()
"""
            runner = """
import asyncio, os
from pathlib import Path
from oncolab import remote
spawn = asyncio.create_subprocess_exec
async def spawn_after_claim(*args, **kwargs):
    process = await spawn(*args, **kwargs)
    if kwargs.get("pass_fds") or "claimed-tty" in args[-1]:
        async with asyncio.timeout(3):
            while not Path("claimed-tty").exists():
                await asyncio.sleep(.01)
        Path("spawn-observed").touch()
    return process
asyncio.create_subprocess_exec = spawn_after_claim
async def released(**_):
    assert os.tcgetpgrp(0) == os.getpgrp()
remote.queue_vm_release = released
raise SystemExit(remote.main())
"""
            argv = ["-c", runner, "/unused", "0", json.dumps(plan), sys.executable, "-c", job_control]
            with forked_pty(argv) as (pid, fd):
                self.assertIn(b"teardown visible", read_pty(fd, b"teardown visible", timeout=6))
                self.assertEqual(asyncio.run(wait_pty_exit(pid)), 0)

    def test_native_setup_ctrl_c_does_not_wait_for_teardown(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            plan = teardown_plan(directory, "import time; time.sleep(120)")
            plan["setup"]["job"]["argv"] = ["sh", "-c", "touch setup-started; sleep 120"]
            runner = (
                "from pathlib import Path; from oncolab import remote; "
                "remote.queue_vm_release = lambda: Path('released').touch(); "
                "raise SystemExit(remote.main())"
            )
            argv = ["-c", runner, "/unused", "0", json.dumps(plan), "sh", "-c", "touch payload-ran"]
            with forked_pty(argv) as (pid, fd):
                wait_file(root / "setup-started")
                os.write(fd, b"\x03")
                self.assertEqual(asyncio.run(wait_pty_exit(pid)), 130)
                self.assertFalse((root / "payload-ran").exists())

    def test_ctrl_c_during_teardown_stops_the_session(self):
        with tempfile.TemporaryDirectory() as directory:
            hook = """
import asyncio, signal, time
from pathlib import Path
async def signal_status():
    child = await asyncio.create_subprocess_exec("bash", "-c", 'trap "exit 42" INT; kill -INT $$; exit 0')
    return await child.wait()
assert asyncio.run(signal_status()) == 42
signal.signal(signal.SIGINT, signal.SIG_DFL)
Path("started").touch()
while not Path("continue").exists():
    time.sleep(.025)
print("teardown finished", flush=True)
"""
            argv = ["-m", "oncolab.remote", "/unused", "0", json.dumps(teardown_plan(directory, hook)), "true"]
            with forked_pty(argv) as (pid, fd):
                wait_file(Path(directory, "started"))
                os.write(fd, b"\x03")
                self.assertEqual(asyncio.run(wait_pty_exit(pid)), 130)

    async def test_serial_teardown_log_does_not_depend_on_spool_writes(self):
        with tempfile.TemporaryDirectory() as directory:
            hook = (
                "import os, resource; from pathlib import Path; "
                "resource.setrlimit(resource.RLIMIT_FSIZE, (0, 0)); "
                "os.write(2, b'x' * 131072 + b'teardown log'); Path('finished').touch()"
            )
            plan = teardown_plan(directory, hook)
            runner = await run_command([sys.executable, "-c", NO_VM_RUNNER, "/unused",
                                     "0", json.dumps(plan), "true"], timeout=8)
            self.assertEqual(runner.returncode, 0, runner.stderr)
            self.assertTrue(Path(directory, "finished").exists())
            self.assertEqual(runner.stderr, b"x" * 131072 + b"teardown log")

    def test_teardown_drains_after_the_shared_spool_limit(self):
        hook = [sys.executable, "-c", "import os; os.write(2, b'x' * (6 * 1024 * 1024))"]
        with tempfile.TemporaryFile() as spool:
            self.assertTrue(asyncio.run(run_teardown(hook, os.environ, spool=spool)))
            self.assertTrue(asyncio.run(run_teardown(hook, os.environ, spool=spool)))
            self.assertEqual(spool.tell(), 4 * 1024 * 1024)

    def test_teardown_continues_when_the_spool_rejects_writes(self):
        hook = [sys.executable, "-c", "import os; os.write(2, b'x' * 131072)"]
        with open(os.devnull, "rb") as unwritable:
            self.assertTrue(asyncio.run(run_teardown(hook, os.environ, spool=unwritable)))

    async def test_serial_teardown_finishes_when_optional_stderr_is_not_read(self):
        with tempfile.TemporaryDirectory() as directory:
            hook = (
                "import os; from pathlib import Path; "
                "os.write(2, b'x' * (8 * 1024 * 1024)); Path('finished').touch()"
            )
            plan = teardown_plan(directory, hook)
            reader, writer = os.pipe()
            with os.fdopen(reader, "rb"), os.fdopen(writer, "wb") as sink:
                async with running_process([sys.executable, "-c", NO_VM_RUNNER, "/unused",
                                            "0", json.dumps(plan), "true"], stderr=sink) as runner:
                    await asyncio.to_thread(wait_file, Path(directory, "finished"))
                    self.assertEqual(await asyncio.wait_for(runner.wait(), 8), 0)
