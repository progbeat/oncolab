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
from unittest.mock import AsyncMock, Mock, patch

from oncolab.remote import run_teardown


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
                os.waitpid(pid, 0)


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
    "from oncolab import remote; remote.queue_vm_release = lambda **_: None; "
    "raise SystemExit(remote.main())"
)


class RemoteSSH(unittest.TestCase):
    def test_release_worker_starts_python_outside_the_command_workdir(self):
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
import os
from oncolab import remote
spawn = remote.spawn_with_fds
def join(*args, **kwargs):
    pid = spawn(*args, **kwargs)
    assert os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]) == 0
os.chdir(os.environ["TEST_WORKDIR"])
os.environ["PYTHONPATH"] = os.pathsep.join((".", os.environ["TEST_MODULES"]))
remote.spawn_with_fds = join
remote.queue_vm_release()
"""
            subprocess.run([sys.executable, "-c", worker], check=True, timeout=8, env=dict(
                os.environ, TEST_WORKDIR=str(work), TEST_MODULES=str(modules), TBE_RUNTIME_ADDR="fixture",
            ))
            self.assertTrue((root / "released").is_file())
            self.assertFalse((root / "started-in-workdir").exists())

    def test_signal_during_spawn_has_no_orderly_writeback(self):
        from oncolab import remote

        async def check(number):
            state = remote.Lifecycle()
            child = Mock(wait=AsyncMock(return_value=0))

            async def spawn(*_args, **_kwargs):
                state.interrupt(number, None)
                return child

            with patch.object(remote.asyncio, "create_subprocess_exec", side_effect=spawn):
                self.assertEqual(await remote.run_payload(["true"], {}, state), -number)
            self.assertTrue(state.payload_lost)
            child.send_signal.assert_called_once_with(number)

        for number in (signal.SIGINT, signal.SIGTERM):
            with self.subTest(number=number), patch.object(sys.stdin, "isatty", return_value=True):
                asyncio.run(check(number))

    def test_runner_propagates_an_external_hangup(self):
        from oncolab import remote

        async def check():
            state = remote.Lifecycle()
            ready = asyncio.Event()

            async def wait():
                ready.set()
                await asyncio.Future()

            child = Mock(wait=wait)
            with (patch.object(remote.asyncio, "create_subprocess_exec", return_value=child),
                  patch.object(sys.stdin, "isatty", return_value=False)):
                task = asyncio.create_task(remote.run_payload(["true"], {}, state))
                async with asyncio.timeout(2):
                    await ready.wait()
                    state.interrupt(signal.SIGHUP, None)
                    self.assertEqual(await task, -signal.SIGHUP)
            child.send_signal.assert_called_once_with(signal.SIGHUP)
            self.assertTrue(state.payload_lost)

        asyncio.run(check())

    def test_external_payload_stop_does_not_run_teardown(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            plan = teardown_plan(directory, "from pathlib import Path; Path('teardown').touch()")
            script = ("import os, signal, time; from pathlib import Path; "
                      "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                      "Path('pid').write_text(str(os.getpid())); time.sleep(20)")
            runner = "from oncolab import remote; remote.queue_vm_release = lambda: None; raise SystemExit(remote.main())"
            with subprocess.Popen([sys.executable, "-c", runner, "/unused", "0", json.dumps(plan),
                                   sys.executable, "-c", script], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE) as proc:
                try:
                    wait_file(root / "pid")
                    proc.send_signal(signal.SIGTERM)
                    self.assertEqual(proc.wait(timeout=3), 143)
                    self.assertFalse((root / "teardown").exists())
                    self.assertIn(b"writeback was not confirmed", proc.stderr.read1(4096))
                finally:
                    if proc.poll() is None:
                        proc.kill()
                    if (root / "pid").exists():
                        with suppress(ProcessLookupError):
                            os.kill(int((root / "pid").read_text()), signal.SIGKILL)

    def test_interrupted_payload_never_spawns(self):
        from oncolab import remote

        class InterruptedAtRegistration(remote.Lifecycle):
            def __setattr__(self, name, value):
                if name == "payload" and value is not None:
                    self.interrupt(signal.SIGTERM, None)
                super().__setattr__(name, value)

        state = InterruptedAtRegistration()
        with patch.object(remote.asyncio, "create_subprocess_exec") as spawn:
            self.assertEqual(asyncio.run(remote.run_payload(["true"], {}, state)), -signal.SIGTERM)
        spawn.assert_not_called()

    def test_interrupt_queued_before_child_creation_never_spawns(self):
        from oncolab import remote

        async def check():
            state = remote.Lifecycle()
            asyncio.get_running_loop().call_soon(state.interrupt, signal.SIGINT, None)
            with patch.object(remote.asyncio, "create_subprocess_exec") as spawn:
                self.assertEqual(await remote.run_payload(["true"], {}, state), -signal.SIGINT)
            spawn.assert_not_called()

        asyncio.run(check())

    def test_headless_payload_can_signal_its_group_without_cancelling_runner(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            plan = teardown_plan(directory, "from pathlib import Path; Path('teardown').touch()")
            command = ("import os, signal, sys; "
                       "signal.signal(signal.SIGINT, lambda *_: sys.exit(42)); "
                       "os.killpg(os.getpgrp(), signal.SIGINT)")
            result = subprocess.run(
                [sys.executable, "-c", NO_VM_RUNNER, "/unused", "0", json.dumps(plan),
                 sys.executable, "-c", command],
                stdin=subprocess.DEVNULL, capture_output=True, start_new_session=True, timeout=6,
            )
            self.assertEqual(result.returncode, 42, result.stderr)
            self.assertTrue((root / "teardown").exists())

    def test_foreground_payload_can_read_tty_and_signal_its_group(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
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
                wait_file(root / "teardown")
                self.assertEqual(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]), 42)

    def test_tty_bootstrap_preserves_the_payload_environment(self):
        runner = """
import asyncio
from oncolab.remote import Lifecycle, run_payload
environment = {"PATH": "/usr/bin:/bin", "LANG": "C", "PYTHONHOME": "/unused"}
exit(asyncio.run(run_payload(["/usr/bin/env"], environment, Lifecycle())))
"""
        with forked_pty(["-c", runner]) as (pid, fd):
            output = read_pty(fd, b"never", timeout=3)
            self.assertEqual(set(output.decode().splitlines()), {
                "PATH=/usr/bin:/bin", "LANG=C", "PYTHONHOME=/unused",
            })
            self.assertEqual(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]), 0)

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
                        self.assertEqual(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]), 0)
        finally:
            os.close(reader)

    def test_ctrl_c_after_terminal_claim_does_not_raise_in_the_bootstrap(self):
        runner = """
import asyncio
from oncolab import processes
from oncolab.remote import Lifecycle, start_payload
claim = "os.tcsetpgrp(0, os.getpgrp())"
processes.EXEC_IN_GROUP = processes.EXEC_IN_GROUP.replace(
    claim, claim + "; print('tty-claimed', flush=True); signal.pause()")
state = Lifecycle()
state.configure_environment({}, {})
raise SystemExit(asyncio.run(start_payload(state, ["true"], "/usr/bin:/bin", {}, {})))
"""
        with forked_pty(["-c", runner]) as (pid, fd):
            self.assertIn(b"tty-claimed", read_pty(fd, b"tty-claimed"))
            os.write(fd, b"\x03")
            self.assertNotIn(b"KeyboardInterrupt", read_pty(fd, b"never"))
            self.assertEqual(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]), 130)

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
                wait_file(root / "teardown")
                self.assertEqual(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]), 42)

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
                self.assertEqual(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]), 0)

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
def released(**_):
    assert os.tcgetpgrp(0) == os.getpgrp()
remote.queue_vm_release = released
raise SystemExit(remote.main())
"""
            argv = ["-c", runner, "/unused", "0", json.dumps(plan), sys.executable, "-c", job_control]
            with forked_pty(argv) as (pid, fd):
                self.assertIn(b"teardown visible", read_pty(fd, b"teardown visible", timeout=6))
                self.assertEqual(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]), 0)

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
                wait_file(root / "released")
                self.assertEqual(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]), 130)
                self.assertFalse((root / "payload-ran").exists())

    def test_serial_native_pty_ctrl_c_keeps_orderly_teardown_running(self):
        with tempfile.TemporaryDirectory() as directory:
            hook = """
import signal
import subprocess
import time
from pathlib import Path
assert subprocess.call(["bash", "-c", 'trap "exit 42" INT; kill -INT $$; exit 0']) == 42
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
                Path(directory, "continue").touch()
                self.assertIn(b"teardown finished", read_pty(fd, b"teardown finished", timeout=8))
                self.assertEqual(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]), 0)

    def test_serial_teardown_log_does_not_depend_on_spool_writes(self):
        with tempfile.TemporaryDirectory() as directory:
            hook = (
                "import os, resource; from pathlib import Path; "
                "resource.setrlimit(resource.RLIMIT_FSIZE, (0, 0)); "
                "os.write(2, b'x' * 131072 + b'teardown log'); Path('finished').touch()"
            )
            plan = teardown_plan(directory, hook)
            runner = subprocess.run([sys.executable, "-m", "oncolab.remote", "/unused",
                                     "0", json.dumps(plan), "true"], capture_output=True, timeout=8)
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

    def test_serial_teardown_finishes_when_optional_stderr_is_not_read(self):
        with tempfile.TemporaryDirectory() as directory:
            hook = (
                "import os; from pathlib import Path; "
                "os.write(2, b'x' * (8 * 1024 * 1024)); Path('finished').touch()"
            )
            plan = teardown_plan(directory, hook)
            runner = subprocess.Popen([sys.executable, "-m", "oncolab.remote", "/unused",
                                       "0", json.dumps(plan), "true"], stderr=subprocess.PIPE)
            try:
                wait_file(Path(directory, "finished"))
                self.assertEqual(runner.wait(timeout=8), 0)
            finally:
                if runner.poll() is None:
                    runner.kill()
                runner.communicate(timeout=8)
