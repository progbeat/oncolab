import asyncio
import errno
import inspect
import io
import json
import os
import pty
from pathlib import Path
import select
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import AsyncMock, Mock, patch

from oncolab import ssh_pipeline
from oncolab.cli import call_command_ssh, embedded_gate
from oncolab.duration import format_duration
from oncolab.progress import SetupTimeline, completed_rows, completed_steps, display_label, progress, progress_async, setup_summary_socket
from oncolab.remote import run_teardown
from oncolab.ssh_pipeline import SETUP_LISTENING, packet


DRIVE_FIXTURE = '''
import sys
from pathlib import Path
from oncolab import remote

root = Path(sys.argv[1]).parent
class FakeDrive(remote.DriveMounts):
    async def start(self):
        assert self.config.read_bytes() == b"private configuration"
        assert self.config.stat().st_mode & 0o077 == 0
        (root / "mount-started").touch()

    async def attach(self, mount):
        pass

    async def close(self, *args, **kwargs):
        (root / "owner-cleaned").touch()
        return True

real = remote.command_result

async def run(argv, env=None, *args, **kwargs):
    if len(argv) > 2 and argv[-1] in (remote.FUSE, remote.RCLONE):
        assert env["SETUP_VALUE"] == "early"
        (root / "prerequisites").touch()
        return None
    result = await real(argv, env, *args, **kwargs)
    if 'Path("independent").touch()' in argv[-1]:
        # The script's own marker appears before its process exits.
        (root / "independent-finished").touch()
    return result

accept = remote.SetupGate.accept
async def tracked_accept(self):
    await accept(self)
    (root / "control-attached").touch()

remote.SetupGate.accept = tracked_accept
remote.DriveMounts = FakeDrive
remote.command_result = run

raise SystemExit(remote.main())
'''


def wait_file(path):
    deadline = time.monotonic() + 8
    while not path.exists() and time.monotonic() < deadline:
        time.sleep(.02)
    if not path.exists():
        raise AssertionError(f"{path.name} did not appear")


class ParallelSSH(unittest.TestCase):
    def test_missing_pidfd_leaves_the_setup_connection_usable(self):
        import struct

        peer = Mock()
        peer.getsockopt.return_value = struct.pack("3i", 123, 0, 0)
        with (patch.object(ssh_pipeline.sys, "platform", "linux"),
              patch.object(ssh_pipeline.socket, "SO_PEERCRED", 17, create=True),
              patch.object(ssh_pipeline.signals, "pidfd_send_signal", create=True) as send,
              patch.object(ssh_pipeline.os, "pidfd_open", side_effect=PermissionError, create=True)):
            with ssh_pipeline.setup_interrupt(peer) as interrupt:
                interrupt()
        send.assert_not_called()

    def test_command_trampoline_restores_default_sigpipe(self):
        read_fd, write_fd = os.pipe()
        with os.fdopen(write_fd, "wb") as admission:
            admission.write(packet("/", {"PATH": os.defpath}, False))
        try:
            result = subprocess.run(
                [sys.executable, "-I", "-S", "-c", ssh_pipeline.COMMAND_ENTRY, str(read_fd),
                 "/bin/sh", "-c", "kill -PIPE $$; echo survived"],
                pass_fds=(read_fd,), capture_output=True, timeout=5,
            )
        finally:
            os.close(read_fd)
        self.assertEqual((result.returncode, result.stdout), (-signal.SIGPIPE, b""))

    def test_owner_sends_only_one_cancel_when_start_is_in_flight(self):
        gate = Mock()
        child = Mock()
        with (patch.object(ssh_pipeline, "receive", side_effect=[["started", [123, True]], ["exit", 130]]),
              patch.object(ssh_pipeline, "CommandHandle", return_value=child)):
            self.assertEqual(ssh_pipeline.SetupGate.receive_status(gate, lambda: signal.SIGINT), 130)
        gate.send.assert_called_once_with("cancel")
        child.close.assert_called_once()

    def test_gate_loss_after_pty_admission_does_not_confirm_cleanup(self):
        gate = Mock()
        child = Mock()
        with (patch.object(ssh_pipeline, "receive",
                           side_effect=[["started", [123, True]], ConnectionError("gate disappeared")]),
              patch.object(ssh_pipeline, "CommandHandle", return_value=child),
              self.assertRaises(ssh_pipeline.CommandStateUnknown)):
            ssh_pipeline.SetupGate.receive_status(gate, lambda: False)
        gate.send.assert_called_once_with("go")
        child.stop.assert_called_once()
        child.close.assert_called_once()

    def test_backpressured_setup_packets_do_not_block_the_loop(self):
        async def exercise():
            peer, unread = socket.socketpair()
            with peer, unread:
                peer.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
                peer.setblocking(False)
                gate = object.__new__(ssh_pipeline.SetupGate)
                gate.peer, gate.setup_queue = peer, asyncio.Queue()
                gate.send("diag", "x" * 1024 * 1024)
                sender = asyncio.create_task(gate.send_setup_packets())
                while not gate.setup_queue.empty():
                    await asyncio.sleep(0)
                self.assertFalse(sender.done())
                sender.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(sender, .5)

        asyncio.run(exercise())

    def test_command_channel_retries_only_a_confirmed_pre_dispatch_refusal(self):
        refused = b"mux_client_request_session: session request failed: Session open refused by peer\n"
        lost = b"mux_client_request_session: read from master failed: Broken pipe\n"
        exit_255 = b"debug2: Received exit status from master 255\n"
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "ssh.log"
            owner = Mock()
            owner.returncode = None
            for cases, expected, waits in (
                ([(255, refused), (255, refused), (0, None)], (0, b"", False), [1, 2]),
                ([(255, refused)] * 3, (255, refused, True), [1, 2]),
                ([(255, refused), (255, None)], (255, b"", False), [1]),
                ([(255, lost)], (255, lost, False), []),
                ([(255, exit_255)], (255, exit_255, False), []),
            ):
                with self.subTest(cases=cases):
                    reports = iter(cases)

                    def run(argv, *_args, **_kwargs):
                        self.assertFalse(log.exists())
                        status, diagnostic = next(reports)
                        if diagnostic is not None:
                            log.write_bytes(diagnostic)
                        return status

                    with patch("oncolab.cli.call_with_upload", side_effect=run) as ssh, patch("oncolab.cli.asyncio.sleep", new_callable=unittest.mock.AsyncMock) as sleep:
                        self.assertEqual(asyncio.run(call_command_ssh(["ssh"], log, None, owner)), expected)
                        self.assertEqual(ssh.call_count, len(cases))
                        self.assertEqual([args[0] for args, _ in sleep.call_args_list], waits)

    def test_gate_failure_erases_the_handoff_before_diagnostic(self):
        for took_over in (False, True):
            with self.subTest(took_over=took_over):
                terminal = io.StringIO()

                def fail(*args):
                    if took_over:
                        asyncio.run(args[-1]())
                    raise OSError("connection closed")

                def diagnostic(data, stream=None, **_):
                    terminal.write(data.decode())

                with (patch.object(sys, "argv", ["gate", "/socket", "0", '{"terminal_handoff":"waiting"}', "cmd"]),
                      patch.object(sys, "stdout", terminal),
                      patch.object(ssh_pipeline, "command_gate", side_effect=fail),
                      patch.object(ssh_pipeline, "diagnostic_bytes_async", side_effect=diagnostic),
                      patch.object(ssh_pipeline, "diagnostic_bytes", side_effect=diagnostic)):
                    self.assertEqual(ssh_pipeline.command_gate_main(None), 1)
                prefix = "\x1b[A\r" if took_over else "\x1b[A\r\x1b[K"
                self.assertTrue(terminal.getvalue().startswith(prefix + "[Setup channel closed]"))
                self.assertEqual(terminal.getvalue().count("\x1b[A"), 1)

    def test_stderr_backpressure_does_not_replace_the_setup_result(self):
        from oncolab.remote import stream_setup_diag

        async def check(left, right):
            left.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
            left.setblocking(False)
            right.setblocking(False)
            gate = object.__new__(ssh_pipeline.SetupGate)
            gate.peer = left
            gate.setup_queue = asyncio.Queue()
            async def emit():
                await stream_setup_diag(gate, b"x" * 200_000)
                gate.send("end-output")
                gate.send("failed")
                gate.setup_queue.put_nowait(None)

            async with asyncio.timeout(8), asyncio.TaskGroup() as tasks:
                tasks.create_task(gate.send_setup_packets())
                tasks.create_task(emit())
                _, result = await ssh_pipeline.observe_setup(Mock(), right, bytearray(), False)
                self.assertEqual(result, ["failed"])

        read, write = os.pipe()
        try:
            with os.fdopen(write, "w") as stderr:
                os.set_blocking(stderr.fileno(), False)
                with self.assertRaises(BlockingIOError):
                    while True:
                        os.write(stderr.fileno(), b"x" * 1024)
                os.set_blocking(stderr.fileno(), True)
                a, b = socket.socketpair()
                with a, b, patch("sys.stderr", stderr):
                    asyncio.run(check(a, b))
        finally:
            os.close(read)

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

    def test_serial_payload_does_not_lose_sigterm_while_starting(self):
        from oncolab import remote

        async def check():
            state = remote.Lifecycle()
            child = Mock(wait=AsyncMock(return_value=-signal.SIGTERM))
            def spawn(*_args, **_kwargs):
                state.interrupt(signal.SIGTERM, None)
                return child

            with patch.object(remote.asyncio, "create_subprocess_exec", side_effect=spawn):
                self.assertEqual(await remote.run_payload(["true"], {}, state), -signal.SIGTERM)
            child.send_signal.assert_called_once_with(signal.SIGTERM)

        asyncio.run(check())

    def test_idle_time_between_diagnostics_does_not_drop_later_output(self):
        from oncolab import diagnostics

        output = diagnostics.Diagnostics()
        with (patch("time.monotonic", side_effect=[10, 11, 25, 26]),
              patch.object(diagnostics, "diagnostic_bytes", return_value=True) as write):
            output.write(b"first")
            output.write(b"second")
        self.assertEqual([(item.args[0], item.kwargs["deadline"]) for item in write.call_args_list],
                         [(b"first", 15), (b"second", 29)])

    def test_full_diagnostic_pipe_does_not_hold_setup_or_teardown_status(self):
        import asyncio
        import base64
        from oncolab import diagnostics

        read, write = os.pipe()
        try:
            with os.fdopen(write, "w") as stderr:
                os.set_blocking(stderr.fileno(), False)
                with self.assertRaises(BlockingIOError):
                    while True:
                        os.write(stderr.fileno(), b"x" * 1024)
                os.set_blocking(stderr.fileno(), True)
                diag = packet("diag", base64.b64encode(b"diagnostic").decode())
                with patch.object(diagnostics, "DIAGNOSTIC_SECONDS", .05), patch("sys.stderr", stderr):
                    owner, gate = socket.socketpair()
                    with owner, gate:
                        gate.setblocking(False)
                        owner.sendall(diag + packet("end-output") + packet("failed"))
                        self.assertEqual(asyncio.run(ssh_pipeline.observe_setup(Mock(), gate, bytearray(), False)),
                                         ([], ["failed"]))
                    owner, gate = socket.socketpair()
                    with owner, gate:
                        owner.settimeout(1)
                        owner.sendall(diag + packet("end-diagnostics") + packet("status", 0))
                        self.assertEqual(ssh_pipeline.receive_cleanup(gate, bytearray()), 0)
                        self.assertEqual(ssh_pipeline.receive(owner, bytearray()), ["drained"])
        finally:
            os.close(read)

    def test_native_pty_delivers_ctrl_c_to_admitted_foreground_group(self):
        owner, gate = socket.socketpair()
        pid, fd = pty.fork()
        if pid == 0:
            owner.close()
            gate_fd = gate.fileno()
            os.set_inheritable(gate_fd, True)
            command = (
                "import os, socket, sys; from contextlib import ExitStack; "
                "from oncolab.ssh_pipeline import gated_command; "
                "gate = socket.socket(fileno=int(sys.argv[1])); scope = ExitStack(); "
                "print('EXIT', gated_command(gate, bytearray(), '/', dict(os.environ), "
                "[sys.executable, '-c', "
                "'import os,time; assert os.tcgetpgrp(0) == os.getpgrp(); "
                "print(\"command ready\",flush=True); time.sleep(60)'], scope)); scope.close(); "
            )
            os.execv(sys.executable, [sys.executable, "-c", command, str(gate_fd)])
        gate.close()
        output = bytearray()
        try:
            owner.settimeout(6)
            owner_input = owner.makefile("rb")
            self.assertEqual(json.loads(owner_input.readline())[0], "started")
            owner.sendall(packet("go"))
            sent = False
            deadline = time.monotonic() + 8
            while b"EXIT 130" not in output and time.monotonic() < deadline:
                if not select.select([fd], [], [], .1)[0]:
                    continue
                output.extend(os.read(fd, 65536))
                if not sent and b"command ready" in output:
                    os.write(fd, b"\x03")
                    sent = True
            self.assertIn(b"EXIT 130", output)
        finally:
            owner.close()
            os.close(fd)
            try:
                os.kill(pid, 9)
            except ProcessLookupError:
                pass
            os.waitpid(pid, 0)

    def test_native_pty_ctrl_c_cannot_cut_short_orderly_teardown(self):
        owner, gate = socket.socketpair()
        pid, fd = pty.fork()
        if pid == 0:
            owner.close()
            gate_fd = gate.fileno()
            os.set_inheritable(gate_fd, True)
            command = """
import socket, sys
from contextlib import ExitStack
from oncolab.ssh_pipeline import gated_command, packet, receive_cleanup
gate = socket.socket(fileno=int(sys.argv[1]))
buffer = bytearray()
with ExitStack() as foreground:
    status = gated_command(gate, buffer, '/', {'PATH': '/usr/bin:/bin'}, ['stty', 'tostop'], foreground)
    gate.sendall(packet('exit', status))
    raise SystemExit(receive_cleanup(gate, buffer))
"""
            os.execv(sys.executable, [sys.executable, "-c", command, str(gate_fd)])
        gate.close()
        try:
            owner.settimeout(6)
            self.assertEqual(ssh_pipeline.receive(owner, bytearray())[0], "started")
            owner.sendall(packet("go"))
            self.assertEqual(ssh_pipeline.receive(owner, bytearray()), ["exit", 0])
            os.write(fd, b"\x03")
            # The gate must remain functional AND be able to write to a
            # terminal on which the command enabled background job control.
            owner.sendall(packet("diag", "dGVhcmRvd24gZXJyb3IK") + packet("end-diagnostics"))
            self.assertEqual(ssh_pipeline.receive(owner, bytearray()), ["drained"])
            output = bytearray()
            deadline = time.monotonic() + 3
            while b"teardown error" not in output and time.monotonic() < deadline:
                if select.select([fd], [], [], .1)[0]:
                    output.extend(os.read(fd, 65536))
            self.assertIn(b"teardown error", output)
            owner.sendall(packet("status", 0))
            _, status = os.waitpid(pid, 0)
            pid = None
            self.assertEqual(os.waitstatus_to_exitcode(status), 0)
        finally:
            owner.close()
            os.close(fd)
            if pid is not None:
                try:
                    os.kill(pid, 9)
                except ProcessLookupError:
                    pass
                os.waitpid(pid, 0)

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
            plan = {"mounts": {}, "workdir": directory, "entrypoint": [], "setup": {
                "job": {"description": "fixture", "needs": [], "argv": ["true"],
                        "teardown": [sys.executable, "-c", hook]},
            }}
            pid, fd = pty.fork()
            if pid == 0:
                os.execv(sys.executable, [sys.executable, "-c",
                    "from oncolab.remote import main; raise SystemExit(main())",
                    "/unused", "0", json.dumps(plan), "true"])
            output = bytearray()
            try:
                wait_file(Path(directory, "started"))
                os.write(fd, b"\x03")
                Path(directory, "continue").touch()
                deadline = time.monotonic() + 8
                while time.monotonic() < deadline:
                    if not select.select([fd], [], [], .1)[0]:
                        continue
                    try:
                        data = os.read(fd, 65536)
                    except OSError as exc:
                        if exc.errno == errno.EIO:  # Linux PTY closes with EIO.
                            break
                        raise
                    if not data:
                        break
                    output.extend(data)
                self.assertIn(b"teardown finished", output)
                _, status = os.waitpid(pid, 0)
                pid = None
                self.assertEqual(os.waitstatus_to_exitcode(status), 0)
            finally:
                os.close(fd)
                if pid is not None:
                    try:
                        os.kill(pid, 9)
                    except ProcessLookupError:
                        pass
                    os.waitpid(pid, 0)

    def test_serial_teardown_log_does_not_depend_on_spool_writes(self):
        with tempfile.TemporaryDirectory() as directory:
            hook = (
                "import os, resource; from pathlib import Path; "
                "resource.setrlimit(resource.RLIMIT_FSIZE, (0, 0)); "
                "os.write(2, b'x' * 131072 + b'teardown log'); Path('finished').touch()"
            )
            plan = {"mounts": {}, "workdir": directory, "entrypoint": [], "setup": {
                "job": {"description": "fixture", "needs": [], "argv": ["true"],
                        "teardown": [sys.executable, "-c", hook]},
            }}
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
            plan = {"mounts": {}, "workdir": directory, "entrypoint": [], "setup": {
                "job": {"description": "fixture", "needs": [], "argv": ["true"],
                        "teardown": [sys.executable, "-c", hook]},
            }}
            runner = subprocess.Popen([sys.executable, "-m", "oncolab.remote", "/unused",
                                       "0", json.dumps(plan), "true"], stderr=subprocess.PIPE)
            try:
                wait_file(Path(directory, "finished"))
                self.assertEqual(runner.wait(timeout=8), 0)
            finally:
                if runner.poll() is None:
                    runner.kill()
                runner.communicate(timeout=8)

    def test_setup_precedes_drive_config_and_command_waits(self):
        self.run_pipeline()

    def test_pruned_drive_is_not_advertised_in_parallel_channel(self):
        self.run_pipeline(pruned_mount=True)

    def test_timings_retains_only_the_blocking_jobs_on_stderr(self):
        self.run_pipeline(timings=True)

    def test_command_disconnect_cancels_setup(self):
        self.run_pipeline(disconnect=True)

    def test_sigint_during_setup_cancels_both_channels_with_status_130(self):
        self.run_pipeline(cancel_client=True)

    def test_setup_exception_keeps_client_until_teardown_status(self):
        self.run_pipeline(setup_raises=True)

    def test_failed_setup_skips_command(self):
        self.run_pipeline(setup_fails=True)

    def test_sigterm_to_setup_owner_stops_running_piped_command(self):
        self.run_pipeline(cancel_owner=True)

    def test_user_environment_is_applied_after_admission(self):
        self.run_pipeline(native_env=True)

    def test_payload_exit_125_does_not_report_vm_release_failure(self):
        self.run_pipeline(payload_status=125)

    def test_teardown_output_survives_backpressure(self):
        self.run_pipeline(slow_stderr=True, payload_status=0)

    def test_unread_teardown_diagnostics_do_not_hold_status(self):
        self.run_pipeline(slow_stderr=True, discard_diagnostics=True, payload_status=0)

    def test_workdir_error_does_not_publish_the_setup_gate(self):
        self.run_pipeline(preflight_fails=True)

    def run_pipeline(self, *, disconnect=False, setup_fails=False, cancel_owner=False, cancel_client=False,
                     native_env=False, slow_stderr=False, discard_diagnostics=False, payload_status=255,
                     preflight_fails=False, timings=False, pruned_mount=False, setup_raises=False):
        with tempfile.TemporaryDirectory(prefix="ocp-", dir="/tmp") as directory:
            root = Path(directory)
            with socket.socket(socket.AF_UNIX) as probe:
                try:
                    probe.bind(str(root / "probe"))
                except OSError as exc:
                    if exc.errno in (errno.EPERM, errno.EACCES):
                        self.skipTest("sandbox prevents Unix socket binding")
                    raise
            drive = str(root / "drive")
            control = str(root / "gate" / "control.sock")
            mark = 'from pathlib import Path; Path("independent").touch()'
            if setup_fails:
                mark += '; raise SystemExit(7)'
            config = {
                "pipeline_role": "setup", "pipeline_control": control, "debug": True,
                "pipeline_dirs": {drive: {}}, "entrypoint": [], "workdir": directory,
                "mounts": {"mounts.work": {"target": "/mock/drive"}},
                "setup": {"independent": {"description": "Independent setup", "needs": [],
                                           "argv": [sys.executable, "-c", mark]}},
            }
            if setup_raises:
                step = config["setup"]["independent"]
                step.pop("argv")
                step["start"] = ["/bin/sh", "-c", "touch independent; while ! test -e control-attached; do sleep .02; done; exit 1"]
                step["ready"] = ["/usr/bin/false"]
                step["teardown"] = ["/bin/sh", "-c", "touch teardown; exit 1"]
            if pruned_mount:
                config["setup_roots"] = ["cached"]
                config["setup"] = {
                    "work": {"description": "work", "needs": [], "mount": "mounts.work"},
                    "cached": {"description": "cached", "needs": ["work"], "skip_if": ["true"]},
                }
            if slow_stderr:
                config["setup"]["independent"]["teardown"] = [
                    sys.executable, "-c",
                    'import sys; from pathlib import Path; Path("teardown").touch(); '
                    'sys.stderr.buffer.write(b"x" * (1024 * 1024))',
                ]
            if preflight_fails:
                (root / "file").touch()
                config["workdir"] = str(root / "file" / "child")
            owner = subprocess.Popen(
                [sys.executable, "-c", DRIVE_FIXTURE, drive, "0", json.dumps(config), "unused"],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            )
            client = None
            try:
                if preflight_fails:
                    out, err = owner.communicate(timeout=5)
                    self.assertNotIn(SETUP_LISTENING, out)
                    self.assertIn(b"[Remote preparation failed]", err)
                    return
                self.assertTrue(select.select([owner.stdout], [], [], 10)[0])
                self.assertEqual(owner.stdout.readline(), SETUP_LISTENING)
                spawn = (
                    'import os, pathlib, sys; '
                    'assert pathlib.Path("mount-started").exists(); '
                    'assert not pathlib.Path("owner-cleaned").exists(); '
                    'assert os.environ["SETUP_VALUE"] == "early"; '
                    'assert os.environ["COMMAND_VALUE"] == "late"; '
                    'assert os.environ["COLAB_DRIVE"] == "/mock/drive"; '
                    'assert os.environ["COMMAND_DRIVE"] == "/mock/drive"; '
                    'assert os.environ["PATH"].startswith("/content/tools:/opt/command-tools:"); '
                    f'print(sys.stdin.read(), end=""); raise SystemExit({payload_status})'
                )
                if pruned_mount:
                    spawn = (
                        'import os; '
                        'assert "COLAB_DRIVE" not in os.environ; '
                        'assert "ONCOLAB_MOUNT_WORK" not in os.environ'
                    )
                gate = embedded_gate(inspect.getsource(ssh_pipeline),
                                     tuple(inspect.getsource(fn) for fn in (format_duration, display_label, SetupTimeline, completed_rows, completed_steps, setup_summary_socket, progress_async, progress)))
                command = ["/bin/sh", "-c", 'test "$PYTHONHOME" = /nonexistent && cat; exit 255'] if native_env else [
                    sys.executable, "-c", spawn]
                if cancel_owner:
                    command = ["/bin/sh", "-c", '(sleep .8; touch command-escaped) & touch command-active; wait']
                client = subprocess.Popen(
                    [sys.executable, "-c", gate, control, "0", json.dumps({"timings": timings}), *command],
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    env=os.environ | {"PATH": "/opt/command-tools:" + os.environ["PATH"]},
                )
                command_env = {"COMMAND_VALUE": "late"}
                if native_env:
                    command_env["PYTHONHOME"] = "/nonexistent"
                if pruned_mount:
                    owner.stdin.write(packet({}, {}, {}))
                    owner.stdin.flush()
                    out, err = client.communicate(timeout=8)
                    self.assertEqual((client.returncode, out, err), (0, b"", b""))
                    owner.wait(timeout=8)
                    self.assertEqual(owner.returncode, 0)
                    self.assertFalse((root / "prerequisites").exists())
                    return
                owner.stdin.write(packet({"SETUP_VALUE": "early"}, command_env,
                                         {"COMMAND_DRIVE": "${COLAB_DRIVE}", "PATH": "/content/tools:${PATH}"}))
                owner.stdin.flush()
                wait_file(root / "independent")
                wait_file(root / "prerequisites")
                self.assertFalse((root / "mount-started").exists())
                if not setup_raises:
                    self.assertIsNone(client.poll())
                early_error = b""
                if setup_fails:
                    # In a pipe, don't hold an already failed task's error
                    # until independent work (here the Drive config) finishes.
                    self.assertTrue(select.select([client.stderr], [], [], 5)[0])
                    early_error = client.stderr.readline()
                    self.assertIn(b"[Setup failed] Independent setup (exit 7).", early_error)
                if cancel_client:
                    wait_file(root / "control-attached")
                    client.send_signal(signal.SIGINT)
                    self.assertEqual(client.communicate(timeout=10), (b"", b"[cancelled]\n"))
                    owner.wait(timeout=10)
                    self.assertEqual((client.returncode, owner.returncode), (130, 130))
                    self.assertFalse((root / "mount-started").exists())
                    return
                if disconnect:
                    wait_file(root / "control-attached")
                    client.kill()
                    client.communicate(timeout=5)
                    owner.wait(timeout=8)
                    self.assertTrue((root / "owner-cleaned").exists())
                    self.assertFalse((root / "mount-started").exists())
                    return
                if timings:
                    # Make config, not process teardown, the final blocker.
                    wait_file(root / "independent-finished")
                owner.stdin.write(b'"cHJpdmF0ZSBjb25maWd1cmF0aW9u"\n')
                owner.stdin.flush()
                if setup_raises:
                    out, err = client.communicate(timeout=10)
                    self.assertEqual((client.returncode, out), (125, b""), err)
                    self.assertIn(b"exited before readiness", err)
                    self.assertTrue((root / "teardown").exists())
                    owner.wait(timeout=8)
                    self.assertEqual(owner.returncode, 125)
                    return
                if cancel_owner:
                    wait_file(root / "command-active")
                    owner.terminate()
                    _, err = client.communicate(timeout=8)
                    self.assertEqual((client.returncode, err), (143, b""))
                    owner.wait(timeout=8)
                    self.assertEqual(owner.returncode, 143)
                    time.sleep(.9)
                    self.assertFalse((root / "command-escaped").exists())
                    return
                if slow_stderr:
                    client.stdin.write(b"untouched stdin\n")
                    client.stdin.close()
                    client.stdin = None
                    wait_file(root / "teardown")
                    if discard_diagnostics:
                        client.wait(timeout=8)
                    else:
                        time.sleep(3.2)
                    out, err = client.communicate(timeout=15)
                    if discard_diagnostics:
                        # Linux can buffer the whole transcript. The invariant
                        # is that status arrives before the parent drains it.
                        self.assertLessEqual(len(err), 1024 * 1024)
                        self.assertEqual(err, b"x" * len(err))
                    else:
                        self.assertEqual(err, b"x" * (1024 * 1024))
                    err = b""
                else:
                    out, err = client.communicate(b"untouched stdin\n", timeout=15)
                if setup_fails:
                    self.assertEqual((client.returncode, out), (7, b""))
                    self.assertEqual(early_error + err, b"[Setup failed] Independent setup (exit 7).\n")
                else:
                    self.assertEqual((client.returncode, out), (payload_status, b"untouched stdin\n"))
                    if timings:
                        for label in ("Setting up…", "Receiving Drive config…", "Starting Drive mounts…",
                                      "Mounting work…"):
                            self.assertIn(("✓ " + label).encode(), err)
                        self.assertNotIn(b"Independent setup", err)
                    else:
                        self.assertEqual(err, b"")
                _, err = owner.communicate(timeout=10)
                expected = 7 if setup_fails else payload_status
                self.assertEqual((owner.returncode, err), (expected, b""))
                self.assertTrue((root / "owner-cleaned").exists())
            finally:
                for process in (client, owner):
                    if process is not None:
                        if process.poll() is None:
                            process.kill()
                        process.communicate()
