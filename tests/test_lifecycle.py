from itertools import product
import unittest

from oncolab.lifecycle import Action, Phase, SessionLifecycle, Teardown


class SessionPolicy(unittest.TestCase):
    def test_repeat_setup_only_when_previous_attempt_is_gone(self):
        for retryable, gone, cancelled in product((False, True), repeat=3):
            with self.subTest(retryable=retryable, gone=gone, cancelled=cancelled):
                state = SessionLifecycle()
                expected = Action.RETRY_SSH if retryable and gone and not cancelled else Action.STOP
                self.assertIs(state.decide(retryable=retryable, previous_setup_gone=gone,
                                           cancelled=cancelled), expected)

    def test_lost_grant_reply_is_neither_retriable_nor_safe_to_stop(self):
        state = SessionLifecycle()

        def lost_reply():
            self.assertIs(state.phase, Phase.COMMAND_POSSIBLE)
            raise OSError("lost reply")

        with self.assertRaises(OSError):
            state.grant(lost_reply)
        self.assertIs(state.decide(retryable=True, previous_setup_gone=True, cancelled=True), Action.RETAIN)
        with self.assertRaisesRegex(RuntimeError, "cannot be replayed"):
            state.grant(lambda: self.fail("second grant"))

    def test_cancelling_setup_seals_admission_to_concurrent_worker(self):
        state = SessionLifecycle()
        state.cancel_setup()
        self.assertFalse(state.grant(lambda: self.fail("late setup readiness opened admission")))
        self.assertIs(state.decide(retryable=True, previous_setup_gone=True), Action.STOP)

    def test_setup_teardown_failure_still_allows_stop_without_any_command_grant(self):
        state = SessionLifecycle()
        state.record_teardown(Teardown(True, False, False))
        self.assertIs(state.decide(), Action.STOP)

    def test_only_complete_teardown_allows_stop_after_grant(self):
        for facts in product((False, True), repeat=3):
            with self.subTest(facts=facts):
                state = SessionLifecycle()
                state.grant(lambda: None)
                state.record_teardown(Teardown(*facts))
                self.assertIs(state.decide(), Action.STOP if all(facts) else Action.RETAIN)


class LocalRelease(unittest.TestCase):
    def test_launcher_stops_once_only_when_safe_and_checks_original_account(self):
        from types import SimpleNamespace
        from unittest.mock import Mock, patch
        from oncolab import cli

        def scenario(kind):
            def transport(*args, lifecycle, stop_vm, **kwargs):
                if kind != "setup interrupt":
                    lifecycle.grant(lambda: None)
                if kind == "clean":
                    lifecycle.record_teardown(Teardown(True, True, True))
                    return 0, False
                if kind == "setup interrupt":
                    lifecycle.cancel_setup()
                    stop_vm()
                    raise KeyboardInterrupt
                return 255, False
            return transport

        for mode in ("setup interrupt", "lost command result", "clean"):
            with (
                self.subTest(mode=mode),
                patch.object(cli, "allocate", return_value=("name", 0)),
                patch.object(cli, "vm_record", return_value=("exact-vm", "original-account")),
                patch.object(cli, "retry_ssh", side_effect=scenario(mode)),
                patch.object(cli, "stop_allocated_vm", return_value=True) as stop,
                patch.object(cli, "write_diagnostic"),
                patch.object(cli, "cancel_footer"),
            ):
                status = cli.execute(SimpleNamespace(debug=False), ["true"], {"setup": {}},
                                                         None, None, (), {}, False, False, Mock())
                if mode == "lost command result":
                    self.assertEqual(status, 255)
                    stop.assert_not_called()
                else:
                    self.assertEqual(status, 130 if mode == "setup interrupt" else 0)
                    stop.assert_called_once_with("exact-vm", "original-account")


    def test_staged_credential_cleanup_warning_depends_on_verified_stop(self):
        from types import SimpleNamespace
        from unittest.mock import Mock, patch
        from oncolab import cli

        def failed_ssh(*args, unclaimed, **kwargs):
            unclaimed.add("/private/staging")
            return 255, False

        for verified in (True, False):
            with (
                self.subTest(verified=verified),
                patch.object(cli, "allocate", return_value=("private-session-name", 0)),
                patch.object(cli, "vm_record", return_value=("exact-vm", "grant")),
                patch.object(cli, "retry_ssh", side_effect=failed_ssh),
                patch.object(cli, "stop_allocated_vm", return_value=verified) as stop,
                patch.object(cli, "write_diagnostic") as diagnostic,
            ):
                result = cli.execute(SimpleNamespace(debug=False), ["true"], {"setup": {}},
                                     None, None, (), {}, False, False, Mock())
                self.assertEqual(result, 255)
                stop.assert_called_once_with("exact-vm", "grant")
                output = "\n".join(entry.args[0] for entry in diagnostic.call_args_list)
                self.assertEqual("staged credentials" in output, not verified)
                self.assertEqual("exact-vm" in output, not verified)
                self.assertNotIn("private-session-name", output)
                self.assertNotIn("/private/staging", output)

    def test_empty_executable_is_rejected_before_allocation(self):
        import contextlib
        import io
        from unittest.mock import patch
        from oncolab import cli

        with (patch("sys.argv", ["oncolab", "--", ""]),
              patch.object(cli, "allocate") as allocate,
              contextlib.redirect_stderr(io.StringIO()) as error,
              self.assertRaises(SystemExit) as exit_status):
            cli.main()
        self.assertEqual(exit_status.exception.code, 2)
        self.assertIn("command executable must not be empty", error.getvalue())
        allocate.assert_not_called()

    def test_interrupt_during_final_disposition_does_not_lose_pre_grant_stop(self):
        import signal
        from types import SimpleNamespace
        from unittest.mock import Mock, patch
        from oncolab import cli

        real_decision = SessionLifecycle.decide

        def interrupted_decision(lifecycle):
            signal.raise_signal(signal.SIGINT)
            return real_decision(lifecycle)

        with (patch.object(cli, "allocate", return_value=("name", 0)),
              patch.object(cli, "vm_record", return_value=("exact-vm", "original-account")),
              patch.object(cli, "retry_ssh", return_value=(255, False)),
              patch.object(cli, "stop_allocated_vm", return_value=True) as stop,
              patch.object(SessionLifecycle, "decide", interrupted_decision)):
            status = cli.execute(SimpleNamespace(debug=False), ["true"], {"setup": {}},
                                 None, None, (), {}, False, False, Mock())
        self.assertEqual(status, 255)
        stop.assert_called_once_with("exact-vm", "original-account")

    def test_interrupt_at_allocation_handoff_recovers_record_and_stops_once(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from types import SimpleNamespace
        from unittest.mock import patch
        from oncolab import cli
        import json

        name = "oncolab-" + "1" * 12
        args = SimpleNamespace(debug=False, timings=False)
        config = {"setup": {}}
        for lose_record_read in (False, True):
            with self.subTest(lose_record_read=lose_record_read), TemporaryDirectory() as directory:
                store = Path(directory) / "sessions.json"
                store.write_text(json.dumps({name: {"endpoint": "exact-vm", "_release_grant": "original-account"}}))
                real_read = cli.vm_record
                calls = []

                def read(*args):
                    calls.append(args)
                    if lose_record_read and len(calls) == 1:
                        raise KeyboardInterrupt
                    return real_read(*args)

                def allocation(*args):
                    if lose_record_read:
                        return name, 0
                    # The allocator published successfully before interruption, but
                    # its caller has not yet received the session name.
                    raise KeyboardInterrupt

                with (patch.object(cli, "allocate", side_effect=allocation),
                      patch.object(cli, "vm_record", side_effect=read),
                      patch.object(cli, "stop_allocated_vm", return_value=False) as stop,
                      patch.object(cli, "cancel_footer"), patch.object(cli, "write_diagnostic"),
                      patch.object(cli, "retry_ssh") as ssh):
                    status = cli.execute(args, ["true"], config, None, None, (), {}, False, False, store)
                self.assertEqual(status, 130)
                ssh.assert_not_called()
                stop.assert_called_once_with("exact-vm", "original-account")


class SerialRunner(unittest.TestCase):
    def test_single_exec_has_private_grant_and_preserves_user_stdin(self):
        import json
        import os
        import shlex
        from pathlib import Path
        import subprocess
        import sys
        import tempfile
        from threading import Event, Thread

        from oncolab.lifecycle import LifecycleSocket
        from oncolab.ssh_pipeline import COMMAND_GRANT, SETUP_READY, TEARDOWN_COMPLETE

        with tempfile.TemporaryDirectory(prefix="oc-life-", dir="/tmp") as directory:
            root = Path(directory)
            ready, approve = Event(), Event()
            observed = []

            def exchange(reader, writer):
                observed.append(reader.readline())
                ready.set()
                if approve.wait(4):
                    writer.write(COMMAND_GRANT)
                    writer.flush()
                observed.append(reader.readline())

            with LifecycleSocket(str(root / "grant.sock")) as broker:
                service = Thread(target=broker.serve, args=(exchange,), daemon=True)
                service.start()
                ssh = shlex.split(os.environ.get("ONCOLAB_TEST_SSH", ""))
                remote_path = broker.path
                if ssh:
                    remote_path = str(root / "remote.sock")
                    target = ssh[-1]
                    subprocess.run([*ssh[:-1], "-O", "forward", "-R", f"{remote_path}:{broker.path}", target],
                                   check=True, timeout=5)
                plan = {"entrypoint": [], "workdir": directory, "mounts": {}, "setup": {},
                        "pipeline_local_grant": True, "lifecycle_socket": remote_path}
                runner = (
                    "from oncolab import remote; "
                    "remote.unassign = lambda: (_ for _ in ()).throw(RuntimeError('remote attempted stop')); "
                    "raise SystemExit(remote.main())"
                )
                command = "import pathlib,sys; pathlib.Path('ran').write_bytes(sys.stdin.buffer.read())"
                argv = [sys.executable, "-c", runner, str(root / "drive"), "0", json.dumps(plan),
                        sys.executable, "-c", command]
                if ssh:
                    argv = [*ssh, shlex.join(argv)]
                with subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                      stderr=subprocess.PIPE) as process:
                    try:
                        self.assertTrue(ready.wait(4))
                        self.assertFalse((root / "ran").exists())
                        approve.set()
                        _, stderr = process.communicate(b"original stdin", timeout=5)
                        self.assertEqual((process.returncode, stderr), (0, b""))
                    finally:
                        if process.poll() is None:
                            process.kill()
                service.join(3)
                self.assertFalse(service.is_alive())
                self.assertEqual((root / "ran").read_bytes(), b"original stdin")
                self.assertEqual(observed, [SETUP_READY, TEARDOWN_COMPLETE])


    def test_targeted_runner_signal_reaches_the_command_as_native_sigint(self):
        self.check_targeted_runner_signal(before_grant=False)

    def test_targeted_runner_signal_between_ready_and_grant_does_not_launch(self):
        self.check_targeted_runner_signal(before_grant=True)

    def test_terminal_sigint_while_receiving_authorization_proves_no_launch(self):
        self.check_targeted_runner_signal(before_grant=True, native=True)

    def check_targeted_runner_signal(self, *, before_grant, native=False):
        import json
        from pathlib import Path
        import signal
        import subprocess
        import sys
        import tempfile
        import time
        from threading import Event, Thread

        from oncolab.lifecycle import LifecycleSocket
        from oncolab.ssh_pipeline import COMMAND_GRANT, COMMAND_NOT_STARTED, SETUP_READY, TEARDOWN_COMPLETE

        with tempfile.TemporaryDirectory(prefix="oc-sig-", dir="/tmp") as directory:
            root = Path(directory)
            messages = []
            ready, allow = Event(), Event()

            def exchange(reader, writer):
                messages.append(reader.readline())
                ready.set()
                if not allow.wait(4):
                    return
                if not native:
                    writer.write(COMMAND_GRANT)
                    writer.flush()
                messages.append(reader.readline())

            with LifecycleSocket(str(root / "grant.at")) as broker:
                service = Thread(target=broker.serve, args=(exchange,), daemon=True)
                service.start()
                plan = {"entrypoint": [], "workdir": directory, "mounts": {}, "setup": {},
                        "signal_target_path": str(root / "identity"),
                        "pipeline_local_grant": True, "lifecycle_socket": broker.path}
                if before_grant:
                    plan["setup"] = {"before": {"argv": ["/usr/bin/true"], "needs": [],
                                                "description": "before", "teardown": ["/usr/bin/false"]}}
                runner = (
                    "from oncolab import remote\n"
                    "from pathlib import Path\n"
                    "original = remote.Lifecycle.interrupt\n"
                    "def observed(self, *args, **kwargs):\n"
                    "    original(self, *args, **kwargs)\n"
                    "    Path('signal-received').touch()\n"
                    "remote.Lifecycle.interrupt = observed\n"
                    "raise SystemExit(remote.main())\n"
                )
                command = ("import pathlib,signal,time\n"
                           "def raise_exit(n, f): raise SystemExit(130)\n"
                           "signal.signal(signal.SIGINT, raise_exit)\n")
                command += "\npathlib.Path('waiting').touch()\ntime.sleep(20)\n"
                argv = [sys.executable, "-c", runner, str(root / "drive"), "0", json.dumps(plan),
                        "/bin/sh", "-c", '"$1" -c "$2"; exit $?', "test-shell", sys.executable, command]
                with subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                      stderr=subprocess.PIPE) as process:
                    try:
                        def wait_for(name):
                            deadline = time.monotonic() + 3
                            while not (root / name).exists() and time.monotonic() < deadline:
                                if process.poll() is not None:
                                    self.fail(process.communicate()[1].decode())
                                time.sleep(.01)
                            self.assertTrue((root / name).exists())

                        self.assertTrue(ready.wait(3))
                        if not before_grant:
                            allow.set()
                            wait_for("waiting")
                        process.send_signal(signal.SIGINT if native else signal.SIGUSR1)
                        if before_grant:
                            if not native:
                                wait_for("signal-received")
                            allow.set()
                        _, stderr = process.communicate(timeout=5)
                        self.assertEqual(process.returncode, 130, stderr)
                        if before_grant and not native:
                            self.assertIn(b"[Cleanup incomplete]", stderr)
                        else:
                            self.assertFalse(stderr)
                    finally:
                        if process.poll() is None:
                            process.kill()
                service.join(2)
                self.assertEqual(messages, [SETUP_READY, COMMAND_NOT_STARTED if before_grant else TEARDOWN_COMPLETE])
                self.assertIs((root / "waiting").exists(), not before_grant)

    def test_native_signal_number_is_resolved_on_the_vm(self):
        import shlex
        from oncolab.cli import native_interrupt_command

        argv = shlex.split(native_interrupt_command("/private/mock-owner"))
        self.assertEqual(argv[:3], ["python3", "-I", "-c"])
        self.assertEqual(argv[3].splitlines()[-1],
                         "signal_process('/private/mock-owner', signals.SIGUSR1)")

    def test_targeted_sigint_uses_interactive_terminal_foreground_group(self):
        from unittest.mock import Mock, patch
        import signal
        from oncolab import remote, ssh_pipeline

        owner = remote.Lifecycle()
        owner.command = Mock(pid=41, poll=Mock(return_value=None))
        with (patch.object(remote.sys, "stdin", Mock(isatty=Mock(return_value=True), fileno=Mock(return_value=0))),
              patch.object(remote.os, "getpgid", return_value=41),
              patch.object(remote.os, "tcgetpgrp", return_value=82),
              patch.object(remote.os, "killpg") as kill):
            owner.interrupt(signal.SIGINT, None, targeted=True)
            kill.assert_called_once_with(82, signal.SIGINT)

        child = object.__new__(ssh_pipeline.CommandHandle)
        child.pid, child.fd, child.gone = 41, 9, False
        with (patch.object(ssh_pipeline.select, "select", return_value=([], [], [])),
              patch.object(ssh_pipeline.Path, "read_text", return_value="41 (shell) S 7 41 41 12 82"),
              patch.object(ssh_pipeline, "signal_command_group") as kill):
            child.send(signal.SIGINT, foreground=True)
            kill.assert_called_once_with(82, signal.SIGINT)

    def test_native_terminal_sigint_does_not_consume_later_targeted_sigint(self):
        import os
        import pty
        import signal
        import subprocess
        import sys
        import time
        from select import select
        from oncolab import remote

        child, terminal = pty.fork()
        if child == 0:
            owner = remote.Lifecycle()
            signal.signal(signal.SIGINT, owner.interrupt)
            signal.signal(signal.SIGUSR1, lambda *_: owner.interrupt(signal.SIGINT, None, targeted=True))
            payload = """
import signal, time
count = 0
def got_interrupt(*_):
    global count
    count += 1
    print("received", count, flush=True)
    if count == 2:
        raise SystemExit(130)
signal.signal(signal.SIGINT, got_interrupt)
print("started", flush=True)
time.sleep(8)
"""
            owner.command = subprocess.Popen([sys.executable, "-c", payload])
            os._exit(owner.command.wait())

        observed = bytearray()

        def expect(marker):
            deadline = time.monotonic() + 4
            while marker not in observed and time.monotonic() < deadline:
                if select([terminal], [], [], .1)[0]:
                    observed.extend(os.read(terminal, 4096))
            self.assertIn(marker, observed)

        try:
            expect(b"started")
            os.write(terminal, b"\x03")
            expect(b"received 1")
            os.kill(child, signal.SIGUSR1)
            expect(b"received 2")
            _, status = os.waitpid(child, 0)
            child = None
            self.assertEqual(os.waitstatus_to_exitcode(status), 130)
        finally:
            if child is not None:
                os.killpg(child, signal.SIGKILL)
                os.waitpid(child, 0)
            os.close(terminal)

    def test_native_sigint_during_spawn_does_not_run_payload_or_claim_clean_teardown(self):
        import io
        import json
        from pathlib import Path
        import signal
        import sys
        import tempfile
        from unittest.mock import Mock, patch

        from oncolab import remote
        from oncolab.ssh_pipeline import COMMAND_GRANT, SETUP_READY

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            plan = {"entrypoint": [], "workdir": directory, "mounts": {}, "setup": {},
                    "pipeline_local_grant": True, "lifecycle_socket": "private"}
            argv = ["remote", str(root / "drive"), "0", json.dumps(plan), "/usr/bin/touch", str(root / "ran")]
            peer = Mock(makefile=Mock(return_value=io.BytesIO(COMMAND_GRANT)))

            def interrupted_spawn(*args, **kwargs):
                signal.raise_signal(signal.SIGINT)
                self.fail("the launcher continued into a native spawn after SIGINT")

            with (patch("sys.argv", argv), patch.dict(remote.os.environ),
                  patch.object(remote.socket, "socket", return_value=peer),
                  patch.object(remote, "progress", return_value=0),
                  patch.object(remote, "enter_workdir"),
                  patch.object(remote.sp, "Popen", side_effect=interrupted_spawn),
                  patch.object(remote.Lifecycle, "cleanup") as teardown):
                self.assertEqual(remote.main(), 130)
            self.assertFalse((root / "ran").exists())
            teardown.assert_not_called()
            peer.sendall.assert_called_once_with(SETUP_READY)

    def test_native_pre_grant_ctrl_c_does_not_wait_for_teardown(self):
        import json
        import os
        from pathlib import Path
        import signal
        import subprocess
        import sys
        import tempfile
        import time

        with tempfile.TemporaryDirectory(prefix="oc-cancel-", dir="/tmp") as directory:
            root = Path(directory)
            plan = {"entrypoint": [], "workdir": directory, "mounts": {},
                    "pipeline_local_grant": True, "lifecycle_socket": str(root / "unused.sock"),
                    "setup": {"fail": {"argv": ["/usr/bin/false"], "needs": [], "description": "fail",
                                       "teardown": [sys.executable, "-c",
                                           "from pathlib import Path; import time; Path('teardown').touch(); time.sleep(4)"]}}}
            command = [sys.executable, "-c", "from oncolab import remote; raise SystemExit(remote.main())",
                       str(root / "drive"), "0", json.dumps(plan), "/usr/bin/true"]
            with subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                  stderr=subprocess.DEVNULL, start_new_session=True) as process:
                try:
                    deadline = time.monotonic() + 2
                    while not (root / "teardown").exists() and process.poll() is None and time.monotonic() < deadline:
                        time.sleep(.01)
                    self.assertTrue((root / "teardown").exists())
                    process.send_signal(signal.SIGINT)
                    self.assertEqual(process.wait(timeout=2), 130)
                finally:
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass

    def test_installed_cli_makes_one_account_bound_stop_after_serial_teardown(self):
        import os
        from pathlib import Path
        from shutil import which
        import subprocess
        import sys
        import tempfile

        from allocator_fixture import fake_colab

        with tempfile.TemporaryDirectory(prefix="oc-life-cli-", dir="/tmp") as directory:
            root = Path(directory)
            fake_colab(root)
            ssh = root / "ssh"
            ssh.write_text(f"#!{sys.executable}\n" + """
import json, os, shlex, sys
from pathlib import Path
args = sys.argv[1:]
root = Path(os.environ["XDG_CONFIG_HOME"])
if "-O" in args:
    raise SystemExit(0)
if "-M" in args:
    assert sys.stdin.buffer.read() == b""
    paths = args[args.index("-R") + 1]
    (root / "forward").write_text(paths.split(":", 1)[1])
    raise SystemExit(0)
parts = shlex.split(args[-1])
i = parts.index("-c")
source, _, color, plan, *command = parts[i + 1:]
config = json.loads(plan)
config["workdir"] = str(root)
config["lifecycle_socket"] = (root / "forward").read_text()
sys.argv = ["remote", str(root / "drive"), color, json.dumps(config), *command]
exec(source, {"__name__": "__main__", "__package__": None})
""")
            ssh.chmod(0o700)
            executable = which("oncolab")
            self.assertIsNotNone(executable)
            env = {**os.environ, "PATH": f"{root}:{os.environ['PATH']}",
                   "XDG_CONFIG_HOME": str(root), "ONCOLAB_PARALLEL_SETUP": "0",
                   "TEST_RELEASE_MARKER": str(root / "released")}
            run = subprocess.run([executable, "--", "/bin/cat"], input=b"piped input",
                                 capture_output=True, env=env, timeout=15)
            self.assertEqual((run.returncode, run.stdout, run.stderr), (0, b"piped input", b""))
            self.assertEqual((root / "released").read_text(), "stop\n")

            profile = root / "teardown-fails.toml"
            profile.write_text('[setup.fail]\nrun = ["false"]\nteardown = ["false"]\n')
            env["TEST_RELEASE_MARKER"] = str(root / "setup-failure-released")
            failure = subprocess.run([executable, "--config", str(profile), "--", "/bin/true"],
                                     capture_output=True, env=env, timeout=15)
            self.assertEqual(failure.returncode, 125, failure.stderr)
            self.assertIn(b"Teardown", failure.stderr)
            self.assertNotIn(b"colab sessions", failure.stderr)
            self.assertEqual((root / "setup-failure-released").read_text(), "stop\n")
