import asyncio
import errno
import fcntl
import os
import pty
import re
import select
import shutil
import signal
import struct
import subprocess
import sys
import tempfile
import termios
import time
import unittest
from pathlib import Path

from allocator_fixture import fake_colab, fake_runtime

from process_fixture import run_command, running_process, wait_pty_exit


class Terminal(unittest.IsolatedAsyncioTestCase):
    def fake_commands(self, root):
        oncolab = shutil.which("oncolab")
        self.assertIsNotNone(oncolab)
        fake_colab(root)
        ssh = root / "ssh"
        ssh.write_text(f"#!{sys.executable}\n" + r'''
import json, os, shlex, signal, subprocess, sys, time
from pathlib import Path
argv = sys.argv[1:]
if "-O" in argv:
    raise SystemExit(0)
if "-M" in argv:
    root = Path(os.environ["XDG_CONFIG_HOME"])
    for i, arg in enumerate(argv[:-1]):
        if arg == "-R" and argv[i + 1].endswith("/progress.sock"):
            remote, local = argv[i + 1].split(":", 1)
            (root / Path(remote).name).symlink_to(local)
    if os.environ.get("TEST_SSH_HANG"):
        # Model a wedged client plus a proxy that inherited SSH's stderr.
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        proxy = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
        (root / "hung-ssh").write_text(f"{os.getpid()} {proxy.pid}")
        while True:
            time.sleep(1)
    if mode := os.environ.get("TEST_SSH_RETRY"):
        log = root / "bootstrap-stores"
        count = len(log.read_text().splitlines()) if log.exists() else 0
        proxy = shlex.split(next(arg for arg in argv if arg.startswith("ProxyCommand=")))
        store = proxy[2]
        with log.open("a") as stream:
            print(store, file=stream)
        if count < 2 and mode in {"transient", "unknown"}:
            diagnosis = ("kex_exchange_identification: Connection closed by remote host"
                         if mode == "transient" else "redact me: token=secret-fixture")
            print(diagnosis, file=sys.stderr)
            raise SystemExit(255)
        if mode == "auth":
            print("root@colab-runtime: Permission denied (publickey).", file=sys.stderr)
            raise SystemExit(255)
        if mode == "gone":
            print("[colab] Error: No active sessions found. Create one with 'colab new'.", file=sys.stderr)
            raise SystemExit(255)
        if mode == "proxy-auth":
            assert proxy[-2] == "2>"
            log_path = Path(proxy[-1])
            assert log_path.stat().st_mode & 0o777 == 0o600
            log_path.write_text("x" * 50000 + "\n[colab] Server rejected pubkey: fixture-secret\n")
            print("kex_exchange_identification: Connection closed by remote host", file=sys.stderr)
            raise SystemExit(255)
    if os.environ.get("TEST_SSH_FAILURE"):
        raise SystemExit(255)
    assert not sys.stdin.buffer.read(), "SSH bootstrap consumed payload stdin"
    if os.environ.get("TEST_SSH_AUTH_PROMPT"):
        assert "BatchMode=yes" not in argv
        with open("/dev/tty") as terminal:
            (Path(os.environ["XDG_CONFIG_HOME"]) / "waiting-for-passphrase").touch()
            assert terminal.readline() == "fixture phrase\n"
    raise SystemExit(0)
if mode := os.environ.get("TEST_SERIAL_RETRY"):
    root = Path(os.environ["XDG_CONFIG_HOME"])
    if "-E" not in argv:
        raise SystemExit(0)
    attempts = root / "serial-attempts"
    count = int(attempts.read_text()) if attempts.exists() else 0
    attempts.write_text(str(count + 1))
    if count == 0:
        log = Path(argv[argv.index("-E") + 1])
        if mode == "stale":
            log.write_text("Control socket connect(/tmp/fixture-mux): Connection refused")
        elif mode == "missing" and '*:muxclient():*' in ' '.join(argv):
            log.write_text('debug1: mux.c:muxclient(): example: Control socket "/tmp/fixture-mux" does not exist')
        elif mode == "ambiguous":
            log.write_text("mux_client_request_session: read from master failed: Broken pipe")
        raise SystemExit(255)
    print("done")
    raise SystemExit(0)
parts = shlex.split(argv[-1])
if parts[:2] == ["python3", "-c"]:
    if os.environ.get("TEST_STAGE_INTERRUPT"):
        attempts = Path(os.environ["XDG_CONFIG_HOME"]) / "stage-attempted"
        if attempts.exists():
            raise SystemExit(0)
        attempts.touch()
        signal.signal(signal.SIGINT, signal.SIG_DFL)
        os.kill(os.getpid(), signal.SIGINT)
    time.sleep(.45)
    os.execv(sys.executable, [sys.executable, *parts[1:]])
if "-T" in argv:
    if os.environ.get("TEST_PAYLOAD_HANG"):
        Path(argv[argv.index("-E") + 1]).write_text("debug2: mux_client_request_session: master session id: 2")
        (Path(os.environ["XDG_CONFIG_HOME"]) / "payload-entered").write_text(str(os.getpid()))
        time.sleep(30)
    if shlex.split(argv[-1])[-1] == "fail-with-traceback":
        print("Traceback (most recent call last):\nRuntimeError: user failure", file=sys.stderr)
        raise SystemExit(19)
    if shlex.split(argv[-1])[-1] == "transport-255":
        Path(argv[argv.index("-E") + 1]).write_text("mux.c:mux_client_request_session():1982 (pid=8): "
                                                     "read from master failed: Broken pipe")
        raise SystemExit(255)
    if shlex.split(argv[-1])[-1] == "transport-lost":
        assert "LogLevel=ERROR" in argv
        assert any(arg.startswith("LogVerbose=") and "*:mux_client_request_session():*" in arg for arg in argv)
        Path(argv[argv.index("-E") + 1]).write_text("debug2: mux_client_request_session: master session id: 2\n"
                                                     "debug2: Control master terminated unexpectedly")
        raise SystemExit(255)
    if shlex.split(argv[-1])[-1] == "exit-255":
        Path(argv[argv.index("-E") + 1]).write_text("debug2: Received exit status from master 255")
        print("user output")
        print("mux_client_request_session: this is payload stderr", file=sys.stderr)
        raise SystemExit(255)
    sys.stdout.buffer.write(sys.stdin.buffer.read())
    raise SystemExit(0)
assert "-t" in argv and os.isatty(0)
if os.environ.get("TEST_FULL_TTY"):
    os.write(1, b"Z" * 8192)
    raise SystemExit(7)
os.environ["SSH_TTY"] = os.ttyname(0)
root = Path(os.environ["XDG_CONFIG_HOME"])
if os.environ.get("TEST_RETRY_INPUT"):
    first = root / "mux-starting"
    if not first.exists():
        first.touch()
        time.sleep(.65)
        Path(argv[argv.index("-E") + 1]).write_text("Control socket connect(/fixture): Connection refused")
        raise SystemExit(255)
if os.environ.get("TEST_PRETYPED"):
    import termios, tty
    time.sleep(.15)  # OpenSSH negotiates the terminal before it switches to raw mode.
    tty.setraw(0, termios.TCSANOW)
if os.environ.get("TEST_NO_EVENTS"):
    import termios, tty
    tty.setraw(0, termios.TCSANOW)
    (root / "ssh-raw-ready").touch()
if os.environ.get("TEST_TTY_TIMINGS") or os.environ.get("TEST_SSH_AUTH_PROMPT"):
    Path(argv[argv.index("-E") + 1]).write_text("debug2: mux_client_request_session: master session id: 2")
    (root / "ssh-preparing").touch()
    time.sleep(.65)  # Connected, but the runner has not sent its first event.
if os.environ.get("TEST_SSH_ESCAPE"):
    print("LOGIN_PROMPT ", end="", flush=True)
    assert sys.stdin.readline() == "~.\n"
    raise SystemExit(255)
if os.environ.get("TEST_BEFORE_RUNNER_INTERRUPT"):
    (root / "ssh-started").touch()
    time.sleep(30)
if os.environ.get("TEST_TTY_START_FAILURE"):
    print("oops", file=sys.stderr)
    raise SystemExit(7)
if os.environ.get("TEST_TTY_TIMINGS"):
    print("SSH_STARTUP_BANNER", flush=True)
assert parts[-1] == "arg with $ and spaces"
source, stage, color, plan, *_ = parts[5:]
config = json.loads(plan)
config["workdir"] = str(root)
if os.environ.get("TEST_NO_EVENTS") and "progress_socket" in config:
    config["progress_socket"] = "missing.sock"
if config.get("progress_socket"):
    config["progress_socket"] = str(root / Path(config["progress_socket"]).name)
if os.environ.get("TEST_TTY_SETUP_FAILURE"):
    config["setup"] = {
        "fail": {"description": "Failing test hook", "needs": [],
                 "argv": [sys.executable, "-c", "import sys,time; time.sleep(.35); "
                          "print('HOOK_FIRST', file=sys.stderr); print('HOOK_LAST', file=sys.stderr); "
                          "raise SystemExit(7)"]},
    }
# The VM has no terminal rendering library. Slow setup emits no periodic events.
sys.modules["prompt_toolkit"] = None
if os.environ.get("TEST_TTY_TIMINGS") and not config["setup"]:
    config["setup"] = {"quiet": {"description": "Quiet job", "needs": [], "argv": ["sleep", ".75"]}}
namespace = {"__name__": "fixture", "__package__": None}
exec(source, namespace)
from types import SimpleNamespace
# The first event was queued in transit. Subsequent job starts are current.
lag = iter((-3,))
namespace["time"] = SimpleNamespace(monotonic=lambda: time.monotonic() + 864000 + next(lag, 0))
# Keep the fixture prompt on stdout. With fd 2 redirected, Python
# can select a different input() path than it would on a real SSH PTY.
script = ('print("READY_FOR_TEST: ", end="", flush=True); '
          'assert input() == "passed through the tty"; print("PTY_ROUND_TRIP_OK")')
if os.environ.get("TEST_NO_EVENTS"):
    script = "import os; assert os.read(0, 1)==bytes([4]); " + script
if os.environ.get("TEST_TTY_RAW_OUTPUT"):
    script = "import os, tty; tty.setraw(0); os.write(1, b'RAW_FIRST\\nRAW_LAST\\r\\r\\n'); raise SystemExit(19)"
else:
    if config.get("has_env"):
        script = ("import fcntl, struct, termios; "
                  "assert struct.unpack('4H', fcntl.ioctl(0, termios.TIOCGWINSZ, bytes(8))) == (24,80,720,480); "
                  "assert os.environ['SAVED_TTY']==os.ttyname(0); " + script)
    script = ("import os; assert os.environ['TERM']=='xterm-256color' and "
              "os.environ['SSH_TTY']==os.ttyname(0); " + script)
sys.argv = ["-c", stage, color, json.dumps(config), sys.executable, "-c", script]
raise SystemExit(namespace["main"]())
''')
        ssh.chmod(0o755)
        env = dict(os.environ, PATH=f"{root}:{os.environ['PATH']}", NO_COLOR="1",
                   TERM="xterm-256color", XDG_CONFIG_HOME=str(root), **fake_runtime(root))
        return oncolab, env

    async def test_installed_cli_preserves_piped_stdin(self):
        with tempfile.TemporaryDirectory() as tmp:
            oncolab, env = self.fake_commands(Path(tmp))
            data = b"payload stdin\n"
            result = await run_command([oncolab, "--", "cat"], env=env, input=data,
                                    timeout=12)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout, data)

    async def test_failed_ssh_releases_vm_even_when_stderr_is_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            oncolab, env = self.fake_commands(root)
            released = root / "released"
            env.update(TEST_SSH_FAILURE="1", TEST_RELEASE_MARKER=str(released))
            reader, writer = os.pipe()
            os.close(reader)
            try:
                result = await run_command([oncolab, "--attempts", "1", "--", "true"], env=env, stdin=subprocess.DEVNULL,
                                        stdout=subprocess.PIPE, stderr=writer, timeout=8)
            finally:
                os.close(writer)
            self.assertEqual(result.returncode, 255)
            self.assertTrue(released.is_file())

    async def test_ssh_retry_uses_same_vm_and_auth_errors_stop(self):
        for mode, attempts, expected_calls, succeeded, message in (
            ("transient", "0", 3, True, b""),
            ("unknown", "0", 3, True, b""),
            ("transient", "2", 2, False, b"The SSH connection closed."),
            ("auth", "0", 1, False, b"check your SSH key"),
            ("gone", "0", 1, False, b"Colab no longer has an active session"),
            ("proxy-auth", "0", 1, False, b"Colab rejected your public key"),
        ):
            with self.subTest(mode=mode, attempts=attempts), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                oncolab, env = self.fake_commands(root)
                released = root / "released"
                env.update(TEST_SSH_RETRY=mode, COLAB_CLI_RETRY_BACKOFF="0", TEST_RELEASE_MARKER=str(released))
                result = await run_command([oncolab, "--attempts", attempts, "--", "cat"], env=env, input=b"hello\n",
                                        timeout=20)
                self.assertEqual(result.returncode, 0 if succeeded else 255, result.stderr)
                self.assertEqual(result.stdout, b"hello\n" if succeeded else b"")
                self.assertTrue(released.is_file())
                stores = (root / "bootstrap-stores").read_text().splitlines()
                self.assertEqual(len(stores), expected_calls)
                self.assertEqual(len(set(stores)), 1)
                if succeeded:
                    self.assertEqual(result.stderr, b"")
                else:
                    self.assertIn(message, result.stderr)
                self.assertNotIn(b"fixture-secret", result.stderr)

    async def test_serial_retries_only_confirmed_control_socket_loss(self):
        for mode, budget, count, status in (
            ("missing", 2, 2, 0), ("stale", 2, 2, 0),
            ("stale", 1, 1, 255), ("ambiguous", 2, 1, 255),
        ):
            with self.subTest(mode=mode, budget=budget), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                oncolab, env = self.fake_commands(root)
                env.update(TEST_SERIAL_RETRY=mode, COLAB_CLI_RETRY_BACKOFF="0",
                           TEST_RELEASE_MARKER=str(root / "released"))
                result = await run_command([oncolab, "--timings", "--attempts", str(budget), "--", "true"], env=env,
                                        stdin=subprocess.DEVNULL, timeout=15)
                self.assertEqual(result.returncode, status, result.stderr)
                self.assertEqual((root / "serial-attempts").read_text(), str(count))
                self.assertEqual(result.stderr.count("✓ Connecting via SSH".encode()), 1, result.stderr)
                self.assertEqual(result.stderr.count("Connecting via SSH…".encode()), 1, result.stderr)
                self.assertEqual(result.stdout, b"done\n" if not status else b"")
                self.assertTrue((root / "released").is_file())

    async def test_interactive_ssh_timing_reports_refused_and_unconfirmed_entry(self):
        for mode in ("stale", "ambiguous"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                oncolab, env = self.fake_commands(root)
                env.update(TEST_SERIAL_RETRY=mode, COLAB_CLI_RETRY_BACKOFF="0")
                master, slave = pty.openpty()
                try:
                    result = await run_command([oncolab, "--timings", "--attempts", "1", "--", "true"], env=env,
                                            stdin=slave, stdout=slave, stderr=subprocess.PIPE, timeout=12)
                finally:
                    os.close(slave)
                    os.close(master)
                self.assertEqual(result.returncode, 255, result.stderr)
                self.assertEqual(result.stderr.count("Connecting via SSH…".encode()), 1)
                self.assertIn("✓ Connecting via SSH…".encode(), result.stderr)
                self.assertIn("✗ Starting remote setup…".encode(), result.stderr)

    async def test_ctrl_c_during_unlimited_ssh_backoff_releases_vm(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            oncolab, env = self.fake_commands(root)
            released = root / "released"
            env.update(TEST_SSH_RETRY="unknown", TEST_SSH_FAILURE="1", COLAB_CLI_RETRY_BACKOFF="120",
                       TEST_RELEASE_MARKER=str(released))
            async with running_process([oncolab, "--timings", "--attempts", "0", "--", "true"], env=env,
                                  stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
                log = root / "bootstrap-stores"
                stop = time.monotonic() + 4
                while not log.exists() and proc.returncode is None and time.monotonic() < stop:
                    await asyncio.sleep(.02)
                self.assertTrue(log.exists())
                await asyncio.sleep(.3)  # Let the fake SSH exit and the retry backoff begin.
                proc.send_signal(signal.SIGINT)
                output, errors = await asyncio.wait_for(proc.communicate(), 5)
                self.assertEqual((proc.returncode, output), (130, b""))
                rows = errors.decode().splitlines()
                self.assertTrue(rows[0].startswith("✓ Creating Colab VM…"))
                self.assertEqual(len(rows), 3)
                self.assertTrue(rows[1].startswith("✗ Connecting via SSH…"))
                self.assertEqual(rows[2], "[cancelled]")
                self.assertTrue(released.is_file())
                self.assertEqual(len(log.read_text().splitlines()), 1)

    async def test_interrupted_staging_does_not_retry_or_dispatch(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            oncolab, env = self.fake_commands(root)
            env.update(TEST_STAGE_INTERRUPT="1", COLAB_CLI_RETRY_BACKOFF="0", TEST_RELEASE_MARKER=str(root / "released"))
            result = await run_command([oncolab, "--attempts", "2", "--env", "VALUE=one", "--", "cat"],
                                       env=env, input=b"payload ran", timeout=10)
            self.assertEqual((result.returncode, result.stdout), (130, b""))
            self.assertTrue((root / "stage-attempted").exists())
            self.assertTrue((root / "released").exists())

    async def test_abort_while_interactive_output_is_full(self):
        from contextlib import ExitStack
        from unittest.mock import AsyncMock, Mock, patch
        from oncolab.cli import interactive_ssh, open_progress_terminal

        for reason, expected in (("copy", 1), ("disconnect", 255), ("hangup", 37)):
            with self.subTest(reason=reason), ExitStack() as resources:
                master, slave = pty.openpty()
                outer = resources.enter_context(os.fdopen(master, "rb", buffering=0))
                terminal = resources.enter_context(os.fdopen(slave, "rb", buffering=0))
                resources.enter_context(patch("sys.stdin", terminal))
                resources.enter_context(patch("os.ttyname", return_value=os.ttyname(slave)))
                channels = open_progress_terminal(resources)
                with self.assertRaises(BlockingIOError):
                    while True:
                        os.write(channels[0], b"x" * 4096)
                failure = None
                display = Mock(finish_display=AsyncMock())
                script = "import time; print('B' * 8192, flush=True); "
                if reason == "copy":
                    failure = asyncio.get_running_loop().create_future()
                    display.pause_display.side_effect = lambda: failure.done() or failure.set_result("input disappeared")
                    script += "time.sleep(30)"
                elif reason == "hangup":
                    display.pause_display.side_effect = outer.close
                    script = ("import os, signal\nsignal.signal(signal.SIGHUP, signal.SIG_IGN)\n"
                              "try:\n while True: os.write(1, b'Z' * 8192)\nexcept OSError: raise SystemExit(37)")
                else:
                    script += "raise SystemExit(255)"
                with tempfile.TemporaryDirectory() as tmp:
                    log = Path(tmp) / "ssh.log"
                    log.write_bytes(b"Control master terminated unexpectedly" if reason == "disconnect" else b"")
                    cmd = [sys.executable, "-c", script]
                    code, _, _ = await asyncio.wait_for(interactive_ssh(cmd, failure, b"HANDOFF", display, channels, log, None), 3)
                    self.assertEqual(code, expected)

    async def test_vm_release_precedes_drain_of_completed_ssh_output(self):
        for close_terminal in (False, True):
            with self.subTest(close_terminal=close_terminal), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                oncolab, env = self.fake_commands(root)
                released = root / "released"
                env.update(TEST_FULL_TTY="1", TEST_RELEASE_MARKER=str(released))
                master, slave = pty.openpty()
                try:
                    termios.tcflow(slave, termios.TCOOFF)
                    async with running_process([oncolab, "--", "true"], env=env, stdin=slave, stdout=slave,
                                               stderr=subprocess.DEVNULL) as proc:
                        try:
                            async with asyncio.timeout(6):
                                while not released.exists():
                                    await asyncio.sleep(.02)
                        finally:
                            if close_terminal:
                                os.close(master)
                                master = None
                            else:
                                termios.tcflow(slave, termios.TCOON)
                        self.assertEqual(await asyncio.wait_for(proc.wait(), 6), 7)
                        if close_terminal:
                            continue
                        os.set_blocking(master, False)
                        output = bytearray()
                        with self.assertRaises(BlockingIOError):
                            while True:
                                output.extend(os.read(master, 65536))
                        self.assertIn(b"Z" * 8192, output)
                finally:
                    os.close(slave)
                    if master is not None:
                        os.close(master)

    async def test_full_terminal_does_not_prevent_vm_release(self):
        for stream in ("stdout", "stderr"):
            with self.subTest(stream=stream), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                oncolab, env = self.fake_commands(root)
                env.pop("NO_COLOR")
                env["TEST_RELEASE_MARKER"] = str(root / "released")
                if stream == "stdout":
                    env.update(TEST_SSH_RETRY="unknown", TEST_SSH_FAILURE="1", COLAB_CLI_RETRY_BACKOFF="120")
                    marker = root / "bootstrap-stores"
                else:
                    env["TEST_PAYLOAD_HANG"] = "1"
                    marker = root / "payload-entered"
                master, slave = pty.openpty()
                writer = os.open(os.ttyname(slave), os.O_WRONLY | os.O_NONBLOCK)
                try:
                    async with running_process(
                        [oncolab, "--attempts", "0", "--", "true"], env=env, stdin=subprocess.DEVNULL,
                        stdout=slave if stream == "stdout" else subprocess.DEVNULL,
                        stderr=slave if stream == "stderr" else subprocess.DEVNULL,
                    ) as proc:
                        deadline = time.monotonic() + 5
                        while not marker.exists() and time.monotonic() < deadline:
                            await asyncio.sleep(.02)
                        self.assertTrue(marker.exists())
                        with self.assertRaises(BlockingIOError):
                            while True:
                                os.write(writer, b"x" * 1024)
                        proc.send_signal(signal.SIGTERM)
                        self.assertEqual(await asyncio.wait_for(proc.wait(), 6), 143)
                        self.assertTrue((root / "released").exists())
                finally:
                    for fd in (writer, slave, master):
                        os.close(fd)

    async def test_launcher_releases_owned_vm_on_soft_termination(self):
        for number, closed in ((signal.SIGINT, False), (signal.SIGTERM, False),
                               (signal.SIGHUP, False), (signal.SIGQUIT, False), (signal.SIGTERM, True)):
            with self.subTest(number=number, closed_stderr=closed), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                oncolab, env = self.fake_commands(root)
                released = root / "released"
                env.update(TEST_PAYLOAD_HANG="1", TEST_RELEASE_MARKER=str(released))
                command = [oncolab, "--", "true"]
                if closed:
                    command = ["/bin/sh", "-c", 'exec "$@" 2>&-', "fixture", *command]
                async with running_process(command, env=env, stdin=subprocess.DEVNULL,
                                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as proc:
                    deadline = time.monotonic() + 8
                    while not (root / "payload-entered").exists() and time.monotonic() < deadline:
                        await asyncio.sleep(.02)
                    self.assertTrue((root / "payload-entered").exists())
                    proc.send_signal(number)
                    code = await asyncio.wait_for(proc.wait(), 6)
                    self.assertTrue(released.is_file())
                    self.assertEqual(code, 128 + number)

    async def test_cancel_during_ssh_agent_probe_stops_vm(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            oncolab, env = self.fake_commands(root)
            env.update(HOME=str(root), TEST_RELEASE_MARKER=str(root / "released"))
            (root / ".ssh").mkdir()
            (root / ".ssh" / "id_ed25519.pub").write_text("ssh-ed25519 fixture")
            probe = root / "probe"
            ssh_add = root / "ssh-add"
            ssh_add.write_text(f"#!{sys.executable}\nfrom pathlib import Path\n"
                               f"Path({str(probe)!r}).touch()\nimport time; time.sleep(10)\n")
            ssh_add.chmod(0o755)
            master, slave = pty.openpty()
            try:
                async with running_process([oncolab, "--attempts", "1", "--", "true"],
                                      env=env, stdin=slave, stdout=slave, stderr=subprocess.PIPE) as proc:
                    deadline = time.monotonic() + 6
                    while not probe.exists() and time.monotonic() < deadline and proc.returncode is None:
                        await asyncio.sleep(.01)
                    self.assertTrue(probe.exists())
                    proc.send_signal(signal.SIGINT)
                    self.assertEqual(await asyncio.wait_for(proc.wait(), 4), 130)
                    self.assertTrue((root / "released").exists())
            finally:
                os.close(master)
                os.close(slave)

    async def test_process_group_termination_does_not_interrupt_release(self):
        for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            with self.subTest(number=number), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                oncolab, env = self.fake_commands(root)
                ready, done = root / "releasing", root / "released"
                env.update(TEST_RELEASE_READY=str(ready), TEST_RELEASE_MARKER=str(done),
                           TEST_SSH_FAILURE="1", COLAB_CLI_RETRY_BACKOFF="0")
                async with running_process([oncolab, "--", "true"], env=env, start_new_session=True,
                                      stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                      stderr=subprocess.DEVNULL) as proc:
                    deadline = time.monotonic() + 5
                    while not ready.exists() and time.monotonic() < deadline:
                        await asyncio.sleep(.01)
                    self.assertTrue(ready.exists())
                    os.killpg(proc.pid, number)
                    self.assertEqual(await asyncio.wait_for(proc.wait(), 5), 128 + number)
                    self.assertTrue(done.exists())

    async def test_targeted_sigint_during_inflight_ssh_reaps_client_and_releases_vm(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            oncolab, env = self.fake_commands(root)
            released = root / "released"
            env.update(TEST_SSH_HANG="1", TEST_RELEASE_MARKER=str(released))
            async with running_process([oncolab, "--attempts", "0", "--", "true"], env=env,
                                  stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
                ssh_pid = proxy_pid = None
                try:
                    marker = root / "hung-ssh"
                    deadline = time.monotonic() + 8
                    while time.monotonic() < deadline and proc.returncode is None:
                        if marker.exists() and (pids := marker.read_text().split()):
                            ssh_pid, proxy_pid = map(int, pids)
                            break
                        await asyncio.sleep(.02)
                    self.assertIsNotNone(ssh_pid)
                    # Signal oncolab only, not the terminal's process group.
                    proc.send_signal(signal.SIGINT)
                    output, errors = await asyncio.wait_for(proc.communicate(), 8)
                    self.assertEqual((proc.returncode, output, errors), (130, b"", b"[cancelled]\n"))
                    self.assertTrue(released.is_file())
                    with self.assertRaises(ProcessLookupError):
                        os.kill(ssh_pid, 0)
                finally:
                    for pid in (ssh_pid, proxy_pid):
                        if pid is not None:
                            try:
                                os.kill(pid, signal.SIGKILL)
                            except ProcessLookupError:
                                pass

    async def test_interrupted_command_does_not_mark_established_ssh_failed(self):
        for direct_ssh in (False, True):
            with self.subTest(direct_ssh=direct_ssh), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                oncolab, env = self.fake_commands(root)
                released = root / "released"
                env.update(TEST_PAYLOAD_HANG="1", TEST_RELEASE_MARKER=str(released))
                async with running_process([oncolab, "--timings", "--", "true"], env=env,
                                      stdin=subprocess.DEVNULL, stderr=subprocess.PIPE) as proc:
                    marker = root / "payload-entered"
                    deadline = time.monotonic() + 5
                    while proc.returncode is None and time.monotonic() < deadline:
                        if marker.exists() and (pid := marker.read_text()):
                            break
                        await asyncio.sleep(.02)
                    else:
                        self.fail("fixture SSH did not start")
                    if direct_ssh:
                        os.kill(int(pid), signal.SIGKILL)
                    else:
                        proc.send_signal(signal.SIGINT)
                    _, stderr = await asyncio.wait_for(proc.communicate(), 8)
                self.assertEqual(proc.returncode, 137 if direct_ssh else 130, stderr)
                self.assertIn("✓ Connecting via SSH…".encode(), stderr)
                self.assertTrue(released.exists())

    async def test_command_traceback_passes_through(self):
        with tempfile.TemporaryDirectory() as tmp:
            oncolab, env = self.fake_commands(Path(tmp))
            result = await run_command([oncolab, "--", "fail-with-traceback"], env=env,
                                    stdin=subprocess.DEVNULL, timeout=12)
            self.assertEqual(result.returncode, 19)
            self.assertEqual(result.stderr, b"Traceback (most recent call last):\nRuntimeError: user failure\n")

    async def test_payload_exit_255_does_not_add_a_diagnostic(self):
        with tempfile.TemporaryDirectory() as tmp:
            oncolab, env = self.fake_commands(Path(tmp))
            result = await run_command([oncolab, "--timings", "--", "exit-255"], env=env,
                                    stdin=subprocess.DEVNULL, timeout=12)
            self.assertEqual((result.returncode, result.stdout), (255, b"user output\n"))
            self.assertTrue(result.stderr.endswith(b"mux_client_request_session: this is payload stderr\n"))
            self.assertNotIn("✗ Setting up…".encode(), result.stderr)

    async def test_ssh_exit_255_with_native_error_reports_recovery(self):
        for name, explanation in (
            ("transport-255", "The SSH session could not be opened."),
            ("transport-lost", "The SSH connection closed before reporting an exit status."),
        ):
            with self.subTest(name=name), tempfile.TemporaryDirectory() as tmp:
                oncolab, env = self.fake_commands(Path(tmp))
                result = await run_command([oncolab, "--attempts", "0", "--", name], env=env,
                                        stdin=subprocess.DEVNULL, timeout=12)
                self.assertEqual((result.returncode, result.stdout), (255, b""))
                self.assertEqual(result.stderr, f"[SSH connection failed] {explanation}\n".encode())

    def test_delayed_ssh_handoff(self):
        for outcome in ("success", "failure", "interrupt", "raw", "setup-failure", "timings", "failed-timings", "no-events", "escape", "inherited-tty", "write-only-tty", "pretyped", "retry-input"):
            with self.subTest(outcome=outcome), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                oncolab, env = self.fake_commands(root)
                if outcome == "failure":
                    env["TEST_TTY_START_FAILURE"] = "1"
                    env.pop("NO_COLOR", None)
                if outcome == "interrupt":
                    env["TEST_BEFORE_RUNNER_INTERRUPT"] = "1"
                if outcome == "retry-input":
                    env.update(TEST_RETRY_INPUT="1", COLAB_CLI_RETRY_BACKOFF="0")
                if outcome == "pretyped":
                    env["TEST_PRETYPED"] = "1"
                if outcome == "escape":
                    env["TEST_SSH_ESCAPE"] = "1"
                if outcome == "raw":
                    env["TEST_TTY_RAW_OUTPUT"] = "1"
                if outcome in ("setup-failure", "failed-timings"):
                    env["TEST_TTY_SETUP_FAILURE"] = "1"
                if outcome == "success":
                    env.update(TEST_SSH_AUTH_PROMPT="1", HOME=str(root), PYTHONIOENCODING="ascii")
                if outcome == "timings":
                    (root / "oncolab").mkdir(exist_ok=True)
                    (root / "oncolab/config.toml").write_text('[env]\nSAVED_TTY = "${SSH_TTY}"\n')
                if outcome == "no-events":
                    env["TEST_NO_EVENTS"] = "1"
                timings = outcome in ("timings", "failed-timings", "no-events", "write-only-tty")
                if timings:
                    env["TEST_TTY_TIMINGS"] = "1"
                    import socket

                    with socket.socket(socket.AF_UNIX) as probe:
                        try:
                            probe.bind(str(root / "socket-test"))
                        except OSError as exc:
                            if exc.errno in (errno.EPERM, errno.EACCES):
                                self.skipTest("sandbox does not allow Unix sockets")
                            raise
                pid, fd = pty.fork()
                if not pid:
                    fcntl.ioctl(0, termios.TIOCSWINSZ, struct.pack("HHHH", 24, 80, 720, 480))
                    if outcome in ("inherited-tty", "write-only-tty"):
                        # Already-open terminal descriptors still work after
                        # permission to open the slave node is withdrawn.
                        os.chmod(os.ttyname(0), 0o200 if outcome == "write-only-tty" else 0)
                    extra = []
                    if timings:
                        stderr = os.open(root / "diagnostics", os.O_WRONLY | os.O_CREAT, 0o600)
                        os.dup2(stderr, 2)
                        os.close(stderr)
                        extra = ["--timings"]
                    os.execve(oncolab, [oncolab, *extra, "--", "example", "arg with $ and spaces"], env)
                output = bytearray()
                deadline = time.monotonic() + 12
                answered = outcome == "pretyped"
                if answered:
                    os.write(fd, b"passed through the tty\n")
                auth_answered = False
                interrupted = False
                eof_sent = False
                try:
                    while time.monotonic() < deadline:
                        if outcome == "retry-input" and not answered and (root / "mux-starting").exists():
                            os.write(fd, b"passed through the tty\n")
                            answered = True
                        if not eof_sent and (root / "ssh-raw-ready").exists():
                            os.write(fd, b"\x04")
                            eof_sent = True
                            continue
                        if not interrupted and (root / "ssh-started").exists():
                            os.kill(pid, signal.SIGINT)
                            interrupted = True
                        if not auth_answered and (root / "waiting-for-passphrase").exists():
                            os.write(fd, b"fixture phrase\n")
                            auth_answered = True
                        if not select.select([fd], [], [], .25)[0]:
                            continue
                        try:
                            fragment = os.read(fd, 8192)
                        except OSError as exc:
                            if exc.errno != errno.EIO:
                                raise
                            break
                        if not fragment:
                            break
                        output.extend(fragment)
                        if outcome == "escape" and not answered and b"LOGIN_PROMPT " in output:
                            os.write(fd, b"~.\n")
                            answered = True
                        if not answered and (b"READY_FOR_TEST" in output or
                                             (outcome == "timings" and (root / "ssh-preparing").exists() or outcome == "no-events" and eof_sent)
                                             and b"Starting remote setup" in output):
                            os.write(fd, b"passed through the tty\n")
                            answered = True
                    else:
                        self.fail(f"PTY timed out: {output!r}")
                    status = asyncio.run(wait_pty_exit(pid))
                    pid = None
                    if outcome in ("success", "timings"):
                        frames = re.findall(rb"Starting remote setup[^\r\n]*?(\d+\.\ds)", output)
                        self.assertGreaterEqual(len(set(frames)), 2, output)
                        self.assertIn(b"Setting up", output[:output.index(b"Starting remote setup")])

                    expected = {"success": 0, "failure": 7, "interrupt": 130, "raw": 19,
                                "setup-failure": 7, "timings": 0, "failed-timings": 7, "no-events": 0, "escape": 255, "inherited-tty": 0, "write-only-tty": 0, "pretyped": 0, "retry-input": 0}[outcome]
                    self.assertEqual(status, expected, output)
                    if outcome == "success":
                        self.assertTrue(auth_answered, output)
                        self.assertIn(b"PTY_ROUND_TRIP_OK", output)
                    elif outcome == "retry-input":
                        self.assertIn(b"PTY_ROUND_TRIP_OK", output)
                    elif outcome == "pretyped":
                        self.assertIn(b"PTY_ROUND_TRIP_OK", output)
                        self.assertEqual(output.count(b"passed through the tty"), 1, output)
                    elif outcome in ("inherited-tty", "write-only-tty"):
                        if outcome == "write-only-tty":
                            self.assertIn(b"Quiet job", output)
                        self.assertIn(b"PTY_ROUND_TRIP_OK", output)
                    elif outcome == "escape":
                        self.assertTrue(answered)
                    elif outcome == "no-events":
                        self.assertIn(b"PTY_ROUND_TRIP_OK", output)
                        self.assertNotIn("✗ Setting up…", (root / "diagnostics").read_text())
                    elif outcome == "failed-timings":
                        diagnostics = (root / "diagnostics").read_text()
                        self.assertRegex(diagnostics, r"✗ Setting up… +\d+\.\ds\n  ✓ Starting remote setup… +\d+\.\ds\n  ✗ Failing test hook +\d+\.\ds")
                        self.assertIn("[Setup failed] Failing test hook (exit 7).", diagnostics)
                    elif outcome == "timings":
                        frames = re.findall(rb"Quiet job[^\r\n]*?(0\.\ds)", output)
                        self.assertGreaterEqual(len(set(frames)), 2, output)
                        self.assertIn(b"PTY_ROUND_TRIP_OK", output)
                        self.assertEqual(output.count(b"passed through the tty"), 1, output)
                        # SSH lines start below the erased live display.
                        banner = output.index(b"SSH_STARTUP_BANNER")
                        self.assertRegex(output[:banner], rb"\x1b\[J(?:\x1b\[[0-9;]*m)*$")
                        self.assertLess(banner, output.index(b"READY_FOR_TEST"))
                        self.assertNotIn("✓ Creating Colab VM…".encode(), output)
                        diagnostics = (root / "diagnostics").read_text()
                        startup = float(re.search(r"✓ Starting remote setup… +(\d+\.\d)s", diagnostics)[1])
                        total = float(re.search(r"✓ Setting up… +(\d+\.\d)s", diagnostics)[1])
                        self.assertGreaterEqual(startup, 1.0)  # Includes staged data and runner startup.
                        self.assertGreaterEqual(total, startup + .6)
                        for phase in ("Creating Colab VM…", "Connecting via SSH…", "Setting up…"):
                            self.assertIn("✓ " + phase, diagnostics)
                    elif outcome == "failure":
                        self.assertTrue(output.endswith(b"oops\r\n"), output)
                    elif outcome == "setup-failure":
                        self.assertRegex(output, rb"(?s)Failing test hook.*?\x1b\[J[^\r\n]*HOOK_FIRST\r\n"
                                                 rb"HOOK_LAST\r\n\[Setup failed\] Failing test hook \(exit 7\).")
                        self.assertNotIn(b"READY_FOR_TEST", output)
                    elif outcome == "raw":
                        self.assertTrue(output.endswith(b"RAW_FIRST\nRAW_LAST\r\r\n"), output)
                    else:
                        self.assertIn(b"[cancelled]", output)
                finally:
                    os.close(fd)
                    if pid:
                        os.kill(pid, signal.SIGKILL)
                        asyncio.run(wait_pty_exit(pid))
