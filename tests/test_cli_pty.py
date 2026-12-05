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
from contextlib import contextmanager
from pathlib import Path

from allocator_fixture import fake_colab, fake_runtime

from process_fixture import forked_pty, read_pty, wait_file, run_command, running_process, wait_pty_exit


class Terminal(unittest.IsolatedAsyncioTestCase):
    @contextmanager
    def launch_fixture(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            yield root, *self.fake_commands(root)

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
import asyncio, socket
root = Path(os.environ["XDG_CONFIG_HOME"])
transport = root / "ssh-transport.json"
if "-fN" in argv:
    if os.environ.get("TEST_MASTER_SIGNAL") and not transport.exists():
        transport.touch()
        os.kill(os.getpid(), signal.SIGKILL)
    transport.write_text(json.dumps(argv[:argv.index("-fN")]))
    raise SystemExit(0)
if transport.exists():
    argv = json.loads(transport.read_text()) + argv
log_path = Path(argv[argv.index("-E") + 1])
if os.environ.get("TEST_SSH_HANG"):
    # Model a wedged client plus a proxy that inherited SSH's stderr.
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    proxy = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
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
        log_path.write_text(diagnosis)
        raise SystemExit(255)
    if mode == "direct-prompt":
        if count == 0:
            with open("/dev/tty") as terminal:
                print("passphrase: ", file=sys.stderr, end="", flush=True)
                assert terminal.readline() == "fixture phrase\n"
        raise SystemExit(255)
    if mode == "auth":
        key = "/long-path" * 60 + "/id_ed25519"
        log_path.write_text(f'Load key "{key}": invalid format\nroot@colab-runtime: Permission denied (publickey).')
        raise SystemExit(255)
    if mode in ("proxy-auth", "proxy-renamed"):
        async def run_proxy():
            command = next(arg.removeprefix("ProxyCommand=") for arg in argv if arg.startswith("ProxyCommand="))
            proxy = await asyncio.create_subprocess_shell(command)
            assert await proxy.wait() == 1
        asyncio.run(run_proxy())
        raise SystemExit(255)
if os.environ.get("TEST_SSH_FAILURE"):
    raise SystemExit(255)
if os.environ.get("TEST_SSH_AUTH_PROMPT"):
    assert "BatchMode=yes" not in argv
    print("Passphrase: ", end="", flush=True)
    with open("/dev/tty") as terminal:
        (Path(os.environ["XDG_CONFIG_HOME"]) / "waiting-for-passphrase").touch()
        assert terminal.readline() == "fixture phrase\n"
pipe = next(arg.split()[-1] for arg in argv if arg.startswith("LocalCommand="))
Path(pipe).write_text("1")
if os.environ.get("TEST_RUNNER_INTERRUPT"):
    (root / "interrupted").touch()
    raise SystemExit(130)
mode = os.environ.get("TEST_SERIAL_RETRY")
if mode:
    attempts = root / "serial-attempts"
    count = int(attempts.read_text()) if attempts.exists() else 0
    attempts.write_text(str(count + 1))
    if mode == "no-plan":
        raise SystemExit(0)
    if mode == "signal":
        log_path.write_text("last SSH diagnostic")
        os.kill(os.getpid(), signal.SIGTERM)
    if count == 0 and mode in ("before", "read-ahead"):
        if mode == "before":
            log_path.write_text("mux_client_request_session: session request failed: Session open refused by peer")
        else:
            assert sys.stdin.buffer.read() == b"piped input"
        raise SystemExit(255)
if os.environ.get("TEST_RETRY_INPUT"):
    first = root / "ssh-starting"
    if not first.exists():
        first.touch()
        time.sleep(.65)
        log_path.write_text("untranslated SSH diagnostic")
        raise SystemExit(255)
parts = shlex.split(argv[-1].splitlines()[-1])
plan_socket = next(arg.split(":")[1] for arg in argv if arg.endswith("/plan.sock"))
sock = socket.socket(socket.AF_UNIX)
sock.connect(plan_socket)
stream = sock.makefile("rb", buffering=0)
size = int(stream.readline())
with sock.makefile("rb") as data:
    config = json.loads(data.read(size))
if mode == "no-ack":
    raise SystemExit(0)
sock.sendall(b"1")
if mode:
    if mode == "killed":
        raise SystemExit(137)
    if mode == "after":
        raise SystemExit(255)
    print("done")
    raise SystemExit(0)
command = config["command_data"][0]
if "-T" in argv:
    if os.environ.get("TEST_PAYLOAD_HANG"):
        (Path(os.environ["XDG_CONFIG_HOME"]) / "payload-entered").write_text(str(os.getpid()))
        time.sleep(30)
    if command[-1] == "fail-with-traceback":
        print("Traceback (most recent call last):\nRuntimeError: user failure", file=sys.stderr)
        raise SystemExit(19)
    if command[-1] == "transport-255":
        log_path.write_text("Connection reset by peer")
        raise SystemExit(255)
    if command[-1] == "transport-lost":
        log_path.write_text("Connection closed by remote host")
        raise SystemExit(255)
    if command[-1] == "exit-255":
        log_path.write_text("an OpenSSH notice from before the command")
        print("user output")
        print("mux_client_request_session: this is payload stderr", file=sys.stderr)
        raise SystemExit(255)
    sys.stdout.buffer.write(sys.stdin.buffer.read())
    raise SystemExit(0)
assert "-t" in argv and os.isatty(0)
if os.environ.get("TEST_FULL_TTY"):
    sock.sendall(b'["exit",255]\n')
    assert stream.read(1) == b"1"
    os.write(1, b"COMPLETED_OUTPUT")
    raise SystemExit(255)
os.environ["SSH_TTY"] = os.ttyname(0)
root = Path(os.environ["XDG_CONFIG_HOME"])
if os.environ.get("TEST_PRETYPED"):
    import termios, tty
    time.sleep(.15)  # OpenSSH negotiates the terminal before it switches to raw mode.
    tty.setraw(0, termios.TCSANOW)
if os.environ.get("TEST_NO_EVENTS"):
    import termios, tty
    tty.setraw(0, termios.TCSANOW)
    (root / "ssh-raw-ready").touch()
if os.environ.get("TEST_TTY_TIMINGS") or os.environ.get("TEST_SSH_AUTH_PROMPT"):
    # This fixture shares the SSH client and payload tty. Signal native tty
    # ownership while retaining remote-style echo for the simulated payload.
    import termios
    modes = termios.tcgetattr(0)
    modes[3] ^= termios.ECHOCTL
    termios.tcsetattr(0, termios.TCSANOW, modes)
    time.sleep(.05)
    (root / "ssh-preparing").touch()
    time.sleep(.65)  # Connected, but the runner has not sent its first event.
if os.environ.get("TEST_SILENT_ESCAPE"):
    (root / "quiet-raw").touch()
    assert sys.stdin.buffer.read(2) == b"~."
    raise SystemExit(255)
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
assert command[-1] == "arg with $ and spaces"
source = parts[5]
config["workdir"] = str(root)
if any(arg.endswith("/copies.sock") for arg in argv):
    config["copy_socket"] = next(arg.split(":")[1] for arg in argv if arg.endswith("/copies.sock"))
if os.environ.get("TEST_TTY_SETUP_FAILURE"):
    config["setup"] = {
        "fail": {"description": "Failing test hook", "needs": [],
                 "argv": [sys.executable, "-c", "import sys,time; time.sleep(.35); "
                          "print('HOOK_FIRST', file=sys.stderr); print('HOOK_LAST', file=sys.stderr); "
                          "raise SystemExit(7)"]},
    }
# The VM has no terminal rendering library. Slow setup emits no periodic events.
sys.modules["wcwidth"] = None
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
    if config.get("env"):
        script = ("import fcntl, struct, termios; "
                  "assert struct.unpack('4H', fcntl.ioctl(0, termios.TIOCGWINSZ, bytes(8))) == (24,80,720,480); "
                  "assert os.environ['SAVED_TTY']==os.ttyname(0); " + script)
    script = ("import os; assert os.environ['TERM']=='xterm-256color' and "
              "os.environ['SSH_TTY']==os.ttyname(0); " + script)
config["command_data"][0] = [sys.executable, "-c", script]
async def run():
    events = await asyncio.open_unix_connection(sock=sock)
    if not config["progress"] or os.environ.get("TEST_NO_EVENTS"):
        events = (None, None)
    return await namespace["run_remote"](config, events=events)
raise SystemExit(asyncio.run(run()))
''')
        ssh.chmod(0o755)
        env = dict(os.environ, HOME=str(root), PATH=f"{root}:{os.environ['PATH']}", NO_COLOR="1",
                   TERM="xterm-256color", XDG_CONFIG_HOME=str(root), **fake_runtime(root))
        return oncolab, env

    async def test_plan_accept_failure_stops_ssh_and_releases_vm(self):
        launcher = """
import asyncio, errno, os
from pathlib import Path
from unittest.mock import patch
from oncolab.cli import main
original = asyncio.SelectorEventLoop.sock_accept
async def accept(loop, sock):
    retrying = os.environ.get("TEST_SSH_RETRY")
    if not retrying or (sock.getsockname().endswith("copies.sock") and
                        Path(os.environ["XDG_CONFIG_HOME"], "bootstrap-stores").exists()):
        raise OSError(errno.EMFILE, os.strerror(errno.EMFILE))
    return await original(loop, sock)
with patch.object(asyncio.SelectorEventLoop, "sock_accept", accept):
    raise SystemExit(main())
"""
        copy = ["--copy", __file__, "--timings"]
        for options, retry, label in (([], False, "Could not start session"), (copy, False, "Copy failed"), (copy, True, "Copy failed")):
            with self.subTest(label=label), self.launch_fixture() as (root, _, env):
                env["TEST_RELEASE_MARKER"] = str(root / "released")
                if retry:
                    env.update(TEST_SSH_RETRY="transient", COLAB_CLI_RETRY_BACKOFF="0")
                result = await run_command([sys.executable, "-c", launcher, "--attempts", "0", *options, "--", "true"],
                                           env=env, timeout=5)
                self.assertEqual(result.returncode, 1, result.stderr)
                errors = [line for line in result.stderr.decode().splitlines() if not line.startswith("✓")]
                if retry:
                    self.assertRegex(errors.pop(), r"^✗ Connecting via SSH… +\d+\.\ds$")
                self.assertEqual(errors, [f"[{label}] [Errno {errno.EMFILE}] {os.strerror(errno.EMFILE)}"])
                self.assertTrue((root / "released").exists())

    async def test_installed_cli_preserves_piped_stdin(self):
        with self.launch_fixture() as (_, oncolab, env):
            data = b"payload stdin\n"
            result = await run_command([oncolab, "--", "cat"], env=env, input=data,
                                    timeout=12)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout, data)

    async def test_pty_exec_failure_before_dispatch_stops_vm(self):
        for failure, code in (("missing", errno.ENOENT), ("master", errno.ENOEXEC), ("client", errno.ENOEXEC)):
            with self.subTest(failure=failure), self.launch_fixture() as (root, oncolab, env):
                released = root / "released"
                env.update(PATH=str(root), TEST_RELEASE_MARKER=str(released))
                ssh = root / "ssh"
                if failure == "missing":
                    ssh.unlink()
                else:
                    ssh.write_text("invalid executable" if failure == "master" else '#!/bin/sh\nprintf invalid > "$0"\n')
                master, slave = pty.openpty()
                try:
                    result = await run_command([oncolab, "--attempts", "0", "--", "true"], env=env,
                                               stdin=slave, stdout=slave, stderr=subprocess.PIPE, timeout=8)
                finally:
                    os.close(master)
                    os.close(slave)
                self.assertEqual(result.returncode, 1, result.stderr)
                expected = f"[Could not start session] [Errno {code}] {os.strerror(code)}: 'ssh'\n"
                self.assertEqual(result.stderr, expected.encode())
                self.assertTrue(released.exists())

    async def test_failed_ssh_releases_vm_even_when_stderr_is_closed(self):
        with self.launch_fixture() as (root, oncolab, env):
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

    async def test_ssh_retry_uses_status_and_same_vm(self):
        for mode, attempts, expected_calls, succeeded, message in (
            ("transient", "0", 3, True, b""),
            ("unknown", "0", 3, True, b""),
            ("transient", "2", 2, False, b"kex_exchange_identification: Connection closed by remote host"),
            ("auth", "2", 2, False, b'Load key "' + b"/long-path" * 60
             + b'/id_ed25519": invalid format\nroot@colab-runtime: Permission denied (publickey).'),
            ("proxy-auth", "2", 2, False, b""),
            ("proxy-renamed", "2", 2, False, b""),
        ):
            with self.subTest(mode=mode, attempts=attempts), self.launch_fixture() as (root, oncolab, env):
                released = root / "released"
                env.update(TEST_SSH_RETRY=mode, COLAB_CLI_RETRY_BACKOFF="0", TEST_RELEASE_MARKER=str(released))
                result = await run_command([oncolab, "--debug", "--attempts", attempts, "--", "cat"], env=env, input=b"hello\n",
                                        timeout=20)
                self.assertEqual(result.returncode, 0 if succeeded else 255, result.stderr)
                self.assertEqual(result.stdout, b"hello\n" if succeeded else b"")
                self.assertEqual(released.is_file(), not succeeded)
                stores = (root / "bootstrap-stores").read_text().splitlines()
                self.assertEqual(len(stores), expected_calls)
                self.assertEqual(len(set(stores)), 1)
                if succeeded:
                    self.assertEqual(result.stderr, b"")
                else:
                    self.assertEqual(result.stderr.splitlines(), [*message.splitlines(), b"SSH exited with status 255."])
                self.assertNotIn(b"fixture-secret", result.stderr)

    def test_direct_ssh_prompt_can_consume_terminal_stdin_with_redirected_stdout(self):
        with self.launch_fixture() as (root, oncolab, env):
            env.update(TEST_SSH_RETRY="direct-prompt", COLAB_CLI_RETRY_BACKOFF="0")
            redirect = "import os, sys; os.dup2(os.open(os.devnull, os.O_WRONLY), 1); os.execv(sys.argv[1], sys.argv[1:])"
            with forked_pty(["-c", redirect, oncolab, "--attempts", "2", "--", "true"], env=env) as (pid, fd):
                self.assertIn(b"passphrase: ", read_pty(fd, b"passphrase: "))
                os.write(fd, b"fixture phrase\n")
                self.assertEqual(asyncio.run(wait_pty_exit(pid)), 255)
            self.assertEqual(len((root / "bootstrap-stores").read_text().splitlines()), 1)

    async def test_proxy_closure_keeps_native_ssh_diagnostic(self):
        with self.launch_fixture() as (root, oncolab, env):
            (root / "ssh").unlink()
            # Close both proxies after the identification has been written, so
            # a race with the write cannot give the reference a different errno.
            env["TEST_SSH_RETRY"] = "close-after-identification"
            native = await run_command(["ssh", "-F", os.devnull, "-T", "-o", "ProxyCommand=sh -c 'read -r banner'",
                                        "root@colab-runtime", "true"], env=env)
            result = await run_command([oncolab, "--debug", "--attempts", "1", "--", "true"], env=env)
            self.assertEqual((native.returncode, result.returncode), (255, 255))
            self.assertEqual(result.stderr.splitlines(), [*native.stderr.splitlines(), b"SSH exited with status 255."])

    async def test_ssh_outcome_and_timings_across_plan_dispatch(self):
        for mode, budget, count, status in (
            ("before", 2, 1, 255), ("after", 2, 1, 255), ("read-ahead", 2, 1, 255), ("signal", 2, 1, 143),
            ("no-plan", 2, 1, 1), ("no-ack", 2, 1, 1), ("no-events", 1, 1, 0),
        ):
            with self.subTest(mode=mode, budget=budget), self.launch_fixture() as (root, oncolab, env):
                env.update(TEST_SERIAL_RETRY=mode, COLAB_CLI_RETRY_BACKOFF="0",
                           TEST_RELEASE_MARKER=str(root / "released"))
                result = await run_command([oncolab, "--timings", "--attempts", str(budget), "--", "true"], env=env,
                                        input=b"piped input", timeout=15)
                self.assertEqual(result.returncode, status, result.stderr)
                self.assertEqual((root / "serial-attempts").read_text(), str(count))
                self.assertEqual(result.stderr.count("✓ Connecting via SSH".encode()), 1, result.stderr)
                self.assertEqual(result.stderr.count("Connecting via SSH…".encode()), 1, result.stderr)
                self.assertEqual(result.stdout, b"done\n" if not status else b"")
                self.assertEqual((root / "released").is_file(), mode != "no-events")
                if mode == "no-events":
                    self.assertNotIn("✓ Setting up…".encode(), result.stderr)
                if mode == "signal":
                    self.assertIn(b"last SSH diagnostic\nSSH terminated by signal 15.", result.stderr)
                if mode == "no-plan":
                    self.assertIn(b"SSH exited with status 0 before Oncolab sent the setup plan.", result.stderr)
                    self.assertIn("✗ Setting up…".encode(), result.stderr)
                if mode == "no-ack":
                    self.assertIn(b"SSH exited with status 0 without an acknowledgement of the setup plan.", result.stderr)
                    self.assertIn("✗ Setting up…".encode(), result.stderr)

    async def test_runner_lost_before_first_event_retains_failed_timings(self):
        with self.launch_fixture() as (_, oncolab, env):
            env["TEST_SERIAL_RETRY"] = "killed"
            result = await run_command([oncolab, "--timings", "--", "true"], env=env, timeout=8)
            self.assertEqual(result.returncode, 137)
            self.assertRegex(result.stderr.decode(), r"✗ Setting up… +\d+\.\ds\n  ✗ Starting remote setup… +\d+\.\ds")

    async def test_interactive_ssh_timing_reports_refused_and_unconfirmed_entry(self):
        for mode, budget, status in (("before", 1, 255), ("after", 1, 255), ("signal", 2, 143), ("no-plan", 1, 1)):
            with self.subTest(mode=mode), self.launch_fixture() as (root, oncolab, env):
                env.update(TEST_SERIAL_RETRY=mode, COLAB_CLI_RETRY_BACKOFF="0")
                master, slave = pty.openpty()
                try:
                    result = await run_command([oncolab, "--timings", "--attempts", str(budget), "--", "true"], env=env,
                                            stdin=slave, stdout=slave, stderr=subprocess.PIPE, timeout=12)
                finally:
                    os.close(slave)
                    os.close(master)
                self.assertEqual(result.returncode, status, result.stderr)
                self.assertEqual((root / "serial-attempts").read_text(), str(budget))
                if mode == "signal":
                    self.assertIn(b"last SSH diagnostic\nSSH terminated by signal 15.", result.stderr)
                self.assertEqual(result.stderr.count("Connecting via SSH…".encode()), 1)
                self.assertIn("✓ Connecting via SSH…".encode(), result.stderr)
                self.assertIn("✗ Starting remote setup…".encode(), result.stderr)

    async def test_ctrl_c_during_unlimited_ssh_backoff_releases_vm(self):
        with self.launch_fixture() as (root, oncolab, env):
            released = root / "released"
            env.update(TEST_SSH_RETRY="unknown", TEST_SSH_FAILURE="1", COLAB_CLI_RETRY_BACKOFF="120",
                       TEST_RELEASE_MARKER=str(released))
            async with running_process([oncolab, "--timings", "--attempts", "0", "--", "true"], env=env,
                                  stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
                log = root / "bootstrap-stores"
                await wait_file(log, 4)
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

    async def test_interrupted_runner_start_does_not_retry_or_dispatch(self):
        with self.launch_fixture() as (root, oncolab, env):
            env.update(TEST_RUNNER_INTERRUPT="1", COLAB_CLI_RETRY_BACKOFF="0", TEST_RELEASE_MARKER=str(root / "released"))
            result = await run_command([oncolab, "--timings", "--attempts", "2", "--env", "VALUE=one", "--", "cat"],
                                       env=env, input=b"payload ran", timeout=10)
            self.assertEqual((result.returncode, result.stdout), (130, b""))
            self.assertIn("✗ Starting remote setup…".encode(), result.stderr)
            self.assertTrue((root / "interrupted").exists())
            self.assertTrue((root / "released").exists())

    async def test_abort_while_interactive_output_is_full(self):
        from contextlib import ExitStack
        from unittest.mock import AsyncMock, Mock, patch
        from oncolab.cli import interactive_ssh, open_progress_terminal

        for reason, expected in (("copy", None), ("disconnect", 255), ("hangup", 37)):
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
                # Only the outer terminal is full. The child must be able to
                # finish its write and exit even with a small private PTY queue.
                script = "import time; print('output', flush=True); "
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
                    log.write_bytes(b"channel 0 rtype exit-status reply 0\nReceived exit status from master 255" if reason == "disconnect" else b"")
                    cmd = [sys.executable, "-c", script]
                    finish = Mock()
                    code, _ = await asyncio.wait_for(interactive_ssh(cmd, failure, b"HANDOFF", display, channels, log, finish, asyncio.Event(), asyncio.Event()), 3)
                    self.assertEqual(code, expected)
                    finish.assert_called_once_with(expected)

    async def test_vm_release_precedes_drain_of_completed_ssh_output(self):
        for close_terminal in (False, True):
            with self.subTest(close_terminal=close_terminal), self.launch_fixture() as (root, oncolab, env):
                released = root / "released"
                env.update(TEST_FULL_TTY="1", TEST_RELEASE_MARKER=str(released))
                master, slave = pty.openpty()
                try:
                    termios.tcflow(slave, termios.TCOOFF)
                    # Some PTYs accept writes while output is paused.
                    with open(os.ttyname(slave), "wb", buffering=0) as filler:
                        os.set_blocking(filler.fileno(), False)
                        for data in (b"x" * 4096, b"x"):
                            with self.assertRaises(BlockingIOError):
                                while True:
                                    os.write(filler.fileno(), data)
                    async with running_process([oncolab, "--", "true"], env=env, stdin=slave, stdout=slave,
                                               stderr=subprocess.DEVNULL) as proc:
                        try:
                            await wait_file(released, 6)
                        finally:
                            if close_terminal:
                                os.close(master)
                                master = None
                            else:
                                termios.tcflow(slave, termios.TCOON)
                        if not close_terminal:
                            os.set_blocking(master, False)
                            output = bytearray()
                            async with asyncio.timeout(6):
                                while b"COMPLETED_OUTPUT" not in output:
                                    try:
                                        output.extend(os.read(master, 65536))
                                    except BlockingIOError:
                                        await asyncio.sleep(.01)
                        self.assertEqual(await asyncio.wait_for(proc.wait(), 6), 255)
                finally:
                    os.close(slave)
                    if master is not None:
                        os.close(master)

    async def test_full_terminal_does_not_prevent_vm_release(self):
        for stream in ("stdout", "stderr"):
            with self.subTest(stream=stream), self.launch_fixture() as (root, oncolab, env):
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
                        await wait_file(marker, 5)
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
            with self.subTest(number=number, closed_stderr=closed), self.launch_fixture() as (root, oncolab, env):
                released = root / "released"
                env.update(TEST_PAYLOAD_HANG="1", TEST_RELEASE_MARKER=str(released))
                command = [oncolab, "--", "true"]
                if closed:
                    command = ["/bin/sh", "-c", 'exec "$@" 2>&-', "fixture", *command]
                async with running_process(command, env=env, stdin=subprocess.DEVNULL,
                                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as proc:
                    await wait_file((root / "payload-entered"), 8)
                    proc.send_signal(number)
                    code = await asyncio.wait_for(proc.wait(), 6)
                    self.assertTrue(released.is_file())
                    self.assertEqual(code, 128 + number)

    async def test_cancel_during_ssh_agent_probe_stops_vm(self):
        with self.launch_fixture() as (root, oncolab, env):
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
                    await wait_file(probe, 6)
                    proc.send_signal(signal.SIGINT)
                    self.assertEqual(await asyncio.wait_for(proc.wait(), 4), 130)
                    self.assertTrue((root / "released").exists())
            finally:
                os.close(master)
                os.close(slave)

    async def test_process_group_termination_does_not_interrupt_release(self):
        for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            with self.subTest(number=number), self.launch_fixture() as (root, oncolab, env):
                ready, done = root / "releasing", root / "released"
                env.update(TEST_RELEASE_READY=str(ready), TEST_RELEASE_MARKER=str(done),
                           TEST_SSH_FAILURE="1", COLAB_CLI_RETRY_BACKOFF="0")
                async with running_process([oncolab, "--", "true"], env=env, start_new_session=True,
                                      stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                      stderr=subprocess.DEVNULL) as proc:
                    await wait_file(ready, 5)
                    os.killpg(proc.pid, number)
                    self.assertEqual(await asyncio.wait_for(proc.wait(), 5), 128 + number)
                    self.assertTrue(done.exists())

    async def test_targeted_sigint_during_inflight_ssh_reaps_client_and_releases_vm(self):
        with self.launch_fixture() as (root, oncolab, env):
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
            with self.subTest(direct_ssh=direct_ssh), self.launch_fixture() as (root, oncolab, env):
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
        with self.launch_fixture() as (_, oncolab, env):
            result = await run_command([oncolab, "--", "fail-with-traceback"], env=env,
                                    stdin=subprocess.DEVNULL, timeout=12)
            self.assertEqual(result.returncode, 19)
            self.assertEqual(result.stderr, b"Traceback (most recent call last):\nRuntimeError: user failure\n")

    async def test_payload_exit_255_uses_ssh_failure_policy(self):
        with self.launch_fixture() as (_, oncolab, env):
            result = await run_command([oncolab, "--timings", "--", "exit-255"], env=env,
                                    stdin=subprocess.DEVNULL, timeout=12)
            self.assertEqual((result.returncode, result.stdout), (255, b"user output\n"))
            self.assertIn(b"mux_client_request_session: this is payload stderr\n", result.stderr)
            self.assertIn(b"SSH exited with status 255.", result.stderr)

    async def test_ssh_exit_255_with_native_error_reports_recovery(self):
        for name, explanation in (
            ("transport-255", "Connection reset by peer"),
            ("transport-lost", "Connection closed by remote host"),
        ):
            with self.subTest(name=name), self.launch_fixture() as (_, oncolab, env):
                result = await run_command([oncolab, "--attempts", "0", "--", name], env=env,
                                        stdin=subprocess.DEVNULL, timeout=12)
                self.assertEqual((result.returncode, result.stdout), (255, b""))
                self.assertEqual(result.stderr.splitlines(), [explanation.encode(), b"SSH exited with status 255."])

    def test_delayed_ssh_handoff(self):
        for outcome, expected, flag in (
            ("success", 0, "TEST_SSH_AUTH_PROMPT"), ("failure", 7, "TEST_TTY_START_FAILURE"),
            ("interrupt", 130, "TEST_BEFORE_RUNNER_INTERRUPT"), ("raw", 19, "TEST_TTY_RAW_OUTPUT"),
            ("setup-failure", 7, "TEST_TTY_SETUP_FAILURE"), ("timings", 0, "TEST_TTY_TIMINGS"),
            ("failed-timings", 7, "TEST_TTY_SETUP_FAILURE"), ("no-events", 0, "TEST_NO_EVENTS"),
            ("escape", 255, "TEST_SSH_ESCAPE"), ("inherited-tty", 0, None), ("write-only-tty", 0, None),
            ("pretyped", 0, "TEST_PRETYPED"), ("retry-input", 0, "TEST_RETRY_INPUT"),
            ("retry-master-signal", 0, "TEST_MASTER_SIGNAL"),
            ("auth-refusal", 255, "TEST_RETRY_INPUT"), ("raw-escape", 255, "TEST_SILENT_ESCAPE"),
        ):
            with self.subTest(outcome=outcome), self.launch_fixture() as (root, oncolab, env):
                if flag:
                    env[flag] = "1"
                if outcome == "failure":
                    env.pop("NO_COLOR", None)
                if outcome == "auth-refusal":
                    env["TEST_SSH_AUTH_PROMPT"] = "1"
                if outcome in ("retry-input", "auth-refusal", "retry-master-signal"):
                    env["COLAB_CLI_RETRY_BACKOFF"] = "0"
                if outcome == "success":
                    env["PYTHONIOENCODING"] = "ascii"
                if outcome == "timings":
                    (root / "oncolab").mkdir(exist_ok=True)
                    (root / "oncolab/config.toml").write_text('[env]\nSAVED_TTY = "${SSH_TTY}"\n')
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
                    if outcome == "raw-escape":
                        import tty
                        tty.setraw(0, termios.TCSANOW)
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
                        if not answered and (root / "quiet-raw").exists():
                            os.write(fd, b"~.")
                            answered = True
                        if outcome in ("retry-input", "auth-refusal") and not answered and (root / "ssh-starting").exists():
                            os.write(fd, b"passed through the tty\n")
                            answered = True
                        if (not eof_sent and (root / "ssh-raw-ready").exists()
                                and not termios.tcgetattr(fd)[3] & termios.ICANON):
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

                    self.assertEqual(status, expected, output)
                    if expected == 0:
                        self.assertIn(b"PTY_ROUND_TRIP_OK", output)
                    if outcome == "success":
                        self.assertTrue(auth_answered, output)
                    elif outcome in ("pretyped", "timings"):
                        self.assertEqual(output.count(b"passed through the tty"), 1, output)
                    elif outcome == "write-only-tty":
                        self.assertIn(b"Quiet job", output)
                    elif outcome == "escape":
                        self.assertTrue(answered)
                    elif outcome == "no-events":
                        self.assertNotIn("✗ Setting up…", (root / "diagnostics").read_text())
                    elif outcome == "failed-timings":
                        diagnostics = (root / "diagnostics").read_text()
                        self.assertRegex(diagnostics, r"✗ Failing test hook +\d+\.\ds")
                        self.assertIn("[Setup failed] Failing test hook (exit 7).", diagnostics)
                    if outcome == "timings":
                        frames = re.findall(rb"Quiet job[^\r\n]*?(0\.\ds)", output)
                        self.assertGreaterEqual(len(set(frames)), 2, output)
                        # SSH lines start below the erased live display.
                        banner = output.index(b"SSH_STARTUP_BANNER")
                        self.assertRegex(output[:banner], rb"\x1b\[J(?:\x1b\[[0-9;]*m)*$")
                        self.assertLess(banner, output.index(b"READY_FOR_TEST"))
                        self.assertNotIn("✓ Creating Colab VM…".encode(), output)
                        diagnostics = (root / "diagnostics").read_text()
                        wall = re.search(r"(?m)^✓ Setting up… +(\d+\.\d)s$", diagnostics).group(1)
                        job = re.search(r"(?m)^  ✓ Quiet job +(\d+\.\d)s$", diagnostics).group(1)
                        self.assertGreaterEqual(float(wall) - float(job), .5)  # Delivery before runner entry.
                        startup = re.search(r"(?m)^  ✓ Starting remote setup… +(\d+\.\d)s$", diagnostics).group(1)
                        self.assertAlmostEqual(float(wall), float(startup) + float(job), delta=.2)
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
                    elif outcome == "interrupt":
                        self.assertIn(b"[cancelled]", output)
                finally:
                    os.close(fd)
                    if pid:
                        os.kill(pid, signal.SIGKILL)
                        asyncio.run(wait_pty_exit(pid))
