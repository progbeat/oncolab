"""OpenSSH PTY regression for the exact final screen of oncolab echo hello."""
import asyncio
import getpass
import os
import shlex
import shutil
import sys
import tempfile
import termios
import unittest
from pathlib import Path

import pyte

from allocator_fixture import fake_colab, fake_runtime
from process_fixture import forked_pty, read_pty, run_command, wait_file, wait_pty_exit


@unittest.skipUnless(shutil.which("sshd"), "requires OpenSSH server")
class InteractiveOutput(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory(dir="/tmp"))
        self.root = Path(directory)
        fake_colab(self.root)
        runtime = fake_runtime(self.root)
        key = self.root / ".ssh" / "id_ed25519"
        key.parent.mkdir()
        asyncio.run(run_command(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(key)], check=True))
        self.server = self.root / "sshd.conf"
        self.server.write_text(
            f"HostKey {key}\nAuthorizedKeysFile {key}.pub\nStrictModes no\n"
            "PasswordAuthentication no\nKbdInteractiveAuthentication no\n"
            f"SetEnv PATH={Path(shutil.which('uv')).parent}:{Path(sys.executable).parent}:/usr/bin:/bin "
            f"UV_CACHE_DIR={self.root}/cache PYTHONPATH={runtime['PYTHONPATH']} TBE_RUNTIME_ADDR=fixture\n")
        self.proxy = shlex.join([shutil.which("sshd"), "-i", "-f", str(self.server)])
        ssh = shutil.which("ssh")
        wrapper = self.root / "ssh"
        wrapper.write_text(f"""#!{sys.executable}
import os, signal, sys, time
from pathlib import Path
args = sys.argv[1:]
proxy = {self.proxy!r}
if "-O" not in args:
    attempts = Path({str(self.root / "ssh-attempts")!r})
    if os.environ.get("TEST_FIRST_SSH_PARTIAL_FAILURE") and not attempts.exists():
        attempts.touch()
        print("first SSH notice: ", end="", file=sys.stderr, flush=True)
        raise SystemExit(255)
    if os.environ.get("TEST_INITIAL_SSH_TIMEOUT") and not attempts.exists():
        args[:0] = ["-o", "ConnectTimeout=1"]
        proxy = "sleep 5"
    banner = os.environ.get("TEST_STARTUP_BANNER")
    if banner and banner != "after_gate":
        suffix = ": " if banner == "partial" else "\\n"
        print("fixture SSH startup", end=suffix, file=sys.stderr, flush=True)
    if gate := os.environ.get("TEST_SSH_GATE"):
        signal.signal(signal.SIGINT, lambda *_: sys.exit(130))
        if ready := os.environ.get("TEST_SSH_READY"):
            Path(ready).touch()
        while not Path(gate).exists():
            time.sleep(.02)
    if banner == "after_gate":
        print("fixture SSH startup", file=sys.stderr, flush=True)
        time.sleep(.15)
    if os.environ.get("TEST_NATIVE_FAILURE"):
        print("fixture SSH diagnostic", file=sys.stderr, flush=True)
        raise SystemExit(255)
    with attempts.open("a") as log:
        print("attempt", file=log)
if kex := os.environ.get("TEST_CLIENT_KEX"):
    args[:0] = ["-o", "KexAlgorithms=" + kex]

def fixture(arg):
    if arg.startswith("ProxyCommand=") and arg != "ProxyCommand=false":
        return "ProxyCommand=" + proxy
    if arg == "root@colab-runtime":
        return {(getpass.getuser() + '@colab-runtime')!r}
    return arg.replace("/dev/shm/oncolab-", "/tmp/oncolab-")

os.execv({ssh!r}, ["ssh", *map(fixture, args)])
""")
        wrapper.chmod(0o700)
        profile = self.root / "config.toml"
        profile.write_text(f'workdir = "{self.root}"\n')
        self.env = dict(os.environ, HOME=directory, XDG_CONFIG_HOME=directory,
                        PATH=f"{self.root}:{os.environ['PATH']}", TERM="xterm-256color",
                        LC_ALL="C", NO_COLOR="1", SSH_AUTH_SOCK="", COLAB_CLI_RETRY_BACKOFF="0")
        self.cli = [shutil.which("oncolab"), "--config", str(profile), "--attempts", "1"]

    @staticmethod
    def screen(data):
        terminal = pyte.Screen(100, 24)
        pyte.ByteStream(terminal).feed(data)
        return terminal.display

    def launch(self, options, command, *, stdin=None):
        argv = [*self.cli, *options, "--", *command]
        if stdin:
            argv = self.with_stdin(argv, stdin)
        with forked_pty(argv, size=(24, 100), env=self.env) as (pid, fd):
            data = bytes(read_pty(fd, timeout=10))
            return asyncio.run(wait_pty_exit(pid)), data

    @staticmethod
    def with_stdin(argv, stdin):
        command = f"exec {shlex.join(argv)} <{shlex.quote(stdin)}"
        return ["-c", f"import os; os.execl('/bin/sh', 'sh', '-c', {command!r})"]

    @staticmethod
    def with_terminal_path(argv, path):
        script = ("import os, sys; from pathlib import Path; "
                  "Path(sys.argv[1]).write_text(os.ttyname(1)); os.execv(sys.argv[2], sys.argv[2:])")
        return ["-c", script, str(path), *argv]

    def test_echo_prints_only_hello(self):
        for stdin in (None, "/dev/null"):
            with self.subTest(stdin=stdin):
                code, data = self.launch([], ["echo", "hello"], stdin=stdin)
                self.assertEqual(code, 0, data)
                self.assertEqual(self.screen(data), ["hello".ljust(100), *[" " * 100] * 23])
                if stdin:
                    self.assertEqual(data, b"hello\r\n")

    def test_timings_are_retained_only_before_hello(self):
        for stdin in (None, "/dev/null"):
            with self.subTest(stdin=stdin):
                code, data = self.launch(["--timings"], ["echo", "hello"], stdin=stdin)
                self.assertEqual(code, 0, data)
                lines = [line.rstrip() for line in self.screen(data) if line.strip()]
                self.assertEqual(lines[-1], "hello")
                self.assertEqual([line.strip().split("…")[0] for line in lines[:-1]],
                                 ["✓ Creating Colab VM", "✓ Connecting via SSH", "✓ Setting up", "✓ Starting remote setup"])

    def test_ctrl_c_clears_connecting_screen(self):
        self.env["TEST_INITIAL_SSH_TIMEOUT"] = "1"
        for stdin in (None, "/dev/tty"):
            with self.subTest(stdin=stdin):
                (self.root / "ssh-attempts").unlink(missing_ok=True)
                argv = [*self.cli, "--", "echo", "hello"]
                if stdin:
                    argv = self.with_stdin(argv, stdin)
                with forked_pty(argv, size=(24, 100), env=self.env) as (pid, fd):
                    before = read_pty(fd, b"Connecting via SSH", timeout=5)
                    self.assertIn(b"Connecting via SSH", before)
                    os.write(fd, b"\x03")
                    after = read_pty(fd, timeout=8)
                    self.assertEqual(asyncio.run(wait_pty_exit(pid)), 130)
                self.assertEqual(self.screen(before + after), ["[cancelled]".ljust(100), *[" " * 100] * 23])

    def test_predispatch_ctrl_c_keeps_progress_until_vm_release(self):
        phase_gate, phase_ready, releasing, release_gate, released = (
            self.root / name for name in ("phase-gate", "phase-ready", "releasing", "release-gate", "released"))
        for phase, label in (("allocation", "Checking Colab sign-in"), ("connect", "Connecting via SSH"),
                             ("banner", "Connecting via SSH"), ("prompt", "fixture SSH startup: "), ("setup", "Fixture setup"),
                             ("setup-after-prompt", "Fixture setup"),
                             ("handoff", "Setting up")):
            with self.subTest(phase=phase):
                for path in (phase_gate, phase_ready, releasing, release_gate, released):
                    path.unlink(missing_ok=True)
                env = dict(self.env, TEST_RELEASE_READY=str(releasing), TEST_RELEASE_GATE=str(release_gate),
                           TEST_RELEASE_MARKER=str(released))
                argv = [*self.cli, "--", "echo", "hello"]
                if phase == "allocation":
                    env.update(TEST_ALLOCATION_GATE=str(phase_gate), TEST_ALLOCATION_READY=str(phase_ready))
                elif phase in ("connect", "banner", "prompt"):
                    env.update(TEST_SSH_GATE=str(phase_gate), TEST_SSH_READY=str(phase_ready),
                               TEST_STARTUP_BANNER={"banner": "1", "prompt": "partial"}.get(phase, ""))
                elif phase == "setup-after-prompt":
                    env.update(TEST_SSH_GATE=str(phase_gate), TEST_STARTUP_BANNER="partial")
                elif phase == "handoff":
                    # Stop just before acknowledging the runner's finished setup.
                    script = """import asyncio, sys
from pathlib import Path
from oncolab import cli
ready = Path(sys.argv.pop(1))
serve = cli.serve_plan
async def hold(listener, plan, attempted, claimed, run, reported_exit):
    finish = run.finish_display
    async def gate():
        await finish()
        ready.touch()
        await asyncio.Future()
    run.finish_display = gate
    await serve(listener, plan, attempted, claimed, run, reported_exit)
cli.serve_plan = hold
raise SystemExit(cli.main())
"""
                    argv = ["-c", script, str(phase_ready), *argv[1:]]
                profile = Path(self.cli[2])
                profile.write_text(f'workdir = "{self.root}"\n' + (
                    '[setup.wait]\ndescription = "Fixture setup"\nrun = ["sleep", "30"]\n'
                    if phase.startswith("setup") else ""))
                with forked_pty(argv, size=(24, 100), env=env) as (pid, fd):
                    data = bytearray()
                    if phase == "setup-after-prompt":
                        data.extend(read_pty(fd, b"fixture SSH startup: ", timeout=3))
                        self.assertIn(b"fixture SSH startup: ", data)
                        phase_gate.touch()
                    frame = read_pty(fd, label.encode(), timeout=7)
                    self.assertIn(label.encode(), frame, data)
                    data.extend(frame)
                    if not phase.startswith("setup"):
                        asyncio.run(wait_file(phase_ready, 4))
                    if phase == "handoff":
                        frame = read_pty(fd, label.encode(), timeout=3)
                        self.assertIn(label.encode(), frame)
                        data.extend(frame)
                    if phase == "banner" and b"fixture SSH startup" not in data:
                        data.extend(read_pty(fd, b"fixture SSH startup", timeout=3))
                        self.assertIn(b"fixture SSH startup", data)
                    os.write(fd, b"\x03")
                    try:
                        during = read_pty(fd, "Cleaning up…".encode(), timeout=4)
                        data.extend(during)
                        self.assertIn("Cleaning up…".encode(), during, data)
                        asyncio.run(wait_file(releasing, 3))
                        during = read_pty(fd, "Cleaning up…".encode(), timeout=3)
                        self.assertIn("Cleaning up…".encode(), during, data)
                        data.extend(during)
                        self.assertFalse(released.exists())
                        self.assertNotIn(b"[cancelled]", data)
                        self.assertTrue(any("Cleaning up…" in line for line in self.screen(data)), data)
                    finally:
                        release_gate.touch()
                    data.extend(read_pty(fd, timeout=8))
                    self.assertEqual(asyncio.run(wait_pty_exit(pid)), 130)
                    self.assertTrue(termios.tcgetattr(fd)[3] & termios.ECHO)
                self.assertTrue(released.exists())
                self.assertNotIn(b"^C", data)
                self.assertEqual(data.count(b"[cancelled]"), 1, data)
                expected = {"banner": ["fixture SSH startup"], "prompt": ["fixture SSH startup:"],
                            "setup-after-prompt": ["fixture SSH startup:"]}.get(phase, [])
                expected.append("[cancelled]")
                self.assertEqual([line.rstrip() for line in self.screen(data) if line.strip()], expected)

    def test_drive_config_lookup_shows_progress_and_can_be_cancelled(self):
        rclone = self.root / "rclone"
        ready = self.root / "rclone-ready"
        rclone.write_text(f"#!{sys.executable}\nimport time\nfrom pathlib import Path\n"
                          f"Path({str(ready)!r}).touch()\ntime.sleep(30)\n")
        rclone.chmod(0o700)
        self.env.pop("RCLONE_CONFIG", None)
        argv = [*self.cli, "--mount", "source=gdrive:work,target=/content/work", "--", "echo", "hello"]
        with forked_pty(argv, size=(24, 100), env=self.env) as (pid, fd):
            asyncio.run(wait_file(ready, 3))
            data = read_pty(fd, b"Reading Drive configuration", timeout=3)
            self.assertIn(b"Reading Drive configuration", data)
            os.write(fd, b"\x03")
            data.extend(read_pty(fd, timeout=5))
            self.assertEqual(asyncio.run(wait_pty_exit(pid)), 130)
        self.assertNotIn(b"^C", data)
        self.assertNotIn(b"Creating Colab VM", data)
        self.assertEqual([line.rstrip() for line in self.screen(data) if line.strip()], ["[cancelled]"])

    def test_cancelled_typeahead_does_not_reach_the_returning_shell(self):
        self.env["TEST_SSH_GATE"] = str(self.root / "ssh-gate")
        command = shlex.join([*self.cli, "--", "echo", "hello"])
        shell = (f"trap : INT; {command}; status=$?; printf 'SHELL_READY\\n'; "
                 "IFS= read -r line; printf 'SHELL_INPUT=[%s]\\n' \"$line\"; exit \"$status\"")
        argv = ["-c", f"import os; os.execl('/bin/sh', 'sh', '-c', {shell!r})"]
        with forked_pty(argv, size=(24, 100), env=self.env) as (pid, fd):
            data = read_pty(fd, b"Connecting via SSH", timeout=5)
            self.assertIn(b"Connecting via SSH", data)
            self.assertTrue(termios.tcgetattr(fd)[3] & termios.ICANON)
            os.write(fd, b"typed for the remote command\x03")
            data.extend(read_pty(fd, b"SHELL_READY", timeout=8))
            self.assertIn(b"SHELL_READY", data)
            os.write(fd, b"\n")
            data.extend(read_pty(fd, timeout=5))
            self.assertEqual(asyncio.run(wait_pty_exit(pid)), 130)
        self.assertIn(b"SHELL_INPUT=[]", data)

    def test_retry_restores_progress_after_an_unfinished_ssh_line(self):
        self.env.update(TEST_FIRST_SSH_PARTIAL_FAILURE="1", TEST_SSH_GATE=str(self.root / "ssh-gate"),
                        COLAB_CLI_RETRY_BACKOFF="1")
        argv = [*self.cli, "--attempts", "2", "--", "echo", "hello"]
        with forked_pty(argv, size=(24, 100), env=self.env) as (pid, fd):
            data = bytearray()
            for marker in (b"first SSH notice: ", b"Waiting to retry", b"attempt 2/2"):
                if marker not in data:
                    data.extend(read_pty(fd, marker, timeout=4))
                self.assertIn(marker, data)
            os.write(fd, b"\x03")
            data.extend(read_pty(fd, timeout=8))
            self.assertEqual(asyncio.run(wait_pty_exit(pid)), 130)
        self.assertEqual([line.rstrip() for line in self.screen(data) if line.strip()],
                         ["first SSH notice:", "[cancelled]"])

    def test_final_ssh_failure_shows_cleanup_after_an_unfinished_ssh_line(self):
        gate, ready, released = (self.root / name for name in ("release-gate", "releasing", "released"))
        self.env.update(TEST_FIRST_SSH_PARTIAL_FAILURE="1", TEST_RELEASE_GATE=str(gate),
                        TEST_RELEASE_READY=str(ready), TEST_RELEASE_MARKER=str(released))
        argv = [*self.cli, "--", "echo", "hello"]
        with forked_pty(argv, size=(24, 100), env=self.env) as (pid, fd):
            try:
                asyncio.run(wait_file(ready, 4))
                os.write(fd, b"\x03")
                data = read_pty(fd, "Cleaning up…".encode(), timeout=3)
                self.assertIn("Cleaning up…".encode(), data)
                self.assertNotIn(b"[cancelled]", data)
                self.assertFalse(released.exists())
            finally:
                gate.touch()
            data.extend(read_pty(fd, timeout=8))
            self.assertEqual(asyncio.run(wait_pty_exit(pid)), 130)
        self.assertTrue(released.exists())
        self.assertNotIn(b"^C", data)
        self.assertEqual([line.rstrip() for line in self.screen(data) if line.strip()],
                         ["first SSH notice:", "SSH exited with status 255.", "Use --debug for more SSH details.",
                          "[cancelled]"])

    def test_runtime_ctrl_c_reaches_the_command_and_keeps_native_echo(self):
        released, gate, tty_path, ready, interrupted = (
            self.root / name for name in ("remote-released", "ssh-gate", "tty", "command-ready", "command-interrupted"))
        (self.root / "google/colab/runtime.py").write_text(
            f"from pathlib import Path\ndef unassign(): Path({str(released)!r}).touch()\n")
        script = f"""import signal, termios
from pathlib import Path
settings = termios.tcgetattr(0)
settings[3] |= termios.ECHO | termios.ECHOCTL | termios.ISIG
termios.tcsetattr(0, termios.TCSANOW, settings)
def interrupt(*_):
    Path({str(interrupted)!r}).touch()
    print('\\ncommand interrupted', flush=True)
    raise SystemExit(130)
signal.signal(signal.SIGINT, interrupt)
print('command ready', flush=True)
Path({str(ready)!r}).touch()
signal.pause()
"""
        async def wait_handoff(fd):
            async with asyncio.timeout(3):
                while termios.tcgetattr(fd)[3] & termios.ISIG:
                    await asyncio.sleep(.02)

        for paused in (False, True):
            with self.subTest(paused=paused):
                for path in (released, ready, interrupted):
                    path.unlink(missing_ok=True)
                argv = [*self.cli, "--", "python3", "-c", script]
                if paused:
                    argv = self.with_terminal_path(argv, tty_path)
                    self.env.update(TEST_SSH_GATE=str(gate), TEST_STARTUP_BANNER="after_gate")
                with forked_pty(argv, size=(24, 100), env=self.env) as (pid, fd):
                    marker = b"Connecting via SSH" if paused else b"command ready"
                    data = read_pty(fd, marker, timeout=7)
                    self.assertIn(marker, data)
                    if paused:
                        with open(tty_path.read_text(), "wb", buffering=0) as terminal:
                            termios.tcflow(terminal, termios.TCOOFF)
                            try:
                                gate.touch()
                                asyncio.run(wait_file(ready, 5))
                                asyncio.run(wait_handoff(fd))
                                os.write(fd, b"\x03")
                                asyncio.run(wait_file(interrupted, 3))
                            finally:
                                termios.tcflow(terminal, termios.TCOON)
                    else:
                        os.write(fd, b"\x03")
                    data.extend(read_pty(fd, timeout=8))
                    self.assertEqual(asyncio.run(wait_pty_exit(pid)), 130)
                asyncio.run(wait_file(released, 5))
                self.assertIn(b"^C", data)
                expected = ["fixture SSH startup"] if paused else []
                self.assertEqual([line.rstrip() for line in self.screen(data) if line.strip()],
                                 [*expected, "command ready", "^C", "command interrupted"])

    def test_ctrl_c_clears_the_frame_when_terminal_output_was_paused(self):
        self.env["TEST_INITIAL_SSH_TIMEOUT"] = "1"
        self.env["TEST_SSH_GATE"] = str(self.root / "gate")
        path, ready, releasing = (self.root / name for name in ("tty", "ssh-ready", "releasing"))
        argv = self.with_terminal_path([*self.cli, "--", "echo", "hello"], path)
        for banner in (False, True):
            with self.subTest(banner=banner):
                self.env["TEST_STARTUP_BANNER"] = "1" if banner else ""
                if banner:
                    self.env.update(TEST_SSH_READY=str(ready), TEST_RELEASE_READY=str(releasing))
                with forked_pty(argv, size=(24, 100), env=self.env) as (pid, fd):
                    data = read_pty(fd, b"fixture SSH startup", timeout=5) if banner else bytearray()
                    if banner:
                        self.assertIn(b"fixture SSH startup", data)
                    frame = read_pty(fd, b"Connecting via SSH", timeout=5)
                    self.assertIn(b"Connecting via SSH", frame)
                    data.extend(frame)
                    if banner:
                        asyncio.run(wait_file(ready, 3))
                    with open(path.read_text(), "wb", buffering=0) as terminal:
                        termios.tcflow(terminal, termios.TCOOFF)
                        try:
                            os.write(fd, b"\x03")
                            if banner:
                                asyncio.run(wait_file(releasing, 3))
                            else:
                                footer = b"[cancelled]"
                                data.extend(read_pty(fd, footer, timeout=3))
                                self.assertIn(footer, data)
                        finally:
                            termios.tcflow(terminal, termios.TCOON)
                    data.extend(read_pty(fd, timeout=8))
                    self.assertEqual(asyncio.run(wait_pty_exit(pid)), 130)
                expected = ["fixture SSH startup", "[cancelled]"] if banner else ["[cancelled]"]
                self.assertEqual([line.rstrip() for line in self.screen(data) if line.strip()], expected)

    def test_paused_progress_does_not_gate_dispatch_or_vm_release(self):
        tty_path, ran, releasing, gate = (self.root / name for name in ("tty", "ran", "releasing", "resume"))
        self.env["TEST_SSH_GATE"] = str(gate)
        for active, success, timings, silent in (
            (b"Connecting via SSH", True, True, False),
            (b"Connecting via SSH", True, True, True),
            (b"fixture SSH startup", True, True, False),
            (b"fixture SSH startup: ", True, False, False),
            (b"Checking Colab sign-in", True, False, False),
            (b"Connecting via SSH", False, False, True),
            (b"fixture SSH startup: ", False, False, True),
        ):
            with self.subTest(active=active, success=success, timings=timings, silent=silent):
                (self.root / "ssh-attempts").unlink(missing_ok=True)
                ran.unlink(missing_ok=True)
                gate.unlink(missing_ok=True)
                releasing.unlink(missing_ok=True)
                self.env["TEST_ALLOCATION_GATE"] = str(gate) if b"sign-in" in active else ""
                banner = {b"fixture SSH startup": "1", b"fixture SSH startup: ": "partial"}.get(active, "")
                if success and timings and active == b"Connecting via SSH":
                    banner = "after_gate"
                self.env["TEST_STARTUP_BANNER"] = banner
                if not success:
                    self.env.update(TEST_NATIVE_FAILURE="1", TEST_RELEASE_READY=str(releasing), TEST_RELEASE_STATUS="1")
                options = ["--timings"] if timings else []
                payload = f"touch {shlex.quote(str(ran))}" + ("" if silent else " && echo hello")
                command = [*self.cli, *options, "--", "sh", "-c", payload]
                if not success:
                    command = ["/bin/sh", "-c", f"exec {shlex.join(command)} 2>/dev/tty"]
                argv = self.with_terminal_path(command, tty_path)
                with forked_pty(argv, size=(24, 100), env=self.env) as (pid, fd):
                    data = read_pty(fd, active, timeout=5)
                    self.assertIn(active, data)
                    with open(tty_path.read_text(), "wb", buffering=0) as terminal:
                        termios.tcflow(terminal, termios.TCOOFF)
                        try:
                            gate.touch()
                            asyncio.run(wait_file(ran if success else releasing, 3))
                            if silent:
                                status = asyncio.run(wait_pty_exit(pid))
                        finally:
                            termios.tcflow(terminal, termios.TCOON)
                    data.extend(read_pty(fd, timeout=8))
                    if not silent:
                        status = asyncio.run(wait_pty_exit(pid))
                    self.assertEqual(status, 0 if success else 255)
                    self.assertTrue(termios.tcgetattr(fd)[3] & termios.ECHO)
                visible = "\n".join(line.rstrip() for line in self.screen(data))
                if not silent:
                    self.assertIn("hello", visible)
                if success and banner == "partial":
                    self.assertEqual(visible.rstrip().splitlines(), ["fixture SSH startup:", "hello"])
                if timings:
                    self.assertRegex(visible, r"(?m)^✓ Connecting via SSH… +\d+\.\ds$")
                    self.assertRegex(visible, r"(?m)^✓ Setting up… +\d+\.\ds$")
                    if not silent:
                        self.assertEqual(visible.rstrip().splitlines()[-1], "hello")
                    if active == b"fixture SSH startup":
                        self.assertRegex(visible, r"(?m)^fixture SSH startup$")
                elif b"fixture SSH startup" not in active:
                    self.assertNotIn(active.decode(), visible)
                if not success:
                    self.assertIn("fixture SSH diagnostic", visible)
                    self.assertIn("SSH exited with status 255.", visible)
                    self.assertIn("[VM release unconfirmed]", visible)
                    if active == b"fixture SSH startup: ":
                        self.assertIn("fixture SSH startup: fixture SSH diagnostic", visible)

    def test_direct_ssh_fallback_keeps_timings_before_command_output(self):
        path, gate, ran, allocation, ssh_ready = (
            self.root / name for name in ("tty", "gate", "ran", "allocation", "ssh-ready"))
        self.env.update(TEST_SSH_GATE=str(gate), TEST_SSH_READY=str(ssh_ready))
        script = "from oncolab import cli; cli.open_progress_terminal = lambda *_: None; cli.main()"
        command = [sys.executable, "-c", script, *self.cli[1:], "--timings", "--", "sh", "-c",
                   f"touch {shlex.quote(str(ran))} && echo payload"]
        for during_allocation in (False, True):
            with self.subTest(during_allocation=during_allocation):
                for pending in (gate, ran, allocation, ssh_ready):
                    pending.unlink(missing_ok=True)
                self.env["TEST_ALLOCATION_GATE"] = str(allocation) if during_allocation else ""
                with forked_pty(self.with_terminal_path(command, path), size=(24, 100), env=self.env) as (pid, fd):
                    marker = ("Checking Colab sign-in" if during_allocation else "✓ Creating Colab VM").encode()
                    data = read_pty(fd, marker, timeout=5)
                    self.assertIn(marker, data)
                    with open(path.read_text(), "wb", buffering=0) as terminal:
                        termios.tcflow(terminal, termios.TCOOFF)
                        try:
                            if during_allocation:
                                allocation.touch()
                                asyncio.run(wait_file(ssh_ready, 3))
                                termios.tcflow(terminal, termios.TCOON)
                            gate.touch()
                            asyncio.run(wait_file(ran, 3))
                        finally:
                            termios.tcflow(terminal, termios.TCOON)
                    data.extend(read_pty(fd, timeout=8))
                    self.assertEqual(asyncio.run(wait_pty_exit(pid)), 0)
                visible = [line.strip() for line in self.screen(data) if line.strip()]
                self.assertEqual(visible[-1], "payload")
                self.assertFalse(any("Checking Colab sign-in" in line for line in visible))

    def test_keeps_remote_pty_stderr_and_exit_status(self):
        code, data = self.launch([], ["sh", "-c", "test -t 0 && test -t 1 && test -t 2 || exit 99; "
                                                    "echo from-stderr >&2; exit 7"])
        self.assertEqual(code, 7, data)
        self.assertEqual(self.screen(data), ["from-stderr".ljust(100), *[" " * 100] * 23])

    def test_refused_key_keeps_native_diagnostic(self):
        config = self.server.read_text().splitlines()
        self.server.write_text("\n".join("AuthorizedKeysFile none" if line.startswith("AuthorizedKeysFile ")
                                          else line for line in config) + "\n")
        released = self.root / "released"
        self.env["TEST_RELEASE_MARKER"] = str(released)
        code, data = self.launch(["--attempts", "0"], ["echo", "hello"])
        self.assertEqual(code, 255, data)
        self.assertIn(b"Permission denied (publickey)", data)
        self.assertEqual((self.root / "ssh-attempts").read_text().splitlines(), ["attempt", "attempt"])
        self.assertTrue(released.is_file())

    def test_initial_ssh_timeout_can_retry(self):
        self.env.update(TEST_INITIAL_SSH_TIMEOUT="1", COLAB_CLI_RETRY_BACKOFF=".25")
        code, data = self.launch(["--debug", "--attempts", "0"], ["echo", "hello"])
        self.assertEqual(code, 0, data)
        self.assertIn(b"timed out", data)
        self.assertIn(b"hello\r\n", data)
        self.assertEqual((self.root / "ssh-attempts").read_text().splitlines(), ["attempt", "attempt"])

    def test_started_command_is_never_replayed(self):
        marker = self.root / "runs"
        code, data = self.launch(["--attempts", "0"], ["sh", "-c",
                                f"echo ran >> {shlex.quote(str(marker))}; exit 255"])
        self.assertEqual(code, 255, data)
        self.assertEqual(marker.read_text(), "ran\n")
        self.assertEqual((self.root / "ssh-attempts").read_text(), "attempt\n")

    def test_debug_shows_native_key_exchange_failure(self):
        with self.server.open("a") as config:
            config.write("KexAlgorithms ecdh-sha2-nistp256\n")
        self.env["TEST_CLIENT_KEX"] = "ecdh-sha2-nistp384"
        for flags in ([], ["--debug"]):
            with self.subTest(flags=flags):
                code, data = self.launch(flags, ["echo", "hello"])
                self.assertEqual(code, 255, data)
                visible = "\n".join(self.screen(data))
                reason = "no matching key exchange method found"
                hint = "Use --debug for more SSH details."
                if flags:
                    self.assertIn(reason, visible)
                    self.assertNotIn(hint, visible)
                else:
                    self.assertNotIn(reason, visible)
                    self.assertIn(hint, visible)
        self.env["COLAB_CLI_RETRY_BACKOFF"] = "10"
        with forked_pty([*self.cli, "--attempts", "0", "--", "echo", "hello"],
                        size=(24, 120), env=self.env) as (pid, fd):
            data = read_pty(fd, b"Use --debug", timeout=5)
            self.assertIn(b"Waiting to retry", data)
            self.assertIn(b"Use --debug", data)
            os.write(fd, b"\x03")
            self.assertEqual(asyncio.run(wait_pty_exit(pid)), 130)
