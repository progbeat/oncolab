import asyncio
import fcntl
import getpass
import os
import shlex
import shutil
import signal
import sys
import tempfile
import unittest
from pathlib import Path

import pyte

from allocator_fixture import fake_colab, fake_runtime
from process_fixture import forked_pty, read_pty, run_command, running_process, wait_file, wait_pty_exit


@unittest.skipUnless(shutil.which("sshd"), "requires OpenSSH server")
class CommandOutput(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory(dir="/tmp"))
        root = Path(directory)
        fake_colab(root)
        runtime = fake_runtime(root)
        key = root / ".ssh" / "id_ed25519"
        key.parent.mkdir()
        asyncio.run(run_command(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(key)], check=True))
        # Run sshd over the proxy's stdio: no listening port or Colab account.
        self.server = root / "sshd.conf"
        self.server.write_text(f"HostKey {key}\nAuthorizedKeysFile {key}.pub\nStrictModes no\n"
                          "PasswordAuthentication no\nKbdInteractiveAuthentication no\n"
                          f"SetEnv PATH={Path(shutil.which('uv')).parent}:{Path(sys.executable).parent}:/usr/bin:/bin "
                          f"UV_CACHE_DIR={root}/cache PYTHONPATH={runtime['PYTHONPATH']} TBE_RUNTIME_ADDR=fixture\n")
        proxy = shlex.join([shutil.which("sshd"), "-i", "-f", str(self.server)])
        ssh = shutil.which("ssh")
        wrapper = root / "ssh"
        wrapper.write_text(f"""#!{sys.executable}
import os, sys, time
if "-N" in sys.argv and (marker := os.environ.get("TEST_MASTER_PID")):
    with open(marker, "w") as target:
        print(os.getpid(), file=target)
if os.environ.get("TEST_DELAY_ATTACH") and "ProxyCommand=false" in sys.argv and "-O" not in sys.argv:
    if marker := os.environ.get("TEST_ATTACH_MARKER"):
        open(marker, "wb").close()
    time.sleep(2.5)
def local(arg):
    if arg.startswith("ProxyCommand=") and arg != "ProxyCommand=false":
        return "ProxyCommand=" + os.environ.get("TEST_PROXY", {proxy!r})
    if arg == "root@colab-runtime":
        return {(getpass.getuser() + '@colab-runtime')!r}
    return arg.replace("/dev/shm/oncolab-", "/tmp/oncolab-")
os.execv({ssh!r}, ["ssh", *map(local, sys.argv[1:])])
""")
        wrapper.chmod(0o700)
        profile = root / "config.toml"
        profile.write_text(f'workdir = "{root}"\n')
        self.env = dict(os.environ, HOME=directory, XDG_CONFIG_HOME=directory, PATH=f"{root}:{os.environ['PATH']}",
                   TERM="xterm", NO_COLOR="1")
        self.cli = [shutil.which("oncolab"), "--config", str(profile), "--attempts", "1"]

    def echo(self, *flags):
        with forked_pty([*self.cli, *flags, "echo", "hello"], size=(24, 100), env=self.env) as (pid, fd):
            output = bytes(read_pty(fd, timeout=12))
            return asyncio.run(wait_pty_exit(pid)), output

    def test_echo_hello_with_and_without_timings(self):
        for flags in ([], ["--timings"]):
            with self.subTest(flags=flags):
                if flags:
                    self.env["TEST_DELAY_ATTACH"] = "1"
                status, output = self.echo(*flags)
                self.assertEqual(status, 0, output)
                screen = pyte.Screen(100, 24)
                pyte.ByteStream(screen).feed(output)
                self.assertFalse(any(line.strip() for line in screen.display[screen.cursor.y:]), screen.display)
                lines = [line.rstrip() for line in screen.display[:screen.cursor.y]]
                if flags:
                    self.assertGreater(len(lines), 1)
                    for line in lines[:-1]:
                        self.assertRegex(line, r"^ *✓ .+ +\d+\.\ds$")
                    self.assertEqual(lines[-1], "hello")
                else:
                    self.assertEqual(lines, ["hello"])
                self.assertEqual(output[output.index(b"hello"):], b"hello\r\n")

    def test_ctrl_c_after_key_prompt_cancels_terminal_attachment(self):
        root = self.server.parent
        key = root / ".ssh" / "id_ed25519"
        host_key = root / "host_key"
        shutil.copy(key, host_key)
        self.server.write_text(self.server.read_text().replace(f"HostKey {key}", f"HostKey {host_key}"))
        asyncio.run(run_command(["ssh-keygen", "-p", "-P", "", "-N", "test phrase", "-f", str(key)], check=True))
        marker = root / "attaching"
        self.env.update(TEST_DELAY_ATTACH="1", TEST_ATTACH_MARKER=str(marker), SSH_AUTH_SOCK="")
        with forked_pty([*self.cli, "echo", "hello"], size=(24, 100), env=self.env) as (pid, fd):
            self.assertIn(b"passphrase", read_pty(fd, b"passphrase", timeout=5))
            os.write(fd, b"test phrase\n")
            asyncio.run(wait_file(marker))
            os.write(fd, b"\x03")
            output = read_pty(fd, timeout=8)
            self.assertEqual(asyncio.run(wait_pty_exit(pid)), 130, output)
            self.assertNotIn(b"hello", output)

    def test_master_signal_during_terminal_attachment_keeps_its_status(self):
        marker = self.server.parent / "attaching"
        master = self.server.parent / "master.pid"
        self.env.update(TEST_DELAY_ATTACH="1", TEST_ATTACH_MARKER=str(marker), TEST_MASTER_PID=str(master))
        with forked_pty([*self.cli, "echo", "hello"], size=(24, 100), env=self.env) as (pid, fd):
            asyncio.run(wait_file(marker))
            os.kill(int(master.read_text()), signal.SIGKILL)
            output = read_pty(fd, timeout=8)
            self.assertEqual(asyncio.run(wait_pty_exit(pid)), 137, output)
            self.assertIn(b"SSH terminated by signal 9.", output)

    def test_cancelling_batch_authentication_stops_the_proxy(self):
        lock = self.server.parent / "proxy.lock"
        ready = self.server.parent / "proxy.ready"
        proxy = ("import fcntl, signal; from pathlib import Path; "
                 f"f = open({str(lock)!r}, 'w'); fcntl.flock(f, fcntl.LOCK_EX); "
                 f"Path({str(ready)!r}).touch(); signal.alarm(10); signal.pause()")
        self.env["TEST_PROXY"] = shlex.join([sys.executable, "-c", proxy])

        async def cancel():
            master, slave = os.openpty()
            try:
                async with running_process([*self.cli, "echo", "hello"], stdin=slave, stdout=slave, stderr=slave,
                                           env=self.env) as launcher:
                    await wait_file(ready)
                    launcher.terminate()
                    self.assertEqual(await asyncio.wait_for(launcher.wait(), 5), 143)
                    with lock.open() as probe:
                        fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
            finally:
                os.close(slave)
                os.close(master)
        for term in ("xterm", "dumb"):
            with self.subTest(term=term):
                self.env["TERM"] = term
                ready.unlink(missing_ok=True)
                asyncio.run(cancel())

    def test_existing_terminal_works_when_private_pty_allocation_is_denied(self):
        self.cli[:1] = ["-c", """import errno, sys
from unittest.mock import patch
from oncolab.cli import main
with patch("os.openpty", side_effect=PermissionError(errno.EACCES, "restricted PTY allocation")):
    sys.exit(main())
"""]
        for term in ("xterm", "dumb"):
            with self.subTest(term=term):
                self.env["TERM"] = term
                status, output = self.echo()
                self.assertEqual(status, 0, output)
                self.assertTrue(output.endswith(b"hello\r\n"), output)

    def test_refused_terminal_does_not_fall_back_to_headless_echo(self):
        with self.server.open("a") as config:
            config.write("PermitTTY no\n")
        status, output = self.echo()
        self.assertNotEqual(status, 0, output)
        self.assertNotIn(b"hello", output)
        screen = pyte.Screen(100, 24)
        pyte.ByteStream(screen).feed(output)
        self.assertTrue(any(line.strip() for line in screen.display), "empty terminal on PTY refusal")
