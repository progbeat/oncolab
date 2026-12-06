"""OpenSSH PTY regression for the exact final screen of oncolab echo hello."""
import asyncio
import getpass
import os
import shlex
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

import pyte

from allocator_fixture import fake_colab, fake_runtime
from process_fixture import forked_pty, read_pty, run_command, wait_pty_exit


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
import os, sys
from pathlib import Path
args = sys.argv[1:]
proxy = {self.proxy!r}
if "-O" not in args:
    attempts = Path({str(self.root / "ssh-attempts")!r})
    if os.environ.get("TEST_INITIAL_SSH_TIMEOUT") and not attempts.exists():
        args[:0] = ["-o", "ConnectTimeout=1"]
        proxy = "sleep 5"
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

    def launch(self, options, command):
        with forked_pty([*self.cli, *options, "--", *command], size=(24, 100), env=self.env) as (pid, fd):
            data = bytes(read_pty(fd, timeout=10))
            return asyncio.run(wait_pty_exit(pid)), data

    def test_echo_prints_only_hello(self):
        code, data = self.launch([], ["echo", "hello"])
        self.assertEqual(code, 0, data)
        self.assertEqual(self.screen(data), ["hello".ljust(100), *[" " * 100] * 23])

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
