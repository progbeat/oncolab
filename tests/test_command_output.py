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
if os.environ.get("TEST_DELAY_ATTACH") and "ProxyCommand=false" in sys.argv and "-O" not in sys.argv:
    time.sleep(2.5)
def local(arg):
    if arg.startswith("ProxyCommand=") and arg != "ProxyCommand=false":
        return {('ProxyCommand=' + proxy)!r}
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

    def test_refused_terminal_does_not_fall_back_to_headless_echo(self):
        with self.server.open("a") as config:
            config.write("PermitTTY no\n")
        status, output = self.echo()
        self.assertNotEqual(status, 0, output)
        self.assertNotIn(b"hello", output)
        screen = pyte.Screen(100, 24)
        pyte.ByteStream(screen).feed(output)
        self.assertTrue(any(line.strip() for line in screen.display), "empty terminal on PTY refusal")
