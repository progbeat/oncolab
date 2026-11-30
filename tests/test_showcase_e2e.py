"""Run the installed CLI and remote runner together without allocating a VM."""
import os
from pathlib import Path

from allocator_fixture import fake_colab
import shutil
import socket
import subprocess
import sys
import tempfile
import unittest


SSH = r'''
import os
import shlex
import sys

args = sys.argv[1:]
if "-O" in args:
    raise SystemExit(0)
ram = os.environ["FAKE_RAM"] + "/oncolab-"
command = shlex.split(args[-1].replace("/dev/shm/oncolab-", ram))
if "-M" in args:
    assert "127.0.0.1:18080:127.0.0.1:8765" in args
    for i, option in enumerate(args):
        if option == "-L" and args[i+1].startswith("/"):
            local, remote = args[i+1].split(":", 1)
            os.symlink(remote.replace("/dev/shm/oncolab-", ram), local)
    if "-N" in args:
        assert not sys.stdin.buffer.read()
        raise SystemExit(0)
    # The bootstrap's private JSON also contains the remote directory paths.
    import subprocess
    data = sys.stdin.buffer.read().replace(b"/dev/shm/oncolab-", os.fsencode(ram))
    raise SystemExit(subprocess.run([sys.executable, *command[1:]], input=data).returncode)
if command[:4] == ["uv", "run", "--no-project", "python3"]:
    if os.environ.get("TEST_OWNER_UV_MISSING") and '"pipeline_role": "setup"' in command[-1]:
        print("bash: line 1: uv: command not found", file=sys.stderr)
        raise SystemExit(127)
    command = command[3:]
assert command[0] == "python3"
if "command_gate_main(progress)" in command[2]:
    os.environ["TEST_COMMAND_VALUE"] = "ssh-only"
os.execv(sys.executable, [sys.executable, *command[1:]])
'''


class Showcase(unittest.TestCase):
    def test_task_files_and_teardown_use_profile_env_with_cli_override(self):
        self.run_case(streamed=False)

    def test_task_input_and_teardown_use_profile_env_without_consuming_main_stdin(self):
        self.run_case(streamed=True)

    def test_missing_uv_is_a_setup_failure_and_releases_the_vm(self):
        self.run_case(streamed=False, missing_uv=True)

    def test_parallel_preflight_error_stops_even_if_setup_teardown_fails(self):
        self.run_case(streamed=False, missing_command_env=True)

    def test_exec_error_is_distinct_from_user_command_exit_127(self):
        for missing in (False, True):
            with self.subTest(missing=missing):
                self.run_case(streamed=False, exec_result="missing" if missing else "exit-127")

    def run_case(self, *, streamed, missing_uv=False, missing_command_env=False, exec_result=None):
        executable = shutil.which("oncolab")
        self.assertIsNotNone(executable)
        with tempfile.TemporaryDirectory(prefix="oc-e2e-", dir="/tmp") as directory:
            root = Path(directory).resolve()
            try:
                with socket.socket(socket.AF_UNIX) as probe:
                    probe.bind(str(root / "probe"))
            except PermissionError:
                self.skipTest("sandbox does not allow Unix sockets")
            work, fake_ram = root / "vm", root / "ram"
            fake_ram.mkdir()
            fake_colab(root)
            ssh = root / "ssh"
            ssh.write_text(f"#!{sys.executable}\n{SSH}")
            ssh.chmod(0o755)
            # Task stdin writes a file before the dependent copy is materialized.
            (root / "prepare.sh").write_text('test "$VALUE" = shared\ntest "$COMMAND_ONLY" = shared-only\nprintf setup > prepared\n')
            (root / "data.txt").write_text("copied")
            profile = root / "test.toml"
            prepare = ('copy = "prepare.sh:-"\nrun = ["bash", "-e", "-o", "pipefail", "-s"]' if streamed
                       else """run = 'test "$VALUE" = shared; test "$COMMAND_ONLY" = shared-only; printf setup > prepared'""")
            teardown_exit = "; false" if missing_command_env or exec_result else ""
            entrypoint = "" if exec_result else """entrypoint = ["sh", "-ec", 'test "$SHARED" = profile; test "$COMMAND_ONLY" = ssh-only; exec "$@"', "entrypoint"]"""
            profile.write_text(f'''workdir = "{work}"
ports = ["18080:8765"]
[launch]
needs = []
{entrypoint}
[env]
VALUE = "shared"
SHARED = "profile"
COMMAND_ONLY = "shared-only"
[profiles.web.launch]
needs = ["transfer"]
[profiles.web.launch.env]
VALUE = "${{NOT_DEFINED_ON_REMOTE}}"
COMMAND_ONLY = "${{TEST_COMMAND_VALUE}}"
[setup.transfer]
needs = ["prepare"]
copy = [{{ source = "data.txt", target = "data", chmod = 0o640 }}]
run = 'test "$(cat prepared)" = setup'
teardown = 'test "$VALUE" = shared; test "$COMMAND_ONLY" = shared-only; printf teardown > done{teardown_exit}'
[setup.prepare]
{prepare}
''')
            env = {**os.environ, "PATH": f"{root}:{os.environ['PATH']}", "FAKE_RAM": str(fake_ram),
                   "XDG_CONFIG_HOME": str(root), "NO_COLOR": "1", "TEST_RELEASE_MARKER": str(root / "released")}
            env.pop("ONCOLAB_PARALLEL_SETUP", None)
            if missing_uv:
                env.update(TEST_OWNER_UV_MISSING="1", TEST_RELEASE_MARKER=str(root / "released"))
            override = [] if missing_command_env else ["-e", "VALUE=override"]
            env.pop("NOT_DEFINED_ON_REMOTE", None)
            if exec_result == "missing":
                command = [str(root / "no-such-command")]
            elif exec_result == "exit-127":
                command = ["/bin/sh", "-c", "touch payload-ran; exit 127"]
            else:
                command = ["sh", "-ec", 'test "$VALUE" = override; test "$SHARED" = profile; test -z "$(find "$FAKE_RAM" -name "*env.json")"; cat']
            result = subprocess.run([executable, "--config", str(profile), "--profile", "web", *override, "--", *command],
                                    env=env, input="main stdin\n", text=True, capture_output=True, timeout=20)
            if exec_result:
                self.assertEqual(result.returncode, 125, result.stderr)
                self.assertIn("[Cleanup incomplete]", result.stderr)
                self.assertIs((root / "released").exists(), exec_result == "missing")
                self.assertIs((work / "payload-ran").exists(), exec_result == "exit-127")
                self.assertEqual("colab sessions" in result.stderr, exec_result == "exit-127")
                return
            if missing_command_env:
                self.assertEqual(result.returncode, 125, result.stderr)
                self.assertEqual(result.stdout, "")
                self.assertIn("[Command could not start]", result.stderr)
                self.assertIn("[Cleanup incomplete]", result.stderr)
                self.assertNotIn("colab sessions", result.stderr)
                self.assertEqual((work / "done").read_text(), "teardown")
                self.assertEqual((root / "released").read_text(), "stop\n")
                return
            if missing_uv:
                self.assertEqual(result.returncode, 127, result.stderr)
                self.assertIn("[Setup could not start] uv is not available on the Colab VM.", result.stderr)
                self.assertNotIn("[SSH connection failed]", result.stderr)
                self.assertTrue((root / "released").exists())
                return
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout, "main stdin\n")
            self.assertEqual((work / "data").read_text(), "copied")
            self.assertEqual((work / "data").stat().st_mode & 0o777, 0o640)
            self.assertEqual((work / "done").read_text(), "teardown")
            self.assertEqual((root / "released").read_text(), "stop\n")
            self.assertFalse((work / "prepare.sh").exists())
