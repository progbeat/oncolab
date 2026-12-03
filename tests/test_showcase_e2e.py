"""Run the installed CLI and remote runner together without allocating a VM."""
import asyncio
import os
from pathlib import Path

from allocator_fixture import fake_colab, fake_runtime
import shutil
import socket
import sys
import tempfile
import time
import unittest

from process_fixture import run_command


SSH = r'''
import os
import shlex
import sys

args = sys.argv[1:]
if "-O" in args:
    if "forward" in args:
        print("remote port forwarding failed", file=sys.stderr)
        raise SystemExit(255)
    raise SystemExit(0)
assert args[-2] == "root@colab-runtime", f"unknown SSH destination {args[-2]!r}"
assert len(os.fsencode(args[-1])) < 128 * 1024, "SSH command exceeds Linux shell-argument limit"
ram = os.environ["FAKE_RAM"] + "/oncolab-"
shell_command = args[-1].replace("/dev/shm/oncolab-", ram)
command = shlex.split(shell_command)
if "-M" in args:
    if command[:3] == ["command", "-v", "uv"]:
        if os.environ.get("TEST_UV_MISSING"):
            os.execve("/bin/sh", ["sh", "-c", shell_command], dict(os.environ, PATH="/fixture-without-uv"))

    assert "127.0.0.1:18080:127.0.0.1:8765" in args
    for i, option in enumerate(args):
        if option == "-R" and args[i+1].startswith("/"):
            remote, local = args[i+1].split(":", 1)
            os.symlink(local, remote.replace("/dev/shm/oncolab-", ram))
        if option == "-L" and args[i+1].startswith("/"):
            local, remote = args[i+1].split(":", 1)
            os.symlink(remote.replace("/dev/shm/oncolab-", ram), local)
    # The bootstrap's private JSON also contains the remote directory paths.
    import tempfile
    with tempfile.TemporaryFile() as staged:
        staged.write(sys.stdin.buffer.read().replace(b"/dev/shm/oncolab-", os.fsencode(ram)))
        staged.seek(0)
        os.dup2(staged.fileno(), 0)
        os.execv("/bin/sh", ["sh", "-c", shell_command])
os.environ["TEST_COMMAND_VALUE"] = "ssh-only"
os.execv("/bin/sh", ["sh", "-c", shell_command])
'''


class Showcase(unittest.IsolatedAsyncioTestCase):
    async def test_task_files_and_teardown_use_profile_env_with_cli_override(self):
        await self.run_case(streamed=False)

    async def test_task_input_and_teardown_use_profile_env_without_consuming_main_stdin(self):
        await self.run_case(streamed=True)

    async def test_missing_uv_still_requests_release(self):
        await self.run_case(streamed=False, missing_uv=True)

    async def test_large_setup_and_payload_fit_in_one_ssh_request(self):
        await self.run_case(streamed=False, large=True)

    async def test_setup_failure_stops_vm_without_replaying_or_running_payload(self):
        await self.run_case(streamed=False, fail_setup=True)

    async def test_preparation_failure_retains_startup_timings(self):
        await self.run_case(streamed=False, bad_workdir=True)

    async def test_interpreter_start_failure_retains_headless_setup_timings(self):
        for phase in ("staging", "interrupted-staging", "runner"):
            with self.subTest(phase=phase):
                await self.run_case(streamed=False, broken_interpreter=phase)

    async def test_runner_lost_during_headless_setup_retains_timings(self):
        await self.run_case(streamed=False, runner_killed=True)

    async def test_failed_export_during_remote_setup_retains_forward_timing(self):
        for failure in ("export", "forward"):
            with self.subTest(failure=failure):
                await self.run_case(streamed=False, export_failure=failure)

    async def run_case(self, *, streamed, missing_uv=False, large=False, fail_setup=False, bad_workdir=False,
                       runner_killed=False, broken_interpreter=False, export_failure=False):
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
            if fail_setup:
                prepare = """run = 'echo started >> attempts; echo failed >&2; exit 7'"""
            if runner_killed:
                prepare = 'run = ["python3", "-c", "import os, signal, time; time.sleep(.2); os.kill(os.getppid(), signal.SIGKILL)"]'
            if large:
                prepare = prepare[:-1] + "; # " + "s" * 60_000 + prepare[-1]
            profile.write_text(f'''workdir = "{work}"
ports = ["18080:8765"]
[launch]
needs = []
entrypoint = ["sh", "-ec", 'test "$SHARED" = profile; test "$COMMAND_ONLY" = ssh-only; exec "$@"', "entrypoint"]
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
teardown = 'test "$VALUE" = shared; test "$COMMAND_ONLY" = shared-only; printf teardown > done'
[setup.prepare]
{prepare}
''')
            env = {**os.environ, "PATH": f"{root}:{os.environ['PATH']}", "FAKE_RAM": str(fake_ram),
                   "XDG_CONFIG_HOME": str(root), "NO_COLOR": "1", **fake_runtime(root)}
            uv = root / "uv"
            uv.write_text("#!/bin/sh\n" + ("echo interpreter unavailable >&2; exit 42\n" if broken_interpreter == "runner"
                            else 'shift 2; exec "$@"\n'))
            uv.chmod(0o755)
            if broken_interpreter in ("staging", "interrupted-staging"):
                interpreter = root / "python3"
                interpreter.write_text("#!/bin/sh\nexit " + ("130" if broken_interpreter == "interrupted-staging" else "42") + "\n")
                interpreter.chmod(0o755)
            released = root / "released"
            env["TEST_RELEASE_MARKER"] = str(released)
            if missing_uv:
                env.update(TEST_UV_MISSING="1", TEST_RELEASE_MARKER=str(released), TEST_RELEASE_STATUS="21")
            if bad_workdir:
                work.touch()
            if export_failure:
                env["TEST_NFS_FAILURE"] = export_failure
                rclone = root / "rclone"
                rclone.write_text(f"#!{sys.executable}\n" + r'''
import http.client, os, socket, sys, time
from pathlib import Path
with socket.socket(socket.AF_UNIX) as listener:
    listener.bind(sys.argv[sys.argv.index("--rc-addr") + 1].removeprefix("unix://"))
    listener.listen(1)
    with listener.accept()[0] as peer:
        with peer.makefile("rb") as request:
            request.readline()
            headers = http.client.parse_headers(request)
            request.read(int(headers["Content-Length"]))
        while not Path(sys.argv[0]).with_name("vm").joinpath("prepared").exists():
            time.sleep(.02)
        body = b'{"addr":"127.0.0.1:9100"}'
        peer.sendall(f"HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\n\r\n".encode())
        peer.sendall(body if os.environ["TEST_NFS_FAILURE"] == "forward" else body[:1])
sys.stdin.buffer.read()
''')
                rclone.chmod(0o755)
                (root / "host").mkdir()
            result = await run_command([executable, *(["--timings"] if bad_workdir or runner_killed or broken_interpreter or missing_uv or export_failure else []),
                                     *(["-v", f"{root}/host:/mnt/vol:ro"] if export_failure else []), "--config", str(profile), "--profile", "web", "-e", "VALUE=override", "--",
                                     "sh", "-ec", 'test "$VALUE" = override; test "$SHARED" = profile; test -z "$(find "$FAKE_RAM" -name "*env.json")"; test -z "$(find "$FAKE_RAM" -name "*argv.json")"; test "${#1}" = "${2:-0}"; cat',
                                     *(["fixture", "p" * 60_000, "60000"] if large else [])],
                                    env=env, input="main stdin\n", text=True, timeout=20)
            if export_failure:
                self.assertEqual(result.returncode, 255 if export_failure == "forward" else 1, result.stderr)
                self.assertRegex(result.stderr, r"✗ Setting up… +\d+\.\ds")
                self.assertRegex(result.stderr, r"✗ Connecting NFS export for /mnt/vol… +\d+\.\ds")
                rows = [line for line in result.stderr.splitlines() if line.lstrip().startswith(("✓", "✗"))]
                self.assertEqual(len({len(line) for line in rows}), 1, rows)
                reason = "SSH could not open a reverse port" if export_failure == "forward" else "Could not start local NFS export"
                self.assertEqual(result.stderr.count(reason), 1)
                self.assertNotIn("Missing SSH port", result.stderr)
                return
            if broken_interpreter:
                if broken_interpreter == "interrupted-staging":
                    self.assertEqual(result.returncode, 130, result.stderr)
                    self.assertIn("[cancelled]", result.stderr)
                    self.assertNotIn("✗", result.stderr)
                    return
                self.assertEqual(result.returncode, 42, result.stderr)
                self.assertIn("✓ Connecting via SSH…", result.stderr)
                self.assertEqual(list(fake_ram.glob("*-job")), [])
                if broken_interpreter == "runner":
                    self.assertIn("interpreter unavailable", result.stderr)
                    self.assertRegex(result.stderr, r"✓ Receiving launch data… +\d+\.\ds\n  ✗ Starting remote setup… +\d+\.\ds")
                else:
                    self.assertIn("✗ Setting up…", result.stderr)
                return
            if runner_killed:
                self.assertEqual(result.returncode, 137, result.stderr)
                self.assertEqual(result.stdout, "")
                self.assertRegex(result.stderr, r"✗ Setting up… +\d+\.\ds")
                self.assertNotIn("Starting remote setup…", result.stderr)
                return
            if bad_workdir:
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertRegex(result.stderr, r"✗ Starting remote runner… +\d+\.\ds")
                self.assertIn("[Remote preparation failed]", result.stderr)
                return
            if fail_setup:
                self.assertEqual(result.returncode, 7, result.stderr)
                self.assertIn("[Setup failed]", result.stderr)
                self.assertEqual(result.stdout, "")
                self.assertEqual((work / "attempts").read_text(), "started\n")
                self.assertFalse(released.exists())
                return
            if missing_uv:
                self.assertEqual(result.returncode, 127)
                self.assertIn("✓ Connecting via SSH…", result.stderr)
                self.assertRegex(result.stderr, r"✗ Setting up… +\d+\.\ds\n  ✗ Starting remote setup… +\d+\.\ds")
                self.assertIn("[Setup could not start] uv is not available", result.stderr)
                self.assertIn("[VM release unconfirmed]", result.stderr)
                self.assertIn("VM 'fixture-vm'", result.stderr)
                deadline = time.monotonic() + 5
                while not released.exists() and time.monotonic() < deadline:
                    await asyncio.sleep(.02)
                self.assertTrue(released.exists())
                return
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertFalse(released.exists())
            self.assertEqual(result.stdout, "main stdin\n")
            self.assertEqual((work / "data").read_text(), "copied")
            self.assertEqual((work / "data").stat().st_mode & 0o777, 0o640)
            self.assertEqual((work / "done").read_text(), "teardown")
            self.assertFalse((work / "prepare.sh").exists())
