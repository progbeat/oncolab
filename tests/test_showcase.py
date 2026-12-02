import asyncio
import io
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from signal import SIGKILL
from unittest.mock import patch

from oncolab import cli, remote
from oncolab.transfers import FileTransfers
from oncolab.config import ConfigError, plan


class ShowcaseConfig(unittest.TestCase):
    def test_showcase_normalizes_shared_drive_services_and_copies(self):
        profile = Path(__file__).resolve().parents[1] / "examples" / "showcase.toml"
        config, rclone_path, _ = plan(
            profile, cli_mounts=["source=gdrive:work,target=/content/work"],
            cli_ports=["8080:8765", "9000:90"],
        )
        own = config["setup"]
        self.assertEqual(config["ports"], [(8080, 8765), (9000, 90)])
        self.assertEqual(config["env"], {"COLAB_DRIVE": "/content/work"})
        self.assertEqual(own["work"]["mount"], "mounts.work")
        self.assertEqual(config["mounts"]["mounts.work"]["source"], "gdrive:work")
        self.assertEqual(len(config["mounts"]), 1)
        self.assertEqual(rclone_path, (profile.parent / "rclone-colab.conf").resolve())
        self.assertEqual(own["git"]["copies"], [(str(profile.parent / "install-git.sh"), "-", None)])
        self.assertEqual(own["git-on"]["needs"], ["git"])
        self.assertEqual(own["preview"]["start"][:3], ["python3", "-m", "http.server"])
        self.assertIn("teardown", own["preview"])

    def test_copy_modes_exact_argv_and_rejected_conflicts(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "stdin.txt").write_text("hello")
            (root / "regular.txt").write_text("there")
            profile = root / "config.toml"
            profile.write_text("""
[setup.a]
copy = ["stdin.txt:-", {source = "regular.txt", target = "relative/plain", chmod = 0o000}]
run = ["echo", ""]
""")
            config, _, _ = plan(profile)
            self.assertEqual(config["setup"]["a"]["argv"], ["echo", ""])
            top, grouped = cli.prepare_copies(config, [], [])
            self.assertFalse(top)
            self.assertEqual(grouped["a"], [
                ((root / "stdin.txt").resolve(), "-", 0o600),
                ((root / "regular.txt").resolve(), "/content/relative/plain", 0),
            ])
            for contents in (
                '[setup.a]\ncopy = ["a:-", "b:-"]\nrun = "true"',
                '[setup.a]\ncopy = "a:-"',
                '[setup.a]\nstart = [""]',
                '[setup.a]\nrun = "true"\nstart = "true"',
                '[setup.a]\nrun = "true"\nready = "true"',
                '[setup.a]\nrun = "true"\nneeds = ["b"]\ndepends = []',
                'ports = ["0:80"]',
            ):
                with self.subTest(contents=contents):
                    profile.write_text(contents)
                    with self.assertRaises(ConfigError):
                        plan(profile)

    def test_explicit_cli_rclone_mount_and_ports_no_implicit_bind(self):
        with tempfile.TemporaryDirectory() as tmp:
            profile = Path(tmp) / "profile.toml"
            profile.write_text('[rclone]\nconfig = "drive.conf"\n')
            for spec, message in (
                ("type=gdrive,source=gdrive:work,target=/content/work", "unknown key"),
                ("source=work,target=/content/work", "REMOTE:PATH"),
                ("source=/tmp/local:work,target=/content/work", "REMOTE:PATH"),
                ("source=-first:work,target=/content/work", "REMOTE:PATH"),
                ("source= first:work,target=/content/work", "REMOTE:PATH"),
                ("source=first :work,target=/content/work", "REMOTE:PATH"),
            ):
                with self.assertRaisesRegex(ConfigError, message):
                    plan(profile, cli_mounts=[spec])
            with self.assertRaisesRegex(ConfigError, "Conflicting remote ports"):
                plan(profile, cli_ports=["8080:80", "8080:90"])
            config, _, _ = plan(profile, cli_mounts=["source=Other Remote:path:more,target=work,readonly",
                                                     "source=team+archive@org:Reports,target=/mnt/reports",
                                                     "source=team@org:,target=/mnt/team"])
            self.assertEqual(config["mounts"]["mounts.cli-1"],
                             {"source": "Other Remote:path:more", "target": "/content/work", "read_only": True})
            self.assertEqual(config["mounts"]["mounts.cli-2"]["source"], "team+archive@org:Reports")
            self.assertEqual(config["mounts"]["mounts.cli-3"]["source"], "team@org:")
            with profile.open("a") as config_file:
                config_file.write('[setup.use]\nrun = ["true"]\nneeds = ["mounts.cli-1"]\n')
            with self.assertRaisesRegex(ConfigError, "unknown dependency"):
                plan(profile, cli_mounts=["source=Other:work,target=/content/work"])


async def run(_, command):
    if callable(command):
        return await command()


class ShowcaseRuntime(unittest.IsolatedAsyncioTestCase):

    async def test_session_close_releases_a_pending_file_request(self):
        with tempfile.TemporaryDirectory() as tmp:
            transfers = FileTransfers()
            path = str(Path(tmp) / "stream")
            await transfers.start(path)
            reader, writer = await asyncio.open_unix_connection(path)
            try:
                async with asyncio.timeout(1):
                    while not transfers.active:
                        await asyncio.sleep(0)
                await asyncio.wait_for(transfers.close(), 1)
                self.assertEqual(await asyncio.wait_for(reader.read(), 1), b"")
            finally:
                writer.close()
                await writer.wait_closed()

    async def test_receiver_closing_early_is_not_a_local_read_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "input"
            source.write_bytes(b"x" * (2 * 1024 * 1024))
            transfers = FileTransfers()
            raw = transfers.input_file(source)
            archive, _, _ = transfers.archive([(source, "/target", None)])
            path = str(Path(tmp) / "stream")
            await transfers.start(path)
            try:
                for key in (raw, archive):
                    with self.subTest(key=key):
                        async with remote.file_stream({"copy_socket": path}, key) as stream:
                            result = await remote.command_result(["head", "-c", "1"], stdin=stream)
                        self.assertEqual(result.returncode, 0)
                        self.assertEqual(len(result.stdout), 1)
                        await asyncio.wait_for(asyncio.gather(*transfers.active), 2)
                        self.assertFalse(transfers.failure.done())
            finally:
                await transfers.close()

    def test_main_reports_service_exit_after_readiness_instead_of_success(self):
        plan = {"setup": {}, "mounts": {}}
        args = ["remote.py", "/unused", "0", json.dumps(plan), "true"]
        with (
            patch.dict(os.environ, {}),
            patch.object(remote.sys, "argv", args),
            patch.object(remote, "enter_workdir"),
            patch.object(remote, "progress_async", return_value=0),
            patch.object(remote.Lifecycle, "check_services", side_effect=RuntimeError("service exited")),
            patch("sys.stderr", new_callable=io.StringIO) as stderr,
            patch.object(remote, "run_payload") as payload,
            patch.object(remote, "queue_vm_release") as release,
        ):
            self.assertEqual(remote.main(), 1)
            payload.assert_not_called()
            release.assert_not_called()
            self.assertIn("service exited", stderr.getvalue())

    async def test_early_service_exit_cannot_pass_ready_or_start_dependent_task(self):
        lifecycle = remote.Lifecycle()
        lifecycle.environment = os.environ.copy()
        graph = {
            "service": {"description": "service", "needs": [],
                        "start": [sys.executable, "-c", "raise SystemExit(4)"],
                        "ready": ["true"]},
            "after": {"description": "after", "needs": ["service"], "argv": ["true"]},
        }
        try:
            with self.assertRaisesRegex(RuntimeError, "exited before readiness"):
                await lifecycle.prepare(run, {"setup": graph}, None)
            self.assertNotIn("setup:after", lifecycle.began)
        finally:
            self.assertTrue(await lifecycle.cleanup(None))

    async def test_failed_or_cancelled_setup_does_not_wait_for_detached_output_writer(self):
        with tempfile.TemporaryDirectory() as tmp:
            for cancel in (True, False):
                with self.subTest(cancel=cancel):
                    pid_file = Path(tmp) / str(cancel)
                    command = [sys.executable, "-c", """
import subprocess, sys, time
from pathlib import Path
child = subprocess.Popen(["sleep", "20"], start_new_session=True)
Path(sys.argv[1]).write_text(str(child.pid))
if sys.argv[2] == "True":
    time.sleep(20)
else:
    sys.stderr.buffer.write(bytes(range(256)) * 800)
    sys.exit(7)
""", str(pid_file), str(cancel)]
                    run = asyncio.create_task(remote.command_result(command))
                    try:
                        async with asyncio.timeout(2):
                            while not pid_file.exists() or not pid_file.read_text():
                                await asyncio.sleep(.01)
                            if cancel:
                                run.cancel()
                                done, _ = await asyncio.wait((run,), timeout=1)
                                self.assertIn(run, done)
                                self.assertTrue(run.cancelled())
                            else:
                                result = await run
                                self.assertEqual(result.returncode, 7)
                                self.assertEqual(result.stderr, bytes(range(256)) * 800)
                    finally:
                        if pid_file.exists():
                            try:
                                os.kill(int(pid_file.read_text()), SIGKILL)
                            except ProcessLookupError:
                                pass
                        run.cancel()
                        await asyncio.gather(run, return_exceptions=True)

    async def test_service_launch_failure_reports_actual_exec_error(self):
        lifecycle = remote.Lifecycle()
        lifecycle.environment = os.environ.copy()
        with self.assertRaises(FileNotFoundError) as caught:
            await lifecycle.start("service", {"start": ["/oncolab-missing"]}, remote.DEVNULL)
        self.assertEqual(caught.exception.filename, "/oncolab-missing")
        self.assertFalse(lifecycle.services)

    async def test_failed_payload_exits_promptly_with_a_stubborn_service(self):
        step = {"description": "server", "needs": [], "start": ["sh", "-c", "trap '' TERM; exec sleep 30"]}
        plan = {"mounts": {}, "setup": {"server": step}, "entrypoint": []}
        with (patch.object(sys, "argv", ["remote", "/unused", "0", json.dumps(plan), "false"]),
              patch.object(remote, "enter_workdir"), patch.dict(os.environ)):
            self.assertEqual(await asyncio.wait_for(remote.run_remote(), 2), 1)

    async def test_service_workers_stop_before_dependency_teardown(self):
        with tempfile.TemporaryDirectory() as tmp:
            ready, release, late = (Path(tmp) / name for name in ("ready", "release", "late"))
            # The leader exits on TERM. Its worker ignores TERM and waits for
            # the dependency to begin teardown.
            script = '''(trap '' TERM; touch "$1"; while [ ! -e "$2" ]; do sleep .01; done; touch "$3") & wait'''
            graph = {
                "storage": {"description": "storage", "needs": [], "argv": ["true"],
                            "teardown": ["sh", "-ec", 'touch "$1"; sleep .2; test ! -e "$2"', "sh", release, late]},
                "service": {"description": "service", "needs": ["storage"],
                            "start": ["sh", "-c", script, "sh", ready, release, late],
                            "ready": ["test", "-e", ready]},
            }
            lifecycle = remote.Lifecycle()
            lifecycle.environment = os.environ.copy()
            self.assertEqual(await lifecycle.prepare(run, {"setup": graph}, None), 0)
            self.assertTrue(await lifecycle.cleanup(None))

    async def test_ready_attempt_can_use_more_than_two_seconds(self):
        lifecycle = remote.Lifecycle()
        lifecycle.environment = os.environ.copy()
        step = {
            "description": "service",
            "start": [sys.executable, "-c", "import time; time.sleep(30)"],
            "ready": [sys.executable, "-c", "import time; time.sleep(2.1)"],
        }
        try:
            await asyncio.wait_for(lifecycle.start("service", step, remote.DEVNULL), 5)
        finally:
            if service := lifecycle.services.get("service"):
                await remote.stop_group(service)

    async def test_ready_service_can_read_stdin_after_the_main_command_starts(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "source"
            source.write_bytes(b"x" * 1024 * 1024)
            socket = str(root / "stream")
            transfers = FileTransfers()
            await transfers.start(socket)
            lifecycle = remote.Lifecycle()
            lifecycle.environment = os.environ.copy()
            script = "touch ready; while [ ! -e trigger ]; do sleep .02; done; cat > received; touch done; sleep 30"
            step = {"description": "server", "needs": [], "start": ["sh", "-c", 'cd "$1"; ' + script, "sh", tmp],
                    "input": transfers.input_file(source), "ready": ["test", "-f", str(root / "ready")]}
            try:
                self.assertEqual(await asyncio.wait_for(lifecycle.prepare(run, {
                    "copy_socket": socket, "setup": {"server": step}}, None), 4), 0)
                (root / "trigger").touch()
                async with asyncio.timeout(4):
                    while not (root / "done").exists():
                        await asyncio.sleep(.02)
                self.assertEqual((root / "received").read_bytes(), source.read_bytes())
            finally:
                await lifecycle.cleanup(None)
                await transfers.close()
