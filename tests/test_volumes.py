import asyncio
import io
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from threading import Event
from unittest.mock import AsyncMock, Mock, patch

from oncolab import cli
from oncolab.cli import prepare_copies
from oncolab.config import ConfigError, plan
from oncolab.processes import stop_process
from oncolab.volumes import LocalVolumes


class VolumePlanTests(unittest.TestCase):
    def test_uses_regular_setup_dependencies_and_resolves_sources(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            (root / "data").mkdir()
            (root / "out").mkdir()
            profile = root / "profile.toml"
            profile.write_text('''
[setup.consume]
needs = ["data"]
run = ["true"]
[setup.data]
volume = { source = "data", target = "data", readonly = true }
''')
            parsed, ini, _ = plan(profile, cli_volumes=[f"{root / 'out'}:/mnt/results"])
            self.assertIsNone(ini)
            order = list(parsed["setup"])
            self.assertCountEqual(order, ["data", "consume", "local-volume-1"])
            self.assertLess(order.index("data"), order.index("consume"))
            self.assertEqual(parsed["volumes"]["data"], {
                "source": str((root / "data").resolve()), "target": "/content/data", "read_only": True,
            })
            self.assertFalse(parsed["volumes"]["local-volume-1"]["read_only"])

    def test_rejects_mount_overlap_and_hooks(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            profile = root / "profile.toml"
            profile.write_text('')
            with self.assertRaisesRegex(ConfigError, "target overlaps"):
                plan(profile, cli_volumes=[f"{root}:/mnt/a:ro", f"{root}:/mnt/a/b:ro"])
            with self.assertRaisesRegex(ConfigError, "source overlaps"):
                plan(profile, cli_volumes=[f"{root}:/mnt/a:ro", f"{root}:/mnt/b"])
            with self.assertRaisesRegex(ConfigError, "existing local directory"):
                plan(profile, cli_volumes=[f"{root / 'missing'}:/mnt/missing:ro"])
            profile.write_text('''
[setup.volume]
volume = { source = ".", target = "/mnt/a" }
teardown = ["true"]
''')
            with self.assertRaisesRegex(ConfigError, "manages its own"):
                plan(profile)

    def test_writable_volume_overlap_uses_host_identity(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            (root / "Named").mkdir()
            (root / "Named" / "child").mkdir()
            alias = root / "named"
            if not alias.is_dir():
                self.skipTest("case-sensitive filesystem")
            profile = root / "profile.toml"
            profile.touch()
            for source in (alias, alias / "child"):
                with self.subTest(source=source), self.assertRaisesRegex(ConfigError, "source overlaps"):
                    plan(profile, cli_volumes=[f"{root / 'Named'}:/mnt/a", f"{source}:/mnt/b"])

    def test_copy_cannot_write_through_volume(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            profile = root / "profile.toml"
            profile.write_text('')
            parsed, *_ = plan(profile, cli_volumes=[f"{root}:/mnt/data:ro"])
            with self.assertRaisesRegex(ValueError, "overlap"):
                prepare_copies(parsed, [], [(str(profile), "/mnt/data/input")])


class VolumeLifecycleTests(unittest.TestCase):
    def test_wiring_creates_ordinary_tasks_after_opening_reverse_ports(self):
        local = LocalVolumes({"data": {"target": "/mnt/data", "read_only": False}}, False)
        local.ports = {"data": 9000}
        steps = {"prepare": {"needs": []}, "data": {"needs": ["prepare"]}}
        forward = AsyncMock(return_value=9001)
        tasks = asyncio.run(local.setup(forward, steps))
        forward.assert_awaited_once_with(9000)
        self.assertEqual(tasks["data"]["needs"], ["prepare"])
        self.assertEqual(tasks["data"]["argv"][-3:], ["/mnt/data", "9001", "rw"])
        self.assertEqual(tasks["data"]["teardown"], ["/usr/bin/umount", "--", "/mnt/data"])

    def test_reverse_port_never_uses_non_numeric_output(self):
        with patch.object(cli, "bootstrap_ssh", return_value=Mock(returncode=0, stdout=b"not a port")):
            with self.assertRaises(cli.SSHBootstrapError) as failure:
                asyncio.run(cli.reverse_port(["ssh"], "VM", 9998))
        self.assertFalse(failure.exception.retry)

    def test_lost_ssh_during_reverse_forward_retries_before_dispatch(self):
        from types import SimpleNamespace
        args = SimpleNamespace(attempts=2, retry_backoff=0, forward_agent=False, debug=False, timings=True)
        config = {"setup": {"volume": {"needs": [], "description": "Volume"}}, "workdir": "/content",
                  "entrypoint": [], "mounts": {}, "env": {"TEST_SECRET": "fixture"}}
        local = LocalVolumes({}, False)
        local.plans = {"volume": {"target": "/mnt/volume", "read_only": True}}
        local.ports = {"volume": 9000}
        def exchange(argv, data):
            return next(results) if "forward" in argv else subprocess.CompletedProcess(argv, 0)

        with (patch.object(cli, "ssh_options", return_value=(["colab", "ssh"], [], None)),
              patch.object(cli, "bootstrap_ssh", side_effect=exchange) as ssh,
              patch.object(cli, "call_command_ssh", return_value=(0, b"", False)) as payload,
              patch("sys.stderr", new_callable=io.StringIO) as summary,
              patch.object(cli, "ssh_cleanup", side_effect=lambda argv, **options: int(argv[-1].startswith("rm "))),
              ):
            results = iter((subprocess.CompletedProcess([], 255, b"", b"master closed"),
                            subprocess.CompletedProcess([], 0, b"8000", b"")))
            self.assertEqual(asyncio.run(cli.retry_ssh("vm", args, config, None, None, ["true"], (), {}, False,
                                          False, None, Event(), volumes=local)), 0)
        first, second = [json.loads(attempt.args[1]) for attempt in ssh.call_args_list if "-M" in attempt.args[0]]
        self.assertEqual(second[0], [directory + "/env.json" for directory in first])
        payload.assert_called_once()
        self.assertEqual(summary.getvalue().count("✓ Connecting via SSH…"), 1)
        self.assertNotIn("✗", summary.getvalue())

    def test_interrupted_shutdown_reaps_the_local_export(self):
        async def check():
            daemon = await asyncio.create_subprocess_exec(
                "sh", "-c", "trap '' TERM; echo ready; exec sleep 30",
                start_new_session=True, stdout=asyncio.subprocess.PIPE)
            try:
                await asyncio.wait_for(daemon.stdout.readline(), 2)
                closing = asyncio.create_task(stop_process(daemon))
                await asyncio.sleep(0)
                closing.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await closing
                self.assertIsNotNone(daemon.returncode)
            finally:
                if daemon.returncode is None:
                    daemon.kill()
                    await daemon.wait()
        asyncio.run(check())

    def test_cancelled_reverse_forward_does_not_open_later_ports(self):
        local = LocalVolumes({}, False)
        local.plans = {"one": {}, "two": {}}
        local.ports = {"one": 9001, "two": 9002}

        async def check():
            started = asyncio.Event()

            async def slow_forward(_):
                started.set()
                await asyncio.Future()

            forward = AsyncMock(side_effect=slow_forward)
            wiring = asyncio.create_task(local.setup(forward, {"one": {}, "two": {}}))
            await asyncio.wait_for(started.wait(), 1)
            wiring.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await wiring
            forward.assert_awaited_once_with(9001)

        asyncio.run(check())
