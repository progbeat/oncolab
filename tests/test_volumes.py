import asyncio
import errno
import io
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from threading import Event
from unittest.mock import AsyncMock, Mock, patch

from oncolab import cli, volume_hook
from oncolab.cli import prepare_copies
from oncolab.config import ConfigError, plan
from oncolab.processes import stop_process
from oncolab.volumes import PRIVATE_ROOT, LocalVolumes, rclone_rc

from process_fixture import run_command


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


class VolumeLifecycleTests(unittest.IsolatedAsyncioTestCase):
    def test_independent_local_exports_can_start_together(self):
        async def check():
            both = asyncio.Event()
            started = 0

            async def spawn(*args, **kwargs):
                nonlocal started
                started += 1
                if started == 2:
                    both.set()
                await asyncio.wait_for(both.wait(), 1)
                raise OSError("export unavailable")

            volumes = LocalVolumes(dict.fromkeys(("one", "two"), {"source": "/tmp", "read_only": True}), False)
            with (patch("shutil.which", return_value="rclone"), patch.object(asyncio, "create_subprocess_exec", spawn),
                  self.assertRaisesRegex(OSError, "export unavailable")):
                async with volumes:
                    self.fail("Failed export was admitted")
        asyncio.run(check())

    async def test_separate_launchers_exclude_the_same_private_volume_tree(self):
        plans = {"fixture": {"source": str(Path("/tmp").resolve()), "read_only": True}}
        with (patch("shutil.which", return_value="rclone"),
              patch.object(asyncio, "create_subprocess_exec", side_effect=OSError("fixture")) as spawn):
            for _ in range(2):
                with self.assertRaisesRegex(OSError, "fixture"):
                    await LocalVolumes(plans, False).__aenter__()
        exclusions = [args[args.index("--exclude") + 1] for args, _ in spawn.call_args_list]
        self.assertEqual(exclusions, [f"/{PRIVATE_ROOT.name}/**"] * 2)

    def test_mount_hook_respects_the_current_mount_at_the_target(self):
        with tempfile.TemporaryDirectory(prefix="volume target \r\v") as target:
            field = os.fsencode(target).replace(b" ", b"\\040")
            ours = b"127.0.0.1:/ " + field + b" nfs rw,proto=tcp,port=8000,addr=127.0.0.1 0 0\n"
            other = b"/dev/root " + field + b" ext4 rw,bind 0 0\n"
            with patch.object(volume_hook.os, "execl") as execute, patch.object(Path, "read_bytes") as mounts:
                mounts.return_value = b""
                volume_hook.run("unmount", target, "8000", "ro")
                execute.assert_not_called()
                mounts.return_value = ours
                volume_hook.run("unmount", target, "8000", "ro")
                execute.assert_called_once_with("/usr/bin/umount", "umount", "--", target)
                execute.reset_mock()
                mounts.return_value = ours + other
                for action in ("mount", "unmount"):
                    with self.subTest(action=action), self.assertRaises(ValueError):
                        volume_hook.run(action, target, "8000", "ro")
                mounts.return_value = ours.replace(b"addr=127.0.0.1", b"addr=127.0.0.2")
                with self.assertRaises(ValueError):
                    volume_hook.run("unmount", target, "8000", "ro")
                alias = Path(target) / "alias"
                alias.symlink_to("/", target_is_directory=True)
                mounts.return_value = ours.replace(field, field + b"/alias")
                with self.assertRaises(ValueError):
                    volume_hook.run("unmount", str(alias), "8000", "ro")
                execute.assert_not_called()

    async def rclone_with_nfs(self):
        rclone = shutil.which("rclone")
        if not rclone:
            self.skipTest("requires rclone with NFS support")
        env = {key: value for key, value in os.environ.items() if not key.startswith("RCLONE_")}
        types = await run_command([rclone, "rc", "--loopback", "serve/types"], env=env)
        if types.returncode or "nfs" not in json.loads(types.stdout)["types"]:
            self.skipTest("requires rclone with NFS support")
        return rclone, env

    async def test_consecutive_nfs_writes_coalesce_and_reach_host_on_close(self):
        await self.rclone_with_nfs()
        try:
            from pyNfsClient.mount import Mount
            from pyNfsClient.nfs3 import NFSv3
        except ImportError:
            self.skipTest("requires pyNfsClient")

        async def check(root):
            source = root / "data"
            source.mkdir()
            target = source / "result"
            target.touch()
            plans = {"out": {"source": str(source), "read_only": False}}
            blocks = [letter * 65536 for letter in "abcdefgh"]
            auth = dict(flavor=1, machine_name="test", uid=os.getuid(), gid=os.getgid(), aux_gid=[])
            async with LocalVolumes(plans, False) as exports:
                address = ("127.0.0.1", exports.ports["out"])
                mount = Mount(*address, 5, auth)
                with socket.create_connection(address, timeout=5) as mount.client:
                    handle = mount.mnt("/")["mountinfo"]["fhandle"]
                nfs = NFSv3(*address, 5, auth)
                with socket.create_connection(address, timeout=5) as nfs.client:
                    file = nfs.lookup(handle, target.name)["resok"]["object"]["data"]
                    for i, block in enumerate(blocks):
                        self.assertEqual(nfs.write(file, i * len(block), len(block), block, 2)["status"], 0)
                _, control = exports.exports["out"]
                stats = await asyncio.to_thread(rclone_rc, control, "core/stats")
                self.assertLessEqual(stats["bytes"], 2 * sum(map(len, blocks)))
                # A briefly unreachable RC socket must not discard queued NFS writes.
                offline = control.rename(control.with_suffix(".offline"))
                asyncio.get_running_loop().call_later(.1, offline.rename, control)
            self.assertEqual(target.read_bytes(), "".join(blocks).encode())

        with tempfile.TemporaryDirectory(dir="/tmp") as root, patch(
            "oncolab.volumes.PRIVATE_ROOT", Path(root) / "state",
        ):
            await check(Path(root))

    async def test_local_export_closes_when_launcher_is_killed(self):
        rclone, env = await self.rclone_with_nfs()

        launcher = """
import asyncio, os, signal, socket, sys
from pathlib import Path
from oncolab import volumes
volumes.PRIVATE_ROOT = Path(sys.argv[1]) / "state"
async def main():
    async with volumes.LocalVolumes({"data": {"source": sys.argv[1], "read_only": True}}, False) as exports:
        port = exports.ports["data"]
        with socket.create_connection(("127.0.0.1", port), timeout=1):
            print(port, flush=True)
        os.kill(os.getpid(), signal.SIGKILL)
asyncio.run(main())
"""
        with tempfile.TemporaryDirectory(dir="/tmp") as root:
            try:
                owner = await run_command([sys.executable, "-c", launcher, root], timeout=12)
                self.assertEqual(owner.returncode, -signal.SIGKILL, owner.stderr)
                for _ in range(60):
                    with socket.socket() as client:
                        client.settimeout(.5)
                        if client.connect_ex(("127.0.0.1", int(owner.stdout))) == errno.ECONNREFUSED:
                            return
                    await asyncio.sleep(.05)
                self.fail("NFS export still accepts connections after its launcher exited")
            finally:
                for control in Path(root).glob("state/*/*.sock"):
                    await run_command([rclone, "rc", "--unix-socket", str(control), "core/quit"],
                                   env=env, timeout=3)

    def test_wiring_creates_ordinary_tasks_after_opening_reverse_ports(self):
        local = LocalVolumes({"data": {"target": "/mnt/data", "read_only": False}}, False)
        local.ports = {"data": 9000}
        steps = {"prepare": {"needs": []}, "data": {"needs": ["prepare"]}}
        forward = AsyncMock(return_value=9001)
        tasks = asyncio.run(local.setup(forward, steps, "/work"))
        forward.assert_awaited_once_with(9000)
        self.assertEqual(tasks["data"]["needs"], ["prepare"])
        self.assertEqual(tasks["data"]["argv"][-3:], ["/mnt/data", "9001", "rw"])
        self.assertEqual(tasks["data"]["teardown"], ["/usr/bin/python3", "-I", "/work/volume_hook.py",
                                                     "unmount", "/mnt/data", "9001", "rw"])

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
        first, second = [json.loads(attempt.args[1]) for attempt in ssh.call_args_list if attempt.args[1]]
        self.assertEqual(second[0], [directory + "/env.json" for directory in first])
        payload.assert_called_once()
        self.assertEqual(summary.getvalue().count("✓ Connecting via SSH…"), 1)
        self.assertIn("✗ Starting remote setup…", summary.getvalue())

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
            wiring = asyncio.create_task(local.setup(forward, {"one": {}, "two": {}}, "/work"))
            await asyncio.wait_for(started.wait(), 1)
            wiring.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await wiring
            forward.assert_awaited_once_with(9001)

        asyncio.run(check())
