import asyncio
import errno
import json
import os
import shutil
import signal
import socket
import sys
import tempfile
import time
import unittest
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from unittest.mock import Mock, patch

from oncolab import cli, remote, volume_hook
from oncolab.transfers import FileTransfers
from oncolab.cli import prepare_copies
from oncolab.config import ConfigError, plan
from oncolab.processes import stop_process
from oncolab.volumes import LocalVolumes, PRIVATE_ROOT, exporting_volumes, rclone_rc

from process_fixture import run_command, running_process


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
    async def test_failed_write_queue_reports_the_source_error(self):
        requests = []
        async def malformed(reader, writer):
            requests.append(await reader.readuntil(b"\r\n\r\n"))
            writer.write(response)
            await writer.drain()
            writer.close()

        with tempfile.TemporaryDirectory(dir="/tmp") as directory:
            control = str(Path(directory) / "rc")
            async with await asyncio.start_unix_server(malformed, control):
                for response, detail, retry in (
                    (b"HTTP/1.0 200 OK\r\n\r\n{", b"invalid JSON", False),
                    (b'HTTP/1.0 500 Error\r\n\r\n{"error":"multiple VFS active"}', b"HTTP 500: multiple VFS active", True),
                ):
                    requests.clear()
                    with (patch("oncolab.volumes.RC_TIMEOUT", .65),
                          patch("oncolab.volumes.diagnostic_bytes_async") as warn):
                        async with running_process(["cat"], stdin=asyncio.subprocess.PIPE) as child:
                            await LocalVolumes({}, False).finish_writes("volume", child, control)
                    self.assertEqual(len(requests) > 1, retry)
                    warn.assert_awaited_once()
                    self.assertIn(detail, warn.await_args.args[0])

    async def test_exporter_startup_preserves_its_stderr(self):
        with tempfile.TemporaryDirectory() as directory:
            rclone = Path(directory) / "rclone"
            rclone.write_text("#!/bin/sh\necho 'cannot bind export socket' >&2\nexit 17\n")
            rclone.chmod(0o755)
            dispatched = asyncio.Event()
            async def slow_probe(*_):
                dispatched.set()
                await asyncio.sleep(0)
                return True
            plans = dict.fromkeys(("one", "two"), {"source": directory, "read_only": True})
            with (patch("shutil.which", return_value=str(rclone)),
                  patch("oncolab.volumes.lacks_nfs", side_effect=slow_probe) as probe):
                with self.assertRaisesRegex(OSError, "cannot bind export socket") as failed:
                    async with exporting_volumes(plans, False, dispatched):
                        await dispatched.wait()
                        self.fail("diagnosing a failed export allowed the launch to continue")
                self.assertIn("Install rclone", await failed.exception.diagnostic())
                probe.reset_mock()
                async with exporting_volumes(plans, False, dispatched) as exports:
                    reports = await asyncio.gather(*exports.ports.values())
            self.assertTrue(all("cannot bind export socket" in report for report in reports))
            probe.assert_awaited_once()

    async def test_stalled_write_queues_do_not_stop_a_responsive_export(self):
        async def empty_queue(reader, writer):
            await reader.readuntil(b"\r\n\r\n")
            writer.write(b'HTTP/1.0 200 OK\r\nConnection: close\r\n\r\n{"queue":[]}')
            await writer.drain()
            writer.close()

        asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(1))
        with tempfile.TemporaryDirectory(dir="/tmp") as tmp, socket.socket(socket.AF_UNIX) as stalled:
            path = str(Path(tmp) / "stalled")
            stalled.bind(path)
            stalled.listen()
            healthy = str(Path(tmp) / "healthy")
            async with await asyncio.start_unix_server(empty_queue, healthy):
                async def close(name, control):
                    async with running_process(["cat"], stdin=asyncio.subprocess.PIPE) as child:
                        await LocalVolumes({}, False).close_export(name, child, control)
                        return child.returncode
                with patch("oncolab.volumes.RC_TIMEOUT", .2), patch("oncolab.volumes.diagnostic_bytes_async") as warn:
                    codes = await asyncio.wait_for(asyncio.gather(
                        close("stalled1", path), close("stalled2", path), close("healthy", healthy)), 3)
                self.assertEqual(codes[-1], 0)
                self.assertEqual(warn.await_count, 2)
                self.assertTrue(all(b"stalled" in call.args[0] for call in warn.await_args_list))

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

            plans = dict.fromkeys(("one", "two"), {"source": "/tmp", "read_only": True})
            with (patch("shutil.which", return_value="rclone"), patch.object(asyncio, "create_subprocess_exec", spawn),
                  self.assertRaisesRegex(OSError, "export unavailable")):
                async with exporting_volumes(plans, False) as volumes:
                    await volumes.ports["one"]
        asyncio.run(check())

    async def test_separate_launchers_exclude_the_same_private_volume_tree(self):
        plans = {"fixture": {"source": str(Path("/tmp").resolve()), "read_only": True}}
        with (patch("shutil.which", return_value="rclone"),
              patch.object(asyncio, "create_subprocess_exec", side_effect=OSError("fixture")) as spawn):
            for _ in range(2):
                with self.assertRaisesRegex(OSError, "fixture"):
                    async with exporting_volumes(plans, False) as volumes:
                        await volumes.ports["fixture"]
        exclusions = [args[args.index("--exclude") + 1] for args, _ in spawn.call_args_list]
        self.assertEqual(exclusions, [f"/{PRIVATE_ROOT.name}/**"] * 2)
        with (tempfile.TemporaryDirectory() as project, patch.object(tempfile, "tempdir", project),
              patch.object(cli, "allocate", return_value=(None, 1)) as allocate):
            await cli.execute_async(Mock(debug=False), ["true"], {}, None, None, (), {}, False, False, None)
        store = allocate.await_args.args[3]
        self.assertTrue(store.is_relative_to(Path("/tmp") / PRIVATE_ROOT.name), store)

    def test_mount_hook_respects_the_current_mount_at_the_target(self):
        with tempfile.TemporaryDirectory(prefix="volume target \r\v") as target:
            target = str(Path(target).resolve())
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

        async def check(root, sibling_fails):
            source = root / "data"
            source.mkdir()
            target = source / "result"
            target.touch()
            plans = {"out": {"source": str(source), "read_only": False}}
            blocks = [letter * 65536 for letter in "abcdefgh"]
            auth = dict(flavor=1, machine_name="test", uid=os.getuid(), gid=os.getgid(), aux_gid=[])
            written = asyncio.Event()
            async def rc(control, method, **options):
                if method == "serve/start" and options.get("read_only"):
                    await asyncio.wait_for(written.wait(), 5)
                    raise OSError("second export failed")
                return await rclone_rc(control, method, **options)

            if sibling_fails:
                plans["second"] = {"source": str(root), "read_only": True}
            outcome = self.assertRaisesRegex(OSError, "second export failed") if sibling_fails else nullcontext()
            with outcome, patch("oncolab.volumes.rclone_rc", rc):
                async with exporting_volumes(plans, False) as exports:
                    address = ("127.0.0.1", await exports.ports["out"])
                    mount = Mount(*address, 5, auth)
                    with socket.create_connection(address, timeout=5) as mount.client:
                        handle = mount.mnt("/")["mountinfo"]["fhandle"]
                    nfs = NFSv3(*address, 5, auth)
                    with socket.create_connection(address, timeout=5) as nfs.client:
                        file = nfs.lookup(handle, target.name)["resok"]["object"]["data"]
                        for i, block in enumerate(blocks):
                            self.assertEqual(nfs.write(file, i * len(block), len(block), block, 2)["status"], 0)
                    _, control = exports.exports["out"]
                    stats = await rclone_rc(control, "core/stats")
                    self.assertLessEqual(stats["bytes"], 2 * sum(map(len, blocks)))
                    # A briefly unreachable RC socket must not discard queued NFS writes.
                    offline = control.rename(control.with_suffix(".offline"))
                    asyncio.get_running_loop().call_later(.1, offline.rename, control)
                    if sibling_fails:
                        written.set()
                        await exports.ports["second"]
            self.assertEqual(target.read_bytes(), "".join(blocks).encode())

        for sibling_fails in (False, True):
            with self.subTest(sibling_fails=sibling_fails), tempfile.TemporaryDirectory(dir="/tmp") as root:
                with patch("oncolab.volumes.PRIVATE_ROOT", Path(root) / "state"):
                    await check(Path(root), sibling_fails)

    async def test_local_export_closes_when_launcher_is_killed(self):
        rclone, env = await self.rclone_with_nfs()

        launcher = """
import asyncio, os, signal, socket, sys
from pathlib import Path
from oncolab import volumes
volumes.PRIVATE_ROOT = Path(sys.argv[1]) / "state"
async def main():
    async with volumes.exporting_volumes({"data": {"source": sys.argv[1], "read_only": True}}, False) as exports:
        port = await exports.ports["data"]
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

    async def test_volume_ports_overlap_other_setup_and_each_mount_waits_for_its_port(self):
        ready, release = asyncio.Event(), asyncio.Event()
        requested = set()
        started = set()
        async def port(key):
            requested.add(key)
            if requested == {"one", "two"}:
                ready.set()
            if key == "two":
                await release.wait()
            return b"9001"

        with tempfile.TemporaryDirectory() as tmp:
            files = FileTransfers()
            files.sources = {key: lambda key=key: port(key) for key in ("one", "two")}
            path = str(Path(tmp) / "files")
            await files.start(path)
            self.addAsyncCleanup(files.close)
            lifecycle = remote.Lifecycle()
            async def launch(name, step, plan):
                started.add(name)
                if name == "setup:one":
                    self.assertEqual(step["argv"][-3:], ["/one", "9001", "ro"])
                    self.assertEqual(step["teardown"][-4:], ["unmount", "/one", "9001", "ro"])
                if started == {"setup:one", "setup:git"}:
                    release.set()
            async def run(label, command):
                return await command()
            steps = {key: {"description": key, "needs": [], "volume": [key, "/" + key, "ro"]}
                     for key in ("one", "two")}
            steps["git"] = {"description": "Git", "needs": [], "argv": ["true"]}
            with patch.object(lifecycle, "run_step", launch):
                status = await asyncio.wait_for(lifecycle.prepare(run, {"setup": steps, "copy_socket": path,
                    "volume_helper": "pass"}, None), 3)
            self.assertEqual(status, 0)
            self.assertTrue(ready.is_set())
            self.assertIn("setup:two", started)

    async def test_reverse_port_never_uses_non_numeric_output(self):
        with patch.object(cli, "command_result", return_value=Mock(returncode=0, stdout=b"not a port")):
            self.assertEqual(await cli.reverse_port_reply(["ssh"], "VM", 9998),
                             b"1 SSH reverse port forwarding returned an invalid port.")

    async def test_reverse_forward_spawn_failure_reports_os_error(self):
        failure = OSError(errno.EAGAIN, "unavailable")
        with patch.object(cli, "command_result", side_effect=failure):
            self.assertEqual(await cli.reverse_port_reply(["ssh"], "vm", 9000), f"1 {failure}".encode())

    async def test_reverse_forward_preserves_signals(self):
        result = Mock(returncode=-9, stderr=b"last native diagnostic")
        with patch.object(cli, "command_result", return_value=result):
            self.assertEqual(await cli.reverse_port_reply(["ssh"], "vm", 9000),
                             b"137 last native diagnostic\nssh -O forward terminated by signal 9.")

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
