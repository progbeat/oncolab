import asyncio
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from threading import Event, Lock
from unittest.mock import AsyncMock, Mock, call, patch

from oncolab import cli, remote, volume_hook
from oncolab.cli import CopyChannels, prepare_copies
from oncolab.config import ConfigError, plan
from oncolab.volumes import SUPERVISE, Export, LocalVolumes, state_filter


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
        local = LocalVolumes({}, False)
        export = Mock(port=9000, volume={"target": "/mnt/data", "read_only": False})
        local.flush_port = 8000
        local.exports = {"data": export}
        local.tokens = {"one-run-token": export}
        steps = {"prepare": {"needs": []}, "data": {"needs": ["prepare"]}}
        forward = AsyncMock(side_effect=[8001, 9001])
        tasks = asyncio.run(local.setup(forward, steps, "/dev/shm/fixture"))
        self.assertEqual(forward.call_args_list, [call(8000), call(9000)])
        self.assertEqual(tasks["data"]["needs"], ["local-volume-hooks", "prepare"])
        self.assertTrue(tasks["data"]["local_volume_writeback"])
        for step in (tasks["local-volume-hooks"], tasks["data"]):
            for hook in ("argv", "teardown"):
                self.assertEqual(step[hook][:2], ["/usr/bin/python3", "-I"])
        self.assertEqual(tasks["data"]["teardown"], [
            "/usr/bin/python3", "-I", "/dev/shm/fixture/volume.py", "unmount", "/mnt/data", "9001", "rw", "8001", "one-run-token",
        ])
        self.assertEqual(steps["data"], {"needs": ["prepare"]})

    def test_conditional_writable_volume_requires_host_admission(self):
        local = LocalVolumes({}, False)
        export = Mock(port=9000, volume={"target": "/mnt/data", "read_only": False}, flushed=False)
        local.exports = {"data": export}
        local.tokens = {"one-run-token": export}
        try:
            try:
                local.start_flush_listener()
            except PermissionError:
                self.skipTest("sandbox prevents loopback listener")
            with tempfile.TemporaryDirectory() as tmp:
                target = Path(tmp).resolve() / "volume"
                export.volume["target"] = str(target)

                def prepare():
                    forward = AsyncMock(side_effect=[local.flush_port, 9001])
                    return asyncio.run(local.setup(forward, {"data": {"needs": []}}, "/dev/shm/fixture", conditional=True))

                steps = prepare()
                steps["skip"] = {"description": "skip", "needs": ["data"], "skip_if": ["true"]}

                async def unexpected(*_):
                    self.fail("A pruned volume must not reach remote setup")

                self.assertEqual(asyncio.run(remote.setup_all(
                    unexpected, {"setup": steps, "setup_roots": ["skip"]}, None)), 0)
                self.assertFalse(local.has_unflushed_writes)
                argv = steps["data"]["argv"][3:]

                def mount(*_args, **_kwargs):
                    self.assertTrue(local.has_unflushed_writes)

                with patch.object(volume_hook, "mounted", return_value=None), patch.object(
                    volume_hook, "mount_command", side_effect=mount,
                ) as run:
                    volume_hook.run(*argv)
                    run.assert_called_once()
                    run.reset_mock()
                    for close in ("teardown", "transport"):
                        with self.subTest(close=close):
                            prepare()
                            if close == "teardown":
                                volume_hook.run(*steps["data"]["teardown"][3:])
                            else:
                                local.close_mount_admission()
                            with self.assertRaises(OSError):
                                volume_hook.run(*argv)
                            self.assertFalse(local.has_unflushed_writes)
                    run.assert_not_called()
                export.drain.assert_not_called()
        finally:
            local.stack.close()

    def test_drain_waits_for_pending_and_active_writes(self):
        export = Export.__new__(Export)
        export.lock, export.flushed = Lock(), False
        job = {"id": 6, "tries": 0, "expiry": 3, "uploading": False}
        disk = dict(uploadsQueued=0, uploadsInProgress=0, erroredFiles=0, outOfSpace=False)
        export.rc = Mock(side_effect=[
            {"queue": [job]}, {}, {"diskCache": {**disk, "uploadsQueued": 1}},
            {"queue": []}, {"diskCache": {**disk, "uploadsInProgress": 1}},
            {"queue": []}, {"diskCache": disk},
        ])
        with patch("oncolab.volumes.time.sleep"):
            export.drain()
        self.assertTrue(export.flushed)
        self.assertIn(call("vfs/queue-set-expiry", {"id": 6, "expiry": -1e9}), export.rc.call_args_list)

    def test_unmount_before_host_flush_and_no_flush_on_failure(self):
        with (patch.object(volume_hook, "mounted", return_value=("127.0.0.1:/", "nfs", ["port=9001"])),
              patch.object(volume_hook, "mount_command") as command,
              patch.object(volume_hook, "build_opener") as opener):
            response = opener.return_value.open.return_value.__enter__.return_value
            response.status = 204
            sequence = []
            command.side_effect = lambda args, **_: sequence.append(args[0])
            opener.return_value.open.side_effect = lambda *_a, **_k: (
                sequence.append("flush") or opener.return_value.open.return_value
            )
            volume_hook.run("unmount", "/mnt/data", "9001", "rw", "9002", "token")
            self.assertEqual(sequence, ["/usr/bin/sync", "/usr/bin/umount", "flush"])
            command.side_effect = OSError("busy")
            opener.reset_mock()
            with self.assertRaises(OSError):
                volume_hook.run("unmount", "/mnt/data", "9001", "rw", "9002", "token")
            opener.assert_not_called()

    def test_mount_uses_system_mount_with_restricted_path(self):
        with tempfile.TemporaryDirectory() as directory:
            target = str(Path(directory).resolve() / "mount")
            with (patch.dict(os.environ, {"PATH": "/opt/venv/bin"}),
                  patch.object(volume_hook, "mounted", return_value=None),
                  patch.object(volume_hook, "mount_command") as command):
                volume_hook.run("mount", target, "9001", "ro", "0", "")
                self.assertEqual(command.call_args.args[0][0], "/usr/bin/mount")
                self.assertEqual(command.call_args.args[0][-1], target)

    def test_reverse_port_never_uses_non_numeric_output(self):
        with patch.object(cli, "bootstrap_ssh", return_value=Mock(returncode=0, stdout=b"not a port")):
            with self.assertRaises(cli.SSHBootstrapError) as failure:
                asyncio.run(cli.reverse_port(["ssh"], "VM", 9998))
        self.assertFalse(failure.exception.retry)

    def test_unconfirmed_writeback_keeps_cache(self):
        with tempfile.TemporaryDirectory() as name:
            state = Path(name) / "recovery"
            state.mkdir()
            (state / "dirty.bin").write_bytes(b"data")
            local = LocalVolumes({}, False)
            local.state = state
            local.dispatched = True
            local.tokens = {"token": Mock(flushed=False)}
            with patch("oncolab.volumes.write_diagnostic") as diagnostic:
                asyncio.run(local.__aexit__(None, None, None))
                self.assertIn(str(state), diagnostic.call_args.args[0])
            self.assertEqual((state / "dirty.bin").read_bytes(), b"data")

    def test_writeback_errors_do_not_mark_export_successful(self):
        export = Export.__new__(Export)
        export.lock, export.flushed = Lock(), False
        export.rc = Mock(side_effect=[{"queue": []}, {"diskCache": dict(
            uploadsQueued=0, uploadsInProgress=0, erroredFiles=1, outOfSpace=False,
        )}])
        with (patch("oncolab.volumes.time.monotonic", side_effect=[0, 0, 111]),
              patch("oncolab.volumes.time.sleep")):
            with self.assertRaises(TimeoutError):
                export.drain()
        self.assertFalse(export.flushed)

    def test_hides_writeback_state_when_exporting_an_ancestor(self):
        with tempfile.TemporaryDirectory() as name:
            source = Path(name).resolve()
            state = source / ".local/state[one]"
            volume = {"source": str(source), "target": "/mnt/data", "read_only": True}
            with (patch.dict("os.environ", {"XDG_STATE_HOME": str(state)}),
                  patch("oncolab.volumes.shutil.which", return_value="/rclone"),
                  patch("oncolab.volumes.Export") as export):
                export.return_value.start = AsyncMock()
                export.return_value.wait_ready = AsyncMock()
                export.return_value.close = AsyncMock()

                async def check():
                    async with LocalVolumes({"home": volume}, False):
                        export.return_value.start.assert_awaited_once_with(
                            "/rclone", ["--exclude", r"/.local/state\[one\]/oncolab/volumes/**"],
                        )

                asyncio.run(check())

    def test_export_supervisor_terminates_child_when_owner_closes(self):
        async def check():
            child = ("import signal, sys; "
                     "signal.signal(signal.SIGTERM, lambda *_: sys.exit(0)); "
                     "print('ready', flush=True); signal.pause()")
            owner = await asyncio.create_subprocess_exec(
                sys.executable, "-c", SUPERVISE, sys.executable, "-c", child,
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            )
            try:
                self.assertEqual(await asyncio.wait_for(owner.stdout.readline(), 5), b"ready\n")
            finally:
                owner.stdin.close()
                self.assertEqual(await asyncio.wait_for(owner.wait(), 6), 0)

        asyncio.run(check())

    def test_export_supervisor_isolated_from_project_python_modules(self):
        async def check(path):
            target = Path(path)
            (target / "asyncio.py").touch()
            export = Export({}, target, None)
            with patch.dict(os.environ, {"PYTHONPATH": path}):
                await export.start("/usr/bin/true", [])
            try:
                self.assertEqual(await asyncio.wait_for(export.process.wait(), 5), 0,
                                 (target / "server.log").read_text())
            finally:
                await export.close()

        with tempfile.TemporaryDirectory() as name:
            asyncio.run(check(name))

    def test_interrupted_export_spawn_closes_supervisor_owner_pipe(self):
        async def check(directory):
            export = Export({}, Path(directory), None)
            started = asyncio.Event()
            finish = asyncio.Event()
            child = Mock(wait=AsyncMock(return_value=0))

            async def spawn(*_args, **_kwargs):
                started.set()
                await finish.wait()
                return child

            with patch("oncolab.volumes.asyncio.create_subprocess_exec", side_effect=spawn):
                launch = asyncio.create_task(export.start("/rclone", []))
                await started.wait()
                launch.cancel()
                finish.set()
                with self.assertRaises(asyncio.CancelledError):
                    await launch
            child.stdin.close.assert_called_once()
            child.wait.assert_awaited_once()

        with tempfile.TemporaryDirectory() as path:
            asyncio.run(check(path))

    def test_interruption_cancels_readiness_before_closing_export(self):
        async def check(name):
            volume = {"source": name, "target": "/mnt/data", "read_only": True}
            started = asyncio.Event()
            order = []

            async def ready():
                try:
                    started.set()
                    await asyncio.Future()
                finally:
                    order.append("readiness cancelled")

            async def close():
                order.append("export closed")

            with (patch.dict("os.environ", {"XDG_STATE_HOME": name}),
                  patch("oncolab.volumes.shutil.which", return_value="/rclone"),
                  patch("oncolab.volumes.Export") as export):
                export.return_value.start = AsyncMock()
                export.return_value.wait_ready = ready
                export.return_value.close = close

                async def enter():
                    async with LocalVolumes({"home": volume}, False):
                        self.fail("cancelled volume was admitted")

                launch = asyncio.create_task(enter())
                await started.wait()
                launch.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await launch
            self.assertEqual(order, ["readiness cancelled", "export closed"])

        with tempfile.TemporaryDirectory() as name:
            asyncio.run(check(name))

    def test_state_filter_uses_the_spelling_rclone_sees_on_disk(self):
        with tempfile.TemporaryDirectory() as name:
            source = Path(name).resolve()
            stored = source / "cafe\u0301"
            alias = source / "caf\u00e9"
            (stored / "oncolab/volumes").mkdir(parents=True)
            if not alias.is_dir() or not alias.samefile(stored):
                self.skipTest("filesystem does not resolve equivalent Unicode names")
            actual = next(source.iterdir()).name
            self.assertEqual(state_filter((alias / "oncolab/volumes").resolve(), source),
                             ["--exclude", f"/{actual}/oncolab/volumes/**"])

    def test_state_filter_rejects_names_that_rclone_can_encode(self):
        with tempfile.TemporaryDirectory() as name:
            source = Path(name).resolve()
            for component in ("state\nother", "state\u240aother", "state\uff0fother"):
                state = source / component / "oncolab/volumes"
                state.mkdir(parents=True)
                with self.subTest(component=component), self.assertRaisesRegex(OSError, "unsupported filename"):
                    state_filter(state, source)

    def test_state_filter_disallows_exporting_root_or_children_only(self):
        with tempfile.TemporaryDirectory() as name:
            source = Path(name).resolve()
            state = source / "oncolab/volumes"
            child = state / "session"
            child.mkdir(parents=True)
            project = source / "project"
            project.mkdir()
            self.assertEqual(state_filter(state, project), [])
            for path in (state, child):
                with self.subTest(path=path), self.assertRaisesRegex(OSError, "private writeback"):
                    state_filter(state, path)

    def test_unconfirmed_writes_keep_only_the_local_cache(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            cache, temporary = root / "cache", root / "temporary"
            cache.mkdir()
            temporary.mkdir()
            local = LocalVolumes({}, False)
            local.state, local.temporary = cache, temporary
            local.tokens = {"token": Mock(flushed=False)}
            local.dispatched = True
            close = Mock()
            local.stack.callback(close)
            with patch("oncolab.volumes.write_diagnostic") as warn:
                asyncio.run(local.__aexit__(None, None, None))
            close.assert_called_once()
            self.assertFalse(temporary.exists())
            self.assertTrue(cache.exists())
            self.assertIn(str(cache), warn.call_args.args[0])

    def test_cancelling_copies_stops_existing_and_late_channels(self):
        channels = CopyChannels()
        existing, late = Mock(), Mock()
        with channels.track(existing):
            channels.cancel()
            existing.assert_called_once()
        with channels.track(late):
            late.assert_called_once()
        self.assertFalse(channels.stops)

    def test_lost_ssh_during_reverse_forward_retries_before_dispatch(self):
        from types import SimpleNamespace
        args = SimpleNamespace(attempts=2, retry_backoff=0, forward_agent=False, debug=False, timings=True)
        config = {"setup": {"volume": {"needs": [], "description": "Volume"}}, "workdir": "/content",
                  "entrypoint": [], "mounts": {}, "env": {"TEST_SECRET": "fixture"}}
        local = LocalVolumes({}, False)
        local.exports = {"volume": Mock(port=9000, volume={"target": "/mnt/volume", "read_only": True})}
        def exchange(argv, data):
            return next(results) if "forward" in argv else subprocess.CompletedProcess(argv, 0)

        with (patch.dict(os.environ, {"ONCOLAB_PARALLEL_SETUP": "0"}),
              patch.object(cli, "ssh_options", return_value=(["colab", "ssh"], [], None)),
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

    def test_cancelled_reverse_forward_does_not_open_later_ports(self):
        local = LocalVolumes({}, False)
        local.exports = {name: Mock(port=port) for name, port in (("one", 9001), ("two", 9002))}

        async def check():
            started = asyncio.Event()

            async def slow_forward(_):
                started.set()
                await asyncio.Future()

            forward = AsyncMock(side_effect=slow_forward)
            wiring = asyncio.create_task(local.setup(forward, {"one": {}, "two": {}}, "/fixture"))
            await asyncio.wait_for(started.wait(), 1)
            wiring.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await wiring
            forward.assert_awaited_once_with(9001)

        asyncio.run(check())

    def test_rc_writeback_schema_must_confirm_empty_queue_and_cache(self):
        disk = {"uploadsQueued": 0, "uploadsInProgress": 0, "erroredFiles": 0, "outOfSpace": False}
        for queue, stats, valid in (([], disk, True), ("", disk, False),
                                    ([], {**disk, "uploadsInProgress": None}, False)):
            with self.subTest(queue=queue, stats=stats):
                export = object.__new__(Export)
                export.lock, export.flushed = Lock(), False
                export.rc = Mock(side_effect=[{"queue": queue}, {"diskCache": stats}])
                if valid:
                    export.drain()
                else:
                    with self.assertRaisesRegex(OSError, "returned invalid"):
                        export.drain()
                self.assertIs(export.flushed, valid)

    def test_interrupt_at_mount_cleanup_keeps_a_possibly_dirty_cache(self):
        config = {"setup": {}, "workdir": "/content", "entrypoint": [], "mounts": {}}
        with tempfile.TemporaryDirectory() as tmp:
            cache = Path(tmp) / "cache"
            cache.mkdir()
            marker = cache / "possibly-dirty"
            marker.touch()
            local = LocalVolumes({}, False)
            local.state = cache
            local.tokens = {"fixture": Mock(flushed=False)}
            local.close_mount_admission = Mock(side_effect=KeyboardInterrupt)
            with (patch.dict(os.environ, {"ONCOLAB_PARALLEL_SETUP": "0"}),
                  patch.object(cli, "ssh_options", return_value=(["colab", "ssh"], [], None)),
                  patch.object(cli, "bootstrap_ssh", return_value=subprocess.CompletedProcess([], 0)),
                  patch.object(cli, "call_command_ssh", return_value=(125, b"", False)),
                  patch.object(cli, "ssh_cleanup", return_value=0),
                  patch("sys.stderr", new_callable=io.StringIO),
                  self.assertRaises(KeyboardInterrupt)):
                try:
                    asyncio.run(cli.run_session("vm", config, None, None, ["true"], False, False, False, Event(), volumes=local))
                finally:
                    asyncio.run(local.__aexit__(None, None, None))
            self.assertTrue(marker.is_file())

    def test_failed_volume_teardown_cancels_pending_copy_and_closes_master(self):
        started, stopped = asyncio.Event(), asyncio.Event()
        local = LocalVolumes({}, False)
        local.tokens = {"token": Mock(flushed=False)}
        local.setup = AsyncMock(side_effect=lambda _forward, steps, _private, *, conditional: steps)

        async def pending_copy(*_args, channels=None, **_kwargs):
            with channels.track(stopped.set):
                started.set()
                await stopped.wait()
            return []

        async def failed_teardown(*_args, **_kwargs):
            await asyncio.wait_for(started.wait(), 2)
            return 125, b"", False

        config = {"setup": {"reader": {"description": "Reader", "needs": []}},
                  "workdir": "/content", "entrypoint": [], "mounts": {}}
        with (patch.dict(os.environ, {"ONCOLAB_PARALLEL_SETUP": "0"}),
              patch.object(cli, "ssh_options", return_value=(["colab", "ssh"], [], None)),
              patch.object(cli, "bootstrap_ssh", return_value=subprocess.CompletedProcess([], 0)),
              patch.object(cli, "upload_tasks", side_effect=pending_copy),
              patch.object(cli, "call_command_ssh", side_effect=failed_teardown),
              patch.object(cli, "ssh_cleanup", return_value=0) as run):
            self.assertEqual(asyncio.run(cli.run_session(
                "vm", config, None, None, ["true"], False, False, False, Event(),
                task_copies={"reader": [(Path("/fixture"), "-", 0o600)]}, volumes=local,
            )), 125)
        self.assertTrue(local.unconfirmed)
        self.assertTrue(stopped.is_set())
        self.assertTrue(any("-O" in c.args[0] and "exit" in c.args[0] for c in run.call_args_list))
