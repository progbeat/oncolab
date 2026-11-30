import asyncio
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from threading import Event, Lock
from unittest.mock import Mock, call, patch

from oncolab import cli, remote, ssh_pipeline, volume_hook
from oncolab.cli import CopyChannels, prepare_copies
from oncolab.config import ConfigError, plan
from oncolab.volumes import Export, LocalVolumes, reverse_port, state_filter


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
        with patch("oncolab.volumes.reverse_port", side_effect=[8001, 9001]) as forward:
            tasks = local.setup(["ssh"], "VM", steps, "/dev/shm/fixture")
        self.assertEqual(forward.call_args_list, [call(["ssh"], "VM", 8000), call(["ssh"], "VM", 9000)])
        self.assertEqual(tasks["data"]["needs"], ["local-volume-hooks", "prepare"])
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
                    with patch("oncolab.volumes.reverse_port", side_effect=[local.flush_port, 9001]):
                        return local.setup(["ssh"], "VM", {"data": {"needs": []}}, "/dev/shm/fixture",
                                           conditional=True)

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
                    volume_hook.subprocess, "run", side_effect=mount,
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

    def test_cleanup_abandonment_reuses_authenticated_flush_listener(self):
        local = LocalVolumes({}, False)
        with local.stack:
            try:
                local.start_flush_listener()
            except PermissionError:
                self.skipTest("sandbox prevents loopback listener")
            ssh_pipeline.announce_gate_cleanup([local.flush_port, "wrong"])
            self.assertFalse(local.gate_handles_cleanup.is_set())
            ssh_pipeline.announce_gate_cleanup([local.flush_port, local.cleanup_notice_token])
            self.assertTrue(local.gate_handles_cleanup.is_set())
            self.assertFalse(local.abandoned_cleanup.is_set())
            ssh_pipeline.announce_gate_cleanup([local.flush_port, local.cleanup_notice_token], abandoned=True)
            self.assertTrue(local.abandoned_cleanup.is_set())

    def test_nfs_port_comes_from_the_local_rc_response(self):
        export = Export.__new__(Export)
        export.process = Mock(poll=Mock(return_value=None))
        export.cache = None
        export.volume = {"source": "/test"}
        export.rc = Mock(return_value={"addr": "127.0.0.1:2345", "id": "server"})
        export.wait_ready()
        self.assertEqual(export.port, 2345)
        export.rc.assert_called_once_with("serve/start", {
            "type": "nfs", "fs": "/test", "addr": "127.0.0.1:0", "read_only": True,
        })
        export.rc.side_effect = OSError("NFS not supported")
        with self.assertRaisesRegex(OSError, "rclone 1.76.0 or newer"):
            export.wait_ready()

    def test_malformed_rc_writeback_data_never_confirms_flush(self):
        disk = dict(uploadsQueued=0, uploadsInProgress=0, erroredFiles=0, outOfSpace=False)
        for queue, stats in (("", disk), ([], {**disk, "uploadsQueued": None})):
            with self.subTest(queue=queue, stats=stats):
                export = Export.__new__(Export)
                export.lock, export.flushed = Lock(), False
                export.rc = Mock(side_effect=[{"queue": queue}, {"diskCache": stats}])
                with self.assertRaises(OSError):
                    export.drain()
                self.assertFalse(export.flushed)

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
              patch.object(volume_hook.subprocess, "run") as command,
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
                  patch.object(volume_hook.subprocess, "run") as command):
                volume_hook.run("mount", target, "9001", "ro", "0", "")
                self.assertEqual(command.call_args.args[0][0], "/usr/bin/mount")
                self.assertEqual(command.call_args.args[0][-1], target)

    def test_reverse_port_never_uses_non_numeric_output(self):
        with patch("oncolab.volumes.subprocess.run", return_value=Mock(returncode=0, stdout="not a port")):
            with self.assertRaisesRegex(OSError, "reverse port"):
                reverse_port(["ssh"], "VM", 9998)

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
                local.__exit__(None, None, None)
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
                with LocalVolumes({"home": volume}, False):
                    self.assertEqual(export.call_args.args[-1],
                                     ["--exclude", r"/.local/state\[one\]/oncolab/volumes/**"])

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

    def test_keeps_transport_and_export_when_writes_unconfirmed(self):
        with tempfile.TemporaryDirectory() as name:
            d = Path(name)
            local = LocalVolumes({}, False)
            local.state = d
            export = Mock(flushed=False, cache=d, rc_path=d / "rclone.sock", port=8100)
            export.process.pid = 123
            local.forwarded_exports = {"data": 9100}
            local.exports = {"data": export}
            local.tokens = {"token": export}
            with local.transport_directory() as directory:
                with (patch("oncolab.volumes.subprocess.run", return_value=Mock(returncode=0)) as probe,
                      patch("oncolab.volumes.subprocess.Popen") as timer):
                    self.assertFalse(local.keep_transport(["ssh"], "VM", directory))
                    probe.assert_not_called()
                    local.dispatched = True
                    local.forwarded_flush_port = 9001
                    local.flush_port = 8001
                    self.assertTrue(local.keep_transport(["ssh"], "VM", directory))
                    self.assertIn("127.0.0.1:0:127.0.0.1:8001", probe.call_args.args[0])
                    self.assertEqual(timer.call_args.args[0][-1], "-O")
            try:
                with patch("oncolab.volumes.write_diagnostic"):
                    local.__exit__(None, None, None)
                export.lease.assert_called_once()
                self.assertTrue(Path(directory).is_dir())
                self.assertIn(str(Path(directory) / "ssh"), (d / "transport.json").read_text())
            finally:
                Path(directory).rmdir()


    def test_live_recovery_requires_release_to_be_unconfirmed(self):
        for released in (True, False):
            with self.subTest(released=released), tempfile.TemporaryDirectory() as name:
                root = Path(name)
                state = root / "state"
                state.mkdir()
                dirty = state / "dirty.bin"
                dirty.write_bytes(b"unconfirmed")
                metadata = state / "transport.json"
                profile = root / "config.toml"
                profile.touch()
                local = LocalVolumes({}, False)
                local.state = state
                export = Mock(flushed=False, leased=False, cache=state, rc_path=root / "rclone.sock", port=8100)
                export.process.pid = 123
                local.exports = {"data": export}
                local.tokens = {"token": export}
                local.forwarded_exports = {"data": 9100}
                local.stack.callback(export.close)
                mux = []
                published_before_confirmation = []

                def ssh(argv, **kwargs):
                    if "-O" in argv:
                        mux.append((argv[argv.index("-O") + 1], Path(argv[argv.index("-S") + 1]).parent))
                    return subprocess.CompletedProcess(argv, 0, stdout=b"")

                def confirm(*_):
                    published_before_confirmation.append(metadata.exists())
                    return released

                with (patch.dict(os.environ, {"ONCOLAB_PARALLEL_SETUP": "0"}),
                      patch("sys.argv", ["oncolab", "--config", str(profile), "-v", f"{root}:/mnt/data", "--", "true"]),
                      patch.object(cli, "LocalVolumes", return_value=local),
                      patch.object(local, "setup", side_effect=lambda _ssh, _target, steps, *_a, **_kw: steps),
                      patch.object(cli, "allocate", return_value=("vm", 0)),
                      patch.object(cli, "vm_record", return_value=("vm-id", "grant")),
                      patch.object(cli, "confirm_release", side_effect=confirm),
                      patch.object(cli, "ssh_options", return_value=(["colab", "ssh"], [], None)),
                      patch.object(cli, "bootstrap_ssh", return_value=subprocess.CompletedProcess([], 0)),
                      patch.object(cli, "call_command_ssh", return_value=(125, b"", False)),
                      patch.object(cli.sp, "run", side_effect=ssh),
                      patch.object(cli.sp, "Popen") as timer,
                      patch("oncolab.volumes.write_diagnostic") as diagnostic,
                      patch.object(cli, "write_diagnostic", diagnostic)):
                    self.assertEqual(cli.main(), 125)
                try:
                    self.assertEqual(dirty.read_bytes(), b"unconfirmed")
                    self.assertEqual(metadata.is_file(), not released)
                    self.assertEqual(published_before_confirmation, [False])
                    export.close.assert_called_once()
                    self.assertEqual(export.lease.call_count, int(not released))
                    self.assertEqual(timer.call_count, int(not released))
                    self.assertEqual([operation for operation, _ in mux], ["exit" if released else "check"])
                    self.assertEqual(mux[0][1].is_dir(), not released)
                    output = " ".join(c.args[0] for c in diagnostic.call_args_list)
                    self.assertIn("Volume writes unconfirmed", output)
                    self.assertEqual("VM release unconfirmed" in output, not released)
                    self.assertEqual("Reconnect with:" in output, not released)
                finally:
                    for _, directory in mux:
                        if directory.is_dir():
                            directory.rmdir()

    def test_cancelling_copies_stops_existing_and_late_channels(self):
        channels = CopyChannels()
        existing, late = Mock(), Mock()
        with channels.track(existing):
            channels.cancel()
            existing.assert_called_once()
        with channels.track(late):
            late.assert_called_once()
        self.assertFalse(channels.stops)

    def test_failed_volume_teardown_does_not_close_master_for_pending_copy(self):
        started, stopped = Event(), Event()
        local = LocalVolumes({}, False)
        local.tokens = {"token": Mock(flushed=False)}
        local.setup = Mock(side_effect=lambda _ssh, _target, steps, _private, *, conditional: steps)
        local.keep_transport = Mock(return_value=False)

        def pending_copy(*_args, channels=None, **_kwargs):
            with channels.track(stopped.set):
                started.set()
                self.assertTrue(stopped.wait(2), "the copy channel was not cancelled")
            return []

        def failed_teardown(*_args, **_kwargs):
            self.assertTrue(started.wait(2))
            return 125, b"", False

        config = {"setup": {"reader": {"description": "Reader", "needs": []}},
                  "workdir": "/content", "entrypoint": [], "mounts": {}}
        with (patch.dict(os.environ, {"ONCOLAB_PARALLEL_SETUP": "0"}),
              patch.object(cli, "ssh_options", return_value=(["colab", "ssh"], [], None)),
              patch.object(cli, "bootstrap_ssh", return_value=subprocess.CompletedProcess([], 0)),
              patch.object(cli, "upload_tasks", side_effect=pending_copy),
              patch.object(cli, "call_command_ssh", side_effect=failed_teardown),
              patch.object(cli.sp, "run", return_value=subprocess.CompletedProcess([], 0)) as run):
            with local:
                self.assertEqual(cli.run_session(
                    "vm", config, None, None, ["true"], False, False, False, cli.Dispatch(local),
                    task_copies={"reader": [(Path("/fixture"), "-", 0o600)]}, volumes=local,
                ), 125)
                self.assertTrue(stopped.is_set())
                local.keep_transport.assert_not_called()
                self.assertFalse(any("-O" in c.args[0] and "exit" in c.args[0] for c in run.call_args_list))
            local.keep_transport.assert_called_once()
            self.assertIn("exit", run.call_args.args[0])
            self.assertFalse(Path(local.keep_transport.call_args.args[2]).exists())

    def test_recovery_keeps_writable_export_if_another_export_stopped(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            local = LocalVolumes({}, False)
            local.state = root
            local.dispatched = True
            dead = Mock(port=8001, cache=None)
            dead.lease.side_effect = OSError("stopped")
            live = Mock(port=8002, cache=root, flushed=False, rc_path=root / "live.sock")
            live.process.pid = 234
            local.exports = {"dead": dead, "live": live}
            local.tokens = {"live-token": live}
            local.forwarded_exports = {"dead": 9001, "live": 9002}
            with (patch("oncolab.volumes.subprocess.run", side_effect=[
                    Mock(returncode=0), Mock(returncode=1), Mock(returncode=0),
                  ]) as mux,
                  patch("oncolab.volumes.subprocess.Popen") as timer):
                self.assertTrue(local.keep_transport(["ssh"], "VM", root))
            self.assertIn("127.0.0.1:0:127.0.0.1:8001", mux.call_args_list[-2].args[0])
            self.assertIn("127.0.0.1:9001:127.0.0.1:8001", mux.call_args.args[0])
            live.lease.assert_called_once()
            self.assertIn("127.0.0.1:0:127.0.0.1:8002", timer.call_args.args[0][4])
            self.assertNotIn("dead", (root / "transport.json").read_text())
