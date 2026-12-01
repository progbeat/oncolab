from types import SimpleNamespace
from threading import Thread
import asyncio
import base64
import io
import json
import os
import shlex
import signal
import subprocess
import sys
import tempfile
import unittest
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from threading import Event
from unittest.mock import ANY, AsyncMock, Mock, patch

from oncolab import cli, remote
from oncolab.config import ConfigError, plan


class Configuration(unittest.TestCase):
    def parse(self, text, **options):
        with tempfile.TemporaryDirectory() as tmp:
            config = Path(tmp) / "config.toml"
            config.write_text(text)
            return plan(config, **options)

    def test_no_implicit_project_config(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {"XDG_CONFIG_HOME": tmp}):
            self.assertEqual(plan(None)[0], {"mounts": {}, "setup": {}, "entrypoint": [], "workdir": "/content", "env": {}})

    def test_mounts_setup_order_and_entrypoint(self):
        config, rclone_path, host = self.parse("""
entrypoint = ["env", "HOME=/content/example"]
[rclone]
config = "drive.conf"
[setup.work]
mount = { source = "gdrive:work", target = "/content/work" }
[setup.ref]
mount = { source = "ref:files", target = "/mnt/ref", readonly = true }
[setup.last]
run = "true"
needs = ["first", "work"]
[setup.first]
run = ["printf", "%s", "a b"]
""")
        self.assertFalse(config["mounts"]["mounts.work"]["read_only"])
        self.assertTrue(config["mounts"]["mounts.ref"]["read_only"])
        self.assertLess(list(config["setup"]).index("work"), list(config["setup"]).index("last"))
        self.assertLess(list(config["setup"]).index("first"), list(config["setup"]).index("last"))
        self.assertEqual(config["setup"]["first"]["argv"][-1], "a b")
        self.assertEqual(config["entrypoint"], ["env", "HOME=/content/example"])
        self.assertEqual(rclone_path.name, "drive.conf")
        self.assertEqual(config["mounts"]["mounts.ref"]["source"], "ref:files")
        self.assertIsNone(host)

    def test_profile_replaces_baseline_and_cli_adds_transitive_needs(self):
        text = """
workdir = "/content/base"
ports = ["8080:80"]
entrypoint = ["env", "BASE=1"]
[env]
SHARED = "base"
KEEP = "yes"
[launch]
needs = ["basic"]
[launch.env]
MODE = "base"
KEEP = "command"
[profiles.web]
ports = []
workdir = "/content/web"
[profiles.web.env]
SHARED = "web"
[profiles.web.launch]
needs = ["node"]
entrypoint = []
[profiles.web.launch.env]
MODE = "web"
[setup.basic]
run = "true"
[setup.node]
run = "true"
needs = ["package"]
[setup.apt-extra]
run = "true"
needs = ["package"]
[setup.package]
run = "true"
[setup.omitted]
run = "true"
"""
        base, *_ = self.parse(text)
        self.assertEqual(list(base["setup"]), ["basic"])
        self.assertEqual(base["entrypoint"], ["env", "BASE=1"])
        web, *_ = self.parse(text, profile="web", cli_needs=["apt-*,node"],
                             cli_ports=["8181:81"])
        self.assertEqual(list(web["setup"]), ["package", "node", "apt-extra"])
        self.assertEqual(web["workdir"], "/content/web")
        self.assertEqual(web["ports"], [(8181, 81)])
        self.assertEqual(web["entrypoint"], [])
        self.assertEqual(web["env"], {"SHARED": "web", "KEEP": "yes"})
        self.assertEqual(web["profile_command_env"], {"MODE": "web", "KEEP": "command"})

    def test_unselected_named_resources_do_not_resolve_local_inputs(self):
        text = """
[launch]
needs = []
[setup.drive]
mount = { source = "remote:path", target = "/mnt/drive" }
[setup.local]
volume = { source = "not-present", target = "/mnt/local" }
"""
        with patch("oncolab.config.default_rclone_config", return_value=Path("drive.conf")) as rclone:
            skipped, ini, _ = self.parse(text, cli_volumes=["/tmp:/mnt/explicit:ro"])
            self.assertIsNone(ini)
            self.assertEqual(skipped["mounts"], {})
            self.assertEqual(list(skipped["volumes"]), ["local-volume-1"])
            rclone.assert_not_called()
            selected, ini, _ = self.parse(text, cli_needs=["drive"], cli_mounts=[
                "source=remote:another,target=/mnt/other"])
            self.assertEqual(ini, Path("drive.conf"))
            self.assertEqual(set(selected["mounts"]), {"mounts.drive", "mounts.cli-1"})
            rclone.assert_called_once()

    def test_legacy_job_can_wait_for_cli_volume(self):
        text = """
[setup.inspect]
run = "true"
needs = ["local-volume-1"]
"""
        config, *_ = self.parse(text, cli_volumes=[f"{tempfile.gettempdir()}:/mnt/explicit:ro"])
        self.assertEqual(list(config["setup"]), ["local-volume-1", "inspect"])
        skipped, *_ = self.parse("[launch]\nneeds = []\n" + text)
        self.assertEqual(skipped["setup"], {})

    def test_invalid_launch_selectors(self):
        for config, options, message in (
            ("", {"profile": "missing"}, "Unknown profile"),
            ("", {"cli_needs": ["apt-*"]}, "no setup steps match"),
            ("[launch]\nneeds = ['missing']", {}, "unknown setup step"),
            ("entrypoint = []\n[launch]\nentrypoint = []", {}, "not both"),
            ("[command.env]\nNAME = 'value'", {}, r"Rename \[command\] to \[launch\]"),
            ('[profiles."batch.gpu".command]\nneeds = []', {"profile": "batch.gpu"},
             "Profile 'batch.gpu': rename the command table to launch"),
        ):
            with self.subTest(config=config, options=options), self.assertRaisesRegex(ConfigError, message):
                self.parse(config, **options)

    def test_standard_setup_references_do_not_select_drive_or_shadow_users(self):
        config, rclone, _ = self.parse("""
[launch]
needs = ["fstest", "std:rclone"]
[setup.fusermount3]
run = "false"
[setup.fstest]
needs = ["std:fusermount3"]
run = "true"
[setup.work]
mount = { source = "drive:work", target = "/mnt/work" }
""")
        self.assertEqual(set(config["setup"]), {"fstest", "std:rclone", "std:fusermount3"})
        self.assertIsNone(rclone)
        config, *_ = self.parse("", cli_needs=["std:fusermount3"])
        self.assertEqual(list(config["setup"]), ["std:fusermount3"])
        with self.assertRaisesRegex(ConfigError, "std:missing"):
            self.parse('[launch]\nneeds = ["std:missing"]')

    def test_selected_roots_keep_shared_and_direct_dependencies_distinct(self):
        config, *_ = self.parse("""
[profiles.web.launch]
needs = ["tool"]
[setup.index]
run = "true"
[setup.tool]
needs = ["index"]
skip_if = ["test", "-x", "/usr/bin/tool"]
run = "true"
""", profile="web", cli_needs=["std:rclone"])
        self.assertEqual(config["setup_roots"], ["tool", "std:rclone"])
        self.assertEqual(config["setup"]["tool"]["skip_if"], ["test", "-x", "/usr/bin/tool"])
        self.assertIn("index", config["setup"])

    def test_bad_dependency_and_cycle(self):
        for text in (
            '[setup.a]\nrun = "true"\nneeds = ["missing"]',
            '[setup.a]\nrun = "true"\nneeds = ["b"]\n[setup.b]\nrun = "true"\nneeds = ["a"]',
        ):
            with self.assertRaises(ConfigError):
                self.parse(text)

    def test_protected_and_overlapping_targets(self):
        for path in ("/", "/bin", "/content", "/content/work/sub", "/content/work/../other"):
            with self.assertRaises(ConfigError, msg=path):
                self.parse(f"""
[setup.work]
mount = {{ source = "gdrive:work", target = "/content/work" }}
[setup.bad]
mount = {{ source = "gdrive:files", target = "{path}" }}
""")

    def test_duplicate_mount_env(self):
        with self.assertRaisesRegex(ConfigError, "environment variable"):
            self.parse("""
[setup.some-files]
mount = { source = "gdrive:a", target = "/mnt/a" }
[setup.some_files]
mount = { source = "gdrive:b", target = "/mnt/b" }
""")

    def test_local_rclone_config_precedence_without_running_rclone(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            profile = root / "profile.toml"
            mount = '[setup.work]\nmount = { source = "test:work", target = "/mnt/work" }\n'
            profile.write_text(mount)
            paths = [root / "xdg/rclone/rclone.conf",
                     root / ".config/rclone/rclone.conf", root / ".rclone.conf"]
            for path in paths:
                path.parent.mkdir(parents=True, exist_ok=True)
                path.touch()
            with (patch.dict(os.environ, {"HOME": tmp, "XDG_CONFIG_HOME": str(root / "xdg")}, clear=True),
                  patch("oncolab.config.which", return_value=None)):
                for expected in paths:
                    self.assertEqual(plan(profile)[1], expected)
                    expected.unlink()
                with patch.dict(os.environ, {"RCLONE_CONFIG": str(root / "custom.conf")}):
                    self.assertEqual(plan(profile)[1], root / "custom.conf")
                    profile.write_text(mount + '[rclone]\nconfig = "override.conf"\n')
                    self.assertEqual(plan(profile)[1], root / "override.conf")

    def test_rclone_config_env_uses_literal_relative_paths(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with (patch.dict(os.environ, {"HOME": str(root / "home"),
                                          "RCLONE_CONFIG": "config/../~/portable.conf"}),
                  patch("oncolab.config.os.getcwd", return_value=tmp)):
                self.assertEqual(self.parse('[setup.work]\nmount = { source = "test:work", '
                                            'target = "/mnt/work" }\n')[1], root / "~/portable.conf")

    def test_wrapped_rclone_reports_its_actual_config(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            wrapper = root / "rclone"
            selected = root / "portable config.conf"
            wrapper.write_text('#!/bin/sh\n[ "$*" = "config file" ] || exit 2\n'
                               + f"printf 'Configuration file is stored at:\\n%s\\n' {shlex.quote(str(selected))}\n")
            wrapper.chmod(0o700)
            selected.touch()
            (root / ".rclone.conf").touch()
            mount = '[setup.work]\nmount = { source = "test:work", target = "/mnt/work" }\n'
            with (patch.dict(os.environ, {"HOME": tmp, "PATH": tmp}, clear=True),
                  patch("oncolab.config.which", return_value=str(wrapper))):
                self.assertEqual(self.parse(mount)[1], selected)
                wrapper.write_text("#!/bin/sh\nexit 1\n")
                with self.assertRaisesRegex(ConfigError, "Could not query"):
                    self.parse(mount)

    def test_no_mount_does_not_resolve_the_default_rclone_config(self):
        with (patch.dict(os.environ, {"RCLONE_CONFIG": ""}),
              patch("oncolab.config.default_rclone_config") as find):
            self.assertIsNone(self.parse('[setup.run]\nrun = ["true"]\n')[1])
            find.assert_not_called()

    def test_legacy_profile_keys_are_rejected(self):
        for contents, key in (
            ('[setup.old]\nscript = "not-read.sh"\n', "script"),
            ('[setup.old]\nrun = ["true"]\ndepends = []\n', "depends"),
            ('[rclone]\nallow_full_drive = true\n', "allow_full_drive"),
            ('[mounts]\n', "Legacy"),
        ):
            with self.subTest(key=key), self.assertRaisesRegex(ConfigError, key):
                self.parse(contents)


class Teardown(unittest.TestCase):
    def setUp(self):
        self.release = self.enterContext(patch.object(remote, "queue_vm_release"))

    def test_early_workdir_failure_scrubs_claimed_configuration(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            stage = root / "secret-stage"
            stage.mkdir(mode=0o700)
            pending = stage / "rclone.conf"
            pending.write_bytes(b"unrelated private sections")
            workdir = root / "regular-file"
            workdir.touch()
            plan = {"workdir": str(workdir), "mounts": {
                "mounts.work": {"target": "/mnt/work"}}}
            argv = ["remote.py", str(stage), "0", json.dumps(plan), "unused"]
            real_enter = remote.enter_workdir

            def enter(config):
                self.assertFalse(pending.exists())
                self.assertEqual((stage / "active.conf").read_bytes(), b"unrelated private sections")
                real_enter(config)

            with (patch("sys.argv", argv), patch.dict(os.environ),
                  patch.object(remote, "enter_workdir", side_effect=enter),
                  patch("sys.stderr", new_callable=io.StringIO)):
                self.assertEqual(remote.main(), 1)
            self.assertFalse(stage.exists())


    def test_missing_staged_environment_never_starts_a_command(self):
        with tempfile.TemporaryDirectory() as tmp:
            job = Path(tmp) / "job"
            job.mkdir(mode=0o700)
            plan = {"mounts": {}, "jobdir": str(job), "has_env": True}
            argv = ["remote.py", str(Path(tmp) / "drive"), "0", json.dumps(plan), "unused"]
            with (patch("sys.argv", argv), patch.dict(os.environ),
                  patch.object(remote, "enter_workdir") as enter,
                  patch.object(remote, "progress_async") as progress,
                  patch("sys.stderr", new_callable=io.StringIO) as stderr):
                self.assertEqual(remote.main(), 1)
                self.assertIn("Staged environment is missing", stderr.getvalue())
            enter.assert_not_called()
            progress.assert_not_called()

    def test_pruned_drive_is_not_advertised_in_single_channel(self):
        with tempfile.TemporaryDirectory() as tmp:
            stage = Path(tmp) / "drive"
            stage.mkdir(mode=0o700)
            (stage / "rclone.conf").touch()
            plan = {
                "workdir": tmp, "entrypoint": [], "setup_roots": ["cached"],
                "mounts": {"mounts.work": {"target": "/mnt/work"}},
                "setup": {
                    "work": {"description": "work", "needs": [], "mount": "mounts.work"},
                    "cached": {"description": "cached", "needs": ["work"], "skip_if": ["true"]},
                },
            }
            command = ["/bin/sh", "-ec", 'test -z "${COLAB_DRIVE+x}${ONCOLAB_MOUNT_WORK+x}"']
            argv = ["remote.py", str(stage), "0", json.dumps(plan), *command]
            with (patch("sys.argv", argv), patch.dict(os.environ),
                  patch.object(remote, "enter_workdir")):
                self.assertEqual(remote.main(), 0)

    def test_bad_command_env_runs_single_channel_setup_and_teardown(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            job = root / "job"
            job.mkdir(mode=0o700)
            (job / "env.json").write_text(json.dumps([{}, {}, {"VALUE": "${OC_TEST_MISSING}"}]))
            def mark(name):
                return ["/usr/bin/touch", str(root / name)]
            def release():
                self.assertTrue((root / "teardown").exists())

            self.release.side_effect = release
            plan = {"workdir": tmp, "mounts": {}, "jobdir": str(job), "has_env": True,
                    "entrypoint": [], "setup": {"mark": {"description": "Mark", "needs": [],
                    "argv": mark("setup"), "teardown": mark("teardown")}}}
            argv = ["remote.py", str(root / "drive"), "0", json.dumps(plan), *mark("payload")]
            with (patch("sys.argv", argv), patch.dict(os.environ),
                  patch.object(remote, "enter_workdir"),

                  tempfile.TemporaryFile(mode="w+") as stderr, patch("sys.stderr", stderr)):
                os.environ.pop("OC_TEST_MISSING", None)
                status = remote.main()
                stderr.seek(0)
                diagnostics = stderr.read()
                self.assertEqual(status, 1, diagnostics)
                self.assertTrue((root / "setup").exists(), diagnostics)
                self.assertTrue((root / "teardown").exists())
                self.assertFalse((root / "payload").exists())
                self.assertIn("[Command could not start] [launch.env].VALUE", diagnostics)
                self.release.assert_called_once()

    def test_failed_teardown_leaves_ssh_time_to_drain_command_output(self):
        plan = {"entrypoint": [], "mounts": {}, "setup": {}, "workdir": "/", "vm_endpoint": "fixture-vm"}
        argv = ["remote.py", "/unused", "0", json.dumps(plan), "/bin/sh", "-c", "exit 7"]
        with (patch("sys.argv", argv), patch.dict(os.environ), patch.object(remote, "enter_workdir"),
              patch.object(remote.Lifecycle, "cleanup", return_value=False),
              tempfile.TemporaryFile(mode="w+") as stderr, patch("sys.stderr", stderr)):
            self.assertEqual(remote.main(), 125)
            stderr.seek(0)
            self.assertIn("[VM release unconfirmed] VM 'fixture-vm' may still be running", stderr.read())
        self.release.assert_not_called()

    def test_slow_diagnostics_allow_detached_ssh_drain_after_payload(self):
        async def cleanup(lifecycle, *_args, **_kwargs):
            lifecycle.diagnostics.remaining = 0
            return True

        plan = {"entrypoint": [], "mounts": {}, "setup": {}, "workdir": "/"}
        argv = ["remote.py", "/unused", "0", json.dumps(plan), "/bin/sh", "-c", "exit 7"]
        with (patch("sys.argv", argv), patch.dict(os.environ), patch.object(remote, "enter_workdir"),
              patch.object(remote.Lifecycle, "cleanup", cleanup)):
            self.assertEqual(remote.main(), 7)
        self.release.assert_called_once_with(grace=10)

    def test_shutdown_helper_failure_does_not_replace_command_exit(self):
        plan = {"entrypoint": [], "mounts": {}, "setup": {}, "workdir": "/"}
        argv = ["remote.py", "/unused", "0", json.dumps(plan), "/bin/sh", "-c", "exit 7"]
        self.release.side_effect = OSError("cannot start helper")
        with (patch("sys.argv", argv), patch.dict(os.environ), patch.object(remote, "enter_workdir"),
              tempfile.TemporaryFile(mode="w+") as stderr, patch("sys.stderr", stderr)):
            self.assertEqual(remote.main(), 7)
            stderr.seek(0)
            self.assertIn("[VM shutdown could not start]", stderr.read())


class CommandHelp(unittest.TestCase):
    def test_mount_help_shows_readonly(self):
        with (patch("sys.argv", ["oncolab", "--help"]), patch("sys.stdout", new_callable=io.StringIO) as stdout,
              self.assertRaises(SystemExit) as exit_context):
            cli.main()
        self.assertEqual(exit_context.exception.code, 0)
        self.assertIn("target=PATH[,readonly]", stdout.getvalue())
        self.assertIn("read-only", stdout.getvalue())


class RemoteMounts(unittest.IsolatedAsyncioTestCase):
    async def test_mount_modes_and_sealing_before_payload(self):
        with tempfile.TemporaryDirectory() as tmp:
            drive = remote.DriveMounts(tmp)
            drive.rc = AsyncMock()
            drive.start = AsyncMock()
            drive.config.touch()
            drive.socket.touch()
            mounts = {f"mounts.{name}": {"target": str(Path(tmp).resolve() / name), "source": "demo:"+name,
                                         "read_only": read_only} for name, read_only in (("work", False), ("ref", True))}
            async def run(label, cmd):
                if callable(cmd):
                    await cmd()
                return None
            lifecycle = remote.Lifecycle()
            lifecycle.environment = {"HOME": "/profile/home", "PATH": "/profile/bin", "MODE": "shared",
                                     "RCLONE_RC_BASEURL": "/alt", "RCLONE_LOOPBACK": "true",
                                     "RCLONE_URL": "https://example.invalid/", "RCLONE_DRIVE_SCOPE": "drive.readonly"}
            expected = {"HOME": "/profile/home", "PATH": "/profile/home/.local/bin:/profile/bin:/usr/bin:/bin",
                        "MODE": "shared", "RCLONE_DRIVE_SCOPE": "drive.readonly"}
            with (patch.dict(os.environ, {"PATH": "/usr/bin:/bin"}),
                  patch.object(remote, "command_result", new_callable=AsyncMock) as install):
                install.return_value = subprocess.CompletedProcess([], 0)
                status = await remote.setup_all(run, {"mounts": mounts, "setup": {}}, drive, lifecycle)
            self.assertEqual(status, 0)
            self.assertCountEqual([call.args[0][-1] for call in install.await_args_list],
                                  [remote.FUSE, remote.RCLONE])
            for call in install.await_args_list:
                self.assertIs(call.args[1], drive.environment)
            self.assertEqual(drive.environment, expected)
            self.assertEqual(lifecycle.environment["PATH"], "/profile/bin")
            self.assertEqual(lifecycle.environment["RCLONE_RC_BASEURL"], "/alt")
            sent = {call.kwargs["fs"]: call.kwargs["vfsOpt"]["ReadOnly"] for call in drive.rc.await_args_list if call.args == ("mount/mount",)}
            self.assertEqual(sent, {"demo:work": False, "demo:ref": True})
            self.assertEqual(drive.rc.await_args.args, ("config/setpath",))
            self.assertFalse(drive.socket.exists())
            self.assertFalse(drive.config.exists())

    async def test_rclone_daemon_and_client_use_profile_environment(self):
        with tempfile.TemporaryDirectory() as tmp:
            drive = remote.DriveMounts(tmp)
            drive.environment = {"PATH": "/profile/bin:/usr/bin", "MODE": "shared"}
            with (patch.object(remote, "ManagedGroup", return_value=Mock(confirm_exec=AsyncMock())) as daemon, patch.object(Path, "is_socket", return_value=True),
                  patch.object(remote, "command_result", new_callable=AsyncMock) as client):
                client.return_value = subprocess.CompletedProcess([], 0)
                await drive.start()
                await drive.rc("config/setpath", path="/dev/null")
            self.assertIs(daemon.call_args.args[1], drive.environment)
            self.assertIs(client.await_args.args[1], drive.environment)

    async def test_parallel_setup_and_dependencies(self):
        started = asyncio.Event()
        both = asyncio.Event()
        finishes = []
        async def run(label, _):
            if label == "left":
                started.set()
                await both.wait()
            elif label == "right":
                await started.wait()
                both.set()
            else:
                self.assertCountEqual(finishes, ["left", "right"])
            finishes.append(label)
            return subprocess.CompletedProcess([], 0)
        setup = {name: {"description": name, "argv": ["true"], "needs": deps}
                 for name, deps in (("left", []), ("right", []), ("last", ["left", "right"]))}
        self.assertEqual(await asyncio.wait_for(remote.setup_all(run, {"setup": setup}, None), 1), 0)
        self.assertEqual(finishes[-1], "last")

    async def test_concurrent_setup_failures_keep_each_jobs_diagnostics_together(self):
        output = []
        lifecycle = remote.Lifecycle()

        async def sink(data):
            output.append(data)
            await asyncio.sleep(0)

        async def run(label, _):
            return subprocess.CompletedProcess([], 7, label.encode() + b" stdout", label.encode() + b" stderr")

        lifecycle.write_setup_output = sink
        setup = {name: {"description": name, "argv": ["true"], "needs": []} for name in ("left", "right")}
        self.assertEqual(await remote.setup_all(run, {"setup": setup}, None, lifecycle), 7)
        self.assertEqual(len(output), 6)
        for name, offset in ((output[0].split()[0], 0), (output[3].split()[0], 3)):
            self.assertEqual(output[offset:offset + 2], [name + b" stdout", name + b" stderr"])
            self.assertIn(name.decode(), output[offset + 2])
        self.assertNotEqual(output[0], output[3])

    async def test_setup_exception_does_not_erase_another_jobs_report(self):
        lifecycle = remote.Lifecycle()
        writing = asyncio.Event()
        output = []

        async def sink(data):
            writing.set()
            await asyncio.sleep(.02)
            output.append(data)

        async def run(label, _command):
            if label == "failed":
                return subprocess.CompletedProcess([], 7, b"job stdout", b"job stderr")
            await writing.wait()
            raise FileNotFoundError("second command")

        lifecycle.write_setup_output = sink
        setup = {name: {"description": name, "argv": ["true"], "needs": []} for name in ("failed", "missing")}
        with self.assertRaisesRegex(FileNotFoundError, "second command"):
            await remote.setup_all(run, {"setup": setup}, None, lifecycle)
        self.assertEqual(output[:2], [b"job stdout", b"job stderr"])
        self.assertIn("failed (exit 7).", output[2])

    async def test_drive_can_seal_while_another_job_is_reporting(self):
        for cancel in (False, True):
            with self.subTest(cancel=cancel):
                await self.check_drive_seals_while_reporting(cancel)

    async def check_drive_seals_while_reporting(self, cancel):
        lifecycle = remote.Lifecycle()
        writing, drained, sealed, daemon, peer_finished = (asyncio.Event() for _ in range(5))

        async def report(data):
            if data == b"job output":
                writing.set()
                await drained.wait()

        async def wait_forever(event):
            event.set()
            await asyncio.Future()

        async def run(label, command):
            if label == "noisy":
                return subprocess.CompletedProcess([], 7, b"job output", None)
            if label == "Preparing FUSE…" and not cancel:
                await writing.wait()
                return subprocess.CompletedProcess([], 3)
            if label == "Starting Drive mounts…":
                return await command()
            if label == "peer":
                try:
                    await asyncio.Future()
                finally:
                    peer_finished.set()

        lifecycle.write_setup_output = report
        drive = Mock(seal=sealed.set, start=lambda: wait_forever(daemon),
                     rc=AsyncMock(side_effect=RuntimeError("rclone stopped")))
        drive.socket.exists.return_value = cancel
        names = ("noisy", "peer") if cancel else ("noisy",)
        setup = {name: {"description": name, "argv": ["true"], "needs": []} for name in names}
        plan = {"setup": setup, "mounts": {"mounts.work": {"target": "/unused"}}}
        async with asyncio.timeout(2), asyncio.TaskGroup() as tasks:
            prepare = tasks.create_task(lifecycle.prepare(run, plan, drive))
            if cancel:
                await asyncio.gather(writing.wait(), daemon.wait())
                lifecycle.interrupt(signal.SIGTERM, None)
            await sealed.wait()
            if cancel:
                self.assertEqual(await prepare, 128 + signal.SIGTERM)
                self.assertTrue(peer_finished.is_set())
            else:
                self.assertFalse(prepare.done())
                drained.set()
                self.assertEqual(await prepare, 3)

    async def test_unmount_failure_does_not_kill_daemon(self):
        with tempfile.TemporaryDirectory() as tmp:
            drive = remote.DriveMounts(tmp)
            drive.server = Mock()
            drive.attached = [Path("/mnt/a"), Path("/mnt/b")]
            commands = [Mock(wait=AsyncMock(return_value=code)) for code in (1, 0)]
            with (patch.object(remote.asyncio, "create_subprocess_exec", side_effect=commands) as launch,
                  patch.object(remote, "report_async")):
                self.assertFalse(await drive.close())
                self.assertEqual(launch.await_count, 2)
            drive.server.terminate.assert_not_called()


class ConditionalSetup(unittest.IsolatedAsyncioTestCase):
    async def test_skips_unused_dependencies_but_runs_shared_or_direct_dependencies(self):
        def step(name, needs=(), check=None, **fields):
            result = {"description": name, "argv": ["true"], "needs": list(needs), **fields}
            if check is not None:
                result["skip_if"] = [sys.executable, "-c", f"raise SystemExit({check})"]
            return result

        setup = {
            "index": step("index"),
            "unused": step("unused"),
            "one": step("one", ["index", "unused"], check=0, teardown=["false"]),
            "two": step("two", ["index"], check=1),
        }
        for roots, expected in (
            (["one"], []),
            (["one", "two"], ["index", "two"]),
            (["one", "index"], ["index"]),
        ):
            with self.subTest(roots=roots):
                lifecycle = remote.Lifecycle()
                run = AsyncMock(return_value=subprocess.CompletedProcess([], 0))
                run.reserve = run.setup_event = None
                plan = {"setup": setup, "setup_roots": roots}
                self.assertEqual(await remote.setup_all(run, plan, None, lifecycle), 0)
                self.assertEqual([call.args[0] for call in run.await_args_list], expected)
                self.assertNotIn("setup:one", lifecycle.began)

    async def test_interrupted_setup_cancels_an_inflight_drive_request(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            driver = remote.DriveMounts(str(root / "private"))
            started, finished = asyncio.Event(), asyncio.Event()

            async def request(*_args, **_kwargs):
                started.set()
                await finished.wait()

            mount = {"target": str(root / "mount"), "source": "drive:work", "read_only": True}
            with patch.object(driver, "rc", side_effect=request):
                task = asyncio.create_task(driver.attach(mount, setup_interrupted=lambda: True))
                try:
                    await asyncio.wait_for(started.wait(), 2)
                    task.cancel()
                    done, _ = await asyncio.wait({task}, timeout=2)
                    self.assertIn(task, done)
                    self.assertTrue(task.cancelled())
                finally:
                    finished.set()
                    await asyncio.gather(task, return_exceptions=True)
            self.assertFalse(driver.attached)

    async def test_cli_mount_survives_deduplication_with_skipped_named_mount(self):
        with tempfile.TemporaryDirectory() as tmp:
            conf = Path(tmp) / "oncolab.toml"
            conf.write_text("""
[rclone]
config = "drive.conf"
[setup.work]
skip_if = "true"
mount = { source = "drive:work", target = "/mnt/work" }
[setup.consumer]
needs = ["work"]
run = "true"
""")
            config, *_ = plan(conf, cli_mounts=["source=drive:work,target=/mnt/work"])
        attaching, finish_attach, consumer_started = (asyncio.Event() for _ in range(3))

        async def attach(_, **_kwargs):
            attaching.set()
            await finish_attach.wait()

        drive = Mock(start=AsyncMock(return_value=None), attach=AsyncMock(side_effect=attach))
        drive.socket.exists.return_value = False

        async def run(description, command):
            if description == "consumer":
                consumer_started.set()
            return await command()

        real_command = remote.command_result

        async def command(argv, env, *args, **kwargs):
            if argv[-1] in (remote.FUSE, remote.RCLONE):
                return subprocess.CompletedProcess([], 0)
            return await real_command(argv, env, *args, **kwargs)

        lifecycle = remote.Lifecycle()
        lifecycle.configure_environment(config["mounts"], {"OUTPUT": "${COLAB_DRIVE}"})
        with patch.object(remote, "command_result", side_effect=command):
            setup_task = asyncio.create_task(remote.setup_all(run, config, drive, lifecycle))
            try:
                await asyncio.wait_for(attaching.wait(), 3)
                self.assertFalse(consumer_started.is_set(), "consumer started before Drive was attached")
            finally:
                finish_attach.set()
                self.assertEqual(await asyncio.wait_for(setup_task, 3), 0)
        self.assertTrue(consumer_started.is_set())
        drive.attach.assert_awaited_once_with(config["mounts"]["mounts.work"], setup_interrupted=ANY)
        self.assertEqual(lifecycle.environment["OUTPUT"], "/mnt/work")

    async def test_signal_at_setup_completion_does_not_cancel_its_caller(self):
        lifecycle = remote.Lifecycle()
        loop = asyncio.get_running_loop()

        async def setup(*args):
            completed = loop.create_future()
            loop.call_soon(completed.set_result, 0)
            loop.call_soon(lifecycle.interrupt, remote.SIGTERM, None)
            return await completed

        with patch.object(remote, "setup_all", side_effect=setup):
            status = await lifecycle.prepare(None, {}, None)
            await asyncio.sleep(0)
        self.assertEqual(status, 143)

    async def test_bad_probe_does_not_run_setup(self):
        for check, diagnostic in (
            ([sys.executable, "-c", "raise SystemExit(2)"], "exit 2"),
            (["/oncolab-fixture-missing-binary"], "could not start"),
        ):
            setup = {"tool": {"description": "tool", "needs": [], "skip_if": check}}
            run = AsyncMock()
            run.setup_event = None
            lifecycle = remote.Lifecycle()
            with self.subTest(check=check), patch("sys.stderr", new_callable=io.StringIO) as stderr:
                self.assertEqual(await lifecycle.prepare(run, {"setup": setup, "setup_roots": ["tool"]}, None), 1)
                self.assertRegex(stderr.getvalue(), r"\[Setup failed\] setup\.tool\.skip_if.*" + diagnostic)
            run.assert_not_called()

    async def test_failed_probe_cancels_another_running_probe(self):
        started = asyncio.Event()
        cancelled = asyncio.Event()
        setup = {name: {"description": name, "needs": [], "skip_if": [name]}
                 for name in ("slow", "bad")}

        async def probe(argv, _):
            if argv == ["slow"]:
                started.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    cancelled.set()
            await started.wait()
            return subprocess.CompletedProcess([], 2)

        with patch.object(remote, "command_result", side_effect=probe):
            with self.assertRaisesRegex(RuntimeError, r"setup\.bad\.skip_if.*exit 2"):
                await asyncio.wait_for(remote.active_setup(setup, list(setup), None), 1)
        self.assertTrue(cancelled.is_set())

    async def test_standard_installers_run_standalone_or_once_with_drive(self):
        async def run(_, command):
            return await command()

        plan = {"setup": {
            "std:fusermount3": {"description": "Preparing FUSE…", "needs": []},
            "std:rclone": {"description": "Preparing rclone…", "needs": []},
            "work": {"description": "work", "needs": ["std:rclone", "std:fusermount3"],
                     "mount": "mounts.work"},
        }, "mounts": {"mounts.work": {"target": "/mnt/work"}}}
        for with_drive in (False, True):
            fixture = plan
            drive = None
            if with_drive:
                drive = Mock(start=AsyncMock(return_value=None), attach=AsyncMock(return_value=None))
                drive.socket.exists.return_value = False
            else:
                fixture = {"setup": {k: v for k, v in plan["setup"].items() if k.startswith("std:")}}
            with (
                self.subTest(with_drive=with_drive),
                patch.object(remote, "command_result", new_callable=AsyncMock) as install,
                patch.object(remote.shutil, "which", return_value="/bin/tool"),
            ):
                install.return_value = subprocess.CompletedProcess([], 0)
                self.assertEqual(await remote.setup_all(run, fixture, drive), 0)
                self.assertCountEqual([call.args[0][-1] for call in install.await_args_list],
                                      [remote.FUSE, remote.RCLONE])
                if drive:
                    drive.start.assert_awaited_once()
                    drive.attach.assert_awaited_once()


@contextmanager
def connected_ssh(*, cleanup=None):
    with (patch.object(cli, "ssh_options", return_value=(["colab"], [], None)),
          patch.object(cli, "bootstrap_ssh", return_value=subprocess.CompletedProcess([], 0)),
          patch.object(cli, "ssh_cleanup", side_effect=cleanup, return_value=0)):
        yield


class CLI(unittest.TestCase):
    def test_managed_install_failure_hides_raw_traceback(self):
        from oncolab.progress import progress

        fault = b'Traceback (most recent call last):\n  File "/fixture/install.py", line 9, in build\nRuntimeError: private fixture'
        for debug in (False, True):
            drive = Mock()
            drive.socket.exists.return_value = False
            with (patch.object(remote, "command_result", new=AsyncMock(return_value=subprocess.CompletedProcess(
                       [], 23, b"", fault))), patch("sys.stderr", new_callable=io.StringIO) as stderr):
                status = progress(lambda run: remote.setup_all(run, {"setup": {}, "mounts": {"mounts.test": {"target": "/mnt/test"}}, "debug": debug}, drive),
                                  False, False, capture=True)
            self.assertEqual(status, 23)
            self.assertIn("Preparing FUSE", stderr.getvalue())
            self.assertNotIn("private fixture", stderr.getvalue())
            self.assertEqual("install.py:9 in build" in stderr.getvalue(), debug)

    def test_legacy_mount_profile_never_reads_or_forwards_shared_config(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            profile = root / "profile.toml"
            (root / "shared.conf").write_bytes(b"[first]\n[private-unrelated]\n")
            profile.write_text("""
[rclone]
config = "shared.conf"
[mounts.work]
source = "first:work"
target = "/mnt/work"
""")
            with (patch("sys.argv", ["oncolab", "--config", str(profile), "--", "true"]),
                  patch.object(cli, "read_rclone_config") as read_config,
                  patch.object(cli, "allocate") as allocate,
                  patch.object(cli, "run_session") as run_session,
                  patch("sys.stderr", new_callable=io.StringIO) as stderr,
                  self.assertRaises(SystemExit) as exit_status):
                cli.main()
            self.assertEqual(exit_status.exception.code, 2)
            self.assertIn("Legacy [mounts.*] entries must be migrated", stderr.getvalue())
            self.assertIn("transfers the whole file", stderr.getvalue())
            read_config.assert_not_called()
            allocate.assert_not_called()
            run_session.assert_not_called()

    def test_unused_symlink_loop_is_ignored_but_selected_config_fails_before_allocation(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            profile = root / "profile.toml"
            profile.write_text('[rclone]\nconfig = "loop"\n')
            (root / "loop").symlink_to("loop")
            self.assertIsNone(plan(profile)[1])
            argv = ["oncolab", "--config", str(profile), "--mount",
                    "source=first:path,target=/mnt/a", "--", "true"]
            with (patch("sys.argv", argv), patch.object(cli, "allocate") as allocate,
                  patch("sys.stderr", new_callable=io.StringIO) as stderr,
                  self.assertRaises(SystemExit) as exit_status):
                cli.main()
            self.assertEqual(exit_status.exception.code, 2)
            self.assertIn("loop", stderr.getvalue())
            allocate.assert_not_called()

    def test_ambiguous_ssh_recovery_removes_only_pending_before_closing_master(self):
        for cleanup_status in (0, 255):
            with self.subTest(cleanup_status=cleanup_status):
                operations = []

                def run(argv, **kwargs):
                    if kwargs.get("input"):
                        staged = json.loads(kwargs["input"])
                        self.assertEqual(sorted(file for files in staged.values() for file in files),
                                         ["env.json", "rclone.conf"])
                        operations.append([f"{directory}/{file}" for directory, files in staged.items()
                                           for file in files])
                    elif "-O" in argv:
                        operations.append("close")
                    else:
                        self.assertEqual(shlex.split(argv[-1]), ["rm", "-f", "--", *operations[0]])
                        self.assertIn("ProxyCommand=false", argv)
                        self.assertEqual(kwargs["timeout"], 5)
                        operations.append("recover")
                        return subprocess.CompletedProcess(argv, cleanup_status)
                    return subprocess.CompletedProcess(argv, 0)

                with (patch.object(cli, "ssh_options", return_value=(["colab"], [], None)),
                      patch.object(cli, "bootstrap_ssh", side_effect=lambda argv, data: run(argv, input=data)),
                      patch.object(cli, "ssh_cleanup", side_effect=lambda argv, **kw: run(argv, **kw).returncode), patch.object(cli, "call_with_upload", return_value=255),
                      patch("sys.stderr", new_callable=io.StringIO) as stderr):
                    result = asyncio.run(cli.run_session("failed-session", {"setup": {}, "env": {"TEST_SECRET": "fixture"}},
                                             b"private", None,
                                             ["true"], False, False, False, Event()))
                self.assertEqual(result, 255)
                self.assertEqual(operations[1:], ["recover", "close"])
                self.assertEqual(stderr.getvalue(), '')

    def test_reconnecting_reclaims_staging_from_previous_unconfirmed_attempt(self):
        attempts = []

        def ssh(argv, **kwargs):
            if "-M" in argv:
                attempts.append((argv[argv.index("-S") + 1], json.loads(kwargs["input"])))
                if len(attempts) == 1:
                    return subprocess.CompletedProcess(argv, 255, stderr=b"unrecognized SSH failure")
            elif shlex.split(argv[-1])[:2] == ["rm", "-f"]:
                return subprocess.CompletedProcess(argv, 255)
            return subprocess.CompletedProcess(argv, 0)

        config = {"setup": {}, "mounts": {}, "workdir": "/content", "env": {"TEST": "masked"}}
        with (patch("sys.argv", ["oncolab", "--attempts", "0", "--", "true"]),
              patch.dict(os.environ, {"COLAB_CLI_RETRY_BACKOFF": "0"}),
              patch.object(cli, "plan", return_value=(config, None, None)),
              patch.object(cli, "allocate", return_value=("session", 0)) as allocate,
              patch.object(cli, "ssh_options", return_value=(["colab"], [], None)),
              patch.object(cli, "bootstrap_ssh", side_effect=lambda argv, data: ssh(argv, input=data)),
              patch.object(cli, "ssh_cleanup", side_effect=lambda argv, **kw: ssh(argv, **kw).returncode),
              patch.object(cli, "call_with_upload", return_value=0) as run_payload,
              patch("sys.stderr", new_callable=io.StringIO) as stderr):
            self.assertEqual(cli.main(), 0)
        allocate.assert_called_once()
        run_payload.assert_called_once()
        (first_socket, first_files), (second_socket, (clear, second_files)) = attempts
        self.assertNotEqual(first_socket, second_socket)
        self.assertEqual(clear, [f"{directory}/env.json" for directory in first_files])
        self.assertFalse(first_files.keys() & second_files.keys())
        self.assertEqual(stderr.getvalue(), "")

    def test_missing_or_disabled_rclone_config_fails_before_allocation(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            profile = root / "profile.toml"
            for text, override, error in (
                ("", {}, "No local rclone config found"),
                ("", {"RCLONE_CONFIG": ""}, "RCLONE_CONFIG disables the local config"),
                ("", {"RCLONE_CONFIG": "~oncolab-no-such-user-8391/rclone.conf"},
                 "config file not found"),
                ('[rclone]\nconfig = "missing.conf"\n', {}, "config file not found"),
                ("", {"RCLONE_CONFIG": str(root / "missing.conf")}, "config file not found"),
            ):
                with self.subTest(text=text, override=override):
                    profile.write_text(text)
                    args = ["oncolab", "--config", str(profile),
                            "--mount", "source=first:path,target=/mnt/a", "--", "true"]
                    env = {"HOME": tmp, "XDG_CONFIG_HOME": tmp, **override}
                    with (patch("sys.argv", args), patch.dict(os.environ, env, clear=True),
                          patch("oncolab.config.which", return_value=None),
                          patch.object(cli, "allocate") as allocate,
                          patch("sys.stderr", new_callable=io.StringIO) as stderr,
                          self.assertRaises(SystemExit) as exit_status):
                        cli.main()
                    self.assertEqual(exit_status.exception.code, 2)
                    self.assertIn(error, stderr.getvalue())
                    self.assertNotIn("Traceback", stderr.getvalue())
                    allocate.assert_not_called()

    def test_whole_default_rclone_config_uses_only_private_bootstrap_stdin(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            profile, config_file = root / "profile.toml", root / "rclone/rclone.conf"
            config_file.parent.mkdir()
            raw = (b"[first]\r\ntype=drive\r\ntoken=SECRET_FIXTURE\r\n"
                   b"[second]\r\ntype=crypt\r\n[unused]\r\nopaque=\xff\r\n")
            config_file.write_bytes(raw)
            profile.touch()
            args = ["oncolab", "--config", str(profile), "--mount", "source=first:two:three,target=/mnt/a",
                    "--mount", "source=second:,target=/mnt/b,readonly", "--", "true"]
            bootstrap = []

            def run(argv, **kwargs):
                self.assertFalse(argv[-1].startswith("rm "))
                self.assertNotIn("SECRET_FIXTURE", repr(argv))
                self.assertNotIn(base64.b64encode(raw).decode("ascii"), repr(argv))
                if staged := kwargs.get("input"):
                    bootstrap.append(staged)
                return subprocess.CompletedProcess(argv, 0)

            with (patch("sys.argv", args), patch.object(cli, "allocate", return_value=("test-session", 0)),
                  patch.dict(os.environ, {"HOME": tmp, "XDG_CONFIG_HOME": tmp},
                             clear=True),
                  patch("oncolab.config.which", return_value=None),
                  patch.object(cli, "ssh_options", return_value=(["colab"], [], None)),
                  patch.object(cli, "bootstrap_ssh", side_effect=lambda argv, data: run(argv, input=data)),
                  patch.object(cli, "ssh_cleanup", side_effect=lambda argv, **kw: run(argv, **kw).returncode),
                  patch.object(cli, "call_with_upload", side_effect=lambda argv, *_args, **_kwargs: run(argv).returncode),
                  patch("sys.stderr", new_callable=io.StringIO) as stderr):
                self.assertEqual(cli.main(), 0)
            self.assertNotIn("SECRET_FIXTURE", stderr.getvalue())
            [envelope] = bootstrap
            [(directory, files)] = json.loads(envelope).items()
            self.assertTrue(directory.startswith("/dev/shm/oncolab-"))
            target = root / "private"
            abandoned = root / "abandoned"
            abandoned.write_bytes(raw)
            subprocess.run([sys.executable, "-c", cli.STAGE],
                           input=json.dumps([[str(abandoned)], {str(target): files}]).encode(), check=True)
            self.assertFalse(abandoned.exists())
            staged = target / "rclone.conf"
            self.assertEqual(staged.read_bytes(), raw)
            self.assertEqual(staged.stat().st_mode & 0o777, 0o600)
            self.assertEqual(target.stat().st_mode & 0o777, 0o700)

    def test_definitive_colab_ssh_rejections_are_permanent_and_masked(self):
        for diagnostic in (
            b"[colab] Server rejected pubkey: unsupported key type. fixture-secret",
            b"[colab] Server rejected pubkey (HTTP 400): fixture-secret",
            b"[colab] Server rejected request: missing pubkey header. fixture-secret",
            b"[colab] Endpoint not found (HTTP 404): fixture-secret",
            b"[colab] --identity /fixture-secret: file not found.",
            b"[colab] ssh-keygen produced no key for fixture-secret.",
            b"Unable to negotiate with fixture-secret port 22: no matching host key type found.",
            b"To authorize colab-cli, visit this URL in any browser:\nhttps://fixture-secret",
            b"No valid default credentials found. fixture-secret",
        ):
            with self.subTest(diagnostic=diagnostic):
                failure = cli.SSHBootstrapError(255, diagnostic)
                self.assertFalse(failure.retry)
                self.assertTrue(failure.rejected)
                self.assertNotIn("fixture-secret", failure.reason)

    def test_named_copy_and_cli_copy_reject_overlapping_destinations(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            config = root / "profile.toml"
            config.write_text('workdir = "/content/job"\n[setup.copy]\ncopy = { source = "train:today.py" }\n')
            profile_source = root / "train:today.py"
            cli_source = root / "extra.txt"
            profile_source.touch()
            cli_source.touch()
            command = ["oncolab", "--config", str(config), "--copy", str(cli_source)]
            with patch.object(cli, "allocate", return_value=("session", 0)) as allocate, \
                    patch.object(cli, "run_session", return_value=0) as session:
                with patch("sys.argv", [*command, "--", "true"]):
                    self.assertEqual(cli.main(), 0)
                self.assertEqual(session.call_args.kwargs["copies"], [
                    (cli_source, "/content/job/extra.txt"),
                ])
                self.assertEqual(session.call_args.kwargs["task_copies"], {
                    "copy": [(profile_source, "/content/job/train:today.py", None)],
                })
                allocate.reset_mock()
                with patch("sys.argv", [*command, "--copy-to", str(cli_source), "train:today.py", "--", "true"]), \
                        patch("sys.stderr", new_callable=io.StringIO) as stderr:
                    with self.assertRaises(SystemExit) as result:
                        cli.main()
                    self.assertEqual(result.exception.code, 2)
                    self.assertIn("Overlapping --copy destination", stderr.getvalue())
                allocate.assert_not_called()

    def test_host_key_forwarding_refusal_is_permanent(self):
        refusal = b"Port forwarding is disabled to avoid man-in-the-middle attacks."
        result = subprocess.CompletedProcess([], 255, b"", refusal)
        with (patch.object(cli, "bootstrap_ssh", return_value=result),
              self.assertRaises(cli.SSHBootstrapError) as caught):
            asyncio.run(cli.reverse_port(["ssh"], "vm", 1234))
        self.assertFalse(caught.exception.retry)
        self.assertIn("host key", caught.exception.reason)

    def test_unrelated_mux_status_does_not_confirm_local_copy_abort(self):
        self.assertFalse(cli.ssh_exit_confirmed(255, b"debug2: Received exit status from master 7\n"))

    def test_cancellation_during_master_close_still_sends_the_exit_request(self):
        async def exercise():
            entered, finish = asyncio.Event(), asyncio.Event()
            exited = []

            async def close(argv):
                self.assertIn("-O", argv)
                entered.set()
                await finish.wait()
                exited.append(True)
                return 0

            config = {"setup": {}, "workdir": "/content", "entrypoint": [], "mounts": {}}
            with (connected_ssh(cleanup=close),
                  patch.object(cli, "call_command_ssh", return_value=(0, b"", False))):
                run = asyncio.create_task(cli.run_session("vm", config, None, None, ["true"],
                                                          False, False, False, Event()))
                await asyncio.wait_for(entered.wait(), timeout=2)
                run.cancel()
                await asyncio.sleep(0)
                finish.set()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(run, timeout=2)
            self.assertEqual(exited, [True])

        asyncio.run(exercise())

    def test_remote_exit_does_not_wait_for_local_release(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = Path(tmp) / "sessions.json"
            store.write_text(json.dumps({"vm": {"endpoint": "own-vm"}}))
            args = SimpleNamespace(debug=False, timings=False, attempts=2, forward_agent=False)
            config = {"setup": {}, "workdir": "/content", "entrypoint": [], "mounts": {}}
            for status, log, backup_error in (
                (0, b"", OSError("cannot start release worker")),
                (2, b"", None),
                (125, b"", None),
                (255, b"Received exit status from master 255", None),
            ):
                with (self.subTest(status=status), connected_ssh(),
                      patch.object(cli, "allocate", return_value=("vm", 0)),
                      patch.object(cli, "call_command_ssh", return_value=(status, log, False)),
                      patch.object(cli, "upload", return_value=(None, True)),
                      patch("oncolab.vm.stop_vm", return_value=0) as stop,
                      patch("oncolab.vm.check_release_in_background", side_effect=backup_error) as backup):
                    copies = [(Path("/fixture"), "/content/file")] if status == 2 else ()
                    result = cli.execute(args, ["true"], config, None, None, copies, {}, False, False, store)
                self.assertEqual(result, status)
                stop.assert_not_called()
                backup.assert_called_once_with("own-vm", None)

    def test_disconnect_stops_original_vm_without_replaying_command(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = Path(tmp) / "sessions.json"
            def allocate(*args):
                store.write_text('{"name": {"endpoint": "original-vm", "_release_grant": "' + "a" * 64 + '"}}')
                return "name", 0

            def session(name, config, ini, hosts, command, forward, terminal, color, attempted, **kwargs):
                self.assertEqual(command, ["test", "spaces and $metacharacters"])
                attempted.set()
                store.write_text('{"name": {"endpoint": "not-ours"}}')
                return 255

            with (patch.object(cli, "allocate", side_effect=allocate),
                  patch.object(cli, "run_session", side_effect=session) as launch,
                  patch("oncolab.vm.stop_vm", return_value=0) as stop):
                self.assertEqual(cli.execute(SimpleNamespace(debug=False, timings=False, attempts=4, forward_agent=False),
                                             ["test", "spaces and $metacharacters"], {}, None, None, (), {},
                                             False, False, store), 255)
            launch.assert_called_once()
            stop.assert_called_once()
            stop.assert_awaited_once_with("original-vm", "a" * 64)

    def test_signal_at_async_phase_return_prevents_command_dispatch(self):
        import asyncio
        import signal

        for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            with self.subTest(number=number), tempfile.TemporaryDirectory() as tmp:
                store = Path(tmp) / "sessions.json"
                store.write_text(json.dumps({"test": {"endpoint": "own-vm", "_release_grant": "a" * 64}}))
                dispatched = []

                async def retry(*args, **kwargs):
                    async def connected():
                        signal.raise_signal(number)
                        try:
                            await asyncio.sleep(0)
                        except asyncio.CancelledError:
                            pass  # A nested wait can consume cancellation on Python 3.11.
                        return True

                    await cli.run_step("Connecting", connected, False, False)
                    kwargs["check_interrupted"]()
                    dispatched.append(True)
                    return 0

                with (patch.object(cli, "allocate", return_value=("test", 0)),
                      patch.object(cli, "retry_ssh", side_effect=retry),
                      patch("oncolab.vm.stop_vm", return_value=0) as stop,
                      patch("sys.stderr", new_callable=io.StringIO)):
                    result = cli.execute(SimpleNamespace(debug=False), ["true"], {},
                                         None, None, (), {}, False, False, store)
                self.assertFalse(dispatched)
                self.assertEqual(result, 128 + number)
                stop.assert_awaited_once_with("own-vm", "a" * 64)

    def test_signal_during_optional_backup_launch_does_not_start_two_stops(self):
        for backup_failed in (False, True):
            with self.subTest(backup_failed=backup_failed):
                self.check_release_during_optional_backup_launch(backup_failed)

    def check_release_during_optional_backup_launch(self, backup_failed):
        with tempfile.TemporaryDirectory() as tmp:
            store = Path(tmp) / "sessions.json"
            store.write_text(json.dumps({"test": {"endpoint": "own-vm", "_release_grant": "a" * 64}}))

            def confirmed(*args, on_remote_exit, **kwargs):
                on_remote_exit()
                return 42

            def interrupted_backup(*args):
                signal.raise_signal(signal.SIGTERM)
                if backup_failed:
                    raise OSError("could not launch background worker")
                return 4321

            with (patch.object(cli, "allocate", return_value=("test", 0)),
                  patch.object(cli, "retry_ssh", side_effect=confirmed),
                  patch("oncolab.vm.check_release_in_background", side_effect=interrupted_backup),
                  patch("oncolab.vm.stop_vm", return_value=0) as stop,
                  patch("oncolab.vm.waitpid", return_value=(4321, 0)) as wait):
                result = cli.execute(SimpleNamespace(debug=False), ["true"], {}, None, None, (), {},
                                     False, False, store)
            self.assertEqual(result, 143)
            if backup_failed:
                stop.assert_awaited_once_with("own-vm", "a" * 64)
                wait.assert_not_called()
            else:
                stop.assert_not_awaited()
                wait.assert_called_once_with(4321, os.WNOHANG)

    def test_command_copy_reports_known_failure_before_a_stalled_receiver_finishes(self):
        async def check(source, receiver_error=None):
            waiting = asyncio.Event()
            messages = []

            async def wait_receiver():
                waiting.set()
                await asyncio.Future()

            async def payload(*args, **kwargs):
                await asyncio.wait_for(waiting.wait(), 2)
                return 42, b"", False

            async def report(message, **kwargs):
                messages.append(message)

            receiver = Mock(returncode=42, wait=AsyncMock(side_effect=wait_receiver))
            transport = Mock(get_pipe_transport=Mock(return_value=None))

            async def transfer(*args, stderr, **kwargs):
                if receiver_error:
                    stderr.write(b"oncolab-copy: " + json.dumps(receiver_error).encode() + b"\n")
                    stderr.flush()
                return transport, receiver

            config = {"setup": {}, "workdir": "/content", "entrypoint": [], "mounts": {}}
            finished = Mock()
            with (connected_ssh(),
                  patch.object(cli, "call_command_ssh", side_effect=payload),
                  patch.object(cli, "open_process", side_effect=transfer),
                  patch.object(cli, "write_diagnostic_async", side_effect=report)):
                status = await cli.run_session("vm", config, None, None, ["true"], False, False, False,
                                               Event(), copies=[(source, "/content/file")],
                                               on_remote_exit=finished)
            self.assertEqual(status, 42)
            expected = receiver_error or source.name
            self.assertEqual(len([m for m in messages if "[Copy failed]" in m and expected in m]), 1)
            finished.assert_not_called()

        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "fixture-copy-missing"
            asyncio.run(check(source))
            source.touch()
            asyncio.run(check(source, "--copy destination already exists: /content/file"))

    def test_copy_shutdown_keeps_complete_receiver_detail(self):
        async def check(cancel_task, broker, prior_error, channel_status=42):
            ready, finish_spawn = asyncio.Event(), asyncio.Event()
            channels = cli.CopyChannels()
            error = "File name too long: /" + ("x" * 70_000)

            async def open_process(*_args, stderr, **_kwargs):
                self.assertTrue(hasattr(stderr, "write"), "copy sent another SSH marker after cancellation")

                def write_error(message):
                    stderr.write(b"oncolab-copy: " + json.dumps(message).encode() + b"\n")
                    stderr.flush()

                if prior_error:
                    write_error(error)
                with channels.track(lambda: write_error("Incomplete task stdin stream")):
                    ready.set()
                    await finish_spawn.wait()
                return Mock(get_pipe_transport=Mock(return_value=None)), Mock(
                    returncode=channel_status, wait=AsyncMock(return_value=channel_status),
                    stdout=Mock(readline=AsyncMock(return_value=b"")),
                )

            with (patch.object(cli, "open_process", open_process),
                  patch.object(cli, "write_diagnostic_async", new=AsyncMock(return_value=False))):
                operation = (cli.upload_tasks([], "vm", "jobdir", {}, channels=channels) if broker
                             else cli.upload([], "vm", "copy-result", channels=channels))
                transfer = asyncio.create_task(operation)
                await asyncio.wait_for(ready.wait(), 2)
                channels.cancel()
                if cancel_task:
                    transfer.cancel()
                finish_spawn.set()
                if cancel_task:
                    with self.assertRaises(asyncio.CancelledError):
                        await asyncio.wait_for(transfer, 2)
                else:
                    result = await asyncio.wait_for(transfer, 2)
                    self.assertEqual(result if broker else result[1], [] if broker else channel_status == 42)
            self.assertEqual(channels.pending_diagnostics(), (error,) if prior_error else ())
            self.assertEqual(channels.failed, prior_error)

        for cancel_task in (False, True):
            for broker in (False, True):
                for prior_error in (False, True):
                    with self.subTest(cancel_task=cancel_task, broker=broker, prior_error=prior_error):
                        asyncio.run(check(cancel_task, broker, prior_error))
        asyncio.run(check(False, False, False, channel_status=255))

    def test_one_failed_stream_is_not_hidden_by_another_pending_stream(self):
        from contextlib import nullcontext

        async def check(reply_pending, blocked_diagnostic):
            blocked, unblock = Event(), Event()
            reported = asyncio.Event()
            loop = asyncio.get_running_loop()
            output = asyncio.StreamReader()
            output.feed_data(b"task-0-input\ntask-1-input\n")
            output.feed_eof()
            messages = []
            diagnostic_attempts = 0
            broker = Mock(stdout=output, returncode=0, wait=AsyncMock(return_value=0))

            def stream(_endpoint, _key, source, **_kwargs):
                if source.name == "failed":
                    if reply_pending:
                        _kwargs["channels"].record_failure("fixture read failed")
                        loop.call_soon_threadsafe(reported.set)
                        unblock.wait(5)
                    return "fixture read failed", True
                blocked.set()
                unblock.wait(5)
                return None, True

            async def report(message, **_kwargs):
                nonlocal diagnostic_attempts
                if "fixture read failed" not in message:
                    return True
                diagnostic_attempts += 1
                reported.set()
                if blocked_diagnostic and diagnostic_attempts == 1:
                    return False
                messages.append(message)
                return True

            async def payload(*args, **kwargs):
                await asyncio.wait_for(reported.wait(), 2)
                self.assertTrue(await asyncio.to_thread(blocked.wait, 2))
                return 42, b"", False

            config = {"setup": {name: {"description": name, "needs": []} for name in ("failed", "pending")},
                      "workdir": "/content", "entrypoint": [], "mounts": {}}
            copies = {name: [(Path("/fixture") / name, "-", 0o600)] for name in config["setup"]}
            finished = Mock()
            try:
                with (connected_ssh(),
                      patch.object(cli, "call_command_ssh", side_effect=payload),
                      patch.object(cli, "copy_process", return_value=nullcontext(broker)),
                      patch.object(cli, "upload_stream", side_effect=stream),
                      patch.object(cli, "write_diagnostic_async", side_effect=report)):
                    status = await cli.run_session("vm", config, None, None, ["true"], False, False, False,
                                                   Event(), task_copies=copies, on_remote_exit=finished)
            finally:
                unblock.set()
            self.assertEqual(status, 42)
            finished.assert_not_called()
            self.assertEqual(len(messages), 1)

        for pending, blocked in ((False, False), (True, False), (False, True)):
            with self.subTest(reply_pending=pending, blocked_diagnostic=blocked):
                asyncio.run(check(pending, blocked))

    def test_local_copy_timeout_does_not_mark_normal_release(self):
        cutoff_at_cancel = []

        async def pending_upload(*args, channels, **kwargs):
            try:
                await asyncio.Future()
            finally:
                cutoff_at_cancel.append(channels.cancelled.is_set())

        finished = Mock()
        config = {"setup": {"copy": {"description": "Copy", "needs": []}},
                  "workdir": "/content", "entrypoint": [], "mounts": {}}
        with (connected_ssh(),
              patch.object(cli, "call_command_ssh", return_value=(0, b"", False)),
              patch.object(cli, "upload_tasks", side_effect=pending_upload),
              patch("sys.stderr", new_callable=io.StringIO)):
            status = asyncio.run(cli.run_session(
                "vm", config, None, None, ["true"], False, False, False, Event(),
                task_copies={"copy": [(Path("/fixture"), "/content/target", 0o600)]}, on_remote_exit=finished))
        self.assertEqual(status, 125)
        self.assertEqual(cutoff_at_cancel, [True])
        finished.assert_not_called()

    def test_local_volume_startup_remains_interruptible_before_allocation(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = Path(tmp) / "config.toml"
            config.touch()
            argv = ["oncolab", "--config", str(config), "-v", f"{tmp}:/content/export", "--", "true"]

            def start_export(*args):
                signal.raise_signal(signal.SIGINT)
                raise OSError("exporter readiness expired")

            with (patch("sys.argv", argv), patch.object(cli, "LocalVolumes") as volumes,
                  patch.object(cli, "allocate") as allocate,
                  patch("sys.stderr", new_callable=io.StringIO) as stderr):
                volumes.return_value.__aenter__.side_effect = start_export
                self.assertEqual(cli.main(), 130)
            allocate.assert_not_called()
            self.assertIn("[cancelled]", stderr.getvalue())
            self.assertNotIn("exporter readiness expired", stderr.getvalue())

    def test_release_does_not_wait_for_host_cleanup(self):
        for scope in ("archive", "failed archive", "volume", "directory"):
            with self.subTest(scope=scope):
                self.check_release_before_host_cleanup(scope)

    def check_release_before_host_cleanup(self, scope):
        from contextlib import asynccontextmanager

        closing, released, unblock = Event(), Event(), Event()
        failed = scope == "failed archive"
        has_backup = scope == "archive"
        order = []

        def blocked():
            closing.set()
            unblock.wait(5)

        @asynccontextmanager
        async def exports(*_args):
            try:
                yield None
            finally:
                await asyncio.to_thread(blocked)

        class Directory(tempfile.TemporaryDirectory):
            def cleanup(self):
                if scope == "directory":
                    blocked()
                super().cleanup()

        class Pool(cli.ThreadPoolExecutor):
            def shutdown(self, wait=True, **kwargs):
                if wait and scope.endswith("archive"):
                    blocked()
                return super().shutdown(wait, **kwargs)

        def allocate(_args, _terminal, _color, store, _labels):
            store.write_text(json.dumps({"vm": {"endpoint": "own-vm", "_release_grant": "a" * 64}}))
            return "vm", 0

        def completed(*_args, on_remote_exit, **_kwargs):
            on_remote_exit()
            if failed:
                raise OSError("failure after confirmed SSH")
            return 42

        def backup(*_args):
            order.append(not closing.is_set())
            if not has_backup:
                raise OSError("fixture backup did not start")
            return 4321

        def finish(*_args):
            released.set()
            return 0

        def interrupt():
            if closing.wait(2):
                if not failed:
                    os.kill(os.getpid(), signal.SIGINT)
                order.append(released.wait(2))
            unblock.set()

        sender = Thread(target=interrupt)
        sender.start()
        try:
            with (patch.object(cli, "LocalVolumes", exports), patch.object(cli, "TemporaryDirectory", Directory),
                  patch.object(cli, "ThreadPoolExecutor", Pool), patch.object(cli, "allocate", side_effect=allocate),
                  patch.object(cli, "retry_ssh", side_effect=completed), patch("sys.stderr", new_callable=io.StringIO),
                  patch("oncolab.vm.check_release_in_background", side_effect=backup) as start,
                  patch("oncolab.vm.wait_for_backup", side_effect=finish) as wait,
                  patch("oncolab.vm.stop_vm", side_effect=finish) as stop):
                status = cli.execute(SimpleNamespace(debug=False), ["true"], {}, None, None, (), {}, False, False,
                                     None, volumes={"fixture": True} if scope == "volume" else None)
        finally:
            unblock.set()
            sender.join()
        self.assertEqual(status, 1 if failed else 130)
        self.assertEqual(order, [True] if failed else [True, True])
        if failed:
            start.assert_not_called()
        else:
            start.assert_called_once_with("own-vm", "a" * 64)
        if has_backup:
            wait.assert_awaited_once_with(4321)
            stop.assert_not_awaited()
        else:
            wait.assert_not_awaited()
            stop.assert_awaited_once_with("own-vm", "a" * 64)

    def test_signal_at_vm_scope_exit_does_not_skip_release(self):
        import signal

        for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            with self.subTest(number=number), tempfile.TemporaryDirectory() as tmp:
                store = Path(tmp) / "sessions.json"
                store.write_text(json.dumps({"test": {"endpoint": "own-vm", "_release_grant": "a" * 64}}))
                delivered = False

                def signal_at_exit(frame, event, _):
                    nonlocal delivered
                    if event == "call" and frame.f_code is cli.VMSession.__aexit__.__code__ and not delivered:
                        delivered = True
                        signal.raise_signal(number)
                    return None

                previous = sys.gettrace()
                with (patch.object(cli, "allocate", return_value=("test", 0)),
                      patch.object(cli, "retry_ssh", return_value=0),
                      patch("oncolab.vm.stop_vm", return_value=0) as stop):
                    sys.settrace(signal_at_exit)
                    try:
                        result = cli.execute(SimpleNamespace(debug=False), ["true"], {},
                                             None, None, (), {}, False, False, store)
                    finally:
                        sys.settrace(previous)
                self.assertTrue(delivered)
                self.assertEqual(result, 128 + number)
                stop.assert_awaited_once_with("own-vm", "a" * 64)

    def test_failed_handoff_output_does_not_authorize_cursor_takeover(self):
        from contextlib import nullcontext

        events = []

        async def mark_connected(ok):
            events.append(("connected", ok))

        async def handoff_output(_color):
            events.append(("handoff", None))
            return False

        config = {"setup": {}, "workdir": "/content", "entrypoint": [], "mounts": {}}
        with (connected_ssh(),
              patch("sys.stdin.isatty", return_value=True), patch("sys.stdout.isatty", return_value=True),
              patch.object(cli, "show_remote_handoff", side_effect=handoff_output),
              patch.object(cli, "terminal_settings", return_value=nullcontext((None, None))),
              patch.object(cli, "call_command_ssh", return_value=(0, b"", False)) as launch):
            self.assertEqual(asyncio.run(cli.run_session("test", config, None, None, ["true"], False, True, False, Event(),
                                                         finish_connect=mark_connected)), 0)
        self.assertEqual(events, [("connected", True), ("handoff", None)])
        arguments = shlex.split(launch.call_args.args[0][-1])
        self.assertNotIn("terminal_handoff", json.loads(arguments[-2]))

    def test_cancelling_summary_reader_keeps_an_inflight_ssh_timing(self):
        async def check():
            writing, drained = asyncio.Event(), asyncio.Event()
            transcript = []

            async def diagnostic(data):
                writing.set()
                await drained.wait()
                transcript.append(data)

            async def session(*_args, finish_connect, **_kwargs):
                reader = asyncio.create_task(finish_connect(True))
                await writing.wait()
                reader.cancel()
                await asyncio.gather(reader, return_exceptions=True)
                drained.set()
                raise asyncio.CancelledError

            args = SimpleNamespace(timings=True, attempts=1, forward_agent=False, debug=False)
            with (patch.object(cli, "run_session", side_effect=session),
                  patch.object(cli, "diagnostic_bytes_async", side_effect=diagnostic)):
                with self.assertRaises(asyncio.CancelledError):
                    await cli.retry_ssh("test", args, {"setup": {}}, None, None, ["true"],
                                        (), {}, False, False, None, Event())
            self.assertEqual(len(transcript), 1)
            self.assertIn("✓ Connecting via SSH".encode(), transcript[0])

        asyncio.run(check())

    def test_failed_ssh_timing_excludes_connection_cleanup(self):
        now = 0

        async def bootstrap(*_args, **_kwargs):
            nonlocal now
            now = 2
            return subprocess.CompletedProcess([], 0)

        async def close(*_args, **_kwargs):
            nonlocal now
            now = 42
            return 0

        config = {"setup": {}, "workdir": "/content", "entrypoint": [], "mounts": {}}
        args = SimpleNamespace(timings=True, attempts=1, forward_agent=False, debug=False)
        diagnostic = AsyncMock()
        refusal = b"mux_client_request_session: session request failed: Session open refused by peer"
        with (connected_ssh(cleanup=close), patch.object(cli, "bootstrap_ssh", side_effect=bootstrap),
              patch.object(cli, "monotonic", side_effect=lambda: now),
              patch.object(cli, "call_command_ssh", return_value=(255, refusal, True)),
              patch.object(cli, "diagnostic_bytes_async", diagnostic),
              patch.object(cli, "show_ssh_error")):
            self.assertEqual(asyncio.run(cli.retry_ssh("test", args, config, None, None, ["true"],
                                                      (), {}, False, False, None, Event())), 255)
        self.assertRegex(diagnostic.await_args.args[0].decode(), r"✗ Connecting via SSH… +2\.0s")

    def test_headless_ssh_timing_excludes_remote_execution(self):
        now = 2

        async def launch(*_args, **_kwargs):
            nonlocal now
            now = 42
            return 7, b"", False

        config = {"setup": {}, "workdir": "/content", "entrypoint": [], "mounts": {}}
        complete = AsyncMock()
        with (connected_ssh(), patch.object(cli, "monotonic", side_effect=lambda: now),
              patch.object(cli, "call_command_ssh", side_effect=launch)):
            status = asyncio.run(cli.run_session("test", config, None, None, ["false"], False, False, False,
                                                 Event(), finish_connect=complete))
        self.assertEqual(status, 7)
        complete.assert_awaited_once_with(True, 2)

    def test_interrupted_ssh_timing_ends_at_bootstrap(self):
        async def exercise(cancel_stage):
            now = interruptions = 0
            after_backoff = cancel_stage == "after backoff"
            during_backoff = cancel_stage == "during backoff"
            rejection = b"mux_client_request_session: session request failed: Session open refused by peer"

            async def bootstrap(*args, **kwargs):
                nonlocal now
                now = 2
                return subprocess.CompletedProcess([], 0)

            async def launch(*args, **kwargs):
                nonlocal now
                now = 42
                if cancel_stage == "admission":
                    raise asyncio.CancelledError
                return 255, rejection, True

            async def cleanup(*args, **kwargs):
                nonlocal now
                now = 47 if now == 42 else 57
                if cancel_stage == "cleanup":
                    raise asyncio.CancelledError
                return 0

            def check_interrupted():
                nonlocal now, interruptions
                if now == 47 and not during_backoff:
                    interruptions += 1
                    if interruptions == (3 if after_backoff else 2 if cancel_stage == "at retry boundary" else 1):
                        if after_backoff:
                            now = 48
                        raise asyncio.CancelledError

            async def cancel_wait(_delay):
                nonlocal now
                now = 48
                raise asyncio.CancelledError

            real_step = cli.run_step

            async def step(label, command, *args, **kwargs):
                nonlocal now
                if during_backoff and label() == cli.WAITING:
                    try:
                        with patch.object(cli.asyncio, "sleep", side_effect=cancel_wait):
                            return await command()
                    finally:
                        now = 57
                return await real_step(label, command, *args, **kwargs)

            args = SimpleNamespace(timings=True, attempts=2, retry_backoff=.001 if after_backoff or during_backoff else 0,
                                   forward_agent=False, debug=False)
            config = {"setup": {}, "workdir": "/content", "entrypoint": [], "mounts": {}}
            with (connected_ssh(cleanup=cleanup), patch.object(cli, "bootstrap_ssh", side_effect=bootstrap),
                  patch.object(cli, "monotonic", side_effect=lambda: now), patch.object(cli, "run_step", side_effect=step),
                  patch.object(cli, "call_command_ssh", side_effect=launch),
                  patch.object(cli, "diagnostic_bytes_async", new_callable=AsyncMock) as output):
                with self.assertRaises(asyncio.CancelledError):
                    await cli.retry_ssh("test", args, config, None, None, ["true"], [], {},
                                        False, False, None, Event(), check_interrupted=check_interrupted)
            output.assert_awaited_once()
            expected = b"48.0s" if during_backoff else b"47.0s" if after_backoff else b"2.0s"
            self.assertEqual(output.await_args.args[0].split()[-1], expected)

        for cancel_stage in ("admission", "cleanup", "before retry", "at retry boundary", "after backoff", "during backoff"):
            with self.subTest(cancel_stage=cancel_stage):
                asyncio.run(exercise(cancel_stage))

    def test_named_setup_copy_only_reports_failures_from_kept_ssh_attempts(self):
        async def exercise(case):
            interrupted = case == "interrupted-refusal"
            cancelled_in_ssh = case == "cancelled-in-ssh"
            signalled = case == "signalled-after-refusal"
            refused = interrupted or case == "refused"
            attempted = Event()
            copies = [(Path("/cli-source"), "/content/cli-target")] if case == "cli-copy" else []
            runner = case in {"runner", "runner-ack-reset"}
            args = SimpleNamespace(timings=runner, attempts=2, retry_backoff=0, forward_agent=False, debug=False)
            config = {"setup": {"copy": {"description": "Copy", "needs": []}}, "workdir": "/content",
                      "entrypoint": [], "mounts": {}}
            task_copies = {"copy": [(Path("/fixture"), "/content/target", 0o600)]}
            failed = asyncio.Event()
            peer = Mock(drain=AsyncMock(side_effect=ConnectionResetError if case == "runner-ack-reset" else None),
                        wait_closed=AsyncMock())

            async def open_summary(*args, **kwargs):
                await failed.wait()
                stream = asyncio.StreamReader()
                stream.feed_data(b"null\n")
                return stream, peer

            @asynccontextmanager
            async def broker(*args, **kwargs):
                if not failed.is_set():
                    failed.set()
                    raise OSError("could not start copy broker")
                yield Mock(wait=AsyncMock(return_value=0), stdout=Mock(readline=AsyncMock(return_value=b"")))

            rejection = b"mux_client_request_session: session request failed: Session open refused by peer"
            attempts = [(255, rejection, True), (0, b"", False)] if refused else [(1, b"", False)]

            async def payload(_argv, log, *args, **kwargs):
                if case == "admitted":
                    log.write_bytes(b"debug3: mux_client_request_session: master session id: 3")
                await asyncio.wait_for(failed.wait(), 2)
                if case in {"cli-copy", "admitted"}:
                    self.assertTrue(report.await_count)
                if runner:
                    await asyncio.wait_for(reported.wait(), 2)
                    peer.write.assert_called_once_with(b"1")
                if cancelled_in_ssh:
                    log.write_bytes(rejection)
                    raise asyncio.CancelledError
                return (-15, rejection, True) if signalled else attempts.pop(0)

            reported = asyncio.Event()

            async def write_report(_message):
                reported.set()
                return True

            with (connected_ssh(), patch.object(cli, "copy_process", broker),
                  patch("sys.stdin.isatty", return_value=interrupted),
                  patch("sys.stdout.isatty", return_value=interrupted),
                  patch.object(cli, "show_remote_handoff", return_value=True),
                  patch.object(cli, "erase_remote_handoff", side_effect=asyncio.CancelledError),
                  patch.object(cli.asyncio, "open_unix_connection", side_effect=open_summary),
                  patch.object(cli, "upload", return_value=(None, True)),
                  patch.object(cli, "call_command_ssh", side_effect=payload) as ssh,
                  patch.object(cli, "write_diagnostic_async", side_effect=write_report) as report):
                run = cli.retry_ssh("test", args, config, None, None, ["true"], copies, task_copies,
                                    interrupted, False, None, attempted)
                if interrupted or cancelled_in_ssh:
                    with self.assertRaises(asyncio.CancelledError):
                        await run
                    self.assertFalse(attempted.is_set())
                    report.assert_not_awaited()
                    self.assertEqual(ssh.await_count, 1)
                    return
                status = await run
            self.assertEqual((status, ssh.await_count), (0, 2) if refused else (-15 if signalled else 1, 1))
            if signalled:
                self.assertFalse(attempted.is_set())
            if refused or signalled:
                report.assert_not_awaited()
            else:
                report.assert_awaited_once_with("[Copy failed] could not start copy broker")

        for case in ("refused", "interrupted-refusal", "cancelled-in-ssh", "signalled-after-refusal",
                     "kept", "cli-copy", "admitted", "runner", "runner-ack-reset"):
            with self.subTest(case=case):
                asyncio.run(exercise(case))

    def test_orderly_ssh_exit_keeps_its_own_terminal_settings(self):
        stdin = SimpleNamespace(isatty=lambda: True, fileno=lambda: 1)
        with (patch("sys.stdin", stdin), patch.object(cli.termios, "tcgetattr", return_value=[0] * 7),
              patch.object(cli.termios, "tcsetattr") as restore):
            with cli.terminal_settings(True, restore_if=lambda: False):
                pass
        restore.assert_not_called()

    def test_background_cleanup_does_not_change_foreground_terminal(self):
        stdin = SimpleNamespace(isatty=lambda: True, fileno=lambda: 1)
        with (patch("sys.stdin", stdin), patch.object(cli.termios, "tcgetattr", return_value=[0] * 7),
              patch.object(cli.os, "tcgetpgrp", return_value=2),
              patch.object(cli.os, "getpgrp", return_value=1),
              patch.object(cli.termios, "tcsetattr") as restore):
            with cli.terminal_settings(True):
                pass
        restore.assert_not_called()

    def test_disconnect_releases_vm_before_waiting_for_a_stalled_local_archive(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = Path(tmp) / "sessions.json"
            started, stop_called, unblock = Event(), Event(), Event()
            stop_before_unblock = []

            def allocate(*args):
                store.write_text(json.dumps({"test": {"endpoint": "own-vm", "_release_grant": "a" * 64}}))
                return "test", 0

            def archive(*args, **kwargs):
                started.set()
                unblock.wait(5)

            open_process = cli.open_process

            async def copy_transport(*args, **stdio):
                return await open_process("/bin/cat", **stdio)

            async def lose_connection(*args, **kwargs):
                self.assertTrue(await asyncio.to_thread(started.wait, 2))
                return 255, b"Control master terminated unexpectedly", False

            def stop_vm(*_):
                stop_called.set()
                return 0

            def unblock_after_stop():
                stop_before_unblock.append(stop_called.wait(2))
                unblock.set()

            probe = Thread(target=unblock_after_stop)
            probe.start()
            try:
                config = {"setup": {}, "workdir": "/content", "entrypoint": [], "mounts": {}}
                args = SimpleNamespace(debug=False, timings=False, attempts=2, forward_agent=False)
                with (connected_ssh(),
                      patch.object(cli, "allocate", side_effect=allocate),
                      patch.object(cli, "send_archive", side_effect=archive),
                      patch.object(cli, "open_process", copy_transport),
                      patch.object(cli, "call_command_ssh", side_effect=lose_connection),
                      patch("oncolab.vm.stop_vm", side_effect=stop_vm),
                      patch("sys.stderr", new_callable=io.StringIO) as stderr):
                    status = cli.execute(args, ["true"], config, None, None, [(Path("/fixture"), "/content/file")],
                                         {}, False, False, store)
                self.assertEqual(status, 255)
                self.assertIn("[SSH connection failed]", stderr.getvalue())
            finally:
                unblock.set()
                probe.join()
            self.assertEqual(stop_before_unblock, [True])

    def test_entrypoint_inherits_env_and_keeps_exact_argv(self):
        with tempfile.TemporaryDirectory() as tmp:
            toml = Path(tmp) / "config.toml"
            toml.write_text("""entrypoint = ["sh", "-c", 'export VALUE="hello world"; exec "$@"', "oncolab"]\n""")
            config, _, _ = plan(toml)
        payload = ["sh", "-c", 'printf "%s\\n%s\\n" "$VALUE" "$1"', "payload", 'a b $c']
        result = subprocess.run([*config["entrypoint"], *payload], capture_output=True)
        self.assertEqual((result.returncode, result.stdout), (0, b"hello world\na b $c\n"))

    def test_internal_exception_is_quiet_unless_debugging(self):
        for debug in (False, True):
            argv = ["oncolab", *(["--debug"] if debug else []), "--", "true", "--debug"]
            with (patch("sys.argv", argv), patch.object(cli, "plan", side_effect=RuntimeError("secret")),
                  patch("sys.stderr", new_callable=io.StringIO) as stderr):
                self.assertEqual(cli.main(), 1)
                self.assertIn("Unexpected internal error", stderr.getvalue())
                self.assertNotIn("secret", stderr.getvalue())
                self.assertEqual("RuntimeError" in stderr.getvalue(), debug)
