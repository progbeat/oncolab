from types import SimpleNamespace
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
from contextlib import contextmanager
from pathlib import Path
from threading import Event
from unittest.mock import AsyncMock, Mock, patch

from oncolab.progress import progress_async
from oncolab import cli, remote
from oncolab.config import ConfigError, plan

from process_fixture import run_command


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

    def test_selection_includes_guarded_jobs_and_their_dependencies(self):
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
        self.assertEqual(set(config["setup"]), {"tool", "std:rclone", "index"})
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
    def test_early_workdir_failure_scrubs_claimed_configuration(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            stage = root / "secret-stage"
            stage.mkdir(mode=0o700)
            (stage / "request").write_text("private ticket")
            workdir = root / "regular-file"
            workdir.touch()
            plan = {"workdir": str(workdir), "mounts": {"mounts.work": {"target": "/mnt/work"}}}
            argv = ["remote.py", str(stage), "0", json.dumps(plan), "unused"]
            with (patch("sys.argv", argv), patch.dict(os.environ), patch.object(remote, "start_payload") as payload,
                  patch("sys.stderr", new_callable=io.StringIO)):
                self.assertEqual(remote.main(), 1)
            payload.assert_not_called()
            self.assertFalse(stage.exists())


    def test_occupied_mount_target_names_the_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            mount = {"target": tmp, "source": "remote:", "read_only": True}
            Path(tmp, "existing").touch()
            plan = {"mounts": {}, "setup": {}}
            async def prepare(*args, **kwargs):
                await remote.DriveMounts(tmp).attach(mount)
            with (patch("sys.argv", ["remote.py", tmp, "0", json.dumps(plan), "true"]),
                  patch.dict(os.environ), patch.object(remote, "enter_workdir"),
                  patch.object(remote.Lifecycle, "prepare", prepare), patch("sys.stderr", new_callable=io.StringIO) as stderr):
                self.assertEqual(remote.main(), 1)
            self.assertIn(f"Mount target must be an empty directory without symlinks: {tmp}", stderr.getvalue())

    def test_missing_staged_environment_never_starts_a_command(self):
        with tempfile.TemporaryDirectory() as tmp:
            job = Path(tmp) / "job"
            job.mkdir(mode=0o700)
            plan = {"setup": {}, "mounts": {}, "jobdir": str(job), "has_env": True}
            argv = ["remote.py", str(Path(tmp) / "drive"), "0", json.dumps(plan), "unused"]
            with (patch("sys.argv", argv), patch.dict(os.environ),
                  patch.object(remote, "enter_workdir") as enter,
                  patch.object(remote, "start_payload") as payload,
                  patch("sys.stderr", new_callable=io.StringIO) as stderr):
                self.assertEqual(remote.main(), 1)
                self.assertIn("Staged environment is missing", stderr.getvalue())
            enter.assert_not_called()
            payload.assert_not_called()

    def test_bad_command_env_after_setup_skips_payload_and_teardown(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            job = root / "job"
            job.mkdir(mode=0o700)
            (job / "env.json").write_text(json.dumps([{}, {}, {"VALUE": "${OC_TEST_MISSING}"}]))
            def mark(name):
                return ["/usr/bin/touch", str(root / name)]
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
                self.assertFalse((root / "teardown").exists())
                self.assertFalse((root / "payload").exists())
                self.assertIn("[Command could not start] [launch.env].VALUE", diagnostics)

    def test_each_command_exit_runs_teardown_and_preserves_status(self):
        plan = {"entrypoint": [], "mounts": {}, "setup": {}, "workdir": "/"}
        for status in (0, 7, 130):
            with (self.subTest(status=status), patch.dict(os.environ), patch.object(remote, "enter_workdir"),
                  patch.object(remote.Lifecycle, "cleanup", return_value=True) as cleanup,
                  patch("sys.argv", ["runner", "/unused", "0", json.dumps(plan), "sh", "-c", f"exit {status}"])):
                self.assertEqual(remote.main(), status)
                cleanup.assert_awaited_once()

    def test_failed_teardown_continues_other_hooks_and_preserves_command_status(self):
        for status in (0, 7):
            with self.subTest(status=status), tempfile.TemporaryDirectory() as tmp:
                saved = Path(tmp) / "saved"
                plan = {"entrypoint": [], "mounts": {}, "setup": {
                    "save": {"description": "Save", "needs": [], "argv": ["true"], "teardown": ["touch", str(saved)]},
                    "broken": {"description": "Broken", "needs": [], "argv": ["true"], "teardown": ["false"]}}}
                with (patch.dict(os.environ), patch.object(remote, "enter_workdir"),
                      patch("sys.argv", ["remote", "/unused", "0", json.dumps(plan), "sh", "-c", f"exit {status}"]),
                      tempfile.TemporaryFile(mode="w+") as stderr, patch("sys.stderr", stderr)):
                    self.assertEqual(remote.main(), status)
                    stderr.seek(0)
                    self.assertIn("[Cleanup incomplete] Teardown of Broken failed", stderr.read())
                    self.assertTrue(saved.is_file())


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
            drive.start = AsyncMock(return_value=None)
            config_started = asyncio.Event()
            independent = {label: asyncio.Event() for label in ("Preparing FUSE…", "Preparing rclone…", "Git")}
            async def receive(_):
                config_started.set()
                await asyncio.gather(*(job.wait() for job in independent.values()))
                drive.start.assert_not_awaited()
                drive.config.touch()
            drive.receive_config = receive
            drive.socket.touch()
            mounts = {f"mounts.{name}": {"target": str(Path(tmp).resolve() / name), "source": "demo:"+name,
                                         "read_only": read_only} for name, read_only in (("work", False), ("ref", True))}
            async def run(label, cmd):
                if label in independent:
                    independent[label].set()
                    await config_started.wait()
                return await cmd()
            lifecycle = remote.Lifecycle()
            lifecycle.run_step = AsyncMock(return_value=None)
            lifecycle.environment = {"HOME": "/profile/home", "PATH": "/profile/bin", "MODE": "shared",
                                     "RCLONE_RC_BASEURL": "/alt", "RCLONE_LOOPBACK": "true",
                                     "RCLONE_URL": "https://example.invalid/", "RCLONE_DRIVE_SCOPE": "drive.readonly"}
            expected = {"HOME": "/profile/home", "PATH": "/profile/home/.local/bin:/profile/bin:/usr/bin:/bin",
                        "MODE": "shared", "RCLONE_DRIVE_SCOPE": "drive.readonly"}
            with (patch.dict(os.environ, {"PATH": "/usr/bin:/bin"}),
                  patch.object(remote, "command_result", new_callable=AsyncMock) as install):
                install.return_value = subprocess.CompletedProcess([], 0)
                plan = {"mounts": mounts, "setup": {"git": {"description": "Git", "needs": [], "argv": ["git"]}}}
                plan.update(archive="fixture", copy_supplies_workdir=True)
                events = []
                run.setup_event = lambda *event: events.append(event)
                with (patch.object(remote, "enter_workdir"),
                      patch.object(remote, "receive_files", return_value=subprocess.CompletedProcess([], 0))):
                    status = await asyncio.wait_for(remote.setup_all(run, plan, drive, lifecycle), 2)
                self.assertIn(("setup-job", "drive-config", "Receiving Drive config…", ()), events)
            self.assertEqual(status, 0)
            self.assertCountEqual([call.args[0][-1] for call in install.await_args_list],
                                  [remote.FUSE, remote.RCLONE])
            for call in install.await_args_list:
                self.assertEqual(call.args[1], drive.environment)
            self.assertEqual(drive.environment, expected)
            self.assertEqual(lifecycle.environment["PATH"], "/profile/bin")
            self.assertEqual(lifecycle.environment["RCLONE_RC_BASEURL"], "/alt")
            sent = {call.kwargs["fs"]: call.kwargs["vfsOpt"]["ReadOnly"] for call in drive.rc.await_args_list if call.args == ("mount/mount",)}
            self.assertEqual(sent, {"demo:work": False, "demo:ref": True})
            self.assertEqual(drive.rc.await_args.args, ("config/setpath",))
            self.assertFalse(drive.socket.exists())
            self.assertFalse(drive.config.exists())

    async def test_drive_failure_retains_timing_and_removes_private_config(self):
        for failing in ("mount", "config/setpath"):
            with self.subTest(failing=failing), tempfile.TemporaryDirectory() as tmp:
                drive = remote.DriveMounts(tmp)
                drive.receive_config = AsyncMock(return_value=None)
                drive.config.touch()
                drive.start = AsyncMock(return_value=None)
                drive.attach = AsyncMock(return_value=None)
                drive.rc = AsyncMock(return_value=None)
                drive.socket.touch()
                action = drive.attach if failing == "mount" else drive.rc
                action.side_effect = RuntimeError("injected failure")
                plan = {"setup": {}, "mounts": {"mounts.work": {"target": "/work", "source": "demo:"}}}
                with (patch.object(remote, "command_result", return_value=subprocess.CompletedProcess([], 0)),
                      patch("sys.stderr", new_callable=io.StringIO) as stderr,
                      self.assertRaisesRegex(RuntimeError, "injected failure")):
                    await cli.progress_async(lambda run: remote.Lifecycle().prepare(run, plan, drive),
                                             False, False, setup=True, timings=True)
                self.assertFalse(drive.config.exists())
                failed = "Mounting work…" if failing == "mount" else "Removing temporary Drive config…"
                self.assertRegex(stderr.getvalue(), rf"✗ {failed} +\d+\.\ds")
    async def test_rclone_daemon_and_client_use_profile_environment(self):
        with tempfile.TemporaryDirectory() as tmp:
            drive = remote.DriveMounts(tmp)
            drive.environment = {"PATH": "/profile/bin:/usr/bin", "MODE": "shared"}
            with (patch.object(remote, "start_group", new_callable=AsyncMock) as daemon, patch.object(Path, "is_socket", return_value=True),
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

    async def test_first_setup_failure_keeps_its_exit_code_and_output(self):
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
        self.assertEqual(await remote.setup_all(run, {"setup": setup}, None, lifecycle), 7)
        self.assertEqual(output[:2], [b"job stdout", b"job stderr"])
        self.assertIn("failed (exit 7).", output[2])


class ConditionalSetup(unittest.IsolatedAsyncioTestCase):
    async def test_guard_observes_dependency_and_belongs_to_its_step(self):
        with tempfile.TemporaryDirectory() as tmp:
            ready = str(Path(tmp) / "installed")
            setup = {
                "install": {"description": "Install", "needs": [], "argv": ["touch", ready]},
                "use": {"description": "Use", "needs": ["install"], "skip_if": ["test", "-f", ready],
                        "argv": ["false"], "teardown": ["false"]},
            }
            lifecycle = remote.Lifecycle()
            with patch("sys.stderr", new_callable=io.StringIO) as stderr:
                status = await progress_async(lambda run: lifecycle.prepare(run, {"setup": setup}, None), False, False, setup=True, timings=True)
            self.assertEqual(status, 0, stderr.getvalue())
            self.assertTrue(Path(ready).exists())
            self.assertNotIn("setup:use", lifecycle.began)
            self.assertRegex(stderr.getvalue(), r"✓ Install .*\n  ✓ Use ")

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
                task = asyncio.create_task(driver.attach(mount))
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

        drive = Mock(receive_config=AsyncMock(return_value=None), start=AsyncMock(return_value=None), attach=AsyncMock(side_effect=attach))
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
        drive.attach.assert_awaited_once_with(config["mounts"]["mounts.work"])
        self.assertEqual(lifecycle.environment["OUTPUT"], "/mnt/work")

    async def test_explicit_mount_dedup_checks_guard_after_needs_before_attach(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            attached, ready, saved = (root / key for key in ("attached", "ready", "saved"))
            async def attach(mount):
                self.assertTrue(ready.exists())
                attached.touch()
            drive = Mock(receive_config=AsyncMock(return_value=None), start=AsyncMock(return_value=None),
                         attach=AsyncMock(side_effect=attach), detach=AsyncMock(return_value=True))
            drive.socket.exists.return_value = False
            lifecycle = remote.Lifecycle()
            prep = {"description": "prepare", "needs": [], "argv": ["touch", str(ready)]}
            work = {"description": "work", "needs": ["prepare"], "skip_if": ["test", "-e", str(attached)],
                    "mount": "mounts.work", "teardown": ["touch", str(saved)]}
            plan = {"setup": {"prepare": prep, "work": work}, "explicit_mounts": ["mounts.work"],
                    "mounts": {"mounts.work": {"source": "fixture:", "target": str(root / "mnt")}}}
            async def run(label, action):
                if label not in ("Preparing FUSE…", "Preparing rclone…"):
                    return await action()
            self.assertEqual(await remote.setup_all(run, plan, drive, lifecycle), 0)
            self.assertTrue(await lifecycle.cleanup(drive))
            drive.attach.assert_awaited_once()
            self.assertTrue(saved.exists())

    async def test_bad_probe_does_not_run_setup(self):
        for check, diagnostic, copied_workdir in (
            ([sys.executable, "-c", "raise SystemExit(2)"], "exit 2", True),
            (["/oncolab-fixture-missing-binary"], "could not start", False),
        ):
            setup = {"tool": {"description": "tool", "needs": [], "skip_if": check}}
            config = {"setup": setup}
            if copied_workdir:
                config.update(archive=["files", [], []], copy_supplies_workdir=True)
            lifecycle = remote.Lifecycle()
            with (self.subTest(check=check), patch("sys.stderr", new_callable=io.StringIO) as stderr,
                  patch.object(remote, "receive_files", return_value=subprocess.CompletedProcess([], 0)),
                  patch.object(remote, "enter_workdir"), patch.object(lifecycle, "run_step") as launch):
                status = await progress_async(
                    lambda run: lifecycle.prepare(run, config, None),
                    False, False, setup=True, timings=True)
                self.assertEqual(status, 1)
                self.assertRegex(stderr.getvalue(), r"\[Setup failed\] setup\.tool\.skip_if.*" + diagnostic)
                self.assertEqual("✓ Copying files…" in stderr.getvalue(), copied_workdir)
                self.assertRegex(stderr.getvalue(), r"✗ tool +\d+\.\ds")
                launch.assert_not_called()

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
                await asyncio.wait_for(remote.setup_all(AsyncMock(), {"setup": setup}, None), 1)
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
                drive = Mock(receive_config=AsyncMock(return_value=None), start=AsyncMock(return_value=None), attach=AsyncMock(return_value=None))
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


class CLI(unittest.IsolatedAsyncioTestCase):
    async def test_managed_install_failure_hides_raw_traceback(self):

        fault = b'Traceback (most recent call last):\n  File "/fixture/install.py", line 9, in build\nRuntimeError: private fixture'
        for debug in (False, True):
            drive = Mock(receive_config=AsyncMock(return_value=None))
            drive.socket.exists.return_value = False
            with (patch.object(remote, "command_result", new=AsyncMock(return_value=subprocess.CompletedProcess(
                       [], 23, b"", fault))), patch("sys.stderr", new_callable=io.StringIO) as stderr):
                status = await progress_async(lambda run: remote.setup_all(run, {"setup": {}, "mounts": {"mounts.test": {"target": "/mnt/test"}}, "debug": debug}, drive),
                                  False, False)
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
                                         ["env.json"])
                        operations.append([f"{directory}/{file}" for directory, files in staged.items()
                                           for file in files])
                    elif "-M" in argv:
                        pass  # Authentication precedes private staging.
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
                                             None, None,
                                             ["true"], False, False, False, Event()))
                self.assertEqual(result, 255)
                self.assertEqual(operations[1:], ["recover", "close"])
                self.assertIn("[SSH connection failed]", stderr.getvalue())

    def test_reconnecting_reclaims_staging_from_previous_unconfirmed_attempt(self):
        attempts = []

        def ssh(argv, **kwargs):
            if kwargs.get("input"):
                attempts.append((argv[argv.index("-S") + 1], json.loads(kwargs["input"])))
                if len(attempts) == 1:
                    return subprocess.CompletedProcess(argv, 255, stderr=b"unrecognized SSH failure")
            elif shlex.split(argv[-1])[:2] == ["rm", "-f"]:
                return subprocess.CompletedProcess(argv, 255)
            return subprocess.CompletedProcess(argv, 0)

        config = {"setup": {}, "mounts": {}, "workdir": "/content", "env": {"TEST": "masked"}}
        with (patch("sys.argv", ["oncolab", "--attempts", "0", "--", "true"]),
              patch.dict(os.environ, {"COLAB_CLI_RETRY_BACKOFF": "0"}),
              patch.object(cli, "parse_plan", return_value=(config, None, None)),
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

    def test_whole_default_rclone_config_uses_one_private_request(self):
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
            stage = root / "private"
            ticket = forward = None

            async def connect(argv, data):
                nonlocal ticket, forward
                self.assertIn("-M", argv, "Drive alone must not need a staging SSH session")
                remote_socket, forward = argv[argv.index("-R") + 1].split(":")
                remote_dir = remote_socket.removesuffix("-copies.sock")
                self.assertNotIn("SECRET_FIXTURE", repr(argv))
                self.assertNotIn(raw, data)
                ticket = base64.b64decode(json.loads(data)[remote_dir]["request"])
                data = data.replace(remote_dir.encode(), str(stage).encode())
                return await run_command(["/bin/sh", "-c", argv[-1].replace(remote_dir, str(stage))], input=data)

            async def payload(argv, *_args, **_kwargs):
                self.assertNotIn(ticket.decode(), repr(argv))
                self.assertNotIn(base64.b64encode(raw).decode(), repr(argv))
                plan = json.loads(shlex.split(argv[-1])[-2])
                plan["copy_socket"] = forward
                self.assertEqual(stage.stat().st_mode & 0o777, 0o700)
                self.assertEqual((stage / "request").stat().st_mode & 0o777, 0o600)
                drive = remote.DriveMounts(stage)
                await drive.receive_config(plan)
                self.assertEqual(drive.config.read_bytes(), raw)
                self.assertEqual(drive.config.stat().st_mode & 0o777, 0o600)
                self.assertFalse((stage / "request").exists())
                reader, writer = await asyncio.open_unix_connection(forward)
                writer.write(ticket + b"\n")
                self.assertEqual(await reader.read(), b"")
                writer.close()
                await writer.wait_closed()
                return 0

            with (patch("sys.argv", args), patch.object(cli, "allocate", return_value=("test-session", 0)),
                  patch.dict(os.environ, {"HOME": tmp, "XDG_CONFIG_HOME": tmp, "PATH": os.environ["PATH"]}, clear=True),
                  patch("oncolab.config.which", return_value=None),
                  patch.object(cli, "ssh_options", return_value=(["colab"], [], None)),
                  patch.object(cli, "bootstrap_ssh", side_effect=connect), patch.object(cli, "ssh_cleanup", return_value=0),
                  patch.object(cli, "call_with_upload", side_effect=payload), patch("sys.stderr", new_callable=io.StringIO) as stderr):
                self.assertEqual(cli.main(), 0, stderr.getvalue())
            self.assertNotIn("SECRET_FIXTURE", stderr.getvalue())

    def test_ssh_failure_reports_the_observed_status_without_replaying_proxy_output(self):
        for status, diagnostic, reason in (
            (255, b"[colab] WebSocket upgrade rejected (HTTP 503): private token\nConnection closed by remote host",
             "Colab SSH bridge returned HTTP 503."),
            (255, b"unknown upstream diagnostic with a private token", "OpenSSH exited with status 255."),
            (-15, b"", "OpenSSH terminated by signal 15."),
        ):
            with self.subTest(status=status):
                failure = cli.SSHBootstrapError(status, diagnostic)
                self.assertEqual(failure.reason, reason)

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

    def test_local_launcher_stops_only_on_ssh_failure_and_preserves_status(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = Path(tmp) / "sessions.json"
            store.write_text(json.dumps({"vm": {"endpoint": "own-vm"}}))
            args = SimpleNamespace(debug=False, timings=False, attempts=2, forward_agent=False)
            config = {"env": {"NAME": "value"}, "setup": {}, "workdir": "/content", "entrypoint": [], "mounts": {}}
            for status in (0, 2, 125, 255):
                events = []
                def cleanup(argv, **kwargs):
                    events.append("close master" if "-O" in argv else "remove staged files")
                    return 0
                def stop_vm(*_):
                    events.append("stop VM")
                    return 0
                with (self.subTest(status=status), connected_ssh(cleanup=cleanup), patch.object(cli, "allocate", return_value=("vm", 0)),
                      patch.object(cli, "call_with_upload", return_value=status) as launch,
                      patch("oncolab.vm.stop_vm", side_effect=stop_vm) as stop):
                    self.assertEqual(cli.execute(args, ["true"], config, None, None, (), {}, False, False, store), status)
                    launch.assert_awaited_once()
                    if status == 255:
                        stop.assert_awaited_once_with("own-vm")
                        self.assertEqual(events[0], "stop VM")
                    else:
                        stop.assert_not_awaited()
                        self.assertEqual(events, ["close master"])

    async def test_copy_failure_racing_with_ssh_exit_keeps_remote_shutdown_handoff(self):
        with tempfile.TemporaryDirectory() as tmp:
            vm = cli.VMSession(Path(tmp) / "store", False)
            vm.endpoint = "fixture-vm"
            ssh = await asyncio.create_subprocess_exec("sh", "-c", "read -r line; exit 7", stdin=asyncio.subprocess.PIPE)
            wait_for_exit = ssh.wait

            async def finished_ssh(argv, transfer, **kwargs):
                async def wait():
                    transfer.set_result("input disappeared")
                    try:
                        await wait_for_exit()
                    finally:
                        # SSH exits while the launcher releases its wait task.
                        ssh.stdin.close()
                        await wait_for_exit()

                with patch.object(ssh, "wait", wait):
                    return await cli.wait_with_upload(ssh, transfer, **kwargs)

            with (connected_ssh(), patch.object(cli, "call_with_upload", side_effect=finished_ssh),
                  patch("sys.stderr", new_callable=io.StringIO) as stderr,
                  patch("oncolab.vm.stop_vm", return_value=0) as stop):
                status = await cli.run_session("vm", {"setup": {}, "mounts": {}, "workdir": "/"},
                                               None, None, ["true"], False, False, False, Event(),
                                               copies=[(Path(tmp) / "input", "/data")], vm=vm)
                await vm.finish()
            self.assertEqual(status, 7)
            self.assertIn("[Copy failed] input disappeared", stderr.getvalue())
            stop.assert_not_awaited()

    def test_disconnect_stops_original_vm_without_replaying_command(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = Path(tmp) / "sessions.json"
            def allocate(*args):
                store.write_text('{"name": {"endpoint": "original-vm"}}')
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
            stop.assert_awaited_once_with("original-vm")

    def test_local_volume_startup_overlaps_allocation_and_remains_interruptible(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = Path(tmp) / "config.toml"
            config.touch()
            argv = ["oncolab", "--config", str(config), "-v", f"{tmp}:/content/export", "--", "true"]

            allocating = asyncio.Event()

            async def wait_for_vm(*args):
                allocating.set()
                await asyncio.Future()

            async def start_export(*args):
                await allocating.wait()
                signal.raise_signal(signal.SIGINT)
                await asyncio.Future()

            with (patch("sys.argv", argv), patch("oncolab.volumes.LocalVolumes") as volumes,
                  patch.object(cli, "allocate", side_effect=wait_for_vm) as allocate,
                  patch("sys.stderr", new_callable=io.StringIO) as stderr):
                def start(jobs, _dispatched):
                    volumes.return_value.ports = {"data": jobs.create_task(start_export())}
                volumes.return_value.start.side_effect = start
                self.assertEqual(cli.main(), 130)
            allocate.assert_awaited_once()
            self.assertIn("[cancelled]", stderr.getvalue())
            self.assertNotIn("exporter readiness expired", stderr.getvalue())

    async def test_failed_export_before_dispatch_reports_only_its_cause(self):
        from types import SimpleNamespace
        args = SimpleNamespace(debug=False, timings=True, attempts=1, forward_agent=False)
        for phase in ("allocation", "ssh"):
            entered = asyncio.Event()
            async def wait(*_args, **_kw):
                entered.set()
                await asyncio.Future()
            async def allocate(*_):
                if phase == "allocation":
                    await wait()
                return 0
            async def fail(*_args, **_kw):
                await entered.wait()
                raise OSError("export unavailable")
            with (self.subTest(phase=phase), tempfile.TemporaryDirectory() as tmp,
                  patch.object(cli, "run_allocator", allocate), patch.object(cli, "bootstrap_ssh", wait),
                  patch.object(cli, "ssh_cleanup", return_value=0), patch("shutil.which", return_value="rclone"),
                  patch.object(asyncio, "create_subprocess_exec", fail), patch("sys.stderr", new_callable=io.StringIO) as stderr):
                setup = {name: {"needs": [], "description": name} for name in ("one", "two")}
                status = await cli.execute_async(args, ["true"], {"setup": setup},
                    None, None, (), {}, False, False, Path(tmp) / "store",
                    volumes={name: {"source": tmp, "target": "/mnt/" + name, "read_only": True}
                             for name in ("one", "two")})
            self.assertEqual(status, 1)
            self.assertEqual(stderr.getvalue().splitlines()[-1], "[Local volume setup failed] export unavailable")
            self.assertNotIn("[cancelled]", stderr.getvalue())
            failures = [line.strip() for line in stderr.getvalue().splitlines() if "✗" in line]
            self.assertEqual(len(failures), 2)
            for name, row in zip(("one", "two"), sorted(failures)):
                self.assertRegex(row, rf"^✗ Starting local NFS export {name}…\s+\d+\.\d+s$")

    def test_ssh_timing_stops_at_authentication_before_later_mux_failure(self):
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
        self.assertRegex(diagnostic.await_args.args[0].decode(), r"✓ Connecting via SSH… +2\.0s")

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

    async def test_entrypoint_inherits_env_and_keeps_exact_argv(self):
        with tempfile.TemporaryDirectory() as tmp:
            toml = Path(tmp) / "config.toml"
            toml.write_text("""entrypoint = ["sh", "-c", 'export VALUE="hello world"; exec "$@"', "oncolab"]\n""")
            config, _, _ = plan(toml)
        payload = ["sh", "-c", 'printf "%s\\n%s\\n" "$VALUE" "$1"', "payload", 'a b $c']
        result = await run_command([*config["entrypoint"], *payload])
        self.assertEqual((result.returncode, result.stdout), (0, b"hello world\na b $c\n"))

    def test_internal_exception_is_quiet_unless_debugging(self):
        for debug in (False, True):
            argv = ["oncolab", *(["--debug"] if debug else []), "--", "true", "--debug"]
            with (patch("sys.argv", argv), patch.object(cli, "parse_plan", side_effect=RuntimeError("secret")),
                  patch("sys.stderr", new_callable=io.StringIO) as stderr):
                self.assertEqual(cli.main(), 1)
                self.assertIn("Unexpected internal error", stderr.getvalue())
                self.assertNotIn("secret", stderr.getvalue())
                self.assertEqual("RuntimeError" in stderr.getvalue(), debug)
