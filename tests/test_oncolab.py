from contextlib import ExitStack, nullcontext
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
from pathlib import Path
from types import SimpleNamespace
from threading import Event
from unittest.mock import AsyncMock, MagicMock, Mock, patch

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
    def test_unassign_does_not_import_from_the_project(self):
        with patch.object(remote.sp, "Popen") as launch:
            remote.unassign()
        argv, options = launch.call_args
        self.assertEqual(options["cwd"], "/")
        self.assertEqual(argv[0][1:3], ["-P", "-c"])

    def test_setup_interrupt_releases_without_teardown(self):
        plan = {"mounts": {}, "entrypoint": []}
        for during_check in (False, True):
            with (self.subTest(during_check=during_check),
                  patch("sys.argv", ["remote.py", "/unused", "0", json.dumps(plan), "true"]),
                  patch.dict(os.environ), patch.object(remote, "enter_workdir"),
                  patch.object(remote, "progress", create=True) as setup,
                  patch.object(remote.Lifecycle, "check_services") as check,
                  patch.object(remote.sp, "Popen") as launch,
                  patch.object(remote.Lifecycle, "cleanup") as teardown,
                  patch.object(remote, "unassign") as release):
                setup.return_value = 0
                target = check if during_check else setup
                target.side_effect = lambda *args, **kwargs: signal.raise_signal(signal.SIGINT) or 0
                self.assertEqual(remote.main(), 130)
                launch.assert_not_called()
                teardown.assert_not_called()
                release.assert_called_once_with()

    def test_serial_teardown_is_interruptible_before_any_command_starts(self):
        plan = {"mounts": {}, "entrypoint": []}

        def interrupted_teardown(*_):
            signal.raise_signal(signal.SIGINT)
            self.fail("serial teardown continued after Ctrl+C")

        for failed_exec in (False, True):
            with (self.subTest(failed_exec=failed_exec),
                  patch("sys.argv", ["remote.py", "/unused", "0", json.dumps(plan), "true"]),
                  patch.dict(os.environ), patch.object(remote, "enter_workdir"),
                  patch.object(remote, "progress", return_value=int(not failed_exec)),
                  patch.object(remote.sp, "Popen", side_effect=FileNotFoundError(2, "not found")) as spawn,
                  patch.object(remote, "unassign") as release,
                  patch.object(remote.Lifecycle, "cleanup", side_effect=interrupted_teardown)):
                self.assertEqual(remote.main(), 130)
                self.assertEqual(spawn.call_count, int(failed_exec))
                release.assert_called_once_with()

    def test_setup_failure_teardown_interrupt_keeps_one_release_owner(self):
        for phase in ("setup output", "command offer", "teardown", "diagnostics"):
            with self.subTest(phase=phase), tempfile.TemporaryDirectory() as tmp:
                plan = {"mounts": {}, "entrypoint": [], "pipeline_role": "setup",
                        "pipeline_dirs": {}, "pipeline_control": str(Path(tmp) / "gate" / "control.sock")}
                with (patch("sys.argv", ["remote.py", "/unused", "0", json.dumps(plan), "true"]),
                      patch("sys.stdout", Mock(isatty=Mock(return_value=False))),
                      patch.dict(os.environ), patch.object(remote, "enter_workdir"),
                      patch.object(remote, "progress", return_value=(int(phase != "command offer"), {}, {}, {})),
                      patch.object(remote, "SetupGate") as gate,
                      patch.object(remote, "send_setup_output") as output,
                      patch.object(remote, "unassign") as release,
                      patch.object(remote.Lifecycle, "cleanup", return_value=False) as cleanup):
                    gate.return_value.command_admitted = False
                    stop = Event()
                    stop_before_output = []
                    release.side_effect = stop.set
                    def interrupt(*_):
                        signal.raise_signal(signal.SIGINT)

                    if phase == "setup output":
                        def send_output(*_):
                            interrupt()
                            stop_before_output.append(stop.wait(1))
                        output.side_effect = send_output
                    elif phase == "command offer":
                        def send(kind, *_):
                            if kind == "run":
                                interrupt()
                                stop_before_output.append(stop.wait(1))
                        gate.return_value.send.side_effect = send
                        gate.return_value.receive_status.side_effect = lambda interrupted, **_: 128 + interrupted()
                    elif phase == "teardown":
                        cleanup.side_effect = interrupt
                        # Do not wait for the peer's acknowledgement to stop.
                        gate.return_value.finish_diagnostics.side_effect = lambda *_: self.assertTrue(stop.wait(1))
                    else:
                        gate.return_value.finish_diagnostics.side_effect = interrupt
                    self.assertEqual(remote.main(), 130)
                    if phase != "command offer":
                        gate.return_value.send.assert_any_call("failed")
                    release.assert_called_once_with()
                    if phase in ("setup output", "command offer"):
                        self.assertTrue(stop_before_output[0])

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
                  patch.object(remote, "unassign") as unassign, patch("sys.stderr", new_callable=io.StringIO)):
                self.assertEqual(remote.main(), 1)
            self.assertFalse(stage.exists())
            unassign.assert_called_once_with()


    def test_missing_staged_environment_never_starts_a_command(self):
        with tempfile.TemporaryDirectory() as tmp:
            job = Path(tmp) / "job"
            job.mkdir(mode=0o700)
            plan = {"mounts": {}, "jobdir": str(job), "has_env": True}
            argv = ["remote.py", str(Path(tmp) / "drive"), "0", json.dumps(plan), "unused"]
            with (patch("sys.argv", argv), patch.dict(os.environ),
                  patch.object(remote, "enter_workdir") as enter,
                  patch.object(remote, "progress", create=True) as progress, patch.object(remote, "unassign") as release,
                  patch("sys.stderr", new_callable=io.StringIO) as stderr):
                self.assertEqual(remote.main(), 1)
                self.assertIn("Staged environment is missing", stderr.getvalue())
            enter.assert_not_called()
            progress.assert_not_called()
            release.assert_called_once_with()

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
                  patch.object(remote, "enter_workdir"), patch.object(remote, "unassign")):
                self.assertEqual(remote.main(), 0)

    def test_bad_command_env_runs_single_channel_setup_and_teardown(self):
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
                  patch.object(remote, "unassign") as release,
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
            release.assert_called_once_with()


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
            with (patch.object(remote.sp, "Popen") as daemon, patch.object(Path, "is_socket", return_value=True),
                  patch.object(remote, "command_result", new_callable=AsyncMock) as client):
                client.return_value = subprocess.CompletedProcess([], 0)
                await drive.start()
                await drive.rc("config/setpath", path="/dev/null")
            self.assertIs(daemon.call_args.kwargs["env"], drive.environment)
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

    async def test_unmount_failure_does_not_kill_daemon(self):
        with tempfile.TemporaryDirectory() as tmp:
            drive = remote.DriveMounts(tmp)
            drive.server = Mock()
            drive.attached = [Path("/mnt/a"), Path("/mnt/b")]
            with patch("oncolab.remote.sp.call", side_effect=[1, 0]) as call:
                self.assertFalse(drive.close())
                self.assertEqual(call.call_count, 2)
            drive.server.terminate.assert_not_called()


class ConditionalSetup(unittest.IsolatedAsyncioTestCase):
    async def test_cancelled_hook_does_not_wait_for_detached_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            child_pid = Path(tmp) / "child"
            child = "import os, pathlib, sys, time; pathlib.Path(sys.argv[1]).write_text(str(os.getpid())); time.sleep(30)"
            parent = "import subprocess, sys; subprocess.Popen(sys.argv[1:], start_new_session=True).wait()"
            task = asyncio.create_task(remote.command_result(
                [sys.executable, "-c", parent, sys.executable, "-c", child, str(child_pid)], os.environ,
            ))
            try:
                async with asyncio.timeout(3):
                    while not child_pid.exists() or not child_pid.read_text():
                        await asyncio.sleep(.01)
                task.cancel()
                done, _ = await asyncio.wait({task}, timeout=1)
                self.assertIn(task, done, "cancelled setup waited for a detached child")
                with self.assertRaises(asyncio.CancelledError):
                    await task
            finally:
                if child_pid.exists() and (pid := child_pid.read_text()):
                    try:
                        os.kill(int(pid), signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                if not task.done():
                    await asyncio.gather(task, return_exceptions=True)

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

        async def attach(_):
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
        drive.attach.assert_awaited_once_with(config["mounts"]["mounts.work"])
        self.assertEqual(lifecycle.environment["OUTPUT"], "/mnt/work")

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

    @patch.dict(os.environ, {"ONCOLAB_PARALLEL_SETUP": "0"})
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
                      patch.object(cli.sp, "run", side_effect=run), patch.object(cli.sp, "call", return_value=255),
                      patch("sys.stderr", new_callable=io.StringIO) as stderr):
                    result = cli.run_session("failed-session", {"setup": {}, "env": {"TEST_SECRET": "fixture"}},
                                             b"private", None,
                                             ["true"], False, False, False, cli.Dispatch())
                self.assertEqual(result, 255)
                self.assertEqual(operations[1:], ["recover", "close"])
                self.assertEqual("Could not confirm cleanup" in stderr.getvalue(), bool(cleanup_status))

    @patch.dict(os.environ, {"ONCOLAB_PARALLEL_SETUP": "0"})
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
              patch.object(cli, "confirm_release", return_value=True),
              patch.object(cli, "ssh_options", return_value=(["colab"], [], None)),
              patch.object(cli, "bootstrap_ssh", side_effect=lambda argv, data: ssh(argv, input=data)),
              patch.object(cli.sp, "run", side_effect=ssh),
              patch.object(cli.sp, "call", return_value=0) as run_payload,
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
                  patch.dict(os.environ, {"HOME": tmp, "XDG_CONFIG_HOME": tmp, "ONCOLAB_PARALLEL_SETUP": "0"},
                             clear=True),
                  patch("oncolab.config.which", return_value=None),
                  patch.object(cli, "ssh_options", return_value=(["colab"], [], None)),
                  patch.object(cli, "bootstrap_ssh", side_effect=lambda argv, data: run(argv, input=data)),
                  patch.object(cli.sp, "run", side_effect=run),
                  patch.object(cli.sp, "call", side_effect=lambda argv: run(argv).returncode),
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
                    patch.object(cli, "release"), patch.object(cli, "confirm_release", return_value=True), \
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

    @patch.dict(os.environ, {"ONCOLAB_PARALLEL_SETUP": "0"})
    def test_serial_copy_owns_remote_side_effects_before_command_dispatch(self):
        dispatch = cli.Dispatch()
        config = {"setup": {}, "workdir": "/content", "entrypoint": [], "mounts": {}}

        def submit(*args, **kwargs):
            self.assertIs(dispatch.phase, cli.Phase.SETUP)
            raise KeyboardInterrupt

        with (patch.object(cli, "ssh_options", return_value=(["colab"], [], None)),
              patch.object(cli, "bootstrap_ssh", return_value=subprocess.CompletedProcess([], 0)),
              patch.object(cli, "ThreadPoolExecutor") as pool,
              patch.object(cli.sp, "run", return_value=subprocess.CompletedProcess([], 0)),
              patch.object(cli, "call_command_ssh") as command):
            pool.return_value.__enter__.return_value.submit.side_effect = submit
            with self.assertRaises(KeyboardInterrupt):
                cli.run_session("vm", config, None, None, ["true"], False, False, False, dispatch,
                                copies=[(Path("/fixture"), "/content/fixture")])
        command.assert_not_called()
        self.assertTrue(dispatch.remote)

    def test_only_local_phase_can_stop_and_all_phases_check_the_original_endpoint(self):
        config = {"env": {}, "workdir": "/content", "mounts": {}}
        for phase in cli.Phase:
            with self.subTest(phase=phase):
                store = None
                volumes = SimpleNamespace(dispatched=False)

                def allocate(*args):
                    nonlocal store
                    store = args[3]
                    store.write_text(json.dumps({"test-session": {"endpoint": "original-vm", "_release_grant": "grant"}}))
                    return "test-session", 0

                def session(name, config, ini, hosts, command, forward, terminal, color, dispatch, **kwargs):
                    self.assertEqual(command, ["test", "spaces and $metacharacters"])
                    dispatch.mark(phase)
                    self.assertEqual(dispatch.volumes.dispatched, phase is not cli.Phase.LOCAL)
                    store.unlink()
                    return 255

                with (patch("sys.argv", ["oncolab", "--", "test", "spaces and $metacharacters"]),
                      patch.object(cli, "plan", return_value=(config, None, None)),
                      patch.object(cli, "allocate", side_effect=allocate),
                      patch.object(cli, "run_session", side_effect=session) as run,
                      patch.object(cli, "Dispatch", side_effect=lambda _volumes, cancel, cls=cli.Dispatch: cls(volumes, cancel)),
                      patch.object(cli, "release") as stop,
                      patch.object(cli, "confirm_release", return_value=False) as confirm,
                      patch.object(cli, "write_diagnostic") as diagnose):
                    self.assertEqual(cli.main(), 255)
                self.assertEqual(stop.call_count, int(phase is cli.Phase.LOCAL))
                run.assert_called_once()
                confirm.assert_called_once_with("original-vm", "grant")
                self.assertIn("original-vm", diagnose.call_args.args[0])

    def test_local_stop_does_not_release_owner_staging_frame(self):
        for ready_owner in (False, True):
            with self.subTest(ready_owner=ready_owner):
                read_fd, write_fd = os.pipe()
                dispatch = cli.Dispatch()
                dispatch.owner_arming = dispatch.owner_stop = ready_owner
                dispatch.local_stop_requested = True
                ready = Event()
                ready.set()
                with os.fdopen(read_fd, "rb") as incoming:
                    cli.feed_staging(os.fdopen(write_fd, "wb"), b"plan", b"handoff", ready, ready, dispatch)
                    self.assertEqual(incoming.read(), b"plan")

    def test_local_interrupt_stops_vm_if_only_setup_was_dispatched(self):
        for phase, status, owner in ((cli.Phase.SETUP, 130, False), (cli.Phase.SETUP, 130, True),
                                     (cli.Phase.SETUP, 143, False), (cli.Phase.COMMAND, 130, False)):
            def interrupt(*args, **kwargs):
                args[-1].mark(phase)
                args[-1].owner_stop = owner
                raise KeyboardInterrupt

            with (self.subTest(phase=phase, status=status, owner=owner),
                  patch.object(cli, "allocate", return_value=("vm", 0)),
                  patch.object(cli, "vm_record", return_value=("vm-id", "grant")),
                  patch.object(cli, "retry_ssh", side_effect=interrupt),
                  patch.object(cli, "release_status", return_value=True),
                  patch.object(cli, "release") as release,
                  patch.object(cli, "confirm_release", return_value=True),
                  patch.object(cli, "cancel_footer")):
                self.assertEqual(cli.execute(Mock(), ["true"], {}, None, None, [], {},
                                             False, False, None, lambda: status), status)
                self.assertEqual(release.call_count, int(phase is cli.Phase.SETUP and status == 130 and not owner))

    def test_only_matching_private_owner_notice_confirms_setup_cancel(self):
        for nonce in ("expected", "wrong"):
            with self.subTest(nonce=nonce), tempfile.TemporaryFile() as output:
                output.write(b"1\n" + cli.ssh_pipeline.cancelled_setup_frame(nonce) + b"\n")
                output.seek(0)
                owner = SimpleNamespace(stdout=output)
                self.assertEqual(cli.owner_reports_cancelled_setup(owner, "expected"), nonce == "expected")

    def test_known_setup_cancel_checks_vm_before_taking_over_failed_stop(self):
        for origin in ("owner", "owner transport lost", "gate advisory", "owner with success"):
            for observed in (True, False, None):
                def session(*args, **kwargs):
                    dispatch = args[-1]
                    dispatch.owner_stop = True
                    dispatch.mark(cli.Phase.COMMAND)
                    volumes.gate_handles_cleanup.set()
                    dispatch.setup_stop_confirmed = origin.startswith("owner")
                    return status

                volumes = SimpleNamespace(gate_handles_cleanup=Event())
                status = {"owner with success": 0, "owner transport lost": 255}.get(origin, 130)
                fallback = origin in {"owner", "owner transport lost"}
                with (self.subTest(origin=origin, observed=observed),
                      patch.object(cli, "retry_ssh", side_effect=session),
                      patch.object(cli, "allocate", return_value=("vm", 0)),
                      patch.object(cli, "vm_record", return_value=("vm-id", "grant")),
                      patch.object(cli, "release_status", return_value=observed) as inspect_vm,
                      patch.object(cli, "release") as stop, patch.object(cli, "confirm_release", return_value=True),
                      patch.object(cli, "write_diagnostic"), patch.object(cli, "cancel_footer") as footer):
                    self.assertEqual(cli.execute(Mock(), ["true"], {}, None, None, [], {}, False, False,
                                                 None, lambda: 130, volumes=volumes), 130 if fallback else status)
                    self.assertEqual(inspect_vm.call_count, int(fallback))
                    self.assertEqual(stop.call_count, int(fallback and observed is False))
                    self.assertEqual(footer.call_count, int(origin == "owner transport lost"))

    def test_fresh_signal_proxy_reuses_only_the_original_runtime_grant(self):
        ssh = SimpleNamespace(_build_ws_url=Mock(return_value="fixture-url"),
                              _connect_websocket=Mock(return_value="fixture-socket"),
                              _bridge_proxy_mode=Mock(return_value=17))
        state = SimpleNamespace(SessionState=SimpleNamespace(model_validate=lambda record: SimpleNamespace(**record)))
        with tempfile.TemporaryDirectory() as directory:
            store = Path(directory) / "sessions.json"
            store.write_text(json.dumps({"vm": {"name": "vm", "endpoint": "running", "token": "fixture"}}))
            key = Path(directory) / "key.pub"
            key.write_text("ssh-ed25519 fixture")
            with patch.dict(sys.modules, {"colab_cli.commands.ssh": ssh, "colab_cli.state": state}):
                for endpoint, status in (("other-vm", 1), ("running", 17)):
                    with (self.subTest(endpoint=endpoint),
                          patch.object(sys, "argv", ["proxy", str(store), "vm", endpoint, str(key)]),
                          self.assertRaises(SystemExit) as outcome):
                        exec(cli.FRESH_SIGNAL_PROXY, {})
                    self.assertEqual(outcome.exception.code, status)
            ssh._connect_websocket.assert_called_once_with("fixture-url", "ssh-ed25519 fixture")
            ssh._bridge_proxy_mode.assert_called_once_with("fixture-socket")

    @patch.dict(os.environ, {"SSH_ASKPASS_REQUIRE": "force", "SSH_AUTH_SOCK": "/fixture-agent"})
    def test_fresh_signal_ssh_reaps_the_client_and_proxy_group(self):
        previous = signal.signal(signal.SIGTERM, cli.ignore_termination)
        self.addCleanup(signal.signal, signal.SIGTERM, previous)
        for stage in ("success", "spawn", "result", "kill", "timeout"):
            with (self.subTest(stage=stage),
                  patch.object(cli.sp, "Popen") as spawn, patch.object(os, "killpg") as kill,
                  patch.object(cli, "poll") as poll,
                  patch.object(cli, "monotonic", side_effect=[0, 0, 10])):
                process = spawn.return_value
                process.stdout.readline.return_value = b"0\n"
                poll.return_value.poll.return_value = [(1, cli.POLLIN)]
                if stage == "spawn":
                    def start(*_, **__):
                        signal.raise_signal(signal.SIGTERM)  # Inherited ignored TERM.
                        signal.raise_signal(signal.SIGINT)
                        return process

                    spawn.side_effect = start
                if stage == "result":
                    poll.return_value.poll.side_effect = lambda _: signal.raise_signal(signal.SIGINT) or [(1, cli.POLLIN)]
                if stage == "kill":
                    kill.side_effect = lambda *_: signal.raise_signal(signal.SIGINT)
                if stage == "timeout":
                    poll.return_value.poll.return_value = []
                if stage == "success":
                    self.assertEqual(cli.run_fresh_signal_ssh(["ssh"], 10), 0)
                else:
                    with self.assertRaises(subprocess.TimeoutExpired if stage == "timeout" else KeyboardInterrupt):
                        cli.run_fresh_signal_ssh(["ssh"], 10)
                self.assertTrue(spawn.call_args.kwargs["start_new_session"])
                self.assertEqual(spawn.call_args.kwargs["env"]["SSH_ASKPASS_REQUIRE"], "never")
                self.assertEqual(spawn.call_args.kwargs["env"]["SSH_AUTH_SOCK"], "/fixture-agent")
                kill.assert_called_once_with(process.pid, signal.SIGKILL)
                process.wait.assert_called_once_with()

    def test_local_stop_does_not_wait_for_volume_forwarding(self):
        stopped = Event()
        observed = []

        def forward(*_, **__):
            os.kill(os.getpid(), signal.SIGINT)
            observed.append(stopped.wait(1))
            return {}

        config = {"setup": {}, "workdir": "/content", "entrypoint": [], "mounts": {}}
        volumes = cli.LocalVolumes({}, False)
        with (patch.object(volumes, "setup", side_effect=forward),
              patch.object(cli, "ssh_options", return_value=(["colab"], [], None)),
              patch.object(cli, "bootstrap_ssh", return_value=subprocess.CompletedProcess([], 0)),
              patch.object(cli.sp, "run", return_value=subprocess.CompletedProcess([], 0)),
              patch.object(cli, "allocate", return_value=("vm", 0)),
              patch.object(cli, "release", side_effect=lambda *_, **__: stopped.set()),
              patch.object(cli, "confirm_release", return_value=True),
              patch.object(cli, "cancel_footer")):
            self.assertEqual(cli.execute(Mock(), ["true"], config, None, None, [], {}, False,
                                         False, None, lambda: 130, volumes=volumes), 130)
        self.assertEqual(observed, [True])

    @patch.dict(os.environ, {"ONCOLAB_PARALLEL_SETUP": "1"})
    def test_waits_for_setup_owner_before_closing_transport(self):
        for stage, writable, interrupted, cancel_status, late_mount in (
            ("setup", 0, True, 0, False), ("setup-term", 0, True, 0, False), ("startup-wait", 0, True, 255, False), ("arm-ack-lost", 1, False, 0, False), ("owner-refused", 0, True, 0, False), ("refused", 0, True, 0, False),
            ("refused-recovery", 1, True, 0, False), ("full-mux-hup", 0, True, 255, False), ("refused-copy", 0, True, 255, False), ("refused-copy-error", 0, True, 255, False), ("refused-in-wait", 0, True, 255, False),
            ("checked-interrupt", 0, True, 0, False), ("checked-interrupt-aux-fails", 0, True, 255, False), ("command", 0, True, 0, False), ("command", 2, True, 0, False),
            ("setup-proof-interrupt", 2, True, 0, False), ("setup-proof-255", 2, False, 0, False), ("command", 2, False, 0, False), ("command", 2, True, 255, False),
            ("command", 2, True, 255, True), ("command", 2, True, "interrupt", False),
            ("command", 2, True, "interrupt closing payload", False),
            ("command", 0, True, 255, False), ("pty-cancel", 2, False, 0, False),
            ("early-130", 2, False, 0, False), ("ready-130", 2, False, 0, False),
            ("abandoned-255", 2, False, 0, False), ("late-abandon", 2, False, 0, False),
        ):
            config = {"setup": {}, "workdir": "/content", "entrypoint": [], "mounts": {}}
            owner, client = Mock(poll=Mock(return_value=None)), Mock(poll=Mock(return_value=255))
            volumes = cli.LocalVolumes({}, False) if writable else None
            if volumes:
                volumes.exports = {str(i): SimpleNamespace(volume={"read_only": False}, flushed=False)
                                   for i in range(writable)}
                volumes.tokens = volumes.exports
                if stage == "refused-recovery":
                    volumes.keep_transport = Mock(return_value=False)
                if stage == "ready-130":
                    volumes.gate_handles_cleanup.set()
                if stage in {"pty-cancel", "abandoned-255"}:
                    volumes.abandoned_cleanup.set()
            order = []
            staging_closed = Event()
            if stage == "setup":
                owner.stdin = MagicMock()
                owner.stdin.__exit__.side_effect = lambda *_: staging_closed.set()

            def release(*_, **__):
                if stage == "setup":
                    self.assertFalse(staging_closed.wait(.2))
                order.append("release")

            waits = []
            clock = 100
            finish = clock + max(8, writable * 80)
            refused_copy = stage in {"refused-copy", "refused-copy-error", "refused-in-wait"}
            checked_interrupt = stage in {"checked-interrupt", "checked-interrupt-aux-fails"}
            payload_status = 130 if checked_interrupt or stage in {"pty-cancel", "early-130", "ready-130"} else 255
            if checked_interrupt:
                owner.poll.return_value = 130
                if stage == "checked-interrupt":
                    client.poll.side_effect = [None, 130]
                else:
                    client.poll.return_value = 130
            if stage == "owner-refused":
                owner.poll.return_value = 255
            dispatch = cli.Dispatch(volumes)
            if stage == "setup-term":
                dispatch.cancel_signal = lambda: signal.SIGTERM
            if stage == "full-mux-hup":
                dispatch.cancel_signal = lambda: signal.SIGHUP

            if cancel_status and not refused_copy and not checked_interrupt and stage != "full-mux-hup":
                client.poll.side_effect = lambda: 255 if client.terminate.called else None
                client.terminate.side_effect = lambda: order.append("payload closed")
            if late_mount:
                for export in volumes.exports.values():
                    export.flushed = True

                # An in-flight mount can take the admission lock just
                # before the launcher does, but not after closure.
                def close_admission():
                    if volumes.close_mount_admission.call_count == 1:
                        for export in volumes.exports.values():
                            export.flushed = False

                volumes.close_mount_admission = Mock(side_effect=close_admission)

            def ssh(argv, **kwargs):
                if "-O" in argv:
                    order.append("close")
                    return subprocess.CompletedProcess([], 0)
                if "-S" in argv and argv[argv.index("-S") + 1] == "none":
                    order.append("cancel without mux")
                    self.assertTrue(argv[-1].endswith(f" {int(signal.SIGHUP)}"))
                    proxy_option = next(arg for arg in argv if arg.startswith("ProxyCommand="))
                    proxy_argv = shlex.split(proxy_option.removeprefix("ProxyCommand="))
                    self.assertEqual(proxy_argv, [sys.executable, "-I", "-c", cli.FRESH_SIGNAL_PROXY,
                                                  "/private-session", "vm", "fixture-vm", "/fixture-key.pub"])
                    self.assertFalse(client.terminate.called)
                    return subprocess.CompletedProcess([], 0)
                order.append("cancel")
                if cancel_status == "interrupt":
                    raise KeyboardInterrupt
                return subprocess.CompletedProcess([], 255 if cancel_status == "interrupt closing payload" else cancel_status)

            def upload(*_, channels, **__):
                if channels.cancelled.wait(1):
                    order.append("copy closed")
                if stage == "refused-copy-error":
                    raise OSError("cannot start archive upload")
                return None, False

            def wait_owner(timeout=None):
                nonlocal clock
                if timeout is None:
                    return 143
                waits.append(timeout)
                if stage == "arm-ack-lost":
                    return 255
                if stage == "startup-wait" and len(waits) == 1:
                    raise KeyboardInterrupt
                if stage == "late-abandon" and len(waits) == 1:
                    volumes.abandoned_cleanup.set()
                if finish > clock + timeout:
                    clock += timeout
                    raise subprocess.TimeoutExpired("owner", timeout)
                clock = max(clock, finish)
                if volumes:
                    for export in volumes.exports.values():
                        export.flushed = True
                order.append("flushed")
                return 130 if checked_interrupt else 143

            owner.wait.side_effect = wait_owner
            client.wait.side_effect = ([KeyboardInterrupt, payload_status]
                                       if interrupted and (stage in {"command", "refused-in-wait", "refused-copy-error", "setup-proof-interrupt", "full-mux-hup"} or checked_interrupt) else [payload_status])
            if cancel_status == "interrupt closing payload":
                client.wait.side_effect = [KeyboardInterrupt, KeyboardInterrupt, -signal.SIGKILL]
                client.kill.side_effect = lambda: order.append("payload killed")
            processes = iter((owner, client))

            refusal = b"mux_client_request_session: session request failed: Session open refused by peer"
            def ssh_log(path):
                if stage == "setup-proof-255" and path.name == "payload-ssh.log":
                    return b"Control master terminated unexpectedly"
                return refusal if (stage, path.name) in {
                    ("refused", "payload-ssh.log"), ("refused-copy", "payload-ssh.log"),
                    ("refused-copy-error", "payload-ssh.log"),
                    ("refused-in-wait", "payload-ssh.log"), ("owner-refused", "owner-ssh.log"),
                    ("refused-recovery", "payload-ssh.log"), ("full-mux-hup", "cancel-ssh.log"),
                } else b""
            def setup_marker(process, marker=cli.ssh_pipeline.SETUP_LISTENING):
                if stage in {"setup", "setup-term", "owner-refused"}:
                    raise KeyboardInterrupt
                if stage == "arm-ack-lost":
                    return marker == cli.ssh_pipeline.SETUP_LISTENING
                return stage != "startup-wait"

            with (self.subTest(stage=stage, writable=writable, interrupted=interrupted,
                               cancel_status=cancel_status, late_mount=late_mount),
                  ExitStack() as stack):
                diagnostic = stack.enter_context(patch.object(cli, "write_diagnostic"))
                transport_diagnostic = stack.enter_context(patch.object(cli, "show_ssh_error"))
                for stub in (
                    patch.object(cli, "log_tail", side_effect=ssh_log),
                    patch.object(cli, "sleep", side_effect=KeyboardInterrupt),
                    patch.object(cli.LocalVolumes, "setup", return_value={}),
                    patch.object(cli.LocalVolumes, "keep_transport", return_value=False),
                    patch.object(cli, "monotonic", side_effect=lambda: clock),
                    patch.object(cli, "owner_reports_cancelled_setup",
                                 return_value=stage in {"setup-proof-interrupt", "setup-proof-255"}),
                    patch.object(cli, "ssh_options", return_value=(["colab", "--config", "/private-session",
                                                                      "ssh", "--proxy-mode"], [],
                                                                      Path("/fixture-key.pub") if stage == "full-mux-hup" else None)),
                    patch.object(cli, "vm_record", return_value=("fixture-vm", None)),
                    patch.object(cli, "colab_python", return_value=[sys.executable]),
                    patch.object(cli, "bootstrap_ssh", return_value=subprocess.CompletedProcess([], 0)),
                    patch.object(cli, "wait_setup_marker", side_effect=setup_marker),
                    patch.object(cli.secrets, "token_hex", side_effect=lambda n: "f" * (2 * n)),
                    patch.object(cli, "release", side_effect=release),
                    patch.object(cli, "upload", side_effect=upload),
                    patch.object(cli, "upload_tasks", side_effect=upload),
                    patch.object(cli.sp, "Popen", side_effect=processes),
                    patch.object(cli.sp, "run", side_effect=ssh),
                    patch.object(cli, "run_fresh_signal_ssh", side_effect=lambda argv, timeout: ssh(argv).returncode),
                ):
                    stack.enter_context(stub)

                def mark_timing(ok):
                    self.assertFalse(ok)
                    order.append("timing failed")

                def run():
                    entries = [(Path("/fixture"), "/content/fixture")]
                    groups = {}
                    if stage == "refused-copy-error":
                        config["setup"]["work"] = {"description": "Work"}
                        groups["work"] = [(*entries[0], False)]
                    return cli.run_session("vm", config, None, None, ["true"], False, False, False,
                                           dispatch, copies=entries if refused_copy and not groups else (),
                                           task_copies=groups, volumes=volumes,
                                           ssh_finished=mark_timing if stage in {"arm-ack-lost", "setup"} else None,
                                           store=Path("/private-session") if stage == "full-mux-hup" else None)

                with volumes if volumes else nullcontext():
                    if interrupted:
                        with self.assertRaises(KeyboardInterrupt):
                            run()
                    else:
                        self.assertEqual(run(), payload_status)
                if stage in {"pty-cancel", "ready-130", "abandoned-255", "late-abandon"}:
                    # No long wait after known completion or abandonment.
                    self.assertEqual(waits, [1, 2, 5] if stage == "late-abandon" else [2, 5])
                    self.assertEqual(order, ["close"])
                    continue
                if stage in {"setup-proof-interrupt", "setup-proof-255"}:
                    self.assertTrue(dispatch.setup_stop_confirmed)
                    self.assertEqual(order, ["cancel", "close"] if interrupted else ["close"])
                    self.assertEqual(waits, [5] if interrupted else [2, 5])
                    diagnostic.assert_not_called()
                    transport_diagnostic.assert_not_called()
                    continue
                if stage in {"setup", "arm-ack-lost"}:
                    self.assertEqual(order[:3], ["timing failed", "release", "close"])
                    if volumes:
                        self.assertFalse(volumes.unconfirmed)
                    continue
                if stage in {"setup-term", "startup-wait", "owner-refused"}:
                    self.assertEqual(order[:2], ["release", "close"])
                    continue
                if stage == "refused-recovery":
                    self.assertTrue(dispatch.local_stop_requested)
                    volumes.keep_transport.assert_called_once()
                    self.assertEqual(order, ["release", "close"])
                    continue
                if stage == "full-mux-hup":
                    self.assertEqual(order[:3], ["cancel", "cancel without mux", "flushed"])
                    continue
                if stage == "refused" or refused_copy:
                    self.assertEqual(order[0], "release")
                    self.assertIn("close", order)
                    self.assertNotIn("cancel", order)
                    continue
                if checked_interrupt:
                    self.assertEqual(dispatch.result, 130)
                    self.assertEqual(order[:3], ["cancel", "flushed", "close"])
                    continue
                expected = (["cancel", "close"] if stage == "refused" else ["cancel", "flushed", "close"]
                            if interrupted else ["flushed", "close"])
                if cancel_status and stage != "refused-copy":
                    expected.insert(1, "payload closed")
                if cancel_status == 255:
                    expected.insert(2, "cancel")
                if cancel_status == "interrupt closing payload":
                    expected.insert(2, "payload killed")
                    client.kill.assert_called_once()
                if isinstance(cancel_status, str):
                    expected.remove("flushed")
                    self.assertEqual(waits, [5])
                self.assertEqual(order[:len(expected)], expected)

    @patch.dict(os.environ, {"ONCOLAB_PARALLEL_SETUP": "1"})
    def test_sigterm_closing_ssh_preserves_checked_status(self):
        config = {"setup": {}, "workdir": "/content", "entrypoint": [], "mounts": {}}

        def ssh(argv, **kwargs):
            if "-O" in argv:
                signal.raise_signal(signal.SIGTERM)
            return subprocess.CompletedProcess([], 0)

        for copying in (False, True):
            copies = [(Path("/fixture"), "/content/fixture")] if copying else []
            with (self.subTest(copying=copying), patch("sys.argv", ["oncolab", "--", "true"]),
                  patch.object(cli, "plan", return_value=(config, None, None)),
                  patch.object(cli, "allocate", return_value=("test-session", 0)),
                  patch.object(cli, "prepare_copies", return_value=(copies, {})),
                  patch.object(cli, "ThreadPoolExecutor") as pool,
                  patch.object(cli, "ssh_options", return_value=(["colab"], [], None)),
                  patch.object(cli, "bootstrap_ssh", return_value=subprocess.CompletedProcess([], 0)),
                  patch.object(cli, "wait_setup_marker", return_value=True),
                  patch.object(cli, "call_command_ssh", return_value=(130, b"", False)),
                  patch.object(cli, "confirm_release", return_value=True),
                  patch.object(cli.sp, "Popen", return_value=Mock(wait=Mock(return_value=130))),
                  patch.object(cli.sp, "run", side_effect=ssh)):
                pool.return_value.__enter__.return_value.submit.return_value = Mock(done=Mock(return_value=False))
                self.assertEqual(cli.main(), 130)


    def test_shutdown_signal_uses_cleanup_unless_inherited_as_ignored(self):
        for number in (signal.SIGHUP, signal.SIGTERM):
            def command_line(*args):
                signal.raise_signal(number)
                return 23

            prior_handler = Mock()
            for inherited, status in ((prior_handler, 128 + number), (signal.SIG_IGN, 23)):
                with (self.subTest(number=number, status=status),
                      patch.object(cli, "parse_args", return_value=(None, None, [])),
                      patch.object(cli, "command_line", side_effect=command_line),
                      patch.object(cli, "cancel_footer") as cancelled):
                    previous = signal.signal(number, inherited)
                    try:
                        self.assertEqual(cli.main(), status)
                        self.assertEqual(signal.getsignal(number), inherited)
                    finally:
                        signal.signal(number, previous)
                    self.assertEqual(cancelled.call_count, int(status != 23))
            prior_handler.assert_not_called()

    def test_ignored_term_is_inherited_only_by_foreground_ssh(self):
        child = "import os, signal; os.kill(os.getpid(), signal.SIGTERM); raise SystemExit(23)"
        for phase, status in (("bootstrap", 23), ("-t", 23), ("-T", -signal.SIGTERM)):
            def command_line(*args):
                argv = [sys.executable, "-c", child, phase]
                if phase == "bootstrap":
                    return asyncio.run(cli.bootstrap_ssh(argv, b"")).returncode
                return cli.call_with_upload(argv, None, cancel=Mock())

            with (self.subTest(phase=phase), patch.object(cli, "parse_args", return_value=(None, None, [])),
                  patch.object(cli, "command_line", side_effect=command_line)):
                previous = signal.signal(signal.SIGTERM, signal.SIG_IGN)
                try:
                    self.assertEqual(cli.main(), status)
                    self.assertEqual(signal.getsignal(signal.SIGTERM), signal.SIG_IGN)
                finally:
                    signal.signal(signal.SIGTERM, previous)

    def test_sigterm_after_payload_preserves_its_actual_status_130(self):
        for stage in ("release diagnostic", "closing host volumes"):
            config = {"env": {}, "workdir": "/content", "mounts": {}}
            if stage == "closing host volumes":
                config["volumes"] = {"fixture": {"target": "/mnt/fixture"}}

            def command(*args, **kwargs):
                args[-1].mark(cli.Phase.COMMAND)
                return 130

            def terminate(*_):
                signal.raise_signal(signal.SIGTERM)

            with (self.subTest(stage=stage), patch("sys.argv", ["oncolab", "--", "true"]),
                  patch.object(cli, "plan", return_value=(config, None, None)),
                  patch.object(cli, "allocate", return_value=("test-session", 0)),
                  patch.object(cli, "retry_ssh", side_effect=command),
                  patch.object(cli, "LocalVolumes") as volumes,
                  patch.object(cli, "write_diagnostic") as diagnostic):
                if stage == "release diagnostic":
                    diagnostic.side_effect = terminate
                else:
                    volumes.return_value.__exit__.side_effect = terminate
                self.assertEqual(cli.main(), 130)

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
