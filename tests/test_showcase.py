import asyncio
import io
import json
import os
import socket
import sys
import tempfile
import unittest
from contextlib import suppress
from pathlib import Path
from signal import SIGCONT, SIGKILL
from unittest.mock import patch

from process_fixture import run_command, wait_file

from oncolab import cli, remote
from oncolab.progress import progress_async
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
    return await command()


class ShowcaseRuntime(unittest.IsolatedAsyncioTestCase):

    async def test_cancel_at_failed_producer_exec_keeps_os_error(self):
        transfers = FileTransfers()
        spawn = asyncio.create_subprocess_exec
        with tempfile.TemporaryDirectory() as tmp:
            missing = str(Path(tmp) / "missing")
            transfers.sources["input"] = [missing]

            async def start(*args, **kwargs):
                try:
                    return await spawn(*args, **kwargs)
                finally:
                    sender.cancel()

            stream, peer = socket.socketpair()
            with stream, peer, patch.object(asyncio, "create_subprocess_exec", start):
                stream.setblocking(False)
                peer.sendall(b"input\n")
                sender = asyncio.create_task(transfers.send(stream))
                await asyncio.gather(sender, return_exceptions=True)
            self.assertTrue(transfers.failure.done())
            self.assertIn(missing, transfers.failure.result())

    @unittest.skipUnless(hasattr(os, "waitid") and hasattr(os, "WNOWAIT"), "requires waitid(WNOWAIT)")
    async def test_transfer_close_preserves_producer_exit_status(self):
        for action, failed in (("exit 3", True), ("kill -KILL $$", True), ("exit 0", False), ("kill -PIPE $$", False)):
            with self.subTest(action=action), tempfile.TemporaryDirectory() as tmp:
                transfers = FileTransfers()
                path = str(Path(tmp) / "copies.sock")
                transfers.sources["input"] = ["sh", "-c", f"echo $$; kill -STOP $$; echo input-error >&2; {action}"]
                await transfers.start(path)
                reader, writer = await asyncio.open_unix_connection(path)
                try:
                    writer.write(b"input\n")
                    pid = int(await asyncio.wait_for(reader.readline(), 3))
                    os.waitid(os.P_PID, pid, os.WSTOPPED)
                    os.kill(pid, SIGCONT)
                    # Observe exit without reaping or yielding to the asyncio sender.
                    with suppress(ChildProcessError):  # A threaded watcher can reap first.
                        os.waitid(os.P_PID, pid, os.WEXITED | os.WNOWAIT)
                finally:
                    await transfers.close()
                    writer.close()
                    await writer.wait_closed()
                self.assertEqual(transfers.failure.done(), failed)
                if failed:
                    self.assertEqual(transfers.failure.result(), "input-error")

    async def test_accept_error_interrupts_idle_ssh(self):
        with tempfile.TemporaryDirectory() as tmp:
            transfers = FileTransfers()
            with patch.object(asyncio.get_running_loop(), "sock_accept", side_effect=OSError("Too many open files")):
                await transfers.start(Path(tmp) / "copies.sock")
                self.addAsyncCleanup(transfers.close)
                status = await asyncio.wait_for(cli.call_with_upload(["sleep", "30"], transfers.failure), 1)
                self.assertIsNone(status)
                self.assertIn("Too many open files", transfers.failure.result())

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

    async def test_input_read_failure_prevents_dependent_work(self):
        for disconnect in (False, True):
            with self.subTest(disconnect=disconnect), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                transfers = FileTransfers()
                key = transfers.input_file(root / "unavailable")
                path = str(root / "copies.sock")
                await transfers.start(path)
                self.addAsyncCleanup(transfers.close)
                lifecycle = remote.Lifecycle()
                lifecycle.environment = os.environ.copy()
                steps = {
                    "read": {"description": "Read input", "needs": [], "input": key, "argv": ["cat"]},
                    "next": {"description": "Use input", "needs": ["read"], "argv": ["touch", str(root / "used")]},
                }
                # A headless runner can survive its SSH transport.
                setup = asyncio.create_task(lifecycle.prepare(run, {"copy_socket": path, "setup": steps}, None))
                await asyncio.wait_for(asyncio.shield(transfers.failure), 3)
                if disconnect:
                    await transfers.close()
                self.assertNotEqual(await asyncio.wait_for(setup, 3), 0)
                self.assertFalse((root / "used").exists())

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
        plan = {"setup": {}, "mounts": {}, "entrypoint": []}
        with (
            patch.dict(os.environ, {}),
            patch.object(remote, "enter_workdir"),
            patch.object(remote.Lifecycle, "check_services", side_effect=RuntimeError("service exited")),
            patch("sys.stderr", new_callable=io.StringIO) as stderr,
            patch.object(remote, "run_payload") as payload,
        ):
            self.assertEqual(asyncio.run(remote.run_remote(plan)), 1)
            payload.assert_not_called()
            self.assertIn("service exited", stderr.getvalue())

    async def test_service_exit_during_timing_delivery_reaches_stderr_before_payload(self):
        from types import SimpleNamespace

        service = SimpleNamespace(returncode=None)
        summaries = []

        async def write(data):
            summaries.append(data.decode())
            if "✓ Service" in summaries[-1]:
                # Simulate a long network delay before the handoff acknowledgement.
                loop = asyncio.get_running_loop()
                clock = loop.time
                with patch.object(loop, "time", lambda: clock() + 30):
                    await asyncio.sleep(.02)
                service.returncode = 7

        async def start(lifecycle, name, step, stdin):
            lifecycle.services[name] = service, lambda: "service log at exit"

        with tempfile.TemporaryDirectory() as tmp, socket.socket(socket.AF_UNIX) as listener:
            path = str(Path(tmp) / "events-plan.sock")
            listener.bind(path)
            listener.listen(1)
            listener.setblocking(False)
            plan = {"setup": {"service": {"description": "Service", "needs": [], "start": ["unused"]}},
                    "mounts": {}, "entrypoint": [], "command_data": [["true"], {}, {}], "progress": True}
            with (patch.dict(os.environ), patch.object(remote, "enter_workdir"),
                  patch.object(remote.sys, "argv", ["remote", path.removesuffix("-plan.sock"), "0"]),
                  patch("oncolab.progress.diagnostic_bytes_async", write), patch.object(remote.Lifecycle, "start", start),
                  patch.object(remote, "stop_group"), patch("sys.stderr", new_callable=io.StringIO) as stderr,
                  patch.object(remote, "start_payload", return_value=7) as payload):
                status, _ = await asyncio.wait_for(asyncio.gather(
                    remote.bootstrap(), cli.progress_async(lambda run: cli.serve_plan(listener, plan, asyncio.Event(), asyncio.get_running_loop().create_future(), run, asyncio.Event()),
                                                           False, False, setup=True, timings=True)), 45)
            self.assertEqual(status, 1)
        self.assertIn("Service exited before the main command", stderr.getvalue())
        self.assertIn("service log at exit", stderr.getvalue())
        self.assertIn("✓ Service", summaries[0])
        self.assertIn("✗ Setting up…", summaries[1])
        self.assertIn("✗ Service", summaries[1])
        payload.assert_not_called()

    async def test_failed_hook_retains_service_that_exited_after_readiness(self):
        from types import SimpleNamespace

        lifecycle = remote.Lifecycle()
        graph = {"service": {"description": "Service", "needs": [], "start": ["unused"]},
                 "hook": {"description": "Hook", "needs": ["service"], "argv": ["unused"]}}

        async def step(name, *_):
            if name == "setup:service":
                lifecycle.services[name] = SimpleNamespace(returncode=None), lambda: "service diagnostic"
                return
            lifecycle.services["setup:service"][0].returncode = 19
            return SimpleNamespace(returncode=7, stdout=b"", stderr=b"hook error")

        with (patch.object(lifecycle, "run_step", step),
              patch("sys.stderr", new_callable=io.StringIO) as stderr):
            result = await progress_async(
                lambda run: lifecycle.prepare(run, {"setup": graph}, None), False, False, setup=True, timings=True)
        self.assertEqual(result, 7)
        self.assertIn("[Setup failed] Hook (exit 7).", stderr.getvalue())
        self.assertEqual(stderr.getvalue().count("service diagnostic"), 1)
        self.assertIn("✗ Service", stderr.getvalue())
        self.assertIn("✗ Hook", stderr.getvalue())

    async def test_early_service_exit_cannot_pass_ready_or_start_dependent_task(self):
        lifecycle = remote.Lifecycle()
        lifecycle.environment = os.environ.copy()
        graph = {
            "service": {"description": "service", "needs": [],
                        "start": ["sh", "-c", "echo 'missing service setting'; echo 'invalid port' >&2; exit 4"],
                        "ready": ["true"]},
            "after": {"description": "after", "needs": ["service"], "argv": ["true"]},
        }
        try:
            with self.assertRaisesRegex(RuntimeError, "exited before readiness") as failure:
                await lifecycle.prepare(run, {"setup": graph}, None)
            self.assertIn("missing service setting", str(failure.exception))
            self.assertIn("invalid port", str(failure.exception))
            self.assertNotIn("setup:after", lifecycle.began)
        finally:
            self.assertTrue(await lifecycle.cleanup(None))

    async def test_parallel_failure_reports_exited_services_still_waiting_for_readiness(self):
        lifecycle = remote.Lifecycle()
        started = asyncio.Queue()
        graph = {name: {"description": name, "needs": [], "start": ["sh", "-c", f"echo {name}-log; exit 23"]}
                 for name in ("first", "second")}
        graph["hook"] = {"description": "hook", "needs": [], "argv": ["sh", "-c", "echo independent-hook >&2; exit 7"]}

        async def wait_ready(step, child, read_log):
            await child.wait()
            started.put_nowait(step["description"])
            await asyncio.Event().wait()

        async def run_job(label, command):
            if label == "hook":
                await started.get()
                await started.get()
            return await command()

        with patch.object(lifecycle, "wait_ready", wait_ready), patch("sys.stderr", new_callable=io.StringIO) as stderr:
            try:
                self.assertEqual(await lifecycle.prepare(run_job, {"setup": graph}, None), 7)
                self.assertIn("independent-hook", stderr.getvalue())
                for name in ("first", "second"):
                    self.assertEqual(stderr.getvalue().count(name + "-log"), 1)
            finally:
                await lifecycle.cleanup(None)

    async def test_readiness_timeout_preserves_last_probe_diagnostic(self):
        lifecycle = remote.Lifecycle()
        with tempfile.TemporaryDirectory() as tmp:
            step = {"description": "service", "needs": [], "start": ["sleep", "60"],
                    "ready": ["sh", "-c", 'if mkdir "$1"; then echo "not ready"; exit 4; fi; '
                              'echo "waiting for socket" >&2; exec sleep 60', "sh", str(Path(tmp) / "first")]}
            timeout = asyncio.timeout
            try:
                with patch.object(asyncio, "timeout", lambda _: timeout(.8)), self.assertRaises(RuntimeError) as failure:
                    await lifecycle.prepare(run, {"setup": {"service": step}}, None)
                self.assertIn("waiting for socket", str(failure.exception))
                self.assertIn("exit 4", str(failure.exception))
            finally:
                await lifecycle.cleanup(None)

    async def test_ready_waits_for_a_successful_probe_to_finish_its_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            marker = Path(tmp) / "ready"
            graph = {"service": {"description": "service", "needs": [], "start": ["sleep", "60"],
                                 "ready": ["sh", "-c", '(sleep .3; touch "$1") &', "sh", marker]}}
            lifecycle = remote.Lifecycle()
            try:
                self.assertEqual(await lifecycle.prepare(run, {"setup": graph}, None), 0)
                self.assertTrue(marker.exists())
            finally:
                await lifecycle.cleanup(None)

    async def test_cancelled_setup_does_not_wait_for_detached_output_writer(self):
        with tempfile.TemporaryDirectory() as tmp:
            pid_file = Path(tmp) / "escaped"
            command = [sys.executable, "-c", """
import subprocess, sys, time
from pathlib import Path
child = subprocess.Popen(["sleep", "20"], start_new_session=True)
pending = Path(sys.argv[1]).with_suffix(".tmp")
pending.write_text(str(child.pid))
pending.rename(sys.argv[1])
time.sleep(20)
""", str(pid_file)]
            for launch in (remote.command_result, run_command):
                with self.subTest(launch=launch.__name__):
                    pid_file.unlink(missing_ok=True)
                    run = asyncio.create_task(launch(command))
                    try:
                        await wait_file(pid_file, timeout=2)
                        run.cancel()
                        done, _ = await asyncio.wait((run,), timeout=1)
                        self.assertIn(run, done)
                        self.assertTrue(run.cancelled())
                    finally:
                        if pid_file.exists():
                            try:
                                os.kill(int(pid_file.read_text()), SIGKILL)
                            except ProcessLookupError:
                                pass
                        if not run.done():
                            run.cancel()
                        await asyncio.gather(run, return_exceptions=True)


    async def test_service_launch_failure_reports_actual_exec_error(self):
        lifecycle = remote.Lifecycle()
        lifecycle.environment = os.environ.copy()
        self.addCleanup(lifecycle.service_logs.close)
        with self.assertRaises(FileNotFoundError) as caught:
            await lifecycle.start("service", {"start": ["/oncolab-missing"]}, remote.DEVNULL)
        self.assertEqual(caught.exception.filename, "/oncolab-missing")
        self.assertFalse(lifecycle.services)

    async def test_parallel_ready_errors_survive_service_cleanup(self):
        barrier = asyncio.Barrier(2)
        lifecycle = remote.Lifecycle()
        graph = {name: {"description": name, "needs": [], "start": ["sleep", "60"]} for name in ("one", "two")}

        async def failed_probe(step, service, read_log):
            await barrier.wait()
            raise FileNotFoundError(2, "missing probe", "/ready-" + step["description"])

        with patch.object(lifecycle, "wait_ready", failed_probe), patch("sys.stderr", new_callable=io.StringIO) as stderr:
            try:
                with self.assertRaises(FileNotFoundError) as primary:
                    await lifecycle.prepare(run, {"setup": graph}, None)
                diagnostics = str(primary.exception) + stderr.getvalue()
                for name in graph:
                    self.assertEqual(diagnostics.count("/ready-" + name), 1)
                self.assertNotIn("exit -9", diagnostics)
            finally:
                await lifecycle.cleanup(None)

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
            if "service" in lifecycle.services:
                await remote.stop_group(lifecycle.services["service"][0])
            lifecycle.service_logs.close()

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
