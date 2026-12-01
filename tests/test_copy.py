import asyncio
import errno
import io
import os
import shlex
import signal
import stat
import subprocess
import tarfile
import sys
from threading import Event
from concurrent.futures import Future
from contextlib import suppress
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from oncolab.cli import call_with_upload, upload
from oncolab.config import ConfigError, plan
from oncolab.copy import copy_plan, notify_failure, publish, publish_result, receive_archive, send_archive
from oncolab.remote import setup_all, wait_copy


class Copy(unittest.TestCase):
    def test_destinations_and_overlaps(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "train with spaces.py"
            source.touch()
            copies = copy_plan([str(source), f"{source}:other/"], "/content/workspace", [])
            targets = [target for _, target in copies]
            self.assertEqual(targets, ["/content/workspace/train with spaces.py",
                                       "/content/workspace/other/train with spaces.py"])
            for specs, mounts in [
                ([f"{source}:../outside"], []),
                ([f"{source}:/mnt/drive/f"], [Path("/mnt/drive")]),
                ([f"{source}:dir", f"{source}:dir/child"], []),
            ]:
                with self.assertRaises(ValueError):
                    copy_plan(specs, "/content", mounts)
            with patch.dict(os.environ, {"HOME": str(Path(tmp).resolve())}):
                self.assertEqual(copy_plan(["~:home"], "/content", []),
                                 [(Path(tmp).resolve(), "/content/home")])
                with self.assertRaisesRegex(ValueError, "Cannot expand"):
                    copy_plan(["~oncolab-no-such-test-account"], "/content", [])
            root_alias = Path(tmp).resolve().parents[-2] / ".."
            for path in (Path("/"), root_alias):
                with self.assertRaisesRegex(ValueError, "filesystem root"):
                    copy_plan([f"{path}:root-copy"], "/content", [])

    def test_local_filename_with_colon_cannot_select_another_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            plain = root / "train"
            literal = root / "train:today"
            plain.touch()
            literal.touch()
            with self.assertRaisesRegex(ValueError, "Ambiguous"):
                copy_plan([str(literal)], "/content", [])
            self.assertEqual(copy_plan([], "/content", [], explicit=[
                (str(literal), "./"), (str(literal), "other:file"),
            ]), [(literal, "/content/train:today"), (literal, "/content/other:file")])
            literal.unlink()
            literal.symlink_to(root / "missing")
            with self.assertRaisesRegex(ValueError, "Ambiguous"):
                copy_plan([str(literal)], "/content", [])
            with self.assertRaisesRegex(ValueError, "regular file or directory"):
                copy_plan([], "/content", [], explicit=[(str(literal), "./")])

    def test_copy_preserves_literal_backslashes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            literal, other = root / r"two\\slashes", root / r"two\slashes"
            literal.touch()
            other.touch()
            self.assertEqual(copy_plan([str(literal)], "/content", [])[0][0], literal)

    def test_copy_accepts_two_long_but_valid_path_components(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp).resolve() / ("a" * 130)
            source.touch()
            target = "b" * 130
            self.assertEqual(copy_plan([f"{source}:{target}"], "/content", []),
                             [(source, f"/content/{target}")])

    def test_round_trip_and_never_replaces_existing(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            source = root / "source"
            source.mkdir(mode=0o700)
            nested = source / "nested"
            nested.mkdir()
            nested.chmod(0o751)
            (source / "a b").write_bytes(b"bytes")
            (source / ".hidden").write_bytes(b"hidden")
            os.link(source / "a b", source / "hardlink")
            stream = io.BytesIO()
            send_archive(stream, [source, source / ".hidden"])
            destination = root / "dest"
            file = root / "renamed"
            receive_archive(io.BytesIO(stream.getvalue()), [destination, file])
            self.assertEqual((destination / "a b").read_bytes(), b"bytes")
            self.assertEqual((destination / ".hidden").read_bytes(), b"hidden")
            self.assertEqual(stat.S_IMODE(destination.stat().st_mode), 0o700)
            self.assertEqual(stat.S_IMODE((destination / "nested").stat().st_mode), 0o751)
            self.assertEqual(file.read_bytes(), b"hidden")
            self.assertEqual((destination / "hardlink").read_bytes(), b"bytes")
            self.assertNotEqual((destination / "a b").stat().st_ino, (destination / "hardlink").stat().st_ino)
            with self.assertRaisesRegex(ValueError, "already exists"):
                receive_archive(io.BytesIO(stream.getvalue()), [destination, file])

    def test_cross_filesystem_copy_is_private_until_complete(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source, target = root / "source", root / "target"
            source.write_text("content")
            source.chmod(0o644)

            def copy(reader, writer):
                self.assertEqual(stat.S_IMODE(os.fstat(writer.fileno()).st_mode), 0o600)
                writer.write(reader.read())
                if fail:
                    raise OSError(errno.ENOSPC, "out of space")

            with patch("oncolab.copy.os.link", side_effect=OSError(errno.EXDEV, "cross-device")), \
                 patch("oncolab.copy.shutil.copyfileobj", side_effect=copy):
                fail = True
                with self.assertRaises(OSError) as caught:
                    publish(source, target, {})
                self.assertEqual(caught.exception.errno, errno.ENOSPC)
                self.assertFalse(target.exists())
                fail = False
                publish(source, target, {})
                self.assertEqual(stat.S_IMODE(target.stat().st_mode), 0o644)
                self.assertEqual(target.read_text(), "content")
                with self.assertRaises(FileExistsError):
                    publish(source, target, {})
                self.assertEqual(target.read_text(), "content")

    def test_notification_replaces_empty_marker_without_writing_data(self):
        with tempfile.TemporaryDirectory() as tmp:
            job = Path(tmp) / "job"
            job.mkdir()
            marker = job / "copy-result"
            (job / "copy-failed").write_text("failed")
            marker.touch()
            with patch.object(Path, "write_text", side_effect=OSError("full")):
                notify_failure(marker)
            self.assertEqual(marker.read_text(), "failed")
            notify_failure(marker)
            marker.unlink()
            job.rmdir()
            notify_failure(marker)

    def test_receiver_failure_keeps_ssh_alive_for_runner_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            local_ssh = root / "ssh"
            calls = root / "calls"
            local_ssh.write_text(f"#!/bin/sh\necho invoked >> {shlex.quote(str(calls))}\n"
                                 "for arg; do command=$arg; done\n"
                                 f"export PATH={shlex.quote(str(Path(sys.executable).parent))}:$PATH\n"
                                 'exec sh -c "$command"\n')
            local_ssh.chmod(0o755)
            result = root / "copy-result"
            (root / "copy-failed").write_text("failed")
            source = root / "local"
            source.touch()
            occupied = root / "remote"
            occupied.touch()
            # This must not open a fallback SSH channel after failure was reported.
            error, notified = asyncio.run(upload([str(local_ssh)], "target", str(result), [source], [str(occupied)]))
            self.assertEqual(calls.read_text().splitlines(), ["invoked"])
            self.assertIn("already exists", error)
            self.assertTrue(notified)
            self.assertEqual(result.read_text(), "failed")
            future = Future()
            future.set_result((error, notified))
            cleanup = root / "cleanup"
            status = asyncio.run(call_with_upload([sys.executable, "-c",
                                       f"from pathlib import Path; Path({str(cleanup)!r}).touch(); raise SystemExit(1)"],
                                      future))
            self.assertEqual(status, 1)
            self.assertTrue(cleanup.exists())

    def test_cancel_reaps_copy_ssh_without_waiting_for_file_read(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            local_ssh = root / "ssh"
            pid_file = root / "pid"
            local_ssh.write_text("#!/bin/sh\n"
                                 f"echo $$ > {shlex.quote(str(pid_file))}\n"
                                 "exec /bin/cat > /dev/null\n")
            local_ssh.chmod(0o755)
            started, unblock, finished = Event(), Event(), Event()

            def stalled_archive(*_):
                started.set()
                unblock.wait(5)
                finished.set()

            async def exercise():
                task = asyncio.create_task(upload([str(local_ssh)], "target", str(root / "result")))
                try:
                    self.assertTrue(await asyncio.to_thread(started.wait, 2))
                    async with asyncio.timeout(2):
                        while not (pid_file.exists() and pid_file.read_text().strip()):
                            await asyncio.sleep(.01)
                    pid = int(pid_file.read_text())
                    task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await asyncio.wait_for(task, timeout=2)
                    self.assertFalse(finished.is_set())
                    with self.assertRaises(ProcessLookupError):
                        os.kill(pid, 0)
                finally:
                    unblock.set()

            with patch("oncolab.cli.send_archive", side_effect=stalled_archive):
                asyncio.run(exercise())

    def test_cancelling_copy_does_not_wait_for_stdout_inherited_by_a_helper(self):
        from oncolab.cli import copy_process

        async def check(pid_file):
            code = ("import os,sys,time; from pathlib import Path; "
                    "pid=os.fork(); "
                    "Path(sys.argv[1]).write_text(str(os.getpid())) if not pid else None; time.sleep(30)")

            async def wait_for_output():
                async with copy_process(sys.executable, "-c", code, str(pid_file),
                                        stdout=asyncio.subprocess.PIPE) as child:
                    await child.stdout.readline()

            task = asyncio.create_task(wait_for_output())
            try:
                async with asyncio.timeout(2):
                    while not pid_file.exists() or not pid_file.read_text():
                        await asyncio.sleep(.01)
                task.cancel()
                done, _ = await asyncio.wait((task,), timeout=2)
                self.assertIn(task, done)
                self.assertTrue(task.cancelled())
            finally:
                if pid_file.exists() and pid_file.read_text():
                    with suppress(ProcessLookupError):
                        os.kill(int(pid_file.read_text()), signal.SIGKILL)
                await asyncio.gather(task, return_exceptions=True)

        with tempfile.TemporaryDirectory() as root:
            asyncio.run(check(Path(root) / "helper"))

    def test_copy_failure_is_recorded_before_the_remote_failure_marker(self):
        from contextlib import asynccontextmanager
        from oncolab import cli

        async def check():
            channels = cli.CopyChannels()
            marker_started, finish = asyncio.Event(), asyncio.Event()

            class Marker:
                async def wait(self):
                    marker_started.set()
                    await finish.wait()
                    return 0

            @asynccontextmanager
            async def process(*args, **opts):
                if not args[-1].endswith("--failed"):
                    raise OSError("could not start copy channel")
                yield Marker()

            with patch.object(cli, "copy_process", process):
                task = asyncio.create_task(cli.upload(["ssh"], "target", "/result", channels=channels))
                try:
                    await asyncio.wait_for(marker_started.wait(), 2)
                    self.assertTrue(channels.failed)
                finally:
                    finish.set()
                    _, notified = await task
                self.assertTrue(notified)

        asyncio.run(check())

    def test_archive_source_error_is_recorded_without_waiting_for_ssh(self):
        from oncolab.cli import CopyChannels, write_archive

        with tempfile.TemporaryDirectory() as tmp:
            channels = CopyChannels()
            error = write_archive(io.BytesIO(), [Path(tmp) / "missing"], channels)
        self.assertIsInstance(error, FileNotFoundError)
        self.assertTrue(channels.failed)

    def test_archive_source_error_survives_a_broken_pipe_during_close(self):
        from oncolab.cli import CopyChannels, write_archive

        class ClosedReceiver(io.BytesIO):
            def write(self, _data):
                raise BrokenPipeError("fixture copy receiver closed")

        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp)
            (source / "nested-link").symlink_to(source / "missing")
            channels = CopyChannels()
            error = write_archive(ClosedReceiver(), [source], channels)
        self.assertIsInstance(error, ValueError)
        self.assertTrue(channels.failed)

    def test_reject_links_and_truncated_stream(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            source = root / "dir"
            source.mkdir()
            (source / "link").symlink_to(root / "outside")
            with self.assertRaises(ValueError):
                send_archive(io.BytesIO(), [source])
            (source / "link").unlink()
            socket = source / "socket"
            socket.touch()
            lstat = os.lstat
            with patch("os.lstat", side_effect=lambda path, *a, **kw:
                       SimpleNamespace(st_mode=stat.S_IFSOCK) if Path(path) == socket else lstat(path, *a, **kw)):
                with self.assertRaisesRegex(ValueError, "special files"):
                    send_archive(io.BytesIO(), [source])
            socket.unlink()
            stream = io.BytesIO()
            send_archive(stream, [source])
            target = root / "target"
            with self.assertRaises((ValueError, EOFError, tarfile.TarError)):
                receive_archive(io.BytesIO(stream.getvalue()[:512]), [target])
            self.assertFalse(target.exists())

    def test_failed_copy_notification_does_not_leave_local_ssh_waiting(self):
        future = Future()
        future.set_result(("transfer failed", False))
        self.assertEqual(asyncio.run(call_with_upload([sys.executable, "-c", "import time; time.sleep(30)"], future)), 255)

    def test_unnotified_copy_keeps_the_already_known_ssh_status(self):
        async def wait():
            await asyncio.sleep(.01)  # The waiter resumes after returncode is set.
            return 42

        future = Future()
        future.set_result(("transfer failed", False))
        process = SimpleNamespace(returncode=42, wait=wait)
        with patch("oncolab.cli.asyncio.create_subprocess_exec", new_callable=unittest.mock.AsyncMock) as spawn:
            spawn.return_value = process
            self.assertEqual(asyncio.run(call_with_upload(["ssh"], future)), 42)

    def test_unnotified_copy_allows_a_short_wait_for_the_ssh_exit(self):
        async def exercise():
            process = SimpleNamespace(returncode=None)

            async def wait():
                await asyncio.sleep(.02)
                process.returncode = 42
                return 42

            process.wait = wait
            process.terminate = Mock()
            future = Future()
            future.set_result(("transfer failed", False))
            with patch("oncolab.cli.asyncio.create_subprocess_exec",
                       new_callable=unittest.mock.AsyncMock, return_value=process):
                self.assertEqual(await call_with_upload(["ssh"], future), 42)
            process.terminate.assert_not_called()

        asyncio.run(exercise())

    def test_forced_ssh_copy_abort_restores_the_native_terminal(self):
        import pty
        import signal

        with tempfile.TemporaryDirectory() as tmp:
            # This child owns a real controlling PTY; the nested process
            # stands in for SSH that enters raw mode and ignores SIGTERM.
            source = """
import asyncio, sys, termios, threading, time
from concurrent.futures import Future
from contextlib import suppress
from pathlib import Path
from oncolab.cli import call_command_ssh
root = Path(sys.argv[1])
ready = root / "raw"
before = termios.tcgetattr(0)
future = Future()
def fail_copy():
    while not ready.exists():
        time.sleep(.01)
    future.set_result(("interrupted", False))
threading.Thread(target=fail_copy, daemon=True).start()
child = "import signal, sys, time, tty; from pathlib import Path; signal.signal(signal.SIGTERM, signal.SIG_IGN); tty.setraw(0); Path(sys.argv[1]).touch(); time.sleep(30)"
status, _, _ = asyncio.run(call_command_ssh([sys.executable, "-c", child, str(ready)],
                               root / "ssh.log", future, None, terminal=True))
assert status == 255
after = termios.tcgetattr(0)
mode = termios.ECHO | termios.ICANON | termios.ISIG
assert before[:3] == after[:3] and before[3] & mode == after[3] & mode, (before, after)
"""
            pid, fd = pty.fork()
            if pid == 0:
                os.execv(sys.executable, [sys.executable, "-c", source, tmp])
            try:
                import select
                self.assertTrue(select.select([fd], [], [], 8)[0], "the PTY runner did not exit")
                output = b""
                while True:
                    try:
                        data = os.read(fd, 65536)
                    except OSError as exc:
                        if exc.errno == errno.EIO:
                            break
                        raise
                    if not data:
                        break
                    output += data
                _, status = os.waitpid(pid, 0)
                pid = None
                self.assertEqual(os.waitstatus_to_exitcode(status), 0, output)
            finally:
                os.close(fd)
                if pid is not None:
                    try:
                        os.kill(pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    os.waitpid(pid, 0)

    def test_copy_dependencies_name_setup_tasks(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = Path(tmp) / "config.toml"
            task = '[setup.use]\nrun = "true"\nneeds = ["copy"]\n'
            config.write_text(task)
            with self.assertRaisesRegex(ConfigError, "unknown dependency"):
                plan(config)
            config.write_text(task + '[setup.copy]\ncopy = { source = "train:today.py" }\n')
            parsed, _, _ = plan(config)
            self.assertEqual(parsed["setup"]["use"]["needs"], ["copy"])
            self.assertEqual(parsed["setup"]["copy"]["copies"],
                             [(str(config.parent / "train:today.py"), None, None)])
            config.write_text(task + '[[copy]]\nlocal = "train:today.py"\n')
            with self.assertRaisesRegex(ConfigError, "Top-level copy is not supported"):
                plan(config)


class CopySetup(unittest.IsolatedAsyncioTestCase):
    async def test_abandoned_receiver_fails_without_waiting_forever(self):
        with tempfile.TemporaryDirectory() as tmp:
            marker = Path(tmp) / "copy-result"
            marker.touch()
            result = await wait_copy(marker, start_timeout=0)
            self.assertEqual(result.returncode, 1)
            marker.with_name("copy-pid").write_text("10000\n")
            with patch("oncolab.remote.os.kill", side_effect=ProcessLookupError):
                result = await wait_copy(marker)
            self.assertEqual(result.returncode, 1)

    async def test_independent_setup_overlaps_cli_copy(self):
        with tempfile.TemporaryDirectory() as tmp:
            marker = Path(tmp) / "result"
            steps = {
                "independent": {"description": "independent", "argv": ["true"], "needs": []},
            }
            seen = []
            copy_running = asyncio.Event()

            async def run(label, command):
                seen.append(label)
                if label == "Copying files…":
                    copy_running.set()
                    return await command()
                if label == "independent":
                    await copy_running.wait()
                    self.assertFalse(marker.exists())
                    marker.write_text("ok")
                return subprocess.CompletedProcess([], 0)

            self.assertEqual(await asyncio.wait_for(
                setup_all(run, {"setup": steps, "copy_result": str(marker)}, None), 2), 0)
            self.assertEqual(seen, ["Copying files…", "independent"])
            marker.write_text("failed")

            async def failed(label, command):
                if label == "Copying files…":
                    return await command()
                return subprocess.CompletedProcess([], 0)

            self.assertEqual(await asyncio.wait_for(
                setup_all(failed, {"setup": steps, "copy_result": str(marker)}, None), 2), 1)

    async def test_copy_creates_the_workdir_or_its_parent_before_setup(self):
        original = Path.cwd()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            try:
                for relative in ("project", "project/subdir"):
                    with self.subTest(workdir=relative):
                        destination = root / relative.replace("/", "-") / "project"
                        workdir = destination if relative == "project" else destination / "subdir"
                        marker = destination.with_name("copy-result")
                        marker.parent.mkdir()
                        marker.touch()
                        marker.with_name("copy-ok").write_text("ok")
                        stages = []
                        steps = {
                            "copy": {"description": "named copy", "argv": ["true"], "needs": []},
                            "pwd": {"description": "checking cwd", "argv": ["pwd"], "needs": ["copy"]},
                        }

                        async def run(label, command):
                            stages.append(label)
                            if label == "Copying files…":
                                self.assertFalse(workdir.exists())
                                pending = asyncio.create_task(wait_copy(marker))
                                await asyncio.sleep(0)
                                self.assertFalse(pending.done(), "empty marker must not complete the transfer")
                                destination.mkdir()
                                publish_result(marker, "ok")
                                await pending
                                return await command()
                            if label in {"named copy", "checking cwd"}:
                                self.assertEqual(Path.cwd(), workdir)
                                return subprocess.CompletedProcess([], 0)
                            return await command()

                        self.assertEqual(await asyncio.wait_for(setup_all(run, {
                            "setup": steps, "copy_result": str(marker), "workdir": str(workdir),
                            "copy_supplies_workdir": True,
                        }, None), 2), 0)
                        self.assertEqual(stages, ["Copying files…", "named copy", "checking cwd"])
            finally:
                os.chdir(original)
