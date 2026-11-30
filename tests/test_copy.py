import asyncio
import errno
import fcntl
import io
import os
import pty
from select import select
import shlex
import stat
import subprocess
import tarfile
import time
import sys
from concurrent.futures import Future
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
    def test_ssh_cancellation_waits_for_remote_cleanup_before_closing_channel(self):
        from oncolab import cli

        process = Mock()
        events = []

        def wait(timeout=None):
            events.append(("wait", timeout))
            if len(events) == 1:
                raise KeyboardInterrupt
            return 130

        process.wait.side_effect = wait
        process.poll.side_effect = [None, 130]
        with patch.object(cli.sp, "Popen", return_value=process):
            with self.assertRaises(KeyboardInterrupt):
                cli.call_with_upload(["ssh", "-T"], None, cancel=lambda _: events.append("cancel") or 120)
        self.assertEqual(events, [("wait", None), "cancel", ("wait", 120)])
        process.terminate.assert_not_called()

    def test_ssh_that_ignores_term_does_not_hold_cancellation(self):
        from oncolab import cli

        for wait_interruption in (subprocess.TimeoutExpired("ssh", 2), KeyboardInterrupt()):
            with self.subTest(interruption=type(wait_interruption)):
                process = Mock()
                process.poll.return_value = None
                process.wait.side_effect = [KeyboardInterrupt, wait_interruption, -9]
                process.kill.side_effect = lambda: setattr(process.poll, "return_value", -9)
                with (patch.object(cli.sp, "Popen", return_value=process), self.assertRaises(KeyboardInterrupt)):
                    cli.call_with_upload(["ssh", "-t"], None, cancel=lambda close: close())
                self.assertEqual(process.wait.call_args_list[1].kwargs, {"timeout": 2})
                process.kill.assert_called_once_with()

    def test_detached_ssh_does_not_inherit_terminal_stdin_when_stdout_is_piped(self):
        from oncolab import cli

        argv = ["ssh", "-T"]
        for terminal_input in (True, False):
            with (self.subTest(terminal_input=terminal_input),
                  patch.object(cli.sys, "stdin",
                               Mock(isatty=Mock(return_value=terminal_input), fileno=Mock(return_value=7))),
                  patch.object(cli, "Thread") as relay,
                  patch.object(cli.sp, "Popen", return_value=Mock(wait=Mock(return_value=0))) as launch):
                ready = Mock()
                self.assertEqual(call_with_upload(argv, None, cancel=Mock(), terminal_ready=ready), 0)
                expected = {"start_new_session": True}
                if terminal_input:
                    expected.update(stdin=subprocess.PIPE, bufsize=0)
                    relay.return_value.start.assert_called_once()
                    self.assertEqual(relay.call_args.kwargs["args"][:2], (7, launch.return_value.stdin))
                    self.assertIs(relay.call_args.kwargs["args"][-1], ready)
                else:
                    relay.assert_not_called()
                launch.assert_called_once_with(argv, **expected)

    def test_relay_terminal_input_forwards_bytes_and_eof_on_a_high_fd(self):
        from oncolab import cli

        source, input_writer = os.pipe()
        output_reader, sink = os.pipe()
        try:
            try:
                output = fcntl.fcntl(sink, fcntl.F_DUPFD, 1024)
            except OSError as exc:
                self.skipTest(f"cannot allocate high file descriptor: {exc}")
            os.close(sink)
            sink = None
            os.write(input_writer, b"command\n")
            os.close(input_writer)
            input_writer = None
            with os.fdopen(output, "wb", buffering=0) as stream:
                cli.relay_terminal_input(source, stream, cli.Event())
            self.assertEqual(os.read(output_reader, 64), b"command\n")
            self.assertEqual(os.read(output_reader, 64), b"")
        finally:
            if input_writer is not None:
                os.close(input_writer)
            if sink is not None:
                os.close(sink)
            os.close(source)
            os.close(output_reader)

    def test_terminal_relay_does_not_read_if_ssh_has_closed_its_input(self):
        from oncolab import cli

        source, input_writer = os.pipe()
        output_reader, sink = os.pipe()
        os.close(output_reader)
        try:
            os.write(input_writer, b"next command\n")
            with os.fdopen(sink, "wb", buffering=0) as stream:
                cli.relay_terminal_input(source, stream, cli.Event())
            self.assertTrue(select([source], [], [], 0)[0])
            self.assertEqual(os.read(source, 128), b"next command\n")
        finally:
            os.close(source)
            os.close(input_writer)

    def test_finished_ssh_does_not_consume_the_next_terminal_line(self):
        from oncolab import cli

        master, slave = pty.openpty()
        try:
            argv = [sys.executable, "-c", "import time; time.sleep(.02)", "-T"]
            with (os.fdopen(slave, "rb", buffering=0) as stdin,
                  tempfile.TemporaryFile() as ready, patch.object(cli.sys, "stdin", stdin)):
                ready.write(cli.ssh_pipeline.COMMAND_GATE_READY)
                ready.seek(0)
                self.assertEqual(call_with_upload(argv, None, cancel=lambda _: None, terminal_ready=ready), 0)
                os.write(master, b"next command\n")
                time.sleep(.15)
                self.assertTrue(select([stdin], [], [], .3)[0])
                self.assertEqual(os.read(stdin.fileno(), 128), b"next command\n")
        finally:
            os.close(master)

    def test_cancel_leaves_new_input_for_shell_without_sending_eof(self):
        from oncolab import cli

        child = """
import os, select, signal, sys, time
from pathlib import Path
os.kill(os.getppid(), signal.SIGINT)
ready = bool(select.select([0], [], [], 1)[0])
Path(sys.argv[1]).write_text("readable" if ready else "idle")
time.sleep(5)
"""
        with tempfile.TemporaryDirectory() as tmp:
            result = Path(tmp) / "stdin-state"
            master, slave = pty.openpty()
            line = b"next command\n"
            try:
                with (os.fdopen(slave, "rb", buffering=0) as stdin, tempfile.TemporaryFile() as ready,
                      patch.object(cli.sys, "stdin", stdin)):
                    ready.write(cli.ssh_pipeline.COMMAND_GATE_READY)
                    ready.seek(0)
                    def cancel(close):
                        os.write(master, line)
                        deadline = time.monotonic() + 3
                        while not result.exists() and time.monotonic() < deadline:
                            time.sleep(.01)
                        close()

                    argv = [sys.executable, "-c", child, str(result), "-T"]
                    with self.assertRaises(KeyboardInterrupt):
                        call_with_upload(argv, None, cancel=cancel, terminal_ready=ready)
                    self.assertEqual(result.read_text(), "idle")
                    self.assertTrue(select([stdin], [], [], .3)[0])
                    self.assertEqual(os.read(stdin.fileno(), 128), line)
            finally:
                os.close(master)

    def test_terminal_input_survives_definite_ssh_refusal(self):
        from oncolab import cli

        script = """
import os, select, sys
from pathlib import Path
log, attempt, output = map(Path, sys.argv[1:4])
if not attempt.exists():
    assert not select.select([0], [], [], .2)[0], "input read before command gate opened"
    attempt.touch()
    log.write_text("mux_client_request_session: session request failed: Session open refused by peer\\n")
    raise SystemExit(255)
ready = select.select([0], [], [], 2)[0]
output.write_bytes(os.read(0, 100) if ready else b"")
"""
        for interrupt in (False, True):
            with self.subTest(interrupt=interrupt), tempfile.TemporaryDirectory() as tmp:
                log, attempt, output = (Path(tmp) / name for name in ("ssh.log", "attempt", "input"))
                master, slave = pty.openpty()
                ready_fd, writer_fd = os.pipe()
                try:
                    os.write(master, b"one user line\n")
                    argv = [sys.executable, "-c", script, str(log), str(attempt), str(output), "-T"]

                    def backoff(_):
                        if interrupt:
                            raise KeyboardInterrupt
                        os.write(writer_fd, cli.ssh_pipeline.COMMAND_GATE_READY)

                    with (os.fdopen(slave, "rb", buffering=0) as stdin, os.fdopen(ready_fd, "rb", buffering=0) as ready,
                          patch.object(cli.sys, "stdin", stdin), patch.object(cli, "sleep", side_effect=backoff)):
                        owner = Mock(poll=Mock(return_value=None), stdout=ready)
                        if interrupt:
                            with self.assertRaises(KeyboardInterrupt):
                                cli.call_command_ssh(argv, log, None, owner, cancel=Mock())
                            self.assertTrue(select([stdin], [], [], .3)[0])
                            self.assertEqual(os.read(stdin.fileno(), 128), b"one user line\n")
                            self.assertFalse(output.exists())
                        else:
                            self.assertEqual(cli.call_command_ssh(argv, log, None, owner, cancel=Mock()), (0, b"", False))
                            self.assertEqual(output.read_bytes(), b"one user line\n")
                finally:
                    os.close(writer_fd)
                    os.close(master)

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
            local_ssh.write_text(f"#!/bin/sh\nfor arg; do command=$arg; done\n"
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
            with patch("oncolab.cli.sp.run", side_effect=AssertionError("fallback attempted")):
                error, notified = upload([str(local_ssh)], "target", str(result), [source], [str(occupied)])
            self.assertIn("already exists", error)
            self.assertTrue(notified)
            self.assertEqual(result.read_text(), "failed")
            future = Future()
            future.set_result((error, notified))
            cleanup = root / "cleanup"
            status = call_with_upload([sys.executable, "-c",
                                       f"from pathlib import Path; Path({str(cleanup)!r}).touch(); raise SystemExit(1)"],
                                      future)
            self.assertEqual(status, 1)
            self.assertTrue(cleanup.exists())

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
        self.assertEqual(call_with_upload([sys.executable, "-c", "import time; time.sleep(30)"], future), 255)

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
