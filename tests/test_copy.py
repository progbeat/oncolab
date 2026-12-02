import asyncio
import errno
import io
import os
import stat
import subprocess
import tarfile
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from oncolab.config import ConfigError, plan
from oncolab.copy import copy_plan, publish, receive_archive, send_archive
from oncolab.remote import setup_all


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

    async def test_independent_setup_overlaps_cli_copy(self):
        independent = asyncio.Event()
        async def receive(*_):
            await independent.wait()
            return subprocess.CompletedProcess([], 0)

        async def run(label, command):
            if label == "Copying files…":
                return await command()
            independent.set()
        plan = {"setup": {"a": {"description": "independent", "argv": ["true"], "needs": []}},
                "archive": ["files", ["x"], []]}
        with patch("oncolab.remote.receive_files", receive):
            self.assertEqual(await asyncio.wait_for(setup_all(run, plan, None), 2), 0)

    async def test_copy_failure_cancels_an_unrelated_setup_guard(self):
        async def fail_copy(label, command):
            return subprocess.CompletedProcess([], 7, b"", b"destination already exists")

        plan = {"setup": {"guarded": {"needs": [], "skip_if": ["sleep", "30"]}},
                "setup_roots": ["guarded"], "archive": ["files", ["x"], []]}
        self.assertEqual(await asyncio.wait_for(setup_all(fail_copy, plan, None), 2), 7)

    async def test_copy_creates_the_workdir_before_setup(self):
        original = Path.cwd()
        with tempfile.TemporaryDirectory() as tmp:
            workdir = Path(tmp).resolve() / "work"
            async def receive(*_):
                workdir.mkdir()
                return subprocess.CompletedProcess([], 0)
            async def run(label, command):
                if label == "Copying files…":
                    return await command()
                self.assertEqual(Path.cwd(), workdir)
            plan = {"setup": {"a": {"description": "cwd", "argv": ["pwd"], "needs": []}},
                    "workdir": str(workdir), "archive": ["files", [str(workdir)], []], "copy_supplies_workdir": True}
            try:
                with patch("oncolab.remote.receive_files", receive):
                    self.assertEqual(await setup_all(run, plan, None), 0)
            finally:
                os.chdir(original)
