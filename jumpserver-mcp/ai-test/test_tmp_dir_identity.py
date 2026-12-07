#!/usr/bin/env python3

import os
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from jumpserver_mcp_server import JumpServerManager


class LocalShellChannel:
    """Minimal Paramiko channel double backed by a local POSIX shell."""

    closed = False

    def __init__(self):
        self._buffer = bytearray()

    def send(self, data):
        raw = data if isinstance(data, bytes) else data.encode("utf-8")
        command = raw.decode("utf-8").rstrip("\r\n")
        result = subprocess.run(
            ["sh", "-c", command],
            capture_output=True,
            check=False,
        )
        self._buffer.extend(result.stdout)
        self._buffer.extend(result.stderr)
        return len(raw)

    def recv_ready(self):
        return bool(self._buffer)

    def recv(self, size):
        chunk = bytes(self._buffer[:size])
        del self._buffer[:size]
        return chunk

    def close(self):
        self.closed = True


class ActiveTransport:
    def is_active(self):
        return True


class ActiveClient:
    def __init__(self):
        self.closed = False

    def get_transport(self):
        return ActiveTransport()

    def close(self):
        self.closed = True


class TargetTmpDirIdentityTest(unittest.TestCase):
    def test_tmp_dir_contains_uid_and_session_id(self):
        manager = JumpServerManager()
        manager._target_uid = 1037
        manager._session_id = "abc123def456"

        self.assertEqual(
            manager._target_tmp_dir(),
            "/tmp/js-mcp-1037-abc123def456",
        )

    def test_tmp_dir_requires_detected_uid(self):
        manager = JumpServerManager()

        with self.assertRaisesRegex(RuntimeError, "UID"):
            manager._target_tmp_dir()

    def test_detect_target_uid_uses_raw_channel(self):
        manager = JumpServerManager()
        manager._chan = LocalShellChannel()

        uid, output = manager._detect_target_uid(timeout=1)

        self.assertEqual(uid, os.getuid())
        self.assertIn(str(os.getuid()), output)

    def test_prepare_target_tmp_dir_creates_mode_700_directory(self):
        manager = JumpServerManager()
        manager._target_uid = os.getuid()
        manager._chan = LocalShellChannel()

        with tempfile.TemporaryDirectory() as parent:
            tmp_dir = os.path.join(parent, "js-mcp-test-session")
            manager._target_tmp_dir = lambda: tmp_dir

            ready, output = manager._prepare_target_tmp_dir(timeout=1)

            self.assertTrue(ready, output)
            self.assertTrue(os.path.isdir(tmp_dir))
            self.assertEqual(stat.S_IMODE(os.stat(tmp_dir).st_mode), 0o700)

    def test_prepare_target_tmp_dir_rejects_symlink(self):
        manager = JumpServerManager()
        manager._target_uid = os.getuid()
        manager._chan = LocalShellChannel()

        with tempfile.TemporaryDirectory() as parent:
            real_dir = os.path.join(parent, "real")
            linked_dir = os.path.join(parent, "linked")
            os.mkdir(real_dir)
            os.symlink(real_dir, linked_dir)
            manager._target_tmp_dir = lambda: linked_dir

            ready, output = manager._prepare_target_tmp_dir(timeout=1)

            self.assertFalse(ready)
            self.assertIn("80", output)

    def test_archive_target_tmp_dir_moves_contents_and_sets_root_mode(self):
        manager = JumpServerManager()
        manager._target_uid = os.getuid()
        manager._chan = LocalShellChannel()

        with tempfile.TemporaryDirectory() as parent:
            tmp_dir = os.path.join(parent, "js-mcp-test-session")
            archive_root = os.path.join(parent, "for_ai_r_m")
            os.mkdir(tmp_dir)
            Path(tmp_dir, "result.out").write_text("ok", encoding="utf-8")
            manager._target_tmp_dir = lambda: tmp_dir
            manager._target_tmp_archive_dir = lambda: archive_root

            archived, output, archive_target = manager._archive_target_tmp_dir(timeout=1)

            self.assertTrue(archived, output)
            self.assertFalse(os.path.exists(tmp_dir))
            self.assertEqual(stat.S_IMODE(os.stat(archive_root).st_mode), 0o777)
            self.assertEqual(
                Path(archive_target, "result.out").read_text(encoding="utf-8"),
                "ok",
            )

    def test_archive_target_tmp_dir_uses_unique_destination(self):
        manager = JumpServerManager()
        manager._target_uid = os.getuid()
        manager._chan = LocalShellChannel()

        with tempfile.TemporaryDirectory() as parent:
            tmp_dir = os.path.join(parent, "js-mcp-test-session")
            archive_root = os.path.join(parent, "for_ai_r_m")
            manager._target_tmp_dir = lambda: tmp_dir
            manager._target_tmp_archive_dir = lambda: archive_root

            os.mkdir(tmp_dir)
            first_ok, first_output, first_target = manager._archive_target_tmp_dir(timeout=1)
            os.mkdir(tmp_dir)
            second_ok, second_output, second_target = manager._archive_target_tmp_dir(timeout=1)

            self.assertTrue(first_ok, first_output)
            self.assertTrue(second_ok, second_output)
            self.assertNotEqual(first_target, second_target)
            self.assertTrue(os.path.isdir(first_target))
            self.assertTrue(os.path.isdir(second_target))

    def test_archive_target_tmp_dir_rejects_archive_root_symlink(self):
        manager = JumpServerManager()
        manager._target_uid = os.getuid()
        manager._chan = LocalShellChannel()

        with tempfile.TemporaryDirectory() as parent:
            tmp_dir = os.path.join(parent, "js-mcp-test-session")
            real_archive_root = os.path.join(parent, "real-archive")
            archive_root = os.path.join(parent, "for_ai_r_m")
            os.mkdir(tmp_dir)
            os.mkdir(real_archive_root)
            os.symlink(real_archive_root, archive_root)
            manager._target_tmp_dir = lambda: tmp_dir
            manager._target_tmp_archive_dir = lambda: archive_root

            archived, output, _ = manager._archive_target_tmp_dir(timeout=1)

            self.assertFalse(archived)
            self.assertIn("81", output)
            self.assertTrue(os.path.isdir(tmp_dir))

    def test_close_archives_current_uid_tmp_dir(self):
        manager = JumpServerManager()
        manager._target_uid = os.getuid()
        manager._connected_to_target = True
        manager._chan = LocalShellChannel()
        manager._client = ActiveClient()

        with tempfile.TemporaryDirectory() as parent:
            tmp_dir = os.path.join(parent, "js-mcp-test-session")
            archive_root = os.path.join(parent, "for_ai_r_m")
            os.mkdir(tmp_dir)
            manager._target_tmp_dir = lambda: tmp_dir
            manager._target_tmp_archive_dir = lambda: archive_root

            manager.close()

            self.assertFalse(os.path.exists(tmp_dir))
            self.assertEqual(len(os.listdir(archive_root)), 1)
            self.assertTrue(manager._chan.closed)
            self.assertTrue(manager._client.closed)
            self.assertIsNone(manager._target_uid)

    def test_close_forgets_target_uid(self):
        manager = JumpServerManager()
        manager._target_uid = 1037

        manager.close()

        self.assertIsNone(manager._target_uid)


if __name__ == "__main__":
    unittest.main()
