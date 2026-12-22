"""Tests for module.cloud_drive."""

import asyncio
import os
import tempfile
import unittest
from unittest import mock

from module.cloud_drive import CloudDrive, CloudDriveConfig


class _FakeStream:
    def __init__(self, lines):
        self._lines = list(lines)

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self._lines:
            raise StopAsyncIteration
        return self._lines.pop(0)


class _FakeProcess:
    def __init__(self, lines):
        self.stdout = _FakeStream(lines)
        self.returncode = 0

    async def wait(self):
        return self.returncode

    async def communicate(self):
        return b"", None


def _run(coro):
    return asyncio.run(coro)


class CloudDriveTestCase(unittest.TestCase):
    def test_config_defaults_and_pre_run(self):
        config = CloudDriveConfig(
            enable_upload_file=True,
            upload_adapter="aligo",
        )
        self.assertTrue(config.enable_upload_file)
        self.assertFalse(config.aligo)
        with mock.patch.object(CloudDrive, "init_upload_adapter") as init_mock:
            config.pre_run()
            init_mock.assert_called_once_with(config)

        disabled = CloudDriveConfig()
        with mock.patch.object(CloudDrive, "init_upload_adapter") as init_mock:
            disabled.pre_run()
            init_mock.assert_not_called()

    @mock.patch("module.cloud_drive.importlib.import_module")
    def test_init_upload_adapter(self, import_module):
        import_module.return_value = mock.Mock(Aligo=mock.Mock())
        config = CloudDriveConfig(upload_adapter="aligo")
        CloudDrive.init_upload_adapter(config)
        self.assertIsNotNone(config.aligo)

    def test_rclone_mkdir_invokes_exec(self):
        config = CloudDriveConfig(rclone_path="rclone")
        proc = _FakeProcess([])
        with mock.patch(
            "module.cloud_drive.asyncio.create_subprocess_exec",
            new=mock.AsyncMock(return_value=proc),
        ) as exec_mock:
            ok = _run(CloudDrive.rclone_mkdir(config, "/remote"))
            self.assertTrue(ok)
            exec_mock.assert_awaited_once()
            self.assertEqual(
                exec_mock.call_args[0][:4], ("rclone", "mkdir", "--", "/remote/")
            )

    def test_aligo_mkdir(self):
        aligo = mock.Mock()
        aligo.get_folder_by_path.return_value = None
        aligo.create_folder.return_value = {"file_id": "new_id"}
        config = CloudDriveConfig(upload_adapter="aligo")
        config.aligo = aligo
        folder_id = CloudDrive.aligo_mkdir(config, "/remote")
        self.assertEqual(folder_id, "new_id")
        aligo.create_folder.assert_called_once_with(
            name="remote", check_name_mode="refuse"
        )

        aligo.reset_mock()
        aligo.get_folder_by_path.return_value = {"file_id": "1"}
        self.assertEqual(CloudDrive.aligo_mkdir(config, "/remote"), "1")
        aligo.create_folder.assert_not_called()

        config.aligo = None
        self.assertIsNone(CloudDrive.aligo_mkdir(config, "/remote"))

    def test_zip_file(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            file_path = os.path.join(tmp, "sample.txt")
            with open(file_path, "w", encoding="utf-8") as handle:
                handle.write("hello")
            zip_path = CloudDrive.zip_file(file_path)
            self.assertTrue(os.path.exists(zip_path))
            self.assertTrue(zip_path.endswith(".zip"))
            self.assertNotEqual(zip_path, file_path)

    def test_rclone_upload_file_success_and_delete(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            local_file = os.path.join(tmp, "video.mp4")
            with open(local_file, "wb") as handle:
                handle.write(b"data")
            config = CloudDriveConfig(
                enable_upload_file=True,
                rclone_path="rclone",
                remote_dir="/remote",
                after_upload_file_delete=True,
            )
            proc = _FakeProcess([b"Transferred: 1 / 1, 100%, 0 B/s, ETA 0s\n"])
            with mock.patch.object(
                CloudDrive, "rclone_mkdir", new=mock.AsyncMock(return_value=True)
            ) as mkdir_mock, mock.patch(
                "module.cloud_drive.asyncio.create_subprocess_exec",
                new=mock.AsyncMock(return_value=proc),
            ):
                result = _run(CloudDrive.rclone_upload_file(config, tmp, local_file))
            self.assertTrue(result)
            mkdir_mock.assert_awaited_once()
            self.assertEqual(config.total_upload_success_file_count, 1)
            self.assertFalse(os.path.exists(local_file))

    def test_rclone_upload_file_zip_and_progress_callback(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            local_file = os.path.join(tmp, "video.mp4")
            with open(local_file, "wb") as handle:
                handle.write(b"data")
            config = CloudDriveConfig(
                enable_upload_file=True,
                before_upload_file_zip=True,
                after_upload_file_delete=False,
            )
            proc = _FakeProcess(
                [
                    b"Transferred: 512 KiB / 1 MiB, 50%, 100 KiB/s, ETA 5s\n",
                    b"Transferred: 1 / 1, 100%, 0 B/s, ETA 0s\n",
                ]
            )
            calls = []

            async def callback(*args):
                calls.append(args)

            with mock.patch.object(
                CloudDrive, "rclone_mkdir", new=mock.AsyncMock(return_value=True)
            ), mock.patch(
                "module.cloud_drive.asyncio.create_subprocess_exec",
                new=mock.AsyncMock(return_value=proc),
            ):
                result = _run(
                    CloudDrive.rclone_upload_file(
                        config,
                        tmp,
                        local_file,
                        progress_callback=callback,
                        progress_args=("extra",),
                    )
                )
            self.assertTrue(result)
            self.assertTrue(calls)
            self.assertEqual(calls[0][-1], "extra")
            self.assertTrue(os.path.exists(local_file))

    def test_rclone_upload_file_error_returns_false(self):
        config = CloudDriveConfig(enable_upload_file=True)
        with mock.patch.object(
            CloudDrive,
            "rclone_mkdir",
            new=mock.AsyncMock(side_effect=RuntimeError("boom")),
        ):
            result = _run(CloudDrive.rclone_upload_file(config, "", "missing.mp4"))
        self.assertFalse(result)

    def test_aligo_upload_file_requires_client(self):
        config = CloudDriveConfig(upload_adapter="aligo")
        self.assertFalse(CloudDrive.aligo_upload_file(config, "/tmp", "/tmp/a"))
        self.assertFalse(_run(CloudDrive.upload_file(config, "/tmp", "/tmp/a")))

    def test_aligo_upload_file_success(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            local_file = os.path.join(tmp, "video.mp4")
            with open(local_file, "wb") as handle:
                handle.write(b"data")
            config = CloudDriveConfig(
                enable_upload_file=True,
                upload_adapter="aligo",
                remote_dir="/remote",
                after_upload_file_delete=True,
            )
            config.aligo = mock.Mock()
            config.aligo.get_folder_by_path.return_value = mock.Mock(file_id="folder")
            config.aligo.upload_files.return_value = [{"file_id": "uploaded"}]
            result = CloudDrive.aligo_upload_file(config, tmp, local_file)
            self.assertTrue(result)
            self.assertEqual(config.total_upload_success_file_count, 1)
            self.assertFalse(os.path.exists(local_file))
            self.assertEqual(config.dir_cache["/remote/"], "folder")

    def test_aligo_upload_file_zip(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            local_file = os.path.join(tmp, "video.mp4")
            with open(local_file, "wb") as handle:
                handle.write(b"data")
            config = CloudDriveConfig(
                enable_upload_file=True,
                upload_adapter="aligo",
                before_upload_file_zip=True,
                after_upload_file_delete=False,
            )
            config.aligo = mock.Mock()
            config.aligo.get_folder_by_path.return_value = mock.Mock(file_id="folder")
            config.aligo.upload_files.return_value = [{"file_id": "uploaded"}]
            result = CloudDrive.aligo_upload_file(config, tmp, local_file)
            self.assertTrue(result)
            self.assertTrue(os.path.exists(local_file))
            self.assertEqual(len([n for n in os.listdir(tmp) if n.endswith(".zip")]), 0)

    def test_aligo_upload_file_exception(self):
        config = CloudDriveConfig(upload_adapter="aligo")
        config.aligo = mock.Mock()
        config.aligo.get_folder_by_path.side_effect = RuntimeError("boom")
        result = CloudDrive.aligo_upload_file(config, "/tmp", "/tmp/a.mp4")
        self.assertFalse(result)

    def test_upload_file_dispatch(self):
        config = CloudDriveConfig(enable_upload_file=False)
        self.assertFalse(_run(CloudDrive.upload_file(config, "/tmp", "/tmp/a")))

        rclone_config = CloudDriveConfig(
            enable_upload_file=True, upload_adapter="rclone"
        )
        with mock.patch.object(
            CloudDrive,
            "rclone_upload_file",
            new=mock.AsyncMock(return_value=True),
        ) as rclone_mock:
            self.assertTrue(
                _run(CloudDrive.upload_file(rclone_config, "/tmp", "/tmp/a"))
            )
            rclone_mock.assert_awaited_once()

        aligo_config = CloudDriveConfig(enable_upload_file=True, upload_adapter="aligo")
        with mock.patch.object(
            CloudDrive, "aligo_upload_file", return_value=True
        ) as aligo_mock:
            self.assertTrue(
                _run(CloudDrive.upload_file(aligo_config, "/tmp", "/tmp/a"))
            )
            aligo_mock.assert_called_once()

        other = CloudDriveConfig(enable_upload_file=True, upload_adapter="other")
        self.assertFalse(_run(CloudDrive.upload_file(other, "/tmp", "/tmp/a")))


class RcloneArgumentHardeningTestCase(unittest.TestCase):
    def test_rclone_upload_places_options_before_argument_terminator(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            local_file = os.path.join(tmp, "-leading-dash.mp4")
            with open(local_file, "wb") as handle:
                handle.write(b"data")
            config = CloudDriveConfig(rclone_path="rclone", remote_dir="/remote")
            proc = _FakeProcess([])
            with mock.patch.object(
                CloudDrive, "rclone_mkdir", new=mock.AsyncMock(return_value=True)
            ), mock.patch(
                "module.cloud_drive.asyncio.create_subprocess_exec",
                new=mock.AsyncMock(return_value=proc),
            ) as exec_mock:
                self.assertTrue(
                    _run(CloudDrive.rclone_upload_file(config, tmp, local_file))
                )
            args = exec_mock.call_args[0]
            self.assertEqual(
                args[:6],
                (
                    "rclone",
                    "copy",
                    "--create-empty-src-dirs",
                    "--ignore-existing",
                    "--progress",
                    "--",
                ),
            )
            self.assertEqual(args[6], os.path.abspath(local_file))
