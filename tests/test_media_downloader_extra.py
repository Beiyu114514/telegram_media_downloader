"""Extra branch tests for media_downloader."""

import asyncio
import errno
import os
import tempfile
import time
import unittest
from datetime import datetime
from types import SimpleNamespace
from unittest import mock

import pyrogram

import media_downloader
from media_downloader import (
    _as_int,
    _check_download_finish,
    _cleanup_temp_files,
    _fetch_recovery_messages,
    _install_signal_handlers,
    _is_config_managed_record,
    _is_retryable_network_error,
    _move_to_download_path,
    _node_from_task_record,
    _parse_task_type,
    _record_config_key,
    _recover_chat_tasks,
    _resolve_topic_title,
    _safe_fetch_message,
    add_download_task,
    cleanup_stale_temp_files,
    download_chat_task,
    download_media,
    download_task,
    main,
    recover_orphaned_tasks,
    run_until_all_task_finish,
    save_msg_to_file,
    worker,
)
from module import flood_wait, task_store
from module.app import ChatDownloadConfig, DownloadStatus, TaskNode, TaskType
from module.cloud_drive import CloudDriveConfig
from module.pyrogram_extension import reset_download_cache

from .test_common import MockMessage, MockVideo


class _ClientBase:
    def stop_transmission(self):
        """No-op"""


def _reset_app(tmp_dir: str):
    app = media_downloader.app
    app.is_running = True
    app.chat_download_config = {}
    app.save_path = os.path.join(tmp_dir, "downloads")
    app.temp_save_path = os.path.join(tmp_dir, "temp")
    app.api_id = ""
    app.api_hash = ""
    app.media_types = ["video"]
    app.file_formats = {"video": ["all"], "audio": ["all"], "document": ["all"]}
    app.file_path_prefix = ["chat_title"]
    app.file_name_prefix = ["message_id", "file_name"]
    app.file_name_prefix_split = " - "
    app.date_format = "%Y_%m"
    app.hide_file_name = False
    app.enable_download_txt = False
    app.max_concurrent_chats = 0
    app.max_concurrent_transmissions = 1
    app.cloud_drive_config = CloudDriveConfig()
    app.filter_advertisement_list = []
    app.replace_advertisement_list = []
    app.caption_name_dict = {}
    app.caption_entities_dict = {}
    app.config = {}
    app.app_data = {}
    app.config_file = ""
    app.app_data_file = ""
    app.progress_save_interval = 30
    app._progress_last_save_time = time.time()
    app._progress_last_finish_count = 0
    app.restart_program = False
    app.bot_token = ""
    app.proxy = {}
    app.total_download_task = 0


def _video_message(message_id: int, chat_id: int = 900, title: str = "room"):
    return MockMessage(
        id=message_id,
        media=True,
        chat_id=chat_id,
        chat_title=title,
        date=datetime(2026, 1, 2),
        video=MockVideo(
            file_name=f"clip-{message_id}.mp4",
            mime_type="video/mp4",
            file_size=1024,
        ),
    )


async def _fetch_identity(_client, message):
    return message


class MediaDownloaderExtraTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.task_file = os.path.join(self.tmp.name, "tasks.json")
        task_store.configure(self.task_file)
        task_store.reset()
        flood_wait.clear_cooldown()
        reset_download_cache()
        _reset_app(self.tmp.name)

    def tearDown(self):
        task_store.configure(None)
        flood_wait.clear_cooldown()
        reset_download_cache()
        self.tmp.cleanup()

    def test_temp_cleanup_edge_cases(self):
        _cleanup_temp_files(None)
        with mock.patch.object(
            media_downloader.os.path, "exists", return_value=True
        ), mock.patch.object(media_downloader.os, "remove", side_effect=OSError("bad")):
            _cleanup_temp_files("/tmp/missing")

        temp_dir = os.path.join(self.tmp.name, "stale")
        os.makedirs(os.path.join(temp_dir, "empty_sub"))
        with open(os.path.join(temp_dir, "a.temp"), "wb") as handle:
            handle.write(b"1")
        media_downloader.app.temp_save_path = temp_dir
        media_downloader.app.save_path = temp_dir
        self.assertEqual(cleanup_stale_temp_files(), 0)

        media_downloader.app.save_path = os.path.join(self.tmp.name, "other")
        with mock.patch.object(
            media_downloader.os, "remove", side_effect=OSError("bad")
        ), mock.patch.object(media_downloader.os, "rmdir", side_effect=OSError("bad")):
            cleanup_stale_temp_files()

    def test_check_download_finish_mismatch_and_remove_error(self):
        path = os.path.join(self.tmp.name, "file.bin")
        with open(path, "wb") as handle:
            handle.write(b"short")
        with mock.patch.object(
            media_downloader.os, "remove", side_effect=OSError("bad")
        ):
            with self.assertRaises(pyrogram.errors.BadRequest) as ctx:
                _check_download_finish(100, path, "file.bin")
        self.assertTrue(getattr(ctx.exception, "_is_size_mismatch", False))

    def test_move_fallback_cleanup_errors(self):
        source = os.path.join(self.tmp.name, "source.bin")
        destination = os.path.join(self.tmp.name, "nested", "dest.bin")
        with open(source, "wb") as handle:
            handle.write(b"payload")
        real_replace = os.replace

        def fake_replace(src, dst):
            if os.path.abspath(src) == os.path.abspath(source):
                raise OSError("cross-device")
            return real_replace(src, dst)

        def fake_copy(src, dst):
            with open(dst, "wb") as handle:
                handle.write(b"payload")

        with mock.patch.object(
            media_downloader.os, "replace", side_effect=fake_replace
        ), mock.patch.object(
            media_downloader.shutil, "copy2", side_effect=fake_copy
        ), mock.patch.object(
            media_downloader.os, "remove", side_effect=OSError("bad")
        ):
            _move_to_download_path(source, destination)
        self.assertTrue(os.path.exists(destination))

        source2 = os.path.join(self.tmp.name, "source2.bin")
        destination2 = os.path.join(self.tmp.name, "nested2", "dest2.bin")
        with open(source2, "wb") as handle:
            handle.write(b"payload")
        with mock.patch.object(
            media_downloader.os, "replace", side_effect=OSError("bad")
        ), mock.patch.object(
            media_downloader.shutil, "copy2", side_effect=fake_copy
        ), mock.patch.object(
            media_downloader.os, "remove", side_effect=OSError("bad")
        ):
            with self.assertRaises(OSError):
                _move_to_download_path(source2, destination2)
        self.assertTrue(os.path.exists(destination2 + ".part"))

    def test_retryable_network_errors(self):
        self.assertTrue(_is_retryable_network_error(OSError(errno.EHOSTUNREACH, "x")))
        self.assertFalse(_is_retryable_network_error(ValueError("nope")))

    def test_safe_fetch_message_branches(self):
        message = _video_message(1)
        node = TaskNode(chat_id=900)
        with mock.patch(
            "media_downloader.wait_for_cooldown",
            new=mock.AsyncMock(return_value=False),
        ):
            result = asyncio.run(_safe_fetch_message(_ClientBase(), message, node))
        self.assertIsNone(result)
        self.assertEqual(node.last_download_error, "stopped")

        with mock.patch(
            "media_downloader.wait_for_cooldown",
            new=mock.AsyncMock(return_value=False),
        ):
            self.assertIsNone(asyncio.run(_safe_fetch_message(_ClientBase(), message)))

        with mock.patch(
            "media_downloader.wait_for_cooldown",
            new=mock.AsyncMock(return_value=True),
        ), mock.patch(
            "media_downloader.fetch_message",
            new=mock.AsyncMock(side_effect=ValueError("boom")),
        ):
            self.assertIs(
                asyncio.run(_safe_fetch_message(_ClientBase(), message)), message
            )

    def test_as_int_and_task_type_parsing(self):
        self.assertEqual(_as_int(None, 5), 5)
        self.assertEqual(_as_int(True, 5), 5)
        self.assertEqual(_as_int("abc", 5), 5)
        self.assertEqual(_as_int("12"), 12)
        self.assertEqual(_parse_task_type(TaskType.Forward), TaskType.Forward)
        self.assertEqual(_parse_task_type(1), TaskType.Download)
        self.assertEqual(_parse_task_type(999), TaskType.Download)
        self.assertEqual(_parse_task_type("Forward"), TaskType.Forward)
        self.assertEqual(_parse_task_type("2"), TaskType.Forward)
        self.assertEqual(_parse_task_type("bad"), TaskType.Download)
        self.assertEqual(_parse_task_type(object()), TaskType.Download)
        record = {"node": {"chat_id": 1, "task_type": "Forward"}, "source": "bot"}
        node = _node_from_task_record(record)
        self.assertEqual(node.task_type, TaskType.Forward)
        self.assertTrue(node.config_key.startswith("__recovered_bot__"))
        self.assertEqual(_record_config_key({"chat_id": 9}), 9)

    def test_config_managed_record(self):
        cfg = ChatDownloadConfig()
        cfg.chat_id = 123
        media_downloader.app.chat_download_config = {"key1": cfg, 456: cfg}
        self.assertFalse(_is_config_managed_record({"source": "bot"}))
        self.assertTrue(
            _is_config_managed_record(
                {"source": "config", "config_key": "key1", "chat_id": 1}
            )
        )
        self.assertTrue(
            _is_config_managed_record(
                {"source": "config", "config_key": "456", "chat_id": 1}
            )
        )
        self.assertTrue(
            _is_config_managed_record(
                {"source": "config", "config_key": "missing", "chat_id": 123}
            )
        )
        self.assertFalse(
            _is_config_managed_record(
                {"source": "config", "config_key": "missing", "chat_id": 999}
            )
        )

    def test_fetch_recovery_messages_branches(self):
        self.assertEqual(
            asyncio.run(_fetch_recovery_messages(_ClientBase(), 1, [])), []
        )
        with mock.patch(
            "media_downloader.wait_for_cooldown",
            new=mock.AsyncMock(return_value=False),
        ):
            self.assertIsNone(
                asyncio.run(_fetch_recovery_messages(_ClientBase(), 1, [1]))
            )

        class ErrorClient:
            async def get_messages(self, **_kwargs):
                raise ValueError("bad")

        with mock.patch(
            "media_downloader.wait_for_cooldown",
            new=mock.AsyncMock(return_value=True),
        ):
            self.assertIsNone(
                asyncio.run(_fetch_recovery_messages(ErrorClient(), 1, [1]))
            )

        class NoneClient:
            async def get_messages(self, **_kwargs):
                return None

        class SingleClient:
            async def get_messages(self, **_kwargs):
                return SimpleNamespace(id=5, empty=False)

        with mock.patch(
            "media_downloader.wait_for_cooldown",
            new=mock.AsyncMock(return_value=True),
        ):
            self.assertEqual(
                asyncio.run(_fetch_recovery_messages(NoneClient(), 1, [1])), []
            )
            self.assertEqual(
                len(asyncio.run(_fetch_recovery_messages(SingleClient(), 1, [1]))),
                1,
            )

    def test_recover_chat_tasks_branches(self):
        cfg = ChatDownloadConfig()
        cfg.ids_to_retry = [1]
        node = TaskNode(chat_id=900, config_key=900)
        task_store.mark_pending(900, 1, node=node)
        task_store.mark_pending(900, 2, node=node)
        with mock.patch(
            "media_downloader._fetch_recovery_messages",
            new=mock.AsyncMock(return_value=None),
        ):
            processed = asyncio.run(_recover_chat_tasks(_ClientBase(), node, cfg))
        self.assertEqual(processed, set())
        self.assertEqual(
            task_store.get_task(900, 2)["status"], task_store.TASK_STATUS_PENDING
        )

        cfg2 = ChatDownloadConfig()
        cfg2.ids_to_retry = [1]
        processed = asyncio.run(_recover_chat_tasks(_ClientBase(), node, cfg2))
        self.assertEqual(processed, set())

        cfg_all = ChatDownloadConfig()
        cfg_all.ids_to_retry = [1, 2]
        processed = asyncio.run(_recover_chat_tasks(_ClientBase(), node, cfg_all))
        self.assertEqual(processed, set())

        cfg_neg = ChatDownloadConfig()
        task_store.mark_pending(900, -1, node=node)
        processed = asyncio.run(_recover_chat_tasks(_ClientBase(), node, cfg_neg))
        self.assertEqual(processed, set())

        task_store.mark_pending(900, 3, node=node)
        cfg3 = ChatDownloadConfig()
        cfg3.ids_to_retry = [1]
        with mock.patch(
            "media_downloader._fetch_recovery_messages",
            new=mock.AsyncMock(return_value=[_video_message(3, chat_id=900)]),
        ), mock.patch(
            "media_downloader.add_download_task",
            new=mock.AsyncMock(return_value=False),
        ):
            asyncio.run(_recover_chat_tasks(_ClientBase(), node, cfg3))
        self.assertEqual(
            task_store.get_task(900, 3)["status"], task_store.TASK_STATUS_SKIPPED
        )

    def test_recover_orphaned_tasks_branches(self):
        bot_node = TaskNode(chat_id=777, task_id=1, bot=object())
        task_store.mark_pending(777, -1, node=bot_node)
        task_store.mark_pending(778, -1, node=bot_node)
        task_store.mark_pending(778, 5, node=bot_node)
        with mock.patch(
            "media_downloader._fetch_recovery_messages",
            new=mock.AsyncMock(return_value=[_video_message(5, chat_id=778)]),
        ), mock.patch(
            "media_downloader.add_download_task",
            new=mock.AsyncMock(return_value=False),
        ):
            recovered = asyncio.run(recover_orphaned_tasks(_ClientBase()))
        self.assertEqual(recovered, 0)
        self.assertEqual(
            task_store.get_task(778, 5)["status"], task_store.TASK_STATUS_SKIPPED
        )

    def test_add_task_empty_and_save_msg_skip(self):
        node = TaskNode(chat_id=900, task_id=1)
        empty = _video_message(1)
        empty.empty = True
        self.assertFalse(asyncio.run(add_download_task(empty, node)))

        message = MockMessage(
            id=5,
            dis_chat=True,
            chat=SimpleNamespace(chat_id=1, title="Chat"),
            date=datetime(2023, 1, 1),
            text="hello",
        )
        with mock.patch("media_downloader._is_exist", return_value=True):
            result = asyncio.run(save_msg_to_file(media_downloader.app, 1, message))
        self.assertEqual(result, (DownloadStatus.SkipDownload, None))

    def test_download_task_txt_skip_and_cloud_upload(self):
        node = TaskNode(chat_id=900, task_id=1, bot=object())
        message = MockMessage(
            id=10,
            media=None,
            text="hello",
            chat_id=900,
            chat_title="room",
            date=datetime(2026, 1, 2),
        )
        media_downloader.app.enable_download_txt = True
        media_downloader.app.hide_file_name = True
        media_downloader.app.upload_file = mock.AsyncMock(return_value=True)
        with mock.patch(
            "media_downloader.download_media",
            new=mock.AsyncMock(return_value=(DownloadStatus.SuccessDownload, None)),
        ), mock.patch(
            "media_downloader.save_msg_to_file",
            new=mock.AsyncMock(
                return_value=(DownloadStatus.SuccessDownload, "/tmp/a.txt")
            ),
        ), mock.patch(
            "media_downloader.upload_telegram_chat", new=mock.AsyncMock()
        ), mock.patch(
            "media_downloader.report_bot_download_status", new=mock.AsyncMock()
        ), mock.patch(
            "media_downloader.os.path.getsize", return_value=10
        ):
            asyncio.run(download_task(_ClientBase(), message, node))
        media_downloader.app.upload_file.assert_awaited_once()
        self.assertEqual(node.upload_success_count, 1)
        record = task_store.get_task(900, 10)
        self.assertEqual(record["status"], task_store.TASK_STATUS_COMPLETED)

        node2 = TaskNode(chat_id=900, task_id=2, bot=object())
        message2 = _video_message(11)
        with mock.patch(
            "media_downloader.download_media",
            new=mock.AsyncMock(return_value=(DownloadStatus.SkipDownload, None)),
        ), mock.patch(
            "media_downloader.upload_telegram_chat", new=mock.AsyncMock()
        ), mock.patch(
            "media_downloader.report_bot_download_status", new=mock.AsyncMock()
        ):
            asyncio.run(download_task(_ClientBase(), message2, node2))
        self.assertEqual(
            task_store.get_task(900, 11)["status"], task_store.TASK_STATUS_SKIPPED
        )

    def test_download_media_early_returns_and_format_skip(self):
        node = TaskNode(chat_id=900, task_id=1)
        node.is_stop_transmission = True
        status, file_name = asyncio.run(
            download_media(
                _ClientBase(),
                _video_message(20),
                ["video"],
                {"video": ["all"]},
                node,
            )
        )
        self.assertEqual((status, file_name), (DownloadStatus.FailedDownload, None))

        stub_msg = _video_message(21)
        stub_msg.video = None
        stub_msg.media = True
        with mock.patch(
            "media_downloader._safe_fetch_message",
            new=mock.AsyncMock(return_value=None),
        ) as fetch_mock:
            status, _ = asyncio.run(
                download_media(
                    _ClientBase(),
                    stub_msg,
                    ["video"],
                    {"video": ["all"]},
                    TaskNode(chat_id=900, task_id=2),
                )
            )
        self.assertEqual(status, DownloadStatus.FailedDownload)
        fetch_mock.assert_awaited_once()

        message = _video_message(22)
        message.video.mime_type = "video/mov"
        with mock.patch("media_downloader.fetch_message", new=_fetch_identity):
            status, _ = asyncio.run(
                download_media(
                    _ClientBase(),
                    message,
                    ["video"],
                    {"video": ["mp4"]},
                    TaskNode(chat_id=900, task_id=3),
                )
            )
        self.assertEqual(status, DownloadStatus.SkipDownload)

        with mock.patch(
            "media_downloader._get_media_meta",
            new=mock.AsyncMock(return_value=("file.mp4", "", None)),
        ), mock.patch("media_downloader.fetch_message", new=_fetch_identity):
            status, _ = asyncio.run(
                download_media(
                    _ClientBase(),
                    _video_message(23),
                    ["video"],
                    {"video": ["all"]},
                    TaskNode(chat_id=900, task_id=4),
                )
            )
        self.assertEqual(status, DownloadStatus.FailedDownload)

        with mock.patch(
            "media_downloader.fetch_message", new=_fetch_identity
        ), mock.patch(
            "media_downloader.wait_for_cooldown",
            new=mock.AsyncMock(return_value=False),
        ):
            node = TaskNode(chat_id=900, task_id=5)
            status, _ = asyncio.run(
                download_media(
                    _ClientBase(),
                    _video_message(24),
                    ["video"],
                    {"video": ["all"]},
                    node,
                )
            )
        self.assertEqual(status, DownloadStatus.FailedDownload)
        self.assertEqual(node.last_download_error, "stopped")

    def test_download_media_success_with_backup_remove_error(self):
        message = _video_message(30)
        expected = os.path.join(
            media_downloader.app.save_path,
            "room",
            "30 - clip-30.mp4",
        )
        os.makedirs(os.path.dirname(expected), exist_ok=True)
        with open(expected, "wb") as handle:
            handle.write(b"old")

        class Client(_ClientBase):
            async def download_media(self, _message, file_name=None, **_kwargs):
                os.makedirs(os.path.dirname(file_name), exist_ok=True)
                with open(file_name, "wb") as handle:
                    handle.write(b"x" * 1024)
                return file_name

        with mock.patch(
            "media_downloader.fetch_message", new=_fetch_identity
        ), mock.patch.object(media_downloader.os, "remove", side_effect=OSError("bad")):
            status, file_name = asyncio.run(
                download_media(
                    Client(),
                    message,
                    ["video"],
                    {"video": ["all"]},
                    TaskNode(chat_id=900, task_id=1),
                )
            )
        self.assertEqual(status, DownloadStatus.SuccessDownload)
        self.assertEqual(file_name, expected)

    def test_download_media_stopped_during_download(self):
        node = TaskNode(chat_id=900, task_id=1)

        class Client(_ClientBase):
            async def download_media(self, _message, **_kwargs):
                node.is_stop_transmission = True
                return None

        with mock.patch("media_downloader.fetch_message", new=_fetch_identity):
            status, _ = asyncio.run(
                download_media(
                    Client(),
                    _video_message(31),
                    ["video"],
                    {"video": ["all"]},
                    node,
                )
            )
        self.assertEqual(status, DownloadStatus.FailedDownload)
        self.assertEqual(node.last_download_error, "stopped")

    def test_download_media_retry_stop_and_refetch_failure(self):
        class BadRequestClient(_ClientBase):
            def __init__(self, size_mismatch=False):
                self.size_mismatch = size_mismatch

            async def download_media(self, *_args, **_kwargs):
                err = pyrogram.errors.exceptions.bad_request_400.BadRequest()
                if self.size_mismatch:
                    err._is_size_mismatch = True
                raise err

        with mock.patch(
            "media_downloader.fetch_message", new=_fetch_identity
        ), mock.patch(
            "media_downloader.sleep_with_stop",
            new=mock.AsyncMock(return_value=False),
        ):
            node = TaskNode(chat_id=900, task_id=1)
            status, _ = asyncio.run(
                download_media(
                    BadRequestClient(size_mismatch=True),
                    _video_message(40),
                    ["video"],
                    {"video": ["all"]},
                    node,
                )
            )
        self.assertEqual(status, DownloadStatus.FailedDownload)
        self.assertEqual(node.last_download_error, "stopped")

        with mock.patch(
            "media_downloader.fetch_message", new=_fetch_identity
        ), mock.patch(
            "media_downloader._safe_fetch_message",
            new=mock.AsyncMock(return_value=None),
        ), mock.patch(
            "media_downloader.sleep_with_stop",
            new=mock.AsyncMock(return_value=True),
        ):
            status, _ = asyncio.run(
                download_media(
                    BadRequestClient(),
                    _video_message(41),
                    ["video"],
                    {"video": ["all"]},
                    TaskNode(chat_id=900, task_id=2),
                )
            )
        self.assertEqual(status, DownloadStatus.FailedDownload)

    def test_download_media_timeout_stop_and_network_errors(self):
        class TimeoutClient(_ClientBase):
            async def download_media(self, *_args, **_kwargs):
                raise TypeError

        with mock.patch(
            "media_downloader.fetch_message", new=_fetch_identity
        ), mock.patch("media_downloader.RETRY_TIME_OUT", 3), mock.patch(
            "media_downloader.sleep_with_stop",
            new=mock.AsyncMock(return_value=False),
        ):
            node = TaskNode(chat_id=900, task_id=1)
            status, _ = asyncio.run(
                download_media(
                    TimeoutClient(),
                    _video_message(50),
                    ["video"],
                    {"video": ["all"]},
                    node,
                )
            )
        self.assertEqual(status, DownloadStatus.FailedDownload)
        self.assertEqual(node.last_download_error, "stopped")

        class NetworkClient(_ClientBase):
            async def download_media(self, *_args, **_kwargs):
                raise ConnectionError("reset")

        with mock.patch(
            "media_downloader.fetch_message", new=_fetch_identity
        ), mock.patch("media_downloader.RETRY_TIME_OUT", 3), mock.patch(
            "media_downloader.sleep_with_stop",
            new=mock.AsyncMock(side_effect=[True, True, False]),
        ):
            status, _ = asyncio.run(
                download_media(
                    NetworkClient(),
                    _video_message(51),
                    ["video"],
                    {"video": ["all"]},
                    TaskNode(chat_id=900, task_id=2),
                )
            )
        self.assertEqual(status, DownloadStatus.FailedDownload)

        with mock.patch(
            "media_downloader.fetch_message", new=_fetch_identity
        ), mock.patch("media_downloader.RETRY_TIME_OUT", 3), mock.patch(
            "media_downloader.sleep_with_stop",
            new=mock.AsyncMock(return_value=False),
        ):
            node = TaskNode(chat_id=900, task_id=3)
            status, _ = asyncio.run(
                download_media(
                    NetworkClient(),
                    _video_message(52),
                    ["video"],
                    {"video": ["all"]},
                    node,
                )
            )
        self.assertEqual(status, DownloadStatus.FailedDownload)
        self.assertEqual(node.last_download_error, "stopped")

    def test_download_media_backup_restore_error(self):
        message = _video_message(60)
        expected = os.path.join(
            media_downloader.app.save_path,
            "room",
            "60 - clip-60.mp4",
        )
        os.makedirs(os.path.dirname(expected), exist_ok=True)
        with open(expected, "wb") as handle:
            handle.write(b"old")

        real_replace = os.replace

        def fake_replace(src, dst):
            if str(src).endswith(".bak"):
                raise OSError("restore failed")
            return real_replace(src, dst)

        class FailClient(_ClientBase):
            async def download_media(self, *_args, **_kwargs):
                raise ValueError("boom")

        with mock.patch(
            "media_downloader.fetch_message", new=_fetch_identity
        ), mock.patch.object(media_downloader.os, "replace", side_effect=fake_replace):
            status, _ = asyncio.run(
                download_media(
                    FailClient(),
                    message,
                    ["video"],
                    {"video": ["all"]},
                    TaskNode(chat_id=900, task_id=1),
                )
            )
        self.assertEqual(status, DownloadStatus.FailedDownload)
        self.assertTrue(os.path.exists(expected + ".bak"))

    def test_worker_stopped_client_and_inner_error(self):
        node = TaskNode(chat_id=900, task_id=1)
        node.is_stop_transmission = True
        message = _video_message(70)
        calls = {"n": 0}

        async def queue_get():
            calls["n"] += 1
            if calls["n"] == 1:
                return message, node
            media_downloader.app.is_running = False
            raise RuntimeError("closed")

        with mock.patch("media_downloader.queue.get", new=queue_get):
            asyncio.run(worker(None))
        self.assertEqual(
            task_store.get_task(900, 70)["status"], task_store.TASK_STATUS_SKIPPED
        )

        media_downloader.app.is_running = True
        node2 = TaskNode(chat_id=900, task_id=2)
        node2.client = _ClientBase()
        calls["n"] = 0
        message2 = _video_message(71)

        async def queue_get2():
            calls["n"] += 1
            if calls["n"] == 1:
                return message2, node2
            media_downloader.app.is_running = False
            raise RuntimeError("closed")

        with mock.patch("media_downloader.queue.get", new=queue_get2), mock.patch(
            "media_downloader.download_task", new=mock.AsyncMock()
        ) as download_mock:
            asyncio.run(worker(None))
        download_mock.assert_awaited_once()

        # exception when node is stopped and set_download_id fails
        media_downloader.app.is_running = True
        node3 = TaskNode(chat_id=900, task_id=3)
        node3.is_stop_transmission = False
        node3._counted_message_ids = None
        calls["n"] = 0

        async def queue_get3():
            calls["n"] += 1
            if calls["n"] == 1:
                return _video_message(72), node3
            media_downloader.app.is_running = False
            raise RuntimeError("closed")

        def fail_download(*_args, **_kwargs):
            node3.is_stop_transmission = True
            raise RuntimeError("boom")

        with mock.patch("media_downloader.queue.get", new=queue_get3), mock.patch(
            "media_downloader.download_task", new=fail_download
        ), mock.patch.object(
            media_downloader.app,
            "set_download_id",
            side_effect=RuntimeError("inner"),
        ):
            asyncio.run(worker(None))

    def test_resolve_topic_title_existing_and_stopped(self):
        cfg = ChatDownloadConfig()
        cfg.topic_title = "Existing"
        node = TaskNode(chat_id=-1001)
        asyncio.run(_resolve_topic_title(_ClientBase(), node, cfg))
        self.assertEqual(node.topic_title, "Existing")

        cfg2 = ChatDownloadConfig()
        cfg2.download_filter = "topic_id == 10"
        node2 = TaskNode(chat_id=-1001)
        with mock.patch(
            "media_downloader.wait_for_cooldown",
            new=mock.AsyncMock(return_value=False),
        ):
            asyncio.run(_resolve_topic_title(_ClientBase(), node2, cfg2))
        self.assertIsNone(node2.topic_title)

    def test_download_chat_task_branches(self):
        cfg = ChatDownloadConfig()
        cfg.chat_id = 900
        cfg.ids_to_retry_dict[1] = True
        media_downloader.app.chat_download_config[900] = cfg
        media_downloader.app.filter_advertisement_list = ["spam"]
        messages = [
            _video_message(1, chat_id=900),
            _video_message(2, chat_id=900),
            _video_message(3, chat_id=900),
            _video_message(4, chat_id=900),
        ]
        messages[1].caption = "spam buy now"
        messages[1].media_group_id = "g1"
        messages[2].caption = "normal caption"
        messages[3].caption = "other"
        messages[3].media_group_id = "g2"
        media_downloader.app.download_filter = mock.Mock()
        media_downloader.app.download_filter.eval_with_meta_data.return_value = False
        cfg.download_filter = "filter"

        async def history(*_args, **_kwargs):
            for item in messages:
                yield item

        with mock.patch(
            "media_downloader.get_chat_history_v2", side_effect=history
        ), mock.patch(
            "media_downloader._resolve_topic_title", new=mock.AsyncMock()
        ), mock.patch(
            "media_downloader._recover_chat_tasks",
            new=mock.AsyncMock(return_value={3}),
        ), mock.patch(
            "media_downloader.upload_telegram_chat", new=mock.AsyncMock()
        ) as upload_mock, mock.patch(
            "media_downloader.add_download_task", new=mock.AsyncMock(return_value=True)
        ), mock.patch(
            "media_downloader.set_meta_data"
        ):
            asyncio.run(
                download_chat_task(
                    _ClientBase(), cfg, TaskNode(chat_id=900, task_id=1, config_key=900)
                )
            )
        self.assertGreaterEqual(upload_mock.await_count, 2)

    def test_download_single_chat_exception_and_run_loop(self):
        async def failing_chat(*_args, **_kwargs):
            raise RuntimeError("bad")

        cfg = ChatDownloadConfig()
        media_downloader.app.chat_download_config = {1: cfg}
        with mock.patch("media_downloader.download_chat_task", new=failing_chat):
            asyncio.run(media_downloader._download_single_chat(_ClientBase(), 1, cfg))
        self.assertTrue(cfg.need_check)

        cfg.need_check = False
        cfg.total_task = 1
        cfg.finish_task = 0
        media_downloader.app.chat_download_config = {1: cfg}
        media_downloader.app.bot_token = ""
        media_downloader.app.restart_program = False

        async def fake_sleep(_seconds):
            cfg.need_check = True
            cfg.total_task = 1
            cfg.finish_task = 1

        with mock.patch(
            "media_downloader.asyncio.sleep",
            new=mock.AsyncMock(side_effect=fake_sleep),
        ) as sleep_mock:
            asyncio.run(run_until_all_task_finish())
        sleep_mock.assert_awaited_once()

    def test_signal_handler_error_and_main_branches(self):
        with mock.patch.object(
            media_downloader.signal, "signal", side_effect=ValueError("bad")
        ):
            _install_signal_handlers()

        media_downloader.app.bot_token = "token"
        media_downloader.app.proxy = {}
        fake_loop = mock.Mock()

        def fake_run(coro):
            return asyncio.run(coro)

        def fake_create(coro):
            coro.close()
            return mock.Mock()

        fake_loop.run_until_complete.side_effect = fake_run
        fake_loop.create_task.side_effect = fake_create
        with mock.patch.object(media_downloader.app, "loop", fake_loop), mock.patch(
            "media_downloader.HookClient", return_value=mock.Mock()
        ), mock.patch.object(media_downloader.app, "pre_run"), mock.patch(
            "media_downloader.cleanup_stale_temp_files"
        ), mock.patch(
            "media_downloader.init_web"
        ), mock.patch(
            "media_downloader.set_max_concurrent_transmissions"
        ), mock.patch(
            "media_downloader.start_server", new=mock.AsyncMock()
        ), mock.patch(
            "media_downloader.stop_server", new=mock.AsyncMock()
        ), mock.patch(
            "media_downloader.download_all_chat", new=mock.AsyncMock()
        ), mock.patch(
            "media_downloader.recover_orphaned_tasks",
            new=mock.AsyncMock(side_effect=RuntimeError("recover")),
        ), mock.patch(
            "media_downloader.start_download_bot", new=mock.AsyncMock()
        ) as start_bot_mock, mock.patch(
            "media_downloader.stop_download_bot", new=mock.AsyncMock()
        ) as stop_bot_mock, mock.patch(
            "media_downloader._exec_loop"
        ), mock.patch.object(
            media_downloader.app,
            "update_config",
            side_effect=RuntimeError("save"),
        ), mock.patch(
            "media_downloader.check_for_updates",
            side_effect=RuntimeError("update"),
        ), mock.patch(
            "media_downloader.logger"
        ), mock.patch(
            "media_downloader.state_db.configure_db"
        ), mock.patch(
            "media_downloader.task_store.configure_sqlite"
        ), mock.patch(
            "media_downloader.sync_engine.mark_interrupted_jobs"
        ):
            main()
        start_bot_mock.assert_awaited_once()
        stop_bot_mock.assert_awaited_once()

    def test_fetch_recovery_messages_chunks_over_200(self):
        calls = []

        class ChunkClient:
            async def get_messages(self, chat_id, message_ids):
                calls.append((chat_id, len(message_ids)))
                return [SimpleNamespace(id=mid, empty=False) for mid in message_ids]

        with mock.patch(
            "media_downloader.wait_for_cooldown",
            new=mock.AsyncMock(return_value=True),
        ):
            msgs = asyncio.run(
                _fetch_recovery_messages(ChunkClient(), -100123, list(range(1, 451)))
            )
        self.assertEqual(len(msgs), 450)
        self.assertEqual(calls, [(-100123, 200), (-100123, 200), (-100123, 50)])

    def test_recover_chat_tasks_chunks_and_schedules_retry_on_partial_failure(self):
        cfg = ChatDownloadConfig()
        cfg.chat_id = 910
        node = TaskNode(chat_id=910, config_key=910)
        with task_store.batch(max_ops=500, max_interval=60):
            for mid in range(1, 451):
                task_store.mark_pending(910, mid, node=node)

        chunk_sizes = []

        async def partial_fetch(_client, _chat_id, message_ids, node=None):
            _ = node
            chunk_sizes.append(len(message_ids))
            if len(chunk_sizes) == 2:
                return None
            return [_video_message(mid, chat_id=910) for mid in message_ids]

        with mock.patch(
            "media_downloader._fetch_recovery_messages", side_effect=partial_fetch
        ), mock.patch(
            "media_downloader.add_download_task",
            new=mock.AsyncMock(return_value=True),
        ) as add_mock, mock.patch(
            "media_downloader._schedule_recovery_retry"
        ) as retry_mock:
            processed = asyncio.run(_recover_chat_tasks(_ClientBase(), node, cfg))

        self.assertEqual(chunk_sizes, [200, 200])
        self.assertEqual(len(processed), 200)
        self.assertEqual(add_mock.await_count, 200)
        retry_mock.assert_called_once()
        self.assertEqual(
            task_store.get_task(910, 201)["status"], task_store.TASK_STATUS_PENDING
        )
        self.assertEqual(task_store.get_task(910, 201)["recovery_count"], 1)
        self.assertEqual(
            task_store.get_task(910, 450)["status"], task_store.TASK_STATUS_PENDING
        )

    def test_worker_stale_generation_warns_and_schedules_retry_when_orphaned(self):
        from module import download_stat

        node = TaskNode(chat_id=920, task_id=1, config_key=920)
        msg = _video_message(7, chat_id=920)
        qkey = media_downloader._queue_key(920, 7)
        task_store.mark_pending(920, 7, node=node)
        download_stat.reset_task_stat(920, 7)

        async def _run():
            old_q = media_downloader.queue
            media_downloader.queue = asyncio.Queue()
            with media_downloader._queue_lock:
                media_downloader._task_generations[qkey] = 2
                media_downloader._queued_entries.pop(qkey, None)
                media_downloader._active_worker_tasks.discard(qkey)
            await media_downloader.queue.put((msg, node, 1))
            orig_running = media_downloader.app.is_running
            media_downloader.app.is_running = True

            async def stop_after_pop(_msg, _node):
                raise AssertionError("stale item must not be downloaded")

            try:
                with mock.patch(
                    "media_downloader._schedule_recovery_retry"
                ) as retry_mock, mock.patch(
                    "media_downloader.download_task",
                    side_effect=stop_after_pop,
                ), mock.patch.object(
                    media_downloader.queue,
                    "get",
                    side_effect=[
                        (msg, node, 1),
                        asyncio.CancelledError(),
                    ],
                ):
                    try:
                        await media_downloader.worker(_ClientBase())
                    except asyncio.CancelledError:
                        pass
                retry_mock.assert_called_once()
            finally:
                media_downloader.app.is_running = orig_running
                media_downloader.queue = old_q
                with media_downloader._queue_lock:
                    media_downloader._task_generations.pop(qkey, None)

        asyncio.run(_run())

    def test_download_single_chat_error_sets_last_error_and_reports_stopped(self):
        from module.web import chats as chats_service
        from module.web import service as web_service

        async def failing_chat(*_args, **_kwargs):
            raise RuntimeError("floodboom")

        cfg = ChatDownloadConfig()
        cfg.chat_id = 930
        media_downloader.app.chat_download_config = {930: cfg}
        with mock.patch("media_downloader.download_chat_task", new=failing_chat):
            asyncio.run(media_downloader._download_single_chat(_ClientBase(), 930, cfg))
        self.assertTrue(cfg.need_check)
        self.assertEqual(cfg.last_error, "floodboom")
        self.assertEqual(chats_service._chat_status(cfg), "stopped")
        counts = web_service._collect_chat_counts(media_downloader.app)
        self.assertEqual(counts["stopped"], 1)
        self.assertEqual(counts["completed"], 0)

        # Restarting an errored chat clears last_error and creates a new scan task.
        async def _check_restart():
            with mock.patch(
                "media_downloader._download_single_chat",
                new=mock.AsyncMock(),
            ):
                task = media_downloader._start_chat_runtime(_ClientBase(), 930, cfg)
                self.assertIsNotNone(task)
                self.assertEqual(cfg.last_error, "")
                await task

        asyncio.run(_check_restart())

    def test_recover_orphaned_tasks_skips_deleted_config_records(self):
        media_downloader.app.chat_download_config = {}
        stale_cfg = TaskNode(chat_id=-100999, config_key=-100999)
        task_store.mark_pending(-100999, 10, node=stale_cfg)
        bot_node = TaskNode(chat_id=777, task_id=2, bot=object())
        task_store.mark_pending(777, 11, node=bot_node)

        with mock.patch(
            "media_downloader._fetch_recovery_messages",
            new=mock.AsyncMock(return_value=[_video_message(11, chat_id=777)]),
        ) as fetch_mock, mock.patch(
            "media_downloader.add_download_task",
            new=mock.AsyncMock(return_value=True),
        ) as add_mock:
            recovered = asyncio.run(recover_orphaned_tasks(_ClientBase()))

        self.assertEqual(recovered, 1)
        self.assertEqual(fetch_mock.await_count, 1)
        self.assertEqual(fetch_mock.call_args.args[1], 777)
        self.assertEqual(add_mock.await_count, 1)
        # Leftover config task was NOT re-enqueued.
        self.assertEqual(
            task_store.get_task(-100999, 10)["status"], task_store.TASK_STATUS_PENDING
        )

    def test_worker_and_download_task_skip_reinsert_when_config_deleted(self):
        node = TaskNode(chat_id=940, task_id=1, config_key=940)
        node._config_deleted = True
        node.stop_transmission()
        msg = _video_message(12, chat_id=940)

        async def _run_worker():
            old_q = media_downloader.queue
            media_downloader.queue = asyncio.Queue()
            orig_running = media_downloader.app.is_running
            media_downloader.app.is_running = True
            try:
                with mock.patch.object(
                    media_downloader.queue,
                    "get",
                    side_effect=[(msg, node, 1), asyncio.CancelledError()],
                ):
                    try:
                        await media_downloader.worker(_ClientBase())
                    except asyncio.CancelledError:
                        pass
            finally:
                media_downloader.app.is_running = orig_running
                media_downloader.queue = old_q

        asyncio.run(_run_worker())
        self.assertIsNone(task_store.get_task(940, 1))

        # Active download_task returning after config deletion must not persist a row.
        with mock.patch(
            "media_downloader.download_media",
            new=mock.AsyncMock(return_value=(DownloadStatus.Paused, None)),
        ):
            asyncio.run(media_downloader.download_task(_ClientBase(), msg, node))
        self.assertIsNone(task_store.get_task(940, 1))
