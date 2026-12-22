"""Additional tests for module.app."""

import asyncio
import os
import tempfile
import unittest
from unittest import mock

from module import app as app_module
from module.app import (
    Application,
    ChatDownloadConfig,
    DownloadStatus,
    ForwardStatus,
    LimitCall,
    QueryHandler,
    QueryHandlerStr,
    TaskNode,
    TaskType,
    get_config,
)
from utils.meta_data import MetaData


def _run(coro):
    return asyncio.run(coro)


class TaskNodeTestCase(unittest.TestCase):
    def test_skip_msg_id(self):
        node = TaskNode(1, start_offset_id=5, end_offset_id=10)
        self.assertTrue(node.skip_msg_id(4))
        self.assertFalse(node.skip_msg_id(5))
        self.assertTrue(node.skip_msg_id(11))
        self.assertFalse(node.skip_msg_id(10))
        node = TaskNode(1)
        self.assertFalse(node.skip_msg_id(1))

    def test_is_finish_and_stats(self):
        node = TaskNode(1)
        self.assertFalse(node.is_finish())
        node.is_running = True
        node.total_task = 2
        node.total_download_task = 2
        self.assertTrue(node.is_finish())
        node.task_type = TaskType.ListenForward
        self.assertFalse(node.is_finish())
        node.stop_transmission()
        self.assertTrue(node.is_stop_transmission)
        self.assertTrue(node.is_finish())

        node = TaskNode(1)
        node.stat(DownloadStatus.SuccessDownload)
        node.stat(DownloadStatus.SkipDownload)
        node.stat(DownloadStatus.FailedDownload)
        self.assertEqual(node.success_download_task, 1)
        self.assertEqual(node.skip_download_task, 1)
        self.assertEqual(node.failed_download_task, 1)
        self.assertEqual(node.total_download_task, 3)

        node.stat_forward(ForwardStatus.SuccessForward, 2)
        node.stat_forward(ForwardStatus.SkipForward)
        node.stat_forward(ForwardStatus.FailedForward)
        self.assertEqual(node.success_forward_task, 2)
        self.assertEqual(node.skip_forward_task, 1)
        self.assertEqual(node.failed_forward_task, 1)

    def test_can_reply(self):
        node = TaskNode(1)
        node.last_reply_time = 100
        with mock.patch.object(app_module.time, "time", return_value=102):
            self.assertTrue(node.can_reply())
        with mock.patch.object(app_module.time, "time", return_value=102.5):
            self.assertFalse(node.can_reply())

    def test_limit_call_wait(self):
        node = TaskNode(1)
        node.is_stop_transmission = True
        _run(LimitCall(max_limit_call_times=1).wait(node))

        node = TaskNode(1)
        limit = LimitCall(max_limit_call_times=1, last_call_time=0)
        with mock.patch.object(app_module.time, "monotonic", return_value=100):
            _run(limit.wait(node))
        self.assertEqual(limit.limit_call_times, 1)
        self.assertEqual(limit.last_call_time, 100)

        node = TaskNode(1)
        limit = LimitCall(max_limit_call_times=0, last_call_time=100)

        async def fake_sleep(_seconds):
            node.is_stop_transmission = True

        with mock.patch.object(
            app_module.time, "monotonic", return_value=101
        ), mock.patch.object(app_module.asyncio, "sleep", new=fake_sleep):
            _run(limit.wait(node))

    def test_query_handler_str_and_get_config(self):
        self.assertEqual(
            QueryHandlerStr.get_str(QueryHandler.StopDownload.value),
            "stop_download",
        )
        self.assertEqual(get_config({"a": 1}, "a", 0, int), 1)
        self.assertEqual(get_config({"a": "x"}, "a", 0, int, verbose=False), 0)
        self.assertEqual(get_config({}, "a", 0, int, verbose=True), 0)


class ApplicationConfigTestCase(unittest.TestCase):
    def _base_config(self, **kwargs):
        config = {
            "api_id": 1,
            "api_hash": "hash",
            "media_types": ["video"],
            "file_formats": {"video": ["all"]},
        }
        config.update(kwargs)
        return config

    def test_assign_config_full_options(self):
        app = Application("", "")
        config = self._base_config(
            save_path="/root/media",
            temp_save_path="/root/tmp",
            proxy={"http": "proxy"},
            restart_program=True,
            file_path_prefix=["media_type"],
            file_name_prefix=["file_name"],
            upload_drive={
                "enable_upload_file": True,
                "rclone_path": "/bin/rclone",
                "remote_dir": "/remote",
                "before_upload_file_zip": True,
                "after_upload_file_delete": True,
                "upload_adapter": "aligo",
            },
            max_concurrent_chats="bad",
            language="invalid",
            group_add_advertisement={"1": "ad"},
            forward_limit="abc",
        )
        app.assign_config(config)
        self.assertEqual(app.temp_save_path, "/root/tmp")
        self.assertEqual(app.proxy, {"http": "proxy"})
        self.assertTrue(app.restart_program)
        self.assertTrue(app.cloud_drive_config.enable_upload_file)
        self.assertEqual(app.cloud_drive_config.rclone_path, "/bin/rclone")
        self.assertEqual(app.cloud_drive_config.remote_dir, "/remote")
        self.assertTrue(app.cloud_drive_config.before_upload_file_zip)
        self.assertTrue(app.cloud_drive_config.after_upload_file_delete)
        self.assertEqual(app.cloud_drive_config.upload_adapter, "aligo")
        self.assertEqual(app.max_concurrent_chats, 0)
        self.assertEqual(app.group_add_advertisement, {"1": "ad"})
        self.assertEqual(app.date_format, "%Y_%m")
        self.assertEqual(app.forward_limit_call.max_limit_call_times, 33)

        app.assign_config(self._base_config(forward_limit="5"))
        self.assertEqual(app.forward_limit_call.max_limit_call_times, 5)

        with mock.patch.object(app_module, "datetime", side_effect=ValueError("bad")):
            app.assign_config(self._base_config(date_format="%Y"))
        self.assertEqual(app.date_format, "%Y_%m")

    def test_assign_config_legacy_chat_id_and_app_data(self):
        app = Application("", "")
        config = self._base_config(
            chat_id=123,
            topic_title="News",
            ids_to_retry=[1, 2],
            last_read_message_id=10,
            download_filter={123: "topic_id == 1"},
        )
        app.assign_config(config)
        cfg = app.chat_download_config[123]
        self.assertEqual(cfg.ids_to_retry, [1, 2])
        self.assertTrue(cfg.ids_to_retry_dict[1])
        self.assertEqual(cfg.last_read_message_id, 10)
        self.assertEqual(cfg.topic_title, "News")
        self.assertEqual(cfg.download_filter, "topic_id == 1")
        self.assertEqual(app.config["chat"][0]["download_filter"], "topic_id == 1")

        app.app_data = {"ids_to_retry": [3, 4]}
        app.assign_app_data(app.app_data)
        self.assertEqual(cfg.ids_to_retry, [3, 4])
        self.assertTrue(cfg.ids_to_retry_dict[4])
        self.assertNotIn("ids_to_retry", app.app_data)

    def test_upload_file(self):
        app = Application("", "")
        app.cloud_drive_config.enable_upload_file = False
        self.assertFalse(_run(app.upload_file("f")))

        app.cloud_drive_config.enable_upload_file = True
        app.cloud_drive_config.upload_adapter = "rclone"
        with mock.patch.object(
            app_module.CloudDrive,
            "rclone_upload_file",
            new=mock.AsyncMock(return_value=True),
        ) as rclone_mock:
            self.assertTrue(_run(app.upload_file("f")))
            rclone_mock.assert_awaited_once()

        app.cloud_drive_config.upload_adapter = "aligo"
        app.loop.run_in_executor = mock.AsyncMock(return_value=True)
        self.assertTrue(_run(app.upload_file("f")))

    def test_file_path_and_name(self):
        app = Application("", "")
        app.save_path = "/root"
        app.file_path_prefix = ["media_type"]
        self.assertEqual(
            app.get_file_save_path("video", "chat", "date"),
            os.path.join("/root", "video"),
        )
        app.file_name_prefix = ["message_id", "file_name", "caption"]
        self.assertEqual(app.get_file_name(1, "file", "caption"), "1 - file - caption")
        self.assertEqual(app.get_file_name(1, None, None), "1")
        app.file_name_prefix = []
        self.assertEqual(app.get_file_name(1, None, None), "1")

    def test_filters_and_captions(self):
        app = Application("", "")
        cfg = ChatDownloadConfig()
        self.assertFalse(app.need_skip_message(cfg, 1))
        cfg.ids_to_retry_dict[1] = True
        self.assertTrue(app.need_skip_message(cfg, 1))
        self.assertTrue(app.exec_filter(cfg, MetaData()))
        cfg.download_filter = "x == 1"
        with mock.patch.object(
            app.download_filter, "eval_with_meta_data", return_value=False
        ):
            self.assertFalse(app.exec_filter(cfg, MetaData()))

        app.filter_advertisement_list = ["spam"]
        self.assertTrue(app.is_match_advertisement("buy spam now"))
        self.assertFalse(app.is_match_advertisement("clean"))

        app.set_caption_name(1, None, "cap")
        app.set_caption_name(1, "g", "cap")
        app.set_caption_name(1, "g2", "cap2")
        self.assertEqual(app.get_caption_name(1, "g"), "cap")
        self.assertIsNone(app.get_caption_name(1, None))
        self.assertIsNone(app.get_caption_name(2, "g"))
        self.assertIsNone(app.get_caption_name(1, "missing"))

        app.set_caption_entities(1, None, [])
        app.set_caption_entities(1, "g", ["e"])
        app.set_caption_entities(1, "g2", ["e2"])
        self.assertEqual(app.get_caption_entities(1, "g"), ["e"])
        self.assertIsNone(app.get_caption_entities(1, None))
        self.assertIsNone(app.get_caption_entities(2, "g"))
        self.assertIsNone(app.get_caption_entities(1, "missing"))

    def test_update_config_branches(self):
        app = Application("", "")
        app.assign_config(self._base_config(chat=[{"chat_id": 1}, {"chat_id": 2}]))
        app.config = {
            "chat": [{"chat_id": 1}, {"chat_id": 2}],
            "ids_to_retry": [9],
            "chat_id": 1,
            "download_filter": "x",
            "last_read_message_id": 5,
        }
        app.app_data = {"chat": [{"chat_id": 1}]}
        app.chat_download_config[1].finish_task = 1
        app.chat_download_config[1].last_read_message_id = 3
        app.chat_download_config[1].ids_to_retry = [10]
        app.chat_download_config[1].node.download_status = {
            10: DownloadStatus.FailedDownload,
            11: DownloadStatus.SuccessDownload,
        }
        app.chat_download_config[2].ids_to_retry = []
        app.update_config(False)
        self.assertEqual(app.config["chat"][0]["last_read_message_id"], 4)
        self.assertEqual(app.app_data["chat"][1]["chat_id"], 2)
        self.assertNotIn("ids_to_retry", app.config)
        self.assertNotIn("chat_id", app.config)
        self.assertNotIn("download_filter", app.config)
        self.assertNotIn("last_read_message_id", app.config)

    def test_set_language_pre_run_and_set_download_id(self):
        app = Application("", "")
        with mock.patch.object(app_module, "set_language") as set_lang:
            app.set_language(app_module.Language.ZH)
            set_lang.assert_called_once_with(app_module.Language.ZH)
        self.assertEqual(app.language, app_module.Language.ZH)

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            app.session_file_path = os.path.join(tmp, "sessions")
            with mock.patch.object(
                app.cloud_drive_config, "pre_run"
            ), mock.patch.object(app_module, "set_language"):
                app.pre_run()
            self.assertTrue(os.path.isdir(app.session_file_path))

        node = TaskNode(123)
        app.set_download_id(node, 5, DownloadStatus.SuccessDownload)
        self.assertEqual(app.total_download_task, 1)
        self.assertNotIn(123, app.chat_download_config)

        app.chat_download_config[123] = ChatDownloadConfig()
        node = TaskNode(123)
        node._counted_message_ids = None
        app.set_download_id(node, 6, DownloadStatus.SuccessDownload)
        self.assertIn(6, node._counted_message_ids)
        self.assertEqual(app.chat_download_config[123].last_read_message_id, 6)

    def test_assign_config_clamps_max_concurrent_transmissions_floor(self):
        app = Application("", "")
        with mock.patch.object(app_module.logger, "warning") as warn_mock:
            app.assign_config(
                self._base_config(max_download_task=10, max_concurrent_transmissions=1)
            )
        self.assertEqual(app.max_concurrent_transmissions, 10)
        warn_mock.assert_called()

        app.assign_config(
            self._base_config(max_download_task=10, max_concurrent_transmissions=25)
        )
        self.assertEqual(app.max_concurrent_transmissions, 25)

        with mock.patch.object(app_module.logger, "warning") as warn_mock2:
            app.assign_config(
                self._base_config(
                    max_download_task=4, max_concurrent_transmissions="bad"
                )
            )
        self.assertEqual(app.max_concurrent_transmissions, 20)
        warn_mock2.assert_called()

    def test_assign_config_configures_global_speed_limit(self):
        from module import speed_limiter

        app = Application("", "")
        try:
            app.assign_config(self._base_config(download_speed_limit=512))
            self.assertEqual(app.download_speed_limit, 512)
            self.assertEqual(speed_limiter.get_global_speed_limit_kbps(), 512)

            app.assign_config(self._base_config(download_speed_limit=99999999))
            self.assertEqual(app.download_speed_limit, 1048576)

            with mock.patch.object(app_module.logger, "warning") as warn_mock:
                app.assign_config(self._base_config(download_speed_limit="bad"))
            warn_mock.assert_called()
            self.assertEqual(app.download_speed_limit, 1048576)

            app.assign_config(self._base_config(download_speed_limit=0))
            self.assertEqual(speed_limiter.get_global_speed_limit_kbps(), 0)
        finally:
            speed_limiter.set_global_speed_limit_kbps(0)


class WebCookieSecureConfigTestCase(unittest.TestCase):
    def _config(self, value):
        return {
            "api_id": 1,
            "api_hash": "hash",
            "media_types": ["video"],
            "file_formats": {"video": ["all"]},
            "web_cookie_secure": value,
        }

    def test_web_cookie_secure_parsed_from_config(self):
        app = Application("", "")
        self.assertFalse(app.web_cookie_secure)
        app.assign_config(self._config(True))
        self.assertTrue(app.web_cookie_secure)
        app.assign_config(self._config("false"))
        self.assertFalse(app.web_cookie_secure)
        app.assign_config(self._config("yes"))
        self.assertTrue(app.web_cookie_secure)
