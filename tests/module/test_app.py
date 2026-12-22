"""test app"""

import os
import sys
import unittest
from unittest import mock

import module.app
from module.app import Application, ChatDownloadConfig, DownloadStatus, TaskNode

sys.path.append("..")  # Adds higher directory to python modules path.


class AppTestCase(unittest.TestCase):
    @classmethod
    def tearDownClass(cls):
        config_test = os.path.join(os.path.abspath("."), "config_test.yaml")
        data_test = os.path.join(os.path.abspath("."), "data_test.yaml")
        if os.path.exists(config_test):
            os.remove(config_test)
        if os.path.exists(data_test):
            os.remove(data_test)

    def test_app(self):
        app = Application("", "")
        self.assertEqual(app.save_path, os.path.join(os.path.abspath("."), "downloads"))
        self.assertEqual(app.proxy, {})
        self.assertEqual(app.restart_program, False)
        self.assertEqual(app.max_concurrent_chats, 0)

        app.chat_download_config[123] = ChatDownloadConfig()
        app.chat_download_config[123].last_read_message_id = 13
        app.chat_download_config[123].node.download_status[
            6
        ] = DownloadStatus.Downloading
        app.chat_download_config[123].ids_to_retry.append(7)
        # download success
        app.chat_download_config[123].node.download_status[
            8
        ] = DownloadStatus.SuccessDownload
        app.chat_download_config[123].finish_task += 1
        # download success
        app.chat_download_config[123].node.download_status[
            10
        ] = DownloadStatus.SuccessDownload
        app.chat_download_config[123].finish_task += 1
        # not exist message
        app.chat_download_config[123].node.download_status[
            13
        ] = DownloadStatus.SuccessDownload
        app.config["chat"] = [{"chat_id": 123, "last_read_message_id": 5}]

        app.update_config(False)

        self.assertEqual(
            app.chat_download_config[123].last_read_message_id + 1,
            app.config["chat"][0]["last_read_message_id"],
        )
        self.assertEqual(
            [6, 7],
            app.app_data["chat"][0]["ids_to_retry"],
        )

    @mock.patch("module.app._atomic_dump_yaml")
    def test_update_config(self, mock_atomic_dump):
        app = Application("", "")
        app.config_file = "config_test.yaml"
        app.app_data_file = "data_test.yaml"
        app.config["chat"] = [{"chat_id": 123, "last_read_message_id": 0}]
        app.update_config()
        mock_atomic_dump.assert_any_call("config_test.yaml", app.config)
        mock_atomic_dump.assert_any_call("data_test.yaml", app.app_data)


class TopicAndProgressTestCase(unittest.TestCase):
    def _config(self, chat):
        return {
            "api_id": "123",
            "api_hash": "hash",
            "media_types": ["video"],
            "file_formats": {"video": ["all"]},
            "chat": chat,
        }

    def test_duplicate_chat_id_entries_get_composite_keys(self):
        app = Application("", "")
        app.assign_config(
            self._config(
                [
                    {
                        "chat_id": -1001,
                        "download_filter": "topic_id == 10",
                        "topic_title": "News",
                    },
                    {
                        "chat_id": -1001,
                        "download_filter": "topic_id == 20",
                        "topic_title": "Chat",
                    },
                    {"chat_id": -1002},
                ]
            )
        )
        self.assertEqual(
            list(app.chat_download_config.keys()), [-1001, "-1001#1", -1002]
        )
        self.assertEqual(app.chat_download_config[-1001].chat_id, -1001)
        self.assertEqual(app.chat_download_config["-1001#1"].chat_id, -1001)
        self.assertEqual(app.chat_download_config[-1001].topic_title, "News")
        self.assertEqual(app.chat_download_config["-1001#1"].topic_title, "Chat")
        self.assertEqual(app.chat_download_config[-1002].chat_id, -1002)

    def test_get_file_save_path_includes_topic_title(self):
        app = Application("", "")
        app.save_path = "/root/media"
        app.file_path_prefix = ["chat_title", "media_datetime"]
        self.assertEqual(
            app.get_file_save_path("video", "Group", "2026_01", "News"),
            os.path.join("/root/media", "Group", "News", "2026_01"),
        )
        self.assertEqual(
            app.get_file_save_path("video", "Group", "2026_01"),
            os.path.join("/root/media", "Group", "2026_01"),
        )

    def test_set_download_id_uses_config_key_for_duplicates(self):
        app = Application("", "")
        app.assign_config(
            self._config(
                [
                    {"chat_id": 123, "last_read_message_id": 0},
                    {"chat_id": 123, "last_read_message_id": 0},
                ]
            )
        )
        node = TaskNode(chat_id=123, config_key="123#1")
        app.set_download_id(node, 42, DownloadStatus.SuccessDownload)
        self.assertEqual(app.chat_download_config[123].finish_task, 0)
        self.assertEqual(app.chat_download_config["123#1"].finish_task, 1)
        self.assertEqual(app.chat_download_config["123#1"].last_read_message_id, 42)
        self.assertIn(42, node._counted_message_ids)

    def test_update_config_preserves_duplicate_app_data_keys(self):
        app = Application("", "")
        app.assign_config(self._config([{"chat_id": 123}, {"chat_id": 123}]))
        app.config["chat"] = [{"chat_id": 123}, {"chat_id": 123}]
        app.chat_download_config[123].finish_task = 1
        app.chat_download_config["123#1"].finish_task = 1
        app.update_config(False)
        self.assertEqual(app.app_data["chat"][0]["chat_id"], 123)
        self.assertEqual(app.app_data["chat"][1]["chat_id"], "123#1")

    def test_temp_path_defaults_under_save_path(self):
        app = Application("", "")
        self.assertEqual(
            app.temp_save_path,
            os.path.join(os.path.abspath("."), "downloads", "temp"),
        )
        config = self._config([])
        config["save_path"] = "/root/media"
        app.assign_config(config)
        self.assertEqual(app.temp_save_path, os.path.join("/root/media", "temp"))

    def test_set_download_id_persists_progress_periodically(self):
        import tempfile

        import yaml

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            config_path = os.path.join(tmp, "config.yaml")
            data_path = os.path.join(tmp, "data.yaml")
            app = Application(config_path, data_path)
            app.assign_config(
                self._config([{"chat_id": 123, "last_read_message_id": 0}])
            )
            app.config["chat"] = [{"chat_id": 123, "last_read_message_id": 0}]
            app.progress_save_interval = 0
            node = TaskNode(chat_id=123)
            app.set_download_id(node, 7, DownloadStatus.SuccessDownload)
            with open(config_path, encoding="utf-8") as config_file:
                persisted = yaml.safe_load(config_file)
            self.assertEqual(persisted["chat"][0]["last_read_message_id"], 8)
