"""Small tests to cover remaining defensive branches."""

import asyncio
import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

import pyrogram

import module.bot as bot_module
import module.flood_wait as flood_wait
import module.language as language
import module.pyrogram_extension as pe
import module.task_store as task_store
import utils.platform as platform_util
from module.app import Application, ChatDownloadConfig, DownloadStatus, TaskNode
from module.get_chat_history_v2 import get_chat_history_v2
from utils.format import extract_info_from_link
from utils.meta_data import MetaData
from utils.updates import check_for_updates, get_latest_release


class PolishTestCase(unittest.TestCase):
    def test_flood_wait_invalid_value(self):
        flood_wait.clear_cooldown()
        flood_wait.record_flood_wait("bad", now=100)
        self.assertEqual(flood_wait.get_cooldown_remaining(now=100), 0)
        flood_wait.clear_cooldown()

    def test_task_store_serialize_value(self):
        obj = object()
        self.assertEqual(task_store._serialize_value(obj), str(obj))

    def test_app_misc_branches(self):
        from module.app import get_config

        self.assertEqual(get_config({"a": "x"}, "a", 1, int, verbose=True), 1)

        app = Application("", "")
        app.save_path = "/root"
        app.file_name_prefix = ["file_name", "message_id"]
        self.assertEqual(app.get_file_name(5, "f.mp4", None), "f.mp4 - 5")

        app.assign_config(
            {
                "api_id": 1,
                "api_hash": "h",
                "media_types": ["video"],
                "file_formats": {"video": ["all"]},
                "chat": [{"chat_id": 1}],
            }
        )
        app.config = {"chat": [{"chat_id": 1}]}
        app.app_data = {"chat": [{"chat_id": 1}]}
        cfg = app.chat_download_config[1]
        cfg.ids_to_retry = [10, 11]
        cfg.node.download_status = {
            10: DownloadStatus.FailedDownload,
            11: DownloadStatus.SuccessDownload,
        }
        app.update_config(False)
        self.assertNotIn(11, cfg.ids_to_retry)
        self.assertIn(10, cfg.ids_to_retry)

        app.chat_download_config = {123: ChatDownloadConfig()}
        node = TaskNode(123, config_key="missing")
        app.set_download_id(node, 1, DownloadStatus.SkipDownload)
        self.assertEqual(app.chat_download_config[123].last_read_message_id, 0)
        node_default = TaskNode(123)
        app.set_download_id(node_default, 1, DownloadStatus.SkipDownload)
        self.assertEqual(app.chat_download_config[123].last_read_message_id, 1)

    def test_bot_misc_branches(self):
        bot = bot_module._bot
        snapshot = dict(bot.__dict__)
        try:
            bot.start = mock.AsyncMock()
            asyncio.run(
                bot_module.start_download_bot(
                    mock.Mock(), mock.Mock(), mock.AsyncMock(), mock.AsyncMock()
                )
            )
            bot.start.assert_awaited_once()

            client = mock.Mock()
            client.send_message = mock.AsyncMock()
            bot.client = mock.Mock()
            bot.client.get_chat = mock.AsyncMock(
                return_value=SimpleNamespace(
                    id=1, first_name="f", last_name="l", username="u"
                )
            )
            bot.client.get_messages = mock.AsyncMock(return_value=SimpleNamespace(id=2))
            fake_meta = mock.Mock()
            fake_meta.data.return_value = {"send_name": "x", "id": 1}
            message = SimpleNamespace(
                text="/get_info https://t.me/c/1/2",
                from_user=SimpleNamespace(id=1),
            )
            with mock.patch.object(
                bot_module,
                "parse_link",
                new=mock.AsyncMock(return_value=(1, 2, None)),
            ), mock.patch.object(
                bot_module,
                "retry",
                new=mock.AsyncMock(return_value=SimpleNamespace(id=2)),
            ), mock.patch.object(
                bot_module, "set_meta_data"
            ), mock.patch.object(
                bot_module, "MetaData", return_value=fake_meta
            ):
                asyncio.run(bot_module.get_info(client, message))
            self.assertIn("send_name", client.send_message.await_args.args[1])

            bot.app = mock.Mock()
            bot.app.set_caption_name = mock.Mock()
            bot.app.get_caption_name = mock.Mock(return_value=None)
            bot.app.is_match_advertisement = mock.Mock(return_value=True)
            bot.client = mock.Mock()
            node = TaskNode(1, task_id=1, from_user_id=1)
            node.upload_user = mock.Mock()
            msg = SimpleNamespace(
                caption="ad",
                media_group_id="g",
                id=1,
                media=None,
                text=None,
                caption_entities=None,
                entities=None,
            )
            asyncio.run(bot_module.forward_normal_content(bot.client, node, msg))
            self.assertIn(1, node.upload_status)

            bot.is_running = True
            bot.listen_forward_chat = {
                1: SimpleNamespace(is_running=False),
                2: SimpleNamespace(is_running=True),
            }
            bot.client = mock.Mock()
            calls = {"n": 0}

            async def failing_check(*_args, **_kwargs):
                raise RuntimeError("bad")

            async def stop_sleep(_seconds):
                calls["n"] += 1
                if calls["n"] >= 1:
                    bot.is_running = False

            with mock.patch.object(
                bot_module,
                "check_new_messages",
                new=failing_check,
            ), mock.patch.object(bot_module.asyncio, "sleep", new=stop_sleep):
                asyncio.run(bot_module.start_message_monitor())
        finally:
            bot.__dict__.clear()
            bot.__dict__.update(snapshot)

    def test_language_meta_platform_format_updates(self):
        old_lang = language._language
        try:
            language.set_language(language.Language.ZH)
            self.assertNotEqual(language._t("Help"), "Help")
            self.assertEqual(language._t("unknown-key"), "unknown-key")
        finally:
            language.set_language(old_lang)

        meta = MetaData(message_id=1, message_caption="c")
        self.assertEqual(meta.export()["message_id"], 1)

        with mock.patch.object(
            platform_util.platform, "system", return_value="Windows"
        ):
            self.assertEqual(platform_util.get_exe_ext(), ".exe")

        self.assertIsNone(extract_info_from_link("http://[::1").group_id)
        self.assertEqual(extract_info_from_link("https://t.me/c/123").group_id, -100123)

        with mock.patch("requests.get") as get_mock:
            get_mock.return_value = SimpleNamespace(text="[]")
            self.assertEqual(get_latest_release(), {})
        with mock.patch(
            "utils.updates.get_latest_release",
            side_effect=RuntimeError("bad"),
        ):
            check_for_updates()

    def test_get_chat_history_fallback_skip_and_break(self):
        class Client:
            def __init__(self, messages):
                self._messages = messages

            async def get_chat_history(self, _chat_id):
                for message in self._messages:
                    yield message

        msgs = [SimpleNamespace(id=i) for i in range(1, 7)]
        with mock.patch(
            "module.get_chat_history_v2.get_chunk_v2",
            new=mock.AsyncMock(side_effect=lambda **_kwargs: []),
        ), mock.patch(
            "module.get_chat_history_v2.wait_for_cooldown",
            new=mock.AsyncMock(return_value=True),
        ):
            result = asyncio.run(
                self._collect(
                    get_chat_history_v2(Client(msgs), 1, limit=2, offset_id=3)
                )
            )
            self.assertEqual([m.id for m in result], [3, 4])

            result = asyncio.run(
                self._collect(
                    get_chat_history_v2(Client(msgs), 1, limit=2, offset_id=1)
                )
            )
            self.assertEqual([m.id for m in result], [1, 2])

    async def _collect(self, generator):
        result = []
        async for item in generator:
            result.append(item)
        return result

    def test_pyrogram_extension_remaining_branches(self):
        with tempfile.TemporaryDirectory() as tmp:
            thumb = SimpleNamespace(file_size=3)
            message = SimpleNamespace(
                id=1,
                chat=SimpleNamespace(id=2),
                video=SimpleNamespace(thumbs=[thumb]),
            )

            def download(_thumb, file_name):
                os.makedirs(os.path.dirname(file_name), exist_ok=True)
                with open(file_name, "wb") as handle:
                    handle.write(b"ab")
                return file_name

            client = mock.Mock()
            client.get_messages = mock.AsyncMock(return_value=message)
            client.download_media = mock.AsyncMock(side_effect=download)
            with mock.patch.object(pe.asyncio, "sleep", new=mock.AsyncMock()):
                self.assertIsNone(
                    asyncio.run(pe.download_thumbnail(client, tmp, message))
                )

            reply = mock.Mock()
            reply.reply_video = mock.AsyncMock(side_effect=RuntimeError("bad"))
            node = SimpleNamespace(reply_to_message=reply, topic_id=1)
            video_msg = SimpleNamespace(
                video=SimpleNamespace(width=1, height=2, duration=3),
                photo=None,
                document=None,
                voice=None,
                video_note=None,
                text=None,
                id=1,
            )
            thumb_path = os.path.join(tmp, "t.jpg")
            open(thumb_path, "w", encoding="utf-8").close()
            app = SimpleNamespace(hide_file_name=False, temp_save_path=tmp)
            with mock.patch.object(
                pe, "download_thumbnail", new=mock.AsyncMock(return_value=thumb_path)
            ):
                with self.assertRaises(RuntimeError):
                    asyncio.run(
                        pe._upload_signal_message(
                            mock.Mock(),
                            mock.Mock(),
                            app,
                            node,
                            1,
                            video_msg,
                            "f.mp4",
                        )
                    )
            self.assertFalse(os.path.exists(thumb_path))

        node = TaskNode(1, from_user_id=5, reply_message_id=6)
        node.upload_telegram_chat_id = 2
        node.bot = object()
        node.upload_success_count = 1
        node.cloud_drive_upload_stat_dict = {
            1: SimpleNamespace(
                file_name="done.mp4",
                transferred="1",
                total="1",
                percentage="100%",
                speed="0",
            )
        }
        node.upload_stat_dict = {
            1: SimpleNamespace(
                file_name="done.mp4",
                total_size=10,
                upload_size=10,
                upload_speed=0,
            )
        }
        download_result = {
            1: {
                1: {
                    "task_id": 999,
                    "down_byte": 5,
                    "total_size": 10,
                    "file_name": "a.mp4",
                    "download_speed": 1,
                },
                2: {
                    "task_id": 1,
                    "down_byte": 10,
                    "total_size": 10,
                    "file_name": "b.mp4",
                    "download_speed": 1,
                },
            }
        }
        client = mock.Mock()
        client.edit_message_text = mock.AsyncMock()
        with mock.patch.object(pe, "get_download_result", return_value=download_result):
            asyncio.run(pe._report_bot_status(client, node, immediate_reply=True))
        self.assertIn("Upload", node.last_edit_msg)
        client.edit_message_text.assert_awaited_once()

        client = mock.Mock()
        client.get_media_group = mock.AsyncMock()
        result = asyncio.run(
            pe.get_media_group_with_retry(client, 1, 2, max_attempts=0)
        )
        self.assertEqual(len(result), 0)

        meta = SimpleNamespace(AVAILABLE_MEDIA=["photo"])
        message = SimpleNamespace(
            date=None,
            caption="original",
            id=1,
            from_user=None,
            photo=None,
        )
        pe.set_meta_data(meta, message, caption="override")
        self.assertEqual(meta.message_caption, "override")
