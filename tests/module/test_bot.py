"""Tests for module.bot."""

import asyncio
import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

import pyrogram

from module import bot as bot_module
from module import db as state_db
from module.app import DownloadStatus, ForwardStatus, TaskNode, TaskType, UploadStatus
from module.bot import DownloadBot


def _run(coro):
    return asyncio.run(coro)


def _mock_create_task(result=None):
    def _side_effect(coro):
        if asyncio.iscoroutine(coro):
            coro.close()
        return mock.DEFAULT if result is None else result

    return mock.Mock(side_effect=_side_effect)


class _BotTestBase(unittest.TestCase):
    def setUp(self):
        self._db_tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        state_db.configure_db(os.path.join(self._db_tmp.name, "tmd.db"))
        self._snapshot = dict(bot_module._bot.__dict__)
        bot_module._bot.task_node = {}
        bot_module._bot.listen_forward_chat = {}
        bot_module._bot.is_running = True
        bot_module._bot.monitor_task = None
        bot_module._bot.reply_task = None
        bot_module._bot.bot = None
        bot_module._bot.client = None
        bot_module._bot.app = mock.Mock()
        bot_module._bot.task_id = 0
        bot_module._bot.download_filter = ""

    def tearDown(self):
        state_db.close_db(reset_path=True)
        self._db_tmp.cleanup()
        bot_module._bot.__dict__.clear()
        bot_module._bot.__dict__.update(self._snapshot)
        bot_module._bot._validation_filter = bot_module._build_validation_filter()


class DownloadBotCoreTestCase(_BotTestBase):
    def test_task_node_management(self):
        bot = DownloadBot()
        self.assertEqual(bot.gen_task_id(), 1)
        self.assertEqual(bot.gen_task_id(), 2)
        node = TaskNode(1, task_id=1)
        bot.add_task_node(node)
        self.assertIn(1, bot.task_node)
        bot.remove_task_node(1)
        self.assertNotIn(1, bot.task_node)

        node.stop_transmission = mock.Mock()
        bot.task_node = {1: node}
        bot.stop_task("all")
        node.stop_transmission.assert_called_once()

        node.stop_transmission = mock.Mock()
        bot.stop_task("1")
        node.stop_transmission.assert_called_once()
        bot.stop_task("bad")
        bot.stop_task("999")

    def test_update_reply_message(self):
        bot = DownloadBot()
        node = TaskNode(1, task_id=1)
        node.is_running = True
        node.is_finish = mock.Mock(return_value=True)
        bot.task_node = {1: node}
        bot.bot = mock.Mock()
        bot.is_running = True

        async def fake_sleep(_seconds):
            bot.is_running = False

        with mock.patch.object(
            bot_module, "report_bot_status", new=mock.AsyncMock()
        ) as report_mock, mock.patch.object(
            bot_module.asyncio, "sleep", new=fake_sleep
        ):
            _run(bot.update_reply_message())
        report_mock.assert_awaited_once_with(bot.bot, node, immediate_reply=True)
        self.assertNotIn(1, bot.task_node)

    def test_assign_config_and_update_config(self):
        bot = DownloadBot()
        self.assertTrue(bot.assign_config({"download_filter": ["a"]}))
        self.assertEqual(bot.download_filter, "a")
        self.assertTrue(bot.assign_config({"download_filter": []}))
        self.assertEqual(bot.download_filter, "")
        self.assertTrue(bot.assign_config({"download_filter": "x"}))
        self.assertEqual(bot.download_filter, "x")

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            bot.config_path = os.path.join(tmp, "bot.yaml")
            bot.update_config()
            with open(bot.config_path, encoding="utf-8") as handle:
                content = handle.read()
            self.assertIn("download_filter", content)

    def test_start_and_stop(self):
        bot = bot_module._bot
        app = mock.Mock()
        app.application_name = "app"
        app.api_hash = "hash"
        app.api_id = 1
        app.bot_token = "token"
        app.session_file_path = "/tmp"
        app.proxy = {}
        app.allowed_user_ids = [1, 2]
        app.loop.create_task = _mock_create_task("task")
        client = mock.Mock()
        client.get_chat = mock.AsyncMock(
            side_effect=[SimpleNamespace(id=1), RuntimeError("bad")]
        )
        client.get_me = mock.AsyncMock(return_value=SimpleNamespace(id=99))
        fake_bot = mock.Mock()
        fake_bot.start = mock.AsyncMock()
        fake_bot.get_me = mock.AsyncMock(return_value=SimpleNamespace(id=99))
        fake_bot.set_bot_commands = mock.AsyncMock()
        fake_bot.add_handler = mock.Mock()
        fake_bot.stop = mock.AsyncMock()

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            config_path = os.path.join(tmp, "bot.yaml")
            with open(config_path, "w", encoding="utf-8") as handle:
                handle.write("download_filter: test\n")
            bot.config_path = config_path
            with mock.patch.object(
                bot_module.pyrogram, "Client", return_value=fake_bot
            ), mock.patch.object(bot_module, "send_help_str", new=mock.AsyncMock()):
                _run(
                    bot.start(
                        app,
                        client,
                        mock.AsyncMock(),
                        mock.AsyncMock(),
                    )
                )
            self.assertEqual(bot.download_filter, "test")
            self.assertIn(1, bot.allowed_user_ids)
            self.assertIn(99, bot.allowed_user_ids)
            fake_bot.add_handler.assert_called()
            self.assertEqual(bot.reply_task, "task")

            bot.reply_task = mock.Mock()
            monitor_task = mock.Mock()
            bot.monitor_task = monitor_task
            with mock.patch.object(bot, "update_config"), mock.patch.object(
                bot, "stop_task"
            ) as stop_mock:
                _run(bot_module.stop_download_bot())
            stop_mock.assert_called_once_with("all")
            bot.reply_task.cancel.assert_called_once()
            monitor_task.cancel.assert_called_once()
            fake_bot.stop.assert_awaited_once()
            self.assertFalse(bot.is_running)

    def test_start_without_existing_config(self):
        bot = bot_module._bot
        app = mock.Mock()
        app.application_name = "app"
        app.api_hash = "hash"
        app.api_id = 1
        app.bot_token = "token"
        app.session_file_path = "/tmp"
        app.proxy = {}
        app.allowed_user_ids = []
        app.max_concurrent_transmissions = 25
        app.loop.create_task = _mock_create_task("task")
        client = mock.Mock()
        client.get_me = mock.AsyncMock(return_value=SimpleNamespace(id=99))
        fake_bot = mock.Mock()
        fake_bot.max_concurrent_transmissions = 1
        fake_bot.start = mock.AsyncMock()
        fake_bot.get_me = mock.AsyncMock(return_value=SimpleNamespace(id=99))
        fake_bot.set_bot_commands = mock.AsyncMock()
        fake_bot.add_handler = mock.Mock()
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            bot.config_path = os.path.join(tmp, "missing.yaml")
            with mock.patch.object(
                bot_module.pyrogram, "Client", return_value=fake_bot
            ), mock.patch.object(
                bot_module,
                "send_help_str",
                new=mock.AsyncMock(side_effect=RuntimeError("bad")),
            ):
                _run(bot.start(app, client, mock.AsyncMock(), mock.AsyncMock()))
        self.assertEqual(fake_bot.max_concurrent_transmissions, 25)


class BotCommandsTestCase(_BotTestBase):
    def test_help_and_send_help(self):
        client = mock.Mock()
        client.send_message = mock.AsyncMock()
        _run(bot_module.send_help_str(client, 1))
        client.send_message.assert_awaited_once()
        message = SimpleNamespace(chat=SimpleNamespace(id=1))
        _run(bot_module.help_command(client, message))
        self.assertEqual(client.send_message.await_count, 2)

    def test_set_language(self):
        client = mock.Mock()
        client.send_message = mock.AsyncMock()
        message = SimpleNamespace(text="/set_language", from_user=SimpleNamespace(id=1))
        _run(bot_module.set_language(client, message))
        message.text = "/set_language zh"
        bot_module._bot.app.set_language = mock.Mock()
        _run(bot_module.set_language(client, message))
        bot_module._bot.app.set_language.assert_called_once()
        message.text = "/set_language xx"
        _run(bot_module.set_language(client, message))
        self.assertEqual(client.send_message.await_count, 3)

    def test_get_info(self):
        client = mock.Mock()
        client.send_message = mock.AsyncMock()
        message = SimpleNamespace(text="/get_info", from_user=SimpleNamespace(id=1))
        _run(bot_module.get_info(client, message))

        bot_module._bot.client = mock.Mock()
        bot_module._bot.client.get_chat = mock.AsyncMock(
            return_value=SimpleNamespace(
                id=1, first_name="f", last_name="l", username="u"
            )
        )
        message.text = "/get_info https://t.me/c/1/2"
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
        ) as set_meta:
            _run(bot_module.get_info(client, message))
        set_meta.assert_called_once()

        # entity missing
        bot_module._bot.client.get_chat = mock.AsyncMock(return_value=None)
        with mock.patch.object(
            bot_module,
            "parse_link",
            new=mock.AsyncMock(return_value=(1, 2, None)),
        ):
            _run(bot_module.get_info(client, message))

    def test_add_filter(self):
        client = mock.Mock()
        client.send_message = mock.AsyncMock()
        message = SimpleNamespace(text="/add_filter", from_user=SimpleNamespace(id=1))
        _run(bot_module.add_filter(client, message))

        bot_module._bot.update_config = mock.Mock()
        message.text = "/add_filter caption contains x"
        with mock.patch.object(
            bot_module._bot._validation_filter,
            "check_filter",
            return_value=(True, ""),
        ):
            _run(bot_module.add_filter(client, message))
        self.assertIn("caption", bot_module._bot.download_filter)
        with mock.patch.object(
            bot_module._bot._validation_filter,
            "check_filter",
            return_value=(False, "error"),
        ):
            _run(bot_module.add_filter(client, message))
        self.assertEqual(client.send_message.await_count, 3)


class DirectDownloadTestCase(_BotTestBase):
    def test_direct_download_and_forward_media(self):
        bot_module._bot.bot = mock.Mock()
        bot_module._bot.bot.send_message = mock.AsyncMock(
            return_value=SimpleNamespace(id=5)
        )
        bot_module._bot.add_download_task = mock.AsyncMock()
        message = SimpleNamespace(id=1, from_user=SimpleNamespace(id=2))
        _run(
            bot_module.direct_download(
                bot_module._bot, 10, message, message, client=mock.Mock()
            )
        )
        self.assertIn(1, bot_module._bot.task_node)
        bot_module._bot.add_download_task.assert_awaited_once()

        media_message = SimpleNamespace(
            media=SimpleNamespace(value="photo"),
            photo=object(),
            from_user=SimpleNamespace(id=2),
            id=1,
        )
        client = mock.Mock()
        client.send_message = mock.AsyncMock()
        with mock.patch.object(
            bot_module.bot_sync.dm_intake, "enqueue", new=mock.AsyncMock()
        ) as enqueue_mock:
            _run(bot_module.download_forward_media(client, media_message))
            enqueue_mock.assert_awaited_once()

        no_media = SimpleNamespace(media=None, from_user=SimpleNamespace(id=2))
        _run(bot_module.download_forward_media(client, no_media))
        client.send_message.assert_awaited_once()

    def test_download_from_link(self):
        client = mock.Mock()
        client.send_message = mock.AsyncMock()
        message = SimpleNamespace(
            text="not a link",
            from_user=SimpleNamespace(id=1),
            id=2,
        )
        self.assertIsNone(_run(bot_module.download_from_link(client, message)))

        bot_module._bot.client = mock.Mock()
        bot_module._bot.client.get_chat = mock.AsyncMock(
            return_value=SimpleNamespace(id=10, title="title")
        )
        message.text = "https://t.me/c/1/2 extra"
        with mock.patch.object(
            bot_module, "direct_download", new=mock.AsyncMock()
        ) as direct_mock:
            _run(bot_module.download_from_link(client, message))
            direct_mock.assert_not_awaited()

        # Valid message link shows Quick Action Card with inline buttons
        message.text = "https://t.me/c/1/2"
        client.send_message.reset_mock()
        with mock.patch.object(
            bot_module,
            "parse_link",
            new=mock.AsyncMock(return_value=(10, 2, None)),
        ):
            _run(bot_module.download_from_link(client, message))
        client.send_message.assert_awaited_once()
        self.assertIn("Quick Actions", client.send_message.await_args.args[1])
        self.assertIsNotNone(client.send_message.await_args.kwargs.get("reply_markup"))
        token = next(iter(bot_module._bot.link_cache.keys()))

        # Triggering link:dl:<token> starts direct_download
        query = SimpleNamespace(
            data=f"link:dl:{token}",
            message=SimpleNamespace(chat=SimpleNamespace(id=1), id=9),
            answer=mock.AsyncMock(),
        )
        with mock.patch.object(
            bot_module,
            "retry",
            new=mock.AsyncMock(return_value=SimpleNamespace(id=2)),
        ), mock.patch.object(
            bot_module, "direct_download", new=mock.AsyncMock()
        ) as direct_mock:
            _run(bot_module.on_query_handler(client, query))
            direct_mock.assert_awaited_once()

        # Bare channel link without message_id also presents a Quick Action Card
        message.text = "https://t.me/somechannel"
        client.send_message.reset_mock()
        with mock.patch.object(
            bot_module,
            "parse_link",
            new=mock.AsyncMock(return_value=(20, None, None)),
        ):
            _run(bot_module.download_from_link(client, message))
        client.send_message.assert_awaited_once()
        self.assertIn(
            "Download All",
            str(client.send_message.await_args.kwargs["reply_markup"].inline_keyboard),
        )

        bot_module._bot.client.get_chat = mock.AsyncMock(return_value=None)
        with mock.patch.object(
            bot_module,
            "parse_link",
            new=mock.AsyncMock(return_value=(10, 2, None)),
        ):
            _run(bot_module.download_from_link(client, message))

    def test_download_from_bot(self):
        client = mock.Mock()
        client.send_message = mock.AsyncMock(return_value=SimpleNamespace(id=7))
        bot_module._bot.app = mock.Mock()
        bot_module._bot.app.loop.create_task = _mock_create_task()
        bot_module._bot.client = mock.Mock()
        bot_module._bot.client.get_chat = mock.AsyncMock(
            return_value=SimpleNamespace(id=10, title="title")
        )
        bot_module._bot.download_chat_task = mock.AsyncMock()
        bot_module._bot._validation_filter.check_filter = mock.Mock(
            return_value=(True, "")
        )
        bot_module._bot.add_task_node = mock.Mock()
        message = SimpleNamespace(
            text="/download", from_user=SimpleNamespace(id=1), id=2
        )
        _run(bot_module.download_from_bot(client, message))

        message.text = "/download link x y"
        _run(bot_module.download_from_bot(client, message))

        message.text = "/download link 5 1"
        _run(bot_module.download_from_bot(client, message))
        self.assertIn("end_offset_id(1)", client.send_message.await_args.args[1])

        bot_module._bot._validation_filter.check_filter = mock.Mock(
            return_value=(False, "bad filter")
        )
        message.text = "/download link 1 5 bad"
        _run(bot_module.download_from_bot(client, message))

        bot_module._bot._validation_filter.check_filter = mock.Mock(
            return_value=(True, "")
        )
        message.text = "/download link 1 5"
        with mock.patch.object(
            bot_module,
            "parse_link",
            new=mock.AsyncMock(return_value=(10, None, None)),
        ):
            _run(bot_module.download_from_bot(client, message))
        bot_module._bot.add_task_node.assert_called_once()
        bot_module._bot.app.loop.create_task.assert_called_once()

        bot_module._bot.client.get_chat = mock.AsyncMock(
            side_effect=RuntimeError("bad")
        )
        with mock.patch.object(
            bot_module,
            "parse_link",
            new=mock.AsyncMock(return_value=(10, None, None)),
        ):
            _run(bot_module.download_from_bot(client, message))


class ForwardBotTestCase(_BotTestBase):
    def _client(self):
        client = mock.Mock()
        client.send_message = mock.AsyncMock(
            return_value=SimpleNamespace(id=20, text="reply")
        )
        client.get_me = mock.AsyncMock(return_value=SimpleNamespace(id=99))
        client.edit_message_text = mock.AsyncMock()
        return client

    def _message(self, text):
        return SimpleNamespace(text=text, from_user=SimpleNamespace(id=1), id=2)

    def test_get_forward_task_node_validation(self):
        client = self._client()
        message = self._message("/forward")
        result = _run(
            bot_module.get_forward_task_node(
                client, message, TaskType.Forward, "src", "dst", 5, 1
            )
        )
        self.assertIsNone(result)

        with mock.patch.object(
            bot_module,
            "parse_link",
            new=mock.AsyncMock(return_value=(None, None, None)),
        ):
            result = _run(
                bot_module.get_forward_task_node(
                    client, message, TaskType.Forward, "src", "dst"
                )
            )
        self.assertIsNone(result)

        bot_module._bot.client = mock.Mock()
        bot_module._bot.client.get_chat = mock.AsyncMock(
            side_effect=RuntimeError("bad")
        )
        with mock.patch.object(
            bot_module,
            "parse_link",
            new=mock.AsyncMock(side_effect=[(1, None, None), (2, None, None)]),
        ):
            result = _run(
                bot_module.get_forward_task_node(
                    client, message, TaskType.Forward, "src", "dst"
                )
            )
        self.assertIsNone(result)

        bot_module._bot.client.get_chat = mock.AsyncMock(
            return_value=SimpleNamespace(
                id=99, has_protected_content=False, type=pyrogram.enums.ChatType.CHANNEL
            )
        )
        with mock.patch.object(
            bot_module,
            "parse_link",
            new=mock.AsyncMock(side_effect=[(1, None, None), (99, None, None)]),
        ):
            result = _run(
                bot_module.get_forward_task_node(
                    client, message, TaskType.Forward, "src", "dst"
                )
            )
        self.assertIsNone(result)

    def test_get_forward_task_node_success(self):
        client = self._client()
        message = self._message("/forward")
        bot_module._bot.client = mock.Mock()
        src_chat = SimpleNamespace(
            id=10, has_protected_content=False, type=pyrogram.enums.ChatType.CHANNEL
        )
        dst_chat = SimpleNamespace(
            id=20, has_protected_content=False, type=pyrogram.enums.ChatType.CHANNEL
        )
        bot_module._bot.client.get_chat = mock.AsyncMock(
            side_effect=[src_chat, dst_chat]
        )
        bot_module._bot.client.get_discussion_message = mock.AsyncMock(
            return_value="discussion"
        )
        bot_module._bot._validation_filter.check_filter = mock.Mock(
            return_value=(True, "")
        )
        bot_module._bot.add_task_node = mock.Mock()
        bot_module._bot.bot = mock.Mock()

        with mock.patch.object(
            bot_module,
            "parse_link",
            new=mock.AsyncMock(side_effect=[(10, None, None), (20, 5, 3)]),
        ), mock.patch.object(
            bot_module,
            "check_user_permission",
            new=mock.AsyncMock(return_value=True),
        ):
            node = _run(
                bot_module.get_forward_task_node(
                    client,
                    message,
                    TaskType.Forward,
                    "src",
                    "dst",
                    end_offset_id=3,
                    download_filter="filter",
                    reply_comment=True,
                )
            )
        self.assertIsNotNone(node)
        self.assertEqual(node.chat_id, 10)
        self.assertEqual(node.upload_telegram_chat_id, 20)
        self.assertEqual(node.reply_to_message, "discussion")
        self.assertIs(node.upload_user, bot_module._bot.bot)
        self.assertEqual(node.limit, 4)
        bot_module._bot.add_task_node.assert_called_once()

        # invalid filter branch
        bot_module._bot.client.get_chat = mock.AsyncMock(
            side_effect=[src_chat, dst_chat]
        )
        bot_module._bot._validation_filter.check_filter = mock.Mock(
            return_value=(False, "bad")
        )
        with mock.patch.object(
            bot_module,
            "parse_link",
            new=mock.AsyncMock(side_effect=[(10, None, None), (20, 5, 3)]),
        ):
            result = _run(
                bot_module.get_forward_task_node(
                    client,
                    message,
                    TaskType.Forward,
                    "src",
                    "dst",
                    download_filter="filter",
                )
            )
        self.assertIsNone(result)

        # permission false -> user account used, edit message
        bot_module._bot.client.get_chat = mock.AsyncMock(
            side_effect=[src_chat, dst_chat]
        )
        bot_module._bot.filter.check_filter = mock.Mock(return_value=(True, ""))
        dst_chat.type = pyrogram.enums.ChatType.BOT
        with mock.patch.object(
            bot_module,
            "parse_link",
            new=mock.AsyncMock(side_effect=[(10, None, None), (20, None, None)]),
        ):
            node = _run(
                bot_module.get_forward_task_node(
                    client, message, TaskType.Forward, "src", "dst"
                )
            )
        self.assertIs(node.upload_user, bot_module._bot.client)
        client.edit_message_text.assert_awaited_once()

    def test_forward_message_impl_paths(self):
        client = self._client()
        message = self._message("/forward")
        _run(bot_module.forward_message_impl(client, message, False))
        message.text = "/forward a b x y"
        _run(bot_module.forward_message_impl(client, message, False))
        client.send_message.reset_mock()

        node = TaskNode(1, task_id=1, from_user_id=1)
        node.reply_message_id = 20
        node.has_protected_content = False
        with mock.patch.object(
            bot_module,
            "get_forward_task_node",
            new=mock.AsyncMock(return_value=None),
        ):
            message.text = "/forward a b 1 2"
            _run(bot_module.forward_message_impl(client, message, False))

        async def history(*_args, **_kwargs):
            yield SimpleNamespace(id=1)
            node.is_stop_transmission = True
            yield SimpleNamespace(id=2)

        message.text = "/forward a b 1 2"
        with mock.patch.object(
            bot_module,
            "get_forward_task_node",
            new=mock.AsyncMock(return_value=node),
        ), mock.patch.object(
            bot_module, "get_chat_history_v2", side_effect=history
        ), mock.patch.object(
            bot_module, "forward_normal_content", new=mock.AsyncMock()
        ), mock.patch.object(
            bot_module, "report_bot_status", new=mock.AsyncMock()
        ):
            _run(bot_module.forward_message_impl(client, message, False))
        client.edit_message_text.assert_awaited()

        node2 = TaskNode(1, task_id=2, from_user_id=1)
        node2.reply_message_id = 20
        node2.has_protected_content = False

        async def failing_history(*_args, **_kwargs):
            raise RuntimeError("bad")
            yield  # pragma: no cover

        with mock.patch.object(
            bot_module,
            "get_forward_task_node",
            new=mock.AsyncMock(return_value=node2),
        ), mock.patch.object(
            bot_module, "get_chat_history_v2", side_effect=failing_history
        ), mock.patch.object(
            bot_module, "report_bot_status", new=mock.AsyncMock()
        ):
            _run(bot_module.forward_message_impl(client, message, False))

        node3 = TaskNode(1, task_id=3, from_user_id=1)
        node3.has_protected_content = True
        with mock.patch.object(
            bot_module,
            "get_forward_task_node",
            new=mock.AsyncMock(return_value=node3),
        ), mock.patch.object(
            bot_module, "forward_msg", new=mock.AsyncMock()
        ) as forward_msg_mock:
            _run(bot_module.forward_message_impl(client, message, False))
        forward_msg_mock.assert_awaited_once()

        with mock.patch.object(
            bot_module,
            "forward_message_impl",
            new=mock.AsyncMock(return_value="result"),
        ) as impl_mock:
            result = _run(bot_module.forward_messages(client, message))
            self.assertEqual(result, "result")
            _run(bot_module.forward_to_comments(client, message))
        self.assertEqual(impl_mock.await_count, 2)

    def test_forward_normal_content_and_forward_msg(self):
        client = mock.Mock()
        bot_module._bot.client = client
        bot_module._bot.app = mock.Mock()
        bot_module._bot.app.set_caption_name = mock.Mock()
        bot_module._bot.app.get_caption_name = mock.Mock(return_value=None)
        bot_module._bot.app.is_match_advertisement = mock.Mock(return_value=False)
        bot_module._bot.filter = mock.Mock()
        bot_module._bot.filter.exec = mock.Mock(return_value=True)
        node = TaskNode(1, task_id=1, from_user_id=1)
        node.upload_user = mock.Mock()
        message = SimpleNamespace(
            caption="caption",
            media_group_id=None,
            id=1,
            media=None,
            text=None,
            caption_entities=None,
            entities=None,
        )
        with mock.patch.object(
            bot_module, "upload_telegram_chat_message", new=mock.AsyncMock()
        ) as upload_mock:
            _run(bot_module.forward_normal_content(client, node, message))
            upload_mock.assert_awaited_once()

        message.caption = None
        bot_module._bot.app.get_caption_name = mock.Mock(return_value="adcaption")
        bot_module._bot.app.is_match_advertisement = mock.Mock(return_value=True)
        with mock.patch.object(
            bot_module, "upload_telegram_chat_message", new=mock.AsyncMock()
        ) as upload_mock:
            _run(bot_module.forward_normal_content(client, node, message))
            upload_mock.assert_not_awaited()

        bot_module._bot.app.get_caption_name = mock.Mock(return_value=None)
        bot_module._bot.app.is_match_advertisement = mock.Mock(return_value=False)
        node.download_filter = "filter"
        bot_module._bot.filter.exec = mock.Mock(return_value=False)
        message.media_group_id = "g"
        with mock.patch.object(bot_module, "set_meta_data"), mock.patch.object(
            bot_module, "proc_cache_forward", new=mock.AsyncMock()
        ) as proc_mock, mock.patch.object(
            bot_module, "report_bot_forward_status", new=mock.AsyncMock()
        ) as report_mock:
            _run(bot_module.forward_normal_content(client, node, message))
        proc_mock.assert_awaited_once()
        report_mock.assert_awaited_once()
        self.assertEqual(node.upload_status[1], UploadStatus.SkipUpload)

        bot_module._bot.download_chat_task = mock.AsyncMock()
        _run(bot_module.forward_msg(node, 9))
        bot_module._bot.download_chat_task.assert_awaited_once()

    def test_check_new_messages_and_monitor(self):
        client = mock.Mock()
        node = TaskNode(1, task_id=1, from_user_id=1)
        node.has_protected_content = False

        async def history(*_args, **_kwargs):
            yield SimpleNamespace(id=5)

        with mock.patch.object(bot_module, "get_chat_history_v2", side_effect=history):
            self.assertEqual(_run(bot_module.check_new_messages(client, 1, node, 0)), 5)

        with mock.patch.object(
            bot_module, "get_chat_history_v2", side_effect=history
        ), mock.patch.object(
            bot_module, "forward_normal_content", new=mock.AsyncMock()
        ) as forward_mock, mock.patch.object(
            bot_module, "report_bot_status", new=mock.AsyncMock()
        ):
            self.assertEqual(_run(bot_module.check_new_messages(client, 1, node, 1)), 5)
        forward_mock.assert_awaited_once()

        node.has_protected_content = True
        bot_module._bot.add_download_task = mock.AsyncMock()
        with mock.patch.object(bot_module, "get_chat_history_v2", side_effect=history):
            self.assertEqual(_run(bot_module.check_new_messages(client, 1, node, 1)), 5)
        bot_module._bot.add_download_task.assert_awaited_once()

        with mock.patch.object(
            bot_module,
            "get_chat_history_v2",
            side_effect=RuntimeError("bad"),
        ):
            self.assertEqual(_run(bot_module.check_new_messages(client, 1, node, 1)), 1)

        bot_module._bot.is_running = True
        bot_module._bot.listen_forward_chat = {1: node}
        node.is_running = True

        async def stop_sleep(_seconds):
            bot_module._bot.is_running = False

        with mock.patch.object(
            bot_module,
            "check_new_messages",
            new=mock.AsyncMock(return_value=7),
        ) as check_mock, mock.patch.object(bot_module.asyncio, "sleep", new=stop_sleep):
            _run(bot_module.start_message_monitor())
        check_mock.assert_awaited_once()

    def test_set_listen_forward_msg(self):
        client = mock.Mock()
        client.send_message = mock.AsyncMock()
        message = SimpleNamespace(
            text="/listen_forward", from_user=SimpleNamespace(id=1), id=2
        )
        _run(bot_module.set_listen_forward_msg(client, message))

        node = TaskNode(1, task_id=1, from_user_id=1)
        bot_module._bot.app = mock.Mock()
        bot_module._bot.app.loop.create_task = _mock_create_task("monitor")
        with mock.patch.object(
            bot_module,
            "get_forward_task_node",
            new=mock.AsyncMock(return_value=None),
        ):
            message.text = "/listen_forward src dst"
            _run(bot_module.set_listen_forward_msg(client, message))

        with mock.patch.object(
            bot_module,
            "get_forward_task_node",
            new=mock.AsyncMock(return_value=node),
        ):
            message.text = "/listen_forward src dst filter"
            _run(bot_module.set_listen_forward_msg(client, message))
        self.assertIn(1, bot_module._bot.listen_forward_chat)
        self.assertEqual(bot_module._bot.monitor_task, "monitor")

        existing = TaskNode(2, task_id=2)
        bot_module._bot.listen_forward_chat = {1: existing}
        bot_module._bot.remove_task_node = mock.Mock()
        bot_module._bot.monitor_task = "monitor"
        with mock.patch.object(
            bot_module,
            "get_forward_task_node",
            new=mock.AsyncMock(return_value=node),
        ):
            _run(bot_module.set_listen_forward_msg(client, message))
        bot_module._bot.remove_task_node.assert_called_once_with(2)

    def test_stop_and_callback_handlers(self):
        client = mock.Mock()
        client.send_message = mock.AsyncMock()
        client.edit_message_text = mock.AsyncMock()
        message = SimpleNamespace(chat=SimpleNamespace(id=1))
        _run(bot_module.stop(client, message))
        client.send_message.assert_awaited_once()

        query = SimpleNamespace(
            data="stop_download",
            message=SimpleNamespace(
                from_user=SimpleNamespace(id=999),
                chat=SimpleNamespace(id=1),
                id=2,
            ),
            answer=mock.AsyncMock(),
        )
        bot_module._bot.task_node = {}
        _run(bot_module.stop_task(client, query, "stop_download", TaskType.Download))
        self.assertIn("No Task", client.edit_message_text.await_args.args[2])

        bot_module._bot.task_node = {
            i: TaskNode(1, task_id=i, task_type=TaskType.Download) for i in range(1, 6)
        }
        for node in bot_module._bot.task_node.values():
            node.is_running = True
            node.total_task = 1
            node.total_download_task = 0
        _run(bot_module.stop_task(client, query, "stop_download", TaskType.Download))
        self.assertIn("Stop", client.edit_message_text.await_args.args[2])

        query.data = "stop_download task 1"
        bot_module._bot.stop_task = mock.Mock()
        _run(bot_module.stop_task(client, query, "stop_download", TaskType.Download))
        bot_module._bot.stop_task.assert_called_once_with(
            "1", task_type=TaskType.Download
        )

        with mock.patch.object(
            bot_module, "stop_task", new=mock.AsyncMock()
        ) as stop_mock:
            query.data = "stop_download task 1"
            _run(bot_module.on_query_handler(client, query))
        stop_mock.assert_awaited_once()

    def test_menu_wizard_filter_language_and_listen_controls(self):
        client = mock.Mock()
        client.send_message = mock.AsyncMock()
        client.edit_message_text = mock.AsyncMock()
        client.set_bot_commands = mock.AsyncMock()
        bot_module._bot.update_config = mock.Mock()
        bot_module._bot.user_states = {}
        bot_module._bot.app.set_language = mock.Mock()

        def _query(data):
            return SimpleNamespace(
                data=data,
                message=SimpleNamespace(chat=SimpleNamespace(id=42), id=7),
                answer=mock.AsyncMock(),
            )

        # Control center pause/resume
        _run(bot_module.on_query_handler(client, _query("ctrl:pause")))
        self.assertEqual(
            bot_module.get_download_snapshot()[1],
            bot_module.DownloadState.StopDownload,
        )
        _run(bot_module.on_query_handler(client, _query("ctrl:resume")))
        self.assertEqual(
            bot_module.get_download_snapshot()[1],
            bot_module.DownloadState.Downloading,
        )

        # Language inline button
        _run(bot_module.on_query_handler(client, _query("lang:ZH")))
        bot_module._bot.app.set_language.assert_called_once_with(bot_module.Language.ZH)

        # Filter preset and clear
        _run(bot_module.on_query_handler(client, _query("filter:set:video")))
        self.assertEqual(bot_module._bot.download_filter, "media_type == 'video'")
        _run(bot_module.on_query_handler(client, _query("filter:clear")))
        self.assertEqual(bot_module._bot.download_filter, "")

        # Guided download wizard flow
        _run(bot_module.on_query_handler(client, _query("wiz:start:download")))
        msg = SimpleNamespace(
            text="https://t.me/demo_chat",
            from_user=SimpleNamespace(id=42),
            chat=SimpleNamespace(id=42),
        )
        _run(bot_module.handle_wizard_input(client, msg))
        _run(bot_module.on_query_handler(client, _query("wiz:range:1:0")))
        _run(bot_module.on_query_handler(client, _query("wiz:filter:video")))
        with mock.patch.object(
            bot_module, "_start_range_download", new=mock.AsyncMock()
        ) as start_dl:
            _run(bot_module.on_query_handler(client, _query("wiz:confirm")))
            start_dl.assert_awaited_once()
        self.assertNotIn(42, bot_module._bot.user_states)

        # Listen rule stop
        listen_node = TaskNode(
            999,
            task_id=5,
            task_type=TaskType.ListenForward,
            upload_telegram_chat_id=888,
        )
        listen_node.is_running = True
        listen_node.chat_title = "News"
        bot_module._bot.listen_forward_chat = {999: listen_node}
        bot_module._bot.task_node = {5: listen_node}
        _run(bot_module.on_query_handler(client, _query("listen:stop:999")))
        self.assertEqual(bot_module._bot.listen_forward_chat, {})
        self.assertTrue(listen_node.is_stop_transmission)

    def test_wizard_group_chat_uses_from_user_id_and_handles_none_message(self):
        client = mock.Mock()
        client.send_message = mock.AsyncMock()
        client.edit_message_text = mock.AsyncMock()
        bot_module._bot.user_states = {}

        # Group chat where from_user.id (101) != chat.id (-100999)
        group_query = SimpleNamespace(
            data="wiz:start:download",
            from_user=SimpleNamespace(id=101),
            message=SimpleNamespace(chat=SimpleNamespace(id=-100999), id=10),
            answer=mock.AsyncMock(),
        )
        _run(bot_module.on_query_handler(client, group_query))
        self.assertIn(101, bot_module._bot.user_states)
        self.assertNotIn(-100999, bot_module._bot.user_states)

        # Another user in the same group does not collide with user 101
        other_msg = SimpleNamespace(
            text="https://t.me/other",
            from_user=SimpleNamespace(id=102),
            chat=SimpleNamespace(id=-100999),
        )
        _run(bot_module.handle_wizard_input(client, other_msg))
        self.assertEqual(bot_module._bot.user_states[101]["step"], "src")

        # User 101 advances the wizard seamlessly
        owner_msg = SimpleNamespace(
            text="https://t.me/owner_src",
            from_user=SimpleNamespace(id=101),
            chat=SimpleNamespace(id=-100999),
        )
        _run(bot_module.handle_wizard_input(client, owner_msg))
        self.assertEqual(bot_module._bot.user_states[101]["step"], "range")
        self.assertEqual(
            bot_module._bot.user_states[101]["src"], "https://t.me/owner_src"
        )

        # Callback with message=None exits safely without AttributeError
        inline_query = SimpleNamespace(
            data="wiz:start:download",
            from_user=SimpleNamespace(id=101),
            message=None,
            answer=mock.AsyncMock(),
        )
        _run(bot_module.on_query_handler(client, inline_query))
        inline_query_link = SimpleNamespace(
            data="link:dl:abc",
            from_user=SimpleNamespace(id=101),
            message=None,
            answer=mock.AsyncMock(),
        )
        _run(bot_module.on_query_handler(client, inline_query_link))

    def test_wizard_localization_and_html_escaped_forward_errors(self):
        from module import language as lang_module

        prev = lang_module._language  # pylint: disable=protected-access
        client = mock.Mock()
        client.send_message = mock.AsyncMock()
        client.edit_message_text = mock.AsyncMock()
        try:
            lang_module.set_language(bot_module.Language.ZH)
            _run(bot_module._begin_wizard(client, 77, "download"))
            zh_text = client.send_message.await_args.args[1]
            self.assertIn("请发送来源频道/群组链接", zh_text)

            lang_module.set_language(bot_module.Language.EN)
            _run(bot_module._begin_wizard(client, 77, "download"))
            en_text = client.send_message.await_args.args[1]
            self.assertIn("Send source channel/group link", en_text)
        finally:
            lang_module.set_language(prev)

        node = TaskNode(10, from_user_id=77, reply_message_id=5, task_id=3)
        node.has_protected_content = False

        async def _boom(*_a, **_kw):
            raise RuntimeError("<script>alert(1)</script>")
            yield  # pragma: no cover

        with mock.patch.object(bot_module, "get_chat_history_v2", side_effect=_boom):
            _run(bot_module._execute_forward_node(client, 77, node, 1))
        edited = client.edit_message_text.await_args.args[2]
        self.assertIn("&lt;script&gt;alert(1)&lt;/script&gt;", edited)
        self.assertNotIn("<script>", edited)
        self.assertEqual(
            client.edit_message_text.await_args.kwargs.get("parse_mode"),
            pyrogram.enums.ParseMode.HTML,
        )

    def test_user_states_ttl_and_refresh_toast(self):
        bot_module._bot.user_states = {}
        bot_module._bot.set_user_state(1, {"step": "src"}, now=100.0)
        self.assertIsNotNone(bot_module._bot.get_user_state(1, now=150.0))
        # Expired after USER_STATE_TTL_SECONDS
        self.assertIsNone(
            bot_module._bot.get_user_state(
                1, now=150.0 + bot_module.USER_STATE_TTL_SECONDS + 1.0
            )
        )

        # Capacity cap evicts oldest entries
        for i in range(bot_module.MAX_USER_STATES + 10):
            bot_module._bot.set_user_state(i, {"step": "src"}, now=1000.0 + i)
        self.assertEqual(len(bot_module._bot.user_states), bot_module.MAX_USER_STATES)
        self.assertNotIn(0, bot_module._bot.user_states)

        # task:refresh on missing task sends toast answer
        client = mock.Mock()
        query = SimpleNamespace(
            data="task:refresh:999",
            from_user=SimpleNamespace(id=1),
            message=SimpleNamespace(chat=SimpleNamespace(id=1), id=2),
            answer=mock.AsyncMock(),
        )
        _run(bot_module.on_query_handler(client, query))
        query.answer.assert_awaited_once_with("No Task")
