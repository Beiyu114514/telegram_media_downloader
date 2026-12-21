"""Tests for private DM intake album aggregation, ad notice, and force re-download."""

from __future__ import annotations

import asyncio
import unittest
from types import SimpleNamespace
from unittest import mock

import media_downloader
from module import dedup, dm_intake, task_store
from module.app import TaskNode


class _FakeBotClient:
    def __init__(self, messages_by_id: dict | None = None):
        self.sent: list[dict] = []
        self.edited: list[dict] = []
        self.messages_by_id = messages_by_id or {}

    async def send_message(self, chat_id, text, **kwargs):
        msg_id = 500 + len(self.sent)
        self.sent.append(
            {"chat_id": chat_id, "text": text, "kwargs": kwargs, "id": msg_id}
        )
        return SimpleNamespace(id=msg_id)

    async def edit_message_text(self, chat_id, message_id, text, **kwargs):
        self.edited.append(
            {
                "chat_id": chat_id,
                "message_id": message_id,
                "text": text,
                "kwargs": kwargs,
            }
        )
        return SimpleNamespace(id=message_id)

    async def get_messages(self, chat_id, message_ids):
        del chat_id
        return self.messages_by_id.get(message_ids)


class _FakeApp:
    dedup_enabled = True

    def evaluate_ad_message(self, _message, caption_override=""):
        matched = "t.me/spam" in (caption_override or "")
        if matched:
            rule = SimpleNamespace(to_dict=lambda: {"rule": "spam_link", "weight": 8})
            return SimpleNamespace(matched=True, score=8, reasons=[rule])
        return SimpleNamespace(matched=False, score=0, reasons=[])


def _make_media_msg(
    msg_id: int,
    *,
    chat_id: int = 42,
    group_id: str = "",
    caption: str = "",
    file_unique_id: str = "uid-1",
):
    doc = SimpleNamespace(
        file_unique_id=file_unique_id, file_size=2048, file_name=f"f{msg_id}.mp4"
    )
    return SimpleNamespace(
        id=msg_id,
        chat=SimpleNamespace(id=chat_id, first_name="Alice"),
        forward_from_chat=SimpleNamespace(id=-1001, title="SrcChan"),
        forward_from_message_id=900 + msg_id,
        media=SimpleNamespace(value="document"),
        document=doc,
        photo=None,
        video=None,
        audio=None,
        voice=None,
        video_note=None,
        animation=None,
        sticker=None,
        media_group_id=group_id or None,
        caption=caption,
        empty=False,
    )


class DMIntakeTestCase(unittest.TestCase):
    """Verify album single card, allow_with_notice, and skip_with_force_btn."""

    def test_album_debounce_inherits_caption_and_emits_single_card_with_ad_notice(self):
        manager = dm_intake.DMIntakeManager()
        bot_client = _FakeBotClient()
        added_tasks: list[tuple] = []
        nodes: list[TaskNode] = []

        async def add_download_task(msg, node):
            added_tasks.append((msg, node))
            task_store.mark_pending(node.chat_id, msg.id, node=node)
            return True

        fake_bot = SimpleNamespace(
            app=_FakeApp(),
            bot=bot_client,
            gen_task_id=lambda: 7,
            add_task_node=nodes.append,
            add_download_task=add_download_task,
        )

        m1 = _make_media_msg(
            11, group_id="grp-1", caption="join t.me/spam", file_unique_id="u1"
        )
        m2 = _make_media_msg(12, group_id="grp-1", caption="", file_unique_id="u2")

        async def _run():
            with mock.patch.object(dm_intake, "ALBUM_QUIET_SECONDS", 0.05):
                await manager.enqueue(fake_bot, bot_client, m1)
                await manager.enqueue(fake_bot, bot_client, m2)
                await asyncio.sleep(0.15)

        asyncio.run(_run())
        self.assertEqual(len(bot_client.sent), 1)
        self.assertIn("score=<code>8</code>", bot_client.sent[0]["text"])
        self.assertEqual(len(nodes), 1)
        self.assertEqual(nodes[0].media_group_id, "grp-1")
        self.assertEqual(nodes[0].task_source, "dm_forward")
        self.assertEqual(len(added_tasks), 2)
        self.assertEqual(added_tasks[1][0].caption, "join t.me/spam")
        self.assertEqual(task_store.get_task(42, 11)["ad_notice"]["score"], 8)

    def test_duplicate_skipped_with_force_button_reenqueues_with_force_flag(self):
        dedup.record_media(
            dedup.LOCAL_SCOPE,
            "dup-uid",
            chat_id=99,
            message_id=1,
            file_name="dup.mp4",
            file_path="",
            size_bytes=1024,
        )
        msg = _make_media_msg(21, file_unique_id="dup-uid")
        bot_client = _FakeBotClient({21: msg})
        added_tasks: list[tuple] = []

        async def add_download_task(m, node):
            added_tasks.append((m, node))
            return True

        fake_bot = SimpleNamespace(
            app=_FakeApp(),
            bot=bot_client,
            gen_task_id=lambda: 9,
            add_task_node=lambda _n: None,
            add_download_task=add_download_task,
        )
        manager = dm_intake.DMIntakeManager()

        async def _run():
            await manager.enqueue(fake_bot, bot_client, msg)
            self.assertEqual(len(added_tasks), 0)
            self.assertEqual(len(bot_client.sent), 1)
            btn = bot_client.sent[0]["kwargs"]["reply_markup"].inline_keyboard[0][0]
            self.assertTrue(btn.callback_data.startswith("dm:force:"))
            query = SimpleNamespace(
                message=SimpleNamespace(id=500, chat=SimpleNamespace(id=42))
            )
            handled = await manager.handle_callback(
                fake_bot, bot_client, query, btn.callback_data
            )
            self.assertTrue(handled)

        asyncio.run(_run())
        self.assertEqual(len(added_tasks), 1)
        self.assertTrue(added_tasks[0][1].force_download)

    def test_add_download_task_bypasses_legacy_ad_block_for_dm_forward(self):
        msg = _make_media_msg(31, caption="blocked-ad", file_unique_id="u31")
        node = TaskNode(chat_id=42)
        node.task_source = "dm_forward"
        while not media_downloader.queue.empty():
            media_downloader.queue.get_nowait()

        with mock.patch.object(
            media_downloader.app, "is_match_advertisement", return_value=True
        ):
            added = asyncio.run(media_downloader.add_download_task(msg, node))
        self.assertTrue(added)
        self.assertEqual(media_downloader.queue.qsize(), 1)
        media_downloader.queue.get_nowait()

    def test_report_bot_status_skips_dm_forward_and_album_callback(self):
        from module.pyrogram_extension import _report_bot_status

        bot_client = _FakeBotClient()
        node = TaskNode(
            chat_id=42, from_user_id=42, reply_message_id=500, bot=bot_client
        )
        node.task_source = "dm_forward"
        asyncio.run(_report_bot_status(bot_client, node, immediate_reply=True))
        self.assertEqual(bot_client.edited, [])

        node2 = TaskNode(
            chat_id=43, from_user_id=43, reply_message_id=501, bot=bot_client
        )
        node2.album_card_callback = mock.AsyncMock()
        asyncio.run(_report_bot_status(bot_client, node2, immediate_reply=True))
        self.assertEqual(bot_client.edited, [])

    def test_single_file_dm_retry_only_retries_current_message(self):
        manager = dm_intake.DMIntakeManager()
        bot_client = _FakeBotClient()
        fake_bot = SimpleNamespace(
            app=_FakeApp(),
            bot=bot_client,
            gen_task_id=lambda: 15,
            add_task_node=lambda _n: None,
            add_download_task=mock.AsyncMock(return_value=True),
        )
        m1 = _make_media_msg(41, chat_id=42, file_unique_id="u41")
        m2 = _make_media_msg(42, chat_id=42, file_unique_id="u42")

        async def _run():
            await manager.enqueue(fake_bot, bot_client, m1)
            await manager.enqueue(fake_bot, bot_client, m2)
            with mock.patch.object(
                dm_intake.task_hub, "retry_all_failed", new=mock.AsyncMock()
            ) as retry_mock:
                query = SimpleNamespace(
                    message=SimpleNamespace(id=500, chat=SimpleNamespace(id=42))
                )
                await manager.handle_callback(
                    fake_bot, bot_client, query, "dm:retry:42:41"
                )
                retry_mock.assert_awaited_once()
                _, kwargs = retry_mock.await_args
                self.assertEqual(kwargs.get("message_ids"), [41])
                self.assertNotIn("media_group_id", kwargs)

        asyncio.run(_run())

    def test_force_redownload_attaches_card_and_handles_missing_message(self):
        dedup.record_media(
            dedup.LOCAL_SCOPE,
            "force-card-uid",
            chat_id=99,
            message_id=2,
            file_name="dup2.mp4",
            file_path="",
            size_bytes=1024,
        )
        msg = _make_media_msg(61, file_unique_id="force-card-uid")
        bot_client = _FakeBotClient({61: msg})
        nodes: list[TaskNode] = []
        fake_bot = SimpleNamespace(
            app=_FakeApp(),
            bot=bot_client,
            gen_task_id=lambda: 19,
            add_task_node=nodes.append,
            add_download_task=mock.AsyncMock(return_value=True),
        )
        manager = dm_intake.DMIntakeManager()

        async def _run():
            await manager.enqueue(fake_bot, bot_client, msg)
            btn = bot_client.sent[0]["kwargs"]["reply_markup"].inline_keyboard[0][0]
            query = SimpleNamespace(
                message=SimpleNamespace(id=500, chat=SimpleNamespace(id=42))
            )
            await manager.handle_callback(
                fake_bot, bot_client, query, btn.callback_data
            )
            self.assertEqual(nodes[0].reply_message_id, 500)
            self.assertTrue(callable(nodes[0].album_card_callback))

            # Missing message case gives clear feedback
            tok = manager._store_force_entry(42, 999, "Gone")
            await manager.handle_callback(
                fake_bot, bot_client, query, f"dm:force:{tok}"
            )
            self.assertIn("999", bot_client.edited[-1]["text"])

        asyncio.run(_run())

    def test_render_album_card_truncates_before_html_escape(self):
        from module import download_stat

        download_stat.clear_finished_downloads()
        node = TaskNode(chat_id=55, task_id=1)
        evil_name = "a" * 31 + "&<b>"
        download_stat.mark_download_finished(
            55, 1, download_stat.TASK_STATUS_FAILED, file_name=evil_name
        )
        text, _ = dm_intake._render_album_card("Title", node, [1])
        self.assertIn("&amp;", text)
        self.assertNotIn("&a\n", text)
        self.assertFalse(text.endswith("&"))

    def test_groups_pruning_enforces_ttl_and_max_size(self):
        import time

        manager = dm_intake.DMIntakeManager()
        with mock.patch.object(dm_intake, "MAX_GROUPS", 3), mock.patch.object(
            dm_intake, "GROUP_FINISHED_TTL_SECONDS", 10.0
        ):
            for idx in range(5):
                node = TaskNode(chat_id=70, task_id=idx)
                node.media_group_id = f"g-{idx}"
                manager._groups[f"g-{idx}"] = {
                    "node": node,
                    "msg_ids": [idx],
                    "finished_at": time.monotonic() - (20.0 if idx == 0 else 0.0),
                }
            with manager._lock:
                manager._prune_groups_locked()
            self.assertNotIn("g-0", manager._groups)
            self.assertLessEqual(len(manager._groups), 3)
