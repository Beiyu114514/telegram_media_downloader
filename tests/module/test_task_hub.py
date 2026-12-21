"""Tests for module.task_hub unified DTOs, routing, pause/resume, and retries."""

from __future__ import annotations

import asyncio
import unittest
from types import SimpleNamespace
from unittest import mock

from module import download_stat, task_hub, task_store
from module.app import TaskNode


class _StubClient:
    def __init__(self, messages_by_id: dict):
        self.messages_by_id = messages_by_id
        self.calls: list[tuple] = []

    async def get_messages(self, chat_id, message_ids):
        self.calls.append((chat_id, message_ids))
        return self.messages_by_id.get(message_ids)


class TaskHubTestCase(unittest.TestCase):
    """Verify merged task hub view, bot/user client routing, and batch retry."""

    def setUp(self):
        download_stat.clear_finished_downloads()
        download_stat.set_download_state(download_stat.DownloadState.Downloading)

    def test_build_unified_tasks_merges_resume_bytes_and_redacts_when_hidden(self):
        node = TaskNode(chat_id=77)
        node.task_source = "dm_forward"
        node.media_group_id = "mg-9"
        node.ad_notice = {"score": 7, "rules": [{"rule": "link"}]}
        task_store.mark_paused(
            77,
            10,
            paused_by="task",
            resume_path="/tmp/secret.mp4.resume.part",
            resume_bytes=1024 * 1024,
            node=node,
        )
        task_store.update_resume_progress(
            77, 10, "/tmp/secret.mp4.resume.part", 1024 * 1024
        )
        download_stat.mark_download_paused(
            77, 10, paused_by="task", down_byte=0, total_size=2 * 1024 * 1024
        )

        # Update file name/path on store record so redaction is tested.
        with task_store.batch():
            task_store.mark_downloading(77, 11, node=node)
            task_store.mark_finished(
                77,
                11,
                task_store.TASK_STATUS_FAILED,
                node=node,
                file_name="secret.mp4",
                file_path="/downloads/secret.mp4",
                error="timeout",
            )

        items = task_hub.build_unified_tasks(hide_file_name=True)
        by_id = {it["id"]: it for it in items}
        self.assertEqual(by_id["77:10"]["downloaded_bytes"], 1024 * 1024)
        self.assertEqual(by_id["77:10"]["progress"], 50.0)
        self.assertEqual(by_id["77:10"]["source"], "dm_forward")
        self.assertEqual(by_id["77:10"]["ad_notice"]["score"], 7)
        self.assertEqual(by_id["77:11"]["file_name"], "****.mp4")
        self.assertEqual(by_id["77:11"]["save_path"], "")
        self.assertEqual(by_id["77:11"]["error"], "timeout")
        self.assertTrue(by_id["77:11"]["can_retry"])

    def test_retry_routes_dm_to_bot_client_and_handles_deleted_message(self):
        dm_node = TaskNode(chat_id=10)
        dm_node.task_source = "dm_forward"
        user_node = TaskNode(chat_id=-100)
        user_node.task_source = "config"

        task_store.mark_finished(
            10, 1, task_store.TASK_STATUS_FAILED, node=dm_node, error="boom"
        )
        task_store.mark_finished(
            -100, 2, task_store.TASK_STATUS_FAILED, node=user_node, error="boom"
        )
        task_store.mark_finished(
            -100, 3, task_store.TASK_STATUS_FAILED, node=user_node, error="boom"
        )

        bot_client = _StubClient({1: SimpleNamespace(id=1, empty=False)})
        user_client = _StubClient({2: SimpleNamespace(id=2, empty=False), 3: None})
        enqueued: list[tuple] = []

        async def add_fn(msg, node):
            enqueued.append((msg.id, node.task_source, node.client))
            return True

        fake_app = SimpleNamespace(
            telegram_client=user_client, add_download_task_fn=add_fn
        )
        fake_bot_mod = SimpleNamespace(_bot=SimpleNamespace(bot=bot_client))
        with mock.patch.dict("sys.modules", {"module.bot": fake_bot_mod}):
            summary = asyncio.run(task_hub.retry_all_failed(fake_app))

        self.assertEqual(summary["retried"], 2)
        self.assertEqual(summary["failed"], 1)
        self.assertEqual(bot_client.calls, [(10, 1)])
        self.assertIn((-100, 2), user_client.calls)
        self.assertIn((-100, 3), user_client.calls)
        by_msg = {mid: (src, cli) for mid, src, cli in enqueued}
        self.assertIs(by_msg[1][1], bot_client)
        self.assertIsNone(by_msg[2][1])
        self.assertIn("deleted", task_store.get_task(-100, 3)["error"])

    def test_global_pause_and_resume_preserves_per_task_pause(self):
        task_store.mark_downloading(50, 1)
        task_store.mark_paused(50, 2, paused_by="task")

        paused_count = task_hub.pause_all_active_for_global()
        self.assertEqual(paused_count, 1)
        self.assertEqual(task_store.get_task(50, 1)["paused_by"], "global")
        self.assertEqual(task_store.get_task(50, 2)["paused_by"], "task")

        user_client = _StubClient({1: SimpleNamespace(id=1, empty=False)})
        enqueued: list[int] = []

        async def add_fn(msg, _node):
            enqueued.append(msg.id)
            return True

        fake_app = SimpleNamespace(
            telegram_client=user_client, add_download_task_fn=add_fn
        )
        resumed = asyncio.run(task_hub.resume_globally_paused(fake_app))
        self.assertEqual(resumed, 1)
        self.assertEqual(enqueued, [1])
        self.assertEqual(
            task_store.get_task(50, 2)["status"], task_store.TASK_STATUS_PAUSED
        )
