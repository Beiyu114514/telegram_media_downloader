"""Tests for the persistent task store and crash recovery metadata."""

import json
import os
import tempfile
import unittest
from unittest import mock

from module import task_store
from module.app import TaskNode, TaskType


class TaskStoreTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.path = os.path.join(self.tmp.name, "tasks.json")
        task_store.configure(self.path)

    def tearDown(self):
        task_store.configure(None)
        self.tmp.cleanup()

    def test_pending_downloading_finished_transitions(self):
        node = TaskNode(
            chat_id=123,
            task_id=7,
            upload_telegram_chat_id=-100999,
            task_type=TaskType.Forward,
        )
        record = task_store.mark_pending(123, 42, node=node)
        self.assertEqual(record["status"], task_store.TASK_STATUS_PENDING)
        self.assertEqual(record["source"], "config")
        self.assertEqual(record["node"]["task_type"], TaskType.Forward.value)

        with open(self.path, encoding="utf-8") as task_file:
            payload = json.load(task_file)
        self.assertIn("123:42", payload["tasks"])

        task_store.configure(self.path)  # reload from disk
        stored = task_store.get_task(123, 42)
        self.assertEqual(stored["status"], task_store.TASK_STATUS_PENDING)
        self.assertEqual(stored["node"]["upload_telegram_chat_id"], -100999)

        task_store.mark_downloading(123, 42, node=node)
        self.assertEqual(
            task_store.get_task(123, 42)["status"],
            task_store.TASK_STATUS_DOWNLOADING,
        )

        task_store.mark_finished(
            123,
            42,
            task_store.TASK_STATUS_COMPLETED,
            node=node,
            file_name="a.mp4",
            file_path="/tmp/a.mp4",
            total_bytes=1024,
            downloaded_bytes=1024,
        )
        finished = task_store.get_task(123, 42)
        self.assertEqual(finished["status"], task_store.TASK_STATUS_COMPLETED)
        self.assertEqual(finished["file_name"], "a.mp4")
        self.assertEqual(finished["downloaded_bytes"], 1024)
        self.assertIsNotNone(finished["finished_at"])

    def test_bot_source_roundtrip_and_failed_error(self):
        node = TaskNode(chat_id=-1001, task_id=9, bot=object())
        task_store.mark_pending(-1001, 5, node=node)
        stored = task_store.get_task(-1001, 5)
        self.assertEqual(stored["source"], "bot")
        task_store.mark_finished(
            -1001,
            5,
            task_store.TASK_STATUS_FAILED,
            node=node,
            error="boom",
        )
        failed = task_store.get_task(-1001, 5)
        self.assertEqual(failed["status"], task_store.TASK_STATUS_FAILED)
        self.assertEqual(failed["error"], "boom")

    def test_unfinished_tasks_and_mark_recovered(self):
        task_store.mark_pending(1, 1)
        task_store.mark_pending(1, 2)
        task_store.mark_downloading(1, 2)
        task_store.mark_finished(1, 3, task_store.TASK_STATUS_COMPLETED)

        unfinished = task_store.get_unfinished_tasks()
        self.assertEqual([item["message_id"] for item in unfinished], [1, 2])

        downloaded = task_store.get_task(1, 2)
        recovered = task_store.mark_recovered(downloaded)
        self.assertEqual(recovered["status"], task_store.TASK_STATUS_PENDING)
        self.assertIsNone(recovered["started_at"])
        self.assertEqual(recovered["recovery_count"], 1)

        self.assertEqual(
            [item["message_id"] for item in task_store.get_unfinished_tasks()],
            [1, 2],
        )
        self.assertEqual(task_store.get_unfinished_tasks(source="bot"), [])

    def test_history_is_bounded_but_unfinished_is_kept(self):
        with mock.patch.object(task_store, "MAX_HISTORY_TASKS", 3):
            task_store.mark_pending(9, 99)
            for message_id in range(1, 6):
                task_store.mark_finished(
                    9, message_id, task_store.TASK_STATUS_COMPLETED
                )
        self.assertEqual(len(task_store.list_tasks()), 4)
        self.assertIsNotNone(task_store.get_task(9, 99))
        self.assertIsNotNone(task_store.get_task(9, 5))
        self.assertIsNone(task_store.get_task(9, 1))

    def test_corrupt_file_is_tolerated(self):
        with open(self.path, "w", encoding="utf-8") as task_file:
            task_file.write("{not json")
        self.assertIsNone(task_store.get_task(1, 1))
        task_store.mark_pending(1, 1)
        self.assertIsNotNone(task_store.get_task(1, 1))

    def test_batch_coalesces_writes_and_flushes_on_exit(self):
        real_write = task_store._atomic_write_locked
        with mock.patch.object(
            task_store, "_atomic_write_locked", side_effect=real_write
        ) as write_mock:
            with task_store.batch(max_ops=100, max_interval=60):
                for message_id in range(10):
                    task_store.mark_pending(1, message_id)
                self.assertEqual(write_mock.call_count, 0)
            self.assertEqual(write_mock.call_count, 1)

        task_store.configure(self.path)
        self.assertEqual(len(task_store.get_unfinished_tasks(chat_id=1)), 10)

    def test_remove_and_clear_history(self):
        task_store.mark_pending(1, 1)
        task_store.mark_finished(1, 2, task_store.TASK_STATUS_FAILED)
        self.assertTrue(task_store.remove_task(1, 1))
        self.assertFalse(task_store.remove_task(1, 1))
        self.assertEqual(task_store.clear_history(), 1)
        self.assertEqual(task_store.list_tasks(), [])
