"""Extra branch tests for module.task_store."""

import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

from module import task_store
from module.app import TaskNode


class TaskStoreExtraTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "tasks.json")
        task_store.configure(self.path)

    def tearDown(self):
        task_store.configure(None)
        self.tmp.cleanup()

    def test_copy_and_serialize_edge_cases(self):
        record = {"node": "plain"}
        copied = task_store._copy(record)
        self.assertEqual(copied["node"], "plain")
        self.assertEqual(task_store._copy({"node": {"a": 1}})["node"], {"a": 1})
        self.assertTrue(task_store.default_task_file().endswith("tasks.json"))
        self.assertEqual(task_store.serialize_node(None), {})
        node = TaskNode(1)
        node.task_type = SimpleNamespace(name="Custom")
        data = task_store.serialize_node(node)
        self.assertEqual(data["task_type"], "Custom")

        built = task_store._build_record(
            None, None, node=TaskNode(chat_id=7), config_key="key"
        )
        self.assertEqual(built["chat_id"], 7)
        self.assertIsNone(built["message_id"])
        self.assertEqual(built["config_key"], "key")

    def test_mark_pending_preserves_existing_task_id(self):
        task_store.mark_pending(1, 1, task_id=5)
        record = task_store.mark_pending(1, 1)
        self.assertEqual(record["task_id"], 5)

    def test_mark_finished_validation_and_defaults(self):
        with self.assertRaises(ValueError):
            task_store.mark_finished(1, 1, "invalid")
        task_store.mark_finished(
            1, 1, task_store.TASK_STATUS_COMPLETED, file_name="x.mp4"
        )
        stored = task_store.get_task(1, 1)
        self.assertEqual(stored["file_path"], "x.mp4")

        task_store.mark_finished(
            1,
            2,
            task_store.TASK_STATUS_COMPLETED,
            total_bytes=100,
            skip_reason="done",
        )
        stored = task_store.get_task(1, 2)
        self.assertEqual(stored["downloaded_bytes"], 100)
        self.assertEqual(stored["skip_reason"], "done")

        downloading = task_store.mark_downloading(2, 2)
        self.assertEqual(downloading["status"], task_store.TASK_STATUS_DOWNLOADING)

    def test_mark_recovered_missing_record(self):
        result = task_store.mark_recovered(
            {"key": "9:9", "chat_id": 9, "message_id": 9}
        )
        self.assertEqual(result["key"], "9:9")

    def test_list_tasks_filters(self):
        task_store.mark_pending(1, 1)
        task_store.mark_finished(1, 2, task_store.TASK_STATUS_FAILED)
        self.assertEqual(len(task_store.list_tasks(status="failed", chat_id=1)), 1)
        self.assertEqual(task_store.list_tasks(chat_id="999"), [])
        self.assertEqual(task_store.list_tasks(source="bot"), [])
        self.assertEqual(len(task_store.list_tasks(status="pending")), 1)
        self.assertEqual(len(task_store.list_tasks(source="config")), 2)

    def test_batch_flushes_on_limits(self):
        real_write = task_store._atomic_write_locked
        with mock.patch.object(
            task_store, "_atomic_write_locked", side_effect=real_write
        ) as write_mock:
            with task_store.batch(max_ops=1, max_interval=60):
                task_store.mark_pending(1, 1)
                self.assertEqual(write_mock.call_count, 1)
                task_store.mark_pending(1, 2)
                self.assertEqual(write_mock.call_count, 2)

        with mock.patch.object(
            task_store, "_atomic_write_locked", side_effect=real_write
        ) as write_mock:
            with task_store.batch(max_ops=100, max_interval=0):
                task_store.mark_pending(1, 3)
                self.assertEqual(write_mock.call_count, 1)

    def test_atomic_write_failure_cleanup(self):
        with mock.patch.object(
            task_store.os, "replace", side_effect=OSError("bad")
        ), mock.patch.object(task_store.os, "remove", side_effect=OSError("bad")):
            task_store.mark_pending(1, 1)
        self.assertIsNotNone(task_store.get_task(1, 1))

    def test_reset_variants(self):
        task_store.configure(self.path)
        task_store.reset()
        task_store.mark_pending(1, 1)
        self.assertTrue(os.path.exists(self.path))
        task_store.reset()
        self.assertEqual(task_store.list_tasks(), [])
        task_store.mark_pending(1, 2)
        with mock.patch.object(task_store.os, "remove", side_effect=OSError("bad")):
            task_store.reset()
