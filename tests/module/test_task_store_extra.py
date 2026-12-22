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
        self.tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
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

    def test_mark_pending_preserves_resume_and_file_metadata(self):
        node = TaskNode(chat_id=55, task_id=8)
        node.chat_title = "My Chat"
        node.media_group_id = "mg-42"
        node.ad_notice = {"score": 5, "rules": [{"rule": "url"}]}
        task_store.mark_pending(55, 10, node=node)
        task_store.mark_finished(
            55,
            10,
            task_store.TASK_STATUS_FAILED,
            node=node,
            file_name="clip.mp4",
            file_path="/downloads/clip.mp4",
            total_bytes=4096,
            downloaded_bytes=2048,
            error="timeout",
        )
        task_store.update_resume_progress(
            55,
            10,
            "/tmp/clip.mp4.resume.part",
            2048,
            file_unique_id="uniq-55",
            ad_notice={"score": 5, "rules": [{"rule": "url"}]},
        )

        # Even if re-queued with a bare node, resume & file metadata must remain intact.
        bare_node = TaskNode(chat_id=55)
        pending = task_store.mark_pending(55, 10, node=bare_node)
        self.assertEqual(pending["status"], task_store.TASK_STATUS_PENDING)
        self.assertEqual(pending["resume_path"], "/tmp/clip.mp4.resume.part")
        self.assertEqual(pending["resume_bytes"], 2048)
        self.assertEqual(pending["file_unique_id"], "uniq-55")
        self.assertEqual(pending["downloaded_bytes"], 2048)
        self.assertEqual(pending["total_bytes"], 4096)
        self.assertEqual(pending["file_name"], "clip.mp4")
        self.assertEqual(pending["file_path"], "/downloads/clip.mp4")
        self.assertEqual(pending["media_group_id"], "mg-42")
        self.assertEqual(pending["ad_notice"]["score"], 5)
        self.assertEqual(pending["node"]["chat_title"], "My Chat")

    def test_sqlite_update_resume_progress_and_live_snapshot_records(self):
        db_path = os.path.join(self.tmp.name, "state.db")
        task_store.configure_sqlite(db_path)
        node = TaskNode(chat_id=12, task_id=1)
        task_store.mark_downloading(12, 1, node=node)
        task_store.mark_finished(
            12,
            2,
            task_store.TASK_STATUS_COMPLETED,
            node=node,
            total_bytes=100,
            downloaded_bytes=100,
        )
        task_store.update_resume_progress(
            12, 1, "/tmp/1.mp4.resume.part", 512, file_unique_id="u-1"
        )
        rec = task_store.get_task(12, 1)
        self.assertEqual(rec["resume_bytes"], 512)
        self.assertEqual(rec["file_unique_id"], "u-1")
        active_recs, other_rows = task_store.get_live_snapshot_records()
        self.assertEqual([r["key"] for r in active_recs], ["12:1"])
        self.assertEqual(len(other_rows), 1)
        self.assertEqual(other_rows[0]["key"], "12:2")
        self.assertEqual(other_rows[0]["downloaded_bytes"], 100)

    def test_sqlite_batch_coalesces_writes_and_skips_stale_key(self):
        import threading

        db_path = os.path.join(self.tmp.name, "batch.db")
        task_store.configure_sqlite(db_path)
        db = task_store._sqlite_db()
        real_tx = db.transaction
        tx_count = 0

        class _CountingTx:
            def __call__(self):
                nonlocal tx_count
                tx_count += 1
                return real_tx()

        with mock.patch.object(db, "transaction", side_effect=_CountingTx()):
            with task_store.batch(max_ops=100, max_interval=60):
                for mid in range(1, 26):
                    task_store.mark_pending(100, mid)
                # Buffered read inside batch overlays uncommitted state.
                self.assertEqual(
                    task_store.get_task(100, 1)["status"],
                    task_store.TASK_STATUS_PENDING,
                )
                # Zero transactions fired before exiting the batch.
                self.assertEqual(tx_count, 0)
            self.assertEqual(tx_count, 1)

        # A stale buffered mark_pending must not overwrite a newer concurrent write.
        entered = threading.Event()
        proceed = threading.Event()
        errors = []

        def _batch_writer():
            try:
                with task_store.batch(max_ops=100, max_interval=60):
                    task_store.mark_pending(200, 1)
                    entered.set()
                    proceed.wait(timeout=5)
            except Exception as exc:  # pragma: no cover - assertion guard
                errors.append(exc)

        thread = threading.Thread(target=_batch_writer)
        thread.start()
        self.assertTrue(entered.wait(timeout=5))
        task_store.mark_downloading(200, 1)
        proceed.set()
        thread.join(timeout=5)
        self.assertEqual(errors, [])
        self.assertEqual(
            task_store.get_task(200, 1)["status"],
            task_store.TASK_STATUS_DOWNLOADING,
        )

    def test_sqlite_pause_all_unfinished_and_global_batch_cursor(self):
        db_path = os.path.join(self.tmp.name, "pause.db")
        task_store.configure_sqlite(db_path)
        with task_store.batch(max_ops=100, max_interval=60):
            for mid in range(1, 6):
                task_store.mark_pending(300, mid)
            task_store.mark_downloading(300, 6)
            task_store.mark_paused(300, 7, paused_by="task")
            task_store.mark_finished(300, 8, task_store.TASK_STATUS_COMPLETED)

        paused_keys = task_store.pause_all_unfinished(
            paused_by="global", exclude_keys={"300:5"}
        )
        self.assertEqual(
            sorted(paused_keys),
            ["300:1", "300:2", "300:3", "300:4", "300:6"],
        )
        self.assertEqual(
            task_store.get_task(300, 5)["status"], task_store.TASK_STATUS_PENDING
        )
        self.assertEqual(task_store.get_task(300, 7)["paused_by"], "task")

        seen_keys = []
        cursor = ""
        while True:
            page = task_store.list_paused_by_global_batch(after_key=cursor, limit=2)
            if not page:
                break
            seen_keys.extend(item["key"] for item in page)
            cursor = page[-1]["key"]
        self.assertEqual(seen_keys, ["300:1", "300:2", "300:3", "300:4", "300:6"])

    def test_bump_recovery_count_does_not_regress_status(self):
        db_path = os.path.join(self.tmp.name, "bump.db")
        task_store.configure_sqlite(db_path)
        task_store.mark_downloading(400, 1)
        task_store.bump_recovery_count(400, 1)
        rec = task_store.get_task(400, 1)
        self.assertEqual(rec["status"], task_store.TASK_STATUS_DOWNLOADING)
        self.assertEqual(rec["recovery_count"], 1)

        task_store.mark_finished(400, 2, task_store.TASK_STATUS_FAILED, error="oops")
        task_store.bump_recovery_count(400, 2)
        failed_rec = task_store.get_task(400, 2)
        self.assertEqual(failed_rec["status"], task_store.TASK_STATUS_FAILED)
        self.assertEqual(failed_rec["recovery_count"], 1)
        self.assertEqual(failed_rec["error"], "oops")

    def test_delete_config_tasks_and_reindex_config_keys_sqlite(self):
        db_path = os.path.join(self.tmp.name, "cfg_cleanup.db")
        task_store.configure_sqlite(db_path)

        n0 = TaskNode(chat_id=-100111, config_key=-100111)
        n1 = TaskNode(chat_id=-100111, config_key="-100111#1")
        n2 = TaskNode(chat_id=-100111, config_key="-100111#2")
        dm = TaskNode(chat_id=-100111)
        dm.task_source = "dm_forward"
        task_store.mark_pending(-100111, 1, node=n0)
        task_store.mark_pending(-100111, 2, node=n1)
        task_store.mark_pending(-100111, 3, node=n2)
        task_store.mark_pending(-100111, 4, node=dm)
        # Legacy config record with empty config_key.
        task_store.mark_pending(-100111, 5, source="config", config_key="")

        deleted = task_store.delete_config_tasks(
            "-100111", chat_id=-100111, match_legacy_chat_id=False
        )
        self.assertEqual([d["key"] for d in deleted], ["-100111:1"])
        self.assertIsNotNone(task_store.get_task(-100111, 5))

        renamed = task_store.reindex_config_keys(
            {"-100111#1": "-100111", "-100111#2": "-100111#1"}
        )
        self.assertEqual(renamed, 2)
        self.assertEqual(str(task_store.get_task(-100111, 2)["config_key"]), "-100111")
        self.assertEqual(
            str(task_store.get_task(-100111, 2)["node"]["config_key"]), "-100111"
        )
        self.assertEqual(
            str(task_store.get_task(-100111, 3)["config_key"]), "-100111#1"
        )
        # Non-config task remains untouched.
        self.assertEqual(task_store.get_task(-100111, 4)["source"], "dm_forward")

        deleted_with_legacy = task_store.delete_config_tasks(
            "-100111", chat_id=-100111, match_legacy_chat_id=True
        )
        self.assertEqual(
            sorted(d["key"] for d in deleted_with_legacy),
            ["-100111:2", "-100111:5"],
        )

    def test_delete_config_tasks_and_reindex_config_keys_json(self):
        task_store.configure(self.path)
        n0 = TaskNode(chat_id=50, config_key=50)
        n1 = TaskNode(chat_id=50, config_key="50#1")
        task_store.mark_pending(50, 1, node=n0)
        task_store.mark_pending(50, 2, node=n1)
        task_store.mark_pending(50, 3, source="bot")

        deleted = task_store.delete_config_tasks(50, chat_id=50)
        self.assertEqual([d["key"] for d in deleted], ["50:1"])
        self.assertEqual(task_store.reindex_config_keys({"50#1": "50"}), 1)
        self.assertEqual(str(task_store.get_task(50, 2)["config_key"]), "50")
        self.assertIsNotNone(task_store.get_task(50, 3))

    def test_mark_finished_skipped_clears_stale_downloaded_bytes(self):
        db_path = os.path.join(self.tmp.name, "skip_bytes.db")
        task_store.configure_sqlite(db_path)
        task_store.mark_downloading(60, 1)
        task_store.update_resume_progress(
            60, 1, "/tmp/skip.mp4.resume.part", 4096, total_bytes=8192
        )
        task_store.mark_finished(
            60, 1, task_store.TASK_STATUS_SKIPPED, skip_reason="cancelled"
        )
        rec = task_store.get_task(60, 1)
        self.assertEqual(rec["downloaded_bytes"], 0)
        self.assertEqual(rec["resume_bytes"], 0)
        self.assertEqual(rec["resume_path"], "")

    def test_delete_pending_tasks_sqlite_and_json(self):
        db_path = os.path.join(self.tmp.name, "clear_pending.db")
        task_store.configure_sqlite(db_path)
        task_store.mark_pending(70, 1)
        task_store.mark_pending(70, 2)
        task_store.mark_downloading(70, 3)
        task_store.mark_paused(70, 4, paused_by="task")
        task_store.mark_finished(70, 5, task_store.TASK_STATUS_COMPLETED)

        deleted = task_store.delete_pending_tasks(exclude_keys={"70:2"})
        self.assertEqual([d["key"] for d in deleted], ["70:1"])
        self.assertIsNone(task_store.get_task(70, 1))
        self.assertIsNotNone(task_store.get_task(70, 2))
        self.assertIsNotNone(task_store.get_task(70, 3))
        self.assertIsNotNone(task_store.get_task(70, 4))
        self.assertIsNotNone(task_store.get_task(70, 5))

        task_store.configure(self.path)
        task_store.mark_pending(71, 1)
        task_store.mark_pending(71, 2)
        task_store.mark_paused(71, 3, paused_by="task")
        deleted_json = task_store.delete_pending_tasks(exclude_keys={"71:2"})
        self.assertEqual([d["key"] for d in deleted_json], ["71:1"])
        self.assertIsNone(task_store.get_task(71, 1))
        self.assertIsNotNone(task_store.get_task(71, 2))
        self.assertIsNotNone(task_store.get_task(71, 3))

    def test_mark_downloading_prefills_file_name_and_total_bytes(self):
        db_path = os.path.join(self.tmp.name, "prefill_dl.db")
        task_store.configure_sqlite(db_path)
        task_store.mark_pending(80, 1)
        rec = task_store.mark_downloading(
            80, 1, file_name="movie.mp4", total_bytes=12345
        )
        self.assertEqual(rec["file_name"], "movie.mp4")
        self.assertEqual(rec["total_bytes"], 12345)
        # Non-destructive: existing non-empty file_name and larger total_bytes stay intact.
        rec2 = task_store.mark_downloading(
            80, 1, file_name="other.mp4", total_bytes=100
        )
        self.assertEqual(rec2["file_name"], "movie.mp4")
        self.assertEqual(rec2["total_bytes"], 12345)

        task_store.configure(self.path)
        rec_json = task_store.mark_downloading(
            81, 1, file_name="doc.pdf", total_bytes=4096
        )
        self.assertEqual(rec_json["file_name"], "doc.pdf")
        self.assertEqual(rec_json["total_bytes"], 4096)
