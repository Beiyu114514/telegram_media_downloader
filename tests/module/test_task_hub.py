"""Tests for module.task_hub unified DTOs, routing, pause/resume, and retries."""

from __future__ import annotations

import asyncio
import os
import tempfile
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
        if isinstance(message_ids, (list, tuple)):
            return [self.messages_by_id.get(mid) for mid in message_ids]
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
        self.assertEqual(len(user_client.calls), 1)
        self.assertEqual(user_client.calls[0][0], -100)
        self.assertEqual(sorted(user_client.calls[0][1]), [2, 3])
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

    def test_retry_resets_stale_terminal_stat_and_allows_progress(self):
        node = TaskNode(chat_id=88, task_id=2)
        task_store.mark_finished(
            88,
            1,
            task_store.TASK_STATUS_FAILED,
            node=node,
            error="old boom",
        )
        download_stat.mark_download_finished(
            88, 1, download_stat.TASK_STATUS_FAILED, error="old boom"
        )
        user_client = _StubClient({1: SimpleNamespace(id=1, empty=False)})

        async def add_fn(_msg, _node):
            task_store.mark_pending(88, 1, node=_node)
            return True

        fake_app = SimpleNamespace(
            telegram_client=user_client, add_download_task_fn=add_fn
        )
        ok, reason = asyncio.run(task_hub.retry_task("88:1", fake_app))
        self.assertTrue(ok)
        self.assertEqual(reason, "ok")

        # Subsequent progress callbacks must flow through instead of being masked.
        asyncio.run(
            download_stat.update_download_status(
                40,
                100,
                1,
                "video.mp4",
                1.0,
                node,
                SimpleNamespace(stop_transmission=mock.Mock()),
            )
        )
        items = {it["id"]: it for it in task_hub.build_unified_tasks()}
        self.assertEqual(items["88:1"]["status"], "downloading")
        self.assertEqual(items["88:1"]["downloaded_bytes"], 40)
        self.assertEqual(items["88:1"]["error"], "")

    def test_resume_clears_paused_status_and_paused_by(self):
        node = TaskNode(chat_id=89, task_id=3)
        task_store.mark_paused(89, 2, paused_by="task", node=node)
        download_stat.mark_download_paused(
            89, 2, paused_by="task", down_byte=20, total_size=100
        )
        user_client = _StubClient({2: SimpleNamespace(id=2, empty=False)})

        async def add_fn(_msg, _node):
            task_store.mark_pending(89, 2, node=_node)
            return True

        fake_app = SimpleNamespace(
            telegram_client=user_client, add_download_task_fn=add_fn
        )
        ok, reason = asyncio.run(task_hub.resume_task("89:2", fake_app))
        self.assertTrue(ok)
        self.assertEqual(reason, "ok")

        asyncio.run(
            download_stat.update_download_status(
                60,
                100,
                2,
                "video.mp4",
                1.0,
                node,
                SimpleNamespace(stop_transmission=mock.Mock()),
            )
        )
        items = {it["id"]: it for it in task_hub.build_unified_tasks()}
        self.assertEqual(items["89:2"]["status"], "downloading")
        self.assertEqual(items["89:2"]["paused_by"], "")
        self.assertEqual(items["89:2"]["downloaded_bytes"], 60)

    def test_pause_task_rejects_missing_and_terminal_tasks(self):
        ok, reason = task_hub.pause_task("999:1")
        self.assertFalse(ok)
        self.assertEqual(reason, "not_found")
        self.assertIsNone(task_store.get_task(999, 1))

        task_store.mark_downloading(999, 2)
        download_stat.mark_download_finished(
            999, 2, download_stat.TASK_STATUS_COMPLETED
        )
        ok2, reason2 = task_hub.pause_task("999:2")
        self.assertFalse(ok2)
        self.assertEqual(reason2, "not_active")
        self.assertEqual(
            task_store.get_task(999, 2)["status"], task_store.TASK_STATUS_DOWNLOADING
        )

    def test_cancel_task_handles_pending_and_paused_db_records_and_resume_file(self):
        import os
        import tempfile

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
            part_path = os.path.join(tmpdir, "clip.mp4.resume.part")
            with open(part_path, "wb") as fh:
                fh.write(b"partial")

            # Pending task with no in-memory stat
            task_store.mark_pending(61, 1)
            ok, reason = task_hub.cancel_task("61:1")
            self.assertTrue(ok)
            self.assertEqual(reason, "ok")
            self.assertEqual(
                task_store.get_task(61, 1)["status"], task_store.TASK_STATUS_SKIPPED
            )
            self.assertTrue(download_stat.is_task_cancelled(61, 1))

            # Post-restart paused task with no in-memory stat and a resume part on disk
            task_store.mark_paused(
                61, 2, paused_by="task", resume_path=part_path, resume_bytes=7
            )
            ok2, _ = task_hub.cancel_task("61:2")
            self.assertTrue(ok2)
            self.assertFalse(os.path.exists(part_path))
            self.assertEqual(
                task_store.get_task(61, 2)["status"], task_store.TASK_STATUS_SKIPPED
            )
            self.assertFalse(download_stat.is_task_paused(61, 2))

            # In-memory paused task
            task_store.mark_paused(61, 3, paused_by="task")
            download_stat.mark_download_paused(61, 3, paused_by="task")
            ok3, _ = task_hub.cancel_task("61:3")
            self.assertTrue(ok3)
            self.assertFalse(download_stat.is_task_paused(61, 3))
            self.assertEqual(
                task_store.get_task(61, 3)["status"], task_store.TASK_STATUS_SKIPPED
            )

            # Missing and terminal tasks
            self.assertEqual(task_hub.cancel_task("61:99"), (False, "not_found"))
            self.assertEqual(task_hub.cancel_task("61:1"), (False, "not_active"))

    def test_retry_all_failed_batches_get_messages_and_filters_message_ids(self):
        class _BatchClient:
            def __init__(self):
                self.calls: list[tuple] = []

            async def get_messages(self, chat_id, message_ids):
                self.calls.append((chat_id, message_ids))
                if isinstance(message_ids, list):
                    return [SimpleNamespace(id=m, empty=False) for m in message_ids]
                return SimpleNamespace(id=message_ids, empty=False)

        task_store.mark_finished(-200, 1, task_store.TASK_STATUS_FAILED, error="e1")
        task_store.mark_finished(-200, 2, task_store.TASK_STATUS_FAILED, error="e2")
        client = _BatchClient()
        enqueued: list[int] = []

        async def add_fn(msg, _node):
            enqueued.append(msg.id)
            return True

        fake_app = SimpleNamespace(telegram_client=client, add_download_task_fn=add_fn)
        res = asyncio.run(
            task_hub.retry_all_failed(fake_app, chat_id=-200, message_ids=[1])
        )
        self.assertEqual(res["retried"], 1)
        self.assertEqual(enqueued, [1])
        self.assertEqual(client.calls, [(-200, 1)])

        # Reset msg 1 to failed and retry both -> single batched get_messages call.
        task_store.mark_finished(-200, 1, task_store.TASK_STATUS_FAILED, error="e1")
        client.calls.clear()
        enqueued.clear()
        res_all = asyncio.run(task_hub.retry_all_failed(fake_app, chat_id=-200))
        self.assertEqual(res_all["retried"], 2)
        self.assertEqual(sorted(enqueued), [1, 2])
        self.assertEqual(len(client.calls), 1)
        self.assertEqual(client.calls[0][0], -200)
        self.assertEqual(sorted(client.calls[0][1]), [1, 2])

    def test_build_node_from_record_restores_metadata_and_dm_callback(self):
        import media_downloader

        node = TaskNode(chat_id=42, task_id=12)
        node.task_source = "dm_forward"
        node.chat_title = "Album Chat"
        node.media_group_id = "mg-77"
        node.origin_chat_id = -10055
        node.origin_message_id = 321
        node.force_download = True
        node.ad_notice = {"score": 9, "rules": [{"rule": "promo"}]}
        rec = task_store.mark_pending(42, 7, node=node)

        cb = mock.AsyncMock()
        fake_mgr = SimpleNamespace(get_album_callback=lambda cid, mg, mid: cb)
        fake_bot_sync = SimpleNamespace(dm_intake=fake_mgr)
        with mock.patch.dict("sys.modules", {"module.bot_sync": fake_bot_sync}):
            restored = media_downloader._node_from_task_record(rec)

        self.assertEqual(restored.chat_title, "Album Chat")
        self.assertEqual(restored.media_group_id, "mg-77")
        self.assertEqual(restored.origin_chat_id, -10055)
        self.assertEqual(restored.origin_message_id, 321)
        self.assertTrue(restored.force_download)
        self.assertEqual(restored.ad_notice["score"], 9)
        self.assertTrue(restored.skip_cursor_update)
        self.assertIs(restored.album_card_callback, cb)

    def test_build_live_view_matches_unified_counts_without_double_counting(self):
        task_store.mark_downloading(30, 1)
        task_store.mark_paused(30, 2, paused_by="task", resume_bytes=50)
        task_store.mark_finished(
            30,
            3,
            task_store.TASK_STATUS_COMPLETED,
            total_bytes=100,
            downloaded_bytes=100,
        )
        task_store.mark_finished(30, 4, task_store.TASK_STATUS_FAILED, error="err")
        download_stat.mark_download_paused(
            30, 2, paused_by="task", down_byte=60, total_size=200
        )

        active, counts = task_hub.build_live_view()
        self.assertEqual([t["id"] for t in active], ["30:1"])
        self.assertEqual(counts["paused_count"], 1)
        self.assertEqual(counts["completed_count"], 1)
        self.assertEqual(counts["failed_count"], 1)
        self.assertEqual(counts["total_downloaded_bytes"], 160)
        self.assertEqual(counts["completed_downloaded_bytes"], 100)
        self.assertEqual(counts["paused_downloaded_bytes"], 60)
        self.assertEqual(counts["paused_total_bytes"], 200)
        self.assertEqual(counts["downloading_downloaded_bytes"], 0)
        self.assertEqual(counts["downloading_total_bytes"], 0)

    def test_queue_dedup_and_worker_stop_finalization_and_per_msg_errors(self):
        import media_downloader
        from module.app import DownloadStatus

        while not media_downloader.queue.empty():
            media_downloader.queue.get_nowait()

        node = TaskNode(chat_id=95, task_id=5)
        node.is_running = True
        msg = SimpleNamespace(id=10, empty=False, caption=None)
        asyncio.run(media_downloader.add_download_task(msg, node))
        # Pause then re-enqueue same message with same node: total_task stays 1
        task_hub.pause_task("95:10")
        download_stat.clear_task_pause(95, 10)
        asyncio.run(media_downloader.add_download_task(msg, node))
        self.assertEqual(node.total_task, 1)
        self.assertEqual(media_downloader.queue.qsize(), 2)

        cb = mock.AsyncMock()
        node.album_card_callback = cb
        node.is_stop_transmission = True
        media_downloader.app.is_running = True

        orig_get = media_downloader.queue.get
        served = {"n": 0}

        async def _get_two():
            served["n"] += 1
            if served["n"] <= 2:
                return await orig_get()
            media_downloader.app.is_running = False
            raise RuntimeError("stop")

        with mock.patch("media_downloader.queue.get", new=_get_two), mock.patch(
            "media_downloader.download_task", new=mock.AsyncMock()
        ) as dl_mock:
            asyncio.run(media_downloader.worker(None))

        dl_mock.assert_not_awaited()
        self.assertEqual(node.download_status[10], DownloadStatus.SkipDownload)
        self.assertEqual(node.total_download_task, 1)
        self.assertTrue(node.is_finish())
        cb.assert_awaited_once_with(force=True)
        self.assertEqual(
            task_store.get_task(95, 10)["status"], task_store.TASK_STATUS_SKIPPED
        )

        # Shared TaskNode error/skip reason isolation per message_id
        media_downloader._set_node_error(node, 101, "err-101")
        media_downloader._set_node_error(node, 102, "err-102")
        self.assertEqual(media_downloader._pop_node_error(node, 101), "err-101")
        self.assertEqual(media_downloader._pop_node_error(node, 102), "err-102")

    def test_large_pending_queue_stays_out_of_live_snapshot_and_paginates_in_sql(self):
        from module import db as state_db
        from module.web import service

        with download_stat._lock:  # pylint: disable=protected-access
            download_stat._download_result.clear()  # pylint: disable=protected-access
            download_stat._paused_tasks.clear()  # pylint: disable=protected-access
            download_stat._completed_order.clear()  # pylint: disable=protected-access

        now = 1000.0
        rows = [
            (
                f"500:{idx}",
                "500",
                str(idx),
                "1",
                None,
                "pending",
                "history_pull",
                f"video_{idx}.mp4",
                f"/downloads/video_{idx}.mp4",
                1000,
                0,
                "",
                "",
                0,
                "",
                "",
                "",
                0,
                "",
                "",
                now + idx * 0.001,
                None,
                None,
                now + idx * 0.001,
                "{}",
            )
            for idx in range(1, 5001)
        ]
        with state_db.get_db().transaction() as conn:
            conn.executemany(
                """
                INSERT INTO tasks (
                    key, chat_id, message_id, task_id, config_key,
                    status, source, file_name, file_path,
                    total_bytes, downloaded_bytes, error, skip_reason,
                    recovery_count, media_group_id, file_unique_id,
                    resume_path, resume_bytes, paused_by, ad_notice_json,
                    created_at, started_at, finished_at, updated_at, node_json
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?
                )
                """,
                rows,
            )
        for idx in range(5001, 5006):
            task_store.mark_downloading(500, idx)
        for idx in range(5006, 5008):
            task_store.mark_finished(
                500,
                idx,
                task_store.TASK_STATUS_COMPLETED,
                total_bytes=100,
                downloaded_bytes=100,
            )

        snapshot = service.build_live_snapshot()
        self.assertEqual(len(snapshot["tasks"]), 5)
        self.assertEqual(snapshot["summary"]["active_count"], 5)
        self.assertEqual(snapshot["summary"]["queued_count"], 5000)
        self.assertEqual(snapshot["summary"]["completed_count"], 2)
        self.assertFalse(snapshot["summary"]["live_tasks_truncated"])

        summary_only = service.build_summary()
        self.assertEqual(summary_only["active_count"], 5)
        self.assertEqual(summary_only["queued_count"], 5000)

        page1 = service.list_downloads(tab="queued", page=1, page_size=25)
        self.assertEqual(page1["total"], 5000)
        self.assertEqual(page1["total_pages"], 200)
        self.assertEqual(len(page1["items"]), 25)
        self.assertTrue(all(item["status"] == "pending" for item in page1["items"]))

        search = service.list_downloads(
            tab="queued", query="video_1234.mp4", page=1, page_size=25
        )
        self.assertEqual(search["total"], 1)
        self.assertEqual(search["items"][0]["file_name"], "video_1234.mp4")

        # Global pause rolls pending tasks into paused_count and hides queued list.
        download_stat.set_download_state(download_stat.DownloadState.StopDownload)
        try:
            paused_snap = service.build_live_snapshot()
            self.assertEqual(paused_snap["summary"]["active_count"], 0)
            self.assertEqual(paused_snap["summary"]["queued_count"], 0)
            self.assertEqual(paused_snap["summary"]["paused_count"], 5005)
            queued_while_paused = service.list_downloads(tab="queued")
            self.assertEqual(queued_while_paused["total"], 0)
        finally:
            download_stat.set_download_state(download_stat.DownloadState.Downloading)

        # Downloading tasks beyond MAX_LIVE_SNAPSHOT_TASKS are capped cleanly.
        for idx in range(6000, 6060):
            task_store.mark_downloading(600, idx)
        capped = service.build_live_snapshot()
        self.assertEqual(len(capped["tasks"]), task_hub.MAX_LIVE_SNAPSHOT_TASKS)
        self.assertEqual(capped["summary"]["active_count"], 65)
        self.assertTrue(capped["summary"]["live_tasks_truncated"])

    def test_sql_pagination_exact_for_paused_failed_done_with_mem_overrides(self):
        from module import db as state_db
        from module.web import service

        with download_stat._lock:  # pylint: disable=protected-access
            download_stat._download_result.clear()  # pylint: disable=protected-access
            download_stat._paused_tasks.clear()  # pylint: disable=protected-access
            download_stat._completed_order.clear()  # pylint: disable=protected-access

        now = 2000.0
        rows = []
        # 200 paused, 150 failed, 600 completed, 100 skipped in SQLite
        for idx in range(1, 201):
            rows.append(
                (
                    f"700:{idx}",
                    "700",
                    str(idx),
                    "1",
                    None,
                    "paused",
                    "dm_forward" if idx % 2 == 0 else "config",
                    f"pause_{idx:04d}.mp4",
                    f"/downloads/pause_{idx:04d}.mp4",
                    1000,
                    idx * 2,
                    "",
                    "",
                    0,
                    "",
                    "",
                    "",
                    0,
                    "task",
                    "",
                    now + idx,
                    None,
                    None,
                    now + idx,
                    "{}",
                )
            )
        for idx in range(201, 351):
            rows.append(
                (
                    f"700:{idx}",
                    "700",
                    str(idx),
                    "1",
                    None,
                    "failed",
                    "config",
                    f"fail_{idx:04d}.mp4",
                    f"/downloads/fail_{idx:04d}.mp4",
                    1000,
                    100,
                    "timeout" if idx % 3 == 0 else "expired",
                    "",
                    1,
                    "",
                    "",
                    "",
                    0,
                    "",
                    "",
                    now + idx,
                    None,
                    now + idx,
                    now + idx,
                    "{}",
                )
            )
        for idx in range(351, 951):
            rows.append(
                (
                    f"700:{idx}",
                    "700",
                    str(idx),
                    "1",
                    None,
                    "completed",
                    "history_pull",
                    f"done_{idx:04d}.mp4",
                    f"/downloads/done_{idx:04d}.mp4",
                    1000,
                    1000,
                    "",
                    "",
                    0,
                    "",
                    "",
                    "",
                    0,
                    "",
                    "",
                    now + idx,
                    None,
                    now + idx,
                    now + idx,
                    "{}",
                )
            )
        for idx in range(951, 1051):
            rows.append(
                (
                    f"700:{idx}",
                    "700",
                    str(idx),
                    "1",
                    None,
                    "skipped",
                    "history_pull",
                    f"skip_{idx:04d}.mp4",
                    f"/downloads/skip_{idx:04d}.mp4",
                    1000,
                    0,
                    "",
                    "ad",
                    0,
                    "",
                    "",
                    "",
                    0,
                    "",
                    "",
                    now + idx,
                    None,
                    now + idx,
                    now + idx,
                    "{}",
                )
            )
        with state_db.get_db().transaction() as conn:
            conn.executemany(
                """
                INSERT INTO tasks (
                    key, chat_id, message_id, task_id, config_key,
                    status, source, file_name, file_path,
                    total_bytes, downloaded_bytes, error, skip_reason,
                    recovery_count, media_group_id, file_unique_id,
                    resume_path, resume_bytes, paused_by, ad_notice_json,
                    created_at, started_at, finished_at, updated_at, node_json
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?
                )
                """,
                rows,
            )

        # Add >500 in-memory finished entries (exercises json_each exclusion branch)
        # plus paused/failed overrides with higher progress/updated_at.
        for idx in range(400, 920):
            download_stat.mark_download_finished(
                700,
                idx,
                download_stat.TASK_STATUS_COMPLETED,
                file_name=f"done_{idx:04d}.mp4",
            )
        download_stat.mark_download_paused(
            700, 10, paused_by="task", down_byte=950, total_size=1000
        )
        download_stat.mark_download_paused(
            700, 9999, paused_by="task", down_byte=500, total_size=1000
        )
        download_stat.mark_download_finished(
            700, 205, download_stat.TASK_STATUS_FAILED, error="mem_boom"
        )

        # Check exact ID sequence & totals across page 1, middle, and last page.
        cases = [
            ("paused", "", "", "updated_at", "desc", 1, 25),
            ("paused", "", "dm_forward", "progress", "desc", 2, 25),
            ("paused", "", "", "file_name", "asc", 9, 25),
            ("failed", "timeout", "", "updated_at", "desc", 1, 25),
            ("failed", "mem_boom", "", "updated_at", "desc", 1, 25),
            ("done", "", "", "updated_at", "desc", 1, 25),
            ("done", "", "", "updated_at", "desc", 15, 25),
            ("done", "", "", "updated_at", "desc", 28, 25),
            ("done", "", "history_pull", "file_name", "asc", 20, 25),
        ]
        all_tasks = service.build_tasks()
        for tab, q, src, sort, order, page, size in cases:
            expected = service.query_tasks(
                all_tasks,
                tab=tab,
                query=q,
                source=src,
                page=page,
                page_size=size,
                sort=sort,
                order=order,
            )
            actual = service.list_downloads(
                tab=tab,
                query=q,
                source=src,
                page=page,
                page_size=size,
                sort=sort,
                order=order,
            )
            self.assertEqual(actual["total"], expected["total"], (tab, q, src, sort))
            self.assertEqual(
                actual["total_pages"], expected["total_pages"], (tab, q, src, sort)
            )
            self.assertEqual(
                [item["id"] for item in actual["items"]],
                [item["id"] for item in expected["items"]],
                (tab, q, src, sort, order, page),
            )

        # status filter inside done tab
        skipped_page = service.list_downloads(
            tab="done", status="skipped", page=1, page_size=25
        )
        self.assertEqual(skipped_page["total"], 100)
        self.assertTrue(
            all(item["status"] == "skipped" for item in skipped_page["items"])
        )

        # Global pause search for "paused" matches pending DB rows via override.
        task_store.mark_pending(700, 12000)
        download_stat.set_download_state(download_stat.DownloadState.StopDownload)
        try:
            res = service.list_downloads(
                tab="paused", query="paused", page=1, page_size=25
            )
            self.assertEqual(res["total"], 202)
            self.assertTrue(all(item["status"] == "paused" for item in res["items"]))
        finally:
            download_stat.set_download_state(download_stat.DownloadState.Downloading)

    def test_enqueue_record_does_not_leave_orphan_pending_when_add_fails(self):
        task_store.mark_paused(810, 1, paused_by="task")
        user_client = _StubClient({1: SimpleNamespace(id=1, empty=False)})

        async def reject_add(_msg, _node):
            return False

        fake_app = SimpleNamespace(
            telegram_client=user_client, add_download_task_fn=reject_add
        )
        ok, reason = asyncio.run(task_hub.resume_task("810:1", fake_app))
        self.assertFalse(ok)
        self.assertEqual(reason, "skipped")
        rec = task_store.get_task(810, 1)
        self.assertEqual(rec["status"], task_store.TASK_STATUS_PAUSED)
        self.assertEqual(rec["recovery_count"], 0)

    def test_resume_globally_paused_batches_200_and_stops_on_repause(self):
        from module import flood_wait

        flood_wait.clear_cooldown()
        with task_store.batch(max_ops=500, max_interval=60):
            for mid in range(1, 451):
                task_store.mark_paused(820, mid, paused_by="global")
            task_store.mark_paused(820, 999, paused_by="task")

        msgs = {mid: SimpleNamespace(id=mid, empty=False) for mid in range(1, 451)}
        user_client = _StubClient(msgs)
        enqueued = []

        async def add_fn(msg, node):
            enqueued.append(msg.id)
            task_store.mark_pending(820, msg.id, node=node)
            return True

        fake_app = SimpleNamespace(
            telegram_client=user_client, add_download_task_fn=add_fn
        )
        resumed = asyncio.run(task_hub.resume_globally_paused(fake_app))
        self.assertEqual(resumed, 450)
        self.assertEqual([len(call[1]) for call in user_client.calls], [200, 200, 50])
        self.assertEqual(
            task_store.get_task(820, 999)["status"], task_store.TASK_STATUS_PAUSED
        )
        self.assertEqual(task_store.get_task(820, 999)["paused_by"], "task")

        # Re-pausing mid-resume stops immediately and leaves remaining rows paused.
        with task_store.batch(max_ops=500, max_interval=60):
            for mid in range(1001, 1451):
                task_store.mark_paused(821, mid, paused_by="global")
        msgs2 = {mid: SimpleNamespace(id=mid, empty=False) for mid in range(1001, 1451)}
        client2 = _StubClient(msgs2)
        seen_ids = []

        async def pause_after_first_batch(msg, node):
            seen_ids.append(msg.id)
            task_store.mark_pending(821, msg.id, node=node)
            if len(seen_ids) == 5:
                download_stat.set_download_state(
                    download_stat.DownloadState.StopDownload
                )
            return True

        fake_app2 = SimpleNamespace(
            telegram_client=client2, add_download_task_fn=pause_after_first_batch
        )
        try:
            resumed2 = asyncio.run(task_hub.resume_globally_paused(fake_app2))
            self.assertEqual(resumed2, 5)
            self.assertEqual(len(client2.calls), 1)
            self.assertEqual(
                task_store.get_task(821, 1450)["status"], task_store.TASK_STATUS_PAUSED
            )
        finally:
            download_stat.set_download_state(download_stat.DownloadState.Downloading)

    def test_resume_globally_paused_handles_flood_wait_without_failing(self):
        from pyrogram.errors import FloodWait

        from module import flood_wait

        flood_wait.clear_cooldown()
        task_store.mark_paused(830, 1, paused_by="global")

        class FloodClient:
            async def get_messages(self, **_kwargs):
                raise FloodWait(value=1)

        fake_app = SimpleNamespace(
            telegram_client=FloodClient(),
            add_download_task_fn=mock.AsyncMock(return_value=True),
        )
        with mock.patch.object(
            task_hub, "MAX_BATCH_FLOOD_ATTEMPTS", 0
        ), mock.patch.object(
            task_hub,
            "_wait_global_resume_cooldown",
            new=mock.AsyncMock(return_value=True),
        ):
            resumed = asyncio.run(task_hub.resume_globally_paused(fake_app))
        self.assertEqual(resumed, 0)
        rec = task_store.get_task(830, 1)
        self.assertEqual(rec["status"], task_store.TASK_STATUS_PAUSED)
        self.assertEqual(rec["paused_by"], "global")
        self.assertGreater(flood_wait.get_cooldown_remaining(), 0)
        flood_wait.clear_cooldown()

    def test_pause_all_active_for_global_skips_terminal_mem_and_uses_bulk_helper(self):
        task_store.mark_pending(840, 1)
        task_store.mark_pending(840, 2)
        download_stat.mark_download_finished(
            840, 2, download_stat.TASK_STATUS_COMPLETED
        )
        with mock.patch.object(
            task_store, "pause_all_unfinished", wraps=task_store.pause_all_unfinished
        ) as bulk_mock:
            count = task_hub.pause_all_active_for_global()
        bulk_mock.assert_called_once()
        self.assertEqual(count, 1)
        self.assertEqual(
            task_store.get_task(840, 1)["status"], task_store.TASK_STATUS_PAUSED
        )
        self.assertEqual(
            task_store.get_task(840, 2)["status"], task_store.TASK_STATUS_PENDING
        )

    def test_cancel_task_persists_before_invalidating_queue(self):
        task_store.mark_pending(850, 1)
        order = []
        real_mark_finished = task_store.mark_finished

        def tracked_mark_finished(*args, **kwargs):
            order.append("mark_finished")
            return real_mark_finished(*args, **kwargs)

        def tracked_invalidate(_cid, _mid):
            order.append("invalidate")

        with mock.patch.object(
            task_store, "mark_finished", side_effect=tracked_mark_finished
        ), mock.patch.object(
            task_hub, "_invalidate_queued", side_effect=tracked_invalidate
        ):
            ok, reason = task_hub.cancel_task("850:1")
        self.assertTrue(ok)
        self.assertEqual(reason, "ok")
        self.assertEqual(order, ["mark_finished", "invalidate"])

    def test_clear_queued_tasks_skips_active_and_cleans_resume_and_queue(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
            part_path = os.path.join(tmpdir, "queued.mp4.resume.part")
            with open(part_path, "wb") as handle:
                handle.write(b"1234")

            task_store.mark_pending(860, 1)
            task_store.update_resume_progress(860, 1, part_path, 4, total_bytes=16)
            task_store.mark_pending(860, 2)
            task_store.mark_paused(860, 3, paused_by="task")
            task_store.mark_finished(860, 4, task_store.TASK_STATUS_COMPLETED)
            node = TaskNode(chat_id=860, task_id=1)
            asyncio.run(
                download_stat.update_download_status(
                    0,
                    16,
                    1,
                    "queued.mp4",
                    1.0,
                    node,
                    SimpleNamespace(stop_transmission=mock.Mock()),
                )
            )

            invalidated = []
            with mock.patch.object(
                task_hub, "_active_worker_keys", return_value={"860:2"}
            ), mock.patch.object(
                task_hub,
                "_invalidate_queued_many",
                side_effect=lambda pairs: invalidated.extend(pairs),
            ):
                cleared = task_hub.clear_queued_tasks()

            self.assertEqual(cleared, 1)
            self.assertEqual(invalidated, [(860, 1)])
            self.assertFalse(os.path.exists(part_path))
            self.assertIsNone(task_store.get_task(860, 1))
            self.assertIsNotNone(task_store.get_task(860, 2))
            self.assertIsNotNone(task_store.get_task(860, 3))
            self.assertIsNotNone(task_store.get_task(860, 4))
            self.assertIsNone(task_hub._find_mem_stat(860, 1))

    def test_byte_progress_known_requires_all_active_tasks_to_have_total_bytes(self):
        task_store.mark_downloading(870, 1, total_bytes=1024)
        _, counts_known = task_hub.build_live_view()
        self.assertTrue(counts_known["byte_progress_known"])

        task_store.mark_downloading(870, 2)
        _, counts_partial = task_hub.build_live_view()
        self.assertFalse(counts_partial["byte_progress_known"])
