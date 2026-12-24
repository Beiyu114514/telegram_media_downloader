"""Regression tests for the 10 high-risk memory & resource leak fixes."""

import asyncio
import contextvars
import gc
import os
import tempfile
import time
import unittest
import weakref
from types import SimpleNamespace
from unittest import mock

import media_downloader
from module import account_pool
from module import bot as bot_module
from module import db as state_db
from module import dedup, dm_intake, download_stat, fast_download, message_source
from module import pyrogram_extension as pe
from module import sync_engine, task_hub, task_store
from module.app import (
    Application,
    ChatDownloadConfig,
    DownloadStatus,
    TaskNode,
    TaskType,
    UploadStatus,
    _BoundedIdSet,
)
from module.web import events as web_events
from module.web import get_flask_app


def _make_media_msg(
    msg_id: int,
    *,
    chat_id: int = 100,
    caption: str = "",
    media_group_id: str | None = None,
    file_unique_id: str = "",
):
    uid = file_unique_id or f"uid-{chat_id}-{msg_id}"
    video = SimpleNamespace(
        file_id=f"fid-{msg_id}",
        file_unique_id=uid,
        file_size=4096,
        file_name=f"clip_{msg_id}.mp4",
        mime_type="video/mp4",
        duration=10,
        width=640,
        height=360,
        thumbs=None,
    )
    return SimpleNamespace(
        id=msg_id,
        chat=SimpleNamespace(id=chat_id, title="TestChat", type=None),
        caption=caption,
        text="",
        caption_entities=None,
        entities=None,
        media=SimpleNamespace(value="video"),
        video=video,
        photo=None,
        document=None,
        audio=None,
        voice=None,
        video_note=None,
        animation=None,
        sticker=None,
        media_group_id=media_group_id,
        date=None,
        empty=False,
    )


class MemoryLeakFixesTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.db_path = os.path.join(self.tmp.name, "state.db")
        state_db.configure_db(self.db_path)
        task_store.configure_sqlite(self.db_path)
        download_stat.clear_finished_downloads()
        with download_stat._lock:  # pylint: disable=protected-access
            download_stat._download_result.clear()
            download_stat._active_keys.clear()
            download_stat._live_keys.clear()
            download_stat._completed_order.clear()
            download_stat._paused_order.clear()
            download_stat._paused_tasks.clear()
            download_stat._cancelled_tasks.clear()
        with media_downloader._queue_lock:  # pylint: disable=protected-access
            media_downloader._task_generations.clear()
            media_downloader._queued_entries.clear()
            media_downloader._queued_counts.clear()
            media_downloader._active_worker_tasks.clear()
            media_downloader._active_worker_node_ids.clear()

    def tearDown(self):
        with media_downloader._queue_lock:  # pylint: disable=protected-access
            media_downloader._task_generations.clear()
            media_downloader._queued_entries.clear()
            media_downloader._queued_counts.clear()
            media_downloader._active_worker_tasks.clear()
            media_downloader._active_worker_node_ids.clear()
        with web_events._stream_lock:  # pylint: disable=protected-access
            web_events._active_streams = 0
            web_events._active_log_streams = 0
        state_db.close_db()
        self.tmp.cleanup()

    # 1. _task_generations bounded & cleaned up on dequeue / non-queued invalidation
    def test_01_task_generations_and_queued_counts_cleaned(self):
        node = TaskNode(chat_id=101, task_id=1, config_key=101)

        # Invalidating never-queued keys must NOT insert into _task_generations.
        for mid in range(1, 51):
            media_downloader.invalidate_queued_task(101, mid)
        media_downloader.invalidate_queued_tasks([(101, mid) for mid in range(51, 81)])
        with media_downloader._queue_lock:  # pylint: disable=protected-access
            self.assertEqual(len(media_downloader._task_generations), 0)
            self.assertEqual(len(media_downloader._queued_counts), 0)

        async def _run():
            old_q = media_downloader.queue
            media_downloader.queue = asyncio.Queue()
            orig_running = media_downloader.app.is_running
            media_downloader.app.is_running = True
            try:
                for mid in range(1, 21):
                    await media_downloader.add_download_task(
                        _make_media_msg(mid, chat_id=101), node
                    )
                # Invalidate first 10 while queued (stale) and re-enqueue 5 of them.
                for mid in range(1, 11):
                    media_downloader.invalidate_queued_task(101, mid)
                for mid in range(1, 6):
                    await media_downloader.add_download_task(
                        _make_media_msg(mid, chat_id=101), node
                    )

                total_items = media_downloader.queue.qsize()
                popped = {"n": 0}
                orig_get = media_downloader.queue.get

                async def _drain_get():
                    if popped["n"] >= total_items:
                        media_downloader.app.is_running = False
                        raise asyncio.CancelledError()
                    popped["n"] += 1
                    return await orig_get()

                with mock.patch.object(
                    media_downloader.queue, "get", new=_drain_get
                ), mock.patch(
                    "media_downloader.download_task", new=mock.AsyncMock()
                ), mock.patch(
                    "media_downloader._schedule_recovery_retry"
                ):
                    try:
                        await media_downloader.worker(mock.Mock())
                    except asyncio.CancelledError:
                        pass
            finally:
                media_downloader.app.is_running = orig_running
                media_downloader.queue = old_q

        asyncio.run(_run())
        with media_downloader._queue_lock:  # pylint: disable=protected-access
            self.assertEqual(media_downloader._task_generations, {})
            self.assertEqual(media_downloader._queued_entries, {})
            self.assertEqual(media_downloader._queued_counts, {})
            self.assertEqual(media_downloader._active_worker_tasks, set())
            self.assertEqual(media_downloader._active_worker_node_ids, {})

    # 2. TaskNode per-message dicts/sets cleaned & bounded
    def test_02_task_node_transient_dicts_and_upload_stats_cleaned(self):
        # Bounded counted ID set
        bounded = _BoundedIdSet(max_size=5)
        for i in range(20):
            bounded.add(i)
        self.assertEqual(len(bounded), 5)
        self.assertNotIn(0, bounded)
        self.assertIn(19, bounded)

        # _update_config_locked prunes terminal download_status except active media groups
        app = Application("", "")
        app.chat_download_config[200] = ChatDownloadConfig()
        app.chat_download_config[200].ids_to_retry = [1, 2]
        node = app.chat_download_config[200].node
        node.media_group_ids = {"g-active": {4: None}}
        node.download_status = {
            1: DownloadStatus.SuccessDownload,
            2: DownloadStatus.FailedDownload,
            3: DownloadStatus.SkipDownload,
            4: DownloadStatus.SuccessDownload,
            5: DownloadStatus.Downloading,
        }
        app.config["chat"] = [{"chat_id": 200, "last_read_message_id": 0}]
        app.update_config(False)
        self.assertNotIn(1, node.download_status)
        self.assertNotIn(3, node.download_status)
        self.assertIn(2, node.download_status)
        self.assertIn(4, node.download_status)  # protected by active media_group_ids
        self.assertIn(5, node.download_status)

        # download_task clears BOTH download_errors and skip_reasons across all statuses
        async def _run_download_task_cases():
            for idx, (status, err, skip) in enumerate(
                [
                    (DownloadStatus.SuccessDownload, "", ""),
                    (DownloadStatus.FailedDownload, "boom", "stale-skip"),
                    (DownloadStatus.SkipDownload, "stale-err", "filtered"),
                    (DownloadStatus.Paused, "stale-err", "stale-skip"),
                ],
                start=10,
            ):
                n = TaskNode(chat_id=201, task_id=idx, config_key=201)
                m = _make_media_msg(idx, chat_id=201)

                async def _fake_dl(_cli, msg, _mt, _ff, nd, st=status, e=err, s=skip):
                    media_downloader._clear_node_transient_notes(nd, msg.id)
                    if e:
                        media_downloader._set_node_error(nd, msg.id, e)
                    if s:
                        media_downloader._set_node_skip_reason(nd, msg.id, s)
                    return st, None

                with mock.patch(
                    "media_downloader.download_media", side_effect=_fake_dl
                ), mock.patch(
                    "media_downloader._run_post_download_upload", new=mock.AsyncMock()
                ):
                    await media_downloader.download_task(mock.Mock(), m, n)
                self.assertEqual(n.download_errors, {})
                self.assertEqual(n.skip_reasons, {})

        asyncio.run(_run_download_task_cases())

        # _upload_signal_message and cloud drive upload pop upload stat dicts in finally
        async def _run_upload_cleanup():
            up_node = TaskNode(chat_id=202, upload_telegram_chat_id=999)
            up_msg = _make_media_msg(77, chat_id=202)
            up_msg.video = None
            up_msg.photo = SimpleNamespace(file_id="p77")

            async def _fake_send_photo(*_a, progress=None, progress_args=(), **_kw):
                if progress is not None:
                    await progress(50, 100, *progress_args)
                raise RuntimeError("upload failed")

            upload_user = SimpleNamespace(send_photo=_fake_send_photo)
            fake_app = SimpleNamespace(hide_file_name=False)
            with self.assertRaises(RuntimeError):
                await pe._upload_signal_message(
                    mock.Mock(),
                    upload_user,
                    fake_app,
                    up_node,
                    999,
                    up_msg,
                    "/tmp/a.jpg",
                )
            self.assertNotIn(77, up_node.upload_stat_dict)

            # Cloud drive upload stat cleanup on completion
            cd_node = TaskNode(chat_id=203)
            cd_msg = _make_media_msg(88, chat_id=203)

            async def _fake_upload_file(_path, cb, args):
                await cb("10 MiB", "10 MiB", "100", "5 MiB/s", "0s", *args)
                self.assertIn(88, cd_node.cloud_drive_upload_stat_dict)
                return True

            with mock.patch.object(
                media_downloader.app, "upload_file", side_effect=_fake_upload_file
            ), mock.patch(
                "media_downloader.upload_telegram_chat", new=mock.AsyncMock()
            ), mock.patch(
                "media_downloader.report_bot_download_status", new=mock.AsyncMock()
            ):
                await media_downloader._run_post_download_upload(
                    mock.Mock(),
                    cd_node,
                    cd_msg,
                    DownloadStatus.SuccessDownload,
                    "/tmp/a.mp4",
                    1024,
                )
            self.assertNotIn(88, cd_node.cloud_drive_upload_stat_dict)

        asyncio.run(_run_upload_cleanup())

    # 3. download_stat paused tasks bounded & evicted from _live_keys when persisted
    def test_03_download_stat_paused_bounded_and_live_overlay_evicted(self):
        with mock.patch.object(download_stat, "MAX_PAUSED_TASKS", 15):
            for mid in range(1, 41):
                download_stat.mark_download_paused(
                    300, mid, paused_by="global", down_byte=10, total_size=100
                )
            with download_stat._lock:  # pylint: disable=protected-access
                self.assertLessEqual(len(download_stat._paused_tasks), 15)
                self.assertLessEqual(len(download_stat._paused_order), 15)
                self.assertLessEqual(
                    len(download_stat._download_result.get(300, {})), 15
                )

        # Persisting paused state to SQLite drops key from _live_keys while keeping summary accurate
        with download_stat._lock:  # pylint: disable=protected-access
            download_stat._download_result.clear()
            download_stat._active_keys.clear()
            download_stat._live_keys.clear()
            download_stat._paused_order.clear()
            download_stat._paused_tasks.clear()
        node = TaskNode(chat_id=301, task_id=1)
        download_stat.mark_download_paused(
            301, 5, paused_by="task", down_byte=50, total_size=200
        )
        with download_stat._lock:  # pylint: disable=protected-access
            self.assertIn((301, 5), download_stat._live_keys)
        task_store.mark_paused(301, 5, paused_by="task", resume_bytes=50, node=node)
        with download_stat._lock:  # pylint: disable=protected-access
            self.assertNotIn((301, 5), download_stat._live_keys)
        _, summary = task_hub.build_live_view()
        self.assertEqual(summary["paused_count"], 1)

    # 4. fast_download WeakKeyDictionary client collectibility & close_client_pools
    def test_04_fast_download_client_gc_and_close_client_pools(self):
        class _DummyClient:
            def __init__(self):
                self.media_sessions = {}
                self.ipv6 = False
                self.proxy = None

        async def _run():
            c1 = _DummyClient()
            weak_c1 = weakref.ref(c1)
            pool1, _ = fast_download._get_pool_and_semaphore(c1, 2, 4)
            # Attach a ResilientSession slot referencing c1 via weakref property
            sess = fast_download.ResilientSession.__new__(
                fast_download.ResilientSession
            )
            sess.client = c1
            pool1._slots.append(fast_download._SessionSlot(sess, is_primary=False))
            del sess
            del pool1
            del c1
            gc.collect()
            self.assertIsNone(weak_c1())

            # Explicit close_client_pools + AccountPool.unregister cleanup
            c2 = _DummyClient()
            pool2, _ = fast_download._get_pool_and_semaphore(c2, 4, 4)
            with fast_download._pool_registry_lock:  # pylint: disable=protected-access
                self.assertIn(c2, fast_download._client_pools)
            await fast_download.close_client_pools(c2)
            self.assertTrue(pool2._closing)
            with fast_download._pool_registry_lock:  # pylint: disable=protected-access
                self.assertNotIn(c2, fast_download._client_pools)

            # AccountPool.unregister marks pools closing and schedules cleanup
            pool_mgr = account_pool.AccountPool()
            c3 = _DummyClient()
            pool3, _ = fast_download._get_pool_and_semaphore(c3, 2, 4)
            pool_mgr.register("acc-gc", c3)
            pool_mgr.unregister("acc-gc")
            await asyncio.sleep(0)
            self.assertTrue(pool3._closing)
            with fast_download._pool_registry_lock:  # pylint: disable=protected-access
                self.assertNotIn(c3, fast_download._client_pools)

        asyncio.run(_run())

    # 5. DownloadBot.task_node reaping across errors, cancellation, stop & restart
    def test_05_bot_task_node_reaped_on_error_cancel_orphan_and_restart(self):
        bot = bot_module.DownloadBot()

        # Orphan unstarted node + stopped unstarted node + exception resilience
        stopped_unstarted = TaskNode(chat_id=401, task_id=1)
        stopped_unstarted.is_running = False
        stopped_unstarted.stop_transmission()
        bot.add_task_node(stopped_unstarted)

        orphan_unstarted = TaskNode(chat_id=402, task_id=2)
        orphan_unstarted.is_running = False
        bot.add_task_node(orphan_unstarted)
        setattr(orphan_unstarted, "_bot_registered_at", time.monotonic() - 999.0)

        running_node = TaskNode(chat_id=403, task_id=3)
        running_node.is_running = True
        running_node.total_task = 1
        bot.add_task_node(running_node)

        async def _run_reaper():
            ticks = {"n": 0}

            async def _fake_report(_b, node, **_kw):
                if ticks["n"] == 0 and node.task_id == 3:
                    raise RuntimeError("transient edit error")

            async def _fake_sleep(_s):
                ticks["n"] += 1
                if ticks["n"] >= 2:
                    bot.is_running = False

            with mock.patch.object(
                bot_module, "report_bot_status", side_effect=_fake_report
            ), mock.patch.object(bot_module.asyncio, "sleep", side_effect=_fake_sleep):
                await bot.update_reply_message()

        asyncio.run(_run_reaper())
        # Reaper survived tick 0 exception and reaped both stopped & orphan nodes on tick 1
        self.assertNotIn(1, bot.task_node)
        self.assertNotIn(2, bot.task_node)
        self.assertIn(3, bot.task_node)

        # direct_download cleans up task_node on add_download_task failure / False
        orig_bot = bot_module._bot
        try:
            bot_module._bot = bot
            bot.task_node.clear()
            bot.bot = SimpleNamespace(
                send_message=mock.AsyncMock(return_value=SimpleNamespace(id=55))
            )
            bot.add_download_task = mock.AsyncMock(return_value=False)
            asyncio.run(
                bot_module.direct_download(
                    bot,
                    mock.Mock(),
                    _make_media_msg(1, chat_id=404),
                    _make_media_msg(1, chat_id=404),
                    404,
                    "C",
                )
            )
            self.assertEqual(bot.task_node, {})

            bot.add_download_task = mock.AsyncMock(
                side_effect=RuntimeError("queue boom")
            )
            with self.assertRaises(RuntimeError):
                asyncio.run(
                    bot_module.direct_download(
                        bot,
                        mock.Mock(),
                        _make_media_msg(2, chat_id=404),
                        _make_media_msg(2, chat_id=404),
                        404,
                        "C",
                    )
                )
            self.assertEqual(bot.task_node, {})

            # dm_intake cleans up task_node and _groups when add_download_task fails
            mgr = dm_intake.DMIntakeManager()
            bot.app = SimpleNamespace(
                dedup_enabled=False,
                ad_filter={},
                evaluate_ad_message=lambda *_a, **_kw: SimpleNamespace(
                    matched=False, action="allow", score=0, primary_rule="", hits=[]
                ),
                media_types=["video"],
            )
            bot.bot = SimpleNamespace(
                send_message=mock.AsyncMock(return_value=SimpleNamespace(id=88))
            )
            bot.add_download_task = mock.AsyncMock(side_effect=RuntimeError("dm boom"))
            with self.assertRaises(RuntimeError):
                asyncio.run(
                    mgr._dispatch_batch(
                        bot, bot.bot, [_make_media_msg(9, chat_id=405)], ""
                    )
                )
            self.assertEqual(bot.task_node, {})
            self.assertEqual(mgr._groups, {})
        finally:
            bot_module._bot = orig_bot

    # 6. sync_engine backpressure, uid_by_msg pop, callback clearing & drop_stale no hang
    def test_06_sync_engine_backpressure_cleanup_and_drop_stale_no_hang(self):
        app = Application("config.yaml", "data.yaml", "test")
        app.filter_advertisement_list = []
        app.media_types = ["video"]
        spec = sync_engine.SyncSpec(
            job_type="history_pull",
            chat_id="601",
            kind="download",
            dedup_enabled=True,
        )
        job = sync_engine.create_job(spec)
        msg = _make_media_msg(10, chat_id=601, file_unique_id="sync-drop-uid")

        async def _fake_iter(*_args, **_kwargs):
            yield msg

        backpressure_calls = {"n": 0}

        async def _fake_bp(_node):
            backpressure_calls["n"] += 1

        async def _run():
            old_q = media_downloader.queue
            media_downloader.queue = asyncio.Queue()
            orig_running = media_downloader.app.is_running
            media_downloader.app.is_running = True
            captured_nodes: list[TaskNode] = []

            async def _enqueue_then_invalidate(item, node):
                captured_nodes.append(node)
                added = await media_downloader.add_download_task(item, node)
                # Simulate external cancellation invalidating the queued entry -> drop_stale
                download_stat.mark_task_cancelled(node.chat_id, item.id)
                media_downloader.invalidate_queued_task(node.chat_id, item.id)
                return added

            async def _worker_once():
                orig_get = media_downloader.queue.get
                got = {"n": 0}

                async def _one_get():
                    if got["n"] >= 1:
                        media_downloader.app.is_running = False
                        raise asyncio.CancelledError()
                    got["n"] += 1
                    return await orig_get()

                with mock.patch.object(media_downloader.queue, "get", new=_one_get):
                    try:
                        await media_downloader.worker(mock.Mock())
                    except asyncio.CancelledError:
                        pass

            try:
                with mock.patch.object(
                    sync_engine, "iter_history_messages", new=_fake_iter
                ), mock.patch.object(
                    media_downloader,
                    "_wait_for_scan_queue_capacity",
                    side_effect=_fake_bp,
                ):
                    sync_task = asyncio.create_task(
                        sync_engine.execute_sync_job(
                            mock.Mock(),
                            app,
                            job["id"],
                            spec,
                            add_download_fn=_enqueue_then_invalidate,
                            wait_for_downloads=True,
                        )
                    )
                    # Let scan enqueue the item, then run worker to trigger drop_stale
                    await asyncio.sleep(0.05)
                    await _worker_once()
                    res = await asyncio.wait_for(sync_task, timeout=3.0)
            finally:
                media_downloader.app.is_running = orig_running
                media_downloader.queue = old_q
            return res, captured_nodes

        res, nodes = asyncio.run(_run())
        self.assertEqual(backpressure_calls["n"], 1)
        self.assertEqual(res["status"], "completed")
        self.assertEqual(len(nodes), 1)
        self.assertIsNone(nodes[0].job_completion_callback)
        self.assertNotIn(job["id"], sync_engine._active_nodes)
        self.assertNotIn(job["id"], sync_engine._active_tasks)
        # Inflight dedup reservation must be released
        self.assertTrue(dedup.acquire_inflight(dedup.LOCAL_SCOPE, "sync-drop-uid"))

    # 7. task_store _sqlite_key_seq bounded, shared known_keys & closed-batch guard
    def test_07_task_store_sqlite_key_seq_shared_cache_and_closed_guard(self):
        node = TaskNode(chat_id=701, task_id=1)

        with task_store.batch(max_ops=5):
            for mid in range(1, 26):
                task_store.mark_pending(701, mid, node=node)
            # After 5 auto-flushes of 5 ops, _sqlite_key_seq must NOT retain flushed keys!
            self.assertLessEqual(len(task_store._sqlite_key_seq), 5)

            # Direct writes to unbuffered keys must NOT grow _sqlite_key_seq
            task_store.remove_task(701, 99999)
            self.assertNotIn("701:99999", task_store._sqlite_key_seq)

            # Shared known_keys cache is bounded by MAX_KNOWN_KEYS_CACHE
            with mock.patch.object(task_store, "MAX_KNOWN_KEYS_CACHE", 10):
                task_store._shared_known_keys = None
                self.assertIsNone(
                    task_store._ensure_batch_known_keys_locked(
                        task_store._current_batch_state()
                    )
                )
                # Direct lookup still works accurately via indexed SELECT
                self.assertIsNotNone(task_store.get_task(701, 1))

        self.assertEqual(task_store._sqlite_key_seq, {})
        self.assertIsNone(task_store._shared_known_keys)

        # ContextVar inheritance after batch exit must NOT write into closed _BatchState
        captured_ctx = None
        captured_state = None
        with task_store.batch(max_ops=100) as st:
            captured_state = st
            captured_ctx = contextvars.copy_context()
        self.assertTrue(captured_state.closed)

        def _child_write():
            task_store.mark_pending(701, 500, node=node)

        captured_ctx.run(_child_write)
        self.assertEqual(captured_state.sqlite_ops, {})
        self.assertIsNotNone(task_store.get_task(701, 500))

    # 8. Web SSE HEAD requests & unstarted generators do not leak connection slots
    def test_08_web_sse_head_and_unstarted_generator_release_slots(self):
        app = Application("config.yaml", "data.yaml", "test")
        app.web_login_secret = ""
        app.web_host = "127.0.0.1"
        app.is_running = True
        flask_app = get_flask_app()
        flask_app.config["TESTING"] = True
        flask_app.config["LOGIN_DISABLED"] = True
        flask_app.config["TMD_AUTH_REQUIRED"] = False
        flask_app.config["TMD_APPLICATION"] = app
        client = flask_app.test_client()

        for _ in range(web_events.MAX_SSE_CONNECTIONS + 4):
            resp = client.head("/api/v1/events")
            self.assertEqual(resp.status_code, 200)
        for _ in range(web_events.MAX_LOG_SSE_CONNECTIONS + 4):
            resp = client.head("/api/v1/logs/stream")
            self.assertEqual(resp.status_code, 200)

        with web_events._stream_lock:  # pylint: disable=protected-access
            self.assertEqual(web_events._active_streams, 0)
            self.assertEqual(web_events._active_log_streams, 0)

        # Unstarted GET generator closed immediately via response.close() releases slot
        with flask_app.test_request_context("/api/v1/events", method="GET"):
            resp_ev = web_events.events()
            with web_events._stream_lock:  # pylint: disable=protected-access
                self.assertEqual(web_events._active_streams, 1)
            resp_ev.close()
        with flask_app.test_request_context("/api/v1/logs/stream", method="GET"):
            resp_log = web_events.log_stream_events()
            with web_events._stream_lock:  # pylint: disable=protected-access
                self.assertEqual(web_events._active_log_streams, 1)
            resp_log.close()

        with web_events._stream_lock:  # pylint: disable=protected-access
            self.assertEqual(web_events._active_streams, 0)
            self.assertEqual(web_events._active_log_streams, 0)

    # 9. media_group_ids & upload_status cleaned on FailedDownload, FailedForward & TTL
    def test_09_media_group_ids_cleaned_on_failed_download_forward_and_ttl(self):
        # (a) FailedDownload on sibling album item flushes group instead of stranding it
        node = TaskNode(chat_id=901, upload_telegram_chat_id=999)
        item1 = SimpleNamespace(message="cap", entities=None)
        node.media_group_ids = {"g-fail-dl": {1: item1, 2: None}}
        node.download_status = {
            1: DownloadStatus.SuccessDownload,
            2: DownloadStatus.FailedDownload,
        }
        node.upload_status = {
            1: UploadStatus.SuccessUpload,
            2: UploadStatus.Uploading,
        }
        failed_msg = _make_media_msg(2, chat_id=901, media_group_id="g-fail-dl")
        with mock.patch.object(
            pe, "send_media_group_v2", new=mock.AsyncMock(return_value=True)
        ) as send_mock:
            asyncio.run(
                pe.upload_telegram_chat(
                    mock.Mock(),
                    mock.Mock(),
                    mock.Mock(),
                    node,
                    failed_msg,
                    DownloadStatus.FailedDownload,
                )
            )
        send_mock.assert_awaited_once()
        self.assertNotIn("g-fail-dl", node.media_group_ids)
        self.assertEqual(node.upload_status, {})

        # (b) send_media_group_v2 returning falsy does NOT restore dead group
        node2 = TaskNode(chat_id=902, upload_telegram_chat_id=999)
        node2.media_group_ids = {"g-fail-fwd": {1: SimpleNamespace(message="c")}}
        node2.download_status = {1: DownloadStatus.SuccessDownload}
        node2.upload_status = {1: UploadStatus.SuccessUpload}
        msg2 = SimpleNamespace(media_group_id="g-fail-fwd")
        with mock.patch.object(
            pe, "send_media_group_v2", new=mock.AsyncMock(return_value=None)
        ):
            asyncio.run(
                pe.proc_cache_forward(mock.Mock(), node2, msg2, False, mock.Mock())
            )
        self.assertNotIn("g-fail-fwd", node2.media_group_ids)
        self.assertEqual(node2.upload_status, {})

        # (c) Stale TTL & max-size pruning
        node3 = TaskNode(chat_id=903, upload_telegram_chat_id=999)
        node3.media_group_ids = {"old": {10: None}, "fresh": {11: None}}
        node3.upload_status = {10: UploadStatus.Uploading, 11: UploadStatus.Uploading}
        setattr(
            node3,
            "_media_group_timestamps",
            {"old": 100.0, "fresh": 5000.0},
        )
        pe._prune_stale_media_groups_locked(node3, now=5010.0)
        self.assertNotIn("old", node3.media_group_ids)
        self.assertNotIn(10, node3.upload_status)
        self.assertIn("fresh", node3.media_group_ids)

    # 10. iter_history_messages streaming k-way merge bounds buffered Message objects
    def test_10_message_source_streaming_kway_merge(self):
        tag_streams = {
            "#a": [100, 95, 90, 80, 70, 60, 50],
            "#b": [99, 95, 85, 80, 65, 55, 45],
            "#c": [98, 92, 90, 75, 60, 40, 30],
        }
        pulled_counts = {"#a": 0, "#b": 0, "#c": 0}
        closed_streams: list[str] = []

        async def _fake_search(_cli, _cid, *, query="", **_kw):
            try:
                for mid in tag_streams[query]:
                    pulled_counts[query] += 1
                    yield _make_media_msg(mid, caption=f"{query} body")
            finally:
                closed_streams.append(query)

        async def _collect(limit: int):
            out = []
            with mock.patch.object(
                message_source, "search_messages_raw", side_effect=_fake_search
            ), mock.patch.object(
                message_source, "message_matches_hashtags", return_value=True
            ):
                async for m in message_source.iter_history_messages(
                    mock.Mock(),
                    123,
                    hashtags=["a", "b", "c"],
                    tag_mode="any",
                    limit=limit,
                ):
                    out.append(m.id)
            return out

        top5 = asyncio.run(_collect(limit=5))
        self.assertEqual(top5, [100, 99, 98, 95, 92])
        # Streaming merge pulls only O(k + limit) items instead of k * limit or full history
        self.assertLessEqual(sum(pulled_counts.values()), 10)
        self.assertEqual(set(closed_streams), {"#a", "#b", "#c"})

        # Unlimited multi-tag merge yields strictly descending deduplicated IDs
        pulled_counts.update({"#a": 0, "#b": 0, "#c": 0})
        closed_streams.clear()
        all_ids = asyncio.run(_collect(limit=0))
        expected_all = sorted(
            set(tag_streams["#a"]) | set(tag_streams["#b"]) | set(tag_streams["#c"]),
            reverse=True,
        )
        self.assertEqual(all_ids, expected_all)

    # 11. Outer chat-ID LRU caps on caption/entity/ad caches + cleanup on chat delete
    def test_11_per_chat_outer_caches_lru_bounded_and_cleared_on_chat_delete(self):
        from module import ad_filter
        from module import app as app_module

        app = Application("", "")
        app.album_ad_cache = ad_filter.AlbumDecisionCache(max_per_chat=10, max_chats=3)
        decision = ad_filter.AdDecision(matched=True, action="skip", score=5)
        with mock.patch.object(app_module, "_MAX_CAPTION_CHATS", 3):
            for cid in range(1, 7):
                app.set_caption_name(cid, "g1", f"cap-{cid}")
                app.set_caption_entities(cid, "g1", [f"ent-{cid}"])
                app.album_ad_cache.set(cid, "g1", decision)
            self.assertEqual(len(app.caption_name_dict), 3)
            self.assertEqual(len(app.caption_entities_dict), 3)
            self.assertEqual(len(app.album_ad_cache._cache), 3)
            self.assertNotIn(1, app.caption_name_dict)
            self.assertIn(6, app.caption_name_dict)

            # Removing a configured chat purges its cache entries
            app.config = {"chat": [{"chat_id": 6, "last_read_message_id": 0}]}
            app.app_data = {"chat": [{"chat_id": 6, "ids_to_retry": []}]}
            cfg6 = ChatDownloadConfig()
            cfg6.chat_id = 6
            app.chat_download_config = {6: cfg6}
            with mock.patch.object(app, "_persist_chat_config_locked"):
                app.remove_chat_config_with_reindex(6)
            self.assertNotIn(6, app.caption_name_dict)
            self.assertNotIn(6, app.caption_entities_dict)
            self.assertIsNone(app.album_ad_cache.get(6, "g1"))

    # 12. rclone subprocess termination on CancelledError and callback error
    def test_12_cloud_drive_rclone_subprocess_terminated_on_cancel_and_error(self):
        from module.cloud_drive import CloudDrive, CloudDriveConfig

        cfg = CloudDriveConfig()
        cfg.rclone_path = "rclone"
        cfg.remote_dir = "remote:bucket"
        cfg.dir_cache["remote:bucket/"] = True

        class _FakeProc:
            def __init__(self, lines=()):
                self.returncode = None
                self.terminated = False
                self.killed = False
                self.waited = False
                self._lines = list(lines)

            @property
            def stdout(self):
                async def _gen():
                    for line in self._lines:
                        yield line

                return _gen()

            async def communicate(self):
                await asyncio.sleep(60)
                return b"", b""

            def terminate(self):
                self.terminated = True

            def kill(self):
                self.killed = True

            async def wait(self):
                self.waited = True
                self.returncode = -15
                return -15

        # (a) rclone_mkdir cancelled mid-communicate terminates and reaps proc
        mkdir_proc = _FakeProc()

        async def _run_mkdir_cancel():
            with mock.patch(
                "asyncio.create_subprocess_exec",
                new=mock.AsyncMock(return_value=mkdir_proc),
            ):
                task = asyncio.create_task(CloudDrive.rclone_mkdir(cfg, "remote:dir"))
                await asyncio.sleep(0.02)
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task

        asyncio.run(_run_mkdir_cancel())
        self.assertTrue(mkdir_proc.terminated)
        self.assertTrue(mkdir_proc.waited)

        # (b) rclone_upload_file callback raising mid-stream terminates proc
        upload_proc = _FakeProc([b"Transferred: 1 MiB / 2 MiB, 50%, 1 MiB/s, ETA 1s\n"])

        def _bad_cb(*_args):
            raise RuntimeError("callback failure")

        async def _run_upload_cb_err():
            with mock.patch(
                "asyncio.create_subprocess_exec",
                new=mock.AsyncMock(return_value=upload_proc),
            ):
                ok = await CloudDrive.rclone_upload_file(
                    cfg,
                    self.tmp.name,
                    os.path.join(self.tmp.name, "a.bin"),
                    progress_callback=_bad_cb,
                )
                self.assertFalse(ok)

        asyncio.run(_run_upload_cb_err())
        self.assertTrue(upload_proc.terminated)
        self.assertTrue(upload_proc.waited)

    # 13. Resumable download cancellation releases disk reservation & closes raw_fd
    def test_13_resumable_download_releases_reservation_and_closes_raw_fd(self):
        from module import disk_reservations, resumable_download

        target = os.path.join(self.tmp.name, "sample.bin")
        part_path = resumable_download.resume_part_path(target)
        media = SimpleNamespace(file_id="dummy", file_size=2 * 1024 * 1024)

        # (a) Cancelled while reserve() is running on an executor thread releases reservation
        import threading

        entered_reserve = threading.Event()
        allow_reserve_finish = threading.Event()
        real_reserve = disk_reservations.global_disk_reservations.reserve

        def _slow_reserve(*args, **kwargs):
            entered_reserve.set()
            allow_reserve_finish.wait(timeout=2.0)
            return real_reserve(*args, **kwargs)

        async def _run_cancel_during_reserve():
            with mock.patch.object(
                disk_reservations.global_disk_reservations,
                "reserve",
                side_effect=_slow_reserve,
            ):
                task = asyncio.create_task(
                    resumable_download.download_media_resumable(
                        mock.Mock(), media, target, expected_size=2 * 1024 * 1024
                    )
                )
                while not entered_reserve.is_set():
                    await asyncio.sleep(0.01)
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
                # Let the worker thread finish reserve() AFTER coroutine cancellation
                allow_reserve_finish.set()
                await asyncio.sleep(0.05)

        asyncio.run(_run_cancel_during_reserve())
        self.assertNotIn(part_path, disk_reservations.global_disk_reservations._entries)

        # (b) Cancellation during fast_gen.aclose() still closes raw_fd
        opened_fds: list[int] = []
        closed_fds: list[int] = []
        real_open = os.open
        real_close = os.close

        def _track_open(path, flags, mode=0o777):
            fd = real_open(path, flags, mode)
            opened_fds.append(fd)
            return fd

        def _track_close(fd):
            closed_fds.append(fd)
            return real_close(fd)

        class _CancelCloseGen:
            def __aiter__(self):
                return self

            async def __anext__(self):
                raise StopAsyncIteration

            async def aclose(self):
                raise asyncio.CancelledError()

        async def _run_fd_cancel():
            with mock.patch.object(
                resumable_download.FileId, "decode", return_value=mock.Mock()
            ), mock.patch.object(
                fast_download,
                "iter_file_chunks_unordered",
                return_value=_CancelCloseGen(),
            ), mock.patch.object(
                resumable_download.os, "open", side_effect=_track_open
            ), mock.patch.object(
                resumable_download.os, "close", side_effect=_track_close
            ):
                with self.assertRaises(asyncio.CancelledError):
                    await resumable_download.download_media_resumable(
                        mock.Mock(),
                        media,
                        target,
                        expected_size=2 * 1024 * 1024,
                        use_fast_pool=True,
                    )

        asyncio.run(_run_fd_cancel())
        self.assertEqual(len(opened_fds), 1)
        self.assertIn(opened_fds[0], closed_fds)
        self.assertNotIn(part_path, disk_reservations.global_disk_reservations._entries)

    # 14. DM origin_download_sources cleanup & weakref cycle breaking
    def test_14_dm_intake_releases_origin_sources_and_breaks_cycles(self):
        # (a) download_task pops _origin_download_sources[msg_id] in finally
        n = TaskNode(chat_id=1401, task_id=1)
        m = _make_media_msg(15, chat_id=1401)
        setattr(n, "_origin_download_sources", {15: (mock.Mock(), m)})

        async def _run_dl():
            with mock.patch(
                "media_downloader.download_media",
                new=mock.AsyncMock(return_value=(DownloadStatus.SuccessDownload, None)),
            ), mock.patch(
                "media_downloader._run_post_download_upload", new=mock.AsyncMock()
            ):
                await media_downloader.download_task(mock.Mock(), m, n)

        asyncio.run(_run_dl())
        self.assertNotIn(15, getattr(n, "_origin_download_sources"))

        # (b) DMIntakeManager clears origin sources on finish & breaks cycles on eviction
        mgr = dm_intake.DMIntakeManager()
        bot_inst = SimpleNamespace(
            bot=SimpleNamespace(edit_message_text=mock.AsyncMock()),
            remove_task_node=mock.Mock(),
        )
        node = TaskNode(chat_id=1402, task_id=2)
        node.download_status[21] = DownloadStatus.SuccessDownload
        setattr(node, "_origin_download_sources", {21: (mock.Mock(), m)})
        weak_node = weakref.ref(node)
        tok = mgr._register_group_card(bot_inst, 42, 99, node, [21], "Album")
        asyncio.run(node.album_card_callback(force=True))
        self.assertIsNone(getattr(node, "_origin_download_sources"))
        # Expire group and trigger pruning -> callback cleared, node collectible
        mgr._groups[tok]["finished_at"] = time.monotonic() - 9999.0
        with mgr._lock:
            mgr._prune_groups_locked()
        self.assertNotIn(tok, mgr._groups)
        self.assertIsNone(node.album_card_callback)
        del node
        gc.collect()
        self.assertIsNone(weak_node())

    # 15. Web auth _active_sessions capped, old session revoked on re-login, O(1) load_user
    def test_15_web_auth_sessions_bounded_and_revoked_on_relogin(self):
        from module.web import auth as web_auth

        web_auth.revoke_all_sessions()
        with mock.patch.object(web_auth, "MAX_ACTIVE_SESSIONS", 5):
            issued = [web_auth.create_session_user().get_id() for _ in range(10)]
            with web_auth._session_lock:  # pylint: disable=protected-access
                self.assertEqual(len(web_auth._active_sessions), 5)
                self.assertNotIn(issued[0], web_auth._active_sessions)
                self.assertIn(issued[-1], web_auth._active_sessions)

        # Re-login via /api/v1/auth/login revokes previous session
        web_auth.revoke_all_sessions()
        app = Application("config.yaml", "data.yaml", "test")
        app.web_login_secret = "s3cret"
        app.web_host = "127.0.0.1"
        flask_app = get_flask_app()
        flask_app.config["TESTING"] = True
        flask_app.config["LOGIN_DISABLED"] = False
        flask_app.config[web_auth.AUTH_REQUIRED_KEY] = True
        flask_app.config[web_auth.LOGIN_SECRET_KEY] = "s3cret"
        flask_app.config["TMD_APPLICATION"] = app
        client = flask_app.test_client()
        headers = {"X-Requested-With": "XMLHttpRequest"}
        r1 = client.post(
            "/api/v1/auth/login", json={"password": "s3cret"}, headers=headers
        )
        self.assertEqual(r1.status_code, 200)
        with web_auth._session_lock:  # pylint: disable=protected-access
            first_sid = next(iter(web_auth._active_sessions))
        r2 = client.post(
            "/api/v1/auth/login", json={"password": "s3cret"}, headers=headers
        )
        self.assertEqual(r2.status_code, 200)
        with web_auth._session_lock:  # pylint: disable=protected-access
            self.assertEqual(len(web_auth._active_sessions), 1)
            self.assertNotIn(first_sid, web_auth._active_sessions)
        web_auth.revoke_all_sessions()

    # 16. Web service retry/batch jobs TTL, error cap, concurrency cap, no zombies, excluded cap
    def test_16_web_service_jobs_ttl_caps_and_excluded_limit(self):
        from module.web import service as web_service

        with web_service._retry_jobs_lock:  # pylint: disable=protected-access
            web_service._retry_jobs.clear()
        with web_service._batch_jobs_lock:  # pylint: disable=protected-access
            web_service._batch_jobs.clear()

        # Unavailable loop raises BEFORE inserting zombie entry
        stopped_loop = SimpleNamespace(is_running=lambda: False)
        bad_app = SimpleNamespace(loop=stopped_loop)
        with self.assertRaises(RuntimeError):
            web_service.start_retry_all_failed_job(bad_app)
        with self.assertRaises(RuntimeError):
            web_service.start_batch_download_job("retry", ["1:1"], bad_app)
        with web_service._retry_jobs_lock:  # pylint: disable=protected-access
            self.assertEqual(len(web_service._retry_jobs), 0)
        with web_service._batch_jobs_lock:  # pylint: disable=protected-access
            self.assertEqual(len(web_service._batch_jobs), 0)

        # Retry job caps stored errors and tracks truncation
        big_errors = [{"key": f"1:{i}", "reason": "fail"} for i in range(50)]
        with mock.patch.object(
            web_service, "MAX_RETRY_JOB_ERRORS", 10
        ), mock.patch.object(
            task_hub,
            "retry_all_failed",
            new=mock.AsyncMock(
                return_value={"retried": 0, "failed": 50, "errors": big_errors}
            ),
        ):
            job = web_service.start_retry_all_failed_job(SimpleNamespace(loop=None))
        self.assertEqual(len(job["errors"]), 10)
        self.assertEqual(job["errors_truncated"], 40)

        # TTL prunes expired finished jobs
        with web_service._retry_jobs_lock:  # pylint: disable=protected-access
            web_service._retry_jobs[job["job_id"]]["finished_at"] = (
                time.time() - web_service.JOB_RESULT_TTL_SECONDS - 10.0
            )
        self.assertIsNone(web_service.get_retry_job_status(job["job_id"]))

        # Concurrency cap raises TooManyJobsError -> API returns 429; excluded cap returns 400
        app = Application("config.yaml", "data.yaml", "test")
        app.web_login_secret = ""
        app.web_host = "127.0.0.1"
        app.loop = SimpleNamespace(is_running=lambda: True)
        flask_app = get_flask_app()
        flask_app.config["TESTING"] = True
        flask_app.config["LOGIN_DISABLED"] = True
        flask_app.config["TMD_AUTH_REQUIRED"] = False
        flask_app.config["TMD_APPLICATION"] = app
        client = flask_app.test_client()
        headers = {"X-Requested-With": "XMLHttpRequest"}

        with mock.patch.object(web_service, "MAX_EXCLUDED_BATCH_KEYS", 3):
            resp_excl = client.post(
                "/api/v1/downloads/batch",
                json={
                    "action": "delete",
                    "filter": {
                        "tab": "failed",
                        "excluded_task_keys": ["1:1", "1:2", "1:3", "1:4"],
                    },
                },
                headers=headers,
            )
            self.assertEqual(resp_excl.status_code, 400)

        with web_service._batch_jobs_lock:  # pylint: disable=protected-access
            for idx in range(web_service.MAX_CONCURRENT_BATCH_JOBS):
                web_service._batch_jobs[f"active-{idx}"] = {
                    "job_id": f"active-{idx}",
                    "status": "running",
                    "finished_at": None,
                }
        try:
            resp_busy = client.post(
                "/api/v1/downloads/batch",
                json={"action": "retry", "task_keys": ["1:1"]},
                headers=headers,
            )
            self.assertEqual(resp_busy.status_code, 429)
            self.assertEqual(resp_busy.get_json()["error"], "too_many_jobs")
        finally:
            with web_service._batch_jobs_lock:  # pylint: disable=protected-access
                web_service._batch_jobs.clear()

    # 17. POST /api/v1/jobs enforces MAX_CONCURRENT_SYNC_JOBS
    def test_17_web_sync_api_enforces_max_concurrent_sync_jobs(self):
        app = Application("config.yaml", "data.yaml", "test")
        app.web_login_secret = ""
        app.web_host = "127.0.0.1"
        app.telegram_client = mock.Mock()
        app.add_download_task_fn = mock.AsyncMock(return_value=True)
        app.loop = SimpleNamespace(is_running=lambda: True)
        flask_app = get_flask_app()
        flask_app.config["TESTING"] = True
        flask_app.config["LOGIN_DISABLED"] = True
        flask_app.config["TMD_AUTH_REQUIRED"] = False
        flask_app.config["TMD_APPLICATION"] = app
        client = flask_app.test_client()
        headers = {"X-Requested-With": "XMLHttpRequest"}

        with mock.patch.object(sync_engine, "MAX_CONCURRENT_SYNC_JOBS", 1):
            self.assertTrue(sync_engine.try_reserve_job_slot("slot-1"))
            try:
                resp_full = client.post(
                    "/api/v1/jobs",
                    json={"chat_id": "-1001", "kind": "download"},
                    headers=headers,
                )
                self.assertEqual(resp_full.status_code, 429)
                self.assertEqual(resp_full.get_json()["error"], "too_many_jobs")
            finally:
                sync_engine.release_job_slot("slot-1")

    # 18. FastTCP.close, ResilientSession._stop_transport, and _DCSessionPool accounting
    def test_18_fast_transport_close_session_cleanup_and_pool_in_flight(self):
        from module import fast_transport

        # (a) FastTCP.close clears reader/writer even if super().close() fails
        tcp = fast_transport.FastTCP(ipv6=False, proxy=None)
        tcp.reader = mock.Mock()
        tcp.writer = mock.Mock()
        with mock.patch.object(
            fast_transport.TCP, "close", new=mock.AsyncMock(side_effect=OSError("boom"))
        ):
            with self.assertRaises(OSError):
                asyncio.run(tcp.close())
        self.assertIsNone(tcp.reader)
        self.assertIsNone(tcp.writer)

        # (b) ResilientSession._stop_transport clears pending_acks, connection, and cancels update tasks
        async def _run_session_stop():
            sess = fast_download.ResilientSession.__new__(
                fast_download.ResilientSession
            )
            sess.client = None
            sess.is_media = True
            sess.is_started = asyncio.Event()
            sess.is_started.set()
            sess.stored_msg_ids = [1, 2]
            sess._stored_msg_ids_set = {1, 2}
            sess.pending_acks = {10, 11}
            sess.ping_task_event = asyncio.Event()
            sess.ping_task = None
            sess.recv_task = None
            sess._ack_task = None
            sess._dispatch_task = None
            sess.results = {}
            sess.connection = SimpleNamespace(close=mock.AsyncMock())
            stuck_update = asyncio.create_task(asyncio.sleep(60))
            sess._update_tasks = {stuck_update}

            await sess._stop_transport()
            self.assertEqual(sess.pending_acks, set())
            self.assertIsNone(sess.connection)
            self.assertTrue(stuck_update.cancelled())
            self.assertEqual(sess._update_tasks, set())

        asyncio.run(_run_session_stop())

        # (c) _DCSessionPool.release decrements in_flight synchronously even if _retire_slot cancels
        async def _run_pool_release():
            class _Cli:
                media_sessions = {}

            cli = _Cli()
            pool = fast_download._DCSessionPool(cli, 2, 4)
            fake_sess = SimpleNamespace(stop=mock.AsyncMock(), _closing=False)
            slot = fast_download._SessionSlot(fake_sess, is_primary=False)
            slot.in_flight = 1
            slot.retiring = True
            pool._slots.append(slot)
            with mock.patch.object(
                pool,
                "_retire_slot",
                new=mock.AsyncMock(side_effect=asyncio.CancelledError),
            ):
                with self.assertRaises(asyncio.CancelledError):
                    await pool.release(slot)
            self.assertEqual(slot.in_flight, 0)

        asyncio.run(_run_pool_release())

    # 19. Bot & scheduler track background tasks and /pull avoids closing over status_msg
    def test_19_bot_and_scheduler_track_background_tasks_and_pull_closure(self):
        from module import bot_sync
        from module import scheduler as scheduler_module

        # (a) DownloadBot.spawn_background_task tracks & stop_download_bot cancels
        bot = bot_module.DownloadBot()
        orig_bot = bot_module._bot

        async def _run_bot_bg():
            bot_module._bot = bot
            bot.app = SimpleNamespace(loop=asyncio.get_running_loop())
            bg = bot.spawn_background_task(asyncio.sleep(60))
            self.assertIn(bg, bot._bg_tasks)
            await bot_module.stop_download_bot()
            await asyncio.sleep(0)
            self.assertTrue(bg.cancelled())
            self.assertEqual(bot._bg_tasks, set())

        try:
            asyncio.run(_run_bot_bg())
        finally:
            bot_module._bot = orig_bot

        # (b) SubscriptionScheduler.spawn_subscription tracks & stop() cancels
        async def _run_sched_bg():
            sched = scheduler_module.SubscriptionScheduler(
                mock.Mock(), mock.Mock(), mock.AsyncMock()
            )
            with mock.patch.object(
                sched, "run_subscription", side_effect=lambda _sid: asyncio.sleep(60)
            ):
                t = sched.spawn_subscription("sub-1")
                self.assertIn(t, sched._active_tasks)
                await sched.stop()
                self.assertTrue(t.cancelled())
                self.assertEqual(sched._active_tasks, set())

        asyncio.run(_run_sched_bg())

        # (c) handle_pull_command does not close over full status_msg object
        class _StatusMsg:
            def __init__(self, msg_id: int):
                self.id = msg_id

        async def _run_pull_closure():
            status_obj = _StatusMsg(777)
            weak_status = weakref.ref(status_obj)
            captured_coro = []
            fake_bot = SimpleNamespace(
                client=mock.Mock(),
                app=SimpleNamespace(
                    loop=asyncio.get_running_loop(),
                    dedup_enabled=False,
                    ad_filter={},
                    filter_advertisement_list=[],
                ),
                add_download_task=mock.AsyncMock(return_value=True),
                spawn_background_task=lambda coro: captured_coro.append(coro),
            )
            fake_cli = SimpleNamespace(
                send_message=mock.AsyncMock(return_value=status_obj),
                edit_message_text=mock.AsyncMock(),
            )
            cmd_msg = SimpleNamespace(text="/pull https://t.me/demo")
            with mock.patch.object(
                bot_sync,
                "parse_link",
                new=mock.AsyncMock(return_value=(-1001, None, 0)),
            ), mock.patch.object(
                bot_sync,
                "resolve_chat",
                new=mock.AsyncMock(
                    return_value=SimpleNamespace(
                        id=-1001, title="Demo", has_protected_content=False
                    )
                ),
            ):
                await bot_sync.handle_pull_command(fake_bot, fake_cli, cmd_msg, 42)
            del status_obj
            fake_cli.send_message.return_value = None
            fake_cli.send_message.reset_mock()
            gc.collect()
            self.assertEqual(len(captured_coro), 1)
            self.assertIsNone(weak_status())
            captured_coro[0].close()

        asyncio.run(_run_pull_closure())

    # 20. SubscriptionScheduler._sub_locks prunes deleted/missing subscriptions
    def test_20_scheduler_sub_locks_pruned_and_not_allocated_for_missing(self):
        from module import scheduler as scheduler_module
        from module import subscriptions

        sched = scheduler_module.SubscriptionScheduler(
            mock.Mock(), mock.Mock(), mock.AsyncMock()
        )
        # Running a nonexistent subscription must NOT allocate a lock
        res = asyncio.run(sched.run_subscription("nonexistent-sub"))
        self.assertIsNone(res)
        self.assertNotIn("nonexistent-sub", sched._sub_locks)

        # Creating & discarding / pruning removes idle locks
        sub = subscriptions.create_subscription(
            {
                "name": "Temp Sub",
                "chat_id": "-1001",
                "kind": "download",
                "schedule": {"type": "interval", "seconds": 3600},
            }
        )
        sched._get_lock(sub["id"])
        sched._get_lock("orphan-lock")
        subscriptions.delete_subscription(sub["id"])
        sched.discard_subscription(sub["id"])
        self.assertNotIn(sub["id"], sched._sub_locks)
        sched._prune_stale_locks()
        self.assertEqual(sched._sub_locks, {})

    # 21. CloudDriveConfig.dir_cache and AccountPool.source_access are LRU-bounded
    def test_21_dir_cache_and_source_access_lru_bounded(self):
        from module import cloud_drive

        cfg = cloud_drive.CloudDriveConfig()
        with mock.patch.object(cloud_drive, "MAX_DIR_CACHE_SIZE", 4):
            for idx in range(10):
                cloud_drive._cache_dir_entry(cfg, f"remote:dir/{idx}/", True)
        self.assertEqual(len(cfg.dir_cache), 4)
        self.assertNotIn("remote:dir/0/", cfg.dir_cache)
        self.assertIn("remote:dir/9/", cfg.dir_cache)

        pool = account_pool.AccountPool()
        pool.register("acc1", mock.Mock())
        with mock.patch.object(account_pool, "MAX_SOURCE_ACCESS_CACHE", 4):
            for idx in range(10):
                pool.record_source_access(
                    "acc1", f"-100{1000 + idx}", account_pool.ACCESS_ALLOWED
                )
        entry = pool._entries["acc1"]
        self.assertEqual(len(entry.source_access), 4)
        self.assertNotIn("1000", entry.source_access)
        self.assertIn("1009", entry.source_access)

    # 22. log_stream replaces app secrets on reload, caches sorted tuple & bounds seeded paths
    def test_22_log_stream_replaces_app_secrets_and_bounds_seeded_paths(self):
        from module import log_stream

        log_stream.reset_for_tests()
        try:
            log_stream.register_secret("manual_secret_999")
            app1 = SimpleNamespace(
                api_hash="old_api_hash_1234",
                bot_token="",
                web_login_secret="old_web_secret_1234",
                proxy={},
                extra_accounts=[],
            )
            log_stream.register_app_secrets(app1)
            self.assertIn(
                "[REDACTED]", log_stream.scrub_secrets("val=old_api_hash_1234")
            )
            # Rotating app secrets removes old app secrets while preserving manual secrets
            app2 = SimpleNamespace(
                api_hash="new_api_hash_5678",
                bot_token="",
                web_login_secret="new_web_secret_5678",
                proxy={},
                extra_accounts=[],
            )
            log_stream.register_app_secrets(app2)
            self.assertNotIn("old_api_hash_1234", log_stream._sorted_secrets_cache)
            self.assertIn("new_api_hash_5678", log_stream._sorted_secrets_cache)
            self.assertIn("manual_secret_999", log_stream._sorted_secrets_cache)

            # Seeded paths capped at MAX_SEEDED_PATHS
            with mock.patch.object(log_stream, "MAX_SEEDED_PATHS", 3):
                for idx in range(6):
                    p = os.path.join(self.tmp.name, f"tdl_{idx}.log")
                    with open(p, "w", encoding="utf-8") as fh:
                        fh.write("hello\n")
                    log_stream.seed_from_file(p)
                self.assertEqual(len(log_stream._seeded_paths), 3)
        finally:
            log_stream.reset_for_tests()

    # 23. start_message_monitor prunes last_message_ids for rules popped externally
    def test_23_bot_message_monitor_prunes_removed_rule_cursors(self):
        orig_bot = bot_module._bot
        bot = bot_module.DownloadBot()
        bot.is_running = True
        bot.client = mock.Mock()
        node1 = TaskNode(chat_id=2301, task_id=1, task_type=TaskType.ListenForward)
        node1.is_running = True
        node2 = TaskNode(chat_id=2302, task_id=2, task_type=TaskType.ListenForward)
        node2.is_running = True
        bot.listen_forward_chat = {2301: node1, 2302: node2}

        seen_calls: list[tuple[int, int]] = []
        tick = {"n": 0}

        async def _fake_check(_cli, cid, _node, last_id):
            seen_calls.append((cid, last_id))
            return last_id + 10

        async def _fake_sleep(_s):
            tick["n"] += 1
            if tick["n"] == 1:
                # Externally remove chat 2302 (e.g. stop_listen_rule)
                bot.listen_forward_chat.pop(2302, None)
            elif tick["n"] == 2:
                # Re-add chat 2302: must start fresh from 0 (stale cursor was pruned!)
                bot.listen_forward_chat[2302] = node2
            else:
                bot.is_running = False

        try:
            bot_module._bot = bot
            with mock.patch.object(
                bot_module, "check_new_messages", side_effect=_fake_check
            ), mock.patch.object(bot_module.asyncio, "sleep", side_effect=_fake_sleep):
                asyncio.run(bot_module.start_message_monitor())
        finally:
            bot_module._bot = orig_bot

        # On tick 3, re-added chat 2302 receives last_id=0 (proving stale cursor was purged)
        calls_2302 = [last_id for cid, last_id in seen_calls if cid == 2302]
        self.assertEqual(calls_2302, [0, 0])

    # 24. Crypto/proxy executors shut down cleanly & ephemeral DC key cache uses weakref
    def test_24_executors_shutdown_and_ephemeral_dc_key_cache_weakref(self):
        import pyrogram

        from module import fast_transport

        # (a) Replacing managed crypto_executor shuts down prior managed executor,
        # and shutdown_crypto_executor shuts down current & restores original
        orig_exec = getattr(pyrogram, "crypto_executor", None)
        orig_workers = fast_download._configured_crypto_workers
        orig_managed = fast_download._managed_crypto_executor
        orig_saved = fast_download._original_crypto_executor
        try:
            fast_download._configured_crypto_workers = None
            fast_download._managed_crypto_executor = None
            fast_download._original_crypto_executor = None
            fast_download.configure_pyrogram_crypto_executor(2)
            exec_a = pyrogram.crypto_executor
            self.assertIsNot(exec_a, orig_exec)
            fast_download.configure_pyrogram_crypto_executor(3)
            exec_b = pyrogram.crypto_executor
            self.assertIsNot(exec_b, exec_a)
            self.assertTrue(getattr(exec_a, "_shutdown", False))
            fast_download.shutdown_crypto_executor()
            self.assertTrue(getattr(exec_b, "_shutdown", False))
            self.assertIsNone(fast_download._configured_crypto_workers)
            self.assertIs(pyrogram.crypto_executor, orig_exec)
            self.assertFalse(getattr(orig_exec, "_shutdown", False))
        finally:
            pyrogram.crypto_executor = orig_exec
            fast_download._configured_crypto_workers = orig_workers
            fast_download._managed_crypto_executor = orig_managed
            fast_download._original_crypto_executor = orig_saved

        # (b) Proxy connect executor shuts down and resets cleanly
        ex = fast_transport._get_proxy_connect_executor()
        self.assertIsNotNone(ex)
        fast_transport.shutdown_proxy_connect_executor(wait=False)
        self.assertIsNone(fast_transport._proxy_connect_executor)

        # (c) Ephemeral in-memory client DC keys do NOT pin client and auto-evict on GC
        class _MemClient:
            in_memory = True

        fast_transport.clear_dc_auth_key_cache()
        mc = _MemClient()
        weak_mc = weakref.ref(mc)
        key_bytes = b"k" * 256
        fast_transport.put_cached_dc_auth_key(mc, 2, False, key_bytes)
        self.assertEqual(fast_transport.get_cached_dc_auth_key(mc, 2, False), key_bytes)
        self.assertEqual(len(fast_transport._dc_key_mem_cache), 0)
        del mc
        gc.collect()
        self.assertIsNone(weak_mc())
        self.assertEqual(len(fast_transport._dc_key_ephemeral_cache), 0)

    # 25. SSE _cache_payload cleared when 0 streams active and not stored for 1 stream
    def test_25_web_sse_cache_payload_cleared_at_zero_streams(self):
        app = Application("config.yaml", "data.yaml", "test")
        app.web_login_secret = ""
        app.web_host = "127.0.0.1"
        app.is_running = True
        flask_app = get_flask_app()
        flask_app.config["TESTING"] = True
        flask_app.config["LOGIN_DISABLED"] = True
        flask_app.config["TMD_AUTH_REQUIRED"] = False
        flask_app.config["TMD_APPLICATION"] = app

        with web_events._stream_lock:  # pylint: disable=protected-access
            web_events._active_streams = 1
            web_events._cache_payload = "stale"
        web_events._snapshot_payload(hide_file_name=False, application=app)
        with web_events._stream_lock:  # pylint: disable=protected-access
            self.assertIsNone(web_events._cache_payload)

            web_events._active_streams = 2
        web_events._snapshot_payload(hide_file_name=False, application=app)
        with web_events._stream_lock:  # pylint: disable=protected-access
            self.assertIsNotNone(web_events._cache_payload)
            web_events._active_streams = 0

        # Closing last real stream clears _cache_payload
        with flask_app.test_request_context("/api/v1/events", method="GET"):
            resp = web_events.events()
            with web_events._stream_lock:  # pylint: disable=protected-access
                web_events._cache_payload = '{"cached":true}'
            resp.close()
        with web_events._stream_lock:  # pylint: disable=protected-access
            self.assertEqual(web_events._active_streams, 0)
            self.assertIsNone(web_events._cache_payload)


if __name__ == "__main__":
    unittest.main()
