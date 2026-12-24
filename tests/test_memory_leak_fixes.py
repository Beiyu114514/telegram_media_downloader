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


if __name__ == "__main__":
    unittest.main()
