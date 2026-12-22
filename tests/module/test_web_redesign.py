"""Tests for redesigned web API endpoints (speed history, cancel, clear, bot)."""

import asyncio
import os
import tempfile
import time
import unittest
from types import SimpleNamespace
from unittest import mock

import module.bot as bot_module
import module.db as state_db
import module.download_stat as download_stat
from module import task_store
from module.app import TaskNode, TaskType
from module.download_stat import DownloadState, update_download_status
from module.web import get_flask_app
from module.web.auth import AUTH_REQUIRED_KEY, LOGIN_SECRET_KEY


class _FakeClient:
    def stop_transmission(self):
        return None


class WebRedesignApiTestCase(unittest.TestCase):
    """Verify summary enrichments, task cancellation, clear-done, and /bot API."""

    def setUp(self):
        self._db_tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        state_db.configure_db(os.path.join(self._db_tmp.name, "tmd.db"))
        self.flask_app = get_flask_app()
        self.flask_app.config.update(
            TESTING=True,
            LOGIN_DISABLED=True,
            TMD_APPLICATION=SimpleNamespace(chat_download_config={}),
        )
        self.flask_app.config[AUTH_REQUIRED_KEY] = False
        self.flask_app.config[LOGIN_SECRET_KEY] = ""
        self.client = self.flask_app.test_client()
        self._bot_snapshot = dict(bot_module._bot.__dict__)
        bot_module._bot.task_node = {}
        bot_module._bot.listen_forward_chat = {}
        bot_module._bot.download_filter = ""
        bot_module._bot.bot = object()
        bot_module._bot.is_running = True
        bot_module._bot.bot_info = SimpleNamespace(username="demo_tmd_bot")
        bot_module._bot._config_loaded = False
        self._reset_stats()

    def tearDown(self):
        state_db.close_db(reset_path=True)
        self._db_tmp.cleanup()
        bot_module._bot.__dict__.clear()
        bot_module._bot.__dict__.update(self._bot_snapshot)
        self.flask_app.config.update(LOGIN_DISABLED=True, TESTING=False)
        self._reset_stats()

    def _reset_stats(self):
        with download_stat._lock:  # pylint: disable=protected-access
            download_stat._download_result.clear()  # pylint: disable=protected-access
            download_stat._completed_order.clear()  # pylint: disable=protected-access
            download_stat._speed_history.clear()  # pylint: disable=protected-access
            download_stat._cancelled_tasks.clear()  # pylint: disable=protected-access
            download_stat._last_history_ts = 0.0  # pylint: disable=protected-access
            download_stat._total_download_speed = 0  # pylint: disable=protected-access
            download_stat._total_download_size = 0  # pylint: disable=protected-access
            download_stat._download_state = (
                DownloadState.Downloading
            )  # pylint: disable=protected-access

    def _seed_progress(self, chat_id=100, message_id=1, down=50, total=100):
        node = TaskNode(chat_id, task_id=1)
        asyncio.run(
            update_download_status(
                down,
                total,
                message_id,
                "/downloads/sample.mp4",
                time.time() - 2,
                node,
                _FakeClient(),
            )
        )

    def test_summary_contains_speed_history_and_counts(self):
        self._seed_progress(100, 1, 50, 100)
        download_stat.record_speed_sample(512)
        res = self.client.get("/api/v1/summary")
        self.assertEqual(res.status_code, 200)
        data = res.get_json()
        self.assertIn("speed_history", data)
        self.assertIsInstance(data["speed_history"], list)
        self.assertGreaterEqual(len(data["speed_history"]), 1)
        self.assertIn("chat_counts", data)
        self.assertIn("bot_counts", data)
        self.assertTrue(data["bot_counts"]["ready"])

    def test_cancel_download_and_clear_done(self):
        self._seed_progress(100, 1, 40, 100)
        self._seed_progress(100, 2, 100, 100)

        bad = self.client.post("/api/v1/downloads/invalid/cancel")
        self.assertEqual(bad.status_code, 400)

        resp = self.client.post("/api/v1/downloads/100:1/cancel")
        self.assertEqual(resp.status_code, 200)
        summary = resp.get_json()
        self.assertEqual(summary["active_count"], 0)
        self.assertEqual(summary["skipped_count"], 1)
        self.assertEqual(summary["completed_count"], 1)

        clear_resp = self.client.post("/api/v1/downloads/clear-done")
        self.assertEqual(clear_resp.status_code, 200)
        clear_data = clear_resp.get_json()
        self.assertEqual(clear_data["cleared"], 2)
        self.assertEqual(clear_data["summary"]["completed_count"], 0)
        self.assertEqual(clear_data["summary"]["skipped_count"], 0)

    def test_clear_queued_endpoint_only_removes_pending_tasks(self):
        task_store.mark_pending(200, 1)
        task_store.mark_pending(200, 2)
        task_store.mark_paused(200, 3, paused_by="task")
        task_store.mark_finished(200, 4, task_store.TASK_STATUS_COMPLETED)

        resp = self.client.post("/api/v1/downloads/clear-queued")
        self.assertEqual(resp.status_code, 200)
        data = resp.get_json()
        self.assertEqual(data["cleared"], 2)
        self.assertEqual(data["summary"]["queued_count"], 0)
        self.assertEqual(data["summary"]["paused_count"], 1)
        self.assertEqual(data["summary"]["completed_count"], 1)
        self.assertIsNone(task_store.get_task(200, 1))
        self.assertIsNone(task_store.get_task(200, 2))
        self.assertIsNotNone(task_store.get_task(200, 3))
        self.assertIsNotNone(task_store.get_task(200, 4))

    def test_bot_console_endpoints(self):
        node = TaskNode(
            555,
            task_id=3,
            task_type=TaskType.ListenForward,
            upload_telegram_chat_id=666,
        )
        node.is_running = True
        node.chat_title = "Tech News"
        bot_module._bot.task_node = {3: node}
        bot_module._bot.listen_forward_chat = {555: node}

        status_res = self.client.get("/api/v1/bot")
        self.assertEqual(status_res.status_code, 200)
        body = status_res.get_json()
        self.assertTrue(body["ready"])
        self.assertEqual(body["username"], "demo_tmd_bot")
        self.assertEqual(len(body["active_tasks"]), 1)
        self.assertEqual(len(body["listen_rules"]), 1)

        with mock.patch.object(bot_module._bot, "update_config"):
            ok_filter = self.client.patch(
                "/api/v1/bot/filter",
                json={"download_filter": "media_type == 'video'"},
            )
            self.assertEqual(ok_filter.status_code, 200)
            self.assertEqual(
                ok_filter.get_json()["default_filter"], "media_type == 'video'"
            )

        bad_filter = self.client.patch(
            "/api/v1/bot/filter",
            json={"download_filter": "bad @@@ syntax"},
        )
        self.assertEqual(bad_filter.status_code, 400)

        del_res = self.client.delete("/api/v1/bot/listen/555")
        self.assertEqual(del_res.status_code, 200)
        self.assertEqual(del_res.get_json()["listen_rules"], [])
        self.assertTrue(node.is_stop_transmission)

        miss_res = self.client.delete("/api/v1/bot/listen/99999")
        self.assertEqual(miss_res.status_code, 404)

    def test_done_status_filter_combined_with_search(self):
        self._seed_progress(100, 1, 100, 100)
        download_stat.mark_download_finished(
            100,
            1,
            download_stat.TASK_STATUS_COMPLETED,
            file_name="/downloads/skipped_clip.mp4",
        )
        # Ensure file_name contains "skipped" for completed task 1
        with download_stat._lock:  # pylint: disable=protected-access
            download_stat._download_result[100][1]["file_name"] = "skipped_clip.mp4"
        download_stat.mark_download_finished(
            100,
            2,
            download_stat.TASK_STATUS_SKIPPED,
            file_name="/downloads/skipped_clip_2.mp4",
        )
        download_stat.mark_download_finished(
            100, 3, download_stat.TASK_STATUS_FAILED, file_name="/downloads/other.mp4"
        )

        skipped_only = self.client.get(
            "/api/v1/downloads?tab=done&status=skipped&q=clip"
        )
        self.assertEqual(skipped_only.status_code, 200)
        items = skipped_only.get_json()["items"]
        self.assertEqual([item["message_id"] for item in items], [2])

        completed_only = self.client.get("/api/v1/downloads?tab=done&status=completed")
        self.assertEqual(completed_only.status_code, 200)
        self.assertEqual(
            [item["message_id"] for item in completed_only.get_json()["items"]], [1]
        )

        bad_status = self.client.get("/api/v1/downloads?tab=done&status=bogus")
        self.assertEqual(bad_status.status_code, 400)

    def test_cancel_nonexistent_does_not_leak_and_finish_clears_marker(self):
        self._seed_progress(100, 1, 20, 100)
        self._seed_progress(100, 2, 100, 100)

        missing = self.client.post("/api/v1/downloads/999:999/cancel")
        self.assertEqual(missing.status_code, 404)
        self.assertEqual(
            len(download_stat._cancelled_tasks), 0
        )  # pylint: disable=protected-access

        already_done = self.client.post("/api/v1/downloads/100:2/cancel")
        self.assertEqual(already_done.status_code, 404)
        self.assertEqual(
            len(download_stat._cancelled_tasks), 0
        )  # pylint: disable=protected-access

        ok = self.client.post("/api/v1/downloads/100:1/cancel")
        self.assertEqual(ok.status_code, 200)
        self.assertTrue(download_stat.is_task_cancelled(100, 1))
        download_stat.mark_download_finished(100, 1, download_stat.TASK_STATUS_FAILED)
        self.assertFalse(download_stat.is_task_cancelled(100, 1))

    def test_bot_mutations_use_loop_and_isolated_validator(self):
        fake_loop = mock.Mock()
        fake_loop.is_running.return_value = True
        submitted = []

        def fake_submit(coro, _loop):
            submitted.append(coro)
            result = asyncio.run(coro)
            future = mock.Mock()
            future.result.return_value = result
            return future

        self.flask_app.config["TMD_APPLICATION"] = SimpleNamespace(
            chat_download_config={}, loop=fake_loop
        )
        node = TaskNode(
            555,
            task_id=8,
            task_type=TaskType.ListenForward,
            upload_telegram_chat_id=666,
        )
        node.is_running = True
        bot_module._bot.task_node = {8: node}
        bot_module._bot.listen_forward_chat = {555: node}

        # Poison shared validator to prove update_bot_filter uses a fresh instance
        with mock.patch.object(
            bot_module._bot._validation_filter,
            "check_filter",
            return_value=(False, "poisoned"),
        ), mock.patch(
            "module.web.chats.asyncio.run_coroutine_threadsafe",
            side_effect=fake_submit,
        ):
            res_filter = self.client.patch(
                "/api/v1/bot/filter",
                json={"download_filter": "media_type == 'video'"},
            )
            self.assertEqual(res_filter.status_code, 200)
            res_stop = self.client.post("/api/v1/bot/tasks/8/stop")
            self.assertEqual(res_stop.status_code, 200)
            res_del = self.client.delete("/api/v1/bot/listen/555")
            self.assertEqual(res_del.status_code, 200)

        self.assertEqual(len(submitted), 3)

    def test_redesign_endpoints_require_auth_when_secret_configured(self):
        self.flask_app.config[AUTH_REQUIRED_KEY] = True
        self.flask_app.config[LOGIN_SECRET_KEY] = "s3cr3t"
        self.flask_app.config["LOGIN_DISABLED"] = False

        for method, path in [
            ("post", "/api/v1/downloads/100:1/cancel"),
            ("post", "/api/v1/downloads/clear-queued"),
            ("post", "/api/v1/downloads/clear-done"),
            ("get", "/api/v1/bot"),
            ("patch", "/api/v1/bot/filter"),
            ("post", "/api/v1/bot/tasks/1/stop"),
            ("delete", "/api/v1/bot/listen/555"),
        ]:
            resp = getattr(self.client, method)(path, json={"download_filter": ""})
            self.assertEqual(resp.status_code, 401, f"{method} {path}")

    def test_require_mutation_rejects_cross_origin(self):
        for method, path in [
            ("post", "/api/v1/control"),
            ("post", "/api/v1/downloads/100:1/cancel"),
            ("post", "/api/v1/downloads/clear-queued"),
            ("post", "/api/v1/downloads/clear-done"),
            ("patch", "/api/v1/bot/filter"),
            ("post", "/api/v1/bot/tasks/1/stop"),
            ("delete", "/api/v1/bot/listen/555"),
        ]:
            resp = getattr(self.client, method)(
                path,
                json={"action": "pause", "download_filter": ""},
                headers={"Origin": "https://evil.example"},
            )
            self.assertEqual(resp.status_code, 403, f"{method} {path}")

    def test_cancelled_chat_waiting_on_semaphore_marks_stopped(self):
        import media_downloader as md
        from module.app import ChatDownloadConfig

        async def _scenario():
            sem = asyncio.Semaphore(1)
            await sem.acquire()
            cfg = ChatDownloadConfig()
            cfg.chat_id = -100777
            task = asyncio.create_task(
                md._download_single_chat(mock.Mock(), -100777, cfg, sem)
            )
            await asyncio.sleep(0.05)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertTrue(cfg.node.is_stop_transmission)
            self.assertFalse(cfg.need_check)
            sem.release()

        asyncio.run(_scenario())

    def test_bot_filter_enforces_shared_length_and_control_char_rules(self):
        too_long = "media_type == 'video' " + ("and 1 == 1 " * 250)
        res_long = self.client.patch(
            "/api/v1/bot/filter", json={"download_filter": too_long}
        )
        self.assertEqual(res_long.status_code, 400)

        res_nl = self.client.patch(
            "/api/v1/bot/filter",
            json={"download_filter": "media_type == 'video'\nand 1 == 1"},
        )
        self.assertEqual(res_nl.status_code, 400)

        res_null = self.client.patch(
            "/api/v1/bot/filter",
            json={"download_filter": "media_type == 'video'\x00"},
        )
        self.assertEqual(res_null.status_code, 400)

    def test_speed_history_is_read_only_and_sse_cache_isolates_app(self):
        import module.web.events as events_module

        # Pure read must not mutate history
        self.assertEqual(download_stat.get_speed_history(), [])
        self.assertEqual(
            download_stat._last_history_ts, 0.0
        )  # pylint: disable=protected-access

        download_stat.record_speed_sample(1234)
        self.assertEqual(len(download_stat.get_speed_history()), 1)
        self.assertEqual(download_stat.get_speed_history()[0]["bps"], 1234)

        app_a = SimpleNamespace(
            chat_download_config={
                "a": SimpleNamespace(
                    need_check=False,
                    total_task=0,
                    finish_task=0,
                    node=None,
                    scan_task=None,
                )
            }
        )
        app_b = SimpleNamespace(chat_download_config={})
        old_streams = events_module._active_streams  # pylint: disable=protected-access
        old_payload = events_module._cache_payload  # pylint: disable=protected-access
        old_app_id = events_module._cache_app_id  # pylint: disable=protected-access
        try:
            events_module._active_streams = 2  # pylint: disable=protected-access
            events_module._cache_payload = None  # pylint: disable=protected-access
            events_module._cache_app_id = None  # pylint: disable=protected-access
            p1 = events_module._snapshot_payload(
                False, now=100.0, application=app_a
            )  # pylint: disable=protected-access
            p2 = events_module._snapshot_payload(
                False, now=100.1, application=app_b
            )  # pylint: disable=protected-access
            self.assertIn('"total":1', p1)
            self.assertIn('"total":0', p2)
        finally:
            events_module._active_streams = (
                old_streams  # pylint: disable=protected-access
            )
            events_module._cache_payload = (
                old_payload  # pylint: disable=protected-access
            )
            events_module._cache_app_id = old_app_id  # pylint: disable=protected-access
