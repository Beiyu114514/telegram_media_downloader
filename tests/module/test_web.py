"""Tests for the web API and download stat snapshot service."""

import asyncio
import os
import tempfile
import threading
import time
import unittest
from unittest import mock

import yaml

import module.download_stat as download_stat
from module.app import Application
from module.download_stat import (
    TASK_STATUS_COMPLETED,
    TASK_STATUS_DOWNLOADING,
    TASK_STATUS_SKIPPED,
    DownloadState,
    get_download_result,
    mark_download_finished,
    update_download_status,
)
from module.web import get_flask_app
from module.web.auth import AUTH_REQUIRED_KEY, LOGIN_SECRET_KEY


class FakeNode:
    """Minimal TaskNode stand-in for progress callback tests."""

    def __init__(self, chat_id=100, task_id=1):
        self.chat_id = chat_id
        self.task_id = task_id
        self.is_stop_transmission = False


class FakeClient:
    """Minimal pyrogram Client stand-in."""

    def stop_transmission(self):
        """No-op"""


class WebApiTestCase(unittest.TestCase):
    """API contracts, auth, control and pagination."""

    def setUp(self):
        self.flask_app = get_flask_app()
        self.flask_app.config.update(
            TESTING=True,
            LOGIN_DISABLED=True,
            TMD_APPLICATION=object(),
        )
        self.flask_app.config[AUTH_REQUIRED_KEY] = False
        self.flask_app.config[LOGIN_SECRET_KEY] = ""
        self.client = self.flask_app.test_client()
        self._reset_stats()

    def tearDown(self):
        self.flask_app.config.update(
            LOGIN_DISABLED=True,
            TESTING=False,
        )
        self.flask_app.config[AUTH_REQUIRED_KEY] = False
        self.flask_app.config[LOGIN_SECRET_KEY] = ""
        self._reset_stats()

    def _reset_stats(self):
        with download_stat._lock:  # pylint: disable=protected-access
            download_stat._download_result.clear()  # pylint: disable=protected-access
            download_stat._completed_order.clear()  # pylint: disable=protected-access
            download_stat._total_download_speed = 0  # pylint: disable=protected-access
            download_stat._total_download_size = 0  # pylint: disable=protected-access
            download_stat._download_state = (
                DownloadState.Downloading
            )  # pylint: disable=protected-access

    def _progress(
        self,
        down_byte,
        total_size,
        message_id=1,
        file_name="/downloads/video.mp4",
        chat_id=100,
    ):
        node = FakeNode(chat_id=chat_id)
        asyncio.run(
            update_download_status(
                down_byte,
                total_size,
                message_id,
                file_name,
                time.time() - 2,
                node,
                FakeClient(),
            )
        )
        return node

    def test_meta_is_public(self):
        response = self.client.get("/api/v1/meta")
        self.assertEqual(response.status_code, 200)
        data = response.get_json()
        self.assertFalse(data["auth_required"])
        self.assertTrue(data["authenticated"])
        self.assertIn("version", data)

    def test_empty_summary(self):
        response = self.client.get("/api/v1/summary")
        self.assertEqual(response.status_code, 200)
        data = response.get_json()
        self.assertEqual(data["state"], "running")
        self.assertEqual(data["active_count"], 0)
        self.assertEqual(data["completed_count"], 0)
        self.assertEqual(data["speed_bps"], 0)

    def test_active_and_completed_lists(self):
        self._progress(50, 100, message_id=1, file_name="/downloads/a.mp4")
        self._progress(100, 100, message_id=2, file_name="/downloads/b.mp4")

        active = self.client.get("/api/v1/downloads?tab=active").get_json()
        self.assertEqual(active["total"], 1)
        task = active["items"][0]
        self.assertEqual(task["id"], "100:1")
        self.assertEqual(task["file_name"], "a.mp4")
        self.assertEqual(task["save_path"], "/downloads/a.mp4")
        self.assertEqual(task["total_bytes"], 100)
        self.assertEqual(task["downloaded_bytes"], 50)
        self.assertEqual(task["progress"], 50.0)
        self.assertEqual(task["status"], "downloading")
        self.assertIsInstance(task["speed_bps"], int)
        self.assertTrue(task["eta_seconds"] is None or task["eta_seconds"] >= 0)

        done = self.client.get("/api/v1/downloads?tab=done").get_json()
        self.assertEqual(done["total"], 1)
        completed = done["items"][0]
        self.assertEqual(completed["id"], "100:2")
        self.assertEqual(completed["status"], "completed")
        self.assertEqual(completed["progress"], 100.0)
        self.assertEqual(completed["speed_bps"], 0)

    def test_zero_size_is_not_treated_as_completed(self):
        self._progress(0, 0, message_id=3, file_name="/downloads/unknown.mp4")
        active = self.client.get("/api/v1/downloads?tab=active").get_json()
        self.assertEqual(active["total"], 1)
        self.assertEqual(active["items"][0]["status"], "downloading")

        mark_download_finished(100, 3, TASK_STATUS_COMPLETED)
        done = self.client.get("/api/v1/downloads?tab=done").get_json()
        self.assertEqual(done["total"], 1)
        self.assertEqual(done["items"][0]["status"], "completed")

    def test_failed_task_kept_in_done_list(self):
        self._progress(10, 100, message_id=4, file_name="/downloads/c.mp4")
        mark_download_finished(100, 4, "failed")
        done = self.client.get("/api/v1/downloads?tab=done").get_json()
        self.assertEqual(done["total"], 1)
        self.assertEqual(done["items"][0]["status"], "failed")
        summary = self.client.get("/api/v1/summary").get_json()
        self.assertEqual(summary["failed_count"], 1)
        self.assertEqual(summary["active_count"], 0)

    def test_search_sort_and_pagination(self):
        for message_id in range(1, 6):
            self._progress(
                message_id,
                100,
                message_id=message_id,
                file_name=f"/downloads/file-{message_id}.mp4",
            )

        result = self.client.get(
            "/api/v1/downloads?tab=active&q=file-3&sort=file_name&order=asc"
        ).get_json()
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["items"][0]["message_id"], 3)

        page1 = self.client.get(
            "/api/v1/downloads?tab=active&page=1&page_size=2&sort=message_id"
        ).get_json()
        self.assertEqual(page1["total"], 5)
        self.assertEqual(page1["total_pages"], 3)
        self.assertEqual(len(page1["items"]), 2)
        page3 = self.client.get(
            "/api/v1/downloads?tab=active&page=3&page_size=2&sort=message_id"
        ).get_json()
        self.assertEqual(len(page3["items"]), 1)

    def test_downloads_rejects_invalid_parameters(self):
        self.assertEqual(self.client.get("/api/v1/downloads?tab=nope").status_code, 400)
        self.assertEqual(
            self.client.get("/api/v1/downloads?sort=secret").status_code, 400
        )
        self.assertEqual(
            self.client.get("/api/v1/downloads?order=sideways").status_code, 400
        )

    def test_control_pause_and_resume(self):
        response = self.client.post("/api/v1/control", json={"action": "pause"})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.get_json()["state"], "paused")
        self.assertIs(download_stat.get_download_state(), DownloadState.StopDownload)

        # Idempotent pause
        response = self.client.post("/api/v1/control", json={"action": "pause"})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.get_json()["state"], "paused")

        response = self.client.post("/api/v1/control", json={"action": "resume"})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.get_json()["state"], "running")
        self.assertIs(download_stat.get_download_state(), DownloadState.Downloading)

        response = self.client.post("/api/v1/control", json={"action": "fly"})
        self.assertEqual(response.status_code, 400)

    def test_paused_task_reports_paused_status_and_zero_speed(self):
        self._progress(50, 100, message_id=6, file_name="/downloads/d.mp4")
        self.client.post("/api/v1/control", json={"action": "pause"})
        paused = self.client.get("/api/v1/downloads?tab=paused").get_json()
        task = paused["items"][0]
        self.assertEqual(task["status"], "paused")
        self.assertEqual(task["speed_bps"], 0)
        summary = self.client.get("/api/v1/summary").get_json()
        self.assertEqual(summary["active_count"], 0)
        self.assertEqual(summary["paused_count"], 1)
        self.assertEqual(summary["speed_bps"], 0)

    def test_active_and_paused_counts_do_not_overlap_and_retry_failed_is_async(self):
        from module import task_store

        self._progress(50, 100, message_id=10, file_name="/downloads/run.mp4")
        self._progress(30, 100, message_id=11, file_name="/downloads/pause.mp4")
        download_stat.mark_download_paused(
            100, 11, paused_by="task", down_byte=30, total_size=100
        )
        task_store.mark_finished(100, 12, task_store.TASK_STATUS_FAILED, error="boom")

        summary = self.client.get("/api/v1/summary").get_json()
        self.assertEqual(summary["active_count"], 1)
        self.assertEqual(summary["paused_count"], 1)
        self.assertEqual(summary["failed_count"], 1)
        self.assertEqual(summary["active_total_bytes"], 200)

        retry_resp = self.client.post("/api/v1/downloads/retry-failed", json={})
        self.assertEqual(retry_resp.status_code, 202)
        payload = retry_resp.get_json()
        self.assertIn("job_id", payload)
        status_resp = self.client.get(
            f"/api/v1/downloads/retry-failed/{payload['job_id']}"
        )
        self.assertEqual(status_resp.status_code, 200)
        self.assertEqual(status_resp.get_json()["job_id"], payload["job_id"])

        with mock.patch(
            "module.web.service.resume_download_task",
            side_effect=RuntimeError("no loop"),
        ):
            err_resp = self.client.post("/api/v1/downloads/100:11/resume", json={})
            self.assertEqual(err_resp.status_code, 503)
            self.assertEqual(err_resp.get_json()["error"], "not_ready")

        with mock.patch(
            "module.web.service.retry_download_task", side_effect=TimeoutError("slow")
        ):
            err_resp2 = self.client.post("/api/v1/downloads/100:12/retry", json={})
            self.assertEqual(err_resp2.status_code, 504)
            self.assertEqual(err_resp2.get_json()["error"], "timeout")

    def test_batch_download_action_validation_and_mutations(self):
        from module import task_store

        self.assertEqual(
            self.client.post("/api/v1/downloads/batch", json={}).status_code, 400
        )
        self.assertEqual(
            self.client.post(
                "/api/v1/downloads/batch",
                json={"action": "fly", "task_keys": ["100:1"]},
            ).status_code,
            400,
        )
        self.assertEqual(
            self.client.post(
                "/api/v1/downloads/batch",
                json={"action": "pause", "task_keys": []},
            ).status_code,
            400,
        )
        self.assertEqual(
            self.client.post(
                "/api/v1/downloads/batch",
                json={"action": "pause", "task_keys": "100:1"},
            ).status_code,
            400,
        )

        self._progress(30, 100, message_id=21, file_name="/downloads/pause.mp4")
        paused = self.client.post(
            "/api/v1/downloads/batch",
            json={"action": "pause", "task_keys": ["100:21"]},
        )
        self.assertEqual(paused.status_code, 200)
        payload = paused.get_json()
        self.assertEqual(payload["succeeded"], 1)
        self.assertEqual(payload["failed"], 0)
        self.assertEqual(
            payload["results"][0], {"key": "100:21", "ok": True, "reason": "ok"}
        )
        self.assertEqual(payload["summary"]["paused_count"], 1)

        cancelled = self.client.post(
            "/api/v1/downloads/batch",
            json={"action": "cancel", "task_keys": ["100:21"]},
        )
        self.assertEqual(cancelled.status_code, 200)
        self.assertEqual(cancelled.get_json()["succeeded"], 1)

        task_store.mark_finished(100, 22, task_store.TASK_STATUS_FAILED, error="boom")
        deleted = self.client.post(
            "/api/v1/downloads/batch",
            json={"action": "delete", "task_keys": ["100:22", "100:999"]},
        )
        self.assertEqual(deleted.status_code, 200)
        delete_payload = deleted.get_json()
        self.assertEqual(delete_payload["succeeded"], 1)
        self.assertEqual(delete_payload["failed"], 1)
        self.assertEqual(delete_payload["summary"]["failed_count"], 0)

        with mock.patch(
            "module.web.service.task_hub.resume_task",
            new=mock.AsyncMock(return_value=(True, "ok")),
        ):
            resume = self.client.post(
                "/api/v1/downloads/batch",
                json={"action": "resume", "task_keys": ["100:21"]},
            )
        self.assertEqual(resume.status_code, 202)
        resume_payload = resume.get_json()
        self.assertEqual(resume_payload["status"], "done")
        self.assertTrue(resume_payload["job_id"])
        self.assertEqual(resume_payload["succeeded"], 1)
        self.assertEqual(resume_payload["results"][0]["reason"], "ok")

    def test_batch_download_action_with_filter_scope(self):
        from module import task_store

        self.assertEqual(
            self.client.post(
                "/api/v1/downloads/batch",
                json={"action": "pause", "filter": "active"},
            ).status_code,
            400,
        )
        self.assertEqual(
            self.client.post(
                "/api/v1/downloads/batch",
                json={"action": "pause", "filter": {"tab": "nope"}},
            ).status_code,
            400,
        )
        self.assertEqual(
            self.client.post(
                "/api/v1/downloads/batch",
                json={"action": "pause", "filter": {"tab": "done", "status": "nope"}},
            ).status_code,
            400,
        )
        self.assertEqual(
            self.client.post(
                "/api/v1/downloads/batch",
                json={"action": "pause", "filter": {"q": "x"}},
            ).status_code,
            400,
        )

        for idx in range(1, 5):
            self._progress(
                idx * 10,
                100,
                message_id=60 + idx,
                file_name=f"/downloads/filter-{idx}.mp4",
            )
        paused = self.client.post(
            "/api/v1/downloads/batch",
            json={
                "action": "pause",
                "filter": {"tab": "active", "q": "filter-2"},
            },
        )
        self.assertEqual(paused.status_code, 200)
        payload = paused.get_json()
        self.assertEqual(payload["matched"], 1)
        self.assertEqual(payload["succeeded"], 1)
        self.assertEqual(payload["summary"]["paused_count"], 1)
        self.assertEqual(payload["summary"]["active_count"], 3)

        excluded = self.client.post(
            "/api/v1/downloads/batch",
            json={
                "action": "pause",
                "filter": {
                    "tab": "active",
                    "q": "filter-",
                    "excluded_task_keys": ["100:61", "100:62"],
                },
            },
        )
        self.assertEqual(excluded.status_code, 200)
        excluded_payload = excluded.get_json()
        self.assertEqual(excluded_payload["matched"], 2)
        self.assertEqual(excluded_payload["succeeded"], 2)

        for idx in range(1, 4):
            task_store.mark_finished(
                100, 70 + idx, task_store.TASK_STATUS_FAILED, error="boom"
            )
        empty = self.client.post(
            "/api/v1/downloads/batch",
            json={
                "action": "delete",
                "filter": {"tab": "failed", "q": "no-such-file"},
            },
        )
        self.assertEqual(empty.status_code, 200)
        self.assertEqual(empty.get_json()["matched"], 0)

        deleted = self.client.post(
            "/api/v1/downloads/batch",
            json={"action": "delete", "filter": {"tab": "failed"}},
        )
        self.assertEqual(deleted.status_code, 200)
        delete_payload = deleted.get_json()
        self.assertEqual(delete_payload["matched"], 3)
        self.assertEqual(delete_payload["succeeded"], 3)
        self.assertEqual(delete_payload["summary"]["failed_count"], 0)

    def test_batch_delete_rejects_active_download(self):
        self._progress(30, 100, message_id=23, file_name="/downloads/run.mp4")
        resp = self.client.post(
            "/api/v1/downloads/batch",
            json={"action": "delete", "task_keys": ["100:23"]},
        )
        self.assertEqual(resp.status_code, 200)
        payload = resp.get_json()
        self.assertEqual(payload["succeeded"], 0)
        self.assertEqual(payload["results"][0]["reason"], "not_deletable")

    def test_login_flow(self):
        self.flask_app.config.update(
            LOGIN_DISABLED=False,
        )
        self.flask_app.config[AUTH_REQUIRED_KEY] = True
        self.flask_app.config[LOGIN_SECRET_KEY] = "s3cret"
        client = self.flask_app.test_client()

        meta = client.get("/api/v1/meta").get_json()
        self.assertTrue(meta["auth_required"])
        self.assertFalse(meta["authenticated"])

        self.assertEqual(client.get("/api/v1/summary").status_code, 401)
        self.assertEqual(
            client.post("/api/v1/auth/login", json={"password": "wrong"}).status_code,
            401,
        )
        self.assertEqual(client.post("/api/v1/auth/login", json={}).status_code, 400)

        response = client.post("/api/v1/auth/login", json={"password": "s3cret"})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(client.get("/api/v1/summary").status_code, 200)
        self.assertTrue(client.get("/api/v1/meta").get_json()["authenticated"])

        client.post("/api/v1/auth/logout")
        self.assertEqual(client.get("/api/v1/summary").status_code, 401)

    def test_index_serves_built_spa(self):
        response = self.client.get("/")
        self.assertEqual(response.status_code, 200)
        self.assertIn('id="app"', response.get_data(as_text=True))

    def test_sse_stream_emits_snapshot(self):
        self._progress(20, 100, message_id=9, file_name="/downloads/live.mp4")
        response = self.client.get("/api/v1/events", buffered=False)
        self.assertEqual(response.mimetype, "text/event-stream")
        iterator = response.response
        try:
            first_chunk = next(iterator)
        finally:
            iterator.close()
            response.close()
        text = (
            first_chunk.decode("utf-8")
            if isinstance(first_chunk, bytes)
            else first_chunk
        )
        self.assertIn("event: snapshot", text)
        self.assertIn("live.mp4", text)

    def test_snapshot_contains_active_tasks_only(self):
        self._progress(20, 100, message_id=7, file_name="/downloads/e.mp4")
        self._progress(100, 100, message_id=8, file_name="/downloads/f.mp4")
        from module.web import service  # pylint: disable=import-outside-toplevel

        snapshot = service.build_live_snapshot()
        self.assertEqual(snapshot["summary"]["active_count"], 1)
        self.assertEqual(len(snapshot["tasks"]), 1)
        self.assertEqual(snapshot["tasks"][0]["message_id"], 7)


class DownloadStatTestCase(unittest.TestCase):
    """Status transitions and bounded completed history."""

    def setUp(self):
        with download_stat._lock:  # pylint: disable=protected-access
            download_stat._download_result.clear()  # pylint: disable=protected-access
            download_stat._completed_order.clear()  # pylint: disable=protected-access
            download_stat._download_state = (
                DownloadState.Downloading
            )  # pylint: disable=protected-access

    def tearDown(self):
        self.setUp()

    def test_completed_history_is_bounded(self):
        with mock.patch.object(download_stat, "MAX_COMPLETED_TASKS", 3):
            for message_id in range(1, 6):
                asyncio.run(
                    update_download_status(
                        100,
                        100,
                        message_id,
                        f"/downloads/{message_id}.mp4",
                        time.time() - 1,
                        FakeNode(chat_id=200),
                        FakeClient(),
                    )
                )
        result = get_download_result()
        self.assertEqual(sorted(result[200].keys()), [3, 4, 5])

    def test_explicit_completion_for_unknown_size(self):
        asyncio.run(
            update_download_status(
                0,
                0,
                9,
                "/downloads/g.mp4",
                time.time() - 1,
                FakeNode(chat_id=300),
                FakeClient(),
            )
        )
        self.assertEqual(
            get_download_result()[300][9]["status"], TASK_STATUS_DOWNLOADING
        )
        mark_download_finished(300, 9, TASK_STATUS_COMPLETED)
        self.assertEqual(get_download_result()[300][9]["status"], TASK_STATUS_COMPLETED)
        self.assertEqual(get_download_result()[300][9]["download_speed"], 0)

    def test_thread_safe_snapshot_returns_copies(self):
        asyncio.run(
            update_download_status(
                10,
                100,
                1,
                "/downloads/h.mp4",
                time.time() - 1,
                FakeNode(chat_id=400),
                FakeClient(),
            )
        )
        snapshot = get_download_result()
        snapshot[400][1]["down_byte"] = 999
        self.assertEqual(get_download_result()[400][1]["down_byte"], 10)

    def test_concurrent_updates_do_not_crash(self):
        errors = []

        def worker(offset):
            try:
                for message_id in range(offset, offset + 10):
                    asyncio.run(
                        update_download_status(
                            message_id,
                            100,
                            message_id,
                            f"/downloads/{message_id}.mp4",
                            time.time() - 1,
                            FakeNode(chat_id=500),
                            FakeClient(),
                        )
                    )
            except Exception as exc:  # pylint: disable=broad-except
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i * 10,)) for i in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])
        self.assertEqual(len(get_download_result()[500]), 40)


class ConfigApiTestCase(unittest.TestCase):
    """Configuration panel API: whitelist, masking, validation, persistence."""

    def setUp(self):
        self.flask_app = get_flask_app()
        self.tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.config_path = os.path.join(self.tmp.name, "config.yaml")
        self.data_path = os.path.join(self.tmp.name, "data.yaml")
        self.application = Application(self.config_path, self.data_path)
        self.application.config = {
            "api_id": "123456",
            "api_hash": "super-secret-hash",
            "bot_token": "bot-secret-token",
            "media_types": ["video"],
            "file_formats": {
                "audio": ["all"],
                "document": ["all"],
                "video": ["all"],
            },
            "chat": [],
            "save_path": "/downloads",
        }
        self.application.api_id = "123456"
        self.application.api_hash = "super-secret-hash"
        self.application.bot_token = "bot-secret-token"
        self.application.save_path = "/downloads"
        self.application.media_types = ["video"]
        self.application.file_path_prefix = ["chat_title", "media_datetime"]
        self.application.file_name_prefix = ["message_id", "file_name"]
        self.application.file_name_prefix_split = " - "
        self.application.hide_file_name = False
        self.application.enable_download_txt = False
        self.application.drop_no_audio_video = False
        self.application.date_format = "%Y_%m"
        self.application.max_download_task = 5
        self.application.max_concurrent_chats = 0
        self.application.filter_advertisement_list = []
        self.application.replace_advertisement_list = []
        self.application.web_login_secret = "web-secret"
        self.application.web_host = "0.0.0.0"
        self.application.web_port = 5000

        self.flask_app.config.update(
            TESTING=True,
            LOGIN_DISABLED=True,
            TMD_APPLICATION=self.application,
        )
        self.flask_app.config[AUTH_REQUIRED_KEY] = False
        self.flask_app.config[LOGIN_SECRET_KEY] = ""
        self.client = self.flask_app.test_client()

    def tearDown(self):
        self.application.executor.shutdown(wait=False)
        self.tmp.cleanup()
        self.flask_app.config.update(LOGIN_DISABLED=True, TESTING=False)
        self.flask_app.config[AUTH_REQUIRED_KEY] = False
        self.flask_app.config[LOGIN_SECRET_KEY] = ""

    def test_get_config_masks_secrets(self):
        response = self.client.get("/api/v1/config")
        self.assertEqual(response.status_code, 200)
        data = response.get_json()

        self.assertEqual(data["values"]["save_path"], "/downloads")
        self.assertEqual(data["values"]["media_types"], ["video"])
        self.assertEqual(data["values"]["file_name_prefix_split"], " - ")
        self.assertIn("video_note", data["options"]["media_types"])
        self.assertIn("media_type", data["options"]["file_path_prefix"])
        self.assertEqual(data["runtime"]["web_port"], 5000)

        self.assertTrue(data["secrets"]["api_hash"]["configured"])
        self.assertEqual(data["secrets"]["api_hash"]["masked"], "••••••••")
        raw = response.get_data(as_text=True)
        for secret in (
            "super-secret-hash",
            "bot-secret-token",
            "web-secret",
            "123456",
        ):
            self.assertNotIn(secret, raw)

    def test_patch_config_updates_and_persists(self):
        response = self.client.patch(
            "/api/v1/config",
            json={
                "values": {
                    "save_path": "/data/media",
                    "media_types": ["video", "photo"],
                    "file_path_prefix": ["chat_title"],
                    "file_name_prefix_split": " - ",
                    "hide_file_name": True,
                    "max_download_task": 8,
                    "filter_advertisement_list": ["buy now", "  ", " promo "],
                    "date_format": "%Y-%m",
                }
            },
        )
        self.assertEqual(response.status_code, 200)
        data = response.get_json()
        self.assertTrue(data["restart_required"])
        self.assertEqual(data["values"]["save_path"], "/data/media")
        self.assertEqual(data["values"]["media_types"], ["video", "photo"])
        self.assertEqual(data["values"]["file_path_prefix"], ["chat_title"])
        self.assertEqual(data["values"]["file_name_prefix_split"], " - ")
        self.assertTrue(data["values"]["hide_file_name"])
        self.assertEqual(data["values"]["max_download_task"], 8)
        self.assertEqual(
            data["values"]["filter_advertisement_list"], ["buy now", "promo"]
        )
        self.assertEqual(data["values"]["date_format"], "%Y-%m")

        self.assertEqual(self.application.save_path, "/data/media")
        self.assertEqual(
            self.application.temp_save_path,
            os.path.join("/data/media", "temp"),
        )
        self.assertTrue(self.application.hide_file_name)
        self.assertEqual(self.application.max_download_task, 8)

        with open(self.config_path, encoding="utf-8") as config_file:
            persisted = yaml.safe_load(config_file)
        self.assertEqual(persisted["save_path"], "/data/media")
        self.assertEqual(persisted["media_types"], ["video", "photo"])
        self.assertEqual(persisted["file_name_prefix_split"], " - ")
        self.assertTrue(persisted["hide_file_name"])
        self.assertEqual(persisted["max_download_task"], 8)
        self.assertEqual(persisted["filter_advertisement_list"], ["buy now", "promo"])
        # Unrelated secrets stay in the persisted config.
        self.assertEqual(persisted["api_hash"], "super-secret-hash")

    def test_skipped_task_kept_in_done_list_and_counted(self):
        mark_download_finished(100, 5, TASK_STATUS_SKIPPED)
        done = self.client.get("/api/v1/downloads?tab=done").get_json()
        self.assertEqual(done["total"], 1)
        self.assertEqual(done["items"][0]["status"], "skipped")
        summary = self.client.get("/api/v1/summary").get_json()
        self.assertEqual(summary["skipped_count"], 1)
        self.assertEqual(summary["completed_count"], 0)
        self.assertEqual(summary["failed_count"], 0)

    def test_patch_non_restart_field_does_not_require_restart(self):
        response = self.client.patch(
            "/api/v1/config", json={"values": {"enable_download_txt": True}}
        )
        self.assertEqual(response.status_code, 200)
        self.assertFalse(response.get_json()["restart_required"])
        self.assertTrue(self.application.enable_download_txt)

    def test_patch_save_path_preserves_explicit_temp_save_path(self):
        self.application.config["temp_save_path"] = "/custom/temp"
        self.application.temp_save_path = "/custom/temp"
        response = self.client.patch(
            "/api/v1/config", json={"values": {"save_path": "/new/media"}}
        )
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.application.temp_save_path, "/custom/temp")

    def test_patch_rejects_unknown_and_readonly_fields(self):
        response = self.client.patch(
            "/api/v1/config", json={"values": {"api_hash": "hacked"}}
        )
        self.assertEqual(response.status_code, 400)
        self.assertIn("api_hash", response.get_json()["fields"])
        self.assertEqual(self.application.api_hash, "super-secret-hash")

        response = self.client.patch("/api/v1/config", json={"save_path": "/x"})
        self.assertEqual(response.status_code, 400)

    def test_patch_validation_is_atomic(self):
        response = self.client.patch(
            "/api/v1/config",
            json={
                "values": {
                    "hide_file_name": True,
                    "media_types": [],
                    "max_download_task": 0,
                    "max_concurrent_chats": "many",
                    "file_name_prefix": ["unknown"],
                    "date_format": "%Y/%m",
                }
            },
        )
        self.assertEqual(response.status_code, 400)
        fields = response.get_json()["fields"]
        for field in (
            "media_types",
            "max_download_task",
            "max_concurrent_chats",
            "file_name_prefix",
            "date_format",
        ):
            self.assertIn(field, fields)
        self.assertFalse(self.application.hide_file_name)
        self.assertFalse(os.path.exists(self.config_path))

    def test_patch_rejects_wrong_types(self):
        response = self.client.patch(
            "/api/v1/config",
            json={
                "values": {
                    "hide_file_name": "yes",
                    "save_path": "   ",
                    "file_name_prefix_split": 1,
                    "filter_advertisement_list": "a,b",
                }
            },
        )
        self.assertEqual(response.status_code, 400)
        fields = response.get_json()["fields"]
        for field in (
            "hide_file_name",
            "save_path",
            "file_name_prefix_split",
            "filter_advertisement_list",
        ):
            self.assertIn(field, fields)

    def test_config_requires_login_when_enabled(self):
        self.flask_app.config.update(LOGIN_DISABLED=False)
        self.flask_app.config[AUTH_REQUIRED_KEY] = True
        self.flask_app.config[LOGIN_SECRET_KEY] = "s3cret"
        client = self.flask_app.test_client()
        self.assertEqual(client.get("/api/v1/config").status_code, 401)
        self.assertEqual(
            client.patch("/api/v1/config", json={"values": {}}).status_code, 401
        )


if __name__ == "__main__":
    unittest.main()
