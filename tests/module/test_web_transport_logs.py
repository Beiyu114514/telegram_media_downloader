"""Tests for web 429 transport endpoints, config persistence, and log stream SSE."""

from __future__ import annotations

import json
import unittest
from types import SimpleNamespace
from unittest import mock

from module import fast_download, flood_wait, log_stream
from module.web import config as web_config
from module.web import get_flask_app
from module.web.auth import AUTH_REQUIRED_KEY, LOGIN_SECRET_KEY, WEB_HOST_KEY


class WebTransportAndLogsTestCase(unittest.TestCase):
    def setUp(self):
        log_stream.reset_for_tests()
        fast_download.clear_transport_cooldowns(reset_events=True)
        self._orig_cfg = fast_download.get_transport_config()
        self.app_state = SimpleNamespace(
            is_running=False,
            hide_file_name=False,
            save_path="/downloads",
            media_types=["video"],
            file_path_prefix=["chat_title"],
            file_name_prefix=["message_id"],
            file_name_prefix_split=" - ",
            enable_download_txt=False,
            date_format="%Y_%m",
            max_download_task=5,
            max_concurrent_chats=0,
            max_concurrent_transmissions=25,
            download_speed_limit=0,
            dc_pool_size_cap=8,
            pipeline_depth=4,
            transport_flood_base_delay=2,
            transport_flood_max_delay=60,
            filter_advertisement_list=[],
            replace_advertisement_list=[],
            ad_filter={},
            default_media_filter={},
            dedup_enabled=True,
            re_download_if_deleted=False,
            api_id="1",
            api_hash="h",
            bot_token="",
            web_login_secret="",
            web_host="127.0.0.1",
            web_port=5000,
            language=SimpleNamespace(name="EN"),
            cloud_drive_config=SimpleNamespace(enable_upload_file=False),
            config={},
            telegram_client=None,
            update_config=mock.Mock(),
        )
        self.flask_app = get_flask_app()
        self.flask_app.config["TESTING"] = True
        self.flask_app.config["TMD_APPLICATION"] = self.app_state
        self.flask_app.config[AUTH_REQUIRED_KEY] = False
        self.flask_app.config[LOGIN_SECRET_KEY] = ""
        self.flask_app.config[WEB_HOST_KEY] = "127.0.0.1"
        self.flask_app.config["LOGIN_DISABLED"] = True
        self.client = self.flask_app.test_client()

    def tearDown(self):
        fast_download.set_transport_config(**self._orig_cfg)
        fast_download.clear_transport_cooldowns(reset_events=True)
        log_stream.reset_for_tests()

    def test_transport_status_and_clear_cooldown(self):
        fast_download._record_transport_flood_event(  # pylint: disable=protected-access
            dc_id=2, attempt=1, delay_s=2.4, source="media"
        )
        flood_wait.record_flood_wait(15.0)

        resp = self.client.get("/api/v1/transport/status")
        self.assertEqual(resp.status_code, 200)
        data = resp.get_json()
        self.assertEqual(data["transport_flood"]["total_events"], 1)
        self.assertEqual(data["transport_flood"]["recent_events"][0]["dc_id"], 2)
        self.assertTrue(data["rpc_flood_wait"]["active"])

        clear_resp = self.client.post(
            "/api/v1/transport/clear-cooldown",
            json={"reset_events": True},
        )
        self.assertEqual(clear_resp.status_code, 200)
        cleared = clear_resp.get_json()
        self.assertFalse(cleared["rpc_flood_wait"]["active"])
        self.assertEqual(cleared["transport_flood"]["total_events"], 0)

    def test_transport_config_validation_hot_reload_and_rollback(self):
        with self.assertRaises(web_config.ConfigValidationError) as ctx:
            web_config.update_config(
                self.app_state,
                {
                    "transport_flood_base_delay": 30,
                    "transport_flood_max_delay": 10,
                },
            )
        self.assertIn("transport_flood_max_delay", ctx.exception.fields)

        updated = web_config.update_config(
            self.app_state,
            {
                "dc_pool_size_cap": 3,
                "pipeline_depth": 2,
                "transport_flood_base_delay": 5,
                "transport_flood_max_delay": 120,
            },
        )
        self.assertFalse(updated["restart_required"])
        self.assertEqual(updated["values"]["dc_pool_size_cap"], 3)
        self.assertEqual(fast_download.get_transport_config()["dc_pool_size_cap"], 3)
        self.assertEqual(fast_download.effective_dc_pool_size(25), 3)
        self.assertEqual(fast_download.get_transport_config()["pipeline_depth"], 2)

        # Failed persist rolls back live fast_download settings.
        self.app_state.update_config = mock.Mock(side_effect=OSError("disk full"))
        with self.assertRaises(OSError):
            web_config.update_config(self.app_state, {"dc_pool_size_cap": 6})
        self.assertEqual(self.app_state.dc_pool_size_cap, 3)
        self.assertEqual(fast_download.get_transport_config()["dc_pool_size_cap"], 3)

    def test_download_budget_and_pacing_config_live_reload(self):
        with self.assertRaises(web_config.ConfigValidationError) as ctx:
            web_config.update_config(
                self.app_state,
                {
                    "download_byte_budget_mb": 999,
                    "download_pacing_ms": 999,
                },
            )
        self.assertIn("download_byte_budget_mb", ctx.exception.fields)
        self.assertIn("download_pacing_ms", ctx.exception.fields)

        updated = web_config.update_config(
            self.app_state,
            {
                "download_byte_budget_mb": 16,
                "download_small_bucket": False,
                "download_pacing_ms": 50,
            },
        )
        self.assertEqual(updated["values"]["download_byte_budget_mb"], 16)
        self.assertFalse(updated["values"]["download_small_bucket"])
        self.assertEqual(updated["values"]["download_pacing_ms"], 50)
        cfg = fast_download.get_transport_config()
        self.assertEqual(cfg["download_byte_budget_mb"], 16)
        self.assertFalse(cfg["download_small_bucket"])
        self.assertEqual(cfg["download_pacing_ms"], 50)
        status = fast_download.get_transport_status()
        self.assertTrue(status["download_budget"]["enabled"])
        self.assertTrue(status["pacing"]["enabled"])

    def test_logs_api_clear_and_sse_stream(self):
        log_stream.append_entry("INFO", "app", "boot ok")
        log_stream.append_entry("WARNING", "pyrogram.session.session", "429 flood")

        bad_level = self.client.get("/api/v1/logs?level=BOGUS")
        self.assertEqual(bad_level.status_code, 400)

        resp = self.client.get("/api/v1/logs?level=WARNING&q=429")
        self.assertEqual(resp.status_code, 200)
        payload = resp.get_json()
        self.assertEqual(len(payload["items"]), 1)
        self.assertIn("429 flood", payload["items"][0]["message"])

        sse_resp = self.client.get("/api/v1/logs/stream?level=WARNING")
        self.assertEqual(sse_resp.status_code, 200)
        self.assertEqual(sse_resp.mimetype, "text/event-stream")
        body = sse_resp.get_data(as_text=True)
        self.assertIn("event: logs", body)
        data_line = next(
            line[len("data: ") :]
            for line in body.splitlines()
            if line.startswith("data: ")
        )
        parsed = json.loads(data_line)
        self.assertEqual(len(parsed["items"]), 1)
        self.assertEqual(parsed["items"][0]["level"], "WARNING")

        clear_resp = self.client.post("/api/v1/logs/clear", json={})
        self.assertEqual(clear_resp.status_code, 200)
        self.assertEqual(clear_resp.get_json()["cleared"], 2)
        self.assertEqual(self.client.get("/api/v1/logs").get_json()["items"], [])
