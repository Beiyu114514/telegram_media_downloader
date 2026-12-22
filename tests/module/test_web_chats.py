"""Tests for web chat configuration service, Application CRUD, API and runtime hooks."""

import asyncio
import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

from ruamel import yaml

import media_downloader
from module.app import Application, ChatDownloadConfig, TaskNode
from module.web import chats as chats_service
from module.web import get_flask_app
from module.web.auth import AUTH_REQUIRED_KEY, LOGIN_SECRET_KEY, WEB_HOST_KEY


class ChatValidationTestCase(unittest.TestCase):
    def test_normalize_chat_id_variants(self):
        cases = [
            (-1001234567890, -1001234567890),
            ("-1001234567890", -1001234567890),
            ("12345", 12345),
            ("@My_Channel", "My_Channel"),
            ("my_channel", "my_channel"),
            ("ME", "me"),
            ("https://t.me/some_channel", "some_channel"),
            ("https://t.me/some_channel/42", "some_channel"),
            ("https://t.me/c/1234567890/99", -1001234567890),
            ("https://t.me/c/1234567890/5/99", -1001234567890),
            ("t.me/bare_link", "bare_link"),
        ]
        for raw, expected in cases:
            errors = {}
            self.assertEqual(
                chats_service.normalize_chat_id(raw, "chat_id", errors),
                expected,
                msg=f"failed for {raw!r}",
            )
            self.assertEqual(errors, {})

    def test_normalize_chat_id_rejections(self):
        invalid = [
            None,
            True,
            0,
            "0",
            "",
            "   ",
            "https://t.me/+AbCdEfGh",
            "https://t.me/joinchat/AbCdEfGh",
            "https://example.com/foo",
            "bad\nname",
            "bad\x00name",
            "a" * 300,
            "invalid spaces",
        ]
        for raw in invalid:
            errors = {}
            self.assertIsNone(
                chats_service.normalize_chat_id(raw, "chat_id", errors),
                msg=f"expected rejection for {raw!r}",
            )
            self.assertIn("chat_id", errors, msg=f"missing error for {raw!r}")

    def test_validate_download_filter_and_topic_title(self):
        errors = {}
        normalized = chats_service._validate_download_filter(
            "message_date >= 2024/01/01 and topic_id == 5 and media_type == 'video'",
            errors,
        )
        self.assertEqual(errors, {})
        self.assertIn("2024-01-01 00:00:00", normalized)

        errors = {}
        self.assertIsNone(
            chats_service._validate_download_filter("topic_id == 'not_int'", errors)
        )
        self.assertIn("download_filter", errors)

        errors = {}
        self.assertIsNone(
            chats_service._validate_download_filter("message_id == 1 @", errors)
        )
        self.assertIn("download_filter", errors)

        for bad_topic in ("a/b", "a\\b", ".", "..", "a\nb"):
            errors = {}
            chats_service._validate_topic_title(bad_topic, errors)
            self.assertIn("topic_title", errors)

        errors = {}
        self.assertIsNone(chats_service._validate_topic_title("   ", errors))
        self.assertEqual(errors, {})
        self.assertEqual(chats_service._validate_topic_title("课程", errors), "课程")


class ApplicationChatCrudTestCase(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.config_path = os.path.join(self.tmpdir.name, "config.yaml")
        self.data_path = os.path.join(self.tmpdir.name, "data.yaml")
        with open(self.config_path, "w", encoding="utf-8") as f:
            f.write(
                "# top comment\n"
                "api_id: 1\n"
                "api_hash: hash\n"
                "media_types:\n"
                "- video\n"
                "file_formats:\n"
                "  video:\n"
                "  - all\n"
                "chat:\n"
                "- chat_id: -100111\n"
                "  last_read_message_id: 50\n"
                "  download_filter: topic_id == 1\n"
                "  custom_flag: true\n"
                "- chat_id: -100111\n"
                "  last_read_message_id: 20\n"
                "  download_filter: topic_id == 2\n"
            )
        with open(self.data_path, "w", encoding="utf-8") as f:
            f.write(
                "chat:\n"
                "- chat_id: -100111\n"
                "  ids_to_retry:\n"
                "  - 11\n"
                "- chat_id: -100111#1\n"
                "  ids_to_retry:\n"
                "  - 22\n"
            )
        self.app = Application(self.config_path, self.data_path)
        self.app.load_config()

    def tearDown(self):
        self.tmpdir.cleanup()

    def test_add_update_remove_and_reindex_preserves_comments_and_unknown_keys(self):
        # Attach live node to second duplicate to confirm key re-indexing updates it.
        second_cfg = self.app.chat_download_config["-100111#1"]
        second_cfg.node = TaskNode(chat_id=-100111, config_key="-100111#1")

        # Update unknown-key-bearing first entry: lowering last_read_message_id must stick.
        first_cfg = self.app.chat_download_config[-100111]
        first_cfg.finish_task = 5
        first_cfg.total_task = 5
        first_cfg.need_check = True
        new_key, updated_cfg, prev = self.app.update_chat_config(
            "-100111",
            {
                "last_read_message_id": 0,
                "topic_title": "TopicOne",
                "upload_telegram_chat_id": -100999,
            },
        )
        self.assertEqual(new_key, -100111)
        self.assertIsNone(prev)
        self.assertEqual(updated_cfg.last_read_message_id, 0)
        self.assertEqual(updated_cfg.finish_task, 0)
        self.assertEqual(self.app.config["chat"][0]["last_read_message_id"], 0)
        self.assertTrue(self.app.config["chat"][0]["custom_flag"])

        # Add a third chat.
        added_key, _ = self.app.add_chat_config(
            {
                "chat_id": "new_channel",
                "last_read_message_id": 0,
                "download_filter": "",
                "topic_title": None,
                "upload_telegram_chat_id": None,
            }
        )
        self.assertEqual(added_key, "new_channel")
        self.assertEqual(len(self.app.config["chat"]), 3)

        # Delete first duplicate; second duplicate must shift -100111#1 -> -100111.
        removed = self.app.remove_chat_config(-100111)
        self.assertIs(removed, first_cfg)
        self.assertIn(-100111, self.app.chat_download_config)
        self.assertNotIn("-100111#1", self.app.chat_download_config)
        surviving = self.app.chat_download_config[-100111]
        self.assertIs(surviving, second_cfg)
        self.assertEqual(surviving.ids_to_retry, [22])
        self.assertEqual(surviving.node.config_key, -100111)

        with open(self.config_path, encoding="utf-8") as f:
            raw = f.read()
        self.assertIn("# top comment", raw)
        parsed = yaml.YAML().load(raw)
        self.assertEqual(len(parsed["chat"]), 2)
        self.assertEqual(parsed["chat"][0]["download_filter"], "topic_id == 2")

        with open(self.data_path, encoding="utf-8") as f:
            parsed_data = yaml.YAML().load(f.read())
        self.assertEqual(
            parsed_data["chat"],
            [
                {"chat_id": -100111, "ids_to_retry": [22]},
                {"chat_id": "new_channel", "ids_to_retry": []},
            ],
        )

    def test_update_chat_id_resets_retry_and_returns_previous_runtime(self):
        cfg = self.app.chat_download_config[-100111]
        old_node = TaskNode(chat_id=-100111, config_key=-100111)
        cfg.node = old_node
        cfg.ids_to_retry = [11]
        cfg.ids_to_retry_dict = {11: True}
        new_key, updated_cfg, prev = self.app.update_chat_config(
            -100111, {"chat_id": "renamed_chan"}
        )
        self.assertEqual(new_key, "renamed_chan")
        self.assertIs(prev.node, old_node)
        self.assertEqual(updated_cfg.ids_to_retry, [])
        self.assertEqual(updated_cfg.ids_to_retry_dict, {})
        self.assertIsNot(updated_cfg.node, old_node)

    def test_rollback_on_persist_failure(self):
        with mock.patch.object(
            self.app, "update_config", side_effect=OSError("disk full")
        ):
            with self.assertRaises(OSError):
                self.app.add_chat_config(
                    {
                        "chat_id": "temp_chan",
                        "last_read_message_id": 0,
                        "download_filter": "",
                        "topic_title": None,
                        "upload_telegram_chat_id": None,
                    }
                )
        self.assertEqual(len(self.app.config["chat"]), 2)
        self.assertNotIn("temp_chan", self.app.chat_download_config)

        with mock.patch.object(
            self.app, "update_config", side_effect=OSError("disk full")
        ):
            with self.assertRaises(OSError):
                self.app.remove_chat_config(-100111)
        self.assertEqual(len(self.app.config["chat"]), 2)
        self.assertIn(-100111, self.app.chat_download_config)
        self.assertIn("-100111#1", self.app.chat_download_config)


class WebChatsApiTestCase(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.config_path = os.path.join(self.tmpdir.name, "config.yaml")
        self.data_path = os.path.join(self.tmpdir.name, "data.yaml")
        with open(self.config_path, "w", encoding="utf-8") as f:
            f.write(
                "api_id: 1\n"
                "api_hash: hash\n"
                "media_types:\n"
                "- video\n"
                "file_formats:\n"
                "  video:\n"
                "  - all\n"
                "chat:\n"
                "- chat_id: -100111\n"
                "  last_read_message_id: 5\n"
            )
        self.app = Application(self.config_path, self.data_path)
        self.app.load_config()
        self.started = []
        self.stopped = []
        self.app.chat_starter = lambda key, cfg: self.started.append((key, cfg))
        self.app.chat_stopper = lambda cfg: self.stopped.append(cfg)

        self.flask_app = get_flask_app()
        self.flask_app.config.update(
            TESTING=True,
            LOGIN_DISABLED=True,
            TMD_APPLICATION=self.app,
        )
        self.flask_app.config[AUTH_REQUIRED_KEY] = False
        self.flask_app.config[LOGIN_SECRET_KEY] = ""
        self.flask_app.config[WEB_HOST_KEY] = "127.0.0.1"
        self.client = self.flask_app.test_client()

    def tearDown(self):
        self.flask_app.config.update(LOGIN_DISABLED=True, TESTING=False)
        self.flask_app.config[AUTH_REQUIRED_KEY] = False
        self.flask_app.config[LOGIN_SECRET_KEY] = ""
        self.tmpdir.cleanup()

    def test_crud_and_start_stop_endpoints(self):
        res = self.client.get("/api/v1/chats")
        self.assertEqual(res.status_code, 200)
        data = res.get_json()
        self.assertTrue(data["client_ready"])
        self.assertEqual(len(data["items"]), 1)
        self.assertEqual(data["items"][0]["key"], "-100111")

        # Create duplicate entry via t.me link with start_now.
        res = self.client.post(
            "/api/v1/chats",
            json={
                "chat_id": "https://t.me/c/111/7/8",
                "last_read_message_id": 0,
                "download_filter": "topic_id == 7",
                "topic_title": "News",
                "upload_telegram_chat_id": "@target_group",
                "start_now": True,
            },
        )
        self.assertEqual(res.status_code, 201)
        created = res.get_json()
        self.assertTrue(created["started"])
        self.assertEqual(created["item"]["key"], "-100111#1")
        self.assertEqual(created["item"]["topic_title"], "News")
        self.assertEqual(created["item"]["upload_telegram_chat_id"], "target_group")
        self.assertEqual(len(self.started), 1)

        # Patch URL-encoded duplicate key (# -> %23).
        res = self.client.patch(
            "/api/v1/chats/-100111%231",
            json={"topic_title": "Updated", "last_read_message_id": 12},
        )
        self.assertEqual(res.status_code, 200)
        self.assertEqual(res.get_json()["item"]["topic_title"], "Updated")
        self.assertEqual(res.get_json()["item"]["last_read_message_id"], 12)

        # Start and stop actions.
        res = self.client.post("/api/v1/chats/-100111%231/start", json={})
        self.assertEqual(res.status_code, 200)
        self.assertEqual(len(self.started), 2)

        res = self.client.post("/api/v1/chats/-100111%231/stop", json={})
        self.assertEqual(res.status_code, 200)
        self.assertEqual(len(self.stopped), 1)

        # Delete stops removed entry.
        res = self.client.delete("/api/v1/chats/-100111%231")
        self.assertEqual(res.status_code, 200)
        self.assertEqual(len(res.get_json()["items"]), 1)
        self.assertEqual(len(self.stopped), 2)

    def test_error_status_codes_and_auth(self):
        res = self.client.post("/api/v1/chats", json={"chat_id": "https://t.me/+abc"})
        self.assertEqual(res.status_code, 400)
        self.assertIn("chat_id", res.get_json()["fields"])

        res = self.client.patch("/api/v1/chats/missing", json={"topic_title": "x"})
        self.assertEqual(res.status_code, 404)

        res = self.client.delete("/api/v1/chats/missing")
        self.assertEqual(res.status_code, 404)

        res = self.client.post("/api/v1/chats/-100111/unknown", json={})
        self.assertEqual(res.status_code, 400)

        self.app.chat_starter = None
        res = self.client.post("/api/v1/chats/-100111/start", json={})
        self.assertEqual(res.status_code, 503)

        # Cross-origin mutation rejected.
        res = self.client.post(
            "/api/v1/chats",
            json={"chat_id": "foo"},
            headers={"Origin": "https://evil.example"},
        )
        self.assertEqual(res.status_code, 403)

        # Remote unauthenticated mutation rejected without web_login_secret.
        res = self.client.post(
            "/api/v1/chats",
            json={"chat_id": "foo"},
            environ_base={"REMOTE_ADDR": "203.0.113.5"},
        )
        self.assertEqual(res.status_code, 403)

        # Auth required when secret configured.
        self.flask_app.config.update(LOGIN_DISABLED=False)
        self.flask_app.config[AUTH_REQUIRED_KEY] = True
        self.flask_app.config[LOGIN_SECRET_KEY] = "secret"
        res = self.client.get("/api/v1/chats")
        self.assertEqual(res.status_code, 401)


class RuntimeChatHooksTestCase(unittest.TestCase):
    def test_start_and_stop_chat_runtime(self):
        async def _scenario():
            started_event = asyncio.Event()
            cfg = ChatDownloadConfig()
            cfg.chat_id = 123
            cfg.need_check = True
            cfg.total_task = 4
            cfg.finish_task = 4
            old_node = TaskNode(chat_id=123, config_key=123)
            cfg.node = old_node

            async def fake_download_single(_client, _key, config, _sem):
                config.node = TaskNode(chat_id=123, config_key=123)
                started_event.set()
                await asyncio.sleep(5)

            with mock.patch.object(
                media_downloader,
                "_download_single_chat",
                side_effect=fake_download_single,
            ):
                task = media_downloader._start_chat_runtime(None, 123, cfg, None)
                self.assertTrue(old_node.is_stop_transmission)
                self.assertEqual(cfg.total_task, 0)
                self.assertFalse(cfg.need_check)
                # Idempotent while scan task is active.
                same_task = media_downloader._start_chat_runtime(None, 123, cfg, None)
                self.assertIs(same_task, task)
                await asyncio.wait_for(started_event.wait(), timeout=2)
                media_downloader._stop_chat_runtime(cfg)
                self.assertTrue(cfg.node.is_stop_transmission)
                with self.assertRaises(asyncio.CancelledError):
                    await task

        asyncio.run(_scenario())

    def test_chat_status_variants(self):
        cfg = ChatDownloadConfig()
        self.assertEqual(chats_service._chat_status(cfg), "idle")

        cfg.need_check = True
        cfg.total_task = 3
        cfg.finish_task = 3
        self.assertEqual(chats_service._chat_status(cfg), "completed")

        cfg.finish_task = 1
        self.assertEqual(chats_service._chat_status(cfg), "running")

        cfg.scan_task = SimpleNamespace(done=lambda: False)
        self.assertEqual(chats_service._chat_status(cfg), "running")

        cfg.node.stop_transmission()
        self.assertEqual(chats_service._chat_status(cfg), "stopping")

        cfg.scan_task = SimpleNamespace(done=lambda: True)
        self.assertEqual(chats_service._chat_status(cfg), "stopped")

    def test_delete_and_update_chat_clean_tasks_and_reindex_duplicates(self):
        import tempfile

        from module import download_stat, task_hub, task_store

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
            db_path = os.path.join(tmpdir, "chats_cleanup.db")
            part_path = os.path.join(tmpdir, "old.mp4.resume.part")
            with open(part_path, "wb") as fh:
                fh.write(b"partial")

            prev_file = task_store.get_task_file()
            prev_sqlite = task_store._use_sqlite()
            try:
                task_store.configure_sqlite(db_path)
                app = Application(
                    os.path.join(tmpdir, "config.yaml"),
                    os.path.join(tmpdir, "data.yaml"),
                    "test",
                )
                app.config = {
                    "chat": [
                        {"chat_id": -100111},
                        {"chat_id": -100111},
                        {"chat_id": -100111},
                    ]
                }
                c0, c1, c2 = (
                    ChatDownloadConfig(),
                    ChatDownloadConfig(),
                    ChatDownloadConfig(),
                )
                for cfg in (c0, c1, c2):
                    cfg.chat_id = -100111
                c0.node = TaskNode(chat_id=-100111, config_key=-100111)
                c1.node = TaskNode(chat_id=-100111, config_key="-100111#1")
                c2.node = TaskNode(chat_id=-100111, config_key="-100111#2")
                app.chat_download_config = {
                    -100111: c0,
                    "-100111#1": c1,
                    "-100111#2": c2,
                }
                app.app_data = {"chat": []}

                task_store.mark_paused(
                    -100111,
                    1,
                    paused_by="global",
                    resume_path=part_path,
                    resume_bytes=7,
                    node=c0.node,
                )
                task_store.mark_pending(-100111, 2, node=c1.node)
                task_store.mark_pending(-100111, 3, node=c2.node)
                dm_node = TaskNode(chat_id=-100111)
                dm_node.task_source = "dm_forward"
                task_store.mark_pending(-100111, 99, node=dm_node)

                with mock.patch.object(
                    task_hub, "_invalidate_queued"
                ) as invalidate_mock:
                    res = chats_service.delete_chat(app, "-100111")

                self.assertEqual(res["cleared_tasks"], 1)
                self.assertTrue(c0.node._config_deleted)
                self.assertTrue(c0.node.is_stop_transmission)
                self.assertFalse(os.path.exists(part_path))
                self.assertIsNone(task_store.get_task(-100111, 1))
                self.assertTrue(download_stat.is_task_cancelled(-100111, 1))
                invalidate_mock.assert_called_with(-100111, 1)
                self.assertEqual(
                    str(task_store.get_task(-100111, 2)["config_key"]), "-100111"
                )
                self.assertEqual(
                    str(task_store.get_task(-100111, 3)["config_key"]), "-100111#1"
                )
                self.assertIsNotNone(task_store.get_task(-100111, 99))

                # Changing chat_id on the reindexed "-100111" entry cleans its tasks.
                update_res = chats_service.update_chat(
                    app, "-100111", {"chat_id": -100222}
                )
                self.assertEqual(update_res["cleared_tasks"], 1)
                self.assertIsNone(task_store.get_task(-100111, 2))
                self.assertIsNotNone(task_store.get_task(-100111, 3))
            finally:
                download_stat.reset_task_stat(-100111, 1)
                if prev_sqlite:
                    task_store.configure_sqlite(prev_file)
                else:
                    task_store.configure(prev_file)
