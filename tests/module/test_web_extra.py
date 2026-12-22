"""Extra tests for web config, auth, API, service and events."""

import asyncio
import unittest
from types import SimpleNamespace
from unittest import mock

from flask import Flask

import module.web as web
import module.web.auth as web_auth
import module.web.config as web_config
import module.web.events as web_events
import module.web.service as web_service
from module.app import Application
from module.web import get_flask_app
from module.web.auth import AUTH_REQUIRED_KEY, LOGIN_SECRET_KEY


class WebConfigExtraTestCase(unittest.TestCase):
    def test_validate_string_edge_cases(self):
        errors = {}
        self.assertIsNone(
            web_config._validate_string("f", "x" * 5, errors, max_length=3)
        )
        self.assertIn("at most", errors["f"])

        errors = {}
        self.assertIsNone(web_config._validate_string("f", "a\x00b", errors))
        self.assertIn("null", errors["f"])

        errors = {}
        self.assertIsNone(web_config._validate_string("f", "a\nb", errors))
        self.assertIn("newlines", errors["f"])

    def test_validate_string_list_edge_cases(self):
        errors = {}
        self.assertIsNone(
            web_config._validate_string_list("f", ["a"] * 3, errors, max_items=2)
        )
        self.assertIn("at most 2", errors["f"])

        errors = {}
        self.assertIsNone(web_config._validate_string_list("f", ["a", 1], errors))
        self.assertIn("only strings", errors["f"])

        errors = {}
        self.assertIsNone(web_config._validate_string_list("f", ["a", "  "], errors))
        self.assertIn("empty strings", errors["f"])

        errors = {}
        self.assertIsNone(
            web_config._validate_string_list("f", ["a" * 5], errors, max_length=3)
        )
        self.assertIn("at most 3", errors["f"])

        errors = {}
        self.assertIsNone(web_config._validate_string_list("f", ["a", "a"], errors))
        self.assertIn("duplicate", errors["f"])

    def test_validate_values_not_dict(self):
        with self.assertRaises(web_config.ConfigValidationError):
            web_config._validate_values([])

    def test_update_config_date_format_and_file_name_prefix(self):
        app = Application("", "")
        app.save_path = "/downloads"
        app.media_types = ["video"]
        app.file_name_prefix = ["message_id"]
        app.file_path_prefix = ["chat_title"]
        fake_datetime = mock.Mock()
        fake_datetime.now.return_value.strftime.side_effect = ValueError("bad")
        with mock.patch.object(web_config, "datetime", fake_datetime):
            with self.assertRaises(web_config.ConfigValidationError) as ctx:
                web_config.update_config(app, {"date_format": "%Y"})
        self.assertIn("date_format", ctx.exception.fields)

        app.update_config = mock.Mock()
        result = web_config.update_config(
            app,
            {"file_name_prefix": ["file_name", "caption"], "max_concurrent_chats": 3},
        )
        self.assertEqual(app.file_name_prefix, ["file_name", "caption"])
        self.assertEqual(app.max_concurrent_chats, 3)
        self.assertIn("values", result)

    def test_update_config_empty_and_running_loop_and_rollback(self):
        app = Application("", "")
        result = web_config.update_config(app, {})
        self.assertFalse(result["restart_required"])

        fake_loop = mock.Mock()
        fake_loop.is_running.return_value = True
        app_with_loop = SimpleNamespace(loop=fake_loop)

        def fake_submit(coro, _loop):
            asyncio.run(coro)
            future = mock.Mock()
            future.result.return_value = "done"
            return future

        called = []
        with mock.patch.object(
            web_config.asyncio, "run_coroutine_threadsafe", side_effect=fake_submit
        ):
            self.assertEqual(
                web_config._run_application_update(
                    app_with_loop, lambda: called.append(1)
                ),
                "done",
            )
        self.assertEqual(called, [1])

        app = Application("", "")
        app.save_path = "/old"
        app.temp_save_path = "/old/temp"
        app.config = {"save_path": "/old"}
        app.update_config = mock.Mock(side_effect=RuntimeError("disk full"))
        with self.assertRaises(RuntimeError):
            web_config.update_config(app, {"save_path": "/new", "hide_file_name": True})
        self.assertEqual(app.save_path, "/old")
        self.assertEqual(app.temp_save_path, "/old/temp")
        self.assertEqual(app.config["save_path"], "/old")
        self.assertNotIn("hide_file_name", app.config)

    def test_update_config_max_concurrent_transmissions_and_floor(self):
        app = Application("", "")
        app.max_download_task = 5
        app.max_concurrent_transmissions = 1
        app.config = {"max_download_task": 5, "max_concurrent_transmissions": 1}
        app.update_config = mock.Mock()

        with self.assertRaises(web_config.ConfigValidationError) as ctx:
            web_config.update_config(app, {"max_concurrent_transmissions": 0})
        self.assertIn("max_concurrent_transmissions", ctx.exception.fields)

        res = web_config.update_config(app, {"max_download_task": 10})
        self.assertTrue(res["restart_required"])
        self.assertEqual(app.max_download_task, 10)
        self.assertEqual(app.max_concurrent_transmissions, 10)
        self.assertEqual(res["values"]["max_concurrent_transmissions"], 10)
        self.assertIn("max_concurrent_transmissions", web_config.RESTART_FIELDS)

        res2 = web_config.update_config(app, {"max_concurrent_transmissions": 40})
        self.assertTrue(res2["restart_required"])
        self.assertEqual(app.max_concurrent_transmissions, 40)

    def test_update_config_download_speed_limit_hot_reloads_and_rolls_back(self):
        from module import speed_limiter

        app = Application("", "")
        app.download_speed_limit = 0
        app.config = {"download_speed_limit": 0}
        app.update_config = mock.Mock()
        try:
            with self.assertRaises(web_config.ConfigValidationError) as ctx:
                web_config.update_config(app, {"download_speed_limit": -5})
            self.assertIn("download_speed_limit", ctx.exception.fields)

            res = web_config.update_config(app, {"download_speed_limit": 1024})
            self.assertFalse(res["restart_required"])
            self.assertEqual(app.download_speed_limit, 1024)
            self.assertEqual(res["values"]["download_speed_limit"], 1024)
            self.assertEqual(speed_limiter.get_global_speed_limit_kbps(), 1024)

            app.update_config = mock.Mock(side_effect=RuntimeError("write fail"))
            with self.assertRaises(RuntimeError):
                web_config.update_config(app, {"download_speed_limit": 2048})
            self.assertEqual(app.download_speed_limit, 1024)
            self.assertEqual(speed_limiter.get_global_speed_limit_kbps(), 1024)
        finally:
            speed_limiter.set_global_speed_limit_kbps(0)


class WebServiceExtraTestCase(unittest.TestCase):
    def test_value_helpers(self):
        self.assertEqual(web_service._as_int(True), 1)
        self.assertEqual(web_service._as_int("12"), 12)
        self.assertEqual(web_service._as_int("bad", 7), 7)
        self.assertEqual(web_service._as_int(None), 0)
        self.assertEqual(web_service._message_id_value("42"), 42)
        self.assertEqual(web_service._message_id_value("abc"), "abc")

    def test_build_task_infers_completed(self):
        task = web_service._build_task(
            1,
            "7",
            {
                "down_byte": 100,
                "total_size": 100,
                "status": "downloading",
                "file_path": "C:\\downloads\\a.mp4",
            },
            False,
        )
        self.assertEqual(task["status"], "completed")
        self.assertEqual(task["progress"], 100.0)
        self.assertEqual(task["id"], "1:7")
        self.assertEqual(task["file_name"], "a.mp4")

    def test_query_tasks_all_sort_and_missing_values(self):
        tasks = [
            {"updated_at": None, "status": "active", "file_name": "a"},
            {"updated_at": 2, "status": "completed", "file_name": "b"},
            {"updated_at": 1, "status": "active", "file_name": "c"},
        ]
        result = web_service.query_tasks(
            tasks, tab="all", sort="bad", order="asc", page=0, page_size=0
        )
        self.assertEqual(result["total"], 3)
        self.assertEqual(result["page"], 1)
        self.assertEqual(result["page_size"], 1)

        sorted_result = web_service.query_tasks(tasks, tab="all", sort="updated_at")
        self.assertEqual(sorted_result["total"], 3)
        result = web_service.query_tasks(tasks, tab="done")
        self.assertEqual(result["total"], 1)


class WebAuthAndApiExtraTestCase(unittest.TestCase):
    def setUp(self):
        self.flask_app = get_flask_app()
        self.application = Application("", "")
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
        self.flask_app.config.update(LOGIN_DISABLED=False, TESTING=False)
        self.flask_app.config[AUTH_REQUIRED_KEY] = False
        self.flask_app.config[LOGIN_SECRET_KEY] = ""

    def test_auth_helpers_edge_cases(self):
        self.flask_app.config[LOGIN_SECRET_KEY] = ""
        with self.flask_app.test_request_context("/"):
            self.assertFalse(web_auth.check_password("anything"))
            self.flask_app.config[AUTH_REQUIRED_KEY] = False
            from flask import request

            request.environ["REMOTE_ADDR"] = "not-an-ip"
            self.assertFalse(web_auth.is_loopback_request())

        self.flask_app.config[LOGIN_SECRET_KEY] = "secret"
        with self.flask_app.test_request_context("/"):
            self.assertFalse(web_auth.check_password(None))
            self.assertFalse(web_auth.check_password(""))

    def test_api_optional_auth_and_not_ready_and_forbidden(self):
        response = self.client.post("/api/v1/auth/login", json={"password": "x"})
        self.assertEqual(response.status_code, 200)

        self.flask_app.config["TMD_APPLICATION"] = None
        self.assertEqual(
            self.client.post("/api/v1/control", json={"action": "pause"}).status_code,
            503,
        )
        self.assertEqual(self.client.get("/api/v1/config").status_code, 503)

        self.flask_app.config["TMD_APPLICATION"] = self.application
        remote = self.flask_app.test_client()
        with remote.session_transaction() as sess:
            sess.clear()
        response = remote.post(
            "/api/v1/control",
            json={"action": "pause"},
            environ_base={"REMOTE_ADDR": "8.8.8.8"},
            headers={"X-Forwarded-For": "8.8.8.8"},
        )
        self.assertIn(response.status_code, (401, 403))
        response = remote.patch(
            "/api/v1/config",
            json={"values": {}},
            environ_base={"REMOTE_ADDR": "8.8.8.8"},
        )
        self.assertIn(response.status_code, (401, 403))

    def test_config_write_failure_and_unauthorized_non_api(self):
        with mock.patch.object(
            web_config, "update_config", side_effect=OSError("disk")
        ):
            response = self.client.patch(
                "/api/v1/config",
                json={"values": {"hide_file_name": True}},
            )
        self.assertEqual(response.status_code, 500)

        with self.flask_app.test_request_context("/login"):
            from flask import jsonify

            result = web.unauthorized()
            self.assertEqual(result[1], 401)

    def test_init_web_debug_thread_and_index_missing(self):
        old_debug = self.application.debug_web
        old_started = web._server_started  # pylint: disable=protected-access
        web._server_started = False  # pylint: disable=protected-access
        thread = mock.Mock()
        try:
            with mock.patch.object(
                web.threading, "Thread", return_value=thread
            ) as thread_cls:
                self.application.debug_web = True
                web.init_web(self.application)
            thread_cls.assert_called_once()
            self.assertTrue(thread_cls.call_args.kwargs.get("daemon"))
            thread.start.assert_called_once()
            self.application.debug_web = old_debug

            thread2 = mock.Mock()
            with mock.patch.object(
                web.threading, "Thread", return_value=thread2
            ) as thread_cls:
                self.application.debug_web = False
                web.init_web(self.application)
            thread_cls.assert_not_called()
        finally:
            web._server_started = old_started  # pylint: disable=protected-access

        with mock.patch.object(web._flask_app, "run") as run_mock:
            fake_app = SimpleNamespace(
                web_host="127.0.0.1", web_port=5000, debug_web=True
            )
            web.run_web_server(fake_app)
        run_mock.assert_called_once_with(
            "127.0.0.1", 5000, debug=True, use_reloader=False, threaded=True
        )

        with mock.patch.object(
            web._flask_app,
            "send_static_file",
            side_effect=OSError("missing"),
        ):
            response = self.client.get("/")
        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.get_json()["error"], "ui_not_built")

    def test_events_heartbeat(self):
        class _Stop(Exception):
            pass

        times = iter([0, 0, 20, 20, 20])
        snapshots = iter([{"a": 1}, {"a": 1}])
        with self.flask_app.test_request_context("/api/v1/events"):
            response = web_events.events.__wrapped__()
        iterator = response.response
        try:
            with mock.patch.object(
                web_events.service,
                "build_live_snapshot",
                side_effect=snapshots,
            ), mock.patch.object(
                web_events.time, "monotonic", side_effect=lambda: next(times)
            ), mock.patch.object(
                web_events.time, "sleep", side_effect=[None, _Stop]
            ):
                first = next(iterator)
                second = next(iterator)
                with self.assertRaises(_Stop):
                    next(iterator)
        finally:
            iterator.close()
        first_text = first.decode() if isinstance(first, bytes) else first
        second_text = second.decode() if isinstance(second, bytes) else second
        self.assertIn("event: snapshot", first_text)
        self.assertIn(": heartbeat", second_text)
