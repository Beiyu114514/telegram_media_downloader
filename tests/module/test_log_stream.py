"""Tests for module.log_stream in-memory ring buffer and capture hooks."""

from __future__ import annotations

import logging
import os
import tempfile
import threading
import time
import unittest

from module import log_stream


class LogStreamTestCase(unittest.TestCase):
    def setUp(self):
        log_stream.reset_for_tests()

    def tearDown(self):
        log_stream.reset_for_tests()

    def test_append_filter_and_cursor(self):
        log_stream.append_entry("DEBUG", "mod.a", "debug line")
        log_stream.append_entry("INFO", "mod.b", "started download")
        log_stream.append_entry("WARNING", "pyrogram.session.session", "429 flood")
        log_stream.append_entry("ERROR", "mod.c", "disk error")

        snap = log_stream.snapshot(level="WARNING")
        self.assertEqual(len(snap["items"]), 2)
        self.assertEqual(snap["items"][0]["level"], "WARNING")
        self.assertEqual(snap["items"][1]["level"], "ERROR")
        self.assertEqual(snap["latest_id"], 4)
        self.assertFalse(snap["dropped"])

        searched = log_stream.snapshot(query="429")
        self.assertEqual(len(searched["items"]), 1)
        self.assertIn("pyrogram.session.session", searched["items"][0]["source"])

        after = log_stream.snapshot(after_id=2)
        self.assertEqual([item["id"] for item in after["items"]], [3, 4])

    def test_ring_buffer_wrap_sets_dropped_and_clear_works(self):
        first = log_stream.append_entry("INFO", "s", "first")
        for idx in range(log_stream.MAX_BUFFERED_LINES + 5):
            log_stream.append_entry("INFO", "s", f"msg-{idx}")

        snap = log_stream.snapshot(after_id=first["id"], limit=10)
        self.assertTrue(snap["dropped"])
        self.assertEqual(snap["buffered"], log_stream.MAX_BUFFERED_LINES)

        cleared = log_stream.clear_buffer()
        self.assertEqual(cleared, log_stream.MAX_BUFFERED_LINES)
        self.assertEqual(log_stream.stats()["buffered"], 0)

    def test_seed_from_file_and_stdlib_capture(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            path = os.path.join(tmp, "tdl.log")
            with open(path, "w", encoding="utf-8") as fh:
                fh.write(
                    "2026-12-22 10:00:00.123 +08:00 | WARNING  | "
                    "media_downloader:dl:42 - retrying\n"
                    "continuation line\n"
                )
            count = log_stream.seed_from_file(path)
            self.assertEqual(count, 1)
            # Second call is idempotent.
            self.assertEqual(log_stream.seed_from_file(path), 0)
            items = log_stream.snapshot()["items"]
            self.assertEqual(len(items), 1)
            self.assertEqual(items[0]["level"], "WARNING")
            self.assertIn("continuation line", items[0]["message"])

        log_stream.install_log_capture()
        logging.getLogger("pyrogram.session.session").warning(
            "Server sent transport error: 429 (transport flood)"
        )
        matched = log_stream.snapshot(query="transport flood")["items"]
        self.assertTrue(len(matched) >= 1)

    def test_wait_since_wakes_on_new_entry(self):
        current = log_stream.stats()["latest_id"]

        def _producer():
            time.sleep(0.05)
            log_stream.append_entry("INFO", "worker", "hello")

        t = threading.Thread(target=_producer)
        t.start()
        latest = log_stream.wait_since(current, timeout=1.0)
        t.join(timeout=1.0)
        self.assertGreater(latest, current)
