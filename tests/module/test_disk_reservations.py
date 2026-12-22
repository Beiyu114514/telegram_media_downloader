"""Tests for module.disk_reservations per-device space reservation ledger."""

from __future__ import annotations

import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

from module import disk_reservations as dr


class DiskReservationsTestCase(unittest.TestCase):
    def test_reserve_commit_release_same_device(self):
        ledger = dr.DiskReservationLedger(default_min_free_bytes=100)
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            fake_usage = SimpleNamespace(free=1000)
            with mock.patch.object(
                dr.shutil, "disk_usage", return_value=fake_usage
            ), mock.patch.object(dr, "_device_key", return_value=42):
                r1 = ledger.reserve("t1", tmp, 600)
                self.assertTrue(r1.ok)
                # 600 + 400 + 100 = 1100 > 1000 available -> rejected.
                r2 = ledger.reserve("t2", tmp, 400)
                self.assertFalse(r2.ok)
                self.assertEqual(r2.deficit_bytes, 100)

                # Once t1 writes 300 bytes (300 remaining), t2 fits cleanly.
                ledger.commit("t1", 300)
                r2_retry = ledger.reserve("t2", tmp, 400)
                self.assertTrue(r2_retry.ok)

                ledger.release("t1")
                ledger.commit("t2", 0)
                self.assertEqual(ledger.snapshot(), {})

    def test_missing_directory_walks_up_and_different_device_independent(self):
        ledger = dr.DiskReservationLedger(default_min_free_bytes=0)
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            nested = os.path.join(tmp, "a", "b", "c")
            fake_usage = SimpleNamespace(free=500)
            with mock.patch.object(dr.shutil, "disk_usage", return_value=fake_usage):
                with mock.patch.object(dr, "_device_key", return_value=1):
                    self.assertTrue(ledger.reserve("d1", nested, 400).ok)
                with mock.patch.object(dr, "_device_key", return_value=2):
                    self.assertTrue(ledger.reserve("d2", nested, 400).ok)
