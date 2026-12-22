"""Tests for module.account_pool weighted least-connected scheduler."""

from __future__ import annotations

import unittest
from types import SimpleNamespace

from module import account_pool as ap


class AccountPoolTestCase(unittest.TestCase):
    def test_normalize_source_key(self):
        self.assertEqual(ap.normalize_source_key("-1001234567890"), "1234567890")
        self.assertEqual(
            ap.normalize_source_key("https://t.me/c/1234567890/55"), "1234567890"
        )
        self.assertEqual(ap.normalize_source_key("https://t.me/s/MyChan/12"), "mychan")
        self.assertEqual(ap.normalize_source_key("@MyChan"), "mychan")

    def test_selection_prefers_allowed_idle_weight_and_skips_unavailable(self):
        candidates = [
            ap.AccountCandidate("expired", health_state=ap.HEALTH_EXPIRED),
            ap.AccountCandidate("denied", source_access_state=ap.ACCESS_DENIED),
            ap.AccountCandidate("cooling", cooldown_until=100.0),
            ap.AccountCandidate("full", active_connections=2, max_connections=2),
            ap.AccountCandidate("unknown_idle", source_access_state=ap.ACCESS_UNKNOWN),
            ap.AccountCandidate(
                "allowed_busy",
                source_access_state=ap.ACCESS_ALLOWED,
                active_connections=1,
                max_connections=5,
                weight=2.0,
            ),
            ap.AccountCandidate(
                "allowed_idle",
                source_access_state=ap.ACCESS_ALLOWED,
                active_connections=0,
                max_connections=5,
                weight=1.0,
            ),
        ]
        chosen = ap.select_weighted_least_connected_account(candidates, now=50.0)
        self.assertIsNotNone(chosen)
        self.assertEqual(chosen.account_id, "allowed_idle")

        # When both allowed accounts are busy, higher weight wins.
        busy_pair = [
            ap.AccountCandidate(
                "a1",
                source_access_state=ap.ACCESS_ALLOWED,
                active_connections=1,
                weight=1.0,
            ),
            ap.AccountCandidate(
                "a2",
                source_access_state=ap.ACCESS_ALLOWED,
                active_connections=1,
                weight=3.0,
            ),
        ]
        chosen_busy = ap.select_weighted_least_connected_account(busy_pair, now=50.0)
        self.assertEqual(chosen_busy.account_id, "a2")

    def test_pool_acquire_release_flood_cooldown_and_fallback(self):
        pool = ap.AccountPool()
        c1 = SimpleNamespace(name="c1")
        c2 = SimpleNamespace(name="c2")
        pool.register("acc1", c1, weight=1.0, max_connections=2)
        pool.register("acc2", c2, weight=1.0, max_connections=2)
        pool.record_source_access("acc2", "https://t.me/c/999/1", ap.ACCESS_ALLOWED)

        with pool.acquire("-100999", now=10.0) as lease:
            self.assertEqual(lease.account_id, "acc2")
            self.assertIs(lease.client, c2)
            # While acc2 is busy and acc1 is allowed? No, allowed beats unknown.
            pool.mark_flood_wait("acc2", 30.0, now=10.0)
            with pool.acquire("-100999", now=15.0) as lease2:
                self.assertEqual(lease2.account_id, "acc1")
        # Both cooling/expired fallback test
        pool.mark_session_expired("acc1")
        fb = SimpleNamespace(name="fallback")
        with pool.acquire("-100999", now=15.0, fallback_client=fb) as lease_fb:
            self.assertIs(lease_fb.client, fb)
        snap = {item["account_id"]: item for item in pool.snapshot()}
        self.assertEqual(snap["acc1"]["health_state"], ap.HEALTH_EXPIRED)
        self.assertEqual(snap["acc2"]["active_connections"], 0)
