"""Tests for FloodWait cooldown helpers."""

import asyncio
import unittest
from unittest import mock

from module import flood_wait


class _FakeNode:
    def __init__(self):
        self.is_stop_transmission = False


class FloodWaitTestCase(unittest.TestCase):
    def setUp(self):
        flood_wait.clear_cooldown()

    def tearDown(self):
        flood_wait.clear_cooldown()

    def test_record_and_remaining(self):
        flood_wait.record_flood_wait(30, now=1000)
        self.assertAlmostEqual(
            flood_wait.get_cooldown_remaining(now=1010), 20.0, places=3
        )
        self.assertTrue(flood_wait.is_flood_wait_active(now=1010))
        # A shorter later wait does not shorten the existing window.
        flood_wait.record_flood_wait(5, now=1010)
        self.assertAlmostEqual(
            flood_wait.get_cooldown_remaining(now=1010), 20.0, places=3
        )
        self.assertFalse(flood_wait.is_flood_wait_active(now=1031))

    def test_sleep_with_stop_completes(self):
        node = _FakeNode()

        async def fake_sleep(_seconds):
            return None

        with mock.patch("module.flood_wait.asyncio.sleep", new=fake_sleep):
            self.assertTrue(asyncio.run(flood_wait.sleep_with_stop(2, node)))
            self.assertTrue(asyncio.run(flood_wait.sleep_with_stop(0, node)))

    def test_sleep_with_stop_aborts_when_stopped(self):
        node = _FakeNode()

        async def fake_sleep(_seconds):
            node.is_stop_transmission = True

        with mock.patch("module.flood_wait.asyncio.sleep", new=fake_sleep):
            self.assertFalse(asyncio.run(flood_wait.sleep_with_stop(10, node)))

    def test_wait_for_cooldown_uses_remaining(self):
        flood_wait.record_flood_wait(10)
        node = _FakeNode()
        with mock.patch(
            "module.flood_wait.sleep_with_stop", new=mock.AsyncMock(return_value=True)
        ) as sleep_mock:
            self.assertTrue(asyncio.run(flood_wait.wait_for_cooldown(node)))
        sleep_mock.assert_awaited_once()
        self.assertGreater(sleep_mock.await_args.args[0], 0)
