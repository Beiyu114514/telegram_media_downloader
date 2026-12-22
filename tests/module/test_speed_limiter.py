"""Tests for module.speed_limiter global token-bucket throttling."""

from __future__ import annotations

import asyncio
import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

from module import resumable_download as rd
from module import speed_limiter as sl


class _FakeFileId:
    @staticmethod
    def decode(raw: str):
        return raw


class SpeedLimiterTestCase(unittest.TestCase):
    """Verify rate pacing, dynamic updates, abort refund, and resume integration."""

    def tearDown(self):
        sl.set_global_speed_limit_kbps(0)

    def test_unlimited_and_zero_bytes_return_immediately(self):
        limiter = sl.GlobalSpeedLimiter(0)
        self.assertEqual(limiter.get_limit_kbps(), 0)
        with mock.patch.object(sl.asyncio, "sleep", new=mock.AsyncMock()) as sleep_mock:
            self.assertTrue(asyncio.run(limiter.acquire(1024 * 1024)))
            limiter.set_limit_kbps(100)
            self.assertTrue(asyncio.run(limiter.acquire(0)))
        sleep_mock.assert_not_awaited()

    def test_acquire_paces_large_chunk_and_shared_debt_across_tasks(self):
        limiter = sl.GlobalSpeedLimiter(100)  # 102400 B/s
        clock = [10.0]
        sleeps: list[float] = []

        async def fake_sleep(seconds: float):
            sleeps.append(seconds)
            clock[0] += seconds

        with mock.patch.object(
            sl.time, "monotonic", side_effect=lambda: clock[0]
        ), mock.patch.object(sl.asyncio, "sleep", side_effect=fake_sleep):
            # 102400 B = 1s at 100 KB/s; 204800 B = 2s (no deadlock even when > capacity).
            ok1 = asyncio.run(limiter.acquire(204800))
        self.assertTrue(ok1)
        self.assertAlmostEqual(sum(sleeps), 2.0, places=3)

        # Two concurrent reservations accumulate aggregate debt.
        limiter2 = sl.GlobalSpeedLimiter(100)
        clock2 = [20.0]
        recorded: list[float] = []

        async def fake_sleep2(seconds: float):
            recorded.append(seconds)
            clock2[0] += seconds

        async def _both():
            return await asyncio.gather(
                limiter2.acquire(102400),
                limiter2.acquire(102400),
            )

        with mock.patch.object(
            sl.time, "monotonic", side_effect=lambda: clock2[0]
        ), mock.patch.object(sl.asyncio, "sleep", side_effect=fake_sleep2):
            res = asyncio.run(_both())
        self.assertEqual(res, [True, True])
        self.assertGreaterEqual(clock2[0] - 20.0, 1.99)

    def test_set_limit_wakes_waiter_immediately(self):
        limiter = sl.GlobalSpeedLimiter(10)

        async def _scenario():
            task = asyncio.create_task(limiter.acquire(1024 * 1024))
            await asyncio.sleep(0.05)
            limiter.set_limit_kbps(0)
            return await asyncio.wait_for(task, timeout=1.5)

        self.assertTrue(asyncio.run(_scenario()))

    def test_abort_exits_wait_early_and_refunds_remaining_debt(self):
        limiter = sl.GlobalSpeedLimiter(100)  # 102400 B/s
        clock = [50.0]
        abort_flag = {"stop": False}

        async def fake_sleep(seconds: float):
            clock[0] += seconds
            abort_flag["stop"] = True

        with mock.patch.object(
            sl.time, "monotonic", side_effect=lambda: clock[0]
        ), mock.patch.object(sl.asyncio, "sleep", side_effect=fake_sleep):
            ok = asyncio.run(
                limiter.acquire(102400 * 5, should_abort=lambda: abort_flag["stop"])
            )
        self.assertFalse(ok)
        # Most of the 5s debt should have been refunded so bucket isn't deeply negative.
        self.assertGreater(limiter._tokens, -102400.0)

    def test_resumable_download_throttles_and_respects_pause_during_acquire(self):
        payload = b"A" * 2048
        media = SimpleNamespace(file_id="FID-LIM")
        paused = {"flag": False}

        class _Client:
            async def get_file(self, *_args, **_kwargs):
                yield payload[:1024]
                yield payload[1024:]

        class _AbortLimiter:
            def __init__(self):
                self.calls: list[int] = []

            async def acquire(self, num_bytes: int, should_abort=None):
                self.calls.append(num_bytes)
                paused["flag"] = True
                del should_abort
                return False

        fake_limiter = _AbortLimiter()
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            target = os.path.join(tmp, "throttled.bin")
            with mock.patch.object(rd, "FileId", _FakeFileId):
                outcome = asyncio.run(
                    rd.download_media_resumable(
                        _Client(),
                        media,
                        target,
                        expected_size=len(payload),
                        should_pause=lambda: paused["flag"],
                        speed_limiter=fake_limiter,
                    )
                )
        self.assertEqual(outcome.status, rd.ResumableDownloadResult.PAUSED)
        self.assertEqual(fake_limiter.calls, [1024])
