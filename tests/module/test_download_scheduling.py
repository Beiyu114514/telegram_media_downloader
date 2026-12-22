"""Tests for byte budgets, speed estimator, pacing, and session recycling."""

from __future__ import annotations

import asyncio
import unittest
from types import SimpleNamespace
from unittest import mock

from pyrogram import raw
from pyrogram.file_id import FileId, FileType

from module import account_pool as ap
from module import fast_download as fd
from module.download_budget import DownloadByteBudget
from module.download_speed import TransferSpeedEstimator


class _FakeSession:
    def __init__(self, handler=None):
        self.handler = handler
        self.auth_key = b"k" * 256
        self.test_mode = False
        self.calls: list[tuple[int, int]] = []
        self.stopped = False
        self.mark_closing = mock.Mock()
        self.connection = None

    async def start(self):
        return None

    async def stop(self):
        self.stopped = True

    async def send(self, query, timeout=20.0):
        del timeout
        self.calls.append((int(query.offset), int(query.limit)))
        if self.handler is not None:
            return await self.handler(self, int(query.offset), int(query.limit))
        return raw.types.upload.File(
            type=raw.types.storage.FileUnknown(),
            mtime=0,
            bytes=b"A" * int(query.limit),
        )


class _FakeClient:
    def __init__(self, max_concurrent_transmissions: int = 4):
        self.max_concurrent_transmissions = max_concurrent_transmissions
        self.media_sessions: dict = {}


def _doc_file_id(dc_id: int = 2) -> FileId:
    return FileId(
        file_type=FileType.DOCUMENT,
        dc_id=dc_id,
        media_id=12345,
        access_hash=67890,
        file_reference=b"\x01\x02",
    )


class DownloadBudgetTestCase(unittest.TestCase):
    def test_disabled_budget_returns_untracked(self):
        budget = DownloadByteBudget(0)
        reserved = asyncio.run(
            budget.acquire(dc_id=2, size_bytes=1024 * 1024, small=False)
        )
        self.assertFalse(reserved)
        self.assertFalse(budget.snapshot()["enabled"])

    def test_limit_waiters_fifo_and_cancel_cleanup(self):
        budget = DownloadByteBudget(1024 * 1024)

        async def _run():
            first = await budget.acquire(dc_id=2, size_bytes=1024 * 1024)
            self.assertTrue(first)
            second_task = asyncio.create_task(
                budget.acquire(dc_id=2, size_bytes=1024 * 1024)
            )
            third_task = asyncio.create_task(
                budget.acquire(dc_id=2, size_bytes=1024 * 1024)
            )
            await asyncio.sleep(0)
            snap = budget.snapshot()
            self.assertEqual(snap["buckets"][0]["used_bytes"], 1024 * 1024)
            self.assertEqual(snap["buckets"][0]["waiting"], 2)
            self.assertEqual(snap["total_waits"], 2)

            budget.release(dc_id=2, size_bytes=1024 * 1024)
            self.assertTrue(await asyncio.wait_for(second_task, timeout=0.5))
            self.assertFalse(third_task.done())
            # Cancel queued third waiter: no reservation leak.
            third_task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await third_task
            await asyncio.sleep(0)
            snap = budget.snapshot()
            self.assertEqual(snap["buckets"][0]["used_bytes"], 1024 * 1024)
            self.assertEqual(snap["buckets"][0]["waiting"], 0)
            budget.release(dc_id=2, size_bytes=1024 * 1024)
            self.assertEqual(budget.snapshot()["buckets"][0]["used_bytes"], 0)

        asyncio.run(_run())

    def test_small_bucket_and_dc_isolation_and_oversize_bypass(self):
        budget = DownloadByteBudget(1024 * 1024)

        async def _run():
            self.assertTrue(
                await budget.acquire(dc_id=2, size_bytes=1024 * 1024, small=False)
            )
            # Separate small bucket has its own full limit.
            self.assertTrue(
                await budget.acquire(dc_id=2, size_bytes=1024 * 1024, small=True)
            )
            # Different DC is independent.
            self.assertTrue(
                await budget.acquire(dc_id=4, size_bytes=1024 * 1024, small=False)
            )
            # Oversized request bypasses instead of deadlocking.
            self.assertFalse(await budget.acquire(dc_id=2, size_bytes=2 * 1024 * 1024))
            budget.release(dc_id=2, size_bytes=1024 * 1024, small=False)
            budget.release(dc_id=2, size_bytes=1024 * 1024, small=True)
            budget.release(dc_id=4, size_bytes=1024 * 1024, small=False)

        asyncio.run(_run())

    def test_hot_limit_update_wakes_waiters(self):
        budget = DownloadByteBudget(1024 * 1024)

        async def _run():
            await budget.acquire(dc_id=2, size_bytes=1024 * 1024)
            waiter = asyncio.create_task(
                budget.acquire(dc_id=2, size_bytes=1024 * 1024)
            )
            await asyncio.sleep(0)
            self.assertFalse(waiter.done())
            budget.set_limit(2 * 1024 * 1024)
            self.assertTrue(await asyncio.wait_for(waiter, timeout=0.5))
            self.assertEqual(
                budget.snapshot()["buckets"][0]["used_bytes"], 2 * 1024 * 1024
            )
            budget.set_limit(0)
            budget.release(dc_id=2, size_bytes=1024 * 1024)
            budget.release(dc_id=2, size_bytes=1024 * 1024)

        asyncio.run(_run())


class SpeedEstimatorTestCase(unittest.TestCase):
    def test_ewma_freshness_and_fast_threshold(self):
        estimator = TransferSpeedEstimator()
        self.assertFalse(estimator.is_fast(now=100.0))
        # 1 MiB = 8,388,608 bits over 1000 ms = 8.39 Mbps -> fast.
        estimator.on_sample(8 * 1024 * 1024, 1000.0, now=100.0)
        self.assertTrue(estimator.is_fast(now=100.0))
        self.assertGreater(estimator.get_bitrate(now=100.0), 3_000_000)
        # Stale after 60s.
        self.assertFalse(estimator.is_fast(now=161.0))
        # New sample after expiry seeds directly rather than blending stale value.
        estimator.on_sample(1_000_000, 1000.0, now=200.0)
        self.assertAlmostEqual(estimator.get_bitrate(now=200.0), 1_000_000, places=1)


class PacingAndPoolRecycleTestCase(unittest.TestCase):
    def tearDown(self):
        asyncio.run(fd.close_all_pools())
        fd.set_transport_config(
            download_byte_budget_mb=0, download_small_bucket=True, download_pacing_ms=0
        )

    def test_pacer_interval_decay_and_minimum(self):
        pacer = fd.DownloadRequestPacer(50.0)
        self.assertEqual(pacer.remaining_delay(0.0), 0.0)
        pacer.on_request_sent(0.0)
        self.assertAlmostEqual(pacer.interval_ms, 40.0, places=3)
        self.assertAlmostEqual(pacer.remaining_delay(0.01), 0.04, places=3)
        for _ in range(20):
            pacer.on_request_sent(100.0)
        self.assertAlmostEqual(pacer.interval_ms, 3.0, places=3)

    def test_pacer_pace_uses_remaining_delay(self):
        pacer = fd.DownloadRequestPacer(50.0)
        clock = iter([10.0, 10.0, 10.04])

        async def _run():
            with mock.patch.object(
                fd, "time", SimpleNamespace(monotonic=lambda: next(clock))
            ), mock.patch.object(
                fd.asyncio, "sleep", new=mock.AsyncMock()
            ) as sleep_mock:
                await pacer.pace()
                sleep_mock.assert_not_awaited()
                await pacer.pace()
                sleep_mock.assert_awaited_once()
                delay = sleep_mock.await_args.args[0]
                self.assertAlmostEqual(delay, 0.05, places=3)

        asyncio.run(_run())

    def test_cancelled_response_threshold_retires_slot_on_release(self):
        client = _FakeClient()
        primary = _FakeSession()

        async def fake_get_session(_cli, dc_id):
            _cli.media_sessions[dc_id] = primary
            return primary

        async def _run():
            pool = fd._DCSessionPool(  # pylint: disable=protected-access
                client, dc_id=2, max_size=2
            )
            with mock.patch.object(fd, "get_session", side_effect=fake_get_session):
                slot = await pool.acquire()
                pool.note_cancelled_response(slot, 128 * 1024, fast=False)
                self.assertFalse(slot.retiring)
                pool.note_cancelled_response(slot, 128 * 1024, fast=False)
                self.assertTrue(slot.retiring)
                self.assertIsNone(
                    pool._pick_slot_locked()
                )  # pylint: disable=protected-access
                await pool.release(slot)
                await asyncio.sleep(0)
                self.assertTrue(slot.dead)
                self.assertTrue(primary.stopped)
                self.assertEqual(pool._slots, [])  # pylint: disable=protected-access
                await pool.close()

        asyncio.run(_run())

    def test_fetch_integration_with_budget_waits_and_records_speed(self):
        client = _FakeClient(max_concurrent_transmissions=4)
        gate = asyncio.Event()
        calls: list[int] = []

        async def handler(_session, offset, _limit):
            calls.append(offset)
            if offset == 0:
                await gate.wait()
            return raw.types.upload.File(
                type=raw.types.storage.FileUnknown(),
                mtime=0,
                bytes=b"B" * fd.CHUNK_SIZE,
            )

        session = _FakeSession(handler=handler)

        async def fake_get_session(cli, dc_id):
            cli.media_sessions[dc_id] = session
            return session

        async def _run():
            fd.set_transport_config(download_byte_budget_mb=1)
            with mock.patch.object(
                fd, "get_session", side_effect=fake_get_session
            ), mock.patch.object(
                fd, "Session", side_effect=lambda *_a, **_kw: _FakeSession(handler)
            ):
                budget = fd.get_download_byte_budget(client)
                estimator = fd.get_speed_estimator(client)
                first = asyncio.create_task(
                    fd._fetch_chunk_with_failover(  # pylint: disable=protected-access
                        client,
                        fd.build_input_file_location(_doc_file_id()),
                        {"dc_id": 2},
                        0,
                        4,
                        5.0,
                        1,
                        request_bytes=fd.CHUNK_SIZE,
                        estimator=estimator,
                    )
                )
                await asyncio.sleep(0.01)
                second = asyncio.create_task(
                    fd._fetch_chunk_with_failover(  # pylint: disable=protected-access
                        client,
                        fd.build_input_file_location(_doc_file_id()),
                        {"dc_id": 2},
                        fd.CHUNK_SIZE,
                        4,
                        5.0,
                        1,
                        request_bytes=fd.CHUNK_SIZE,
                        estimator=estimator,
                    )
                )
                await asyncio.sleep(0.02)
                snap = budget.snapshot()
                self.assertEqual(snap["buckets"][0]["used_bytes"], fd.CHUNK_SIZE)
                self.assertEqual(snap["buckets"][0]["waiting"], 1)
                self.assertEqual(calls, [0])
                gate.set()
                data1, data2 = await asyncio.gather(first, second)
                self.assertEqual(len(data1), fd.CHUNK_SIZE)
                self.assertEqual(len(data2), fd.CHUNK_SIZE)
                self.assertEqual(budget.snapshot()["buckets"][0]["used_bytes"], 0)
                self.assertGreater(estimator.get_bitrate(), 0)

        asyncio.run(_run())

    def test_transport_status_exposes_budget_pacing_speed_and_restores(self):
        orig = fd.get_transport_config()
        try:
            fd.set_transport_config(
                download_byte_budget_mb=16,
                download_small_bucket=False,
                download_pacing_ms=50,
            )
            status = fd.get_transport_status()
            self.assertTrue(status["download_budget"]["enabled"])
            self.assertEqual(status["download_budget"]["limit_bytes"], 16 * 1024 * 1024)
            self.assertFalse(status["download_budget"]["small_bucket"])
            self.assertTrue(status["pacing"]["enabled"])
            self.assertEqual(status["pacing"]["initial_ms"], 50)
            self.assertIn("bitrate_bps", status["speed"])
        finally:
            fd.set_transport_config(**orig)


class AccountPoolPremiumTestCase(unittest.TestCase):
    def test_premium_inferred_and_reported(self):
        pool = ap.AccountPool()
        premium_client = SimpleNamespace(me=SimpleNamespace(is_premium=True))
        free_client = SimpleNamespace(me=SimpleNamespace(is_premium=False))
        pool.register("premium", premium_client)
        pool.register("free", free_client)
        snap = {item["account_id"]: item for item in pool.snapshot()}
        self.assertTrue(snap["premium"]["is_premium"])
        self.assertEqual(snap["premium"]["byte_budget_mb"], 16)
        self.assertFalse(snap["free"]["is_premium"])
        self.assertEqual(snap["free"]["byte_budget_mb"], 2)


class DownloadBudgetHotConfigTestCase(unittest.TestCase):
    def test_small_bucket_toggle_keeps_release_target(self):
        budget = DownloadByteBudget(1024 * 1024)

        async def _run():
            self.assertTrue(await budget.acquire(dc_id=2, size_bytes=1024, small=True))
            self.assertEqual(
                budget.snapshot()["buckets"][0]["small"], True  # noqa: E712
            )
            budget.set_limit(1024 * 1024, small_bucket=False)
            budget.release(dc_id=2, size_bytes=1024, small=True)
            snap = budget.snapshot()
            self.assertEqual(snap["buckets"][0]["used_bytes"], 0)
            self.assertEqual(snap["buckets"][0]["small"], True)  # noqa: E712

        asyncio.run(_run())

    def test_limit_shrink_wakes_oversized_waiter_instead_of_deadlock(self):
        budget = DownloadByteBudget(1024)

        async def _run():
            self.assertTrue(await budget.acquire(dc_id=2, size_bytes=1024))
            waiter = asyncio.create_task(budget.acquire(dc_id=2, size_bytes=1024))
            await asyncio.sleep(0)
            self.assertFalse(waiter.done())
            budget.set_limit(512)
            self.assertFalse(await asyncio.wait_for(waiter, timeout=0.5))
            self.assertEqual(budget.snapshot()["buckets"][0]["waiting"], 0)
            budget.release(dc_id=2, size_bytes=1024)
            self.assertEqual(budget.snapshot()["buckets"][0]["used_bytes"], 0)

        asyncio.run(_run())
