"""Tests for module.fast_download pooled, pipelined MTProto downloads."""

from __future__ import annotations

import asyncio
import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

import pyrogram
from pyrogram import raw
from pyrogram.errors import (
    FileMigrate,
    FileReferenceExpired,
    FloodWait,
)
from pyrogram.file_id import FileId, FileType, ThumbnailSource

from module import fast_download as fd
from module import resumable_download as rd


class _FakeSession:
    def __init__(self, handler=None, *, auth_key: bytes = b"k" * 256, test_mode=False):
        self.handler = handler
        self.auth_key = auth_key
        self.test_mode = test_mode
        self.started = False
        self.stopped = False
        self.calls: list[tuple[int, int]] = []
        self.connection = None

    async def start(self):
        self.started = True

    async def stop(self):
        self.stopped = True

    async def send(self, query, timeout=20.0):
        del timeout
        offset = int(query.offset)
        limit = int(query.limit)
        self.calls.append((offset, limit))
        if self.handler is not None:
            return await self.handler(self, offset, limit)
        return raw.types.upload.File(
            type=raw.types.storage.FileUnknown(),
            mtime=0,
            bytes=b"A" * limit,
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


class _FakeFileIdWrapper:
    @staticmethod
    def decode(_value: str) -> FileId:
        return _doc_file_id(dc_id=2)


class FastDownloadTestCase(unittest.TestCase):
    def tearDown(self):
        asyncio.run(fd.close_all_pools())

    def test_effective_dc_pool_size_and_crypto_executor(self):
        self.assertEqual(fd.effective_dc_pool_size(1), 2)
        self.assertEqual(fd.effective_dc_pool_size(5), 5)
        self.assertEqual(fd.effective_dc_pool_size(50), fd.MAX_DC_POOL_SIZE)

        prev_exec = pyrogram.crypto_executor
        prev_workers = fd._configured_crypto_workers  # pylint: disable=protected-access
        try:
            workers = fd.configure_pyrogram_crypto_executor(4)
            self.assertEqual(workers, 4)
            exec_one = pyrogram.crypto_executor
            self.assertEqual(fd.configure_pyrogram_crypto_executor(4), 4)
            self.assertIs(pyrogram.crypto_executor, exec_one)
        finally:
            if pyrogram.crypto_executor is not prev_exec:
                pyrogram.crypto_executor.shutdown(wait=False)
            pyrogram.crypto_executor = prev_exec
            fd._configured_crypto_workers = (  # pylint: disable=protected-access
                prev_workers
            )

    def test_build_input_file_location_variants(self):
        doc_loc = fd.build_input_file_location(_doc_file_id())
        self.assertIsInstance(doc_loc, raw.types.InputDocumentFileLocation)

        photo_loc = fd.build_input_file_location(
            FileId(
                file_type=FileType.PHOTO,
                dc_id=2,
                media_id=11,
                access_hash=22,
                file_reference=b"\x03",
                thumbnail_size="y",
            )
        )
        self.assertIsInstance(photo_loc, raw.types.InputPhotoFileLocation)

        chat_photo_loc = fd.build_input_file_location(
            FileId(
                file_type=FileType.CHAT_PHOTO,
                dc_id=2,
                media_id=99,
                access_hash=0,
                chat_id=-1001234567890,
                chat_access_hash=777,
                thumbnail_source=ThumbnailSource.CHAT_PHOTO_BIG,
            )
        )
        self.assertIsInstance(chat_photo_loc, raw.types.InputPeerPhotoFileLocation)
        self.assertIsInstance(chat_photo_loc.peer, raw.types.InputPeerChannel)
        self.assertTrue(chat_photo_loc.big)

    def test_pool_grows_lazily_and_invalidates_dead_primary_session(self):
        client = _FakeClient(max_concurrent_transmissions=3)
        primary = _FakeSession()
        extra_sessions: list[_FakeSession] = []

        async def fake_get_session(cli, dc_id):
            cli.media_sessions[dc_id] = primary
            return primary

        def fake_session_ctor(*_args, **_kwargs):
            s = _FakeSession()
            extra_sessions.append(s)
            return s

        async def _run():
            pool = fd._DCSessionPool(  # pylint: disable=protected-access
                client, dc_id=2, max_size=3
            )
            with mock.patch.object(
                fd, "get_session", side_effect=fake_get_session
            ), mock.patch.object(fd, "Session", side_effect=fake_session_ctor):
                s1 = await pool.acquire()
                s2 = await pool.acquire()
                s3 = await pool.acquire()
                self.assertIs(s1.session, primary)
                self.assertEqual(len(extra_sessions), 2)
                self.assertIs(s2.session, extra_sessions[0])
                self.assertIs(s3.session, extra_sessions[1])
                await pool.invalidate(s1)
                self.assertNotIn(2, client.media_sessions)
                await pool.release(s2)
                await pool.release(s3)
                await pool.close()
                await asyncio.sleep(0)

        asyncio.run(_run())
        self.assertTrue(primary.stopped)
        self.assertTrue(all(s.stopped for s in extra_sessions))

    def test_pipelined_chunks_yield_in_order_and_cancel_on_early_exit(self):
        client = _FakeClient(max_concurrent_transmissions=4)
        in_flight = 0
        max_in_flight = 0
        delays = {0: 0.06, 1: 0.03, 2: 0.01}

        async def handler(_session, offset, _limit):
            nonlocal in_flight, max_in_flight
            idx = offset // fd.CHUNK_SIZE
            in_flight += 1
            max_in_flight = max(max_in_flight, in_flight)
            try:
                await asyncio.sleep(delays.get(idx, 0.01))
                payload = bytes([65 + idx]) * (fd.CHUNK_SIZE if idx < 2 else 512)
                return raw.types.upload.File(
                    type=raw.types.storage.FileUnknown(),
                    mtime=0,
                    bytes=payload,
                )
            finally:
                in_flight -= 1

        primary = _FakeSession(handler=handler)

        async def fake_get_session(cli, dc_id):
            cli.media_sessions[dc_id] = primary
            return primary

        async def _run():
            with mock.patch.object(
                fd, "get_session", side_effect=fake_get_session
            ), mock.patch.object(
                fd, "Session", side_effect=lambda *_a, **_kw: _FakeSession(handler)
            ):
                chunks = [
                    chunk
                    async for chunk in fd.iter_file_chunks_pipelined(
                        client,
                        _doc_file_id(dc_id=2),
                        expected_size=2 * fd.CHUNK_SIZE + 512,
                        pipeline_depth=3,
                    )
                ]
                return chunks

        chunks = asyncio.run(_run())
        self.assertEqual(len(chunks), 3)
        self.assertEqual(chunks[0][0:1], b"A")
        self.assertEqual(chunks[1][0:1], b"B")
        self.assertEqual(chunks[2][0:1], b"C")
        self.assertEqual(len(chunks[2]), 512)
        self.assertGreaterEqual(max_in_flight, 2)

    def test_failover_migrate_flood_and_cdn_redirect(self):
        client = _FakeClient(max_concurrent_transmissions=2)
        attempts = {"count": 0}

        async def fail_then_ok(_session, _offset, _limit):
            attempts["count"] += 1
            if attempts["count"] == 1:
                raise TimeoutError("Request timed out")
            return raw.types.upload.File(
                type=raw.types.storage.FileUnknown(),
                mtime=0,
                bytes=b"OK",
            )

        bad_primary = _FakeSession(handler=fail_then_ok)
        good_secondary = _FakeSession(handler=fail_then_ok)

        async def fake_get_session(cli, dc_id):
            s = bad_primary if dc_id == 2 else good_secondary
            cli.media_sessions[dc_id] = s
            return s

        async def _run_failover():
            with mock.patch.object(
                fd, "get_session", side_effect=fake_get_session
            ), mock.patch.object(fd, "RETRY_BACKOFF_SECONDS", (0.0,)):
                return await fd._fetch_chunk_with_failover(  # pylint: disable=protected-access
                    client,
                    fd.build_input_file_location(_doc_file_id(2)),
                    {"dc_id": 2},
                    0,
                    2,
                    1.0,
                    2,
                )

        self.assertEqual(asyncio.run(_run_failover()), b"OK")
        self.assertEqual(attempts["count"], 2)

        async def _run_migrate():
            seen_dcs: list[int] = []

            async def mig_get(cli, dc_id):
                seen_dcs.append(dc_id)

                async def h(_s, _o, _l):
                    if dc_id == 2:
                        raise FileMigrate(value=4)
                    return raw.types.upload.File(
                        type=raw.types.storage.FileUnknown(),
                        mtime=0,
                        bytes=b"DC4",
                    )

                s = _FakeSession(handler=h)
                cli.media_sessions[dc_id] = s
                return s

            with mock.patch.object(fd, "get_session", side_effect=mig_get):
                data = await fd._fetch_chunk_with_failover(  # pylint: disable=protected-access
                    _FakeClient(2),
                    fd.build_input_file_location(_doc_file_id(2)),
                    {"dc_id": 2},
                    0,
                    2,
                    1.0,
                    2,
                )
            return data, seen_dcs

        mig_data, seen_dcs = asyncio.run(_run_migrate())
        self.assertEqual(mig_data, b"DC4")
        self.assertEqual(seen_dcs, [2, 4])

        async def _run_flood():
            async def flood_get(cli, dc_id):
                async def h(_s, _o, _l):
                    raise FloodWait(value=12)

                s = _FakeSession(handler=h)
                cli.media_sessions[dc_id] = s
                return s

            with mock.patch.object(fd, "get_session", side_effect=flood_get):
                await fd._fetch_chunk_with_failover(  # pylint: disable=protected-access
                    _FakeClient(2),
                    fd.build_input_file_location(_doc_file_id(2)),
                    {"dc_id": 2},
                    0,
                    2,
                    1.0,
                    2,
                )

        with self.assertRaises(FloodWait):
            asyncio.run(_run_flood())

    def test_resumable_falls_back_on_cdn_redirect_and_handles_expired_ref(self):
        class _FallbackClient:
            def __init__(self, payload: bytes):
                self.payload = payload
                self.offsets: list[int] = []

            async def get_file(self, _file_id, file_size=0, offset=0):
                del file_size
                self.offsets.append(offset)
                start = offset * rd.CHUNK_SIZE
                for pos in range(start, len(self.payload), rd.CHUNK_SIZE):
                    yield self.payload[pos : pos + rd.CHUNK_SIZE]

        payload = b"X" * rd.CHUNK_SIZE + b"Y" * 128
        client = _FallbackClient(payload)
        media = SimpleNamespace(file_id="FID")

        async def cdn_gen(*_args, **_kwargs):
            yield 0, b"X" * rd.CHUNK_SIZE
            raise fd.CdnRedirectError("redirect")

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            target = os.path.join(tmp, "cdn.bin")
            with mock.patch.object(rd, "FileId", _FakeFileIdWrapper), mock.patch.object(
                fd, "iter_file_chunks_unordered", side_effect=cdn_gen
            ):
                outcome = asyncio.run(
                    rd.download_media_resumable(
                        client,
                        media,
                        target,
                        expected_size=len(payload),
                        use_fast_pool=True,
                    )
                )
            self.assertEqual(outcome.status, rd.ResumableDownloadResult.COMPLETED)
            self.assertEqual(client.offsets, [1])
            with open(target, "rb") as fh:
                self.assertEqual(fh.read(), payload)

        async def expired_gen(*_args, **_kwargs):
            yield 0, b"X" * rd.CHUNK_SIZE
            raise FileReferenceExpired()

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            target2 = os.path.join(tmp, "expired.bin")
            with mock.patch.object(rd, "FileId", _FakeFileIdWrapper), mock.patch.object(
                fd, "iter_file_chunks_unordered", side_effect=expired_gen
            ):
                outcome2 = asyncio.run(
                    rd.download_media_resumable(
                        _FallbackClient(payload),
                        media,
                        target2,
                        expected_size=len(payload),
                        use_fast_pool=True,
                    )
                )
            self.assertEqual(outcome2.status, rd.ResumableDownloadResult.TRUNCATED)
            self.assertEqual(outcome2.bytes_written, rd.CHUNK_SIZE)

    def test_aimd_backoff_on_flood_and_timeouts_and_gradual_recovery(self):
        ctrl = fd.AdaptivePipelineController(
            base_depth=4, min_depth=1, timeout_threshold=2, recovery_chunks=3
        )
        self.assertEqual(ctrl.effective_depth(10, 8), 4)
        # Single timeout does not back off yet; second consecutive timeout halves.
        self.assertEqual(ctrl.on_timeout(), 4)
        self.assertEqual(ctrl.on_timeout(), 2)
        # FloodWait halves again down to 1.
        self.assertEqual(ctrl.on_flood_wait(15), 1)
        # 3 consecutive healthy chunks recover +1.
        ctrl.on_chunk_success()
        ctrl.on_chunk_success()
        self.assertEqual(ctrl.snapshot()["current_depth"], 1)
        self.assertEqual(ctrl.on_chunk_success(), 2)

    def test_iter_file_chunks_unordered_yields_as_completed(self):
        client = _FakeClient(max_concurrent_transmissions=4)
        order_events = [asyncio.Event() for _ in range(3)]

        async def handler(_session, offset, _limit):
            idx = offset // fd.CHUNK_SIZE
            if idx == 2:
                order_events[2].set()
            elif idx == 1:
                await order_events[2].wait()
                order_events[1].set()
            else:
                await order_events[1].wait()
                order_events[0].set()
            size = fd.CHUNK_SIZE if idx < 2 else 256
            return raw.types.upload.File(
                type=raw.types.storage.FileUnknown(),
                mtime=0,
                bytes=bytes([65 + idx]) * size,
            )

        primary = _FakeSession(handler=handler)

        async def fake_get_session(cli, dc_id):
            cli.media_sessions[dc_id] = primary
            return primary

        async def _run():
            with mock.patch.object(
                fd, "get_session", side_effect=fake_get_session
            ), mock.patch.object(
                fd, "Session", side_effect=lambda *_a, **_kw: _FakeSession(handler)
            ):
                return [
                    (idx, len(chunk))
                    async for idx, chunk in fd.iter_file_chunks_unordered(
                        client,
                        _doc_file_id(dc_id=2),
                        expected_size=2 * fd.CHUNK_SIZE + 256,
                        chunk_indices=[0, 1, 2],
                        pipeline_depth=3,
                    )
                ]

        out = asyncio.run(_run())
        self.assertEqual(out[0][0], 2)
        self.assertEqual({idx for idx, _ in out}, {0, 1, 2})
        self.assertEqual(dict(out)[2], 256)

    def test_resilient_session_429_backoff_and_wakes_pending_waiters(self):
        flood_delays: list[float] = []
        packet_429 = (-429).to_bytes(4, "little", signed=True)
        fake_conn = SimpleNamespace(
            recv=mock.AsyncMock(return_value=packet_429),
            close=mock.AsyncMock(),
        )
        fake_client = SimpleNamespace(disconnect_handler=None)

        async def _run():
            session = fd.ResilientSession(
                fake_client,
                dc_id=2,
                auth_key=b"k" * 256,
                test_mode=False,
                is_media=True,
                on_transport_flood=flood_delays.append,
            )
            session.connection = fake_conn
            session.is_started.set()
            waiter = SimpleNamespace(event=asyncio.Event(), value=None)
            session.results[1] = waiter

            with mock.patch.object(
                fd.random, "uniform", return_value=1.0
            ), mock.patch.object(
                session, "restart", new=mock.AsyncMock()
            ) as restart_mock:
                await session.recv_worker()
                self.assertTrue(waiter.event.is_set())
                self.assertIsNotNone(
                    session._restart_task
                )  # pylint: disable=protected-access
                await session._restart_task  # pylint: disable=protected-access
                restart_mock.assert_awaited_once()

                # Second -429 immediately escalates exponential backoff (2s -> 4s).
                session._restart_task = None  # pylint: disable=protected-access
                await session.recv_worker()
                await session._restart_task  # pylint: disable=protected-access
                await session.stop()

        asyncio.run(_run())
        self.assertEqual(flood_delays, [2.0, 4.0])

    def test_resilient_session_mark_closing_prevents_orphan_restart(self):
        fake_client = SimpleNamespace(disconnect_handler=None)
        fake_conn = SimpleNamespace(close=mock.AsyncMock())

        async def _run():
            session = fd.ResilientSession(
                fake_client,
                dc_id=2,
                auth_key=b"k" * 256,
                test_mode=False,
                is_media=True,
            )
            session.connection = fake_conn
            session.is_started.set()
            session._pending_restart_delay = 60.0  # pylint: disable=protected-access

            with mock.patch.object(
                session, "start", new=mock.AsyncMock()
            ) as start_mock:
                session._schedule_restart()  # pylint: disable=protected-access
                await asyncio.sleep(0)
                # Closing during backoff must cancel restart promptly without calling start().
                await asyncio.wait_for(session.stop(), timeout=1.0)
                start_mock.assert_not_called()
                self.assertTrue(session._closing)  # pylint: disable=protected-access

                # Subsequent restart() call after close is a strict no-op.
                await session.restart()
                start_mock.assert_not_called()

        asyncio.run(_run())
        fake_conn.close.assert_awaited()

    def test_resilient_session_start_retries_with_backoff_and_caps(self):
        recorded_delays: list[float] = []
        fake_conn = SimpleNamespace(
            connect=mock.AsyncMock(side_effect=OSError("reset")),
            close=mock.AsyncMock(),
        )
        fake_client = SimpleNamespace(
            connection_factory=lambda **_kwargs: fake_conn,
            ipv6=False,
            proxy=None,
            protocol_factory=None,
            disconnect_handler=None,
        )

        async def _fake_backoff(delay: float) -> bool:
            recorded_delays.append(delay)
            return False

        async def _run():
            session = fd.ResilientSession(
                fake_client,
                dc_id=2,
                auth_key=b"k" * 256,
                test_mode=False,
                is_media=True,
                start_timeout=10,
                max_start_retries=3,
            )
            with mock.patch.object(session, "_wait_backoff", side_effect=_fake_backoff):
                with self.assertRaises(OSError):
                    await session.start()

        asyncio.run(_run())
        self.assertEqual(fake_conn.connect.await_count, 3)
        self.assertEqual(recorded_delays, [1.0, 2.0])

    def test_resilient_session_ping_worker_skips_restart_when_closing(self):
        fake_client = SimpleNamespace(disconnect_handler=None)

        async def _run():
            session = fd.ResilientSession(
                fake_client,
                dc_id=2,
                auth_key=b"k" * 256,
                test_mode=False,
                is_media=True,
            )
            session.PING_INTERVAL = 0.01

            async def send_and_close(*_args, **_kwargs):
                session.mark_closing()
                raise OSError("boom")

            with mock.patch.object(
                session, "send", side_effect=send_and_close
            ), mock.patch.object(session, "_schedule_restart") as sched_mock:
                await session.ping_worker()
                sched_mock.assert_not_called()

        asyncio.run(_run())

    def test_pool_flood_cooldown_blocks_growth_and_mark_all_closing(self):
        client = _FakeClient(max_concurrent_transmissions=3)
        primary = _FakeSession()
        primary.mark_closing = mock.Mock()
        extra_sessions: list[_FakeSession] = []

        async def fake_get_session(cli, dc_id):
            cli.media_sessions[dc_id] = primary
            return primary

        def fake_session_ctor(*_args, **_kwargs):
            s = _FakeSession()
            s.mark_closing = mock.Mock()
            extra_sessions.append(s)
            return s

        async def _run():
            aimd = fd.get_aimd_controller(client, base_depth=4)
            pool, _ = fd._get_pool_and_semaphore(  # pylint: disable=protected-access
                client, dc_id=2, max_transmissions=3
            )
            with mock.patch.object(
                fd, "get_session", side_effect=fake_get_session
            ), mock.patch.object(fd, "Session", side_effect=fake_session_ctor):
                s1 = await pool.acquire()
                self.assertIs(s1.session, primary)
                pool.record_transport_flood(30.0)
                self.assertLess(aimd.snapshot()["current_depth"], 4)
                # While cooling down, pool must NOT spawn an extra socket.
                s2 = await pool.acquire()
                self.assertIs(s2.session, primary)
                self.assertEqual(extra_sessions, [])
                fd.mark_all_pools_closing()
                primary.mark_closing.assert_called_once()
                await pool.release(s1)
                await pool.release(s2)

        asyncio.run(_run())

    def test_pool_upgrades_stock_primary_session_to_resilient(self):
        client = _FakeClient(max_concurrent_transmissions=2)
        stock_primary = object.__new__(
            fd._STOCK_SESSION
        )  # pylint: disable=protected-access
        stock_primary.auth_key = b"k" * 256
        stock_primary.test_mode = False
        stock_primary.connection = None
        stock_primary.stop = mock.AsyncMock()
        stock_primary.is_started = asyncio.Event()

        async def fake_get_session(cli, dc_id):
            cli.media_sessions[dc_id] = stock_primary
            return stock_primary

        async def _run():
            pool = fd._DCSessionPool(  # pylint: disable=protected-access
                client, dc_id=2, max_size=2
            )
            with mock.patch.object(
                fd, "get_session", side_effect=fake_get_session
            ), mock.patch.object(
                fd.ResilientSession, "start", new=mock.AsyncMock()
            ) as res_start:
                slot = await pool.acquire()
                self.assertIsInstance(slot.session, fd.ResilientSession)
                self.assertIs(client.media_sessions[2], slot.session)
                res_start.assert_awaited_once()
                stock_primary.stop.assert_awaited_once()
                await pool.release(slot)
                await pool.close()

        asyncio.run(_run())


class Batch2TransportHardeningTestCase(unittest.TestCase):
    def tearDown(self):
        asyncio.run(fd.close_all_pools())

    def test_adaptive_base_depth_hot_update_keeps_state_consistent(self):
        ctrl = fd.AdaptivePipelineController(base_depth=4)
        ctrl.set_base_depth(16)
        self.assertEqual(ctrl.snapshot()["current_depth"], 16)
        ctrl.on_flood_wait()
        self.assertEqual(ctrl.snapshot()["current_depth"], 8)
        ctrl.set_base_depth(32)
        self.assertEqual(ctrl.snapshot()["current_depth"], 8)
        ctrl.set_base_depth(2)
        self.assertEqual(ctrl.snapshot()["current_depth"], 2)

    def test_send_cancel_during_write_drops_result_entry(self):
        async def _run():
            client = SimpleNamespace(disconnect_handler=None)
            session = fd.ResilientSession(client, 2, b"k" * 256, False, is_media=True)
            session.connection = SimpleNamespace(
                send=mock.AsyncMock(side_effect=asyncio.CancelledError())
            )
            with self.assertRaises(asyncio.CancelledError):
                await session.send(raw.functions.Ping(ping_id=0))
            self.assertEqual(session.results, {})

        asyncio.run(_run())

    def test_recv_disconnect_wakes_connection_error_before_restart(self):
        async def _run():
            client = SimpleNamespace(disconnect_handler=None)
            session = fd.ResilientSession(client, 2, b"k" * 256, False, is_media=True)
            session.connection = SimpleNamespace(
                recv=mock.AsyncMock(return_value=None),
                close=mock.AsyncMock(),
            )
            session.is_started.set()
            result = SimpleNamespace(event=asyncio.Event(), value=None)
            session.results[1] = result
            with mock.patch.object(session, "restart", new=mock.AsyncMock()):
                await session.recv_worker()
                self.assertIsInstance(result.value, ConnectionError)
                self.assertFalse(session.is_started.is_set())
                await session._restart_task

        asyncio.run(_run())

    def test_cdn_pool_close_stops_primary_slot(self):
        async def _run():
            session = _FakeSession()
            pool = fd._DCSessionPool(  # pylint: disable=protected-access
                SimpleNamespace(), 2, 1, is_cdn=True
            )
            pool._slots.append(  # pylint: disable=protected-access
                fd._SessionSlot(
                    session, is_primary=True
                )  # pylint: disable=protected-access
            )
            await pool.close()
            self.assertTrue(session.stopped)

        asyncio.run(_run())

    def test_import_dc_authorization_stops_session_on_error(self):
        async def _run():
            client = SimpleNamespace(invoke=mock.AsyncMock(side_effect=OSError("boom")))
            pool = fd._DCSessionPool(client, 3, 1)  # pylint: disable=protected-access
            session = SimpleNamespace(stop=mock.AsyncMock())
            with self.assertRaises(OSError):
                await pool._import_dc_authorization(
                    session
                )  # pylint: disable=protected-access
            session.stop.assert_awaited_once()

        asyncio.run(_run())

    def test_unordered_empty_high_chunk_does_not_truncate_lower_chunks(self):
        client = _FakeClient(max_concurrent_transmissions=2)

        async def _fake_fetch(_cli, _loc, _dc, offset, *_a, **_kw):
            idx = offset // fd.CHUNK_SIZE
            if idx == 1:
                return b""
            await asyncio.sleep(0.05)
            return b"A" * fd.CHUNK_SIZE

        async def _run():
            out: list[int] = []
            with mock.patch.object(
                fd, "_fetch_chunk_with_failover", side_effect=_fake_fetch
            ):
                async for idx, _chunk in fd.iter_file_chunks_unordered(
                    client,
                    _doc_file_id(dc_id=2),
                    expected_size=2 * fd.CHUNK_SIZE,
                    chunk_indices=[0, 1],
                    pipeline_depth=2,
                ):
                    out.append(idx)
            return out

        self.assertEqual(asyncio.run(_run()), [0])
