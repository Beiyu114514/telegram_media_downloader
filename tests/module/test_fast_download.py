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

        with tempfile.TemporaryDirectory() as tmp:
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

        with tempfile.TemporaryDirectory() as tmp:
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
        delays = {0: 0.08, 1: 0.04, 2: 0.01}

        async def handler(_session, offset, _limit):
            idx = offset // fd.CHUNK_SIZE
            await asyncio.sleep(delays.get(idx, 0.01))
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
        self.assertEqual([idx for idx, _ in out], [2, 1, 0])
        self.assertEqual(dict(out)[2], 256)
