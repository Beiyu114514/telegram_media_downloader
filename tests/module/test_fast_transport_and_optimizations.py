"""Tests for Phases 0-3 download speed optimizations and transport data plane."""

from __future__ import annotations

import asyncio
import hashlib
import os
import stat
import tempfile
import unittest
from io import BytesIO
from types import SimpleNamespace
from unittest import mock

import pyrogram
import tgcrypto
from pyrogram import raw
from pyrogram.connection.transport.tcp import (
    TCPAbridged,
    TCPAbridgedO,
    TCPFull,
    TCPIntermediate,
    TCPIntermediateO,
)
from pyrogram.crypto import aes, mtproto
from pyrogram.errors import FileReferenceExpired, FloodWait, SecurityCheckMismatch
from pyrogram.file_id import FileId, FileType
from pyrogram.raw.core import Long, Message

import media_downloader
from module import (
    account_pool,
)
from module import bot as bot_module
from module import dm_intake
from module import download_stat as ds
from module import fast_download as fd
from module import fast_transport as ft
from module import resumable_download as rd
from module import task_store
from module.app import Application, DownloadStatus, TaskNode
from module.pyrogram_extension import HookClient


def _pack_incoming_mtproto(
    body_obj,
    *,
    auth_key: bytes,
    auth_key_id: bytes,
    session_id: bytes,
    msg_id: int = 1003,
    seq_no: int = 1,
    salt: int = 12345678,
) -> bytes:
    raw_body = body_obj.write()
    msg_obj = Message(body=body_obj, msg_id=msg_id, seq_no=seq_no, length=len(raw_body))
    raw_data = Long(salt) + session_id + msg_obj.write()
    pad = os.urandom(-(len(raw_data) + 12) % 16 + 12)
    plain = raw_data + pad
    msg_key = hashlib.sha256(auth_key[96:128] + plain).digest()[8:24]
    aes_key, aes_iv = mtproto.kdf(auth_key, msg_key, False)
    return auth_key_id + msg_key + tgcrypto.ige256_encrypt(plain, aes_key, aes_iv)


class Phase0ControlPlaneOptimizationsTestCase(unittest.TestCase):
    """Verify lazy fetch_message, zero sleep(0.5), small-file fast path, and O(1) bitmap."""

    def test_lazy_fetch_message_skips_upfront_rpc_and_no_post_download_sleep(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            prev_save = media_downloader.app.save_path
            prev_temp = media_downloader.app.temp_save_path
            media_downloader.app.save_path = tmp
            media_downloader.app.temp_save_path = os.path.join(tmp, "temp")
            try:
                doc = SimpleNamespace(
                    file_id="FID_FRESH",
                    file_unique_id="uid-fresh",
                    file_size=512,
                    file_name="pic.jpg",
                    mime_type="image/jpeg",
                )
                msg = SimpleNamespace(
                    id=701,
                    chat=SimpleNamespace(id=1234, title="Room"),
                    date=None,
                    caption="",
                    caption_entities=None,
                    media_group_id=None,
                    media=True,
                    document=doc,
                    photo=None,
                    video=None,
                    audio=None,
                    voice=None,
                    video_note=None,
                )

                class _DirectClient:
                    async def download_media(self, _m, file_name=None, **_kw):
                        os.makedirs(os.path.dirname(file_name), exist_ok=True)
                        with open(file_name, "wb") as fh:
                            fh.write(b"X" * 512)
                        return file_name

                sleep_calls: list[float] = []

                async def _spy_sleep(sec):
                    sleep_calls.append(sec)

                with mock.patch(
                    "media_downloader._safe_fetch_message",
                    new=mock.AsyncMock(side_effect=AssertionError("must not refetch")),
                ) as fetch_mock, mock.patch.object(
                    media_downloader.asyncio, "sleep", side_effect=_spy_sleep
                ):
                    status, path = asyncio.run(
                        media_downloader.download_media(
                            _DirectClient(),
                            msg,
                            ["document"],
                            {"document": ["all"]},
                            TaskNode(chat_id=1234, task_id=1),
                        )
                    )
                self.assertEqual(status, DownloadStatus.SuccessDownload)
                self.assertTrue(path and os.path.exists(path))
                fetch_mock.assert_not_awaited()
                self.assertNotIn(0.5, sleep_calls)

                # Re-downloading an already existing file also skips upfront fetch_message.
                with mock.patch(
                    "media_downloader._safe_fetch_message",
                    new=mock.AsyncMock(side_effect=AssertionError("must not refetch")),
                ) as fetch_mock2:
                    status2, _ = asyncio.run(
                        media_downloader.download_media(
                            _DirectClient(),
                            msg,
                            ["document"],
                            {"document": ["all"]},
                            TaskNode(chat_id=1234, task_id=2),
                        )
                    )
                self.assertEqual(status2, DownloadStatus.SkipDownload)
                fetch_mock2.assert_not_awaited()
            finally:
                media_downloader.app.save_path = prev_save
                media_downloader.app.temp_save_path = prev_temp

    def test_expired_file_ref_refreshes_immediately_without_60s_backoff(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            prev_save = media_downloader.app.save_path
            prev_temp = media_downloader.app.temp_save_path
            media_downloader.app.save_path = tmp
            media_downloader.app.temp_save_path = os.path.join(tmp, "temp")
            try:
                doc = SimpleNamespace(
                    file_id="FID_OLD",
                    file_unique_id="uid-exp",
                    file_size=1024,
                    file_name="clip.mp4",
                    mime_type="video/mp4",
                )
                msg = SimpleNamespace(
                    id=702,
                    chat=SimpleNamespace(id=1235, title="Room"),
                    date=None,
                    caption="",
                    caption_entities=None,
                    media_group_id=None,
                    media=True,
                    document=doc,
                    photo=None,
                    video=None,
                    audio=None,
                    voice=None,
                    video_note=None,
                )

                class _ResumableStubClient:
                    async def get_file(self, *_a, **_kw):
                        yield b"A" * 1024

                outcomes = iter(
                    [
                        rd.ResumeOutcome(
                            status=rd.ResumableDownloadResult.TRUNCATED,
                            error="FileReferenceExpired",
                            file_ref_expired=True,
                        ),
                        rd.ResumeOutcome(
                            status=rd.ResumableDownloadResult.COMPLETED,
                            path=os.path.join(tmp, "temp", "Room", "702 - clip.mp4"),
                            bytes_written=1024,
                        ),
                    ]
                )

                async def _fake_resumable(_c, _m, target, **_kw):
                    out = next(outcomes)
                    if out.status == rd.ResumableDownloadResult.COMPLETED:
                        os.makedirs(os.path.dirname(target), exist_ok=True)
                        with open(target, "wb") as fh:
                            fh.write(b"A" * 1024)
                        out.path = target
                    return out

                with mock.patch.object(
                    rd, "download_media_resumable", side_effect=_fake_resumable
                ), mock.patch(
                    "media_downloader._safe_fetch_message",
                    new=mock.AsyncMock(return_value=msg),
                ) as refetch_mock, mock.patch(
                    "media_downloader.sleep_with_stop",
                    new=mock.AsyncMock(return_value=True),
                ) as sleep_mock:
                    status, _ = asyncio.run(
                        media_downloader.download_media(
                            _ResumableStubClient(),
                            msg,
                            ["document"],
                            {"document": ["all"]},
                            TaskNode(chat_id=1235, task_id=1),
                        )
                    )
                self.assertEqual(status, DownloadStatus.SuccessDownload)
                refetch_mock.assert_awaited_once()
                sleep_mock.assert_not_awaited()
            finally:
                media_downloader.app.save_path = prev_save
                media_downloader.app.temp_save_path = prev_temp

    def test_small_file_fast_path_skips_bitmap_fsync_and_pre_sql_write(self):
        payload = b"S" * 4096
        media = SimpleNamespace(file_id="FID_SMALL")
        flushed_calls: list[tuple[str, int]] = []

        async def fast_gen(*_a, **_kw):
            yield 0, payload

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            target = os.path.join(tmp, "photo.jpg")
            bmap_path = rd.resume_bitmap_path(rd.resume_part_path(target))
            with mock.patch.object(
                rd,
                "FileId",
                SimpleNamespace(
                    decode=lambda _v: FileId(
                        file_type=FileType.DOCUMENT,
                        dc_id=2,
                        media_id=1,
                        access_hash=2,
                    )
                ),
            ), mock.patch.object(
                fd, "iter_file_chunks_unordered", side_effect=fast_gen
            ), mock.patch.object(
                rd.os, "fsync", side_effect=AssertionError("must not fsync")
            ):
                outcome = asyncio.run(
                    rd.download_media_resumable(
                        SimpleNamespace(),
                        media,
                        target,
                        expected_size=len(payload),
                        on_chunk_flushed=lambda p, b: flushed_calls.append((p, b)),
                        use_fast_pool=True,
                    )
                )
            self.assertEqual(outcome.status, rd.ResumableDownloadResult.COMPLETED)
            self.assertEqual(outcome.bytes_written, len(payload))
            self.assertEqual(flushed_calls, [])
            self.assertFalse(os.path.exists(bmap_path))
            with open(target, "rb") as fh:
                self.assertEqual(fh.read(), payload)

    def test_chunk_bitmap_o1_counters_and_async_progress_persist(self):
        bm = rd.ChunkBitmap(3 * rd.CHUNK_SIZE + 100)
        self.assertEqual(bm.total_done_bytes(), 0)
        self.assertFalse(bm.is_complete())
        bm.mark(3)
        self.assertEqual(bm.total_done_bytes(), 100)
        bm.mark(3)  # idempotent
        self.assertEqual(bm.total_done_bytes(), 100)
        bm.mark_prefix(3)
        self.assertTrue(bm.is_complete())
        self.assertEqual(bm.total_done_bytes(), 3 * rd.CHUNK_SIZE + 100)

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            cfg_path = os.path.join(tmp, "config.yaml")
            data_path = os.path.join(tmp, "data.yaml")
            app_inst = Application(cfg_path, data_path, "test_app")
            app_inst.progress_save_interval = 0
            app_inst.progress_save_every = 1
            called = asyncio.Event()
            orig_update = app_inst.update_config

            def _fake_update(immediate: bool = True):
                del immediate
                called.set()

            app_inst.update_config = _fake_update  # type: ignore[method-assign]

            async def _run():
                app_inst._maybe_persist_progress()  # pylint: disable=protected-access
                await asyncio.wait_for(called.wait(), timeout=2.0)

            try:
                asyncio.run(_run())
            finally:
                app_inst.update_config = orig_update  # type: ignore[method-assign]
                app_inst.executor.shutdown(wait=False)
                app_inst.loop.close()


class Phase1ZeroCopyTransportTestCase(unittest.TestCase):
    """Verify FastTCPAbridged framing, unpack_fast security/equivalence, and replay set."""

    def test_wrap_protocol_factory_maps_all_stock_transports(self):
        self.assertIs(ft.wrap_protocol_factory(TCPAbridged), ft.FastTCPAbridged)
        self.assertIs(ft.wrap_protocol_factory(TCPAbridgedO), ft.FastTCPAbridgedO)
        self.assertIs(ft.wrap_protocol_factory(TCPIntermediate), ft.FastTCPIntermediate)
        self.assertIs(
            ft.wrap_protocol_factory(TCPIntermediateO), ft.FastTCPIntermediateO
        )
        self.assertIs(ft.wrap_protocol_factory(TCPFull), ft.FastTCPFull)
        self.assertGreaterEqual(ft.FAST_TCP_READ_TIMEOUT, fd.CHUNK_TIMEOUT_SECONDS)

        class _CustomProto:
            pass

        self.assertIs(ft.wrap_protocol_factory(_CustomProto), _CustomProto)

    def test_fast_tcp_abridged_segmented_loopback_transfer(self):
        wire = os.urandom(1024 * 1024)

        async def _run():
            async def srv_cb(reader, writer):
                magic = await reader.readexactly(1)
                self.assertEqual(magic, b"\xef")
                qlen = len(wire) // 4
                frame = b"\x7f" + qlen.to_bytes(3, "little") + wire
                for off in range(0, len(frame), 1448):
                    writer.write(frame[off : off + 1448])
                await writer.drain()
                writer.close()
                await writer.wait_closed()

            srv = await asyncio.start_server(srv_cb, "127.0.0.1", 0)
            port = srv.sockets[0].getsockname()[1]
            proto = ft.FastTCPAbridged(ipv6=False, proxy={})  # type: ignore[arg-type]
            await proto.connect(("127.0.0.1", port))
            got = await proto.recv()
            await proto.close()
            srv.close()
            await srv.wait_closed()
            return got

        self.assertEqual(asyncio.run(_run()), wire)

    def test_unpack_fast_matches_mtproto_and_enforces_security_checks(self):
        auth_key = os.urandom(256)
        auth_key_id = hashlib.sha1(auth_key).digest()[-8:]
        session_id = os.urandom(8)

        # Large upload.File (1 MiB), small upload.File (<253B), CdnFile, and RpcError
        for body in (
            raw.types.RpcResult(
                req_msg_id=11,
                result=raw.types.upload.File(
                    type=raw.types.storage.FileMp4(),
                    mtime=1700000000,
                    bytes=os.urandom(1024 * 1024),
                ),
            ),
            raw.types.RpcResult(
                req_msg_id=12,
                result=raw.types.upload.File(
                    type=raw.types.storage.FileJpeg(),
                    mtime=42,
                    bytes=b"tiny-jpeg",
                ),
            ),
            raw.types.RpcResult(
                req_msg_id=13,
                result=raw.types.upload.CdnFile(bytes=b"cdn-slice" * 64),
            ),
            raw.types.RpcResult(
                req_msg_id=14,
                result=raw.types.RpcError(error_code=420, error_message="FLOOD_WAIT_5"),
            ),
        ):
            pkt = _pack_incoming_mtproto(
                body,
                auth_key=auth_key,
                auth_key_id=auth_key_id,
                session_id=session_id,
            )
            ref = mtproto.unpack(BytesIO(pkt), session_id, auth_key, auth_key_id)
            got = ft.unpack_fast(pkt, session_id, auth_key, auth_key_id)
            self.assertEqual(got.msg_id, ref.msg_id)
            self.assertEqual(got.body.req_msg_id, ref.body.req_msg_id)
            self.assertEqual(type(got.body.result), type(ref.body.result))
            if hasattr(ref.body.result, "bytes"):
                self.assertEqual(got.body.result.bytes, ref.body.result.bytes)

        # Security check rejection: wrong auth_key_id, wrong session_id, tampered byte
        valid_pkt = _pack_incoming_mtproto(
            raw.types.Pong(msg_id=1, ping_id=0),
            auth_key=auth_key,
            auth_key_id=auth_key_id,
            session_id=session_id,
        )
        with self.assertRaises(SecurityCheckMismatch):
            ft.unpack_fast(
                b"\x00" * 8 + valid_pkt[8:], session_id, auth_key, auth_key_id
            )
        with self.assertRaises(SecurityCheckMismatch):
            ft.unpack_fast(valid_pkt, b"\x00" * 8, auth_key, auth_key_id)
        tampered = bytearray(valid_pkt)
        tampered[-1] ^= 0xFF
        with self.assertRaises(SecurityCheckMismatch):
            ft.unpack_fast(bytes(tampered), session_id, auth_key, auth_key_id)


class _WeakFakeClient:
    def __init__(self, max_concurrent_transmissions: int = 4, **extra):
        self.max_concurrent_transmissions = max_concurrent_transmissions
        self.media_sessions: dict = {}
        for k, v in extra.items():
            setattr(self, k, v)


class Phase2PipelinePoolDcCdnTestCase(unittest.TestCase):
    """Verify dc_options routing, 0600 DC key cache, pipeline refill, timeout isolation, CDN pool."""

    def tearDown(self):
        asyncio.run(fd.close_all_pools())
        ft.clear_dc_options()
        ft.clear_dc_auth_key_cache()

    def test_dc_options_routing_prefers_media_only_and_cdn_and_skips_tcpo(self):
        cfg = SimpleNamespace(
            dc_options=[
                SimpleNamespace(
                    id=5,
                    ip_address="91.108.56.200",
                    port=443,
                    ipv6=False,
                    media_only=True,
                    tcpo_only=True,
                    cdn=False,
                ),
                SimpleNamespace(
                    id=5,
                    ip_address="91.108.56.151",
                    port=443,
                    ipv6=False,
                    media_only=True,
                    tcpo_only=False,
                    cdn=False,
                ),
                SimpleNamespace(
                    id=5,
                    ip_address="91.108.56.152",
                    port=443,
                    ipv6=False,
                    media_only=True,
                    tcpo_only=False,
                    cdn=False,
                ),
                SimpleNamespace(
                    id=203,
                    ip_address="91.105.192.101",
                    port=443,
                    ipv6=False,
                    media_only=False,
                    tcpo_only=False,
                    cdn=True,
                ),
            ]
        )
        self.assertEqual(ft.update_dc_options(cfg, test_mode=False), 3)
        self.assertTrue(ft.has_dc_options(test_mode=False))
        # Round-robins across non-tcpo media_only IPs for DC5.
        a1 = ft.resolve_dc_address(5, False, False, media=True)
        a2 = ft.resolve_dc_address(5, False, False, media=True)
        self.assertEqual({a1, a2}, {("91.108.56.151", 443), ("91.108.56.152", 443)})
        # Resolves CDN DC203 directly from dc_options.
        self.assertEqual(
            ft.resolve_dc_address(203, False, False, media=True, is_cdn=True),
            ("91.105.192.101", 443),
        )

    @unittest.skipIf(os.name == "nt", "POSIX file modes are not available on Windows")
    def test_persistent_dc_auth_key_store_uses_0600_in_sessions_dir(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            cli = SimpleNamespace(workdir=tmp, name="unit_client", in_memory=False)
            key = os.urandom(256)
            ft.put_cached_dc_auth_key(cli, dc_id=4, test_mode=False, auth_key=key)
            db_file = os.path.join(tmp, "unit_client.dc_keys.sqlite")
            self.assertTrue(os.path.exists(db_file))
            self.assertEqual(stat.S_IMODE(os.stat(db_file).st_mode), 0o600)

            ft.clear_dc_auth_key_cache()
            loaded = ft.get_cached_dc_auth_key(cli, dc_id=4, test_mode=False)
            self.assertEqual(loaded, key)

            ft.delete_cached_dc_auth_key(cli, dc_id=4, test_mode=False)
            ft.clear_dc_auth_key_cache()
            self.assertIsNone(ft.get_cached_dc_auth_key(cli, dc_id=4, test_mode=False))

    def test_unordered_refills_window_before_yielding_to_disk(self):
        dispatched: list[int] = []
        client = _WeakFakeClient(max_concurrent_transmissions=4)

        class _Sess:
            auth_key = b"k" * 256
            test_mode = False
            connection = None

            async def start(self):
                return None

            async def stop(self):
                return None

            async def send(self, query, timeout=20.0):
                del timeout
                idx = int(query.offset) // fd.CHUNK_SIZE
                dispatched.append(idx)
                await asyncio.sleep(0.01)
                return raw.types.upload.File(
                    type=raw.types.storage.FileUnknown(),
                    mtime=0,
                    bytes=b"D" * fd.CHUNK_SIZE,
                )

        async def _run():
            sess = _Sess()

            async def fake_get_session(cli, dc_id):
                cli.media_sessions[dc_id] = sess
                return sess

            with mock.patch.object(
                fd, "get_session", side_effect=fake_get_session
            ), mock.patch.object(fd, "Session", side_effect=lambda *_a, **_kw: _Sess()):
                gen = fd.iter_file_chunks_unordered(
                    client,
                    FileId(
                        file_type=FileType.DOCUMENT,
                        dc_id=2,
                        media_id=1,
                        access_hash=2,
                    ),
                    expected_size=4 * fd.CHUNK_SIZE,
                    chunk_indices=[0, 1, 2, 3],
                    pipeline_depth=2,
                )
                first_idx, _ = await gen.__anext__()
                # Before consumer finishes disk write on first chunk, replacement chunk
                # was already scheduled into the event loop (3+ tasks created).
                await asyncio.sleep(0)
                seen_on_first_yield = len(dispatched)
                await gen.aclose()
                return first_idx, seen_on_first_yield

        _, seen_on_first_yield = asyncio.run(_run())
        self.assertGreaterEqual(seen_on_first_yield, 3)

    def test_shared_slot_timeout_isolation_and_single_file_auto_scaling(self):
        client = _WeakFakeClient(max_concurrent_transmissions=25)
        aimd = fd.get_aimd_controller(client, base_depth=4)
        # Auto mode scales single large file to 2x DC pool cap (16) by default,
        # bounded by max_trans, and steps up to 3x (24) on fast links.
        fd._adjust_active_files(client, 1)  # pylint: disable=protected-access
        try:
            depth_capped = fd._resolve_window_depth(  # pylint: disable=protected-access
                client, aimd, remaining_now=100, max_trans=12, explicit_depth=False
            )
            self.assertEqual(depth_capped, 12)
            depth_2x = fd._resolve_window_depth(  # pylint: disable=protected-access
                client, aimd, remaining_now=100, max_trans=25, explicit_depth=False
            )
            self.assertEqual(depth_2x, fd.effective_dc_pool_size(25) * 2)
            estimator = fd.get_speed_estimator(client)
            estimator.on_sample(10 * 1024 * 1024 * 8, 1000.0)
            depth_3x = fd._resolve_window_depth(  # pylint: disable=protected-access
                client, aimd, remaining_now=100, max_trans=25, explicit_depth=False
            )
            self.assertEqual(depth_3x, fd.effective_dc_pool_size(25) * 3)
            # After AIMD backoff, auto mode strictly obeys backed-off depth (2).
            aimd.on_flood_wait(5.0)
            depth_after_flood = (
                fd._resolve_window_depth(  # pylint: disable=protected-access
                    client, aimd, remaining_now=100, max_trans=25, explicit_depth=False
                )
            )
            self.assertEqual(depth_after_flood, 2)
        finally:
            fd._adjust_active_files(client, -1)  # pylint: disable=protected-access

        # Multiplexed healthy socket survives first isolated timeout without killing peers.
        started = asyncio.Event()
        started.set()
        fake_sess = SimpleNamespace(is_started=started)
        pool = fd._DCSessionPool(
            client, dc_id=2, max_size=4
        )  # pylint: disable=protected-access
        slot = fd._SessionSlot(
            fake_sess, is_primary=True
        )  # pylint: disable=protected-access
        slot.in_flight = 2
        self.assertFalse(pool.should_invalidate_on_timeout(slot, fd.CHUNK_SIZE))
        # Second consecutive timeout invalidates the slot.
        self.assertTrue(pool.should_invalidate_on_timeout(slot, fd.CHUNK_SIZE))

    def test_native_pooled_cdn_decrypt_verify_and_reupload(self):
        plaintext = os.urandom(128 * 1024)
        enc_key = os.urandom(32)
        enc_iv = os.urandom(16)
        ctr_iv = bytearray(enc_iv[:-4] + (0).to_bytes(4, "big"))
        ciphertext = aes.ctr256_encrypt(plaintext, enc_key, ctr_iv)
        file_hash = raw.types.FileHash(
            offset=0, limit=len(plaintext), hash=hashlib.sha256(plaintext).digest()
        )
        redirect = raw.types.upload.FileCdnRedirect(
            dc_id=203,
            file_token=b"tok-1",
            encryption_key=enc_key,
            encryption_iv=enc_iv,
            file_hashes=[file_hash],
        )

        cdn_calls = {"count": 0}
        reupload_calls = {"count": 0}

        class _OriginSess:
            auth_key = b"o" * 256
            test_mode = False
            connection = None

            async def send(self, query, timeout=20.0):
                del timeout
                if isinstance(query, raw.functions.upload.GetFile):
                    self.last_cdn_supported = query.cdn_supported
                    return redirect
                if isinstance(query, raw.functions.upload.ReuploadCdnFile):
                    reupload_calls["count"] += 1
                    return [file_hash]
                raise AssertionError(f"unexpected origin query {query}")

            async def stop(self):
                return None

        class _CdnSess:
            auth_key = b"c" * 256
            test_mode = False
            connection = None

            async def start(self):
                return None

            async def stop(self):
                return None

            async def send(self, query, timeout=20.0):
                del timeout
                cdn_calls["count"] += 1
                if cdn_calls["count"] == 1:
                    return raw.types.upload.CdnFileReuploadNeeded(request_token=b"req")
                return raw.types.upload.CdnFile(bytes=ciphertext)

        origin_sess = _OriginSess()
        cdn_sess = _CdnSess()
        cli = _WeakFakeClient(
            max_concurrent_transmissions=4,
            storage=SimpleNamespace(test_mode=mock.AsyncMock(return_value=False)),
            connection_factory=lambda **_kw: None,
        )

        async def fake_get_session(c, dc_id):
            c.media_sessions[dc_id] = origin_sess
            return origin_sess

        async def _run():
            cdn_pool, _ = (
                fd._get_pool_and_semaphore(  # pylint: disable=protected-access
                    cli, 203, 4, is_cdn=True
                )
            )
            cdn_pool._slots.append(  # pylint: disable=protected-access
                fd._SessionSlot(
                    cdn_sess, is_primary=True
                )  # pylint: disable=protected-access
            )
            with mock.patch.object(fd, "get_session", side_effect=fake_get_session):
                return await fd._fetch_chunk_with_failover(  # pylint: disable=protected-access
                    cli,
                    fd.build_input_file_location(
                        FileId(
                            file_type=FileType.DOCUMENT,
                            dc_id=2,
                            media_id=10,
                            access_hash=20,
                        )
                    ),
                    {"dc_id": 2},
                    0,
                    4,
                    5.0,
                    2,
                    request_bytes=len(plaintext),
                    cdn_state={},
                )

        got = asyncio.run(_run())
        self.assertEqual(got, plaintext)
        self.assertTrue(origin_sess.last_cdn_supported)
        self.assertEqual(reupload_calls["count"], 1)
        self.assertEqual(cdn_calls["count"], 2)


class Phase3RoutingAndAccountPoolTestCase(unittest.TestCase):
    """Verify Bot HookClient upgrade, DM origin User routing, and account_pool wiring."""

    def test_dm_intake_routes_accessible_origin_via_user_client_with_bot_fallback(self):
        dm_doc = SimpleNamespace(
            file_id="BOT_FID",
            file_unique_id="same-uid-77",
            file_size=2048,
            file_name="movie.mp4",
            mime_type="video/mp4",
        )
        origin_doc = SimpleNamespace(
            file_id="USER_FID",
            file_unique_id="same-uid-77",
            file_size=2048,
            file_name="movie.mp4",
            mime_type="video/mp4",
        )
        dm_msg = SimpleNamespace(
            id=801,
            chat=SimpleNamespace(id=42, first_name="Alice", title=None),
            forward_from_chat=SimpleNamespace(id=-100999, title="PublicChan"),
            forward_from_message_id=5001,
            media=SimpleNamespace(value="document"),
            document=dm_doc,
            photo=None,
            video=None,
            audio=None,
            voice=None,
            video_note=None,
            animation=None,
            sticker=None,
            media_group_id=None,
            caption="",
            caption_entities=None,
            date=None,
            empty=False,
        )
        origin_msg = SimpleNamespace(
            id=5001,
            chat=SimpleNamespace(id=-100999, title="PublicChan"),
            media=SimpleNamespace(value="document"),
            document=origin_doc,
            photo=None,
            video=None,
            audio=None,
            voice=None,
            video_note=None,
            animation=None,
            sticker=None,
            empty=False,
        )

        used_clients: list[str] = []

        class _BotClient:
            name = "bot"

            async def send_message(self, *_a, **_kw):
                return SimpleNamespace(id=600)

            async def download_media(self, _m, file_name=None, **_kw):
                used_clients.append("bot")
                os.makedirs(os.path.dirname(file_name), exist_ok=True)
                with open(file_name, "wb") as fh:
                    fh.write(b"B" * 2048)
                return file_name

        class _UserClient:
            name = "user"

            def __init__(self, fail_download: bool = False):
                self.fail_download = fail_download

            async def get_messages(self, chat_id, msg_id):
                self.last_fetch = (chat_id, msg_id)
                return origin_msg

            async def download_media(self, _m, file_name=None, **_kw):
                used_clients.append("user")
                if self.fail_download:
                    raise pyrogram.errors.exceptions.bad_request_400.BadRequest()
                os.makedirs(os.path.dirname(file_name), exist_ok=True)
                with open(file_name, "wb") as fh:
                    fh.write(b"U" * 2048)
                return file_name

        bot_cli = _BotClient()
        user_cli = _UserClient(fail_download=False)
        nodes: list[TaskNode] = []

        async def _capture_add(_m, node):
            nodes.append(node)
            return True

        fake_bot = SimpleNamespace(
            app=SimpleNamespace(
                dedup_enabled=False,
                evaluate_ad_message=lambda *_a, **_kw: SimpleNamespace(
                    matched=False, score=0, reasons=[]
                ),
            ),
            bot=bot_cli,
            client=user_cli,
            gen_task_id=lambda: 1,
            add_task_node=lambda _n: None,
            add_download_task=_capture_add,
        )

        mgr = dm_intake.DMIntakeManager()
        asyncio.run(mgr.enqueue(fake_bot, bot_cli, dm_msg))
        self.assertEqual(len(nodes), 1)
        origin_map = getattr(nodes[0], "_origin_download_sources", {})
        self.assertIn(801, origin_map)
        self.assertIs(origin_map[801][0], user_cli)

        # Downloading uses user_cli first; if user_cli fails BadRequest, falls back to bot_cli.
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            prev_save = media_downloader.app.save_path
            prev_temp = media_downloader.app.temp_save_path
            media_downloader.app.save_path = tmp
            media_downloader.app.temp_save_path = os.path.join(tmp, "temp")
            try:
                status, path = asyncio.run(
                    media_downloader.download_media(
                        bot_cli,
                        dm_msg,
                        ["document"],
                        {"document": ["all"]},
                        nodes[0],
                    )
                )
                self.assertEqual(status, DownloadStatus.SuccessDownload)
                self.assertEqual(used_clients, ["user"])
                self.assertTrue(path and os.path.exists(path))

                # Now test fallback when origin route fails BadRequest.
                used_clients.clear()
                os.remove(path)
                failing_user = _UserClient(fail_download=True)
                nodes[0]._origin_download_sources = (
                    {  # pylint: disable=protected-access
                        801: (failing_user, origin_msg)
                    }
                )
                status2, _ = asyncio.run(
                    media_downloader.download_media(
                        bot_cli,
                        dm_msg,
                        ["document"],
                        {"document": ["all"]},
                        nodes[0],
                    )
                )
                self.assertEqual(status2, DownloadStatus.SuccessDownload)
                self.assertEqual(used_clients, ["user", "bot"])
            finally:
                media_downloader.app.save_path = prev_save
                media_downloader.app.temp_save_path = prev_temp

    def test_download_task_leases_from_account_pool_and_records_health(self):
        pool = account_pool.global_account_pool
        acc1 = SimpleNamespace(name="acc1", me=SimpleNamespace(is_premium=False))
        acc2 = SimpleNamespace(name="acc2", me=SimpleNamespace(is_premium=True))
        pool.register("test_acc1", acc1, weight=1.0, max_connections=2)
        pool.register("test_acc2", acc2, weight=2.0, max_connections=2)
        pool.record_source_access("test_acc2", -100555, account_pool.ACCESS_ALLOWED)
        chosen_clients: list[object] = []

        async def _fake_download_media(cli, _m, _mt, _ff, _node):
            chosen_clients.append(cli)
            return DownloadStatus.SuccessDownload, ""

        msg = SimpleNamespace(
            id=901,
            chat=SimpleNamespace(id=-100555, title="Chan"),
            media=True,
            text="",
            document=SimpleNamespace(file_size=128, file_name="a.bin"),
            photo=None,
            video=None,
            audio=None,
            voice=None,
            video_note=None,
        )
        node = TaskNode(chat_id=-100555, task_id=1)
        try:
            with mock.patch.object(
                media_downloader, "download_media", side_effect=_fake_download_media
            ), mock.patch.object(
                media_downloader, "upload_telegram_chat", new=mock.AsyncMock()
            ), mock.patch.object(
                media_downloader, "report_bot_download_status", new=mock.AsyncMock()
            ):
                asyncio.run(media_downloader.download_task(acc1, msg, node))
            # Scheduler routed away from acc1 to allowed/higher-weight acc2.
            self.assertEqual(chosen_clients, [acc2])
            snap = {item["account_id"]: item for item in pool.snapshot()}
            self.assertEqual(snap["test_acc2"]["active_connections"], 0)
            self.assertTrue(snap["test_acc2"]["is_premium"])
        finally:
            pool.unregister("test_acc1")
            pool.unregister("test_acc2")

    def test_bot_client_uses_hook_client_subclass(self):
        self.assertIs(bot_module.HookClient, HookClient)

    def test_worker_small_file_fast_lane_runs_concurrently(self):
        in_flight = 0
        max_in_flight = 0

        async def _fake_download_task(_cli, msg, _node):
            nonlocal in_flight, max_in_flight
            del msg
            in_flight += 1
            max_in_flight = max(max_in_flight, in_flight)
            await asyncio.sleep(0.05)
            in_flight -= 1

        async def _run():
            while not media_downloader.queue.empty():
                media_downloader.queue.get_nowait()
            sem = asyncio.Semaphore(8)
            small_tasks: set[asyncio.Task] = set()
            node = TaskNode(chat_id=7777, task_id=1)
            for idx in range(6):
                msg = SimpleNamespace(
                    id=1000 + idx,
                    document=SimpleNamespace(
                        file_size=100 * 1024, file_name=f"p{idx}.jpg"
                    ),
                    photo=None,
                    video=None,
                    audio=None,
                    voice=None,
                    video_note=None,
                    caption="",
                    empty=False,
                )
                await media_downloader.add_download_task(msg, node)

            prev_media_types = media_downloader.app.media_types
            media_downloader.app.media_types = ["document"]
            media_downloader.app.is_running = True
            try:
                with mock.patch.object(
                    media_downloader, "download_task", side_effect=_fake_download_task
                ):
                    w = asyncio.create_task(
                        media_downloader.worker(
                            SimpleNamespace(),
                            small_file_sem=sem,
                            small_tasks=small_tasks,
                        )
                    )
                    for _ in range(40):
                        if media_downloader.queue.empty() and not small_tasks:
                            break
                        await asyncio.sleep(0.01)
                    w.cancel()
                    await asyncio.gather(w, return_exceptions=True)
            finally:
                media_downloader.app.media_types = prev_media_types

        asyncio.run(_run())
        self.assertGreaterEqual(max_in_flight, 4)


class ReviewFixesRegressionTestCase(unittest.TestCase):
    """Regression tests for code-review fixes across transport, CDN, session, and app."""

    def tearDown(self):
        asyncio.run(fd.close_all_pools())
        ft.clear_dc_options()
        ft.clear_dc_auth_key_cache()

    def test_cdn_auth_uses_fast_connection_and_non_retriable_cdn_errors_fallback(self):
        # 1) _create_dc_auth_key binds FastConnection(is_cdn=True) to Auth.
        ft.update_dc_options(
            SimpleNamespace(
                dc_options=[
                    SimpleNamespace(
                        id=201,
                        ip_address="91.105.192.201",
                        port=443,
                        ipv6=False,
                        media_only=False,
                        tcpo_only=False,
                        cdn=True,
                    )
                ]
            ),
            test_mode=False,
        )
        captured_addr: list[tuple[str, int]] = []

        class _FakeAuth:
            def __init__(self, client, dc_id, test_mode):
                self.dc_id = dc_id
                self.test_mode = test_mode
                self.ipv6 = client.ipv6
                self.proxy = client.proxy
                self.connection_factory = client.connection_factory
                self.protocol_factory = client.protocol_factory

            async def create(self):
                conn = self.connection_factory(
                    dc_id=self.dc_id,
                    test_mode=self.test_mode,
                    ipv6=self.ipv6,
                    proxy=self.proxy,
                    media=False,
                    protocol_factory=self.protocol_factory,
                )
                captured_addr.append(conn.address)
                return b"C" * 256

        fake_client = SimpleNamespace(
            ipv6=False,
            proxy={},
            connection_factory=fd._STOCK_CONNECTION,  # pylint: disable=protected-access
            protocol_factory=TCPAbridged,
        )
        pool = fd._DCSessionPool(  # pylint: disable=protected-access
            fake_client, dc_id=201, max_size=2, is_cdn=True
        )
        with mock.patch.object(fd, "Auth", _FakeAuth):
            key = asyncio.run(
                pool._create_dc_auth_key(False)  # pylint: disable=protected-access
            )
        self.assertEqual(key, b"C" * 256)
        self.assertEqual(captured_addr, [("91.105.192.201", 443)])

        # 2) Unknown CDN DC KeyError in _fetch_cdn_chunk converts to CdnRedirectError.
        redirect = raw.types.upload.FileCdnRedirect(
            dc_id=299,
            file_token=b"tok-bad",
            encryption_key=os.urandom(32),
            encryption_iv=os.urandom(16),
            file_hashes=[],
        )
        cli = _WeakFakeClient(
            max_concurrent_transmissions=2,
            storage=SimpleNamespace(test_mode=mock.AsyncMock(return_value=False)),
            connection_factory=fd._STOCK_CONNECTION,  # pylint: disable=protected-access
        )
        with mock.patch.object(
            fd, "_fetch_cdn_chunk", side_effect=KeyError(299)
        ), self.assertRaises(fd.CdnRedirectError):
            asyncio.run(
                fd._fetch_chunk_with_failover(  # pylint: disable=protected-access
                    cli,
                    fd.build_input_file_location(
                        FileId(
                            file_type=FileType.DOCUMENT,
                            dc_id=2,
                            media_id=1,
                            access_hash=2,
                        )
                    ),
                    {"dc_id": 2},
                    0,
                    2,
                    5.0,
                    1,
                    cdn_state={"redirect": redirect},
                )
            )

    def test_cdn_verifies_complete_chunk_hash_coverage_and_fetches_missing_tail(self):
        half = 128 * 1024
        plaintext = os.urandom(half * 2)
        enc_key = os.urandom(32)
        enc_iv = os.urandom(16)
        ctr_iv = bytearray(enc_iv[:-4] + (0).to_bytes(4, "big"))
        ciphertext = aes.ctr256_encrypt(plaintext, enc_key, ctr_iv)
        h0 = raw.types.FileHash(
            offset=0, limit=half, hash=hashlib.sha256(plaintext[:half]).digest()
        )
        h1 = raw.types.FileHash(
            offset=half, limit=half, hash=hashlib.sha256(plaintext[half:]).digest()
        )

        # Direct verifier rejects partial hash coverage (only first half covered).
        with self.assertRaises(pyrogram.errors.CDNFileHashMismatch):
            fd._decrypt_and_verify_cdn_chunk(  # pylint: disable=protected-access
                ciphertext,
                0,
                enc_key,
                enc_iv,
                [(0, half, h0.hash)],
            )

        # _fetch_cdn_chunk fetches GetCdnFileHashes(offset=half) when only h0 was cached.
        hash_offsets_requested: list[int] = []
        redirect = raw.types.upload.FileCdnRedirect(
            dc_id=203,
            file_token=b"tok-2",
            encryption_key=enc_key,
            encryption_iv=enc_iv,
            file_hashes=[h0],
        )

        class _OriginSess:
            auth_key = b"o" * 256
            test_mode = False
            connection = None

            async def send(self, query, timeout=20.0):
                del timeout
                if isinstance(query, raw.functions.upload.GetCdnFileHashes):
                    hash_offsets_requested.append(int(query.offset))
                    return [h1]
                raise AssertionError(f"unexpected origin query {query}")

            async def stop(self):
                return None

        class _CdnSess:
            auth_key = b"c" * 256
            test_mode = False
            connection = None

            async def send(self, query, timeout=20.0):
                del query, timeout
                return raw.types.upload.CdnFile(bytes=ciphertext)

            async def stop(self):
                return None

        cli = _WeakFakeClient(
            max_concurrent_transmissions=2,
            storage=SimpleNamespace(test_mode=mock.AsyncMock(return_value=False)),
            connection_factory=lambda **_kw: None,
        )

        async def _run():
            origin_pool, _ = (
                fd._get_pool_and_semaphore(  # pylint: disable=protected-access
                    cli, 2, 2, is_cdn=False
                )
            )
            cdn_pool, _ = (
                fd._get_pool_and_semaphore(  # pylint: disable=protected-access
                    cli, 203, 2, is_cdn=True
                )
            )
            origin_pool._slots.append(  # pylint: disable=protected-access
                fd._SessionSlot(
                    _OriginSess(), is_primary=True
                )  # pylint: disable=protected-access
            )
            cdn_pool._slots.append(  # pylint: disable=protected-access
                fd._SessionSlot(
                    _CdnSess(), is_primary=True
                )  # pylint: disable=protected-access
            )
            cdn_state: dict = {"redirect": redirect}
            fd._index_cdn_hashes(cdn_state, [h0])  # pylint: disable=protected-access
            return await fd._fetch_cdn_chunk(  # pylint: disable=protected-access
                cli, 2, cdn_state, 0, 2, 5.0
            )

        got = asyncio.run(_run())
        self.assertEqual(got, plaintext)
        self.assertEqual(hash_offsets_requested, [half])

    def test_resilient_session_dispatches_packets_in_arrival_order_under_parallel_decrypt(
        self,
    ):
        import time as _time  # pylint: disable=import-outside-toplevel

        auth_key = os.urandom(256)
        auth_key_id = hashlib.sha1(auth_key).digest()[-8:]
        session_id = os.urandom(8)
        now_id = int(pyrogram.session.internals.MsgId())
        msg_id_1 = (now_id - (2 << 32)) | 1
        msg_id_2 = (now_id - (1 << 32)) | 1

        pkt1 = _pack_incoming_mtproto(
            raw.types.Pong(msg_id=101, ping_id=1),
            auth_key=auth_key,
            auth_key_id=auth_key_id,
            session_id=session_id,
            msg_id=msg_id_1,
            seq_no=1,
        )
        pkt2 = _pack_incoming_mtproto(
            raw.types.Pong(msg_id=102, ping_id=2),
            auth_key=auth_key,
            auth_key_id=auth_key_id,
            session_id=session_id,
            msg_id=msg_id_2,
            seq_no=3,
        )
        orig_unpack = ft.unpack_fast

        def _slow_first_unpack(packet, sid, akey, akid):
            if packet == pkt1:
                # Delay earlier packet so packet 2 finishes decrypting first on another thread.
                _time.sleep(0.05)
            return orig_unpack(packet, sid, akey, akid)

        fd.configure_pyrogram_crypto_executor(max_workers=2)
        packets = iter([pkt1, pkt2, None])
        closed = {"count": 0}

        class _FakeConn:
            async def recv(self):
                return next(packets, None)

            async def close(self):
                closed["count"] += 1

        async def _run():
            session = fd.ResilientSession(
                SimpleNamespace(disconnect_handler=None),
                dc_id=2,
                auth_key=auth_key,
                test_mode=False,
                is_media=True,
            )
            session.session_id = session_id
            session.connection = _FakeConn()
            session.is_started.set()
            w1 = SimpleNamespace(event=asyncio.Event(), value=None)
            w2 = SimpleNamespace(event=asyncio.Event(), value=None)
            session.results[101] = w1
            session.results[102] = w2
            with mock.patch.object(
                ft, "unpack_fast", side_effect=_slow_first_unpack
            ), mock.patch.object(session, "restart", new=mock.AsyncMock()):
                await session.recv_worker()
                closed_during_recv = closed["count"]
                stored_after_recv = list(session.stored_msg_ids)
                await session.stop()
            return w1.value, w2.value, stored_after_recv, closed_during_recv

        v1, v2, stored, closed_during_recv = asyncio.run(_run())
        self.assertEqual(closed_during_recv, 0)
        self.assertEqual(stored, [msg_id_1, msg_id_2])
        self.assertIsInstance(v1, raw.types.Pong)
        self.assertEqual(v1.ping_id, 1)
        self.assertIsInstance(v2, raw.types.Pong)
        self.assertEqual(v2.ping_id, 2)

    def test_obfuscated_and_full_transports_serialize_concurrent_sends(self):
        async def _verify_transport(proto_cls):
            received: list[bytes] = []

            async def srv_cb(reader, writer):
                try:
                    if proto_cls in (ft.FastTCPAbridgedO, ft.FastTCPIntermediateO):
                        nonce = await reader.readexactly(64)
                        dec = (
                            bytearray(nonce[8:40]),
                            bytearray(nonce[40:56]),
                            bytearray(1),
                        )
                        aes.ctr256_decrypt(nonce, *dec)
                        for _ in range(20):
                            if proto_cls is ft.FastTCPAbridgedO:
                                h = aes.ctr256_decrypt(
                                    await reader.readexactly(1), *dec
                                )
                                if h == b"\x7f":
                                    h = aes.ctr256_decrypt(
                                        await reader.readexactly(3), *dec
                                    )
                                nbytes = int.from_bytes(h, "little") * 4
                            else:
                                h = aes.ctr256_decrypt(
                                    await reader.readexactly(4), *dec
                                )
                                nbytes = int.from_bytes(h, "little", signed=True)
                            raw_body = await reader.readexactly(nbytes)
                            received.append(aes.ctr256_decrypt(raw_body, *dec))
                    else:
                        for expected_seq in range(20):
                            hdr = await reader.readexactly(4)
                            total_len = int.from_bytes(hdr, "little")
                            rest = await reader.readexactly(total_len - 4)
                            seq = int.from_bytes(rest[:4], "little")
                            self.assertEqual(seq, expected_seq)
                            received.append(rest[4:-4])
                finally:
                    writer.close()
                    await writer.wait_closed()

            srv = await asyncio.start_server(srv_cb, "127.0.0.1", 0)
            port = srv.sockets[0].getsockname()[1]
            proto = proto_cls(ipv6=False, proxy={})
            await proto.connect(("127.0.0.1", port))
            payloads = [f"msg-{i:04d}".encode() * 16 for i in range(20)]
            await asyncio.gather(*(proto.send(p) for p in payloads))
            await proto.close()
            srv.close()
            await srv.wait_closed()
            self.assertEqual(sorted(received), sorted(payloads))

        for cls in (ft.FastTCPAbridgedO, ft.FastTCPIntermediateO, ft.FastTCPFull):
            asyncio.run(_verify_transport(cls))

    def test_auth_key_unregistered_invalidates_whole_pool_and_recovers_on_retry(self):
        stopped: list[str] = []

        class _RevokedSess:
            def __init__(self, label: str):
                self.label = label
                self.auth_key = b"R" * 256
                self.test_mode = False
                self.connection = None

            async def send(self, query, timeout=20.0):
                del query, timeout
                raise pyrogram.errors.AuthKeyUnregistered()

            async def stop(self):
                stopped.append(self.label)

        class _FreshSess:
            auth_key = b"N" * 256
            test_mode = False
            connection = None

            async def send(self, query, timeout=20.0):
                del query, timeout
                return raw.types.upload.File(
                    type=raw.types.storage.FileUnknown(),
                    mtime=0,
                    bytes=b"FRESH",
                )

            async def stop(self):
                return None

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            cli = _WeakFakeClient(
                max_concurrent_transmissions=4,
                workdir=tmp,
                name="auth_test",
                in_memory=False,
            )
            ft.put_cached_dc_auth_key(
                cli, dc_id=4, test_mode=False, auth_key=b"R" * 256
            )
            primary_bad = _RevokedSess("primary")
            extra_bad = _RevokedSess("extra")
            cli.media_sessions[4] = primary_bad
            fresh = _FreshSess()

            async def _fake_get_session(c, dc_id):
                c.media_sessions[dc_id] = fresh
                return fresh

            async def _run():
                pool, _ = (
                    fd._get_pool_and_semaphore(  # pylint: disable=protected-access
                        cli, 4, 4, is_cdn=False
                    )
                )
                pool._auth_key = b"R" * 256  # pylint: disable=protected-access
                pool._slots = [  # pylint: disable=protected-access
                    fd._SessionSlot(
                        primary_bad, is_primary=True
                    ),  # pylint: disable=protected-access
                    fd._SessionSlot(
                        extra_bad, is_primary=False
                    ),  # pylint: disable=protected-access
                ]
                # Make extra_bad the least-loaded slot so non-primary slot hits error.
                pool._slots[0].in_flight = 1  # pylint: disable=protected-access
                with mock.patch.object(
                    fd, "get_session", side_effect=_fake_get_session
                ):
                    data = await fd._fetch_chunk_with_failover(  # pylint: disable=protected-access
                        cli,
                        fd.build_input_file_location(
                            FileId(
                                file_type=FileType.DOCUMENT,
                                dc_id=4,
                                media_id=9,
                                access_hash=10,
                            )
                        ),
                        {"dc_id": 4},
                        0,
                        4,
                        5.0,
                        1,
                    )
                await asyncio.sleep(0)
                return data

            got = asyncio.run(_run())
            self.assertEqual(got, b"FRESH")
            self.assertIsNone(ft.get_cached_dc_auth_key(cli, dc_id=4, test_mode=False))
            self.assertEqual(set(stopped), {"primary", "extra"})

    def test_small_file_concurrency_respects_user_limits(self):
        fn = (
            media_downloader._compute_small_file_concurrency
        )  # pylint: disable=protected-access
        self.assertEqual(fn(1, 5), 1)
        self.assertEqual(fn(1, 1), 1)
        self.assertEqual(fn(2, 10), 6)
        self.assertEqual(fn(5, 25), 15)
        self.assertEqual(fn(5, 5), 5)
        self.assertEqual(fn(10, 50), 24)

    def test_off_loop_yaml_persistence_generation_guard_prevents_stale_overwrite(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            cfg_path = os.path.join(tmp, "config.yaml")
            data_path = os.path.join(tmp, "data.yaml")
            app_inst = Application(cfg_path, data_path, "gen_test")
            written_gens: list[str] = []

            def _capture_dump(path, data):
                if path == cfg_path:
                    written_gens.append(str(data.get("save_path")))

            try:
                with mock.patch(
                    "module.app._atomic_dump_yaml", side_effect=_capture_dump
                ):
                    app_inst.save_path = "/old"
                    with app_inst.config_lock:
                        app_inst._update_config_locked(  # pylint: disable=protected-access
                            immediate=False
                        )
                        stale_snap = (
                            app_inst._prepare_config_snapshot_locked()  # pylint: disable=protected-access
                        )
                    # Newer synchronous save supersedes stale_snap.
                    app_inst.save_path = "/new"
                    app_inst.update_config(immediate=True)
                    # Delayed background write with stale snapshot must be skipped.
                    app_inst._write_yaml_snapshots(  # pylint: disable=protected-access
                        *stale_snap
                    )
                self.assertEqual(written_gens, ["/new"])
            finally:
                app_inst.executor.shutdown(wait=False)
                app_inst.loop.close()

    def test_create_event_loop_emits_no_deprecation_warning_and_proxy_closes_sock(self):
        import warnings  # pylint: disable=import-outside-toplevel

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            loop = ft.create_event_loop()
            loop.close()
        dep_warnings = [w for w in caught if issubclass(w.category, DeprecationWarning)]
        self.assertEqual(dep_warnings, [])

        # Proxy connect failure closes the underlying socket cleanly.
        closed = {"flag": False}

        class _FakeSock:
            def __init__(self, _family):
                pass

            def set_proxy(self, **_kw):
                pass

            def settimeout(self, _t):
                pass

            def connect(self, _dest):
                raise OSError("proxy down")

            def close(self):
                closed["flag"] = True

        async def _run_proxy_error():
            proto = ft.FastTCPAbridged(
                ipv6=False,
                proxy={"scheme": "socks5", "hostname": "127.0.0.1", "port": 1080},
            )
            await proto.connect(("127.0.0.1", 443))

        with mock.patch.object(ft.socks, "socksocket", _FakeSock), self.assertRaises(
            OSError
        ):
            asyncio.run(_run_proxy_error())
        self.assertTrue(closed["flag"])

        # Proxy connect timeout also closes the socket once the blocked connect returns.
        import threading as _threading  # pylint: disable=import-outside-toplevel

        unblock = _threading.Event()
        timeout_closed = _threading.Event()

        class _SlowSock(_FakeSock):
            def connect(self, _dest):
                unblock.wait(timeout=2.0)

            def close(self):
                timeout_closed.set()

        async def _run_proxy_timeout():
            proto = ft.FastTCPAbridged(
                ipv6=False,
                proxy={"scheme": "socks5", "hostname": "127.0.0.1", "port": 1080},
            )
            with mock.patch.object(ft, "FAST_TCP_CONNECT_TIMEOUT", 0.05):
                with self.assertRaises(TimeoutError):
                    await proto.connect(("127.0.0.1", 443))
            unblock.set()
            await asyncio.sleep(0.05)

        with mock.patch.object(ft.socks, "socksocket", _SlowSock):
            asyncio.run(_run_proxy_timeout())
        self.assertTrue(timeout_closed.wait(timeout=2.0))


class Wave2PerformanceOptimizationsTestCase(unittest.TestCase):
    """Verify Wave-2 (Phases 4A-4C) protocol, pool, pipeline, disk, stat, and queue fixes."""

    def tearDown(self):
        asyncio.run(fd.close_all_pools())

    def test_pipelined_out_of_order_msg_id_allowed_while_replay_and_evicted_rejected(
        self,
    ):
        import time as _time  # pylint: disable=import-outside-toplevel

        auth_key = os.urandom(256)
        auth_key_id = hashlib.sha1(auth_key).digest()[-8:]
        session_id = os.urandom(8)

        async def _run():
            closed = {"count": 0}
            fake_client = SimpleNamespace(
                disconnect_handler=None, handle_updates=mock.AsyncMock()
            )
            sess = fd.ResilientSession(
                fake_client, dc_id=2, auth_key=auth_key, test_mode=False, is_media=True
            )
            sess.session_id = session_id
            sess.salt = 999
            sess.is_started.set()

            async def _close():
                closed["count"] += 1

            sess.connection = SimpleNamespace(close=_close, send=mock.AsyncMock())
            now_s = int(_time.time())
            t_older = (now_s << 32) | 1
            t_newer = (now_s << 32) | 5

            # Server returns newer msg_id first, then slightly older pipelined msg_id.
            p_newer = _pack_incoming_mtproto(
                raw.types.Pong(msg_id=t_newer - 1, ping_id=1),
                auth_key=auth_key,
                auth_key_id=auth_key_id,
                session_id=session_id,
                msg_id=t_newer,
                seq_no=1,
            )
            p_older = _pack_incoming_mtproto(
                raw.types.Pong(msg_id=t_older - 1, ping_id=2),
                auth_key=auth_key,
                auth_key_id=auth_key_id,
                session_id=session_id,
                msg_id=t_older,
                seq_no=3,
            )
            await sess.handle_packet(p_newer)
            await sess.handle_packet(p_older)
            self.assertEqual(closed["count"], 0)
            self.assertEqual(len(sess.stored_msg_ids), 2)

            # Exact duplicate replay MUST still reject and close.
            p_dup = _pack_incoming_mtproto(
                raw.types.Pong(msg_id=t_older - 1, ping_id=2),
                auth_key=auth_key,
                auth_key_id=auth_key_id,
                session_id=session_id,
                msg_id=t_older,
                seq_no=2,
            )
            await sess.handle_packet(p_dup)
            self.assertEqual(closed["count"], 1)

            # Evicted watermark MUST reject older msg_ids strictly.
            sess._min_evicted_msg_id = t_newer  # pylint: disable=protected-access
            p_below = _pack_incoming_mtproto(
                raw.types.Pong(msg_id=t_older - 1, ping_id=3),
                auth_key=auth_key,
                auth_key_id=auth_key_id,
                session_id=session_id,
                msg_id=t_older - 4,
                seq_no=4,
            )
            await sess.handle_packet(p_below)
            self.assertEqual(closed["count"], 2)

        asyncio.run(_run())

    def test_resilient_session_inline_pack_and_nonblocking_msgs_ack(self):
        auth_key = os.urandom(256)
        auth_key_id = hashlib.sha1(auth_key).digest()[-8:]
        session_id = os.urandom(8)

        async def _run():
            fake_client = SimpleNamespace(
                disconnect_handler=None, handle_updates=mock.AsyncMock()
            )
            sess = fd.ResilientSession(
                fake_client, dc_id=2, auth_key=auth_key, test_mode=False, is_media=True
            )
            sess.session_id = session_id
            sess.salt = 42
            sess.is_started.set()
            sent_payloads: list[bytes] = []

            async def _fake_send(payload: bytes):
                sent_payloads.append(payload)

            sess.connection = SimpleNamespace(send=_fake_send, close=mock.AsyncMock())
            loop = asyncio.get_running_loop()
            sess.loop = loop

            with mock.patch.object(
                loop, "run_in_executor", side_effect=AssertionError("must pack inline")
            ):
                await sess.send(raw.functions.Ping(ping_id=7), wait_response=False)
            self.assertEqual(len(sent_payloads), 1)

            # Cancelled wait_response cleans up self.results without leaking.
            wait_task = asyncio.create_task(
                sess.send(
                    raw.functions.Ping(ping_id=8), wait_response=True, timeout=5.0
                )
            )
            await asyncio.sleep(0.01)
            self.assertEqual(len(sess.results), 1)
            wait_task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await wait_task
            self.assertEqual(len(sess.results), 0)

            # MsgsAck dispatch does not stall _dispatch_packet even when send blocks.
            ack_started = asyncio.Event()
            ack_release = asyncio.Event()

            async def _blocking_send(_payload: bytes):
                ack_started.set()
                await ack_release.wait()

            sess.connection = SimpleNamespace(
                send=_blocking_send, close=mock.AsyncMock()
            )
            sess.pending_acks.update(range(1, sess.ACKS_THRESHOLD))
            import time as _time  # pylint: disable=import-outside-toplevel

            mid = (int(_time.time()) << 32) | 1
            msg_obj = Message(
                body=raw.types.Pong(msg_id=mid - 1, ping_id=9),
                msg_id=mid,
                seq_no=1,
                length=16,
            )
            await asyncio.wait_for(
                sess._dispatch_packet(msg_obj), timeout=0.5
            )  # pylint: disable=protected-access
            await asyncio.wait_for(ack_started.wait(), timeout=0.5)
            ack_release.set()
            if sess._ack_task is not None:  # pylint: disable=protected-access
                await asyncio.wait_for(
                    sess._ack_task, timeout=0.5
                )  # pylint: disable=protected-access

        asyncio.run(_run())

    def test_resilient_session_acks_and_ignores_stale_replayed_messages(self):
        import time as _time  # pylint: disable=import-outside-toplevel

        auth_key = os.urandom(256)
        session_id = os.urandom(8)

        async def _run():
            closed = {"count": 0}
            acked_batches: list[list[int]] = []
            ack_sent = asyncio.Event()
            handle_updates = mock.AsyncMock()
            fake_client = SimpleNamespace(
                disconnect_handler=None, handle_updates=handle_updates
            )
            sess = fd.ResilientSession(
                fake_client, dc_id=5, auth_key=auth_key, test_mode=False, is_media=False
            )
            sess.session_id = session_id
            sess.salt = 42
            sess.loop = asyncio.get_running_loop()
            sess.is_started.set()

            async def _close():
                closed["count"] += 1

            async def _capture_send(data, wait_response=True, timeout=15):
                if isinstance(data, raw.types.MsgsAck):
                    acked_batches.append(list(data.msg_ids))
                    ack_sent.set()
                return None

            sess.connection = SimpleNamespace(close=_close, send=mock.AsyncMock())
            sess.send = _capture_send  # type: ignore[method-assign]

            now_s = int(_time.time())
            stale_1 = ((now_s - 600) << 32) | 1
            stale_2 = ((now_s - 599) << 32) | 1
            fresh_id = (now_s << 32) | 1

            # 1) Server replays two stale (>300s old) content-related messages
            # on a fresh reconnected session (NewSessionCreated + RpcResult).
            stale_new_session = Message(
                body=raw.types.NewSessionCreated(
                    first_msg_id=stale_1, unique_id=12345, server_salt=777
                ),
                msg_id=stale_1,
                seq_no=1,
                length=32,
            )
            stale_rpc = Message(
                body=raw.types.RpcResult(
                    req_msg_id=999999,
                    result=raw.types.Pong(msg_id=999999, ping_id=1),
                ),
                msg_id=stale_2,
                seq_no=3,
                length=32,
            )
            stale_waiter = SimpleNamespace(event=asyncio.Event(), value=None)
            sess.results[999999] = stale_waiter

            await sess._dispatch_packet(
                stale_new_session
            )  # pylint: disable=protected-access
            await sess._dispatch_packet(stale_rpc)  # pylint: disable=protected-access

            # Connection must stay open, stale messages are not stored/dispatched,
            # and they are immediately acknowledged so the server stops replaying.
            self.assertEqual(closed["count"], 0)
            self.assertEqual(sess.stored_msg_ids, [])
            self.assertFalse(stale_waiter.event.is_set())
            handle_updates.assert_not_called()

            await asyncio.wait_for(ack_sent.wait(), timeout=0.5)
            if sess._ack_task is not None:  # pylint: disable=protected-access
                await asyncio.wait_for(
                    sess._ack_task, timeout=0.5
                )  # pylint: disable=protected-access
            all_acked = {mid for batch in acked_batches for mid in batch}
            self.assertEqual(all_acked, {stale_1, stale_2})
            self.assertEqual(sess.pending_acks, set())

            # 2) Fresh traffic continues normally on the same connection.
            fresh_waiter = SimpleNamespace(event=asyncio.Event(), value=None)
            sess.results[fresh_id - 1] = fresh_waiter
            fresh_pong = Message(
                body=raw.types.Pong(msg_id=fresh_id - 1, ping_id=7),
                msg_id=fresh_id,
                seq_no=0,
                length=16,
            )
            await sess._dispatch_packet(fresh_pong)  # pylint: disable=protected-access
            self.assertEqual(closed["count"], 0)
            self.assertTrue(fresh_waiter.event.is_set())
            self.assertEqual(sess.stored_msg_ids, [fresh_id])

            # 3) A stale content-related replay arriving AFTER stored_msg_ids
            # is populated is still ACKed and ignored without closing.
            ack_sent.clear()
            stale_3 = ((now_s - 500) << 32) | 1
            stale_update = Message(
                body=raw.types.UpdatesTooLong(),
                msg_id=stale_3,
                seq_no=5,
                length=16,
            )
            await sess._dispatch_packet(
                stale_update
            )  # pylint: disable=protected-access
            self.assertEqual(closed["count"], 0)
            await asyncio.wait_for(ack_sent.wait(), timeout=0.5)
            if sess._ack_task is not None:  # pylint: disable=protected-access
                await asyncio.wait_for(
                    sess._ack_task, timeout=0.5
                )  # pylint: disable=protected-access
            all_acked = {mid for batch in acked_batches for mid in batch}
            self.assertIn(stale_3, all_acked)
            handle_updates.assert_not_called()

            # 4) BadServerSalt for a fire-and-forget send still updates salt.
            salt_msg = Message(
                body=raw.types.BadServerSalt(
                    bad_msg_id=123456,
                    bad_msg_seqno=0,
                    error_code=48,
                    new_server_salt=987654321,
                ),
                msg_id=(now_s << 32) | 5,
                seq_no=0,
                length=32,
            )
            await sess._dispatch_packet(salt_msg)  # pylint: disable=protected-access
            self.assertEqual(sess.salt, 987654321)
            self.assertEqual(closed["count"], 0)

            # 5) Stale non-content-related packet (even seq_no) still trips
            # the replay/clock-skew guard once stored_msg_ids is non-empty.
            stale_non_content = Message(
                body=raw.types.Pong(msg_id=1, ping_id=2),
                msg_id=((now_s - 450) << 32) | 1,
                seq_no=2,
                length=16,
            )
            await sess._dispatch_packet(
                stale_non_content
            )  # pylint: disable=protected-access
            self.assertEqual(closed["count"], 1)

        asyncio.run(_run())

    def test_resilient_session_flushes_small_pending_acks_without_lingering(self):
        import time as _time  # pylint: disable=import-outside-toplevel

        auth_key = os.urandom(256)
        session_id = os.urandom(8)

        async def _run():
            acked_batches: list[list[int]] = []
            first_send_entered = asyncio.Event()
            allow_first_send = asyncio.Event()
            fake_client = SimpleNamespace(
                disconnect_handler=None, handle_updates=mock.AsyncMock()
            )
            sess = fd.ResilientSession(
                fake_client, dc_id=5, auth_key=auth_key, test_mode=False, is_media=False
            )
            sess.session_id = session_id
            sess.salt = 42
            sess.loop = asyncio.get_running_loop()
            sess.ACK_FLUSH_DELAY = 0.02
            sess.is_started.set()
            sess.connection = SimpleNamespace(
                close=mock.AsyncMock(), send=mock.AsyncMock()
            )

            async def _fake_send(data, wait_response=True, timeout=15):
                if isinstance(data, raw.types.MsgsAck):
                    if not first_send_entered.is_set():
                        first_send_entered.set()
                        await allow_first_send.wait()
                    acked_batches.append(list(data.msg_ids))
                return None

            sess.send = _fake_send  # type: ignore[method-assign]

            now_s = int(_time.time())
            mid_1 = (now_s << 32) | 1
            mid_2 = (now_s << 32) | 5
            mid_3 = (now_s << 32) | 9

            # Only 2 messages (< ACKS_THRESHOLD = 10) arrive after connect.
            await sess._dispatch_packet(
                Message(
                    body=raw.types.NewSessionCreated(
                        first_msg_id=mid_1, unique_id=1, server_salt=42
                    ),
                    msg_id=mid_1,
                    seq_no=1,
                    length=32,
                )
            )  # pylint: disable=protected-access
            await sess._dispatch_packet(
                Message(
                    body=raw.types.RpcResult(
                        req_msg_id=10,
                        result=raw.types.Pong(msg_id=10, ping_id=1),
                    ),
                    msg_id=mid_2,
                    seq_no=3,
                    length=32,
                )
            )  # pylint: disable=protected-access

            # Coalesced into one flush once ACK_FLUSH_DELAY elapses.
            await asyncio.wait_for(first_send_entered.wait(), timeout=0.5)

            # While the first MsgsAck send is in flight, a 3rd message arrives.
            await sess._dispatch_packet(
                Message(
                    body=raw.types.RpcResult(
                        req_msg_id=11,
                        result=raw.types.Pong(msg_id=11, ping_id=2),
                    ),
                    msg_id=mid_3,
                    seq_no=5,
                    length=32,
                )
            )  # pylint: disable=protected-access
            allow_first_send.set()

            if sess._ack_task is not None:  # pylint: disable=protected-access
                await asyncio.wait_for(
                    sess._ack_task, timeout=0.5
                )  # pylint: disable=protected-access

            self.assertEqual(
                [set(batch) for batch in acked_batches],
                [{mid_1, mid_2}, {mid_3}],
            )
            self.assertEqual(sess.pending_acks, set())
            self.assertIsNone(sess._ack_task)  # pylint: disable=protected-access

        asyncio.run(_run())

    def test_pool_lock_free_parallel_acquire_nonblocking_release_and_salt_reuse(self):
        import time as _time  # pylint: disable=import-outside-toplevel

        async def _run():
            client = _WeakFakeClient(max_concurrent_transmissions=4)
            pool = fd._DCSessionPool(
                client, dc_id=2, max_size=4
            )  # pylint: disable=protected-access

            class _SlowExtra:
                def __init__(self, delay: float, salt: int = 0):
                    self.auth_key = b"k" * 256
                    self.test_mode = False
                    self.salt = salt
                    self.is_started = asyncio.Event()
                    self._closing = False
                    self._delay = delay

                async def start(self):
                    await asyncio.sleep(self._delay)
                    self.is_started.set()

                async def stop(self):
                    self._closing = True

                def mark_closing(self):
                    self._closing = True

            primary = _SlowExtra(0.0, salt=77777)
            await primary.start()
            pool._auth_key = primary.auth_key  # pylint: disable=protected-access
            primary_slot = fd._SessionSlot(
                primary, is_primary=True
            )  # pylint: disable=protected-access
            pool._slots.append(primary_slot)  # pylint: disable=protected-access

            seen_salts: list[tuple[int, bool]] = []

            def _fake_build(
                _ak, _tm, *, initial_salt: int = 0, skip_initial_ping: bool = False
            ):
                seen_salts.append((initial_salt, skip_initial_ping))
                return _SlowExtra(0.15, salt=initial_salt)

            pool._build_resilient_session = _fake_build  # type: ignore[method-assign] # pylint: disable=protected-access

            # Acquire primary, then concurrently acquire 3 extra slots AND release primary.
            s0 = await pool.acquire()
            self.assertIs(s0, primary_slot)
            t0 = _time.monotonic()
            extra_tasks = [asyncio.create_task(pool.acquire()) for _ in range(3)]
            await asyncio.sleep(0.02)
            # release() must NOT block behind the 150ms extra-session connects!
            rel_t0 = _time.monotonic()
            await pool.release(s0)
            rel_ms = (_time.monotonic() - rel_t0) * 1000.0
            self.assertLess(rel_ms, 50.0)

            extras = await asyncio.gather(*extra_tasks)
            total_ms = (_time.monotonic() - t0) * 1000.0
            # Parallel spawn of 3 x 150ms sessions completes well under serial 450ms.
            self.assertLess(total_ms, 320.0)
            self.assertEqual(len(extras), 3)
            self.assertEqual(seen_salts, [(77777, True)] * 3)
            for slot in extras:
                await pool.release(slot)
            await pool.close()

        asyncio.run(_run())

    def test_resilient_session_skips_redundant_ping_with_seeded_salt(self):
        async def _run():
            sent_queries: list[str] = []
            fake_conn = SimpleNamespace(
                connect=mock.AsyncMock(),
                close=mock.AsyncMock(),
                recv=mock.AsyncMock(return_value=None),
            )
            fake_storage = SimpleNamespace(api_id=mock.AsyncMock(return_value=12345))
            fake_client = SimpleNamespace(
                connection_factory=lambda **_kw: fake_conn,
                storage=fake_storage,
                ipv6=False,
                proxy=None,
                protocol_factory=None,
                disconnect_handler=None,
                app_version="1.0",
                device_model="Test",
                system_version="1.0",
                system_lang_code="en",
                lang_pack="",
                lang_code="en",
                init_connection_params=None,
            )
            sess = fd.ResilientSession(
                fake_client,
                dc_id=2,
                auth_key=b"k" * 256,
                test_mode=False,
                is_media=True,
                is_cdn=False,
                initial_salt=55555,
                skip_initial_ping=True,
            )
            sess.loop = asyncio.get_running_loop()

            async def _fake_send(query, **_kw):
                sent_queries.append(type(query).__name__)
                return SimpleNamespace(dc_options=[])

            with mock.patch.object(
                sess, "send", side_effect=_fake_send
            ), mock.patch.object(
                sess, "recv_worker", new=mock.AsyncMock()
            ), mock.patch.object(
                sess, "ping_worker", new=mock.AsyncMock()
            ):
                await sess.start()
                await sess.stop()

            self.assertEqual(sent_queries, ["InvokeWithLayer"])

        asyncio.run(_run())

    def test_cdn_hash_lock_coalesces_concurrent_get_cdn_file_hashes(self):
        chunk0 = os.urandom(fd.CHUNK_SIZE)
        chunk1 = os.urandom(fd.CHUNK_SIZE)
        enc_key = os.urandom(32)
        enc_iv = os.urandom(16)
        ct0 = aes.ctr256_encrypt(
            chunk0, enc_key, bytearray(enc_iv[:-4] + (0).to_bytes(4, "big"))
        )
        ct1 = aes.ctr256_encrypt(
            chunk1,
            enc_key,
            bytearray(enc_iv[:-4] + (fd.CHUNK_SIZE // 16).to_bytes(4, "big")),
        )
        h0 = raw.types.FileHash(
            offset=0, limit=len(chunk0), hash=hashlib.sha256(chunk0).digest()
        )
        h1 = raw.types.FileHash(
            offset=fd.CHUNK_SIZE,
            limit=len(chunk1),
            hash=hashlib.sha256(chunk1).digest(),
        )
        redirect = raw.types.upload.FileCdnRedirect(
            dc_id=203,
            file_token=b"tok-coalesce",
            encryption_key=enc_key,
            encryption_iv=enc_iv,
            file_hashes=[],
        )
        hash_rpc_calls = {"count": 0}

        class _OriginSess:
            auth_key = b"o" * 256
            test_mode = False
            connection = None

            async def start(self):
                return None

            async def stop(self):
                return None

            async def send(self, query, timeout=20.0):
                del timeout
                self.assert_query = query
                hash_rpc_calls["count"] += 1
                await asyncio.sleep(0.03)
                return [h0, h1]

        class _CdnSess:
            auth_key = b"c" * 256
            test_mode = False
            connection = None

            async def start(self):
                return None

            async def stop(self):
                return None

            async def send(self, query, timeout=20.0):
                del timeout
                return raw.types.upload.CdnFile(
                    bytes=ct0 if int(query.offset) == 0 else ct1
                )

        async def _run():
            client = _WeakFakeClient(max_concurrent_transmissions=4)
            cdn_state = {"redirect": redirect, "hashes": {}}
            origin_pool = fd._DCSessionPool(
                client, dc_id=2, max_size=2
            )  # pylint: disable=protected-access
            cdn_pool = fd._DCSessionPool(
                client, dc_id=203, max_size=2, is_cdn=True
            )  # pylint: disable=protected-access
            origin_pool._slots.append(
                fd._SessionSlot(_OriginSess(), is_primary=True)
            )  # pylint: disable=protected-access
            cdn_pool._slots.append(
                fd._SessionSlot(_CdnSess(), is_primary=True)
            )  # pylint: disable=protected-access
            sem = asyncio.Semaphore(4)

            def _fake_pool_and_sem(_cli, _dc, _mt, *, is_cdn=False):
                return (cdn_pool if is_cdn else origin_pool), sem

            with mock.patch.object(
                fd, "_get_pool_and_semaphore", side_effect=_fake_pool_and_sem
            ):
                got0, got1 = await asyncio.gather(
                    fd._fetch_cdn_chunk(
                        client, 2, cdn_state, 0, 4, 5.0
                    ),  # pylint: disable=protected-access
                    fd._fetch_cdn_chunk(
                        client, 2, cdn_state, fd.CHUNK_SIZE, 4, 5.0
                    ),  # pylint: disable=protected-access
                )
            return got0, got1

        got0, got1 = asyncio.run(_run())
        self.assertEqual(got0, chunk0)
        self.assertEqual(got1, chunk1)
        self.assertEqual(hash_rpc_calls["count"], 1)

    def test_decoupled_disk_writer_preserves_pause_and_background_checkpoint(self):
        chunks = [bytes([65 + i]) * rd.CHUNK_SIZE for i in range(4)]
        media = SimpleNamespace(file_id="FID_DECOUPLED")
        paused = {"flag": False}
        flushed_bytes: list[int] = []

        async def _chunk_gen(*_a, **_kw):
            for idx, data in enumerate(chunks):
                yield idx, data
                await asyncio.sleep(0.01)

        async def _on_flush(_p: str, written: int):
            await asyncio.sleep(0.02)
            flushed_bytes.append(written)

        async def _progress(down: int, _total: int):
            if down >= rd.CHUNK_SIZE:
                paused["flag"] = True

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            target = os.path.join(tmp, "video.mp4")
            with mock.patch.object(
                rd,
                "FileId",
                SimpleNamespace(
                    decode=lambda _v: FileId(
                        file_type=FileType.DOCUMENT,
                        dc_id=2,
                        media_id=1,
                        access_hash=2,
                    )
                ),
            ), mock.patch.object(
                fd, "iter_file_chunks_unordered", side_effect=_chunk_gen
            ), mock.patch.object(
                rd, "PROGRESS_FLUSH_INTERVAL_SECONDS", 0.0
            ):
                outcome = asyncio.run(
                    rd.download_media_resumable(
                        SimpleNamespace(),
                        media,
                        target,
                        expected_size=len(chunks) * rd.CHUNK_SIZE,
                        should_pause=lambda: paused["flag"],
                        progress_cb=_progress,
                        on_chunk_flushed=_on_flush,
                        use_fast_pool=True,
                    )
                )
            self.assertEqual(outcome.status, rd.ResumableDownloadResult.PAUSED)
            self.assertGreaterEqual(outcome.bytes_written, rd.CHUNK_SIZE)
            self.assertTrue(os.path.exists(rd.resume_bitmap_path(outcome.path)))
            self.assertTrue(flushed_bytes)

    def test_download_stat_o_active_live_snapshot_and_terminal_persistence(self):
        with ds._lock:  # pylint: disable=protected-access
            ds._download_result.clear()  # pylint: disable=protected-access
            ds._completed_order.clear()  # pylint: disable=protected-access
            ds._active_keys.clear()  # pylint: disable=protected-access
            ds._live_keys.clear()  # pylint: disable=protected-access

        try:
            with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
                task_store.configure_sqlite(os.path.join(tmp, "stat.db"))
                for mid in range(1, 201):
                    ds.mark_download_finished(
                        500, mid, ds.TASK_STATUS_COMPLETED, total_size=100
                    )
                    task_store.mark_finished(
                        500, mid, task_store.TASK_STATUS_COMPLETED, total_bytes=100
                    )

                node = TaskNode(chat_id=500, task_id=1)
                cli = SimpleNamespace(stop_transmission=lambda: None)
                asyncio.run(
                    ds.update_download_status(
                        50, 200, 999, "active.mp4", 1.0, node, cli, "/tmp/active.mp4"
                    )
                )
                live_map, _, _ = ds.get_live_download_snapshot()
                self.assertEqual(list(live_map.keys()), [500])
                self.assertEqual(list(live_map[500].keys()), [999])
                self.assertIsNotNone(ds.get_task_stat(500, 999))
                self.assertEqual(
                    list(ds.get_chat_download_stats(500, active_only=True).keys()),
                    [999],
                )
                task_store.configure(None)
        finally:
            with ds._lock:  # pylint: disable=protected-access
                ds._download_result.clear()  # pylint: disable=protected-access
                ds._completed_order.clear()  # pylint: disable=protected-access
                ds._active_keys.clear()  # pylint: disable=protected-access
                ds._live_keys.clear()  # pylint: disable=protected-access

    def test_default_transmissions_floor_and_scan_backpressure(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            app_inst = Application(
                os.path.join(tmp, "c.yaml"),
                os.path.join(tmp, "d.yaml"),
                "floor_test",
            )
            try:
                app_inst.assign_config(
                    {
                        "api_id": 1,
                        "api_hash": "h",
                        "media_types": ["document"],
                        "file_formats": {"document": ["all"]},
                        "max_download_task": 1,
                    }
                )
                self.assertEqual(
                    app_inst.max_concurrent_transmissions,
                    fd.MAX_DC_POOL_SIZE * 2,
                )
            finally:
                app_inst.executor.shutdown(wait=False)
                app_inst.loop.close()

        # Worker-aware soft backpressure pauses scanning when workers are active
        # and queue exceeds high water, then resumes once drained below low water.
        async def _run_bp():
            while not media_downloader.queue.empty():
                media_downloader.queue.get_nowait()
            node = TaskNode(chat_id=888, task_id=1)
            prev_workers = (
                media_downloader._active_worker_loops
            )  # pylint: disable=protected-access
            prev_running = media_downloader.app.is_running
            media_downloader.app.is_running = True
            try:
                with mock.patch.object(
                    media_downloader, "SCAN_QUEUE_HIGH_WATER", 4
                ), mock.patch.object(media_downloader, "SCAN_QUEUE_LOW_WATER", 2):
                    for i in range(5):
                        media_downloader.queue.put_nowait((i, node, 1))
                    # With 0 workers, never blocks (safe for standalone scan tests).
                    media_downloader._active_worker_loops = (
                        0  # pylint: disable=protected-access
                    )
                    await asyncio.wait_for(
                        media_downloader._wait_for_scan_queue_capacity(
                            node
                        ),  # pylint: disable=protected-access
                        timeout=0.5,
                    )
                    # With active worker, waits until queue drains to low water.
                    media_downloader._active_worker_loops = (
                        1  # pylint: disable=protected-access
                    )
                    bp_task = asyncio.create_task(
                        media_downloader._wait_for_scan_queue_capacity(
                            node
                        )  # pylint: disable=protected-access
                    )
                    await asyncio.sleep(0.05)
                    self.assertFalse(bp_task.done())
                    for _ in range(3):
                        media_downloader.queue.get_nowait()
                    await asyncio.wait_for(bp_task, timeout=1.0)
            finally:
                media_downloader._active_worker_loops = (
                    prev_workers  # pylint: disable=protected-access
                )
                media_downloader.app.is_running = prev_running
                while not media_downloader.queue.empty():
                    media_downloader.queue.get_nowait()

        asyncio.run(_run_bp())

    def test_download_task_passes_prefetched_record_and_skips_redundant_get_task(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            prev_save = media_downloader.app.save_path
            prev_temp = media_downloader.app.temp_save_path
            prev_types = list(media_downloader.app.media_types)
            prev_formats = dict(media_downloader.app.file_formats)
            media_downloader.app.save_path = tmp
            media_downloader.app.temp_save_path = os.path.join(tmp, "temp")
            media_downloader.app.media_types = ["document"]
            media_downloader.app.file_formats = {"document": ["all"]}
            task_store.configure_sqlite(os.path.join(tmp, "tasks.db"))
            try:
                doc = SimpleNamespace(
                    file_id="FID_PREF",
                    file_unique_id="uid-pref",
                    file_size=128,
                    file_name="tiny.bin",
                    mime_type="application/octet-stream",
                )
                msg = SimpleNamespace(
                    id=777,
                    chat=SimpleNamespace(id=4321, title="PrefChat"),
                    date=None,
                    caption="",
                    caption_entities=None,
                    media_group_id=None,
                    media=True,
                    text=None,
                    document=doc,
                    photo=None,
                    video=None,
                    audio=None,
                    voice=None,
                    video_note=None,
                )

                class _DirectClient:
                    async def download_media(self, _m, file_name=None, **_kw):
                        os.makedirs(os.path.dirname(file_name), exist_ok=True)
                        with open(file_name, "wb") as fh:
                            fh.write(b"Z" * 128)
                        return file_name

                node = TaskNode(chat_id=4321, task_id=1)
                with mock.patch.object(
                    task_store,
                    "get_task",
                    side_effect=AssertionError("redundant get_task must be skipped"),
                ):
                    asyncio.run(
                        media_downloader.download_task(_DirectClient(), msg, node)
                    )
                self.assertEqual(
                    node.download_status[777], DownloadStatus.SuccessDownload
                )
            finally:
                task_store.configure(None)
                media_downloader.app.save_path = prev_save
                media_downloader.app.temp_save_path = prev_temp
                media_downloader.app.media_types = prev_types
                media_downloader.app.file_formats = prev_formats


class Wave3RealWorldOptimizationsTestCase(unittest.TestCase):
    """Verify Phase 5A-5C real-world Linux TCP DRS, speed estimator, hedging, failover, uploads, and batch SQL."""

    def tearDown(self):
        asyncio.run(fd.close_all_pools())
        ft.clear_dc_options()
        ft._reset_linux_buf_policy_cache()  # pylint: disable=protected-access

    def test_tune_socket_preserves_linux_drs_when_rmem_max_below_tcp_rmem(self):
        import socket as _socket  # pylint: disable=import-outside-toplevel

        opts_set: list[tuple[int, int, int]] = []

        class _FakeSock:
            def setsockopt(self, level: int, optname: int, value: int) -> None:
                opts_set.append((level, optname, value))

        proc_default_linux = {
            "/proc/sys/net/ipv4/tcp_moderate_rcvbuf": [1],
            "/proc/sys/net/core/rmem_max": [212992],
            "/proc/sys/net/core/wmem_max": [212992],
            "/proc/sys/net/ipv4/tcp_rmem": [4096, 131072, 6291456],
            "/proc/sys/net/ipv4/tcp_wmem": [4096, 16384, 4194304],
        }
        ft._reset_linux_buf_policy_cache()  # pylint: disable=protected-access
        with mock.patch.object(ft.sys, "platform", "linux"), mock.patch.object(
            ft, "_read_proc_ints", side_effect=lambda p: proc_default_linux.get(p, [])
        ):
            ft.tune_socket(_FakeSock())
        optnames = [o[1] for o in opts_set]
        self.assertIn(_socket.TCP_NODELAY, optnames)
        self.assertIn(_socket.SO_KEEPALIVE, optnames)
        self.assertNotIn(_socket.SO_RCVBUF, optnames)
        self.assertNotIn(_socket.SO_SNDBUF, optnames)

        # When admin raised rmem_max/wmem_max >= tcp_rmem[2], explicit hints apply.
        opts_set.clear()
        proc_tuned_linux = {
            "/proc/sys/net/ipv4/tcp_moderate_rcvbuf": [1],
            "/proc/sys/net/core/rmem_max": [8388608],
            "/proc/sys/net/core/wmem_max": [8388608],
            "/proc/sys/net/ipv4/tcp_rmem": [4096, 131072, 6291456],
            "/proc/sys/net/ipv4/tcp_wmem": [4096, 16384, 4194304],
        }
        ft._reset_linux_buf_policy_cache()  # pylint: disable=protected-access
        with mock.patch.object(ft.sys, "platform", "linux"), mock.patch.object(
            ft, "_read_proc_ints", side_effect=lambda p: proc_tuned_linux.get(p, [])
        ):
            ft.tune_socket(_FakeSock())
        optnames2 = [o[1] for o in opts_set]
        self.assertIn(_socket.SO_RCVBUF, optnames2)
        self.assertIn(_socket.SO_SNDBUF, optnames2)

    def test_speed_estimator_ignores_small_files_and_tracks_aggregate_throughput(self):
        from module.download_speed import (  # pylint: disable=import-outside-toplevel
            TransferSpeedEstimator,
        )

        est = TransferSpeedEstimator()
        # 1) Small 15 KiB photos over 150ms RTT (~0.8 Mbps individually) do NOT
        # pollute EWMA downward once a 1 MiB chunk established a 16 Mbps link.
        est.on_chunk_completed(1024 * 1024, 500.0, now=100.0)
        self.assertTrue(est.is_fast(now=100.0))
        for i in range(20):
            est.on_chunk_completed(15 * 1024, 150.0, now=100.0 + i * 0.05)
        self.assertTrue(est.is_fast(now=101.0))

        # 2) High-RTT pipelined link: each 1 MiB chunk reports 3000ms individual
        # duration (2.79 Mbps < 3 Mbps), but 8 chunks finish within 1.5s (>40 Mbps
        # aggregate), so is_fast() remains True!
        est2 = TransferSpeedEstimator()
        for i in range(8):
            est2.on_chunk_completed(1024 * 1024, 3000.0, now=200.0 + i * 0.15)
        self.assertLess(est2.get_bitrate(now=201.1), 3_000_000.0)
        self.assertGreater(est2.get_aggregate_bitrate(now=201.1), 30_000_000.0)
        self.assertTrue(est2.is_fast(now=201.1))

    def test_tail_chunk_hedged_retry_recovers_from_stalled_socket(self):
        import time as _time  # pylint: disable=import-outside-toplevel

        client = _WeakFakeClient(max_concurrent_transmissions=8)
        chunk3_attempts = {"n": 0}
        chunk3_cancelled = {"flag": False}

        async def _fake_fetch(_cli, _loc, _dc, offset, *_a, **_kw):
            idx = offset // fd.CHUNK_SIZE
            if idx < 3:
                await asyncio.sleep(0.01)
                return bytes([65 + idx]) * fd.CHUNK_SIZE
            chunk3_attempts["n"] += 1
            if chunk3_attempts["n"] == 1:
                try:
                    await asyncio.sleep(5.0)
                except asyncio.CancelledError:
                    chunk3_cancelled["flag"] = True
                    raise
            await asyncio.sleep(0.01)
            return b"D" * fd.CHUNK_SIZE

        async def _run():
            t0 = _time.monotonic()
            got: dict[int, bytes] = {}
            with mock.patch.object(
                fd, "_fetch_chunk_with_failover", side_effect=_fake_fetch
            ), mock.patch.object(fd, "TAIL_HEDGE_MIN_SECONDS", 0.08):
                async for idx, data in fd.iter_file_chunks_unordered(
                    client,
                    FileId(
                        file_type=FileType.DOCUMENT,
                        dc_id=2,
                        media_id=1,
                        access_hash=2,
                    ),
                    expected_size=4 * fd.CHUNK_SIZE,
                    chunk_indices=[0, 1, 2, 3],
                    pipeline_depth=4,
                ):
                    got[idx] = data
            return got, _time.monotonic() - t0

        got, elapsed = asyncio.run(_run())
        self.assertEqual(sorted(got.keys()), [0, 1, 2, 3])
        self.assertEqual(got[3][:1], b"D")
        self.assertEqual(chunk3_attempts["n"], 2)
        self.assertTrue(chunk3_cancelled["flag"])
        self.assertLess(elapsed, 1.0)

    def test_dc_options_prefers_port_443_and_fast_connection_rotates_on_failure(self):
        cfg = SimpleNamespace(
            dc_options=[
                SimpleNamespace(
                    id=4,
                    ip_address="149.154.167.90",
                    port=5222,
                    ipv6=False,
                    media_only=True,
                    tcpo_only=False,
                    cdn=False,
                ),
                SimpleNamespace(
                    id=4,
                    ip_address="149.154.167.91",
                    port=443,
                    ipv6=False,
                    media_only=True,
                    tcpo_only=False,
                    cdn=False,
                ),
                SimpleNamespace(
                    id=4,
                    ip_address="149.154.167.92",
                    port=443,
                    ipv6=False,
                    media_only=True,
                    tcpo_only=False,
                    cdn=False,
                ),
            ]
        )
        ft.update_dc_options(cfg, test_mode=False)
        first_addr = ft.resolve_dc_address(4, False, False, media=True)
        self.assertEqual(first_addr[1], 443)

        tried_addrs: list[tuple[str, int]] = []

        class _FlakyProto:
            def __init__(self, **_kw):
                pass

            async def connect(self, address):
                tried_addrs.append(address)
                if len(tried_addrs) == 1:
                    raise OSError("dead endpoint")

            async def close(self):
                return None

        async def _run():
            conn = ft.FastConnection(
                dc_id=4,
                test_mode=False,
                ipv6=False,
                proxy={},
                media=True,
                protocol_factory=_FlakyProto,
            )
            with mock.patch.object(ft.asyncio, "sleep", new=mock.AsyncMock()):
                await conn.connect()

        asyncio.run(_run())
        self.assertEqual(len(tried_addrs), 2)
        self.assertNotEqual(tried_addrs[0], tried_addrs[1])

    def test_cross_dc_semaphore_fairness_and_cdn_reupload_coalescing(self):
        # 1) Cold DC4 stuck in pool.acquire() must NOT hold client semaphore slots
        # needed by an already-warm DC2!
        client = _WeakFakeClient(max_concurrent_transmissions=1)
        dc4_entered = asyncio.Event()
        dc4_release = asyncio.Event()

        class _WarmSess:
            auth_key = b"w" * 256
            test_mode = False
            connection = None

            async def start(self):
                return None

            async def stop(self):
                return None

            async def send(self, _query, timeout=20.0):
                del timeout
                return raw.types.upload.File(
                    type=raw.types.storage.FileUnknown(), mtime=0, bytes=b"WARM"
                )

        async def _run_fairness():
            pool2, sem = fd._get_pool_and_semaphore(
                client, 2, 1
            )  # pylint: disable=protected-access
            pool4, _ = fd._get_pool_and_semaphore(
                client, 4, 1
            )  # pylint: disable=protected-access
            del sem
            pool2._slots.append(
                fd._SessionSlot(_WarmSess(), is_primary=True)
            )  # pylint: disable=protected-access

            async def _slow_dc4_acquire():
                dc4_entered.set()
                await dc4_release.wait()
                return fd._SessionSlot(
                    _WarmSess(), is_primary=True
                )  # pylint: disable=protected-access

            pool4.acquire = _slow_dc4_acquire  # type: ignore[method-assign]
            dc4_task = asyncio.create_task(
                fd._fetch_chunk_with_failover(  # pylint: disable=protected-access
                    client,
                    fd.build_input_file_location(
                        FileId(
                            file_type=FileType.DOCUMENT,
                            dc_id=4,
                            media_id=1,
                            access_hash=2,
                        )
                    ),
                    {"dc_id": 4},
                    0,
                    1,
                    5.0,
                    1,
                )
            )
            await asyncio.wait_for(dc4_entered.wait(), timeout=0.5)
            # Even with sem_limit=1, DC2 must succeed immediately while DC4 is connecting!
            dc2_data = await asyncio.wait_for(
                fd._fetch_chunk_with_failover(  # pylint: disable=protected-access
                    client,
                    fd.build_input_file_location(
                        FileId(
                            file_type=FileType.DOCUMENT,
                            dc_id=2,
                            media_id=1,
                            access_hash=2,
                        )
                    ),
                    {"dc_id": 2},
                    0,
                    1,
                    5.0,
                    1,
                ),
                timeout=0.5,
            )
            self.assertEqual(dc2_data, b"WARM")
            dc4_release.set()
            await asyncio.wait_for(dc4_task, timeout=0.5)

        asyncio.run(_run_fairness())

        # 2) Concurrent CDN chunks hitting CdnFileReuploadNeeded coalesce into 1 RPC.
        chunk0 = os.urandom(64 * 1024)
        chunk1 = os.urandom(64 * 1024)
        enc_key = os.urandom(32)
        enc_iv = os.urandom(16)
        ct0 = aes.ctr256_encrypt(
            chunk0, enc_key, bytearray(enc_iv[:-4] + (0).to_bytes(4, "big"))
        )
        ct1 = aes.ctr256_encrypt(
            chunk1,
            enc_key,
            bytearray(enc_iv[:-4] + (fd.CHUNK_SIZE // 16).to_bytes(4, "big")),
        )
        h0 = raw.types.FileHash(
            offset=0, limit=len(chunk0), hash=hashlib.sha256(chunk0).digest()
        )
        h1 = raw.types.FileHash(
            offset=fd.CHUNK_SIZE,
            limit=len(chunk1),
            hash=hashlib.sha256(chunk1).digest(),
        )
        redirect = raw.types.upload.FileCdnRedirect(
            dc_id=203,
            file_token=b"tok-reup",
            encryption_key=enc_key,
            encryption_iv=enc_iv,
            file_hashes=[],
        )
        reup_calls = {"count": 0}
        seen_reup: dict[int, bool] = {}

        class _OriginReup:
            auth_key = b"o" * 256
            test_mode = False
            connection = None

            async def send(self, _query, timeout=20.0):
                del timeout
                reup_calls["count"] += 1
                await asyncio.sleep(0.03)
                return [h0, h1]

        class _CdnReup:
            auth_key = b"c" * 256
            test_mode = False
            connection = None

            async def send(self, query, timeout=20.0):
                del timeout
                off = int(query.offset)
                if not seen_reup.get(off):
                    seen_reup[off] = True
                    return raw.types.upload.CdnFileReuploadNeeded(
                        request_token=b"same-req-tok"
                    )
                return raw.types.upload.CdnFile(bytes=ct0 if off == 0 else ct1)

        async def _run_reup():
            cli = _WeakFakeClient(max_concurrent_transmissions=4)
            cdn_state = {"redirect": redirect, "hashes": {}}
            opool = fd._DCSessionPool(
                cli, dc_id=2, max_size=2
            )  # pylint: disable=protected-access
            cpool = fd._DCSessionPool(
                cli, dc_id=203, max_size=2, is_cdn=True
            )  # pylint: disable=protected-access
            opool._slots.append(
                fd._SessionSlot(_OriginReup(), is_primary=True)
            )  # pylint: disable=protected-access
            cpool._slots.append(
                fd._SessionSlot(_CdnReup(), is_primary=True)
            )  # pylint: disable=protected-access
            sem = asyncio.Semaphore(4)
            with mock.patch.object(
                fd,
                "_get_pool_and_semaphore",
                side_effect=lambda _c, _d, _m, is_cdn=False: (
                    cpool if is_cdn else opool,
                    sem,
                ),
            ):
                r0, r1 = await asyncio.gather(
                    fd._fetch_cdn_chunk(
                        cli, 2, cdn_state, 0, 4, 5.0
                    ),  # pylint: disable=protected-access
                    fd._fetch_cdn_chunk(
                        cli, 2, cdn_state, fd.CHUNK_SIZE, 4, 5.0
                    ),  # pylint: disable=protected-access
                )
            return r0, r1

        r0, r1 = asyncio.run(_run_reup())
        self.assertEqual(r0, chunk0)
        self.assertEqual(r1, chunk1)
        self.assertEqual(reup_calls["count"], 1)

    def test_decoupled_upload_worker_does_not_block_download_task(self):
        import time as _time  # pylint: disable=import-outside-toplevel

        async def _run():
            prev_enable = media_downloader.app.cloud_drive_config.enable_upload_file
            prev_running = media_downloader.app.is_running
            prev_uq = media_downloader._upload_queue  # pylint: disable=protected-access
            prev_pending = (
                media_downloader._pending_uploads
            )  # pylint: disable=protected-access
            media_downloader.app.cloud_drive_config.enable_upload_file = True
            media_downloader.app.is_running = True
            media_downloader._upload_queue = asyncio.Queue(
                maxsize=4
            )  # pylint: disable=protected-access
            media_downloader._pending_uploads = 0  # pylint: disable=protected-access
            upload_started = asyncio.Event()
            upload_release = asyncio.Event()

            async def _slow_upload(*_a, **_kw):
                upload_started.set()
                await upload_release.wait()
                return True

            worker_task = asyncio.create_task(
                media_downloader._upload_worker()
            )  # pylint: disable=protected-access
            await asyncio.sleep(0.01)
            try:
                node = TaskNode(chat_id=901, task_id=1)
                msg = SimpleNamespace(
                    id=55,
                    media=None,
                    text=None,
                    document=None,
                    photo=None,
                    video=None,
                    audio=None,
                    voice=None,
                    video_note=None,
                )
                with mock.patch(
                    "media_downloader.download_media",
                    new=mock.AsyncMock(
                        return_value=(DownloadStatus.SuccessDownload, "/tmp/fake.mp4")
                    ),
                ), mock.patch(
                    "media_downloader.os.path.getsize", return_value=1024
                ), mock.patch(
                    "media_downloader.upload_telegram_chat", new=mock.AsyncMock()
                ), mock.patch.object(
                    media_downloader.app, "upload_file", side_effect=_slow_upload
                ), mock.patch(
                    "media_downloader.report_bot_download_status",
                    new=mock.AsyncMock(),
                ):
                    t0 = _time.monotonic()
                    await media_downloader.download_task(SimpleNamespace(), msg, node)
                    elapsed_ms = (_time.monotonic() - t0) * 1000.0
                    # download_task returns immediately without waiting for slow rclone upload!
                    self.assertLess(elapsed_ms, 100.0)
                    await asyncio.wait_for(upload_started.wait(), timeout=0.5)
                    upload_release.set()
                    await asyncio.sleep(0.05)
                self.assertEqual(node.upload_success_count, 1)
                self.assertEqual(
                    media_downloader._pending_uploads, 0
                )  # pylint: disable=protected-access
            finally:
                worker_task.cancel()
                await asyncio.gather(worker_task, return_exceptions=True)
                media_downloader.app.cloud_drive_config.enable_upload_file = prev_enable
                media_downloader.app.is_running = prev_running
                media_downloader._upload_queue = (
                    prev_uq  # pylint: disable=protected-access
                )
                media_downloader._pending_uploads = (
                    prev_pending  # pylint: disable=protected-access
                )

        asyncio.run(_run())

    def test_task_store_batch_known_key_cache_skips_per_message_selects(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            task_store.configure_sqlite(os.path.join(tmp, "batch_scan.db"))
            try:
                # Seed 1 pre-existing record with resume state.
                task_store.mark_pending(-1007, 1)
                task_store.update_resume_progress(
                    -1007, 1, "/tmp/r.part", 2048, file_unique_id="uid-keep"
                )
                with task_store.batch():
                    for mid in range(1, 101):
                        task_store.mark_pending(-1007, mid)
                # Pre-existing resume metadata MUST still be preserved.
                rec1 = task_store.get_task(-1007, 1)
                self.assertIsNotNone(rec1)
                assert rec1 is not None
                self.assertEqual(rec1["resume_bytes"], 2048)
                self.assertEqual(rec1["file_unique_id"], "uid-keep")
                rec100 = task_store.get_task(-1007, 100)
                self.assertIsNotNone(rec100)
                assert rec100 is not None
                self.assertEqual(rec100["status"], task_store.TASK_STATUS_PENDING)
            finally:
                task_store.configure(None)
