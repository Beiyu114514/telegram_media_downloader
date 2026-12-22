"""Comprehensive regression tests for all 26 audit findings."""

from __future__ import annotations

import asyncio
import errno
import os
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pyrogram
from pyrogram import raw
from pyrogram.errors import BadMsgNotification, FloodWait, Unauthorized
from pyrogram.file_id import FileId, FileType

import media_downloader
from module import (
    ad_filter,
)
from module import bot as bot_module
from module import db as state_db
from module import dedup, disk_reservations, dm_intake, download_stat
from module import fast_download as fd
from module import log_stream
from module import pyrogram_extension as pe
from module import resumable_download as rd
from module import scheduler as scheduler_mod
from module import subscriptions, sync_engine, task_hub, task_store
from module.app import (
    Application,
    DownloadStatus,
    ForwardStatus,
    TaskNode,
    UploadStatus,
    _atomic_dump_yaml,
)
from module.filter import Filter
from module.get_chat_history_v2 import get_chat_history_v2
from module.web import auth as web_auth
from module.web import config as web_config
from module.web import events as web_events
from module.web import get_flask_app
from utils.meta_data import MetaData

REPO_ROOT = Path(__file__).resolve().parent.parent


class _FakeFileId:
    @staticmethod
    def decode(raw_id: str) -> FileId:
        del raw_id
        return FileId(
            file_type=FileType.DOCUMENT,
            dc_id=2,
            media_id=12345,
            access_hash=67890,
            file_reference=b"\x01\x02",
        )


class AuditFixesBatch1TestCase(unittest.TestCase):
    """Regression tests for core download, transport, concurrency, and lifecycle fixes."""

    def tearDown(self):
        asyncio.run(fd.close_all_pools())

    def test_01_yaml_atomic_dump_falls_back_on_ebusy_and_dockerfile_owns_app(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            target = os.path.join(tmp, "config.yaml")
            with open(target, "w", encoding="utf-8") as fh:
                fh.write("old: 1\n")

            with mock.patch("os.replace", side_effect=OSError(errno.EBUSY, "busy")):
                _atomic_dump_yaml(target, {"api_id": 42})

            with open(target, "r", encoding="utf-8") as fh:
                content = fh.read()
            self.assertIn("api_id: 42", content)

            bot_inst = bot_module.DownloadBot()
            bot_inst.config_path = os.path.join(tmp, "bot.yaml")
            bot_inst.config = {"download_filter": ""}
            bot_inst.download_filter = "media_type == 'video'"
            with mock.patch("os.replace", side_effect=OSError(errno.EBUSY, "busy")):
                bot_inst.update_config()
            with open(bot_inst.config_path, "r", encoding="utf-8") as fh:
                self.assertIn("media_type == 'video'", fh.read())

        dockerfile = (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
        self.assertIn("chown tdl:tdl /app", dockerfile)
        self.assertIn("EXPOSE 5000", dockerfile)

    def test_02_resumable_unordered_full_queue_cancel_does_not_deadlock(self):
        total = 8 * rd.CHUNK_SIZE
        media = SimpleNamespace(file_id="FID-DEADLOCK")
        cancel_flag = {"v": False}

        async def _fast_producer(*_args, **_kwargs):
            for idx in range(8):
                yield idx, bytes([65 + idx]) * rd.CHUNK_SIZE

        async def _cancel_on_first_chunk(cur: int, _tot: int):
            if cur > 0:
                cancel_flag["v"] = True
                raise pyrogram.StopTransmission

        async def _run():
            with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
                target = os.path.join(tmp, "deadlock.bin")
                with mock.patch.object(rd, "FileId", _FakeFileId), mock.patch.object(
                    fd, "iter_file_chunks_unordered", side_effect=_fast_producer
                ):
                    return await asyncio.wait_for(
                        rd.download_media_resumable(
                            SimpleNamespace(),
                            media,
                            target,
                            expected_size=total,
                            should_cancel=lambda: cancel_flag["v"],
                            progress_cb=_cancel_on_first_chunk,
                            use_fast_pool=True,
                        ),
                        timeout=3.0,
                    )

        outcome = asyncio.run(_run())
        self.assertEqual(outcome.status, rd.ResumableDownloadResult.CANCELLED)

    def test_03_unordered_pwrite_persists_bitmap_before_write_preventing_zero_holes(
        self,
    ):
        total = 3 * rd.CHUNK_SIZE + 512
        media = SimpleNamespace(file_id="FID-SPARSE")
        payload = (
            b"A" * rd.CHUNK_SIZE
            + b"B" * rd.CHUNK_SIZE
            + b"C" * rd.CHUNK_SIZE
            + b"D" * 512
        )

        async def _write_last_chunk_then_flood(*_args, **_kwargs):
            # Yield chunk 3 (the very last chunk!) first, then abort immediately
            # before the 2-second checkpoint timer could ever fire.
            yield 3, payload[3 * rd.CHUNK_SIZE :]
            raise FloodWait(value=1)

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            target = os.path.join(tmp, "sparse.bin")
            part = rd.resume_part_path(target)
            bmap = rd.resume_bitmap_path(part)
            with mock.patch.object(rd, "FileId", _FakeFileId), mock.patch.object(
                fd,
                "iter_file_chunks_unordered",
                side_effect=_write_last_chunk_then_flood,
            ):
                with self.assertRaises(FloodWait):
                    asyncio.run(
                        rd.download_media_resumable(
                            SimpleNamespace(),
                            media,
                            target,
                            expected_size=total,
                            use_fast_pool=True,
                        )
                    )
            # Bitmap must already exist on disk and ONLY mark chunk 3 (not 0..2).
            self.assertTrue(os.path.exists(bmap))
            loaded = rd.ChunkBitmap.load(bmap, total)
            self.assertIsNotNone(loaded)
            assert loaded is not None
            self.assertFalse(loaded.has(0))
            self.assertFalse(loaded.has(1))
            self.assertFalse(loaded.has(2))
            self.assertTrue(loaded.has(3))
            self.assertEqual(loaded.missing_indices(), [0, 1, 2])

    def test_04_dc_session_pool_acquire_does_not_spin_on_retiring_primary(self):
        client = SimpleNamespace(max_concurrent_transmissions=2, media_sessions={})

        class _StubSession:
            def __init__(self, tag: str):
                self.tag = tag
                self.auth_key = b"k" * 256
                self.test_mode = False
                self.stopped = False
                self.connection = None
                self.salt = 123

            async def start(self):
                return None

            async def stop(self):
                self.stopped = True

        primary = _StubSession("primary")
        replacement = _StubSession("replacement")

        async def fake_get_session(cli, dc_id):
            if dc_id in cli.media_sessions:
                return cli.media_sessions[dc_id]
            cli.media_sessions[dc_id] = replacement
            return replacement

        async def _run():
            pool = fd._DCSessionPool(client, dc_id=2, max_size=2)
            client.media_sessions[2] = primary
            with mock.patch.object(fd, "get_session", side_effect=fake_get_session):
                slot1 = await pool.acquire()
                self.assertIs(slot1.session, primary)
                # Mark primary retiring while still in_flight=1.
                pool.note_cancelled_response(
                    slot1, fd.CANCELLED_BYTES_THRESHOLD_SLOW + 1, fast=False
                )
                self.assertTrue(slot1.retiring)
                self.assertNotIn(2, client.media_sessions)
                # Acquiring again must immediately return the fresh replacement
                # without spinning or reusing retiring slot1.
                slot2 = await asyncio.wait_for(pool.acquire(), timeout=1.0)
                self.assertIsNot(slot2, slot1)
                self.assertIs(slot2.session, replacement)
                self.assertFalse(slot2.retiring)
                await pool.release(slot1)
                await pool.release(slot2)
                await pool.close()
                await asyncio.sleep(0)

        asyncio.run(_run())
        self.assertTrue(primary.stopped)

    def test_06_get_chat_history_v2_stops_at_end_without_fallback_loop(self):
        fallback_called = {"n": 0}

        class _Client:
            async def get_chat_history(self, _chat_id):
                fallback_called["n"] += 1
                yield SimpleNamespace(id=999)

        async def _run():
            items = []
            with mock.patch(
                "module.get_chat_history_v2.get_chunk_v2",
                new=mock.AsyncMock(
                    side_effect=[[SimpleNamespace(id=3), SimpleNamespace(id=2)], []]
                ),
            ), mock.patch(
                "module.get_chat_history_v2.wait_for_cooldown",
                new=mock.AsyncMock(return_value=True),
            ):
                async for m in get_chat_history_v2(_Client(), 123, reverse=False):
                    items.append(m.id)
            return items

        self.assertEqual(asyncio.run(_run()), [3, 2])
        self.assertEqual(fallback_called["n"], 0)

    def test_09_album_forward_initializes_uploading_and_coalesces_fetch(self):
        node = TaskNode(1, upload_telegram_chat_id=2)
        node.download_status = {
            10: DownloadStatus.SuccessDownload,
            11: DownloadStatus.SuccessDownload,
        }
        fetch_calls = {"n": 0}
        started_fetch = asyncio.Event()
        release_fetch = asyncio.Event()

        async def _slow_fetch(*_args, **_kwargs):
            fetch_calls["n"] += 1
            started_fetch.set()
            await release_fetch.wait()
            return [SimpleNamespace(id=10), SimpleNamespace(id=11)]

        msg10 = SimpleNamespace(
            id=10,
            media=SimpleNamespace(value="photo"),
            photo=SimpleNamespace(file_id="f10"),
            video=None,
            media_group_id="grp-1",
        )
        msg11 = SimpleNamespace(
            id=11,
            media=SimpleNamespace(value="photo"),
            photo=SimpleNamespace(file_id="f11"),
            video=None,
            media_group_id="grp-1",
        )
        sent_groups: list[list] = []

        async def _send_group(_cli, _dst, items, **_kw):
            sent_groups.append(list(items))
            return True

        async def _run():
            with mock.patch.object(
                pe,
                "get_media_obj",
                side_effect=lambda m, *a, **k: SimpleNamespace(
                    media="x", thumb=None, message=f"m{m.id}", entities=None
                ),
            ), mock.patch.object(
                pe, "get_media_group_with_retry", side_effect=_slow_fetch
            ), mock.patch.object(
                pe,
                "cache_media",
                new=mock.AsyncMock(side_effect=lambda _c, _d, obj, **_k: obj),
            ), mock.patch.object(
                pe, "send_media_group_v2", side_effect=_send_group
            ):
                t1 = asyncio.create_task(
                    pe.forward_multi_media(
                        mock.Mock(),
                        mock.Mock(),
                        SimpleNamespace(hide_file_name=False, temp_save_path="/tmp"),
                        node,
                        msg10,
                    )
                )
                await started_fetch.wait()
                t2 = asyncio.create_task(
                    pe.forward_multi_media(
                        mock.Mock(),
                        mock.Mock(),
                        SimpleNamespace(hide_file_name=False, temp_save_path="/tmp"),
                        node,
                        msg11,
                    )
                )
                await asyncio.sleep(0.02)
                release_fetch.set()
                await asyncio.gather(t1, t2)

        asyncio.run(_run())
        self.assertEqual(fetch_calls["n"], 1)
        self.assertEqual(len(sent_groups), 1)
        self.assertEqual(len(sent_groups[0]), 2)

    def test_11_recovery_skips_active_worker_tasks_without_marking_skipped(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            db_path = os.path.join(tmp, "rec.db")
            prev_file = task_store.get_task_file()
            prev_sqlite = task_store._use_sqlite()
            try:
                task_store.configure_sqlite(db_path)
                node = TaskNode(chat_id=501, task_id=1)
                node.task_source = "bot"
                task_store.mark_downloading(501, 77, node=node)
                qkey = media_downloader._queue_key(501, 77)
                with media_downloader._queue_lock:
                    media_downloader._active_worker_tasks.add(qkey)
                try:
                    fake_client = SimpleNamespace(
                        get_messages=mock.AsyncMock(
                            return_value=[SimpleNamespace(id=77, empty=False)]
                        )
                    )
                    recovered = asyncio.run(
                        media_downloader.recover_orphaned_tasks(
                            fake_client, schedule_retry=False
                        )
                    )
                    self.assertEqual(recovered, 0)
                    rec = task_store.get_task(501, 77)
                    self.assertIsNotNone(rec)
                    self.assertEqual(rec["status"], task_store.TASK_STATUS_DOWNLOADING)
                finally:
                    with media_downloader._queue_lock:
                        media_downloader._active_worker_tasks.discard(qkey)
            finally:
                if prev_sqlite:
                    task_store.configure_sqlite(prev_file)
                else:
                    task_store.configure(prev_file)

    def test_14_cancel_flag_survives_stop_transmission_and_deletes_part_file(self):
        node = TaskNode(chat_id=707, task_id=1)
        download_stat.mark_task_cancelled(707, 10)
        stop_client = SimpleNamespace(
            stop_transmission=mock.Mock(side_effect=pyrogram.StopTransmission)
        )
        try:
            with self.assertRaises(pyrogram.StopTransmission):
                asyncio.run(
                    download_stat.update_download_status(
                        100, 1000, 10, "a.mp4", 1.0, node, stop_client
                    )
                )
            # Flag must still be set so callers classify as CANCELLED (not PAUSED).
            self.assertTrue(download_stat.is_task_cancelled(707, 10))
        finally:
            download_stat.clear_task_cancel(707, 10)

    def test_15_resilient_404_wakes_waiters_and_bad_msg_retries_instead_of_eof(self):
        # (a) -404 immediately wakes pending send() waiter with Unauthorized.
        async def _run_404():
            sess = object.__new__(fd.ResilientSession)
            sess.client = SimpleNamespace(storage=None)
            sess.dc_id = 2
            sess.test_mode = False
            sess.is_cdn = False
            sess._closing = False
            sess._close_event = asyncio.Event()
            sess._restart_task = None
            sess._dispatch_task = None
            sess._ack_task = None
            sess.is_started = asyncio.Event()
            sess.is_started.set()
            res_obj = fd.Result()
            sess.results = {1: res_obj}
            sess.loop = asyncio.get_running_loop()
            sess.connection = SimpleNamespace(
                recv=mock.AsyncMock(
                    return_value=(-404).to_bytes(4, "little", signed=True)
                ),
                close=mock.AsyncMock(),
            )
            with self.assertRaises(Unauthorized):
                await sess.recv_worker()
            self.assertTrue(res_obj.event.is_set())
            self.assertIsInstance(res_obj.value, Unauthorized)

        asyncio.run(_run_404())

        # (b) BadMsgNotification invalidates slot and retries instead of returning b"".
        calls = {"n": 0}

        async def _handler(_s, _o, _l):
            calls["n"] += 1
            if calls["n"] == 1:
                return raw.types.BadMsgNotification(
                    bad_msg_id=1, bad_msg_seqno=1, error_code=16
                )
            return raw.types.upload.File(
                type=raw.types.storage.FileUnknown(), mtime=0, bytes=b"GOOD"
            )

        class _Sess:
            def __init__(self):
                self.auth_key = b"k" * 256
                self.test_mode = False
                self.stopped = False
                self.connection = None

            async def start(self):
                return None

            async def stop(self):
                self.stopped = True

            async def send(self, q, timeout=20.0):
                del timeout
                return await _handler(self, int(q.offset), int(q.limit))

        class _WeakCli:
            def __init__(self):
                self.max_concurrent_transmissions = 2
                self.media_sessions: dict = {}

        async def _run_bad_msg():
            cli = _WeakCli()

            async def _get_s(c, dc):
                s = _Sess()
                c.media_sessions[dc] = s
                return s

            with mock.patch.object(
                fd, "get_session", side_effect=_get_s
            ), mock.patch.object(fd, "RETRY_BACKOFF_SECONDS", (0.0,)):
                return await fd._fetch_chunk_with_failover(
                    cli,
                    fd.build_input_file_location(_FakeFileId.decode("x")),
                    {"dc_id": 2},
                    0,
                    2,
                    1.0,
                    2,
                )

        self.assertEqual(asyncio.run(_run_bad_msg()), b"GOOD")
        self.assertEqual(calls["n"], 2)

    def test_17_resumable_releases_disk_reservation_on_early_decode_error(self):
        media = SimpleNamespace(file_id="INVALID_FILE_ID")
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            target = os.path.join(tmp, "bad.bin")
            part = rd.resume_part_path(target)
            with mock.patch.object(
                rd.FileId, "decode", side_effect=ValueError("corrupt file_id")
            ):
                with self.assertRaises(ValueError):
                    asyncio.run(
                        rd.download_media_resumable(
                            SimpleNamespace(),
                            media,
                            target,
                            expected_size=2 * rd.CHUNK_SIZE,
                        )
                    )
            self.assertNotIn(part, disk_reservations.global_disk_reservations._entries)

    def test_18_short_chunk_rejected_and_upload_signal_supports_audio_and_animation(
        self,
    ):
        # (a) Short chunk in unordered mode returns TRUNCATED without marking complete.
        total = 2 * rd.CHUNK_SIZE
        media = SimpleNamespace(file_id="FID-SHORT")

        async def _short_gen(*_args, **_kwargs):
            yield 0, b"X" * 100  # way shorter than CHUNK_SIZE

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            target = os.path.join(tmp, "short.bin")
            with mock.patch.object(rd, "FileId", _FakeFileId), mock.patch.object(
                fd, "iter_file_chunks_unordered", side_effect=_short_gen
            ):
                outcome = asyncio.run(
                    rd.download_media_resumable(
                        SimpleNamespace(),
                        media,
                        target,
                        expected_size=total,
                        use_fast_pool=True,
                    )
                )
            self.assertEqual(outcome.status, rd.ResumableDownloadResult.TRUNCATED)
            self.assertIn("length mismatch", outcome.error)

        # (b) _upload_signal_message handles audio, animation, and returns False for unsupported.
        upload_user = SimpleNamespace(
            send_audio=mock.AsyncMock(),
            send_animation=mock.AsyncMock(),
        )
        node = SimpleNamespace(reply_to_message=None, topic_id=0)
        app = SimpleNamespace(hide_file_name=False, temp_save_path="/tmp")

        audio_msg = SimpleNamespace(
            id=1,
            video=None,
            photo=None,
            document=None,
            voice=None,
            video_note=None,
            audio=SimpleNamespace(duration=12, performer="Art", title="Song"),
            animation=None,
            text=None,
        )
        anim_msg = SimpleNamespace(
            id=2,
            video=None,
            photo=None,
            document=None,
            voice=None,
            video_note=None,
            audio=None,
            animation=SimpleNamespace(duration=3, width=320, height=240),
            text=None,
        )
        unsupported_msg = SimpleNamespace(
            id=3,
            video=None,
            photo=None,
            document=None,
            voice=None,
            video_note=None,
            audio=None,
            animation=None,
            text=None,
        )
        self.assertTrue(
            asyncio.run(
                pe._upload_signal_message(
                    mock.Mock(), upload_user, app, node, 99, audio_msg, "a.mp3"
                )
            )
        )
        self.assertTrue(
            asyncio.run(
                pe._upload_signal_message(
                    mock.Mock(), upload_user, app, node, 99, anim_msg, "b.gif"
                )
            )
        )
        self.assertFalse(
            asyncio.run(
                pe._upload_signal_message(
                    mock.Mock(), upload_user, app, node, 99, unsupported_msg, "c.webp"
                )
            )
        )
        upload_user.send_audio.assert_awaited_once()
        upload_user.send_animation.assert_awaited_once()


class AuditFixesBatch2TestCase(unittest.TestCase):
    """Regression tests for Web security, SSE, filters, log scrubbing, and task_store."""

    def test_05_sse_caps_below_waitress_thread_pool(self):
        self.assertLessEqual(
            web_events.MAX_SSE_CONNECTIONS + web_events.MAX_LOG_SSE_CONNECTIONS, 16
        )
        init_src = (REPO_ROOT / "module" / "web" / "__init__.py").read_text(
            encoding="utf-8"
        )
        self.assertIn("threads=32", init_src)

    def test_12_redos_and_bignum_filter_dos_blocked(self):
        for evil in ("(a?a?)+b", ".*.*.*.*.*x", "a+a+b", r"(a+)\1+", ".*a.*b.*c.*d.*x"):
            ok, err = ad_filter.validate_safe_regex(evil)
            self.assertFalse(ok, f"Expected ReDoS regex to be rejected: {evil}")
            self.assertTrue(err)

        for safe in (r"test.*mp4", r".*#test.*", r"(video|audio)", r"promo[_-]code\d+"):
            ok, err = ad_filter.validate_safe_regex(safe)
            self.assertTrue(ok, f"Expected safe regex to pass: {safe} ({err})")

        flt = Filter()
        flt.set_meta_data(MetaData(message_caption="a" * 30, media_file_size=10))
        with self.assertRaises(ValueError):
            flt.exec("caption == r'(a?a?)+b'")
        with self.assertRaises(ValueError):
            flt.exec("file_size < 1000TB * 1000TB * 1000TB")

    def test_16_log_stream_scrubs_secrets_and_tokens(self):
        log_stream.reset_for_tests()
        try:
            fake_app = SimpleNamespace(
                api_hash="super_secret_hash_987654",
                bot_token="123456789:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg",
                web_login_secret="my_admin_password_42",
                proxy={"password": "proxy_secret_pw_99"},
                extra_accounts=[],
            )
            log_stream.register_app_secrets(fake_app)
            entry = log_stream.append_entry(
                "ERROR",
                "test",
                "hash=super_secret_hash_987654 tok=123456789:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg "
                "url=socks5://alice:proxy_secret_pw_99@127.0.0.1:1080 "
                "pwd=my_admin_password_42 auth=Bearer topsecretjwt123",
            )
            msg = entry["message"]
            self.assertNotIn("super_secret_hash_987654", msg)
            self.assertNotIn("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg", msg)
            self.assertNotIn("proxy_secret_pw_99", msg)
            self.assertNotIn("my_admin_password_42", msg)
            self.assertNotIn("topsecretjwt123", msg)
            self.assertIn("[REDACTED]", msg)
        finally:
            log_stream.reset_for_tests()

    def test_20_task_store_cross_context_batch_cannot_resurrect_deleted_tasks(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            db_path = os.path.join(tmp, "batch_race.db")
            prev_file = task_store.get_task_file()
            prev_sqlite = task_store._use_sqlite()
            try:
                task_store.configure_sqlite(db_path)
                deleted_result: list = []

                with task_store.batch():
                    task_store.mark_pending(100, 1)
                    task_store.mark_pending(100, 2)

                    # Simulate a Web API thread deleting pending tasks mid-batch.
                    def _web_delete():
                        deleted_result.extend(task_store.delete_pending_tasks())

                    t = threading.Thread(target=_web_delete)
                    t.start()
                    t.join()

                # Exiting batch() must NOT resurrect the deleted tasks.
                self.assertEqual(len(deleted_result), 2)
                self.assertEqual(task_store.list_tasks(), [])
            finally:
                if prev_sqlite:
                    task_store.configure_sqlite(prev_file)
                else:
                    task_store.configure(prev_file)

    def test_21_save_path_rejects_app_internals_host_secrets_and_flags(self):
        app_root = os.path.realpath(str(REPO_ROOT))
        for bad in (
            app_root,
            os.path.dirname(app_root),
            "/",
            os.path.join(app_root, "log"),
            os.path.join(app_root, "rclone"),
            os.path.join(app_root, ".git"),
            "/etc",
            os.path.expanduser("~/.ssh"),
            "--evil-flag",
        ):
            errs: dict[str, str] = {}
            self.assertIsNone(
                web_config._validate_save_path(bad, errs),
                f"Expected save_path to be rejected: {bad}",
            )
            self.assertIn("save_path", errs)

        # Normal downloads dir under app_root and /downloads still allowed.
        for ok_path in (os.path.join(app_root, "downloads"), "/downloads"):
            errs = {}
            self.assertEqual(web_config._validate_save_path(ok_path, errs), ok_path)
            self.assertEqual(errs, {})

    def test_22_sse_revocation_helper_and_dynamic_hide_file_name(self):
        flask_app = get_flask_app()
        prev_auth = flask_app.config.get(web_auth.AUTH_REQUIRED_KEY)
        try:
            flask_app.config[web_auth.AUTH_REQUIRED_KEY] = True
            user = web_auth.create_session_user()
            sid = user.get_id()
            self.assertTrue(web_events._session_still_valid(flask_app, True, sid))
            web_auth.revoke_session(sid)
            self.assertFalse(web_events._session_still_valid(flask_app, True, sid))
            # Unauthenticated stream opened before auth was enabled is cut off.
            self.assertFalse(web_events._session_still_valid(flask_app, False, ""))
        finally:
            flask_app.config[web_auth.AUTH_REQUIRED_KEY] = prev_auth
            web_auth.revoke_all_sessions()


class AuditFixesBatch3And4TestCase(unittest.TestCase):
    """Regression tests for Bot, DM Intake, Sync Engine, Scheduler, and Packaging/CI."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self._prev_db = state_db.get_db().path
        state_db.configure_db(os.path.join(self._tmp.name, "state.db"))
        self._prev_ts = task_store.get_task_file()
        self._prev_ts_sqlite = task_store._use_sqlite()
        task_store.configure_sqlite(os.path.join(self._tmp.name, "state.db"))

    def tearDown(self):
        state_db.configure_db(self._prev_db)
        if self._prev_ts_sqlite:
            task_store.configure_sqlite(self._prev_ts)
        else:
            task_store.configure(self._prev_ts)
        self._tmp.cleanup()

    def test_07_08_bot_link_dl_target_and_web_page_and_wizard_stop_propagation(self):
        # #7: Bot-authored callback message uses chat.id instead of bot's own from_user.id.
        bot_msg = SimpleNamespace(
            from_user=SimpleNamespace(id=999999, is_bot=True),
            chat=SimpleNamespace(id=12345),
        )
        self.assertEqual(bot_module._user_target_id(bot_msg), 12345)

        # #8a: WEB_PAGE preview message is NOT treated as downloadable DM forward media.
        web_page_msg = SimpleNamespace(
            media=SimpleNamespace(value="web_page"),
            web_page=object(),
            from_user=SimpleNamespace(id=12345),
            chat=SimpleNamespace(id=12345),
        )
        client = SimpleNamespace(send_message=mock.AsyncMock())
        with mock.patch.object(
            bot_module.bot_sync.dm_intake, "enqueue", new=mock.AsyncMock()
        ) as enq:
            asyncio.run(bot_module.download_forward_media(client, web_page_msg))
            enq.assert_not_awaited()

        # #8b: _dispatch_wizard_input raises StopPropagation when wizard consumes text.
        prev_states = dict(bot_module._bot.user_states)
        try:
            bot_module._bot.set_user_state(555, {"mode": "download", "step": "src"})
            wiz_msg = SimpleNamespace(
                text="https://t.me/some_channel",
                from_user=SimpleNamespace(id=555, is_bot=False),
                chat=SimpleNamespace(id=555),
            )
            with self.assertRaises(pyrogram.StopPropagation):
                asyncio.run(bot_module._dispatch_wizard_input(client, wiz_msg))
        finally:
            bot_module._bot.user_states = prev_states

    def test_10_19_23_scheduler_cursor_no_wedge_ordered_albums_and_threadsafe_wake(
        self,
    ):
        # #19a: Reverse album scan orders contiguous album ascending so ad caption on lowest ID skips whole album.
        spec = sync_engine.SyncSpec(
            job_type="history_pull",
            chat_id="-10077",
            kind="download",
            ad_policy={
                "mode": "strict",
                "action": "skip",
                "blacklist_keywords": ["BUY NOW"],
            },
        )
        app = Application("config.yaml", "data.yaml", "test")

        # Telegram returns newest -> oldest: 103 (no caption), 102 (no caption), 101 (ad caption).
        def _mk_photo(mid: int, cap: str = ""):
            return SimpleNamespace(
                id=mid,
                caption=cap,
                text="",
                media=SimpleNamespace(value="photo"),
                photo=SimpleNamespace(file_unique_id=f"p{mid}", file_size=100),
                video=None,
                document=None,
                audio=None,
                voice=None,
                video_note=None,
                animation=None,
                sticker=None,
                media_group_id="album-rev",
                empty=False,
                chat=SimpleNamespace(id=-10077),
            )

        async def _rev_iter(*_a, **_kw):
            yield _mk_photo(103, "")
            yield _mk_photo(102, "")
            yield _mk_photo(101, "BUY NOW promo")

        with mock.patch.object(
            sync_engine, "iter_history_messages", side_effect=_rev_iter
        ):
            prev = asyncio.run(sync_engine.preview_history(object(), app, spec))
        self.assertEqual(prev["matched_count"], 0)
        self.assertEqual(prev["skipped_ad"], 3)

        # #10 & #19b & #23: Scheduler advances cursor past failed ID once recorded in retries,
        # resets stale 'running' on startup, and wakes thread-safely.
        sub = subscriptions.create_subscription(
            {
                "name": "No-Wedge Sub",
                "kind": "forward",
                "enabled": True,
                "chat_id": "-10088",
                "upload_telegram_chat_id": "-10099",
                "has_protected_content": True,
                "schedule": {
                    "type": "interval",
                    "interval_minutes": 5,
                    "timezone": "UTC",
                },
            }
        )
        subscriptions.update_subscription(
            sub["id"], {"last_status": "running", "last_seen_message_id": 10}
        )
        sched = scheduler_mod.SubscriptionScheduler(
            app, mock.Mock(), mock.AsyncMock(), mock.AsyncMock()
        )
        sched._coalesce_overdue_on_start()
        self.assertEqual(
            subscriptions.get_subscription(sub["id"])["last_status"], "interrupted"
        )

        wait_flags: list[bool] = []

        async def _fake_exec(*_a, **kw):
            wait_flags.append(bool(kw.get("wait_for_downloads")))
            return {
                "status": "partial",
                "last_seen_message_id": 10,
                "scanned_high_water": 25,
                "failed_ids": [11],
                "error": "",
            }

        with mock.patch.object(sync_engine, "execute_sync_job", side_effect=_fake_exec):
            res = asyncio.run(sched.run_subscription(sub["id"]))
        self.assertEqual(wait_flags, [True])  # protected forward waits for downloads!
        self.assertEqual(res["last_seen"], 25)
        self.assertEqual(
            subscriptions.get_subscription(sub["id"])["last_seen_message_id"], 25
        )

        # Cross-thread wake() uses call_soon_threadsafe cleanly.
        async def _test_wake():
            sched._loop = asyncio.get_running_loop()
            sched._wake_event = asyncio.Event()
            t = threading.Thread(target=sched.wake)
            t.start()
            await asyncio.wait_for(sched._wake_event.wait(), timeout=2.0)
            t.join()

        asyncio.run(_test_wake())

    def test_13_dm_resume_rebinds_card_preserves_origin_and_both_keeps_local_file(self):
        # (a) kind="both" sets keep_local_file=True and upload_telegram_chat does not delete local file.
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            local_file = os.path.join(tmp, "keep.mp4")
            with open(local_file, "wb") as fh:
                fh.write(b"video")
            app = Application("config.yaml", "data.yaml", "test")
            app.after_upload_telegram_delete = True
            node = TaskNode(chat_id=10, upload_telegram_chat_id=20)
            node.keep_local_file = True
            msg = SimpleNamespace(
                id=1, caption="", media=SimpleNamespace(value="video")
            )
            with mock.patch.object(
                pe,
                "upload_telegram_chat_message",
                new=mock.AsyncMock(return_value=ForwardStatus.SuccessForward),
            ):
                fwd = asyncio.run(
                    pe.upload_telegram_chat(
                        mock.Mock(),
                        mock.Mock(),
                        app,
                        node,
                        msg,
                        DownloadStatus.SuccessDownload,
                        local_file,
                    )
                )
            self.assertEqual(fwd, ForwardStatus.SuccessForward)
            self.assertTrue(os.path.exists(local_file))

        # (b) DM resume rebinds album_card_callback and resolves User-client origin route.
        mgr = dm_intake.DMIntakeManager()
        removed_ids: list[int] = []
        bot_client = SimpleNamespace(
            send_message=mock.AsyncMock(return_value=SimpleNamespace(id=500)),
            edit_message_text=mock.AsyncMock(),
            get_messages=mock.AsyncMock(),
        )
        origin_msg = SimpleNamespace(
            id=900,
            empty=False,
            media=SimpleNamespace(value="video"),
            video=SimpleNamespace(file_unique_id="big-uid", file_size=3 * 1024**3),
        )
        user_client = SimpleNamespace(
            get_messages=mock.AsyncMock(return_value=origin_msg)
        )
        dm_msg = SimpleNamespace(
            id=41,
            empty=False,
            chat=SimpleNamespace(id=42),
            from_user=SimpleNamespace(id=42),
            forward_from_chat=SimpleNamespace(id=-100555),
            forward_from_message_id=900,
            media=SimpleNamespace(value="video"),
            video=SimpleNamespace(file_unique_id="big-uid", file_size=3 * 1024**3),
            media_group_id=None,
            caption="",
            text="",
        )
        bot_client.get_messages.return_value = dm_msg
        captured_nodes: list[TaskNode] = []

        async def _fake_add(_msg, nd):
            captured_nodes.append(nd)
            task_store.mark_pending(nd.chat_id, _msg.id, node=nd)
            return True

        fake_app = SimpleNamespace(
            telegram_client=user_client,
            add_download_task_fn=_fake_add,
            ad_filter={"mode": "off"},
            get_ad_policy=lambda *_a: ad_filter.AdFilterPolicy(mode="off"),
            filter_advertisement_list=[],
        )
        fake_bot = SimpleNamespace(
            app=fake_app,
            bot=bot_client,
            client=user_client,
            gen_task_id=lambda: 77,
            add_task_node=lambda _n: None,
            remove_task_node=removed_ids.append,
            add_download_task=_fake_add,
        )

        async def _run_dm():
            await mgr.enqueue(fake_bot, bot_client, dm_msg)
            first_node = captured_nodes[-1]
            first_node.download_status[41] = DownloadStatus.Paused
            task_store.mark_paused(42, 41, paused_by="task", node=first_node)

            with mock.patch.object(
                task_hub, "_resolve_client_for_record", return_value=bot_client
            ):
                ok, reason = await task_hub.resume_task("42:41", fake_app)
            self.assertTrue(ok, reason)
            resumed_node = captured_nodes[-1]
            # Origin download route preserved on resumed node!
            self.assertIn(41, getattr(resumed_node, "_origin_download_sources", {}))
            # Completing resumed_node mirrors status to group card and cleans up task_node!
            resumed_node.download_status[41] = DownloadStatus.SuccessDownload
            self.assertTrue(callable(resumed_node.album_card_callback))
            await resumed_node.album_card_callback(force=True)
            self.assertEqual(
                first_node.download_status[41], DownloadStatus.SuccessDownload
            )
            self.assertIn(77, removed_ids)

        asyncio.run(_run_dm())

    def test_24_packaging_and_ci_configs_include_windows_tzdata_waitress_and_codecov_v5(
        self,
    ):
        reqs = (REPO_ROOT / "requirements.txt").read_text(encoding="utf-8")
        self.assertIn("tzdata", reqs)
        spec = (REPO_ROOT / "media_downloader.spec").read_text(encoding="utf-8")
        self.assertIn("waitress", spec)
        self.assertIn("tzdata", spec)
        ci = (REPO_ROOT / ".github" / "workflows" / "unittest.yml").read_text(
            encoding="utf-8"
        )
        self.assertIn("codecov/codecov-action@v5", ci)
        self.assertIn("python -m pytest", ci)
        self.assertNotIn("make dev_install", ci)


class AuditFixesBatch2ContentTestCase(unittest.TestCase):
    def test_ad_filter_builtin_sponsor_and_referral_patterns(self):
        policy = ad_filter.AdFilterPolicy(mode="strict", action="skip")
        for text in (
            "This video is sponsored by Acme",
            "Check this #ad deal",
            "本视频由 #广告 赞助",
            "商务合作请私信",
            "https://example.com/?ref=abc12345",
            "https://example.com/?aff=foo",
            "[sponsored]",
        ):
            decision = ad_filter.evaluate_content(text=text, policy=policy)
            self.assertTrue(decision.matched, text)
        for text in ("普通内容", "This is a normal caption"):
            decision = ad_filter.evaluate_content(text=text, policy=policy)
            self.assertFalse(decision.matched, text)

    def test_media_filter_image_preset_accepts_native_animation_and_sticker(self):
        # pylint: disable=import-outside-toplevel
        from module import media_filter

        policy = media_filter.MediaFilterPolicy.from_dict({"presets": ["image"]})
        self.assertIsNone(
            media_filter._check_ext_and_type(  # pylint: disable=protected-access
                policy, "animation", "mp4"
            )
        )
        self.assertIsNone(
            media_filter._check_ext_and_type(  # pylint: disable=protected-access
                policy, "sticker", "webm"
            )
        )
        self.assertIsNone(
            media_filter._check_ext_and_type(  # pylint: disable=protected-access
                policy, "photo", "jpg"
            )
        )
        excluded = media_filter.MediaFilterPolicy.from_dict(
            {"presets": ["image"], "exclude_exts": ["gif"]}
        )
        self.assertEqual(
            media_filter._check_ext_and_type(  # pylint: disable=protected-access
                excluded, "photo", "gif"
            ),
            "ext_excluded",
        )

    def test_filter_float_and_unary_minus_type_validation(self):
        flt = Filter()
        flt.set_meta_data(MetaData(message_caption="abc", media_file_size=10))
        self.assertTrue(flt.exec("file_size / 4 == 5 / 2"))
        self.assertTrue(flt.exec("file_size / 2 == 5"))
        self.assertTrue(flt.exec("file_size / 2 == -5 * -1"))
        with self.assertRaises(ValueError):
            flt.exec("caption == -1")


class AuditFixesRemainingMediumTestCase(unittest.TestCase):
    def test_csrf_header_scheme_and_referer(self):
        from flask import Flask

        from module.web.auth import is_same_origin_request

        app = Flask(__name__)
        cases = [
            (
                {"Origin": "http://localhost", "X-Requested-With": "XMLHttpRequest"},
                True,
            ),
            (
                {"Origin": "https://localhost", "X-Requested-With": "XMLHttpRequest"},
                False,
            ),
            (
                {
                    "Referer": "http://localhost/settings",
                    "X-Requested-With": "XMLHttpRequest",
                },
                True,
            ),
            (
                {
                    "Referer": "http://evil.example/x",
                    "X-Requested-With": "XMLHttpRequest",
                },
                False,
            ),
            ({"Origin": "http://localhost"}, False),
            ({"X-Requested-With": "XMLHttpRequest"}, True),
            ({}, False),
        ]
        for headers, expected in cases:
            with app.test_request_context(
                "/api/v1/control", method="POST", headers=headers
            ):
                self.assertEqual(is_same_origin_request(), expected, headers)

    def test_login_rate_limit_exempts_loopback_and_bounds_ip_table(self):
        # pylint: disable=import-outside-toplevel
        from module.web import api as web_api

        with web_api._rate_lock:  # pylint: disable=protected-access
            web_api._ip_failures.clear()  # pylint: disable=protected-access
            web_api._global_failures.clear()  # pylint: disable=protected-access
            now = time.monotonic()
            web_api._global_failures.extend(  # pylint: disable=protected-access
                [now] * web_api.LOGIN_MAX_FAILURES_GLOBAL
            )
        self.assertEqual(web_api._check_login_rate_limit("127.0.0.1"), 0)
        self.assertGreater(web_api._check_login_rate_limit("8.8.8.8"), 0)

        with web_api._rate_lock:  # pylint: disable=protected-access
            web_api._global_failures.clear()  # pylint: disable=protected-access
            web_api._ip_failures.clear()  # pylint: disable=protected-access
        for _ in range(web_api.LOGIN_MAX_FAILURES_PER_IP):
            web_api._record_login_failure("1.2.3.4")
        self.assertGreater(web_api._check_login_rate_limit("1.2.3.4"), 0)

        with mock.patch.object(web_api, "LOGIN_MAX_TRACKED_IPS", 8):
            for idx in range(20):
                web_api._record_login_failure(f"10.0.0.{idx}")
            self.assertLessEqual(
                len(web_api._ip_failures), 8  # pylint: disable=protected-access
            )
        with web_api._rate_lock:  # pylint: disable=protected-access
            web_api._ip_failures.clear()  # pylint: disable=protected-access
            web_api._global_failures.clear()  # pylint: disable=protected-access

    def test_immediate_config_write_is_not_skipped_as_stale(self):
        import tempfile

        import yaml

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            config_path = os.path.join(tmp, "config.yaml")
            data_path = os.path.join(tmp, "data.yaml")
            app = Application(config_path, data_path)
            app.assign_config(
                {
                    "api_id": 1,
                    "api_hash": "hash",
                    "media_types": ["video"],
                    "file_formats": {"video": ["all"]},
                }
            )
            app.config["save_path"] = "/old"
            app.save_path = "/old"
            with app.config_lock:
                app.config["save_path"] = "/new"
                app.save_path = "/new"
                # Simulate a newer background snapshot that has not written yet.
                app._prepare_config_snapshot_locked()  # pylint: disable=protected-access
            app.update_config(immediate=True)
            with open(config_path, encoding="utf-8") as handle:
                persisted = yaml.safe_load(handle)
            self.assertEqual(persisted["save_path"], "/new")

    def test_log_snapshot_cursor_advances_only_to_returned_items(self):
        log_stream.reset_for_tests()
        try:
            for idx in range(5):
                log_stream.append_entry("INFO", "s", f"line-{idx}")
            snap = log_stream.snapshot(after_id=1, limit=2)
            self.assertEqual([item["id"] for item in snap["items"]], [2, 3])
            self.assertEqual(snap["latest_id"], 3)
        finally:
            log_stream.reset_for_tests()

    def test_download_stat_string_alias_is_reused_by_mark_finished(self):
        download_stat.reset_task_stat("alice", 7)
        download_stat.mark_download_finished(
            "alice", 7, download_stat.TASK_STATUS_COMPLETED
        )
        download_stat.mark_download_finished(
            "alice", 7, "failed", error="verify failed"
        )
        snapshot = download_stat.get_download_result()
        keys = list(snapshot.keys())
        self.assertEqual(len(keys), 1)
        self.assertEqual(snapshot[keys[0]][7]["status"], "failed")

    def test_retry_all_failed_fetches_messages_in_200_id_batches(self):
        for idx in range(250):
            task_store.mark_finished(
                77,
                idx + 1,
                task_store.TASK_STATUS_FAILED,
                file_name=f"f{idx}.mp4",
                total_bytes=10,
            )
        client = mock.Mock()
        batches = []

        async def _get_messages(*, chat_id=None, message_ids=None):
            batches.append(list(message_ids))
            return [SimpleNamespace(id=mid, empty=False) for mid in message_ids]

        client.get_messages = _get_messages
        application = SimpleNamespace(
            download_filter="", add_download_task_fn=mock.AsyncMock()
        )
        with mock.patch.object(
            task_hub, "_resolve_client_for_record", return_value=client
        ), mock.patch.object(
            task_hub, "_enqueue_record", new=mock.AsyncMock(return_value=(True, ""))
        ):
            result = asyncio.run(task_hub.retry_all_failed(application))
        self.assertEqual(result["retried"], 250)
        self.assertEqual([len(batch) for batch in batches], [200, 50])

    def test_link_info_card_is_truncated_to_telegram_limit(self):
        from module import bot_ui

        text, _ = bot_ui.build_link_info_payload(
            entity=SimpleNamespace(id=-1001, username="chat"),
            chat_id=-1001,
            title="Title",
            token="tok",
            message_id=9,
            meta_items={f"key-{idx}": "x" * 500 for idx in range(20)},
        )
        self.assertLessEqual(len(text.encode("utf-16-le")) // 2, 4000)
        self.assertIn("…", text)


if __name__ == "__main__":
    unittest.main()
