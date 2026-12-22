"""Tests for 1 MiB chunk-offset resumable downloads and temp-file protection."""

from __future__ import annotations

import asyncio
import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

import media_downloader
from module import resumable_download as rd
from module import task_store


class _FakeFileId:
    @staticmethod
    def decode(raw: str) -> str:
        return f"decoded:{raw}"


class _ChunkClient:
    """Minimal async-generator fake mimicking Pyrogram Client.get_file."""

    def __init__(self, payload: bytes, *, fail_after_bytes: int | None = None):
        self.payload = payload
        self.fail_after_bytes = fail_after_bytes
        self.offsets: list[int] = []

    async def get_file(self, _file_id, file_size: int = 0, offset: int = 0):
        del file_size
        self.offsets.append(offset)
        start = offset * rd.CHUNK_SIZE
        sent = 0
        for pos in range(start, len(self.payload), rd.CHUNK_SIZE):
            chunk = self.payload[pos : pos + rd.CHUNK_SIZE]
            if self.fail_after_bytes is not None and sent >= self.fail_after_bytes:
                return
            yield chunk
            sent += len(chunk)


class ResumableDownloadTestCase(unittest.TestCase):
    """Verify alignment, mismatch protection, pause/resume, cancel, and truncation."""

    def test_align_resume_file_truncates_partial_chunk_and_drops_oversized(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            part = os.path.join(tmp, "video.mp4.resume.part")
            with open(part, "wb") as fh:
                fh.write(b"a" * (rd.CHUNK_SIZE + 512))
            chunk, aligned = rd.align_resume_file(part, rd.CHUNK_SIZE * 3)
            self.assertEqual(chunk, 1)
            self.assertEqual(aligned, rd.CHUNK_SIZE)
            self.assertEqual(os.path.getsize(part), rd.CHUNK_SIZE)

            with open(part, "wb") as fh:
                fh.write(b"b" * (rd.CHUNK_SIZE * 4))
            chunk2, aligned2 = rd.align_resume_file(part, rd.CHUNK_SIZE * 2)
            self.assertEqual((chunk2, aligned2), (0, 0))
            self.assertFalse(os.path.exists(part))

    def test_pause_resume_cancel_and_uid_mismatch(self):
        payload = b"A" * rd.CHUNK_SIZE + b"B" * rd.CHUNK_SIZE + b"C" * 4096
        media = SimpleNamespace(file_id="FID1")
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            target = os.path.join(tmp, "clip.mp4")
            flushed: list[tuple[str, int]] = []
            paused = {"flag": False}

            async def progress_cb(current: int, total: int):
                del total
                if current >= rd.CHUNK_SIZE:
                    paused["flag"] = True

            first_client = _ChunkClient(payload)
            with mock.patch.object(rd, "FileId", _FakeFileId):
                out1 = asyncio.run(
                    rd.download_media_resumable(
                        first_client,
                        media,
                        target,
                        expected_size=len(payload),
                        file_unique_id="uid-1",
                        should_pause=lambda: paused["flag"],
                        progress_cb=progress_cb,
                        on_chunk_flushed=lambda p, b: flushed.append((p, b)),
                    )
                )
            self.assertEqual(out1.status, rd.ResumableDownloadResult.PAUSED)
            self.assertEqual(out1.bytes_written, rd.CHUNK_SIZE)
            self.assertTrue(os.path.exists(rd.resume_part_path(target)))
            self.assertTrue(flushed)

            # Resume from chunk offset=1 and finish atomically.
            second_client = _ChunkClient(payload)
            with mock.patch.object(rd, "FileId", _FakeFileId):
                out2 = asyncio.run(
                    rd.download_media_resumable(
                        second_client,
                        media,
                        target,
                        expected_size=len(payload),
                        file_unique_id="uid-1",
                        stored_unique_id="uid-1",
                    )
                )
            self.assertEqual(second_client.offsets, [1])
            self.assertEqual(out2.status, rd.ResumableDownloadResult.COMPLETED)
            self.assertFalse(os.path.exists(rd.resume_part_path(target)))
            with open(target, "rb") as fh:
                self.assertEqual(fh.read(), payload)

            # Mismatched file_unique_id discards stale part and restarts at offset=0.
            part_path = rd.resume_part_path(target)
            with open(part_path, "wb") as fh:
                fh.write(b"Z" * rd.CHUNK_SIZE)
            mismatch_client = _ChunkClient(payload)
            with mock.patch.object(rd, "FileId", _FakeFileId):
                out3 = asyncio.run(
                    rd.download_media_resumable(
                        mismatch_client,
                        media,
                        target,
                        expected_size=len(payload),
                        file_unique_id="uid-new",
                        stored_unique_id="uid-old",
                    )
                )
            self.assertEqual(mismatch_client.offsets, [0])
            self.assertEqual(out3.status, rd.ResumableDownloadResult.COMPLETED)

            # Cancel deletes .resume.part cleanly.
            with open(part_path, "wb") as fh:
                fh.write(b"X" * rd.CHUNK_SIZE)
            cancel_client = _ChunkClient(payload)
            with mock.patch.object(rd, "FileId", _FakeFileId):
                out4 = asyncio.run(
                    rd.download_media_resumable(
                        cancel_client,
                        media,
                        target,
                        expected_size=len(payload),
                        should_cancel=lambda: True,
                    )
                )
            self.assertEqual(out4.status, rd.ResumableDownloadResult.CANCELLED)
            self.assertFalse(os.path.exists(part_path))

    def test_silent_truncation_keeps_aligned_resume_part(self):
        payload = b"1" * rd.CHUNK_SIZE + b"2" * rd.CHUNK_SIZE + b"3" * 2048
        media = SimpleNamespace(file_id="FID2")
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            target = os.path.join(tmp, "doc.bin")
            client = _ChunkClient(payload, fail_after_bytes=rd.CHUNK_SIZE)
            with mock.patch.object(rd, "FileId", _FakeFileId):
                outcome = asyncio.run(
                    rd.download_media_resumable(
                        client,
                        media,
                        target,
                        expected_size=len(payload),
                        file_unique_id="uid-t",
                    )
                )
            self.assertEqual(outcome.status, rd.ResumableDownloadResult.TRUNCATED)
            self.assertEqual(outcome.bytes_written, rd.CHUNK_SIZE)
            self.assertTrue(os.path.exists(rd.resume_part_path(target)))
            self.assertIn("early", outcome.error)

    def test_cleanup_stale_temp_files_preserves_protected_resume_part(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            save_dir = os.path.join(tmp, "downloads")
            temp_dir = os.path.join(save_dir, "temp")
            os.makedirs(temp_dir, exist_ok=True)
            kept = os.path.join(temp_dir, "keep.mp4.resume.part")
            stale = os.path.join(temp_dir, "drop.mp4.resume.part")
            with open(kept, "wb") as fh:
                fh.write(b"1" * 1024)
            with open(stale, "wb") as fh:
                fh.write(b"2" * 1024)

            task_store.mark_paused(
                100,
                55,
                paused_by="task",
                resume_path=kept,
                resume_bytes=1024,
            )
            with mock.patch.object(media_downloader.app, "save_path", save_dir):
                with mock.patch.object(
                    media_downloader.app, "temp_save_path", temp_dir
                ):
                    removed = media_downloader.cleanup_stale_temp_files()
            self.assertEqual(removed, 1)
            self.assertTrue(os.path.exists(kept))
            self.assertFalse(os.path.exists(stale))

    def test_initial_progress_cb_fires_before_first_chunk_and_seeds_store_meta(self):
        events: list[tuple] = []
        media = SimpleNamespace(file_id="FID3")

        class _SlowFirstChunkClient:
            async def get_file(self, *_args, **_kwargs):
                events.append(("get_file_entered",))
                yield b"X" * 1024

        async def progress_cb(current: int, total: int):
            events.append(("progress", current, total))

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            target = os.path.join(tmp, "slow.bin")
            with mock.patch.object(rd, "FileId", _FakeFileId):
                outcome = asyncio.run(
                    rd.download_media_resumable(
                        _SlowFirstChunkClient(),
                        media,
                        target,
                        expected_size=1024,
                        progress_cb=progress_cb,
                    )
                )
            self.assertEqual(outcome.status, rd.ResumableDownloadResult.COMPLETED)
            self.assertEqual(events[0], ("progress", 0, 1024))
            self.assertEqual(events[1], ("get_file_entered",))
            self.assertEqual(events[2], ("progress", 1024, 1024))

            db_path = os.path.join(tmp, "meta.db")
            prev_file = task_store.get_task_file()
            prev_sqlite = task_store._use_sqlite()
            try:
                task_store.configure_sqlite(db_path)
                task_store.mark_downloading(77, 1)
                task_store.update_resume_progress(
                    77,
                    1,
                    os.path.join(tmp, "slow.bin.resume.part"),
                    0,
                    file_name="slow.bin",
                    file_path="/downloads/slow.bin",
                    total_bytes=1024,
                )
                rec = task_store.get_task(77, 1)
                self.assertEqual(rec["file_name"], "slow.bin")
                self.assertEqual(rec["file_path"], "/downloads/slow.bin")
                self.assertEqual(rec["total_bytes"], 1024)
            finally:
                if prev_sqlite:
                    task_store.configure_sqlite(prev_file)
                else:
                    task_store.configure(prev_file)

    def test_speed_limiter_acquires_before_chunk_progress_callback(self):
        events: list[str] = []
        media = SimpleNamespace(file_id="FID4")

        class _SingleChunkClient:
            async def get_file(self, *_args, **_kwargs):
                events.append("chunk_received")
                yield b"Z" * 1024

        class _StubLimiter:
            async def acquire(self, _amount, should_abort=None):
                del should_abort
                events.append("limiter_acquire")
                return True

        async def progress_cb(current: int, _total: int):
            events.append(f"progress:{current}")

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            target = os.path.join(tmp, "paced.bin")
            with mock.patch.object(rd, "FileId", _FakeFileId):
                outcome = asyncio.run(
                    rd.download_media_resumable(
                        _SingleChunkClient(),
                        media,
                        target,
                        expected_size=1024,
                        progress_cb=progress_cb,
                        speed_limiter=_StubLimiter(),
                    )
                )
        self.assertEqual(outcome.status, rd.ResumableDownloadResult.COMPLETED)
        self.assertEqual(
            events,
            ["progress:0", "chunk_received", "limiter_acquire", "progress:1024"],
        )

    def test_extract_message_media_meta(self):
        import media_downloader

        msg = SimpleNamespace(
            photo=None,
            video=SimpleNamespace(file_size=4096, file_name="clip.mp4"),
        )
        self.assertEqual(
            media_downloader._extract_message_media_meta(msg, ["photo", "video"]),
            ("clip.mp4", 4096),
        )
        bad_msg = SimpleNamespace(
            video=SimpleNamespace(file_size=True, file_name=mock.Mock())
        )
        self.assertEqual(
            media_downloader._extract_message_media_meta(bad_msg, ["video"]),
            (None, None),
        )

    def test_chunk_bitmap_out_of_order_pwrite_and_no_space(self):
        from module import disk_reservations as dr
        from module import fast_download as fd

        total = 3 * rd.CHUNK_SIZE + 128
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            target = os.path.join(tmp, "ooo.bin")
            part = rd.resume_part_path(target)
            bmap_path = rd.resume_bitmap_path(part)
            bm = rd.ChunkBitmap(total)
            bm.mark(2)
            self.assertFalse(bm.has(0))
            self.assertTrue(bm.has(2))
            self.assertEqual(bm.missing_indices(), [0, 1, 3])
            bm.save(bmap_path)
            loaded = rd.ChunkBitmap.load(bmap_path, total)
            self.assertIsNotNone(loaded)
            self.assertEqual(loaded.missing_indices(), [0, 1, 3])
            self.assertIsNone(rd.ChunkBitmap.load(bmap_path, total + 1))

            # Out-of-order fast pool chunks write directly to offsets and complete cleanly.
            payload = (
                b"A" * rd.CHUNK_SIZE
                + b"B" * rd.CHUNK_SIZE
                + b"C" * rd.CHUNK_SIZE
                + b"D" * 128
            )

            async def unordered_gen(*_args, **kwargs):
                indices = kwargs["chunk_indices"]
                for idx in reversed(indices):
                    start = idx * rd.CHUNK_SIZE
                    end = min(start + rd.CHUNK_SIZE, total)
                    yield idx, payload[start:end]

            media = SimpleNamespace(file_id="FID_OOO")
            with mock.patch.object(rd, "FileId", _FakeFileId), mock.patch.object(
                fd, "iter_file_chunks_unordered", side_effect=unordered_gen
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
            self.assertEqual(outcome.status, rd.ResumableDownloadResult.COMPLETED)
            self.assertFalse(os.path.exists(bmap_path))
            with open(target, "rb") as fh:
                self.assertEqual(fh.read(), payload)

            # Insufficient disk space returns NO_SPACE without creating a partial file.
            target2 = os.path.join(tmp, "nospace.bin")
            denied = dr.ReservationResult(
                ok=False,
                available_bytes=10,
                other_reserved_bytes=0,
                required_bytes=total,
                device=1,
            )
            with mock.patch.object(rd, "FileId", _FakeFileId), mock.patch.object(
                dr.global_disk_reservations, "reserve", return_value=denied
            ):
                outcome2 = asyncio.run(
                    rd.download_media_resumable(
                        SimpleNamespace(),
                        media,
                        target2,
                        expected_size=total,
                        use_fast_pool=True,
                    )
                )
            self.assertEqual(outcome2.status, rd.ResumableDownloadResult.NO_SPACE)
            self.assertFalse(os.path.exists(target2))
