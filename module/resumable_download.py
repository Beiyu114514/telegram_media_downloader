"""Byte-offset resumable media downloader built on Pyrogram ``Client.get_file``.

Key Pyrogram 2.1.22 invariants respected here:
- ``offset`` is measured in 1 MiB (1024 * 1024) chunks, NOT bytes.
- ``get_file`` swallows exceptions other than ``StopTransmission`` and
  ``FloodWait``/``FloodPremiumWait``, ending the stream silently. We therefore
  always verify ``bytes_written == expected_size`` after iterating.
"""

from __future__ import annotations

import asyncio
import json
import os
import threading
import time
from dataclasses import dataclass
from typing import Any, AsyncIterator, Callable, Optional

import pyrogram
from loguru import logger
from pyrogram.errors import (
    BadRequest,
    FileReferenceExpired,
    VolumeLocNotFound,
)
from pyrogram.file_id import FileId

from module import disk_reservations, fast_download

CHUNK_SIZE = 1024 * 1024  # 1 MiB — matches Pyrogram get_file chunk_size
SMALL_FILE_FAST_PATH_BYTES = CHUNK_SIZE  # Single-chunk files skip .bitmap/resume state
RESUME_SUFFIX = ".resume.part"
BITMAP_SUFFIX = ".bitmap"
FSYNC_ON_COMPLETE = False  # Atomic os.replace avoids loop-blocking per-file fsync
_EXPECTED_STREAM_ERRORS = (
    OSError,
    TimeoutError,
    asyncio.TimeoutError,
    ConnectionError,
    FileReferenceExpired,
    BadRequest,
    VolumeLocNotFound,
)


class ResumableDownloadResult:  # pylint: disable=too-few-public-methods
    """Outcome statuses for a resumable download attempt."""

    COMPLETED = "completed"
    PAUSED = "paused"
    CANCELLED = "cancelled"
    TRUNCATED = "truncated"
    NO_SPACE = "no_space"
    NO_MEDIA = "no_media"


@dataclass
class ResumeOutcome:
    """Result returned by ``download_media_resumable``."""

    status: str
    path: str = ""
    bytes_written: int = 0
    error: str = ""
    file_ref_expired: bool = False


def resume_part_path(temp_target_path: str) -> str:
    """Return the canonical ``.resume.part`` sibling path for a target temp file."""
    if temp_target_path.endswith(RESUME_SUFFIX):
        return temp_target_path
    return f"{temp_target_path}{RESUME_SUFFIX}"


def resume_bitmap_path(part_path: str) -> str:
    """Return the sidecar chunk-completion bitmap path for ``part_path``."""
    if part_path.endswith(BITMAP_SUFFIX):
        return part_path
    return f"{part_path}{BITMAP_SUFFIX}"


class ChunkBitmap:
    """Compact bitmask tracking completed 1 MiB chunks for positional writes."""

    def __init__(self, expected_size: int, bits: Optional[bytearray] = None) -> None:
        self.expected_size = max(0, int(expected_size))
        self.total_chunks = (
            (self.expected_size + CHUNK_SIZE - 1) // CHUNK_SIZE
            if self.expected_size > 0
            else 0
        )
        byte_len = (self.total_chunks + 7) // 8
        if bits is not None and len(bits) == byte_len:
            self._bits = bytearray(bits)
        else:
            self._bits = bytearray(byte_len)
        self._done_chunks = 0
        self._done_bytes = 0
        self._recompute_counts()

    def _recompute_counts(self) -> None:
        """Recompute O(1) cached completed chunk/byte counters from bitmask."""
        done_chunks = 0
        done_bytes = 0
        for idx in range(self.total_chunks):
            if self._bits[idx >> 3] & (1 << (idx & 7)):
                done_chunks += 1
                done_bytes += self.chunk_size_at(idx)
        self._done_chunks = done_chunks
        self._done_bytes = done_bytes

    def has(self, index: int) -> bool:
        """Return True when chunk ``index`` has been persisted to disk."""
        if index < 0 or index >= self.total_chunks:
            return False
        return bool(self._bits[index >> 3] & (1 << (index & 7)))

    def mark(self, index: int) -> None:
        """Mark chunk ``index`` as persisted to disk."""
        if 0 <= index < self.total_chunks:
            mask = 1 << (index & 7)
            if not self._bits[index >> 3] & mask:
                self._bits[index >> 3] |= mask
                self._done_chunks += 1
                self._done_bytes += self.chunk_size_at(index)

    def mark_prefix(self, count: int) -> None:
        """Mark chunks ``0 .. count - 1`` as complete."""
        for idx in range(min(max(0, int(count)), self.total_chunks)):
            self.mark(idx)

    def chunk_size_at(self, index: int) -> int:
        """Return the expected byte length of chunk ``index``."""
        if index < 0 or index >= self.total_chunks:
            return 0
        start = index * CHUNK_SIZE
        return min(CHUNK_SIZE, max(0, self.expected_size - start))

    def missing_indices(self) -> list[int]:
        """Return chunk indices not yet persisted."""
        return [idx for idx in range(self.total_chunks) if not self.has(idx)]

    def contiguous_prefix(self) -> int:
        """Return the count of consecutive completed chunks starting at 0."""
        idx = 0
        while idx < self.total_chunks and self.has(idx):
            idx += 1
        return idx

    def total_done_bytes(self) -> int:
        """Return exact count of bytes completed across all marked chunks."""
        return self._done_bytes

    def is_complete(self) -> bool:
        """Return True when every chunk in the file is marked complete."""
        return self._done_chunks >= self.total_chunks

    def snapshot_bytes(self) -> bytes:
        """Return an immutable snapshot of the bitmask for off-loop saves."""
        return bytes(self._bits)

    def save(self, path: str, *, bits_snapshot: Optional[bytes] = None) -> None:
        """Atomically persist the bitmap sidecar to disk."""
        raw_bits = self._bits if bits_snapshot is None else bits_snapshot
        payload = json.dumps(
            {
                "expected_size": self.expected_size,
                "chunk_size": CHUNK_SIZE,
                "total_chunks": self.total_chunks,
                "bits": raw_bits.hex(),
            },
            separators=(",", ":"),
        )
        tmp_path = f"{path}.tmp"
        with open(tmp_path, "w", encoding="utf-8") as fh:
            fh.write(payload)
            fh.flush()
        os.replace(tmp_path, path)

    @classmethod
    def load(cls, path: str, expected_size: int) -> Optional["ChunkBitmap"]:
        """Load and validate a bitmap sidecar; return None on mismatch/corruption."""
        if not os.path.exists(path):
            return None
        try:
            with open(path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            if (
                int(data.get("expected_size", -1)) != int(expected_size)
                or int(data.get("chunk_size", -1)) != CHUNK_SIZE
            ):
                return None
            bm = cls(expected_size)
            if int(data.get("total_chunks", -1)) != bm.total_chunks:
                return None
            raw_bits = bytes.fromhex(str(data.get("bits") or ""))
            if len(raw_bits) != len(bm._bits):
                return None
            bm._bits = bytearray(raw_bits)
            bm._recompute_counts()
            return bm
        except (OSError, ValueError, TypeError):
            return None


def _pwrite_all(fd: int, data: bytes, offset: int, lock: threading.Lock) -> None:
    """Write ``data`` at byte ``offset`` cross-platform (``os.pwrite`` on POSIX)."""
    view = memoryview(data)
    written = 0
    total = len(view)
    if hasattr(os, "pwrite"):
        while written < total:
            count = os.pwrite(fd, view[written:], offset + written)
            if count <= 0:
                raise OSError("short pwrite")
            written += count
        return
    with lock:
        os.lseek(fd, offset, os.SEEK_SET)
        while written < total:
            count = os.write(fd, view[written:])
            if count <= 0:
                raise OSError("short write")
            written += count


def align_resume_file(
    part_path: str,
    expected_size: int,
    *,
    allow_resume: bool = True,
) -> tuple[int, int]:
    """Align an existing ``.resume.part`` file to a 1 MiB chunk boundary.

    Returns ``(start_chunk, aligned_bytes)``. Drops corrupted or oversized
    part files cleanly so chunks are never spliced across different files.
    """
    if not allow_resume or not os.path.exists(part_path):
        return 0, 0
    try:
        current = os.path.getsize(part_path)
    except OSError:
        return 0, 0
    if current <= 0:
        return 0, 0
    if 0 < expected_size <= current:
        if current == expected_size:
            return current // CHUNK_SIZE, current
        try:
            os.remove(part_path)
        except OSError:
            pass
        return 0, 0
    complete_chunks = current // CHUNK_SIZE
    aligned = complete_chunks * CHUNK_SIZE
    if aligned != current:
        with open(part_path, "r+b") as fh:
            fh.truncate(aligned)
    return complete_chunks, aligned


def remove_resume_part(part_path: str) -> None:
    """Best-effort removal of a ``.resume.part`` file and its ``.bitmap`` sidecar."""
    if not part_path:
        return
    for target in (part_path, resume_bitmap_path(part_path)):
        try:
            if os.path.exists(target):
                os.remove(target)
        except OSError as exc:
            logger.debug(f"Failed removing resume artifact {target}: {exc}")


def _can_use_resumable(media_obj: Any, expected_size: int) -> bool:
    """Return True when ``media_obj`` carries a file_id and known positive size."""
    file_id = getattr(media_obj, "file_id", None)
    return bool(file_id and expected_size > 0)


async def _invoke_callback(cb: Optional[Callable[..., Any]], *args: Any) -> None:
    """Invoke a sync or async callback when provided."""
    if cb is None:
        return
    result = cb(*args)
    if hasattr(result, "__await__"):
        await result


def _write_chunk_sync(out_file: Any, chunk: bytes) -> None:
    """Write and flush a contiguous chunk to the OS page cache on a worker thread."""
    out_file.write(chunk)
    out_file.flush()


def _write_single_file_atomic(part_path: str, target_path: str, data: bytes) -> int:
    """Write a small single-chunk payload directly and rename into place."""
    with open(part_path, "wb") as fh:
        fh.write(data)
    os.replace(part_path, target_path)
    return len(data)


def _finalize_part_file(part_path: str, target_path: str, bmap_path: str) -> int:
    """Check completed part size, atomically promote to target, and clean bitmap."""
    final_size = os.path.getsize(part_path) if os.path.exists(part_path) else 0
    if final_size <= 0:
        return 0
    os.replace(part_path, target_path)
    if os.path.exists(bmap_path):
        try:
            os.remove(bmap_path)
        except OSError:
            pass
    return final_size


PROGRESS_FLUSH_INTERVAL_SECONDS = 2.0


def _prepare_resumable_state_sync(
    part_path: str,
    bmap_path: str,
    temp_target_path: str,
    expected_size: int,
    *,
    allow_resume: bool,
    remove_stale: bool,
) -> tuple[ChunkBitmap, int, int, bool]:
    """Run startup mkdir/stat/bitmap/align off the event loop (NAS/FUSE friendly)."""
    directory = os.path.dirname(part_path)
    if directory:
        os.makedirs(directory, exist_ok=True)
    if remove_stale:
        remove_resume_part(part_path)

    bitmap: Optional[ChunkBitmap] = (
        ChunkBitmap.load(bmap_path, expected_size)
        if allow_resume and os.path.exists(part_path)
        else None
    )
    if bitmap is not None:
        try:
            part_size = os.path.getsize(part_path)
        except OSError:
            bitmap = None
        else:
            if part_size > expected_size:
                remove_resume_part(part_path)
                bitmap = None
            else:
                for idx in range(bitmap.total_chunks):
                    if (
                        bitmap.has(idx)
                        and (idx * CHUNK_SIZE + bitmap.chunk_size_at(idx)) > part_size
                    ):
                        bitmap = None
                        break
    if bitmap is not None:
        start_chunk = bitmap.contiguous_prefix()
        bytes_written = bitmap.total_done_bytes()
    else:
        start_chunk, bytes_written = align_resume_file(
            part_path, expected_size, allow_resume=allow_resume
        )
        bitmap = ChunkBitmap(expected_size)
        bitmap.mark_prefix(start_chunk)

    already_complete = bool(0 < expected_size == bytes_written and bitmap.is_complete())
    if already_complete:
        os.replace(part_path, temp_target_path)
        remove_resume_part(bmap_path)
    return bitmap, start_chunk, bytes_written, already_complete


# pylint: disable=too-many-arguments,too-many-locals,too-many-branches
# pylint: disable=too-many-statements,too-many-return-statements,too-many-nested-blocks
async def download_media_resumable(
    client: Any,
    media_obj: Any,
    temp_target_path: str,
    *,
    expected_size: int = 0,
    file_unique_id: str = "",
    stored_unique_id: str = "",
    should_pause: Optional[Callable[[], bool]] = None,
    should_cancel: Optional[Callable[[], bool]] = None,
    progress_cb: Optional[Callable[..., Any]] = None,
    progress_args: tuple[Any, ...] = (),
    on_chunk_flushed: Optional[Callable[[str, int], Any]] = None,
    speed_limiter: Optional[Any] = None,
    use_fast_pool: Optional[bool] = None,
) -> ResumeOutcome:
    """Download ``media_obj`` chunk-by-chunk with 1 MiB ``offset`` resume support."""
    if not _can_use_resumable(media_obj, expected_size):
        return ResumeOutcome(status=ResumableDownloadResult.NO_MEDIA)

    loop = asyncio.get_running_loop()
    part_path = resume_part_path(temp_target_path)
    directory = os.path.dirname(part_path)
    bmap_path = resume_bitmap_path(part_path)
    remove_stale = bool(
        stored_unique_id and file_unique_id and stored_unique_id != file_unique_id
    )
    allow_resume = not remove_stale

    bitmap, start_chunk, bytes_written, already_complete = await loop.run_in_executor(
        None,
        lambda: _prepare_resumable_state_sync(
            part_path,
            bmap_path,
            temp_target_path,
            expected_size,
            allow_resume=allow_resume,
            remove_stale=remove_stale,
        ),
    )

    # Already fully buffered on disk from a previous run.
    if already_complete:
        return ResumeOutcome(
            status=ResumableDownloadResult.COMPLETED,
            path=temp_target_path,
            bytes_written=bytes_written,
        )

    if callable(should_cancel) and should_cancel():
        await loop.run_in_executor(None, remove_resume_part, part_path)
        return ResumeOutcome(status=ResumableDownloadResult.CANCELLED)
    if callable(should_pause) and should_pause():
        return ResumeOutcome(
            status=ResumableDownloadResult.PAUSED,
            path=part_path,
            bytes_written=bytes_written,
        )

    res_id = part_path
    remaining_needed = max(0, expected_size - bytes_written)
    reserve_cancelled = threading.Event()

    def _reserve_with_cancel_guard() -> disk_reservations.ReservationResult:
        if reserve_cancelled.is_set():
            return disk_reservations.ReservationResult(
                False, 0, 0, remaining_needed, None
            )
        res = disk_reservations.global_disk_reservations.reserve(
            res_id, directory or ".", remaining_needed
        )
        if res.ok and reserve_cancelled.is_set():
            disk_reservations.global_disk_reservations.release(res_id)
        return res

    try:
        reservation = await loop.run_in_executor(None, _reserve_with_cancel_guard)
    except BaseException:
        reserve_cancelled.set()
        disk_reservations.global_disk_reservations.release(res_id)
        raise
    if not reservation.ok:
        return ResumeOutcome(
            status=ResumableDownloadResult.NO_SPACE,
            path=part_path,
            bytes_written=bytes_written,
            error=(
                f"insufficient disk space (need {reservation.required_bytes} bytes, "
                f"available {reservation.available_bytes} bytes)"
            ),
        )

    last_flush_notify = time.monotonic()
    is_small_fast_path = (
        expected_size <= SMALL_FILE_FAST_PATH_BYTES and bytes_written == 0
    )
    enable_fast_pool = (
        isinstance(client, pyrogram.Client)
        if use_fast_pool is None
        else bool(use_fast_pool)
    )
    stream_error = ""
    file_ref_expired = False
    fd_lock = threading.Lock()

    async def _persist_bitmap(self_bits: Optional[bytes] = None) -> None:
        assert bitmap is not None
        bm = bitmap
        snap = bm.snapshot_bytes() if self_bits is None else self_bits
        await loop.run_in_executor(None, lambda: bm.save(bmap_path, bits_snapshot=snap))

    async def _consume_chunks(
        chunk_iter: AsyncIterator[bytes], out_file: Any
    ) -> Optional[ResumeOutcome]:
        nonlocal bytes_written, last_flush_notify
        assert bitmap is not None
        seq_bytes = start_chunk * CHUNK_SIZE
        async for chunk in chunk_iter:
            if callable(should_cancel) and should_cancel():
                out_file.flush()
                out_file.close()
                remove_resume_part(part_path)
                return ResumeOutcome(status=ResumableDownloadResult.CANCELLED)
            if callable(should_pause) and should_pause():
                out_file.flush()
                if callable(on_chunk_flushed):
                    await _invoke_callback(on_chunk_flushed, part_path, bytes_written)
                return ResumeOutcome(
                    status=ResumableDownloadResult.PAUSED,
                    path=part_path,
                    bytes_written=bytes_written,
                )
            if not chunk:
                continue
            if seq_bytes + len(chunk) > expected_size:
                out_file.flush()
                return ResumeOutcome(
                    status=ResumableDownloadResult.TRUNCATED,
                    path=part_path,
                    bytes_written=bytes_written,
                    error=(
                        f"sequential stream exceeded expected size "
                        f"({seq_bytes + len(chunk)} > {expected_size} bytes)"
                    ),
                )
            await loop.run_in_executor(None, _write_chunk_sync, out_file, chunk)
            seq_bytes += len(chunk)
            if seq_bytes == expected_size:
                bitmap.mark_prefix(bitmap.total_chunks)
            else:
                bitmap.mark_prefix(seq_bytes // CHUNK_SIZE)
            bytes_written = seq_bytes
            disk_reservations.global_disk_reservations.commit(
                res_id, max(0, expected_size - bytes_written)
            )
            now = time.monotonic()
            if (
                callable(on_chunk_flushed)
                and not bitmap.is_complete()
                and now - last_flush_notify >= PROGRESS_FLUSH_INTERVAL_SECONDS
            ):
                last_flush_notify = now
                await _invoke_callback(on_chunk_flushed, part_path, bytes_written)
            if speed_limiter is not None:
                acquired = await speed_limiter.acquire(
                    len(chunk),
                    should_abort=lambda: bool(
                        (callable(should_cancel) and should_cancel())
                        or (callable(should_pause) and should_pause())
                    ),
                )
                if not acquired:
                    if callable(should_cancel) and should_cancel():
                        out_file.close()
                        remove_resume_part(part_path)
                        return ResumeOutcome(status=ResumableDownloadResult.CANCELLED)
                    if callable(on_chunk_flushed):
                        await _invoke_callback(
                            on_chunk_flushed, part_path, bytes_written
                        )
                    return ResumeOutcome(
                        status=ResumableDownloadResult.PAUSED,
                        path=part_path,
                        bytes_written=bytes_written,
                    )
            await _invoke_callback(
                progress_cb,
                min(bytes_written, expected_size),
                expected_size,
                *progress_args,
            )
            if callable(should_cancel) and should_cancel():
                out_file.close()
                remove_resume_part(part_path)
                return ResumeOutcome(status=ResumableDownloadResult.CANCELLED)
            if callable(should_pause) and should_pause():
                if callable(on_chunk_flushed):
                    await _invoke_callback(on_chunk_flushed, part_path, bytes_written)
                return ResumeOutcome(
                    status=ResumableDownloadResult.PAUSED,
                    path=part_path,
                    bytes_written=bytes_written,
                )
        return None

    async def _consume_unordered(
        chunk_iter: AsyncIterator[tuple[int, bytes]], raw_fd: int
    ) -> Optional[ResumeOutcome]:
        nonlocal bytes_written, last_flush_notify
        assert bitmap is not None
        write_queue: asyncio.Queue[Optional[tuple[int, bytes]]] = asyncio.Queue(
            maxsize=4
        )
        producer_error: list[Optional[BaseException]] = [None]
        checkpoint_task: Optional[asyncio.Task[Any]] = None
        producer_cancelled = False
        consumer_exited = False

        async def _wait_checkpoint() -> None:
            nonlocal checkpoint_task
            task = checkpoint_task
            checkpoint_task = None
            if task is not None:
                await asyncio.gather(task, return_exceptions=True)

        async def _run_checkpoint(bits_snap: bytes, flushed_bytes: int) -> None:
            await _persist_bitmap(bits_snap)
            if callable(on_chunk_flushed):
                await _invoke_callback(on_chunk_flushed, part_path, flushed_bytes)

        def _schedule_checkpoint() -> None:
            nonlocal checkpoint_task
            assert bitmap is not None
            if checkpoint_task is not None and not checkpoint_task.done():
                return
            bits_snap = bitmap.snapshot_bytes()
            flushed_bytes = bytes_written
            checkpoint_task = loop.create_task(
                _run_checkpoint(bits_snap, flushed_bytes)
            )

        async def _produce_chunks() -> None:
            nonlocal producer_cancelled
            try:
                async for item in chunk_iter:
                    if consumer_exited or (
                        (callable(should_cancel) and should_cancel())
                        or (callable(should_pause) and should_pause())
                    ):
                        break
                    await write_queue.put(item)
            except asyncio.CancelledError:
                producer_cancelled = True
                raise
            except BaseException as exc:  # pylint: disable=broad-except
                producer_error[0] = exc
            finally:
                if not producer_cancelled and not consumer_exited:
                    try:
                        await write_queue.put(None)
                    except asyncio.CancelledError:
                        pass

        producer_task = loop.create_task(_produce_chunks())
        try:
            while True:
                queued = await write_queue.get()
                if queued is None:
                    break
                idx, chunk = queued
                if callable(should_cancel) and should_cancel():
                    await _wait_checkpoint()
                    remove_resume_part(part_path)
                    return ResumeOutcome(status=ResumableDownloadResult.CANCELLED)
                if callable(should_pause) and should_pause():
                    await _wait_checkpoint()
                    await _persist_bitmap()
                    if callable(on_chunk_flushed):
                        await _invoke_callback(
                            on_chunk_flushed, part_path, bytes_written
                        )
                    return ResumeOutcome(
                        status=ResumableDownloadResult.PAUSED,
                        path=part_path,
                        bytes_written=bytes_written,
                    )
                if not chunk:
                    continue
                expected_chunk_len = bitmap.chunk_size_at(idx)
                if expected_chunk_len <= 0 or len(chunk) != expected_chunk_len:
                    await _wait_checkpoint()
                    await _persist_bitmap()
                    if callable(on_chunk_flushed):
                        await _invoke_callback(
                            on_chunk_flushed, part_path, bytes_written
                        )
                    return ResumeOutcome(
                        status=ResumableDownloadResult.TRUNCATED,
                        path=part_path,
                        bytes_written=bytes_written,
                        error=(
                            f"chunk {idx} length mismatch "
                            f"({len(chunk)} != {expected_chunk_len} bytes)"
                        ),
                    )
                await loop.run_in_executor(
                    None, _pwrite_all, raw_fd, chunk, idx * CHUNK_SIZE, fd_lock
                )
                bitmap.mark(idx)
                bytes_written = bitmap.total_done_bytes()
                disk_reservations.global_disk_reservations.commit(
                    res_id, max(0, expected_size - bytes_written)
                )
                now = time.monotonic()
                if (
                    not bitmap.is_complete()
                    and now - last_flush_notify >= PROGRESS_FLUSH_INTERVAL_SECONDS
                ):
                    last_flush_notify = now
                    _schedule_checkpoint()
                if speed_limiter is not None:
                    acquired = await speed_limiter.acquire(
                        len(chunk),
                        should_abort=lambda: bool(
                            (callable(should_cancel) and should_cancel())
                            or (callable(should_pause) and should_pause())
                        ),
                    )
                    if not acquired:
                        await _wait_checkpoint()
                        if callable(should_cancel) and should_cancel():
                            remove_resume_part(part_path)
                            return ResumeOutcome(
                                status=ResumableDownloadResult.CANCELLED
                            )
                        await _persist_bitmap()
                        if callable(on_chunk_flushed):
                            await _invoke_callback(
                                on_chunk_flushed, part_path, bytes_written
                            )
                        return ResumeOutcome(
                            status=ResumableDownloadResult.PAUSED,
                            path=part_path,
                            bytes_written=bytes_written,
                        )
                await _invoke_callback(
                    progress_cb,
                    min(bytes_written, expected_size),
                    expected_size,
                    *progress_args,
                )
                if callable(should_cancel) and should_cancel():
                    await _wait_checkpoint()
                    remove_resume_part(part_path)
                    return ResumeOutcome(status=ResumableDownloadResult.CANCELLED)
                if callable(should_pause) and should_pause():
                    await _wait_checkpoint()
                    await _persist_bitmap()
                    if callable(on_chunk_flushed):
                        await _invoke_callback(
                            on_chunk_flushed, part_path, bytes_written
                        )
                    return ResumeOutcome(
                        status=ResumableDownloadResult.PAUSED,
                        path=part_path,
                        bytes_written=bytes_written,
                    )
            if callable(should_cancel) and should_cancel():
                await _wait_checkpoint()
                remove_resume_part(part_path)
                return ResumeOutcome(status=ResumableDownloadResult.CANCELLED)
            if callable(should_pause) and should_pause():
                await _wait_checkpoint()
                await _persist_bitmap()
                if callable(on_chunk_flushed):
                    await _invoke_callback(on_chunk_flushed, part_path, bytes_written)
                return ResumeOutcome(
                    status=ResumableDownloadResult.PAUSED,
                    path=part_path,
                    bytes_written=bytes_written,
                )
            err = producer_error[0]
            if err is not None:
                raise err
            return None
        finally:
            consumer_exited = True
            if not producer_task.done():
                producer_task.cancel()
            while not write_queue.empty():
                try:
                    write_queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
            await asyncio.gather(producer_task, return_exceptions=True)
            await _wait_checkpoint()

    async def _close_gen(gen_obj: Any) -> None:
        aclose = getattr(gen_obj, "aclose", None)
        if callable(aclose):
            try:
                await aclose()
            except Exception:
                pass

    try:
        file_id_obj = FileId.decode(str(media_obj.file_id))
        if callable(on_chunk_flushed) and not is_small_fast_path:
            await _invoke_callback(on_chunk_flushed, part_path, bytes_written)
        if callable(progress_cb):
            await _invoke_callback(
                progress_cb,
                min(bytes_written, expected_size),
                expected_size,
                *progress_args,
            )

        fallback_needed = not enable_fast_pool
        if enable_fast_pool and is_small_fast_path:
            # Small single-chunk fast path: fetch into RAM, write & rename once
            # off the event loop — zero .bitmap sidecar, zero fsync, zero extra SQLite.
            fast_gen = fast_download.iter_file_chunks_unordered(
                client,
                file_id_obj,
                expected_size=expected_size,
                chunk_indices=[0],
            )
            small_payload: Optional[bytes] = None
            try:
                async for _, chunk in fast_gen:
                    if callable(should_cancel) and should_cancel():
                        return ResumeOutcome(status=ResumableDownloadResult.CANCELLED)
                    if callable(should_pause) and should_pause():
                        return ResumeOutcome(
                            status=ResumableDownloadResult.PAUSED,
                            path=part_path,
                            bytes_written=0,
                        )
                    if not chunk:
                        continue
                    small_payload = chunk
                    break
            except fast_download.CdnRedirectError:
                fallback_needed = True
            except _EXPECTED_STREAM_ERRORS as exc:
                stream_error = str(exc) or exc.__class__.__name__
                file_ref_expired = isinstance(exc, FileReferenceExpired)
            finally:
                await _close_gen(fast_gen)

            if small_payload is not None and not fallback_needed:
                if len(small_payload) != expected_size:
                    return ResumeOutcome(
                        status=ResumableDownloadResult.TRUNCATED,
                        error=(
                            f"size mismatch ({len(small_payload)} != "
                            f"{expected_size} bytes)"
                        ),
                    )
                if speed_limiter is not None:
                    acquired = await speed_limiter.acquire(
                        len(small_payload),
                        should_abort=lambda: bool(
                            (callable(should_cancel) and should_cancel())
                            or (callable(should_pause) and should_pause())
                        ),
                    )
                    if not acquired:
                        if callable(should_cancel) and should_cancel():
                            return ResumeOutcome(
                                status=ResumableDownloadResult.CANCELLED
                            )
                        return ResumeOutcome(
                            status=ResumableDownloadResult.PAUSED,
                            path=part_path,
                            bytes_written=0,
                        )
                written_size = await loop.run_in_executor(
                    None,
                    _write_single_file_atomic,
                    part_path,
                    temp_target_path,
                    small_payload,
                )
                bitmap.mark(0)
                bytes_written = written_size
                disk_reservations.global_disk_reservations.commit(res_id, 0)
                await _invoke_callback(
                    progress_cb,
                    min(bytes_written, expected_size),
                    expected_size,
                    *progress_args,
                )
                if callable(should_cancel) and should_cancel():
                    remove_resume_part(temp_target_path)
                    return ResumeOutcome(status=ResumableDownloadResult.CANCELLED)
                return ResumeOutcome(
                    status=ResumableDownloadResult.COMPLETED,
                    path=temp_target_path,
                    bytes_written=written_size,
                )
        elif enable_fast_pool:
            # Persist initial bitmap BEFORE any positional pwrite so an abrupt
            # crash/FloodWait/cancel before the first 2s checkpoint never leaves
            # a sparse .resume.part without a .bitmap sidecar.
            await _persist_bitmap()
            flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_BINARY", 0)
            raw_fd = await loop.run_in_executor(None, os.open, part_path, flags, 0o644)
            fd_closed = False

            async def _close_raw_fd() -> None:
                nonlocal fd_closed
                if fd_closed:
                    return
                try:
                    await loop.run_in_executor(None, os.close, raw_fd)
                    fd_closed = True
                except BaseException:
                    if not fd_closed:
                        try:
                            os.close(raw_fd)
                        except OSError:
                            pass
                        fd_closed = True
                    raise

            fast_gen = fast_download.iter_file_chunks_unordered(
                client,
                file_id_obj,
                expected_size=expected_size,
                chunk_indices=bitmap.missing_indices(),
            )
            try:
                try:
                    early = await _consume_unordered(fast_gen, raw_fd)
                    if early is not None:
                        return early
                except fast_download.CdnRedirectError:
                    fallback_needed = True
                except _EXPECTED_STREAM_ERRORS as exc:
                    stream_error = str(exc) or exc.__class__.__name__
                    file_ref_expired = isinstance(exc, FileReferenceExpired)
                    await _persist_bitmap()
                finally:
                    try:
                        await _close_gen(fast_gen)
                        if FSYNC_ON_COMPLETE:
                            try:
                                await loop.run_in_executor(None, os.fsync, raw_fd)
                            except OSError:
                                pass
                    finally:
                        await _close_raw_fd()
            finally:
                if not fd_closed:
                    try:
                        os.close(raw_fd)
                    except OSError:
                        pass
                    fd_closed = True
                if callable(should_cancel) and should_cancel():
                    remove_resume_part(part_path)
                elif not bitmap.is_complete():
                    try:
                        await _persist_bitmap()
                    except Exception:
                        pass

        if fallback_needed and not bitmap.is_complete():
            resume_chunk = bitmap.contiguous_prefix()
            start_chunk = resume_chunk
            aligned_bytes = resume_chunk * CHUNK_SIZE
            if os.path.exists(bmap_path):
                try:
                    os.remove(bmap_path)
                except OSError:
                    pass
            mode = "r+b" if os.path.exists(part_path) and aligned_bytes > 0 else "wb"
            with open(part_path, mode) as out_file:
                if aligned_bytes > 0:
                    out_file.seek(aligned_bytes)
                    out_file.truncate(aligned_bytes)
                bitmap = ChunkBitmap(expected_size)
                bitmap.mark_prefix(resume_chunk)
                bytes_written = aligned_bytes
                gen = client.get_file(
                    file_id_obj, file_size=expected_size, offset=resume_chunk
                )
                try:
                    early = await _consume_chunks(gen, out_file)
                    if early is not None:
                        return early
                finally:
                    await _close_gen(gen)
    except pyrogram.StopTransmission:
        if callable(should_cancel) and should_cancel():
            remove_resume_part(part_path)
            return ResumeOutcome(status=ResumableDownloadResult.CANCELLED)
        await _persist_bitmap()
        if callable(on_chunk_flushed):
            await _invoke_callback(on_chunk_flushed, part_path, bytes_written)
        return ResumeOutcome(
            status=ResumableDownloadResult.PAUSED,
            path=part_path,
            bytes_written=bytes_written,
        )
    finally:
        disk_reservations.global_disk_reservations.release(res_id)

    if not bitmap.is_complete():
        if os.path.exists(bmap_path):
            # Preserve out-of-order completed chunks for the next retry.
            bytes_written = bitmap.total_done_bytes()
            if callable(on_chunk_flushed):
                await _invoke_callback(on_chunk_flushed, part_path, bytes_written)
            detail = f": {stream_error}" if stream_error else ""
            return ResumeOutcome(
                status=ResumableDownloadResult.TRUNCATED,
                path=part_path,
                bytes_written=bytes_written,
                error=(
                    f"stream ended early ({bytes_written}/{expected_size} bytes)"
                    f"{detail}; file reference may have expired"
                ),
                file_ref_expired=file_ref_expired,
            )
        # Legacy sequential fallback path: align down to 1 MiB.
        _, aligned = align_resume_file(part_path, expected_size, allow_resume=True)
        if callable(on_chunk_flushed):
            await _invoke_callback(on_chunk_flushed, part_path, aligned)
        detail = f": {stream_error}" if stream_error else ""
        return ResumeOutcome(
            status=ResumableDownloadResult.TRUNCATED,
            path=part_path,
            bytes_written=aligned,
            error=(
                f"stream ended early ({bytes_written}/{expected_size} bytes){detail}; "
                "file reference may have expired"
            ),
            file_ref_expired=file_ref_expired,
        )

    final_size = await loop.run_in_executor(
        None, lambda: os.path.getsize(part_path) if os.path.exists(part_path) else 0
    )
    if final_size != expected_size:
        remove_resume_part(part_path)
        return ResumeOutcome(
            status=ResumableDownloadResult.TRUNCATED,
            error=f"size mismatch ({final_size} != {expected_size} bytes)",
        )

    await loop.run_in_executor(
        None, _finalize_part_file, part_path, temp_target_path, bmap_path
    )
    return ResumeOutcome(
        status=ResumableDownloadResult.COMPLETED,
        path=temp_target_path,
        bytes_written=final_size,
    )
