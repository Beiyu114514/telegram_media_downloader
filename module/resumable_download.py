"""Byte-offset resumable media downloader built on Pyrogram ``Client.get_file``.

Key Pyrogram 2.1.22 invariants respected here:
- ``offset`` is measured in 1 MiB (1024 * 1024) chunks, NOT bytes.
- ``get_file`` swallows exceptions other than ``StopTransmission`` and
  ``FloodWait``/``FloodPremiumWait``, ending the stream silently. We therefore
  always verify ``bytes_written == expected_size`` after iterating.
"""

from __future__ import annotations

import asyncio
import os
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
RESUME_SUFFIX = ".resume.part"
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


def resume_part_path(temp_target_path: str) -> str:
    """Return the canonical ``.resume.part`` sibling path for a target temp file."""
    if temp_target_path.endswith(RESUME_SUFFIX):
        return temp_target_path
    return f"{temp_target_path}{RESUME_SUFFIX}"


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
    """Best-effort removal of a ``.resume.part`` file."""
    if not part_path:
        return
    try:
        if os.path.exists(part_path):
            os.remove(part_path)
    except OSError as exc:
        logger.debug(f"Failed removing resume part {part_path}: {exc}")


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
    """Write and flush a contiguous chunk on a worker thread."""
    out_file.write(chunk)
    out_file.flush()


PROGRESS_FLUSH_INTERVAL_SECONDS = 2.0


# pylint: disable=too-many-arguments,too-many-locals,too-many-branches
# pylint: disable=too-many-statements,too-many-return-statements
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

    part_path = resume_part_path(temp_target_path)
    directory = os.path.dirname(part_path)
    if directory:
        os.makedirs(directory, exist_ok=True)

    # Reject stale partial file if it belonged to a different file_unique_id.
    allow_resume = True
    if stored_unique_id and file_unique_id and stored_unique_id != file_unique_id:
        remove_resume_part(part_path)
        allow_resume = False

    start_chunk, bytes_written = align_resume_file(
        part_path, expected_size, allow_resume=allow_resume
    )

    # Already fully buffered on disk from a previous run.
    if 0 < expected_size == bytes_written:
        os.replace(part_path, temp_target_path)
        return ResumeOutcome(
            status=ResumableDownloadResult.COMPLETED,
            path=temp_target_path,
            bytes_written=bytes_written,
        )

    if callable(should_cancel) and should_cancel():
        remove_resume_part(part_path)
        return ResumeOutcome(status=ResumableDownloadResult.CANCELLED)
    if callable(should_pause) and should_pause():
        return ResumeOutcome(
            status=ResumableDownloadResult.PAUSED,
            path=part_path,
            bytes_written=bytes_written,
        )

    res_id = part_path
    remaining_needed = max(0, expected_size - bytes_written)
    reservation = disk_reservations.global_disk_reservations.reserve(
        res_id, directory or ".", remaining_needed
    )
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

    file_id_obj = FileId.decode(str(media_obj.file_id))
    mode = "r+b" if bytes_written > 0 and os.path.exists(part_path) else "wb"
    last_flush_notify = time.monotonic()

    if callable(on_chunk_flushed):
        await _invoke_callback(on_chunk_flushed, part_path, bytes_written)
    if callable(progress_cb):
        await _invoke_callback(
            progress_cb,
            min(bytes_written, expected_size),
            expected_size,
            *progress_args,
        )

    loop = asyncio.get_running_loop()
    enable_fast_pool = (
        isinstance(client, pyrogram.Client)
        if use_fast_pool is None
        else bool(use_fast_pool)
    )
    stream_error = ""

    async def _consume_chunks(
        chunk_iter: AsyncIterator[bytes], out_file: Any
    ) -> Optional[ResumeOutcome]:
        nonlocal bytes_written, last_flush_notify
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
            await loop.run_in_executor(None, _write_chunk_sync, out_file, chunk)
            bytes_written += len(chunk)
            disk_reservations.global_disk_reservations.commit(
                res_id, max(0, expected_size - bytes_written)
            )
            now = time.monotonic()
            if callable(on_chunk_flushed) and (
                now - last_flush_notify >= PROGRESS_FLUSH_INTERVAL_SECONDS
                or bytes_written >= expected_size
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

    async def _close_gen(gen_obj: Any) -> None:
        aclose = getattr(gen_obj, "aclose", None)
        if callable(aclose):
            try:
                await aclose()
            except Exception:
                pass

    try:
        with open(part_path, mode) as out_file:
            if bytes_written > 0:
                out_file.seek(bytes_written)
            fallback_needed = not enable_fast_pool
            if enable_fast_pool:
                fast_gen = fast_download.iter_file_chunks_pipelined(
                    client,
                    file_id_obj,
                    expected_size=expected_size,
                    start_chunk=start_chunk,
                )
                try:
                    early = await _consume_chunks(fast_gen, out_file)
                    if early is not None:
                        return early
                except fast_download.CdnRedirectError:
                    fallback_needed = True
                except _EXPECTED_STREAM_ERRORS as exc:
                    stream_error = str(exc) or exc.__class__.__name__
                finally:
                    await _close_gen(fast_gen)
            if fallback_needed and bytes_written < expected_size:
                resume_chunk = bytes_written // CHUNK_SIZE
                aligned_bytes = resume_chunk * CHUNK_SIZE
                if aligned_bytes != bytes_written:
                    out_file.seek(aligned_bytes)
                    out_file.truncate(aligned_bytes)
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
        if callable(on_chunk_flushed):
            await _invoke_callback(on_chunk_flushed, part_path, bytes_written)
        return ResumeOutcome(
            status=ResumableDownloadResult.PAUSED,
            path=part_path,
            bytes_written=bytes_written,
        )
    finally:
        disk_reservations.global_disk_reservations.release(res_id)

    if bytes_written < expected_size:
        # Align down cleanly because Pyrogram get_file swallows non-Flood/Stop errors.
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
        )

    if bytes_written > expected_size:
        remove_resume_part(part_path)
        return ResumeOutcome(
            status=ResumableDownloadResult.TRUNCATED,
            error=f"size mismatch ({bytes_written} > {expected_size} bytes)",
        )

    os.replace(part_path, temp_target_path)
    return ResumeOutcome(
        status=ResumableDownloadResult.COMPLETED,
        path=temp_target_path,
        bytes_written=bytes_written,
    )
