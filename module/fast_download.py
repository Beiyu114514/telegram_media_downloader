"""High-throughput pooled, pipelined MTProto file downloader for Pyrogram.

Pyrogram's built-in ``Client.get_file`` shares one media TCP ``Session`` per
DC across all downloads, serializes MTProto crypto on a single thread
(``pyrogram.crypto_executor``), fetches 1 MiB chunks strictly sequentially, and
blindly retries dead sockets 10 times (~150s stall).

This module fixes all four bottlenecks while staying compatible with Pyrogram's
auth/flood semantics and the 1 MiB ``resumable_download`` chunk contract:
- Multi-worker ``pyrogram.crypto_executor`` (TgCrypto C extensions release GIL).
- Bounded per-``(client, dc_id)`` media ``Session`` pool reusing the single
  exported ``auth_key`` (distinct random ``session_id`` per TCP socket).
- TCP ``TCP_NODELAY`` + ``SO_KEEPALIVE`` (with fast Linux idle probes).
- Bounded per-file pipelined ``upload.GetFile`` requests striped round-robin
  across healthy pooled sessions, yielding chunks strictly in order with fast
  failover & recycling when a socket times out or raises ``OSError``.
"""

from __future__ import annotations

import asyncio
import os
import socket
import threading
import weakref
from concurrent.futures import ThreadPoolExecutor
from typing import Any, AsyncGenerator, Optional

import pyrogram
from loguru import logger
from pyrogram import raw, utils
from pyrogram.crypto import aes as pyrogram_aes
from pyrogram.errors import (
    BadRequest,
    FileMigrate,
    FileReferenceExpired,
    FloodPremiumWait,
    FloodWait,
    InternalServerError,
    ServiceUnavailable,
    VolumeLocNotFound,
)
from pyrogram.file_id import FileId, FileType, ThumbnailSource
from pyrogram.methods.messages.inline_session import get_session
from pyrogram.session import Session

CHUNK_SIZE = 1024 * 1024  # 1 MiB — matches Telegram max upload.GetFile limit
DEFAULT_DC_POOL_SIZE = 4
MAX_DC_POOL_SIZE = 8
DEFAULT_PIPELINE_DEPTH = 4
MAX_PIPELINE_DEPTH = 16
CHUNK_TIMEOUT_SECONDS = 20.0
MAX_CHUNK_RETRIES = 4
RETRY_BACKOFF_SECONDS = (0.3, 0.8, 1.5, 3.0)
AIMD_TIMEOUT_THRESHOLD = 2
AIMD_RECOVERY_CHUNKS = 16

_RETRIABLE_ERRORS = (
    OSError,
    TimeoutError,
    asyncio.TimeoutError,
    ConnectionError,
    InternalServerError,
    ServiceUnavailable,
)
_FLOOD_ERRORS = (FloodWait, FloodPremiumWait)
_FATAL_FILE_ERRORS = (FileReferenceExpired, BadRequest, VolumeLocNotFound)

_crypto_lock = threading.Lock()
_configured_crypto_workers: Optional[int] = None
_pool_registry_lock = threading.Lock()
_client_pools: "weakref.WeakKeyDictionary[Any, dict[int, _DCSessionPool]]" = (
    weakref.WeakKeyDictionary()
)
_client_sems: "weakref.WeakKeyDictionary[Any, tuple[int, asyncio.Semaphore]]" = (
    weakref.WeakKeyDictionary()
)
_client_loops: "weakref.WeakKeyDictionary[Any, asyncio.AbstractEventLoop]" = (
    weakref.WeakKeyDictionary()
)
_client_aimd: "weakref.WeakKeyDictionary[Any, AdaptivePipelineController]" = (
    weakref.WeakKeyDictionary()
)


class AdaptivePipelineController:  # pylint: disable=too-many-instance-attributes
    """AIMD concurrency controller inspired by tg-vault's fragmentLimit/recoveryReads.

    Halves pipeline depth on FloodWait or consecutive transport timeouts, and
    adds one slot back after ``recovery_chunks`` consecutive healthy reads.
    """

    def __init__(
        self,
        base_depth: int = DEFAULT_PIPELINE_DEPTH,
        *,
        min_depth: int = 1,
        timeout_threshold: int = AIMD_TIMEOUT_THRESHOLD,
        recovery_chunks: int = AIMD_RECOVERY_CHUNKS,
    ) -> None:
        self._lock = threading.RLock()
        self.base_depth = max(1, min(int(base_depth), MAX_PIPELINE_DEPTH))
        self.min_depth = max(1, min(int(min_depth), self.base_depth))
        self._current_depth = self.base_depth
        self._timeout_threshold = max(1, int(timeout_threshold))
        self._recovery_chunks = max(1, int(recovery_chunks))
        self._flood_episodes = 0
        self._consecutive_timeouts = 0
        self._recovery_reads = 0

    def effective_depth(self, remaining_chunks: int, max_transmissions: int) -> int:
        """Return bounded active pipeline depth for one file download."""
        with self._lock:
            cap = min(self._current_depth, self.base_depth)
        return max(
            1, min(cap, max(1, int(remaining_chunks)), max(int(max_transmissions), 2))
        )

    def on_flood_wait(self, seconds: float = 0.0) -> int:
        """Immediately halve pipeline depth on an authoritative FloodWait."""
        del seconds
        with self._lock:
            self._flood_episodes += 1
            self._consecutive_timeouts = 0
            self._recovery_reads = 0
            next_depth = max(self.min_depth, self._current_depth // 2)
            if next_depth < self._current_depth:
                logger.warning(
                    f"AIMD backoff (FloodWait): pipeline_depth "
                    f"{self._current_depth} -> {next_depth}"
                )
            self._current_depth = next_depth
            return self._current_depth

    def on_timeout(self) -> int:
        """Halve pipeline depth after repeated transport timeouts or disconnects."""
        with self._lock:
            self._consecutive_timeouts += 1
            if self._consecutive_timeouts >= self._timeout_threshold:
                self._consecutive_timeouts = 0
                self._recovery_reads = 0
                next_depth = max(self.min_depth, self._current_depth // 2)
                if next_depth < self._current_depth:
                    logger.warning(
                        f"AIMD backoff (timeout): pipeline_depth "
                        f"{self._current_depth} -> {next_depth}"
                    )
                self._current_depth = next_depth
            return self._current_depth

    def on_chunk_success(self) -> int:
        """Record a healthy chunk read and gradually restore pipeline depth."""
        with self._lock:
            self._consecutive_timeouts = 0
            if self._current_depth < self.base_depth:
                self._recovery_reads += 1
                if self._recovery_reads >= self._recovery_chunks:
                    self._recovery_reads = 0
                    self._current_depth = min(self.base_depth, self._current_depth + 1)
                    logger.info(
                        f"AIMD recovery: pipeline_depth -> {self._current_depth}"
                    )
            return self._current_depth

    def snapshot(self) -> dict[str, int]:
        """Return a thread-safe snapshot of controller metrics."""
        with self._lock:
            return {
                "current_depth": self._current_depth,
                "base_depth": self.base_depth,
                "flood_episodes": self._flood_episodes,
                "consecutive_timeouts": self._consecutive_timeouts,
                "recovery_reads": self._recovery_reads,
            }


def get_aimd_controller(
    client: Any, base_depth: int = DEFAULT_PIPELINE_DEPTH
) -> AdaptivePipelineController:
    """Return the per-client AIMD controller, updating base depth if higher."""
    safe_base = max(1, min(int(base_depth), MAX_PIPELINE_DEPTH))
    with _pool_registry_lock:
        ctrl = _client_aimd.get(client)
        if ctrl is None:
            ctrl = AdaptivePipelineController(base_depth=safe_base)
            _client_aimd[client] = ctrl
        elif ctrl.base_depth != safe_base:
            ctrl.base_depth = safe_base
        return ctrl


def get_adaptive_state(client: Any) -> dict[str, int]:
    """Return AIMD snapshot for ``client`` without creating new resources."""
    with _pool_registry_lock:
        ctrl = _client_aimd.get(client)
    if ctrl is None:
        return {
            "current_depth": DEFAULT_PIPELINE_DEPTH,
            "base_depth": DEFAULT_PIPELINE_DEPTH,
            "flood_episodes": 0,
            "consecutive_timeouts": 0,
            "recovery_reads": 0,
        }
    return ctrl.snapshot()


class CdnRedirectError(Exception):
    """Raised when Telegram redirects a file download to a CDN DC."""


def is_tgcrypto_enabled() -> bool:
    """Return True when Pyrogram loaded the C-accelerated ``tgcrypto`` backend."""
    return getattr(pyrogram_aes, "tgcrypto", None) is not None


def effective_dc_pool_size(max_concurrent_transmissions: int) -> int:
    """Compute bounded per-DC TCP session count from client transmission limit."""
    raw = max(int(max_concurrent_transmissions or DEFAULT_DC_POOL_SIZE), 1)
    return min(max(raw, 2), MAX_DC_POOL_SIZE)


def configure_pyrogram_crypto_executor(max_workers: Optional[int] = None) -> int:
    """Upgrade Pyrogram's single-threaded ``crypto_executor`` to a worker pool."""
    global _configured_crypto_workers  # pylint: disable=global-statement
    target = (
        int(max_workers)
        if max_workers is not None and int(max_workers) >= 1
        else min(max(os.cpu_count() or 2, 2), 8)
    )
    with _crypto_lock:
        if _configured_crypto_workers == target:
            return target
        pyrogram.crypto_executor = ThreadPoolExecutor(
            max_workers=target,
            thread_name_prefix="PyrogramCrypto",
        )
        _configured_crypto_workers = target
        return target


def build_input_file_location(file_id: FileId) -> Any:
    """Build the MTProto ``InputFileLocation`` matching ``pyrogram.Client.get_file``."""
    file_type = file_id.file_type
    if file_type == FileType.CHAT_PHOTO:
        if file_id.chat_id > 0:
            peer: Any = raw.types.InputPeerUser(
                user_id=file_id.chat_id,
                access_hash=file_id.chat_access_hash,
            )
        elif file_id.chat_access_hash == 0:
            peer = raw.types.InputPeerChat(chat_id=-file_id.chat_id)
        else:
            peer = raw.types.InputPeerChannel(
                channel_id=utils.get_channel_id(file_id.chat_id),
                access_hash=file_id.chat_access_hash,
            )
        return raw.types.InputPeerPhotoFileLocation(
            peer=peer,
            photo_id=file_id.media_id,
            big=file_id.thumbnail_source == ThumbnailSource.CHAT_PHOTO_BIG,
        )
    if file_type == FileType.PHOTO:
        return raw.types.InputPhotoFileLocation(
            id=file_id.media_id,
            access_hash=file_id.access_hash,
            file_reference=file_id.file_reference,
            thumb_size=file_id.thumbnail_size,
        )
    return raw.types.InputDocumentFileLocation(
        id=file_id.media_id,
        access_hash=file_id.access_hash,
        file_reference=file_id.file_reference,
        thumb_size=file_id.thumbnail_size,
    )


def _tune_session_socket(session: Any) -> None:
    """Enable low-latency TCP options and keepalive probes on a media session."""
    conn = getattr(session, "connection", None)
    proto = getattr(conn, "protocol", None) if conn is not None else None
    writer = getattr(proto, "writer", None) if proto is not None else None
    if writer is None or not hasattr(writer, "get_extra_info"):
        return
    try:
        sock = writer.get_extra_info("socket")
    except Exception:
        return
    if sock is None:
        return
    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except OSError:
        pass
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    except OSError:
        pass
    if hasattr(socket, "TCP_KEEPIDLE"):
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, 30)
        except OSError:
            pass
    if hasattr(socket, "TCP_KEEPINTVL"):
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, 10)
        except OSError:
            pass
    if hasattr(socket, "TCP_KEEPCNT"):
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT, 3)
        except OSError:
            pass


class _SessionSlot:
    """Tracks health and active RPC count for one pooled media ``Session``."""

    def __init__(self, session: Any, *, is_primary: bool = False) -> None:
        self.session = session
        self.is_primary = is_primary
        self.in_flight = 0
        self.dead = False


class _DCSessionPool:  # pylint: disable=too-many-instance-attributes
    """Bounded pool of media ``Session`` sockets sharing one DC ``auth_key``."""

    def __init__(self, client: Any, dc_id: int, max_size: int) -> None:
        self._client = client
        self._dc_id = dc_id
        self._max_size = max(1, int(max_size))
        self._lock = asyncio.Lock()
        self._slots: list[_SessionSlot] = []
        self._cursor = 0
        self._auth_key: Optional[bytes] = None
        self._test_mode: bool = False
        self._closing_tasks: set[asyncio.Task[Any]] = set()

    async def _ensure_base_auth(self) -> Any:
        """Obtain the authorized primary DC session and cache its ``auth_key``."""
        base_session = await get_session(self._client, self._dc_id)
        _tune_session_socket(base_session)
        self._auth_key = getattr(base_session, "auth_key", None)
        self._test_mode = bool(getattr(base_session, "test_mode", False))
        return base_session

    async def _spawn_extra_session(self) -> Optional[_SessionSlot]:
        """Start an additional media ``Session`` reusing the cached ``auth_key``."""
        if not self._auth_key:
            return None
        extra = Session(
            self._client,
            self._dc_id,
            self._auth_key,
            self._test_mode,
            is_media=True,
        )
        await extra.start()
        _tune_session_socket(extra)
        slot = _SessionSlot(extra, is_primary=False)
        self._slots.append(slot)
        return slot

    def _pick_slot_locked(self) -> Optional[_SessionSlot]:
        """Select the least-loaded healthy slot with round-robin tie breaking."""
        healthy = [slot for slot in self._slots if not slot.dead]
        if not healthy:
            return None
        # Choose the least-loaded socket, breaking ties round-robin.
        count = len(healthy)
        start = self._cursor % count
        rotated = healthy[start:] + healthy[:start]
        chosen = min(rotated, key=lambda item: item.in_flight)
        self._cursor = (self._cursor + 1) % count
        return chosen

    async def acquire(self) -> _SessionSlot:
        """Select a healthy session, growing the pool lazily up to ``max_size``."""
        async with self._lock:
            self._slots = [slot for slot in self._slots if not slot.dead]
            if not self._slots:
                base_session = await self._ensure_base_auth()
                slot = _SessionSlot(base_session, is_primary=True)
                self._slots.append(slot)
                slot.in_flight += 1
                return slot

            best = self._pick_slot_locked()
            # Grow lazily whenever existing sessions are busy and pool has room.
            if (
                best is not None
                and best.in_flight > 0
                and len(self._slots) < self._max_size
            ):
                try:
                    extra = await self._spawn_extra_session()
                except Exception as exc:
                    logger.debug(
                        f"Failed opening extra DC{self._dc_id} media session: {exc}"
                    )
                    extra = None
                if extra is not None:
                    extra.in_flight += 1
                    return extra

            if best is None:
                base_session = await self._ensure_base_auth()
                best = _SessionSlot(base_session, is_primary=True)
                self._slots.append(best)
            best.in_flight += 1
            return best

    async def release(self, slot: _SessionSlot) -> None:
        """Release an in-flight RPC reference back to the slot."""
        async with self._lock:
            slot.in_flight = max(0, slot.in_flight - 1)

    async def invalidate(self, slot: _SessionSlot) -> None:
        """Mark a failed session dead, recycle it, and evict from client cache."""
        async with self._lock:
            slot.in_flight = max(0, slot.in_flight - 1)
            if slot.dead:
                return
            slot.dead = True
            if slot in self._slots:
                self._slots.remove(slot)
            if slot.is_primary:
                media_sessions = getattr(self._client, "media_sessions", None)
                if (
                    isinstance(media_sessions, dict)
                    and media_sessions.get(self._dc_id) is slot.session
                ):
                    media_sessions.pop(self._dc_id, None)

        stop_fn = getattr(slot.session, "stop", None)
        if callable(stop_fn):
            try:
                task = asyncio.create_task(self._safe_stop(slot.session))
                self._closing_tasks.add(task)
                task.add_done_callback(self._closing_tasks.discard)
            except RuntimeError:
                pass

    @staticmethod
    async def _safe_stop(session: Any) -> None:
        """Stop a pooled session while swallowing teardown errors."""
        try:
            await session.stop()
        except Exception:
            pass

    async def close(self) -> None:
        """Stop all pooled extra sessions gracefully."""
        async with self._lock:
            slots = list(self._slots)
            self._slots.clear()
            pending_stops = list(self._closing_tasks)
        for slot in slots:
            if not slot.is_primary:
                await self._safe_stop(slot.session)
        if pending_stops:
            await asyncio.gather(*pending_stops, return_exceptions=True)


def _get_pool_and_semaphore(
    client: Any, dc_id: int, max_transmissions: int
) -> tuple[_DCSessionPool, asyncio.Semaphore]:
    """Return the per-``(client, dc_id)`` session pool and client RPC semaphore."""
    loop = asyncio.get_running_loop()
    pool_size = effective_dc_pool_size(max_transmissions)
    sem_limit = max(int(max_transmissions or DEFAULT_DC_POOL_SIZE), pool_size)
    with _pool_registry_lock:
        prev_loop = _client_loops.get(client)
        if prev_loop is not loop:
            _client_pools[client] = {}
            _client_sems[client] = (sem_limit, asyncio.Semaphore(sem_limit))
            _client_loops[client] = loop
        pools = _client_pools.setdefault(client, {})
        pool = pools.get(dc_id)
        if pool is None:
            pool = _DCSessionPool(client, dc_id, pool_size)
            pools[dc_id] = pool
        sem_entry = _client_sems.get(client)
        if sem_entry is None or sem_entry[0] != sem_limit:
            sem_entry = (sem_limit, asyncio.Semaphore(sem_limit))
            _client_sems[client] = sem_entry
        return pool, sem_entry[1]


async def close_all_pools() -> None:
    """Close all extra pooled media sessions across all active clients."""
    with _pool_registry_lock:
        pools: list[_DCSessionPool] = []
        for client_map in list(_client_pools.values()):
            pools.extend(client_map.values())
        _client_pools.clear()
        _client_sems.clear()
        _client_loops.clear()
        _client_aimd.clear()
    for pool in pools:
        try:
            await pool.close()
        except Exception:
            pass


async def _fetch_chunk_with_failover(
    client: Any,
    location: Any,
    dc_state: dict[str, int],
    offset_bytes: int,
    max_transmissions: int,
    chunk_timeout: float,
    max_retries: int,
    aimd: Optional[AdaptivePipelineController] = None,
) -> bytes:
    """Fetch one 1 MiB chunk using pooled sessions with rapid dead-socket failover."""
    last_error: Optional[BaseException] = None
    for attempt in range(max_retries + 1):
        pool, sem = _get_pool_and_semaphore(
            client, dc_state["dc_id"], max_transmissions
        )
        async with sem:
            slot = await pool.acquire()
            try:
                result = await slot.session.send(
                    raw.functions.upload.GetFile(
                        location=location,
                        offset=offset_bytes,
                        limit=CHUNK_SIZE,
                    ),
                    timeout=chunk_timeout,
                )
            except FileMigrate as migrate_err:
                await pool.release(slot)
                dc_state["dc_id"] = int(migrate_err.value)
                last_error = migrate_err
                continue
            except _FLOOD_ERRORS as flood_err:
                await pool.release(slot)
                if aimd is not None:
                    aimd.on_flood_wait(float(getattr(flood_err, "value", 0) or 0))
                raise
            except _FATAL_FILE_ERRORS:
                await pool.release(slot)
                raise
            except _RETRIABLE_ERRORS as exc:
                await pool.invalidate(slot)
                if aimd is not None:
                    aimd.on_timeout()
                last_error = exc
                if attempt < max_retries:
                    delay = RETRY_BACKOFF_SECONDS[
                        min(attempt, len(RETRY_BACKOFF_SECONDS) - 1)
                    ]
                    await asyncio.sleep(delay)
                    continue
                raise
            except Exception:
                await pool.release(slot)
                raise
            else:
                await pool.release(slot)
                if aimd is not None:
                    aimd.on_chunk_success()
                if isinstance(result, raw.types.upload.FileCdnRedirect):
                    raise CdnRedirectError("CDN redirect encountered")
                if isinstance(result, raw.types.upload.File):
                    return bytes(result.bytes)
                return b""
    if last_error is not None:
        raise last_error
    raise TimeoutError("chunk download failed")


async def iter_file_chunks_pipelined(
    client: Any,
    file_id: FileId,
    *,
    expected_size: int,
    start_chunk: int = 0,
    pipeline_depth: int = DEFAULT_PIPELINE_DEPTH,
    chunk_timeout: float = CHUNK_TIMEOUT_SECONDS,
    max_retries: int = MAX_CHUNK_RETRIES,
) -> AsyncGenerator[bytes, None]:
    """Yield 1 MiB file chunks strictly in order using pipelined pooled sessions."""
    if expected_size <= 0:
        return
    total_chunks = (expected_size + CHUNK_SIZE - 1) // CHUNK_SIZE
    if start_chunk >= total_chunks:
        return

    location = build_input_file_location(file_id)
    max_trans = int(
        getattr(client, "max_concurrent_transmissions", DEFAULT_DC_POOL_SIZE)
        or DEFAULT_DC_POOL_SIZE
    )
    aimd = get_aimd_controller(client, base_depth=int(pipeline_depth))
    dc_state = {"dc_id": int(file_id.dc_id)}

    pending: dict[int, asyncio.Task[bytes]] = {}
    next_schedule = start_chunk
    next_yield = start_chunk

    def _fill_window() -> None:
        nonlocal next_schedule
        remaining_now = total_chunks - next_yield
        target_depth = aimd.effective_depth(remaining_now, max_trans)
        while next_schedule < total_chunks and len(pending) < target_depth:
            idx = next_schedule
            next_schedule += 1
            pending[idx] = asyncio.create_task(
                _fetch_chunk_with_failover(
                    client,
                    location,
                    dc_state,
                    idx * CHUNK_SIZE,
                    max_trans,
                    chunk_timeout,
                    max_retries,
                    aimd=aimd,
                )
            )

    try:
        _fill_window()
        while next_yield < total_chunks:
            task = pending.pop(next_yield)
            chunk = await task
            next_yield += 1
            if not chunk:
                break
            yield chunk
            if len(chunk) < CHUNK_SIZE:
                break
            _fill_window()
    finally:
        if pending:
            tasks = list(pending.values())
            pending.clear()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


async def iter_file_chunks_unordered(  # pylint: disable=too-many-locals
    client: Any,
    file_id: FileId,
    *,
    expected_size: int,
    chunk_indices: list[int],
    pipeline_depth: int = DEFAULT_PIPELINE_DEPTH,
    chunk_timeout: float = CHUNK_TIMEOUT_SECONDS,
    max_retries: int = MAX_CHUNK_RETRIES,
) -> AsyncGenerator[tuple[int, bytes], None]:
    """Yield ``(chunk_idx, data)`` as soon as each chunk finishes (zero head-of-line RAM).

    Designed to pair with ``os.pwrite`` positional disk writes and a chunk
    completion bitmap so large files can safely pipeline 8-16 chunks without
    buffering out-of-order payloads in memory.
    """
    if expected_size <= 0 or not chunk_indices:
        return
    location = build_input_file_location(file_id)
    max_trans = int(
        getattr(client, "max_concurrent_transmissions", DEFAULT_DC_POOL_SIZE)
        or DEFAULT_DC_POOL_SIZE
    )
    aimd = get_aimd_controller(client, base_depth=int(pipeline_depth))
    dc_state = {"dc_id": int(file_id.dc_id)}
    queue_indices = list(chunk_indices)
    cursor = 0
    pending: dict[asyncio.Task[bytes], int] = {}

    def _fill_window() -> None:
        nonlocal cursor
        remaining_now = len(queue_indices) - cursor + len(pending)
        target_depth = aimd.effective_depth(remaining_now, max_trans)
        while cursor < len(queue_indices) and len(pending) < target_depth:
            idx = queue_indices[cursor]
            cursor += 1
            task = asyncio.create_task(
                _fetch_chunk_with_failover(
                    client,
                    location,
                    dc_state,
                    idx * CHUNK_SIZE,
                    max_trans,
                    chunk_timeout,
                    max_retries,
                    aimd=aimd,
                )
            )
            pending[task] = idx

    try:
        _fill_window()
        while pending:
            done_tasks, _ = await asyncio.wait(
                pending.keys(), return_when=asyncio.FIRST_COMPLETED
            )
            for done_task in done_tasks:
                idx = pending.pop(done_task)
                chunk = await done_task
                if not chunk:
                    return
                yield idx, chunk
            _fill_window()
    finally:
        if pending:
            tasks = list(pending.keys())
            pending.clear()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
