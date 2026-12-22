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
import logging
import os
import random
import socket
import threading
import time
import weakref
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
from typing import Any, AsyncGenerator, Callable, Optional, cast

import pyrogram
from loguru import logger
from pyrogram import raw, utils
from pyrogram.crypto import aes as pyrogram_aes
from pyrogram.errors import (
    AuthKeyDuplicated,
    BadRequest,
    FileMigrate,
    FileReferenceExpired,
    FloodPremiumWait,
    FloodWait,
    InternalServerError,
    RPCError,
    ServiceUnavailable,
    Unauthorized,
    VolumeLocNotFound,
)
from pyrogram.file_id import FileId, FileType, ThumbnailSource
from pyrogram.methods.messages.inline_session import get_session
from pyrogram.raw.all import layer as MTPROTO_LAYER
from pyrogram.raw.core import Int
from pyrogram.session import Session

from module import flood_wait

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
POOL_SESSION_START_TIMEOUT = 10
POOL_SESSION_MAX_START_RETRIES = 3
TRANSPORT_FLOOD_BASE_DELAY = 2.0
TRANSPORT_FLOOD_MAX_DELAY = 60.0
TRANSPORT_FLOOD_RESET_SECONDS = 60.0
START_RETRY_BASE_DELAY = 1.0
START_RETRY_MAX_DELAY = 30.0

_session_log = logging.getLogger(__name__)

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
_runtime_dc_pool_cap: int = MAX_DC_POOL_SIZE
_runtime_pipeline_depth: int = DEFAULT_PIPELINE_DEPTH
_runtime_transport_base_delay: float = TRANSPORT_FLOOD_BASE_DELAY
_runtime_transport_max_delay: float = TRANSPORT_FLOOD_MAX_DELAY
_transport_flood_events: deque[dict[str, Any]] = deque(maxlen=50)
_total_transport_flood_events: int = 0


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


def get_transport_config() -> dict[str, Any]:
    """Return current live transport-429 and pooling settings."""
    with _pool_registry_lock:
        return {
            "dc_pool_size_cap": _runtime_dc_pool_cap,
            "pipeline_depth": _runtime_pipeline_depth,
            "transport_flood_base_delay": int(round(_runtime_transport_base_delay)),
            "transport_flood_max_delay": int(round(_runtime_transport_max_delay)),
        }


def set_transport_config(
    *,
    dc_pool_size_cap: Optional[int] = None,
    pipeline_depth: Optional[int] = None,
    transport_flood_base_delay: Optional[float] = None,
    transport_flood_max_delay: Optional[float] = None,
) -> dict[str, Any]:
    """Update transport-429 backoff and pooling limits live across active pools."""
    global _runtime_dc_pool_cap, _runtime_pipeline_depth  # pylint: disable=global-statement
    global _runtime_transport_base_delay, _runtime_transport_max_delay  # pylint: disable=global-statement
    with _pool_registry_lock:
        if dc_pool_size_cap is not None:
            _runtime_dc_pool_cap = max(1, min(int(dc_pool_size_cap), MAX_DC_POOL_SIZE))
        if pipeline_depth is not None:
            _runtime_pipeline_depth = max(1, min(int(pipeline_depth), MAX_PIPELINE_DEPTH))
            for ctrl in list(_client_aimd.values()):
                ctrl.base_depth = _runtime_pipeline_depth
        if transport_flood_base_delay is not None:
            _runtime_transport_base_delay = max(
                1.0, min(float(transport_flood_base_delay), 60.0)
            )
        if transport_flood_max_delay is not None:
            _runtime_transport_max_delay = max(
                5.0, min(float(transport_flood_max_delay), 600.0)
            )
        if _runtime_transport_max_delay < _runtime_transport_base_delay:
            _runtime_transport_max_delay = _runtime_transport_base_delay
        cap = _runtime_dc_pool_cap
        for client_map in list(_client_pools.values()):
            for pool in list(client_map.values()):
                pool._max_size = cap  # pylint: disable=protected-access
        return {
            "dc_pool_size_cap": _runtime_dc_pool_cap,
            "pipeline_depth": _runtime_pipeline_depth,
            "transport_flood_base_delay": int(round(_runtime_transport_base_delay)),
            "transport_flood_max_delay": int(round(_runtime_transport_max_delay)),
        }


def _record_transport_flood_event(
    *, dc_id: Any, attempt: int, delay_s: float, source: str
) -> None:
    global _total_transport_flood_events  # pylint: disable=global-statement
    event = {
        "ts": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime()),
        "dc_id": int(dc_id) if isinstance(dc_id, int) else str(dc_id),
        "attempt": int(attempt),
        "delay_s": round(float(delay_s), 1),
        "source": source,
    }
    with _pool_registry_lock:
        _total_transport_flood_events += 1
        _transport_flood_events.append(event)


def get_transport_status(client: Any = None) -> dict[str, Any]:
    """Return a JSON-serializable snapshot of 429 cooldowns, pools, and AIMD."""
    now = time.monotonic()
    pools_info: list[dict[str, Any]] = []
    max_cooldown = 0.0
    with _pool_registry_lock:
        for client_map in list(_client_pools.values()):
            for dc_id, pool in list(client_map.items()):
                rem = max(0.0, pool._flood_until - now)  # pylint: disable=protected-access
                max_cooldown = max(max_cooldown, rem)
                pools_info.append(
                    {
                        "dc_id": int(dc_id),
                        "slots": len(pool._slots),  # pylint: disable=protected-access
                        "max_size": int(pool._max_size),  # pylint: disable=protected-access
                        "flood_episodes": int(pool._flood_episodes),  # pylint: disable=protected-access
                        "cooldown_remaining": round(rem, 1),
                    }
                )
        events = list(reversed(_transport_flood_events))[:20]
        total_events = _total_transport_flood_events
        ctrl = _client_aimd.get(client) if client is not None else None
        if ctrl is None and _client_aimd:
            ctrl = next(iter(_client_aimd.values()), None)
        base_depth = _runtime_pipeline_depth
        cfg = {
            "dc_pool_size_cap": _runtime_dc_pool_cap,
            "pipeline_depth": _runtime_pipeline_depth,
            "transport_flood_base_delay": int(round(_runtime_transport_base_delay)),
            "transport_flood_max_delay": int(round(_runtime_transport_max_delay)),
        }
    aimd_state = (
        ctrl.snapshot()
        if ctrl is not None
        else {
            "current_depth": base_depth,
            "base_depth": base_depth,
            "flood_episodes": 0,
            "consecutive_timeouts": 0,
            "recovery_reads": 0,
        }
    )
    rpc_rem = flood_wait.get_cooldown_remaining(now)
    return {
        "transport_flood": {
            "total_events": total_events,
            "active_cooldown_seconds": round(max_cooldown, 1),
            "recent_events": events,
            "pools": sorted(pools_info, key=lambda item: item["dc_id"]),
        },
        "rpc_flood_wait": {
            "active": rpc_rem > 0,
            "remaining_seconds": round(rpc_rem, 1),
        },
        "aimd": aimd_state,
        "config": cfg,
    }


def clear_transport_cooldowns(*, reset_events: bool = False) -> None:
    """Clear active per-DC transport-429 cooldowns and global RPC FloodWait."""
    global _total_transport_flood_events  # pylint: disable=global-statement
    with _pool_registry_lock:
        for client_map in list(_client_pools.values()):
            for pool in list(client_map.values()):
                pool._flood_until = 0.0  # pylint: disable=protected-access
        if reset_events:
            _transport_flood_events.clear()
            _total_transport_flood_events = 0
    flood_wait.clear_cooldown()


def get_adaptive_state(client: Any) -> dict[str, int]:
    """Return AIMD snapshot for ``client`` without creating new resources."""
    with _pool_registry_lock:
        ctrl = _client_aimd.get(client)
        base_depth = _runtime_pipeline_depth
    if ctrl is None:
        return {
            "current_depth": base_depth,
            "base_depth": base_depth,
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
    with _pool_registry_lock:
        cap = _runtime_dc_pool_cap
    raw = max(int(max_concurrent_transmissions or DEFAULT_DC_POOL_SIZE), 1)
    floor = 1 if cap == 1 else 2
    return min(max(raw, floor), cap)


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


def _mark_session_closing(session: Any) -> None:
    """Synchronously suppress auto-restart on a real or resilient Session."""
    mark_fn = getattr(session, "mark_closing", None)
    if callable(mark_fn):
        mark_fn()
        return
    is_started = getattr(session, "is_started", None)
    if is_started is not None and hasattr(is_started, "clear"):
        is_started.clear()


class ResilientSession(Session):  # pylint: disable=too-many-instance-attributes
    """Pyrogram ``Session`` with transport-429 backoff and orphan-restart guards.

    Vanilla Pyrogram logs transport error ``-429`` (``transport flood``) and
    immediately schedules ``self.restart()`` whose ``start()`` loop retries
    ``while True`` with zero backoff.  Invalidating a session also leaves
    untracked ``restart()`` tasks running in the background.  This subclass
    adds exponential backoff with jitter on ``-429`` and startup failures,
    tracks/cancels ``_restart_task``, and stops reconnects synchronously via
    ``mark_closing()``.
    """

    ping_task: Any
    recv_task: Any

    def __init__(  # pylint: disable=too-many-arguments
        self,
        client: Any,
        dc_id: int,
        auth_key: bytes,
        test_mode: bool,
        is_media: bool = False,
        is_cdn: bool = False,
        *,
        start_timeout: Optional[int] = None,
        max_start_retries: int = 0,
        on_transport_flood: Optional[Callable[[float], None]] = None,
    ) -> None:
        super().__init__(client, dc_id, auth_key, test_mode, is_media, is_cdn)
        if start_timeout is not None and start_timeout > 0:
            self.START_TIMEOUT = start_timeout
        self._max_start_retries = max(0, int(max_start_retries))
        self._on_transport_flood = on_transport_flood
        self._closing = False
        self._close_event: Optional[asyncio.Event] = None
        self._restart_task: Optional[asyncio.Task[Any]] = None
        self._transport_flood_count = 0
        self._pending_restart_delay = 0.0
        self._last_connected_at = 0.0
        self._transport_flood_callback_lock = threading.Lock()

    def _get_close_event(self) -> asyncio.Event:
        event = getattr(self, "_close_event", None)
        if event is None:
            event = asyncio.Event()
            self._close_event = event
            if getattr(self, "_closing", False):
                event.set()
        return event

    def set_transport_flood_callback(
        self, callback: Optional[Callable[[float], None]]
    ) -> None:
        """Register or replace the callback invoked on transport ``-429``."""
        lock = getattr(self, "_transport_flood_callback_lock", None)
        if lock is None:
            self._on_transport_flood = callback
            return
        with lock:
            self._on_transport_flood = callback

    def mark_closing(self) -> None:
        """Synchronously prevent any further auto-restart or recv reconnect."""
        self._closing = True
        is_started = getattr(self, "is_started", None)
        if is_started is not None and hasattr(is_started, "clear"):
            is_started.clear()
        event = getattr(self, "_close_event", None)
        if event is not None:
            try:
                event.set()
            except RuntimeError:
                pass
        task = getattr(self, "_restart_task", None)
        if task is not None and not task.done():
            try:
                current = asyncio.current_task()
            except RuntimeError:
                current = None
            if task is not current:
                task.cancel()

    def _consume_restart_delay(self) -> float:
        delay = float(getattr(self, "_pending_restart_delay", 0.0) or 0.0)
        self._pending_restart_delay = 0.0
        return delay

    def _record_transport_flood(self) -> float:
        now = time.monotonic()
        last_ok = float(getattr(self, "_last_connected_at", 0.0) or 0.0)
        if last_ok > 0.0 and (now - last_ok) > TRANSPORT_FLOOD_RESET_SECONDS:
            self._transport_flood_count = 0
        count = int(getattr(self, "_transport_flood_count", 0)) + 1
        self._transport_flood_count = count
        # Keep timestamp fresh so rapid reconnect-429 loops escalate backoff.
        self._last_connected_at = now
        with _pool_registry_lock:
            base_delay = _runtime_transport_base_delay
            max_delay = _runtime_transport_max_delay
        base = min(
            base_delay * (2 ** min(count - 1, 6)),
            max_delay,
        )
        delay = min(base * random.uniform(0.8, 1.2), max_delay)
        self._pending_restart_delay = max(
            float(getattr(self, "_pending_restart_delay", 0.0) or 0.0), delay
        )
        dc_id = getattr(self, "dc_id", "?")
        source = "media" if getattr(self, "is_media", False) else "main"
        _record_transport_flood_event(
            dc_id=dc_id, attempt=count, delay_s=delay, source=source
        )
        logger.warning(
            f"Transport flood (429) on DC{dc_id} (attempt #{count}); "
            f"backing off {delay:.1f}s before reconnect"
        )
        lock = getattr(self, "_transport_flood_callback_lock", None)
        if lock is not None:
            with lock:
                callback = getattr(self, "_on_transport_flood", None)
        else:
            callback = getattr(self, "_on_transport_flood", None)
        if callable(callback):
            try:
                callback(delay)
            except Exception:
                pass
        return delay

    async def _wait_backoff(self, delay: float) -> bool:
        """Sleep ``delay`` seconds unless closing; returns True when closing."""
        if getattr(self, "_closing", False):
            return True
        if delay <= 0:
            return False
        event = self._get_close_event()
        if event.is_set():
            return True
        try:
            await asyncio.wait_for(event.wait(), timeout=delay)
            return True
        except asyncio.TimeoutError:
            return bool(getattr(self, "_closing", False))

    def _wake_pending_results(self) -> None:
        results = getattr(self, "results", None)
        if not isinstance(results, dict):
            return
        for result in list(results.values()):
            event = getattr(result, "event", None)
            if event is not None and hasattr(event, "set"):
                event.set()

    def _schedule_restart(self) -> None:
        if getattr(self, "_closing", False):
            return
        existing = getattr(self, "_restart_task", None)
        if existing is not None and not existing.done():
            return
        loop = getattr(self, "loop", None) or asyncio.get_running_loop()
        self._restart_task = loop.create_task(self.restart())

    async def _stop_transport(self) -> None:
        is_started = getattr(self, "is_started", None)
        if is_started is not None:
            is_started.clear()
        stored = getattr(self, "stored_msg_ids", None)
        if stored is not None:
            stored.clear()
        ping_event = getattr(self, "ping_task_event", None)
        if ping_event is not None:
            ping_event.set()

        try:
            current = asyncio.current_task()
        except RuntimeError:
            current = None

        ping_task = getattr(self, "ping_task", None)
        self.ping_task = None
        if ping_task is not None and ping_task is not current:
            await asyncio.gather(ping_task, return_exceptions=True)

        if ping_event is not None:
            ping_event.clear()

        connection = getattr(self, "connection", None)
        if connection is not None:
            try:
                await connection.close()
            except Exception:
                pass

        self._wake_pending_results()

        recv_task = getattr(self, "recv_task", None)
        self.recv_task = None
        if recv_task is not None and recv_task is not current:
            await asyncio.gather(recv_task, return_exceptions=True)

        if not self.is_media and callable(
            getattr(self.client, "disconnect_handler", None)
        ):
            try:
                await self.client.disconnect_handler(self.client)
            except Exception as exc:
                _session_log.exception(exc)

    async def start(self) -> None:
        start_failures = 0
        while not getattr(self, "_closing", False):
            self.connection = self.client.connection_factory(
                dc_id=self.dc_id,
                test_mode=self.test_mode,
                ipv6=bool(self.client.ipv6),
                proxy=cast(Any, self.client.proxy),
                media=self.is_media,
                protocol_factory=self.client.protocol_factory,
            )

            try:
                await self.connection.connect()
                if getattr(self, "_closing", False):
                    await self._stop_transport()
                    return

                self.recv_task = self.loop.create_task(self.recv_worker())

                await self.send(
                    raw.functions.Ping(ping_id=0), timeout=self.START_TIMEOUT
                )

                if not self.is_cdn:
                    await self.send(
                        raw.functions.InvokeWithLayer(
                            layer=MTPROTO_LAYER,
                            query=raw.functions.InitConnection(
                                api_id=await self.client.storage.api_id(),
                                app_version=self.client.app_version,
                                device_model=self.client.device_model,
                                system_version=self.client.system_version,
                                system_lang_code=self.client.system_lang_code,
                                lang_pack=self.client.lang_pack,
                                lang_code=self.client.lang_code,
                                query=raw.functions.help.GetConfig(),
                                params=cast(Any, self.client.init_connection_params),
                            ),
                        ),
                        timeout=self.START_TIMEOUT,
                    )

                if getattr(self, "_closing", False):
                    await self._stop_transport()
                    return

                self.ping_task = self.loop.create_task(self.ping_worker())
                self._last_connected_at = time.monotonic()

                _session_log.info("Session initialized: Layer %s", MTPROTO_LAYER)
                _session_log.info(
                    "Device: %s - %s",
                    self.client.device_model,
                    self.client.app_version,
                )
                _session_log.info(
                    "System: %s (%s)",
                    self.client.system_version,
                    self.client.lang_code,
                )
            except AuthKeyDuplicated as exc:
                await self.stop()
                raise exc
            except (OSError, RPCError) as exc:
                await self._stop_transport()
                if getattr(self, "_closing", False):
                    return
                start_failures += 1
                flood_delay = self._consume_restart_delay()
                max_retries = int(getattr(self, "_max_start_retries", 0) or 0)
                if max_retries > 0 and start_failures >= max_retries:
                    raise exc
                retry_delay = min(
                    START_RETRY_BASE_DELAY * (2 ** min(start_failures - 1, 5)),
                    START_RETRY_MAX_DELAY,
                )
                if await self._wait_backoff(max(flood_delay, retry_delay)):
                    return
            except Exception as exc:
                await self.stop()
                raise exc
            else:
                break

        if getattr(self, "_closing", False):
            await self._stop_transport()
            return

        self.is_started.set()
        _session_log.info("Session started")

    async def stop(self) -> None:
        self.mark_closing()
        try:
            current = asyncio.current_task()
        except RuntimeError:
            current = None
        restart_task = getattr(self, "_restart_task", None)
        self._restart_task = None
        if restart_task is not None and restart_task is not current:
            if not restart_task.done():
                restart_task.cancel()
            await asyncio.gather(restart_task, return_exceptions=True)
        await self._stop_transport()
        _session_log.info("Session stopped")

    async def restart(self) -> None:
        if getattr(self, "_closing", False):
            return
        delay = self._consume_restart_delay()
        await self._stop_transport()
        if await self._wait_backoff(delay):
            return
        try:
            await self.start()
        except (OSError, RPCError) as exc:
            self.mark_closing()
            logger.debug(
                f"Session DC{getattr(self, 'dc_id', '?')} restart aborted: {exc}"
            )

    async def ping_worker(self) -> None:
        _session_log.info("PingTask started")

        while not getattr(self, "_closing", False):
            try:
                await asyncio.wait_for(self.ping_task_event.wait(), self.PING_INTERVAL)
            except asyncio.TimeoutError:
                pass
            else:
                break

            if getattr(self, "_closing", False):
                break

            try:
                await self.send(
                    raw.functions.PingDelayDisconnect(
                        ping_id=0, disconnect_delay=self.WAIT_TIMEOUT + 10
                    ),
                    False,
                )
            except OSError:
                if not getattr(self, "_closing", False):
                    self._schedule_restart()
                break
            except RPCError:
                pass

        _session_log.info("PingTask stopped")

    async def recv_worker(self) -> None:
        _session_log.info("NetworkTask started")

        while not getattr(self, "_closing", False):
            connection = getattr(self, "connection", None)
            if connection is None:
                break
            packet = await connection.recv()

            if packet is None or len(packet) == 4:
                if packet:
                    error_code = -Int.read(BytesIO(packet))

                    if error_code == 404:
                        raise Unauthorized(
                            "Auth key not found in the system. You must delete your session file "
                            "and log in again with your phone number or bot token."
                        )

                    _session_log.warning(
                        "Server sent transport error: %s (%s)",
                        error_code,
                        Session.TRANSPORT_ERRORS.get(error_code, "unknown error"),
                    )

                    if error_code == 429 and not getattr(self, "_closing", False):
                        self._record_transport_flood()

                self._wake_pending_results()

                if not getattr(self, "_closing", False) and self.is_started.is_set():
                    self._schedule_restart()

                break

            if getattr(self, "_closing", False):
                break

            self.loop.create_task(self.handle_packet(packet))

        _session_log.info("NetworkTask stopped")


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
        self._closing = False
        self._flood_until = 0.0
        self._flood_episodes = 0
        self._closing_tasks: set[asyncio.Task[Any]] = set()

    def record_transport_flood(self, delay: float) -> None:
        """Pause extra-session spawning and notify AIMD after transport ``-429``."""
        wait_s = max(0.0, float(delay or 0.0))
        self._flood_until = max(self._flood_until, time.monotonic() + wait_s)
        self._flood_episodes += 1
        with _pool_registry_lock:
            ctrl = _client_aimd.get(self._client)
        if ctrl is not None:
            ctrl.on_flood_wait(wait_s)

    def mark_closing(self) -> None:
        """Synchronously stop reconnects across all currently tracked slots."""
        self._closing = True
        for slot in list(self._slots):
            _mark_session_closing(slot.session)

    def _build_resilient_session(
        self, auth_key: bytes, test_mode: bool
    ) -> ResilientSession:
        return ResilientSession(
            self._client,
            self._dc_id,
            auth_key,
            test_mode,
            is_media=True,
            start_timeout=POOL_SESSION_START_TIMEOUT,
            max_start_retries=POOL_SESSION_MAX_START_RETRIES,
            on_transport_flood=self.record_transport_flood,
        )

    async def _ensure_base_auth(self) -> Any:
        """Obtain the authorized primary DC session and cache its ``auth_key``."""
        base_session = await get_session(self._client, self._dc_id)
        self._auth_key = getattr(base_session, "auth_key", None)
        self._test_mode = bool(getattr(base_session, "test_mode", False))
        if isinstance(base_session, ResilientSession):
            base_session.set_transport_flood_callback(self.record_transport_flood)
        elif (
            isinstance(base_session, _STOCK_SESSION)
            and self._auth_key
            and not self._closing
            and time.monotonic() >= self._flood_until
        ):
            replacement = self._build_resilient_session(self._auth_key, self._test_mode)
            try:
                await replacement.start()
            except Exception as exc:
                await self._safe_stop(replacement)
                logger.debug(
                    f"Keeping stock DC{self._dc_id} media session: {exc}"
                )
            else:
                media_sessions = getattr(self._client, "media_sessions", None)
                if isinstance(media_sessions, dict):
                    media_sessions[self._dc_id] = replacement
                await self._safe_stop(base_session)
                base_session = replacement
        _tune_session_socket(base_session)
        return base_session

    async def _spawn_extra_session(self) -> Optional[_SessionSlot]:
        """Start an additional media ``Session`` reusing the cached ``auth_key``."""
        if not self._auth_key or self._closing:
            return None
        extra: Any = (
            self._build_resilient_session(self._auth_key, self._test_mode)
            if Session is _STOCK_SESSION
            else Session(
                self._client,
                self._dc_id,
                self._auth_key,
                self._test_mode,
                is_media=True,
            )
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
            self._slots = [
                slot
                for slot in self._slots
                if not slot.dead and not getattr(slot.session, "_closing", False)
            ]
            if not self._slots:
                base_session = await self._ensure_base_auth()
                slot = _SessionSlot(base_session, is_primary=True)
                self._slots.append(slot)
                slot.in_flight += 1
                return slot

            best = self._pick_slot_locked()
            # Grow lazily whenever existing sessions are busy, unless cooling down.
            if (
                best is not None
                and best.in_flight > 0
                and len(self._slots) < self._max_size
                and not self._closing
                and time.monotonic() >= self._flood_until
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
        """Mark a failed session dead, suppress restarts, and recycle it."""
        _mark_session_closing(slot.session)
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
        _mark_session_closing(session)
        try:
            await session.stop()
        except Exception:
            pass

    async def close(self) -> None:
        """Stop all pooled extra sessions gracefully and halt primary restarts."""
        self.mark_closing()
        async with self._lock:
            slots = list(self._slots)
            self._slots.clear()
            pending_stops = list(self._closing_tasks)
        for slot in slots:
            if not slot.is_primary:
                await self._safe_stop(slot.session)
        if pending_stops:
            await asyncio.gather(*pending_stops, return_exceptions=True)


_STOCK_SESSION = Session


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


def mark_all_pools_closing() -> None:
    """Synchronously suppress auto-restart on all tracked pooled sessions."""
    with _pool_registry_lock:
        pools: list[_DCSessionPool] = []
        for client_map in list(_client_pools.values()):
            pools.extend(client_map.values())
    for pool in pools:
        pool.mark_closing()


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
    pipeline_depth: Optional[int] = None,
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
    with _pool_registry_lock:
        resolved_depth = (
            _runtime_pipeline_depth
            if pipeline_depth is None
            else int(pipeline_depth)
        )
    aimd = get_aimd_controller(client, base_depth=resolved_depth)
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
    pipeline_depth: Optional[int] = None,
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
    with _pool_registry_lock:
        resolved_depth = (
            _runtime_pipeline_depth
            if pipeline_depth is None
            else int(pipeline_depth)
        )
    aimd = get_aimd_controller(client, base_depth=resolved_depth)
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
