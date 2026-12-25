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

# pylint: disable=too-many-lines

from __future__ import annotations

import asyncio
import bisect
import logging
import os
import random
import socket
import threading
import time
import weakref
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from io import BytesIO
from typing import Any, AsyncGenerator, Callable, Optional, cast

import pyrogram
from loguru import logger
from pyrogram import raw, utils
from pyrogram.connection import Connection as _STOCK_CONNECTION
from pyrogram.crypto import aes as pyrogram_aes
from pyrogram.crypto import mtproto as pyrogram_mtproto
from pyrogram.errors import (
    AuthBytesInvalid,
    AuthKeyDuplicated,
    AuthKeyUnregistered,
    BadMsgNotification,
    BadRequest,
    CDNFileHashMismatch,
    FileMigrate,
    FileReferenceExpired,
    FloodPremiumWait,
    FloodWait,
    InternalServerError,
    RPCError,
    SecurityCheckMismatch,
    ServiceUnavailable,
    Unauthorized,
    VolumeLocNotFound,
)
from pyrogram.file_id import FileId, FileType, ThumbnailSource
from pyrogram.methods.messages.inline_session import get_session
from pyrogram.raw.all import layer as MTPROTO_LAYER
from pyrogram.raw.core import FutureSalts, Int, MsgContainer
from pyrogram.session import Session
from pyrogram.session.auth import Auth
from pyrogram.session.internals import MsgId
from pyrogram.session.session import Result

from module import fast_transport, flood_wait
from module.download_budget import SMALL_DOWNLOAD_THRESHOLD, DownloadByteBudget
from module.download_speed import TransferSpeedEstimator

CHUNK_SIZE = 1024 * 1024  # 1 MiB — matches Telegram max upload.GetFile limit
DEFAULT_DC_POOL_SIZE = 4
MAX_DC_POOL_SIZE = 8
DEFAULT_PIPELINE_DEPTH = 4
MAX_PIPELINE_DEPTH = 32
INLINE_PACK_MAX_BYTES = 4096
CHUNK_TIMEOUT_SECONDS = 20.0
TAIL_HEDGE_MIN_SECONDS = 4.0
TAIL_HEDGE_LATENCY_MULTIPLIER = 5.0
TAIL_HEDGE_MAX_PENDING = 2
CDN_REUPLOAD_COALESCE_SECONDS = 5.0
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
DEFAULT_PACING_INITIAL_MS = 50.0
PACING_MIN_INTERVAL_MS = 3.0
PACING_DECAY = 0.8
CANCELLED_BYTES_THRESHOLD_FAST = 1024 * 1024
CANCELLED_BYTES_THRESHOLD_SLOW = 256 * 1024
MAX_DOWNLOAD_BYTE_BUDGET_MB = 64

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
_managed_crypto_executor: Optional[ThreadPoolExecutor] = None
_original_crypto_executor: Optional[Any] = None
_pool_registry_lock = threading.Lock()
_client_pools: "weakref.WeakKeyDictionary[Any, dict[int, _DCSessionPool]]" = (
    weakref.WeakKeyDictionary()
)
_client_cdn_pools: "weakref.WeakKeyDictionary[Any, dict[int, _DCSessionPool]]" = (
    weakref.WeakKeyDictionary()
)
_client_active_files: "weakref.WeakKeyDictionary[Any, int]" = (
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
_client_budgets: "weakref.WeakKeyDictionary[Any, DownloadByteBudget]" = (
    weakref.WeakKeyDictionary()
)
_client_speed: "weakref.WeakKeyDictionary[Any, TransferSpeedEstimator]" = (
    weakref.WeakKeyDictionary()
)
_runtime_dc_pool_cap: int = MAX_DC_POOL_SIZE
_runtime_pipeline_depth: int = DEFAULT_PIPELINE_DEPTH
_runtime_transport_base_delay: float = TRANSPORT_FLOOD_BASE_DELAY
_runtime_transport_max_delay: float = TRANSPORT_FLOOD_MAX_DELAY
_runtime_download_budget_mb: int = 0
_runtime_download_small_bucket: bool = True
_runtime_pacing_ms: float = 0.0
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

    def set_base_depth(self, base_depth: int) -> int:
        """Hot-update the base depth without faking an AIMD backoff.

        Raises ``_current_depth`` with the base when the controller is healthy,
        and clamps it when the base is lowered or a backoff is in progress.
        """
        with self._lock:
            old_base = self.base_depth
            new_base = max(1, min(int(base_depth), MAX_PIPELINE_DEPTH))
            backing_off = self._current_depth < old_base
            self.base_depth = new_base
            self.min_depth = max(1, min(self.min_depth, new_base))
            if new_base < self._current_depth:
                self._current_depth = new_base
                self._recovery_reads = 0
            elif not backing_off:
                self._current_depth = new_base
            return self._current_depth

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
            ctrl.set_base_depth(safe_base)
        return ctrl


def get_transport_config() -> dict[str, Any]:
    """Return current live transport-429 and pooling settings."""
    with _pool_registry_lock:
        return {
            "dc_pool_size_cap": _runtime_dc_pool_cap,
            "pipeline_depth": _runtime_pipeline_depth,
            "transport_flood_base_delay": int(round(_runtime_transport_base_delay)),
            "transport_flood_max_delay": int(round(_runtime_transport_max_delay)),
            "download_byte_budget_mb": _runtime_download_budget_mb,
            "download_small_bucket": _runtime_download_small_bucket,
            "download_pacing_ms": int(round(_runtime_pacing_ms)),
        }


def set_transport_config(
    *,
    dc_pool_size_cap: Optional[int] = None,
    pipeline_depth: Optional[int] = None,
    transport_flood_base_delay: Optional[float] = None,
    transport_flood_max_delay: Optional[float] = None,
    download_byte_budget_mb: Optional[int] = None,
    download_small_bucket: Optional[bool] = None,
    download_pacing_ms: Optional[float] = None,
) -> dict[str, Any]:
    """Update transport-429 backoff, pooling, budget, and pacing live."""
    global _runtime_dc_pool_cap, _runtime_pipeline_depth  # pylint: disable=global-statement
    global _runtime_transport_base_delay, _runtime_transport_max_delay  # pylint: disable=global-statement
    global _runtime_download_budget_mb, _runtime_download_small_bucket  # pylint: disable=global-statement
    global _runtime_pacing_ms  # pylint: disable=global-statement
    with _pool_registry_lock:
        if dc_pool_size_cap is not None:
            _runtime_dc_pool_cap = max(1, min(int(dc_pool_size_cap), MAX_DC_POOL_SIZE))
        if pipeline_depth is not None:
            _runtime_pipeline_depth = max(
                1, min(int(pipeline_depth), MAX_PIPELINE_DEPTH)
            )
            for ctrl in list(_client_aimd.values()):
                ctrl.set_base_depth(_runtime_pipeline_depth)
        if transport_flood_base_delay is not None:
            _runtime_transport_base_delay = max(
                1.0, min(float(transport_flood_base_delay), 60.0)
            )
        if transport_flood_max_delay is not None:
            _runtime_transport_max_delay = max(
                5.0, min(float(transport_flood_max_delay), 600.0)
            )
        _runtime_transport_max_delay = max(
            _runtime_transport_max_delay, _runtime_transport_base_delay
        )
        if download_byte_budget_mb is not None:
            _runtime_download_budget_mb = max(
                0, min(int(download_byte_budget_mb), MAX_DOWNLOAD_BYTE_BUDGET_MB)
            )
        if download_small_bucket is not None:
            _runtime_download_small_bucket = bool(download_small_bucket)
        if download_pacing_ms is not None:
            _runtime_pacing_ms = max(0.0, min(float(download_pacing_ms), 500.0))
        cap = _runtime_dc_pool_cap
        for client_map in list(_client_pools.values()):
            for pool in list(client_map.values()):
                pool._max_size = cap  # pylint: disable=protected-access
        budgets = list(_client_budgets.values())
        budget_bytes = _runtime_download_budget_mb * 1024 * 1024
        small_bucket = _runtime_download_small_bucket
        config_snapshot = {
            "dc_pool_size_cap": _runtime_dc_pool_cap,
            "pipeline_depth": _runtime_pipeline_depth,
            "transport_flood_base_delay": int(round(_runtime_transport_base_delay)),
            "transport_flood_max_delay": int(round(_runtime_transport_max_delay)),
            "download_byte_budget_mb": _runtime_download_budget_mb,
            "download_small_bucket": _runtime_download_small_bucket,
            "download_pacing_ms": int(round(_runtime_pacing_ms)),
        }
    for budget in budgets:
        budget.set_limit(budget_bytes, small_bucket=small_bucket)
    return config_snapshot


def get_download_byte_budget(client: Any) -> DownloadByteBudget:
    """Return the per-client byte budget, creating it from live config."""
    with _pool_registry_lock:
        budget = _client_budgets.get(client)
        if budget is None:
            budget = DownloadByteBudget(
                limit_bytes=_runtime_download_budget_mb * 1024 * 1024,
                small_bucket=_runtime_download_small_bucket,
            )
            _client_budgets[client] = budget
        return budget


def get_speed_estimator(client: Any) -> TransferSpeedEstimator:
    """Return the per-client transfer speed estimator."""
    with _pool_registry_lock:
        estimator = _client_speed.get(client)
        if estimator is None:
            estimator = TransferSpeedEstimator()
            _client_speed[client] = estimator
        return estimator


class DownloadRequestPacer:
    """Per-file cold-start dispatch spacing modelled on TDLib's DelayDispatcher.

    The first request is sent immediately; subsequent requests are spaced by
    ``initial_ms`` which decays by 0.8 after every send down to a 3 ms floor.
    """

    def __init__(self, initial_ms: float) -> None:
        self._initial_ms = max(float(initial_ms or 0.0), 0.0)
        self._min_ms = (
            min(PACING_MIN_INTERVAL_MS, self._initial_ms)
            if self._initial_ms > 0
            else 0.0
        )
        self._interval_ms = self._initial_ms
        self._next_at = 0.0
        self._lock = asyncio.Lock()

    @property
    def interval_ms(self) -> float:
        """Current spacing interval in milliseconds."""
        return self._interval_ms

    def remaining_delay(self, now: float) -> float:
        """Return seconds until the next paced request may be sent."""
        return max(0.0, self._next_at - now)

    def on_request_sent(self, now: float) -> None:
        """Record a dispatch at ``now`` and decay the next interval."""
        if self._interval_ms <= 0:
            return
        self._next_at = now + self._interval_ms / 1000.0
        self._interval_ms = max(self._min_ms, self._interval_ms * PACING_DECAY)

    async def pace(self) -> None:
        """Wait for this file's next dispatch slot."""
        if self._interval_ms <= 0:
            return
        async with self._lock:
            now = time.monotonic()
            delay = self.remaining_delay(now)
            if delay > 0:
                await asyncio.sleep(delay)
                now = time.monotonic()
            self.on_request_sent(now)


def _record_transport_flood_event(
    *, dc_id: Any, attempt: int, delay_s: float, source: str
) -> None:
    """Append a bounded transport-429 event entry for diagnostics."""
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


# pylint: disable=too-many-locals,protected-access
def get_transport_status(client: Any = None) -> dict[str, Any]:
    """Return a JSON-serializable snapshot of 429 cooldowns, pools, and AIMD."""
    now = time.monotonic()
    pools_info: list[dict[str, Any]] = []
    max_cooldown = 0.0
    with _pool_registry_lock:
        for client_map in list(_client_pools.values()):
            for dc_id, pool in list(client_map.items()):
                rem = max(0.0, pool._flood_until - now)
                max_cooldown = max(max_cooldown, rem)
                pools_info.append(
                    {
                        "dc_id": int(dc_id),
                        "slots": len(pool._slots),
                        "max_size": int(pool._max_size),
                        "flood_episodes": int(pool._flood_episodes),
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
            "download_byte_budget_mb": _runtime_download_budget_mb,
            "download_small_bucket": _runtime_download_small_bucket,
            "download_pacing_ms": int(round(_runtime_pacing_ms)),
        }
        budgets = list(_client_budgets.values())
        speed_estimators = list(_client_speed.values())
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
    budget_buckets: list[dict[str, Any]] = []
    total_waits = 0
    for client_index, budget in enumerate(budgets):
        snap = budget.snapshot()
        total_waits += int(snap.get("total_waits", 0) or 0)
        for bucket in snap.get("buckets", []):
            item = dict(bucket)
            item["client_index"] = client_index
            budget_buckets.append(item)
    if client is not None:
        requested_estimator = _client_speed.get(client)
        speed_snapshot = (
            requested_estimator.snapshot()
            if requested_estimator is not None
            else TransferSpeedEstimator().snapshot()
        )
    elif speed_estimators:
        speed_snapshot = speed_estimators[0].snapshot()
    else:
        speed_snapshot = TransferSpeedEstimator().snapshot()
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
        "download_budget": {
            "enabled": _runtime_download_budget_mb > 0,
            "limit_bytes": _runtime_download_budget_mb * 1024 * 1024,
            "small_bucket": _runtime_download_small_bucket,
            "total_waits": total_waits,
            "buckets": sorted(
                budget_buckets,
                key=lambda item: (
                    int(item.get("client_index", 0)),
                    str(item.get("dc_id")),
                    bool(item.get("small")),
                ),
            ),
        },
        "pacing": {
            "enabled": _runtime_pacing_ms > 0,
            "initial_ms": int(round(_runtime_pacing_ms)),
            "min_ms": PACING_MIN_INTERVAL_MS,
        },
        "speed": speed_snapshot,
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
    # pylint: disable=global-statement
    global _configured_crypto_workers, _managed_crypto_executor
    global _original_crypto_executor
    target = (
        int(max_workers)
        if max_workers is not None and int(max_workers) >= 1
        else min(max(os.cpu_count() or 2, 2), 8)
    )
    old_managed: Optional[ThreadPoolExecutor] = None
    with _crypto_lock:
        current = getattr(pyrogram, "crypto_executor", None)
        if (
            _configured_crypto_workers == target
            and _managed_crypto_executor is not None
            and current is _managed_crypto_executor
        ):
            return target
        if (
            _original_crypto_executor is None
            and current is not _managed_crypto_executor
        ):
            _original_crypto_executor = current
        old_managed = _managed_crypto_executor
        new_executor = ThreadPoolExecutor(
            max_workers=target,
            thread_name_prefix="PyrogramCrypto",
        )
        pyrogram.crypto_executor = new_executor
        _managed_crypto_executor = new_executor
        _configured_crypto_workers = target
    if old_managed is not None:
        try:
            old_managed.shutdown(wait=False)
        except Exception:
            pass
    return target


def shutdown_crypto_executor() -> None:
    """Shut down the managed Pyrogram crypto executor and restore the original."""
    # pylint: disable=global-statement
    global _configured_crypto_workers, _managed_crypto_executor
    with _crypto_lock:
        old_managed = _managed_crypto_executor
        _managed_crypto_executor = None
        _configured_crypto_workers = None
        if (
            old_managed is not None
            and _original_crypto_executor is not None
            and getattr(pyrogram, "crypto_executor", None) is old_managed
        ):
            pyrogram.crypto_executor = _original_crypto_executor
    if old_managed is not None:
        try:
            old_managed.shutdown(wait=False)
        except Exception:
            pass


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

    connection: Optional[Any]
    ping_task: Any
    recv_task: Any
    ACK_FLUSH_DELAY = 0.5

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
        initial_salt: int = 0,
        skip_initial_ping: bool = False,
    ) -> None:
        super().__init__(client, dc_id, auth_key, test_mode, is_media, is_cdn)
        if start_timeout is not None and start_timeout > 0:
            self.START_TIMEOUT = start_timeout
        if initial_salt:
            self.salt = int(initial_salt)
        self._skip_initial_ping = bool(skip_initial_ping)
        self._max_start_retries = max(0, int(max_start_retries))
        self._on_transport_flood = on_transport_flood
        self._closing = False
        self._close_event: Optional[asyncio.Event] = None
        self._restart_task: Optional[asyncio.Task[Any]] = None
        self._transport_flood_count = 0
        self._pending_restart_delay = 0.0
        self._last_connected_at = 0.0
        self._transport_flood_callback_lock = threading.Lock()
        self._stored_msg_ids_set: set[int] = set()
        self._min_evicted_msg_id: int = 0
        self._dispatch_task: Optional[asyncio.Task[Any]] = None
        self._ack_task: Optional[asyncio.Task[Any]] = None
        self._ack_flush_event: Optional[asyncio.Event] = None
        self._update_tasks: set[asyncio.Task[Any]] = set()

    @property
    def client(self) -> Any:
        """Return the owning Pyrogram client via weak reference when available."""
        ref = getattr(self, "_client_ref", None)
        if ref is not None:
            return ref()
        return getattr(self, "_client_strong", None)

    @client.setter
    def client(self, value: Any) -> None:
        if value is None:
            self._client_ref = None
            self._client_strong = None
            return
        try:
            self._client_ref = weakref.ref(value)
            self._client_strong = None
        except TypeError:
            self._client_ref = None
            self._client_strong = value

    def _get_close_event(self) -> asyncio.Event:
        """Lazily bind the close event to the active event loop."""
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
        ack_event = getattr(self, "_ack_flush_event", None)
        if ack_event is not None:
            try:
                ack_event.set()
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
        """Pop and clear the pending backoff delay for the next restart."""
        delay = float(getattr(self, "_pending_restart_delay", 0.0) or 0.0)
        self._pending_restart_delay = 0.0
        return delay

    def _record_transport_flood(self) -> float:
        """Escalate jittered exponential backoff on MTProto transport ``-429``."""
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

    def _wake_pending_results(self, error: Optional[BaseException] = None) -> None:
        """Unblock all in-flight ``send()`` waiters when transport drops."""
        results = getattr(self, "results", None)
        if not isinstance(results, dict):
            return
        for result in list(results.values()):
            if error is not None and getattr(result, "value", None) is None:
                result.value = error
            event = getattr(result, "event", None)
            if event is not None and hasattr(event, "set"):
                event.set()

    def _schedule_restart(self) -> None:
        """Schedule a single tracked restart task unless already closing."""
        if getattr(self, "_closing", False):
            return
        existing = getattr(self, "_restart_task", None)
        if existing is not None and not existing.done():
            return
        loop = getattr(self, "loop", None) or asyncio.get_running_loop()
        self._restart_task = loop.create_task(self.restart())

    async def _cancel_update_tasks(self, current: Optional[asyncio.Task[Any]]) -> None:
        """Cancel and await any tracked handle_updates tasks on transport teardown."""
        update_tasks = getattr(self, "_update_tasks", None)
        if not isinstance(update_tasks, set) or not update_tasks:
            return
        pending_updates = [t for t in list(update_tasks) if t is not current]
        update_tasks.clear()
        for utask in pending_updates:
            if not utask.done():
                utask.cancel()
        if pending_updates:
            await asyncio.gather(*pending_updates, return_exceptions=True)

    def _spawn_update_task(self, body: Any) -> None:
        """Schedule a tracked client.handle_updates task cleaned up on stop."""
        if self.client is None:
            return
        loop = getattr(self, "loop", None) or asyncio.get_running_loop()
        utask = loop.create_task(self.client.handle_updates(body))
        update_tasks = getattr(self, "_update_tasks", None)
        if not isinstance(update_tasks, set):
            update_tasks = set()
            self._update_tasks = update_tasks
        update_tasks.add(utask)
        utask.add_done_callback(update_tasks.discard)
        self._consume_future_exception(utask)

    async def _stop_transport(self) -> None:
        """Tear down ping/recv tasks and close the underlying connection."""
        is_started = getattr(self, "is_started", None)
        if is_started is not None:
            is_started.clear()
        stored = getattr(self, "stored_msg_ids", None)
        if stored is not None:
            stored.clear()
        stored_set = getattr(self, "_stored_msg_ids_set", None)
        if stored_set is not None:
            stored_set.clear()
        pending_acks = getattr(self, "pending_acks", None)
        if pending_acks is not None:
            pending_acks.clear()
        ack_flush_event = getattr(self, "_ack_flush_event", None)
        if ack_flush_event is not None:
            ack_flush_event.clear()
        self._min_evicted_msg_id = 0
        ping_event = getattr(self, "ping_task_event", None)
        if ping_event is not None:
            ping_event.set()

        try:
            current = asyncio.current_task()
        except RuntimeError:
            current = None

        ack_task = getattr(self, "_ack_task", None)
        self._ack_task = None
        if ack_task is not None and ack_task is not current:
            if not ack_task.done():
                ack_task.cancel()
            await asyncio.gather(ack_task, return_exceptions=True)

        ping_task = getattr(self, "ping_task", None)
        self.ping_task = None
        if ping_task is not None and ping_task is not current:
            await asyncio.gather(ping_task, return_exceptions=True)

        if ping_event is not None:
            ping_event.clear()

        connection = getattr(self, "connection", None)
        self.connection = None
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

        dispatch_task = getattr(self, "_dispatch_task", None)
        self._dispatch_task = None
        if dispatch_task is not None and dispatch_task is not current:
            if not dispatch_task.done():
                dispatch_task.cancel()
            await asyncio.gather(dispatch_task, return_exceptions=True)

        await self._cancel_update_tasks(current)

        if not self.is_media and callable(
            getattr(self.client, "disconnect_handler", None)
        ):
            try:
                await self.client.disconnect_handler(self.client)
            except Exception as exc:
                _session_log.exception(exc)

    def _build_connection(self, client: Any) -> Any:
        """Instantiate the MTProto connection for the current client settings."""
        raw_proto_factory = getattr(client, "protocol_factory", None)
        proto_factory = (
            fast_transport.wrap_protocol_factory(raw_proto_factory)
            if raw_proto_factory is not None
            else None
        )
        conn_factory = getattr(client, "connection_factory", None)
        if conn_factory is _STOCK_CONNECTION:
            return fast_transport.FastConnection(
                dc_id=self.dc_id,
                test_mode=self.test_mode,
                ipv6=bool(client.ipv6),
                proxy=cast(Any, client.proxy),
                media=self.is_media,
                protocol_factory=proto_factory,
                is_cdn=self.is_cdn,
            )
        return client.connection_factory(
            dc_id=self.dc_id,
            test_mode=self.test_mode,
            ipv6=bool(client.ipv6),
            proxy=cast(Any, client.proxy),
            media=self.is_media,
            protocol_factory=cast(Any, proto_factory),
        )

    async def start(self) -> None:
        start_failures = 0
        while not getattr(self, "_closing", False):
            if (client := self.client) is None:
                self._closing = True
                return
            connection = self._build_connection(client)
            self.connection = connection

            try:
                await connection.connect()
                if getattr(self, "_closing", False):
                    await self._stop_transport()
                    return

                self.recv_task = self.loop.create_task(self.recv_worker())

                need_initial_ping = (
                    self.is_cdn
                    or not self.is_media
                    or not getattr(self, "_skip_initial_ping", False)
                    or not getattr(self, "salt", 0)
                )
                if need_initial_ping:
                    await self.send(
                        raw.functions.Ping(ping_id=0), timeout=self.START_TIMEOUT
                    )

                if not self.is_cdn:
                    need_dc_config = (
                        not self.is_media
                        or not fast_transport.has_dc_options(test_mode=self.test_mode)
                    )
                    init_query: Any = (
                        raw.functions.help.GetConfig()
                        if need_dc_config
                        else raw.functions.help.GetNearestDc()
                    )
                    init_res = await self.send(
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
                                query=init_query,
                                params=cast(Any, self.client.init_connection_params),
                            ),
                        ),
                        timeout=self.START_TIMEOUT,
                    )
                    if need_dc_config and init_res is not None:
                        fast_transport.update_dc_options(
                            init_res, test_mode=self.test_mode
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
            except (AuthKeyDuplicated, Unauthorized) as exc:
                await self.stop()
                raise exc
            except (OSError, RPCError) as exc:
                await self._stop_transport()
                if getattr(self, "_closing", False):
                    return
                start_failures += 1
                flood_delay = self._consume_restart_delay()
                max_retries = int(getattr(self, "_max_start_retries", 0) or 0)
                if 0 < max_retries <= start_failures:
                    raise exc
                retry_delay = min(
                    START_RETRY_BASE_DELAY * (2 ** min(start_failures - 1, 5)),
                    START_RETRY_MAX_DELAY,
                )
                if await self._wait_backoff(max(flood_delay, retry_delay)):
                    return
            except asyncio.CancelledError:
                await self._stop_transport()
                raise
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

            if self.pending_acks:
                self._schedule_ack_flush(immediate=True)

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

    async def send(
        self,
        data: Any,
        wait_response: bool = True,
        timeout: float = Session.WAIT_TIMEOUT,
    ) -> Any:
        """Pack small outgoing RPCs inline to bypass crypto_executor decrypt backlog."""
        message = self.msg_factory(data)
        msg_id = message.msg_id

        if wait_response:
            self.results[msg_id] = Result()

        _session_log.debug("Sent: %s", message)

        if int(getattr(message, "length", 0) or 0) <= INLINE_PACK_MAX_BYTES:
            try:
                payload = pyrogram_mtproto.pack(
                    message,
                    self.salt,
                    self.session_id,
                    self.auth_key,
                    self.auth_key_id,
                )
            except BaseException:
                self.results.pop(msg_id, None)
                raise
        else:
            loop = getattr(self, "loop", None) or asyncio.get_running_loop()
            try:
                payload = await loop.run_in_executor(
                    pyrogram.crypto_executor,
                    pyrogram_mtproto.pack,
                    message,
                    self.salt,
                    self.session_id,
                    self.auth_key,
                    self.auth_key_id,
                )
            except BaseException:
                self.results.pop(msg_id, None)
                raise

        connection = self.connection
        if connection is None:
            self.results.pop(msg_id, None)
            raise OSError("Session connection is closed")
        try:
            await connection.send(payload)
        except BaseException:
            self.results.pop(msg_id, None)
            raise

        if not wait_response:
            return None

        try:
            await asyncio.wait_for(self.results[msg_id].event.wait(), timeout)
        except asyncio.TimeoutError:
            pass
        except asyncio.CancelledError:
            self.results.pop(msg_id, None)
            raise

        result_entry = self.results.pop(msg_id, None)
        result = result_entry.value if result_entry is not None else None

        if isinstance(result, BaseException):
            raise result

        if result is None:
            raise TimeoutError("Request timed out")

        if isinstance(result, raw.types.RpcError):
            if isinstance(
                data,
                (
                    raw.functions.InvokeWithoutUpdates,
                    raw.functions.InvokeWithTakeout,
                ),
            ):
                data = data.query
            RPCError.raise_it(result, type(data))

        if isinstance(result, raw.types.BadMsgNotification):
            _session_log.warning(
                "%s: %s",
                BadMsgNotification.__name__,
                BadMsgNotification(result.error_code),
            )

        if isinstance(result, raw.types.BadServerSalt):
            self.salt = result.new_server_salt
            return await self.send(data, wait_response, timeout)

        return result

    def _get_ack_flush_event(self) -> asyncio.Event:
        """Lazily bind the immediate-ACK wakeup event to the active event loop."""
        event = getattr(self, "_ack_flush_event", None)
        if event is None:
            event = asyncio.Event()
            self._ack_flush_event = event
        return event

    async def _flush_pending_acks(self) -> None:
        """Send batched MsgsAck off the packet-dispatch critical path.

        Flushes immediately when ``pending_acks`` reaches ``ACKS_THRESHOLD`` or
        when an immediate flush is requested (e.g. stale replayed messages or
        periodic ping).  Smaller batches coalesce for up to ``ACK_FLUSH_DELAY``
        seconds before flushing so unacknowledged messages do not linger across
        idle periods and trigger stale replay loops on reconnect.
        """
        flush_event = self._get_ack_flush_event()
        try:
            while not getattr(self, "_closing", False) and self.pending_acks:
                if (
                    len(self.pending_acks) < self.ACKS_THRESHOLD
                    and not flush_event.is_set()
                ):
                    delay = float(getattr(self, "ACK_FLUSH_DELAY", 0.5) or 0.0)
                    if delay > 0:
                        try:
                            await asyncio.wait_for(flush_event.wait(), timeout=delay)
                        except asyncio.TimeoutError:
                            pass
                flush_event.clear()

                if getattr(self, "_closing", False) or not self.pending_acks:
                    return

                ack_ids = list(self.pending_acks)
                self.pending_acks.clear()
                try:
                    await self.send(raw.types.MsgsAck(msg_ids=ack_ids), False)
                except OSError:
                    if not getattr(self, "_closing", False):
                        self.pending_acks.update(ack_ids)
                    return
                except Exception:  # pylint: disable=broad-except
                    return
        finally:
            try:
                current = asyncio.current_task()
            except RuntimeError:
                current = None
            if current is not None and getattr(self, "_ack_task", None) is current:
                self._ack_task = None

    def _schedule_ack_flush(self, *, immediate: bool = False) -> None:
        """Launch or wake the single-flight MsgsAck flush task."""
        if getattr(self, "_closing", False) or not self.pending_acks:
            return
        if immediate or len(self.pending_acks) >= self.ACKS_THRESHOLD:
            self._get_ack_flush_event().set()
        existing = getattr(self, "_ack_task", None)
        if existing is not None and not existing.done():
            return
        loop = getattr(self, "loop", None) or asyncio.get_running_loop()
        task = loop.create_task(self._flush_pending_acks())
        self._ack_task = task

    def _decrypt_packet(self, packet: bytes) -> asyncio.Future[Any]:
        """Submit ``unpack_fast`` onto ``crypto_executor`` for parallel decrypt."""
        loop = getattr(self, "loop", None) or asyncio.get_running_loop()
        return loop.run_in_executor(
            pyrogram.crypto_executor,
            fast_transport.unpack_fast,
            packet,
            self.session_id,
            self.auth_key,
            self.auth_key_id,
        )

    def _validate_incoming_msg_id(
        self,
        msg: Any,
        stored_set: set[int],
        *,
        is_content_related: bool,
    ) -> bool:
        """Validate replay/timestamp guards for one message.

        Returns ``True`` when the message should be stored and dispatched, or
        ``False`` when it is a stale replayed content-related message that
        should only be acknowledged and ignored.
        """
        if len(self.stored_msg_ids) > Session.STORED_MSG_IDS_MAX_SIZE:
            evict = Session.STORED_MSG_IDS_MAX_SIZE // 2
            evicted_slice = self.stored_msg_ids[:evict]
            if evicted_slice:
                self._min_evicted_msg_id = max(
                    int(self._min_evicted_msg_id),
                    int(evicted_slice[-1]),
                )
                for old_id in evicted_slice:
                    stored_set.discard(old_id)
            del self.stored_msg_ids[:evict]

        min_evicted = int(self._min_evicted_msg_id)
        if self.stored_msg_ids or min_evicted:
            if min_evicted and msg.msg_id <= min_evicted:
                raise SecurityCheckMismatch(
                    "The msg_id is lower than the evicted replay watermark"
                )
            if msg.msg_id in stored_set:
                raise SecurityCheckMismatch(
                    "The msg_id is equal to any of the stored values"
                )

        time_diff = (msg.msg_id - MsgId()) / 2**32
        if is_content_related and time_diff < -300:
            # Telegram replays unacknowledged content-related messages when a
            # connection is re-established on the same session.  If the prior
            # connection stayed idle past the 300s window, acknowledge and
            # ignore them instead of closing the fresh connection forever.
            _session_log.debug(
                "Ignoring stale replayed message %s (age=%.1fs)",
                msg.msg_id,
                -time_diff,
            )
            return False

        if self.stored_msg_ids or min_evicted:
            if time_diff > 30:
                raise SecurityCheckMismatch(
                    "The msg_id belongs to over 30 seconds in the future. "
                    "Most likely the client time has to be synchronized."
                )
            if time_diff < -300:
                raise SecurityCheckMismatch(
                    "The msg_id belongs to over 300 seconds in the past. "
                    "Most likely the client time has to be synchronized."
                )
        return True

    async def _dispatch_packet(self, data: Any) -> None:
        """Run O(1) replay checks and dispatch one unpacked packet in arrival order."""
        messages = data.body.messages if isinstance(data.body, MsgContainer) else [data]

        stored_set = getattr(self, "_stored_msg_ids_set", None)
        if stored_set is None:
            stored_set = set(self.stored_msg_ids)
            self._stored_msg_ids_set = stored_set

        has_stale_replayed = False

        for msg in messages:
            is_content_related = msg.seq_no % 2 != 0
            if is_content_related:
                if msg.msg_id in self.pending_acks:
                    continue
                self.pending_acks.add(msg.msg_id)

            try:
                should_process = self._validate_incoming_msg_id(
                    msg, stored_set, is_content_related=is_content_related
                )
            except SecurityCheckMismatch as exc:
                _session_log.info("Discarding packet: %s", exc)
                connection = getattr(self, "connection", None)
                if connection is not None:
                    await connection.close()
                return
            if not should_process:
                has_stale_replayed = True
                continue
            bisect.insort(self.stored_msg_ids, msg.msg_id)
            stored_set.add(msg.msg_id)

            if isinstance(
                msg.body,
                (raw.types.MsgDetailedInfo, raw.types.MsgNewDetailedInfo),
            ):
                self.pending_acks.add(msg.body.answer_msg_id)
                continue

            if isinstance(msg.body, raw.types.NewSessionCreated):
                continue

            msg_id = None
            if isinstance(msg.body, raw.types.BadServerSalt):
                self.salt = msg.body.new_server_salt
                msg_id = msg.body.bad_msg_id
            elif isinstance(msg.body, raw.types.BadMsgNotification):
                msg_id = msg.body.bad_msg_id
            elif isinstance(msg.body, (FutureSalts, raw.types.RpcResult)):
                msg_id = msg.body.req_msg_id
            elif isinstance(msg.body, raw.types.Pong):
                msg_id = msg.body.msg_id
            else:
                self._spawn_update_task(msg.body)

            if msg_id in self.results:
                self.results[msg_id].value = getattr(msg.body, "result", msg.body)
                self.results[msg_id].event.set()

        if self.pending_acks:
            self._schedule_ack_flush(immediate=has_stale_replayed)

    async def handle_packet(self, packet: bytes) -> None:
        """Unpack incoming MTProto packets with minimal copies and O(1) replay checks."""
        data = await self._decrypt_packet(packet)
        await self._dispatch_packet(data)

    @staticmethod
    def _consume_future_exception(fut: asyncio.Future[Any]) -> None:
        """Attach a done callback to avoid unretrieved-exception warnings on discard."""
        if fut.done():
            if not fut.cancelled():
                fut.exception()
            return
        fut.add_done_callback(lambda f: f.exception() if not f.cancelled() else None)

    async def _packet_dispatch_worker(
        self, dispatch_queue: asyncio.Queue[Optional[asyncio.Future[Any]]]
    ) -> None:
        """Await parallel decrypt futures and dispatch strictly in arrival order."""
        while True:
            fut = await dispatch_queue.get()
            if fut is None:
                break
            if getattr(self, "_closing", False):
                self._consume_future_exception(fut)
                continue
            try:
                data = await fut
            except SecurityCheckMismatch as exc:
                _session_log.info("Discarding packet: %s", exc)
                connection = getattr(self, "connection", None)
                if connection is not None:
                    try:
                        await connection.close()
                    except Exception:
                        pass
                break
            except asyncio.CancelledError:
                self._consume_future_exception(fut)
                raise
            except Exception as exc:
                _session_log.warning("Failed to unpack packet: %s", exc)
                continue
            if getattr(self, "_closing", False):
                break
            await self._dispatch_packet(data)

    async def _handle_transport_404(self, connection: Any) -> Unauthorized:
        """Invalidate auth key, wake pending waiters, and close connection on -404."""
        fast_transport.delete_cached_dc_auth_key(
            self.client,
            self.dc_id,
            self.test_mode,
            is_cdn=self.is_cdn,
        )
        auth_exc = Unauthorized(
            "Auth key not found in the system. You must delete your "
            "session file and log in again with your phone number or "
            "bot token."
        )
        self.mark_closing()
        self._wake_pending_results(error=auth_exc)
        try:
            await connection.close()
        except Exception:
            pass
        return auth_exc

    async def recv_worker(self) -> None:
        _session_log.info("NetworkTask started")
        loop = getattr(self, "loop", None) or asyncio.get_running_loop()
        dispatch_queue: asyncio.Queue[Optional[asyncio.Future[Any]]] = asyncio.Queue(
            maxsize=64
        )
        dispatch_task = loop.create_task(self._packet_dispatch_worker(dispatch_queue))
        self._dispatch_task = dispatch_task

        async def _finish_dispatch(*, drain: bool) -> None:
            if drain:
                await dispatch_queue.put(None)
                if not dispatch_task.done():
                    await asyncio.gather(dispatch_task, return_exceptions=True)
            else:
                while not dispatch_queue.empty():
                    pending_fut = dispatch_queue.get_nowait()
                    if pending_fut is not None:
                        self._consume_future_exception(pending_fut)
                if not dispatch_task.done():
                    dispatch_task.cancel()
                await asyncio.gather(dispatch_task, return_exceptions=True)
            if getattr(self, "_dispatch_task", None) is dispatch_task:
                self._dispatch_task = None

        try:
            while not getattr(self, "_closing", False):
                connection = getattr(self, "connection", None)
                if connection is None:
                    break
                try:
                    packet = await connection.recv()
                except Exception as exc:  # pylint: disable=broad-except
                    if not getattr(self, "_closing", False):
                        _session_log.warning("NetworkTask recv failed: %s", exc)
                        self.is_started.clear()
                        self._wake_pending_results(
                            error=ConnectionError(f"Connection lost: {exc}")
                        )
                        self._schedule_restart()
                    break

                if packet is None or len(packet) == 4:
                    if packet:
                        error_code = -Int.read(BytesIO(packet))

                        if error_code == 404:
                            await _finish_dispatch(drain=False)
                            raise await self._handle_transport_404(connection)

                        _session_log.warning(
                            "Server sent transport error: %s (%s)",
                            error_code,
                            Session.TRANSPORT_ERRORS.get(error_code, "unknown error"),
                        )

                        if error_code == 429 and not getattr(self, "_closing", False):
                            self._record_transport_flood()

                    # Mark the transport unavailable *before* waking waiters so
                    # they see ConnectionError instead of a per-request timeout.
                    self.is_started.clear()
                    await _finish_dispatch(drain=not getattr(self, "_closing", False))
                    self._wake_pending_results(error=ConnectionError("Connection lost"))

                    if not getattr(self, "_closing", False):
                        self._schedule_restart()

                    break

                if getattr(self, "_closing", False):
                    break

                await dispatch_queue.put(self._decrypt_packet(packet))
        finally:
            await _finish_dispatch(drain=False)

        _session_log.info("NetworkTask stopped")


class _SessionSlot:
    """Tracks health and active RPC count for one pooled media ``Session``."""

    def __init__(self, session: Any, *, is_primary: bool = False) -> None:
        self.session = session
        self.is_primary = is_primary
        self.in_flight = 0
        self.dead = False
        self.cancelled_bytes = 0
        self.retiring = False
        self.consecutive_timeouts = 0


class _DCSessionPool:  # pylint: disable=too-many-instance-attributes
    """Bounded pool of media ``Session`` sockets sharing one DC ``auth_key``."""

    def __init__(
        self, client: Any, dc_id: int, max_size: int, *, is_cdn: bool = False
    ) -> None:
        try:
            self._client_ref: Optional[weakref.ReferenceType[Any]] = weakref.ref(client)
            self._client_strong: Any = None
        except TypeError:
            self._client_ref = None
            self._client_strong = client
        self._dc_id = dc_id
        self._max_size = max(1, int(max_size))
        self._is_cdn = bool(is_cdn)
        self._lock = asyncio.Lock()
        self._slots: list[_SessionSlot] = []
        self._cursor = 0
        self._auth_key: Optional[bytes] = None
        self._test_mode: bool = False
        self._closing = False
        self._flood_until = 0.0
        self._flood_episodes = 0
        self._spawning = 0
        self._auth_generation = 0
        self._base_auth_task: Optional[asyncio.Task[Any]] = None
        self._closing_tasks: set[asyncio.Task[Any]] = set()

    @property
    def _client(self) -> Any:
        """Return the owning client without holding a strong reference cycle."""
        if self._client_ref is not None:
            return self._client_ref()
        return self._client_strong

    def record_transport_flood(self, delay: float) -> None:
        """Pause extra-session spawning and notify AIMD after transport ``-429``."""
        wait_s = max(0.0, float(delay or 0.0))
        self._flood_until = max(self._flood_until, time.monotonic() + wait_s)
        self._flood_episodes += 1
        client = self._client
        ctrl = None
        if client is not None:
            with _pool_registry_lock:
                ctrl = _client_aimd.get(client)
        if ctrl is not None:
            ctrl.on_flood_wait(wait_s)

    def mark_closing(self) -> None:
        """Synchronously stop reconnects across all currently tracked slots."""
        self._closing = True
        for slot in list(self._slots):
            _mark_session_closing(slot.session)

    def _build_resilient_session(
        self,
        auth_key: bytes,
        test_mode: bool,
        *,
        initial_salt: int = 0,
        skip_initial_ping: bool = False,
    ) -> ResilientSession:
        """Create a media/CDN ``ResilientSession`` bound to this pool."""
        return ResilientSession(
            self._client,
            self._dc_id,
            auth_key,
            test_mode,
            is_media=True,
            is_cdn=self._is_cdn,
            start_timeout=POOL_SESSION_START_TIMEOUT,
            max_start_retries=POOL_SESSION_MAX_START_RETRIES,
            on_transport_flood=self.record_transport_flood,
            initial_salt=initial_salt,
            skip_initial_ping=skip_initial_ping,
        )

    async def _import_dc_authorization(self, session: Any) -> None:
        """Export auth from home DC and import into a newly created cross-DC session."""
        try:
            for _ in range(3):
                exported = await self._client.invoke(
                    raw.functions.auth.ExportAuthorization(dc_id=self._dc_id)
                )
                try:
                    await session.invoke(
                        raw.functions.auth.ImportAuthorization(
                            id=exported.id,
                            bytes=exported.bytes,
                        )
                    )
                except AuthBytesInvalid:
                    continue
                else:
                    return
        except BaseException:
            await self._safe_stop(session)
            raise
        await self._safe_stop(session)
        raise AuthBytesInvalid

    async def _create_dc_auth_key(self, test_mode: bool) -> bytes:
        """Create a DC/CDN ``auth_key`` via ``FastConnection`` when stock is set."""
        auth = Auth(self._client, self._dc_id, test_mode)
        conn_factory = getattr(self._client, "connection_factory", None)
        if conn_factory is _STOCK_CONNECTION:
            is_cdn = self._is_cdn

            def _fast_auth_conn(**kw: Any) -> fast_transport.FastConnection:
                return fast_transport.FastConnection(
                    dc_id=int(kw["dc_id"]),
                    test_mode=bool(kw["test_mode"]),
                    ipv6=bool(kw.get("ipv6", False)),
                    proxy=cast(Any, kw.get("proxy")),
                    media=bool(kw.get("media", False)),
                    protocol_factory=fast_transport.wrap_protocol_factory(
                        kw.get("protocol_factory")
                    ),
                    is_cdn=is_cdn,
                )

            auth.connection_factory = cast(Any, _fast_auth_conn)
        return bytes(await auth.create())

    async def _ensure_direct_resilient_auth(self) -> Any:
        """Start one ``ResilientSession`` directly with cross-DC key caching."""
        storage = self._client.storage
        test_mode = bool(await storage.test_mode())
        self._test_mode = test_mode

        if self._is_cdn:
            auth_key = fast_transport.get_cached_dc_auth_key(
                self._client, self._dc_id, test_mode, is_cdn=True
            )
            if not auth_key:
                auth_key = await self._create_dc_auth_key(test_mode)
                fast_transport.put_cached_dc_auth_key(
                    self._client, self._dc_id, test_mode, auth_key, is_cdn=True
                )
            self._auth_key = auth_key
            session = self._build_resilient_session(auth_key, test_mode)
            await session.start()
            _tune_session_socket(session)
            return session

        media_lock = getattr(self._client, "media_sessions_lock", None)
        async with media_lock if media_lock is not None else asyncio.Lock():
            media_sessions = getattr(self._client, "media_sessions", None)
            existing = (
                media_sessions.get(self._dc_id)
                if isinstance(media_sessions, dict)
                else None
            )
            retiring_sessions = {s.session for s in self._slots if s.retiring or s.dead}
            if (
                existing is not None
                and isinstance(existing, ResilientSession)
                and not getattr(existing, "_closing", False)
                and existing not in retiring_sessions
            ):
                self._auth_key = getattr(existing, "auth_key", None)
                existing.set_transport_flood_callback(self.record_transport_flood)
                _tune_session_socket(existing)
                return existing

            home_dc = int(await storage.dc_id())
            created_fresh = False
            if self._dc_id == home_dc:
                auth_key = await storage.auth_key()
            else:
                auth_key = fast_transport.get_cached_dc_auth_key(
                    self._client, self._dc_id, test_mode, is_cdn=False
                )
                if not auth_key:
                    auth_key = await self._create_dc_auth_key(test_mode)
                    created_fresh = True

            self._auth_key = auth_key
            session = self._build_resilient_session(auth_key, test_mode)
            await session.start()
            if self._dc_id != home_dc and created_fresh:
                await self._import_dc_authorization(session)
                fast_transport.put_cached_dc_auth_key(
                    self._client, self._dc_id, test_mode, auth_key, is_cdn=False
                )

            if isinstance(media_sessions, dict):
                prev = media_sessions.get(self._dc_id)
                media_sessions[self._dc_id] = session
                if (
                    prev is not None
                    and prev is not session
                    and prev not in retiring_sessions
                ):
                    await self._safe_stop(prev)
            _tune_session_socket(session)
            return session

    async def _ensure_base_auth(self) -> Any:
        """Obtain the authorized primary DC session and cache its ``auth_key``."""
        if self._is_cdn or (
            get_session is _STOCK_GET_SESSION
            and isinstance(self._client, pyrogram.Client)
            and hasattr(self._client, "storage")
        ):
            return await self._ensure_direct_resilient_auth()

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
                logger.debug(f"Keeping stock DC{self._dc_id} media session: {exc}")
            else:
                media_sessions = getattr(self._client, "media_sessions", None)
                if isinstance(media_sessions, dict):
                    media_sessions[self._dc_id] = replacement
                await self._safe_stop(base_session)
                base_session = replacement
        _tune_session_socket(base_session)
        return base_session

    def _live_salt_locked(self) -> int:
        """Return a live server salt from any healthy slot on this DC."""
        for slot in self._slots:
            if slot.dead or getattr(slot.session, "_closing", False):
                continue
            salt_val = int(getattr(slot.session, "salt", 0) or 0)
            if salt_val:
                return salt_val
        return 0

    async def _start_extra_session_unlocked(
        self, auth_key: bytes, test_mode: bool, *, seed_salt: int = 0
    ) -> Optional[Any]:
        """Create and connect one additional media session outside ``self._lock``."""
        if not auth_key or self._closing:
            return None
        if Session is _STOCK_SESSION:
            extra: Any = self._build_resilient_session(
                auth_key,
                test_mode,
                initial_salt=seed_salt,
                skip_initial_ping=bool(seed_salt and not self._is_cdn),
            )
        else:
            extra = Session(
                self._client,
                self._dc_id,
                auth_key,
                test_mode,
                is_media=True,
                is_cdn=self._is_cdn,
            )
            if seed_salt:
                try:
                    extra.salt = int(seed_salt)
                except Exception:  # pylint: disable=broad-except
                    pass
        try:
            await extra.start()
        except BaseException:
            await self._safe_stop(extra)
            raise
        _tune_session_socket(extra)
        return extra

    async def _spawn_extra_session(self) -> Optional[_SessionSlot]:
        """Start an additional media ``Session`` reusing the cached ``auth_key``."""
        if not self._auth_key or self._closing:
            return None
        extra = await self._start_extra_session_unlocked(
            self._auth_key,
            self._test_mode,
            seed_salt=self._live_salt_locked(),
        )
        if extra is None:
            return None
        slot = _SessionSlot(extra, is_primary=False)
        self._slots.append(slot)
        return slot

    def _pick_slot_locked(self) -> Optional[_SessionSlot]:
        """Select the least-loaded healthy slot with round-robin tie breaking."""
        healthy = [slot for slot in self._slots if not slot.dead and not slot.retiring]
        if not healthy:
            return None
        # Choose the least-loaded socket, breaking ties round-robin.
        count = len(healthy)
        start = self._cursor % count
        rotated = healthy[start:] + healthy[:start]
        chosen = min(rotated, key=lambda item: item.in_flight)
        self._cursor = (self._cursor + 1) % count
        return chosen

    async def _ensure_primary_session_unlocked(self) -> Any:
        """Run single-flight primary DC auth without holding ``self._lock``."""
        async with self._lock:
            auth_task = self._base_auth_task
            if auth_task is None or auth_task.done():
                auth_task = asyncio.create_task(self._ensure_base_auth())
                ResilientSession._consume_future_exception(  # pylint: disable=protected-access
                    auth_task
                )
                self._base_auth_task = auth_task
        try:
            return await asyncio.shield(auth_task)
        finally:
            async with self._lock:
                if self._base_auth_task is auth_task and auth_task.done():
                    self._base_auth_task = None

    def _active_slot_count_locked(self) -> int:
        """Count non-dead, non-retiring slots against ``_max_size``."""
        return sum(1 for slot in self._slots if not slot.dead and not slot.retiring)

    def _can_spawn_extra_locked(self, best: _SessionSlot) -> bool:
        """Return True when the pool may grow a new extra socket concurrently."""
        if best.in_flight <= 0 or self._closing or self._auth_key is None:
            return False
        return (
            self._active_slot_count_locked() + self._spawning < self._max_size
            and time.monotonic() >= self._flood_until
        )

    async def acquire(self) -> _SessionSlot:
        """Select a healthy session, growing the pool without holding ``_lock``."""
        # pylint: disable=too-many-branches,too-many-statements
        spawn_attempted = False
        while True:
            need_primary = False
            spawn_args: Optional[tuple[bytes, bool, int, int]] = None
            closing_to_retire: list[_SessionSlot] = []

            async with self._lock:
                kept_slots: list[_SessionSlot] = []
                for slot in self._slots:
                    if slot.dead:
                        continue
                    if getattr(slot.session, "_closing", False):
                        closing_to_retire.append(slot)
                        continue
                    kept_slots.append(slot)
                self._slots = kept_slots
                best = self._pick_slot_locked()
                if best is None:
                    need_primary = True
                elif (
                    not spawn_attempted
                    and self._can_spawn_extra_locked(best)
                    and self._auth_key is not None
                ):
                    self._spawning += 1
                    spawn_args = (
                        self._auth_key,
                        self._test_mode,
                        self._live_salt_locked(),
                        self._auth_generation,
                    )
                else:
                    best.in_flight += 1
                    for stale_slot in closing_to_retire:
                        task = asyncio.create_task(self._retire_slot(stale_slot))
                        self._closing_tasks.add(task)
                        task.add_done_callback(self._closing_tasks.discard)
                    return best

            for stale_slot in closing_to_retire:
                await self._retire_slot(stale_slot)

            if need_primary:
                base_session = await self._ensure_primary_session_unlocked()
                if self._closing:
                    await self._safe_stop(base_session)
                    raise OSError(f"DC{self._dc_id} session pool is closing")
                retiring_spawn: Optional[tuple[bytes, bool, int, int]] = None
                backoff_wait = False
                async with self._lock:
                    existing = next(
                        (s for s in self._slots if s.session is base_session),
                        None,
                    )
                    if existing is None and not getattr(
                        base_session, "_closing", False
                    ):
                        existing = _SessionSlot(base_session, is_primary=True)
                        self._slots.append(existing)
                    if (
                        existing is not None
                        and not existing.dead
                        and not existing.retiring
                    ):
                        if existing.in_flight == 0 or (
                            (self._active_slot_count_locked() + self._spawning)
                            >= self._max_size
                        ):
                            existing.in_flight += 1
                            return existing
                    elif (
                        existing is not None
                        and existing.retiring
                        and not spawn_attempted
                        and self._auth_key is not None
                        and not self._closing
                    ):
                        self._spawning += 1
                        retiring_spawn = (
                            self._auth_key,
                            self._test_mode,
                            self._live_salt_locked(),
                            self._auth_generation,
                        )
                    else:
                        backoff_wait = True
                if retiring_spawn is not None:
                    spawn_args = retiring_spawn
                else:
                    if backoff_wait:
                        await asyncio.sleep(0.01)
                    continue

            assert spawn_args is not None
            spawn_attempted = True
            auth_key, test_mode, seed_salt, spawn_gen = spawn_args
            extra_session: Optional[Any] = None
            try:
                extra_session = await self._start_extra_session_unlocked(
                    auth_key, test_mode, seed_salt=seed_salt
                )
            except Exception as exc:  # pylint: disable=broad-except
                logger.debug(
                    f"Failed opening extra DC{self._dc_id} media session: {exc}"
                )
                extra_session = None
            finally:
                async with self._lock:
                    self._spawning = max(0, self._spawning - 1)

            if extra_session is not None:
                discard = False
                async with self._lock:
                    if (
                        self._closing
                        or spawn_gen != self._auth_generation
                        or self._active_slot_count_locked() >= self._max_size
                    ):
                        discard = True
                    else:
                        slot = _SessionSlot(extra_session, is_primary=False)
                        slot.in_flight += 1
                        self._slots.append(slot)
                        return slot
                if discard:
                    await self._safe_stop(extra_session)

    def note_success(self, slot: _SessionSlot) -> None:
        """Reset cancelled-response and timeout accounting after a healthy read."""
        if not slot.dead and not slot.retiring:
            slot.cancelled_bytes = 0
            slot.consecutive_timeouts = 0

    def should_invalidate_on_timeout(
        self, slot: _SessionSlot, chunk_bytes: int, *, fast: bool = False
    ) -> bool:
        """Avoid destroying a healthy multiplexed socket on one isolated chunk timeout."""
        is_started_ev = getattr(slot.session, "is_started", None)
        session_alive = bool(
            is_started_ev is not None
            and hasattr(is_started_ev, "is_set")
            and is_started_ev.is_set()
        )
        if slot.in_flight > 1 and slot.consecutive_timeouts == 0 and session_alive:
            slot.consecutive_timeouts += 1
            self.note_cancelled_response(slot, chunk_bytes, fast=fast)
            return False
        return True

    def note_cancelled_response(
        self, slot: _SessionSlot, chunk_bytes: int, *, fast: bool = False
    ) -> None:
        """Account a cancelled chunk still occupying this socket; retire if heavy.

        Mirrors Nekogram's cancelled-bytes reconnect heuristic: on slow links a
        buffered 256 KiB cancelled response can delay the next request for
        seconds, so recycle the session once the threshold is crossed.
        """
        if slot.dead or slot.retiring:
            return
        slot.cancelled_bytes += max(int(chunk_bytes or 0), 0)
        threshold = (
            CANCELLED_BYTES_THRESHOLD_FAST if fast else CANCELLED_BYTES_THRESHOLD_SLOW
        )
        if slot.cancelled_bytes >= threshold:
            slot.retiring = True
            if slot.is_primary and not self._is_cdn:
                media_sessions = getattr(self._client, "media_sessions", None)
                if (
                    isinstance(media_sessions, dict)
                    and media_sessions.get(self._dc_id) is slot.session
                ):
                    media_sessions.pop(self._dc_id, None)

    async def release(self, slot: _SessionSlot) -> None:
        """Release an in-flight RPC reference back to the slot."""
        slot.in_flight = max(0, slot.in_flight - 1)
        retire = slot.retiring and slot.in_flight == 0 and not slot.dead
        if retire:
            await self._retire_slot(slot)

    async def invalidate(self, slot: _SessionSlot) -> None:
        """Mark a failed session dead, suppress restarts, and recycle it."""
        slot.in_flight = max(0, slot.in_flight - 1)
        await self._retire_slot(slot)

    async def invalidate_auth(self, failed_slot: Optional[_SessionSlot] = None) -> None:
        """Evict the pool's auth key and retire all slots + cached primary session."""
        test_mode = (
            bool(getattr(failed_slot.session, "test_mode", self._test_mode))
            if failed_slot is not None
            else self._test_mode
        )
        client = self._client
        if client is not None:
            fast_transport.delete_cached_dc_auth_key(
                client,
                self._dc_id,
                test_mode,
                is_cdn=self._is_cdn,
            )
        async with self._lock:
            if failed_slot is not None:
                failed_slot.in_flight = max(0, failed_slot.in_flight - 1)
            self._auth_generation += 1
            self._auth_key = None
            slots = list(self._slots)
            self._slots.clear()
            if failed_slot is not None and failed_slot not in slots:
                slots.append(failed_slot)
            for slot in slots:
                slot.dead = True
                _mark_session_closing(slot.session)
            if not self._is_cdn:
                media_sessions = getattr(self._client, "media_sessions", None)
                if isinstance(media_sessions, dict):
                    prev = media_sessions.pop(self._dc_id, None)
                    if prev is not None and all(s.session is not prev for s in slots):
                        _mark_session_closing(prev)
                        slots.append(_SessionSlot(prev, is_primary=True))
        for slot in slots:
            stop_fn = getattr(slot.session, "stop", None)
            if callable(stop_fn):
                try:
                    task = asyncio.create_task(self._safe_stop(slot.session))
                    self._closing_tasks.add(task)
                    task.add_done_callback(self._closing_tasks.discard)
                except RuntimeError:
                    pass

    async def _retire_slot(self, slot: _SessionSlot) -> None:
        """Mark a slot dead, remove it from the pool, and stop its session."""
        _mark_session_closing(slot.session)
        async with self._lock:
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
            auth_task = self._base_auth_task
            self._base_auth_task = None
        if auth_task is not None and not auth_task.done():
            auth_task.cancel()
            await asyncio.gather(auth_task, return_exceptions=True)
        for slot in slots:
            if not slot.is_primary or self._is_cdn:
                await self._safe_stop(slot.session)
        if pending_stops:
            await asyncio.gather(*pending_stops, return_exceptions=True)


_STOCK_SESSION = Session
_STOCK_GET_SESSION = get_session


def _get_pool_and_semaphore(
    client: Any, dc_id: int, max_transmissions: int, *, is_cdn: bool = False
) -> tuple[_DCSessionPool, asyncio.Semaphore]:
    """Return the per-``(client, dc_id)`` session pool and client RPC semaphore."""
    loop = asyncio.get_running_loop()
    pool_size = effective_dc_pool_size(max_transmissions)
    sem_limit = max(int(max_transmissions or DEFAULT_DC_POOL_SIZE), pool_size)
    registry = _client_cdn_pools if is_cdn else _client_pools
    with _pool_registry_lock:
        prev_loop = _client_loops.get(client)
        if prev_loop is not loop:
            stale_pools: list[_DCSessionPool] = []
            prev_media = _client_pools.get(client)
            if prev_media:
                stale_pools.extend(prev_media.values())
            prev_cdn = _client_cdn_pools.get(client)
            if prev_cdn:
                stale_pools.extend(prev_cdn.values())
            for stale_pool in stale_pools:
                stale_pool.mark_closing()
            _client_pools[client] = {}
            _client_cdn_pools[client] = {}
            _client_sems[client] = (sem_limit, asyncio.Semaphore(sem_limit))
            _client_loops[client] = loop
        pools = registry.setdefault(client, {})
        pool = pools.get(dc_id)
        if pool is None:
            pool = _DCSessionPool(client, dc_id, pool_size, is_cdn=is_cdn)
            pools[dc_id] = pool
        sem_entry = _client_sems.get(client)
        if sem_entry is None or sem_entry[0] != sem_limit:
            sem_entry = (sem_limit, asyncio.Semaphore(sem_limit))
            _client_sems[client] = sem_entry
        return pool, sem_entry[1]


def mark_client_pools_closing(client: Any) -> None:
    """Synchronously suppress auto-restart on all pooled sessions for ``client``."""
    if client is None:
        return
    pools: list[_DCSessionPool] = []
    with _pool_registry_lock:
        media_map = _client_pools.get(client)
        if media_map:
            pools.extend(media_map.values())
        cdn_map = _client_cdn_pools.get(client)
        if cdn_map:
            pools.extend(cdn_map.values())
    for pool in pools:
        pool.mark_closing()


async def close_client_pools(client: Any) -> None:
    """Close and evict all pooled media/CDN sessions and registries for ``client``."""
    if client is None:
        return
    pools: list[_DCSessionPool] = []
    budget: Optional[DownloadByteBudget] = None
    with _pool_registry_lock:
        media_map = _client_pools.pop(client, None)
        if media_map:
            pools.extend(media_map.values())
        cdn_map = _client_cdn_pools.pop(client, None)
        if cdn_map:
            pools.extend(cdn_map.values())
        _client_active_files.pop(client, None)
        _client_sems.pop(client, None)
        _client_loops.pop(client, None)
        _client_aimd.pop(client, None)
        budget = _client_budgets.pop(client, None)
        _client_speed.pop(client, None)
    if budget is not None:
        budget.wake_waiters_untracked()
    for pool in pools:
        try:
            await pool.close()
        except Exception:
            pass


def mark_all_pools_closing() -> None:
    """Synchronously suppress auto-restart on all tracked pooled sessions."""
    with _pool_registry_lock:
        pools: list[_DCSessionPool] = []
        for client_map in list(_client_pools.values()):
            pools.extend(client_map.values())
        for client_map in list(_client_cdn_pools.values()):
            pools.extend(client_map.values())
    for pool in pools:
        pool.mark_closing()


async def close_all_pools() -> None:
    """Close all extra pooled media and CDN sessions across all active clients."""
    with _pool_registry_lock:
        pools: list[_DCSessionPool] = []
        for client_map in list(_client_pools.values()):
            pools.extend(client_map.values())
        for client_map in list(_client_cdn_pools.values()):
            pools.extend(client_map.values())
        budgets = list(_client_budgets.values())
        _client_pools.clear()
        _client_cdn_pools.clear()
        _client_active_files.clear()
        _client_sems.clear()
        _client_loops.clear()
        _client_aimd.clear()
        _client_budgets.clear()
        _client_speed.clear()
    for budget in budgets:
        budget.wake_waiters_untracked()
    for pool in pools:
        try:
            await pool.close()
        except Exception:
            pass
    fast_transport.clear_dc_auth_key_cache()


def _adjust_active_files(client: Any, delta: int) -> int:
    """Track active concurrent file streams per client for auto pipeline scaling."""
    with _pool_registry_lock:
        current = int(_client_active_files.get(client, 0) or 0) + int(delta)
        if current <= 0:
            _client_active_files.pop(client, None)
            return 0
        _client_active_files[client] = current
        return current


def _resolve_window_depth(
    client: Any,
    aimd: AdaptivePipelineController,
    remaining_now: int,
    max_trans: int,
    *,
    explicit_depth: bool,
) -> int:
    """Scale file pipeline depth using BDP-adaptive multiplexing when AIMD is healthy."""
    base_target = aimd.effective_depth(remaining_now, max_trans)
    if explicit_depth:
        return base_target
    snap = aimd.snapshot()
    if snap["current_depth"] < snap["base_depth"]:
        return base_target
    pool_cap = effective_dc_pool_size(max_trans)
    with _pool_registry_lock:
        active_files = max(1, int(_client_active_files.get(client, 1) or 1))
        estimator = _client_speed.get(client)
    # Keep 2-3 RPCs in flight per socket to hide WAN/proxy RTT idle gaps
    # without opening extra TCP connections; AIMD still halves immediately on
    # any FloodWait or consecutive timeout.
    per_socket = (
        3
        if (
            estimator is not None
            and estimator.is_fast()
            and snap["consecutive_timeouts"] == 0
        )
        else 2
    )
    total_budget = pool_cap * per_socket
    scaled = (
        total_budget
        if active_files == 1
        else max(snap["base_depth"], total_budget // active_files)
    )
    bounded = min(scaled, max(int(max_trans), 2), MAX_PIPELINE_DEPTH)
    return max(1, min(bounded, max(1, int(remaining_now))))


def _index_cdn_hashes(cdn_state: dict[str, Any], hashes: Any) -> int:
    """Cache ``FileHash(offset, limit, hash)`` entries keyed by byte offset."""
    hash_map: dict[int, tuple[int, bytes]] = cdn_state.setdefault("hashes", {})
    added = 0
    for item in hashes or ():
        off = getattr(item, "offset", None)
        lim = getattr(item, "limit", None)
        digest = getattr(item, "hash", None)
        if (
            isinstance(off, int)
            and isinstance(lim, int)
            and lim > 0
            and isinstance(digest, (bytes, bytearray))
        ):
            entry = (lim, bytes(digest))
            if hash_map.get(off) != entry:
                hash_map[off] = entry
                added += 1
    return added


def _collect_covering_cdn_hashes(
    hash_map: dict[int, tuple[int, bytes]], offset_bytes: int, end_offset: int
) -> tuple[list[tuple[int, int, bytes]], int]:
    """Collect contiguous ``FileHash`` tuples covering ``[offset_bytes, end_offset)``."""
    relevant: list[tuple[int, int, bytes]] = []
    cursor = offset_bytes
    while cursor < end_offset:
        entry = hash_map.get(cursor)
        if entry is None:
            break
        h_lim, h_digest = entry
        if h_lim <= 0:
            break
        relevant.append((cursor, h_lim, h_digest))
        cursor += h_lim
    return relevant, cursor


def _decrypt_and_verify_cdn_chunk(
    raw_bytes: bytes,
    offset_bytes: int,
    encryption_key: bytes,
    encryption_iv: bytes,
    chunk_hashes: list[tuple[int, int, bytes]],
) -> bytes:
    """Decrypt a CDN chunk via AES-256-CTR and verify complete SHA-256 coverage."""
    iv = bytearray(encryption_iv[:-4] + (offset_bytes // 16).to_bytes(4, "big"))
    decrypted = pyrogram_aes.ctr256_decrypt(raw_bytes, encryption_key, iv)
    mv = memoryview(decrypted)
    covered = 0
    for h_offset, h_limit, expected_hash in chunk_hashes:
        rel_start = h_offset - offset_bytes
        if h_limit <= 0 or rel_start != covered:
            continue
        rel_end = rel_start + h_limit
        CDNFileHashMismatch.check(
            rel_end <= len(mv),
            "cdn hash range exceeds downloaded chunk",
        )
        slice_view = mv[rel_start:rel_end]
        CDNFileHashMismatch.check(
            expected_hash == sha256(slice_view).digest(),
            "h.hash == sha256(cdn_chunk).digest()",
        )
        covered = rel_end
        if covered >= len(mv):
            break
    CDNFileHashMismatch.check(
        covered >= len(mv),
        "cdn hashes do not cover full chunk",
    )
    return cast(bytes, decrypted)


async def _reupload_cdn_file_coalesced(
    origin_pool: _DCSessionPool,
    cdn_state: dict[str, Any],
    file_token: bytes,
    request_token: bytes,
    chunk_timeout: float,
) -> None:
    """Coalesce concurrent ``ReuploadCdnFile`` RPCs for the same request token."""
    reupload_lock = cdn_state.setdefault("reupload_lock", asyncio.Lock())
    reuploaded_at: dict[bytes, float] = cdn_state.setdefault("reuploaded_at", {})
    req_token = bytes(request_token)
    async with reupload_lock:
        last_reup = reuploaded_at.get(req_token, 0.0)
        if time.monotonic() - last_reup < CDN_REUPLOAD_COALESCE_SECONDS:
            return
        origin_slot = await origin_pool.acquire()
        slot_released = False
        try:
            try:
                reupload_hashes = await origin_slot.session.send(
                    raw.functions.upload.ReuploadCdnFile(
                        file_token=file_token,
                        request_token=request_token,
                    ),
                    timeout=chunk_timeout,
                )
            except (AuthKeyUnregistered, Unauthorized):
                await origin_pool.invalidate_auth(origin_slot)
                slot_released = True
                raise
            except Exception:
                await origin_pool.invalidate(origin_slot)
                slot_released = True
                raise
        finally:
            if not slot_released:
                await origin_pool.release(origin_slot)
        _index_cdn_hashes(cdn_state, reupload_hashes)
        reuploaded_at[req_token] = time.monotonic()


async def _fetch_cdn_chunk(  # pylint: disable=too-many-arguments,too-many-locals,too-many-branches,too-many-statements
    client: Any,
    origin_dc: int,
    cdn_state: dict[str, Any],
    offset_bytes: int,
    max_transmissions: int,
    chunk_timeout: float,
    estimator: Optional[TransferSpeedEstimator] = None,
) -> bytes:
    """Download, decrypt, and verify one chunk using a pooled CDN session."""
    redirect = cdn_state["redirect"]
    cdn_dc_id = int(redirect.dc_id)
    cdn_pool, sem = _get_pool_and_semaphore(
        client, cdn_dc_id, max_transmissions, is_cdn=True
    )
    origin_pool, _ = _get_pool_and_semaphore(
        client, origin_dc, max_transmissions, is_cdn=False
    )

    for _ in range(3):
        slot: Optional[_SessionSlot] = None
        started = time.monotonic()
        try:
            # Acquire CDN slot BEFORE the client-wide RPC semaphore so a cold
            # CDN handshake cannot starve active downloads on other DCs.
            slot = await cdn_pool.acquire()
            async with sem:
                try:
                    res = await slot.session.send(
                        raw.functions.upload.GetCdnFile(
                            file_token=redirect.file_token,
                            offset=offset_bytes,
                            limit=CHUNK_SIZE,
                        ),
                        timeout=chunk_timeout,
                    )
                except (AuthKeyUnregistered, Unauthorized):
                    await cdn_pool.invalidate_auth(slot)
                    slot = None
                    raise
                except _RETRIABLE_ERRORS as exc:
                    is_timeout = isinstance(exc, (TimeoutError, asyncio.TimeoutError))
                    if slot is not None:
                        if is_timeout and not cdn_pool.should_invalidate_on_timeout(
                            slot,
                            CHUNK_SIZE,
                            fast=bool(estimator is not None and estimator.is_fast()),
                        ):
                            pass
                        else:
                            await cdn_pool.invalidate(slot)
                            slot = None
                    raise
                if isinstance(res, raw.types.BadMsgNotification):
                    await cdn_pool.invalidate(slot)
                    slot = None
                    raise OSError(f"CDN BadMsgNotification({res.error_code})")
                cdn_pool.note_success(slot)
        finally:
            if slot is not None:
                await cdn_pool.release(slot)

        if isinstance(res, raw.types.upload.CdnFileReuploadNeeded):
            await _reupload_cdn_file_coalesced(
                origin_pool,
                cdn_state,
                redirect.file_token,
                res.request_token,
                chunk_timeout,
            )
            continue

        raw_bytes = bytes(getattr(res, "bytes", b"") or b"")
        if not raw_bytes:
            return b""

        # Ensure SHA-256 hashes cover the entire [offset_bytes, end_offset) range
        # using per-file single-flight locking so concurrent pipelined chunks do
        # not storm the origin DC with duplicate GetCdnFileHashes RPCs.
        end_offset = offset_bytes + len(raw_bytes)
        hash_map: dict[int, tuple[int, bytes]] = cdn_state.setdefault("hashes", {})
        relevant_hashes, covered_until = _collect_covering_cdn_hashes(
            hash_map, offset_bytes, end_offset
        )
        if covered_until < end_offset:
            hash_lock = cdn_state.setdefault("hash_lock", asyncio.Lock())
            async with hash_lock:
                for _ in range(8):
                    relevant_hashes, covered_until = _collect_covering_cdn_hashes(
                        hash_map, offset_bytes, end_offset
                    )
                    if covered_until >= end_offset:
                        break
                    origin_slot = await origin_pool.acquire()
                    slot_released = False
                    try:
                        try:
                            fetched_hashes = await origin_slot.session.send(
                                raw.functions.upload.GetCdnFileHashes(
                                    file_token=redirect.file_token,
                                    offset=covered_until,
                                ),
                                timeout=chunk_timeout,
                            )
                        except (AuthKeyUnregistered, Unauthorized):
                            await origin_pool.invalidate_auth(origin_slot)
                            slot_released = True
                            raise
                        except Exception:
                            await origin_pool.invalidate(origin_slot)
                            slot_released = True
                            raise
                    finally:
                        if not slot_released:
                            await origin_pool.release(origin_slot)
                    if _index_cdn_hashes(cdn_state, fetched_hashes) == 0:
                        break
                relevant_hashes, covered_until = _collect_covering_cdn_hashes(
                    hash_map, offset_bytes, end_offset
                )
        CDNFileHashMismatch.check(
            covered_until >= end_offset,
            "incomplete CDN file hashes",
        )
        loop = asyncio.get_running_loop()
        decrypted = await loop.run_in_executor(
            pyrogram.crypto_executor,
            _decrypt_and_verify_cdn_chunk,
            raw_bytes,
            offset_bytes,
            redirect.encryption_key,
            redirect.encryption_iv,
            relevant_hashes,
        )
        if estimator is not None:
            duration_ms = max((time.monotonic() - started) * 1000.0, 1.0)
            estimator.on_chunk_completed(len(decrypted), duration_ms)
        return decrypted

    raise CdnRedirectError("CDN reupload retries exhausted")


async def _fetch_chunk_with_failover(  # pylint: disable=too-many-arguments,too-many-locals,too-many-statements,too-many-branches
    client: Any,
    location: Any,
    dc_state: dict[str, int],
    offset_bytes: int,
    max_transmissions: int,
    chunk_timeout: float,
    max_retries: int,
    aimd: Optional[AdaptivePipelineController] = None,
    *,
    request_bytes: Optional[int] = None,
    small_download: bool = False,
    pacer: Optional[DownloadRequestPacer] = None,
    estimator: Optional[TransferSpeedEstimator] = None,
    cdn_state: Optional[dict[str, Any]] = None,
) -> bytes:
    """Fetch one chunk using pooled sessions with budget, pacing, CDN, and failover."""
    last_error: Optional[BaseException] = None
    chunk_bytes = max(int(request_bytes), 1) if request_bytes else CHUNK_SIZE
    can_pool_cdn = bool(
        hasattr(client, "storage") and hasattr(client, "connection_factory")
    )
    retries_used = 0
    hops = 0
    max_hops = 4
    while retries_used <= max_retries:
        current_dc = dc_state["dc_id"]
        budget = get_download_byte_budget(client)
        reserved = await budget.acquire(
            dc_id=current_dc, size_bytes=chunk_bytes, small=small_download
        )
        slot: Optional[_SessionSlot] = None
        pool: Optional[_DCSessionPool] = None
        try:
            if pacer is not None:
                await pacer.pace()
            if (
                cdn_state is not None
                and cdn_state.get("redirect") is not None
                and can_pool_cdn
            ):
                try:
                    payload = await _fetch_cdn_chunk(
                        client,
                        current_dc,
                        cdn_state,
                        offset_bytes,
                        max_transmissions,
                        chunk_timeout,
                        estimator=estimator,
                    )
                    if aimd is not None:
                        aimd.on_chunk_success()
                    return payload
                except asyncio.CancelledError:
                    raise
                except _FLOOD_ERRORS as flood_err:
                    if aimd is not None:
                        aimd.on_flood_wait(float(getattr(flood_err, "value", 0) or 0))
                    raise
                except FileReferenceExpired:
                    raise
                except CdnRedirectError:
                    raise
                except (AuthKeyUnregistered, Unauthorized) as auth_err:
                    # CDN auth was evicted by _fetch_cdn_chunk; retry so the pool
                    # can mint a fresh CDN key instead of permanently falling back.
                    last_error = auth_err
                    if retries_used < max_retries:
                        if reserved:
                            budget.release(
                                dc_id=current_dc,
                                size_bytes=chunk_bytes,
                                small=small_download,
                            )
                            reserved = False
                        delay = RETRY_BACKOFF_SECONDS[
                            min(retries_used, len(RETRY_BACKOFF_SECONDS) - 1)
                        ]
                        retries_used += 1
                        await asyncio.sleep(delay)
                        continue
                    raise CdnRedirectError(
                        f"CDN auth failed after retries ({type(auth_err).__name__})"
                    ) from auth_err
                except _RETRIABLE_ERRORS as exc:
                    if aimd is not None:
                        aimd.on_timeout()
                    last_error = exc
                    if retries_used < max_retries:
                        if reserved:
                            budget.release(
                                dc_id=current_dc,
                                size_bytes=chunk_bytes,
                                small=small_download,
                            )
                            reserved = False
                        delay = RETRY_BACKOFF_SECONDS[
                            min(retries_used, len(RETRY_BACKOFF_SECONDS) - 1)
                        ]
                        retries_used += 1
                        await asyncio.sleep(delay)
                        continue
                    raise CdnRedirectError(
                        f"CDN chunk fetch failed after retries "
                        f"({type(exc).__name__}): {exc}"
                    ) from exc
                except Exception as exc:  # pylint: disable=broad-except
                    logger.warning(
                        f"Pooled CDN download failed ({type(exc).__name__}: {exc}); "
                        "falling back to origin DC"
                    )
                    raise CdnRedirectError(
                        f"CDN fallback ({type(exc).__name__}): {exc}"
                    ) from exc

            pool, sem = _get_pool_and_semaphore(client, current_dc, max_transmissions)
            # Acquire DC slot BEFORE entering the client-wide RPC semaphore so a
            # cold cross-DC auth/TCP handshake never starves already-warm DCs.
            slot = await pool.acquire()
            async with sem:
                started = time.monotonic()
                try:
                    result = await slot.session.send(
                        raw.functions.upload.GetFile(
                            location=location,
                            offset=offset_bytes,
                            limit=CHUNK_SIZE,
                            cdn_supported=can_pool_cdn,
                        ),
                        timeout=chunk_timeout,
                    )
                except FileMigrate as migrate_err:
                    dc_state["dc_id"] = int(migrate_err.value)
                    last_error = migrate_err
                    hops += 1
                    if hops <= max_hops:
                        continue
                    raise
                except (AuthKeyUnregistered, Unauthorized) as auth_err:
                    # Cross-DC key revoked server-side; evict whole pool & re-auth.
                    await pool.invalidate_auth(slot)
                    slot = None
                    last_error = auth_err
                    if retries_used < max_retries:
                        retries_used += 1
                        continue
                    raise
                except _FLOOD_ERRORS as flood_err:
                    if aimd is not None:
                        aimd.on_flood_wait(float(getattr(flood_err, "value", 0) or 0))
                    raise
                except _FATAL_FILE_ERRORS:  # pylint: disable=try-except-raise
                    raise
                except _RETRIABLE_ERRORS as exc:
                    is_timeout = isinstance(exc, (TimeoutError, asyncio.TimeoutError))
                    if slot is not None:
                        if is_timeout and not pool.should_invalidate_on_timeout(
                            slot,
                            chunk_bytes,
                            fast=bool(estimator is not None and estimator.is_fast()),
                        ):
                            # Keep shared healthy socket alive; release slot in finally.
                            pass
                        else:
                            await pool.invalidate(slot)
                            slot = None
                    if aimd is not None:
                        aimd.on_timeout()
                    last_error = exc
                    if retries_used < max_retries:
                        if reserved:
                            budget.release(
                                dc_id=current_dc,
                                size_bytes=chunk_bytes,
                                small=small_download,
                            )
                            reserved = False
                        delay = RETRY_BACKOFF_SECONDS[
                            min(retries_used, len(RETRY_BACKOFF_SECONDS) - 1)
                        ]
                        retries_used += 1
                        await asyncio.sleep(delay)
                        continue
                    raise
                if isinstance(result, raw.types.BadMsgNotification):
                    await pool.invalidate(slot)
                    slot = None
                    last_error = OSError(f"BadMsgNotification({result.error_code})")
                    if retries_used < max_retries:
                        if reserved:
                            budget.release(
                                dc_id=current_dc,
                                size_bytes=chunk_bytes,
                                small=small_download,
                            )
                            reserved = False
                        delay = RETRY_BACKOFF_SECONDS[
                            min(retries_used, len(RETRY_BACKOFF_SECONDS) - 1)
                        ]
                        retries_used += 1
                        await asyncio.sleep(delay)
                        continue
                    raise last_error
                pool.note_success(slot)
                if aimd is not None:
                    aimd.on_chunk_success()
                if isinstance(result, raw.types.upload.FileCdnRedirect):
                    if cdn_state is not None and can_pool_cdn and hops < max_hops:
                        cdn_state["redirect"] = result
                        _index_cdn_hashes(
                            cdn_state, getattr(result, "file_hashes", None)
                        )
                        hops += 1
                        continue
                    raise CdnRedirectError("CDN redirect encountered")
                if isinstance(result, raw.types.upload.File):
                    payload = bytes(result.bytes)
                    if estimator is not None:
                        duration_ms = max((time.monotonic() - started) * 1000.0, 1.0)
                        estimator.on_chunk_completed(len(payload), duration_ms)
                    return payload
                return b""
        except asyncio.CancelledError:
            if pool is not None and slot is not None:
                pool.note_cancelled_response(
                    slot,
                    chunk_bytes,
                    fast=bool(estimator is not None and estimator.is_fast()),
                )
            raise
        finally:
            if reserved:
                budget.release(
                    dc_id=current_dc,
                    size_bytes=chunk_bytes,
                    small=small_download,
                )
            if pool is not None and slot is not None:
                await pool.release(slot)
    if last_error is not None:
        raise last_error
    raise TimeoutError("chunk download failed")


async def iter_file_chunks_pipelined(  # pylint: disable=too-many-locals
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
    explicit_depth = pipeline_depth is not None
    with _pool_registry_lock:
        resolved_depth = (
            _runtime_pipeline_depth if pipeline_depth is None else int(pipeline_depth)
        )
        pacing_ms = _runtime_pacing_ms
    aimd = get_aimd_controller(client, base_depth=resolved_depth)
    estimator = get_speed_estimator(client)
    pacer = DownloadRequestPacer(pacing_ms) if pacing_ms > 0 else None
    small_download = expected_size < SMALL_DOWNLOAD_THRESHOLD
    dc_state = {"dc_id": int(file_id.dc_id)}
    cdn_state: dict[str, Any] = {}

    pending: dict[int, asyncio.Task[bytes]] = {}
    next_schedule = start_chunk
    next_yield = start_chunk

    def _fill_window() -> None:
        nonlocal next_schedule
        remaining_now = total_chunks - next_yield
        target_depth = _resolve_window_depth(
            client, aimd, remaining_now, max_trans, explicit_depth=explicit_depth
        )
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
                    request_bytes=min(
                        CHUNK_SIZE, max(expected_size - idx * CHUNK_SIZE, 1)
                    ),
                    small_download=small_download,
                    pacer=pacer,
                    estimator=estimator,
                    cdn_state=cdn_state,
                )
            )

    _adjust_active_files(client, 1)
    try:
        _fill_window()
        while next_yield < total_chunks:
            task = pending.pop(next_yield)
            chunk = await task
            next_yield += 1
            if not chunk:
                break
            # Refill before yielding so replacement RPCs fly during disk write.
            if len(chunk) >= CHUNK_SIZE and next_yield < total_chunks:
                _fill_window()
            yield chunk
            if len(chunk) < CHUNK_SIZE:
                break
    finally:
        _adjust_active_files(client, -1)
        if pending:
            tasks = list(pending.values())
            pending.clear()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


async def iter_file_chunks_unordered(  # pylint: disable=too-many-locals,too-many-branches,too-many-statements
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
    completion bitmap so large files can safely pipeline 8-24 chunks without
    buffering out-of-order payloads in memory.  Includes conservative tail-only
    hedging when the final 1-2 chunks stall far beyond the file's median chunk
    latency.
    """
    if expected_size <= 0 or not chunk_indices:
        return
    location = build_input_file_location(file_id)
    max_trans = int(
        getattr(client, "max_concurrent_transmissions", DEFAULT_DC_POOL_SIZE)
        or DEFAULT_DC_POOL_SIZE
    )
    explicit_depth = pipeline_depth is not None
    with _pool_registry_lock:
        resolved_depth = (
            _runtime_pipeline_depth if pipeline_depth is None else int(pipeline_depth)
        )
        pacing_ms = _runtime_pacing_ms
    aimd = get_aimd_controller(client, base_depth=resolved_depth)
    estimator = get_speed_estimator(client)
    pacer = DownloadRequestPacer(pacing_ms) if pacing_ms > 0 else None
    small_download = expected_size < SMALL_DOWNLOAD_THRESHOLD
    dc_state = {"dc_id": int(file_id.dc_id)}
    cdn_state: dict[str, Any] = {}
    queue_indices = list(chunk_indices)
    cursor = 0
    eof_idx: Optional[int] = None
    pending: dict[asyncio.Task[bytes], int] = {}
    started_at: dict[asyncio.Task[bytes], float] = {}
    idx_to_tasks: dict[int, set[asyncio.Task[bytes]]] = {}
    cancelled_siblings: set[asyncio.Task[bytes]] = set()
    completed_latencies: deque[float] = deque(maxlen=16)
    hedged_indices: set[int] = set()

    def _launch_chunk_task(idx: int) -> asyncio.Task[bytes]:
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
                request_bytes=min(CHUNK_SIZE, max(expected_size - idx * CHUNK_SIZE, 1)),
                small_download=small_download,
                pacer=pacer,
                estimator=estimator,
                cdn_state=cdn_state,
            )
        )
        pending[task] = idx
        started_at[task] = time.monotonic()
        idx_to_tasks.setdefault(idx, set()).add(task)
        return task

    def _fill_window() -> None:
        nonlocal cursor
        remaining_now = len(queue_indices) - cursor + len(idx_to_tasks)
        target_depth = _resolve_window_depth(
            client, aimd, remaining_now, max_trans, explicit_depth=explicit_depth
        )
        while cursor < len(queue_indices) and len(idx_to_tasks) < target_depth:
            idx = queue_indices[cursor]
            cursor += 1
            if eof_idx is not None and idx >= eof_idx:
                continue
            _launch_chunk_task(idx)

    def _compute_tail_hedge_timeout() -> tuple[Optional[float], float]:
        if (
            cursor < len(queue_indices)
            or not (1 <= len(idx_to_tasks) <= TAIL_HEDGE_MAX_PENDING)
            or len(completed_latencies) < 2
        ):
            return None, 0.0
        snap = aimd.snapshot()
        if snap["current_depth"] < snap["base_depth"]:
            return None, 0.0
        sorted_lats = sorted(completed_latencies)
        median_lat = sorted_lats[len(sorted_lats) // 2]
        threshold = max(
            TAIL_HEDGE_MIN_SECONDS, median_lat * TAIL_HEDGE_LATENCY_MULTIPLIER
        )
        now = time.monotonic()
        min_wait: Optional[float] = None
        for idx, tasks in idx_to_tasks.items():
            if idx in hedged_indices or not tasks:
                continue
            oldest = min(started_at.get(t, now) for t in tasks)
            rem = max(0.0, threshold - (now - oldest))
            min_wait = rem if min_wait is None else min(min_wait, rem)
        return min_wait, threshold

    _adjust_active_files(client, 1)
    try:
        _fill_window()
        while pending:
            hedge_wait, hedge_threshold = _compute_tail_hedge_timeout()
            done_tasks, _ = await asyncio.wait(
                pending.keys(),
                timeout=hedge_wait,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if not done_tasks:
                now = time.monotonic()
                for idx, tasks in list(idx_to_tasks.items()):
                    if idx in hedged_indices or not tasks:
                        continue
                    oldest = min(started_at.get(t, now) for t in tasks)
                    if now - oldest >= hedge_threshold:
                        hedged_indices.add(idx)
                        _launch_chunk_task(idx)
                continue

            ready: list[tuple[int, bytes]] = []
            for done_task in done_tasks:
                t_start = started_at.pop(done_task, None)
                if done_task not in pending:
                    # Sibling task already cancelled/removed after winner returned.
                    ResilientSession._consume_future_exception(  # pylint: disable=protected-access
                        done_task
                    )
                    continue
                idx = pending.pop(done_task)
                siblings = idx_to_tasks.get(idx)
                if siblings is not None:
                    siblings.discard(done_task)
                try:
                    chunk = await done_task
                except BaseException:
                    if siblings:
                        # A hedged sibling is still in flight for this chunk.
                        continue
                    idx_to_tasks.pop(idx, None)
                    raise
                if siblings:
                    for sib in list(siblings):
                        pending.pop(sib, None)
                        started_at.pop(sib, None)
                        if not sib.done():
                            sib.cancel()
                            cancelled_siblings.add(sib)
                        ResilientSession._consume_future_exception(  # pylint: disable=protected-access
                            sib
                        )
                    siblings.clear()
                idx_to_tasks.pop(idx, None)
                if t_start is not None:
                    completed_latencies.append(max(0.001, time.monotonic() - t_start))
                if not chunk:
                    # Remember the first EOF offset but keep already in-flight
                    # lower-index chunks alive; a stray empty high chunk must
                    # not truncate the file.
                    eof_idx = idx if eof_idx is None else min(eof_idx, idx)
                    continue
                ready.append((idx, chunk))
            if eof_idx is not None:
                for pending_task, pending_idx in list(pending.items()):
                    if pending_idx < eof_idx:
                        continue
                    pending.pop(pending_task, None)
                    started_at.pop(pending_task, None)
                    task_set = idx_to_tasks.get(pending_idx)
                    if task_set is not None:
                        task_set.discard(pending_task)
                        if not task_set:
                            idx_to_tasks.pop(pending_idx, None)
                    if not pending_task.done():
                        pending_task.cancel()
                        cancelled_siblings.add(pending_task)
                    ResilientSession._consume_future_exception(  # pylint: disable=protected-access
                        pending_task
                    )
            # Dispatch replacement RPCs BEFORE yielding so disk writes overlap I/O.
            _fill_window()
            for idx, chunk in ready:
                if eof_idx is not None and idx >= eof_idx:
                    continue
                yield idx, chunk
            if eof_idx is not None and not pending:
                return
    finally:
        _adjust_active_files(client, -1)
        if pending:
            pending_tasks = list(pending.keys())
            pending.clear()
            started_at.clear()
            idx_to_tasks.clear()
            for pending_task in pending_tasks:
                pending_task.cancel()
                cancelled_siblings.add(pending_task)
            await asyncio.gather(*pending_tasks, return_exceptions=True)
        if cancelled_siblings:
            siblings_to_drain = list(cancelled_siblings)
            cancelled_siblings.clear()
            await asyncio.gather(*siblings_to_drain, return_exceptions=True)
