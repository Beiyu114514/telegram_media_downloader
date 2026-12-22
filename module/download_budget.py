"""Per-client download byte budgets with small-download buckets.

Inspired by TDLib's/Telegram Android's ``DownloadRequestBudget``: instead of
limiting only concurrent requests (count), cap the number of *bytes* in flight
per ``(DC, small)`` bucket.  Small files (``< 20 KiB``) use a separate bucket so
they cannot be starved behind large file chunks.  A limit of ``0`` disables the
budget entirely, preserving the legacy semaphore-only behaviour.

The gate is an asyncio-friendly FIFO queue: waiters hold no socket while they
wait, limit updates apply only to new reservations, and cancelled waiters are
removed without leaking reservations.
"""

from __future__ import annotations

import asyncio
import threading
from collections import deque
from dataclasses import dataclass
from typing import Any, Deque, Dict, Optional, Tuple

SMALL_DOWNLOAD_THRESHOLD = 20 * 1024


@dataclass
class _Waiter:
    """One queued budget reservation."""

    size_bytes: int
    future: asyncio.Future[bool]
    loop: asyncio.AbstractEventLoop
    dc_id: Any = None
    small: bool = False
    bucket_small: bool = False
    granted: bool = False


class _Bucket:
    """Accounting state for one ``(dc_id, small)`` bucket."""

    __slots__ = ("used_bytes", "waiters", "reservations", "waits", "releases")

    def __init__(self) -> None:
        self.used_bytes: int = 0
        self.waiters: Deque[_Waiter] = deque()
        self.reservations: int = 0
        self.waits: int = 0
        self.releases: int = 0


class DownloadByteBudget:
    """Bounded in-flight byte budget shared by one Telegram client."""

    def __init__(self, limit_bytes: int = 0, *, small_bucket: bool = True) -> None:
        self._lock = threading.RLock()
        self._limit_bytes = max(int(limit_bytes or 0), 0)
        self._small_bucket = bool(small_bucket)
        self._buckets: Dict[Tuple[Any, bool], _Bucket] = {}
        self._outstanding: Dict[Tuple[Any, bool, int], list[bool]] = {}
        self._total_waits = 0

    @property
    def limit_bytes(self) -> int:
        """Current per-bucket byte limit (0 disables the budget)."""
        with self._lock:
            return self._limit_bytes

    @property
    def small_bucket(self) -> bool:
        """Whether ``small=True`` requests use their own bucket."""
        with self._lock:
            return self._small_bucket

    def set_limit(
        self, limit_bytes: int, *, small_bucket: Optional[bool] = None
    ) -> None:
        """Update the limit and/or small-bucket flag and wake eligible waiters.

        Lowering the limit never kills in-flight reservations: callers finish
        and release normally, new requests wait until usage drops under it.
        """
        with self._lock:
            self._limit_bytes = max(int(limit_bytes or 0), 0)
            if small_bucket is not None:
                self._small_bucket = bool(small_bucket)
            for bucket in self._buckets.values():
                self._drain_locked(bucket)

    def _bucket_for_locked(self, dc_id: Any, small: bool) -> _Bucket:
        """Return or create the bucket for ``(dc_id, small)`` (lock held)."""
        key = (dc_id, bool(small))
        bucket = self._buckets.get(key)
        if bucket is None:
            bucket = _Bucket()
            self._buckets[key] = bucket
        return bucket

    def _record_lease_locked(
        self, dc_id: Any, requested_small: bool, size: int, bucket_small: bool
    ) -> None:
        """Remember which bucket charged a reservation so release can't drift."""
        key = (dc_id, bool(requested_small), int(size))
        self._outstanding.setdefault(key, []).append(bool(bucket_small))

    def _pop_lease_locked(
        self, dc_id: Any, requested_small: bool, size: int
    ) -> Optional[bool]:
        """Return the bucket key of an outstanding reservation, if tracked."""
        key = (dc_id, bool(requested_small), int(size))
        entries = self._outstanding.get(key)
        if not entries:
            return None
        bucket_small = entries.pop()
        if not entries:
            self._outstanding.pop(key, None)
        return bucket_small

    @staticmethod
    def _resolve_waiter(waiter: _Waiter, granted: bool) -> None:
        """Resolve a waiter future safely from any thread."""

        def _set() -> None:
            if not waiter.future.done():
                waiter.future.set_result(granted)

        try:
            waiter.loop.call_soon_threadsafe(_set)
        except RuntimeError:
            # Event loop already closed; leave the cancelled/finished future.
            pass

    def _drain_locked(self, bucket: _Bucket) -> None:
        """Grant reservations to queued waiters while budget allows."""
        while bucket.waiters:
            waiter = bucket.waiters[0]
            if self._limit_bytes <= 0:
                # Budget was disabled while requests were queued: let them run
                # untracked so callers release nothing.
                bucket.waiters.popleft()
                waiter.granted = False
                self._resolve_waiter(waiter, False)
                continue
            if waiter.size_bytes > self._limit_bytes:
                # A hot limit shrink can leave oversized waiters at the head.
                # Grant them untracked instead of deadlocking every follower.
                bucket.waiters.popleft()
                waiter.granted = False
                self._resolve_waiter(waiter, False)
                continue
            if bucket.used_bytes + waiter.size_bytes <= self._limit_bytes:
                bucket.waiters.popleft()
                bucket.used_bytes += waiter.size_bytes
                waiter.granted = True
                self._record_lease_locked(
                    waiter.dc_id,
                    waiter.small,
                    waiter.size_bytes,
                    waiter.bucket_small,
                )
                self._resolve_waiter(waiter, True)
            else:
                break

    async def acquire(
        self, *, dc_id: Any, size_bytes: int, small: bool = False
    ) -> bool:
        """Reserve ``size_bytes`` in the bucket; return True when tracked.

        Returns ``False`` when the budget is disabled or the request is larger
        than the limit (such a request would otherwise deadlock forever).
        Callers must only call :meth:`release` when this returns ``True``.
        """
        size = max(int(size_bytes or 0), 0)
        if size <= 0:
            return False
        with self._lock:
            if self._limit_bytes <= 0 or size > self._limit_bytes:
                return False
            bucket_small = bool(small and self._small_bucket)
            bucket = self._bucket_for_locked(dc_id, bucket_small)
            if not bucket.waiters and bucket.used_bytes + size <= self._limit_bytes:
                bucket.used_bytes += size
                bucket.reservations += 1
                self._record_lease_locked(dc_id, small, size, bucket_small)
                return True
            loop = asyncio.get_running_loop()
            waiter = _Waiter(
                size,
                loop.create_future(),
                loop,
                dc_id=dc_id,
                small=bool(small),
                bucket_small=bucket_small,
            )
            bucket.waiters.append(waiter)
            bucket.waits += 1
            self._total_waits += 1

        try:
            await waiter.future
        except asyncio.CancelledError:
            with self._lock:
                granted_bucket = self._buckets.get((dc_id, bucket_small))
                if granted_bucket is not None:
                    if waiter.granted:
                        granted_bucket.used_bytes = max(
                            0, granted_bucket.used_bytes - size
                        )
                        self._pop_lease_locked(dc_id, small, size)
                    else:
                        try:
                            granted_bucket.waiters.remove(waiter)
                        except ValueError:
                            pass
                    self._drain_locked(granted_bucket)
            raise

        with self._lock:
            if waiter.granted:
                granted_bucket = self._buckets.get((dc_id, bucket_small))
                if granted_bucket is not None:
                    granted_bucket.reservations += 1
                return True
            return False

    def release(self, *, dc_id: Any, size_bytes: int, small: bool = False) -> None:
        """Release a previously tracked reservation and wake queued waiters."""
        size = max(int(size_bytes or 0), 0)
        if size <= 0:
            return
        with self._lock:
            bucket_small = self._pop_lease_locked(dc_id, small, size)
            if bucket_small is None:
                return
            bucket = self._buckets.get((dc_id, bucket_small))
            if bucket is None:
                return
            bucket.used_bytes = max(0, bucket.used_bytes - size)
            bucket.releases += 1
            self._drain_locked(bucket)

    def snapshot(self) -> Dict[str, Any]:
        """Return JSON-serializable accounting state for diagnostics."""
        with self._lock:
            buckets = []
            for (dc_id, small), bucket in sorted(
                self._buckets.items(), key=lambda item: (str(item[0][0]), item[0][1])
            ):
                buckets.append(
                    {
                        "dc_id": dc_id if isinstance(dc_id, int) else str(dc_id),
                        "small": bool(small),
                        "used_bytes": int(bucket.used_bytes),
                        "limit_bytes": int(self._limit_bytes),
                        "waiting": len(bucket.waiters),
                        "reservations": int(bucket.reservations),
                        "waits": int(bucket.waits),
                        "releases": int(bucket.releases),
                    }
                )
            return {
                "enabled": self._limit_bytes > 0,
                "limit_bytes": int(self._limit_bytes),
                "small_bucket": bool(self._small_bucket),
                "total_waits": int(self._total_waits),
                "buckets": buckets,
            }

    def wake_waiters_untracked(self) -> None:
        """Release all queued waiters without reserving budget (shutdown/tests)."""
        with self._lock:
            for bucket in self._buckets.values():
                while bucket.waiters:
                    waiter = bucket.waiters.popleft()
                    waiter.granted = False
                    self._resolve_waiter(waiter, False)
