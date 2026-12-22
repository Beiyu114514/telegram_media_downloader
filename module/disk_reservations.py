"""Concurrent per-device disk space reservation ledger.

Inspired by ``tg-vault``'s ``TelegramDiskReservations``.  Before parallel
downloads write large files to disk, each task reserves its remaining bytes
keyed by filesystem device id (``st_dev``).  As chunks hit disk, the task
reduces its remaining reservation via ``commit()``, preventing parallel tasks
from racing to fill the same volume or NAS mount.
"""

from __future__ import annotations

import os
import shutil
import threading
from dataclasses import dataclass
from typing import Any, Optional, Union

DEFAULT_MIN_FREE_BYTES = 256 * 1024 * 1024  # 256 MiB safety headroom


@dataclass(frozen=True)
class ReservationResult:
    """Outcome of attempting to reserve disk space for a download."""

    ok: bool
    available_bytes: int
    other_reserved_bytes: int
    required_bytes: int
    device: Any

    @property
    def deficit_bytes(self) -> int:
        """Bytes short of satisfying the request (0 when ``ok`` is True)."""
        if self.ok:
            return 0
        return max(0, self.required_bytes - self.available_bytes)


def _existing_ancestor(directory: str) -> str:
    """Walk up to the nearest existing path so ``stat``/``disk_usage`` succeed."""
    candidate = os.path.abspath(directory or ".")
    while candidate and not os.path.exists(candidate):
        parent = os.path.dirname(candidate)
        if parent == candidate:
            break
        candidate = parent
    return candidate or "."


def _device_key(path: str) -> Union[int, str]:
    """Identify the backing filesystem cross-platform."""
    try:
        dev = os.stat(path).st_dev
        if dev:
            return int(dev)
    except OSError:
        pass
    drive, _ = os.path.splitdrive(os.path.abspath(path))
    return drive.upper() if drive else os.path.abspath(path)


class DiskReservationLedger:
    """Thread-safe per-device disk reservation table."""

    def __init__(self, default_min_free_bytes: int = DEFAULT_MIN_FREE_BYTES) -> None:
        self._lock = threading.RLock()
        self._default_min_free_bytes = max(0, int(default_min_free_bytes))
        self._entries: dict[str, tuple[Union[int, str], int]] = {}

    def reserve(
        self,
        reservation_id: str,
        directory: str,
        remaining_bytes: int,
        *,
        min_free_bytes: Optional[int] = None,
    ) -> ReservationResult:
        """Atomically check and reserve ``remaining_bytes`` on ``directory``'s device."""
        needed = max(0, int(remaining_bytes or 0))
        reserve_floor = (
            self._default_min_free_bytes
            if min_free_bytes is None
            else max(0, int(min_free_bytes))
        )
        probe_path = _existing_ancestor(directory)
        device = _device_key(probe_path)
        with self._lock:
            try:
                available = int(shutil.disk_usage(probe_path).free)
            except OSError:
                # If free-space probing is unavailable, don't falsely block downloads.
                self._entries[reservation_id] = (device, needed)
                return ReservationResult(
                    ok=True,
                    available_bytes=0,
                    other_reserved_bytes=0,
                    required_bytes=needed + reserve_floor,
                    device=device,
                )
            other_reserved = sum(
                bytes_left
                for key, (entry_dev, bytes_left) in self._entries.items()
                if key != reservation_id and entry_dev == device
            )
            required = needed + other_reserved + reserve_floor
            ok = available >= required
            if ok:
                self._entries[reservation_id] = (device, needed)
            return ReservationResult(
                ok=ok,
                available_bytes=available,
                other_reserved_bytes=other_reserved,
                required_bytes=required,
                device=device,
            )

    def commit(self, reservation_id: str, remaining_bytes: int) -> None:
        """Update remaining reserved bytes once chunks are flushed to disk."""
        rem = max(0, int(remaining_bytes or 0))
        with self._lock:
            existing = self._entries.get(reservation_id)
            if existing is None:
                return
            device, _ = existing
            if rem == 0:
                self._entries.pop(reservation_id, None)
            else:
                self._entries[reservation_id] = (device, rem)

    def release(self, reservation_id: str) -> None:
        """Release any reservation held by ``reservation_id``."""
        with self._lock:
            self._entries.pop(reservation_id, None)

    def snapshot(self) -> dict[str, dict[str, Any]]:
        """Return a snapshot of active reservations for diagnostics and tests."""
        with self._lock:
            return {
                key: {"device": dev, "remaining_bytes": rem}
                for key, (dev, rem) in self._entries.items()
            }


global_disk_reservations = DiskReservationLedger()
