"""Lightweight per-client download speed estimator.

Mirrors the behaviour of Nekogram's ``DownloadSpeedEstimator``: samples are
EWMA-smoothed (0.7 old + 0.3 new) and considered fresh for 60 seconds.  The
``is_fast`` threshold (>= 3 Mbps) decides whether cancelled-response buffers
are tolerated (fast links) or a session is recycled sooner (slow links).
"""

from __future__ import annotations

import threading
import time
from typing import Any, Dict, Optional

FAST_LINK_THRESHOLD_BPS = 3_000_000.0
MAX_SAMPLE_AGE_SECONDS = 60.0


class TransferSpeedEstimator:
    """Thread-safe EWMA estimate of observed download throughput."""

    def __init__(
        self,
        *,
        fast_threshold_bps: float = FAST_LINK_THRESHOLD_BPS,
        max_age_seconds: float = MAX_SAMPLE_AGE_SECONDS,
    ) -> None:
        self._lock = threading.Lock()
        self._fast_threshold_bps = max(float(fast_threshold_bps), 0.0)
        self._max_age_seconds = max(float(max_age_seconds), 0.0)
        self._bitrate_bps = 0.0
        self._updated_at = 0.0
        self._samples = 0

    def on_sample(
        self, bits: int, duration_ms: float, *, now: Optional[float] = None
    ) -> float:
        """Record one completed chunk sample and return the new estimate."""
        try:
            bit_count = int(bits or 0)
            duration = float(duration_ms or 0.0)
        except (TypeError, ValueError):
            return self.get_bitrate(now=now)
        if bit_count <= 0 or duration <= 0:
            return self.get_bitrate(now=now)
        timestamp = time.monotonic() if now is None else float(now)
        sample_bps = bit_count * 1000.0 / duration
        with self._lock:
            stale = (
                self._updated_at == 0.0
                or timestamp - self._updated_at > self._max_age_seconds
            )
            if stale:
                self._bitrate_bps = sample_bps
            else:
                self._bitrate_bps = self._bitrate_bps * 0.7 + sample_bps * 0.3
            self._updated_at = timestamp
            self._samples += 1
            return self._bitrate_bps

    def get_bitrate(self, *, now: Optional[float] = None) -> float:
        """Return fresh bitrate estimate in bits/s, or 0 when unknown/stale."""
        timestamp = time.monotonic() if now is None else float(now)
        with self._lock:
            if (
                self._updated_at == 0.0
                or timestamp - self._updated_at > self._max_age_seconds
            ):
                return 0.0
            return self._bitrate_bps

    def is_fast(self, *, now: Optional[float] = None) -> bool:
        """Return True when the fresh estimate is at least the fast threshold."""
        return self.get_bitrate(now=now) >= self._fast_threshold_bps

    def snapshot(self, *, now: Optional[float] = None) -> Dict[str, Any]:
        """Return JSON-serializable estimator state."""
        timestamp = time.monotonic() if now is None else float(now)
        with self._lock:
            fresh = (
                self._updated_at != 0.0
                and timestamp - self._updated_at <= self._max_age_seconds
            )
            bitrate = self._bitrate_bps if fresh else 0.0
            updated_age = (
                max(0.0, timestamp - self._updated_at) if self._updated_at else None
            )
            samples = self._samples
        return {
            "bitrate_bps": int(round(bitrate)),
            "is_fast": bool(fresh and bitrate >= self._fast_threshold_bps),
            "fresh": bool(fresh),
            "samples": int(samples),
            "sample_age_seconds": (
                round(updated_age, 1) if updated_age is not None else None
            ),
        }
