"""Lightweight per-client download speed estimator.

Mirrors the behaviour of Nekogram's ``DownloadSpeedEstimator`` with an added
aggregate sliding-window throughput tracker: per-chunk EWMA samples (0.7 old +
0.3 new) filter out tiny payloads (< 256 KiB, which measure RTT rather than
bandwidth), while the 5-second aggregate window captures multi-socket
throughput accurately even on high-RTT pipelined links.
"""

from __future__ import annotations

import threading
import time
from collections import deque
from typing import Any, Deque, Dict, Optional, Tuple

FAST_LINK_THRESHOLD_BPS = 3_000_000.0
MAX_SAMPLE_AGE_SECONDS = 60.0
MIN_EWMA_SAMPLE_BYTES = 256 * 1024
AGGREGATE_WINDOW_SECONDS = 5.0


class TransferSpeedEstimator:  # pylint: disable=too-many-instance-attributes
    """Thread-safe EWMA + aggregate window estimate of observed download throughput."""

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
        self._agg_samples: Deque[Tuple[float, int]] = deque(maxlen=512)
        self._agg_bits_total = 0

    def _prune_agg_locked(self, timestamp: float) -> None:
        """Drop aggregate window entries older than ``AGGREGATE_WINDOW_SECONDS``."""
        cutoff = timestamp - AGGREGATE_WINDOW_SECONDS
        while self._agg_samples and self._agg_samples[0][0] < cutoff:
            _, old_bits = self._agg_samples.popleft()
            self._agg_bits_total = max(0, self._agg_bits_total - old_bits)

    def _aggregate_bitrate_locked(self, timestamp: float) -> float:
        """Compute aggregate client bitrate across concurrent sockets in the window."""
        self._prune_agg_locked(timestamp)
        if not self._agg_samples or self._agg_bits_total <= 0:
            return 0.0
        if len(self._agg_samples) == 1:
            return 0.0
        span = max(timestamp - self._agg_samples[0][0], 0.5)
        return self._agg_bits_total / span

    def on_sample(
        self, bits: int, duration_ms: float, *, now: Optional[float] = None
    ) -> float:
        """Record one completed chunk sample and return the new EWMA estimate."""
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

    def on_chunk_completed(
        self, num_bytes: int, duration_ms: float, *, now: Optional[float] = None
    ) -> float:
        """Record a downloaded chunk for aggregate throughput and large-chunk EWMA."""
        try:
            byte_count = int(num_bytes or 0)
            duration = float(duration_ms or 0.0)
        except (TypeError, ValueError):
            return self.get_effective_bitrate(now=now)
        if byte_count <= 0:
            return self.get_effective_bitrate(now=now)
        timestamp = time.monotonic() if now is None else float(now)
        bits = byte_count * 8
        with self._lock:
            self._prune_agg_locked(timestamp)
            if len(self._agg_samples) == self._agg_samples.maxlen:
                _, dropped_bits = self._agg_samples.popleft()
                self._agg_bits_total = max(0, self._agg_bits_total - dropped_bits)
            self._agg_samples.append((timestamp, bits))
            self._agg_bits_total += bits
            if byte_count >= MIN_EWMA_SAMPLE_BYTES and duration > 0:
                sample_bps = bits * 1000.0 / duration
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
            return max(self._bitrate_bps, self._aggregate_bitrate_locked(timestamp))

    def get_bitrate(self, *, now: Optional[float] = None) -> float:
        """Return fresh EWMA bitrate estimate in bits/s, or 0 when unknown/stale."""
        timestamp = time.monotonic() if now is None else float(now)
        with self._lock:
            if (
                self._updated_at == 0.0
                or timestamp - self._updated_at > self._max_age_seconds
            ):
                return 0.0
            return self._bitrate_bps

    def get_aggregate_bitrate(self, *, now: Optional[float] = None) -> float:
        """Return fresh multi-socket aggregate bitrate in bits/s."""
        timestamp = time.monotonic() if now is None else float(now)
        with self._lock:
            return self._aggregate_bitrate_locked(timestamp)

    def get_effective_bitrate(self, *, now: Optional[float] = None) -> float:
        """Return the higher of fresh EWMA bitrate and aggregate window bitrate."""
        timestamp = time.monotonic() if now is None else float(now)
        with self._lock:
            ewma = (
                self._bitrate_bps
                if self._updated_at != 0.0
                and timestamp - self._updated_at <= self._max_age_seconds
                else 0.0
            )
            agg = self._aggregate_bitrate_locked(timestamp)
            return max(ewma, agg)

    def is_fast(self, *, now: Optional[float] = None) -> bool:
        """Return True when effective link throughput meets the fast threshold."""
        return self.get_effective_bitrate(now=now) >= self._fast_threshold_bps

    def snapshot(self, *, now: Optional[float] = None) -> Dict[str, Any]:
        """Return JSON-serializable estimator state."""
        timestamp = time.monotonic() if now is None else float(now)
        with self._lock:
            fresh = (
                self._updated_at != 0.0
                and timestamp - self._updated_at <= self._max_age_seconds
            )
            ewma = self._bitrate_bps if fresh else 0.0
            agg = self._aggregate_bitrate_locked(timestamp)
            effective = max(ewma, agg)
            updated_age = (
                max(0.0, timestamp - self._updated_at) if self._updated_at else None
            )
            samples = self._samples
        return {
            "bitrate_bps": int(round(effective)),
            "aggregate_bitrate_bps": int(round(agg)),
            "is_fast": bool(effective >= self._fast_threshold_bps),
            "fresh": bool(fresh or agg > 0.0),
            "samples": int(samples),
            "sample_age_seconds": (
                round(updated_age, 1) if updated_age is not None else None
            ),
        }
