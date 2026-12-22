"""Global async token-bucket download bandwidth limiter.

Enforces an optional aggregate download rate limit (in KB/s; ``0`` means
unlimited) shared across all concurrent worker tasks.  Updates take effect
immediately without restarting active downloads.
"""

from __future__ import annotations

import asyncio
import threading
import time
from typing import Callable, Optional

_SLICE_SECONDS = 0.5


class GlobalSpeedLimiter:
    """Thread-safe, async-friendly shared token-bucket rate limiter."""

    def __init__(self, limit_kbps: int = 0) -> None:
        self._lock = threading.RLock()
        self._limit_kbps = 0
        self._rate_bps = 0.0
        self._tokens = 0.0
        self._last_ts = time.monotonic()
        self._generation = 0
        self.set_limit_kbps(limit_kbps)

    def get_limit_kbps(self) -> int:
        """Return the configured global download limit in KB/s (0 = unlimited)."""
        with self._lock:
            return self._limit_kbps

    def set_limit_kbps(self, limit_kbps: int) -> None:
        """Update the global rate limit in KB/s and wake any sleeping waiters."""
        safe_kbps = max(int(limit_kbps or 0), 0)
        with self._lock:
            if safe_kbps == self._limit_kbps:
                return
            self._limit_kbps = safe_kbps
            self._rate_bps = float(safe_kbps * 1024)
            self._tokens = 0.0
            self._last_ts = time.monotonic()
            self._generation += 1

    async def acquire(
        self,
        num_bytes: int,
        *,
        should_abort: Optional[Callable[[], bool]] = None,
    ) -> bool:
        """Reserve ``num_bytes`` from the global bucket and wait until due.

        Returns ``False`` when ``should_abort`` stopped the wait early.
        """
        amount = max(int(num_bytes or 0), 0)
        if amount <= 0:
            return True

        with self._lock:
            rate = self._rate_bps
            if rate <= 0:
                return True
            gen = self._generation
            now = time.monotonic()
            elapsed = max(0.0, now - self._last_ts)
            self._last_ts = now
            # Allow up to 1s burst when idle while letting large chunks borrow
            # smoothly so 1 MiB Pyrogram chunks never deadlock at low limits.
            self._tokens = min(rate, self._tokens + elapsed * rate)
            self._tokens -= float(amount)
            wait_needed = max(0.0, -self._tokens / rate)
            deadline = now + wait_needed

        while True:
            if callable(should_abort) and should_abort():
                with self._lock:
                    if gen == self._generation and self._rate_bps > 0:
                        remaining = max(0.0, deadline - time.monotonic())
                        refund = min(float(amount), remaining * self._rate_bps)
                        self._tokens = min(self._rate_bps, self._tokens + refund)
                return False

            with self._lock:
                if gen != self._generation or self._rate_bps <= 0:
                    return True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return True
            await asyncio.sleep(min(remaining, _SLICE_SECONDS))


global_speed_limiter = GlobalSpeedLimiter()


def set_global_speed_limit_kbps(limit_kbps: int) -> None:
    """Update the process-wide global download speed limit in KB/s."""
    global_speed_limiter.set_limit_kbps(limit_kbps)


def get_global_speed_limit_kbps() -> int:
    """Return the process-wide global download speed limit in KB/s."""
    return global_speed_limiter.get_limit_kbps()
