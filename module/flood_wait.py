"""Non-blocking FloodWait cooldown helpers shared by download and history code.

A FloodWait is an authoritative Telegram rate limit.  Instead of sleeping a
long time inside a queue consumer without a trace, we record a global cooldown
timestamp and wait in an interruptible helper.  The total wait spent on one
file is capped so a permanently rate-limited file cannot pin a worker forever.
"""

from __future__ import annotations

import asyncio
import contextvars
import math
import threading
import time
from typing import Any, Optional

from loguru import logger

# Per-file cap for accumulated FloodWait sleeping (seconds).
MAX_FLOOD_WAIT_TOTAL = 600.0
# Per-file cap for the number of FloodWait events absorbed.
MAX_FLOOD_WAIT_EVENTS = 10
# Wait values above this threshold are logged as warnings.
FLOOD_WAIT_WARN_THRESHOLD = 30.0

_lock = threading.RLock()
_cooldown_until: float = 0.0
_waited_cooldown: contextvars.ContextVar[float] = contextvars.ContextVar(
    "flood_wait_waited_cooldown", default=0.0
)


def _safe_float(raw: Any, default: float = 0.0) -> float:
    """Convert raw input to a finite float, falling back to default."""
    try:
        value = float(raw or 0)
    except (TypeError, ValueError):
        return default
    return value if math.isfinite(value) else default


def record_flood_wait(seconds: float, now: Optional[float] = None) -> float:
    """Record a FloodWait and extend the global cooldown window."""
    # pylint: disable=global-statement
    global _cooldown_until
    value = max(_safe_float(seconds, 0.0), 0.0)
    current = time.monotonic() if now is None else _safe_float(now, time.monotonic())
    with _lock:
        _cooldown_until = max(_cooldown_until, current + value)
        return _cooldown_until


def get_cooldown_remaining(now: Optional[float] = None) -> float:
    """Seconds left in the current global FloodWait cooldown."""
    current = time.monotonic() if now is None else _safe_float(now, time.monotonic())
    with _lock:
        return max(0.0, _cooldown_until - current)


def is_flood_wait_active(now: Optional[float] = None) -> bool:
    """Whether the global FloodWait cooldown is currently active."""
    return get_cooldown_remaining(now) > 0


def clear_cooldown() -> None:
    """Reset the cooldown state."""
    # pylint: disable=global-statement
    global _cooldown_until
    with _lock:
        _cooldown_until = 0.0
    _waited_cooldown.set(0.0)


def _is_stopped(node) -> bool:
    """Whether the task node has been asked to stop."""
    return bool(getattr(node, "is_stop_transmission", False))


async def sleep_with_stop(seconds: float, node=None) -> bool:
    """Sleep for ``seconds``, aborting early when ``node`` is stopped.

    Returns ``True`` when the full wait elapsed, ``False`` when stopped.
    """
    remaining = max(_safe_float(seconds, 0.0), 0.0)
    if remaining <= 0:
        return not _is_stopped(node)
    # Sleep in short slices so stop requests (pause/stop) are honored quickly.
    slice_seconds = 1.0
    while remaining > 0:
        if _is_stopped(node):
            return False
        step = min(remaining, slice_seconds)
        await asyncio.sleep(step)
        remaining -= step
    return not _is_stopped(node)


async def wait_for_cooldown(node=None, sleep_func=None) -> bool:
    """Wait out the active global FloodWait cooldown, if any.

    Returns ``True`` when the wait completed (or no wait was needed) and
    ``False`` when ``node`` was stopped while waiting.
    """
    current = time.monotonic()
    with _lock:
        cooldown_until = _cooldown_until
    remaining = cooldown_until - current
    if not math.isfinite(remaining) or remaining <= 0:
        return not _is_stopped(node)
    if _waited_cooldown.get() == cooldown_until:
        # This context already waited out the same cooldown window.
        return not _is_stopped(node)
    wait_seconds = float(math.ceil(remaining))
    logger.debug(f"Waiting for FloodWait cooldown: {remaining:.1f}s")
    sleeper = sleep_func or sleep_with_stop
    completed = await sleeper(wait_seconds, node)
    if completed:
        _waited_cooldown.set(cooldown_until)
    return bool(completed)
