"""Permission-aware weighted least-connected Telegram account scheduler.

Inspired by ``tg-vault``'s ``telegramAccountScheduler.ts``.  Single-account
deployments transparently register their primary Pyrogram client; multi-account
deployments can register additional user clients and dispatch downloads per
source chat across healthy, non-cooling accounts with known access priority.
"""

from __future__ import annotations

import asyncio
import re
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Any, Iterable, Optional

MAX_SOURCE_ACCESS_CACHE = 4096

HEALTH_HEALTHY = "healthy"
HEALTH_DEGRADED = "degraded"
HEALTH_EXPIRED = "session_expired"

ACCESS_UNKNOWN = "unknown"
ACCESS_ALLOWED = "allowed"
ACCESS_DENIED = "denied"

_PRIVATE_LINK_RE = re.compile(
    r"^(?:https?://)?t\.me/c/([0-9]+)(?:/[0-9]+)?/?$", re.IGNORECASE
)
_PUBLIC_LINK_RE = re.compile(
    r"^(?:https?://)?t\.me/(?:s/)?(?!joinchat(?:/|$))([a-z][a-z0-9_]*)(?:/[0-9]+)?/?$",
    re.IGNORECASE,
)
_HANDLE_RE = re.compile(r"^@?[a-z\d_]+$", re.IGNORECASE)


def normalize_source_key(source_key: Any) -> str:
    """Normalize chat IDs, usernames, and ``t.me`` links to a canonical key."""
    key = str(source_key or "").strip()
    if not key:
        return ""
    if re.fullmatch(r"-100\d+", key):
        return key[4:]
    priv = _PRIVATE_LINK_RE.match(key)
    if priv:
        return priv.group(1)
    pub = _PUBLIC_LINK_RE.match(key)
    if pub:
        return pub.group(1).lower()
    if _HANDLE_RE.match(key):
        return key.lstrip("@").lower()
    return key


@dataclass(frozen=True)
class AccountCandidate:  # pylint: disable=too-many-instance-attributes
    """Immutable scheduling snapshot for one registered Telegram account."""

    account_id: str
    enabled: bool = True
    health_state: str = HEALTH_HEALTHY
    cooldown_until: float = 0.0
    weight: float = 1.0
    priority: int = 0
    active_connections: int = 0
    max_connections: int = 5
    is_premium: bool = False
    source_access_state: str = ACCESS_UNKNOWN
    last_selected: float = 0.0


def select_weighted_least_connected_account(
    candidates: Iterable[AccountCandidate],
    *,
    now: Optional[float] = None,
    exclude_account_ids: Iterable[str] = (),
) -> Optional[AccountCandidate]:
    """Select the best runnable account matching tg-vault's scheduling rules.

    Preference order:
    1. Known ``allowed`` source access over ``unknown`` access.
    2. Idle accounts (0 active connections) before adding load to busy ones.
    3. Lowest ``(active_connections + 1) / weight`` ratio.
    4. Oldest ``last_selected`` timestamp (round-robin rotation).
    5. Highest ``priority``, then lexicographical ``account_id``.
    """
    current = time.monotonic() if now is None else float(now)
    excluded = set(exclude_account_ids)
    runnable = [
        item
        for item in candidates
        if item.enabled
        and item.health_state != HEALTH_EXPIRED
        and item.source_access_state != ACCESS_DENIED
        and item.account_id not in excluded
        and item.active_connections < max(1, int(item.max_connections))
        and item.cooldown_until <= current
    ]
    if not runnable:
        return None
    runnable.sort(
        key=lambda item: (
            0 if item.source_access_state == ACCESS_ALLOWED else 1,
            0 if item.active_connections == 0 else 1,
            (item.active_connections + 1) / max(float(item.weight), 1e-9),
            item.last_selected,
            -int(item.priority),
            item.account_id,
        )
    )
    return runnable[0]


@dataclass
class _PoolAccountEntry:  # pylint: disable=too-many-instance-attributes
    """Mutable runtime state for one registered account in ``AccountPool``."""

    account_id: str
    client: Any
    enabled: bool = True
    health_state: str = HEALTH_HEALTHY
    cooldown_until: float = 0.0
    weight: float = 1.0
    priority: int = 0
    active_connections: int = 0
    max_connections: int = 5
    is_premium: bool = False
    last_selected: float = 0.0
    source_access: OrderedDict[str, str] = field(default_factory=OrderedDict)


class AccountLease:
    """Context manager holding one active connection slot on a chosen account."""

    def __init__(
        self,
        pool: "AccountPool",
        account_id: str,
        client: Any,
        *,
        tracked: bool = True,
    ) -> None:
        self._pool = pool
        self.account_id = account_id
        self.client = client
        self._tracked = tracked
        self._released = False

    def release(self) -> None:
        """Release the active connection slot idempotently."""
        if self._released:
            return
        self._released = True
        if self._tracked:
            self._pool.release(self.account_id)

    def __enter__(self) -> "AccountLease":
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.release()


class AccountPool:
    """Thread-safe registry and scheduler for one or more Telegram user clients."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._entries: dict[str, _PoolAccountEntry] = {}
        self._seq: float = 0.0

    def register(
        self,
        account_id: str,
        client: Any,
        *,
        weight: float = 1.0,
        priority: int = 0,
        max_connections: int = 5,
        enabled: bool = True,
        is_premium: Optional[bool] = None,
    ) -> None:
        """Register or update a Telegram client in the scheduling pool."""
        aid = str(account_id).strip()
        if not aid:
            raise ValueError("account_id must not be empty")
        detected_premium = bool(
            getattr(getattr(client, "me", None), "is_premium", False)
        )
        premium = detected_premium if is_premium is None else bool(is_premium)
        with self._lock:
            existing = self._entries.get(aid)
            if existing is not None:
                existing.client = client
                existing.weight = max(float(weight), 0.1)
                existing.priority = int(priority)
                existing.max_connections = max(1, int(max_connections))
                existing.enabled = bool(enabled)
                existing.is_premium = premium
                return
            self._entries[aid] = _PoolAccountEntry(
                account_id=aid,
                client=client,
                weight=max(float(weight), 0.1),
                priority=int(priority),
                max_connections=max(1, int(max_connections)),
                enabled=bool(enabled),
                is_premium=premium,
            )

    def unregister(self, account_id: str) -> None:
        """Remove an account from the pool and release any fast_download pools."""
        with self._lock:
            removed = self._entries.pop(str(account_id), None)
        if removed is None or removed.client is None:
            return
        try:
            from module import fast_download  # pylint: disable=import-outside-toplevel

            fast_download.mark_client_pools_closing(removed.client)
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                loop = None
            if loop is not None and loop.is_running():
                loop.create_task(fast_download.close_client_pools(removed.client))
        except Exception:  # pylint: disable=broad-except
            pass

    def has_client(self, client: Any) -> bool:
        """Return True when ``client`` is registered in this account pool."""
        if client is None:
            return False
        with self._lock:
            return any(entry.client is client for entry in self._entries.values())

    def account_id_for_client(self, client: Any) -> str:
        """Return the registered ``account_id`` owning ``client``, or empty string."""
        if client is None:
            return ""
        with self._lock:
            for entry in self._entries.values():
                if entry.client is client:
                    return entry.account_id
        return ""

    def count(self) -> int:
        """Return number of registered accounts in the pool."""
        with self._lock:
            return len(self._entries)

    def record_source_access(
        self, account_id: str, source_key: Any, state: str
    ) -> None:
        """Record whether ``account_id`` can access ``source_key``."""
        norm = normalize_source_key(source_key)
        if not norm or state not in (ACCESS_UNKNOWN, ACCESS_ALLOWED, ACCESS_DENIED):
            return
        with self._lock:
            entry = self._entries.get(str(account_id))
            if entry is not None:
                entry.source_access[norm] = state
                if isinstance(entry.source_access, OrderedDict):
                    entry.source_access.move_to_end(norm)
                while len(entry.source_access) > MAX_SOURCE_ACCESS_CACHE:
                    if isinstance(entry.source_access, OrderedDict):
                        entry.source_access.popitem(last=False)
                    else:
                        entry.source_access.pop(next(iter(entry.source_access)), None)

    def mark_flood_wait(
        self, account_id: str, seconds: float, *, now: Optional[float] = None
    ) -> None:
        """Place ``account_id`` into cooldown after a FloodWait response."""
        current = time.monotonic() if now is None else float(now)
        wait = max(float(seconds or 0.0), 0.0)
        with self._lock:
            entry = self._entries.get(str(account_id))
            if entry is not None:
                entry.cooldown_until = max(entry.cooldown_until, current + wait)
                entry.health_state = HEALTH_DEGRADED

    def mark_session_expired(self, account_id: str) -> None:
        """Mark an account's session expired so it is excluded from scheduling."""
        with self._lock:
            entry = self._entries.get(str(account_id))
            if entry is not None:
                entry.health_state = HEALTH_EXPIRED

    def mark_healthy(self, account_id: str) -> None:
        """Restore an account to healthy state after successful requests."""
        with self._lock:
            entry = self._entries.get(str(account_id))
            if entry is not None and entry.health_state != HEALTH_EXPIRED:
                entry.health_state = HEALTH_HEALTHY

    def acquire(
        self,
        source_key: Any = "",
        *,
        exclude_account_ids: Iterable[str] = (),
        fallback_client: Any = None,
        now: Optional[float] = None,
    ) -> Optional[AccountLease]:
        """Acquire the highest-priority runnable account for ``source_key``."""
        norm = normalize_source_key(source_key)
        with self._lock:
            candidates = [
                AccountCandidate(
                    account_id=entry.account_id,
                    enabled=entry.enabled,
                    health_state=entry.health_state,
                    cooldown_until=entry.cooldown_until,
                    weight=entry.weight,
                    priority=entry.priority,
                    active_connections=entry.active_connections,
                    max_connections=entry.max_connections,
                    is_premium=entry.is_premium,
                    source_access_state=(
                        entry.source_access.get(norm, ACCESS_UNKNOWN)
                        if norm
                        else ACCESS_UNKNOWN
                    ),
                    last_selected=entry.last_selected,
                )
                for entry in self._entries.values()
            ]
            chosen = select_weighted_least_connected_account(
                candidates, now=now, exclude_account_ids=exclude_account_ids
            )
            if chosen is None:
                if fallback_client is not None:
                    return AccountLease(self, "", fallback_client, tracked=False)
                return None
            entry = self._entries[chosen.account_id]
            self._seq += 1.0
            entry.active_connections += 1
            entry.last_selected = self._seq
            return AccountLease(self, entry.account_id, entry.client, tracked=True)

    def release(self, account_id: str) -> None:
        """Decrement active connection count for ``account_id``."""
        with self._lock:
            entry = self._entries.get(str(account_id))
            if entry is not None:
                entry.active_connections = max(0, entry.active_connections - 1)

    def snapshot(self) -> list[dict[str, Any]]:
        """Return safe scheduling metadata without leaking client objects."""
        now = time.monotonic()
        with self._lock:
            return [
                {
                    "account_id": entry.account_id,
                    "enabled": entry.enabled,
                    "health_state": entry.health_state,
                    "cooling_down": entry.cooldown_until > now,
                    "weight": entry.weight,
                    "priority": entry.priority,
                    "active_connections": entry.active_connections,
                    "max_connections": entry.max_connections,
                    "is_premium": entry.is_premium,
                    "byte_budget_mb": 16 if entry.is_premium else 2,
                }
                for entry in self._entries.values()
            ]


global_account_pool = AccountPool()
