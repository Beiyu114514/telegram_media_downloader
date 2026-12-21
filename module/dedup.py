"""Scoped ``file_unique_id`` deduplication backed by SQLite + in-flight guards."""

from __future__ import annotations

import os
import threading
import time
from typing import Any, Optional

from module import db as state_db
from module.media_filter import resolve_media_info

LOCAL_SCOPE = "local"

_inflight_lock = threading.RLock()
_inflight: set[tuple[str, str]] = set()


def forward_scope(target_chat_id: Any) -> str:
    """Return the dedup scope key for forwarding to a specific destination chat."""
    return f"fwd:{target_chat_id}"


def extract_file_unique_id(message: Any) -> str:
    """Extract Telegram ``file_unique_id`` from the primary media object."""
    _, media_obj = resolve_media_info(message)
    if media_obj is None:
        return ""
    return str(getattr(media_obj, "file_unique_id", None) or "").strip()


def acquire_inflight(scope: str, file_unique_id: str) -> bool:
    """Reserve an in-flight download/forward slot; False if already in progress."""
    if not file_unique_id:
        return True
    key = (scope, file_unique_id)
    with _inflight_lock:
        if key in _inflight:
            return False
        _inflight.add(key)
        return True


def release_inflight(scope: str, file_unique_id: str) -> None:
    """Release an in-flight reservation."""
    if not file_unique_id:
        return
    with _inflight_lock:
        _inflight.discard((scope, file_unique_id))


def clear_inflight() -> None:
    """Clear all in-flight markers (primarily for tests)."""
    with _inflight_lock:
        _inflight.clear()


def _is_file_present(file_path: str, size_bytes: int) -> bool:
    """Return True when file_path exists on disk with expected size."""
    if not file_path:
        return False
    if not os.path.exists(file_path) or os.path.isdir(file_path):
        return False
    actual = os.path.getsize(file_path)
    if size_bytes > 0:
        return actual == size_bytes
    return actual > 0


def check_duplicate(
    scope: str,
    file_unique_id: str,
    *,
    re_download_if_deleted: bool = False,
    record_hit: bool = True,
) -> Optional[dict[str, Any]]:
    """Return existing dedup row when duplicate should be skipped, else None."""
    if not file_unique_id:
        return None
    db = state_db.get_db()
    with db.connect() as conn:
        row = conn.execute(
            """
            SELECT * FROM media_dedup
            WHERE dedup_scope = ? AND file_unique_id = ?
            """,
            (scope, file_unique_id),
        ).fetchone()
    if row is None:
        return None

    record = dict(row)
    if scope == LOCAL_SCOPE and record.get("status") == "deleted":
        if re_download_if_deleted:
            return None
    if scope == LOCAL_SCOPE and record.get("status") == "present":
        file_path = str(record.get("file_path") or "")
        size_bytes = int(record.get("size_bytes") or 0)
        if file_path and not _is_file_present(file_path, size_bytes):
            if re_download_if_deleted:
                return None
            with db.transaction() as conn:
                conn.execute(
                    """
                    UPDATE media_dedup
                    SET status = 'deleted', last_seen_at = ?, hit_count = hit_count + 1
                    WHERE dedup_scope = ? AND file_unique_id = ?
                    """,
                    (time.time(), scope, file_unique_id),
                )
            record["status"] = "deleted"
            return record

    if record_hit:
        now = time.time()
        with db.transaction() as conn:
            conn.execute(
                """
                UPDATE media_dedup
                SET hit_count = hit_count + 1, last_seen_at = ?
                WHERE dedup_scope = ? AND file_unique_id = ?
                """,
                (now, scope, file_unique_id),
            )
        record["hit_count"] = int(record.get("hit_count") or 0) + 1
        record["last_seen_at"] = now
    return record


def record_media(
    scope: str,
    file_unique_id: str,
    *,
    chat_id: Any,
    message_id: int,
    file_name: str = "",
    file_path: str = "",
    size_bytes: int = 0,
    media_type: str = "",
    status: str = "present",
) -> None:
    """Insert or refresh a ``media_dedup`` record after a completed transfer."""
    if not file_unique_id:
        return
    now = time.time()
    db = state_db.get_db()
    with db.transaction() as conn:
        conn.execute(
            """
            INSERT INTO media_dedup (
                dedup_scope, file_unique_id, chat_id, message_id,
                file_name, file_path, size_bytes, media_type, status,
                first_seen_at, last_seen_at, hit_count
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)
            ON CONFLICT(dedup_scope, file_unique_id) DO UPDATE SET
                file_name = CASE
                    WHEN excluded.file_name != '' THEN excluded.file_name
                    ELSE media_dedup.file_name
                END,
                file_path = CASE
                    WHEN excluded.file_path != '' THEN excluded.file_path
                    ELSE media_dedup.file_path
                END,
                size_bytes = CASE
                    WHEN excluded.size_bytes > 0 THEN excluded.size_bytes
                    ELSE media_dedup.size_bytes
                END,
                media_type = CASE
                    WHEN excluded.media_type != '' THEN excluded.media_type
                    ELSE media_dedup.media_type
                END,
                status = excluded.status,
                last_seen_at = excluded.last_seen_at
            """,
            (
                scope,
                file_unique_id,
                str(chat_id),
                int(message_id),
                str(file_name or ""),
                str(file_path or ""),
                max(int(size_bytes or 0), 0),
                str(media_type or ""),
                str(status or "present"),
                now,
                now,
            ),
        )


def get_dedup_stats() -> dict[str, int]:
    """Return aggregate dedup entry counts and hits for diagnostics."""
    db = state_db.get_db()
    with db.connect() as conn:
        row = conn.execute("""
            SELECT
                COUNT(*) AS entries,
                COALESCE(SUM(hit_count - 1), 0) AS duplicates_prevented
            FROM media_dedup
            """).fetchone()
    if row is None:
        return {"entries": 0, "duplicates_prevented": 0}
    return {
        "entries": int(row["entries"] or 0),
        "duplicates_prevented": max(int(row["duplicates_prevented"] or 0), 0),
    }
