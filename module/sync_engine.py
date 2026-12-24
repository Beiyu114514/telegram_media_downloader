"""Unified sync engine powering batch history pulls, subscriptions, and forwarding."""

from __future__ import annotations

import asyncio
import json
import secrets
import sqlite3
import sys
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

from loguru import logger

from module import db as state_db
from module import dedup
from module.ad_filter import (
    AdDecision,
    AdFilterPolicy,
    evaluate_message_ad,
)
from module.app import Application, DownloadStatus, TaskNode, TaskType
from module.filter import Filter
from module.media_filter import (
    MediaFilterPolicy,
    evaluate_message_media,
    infer_category,
    resolve_file_extension,
    resolve_media_info,
)
from module.message_source import (
    fetch_latest_message_id,
    iter_history_messages,
    iter_incremental_messages,
    message_matches_hashtags,
    message_timestamp,
    normalize_hashtags,
    parse_date_to_epoch,
)
from module.pyrogram_extension import get_media_group_with_retry, set_meta_data
from utils.meta_data import MetaData

JOB_TYPES = ("history_pull", "subscription_tick", "listen_forward")
ACTIVE_JOB_STATUSES = ("queued", "running", "paused")
TERMINAL_JOB_STATUSES = ("completed", "partial", "failed", "cancelled")

MAX_CONCURRENT_SYNC_JOBS = 8

_runtime_lock = threading.RLock()
_active_nodes: dict[str, TaskNode] = {}
_active_tasks: dict[str, asyncio.Task] = {}
_reserved_job_slots: set[str] = set()
_filter_lock = threading.Lock()
_shared_filter = Filter()


@dataclass
class SyncSpec:  # pylint: disable=too-many-instance-attributes
    """Normalized specification shared by batch jobs and subscription runs."""

    job_type: str = "history_pull"
    chat_id: str = ""
    chat_title: str = ""
    source_topic_id: int = 0
    source_topic_title: str = ""
    kind: str = "download"  # download | forward | both
    upload_telegram_chat_id: Optional[str] = None
    target_topic_id: int = 0
    has_protected_content: bool = False
    start_date: Optional[str] = None
    end_date: Optional[str] = None
    timezone: str = "UTC"
    start_ts: Optional[float] = None
    end_ts: Optional[float] = None
    hashtags: list[str] = field(default_factory=list)
    tag_mode: str = "any"
    include_album: bool = True
    media_filter: dict[str, Any] = field(default_factory=dict)
    ad_policy: dict[str, Any] = field(default_factory=dict)
    custom_filter: str = ""
    dedup_enabled: bool = True
    re_download_if_deleted: bool = False
    limit: int = 0
    min_id: int = 0
    max_id: int = 0
    subscription_id: Optional[str] = None
    initial_sync: str = "new_only"
    initial_lookback: str = ""

    def resolved_timestamps(self) -> tuple[Optional[float], Optional[float]]:
        """Resolve UTC epoch bounds from explicit timestamps or date strings."""
        start = self.start_ts
        if start is None and self.start_date:
            start = parse_date_to_epoch(
                self.start_date, tz_name=self.timezone, end_of_day=False
            )
        end = self.end_ts
        if end is None and self.end_date:
            end = parse_date_to_epoch(
                self.end_date, tz_name=self.timezone, end_of_day=True
            )
        return start, end

    def to_dict(self) -> dict[str, Any]:
        """Serialize spec into JSON-safe dict for sync_jobs.spec_json."""
        return {
            "job_type": self.job_type,
            "chat_id": str(self.chat_id),
            "chat_title": str(self.chat_title),
            "source_topic_id": int(self.source_topic_id or 0),
            "source_topic_title": str(self.source_topic_title),
            "kind": self.kind,
            "upload_telegram_chat_id": self.upload_telegram_chat_id,
            "target_topic_id": int(self.target_topic_id or 0),
            "has_protected_content": bool(self.has_protected_content),
            "start_date": self.start_date,
            "end_date": self.end_date,
            "timezone": self.timezone,
            "start_ts": self.start_ts,
            "end_ts": self.end_ts,
            "hashtags": list(self.hashtags),
            "tag_mode": self.tag_mode,
            "include_album": bool(self.include_album),
            "media_filter": dict(self.media_filter),
            "ad_policy": dict(self.ad_policy),
            "custom_filter": self.custom_filter,
            "dedup_enabled": bool(self.dedup_enabled),
            "re_download_if_deleted": bool(self.re_download_if_deleted),
            "limit": int(self.limit or 0),
            "min_id": int(self.min_id or 0),
            "max_id": int(self.max_id or 0),
            "subscription_id": self.subscription_id,
            "initial_sync": self.initial_sync,
            "initial_lookback": self.initial_lookback,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "SyncSpec":
        """Reconstruct a SyncSpec from persisted dict."""
        return cls(
            job_type=str(raw.get("job_type") or "history_pull"),
            chat_id=str(raw.get("chat_id") or ""),
            chat_title=str(raw.get("chat_title") or ""),
            source_topic_id=int(raw.get("source_topic_id") or 0),
            source_topic_title=str(raw.get("source_topic_title") or ""),
            kind=str(raw.get("kind") or "download"),
            upload_telegram_chat_id=raw.get("upload_telegram_chat_id"),
            target_topic_id=int(raw.get("target_topic_id") or 0),
            has_protected_content=bool(raw.get("has_protected_content", False)),
            start_date=raw.get("start_date"),
            end_date=raw.get("end_date"),
            timezone=str(raw.get("timezone") or "UTC"),
            start_ts=raw.get("start_ts"),
            end_ts=raw.get("end_ts"),
            hashtags=normalize_hashtags(raw.get("hashtags")),
            tag_mode="all" if raw.get("tag_mode") == "all" else "any",
            include_album=bool(raw.get("include_album", True)),
            media_filter=dict(raw.get("media_filter") or {}),
            ad_policy=dict(raw.get("ad_policy") or {}),
            custom_filter=str(raw.get("custom_filter") or ""),
            dedup_enabled=bool(raw.get("dedup_enabled", True)),
            re_download_if_deleted=bool(raw.get("re_download_if_deleted", False)),
            limit=int(raw.get("limit") or 0),
            min_id=int(raw.get("min_id") or 0),
            max_id=int(raw.get("max_id") or 0),
            subscription_id=raw.get("subscription_id"),
            initial_sync=str(raw.get("initial_sync") or "new_only"),
            initial_lookback=str(raw.get("initial_lookback") or ""),
        )


def _new_job_id() -> str:
    """Generate a unique timestamped sync job identifier."""
    return f"job_{int(time.time())}_{secrets.token_hex(4)}"


def _job_from_row(row: Any) -> dict[str, Any]:
    """Convert a SQLite ``sync_jobs`` row into a JSON-friendly dictionary."""
    try:
        spec = json.loads(row["spec_json"] or "{}")
    except (TypeError, ValueError):
        spec = {}
    return {
        "id": str(row["id"]),
        "subscription_id": row["subscription_id"],
        "job_type": str(row["job_type"]),
        "status": str(row["status"]),
        "chat_id": str(row["chat_id"]),
        "chat_title": str(row["chat_title"] or ""),
        "source_topic_id": int(row["source_topic_id"] or 0),
        "spec": spec if isinstance(spec, dict) else {},
        "scanned_count": int(row["scanned_count"] or 0),
        "matched_count": int(row["matched_count"] or 0),
        "queued_count": int(row["queued_count"] or 0),
        "downloaded_count": int(row["downloaded_count"] or 0),
        "forwarded_count": int(row["forwarded_count"] or 0),
        "failed_count": int(row["failed_count"] or 0),
        "skipped_type_count": int(row["skipped_type_count"] or 0),
        "skipped_ad_count": int(row["skipped_ad_count"] or 0),
        "skipped_dup_count": int(row["skipped_dup_count"] or 0),
        "total_bytes": int(row["total_bytes"] or 0),
        "resume_offset_id": int(row["resume_offset_id"] or 0),
        "error": str(row["error"] or ""),
        "created_at": row["created_at"],
        "started_at": row["started_at"],
        "finished_at": row["finished_at"],
        "updated_at": row["updated_at"],
    }


def create_job(spec: SyncSpec, *, job_id: Optional[str] = None) -> dict[str, Any]:
    """Persist a new queued sync job row in SQLite."""
    resolved_id = job_id or _new_job_id()
    now = time.time()
    db = state_db.get_db()
    with db.transaction() as conn:
        conn.execute(
            """
            INSERT INTO sync_jobs (
                id, subscription_id, job_type, status, chat_id, chat_title,
                source_topic_id, spec_json, created_at, updated_at
            ) VALUES (?, ?, ?, 'queued', ?, ?, ?, ?, ?, ?)
            """,
            (
                resolved_id,
                spec.subscription_id,
                spec.job_type if spec.job_type in JOB_TYPES else "history_pull",
                str(spec.chat_id),
                str(spec.chat_title or ""),
                int(spec.source_topic_id or 0),
                json.dumps(spec.to_dict(), ensure_ascii=False),
                now,
                now,
            ),
        )
        row = conn.execute(
            "SELECT * FROM sync_jobs WHERE id = ?", (resolved_id,)
        ).fetchone()
    return _job_from_row(row)


def get_job(job_id: str) -> Optional[dict[str, Any]]:
    """Fetch a single sync job by ID."""
    with state_db.get_db().connect() as conn:
        row = conn.execute("SELECT * FROM sync_jobs WHERE id = ?", (job_id,)).fetchone()
    return _job_from_row(row) if row is not None else None


def list_jobs(
    *,
    status: Optional[str] = None,
    job_type: Optional[str] = None,
    subscription_id: Optional[str] = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    """List sync jobs newest first with optional filters."""
    clauses: list[str] = []
    params: list[Any] = []
    if status:
        clauses.append("status = ?")
        params.append(status)
    if job_type:
        clauses.append("job_type = ?")
        params.append(job_type)
    if subscription_id:
        clauses.append("subscription_id = ?")
        params.append(subscription_id)
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    capped = max(1, min(int(limit or 50), 200))
    sql = f"SELECT * FROM sync_jobs {where} ORDER BY created_at DESC LIMIT ?"
    params.append(capped)
    with state_db.get_db().connect() as conn:
        rows = conn.execute(sql, params).fetchall()
    return [_job_from_row(row) for row in rows]


def update_job_status(
    job_id: str,
    status: str,
    *,
    error: Optional[str] = None,
    started_at: Optional[float] = None,
    finished_at: Optional[float] = None,
) -> None:
    """Update a job's status and timestamps."""
    now = time.time()
    fields = ["status = ?", "updated_at = ?"]
    params: list[Any] = [status, now]
    if error is not None:
        fields.append("error = ?")
        params.append(str(error))
    if started_at is not None:
        fields.append("started_at = ?")
        params.append(started_at)
    if finished_at is not None:
        fields.append("finished_at = ?")
        params.append(finished_at)
    params.append(job_id)
    with state_db.get_db().transaction() as conn:
        conn.execute(f"UPDATE sync_jobs SET {', '.join(fields)} WHERE id = ?", params)


def increment_job_counters(job_id: str, **deltas: int) -> None:
    """Atomically increment one or more numeric counter columns on sync_jobs."""
    allowed = {
        "scanned_count",
        "matched_count",
        "queued_count",
        "downloaded_count",
        "forwarded_count",
        "failed_count",
        "skipped_type_count",
        "skipped_ad_count",
        "skipped_dup_count",
        "total_bytes",
    }
    sets: list[str] = ["updated_at = ?"]
    params: list[Any] = [time.time()]
    for key, val in deltas.items():
        if key in allowed and val:
            sets.append(f"{key} = {key} + ?")
            params.append(int(val))
    if len(sets) == 1:
        return
    params.append(job_id)
    with state_db.get_db().transaction() as conn:
        conn.execute(f"UPDATE sync_jobs SET {', '.join(sets)} WHERE id = ?", params)


def record_job_item(  # pylint: disable=too-many-arguments
    job_id: str,
    chat_id: Any,
    message_id: int,
    *,
    media_group_id: str = "",
    file_unique_id: str = "",
    status: str,
    skip_reason: str = "",
    ad_score: int = 0,
    ad_rules: Optional[list[dict[str, Any]]] = None,
    file_name: str = "",
    file_path: str = "",
    size_bytes: int = 0,
    error: str = "",
) -> None:
    """Upsert per-message outcome diagnostics into ``job_items``."""
    now = time.time()
    with state_db.get_db().transaction() as conn:
        conn.execute(
            """
            INSERT INTO job_items (
                job_id, chat_id, message_id, media_group_id, file_unique_id,
                status, skip_reason, ad_score, ad_rules_json,
                file_name, file_path, size_bytes, error, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(job_id, chat_id, message_id) DO UPDATE SET
                file_unique_id = CASE
                    WHEN excluded.file_unique_id != '' THEN excluded.file_unique_id
                    ELSE job_items.file_unique_id
                END,
                status = excluded.status,
                skip_reason = excluded.skip_reason,
                ad_score = excluded.ad_score,
                ad_rules_json = excluded.ad_rules_json,
                file_name = CASE
                    WHEN excluded.file_name != '' THEN excluded.file_name
                    ELSE job_items.file_name
                END,
                file_path = CASE
                    WHEN excluded.file_path != '' THEN excluded.file_path
                    ELSE job_items.file_path
                END,
                size_bytes = CASE
                    WHEN excluded.size_bytes > 0 THEN excluded.size_bytes
                    ELSE job_items.size_bytes
                END,
                error = excluded.error,
                updated_at = excluded.updated_at
            """,
            (
                job_id,
                str(chat_id),
                int(message_id),
                str(media_group_id or ""),
                str(file_unique_id or ""),
                status,
                str(skip_reason or ""),
                int(ad_score or 0),
                json.dumps(ad_rules or [], ensure_ascii=False),
                str(file_name or ""),
                str(file_path or ""),
                max(int(size_bytes or 0), 0),
                str(error or ""),
                now,
            ),
        )


def list_job_items(
    job_id: str,
    *,
    status: Optional[str] = None,
    limit: int = 100,
) -> list[dict[str, Any]]:
    """Return persisted per-item diagnostics for a sync job."""
    params: list[Any] = [job_id]
    where = "job_id = ?"
    if status:
        where += " AND status = ?"
        params.append(status)
    params.append(max(1, min(int(limit or 100), 500)))
    with state_db.get_db().connect() as conn:
        rows = conn.execute(
            f"SELECT * FROM job_items WHERE {where} ORDER BY updated_at DESC LIMIT ?",
            params,
        ).fetchall()
    items: list[dict[str, Any]] = []
    for row in rows:
        try:
            rules = json.loads(row["ad_rules_json"] or "[]")
        except (TypeError, ValueError):
            rules = []
        items.append(
            {
                "job_id": row["job_id"],
                "chat_id": row["chat_id"],
                "message_id": int(row["message_id"]),
                "media_group_id": row["media_group_id"],
                "file_unique_id": row["file_unique_id"],
                "status": row["status"],
                "skip_reason": row["skip_reason"],
                "ad_score": int(row["ad_score"] or 0),
                "ad_rules": rules if isinstance(rules, list) else [],
                "file_name": row["file_name"],
                "file_path": row["file_path"],
                "size_bytes": int(row["size_bytes"] or 0),
                "error": row["error"],
                "updated_at": row["updated_at"],
            }
        )
    return items


def delete_job(job_id: str) -> bool:
    """Cancel if active and remove a job row and its cascading job_items."""
    cancel_job(job_id)
    with state_db.get_db().transaction() as conn:
        cur = conn.execute("DELETE FROM sync_jobs WHERE id = ?", (job_id,))
        return bool(cur.rowcount)


def active_job_count() -> int:
    """Return the number of active or reserved concurrent sync jobs."""
    with _runtime_lock:
        return len(set(_active_nodes.keys()) | _reserved_job_slots)


def try_reserve_job_slot(slot_key: str) -> bool:
    """Atomically reserve one sync-job concurrency slot, or return False if full."""
    with _runtime_lock:
        if (
            len(set(_active_nodes.keys()) | _reserved_job_slots)
            >= MAX_CONCURRENT_SYNC_JOBS
        ):
            return False
        _reserved_job_slots.add(slot_key)
        return True


def release_job_slot(slot_key: str) -> None:
    """Release a previously reserved sync-job slot."""
    with _runtime_lock:
        _reserved_job_slots.discard(slot_key)


def register_job_runtime(job_id: str, node: TaskNode, task: Optional[asyncio.Task]):
    """Track an active job's TaskNode and asyncio Task for control calls."""
    with _runtime_lock:
        _reserved_job_slots.discard(job_id)
        _active_nodes[job_id] = node
        if task is not None:
            _active_tasks[job_id] = task


def unregister_job_runtime(job_id: str) -> None:
    """Remove runtime tracking handles after a job terminates."""
    with _runtime_lock:
        _reserved_job_slots.discard(job_id)
        _active_nodes.pop(job_id, None)
        _active_tasks.pop(job_id, None)


def cancel_job(job_id: str) -> bool:
    """Stop an active job or mark a queued/paused job cancelled safely."""
    with _runtime_lock:
        node = _active_nodes.get(job_id)
        task = _active_tasks.get(job_id)
    if node is not None:
        node.stop_transmission()
    if task is not None and not task.done():
        try:
            task_loop = task.get_loop()
            running_loop: Optional[asyncio.AbstractEventLoop]
            try:
                running_loop = asyncio.get_running_loop()
            except RuntimeError:
                running_loop = None
            if running_loop is task_loop:
                task.cancel()
            else:
                task_loop.call_soon_threadsafe(task.cancel)
        except RuntimeError:
            pass
    existing = get_job(job_id)
    if existing is None:
        return False
    if existing["status"] in ACTIVE_JOB_STATUSES:
        update_job_status(job_id, "cancelled", finished_at=time.time())
    return True


def mark_interrupted_jobs() -> int:
    """Mark jobs left in ``running`` state by a crash as ``partial``."""
    now = time.time()
    with state_db.get_db().transaction() as conn:
        cur = conn.execute(
            """
            UPDATE sync_jobs
            SET status = 'partial', error = 'interrupted by restart',
                finished_at = ?, updated_at = ?
            WHERE status = 'running'
            """,
            (now, now),
        )
        return max(int(cur.rowcount or 0), 0)


def _resolve_policies(
    app: Application, spec: SyncSpec
) -> tuple[MediaFilterPolicy, AdFilterPolicy]:
    """Resolve effective media and ad policies for a sync spec."""
    media_policy = (
        MediaFilterPolicy.from_dict(spec.media_filter)
        if spec.media_filter
        else app.get_media_policy()
    )
    ad_policy = (
        AdFilterPolicy.from_dict(spec.ad_policy).merge_legacy_keywords(
            app.filter_advertisement_list
        )
        if spec.ad_policy
        else app.get_ad_policy()
    )
    return media_policy, ad_policy


def _eval_custom_expr(expr: str, message: Any, raw_caption: str) -> bool:
    """Evaluate a legacy PLY filter expression reusing one locked Filter."""
    if not expr:
        return True
    meta = MetaData()
    set_meta_data(meta, message, raw_caption)
    try:
        with _filter_lock:
            _shared_filter.set_meta_data(meta)
            return bool(_shared_filter.exec(expr))
    except Exception as exc:
        logger.warning(f"Custom filter evaluation failed for {expr!r}: {exc}")
        return False


def _coerce_chat_id(raw_chat_id: Any) -> Any:
    """Convert numeric string chat IDs back to int while preserving usernames."""
    text = str(raw_chat_id or "").strip()
    if text and (text.isdigit() or (text.startswith("-") and text[1:].isdigit())):
        return int(text)
    return text


def _message_display_name(message: Any, hide_file_name: bool) -> str:
    """Return a display filename honoring hide_file_name redaction."""
    kind, obj = resolve_media_info(message)
    if not obj:
        return ""
    ext = resolve_file_extension(obj, kind or "")
    if hide_file_name:
        return f"****.{ext}" if ext else "****"
    return str(getattr(obj, "file_name", None) or f"{message.id}.{ext or 'bin'}")


def _evaluate_single_message(
    app: Application,
    spec: SyncSpec,
    message: Any,
    *,
    raw_caption: str,
    media_policy: MediaFilterPolicy,
    ad_policy: AdFilterPolicy,
    scope: str,
    record_dup_hit: bool,
) -> tuple[str, dict[str, Any]]:
    """Classify one message as queued/skipped_type/skipped_ad/skipped_dup."""
    media_decision = evaluate_message_media(
        message, media_policy, global_media_types=app.media_types
    )
    file_uid = dedup.extract_file_unique_id(message)
    info: dict[str, Any] = {
        "file_unique_id": file_uid,
        "media_type": media_decision.media_type,
        "extension": media_decision.extension,
        "category": media_decision.category or "other",
        "size_bytes": media_decision.size_bytes,
        "ad_decision": AdDecision(matched=False),
        "skip_reason": "",
    }
    if not media_decision.allowed:
        info["skip_reason"] = media_decision.reason or "type_excluded"
        return "skipped_type", info

    ad_decision = evaluate_message_ad(message, ad_policy, caption_override=raw_caption)
    info["ad_decision"] = ad_decision
    if ad_decision.matched and ad_decision.action == "skip":
        info["skip_reason"] = f"ad:{ad_decision.primary_rule}"
        return "skipped_ad", info

    if spec.custom_filter and not _eval_custom_expr(
        spec.custom_filter, message, raw_caption
    ):
        info["skip_reason"] = "custom_filter"
        return "skipped_type", info

    if spec.dedup_enabled and file_uid:
        dup_row = dedup.check_duplicate(
            scope,
            file_uid,
            re_download_if_deleted=spec.re_download_if_deleted,
            record_hit=record_dup_hit,
        )
        if dup_row is not None:
            info["skip_reason"] = "duplicate_file_unique_id"
            return "skipped_dup", info

    return "matched", info


async def _iter_with_ordered_albums(source_iter: Any):
    """Buffer contiguous ``media_group_id`` runs and yield each album ascending by ID.

    Reverse history scans yield newest-to-oldest (e.g. 103, 102, 101), while
    album captions and ad disclosures live on the earliest message (101).
    Yielding contiguous album runs in ascending ID order ensures caption
    inheritance and album-level ad suppression always see the head item first.
    """
    buf: list[Any] = []
    buf_gid: Optional[str] = None
    async for msg in source_iter:
        gid = str(getattr(msg, "media_group_id", None) or "")
        if gid:
            if buf_gid == gid:
                buf.append(msg)
                continue
            if buf:
                buf.sort(key=lambda m: int(getattr(m, "id", 0) or 0))
                for item in buf:
                    yield item
                buf = []
            buf_gid = gid
            buf.append(msg)
        else:
            if buf:
                buf.sort(key=lambda m: int(getattr(m, "id", 0) or 0))
                for item in buf:
                    yield item
                buf = []
                buf_gid = None
            yield msg
    if buf:
        buf.sort(key=lambda m: int(getattr(m, "id", 0) or 0))
        for item in buf:
            yield item


async def preview_history(  # pylint: disable=too-many-locals
    client: Any,
    app: Application,
    spec: SyncSpec,
    *,
    max_scan: int = 200,
) -> dict[str, Any]:
    """Dry-run scan returning match counts, size estimate, and skip reasons."""
    chat_id = _coerce_chat_id(spec.chat_id)
    start_ts, end_ts = spec.resolved_timestamps()
    media_policy, ad_policy = _resolve_policies(app, spec)
    scope = (
        dedup.forward_scope(spec.upload_telegram_chat_id)
        if spec.kind == "forward" and spec.upload_telegram_chat_id
        else dedup.LOCAL_SCOPE
    )
    hide_names = bool(getattr(app, "hide_file_name", False))
    scanned = 0
    matched = 0
    estimated_bytes = 0
    skipped_type = 0
    skipped_ad = 0
    skipped_dup = 0
    by_category: dict[str, int] = {}
    samples: list[dict[str, Any]] = []
    truncated = False
    seen_ids: set[int] = set()
    local_captions: dict[str, str] = {}
    local_album_ads: dict[str, AdDecision] = {}

    async for message in _iter_with_ordered_albums(
        iter_history_messages(
            client,
            chat_id,
            start_ts=start_ts,
            end_ts=end_ts,
            hashtags=spec.hashtags,
            tag_mode=spec.tag_mode,
            source_topic_id=spec.source_topic_id,
            min_id=spec.min_id,
            max_id=spec.max_id,
            media_policy=media_policy if not spec.include_album else None,
            limit=max_scan + 1,
        )
    ):
        msg_id = int(getattr(message, "id", 0) or 0)
        if msg_id in seen_ids:
            continue
        seen_ids.add(msg_id)
        if scanned >= max_scan:
            truncated = True
            break
        scanned += 1
        raw_caption = getattr(message, "caption", None) or ""
        group_key = str(getattr(message, "media_group_id", None) or "")
        if raw_caption:
            if group_key:
                local_captions[group_key] = raw_caption
        elif group_key:
            raw_caption = local_captions.get(group_key, "")

        verdict, info = _evaluate_single_message(
            app,
            spec,
            message,
            raw_caption=raw_caption,
            media_policy=media_policy,
            ad_policy=ad_policy,
            scope=scope,
            record_dup_hit=False,
        )
        if verdict == "skipped_ad" and group_key:
            local_album_ads[group_key] = info["ad_decision"]
        elif (
            verdict == "matched"
            and group_key
            and not getattr(message, "caption", None)
            and group_key in local_album_ads
        ):
            cached_ad = local_album_ads[group_key]
            if cached_ad.matched and cached_ad.action == "skip":
                verdict = "skipped_ad"
                info["skip_reason"] = f"ad:{cached_ad.primary_rule}"
                info["ad_decision"] = cached_ad
        if verdict == "matched":
            matched += 1
            estimated_bytes += int(info["size_bytes"])
            cat = str(
                info["category"]
                or infer_category(info["extension"], info["media_type"])
            )
            by_category[cat] = by_category.get(cat, 0) + 1
        elif verdict == "skipped_type":
            skipped_type += 1
        elif verdict == "skipped_ad":
            skipped_ad += 1
        elif verdict == "skipped_dup":
            skipped_dup += 1

        if len(samples) < 20:
            ad_dec: AdDecision = info["ad_decision"]
            samples.append(
                {
                    "message_id": msg_id,
                    "date": message_timestamp(message),
                    "file_name": _message_display_name(message, hide_names),
                    "category": info["category"],
                    "extension": info["extension"],
                    "size_bytes": int(info["size_bytes"]),
                    "verdict": verdict,
                    "skip_reason": info["skip_reason"],
                    "ad_score": ad_dec.score,
                    "ad_reasons": [r.to_dict() for r in ad_dec.reasons],
                }
            )

    return {
        "scanned_count": scanned,
        "matched_count": matched,
        "estimated_bytes": estimated_bytes,
        "by_category": by_category,
        "skipped_type": skipped_type,
        "skipped_ad": skipped_ad,
        "skipped_dup": skipped_dup,
        "truncated": truncated,
        "samples": samples,
    }


def _safe_record_job_item(*args: Any, **kwargs: Any) -> None:
    """Persist a job item, ignoring FK errors if the parent job was deleted."""
    try:
        record_job_item(*args, **kwargs)
    except sqlite3.IntegrityError:
        pass


async def _wait_for_queue_backpressure(node: TaskNode) -> None:
    """Apply soft queue backpressure when download workers are active."""
    md = sys.modules.get("media_downloader")
    wait_fn = (
        getattr(md, "_wait_for_scan_queue_capacity", None) if md is not None else None
    )
    if callable(wait_fn):
        await wait_fn(node)


def _make_completion_callback(  # pylint: disable=too-many-arguments
    job_id: str,
    scope: str,
    spec: SyncSpec,
    uid_by_msg: dict[int, str],
    failed_ids: set[int],
    paused_ids: set[int],
    pending_ids: set[int],
    all_done_event: asyncio.Event,
    queued_inflight: dict[int, str],
    *,
    preserve_uid_on_success: bool = False,
) -> Callable[..., None]:
    """Build the worker completion hook updating job items and dedup state."""

    def _on_done(
        node: TaskNode,
        message: Any,
        download_status: DownloadStatus,
        *,
        file_name: str = "",
        file_size: int = 0,
        skip_reason: str = "",
        error: str = "",
    ) -> None:
        msg_id = int(getattr(message, "id", 0) or 0)
        keep_uid = (
            preserve_uid_on_success
            and download_status is DownloadStatus.SuccessDownload
        )
        stored_uid = (
            uid_by_msg.get(msg_id, "") if keep_uid else uid_by_msg.pop(msg_id, "")
        )
        file_uid = (
            queued_inflight.pop(msg_id, "")
            or stored_uid
            or dedup.extract_file_unique_id(message)
        )
        media_type, _ = resolve_media_info(message)
        if spec.dedup_enabled and file_uid:
            dedup.release_inflight(scope, file_uid)
        if download_status is DownloadStatus.SuccessDownload:
            if spec.dedup_enabled and file_uid:
                dedup.record_media(
                    scope,
                    file_uid,
                    chat_id=node.chat_id,
                    message_id=msg_id,
                    file_name=file_name,
                    file_path=file_name,
                    size_bytes=file_size,
                    media_type=media_type or "",
                    status="present",
                )
            increment_job_counters(
                job_id, downloaded_count=1, total_bytes=max(int(file_size or 0), 0)
            )
            _safe_record_job_item(
                job_id,
                node.chat_id,
                msg_id,
                file_unique_id=file_uid,
                status="completed",
                file_name=file_name,
                file_path=file_name,
                size_bytes=file_size,
            )
        elif download_status is DownloadStatus.FailedDownload:
            failed_ids.add(msg_id)
            increment_job_counters(job_id, failed_count=1)
            _safe_record_job_item(
                job_id,
                node.chat_id,
                msg_id,
                file_unique_id=file_uid,
                status="failed",
                error=error or "download failed",
            )
        elif download_status is DownloadStatus.Paused:
            paused_ids.add(msg_id)
            _safe_record_job_item(
                job_id,
                node.chat_id,
                msg_id,
                file_unique_id=file_uid,
                status="paused",
                skip_reason=skip_reason or "paused",
            )
        else:
            increment_job_counters(job_id, skipped_type_count=1)
            _safe_record_job_item(
                job_id,
                node.chat_id,
                msg_id,
                file_unique_id=file_uid,
                status="skipped",
                skip_reason=skip_reason or "skipped",
            )
        pending_ids.discard(msg_id)
        if not pending_ids:
            all_done_event.set()

    return _on_done


async def _expand_album_if_needed(
    client: Any,
    chat_id: Any,
    message: Any,
    spec: SyncSpec,
    seen_ids: set[int],
    *,
    node: Any = None,
) -> list[Any]:
    """Expand hashtag-matched album messages into all unseen sibling items."""
    group_id = getattr(message, "media_group_id", None)
    if not (spec.include_album and group_id and spec.hashtags):
        return [message]
    try:
        album = await get_media_group_with_retry(
            client, chat_id, int(message.id), 2, 5, node=node
        )
    except Exception as exc:
        logger.debug(f"Album expand failed for {chat_id}:{message.id}: {exc}")
        return [message]
    if not album:
        return [message]
    expanded = []
    for item in album:
        item_id = int(getattr(item, "id", 0) or 0)
        if item_id and item_id not in seen_ids:
            expanded.append(item)
    if expanded:
        expanded.sort(key=lambda m: int(getattr(m, "id", 0) or 0))
    return expanded or [message]


# pylint: disable=too-many-locals,too-many-branches,too-many-statements,too-many-nested-blocks
async def execute_sync_job(
    client: Any,
    app: Application,
    job_id: str,
    spec: SyncSpec,
    *,
    add_download_fn: Callable[..., Any],
    forward_fn: Optional[Callable[..., Any]] = None,
    incremental: bool = False,
    last_seen_message_id: int = 0,
    node: Optional[TaskNode] = None,
    wait_for_downloads: bool = False,
) -> dict[str, Any]:
    """Run one batch pull or subscription sync job and return execution summary."""
    chat_id = _coerce_chat_id(spec.chat_id)
    media_policy, ad_policy = _resolve_policies(app, spec)
    scope = (
        dedup.forward_scope(spec.upload_telegram_chat_id)
        if spec.kind == "forward" and spec.upload_telegram_chat_id
        else dedup.LOCAL_SCOPE
    )
    upload_chat_id = (
        _coerce_chat_id(spec.upload_telegram_chat_id)
        if spec.upload_telegram_chat_id
        else None
    )
    task_type = (
        TaskType.Forward
        if spec.kind == "forward"
        else (
            TaskType.ListenForward
            if spec.job_type == "listen_forward"
            else TaskType.Download
        )
    )
    active_node = node or TaskNode(
        chat_id=chat_id,
        upload_telegram_chat_id=upload_chat_id,
        has_protected_content=spec.has_protected_content,
        download_filter=spec.custom_filter or None,
        task_type=task_type,
        topic_id=spec.target_topic_id,
        topic_title=spec.source_topic_title or None,
    )
    active_node.job_id = job_id
    active_node.subscription_id = spec.subscription_id
    active_node.skip_cursor_update = True
    active_node.dedup_scope = scope
    active_node.re_download_if_deleted = spec.re_download_if_deleted
    active_node.ad_policy_override = ad_policy.to_dict()
    active_node.media_filter_override = media_policy.to_dict()
    active_node.chat_title = spec.chat_title or str(chat_id)
    active_node.task_source = spec.job_type
    active_node.keep_local_file = spec.kind == "both"

    uid_by_msg: dict[int, str] = {}
    failed_ids: set[int] = set()
    paused_ids: set[int] = set()
    pending_ids: set[int] = set()
    all_done_event = asyncio.Event()
    all_done_event.set()
    queued_inflight: dict[int, str] = {}
    has_forward_cb = bool(
        spec.upload_telegram_chat_id
        and (
            spec.kind == "both"
            or (spec.kind == "forward" and spec.has_protected_content)
        )
    )
    active_node.job_completion_callback = _make_completion_callback(
        job_id,
        scope,
        spec,
        uid_by_msg,
        failed_ids,
        paused_ids,
        pending_ids,
        all_done_event,
        queued_inflight,
        preserve_uid_on_success=has_forward_cb,
    )
    if has_forward_cb:
        fwd_scope = dedup.forward_scope(spec.upload_telegram_chat_id)

        def _on_forward_done(_node: TaskNode, message: Any, fwd_status: Any) -> None:
            msg_id = int(getattr(message, "id", 0) or 0)
            file_uid = uid_by_msg.pop(msg_id, "") or dedup.extract_file_unique_id(
                message
            )
            status_name = getattr(fwd_status, "name", None)
            if status_name == "FailedForward":
                failed_ids.add(msg_id)
                increment_job_counters(job_id, failed_count=1)
                return
            if fwd_status is None or status_name == "SkipForward":
                return
            if spec.dedup_enabled and file_uid:
                media_type, _ = resolve_media_info(message)
                dedup.record_media(
                    fwd_scope,
                    file_uid,
                    chat_id=_node.chat_id,
                    message_id=msg_id,
                    media_type=media_type or "",
                    status="forwarded",
                )
            increment_job_counters(job_id, forwarded_count=1)

        active_node.forward_completion_callback = _on_forward_done

    update_job_status(job_id, "running", started_at=time.time())
    register_job_runtime(job_id, active_node, asyncio.current_task())
    high_water = int(last_seen_message_id or 0)
    orig_high_water = high_water
    seen_ids: set[int] = set()
    inflight_held: list[str] = []
    final_status = "completed"
    final_error = ""

    try:
        if incremental and high_water == 0:
            latest_id = await fetch_latest_message_id(
                client, chat_id, source_topic_id=spec.source_topic_id, node=active_node
            )
            high_water = max(high_water, latest_id)
            update_job_status(job_id, "completed", finished_at=time.time())
            return {
                "status": "completed",
                "last_seen_message_id": high_water,
                "failed_ids": [],
            }

        if incremental:
            source_iter = iter_incremental_messages(
                client,
                chat_id,
                last_seen_message_id=high_water,
                source_topic_id=spec.source_topic_id,
                limit=spec.limit or 100,
                node=active_node,
            )
        else:
            start_ts, end_ts = spec.resolved_timestamps()
            source_iter = iter_history_messages(
                client,
                chat_id,
                start_ts=start_ts,
                end_ts=end_ts,
                hashtags=spec.hashtags,
                tag_mode=spec.tag_mode,
                source_topic_id=spec.source_topic_id,
                min_id=spec.min_id,
                max_id=spec.max_id,
                media_policy=media_policy if not spec.include_album else None,
                limit=spec.limit,
                node=active_node,
            )

        async for message in _iter_with_ordered_albums(source_iter):
            if active_node.is_stop_transmission:
                final_status = "cancelled"
                break
            base_id = int(getattr(message, "id", 0) or 0)
            if base_id in seen_ids:
                continue

            base_caption = getattr(message, "caption", None) or ""
            group_id = getattr(message, "media_group_id", None)
            if base_caption:
                app.set_caption_name(chat_id, group_id, base_caption)
                app.set_caption_entities(
                    chat_id, group_id, getattr(message, "caption_entities", None)
                )
            else:
                base_caption = app.get_caption_name(chat_id, group_id) or ""

            if (
                incremental
                and spec.hashtags
                and not message_matches_hashtags(
                    message, spec.hashtags, spec.tag_mode, caption_override=base_caption
                )
            ):
                high_water = max(high_water, base_id)
                continue

            batch_messages = await _expand_album_if_needed(
                client, chat_id, message, spec, seen_ids, node=active_node
            )
            for item in batch_messages:
                if active_node.is_stop_transmission:
                    final_status = "cancelled"
                    break
                msg_id = int(getattr(item, "id", 0) or 0)
                if msg_id in seen_ids:
                    continue
                seen_ids.add(msg_id)
                high_water = max(high_water, msg_id)
                increment_job_counters(job_id, scanned_count=1)

                raw_caption = getattr(item, "caption", None) or base_caption
                item_group = getattr(item, "media_group_id", None)
                album_cache_key = getattr(getattr(item, "chat", None), "id", None)
                if album_cache_key is None:
                    album_cache_key = chat_id
                if raw_caption:
                    app.set_caption_name(chat_id, item_group, raw_caption)

                verdict, info = _evaluate_single_message(
                    app,
                    spec,
                    item,
                    raw_caption=raw_caption,
                    media_policy=media_policy,
                    ad_policy=ad_policy,
                    scope=scope,
                    record_dup_hit=True,
                )
                file_uid = str(info["file_unique_id"] or "")
                ad_dec: AdDecision = info["ad_decision"]

                if verdict == "skipped_type":
                    increment_job_counters(job_id, skipped_type_count=1)
                    _safe_record_job_item(
                        job_id,
                        chat_id,
                        msg_id,
                        media_group_id=str(item_group or ""),
                        file_unique_id=file_uid,
                        status="skipped",
                        skip_reason=info["skip_reason"],
                    )
                    continue
                if verdict == "skipped_ad":
                    app.album_ad_cache.set(album_cache_key, item_group, ad_dec)
                    increment_job_counters(job_id, skipped_ad_count=1)
                    _safe_record_job_item(
                        job_id,
                        chat_id,
                        msg_id,
                        media_group_id=str(item_group or ""),
                        file_unique_id=file_uid,
                        status="skipped",
                        skip_reason=info["skip_reason"],
                        ad_score=ad_dec.score,
                        ad_rules=[r.to_dict() for r in ad_dec.reasons],
                    )
                    continue
                if verdict == "skipped_dup":
                    increment_job_counters(job_id, skipped_dup_count=1)
                    _safe_record_job_item(
                        job_id,
                        chat_id,
                        msg_id,
                        media_group_id=str(item_group or ""),
                        file_unique_id=file_uid,
                        status="skipped",
                        skip_reason=info["skip_reason"],
                    )
                    continue

                # Check cached album-level ad rejection for captionless siblings.
                cached_ad = app.album_ad_cache.get(album_cache_key, item_group)
                if (
                    cached_ad is not None
                    and cached_ad.matched
                    and cached_ad.action == "skip"
                    and not getattr(item, "caption", None)
                ):
                    increment_job_counters(job_id, skipped_ad_count=1)
                    _safe_record_job_item(
                        job_id,
                        chat_id,
                        msg_id,
                        media_group_id=str(item_group or ""),
                        file_unique_id=file_uid,
                        status="skipped",
                        skip_reason=f"ad:{cached_ad.primary_rule}",
                        ad_score=cached_ad.score,
                        ad_rules=[r.to_dict() for r in cached_ad.reasons],
                    )
                    continue

                if spec.dedup_enabled and file_uid:
                    if not dedup.acquire_inflight(scope, file_uid):
                        increment_job_counters(job_id, skipped_dup_count=1)
                        _safe_record_job_item(
                            job_id,
                            chat_id,
                            msg_id,
                            media_group_id=str(item_group or ""),
                            file_unique_id=file_uid,
                            status="skipped",
                            skip_reason="duplicate_inflight",
                        )
                        continue
                    inflight_held.append(file_uid)

                increment_job_counters(job_id, matched_count=1)

                if (
                    spec.kind == "forward"
                    and not spec.has_protected_content
                    and callable(forward_fn)
                ):
                    try:
                        fwd_res = await forward_fn(active_node, item)
                        if (
                            fwd_res is not None
                            and getattr(fwd_res, "name", None) == "FailedForward"
                        ):
                            failed_ids.add(msg_id)
                            increment_job_counters(job_id, failed_count=1)
                            _safe_record_job_item(
                                job_id,
                                chat_id,
                                msg_id,
                                media_group_id=str(item_group or ""),
                                file_unique_id=file_uid,
                                status="failed",
                                error="forward failed",
                            )
                        elif (
                            fwd_res is not None
                            and getattr(fwd_res, "name", None) == "SkipForward"
                        ):
                            increment_job_counters(job_id, skipped_type_count=1)
                            _safe_record_job_item(
                                job_id,
                                chat_id,
                                msg_id,
                                media_group_id=str(item_group or ""),
                                file_unique_id=file_uid,
                                status="skipped",
                                skip_reason="forward_skipped",
                            )
                        else:
                            if spec.dedup_enabled and file_uid:
                                dedup.record_media(
                                    scope,
                                    file_uid,
                                    chat_id=chat_id,
                                    message_id=msg_id,
                                    media_type=info["media_type"],
                                    status="forwarded",
                                )
                            increment_job_counters(job_id, forwarded_count=1)
                            _safe_record_job_item(
                                job_id,
                                chat_id,
                                msg_id,
                                media_group_id=str(item_group or ""),
                                file_unique_id=file_uid,
                                status="completed",
                            )
                    except Exception as exc:
                        failed_ids.add(msg_id)
                        increment_job_counters(job_id, failed_count=1)
                        _safe_record_job_item(
                            job_id,
                            chat_id,
                            msg_id,
                            media_group_id=str(item_group or ""),
                            file_unique_id=file_uid,
                            status="failed",
                            error=str(exc),
                        )
                    finally:
                        if spec.dedup_enabled and file_uid:
                            dedup.release_inflight(scope, file_uid)
                            if file_uid in inflight_held:
                                inflight_held.remove(file_uid)
                else:
                    await _wait_for_queue_backpressure(active_node)
                    if active_node.is_stop_transmission:
                        if spec.dedup_enabled and file_uid:
                            dedup.release_inflight(scope, file_uid)
                            if file_uid in inflight_held:
                                inflight_held.remove(file_uid)
                        final_status = "cancelled"
                        break
                    if file_uid:
                        uid_by_msg[msg_id] = file_uid
                    if wait_for_downloads:
                        pending_ids.add(msg_id)
                        all_done_event.clear()
                    added = await add_download_fn(item, active_node)
                    if added:
                        if spec.dedup_enabled and file_uid:
                            queued_inflight[msg_id] = file_uid
                            if file_uid in inflight_held:
                                inflight_held.remove(file_uid)
                        increment_job_counters(job_id, queued_count=1)
                        _safe_record_job_item(
                            job_id,
                            chat_id,
                            msg_id,
                            media_group_id=str(item_group or ""),
                            file_unique_id=file_uid,
                            status="queued",
                        )
                    else:
                        uid_by_msg.pop(msg_id, None)
                        pending_ids.discard(msg_id)
                        if not pending_ids:
                            all_done_event.set()
                        if spec.dedup_enabled and file_uid:
                            dedup.release_inflight(scope, file_uid)
                            if file_uid in inflight_held:
                                inflight_held.remove(file_uid)
                        skip_reasons = getattr(active_node, "skip_reasons", None)
                        if isinstance(skip_reasons, dict) and msg_id in skip_reasons:
                            reason = str(skip_reasons.pop(msg_id) or "skipped")
                        else:
                            reason = str(
                                getattr(active_node, "last_skip_reason", "")
                                or "skipped"
                            )
                        if reason.startswith("ad") or reason == "advertisement":
                            increment_job_counters(job_id, skipped_ad_count=1)
                        elif "dup" in reason:
                            increment_job_counters(job_id, skipped_dup_count=1)
                        else:
                            increment_job_counters(job_id, skipped_type_count=1)
                        _safe_record_job_item(
                            job_id,
                            chat_id,
                            msg_id,
                            media_group_id=str(item_group or ""),
                            file_unique_id=file_uid,
                            status="skipped",
                            skip_reason=reason,
                        )

        active_node.is_running = True
        if wait_for_downloads and pending_ids:
            while pending_ids and not active_node.is_stop_transmission:
                try:
                    await asyncio.wait_for(all_done_event.wait(), timeout=1.0)
                    break
                except asyncio.TimeoutError:
                    if getattr(app, "is_running", True) is False:
                        break
                    continue
        if final_status == "completed":
            if failed_ids:
                final_status = "partial"
            elif paused_ids:
                final_status = "paused"
    except asyncio.CancelledError:
        final_status = "cancelled"
        raise
    except Exception as exc:
        logger.exception(f"Sync job {job_id} failed: {exc}")
        final_status = "failed"
        final_error = str(exc)
    finally:
        if spec.dedup_enabled:
            for file_uid in inflight_held:
                dedup.release_inflight(scope, file_uid)
            for file_uid in list(queued_inflight.values()):
                dedup.release_inflight(scope, file_uid)
        inflight_held.clear()
        seen_ids.clear()
        if wait_for_downloads or final_status in ("failed", "cancelled"):
            active_node.job_completion_callback = None
            if not has_forward_cb or final_status in ("failed", "cancelled"):
                active_node.forward_completion_callback = None
            pending_ids.clear()
            uid_by_msg.clear()
            queued_inflight.clear()
        unregister_job_runtime(job_id)
        update_job_status(
            job_id, final_status, error=final_error, finished_at=time.time()
        )

    safe_high_water = orig_high_water
    scanned_high_water = high_water
    if final_status == "completed":
        safe_high_water = high_water
    elif final_status == "paused" and paused_ids:
        safe_high_water = max(orig_high_water, min(paused_ids) - 1)
        scanned_high_water = safe_high_water
    elif final_status == "partial":
        blocking = failed_ids | paused_ids
        if blocking:
            safe_high_water = max(orig_high_water, min(blocking) - 1)
        if paused_ids:
            scanned_high_water = max(orig_high_water, min(paused_ids) - 1)
    return {
        "status": final_status,
        "last_seen_message_id": safe_high_water,
        "scanned_high_water": scanned_high_water,
        "failed_ids": sorted(failed_ids),
        "paused_ids": sorted(paused_ids),
        "error": final_error,
    }
