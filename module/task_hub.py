"""Unified task view & transfer control hub shared by Web API and Telegram Bot.

Merges live in-memory speed/progress from ``download_stat`` with durable
``error``, ``skip_reason``, ``source``, ``media_group_id``, ``resume_bytes``,
``paused_by``, and ``ad_notice`` metadata from SQLite ``task_store``.
"""

from __future__ import annotations

import asyncio
import functools
import math
import os
import sys
import threading
from typing import Any, Iterable, List, Optional, Sequence, Tuple

from loguru import logger
from pyrogram import errors as pyrogram_errors

from module import download_stat, flood_wait, resumable_download, task_store
from module.app import TaskNode, TaskType
from module.download_stat import DownloadState

ACTIVE_STATUSES = ("downloading", "paused", "pending")
DONE_STATUSES = ("completed", "failed", "skipped")
MAX_LIVE_SNAPSHOT_TASKS = 50
RESUME_BATCH_SIZE = 200
MAX_BATCH_FLOOD_ATTEMPTS = 5
_FLOOD_ERROR_TYPES = (
    pyrogram_errors.FloodWait,
    pyrogram_errors.FloodPremiumWait,
)

_inflight_lock = threading.Lock()
_inflight_enqueues: set[str] = set()
_global_resume_lock = threading.Lock()
_global_resume_active = False
_global_resume_pending = False


def _parse_task_key(task_key: str) -> Tuple[Optional[Any], Optional[int]]:
    """Split ``<chat_id>:<message_id>`` into coerced chat_id and int message_id."""
    if ":" not in task_key:
        return None, None
    raw_chat, raw_msg = task_key.rsplit(":", 1)
    if not raw_chat or not raw_msg:
        return None, None
    chat_val: Any = raw_chat
    if raw_chat.isdigit() or (raw_chat.startswith("-") and raw_chat[1:].isdigit()):
        chat_val = int(raw_chat)
    try:
        msg_val = int(raw_msg)
    except ValueError:
        return None, None
    return chat_val, msg_val


def _parse_task_type(raw: Any) -> TaskType:
    """Coerce a serialized task type value into a ``TaskType`` enum member."""
    if isinstance(raw, TaskType):
        return raw
    if isinstance(raw, int):
        try:
            return TaskType(raw)
        except ValueError:
            return TaskType.Download
    if isinstance(raw, str):
        try:
            return TaskType[raw]
        except KeyError:
            try:
                return TaskType(int(raw))
            except (ValueError, KeyError):
                return TaskType.Download
    return TaskType.Download


def _resolve_client_for_record(record: dict[str, Any], application: Any) -> Any:
    """Route ``dm_forward`` tasks to the Bot client, others to the User client."""
    source = str(record.get("source") or "")
    if source == "dm_forward":
        bot_module = sys.modules.get("module.bot")
        bot_inst = getattr(bot_module, "_bot", None) if bot_module is not None else None
        if bot_inst is not None and getattr(bot_inst, "bot", None) is not None:
            return bot_inst.bot
    return getattr(application, "telegram_client", None)


def _lookup_dm_album_callback(
    chat_id: Any, media_group_id: str, message_id: Any
) -> Optional[Any]:
    """Best-effort rebind of an active DM album card callback."""
    bot_sync_mod = sys.modules.get("module.bot_sync")
    manager = (
        getattr(bot_sync_mod, "dm_intake", None) if bot_sync_mod is not None else None
    )
    if manager is None or not hasattr(manager, "get_album_callback"):
        return None
    try:
        mid = int(message_id or 0)
    except (TypeError, ValueError):
        mid = 0
    cb = manager.get_album_callback(chat_id, media_group_id, mid)
    return cb if callable(cb) else None


def _media_downloader_module() -> Any:
    """Return ``media_downloader`` if already imported without causing cycles."""
    return sys.modules.get("media_downloader")


def _is_active_in_worker(chat_id: Any, message_id: Any) -> bool:
    """Check whether a worker is currently executing this task key."""
    md = _media_downloader_module()
    fn = getattr(md, "is_task_active_in_worker", None) if md is not None else None
    return bool(fn(chat_id, message_id)) if callable(fn) else False


def _active_worker_keys() -> set[str]:
    """Return ``<chat_id>:<message_id>`` keys currently executing in workers."""
    md = _media_downloader_module()
    fn = getattr(md, "get_active_worker_keys", None) if md is not None else None
    if not callable(fn):
        return set()
    return {f"{cid}:{mid}" for cid, mid in fn()}


def _invalidate_queued(chat_id: Any, message_id: Any) -> None:
    """Invalidate any stale queued entry for ``(chat_id, message_id)``."""
    md = _media_downloader_module()
    fn = getattr(md, "invalidate_queued_task", None) if md is not None else None
    if callable(fn):
        fn(chat_id, message_id)


def _invalidate_queued_many(pairs: Sequence[Tuple[Any, Any]]) -> None:
    """Invalidate many stale queued entries, batching under one lock when supported."""
    if not pairs:
        return
    md = _media_downloader_module()
    batch_fn = getattr(md, "invalidate_queued_tasks", None) if md is not None else None
    if callable(batch_fn):
        batch_fn(pairs)
        return
    for cid, mid in pairs:
        _invalidate_queued(cid, mid)


def build_node_from_record(
    record: dict[str, Any],
    *,
    force: bool = False,
    recovered_bot_fallback: bool = False,
) -> TaskNode:
    """Reconstruct a TaskNode preserving source, media group, and origin metadata."""
    raw_node = record.get("node")
    data: dict[str, Any] = raw_node if isinstance(raw_node, dict) else {}
    chat_id = data.get("chat_id", record.get("chat_id"))
    if chat_id is None:
        chat_id = ""
    node = TaskNode(
        chat_id=chat_id,
        from_user_id=data.get("from_user_id"),
        reply_message_id=int(data.get("reply_message_id") or 0),
        upload_telegram_chat_id=data.get("upload_telegram_chat_id"),
        has_protected_content=bool(data.get("has_protected_content")),
        download_filter=data.get("download_filter"),
        limit=int(data.get("limit") or 0),
        start_offset_id=int(data.get("start_offset_id") or 0),
        end_offset_id=int(data.get("end_offset_id") or 0),
        task_type=_parse_task_type(data.get("task_type")),
        task_id=data.get("task_id", record.get("task_id")) or 0,
        topic_id=int(data.get("topic_id") or 0),
        topic_title=data.get("topic_title"),
        config_key=data.get("config_key", record.get("config_key")),
    )
    node.task_source = str(record.get("source") or data.get("source") or "config")
    node.chat_title = str(data.get("chat_title") or "")
    node.media_group_id = str(
        record.get("media_group_id") or data.get("media_group_id") or ""
    )
    node.origin_chat_id = data.get("origin_chat_id")
    node.origin_message_id = data.get("origin_message_id")
    node.force_download = bool(force or data.get("force_download", False))
    if data.get("dedup_scope"):
        node.dedup_scope = str(data["dedup_scope"])
    node.keep_local_file = bool(data.get("keep_local_file", False))
    ad_notice = record.get("ad_notice")
    node.ad_notice = dict(ad_notice) if isinstance(ad_notice, dict) else None
    if node.task_source in ("dm_forward", "history_pull", "subscription_tick"):
        node.skip_cursor_update = True
    if recovered_bot_fallback and node.task_source == "bot" and not node.config_key:
        node.config_key = f"__recovered_bot__{chat_id}"
    if node.task_source == "dm_forward" and node.album_card_callback is None:
        cb = _lookup_dm_album_callback(
            chat_id, node.media_group_id, record.get("message_id")
        )
        if cb is not None:
            node.album_card_callback = cb
    return node


_node_from_record = build_node_from_record


def _safe_display_name(raw_name: str, raw_path: str, hide_file_name: bool) -> str:
    """Return a basename display label, masking the stem when hiding file names."""
    candidate = str(raw_name or raw_path or "").replace("\\", "/")
    base = os.path.basename(candidate)
    if hide_file_name and base:
        _, ext = os.path.splitext(base)
        return f"****{ext}"
    return base


def _seed_dto_from_record(
    rec: dict[str, Any], *, global_paused: bool, hide_file_name: bool
) -> dict[str, Any]:
    """Convert one full task_store record into a unified DTO."""
    key = str(rec.get("key") or f"{rec.get('chat_id')}:{rec.get('message_id')}")
    raw_node = rec.get("node")
    node_data: dict[str, Any] = raw_node if isinstance(raw_node, dict) else {}
    status = str(rec.get("status") or "pending")
    total_bytes = max(int(rec.get("total_bytes") or 0), 0)
    down_bytes = max(
        int(rec.get("downloaded_bytes") or 0),
        int(rec.get("resume_bytes") or 0),
    )
    if status == "pending":
        display_status = "paused" if global_paused else "pending"
    elif status == "downloading" and global_paused:
        display_status = "paused"
    else:
        display_status = status
    raw_path = str(rec.get("file_path") or "")
    progress = (
        100.0
        if display_status == "completed"
        else (
            round(min(down_bytes / total_bytes * 100.0, 100.0), 1)
            if total_bytes > 0
            else 0.0
        )
    )
    return {
        "id": key,
        "chat_id": str(rec.get("chat_id")),
        "chat_title": str(node_data.get("chat_title") or ""),
        "message_id": rec.get("message_id"),
        "task_id": rec.get("task_id"),
        "file_name": _safe_display_name(
            str(rec.get("file_name") or ""), raw_path, hide_file_name
        ),
        "save_path": "" if hide_file_name else raw_path.replace("\\", "/"),
        "total_bytes": total_bytes,
        "downloaded_bytes": down_bytes,
        "resume_bytes": max(int(rec.get("resume_bytes") or 0), 0),
        "progress": progress,
        "speed_bps": 0,
        "eta_seconds": None,
        "status": display_status,
        "source": str(rec.get("source") or "config"),
        "media_group_id": str(rec.get("media_group_id") or ""),
        "file_unique_id": str(rec.get("file_unique_id") or ""),
        "error": str(rec.get("error") or ""),
        "skip_reason": str(rec.get("skip_reason") or ""),
        "retry_count": int(rec.get("recovery_count") or 0),
        "paused_by": str(rec.get("paused_by") or ""),
        "ad_notice": rec.get("ad_notice"),
        "can_retry": display_status == "failed",
        "started_at": rec.get("started_at"),
        "updated_at": rec.get("updated_at"),
    }


def _overlay_mem_stat(
    merged: dict[str, dict[str, Any]],
    chat_id: Any,
    msg_id: Any,
    stat: dict[str, Any],
    *,
    global_paused: bool,
    hide_file_name: bool,
) -> None:
    """Merge one live in-memory stat row into ``merged``."""
    key = f"{chat_id}:{msg_id}"
    total_bytes = max(int(stat.get("total_size") or 0), 0)
    down_bytes = max(int(stat.get("down_byte") or 0), 0)
    status = str(stat.get("status") or "downloading")
    if status == "downloading":
        if 0 < total_bytes <= down_bytes:
            status = "completed"
        elif download_stat.is_task_paused(chat_id, msg_id) or global_paused:
            status = "paused"
    speed_bps = (
        0 if status != "downloading" else max(int(stat.get("download_speed") or 0), 0)
    )
    remaining = max(total_bytes - down_bytes, 0)
    eta = (
        int(remaining / speed_bps)
        if status == "downloading" and remaining > 0 and speed_bps > 0
        else None
    )
    raw_path = str(stat.get("file_path") or stat.get("file_name") or "")
    existing = merged.get(key)
    progress = (
        100.0
        if status == "completed"
        else (
            round(min(down_bytes / total_bytes * 100.0, 100.0), 1)
            if total_bytes > 0
            else 0.0
        )
    )
    if existing is None:
        merged[key] = {
            "id": key,
            "chat_id": str(chat_id),
            "chat_title": "",
            "message_id": msg_id,
            "task_id": stat.get("task_id"),
            "file_name": _safe_display_name(
                str(stat.get("file_name") or ""), raw_path, hide_file_name
            ),
            "save_path": "" if hide_file_name else raw_path.replace("\\", "/"),
            "total_bytes": total_bytes,
            "downloaded_bytes": down_bytes,
            "resume_bytes": 0,
            "progress": progress,
            "speed_bps": speed_bps,
            "eta_seconds": eta,
            "status": status,
            "source": "config",
            "media_group_id": "",
            "file_unique_id": "",
            "error": str(stat.get("error") or ""),
            "skip_reason": str(stat.get("skip_reason") or ""),
            "retry_count": 0,
            "paused_by": (
                str(
                    stat.get("paused_by")
                    or download_stat.get_task_pause_reason(chat_id, msg_id)
                    or ""
                )
                if status == "paused"
                else ""
            ),
            "ad_notice": None,
            "can_retry": status == "failed",
            "started_at": stat.get("started_at") or stat.get("start_time"),
            "updated_at": stat.get("updated_at") or stat.get("end_time"),
        }
        return

    existing["total_bytes"] = max(existing["total_bytes"], total_bytes)
    existing["downloaded_bytes"] = max(existing["downloaded_bytes"], down_bytes)
    eff_total = existing["total_bytes"]
    eff_down = existing["downloaded_bytes"]
    existing["progress"] = (
        100.0
        if status == "completed"
        else (
            round(min(eff_down / eff_total * 100.0, 100.0), 1) if eff_total > 0 else 0.0
        )
    )
    existing["speed_bps"] = speed_bps
    existing["eta_seconds"] = eta
    existing["status"] = status
    existing["can_retry"] = status == "failed"
    if status == "paused":
        existing["paused_by"] = str(
            stat.get("paused_by")
            or download_stat.get_task_pause_reason(chat_id, msg_id)
            or existing["paused_by"]
            or ""
        )
    elif status == "downloading":
        existing["paused_by"] = ""
        existing["error"] = str(stat.get("error") or "")
        existing["skip_reason"] = str(stat.get("skip_reason") or "")
    else:
        existing["paused_by"] = ""
    if stat.get("error"):
        existing["error"] = str(stat["error"])
    elif status == "completed":
        existing["error"] = ""
    if stat.get("skip_reason"):
        existing["skip_reason"] = str(stat["skip_reason"])
    if stat.get("file_name") and not existing["file_name"]:
        existing["file_name"] = _safe_display_name(
            str(stat["file_name"]), raw_path, hide_file_name
        )
    if raw_path and not hide_file_name and not existing["save_path"]:
        existing["save_path"] = raw_path.replace("\\", "/")
    if stat.get("updated_at"):
        existing["updated_at"] = stat["updated_at"]


def build_unified_tasks(
    *,
    hide_file_name: bool = False,
    statuses: Optional[Sequence[str]] = None,
    live_only: bool = False,
) -> list[dict[str, Any]]:
    """Return merged task DTOs combining live stats and SQLite task metadata."""
    if live_only:
        raw_mem, global_state, _ = download_stat.get_live_download_snapshot()
    else:
        raw_mem, global_state, _ = download_stat.get_download_snapshot()
    global_paused = global_state is DownloadState.StopDownload

    merged: dict[str, dict[str, Any]] = {}
    try:
        stored_records = task_store.list_tasks(statuses=statuses)
    except Exception as exc:
        logger.debug(f"task_store.list_tasks unavailable: {exc}")
        stored_records = []

    for rec in stored_records:
        dto = _seed_dto_from_record(
            rec, global_paused=global_paused, hide_file_name=hide_file_name
        )
        merged[dto["id"]] = dto

    for chat_id, messages in raw_mem.items():
        for msg_id, stat in messages.items():
            _overlay_mem_stat(
                merged,
                chat_id,
                msg_id,
                stat,
                global_paused=global_paused,
                hide_file_name=hide_file_name,
            )

    result = list(merged.values())
    result.sort(key=lambda item: float(item.get("updated_at") or 0), reverse=True)
    return result


def _matches_task_query(
    task: dict[str, Any], needle: str, hide_file_name: bool
) -> bool:
    """Return True when ``task`` matches the case-insensitive search needle."""
    if not needle:
        return True
    return (
        needle in str(task.get("file_name", "")).lower()
        or (not hide_file_name and needle in str(task.get("save_path", "")).lower())
        or needle in str(task.get("chat_id", "")).lower()
        or needle in str(task.get("message_id", "")).lower()
        or needle in str(task.get("status", "")).lower()
        or needle in str(task.get("source", "")).lower()
        or needle in str(task.get("error", "")).lower()
        or needle in str(task.get("skip_reason", "")).lower()
        or needle in str(task.get("media_group_id", "")).lower()
    )


def _raw_sort_value(task: dict[str, Any], sort: str) -> Any:
    """Return a sort value aligned with ``task_store._SQL_SORT_EXPR``."""
    if sort in ("file_name", "chat_id"):
        return str(task.get(sort) or "").lower()
    if sort == "message_id":
        raw = task.get("message_id")
        if raw is None or raw == "":
            return None
        try:
            return int(raw)
        except (TypeError, ValueError):
            return 0
    if sort == "speed_bps":
        return 0
    val = task.get(sort)
    if val is None:
        return None
    if isinstance(val, bool):
        return float(int(val))
    if isinstance(val, (int, float)):
        return float(val) if math.isfinite(val) else 0.0
    return str(val).lower()


def _compare_dtos(
    a: dict[str, Any], b: dict[str, Any], sort: str, reverse: bool
) -> int:
    """Total order matching SQL ``ORDER BY (expr IS NULL) ASC, expr dir, key DESC``."""
    va = _raw_sort_value(a, sort)
    vb = _raw_sort_value(b, sort)
    if va is None and vb is not None:
        return 1
    if vb is None and va is not None:
        return -1
    if va is not None and vb is not None:
        if isinstance(va, (int, float)) and isinstance(vb, (int, float)):
            if va != vb:
                cmp = -1 if va < vb else 1
                return -cmp if reverse else cmp
        else:
            ta = 0 if isinstance(va, (int, float)) else 1
            tb = 0 if isinstance(vb, (int, float)) else 1
            if ta != tb:
                cmp = -1 if ta < tb else 1
                return -cmp if reverse else cmp
            sa = str(va)
            sb = str(vb)
            if sa != sb:
                cmp = -1 if sa < sb else 1
                return -cmp if reverse else cmp
    id_a = str(a.get("id") or "")
    id_b = str(b.get("id") or "")
    if id_a == id_b:
        return 0
    return -1 if id_a > id_b else 1


def _resolve_tab_statuses(  # pylint: disable=too-many-return-statements
    tab: str, status_filter: str, global_paused: bool
) -> tuple[tuple[str, ...], tuple[str, ...], Optional[str]]:
    """Return ``(target_display_statuses, db_statuses, display_status_override)``."""
    st_filter = (status_filter or "").strip().lower()
    if tab == "queued":
        if global_paused or (st_filter and st_filter != "pending"):
            return (), (), None
        return ("pending",), (task_store.TASK_STATUS_PENDING,), None
    if tab == "paused":
        if st_filter and st_filter != "paused":
            return (), (), None
        if global_paused:
            return (
                ("paused",),
                (
                    task_store.TASK_STATUS_PAUSED,
                    task_store.TASK_STATUS_PENDING,
                    task_store.TASK_STATUS_DOWNLOADING,
                ),
                "paused",
            )
        return ("paused",), (task_store.TASK_STATUS_PAUSED,), None
    if tab == "failed":
        if st_filter and st_filter != "failed":
            return (), (), None
        return ("failed",), (task_store.TASK_STATUS_FAILED,), None
    if tab == "done":
        if st_filter:
            if st_filter not in DONE_STATUSES:
                return (), (), None
            return (st_filter,), (st_filter,), None
        return DONE_STATUSES, DONE_STATUSES, None
    return (), (), None


def _mem_matching_tasks(
    raw_mem: dict[Any, dict[Any, dict[str, Any]]],
    mem_keys: set[str],
    target_statuses: Sequence[str],
    source_filter: str,
    needle: str,
    hide_file_name: bool,
    global_paused: bool,
    sort: str,
    order: str,
) -> list[dict[str, Any]]:
    """Hydrate and filter in-memory task stats for tab queries."""
    if not mem_keys:
        return []
    try:
        stored_by_key = task_store.get_tasks_by_keys(mem_keys)
    except Exception as exc:
        logger.debug(f"task_store.get_tasks_by_keys unavailable: {exc}")
        stored_by_key = {}
    mem_merged: dict[str, dict[str, Any]] = {
        key: _seed_dto_from_record(
            rec, global_paused=global_paused, hide_file_name=hide_file_name
        )
        for key, rec in stored_by_key.items()
    }
    for chat_id, messages in raw_mem.items():
        for msg_id, stat in messages.items():
            _overlay_mem_stat(
                mem_merged,
                chat_id,
                msg_id,
                stat,
                global_paused=global_paused,
                hide_file_name=hide_file_name,
            )
    reverse = order != "asc"
    mem_matching = [
        dto
        for dto in mem_merged.values()
        if dto["status"] in target_statuses
        and (
            not source_filter
            or str(dto.get("source") or "").lower() == source_filter
        )
        and _matches_task_query(dto, needle, hide_file_name)
    ]
    mem_matching.sort(
        key=functools.cmp_to_key(
            lambda a, b: _compare_dtos(a, b, sort, reverse)
        )
    )
    return mem_matching


def list_tab_page(  # pylint: disable=too-many-locals
    tab: str,
    *,
    query: str = "",
    status: str = "",
    source: str = "",
    page: int = 1,
    page_size: int = 50,
    sort: str = "updated_at",
    order: str = "desc",
    hide_file_name: bool = False,
) -> Optional[dict[str, Any]]:
    """Return an exact SQL-paginated page merged with live in-memory overrides."""
    safe_size = max(1, min(int(page_size or 50), 200))
    raw_mem, global_state, _ = download_stat.get_download_snapshot()
    global_paused = global_state is DownloadState.StopDownload
    target_statuses, db_statuses, display_override = _resolve_tab_statuses(
        tab, status, global_paused
    )
    if not target_statuses:
        return {
            "items": [],
            "page": 1,
            "page_size": safe_size,
            "total": 0,
            "total_pages": 1,
        }

    mem_keys = {
        f"{chat_id}:{msg_id}"
        for chat_id, messages in raw_mem.items()
        for msg_id in messages
    }
    source_filter = (source or "").strip().lower()
    needle = (query or "").strip().lower()
    reverse = order != "asc"

    def _cmp_dtos(a: dict[str, Any], b: dict[str, Any]) -> int:
        return _compare_dtos(a, b, sort, reverse)

    cmp_key = functools.cmp_to_key(_cmp_dtos)

    mem_matching = _mem_matching_tasks(
        raw_mem,
        mem_keys,
        target_statuses,
        source_filter,
        needle,
        hide_file_name,
        global_paused,
        sort,
        order,
    )

    mem_count = len(mem_matching)
    count_res = task_store.query_tasks_page(
        db_statuses,
        exclude_keys=mem_keys,
        query=query,
        source=source,
        page=1,
        page_size=safe_size,
        sort=sort,
        order=order,
        hide_file_name=hide_file_name,
        display_status_override=display_override,
        limit_override=0 if mem_count > 0 else None,
        offset_override=0,
    )
    if count_res is None:
        return None

    # Fast path: zero matching in-memory overrides, SQL result is already exact.
    if mem_count == 0:
        if page != count_res["page"]:
            page_res = task_store.query_tasks_page(
                db_statuses,
                exclude_keys=mem_keys,
                query=query,
                source=source,
                page=page,
                page_size=safe_size,
                sort=sort,
                order=order,
                hide_file_name=hide_file_name,
                display_status_override=display_override,
            )
            if page_res is None:
                return None
            count_res = page_res
        return {
            "items": [
                _seed_dto_from_record(
                    rec, global_paused=global_paused, hide_file_name=hide_file_name
                )
                for rec in count_res["records"]
            ],
            "page": count_res["page"],
            "page_size": count_res["page_size"],
            "total": count_res["total"],
            "total_pages": count_res["total_pages"],
        }

    db_total = int(count_res["total"])
    total = db_total + mem_count
    total_pages = max(1, (total + safe_size - 1) // safe_size)
    safe_page = max(1, min(int(page or 1), total_pages))
    start = (safe_page - 1) * safe_size
    end = start + safe_size

    if db_total == 0:
        return {
            "items": mem_matching[start:end],
            "page": safe_page,
            "page_size": safe_size,
            "total": total,
            "total_pages": total_pages,
        }

    db_off = max(0, start - mem_count)
    db_limit = (end - db_off) if db_off == 0 else (mem_count + safe_size)
    window_res = task_store.query_tasks_page(
        db_statuses,
        exclude_keys=mem_keys,
        query=query,
        source=source,
        page=1,
        page_size=safe_size,
        sort=sort,
        order=order,
        hide_file_name=hide_file_name,
        display_status_override=display_override,
        limit_override=db_limit,
        offset_override=db_off,
    )
    if window_res is None:
        return None
    db_dtos = [
        _seed_dto_from_record(
            rec, global_paused=global_paused, hide_file_name=hide_file_name
        )
        for rec in window_res["records"]
    ]
    if db_off == 0 or not db_dtos:
        merged_window = sorted(db_dtos + mem_matching, key=cmp_key)
        items = merged_window[start:end]
    else:
        anchor = db_dtos[0]
        mem_before = sum(
            1 for item in mem_matching if _compare_dtos(item, anchor, sort, reverse) < 0
        )
        merged_window = sorted(db_dtos + mem_matching[mem_before:], key=cmp_key)
        local_start = start - (db_off + mem_before)
        items = merged_window[local_start : local_start + safe_size]

    return {
        "items": items,
        "page": safe_page,
        "page_size": safe_size,
        "total": total,
        "total_pages": total_pages,
    }


def list_queued_page(
    *,
    query: str = "",
    source: str = "",
    page: int = 1,
    page_size: int = 50,
    sort: str = "updated_at",
    order: str = "desc",
    hide_file_name: bool = False,
) -> Optional[dict[str, Any]]:
    """Return a SQL-paginated page of queued (``pending``) task DTOs."""
    return list_tab_page(
        "queued",
        query=query,
        source=source,
        page=page,
        page_size=page_size,
        sort=sort,
        order=order,
        hide_file_name=hide_file_name,
    )


def list_tab_keys(
    tab: str,
    *,
    query: str = "",
    status: str = "",
    source: str = "",
    hide_file_name: bool = False,
    limit: Optional[int] = None,
) -> Optional[List[str]]:
    """Return every matching task key for a tab from one stable snapshot.

    Returns ``None`` when the SQLite path is unavailable so callers can fall
    back to the in-memory unified task list.
    """
    raw_mem, global_state, _ = download_stat.get_download_snapshot()
    global_paused = global_state is DownloadState.StopDownload
    target_statuses, db_statuses, display_override = _resolve_tab_statuses(
        tab, status, global_paused
    )
    if not target_statuses:
        return []
    mem_keys = {
        f"{chat_id}:{msg_id}"
        for chat_id, messages in raw_mem.items()
        for msg_id in messages
    }
    source_filter = (source or "").strip().lower()
    needle = (query or "").strip().lower()
    mem_matching = _mem_matching_tasks(
        raw_mem,
        mem_keys,
        target_statuses,
        source_filter,
        needle,
        hide_file_name,
        global_paused,
        "chat_id",
        "asc",
    )
    db_keys = task_store.query_task_keys(
        db_statuses,
        exclude_keys=mem_keys,
        query=query,
        source=source,
        hide_file_name=hide_file_name,
        display_status_override=display_override,
        limit=limit,
    )
    if db_keys is None:
        return None
    ordered: List[str] = []
    seen: set[str] = set()
    for key in [str(dto["id"]) for dto in mem_matching] + list(db_keys):
        if key not in seen:
            seen.add(key)
            ordered.append(key)
    if limit is not None and len(ordered) > max(0, int(limit)):
        ordered = ordered[: max(0, int(limit))]
    return ordered


def build_live_view(  # pylint: disable=too-many-locals,too-many-branches,too-many-statements
    *, hide_file_name: bool = False, limit: int = MAX_LIVE_SNAPSHOT_TASKS
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Build capped downloading DTOs and exact counts without parsing history JSON."""
    raw_mem, global_state, total_speed = download_stat.get_live_download_snapshot()
    global_paused = global_state is DownloadState.StopDownload
    safe_limit = max(1, int(limit))
    mem_keys = {
        f"{chat_id}:{msg_id}"
        for chat_id, messages in raw_mem.items()
        for msg_id in messages
    }

    try:
        snap = task_store.get_live_snapshot_data(mem_keys=mem_keys, limit=safe_limit)
    except Exception as exc:
        logger.debug(f"task_store.get_live_snapshot_data unavailable: {exc}")
        snap = {
            "downloading_records": [],
            "status_buckets": {},
            "override_rows": [],
        }

    buckets: dict[str, dict[str, Any]] = {
        str(st): dict(vals) for st, vals in (snap.get("status_buckets") or {}).items()
    }
    override_by_key = {row["key"]: row for row in (snap.get("override_rows") or [])}
    for row in override_by_key.values():
        bucket = buckets.get(row["status"])
        if bucket is None:
            continue
        bucket["count"] = max(0, int(bucket.get("count") or 0) - 1)
        bucket["downloaded_bytes"] = max(
            0, int(bucket.get("downloaded_bytes") or 0) - int(row["downloaded_bytes"])
        )
        bucket["total_bytes"] = max(
            0, int(bucket.get("total_bytes") or 0) - int(row["total_bytes"])
        )
        if int(row["total_bytes"]) <= 0:
            bucket["unknown_size_count"] = max(
                0, int(bucket.get("unknown_size_count") or 0) - 1
            )

    active_merged: dict[str, dict[str, Any]] = {}
    for rec in snap.get("downloading_records") or []:
        dto = _seed_dto_from_record(
            rec, global_paused=global_paused, hide_file_name=hide_file_name
        )
        active_merged[dto["id"]] = dto

    for chat_id, messages in raw_mem.items():
        for msg_id, stat in messages.items():
            key = f"{chat_id}:{msg_id}"
            other = override_by_key.get(key)
            if other is not None and key not in active_merged:
                other_bytes = max(int(other.get("downloaded_bytes") or 0), 0)
                active_merged[key] = {
                    "id": key,
                    "chat_id": str(chat_id),
                    "chat_title": "",
                    "message_id": msg_id,
                    "task_id": stat.get("task_id"),
                    "file_name": "",
                    "save_path": "",
                    "total_bytes": max(int(other.get("total_bytes") or 0), 0),
                    "downloaded_bytes": other_bytes,
                    "resume_bytes": 0,
                    "progress": 0.0,
                    "speed_bps": 0,
                    "eta_seconds": None,
                    "status": str(other.get("status") or ""),
                    "source": "config",
                    "media_group_id": "",
                    "file_unique_id": "",
                    "error": "",
                    "skip_reason": "",
                    "retry_count": 0,
                    "paused_by": "",
                    "ad_notice": None,
                    "can_retry": False,
                    "started_at": None,
                    "updated_at": other.get("updated_at"),
                }
            _overlay_mem_stat(
                active_merged,
                chat_id,
                msg_id,
                stat,
                global_paused=global_paused,
                hide_file_name=hide_file_name,
            )

    counts = {
        "active_count": 0,
        "queued_count": 0,
        "paused_count": 0,
        "completed_count": 0,
        "failed_count": 0,
        "skipped_count": 0,
        "total_downloaded_bytes": 0,
        "completed_downloaded_bytes": 0,
        "downloading_total_bytes": 0,
        "downloading_downloaded_bytes": 0,
        "downloading_unknown_size_count": 0,
        "byte_progress_known": False,
        "paused_total_bytes": 0,
        "paused_downloaded_bytes": 0,
        "in_progress_total_bytes": 0,
        "in_progress_downloaded_bytes": 0,
        "updated_at": 0.0,
        "global_paused": global_paused,
        "total_speed": max(int(total_speed or 0), 0),
        "live_tasks_truncated": False,
    }

    for st, bucket in buckets.items():
        cnt = max(int(bucket.get("count") or 0), 0)
        down_b = max(int(bucket.get("downloaded_bytes") or 0), 0)
        tot_b = max(int(bucket.get("total_bytes") or 0), 0)
        upd = float(bucket.get("max_updated_at") or 0)
        counts["total_downloaded_bytes"] += down_b
        if upd > counts["updated_at"]:
            counts["updated_at"] = upd
        if st == "downloading":
            if global_paused:
                counts["paused_count"] += cnt
                counts["paused_downloaded_bytes"] += down_b
                counts["paused_total_bytes"] += tot_b
            else:
                counts["active_count"] += cnt
                counts["downloading_downloaded_bytes"] += down_b
                counts["downloading_total_bytes"] += tot_b
                counts["downloading_unknown_size_count"] += max(
                    int(bucket.get("unknown_size_count") or 0), 0
                )
            counts["in_progress_downloaded_bytes"] += down_b
            counts["in_progress_total_bytes"] += tot_b
        elif st == "pending":
            if global_paused:
                counts["paused_count"] += cnt
                counts["paused_downloaded_bytes"] += down_b
                counts["paused_total_bytes"] += tot_b
            else:
                counts["queued_count"] += cnt
        elif st == "paused":
            counts["paused_count"] += cnt
            counts["paused_downloaded_bytes"] += down_b
            counts["paused_total_bytes"] += tot_b
            counts["in_progress_downloaded_bytes"] += down_b
            counts["in_progress_total_bytes"] += tot_b
        elif st == "completed":
            counts["completed_count"] += cnt
            counts["completed_downloaded_bytes"] += down_b
        elif st == "failed":
            counts["failed_count"] += cnt
        elif st == "skipped":
            counts["skipped_count"] += cnt

    downloading_tasks: list[dict[str, Any]] = []
    for item in active_merged.values():
        st = item["status"]
        down_b = max(int(item["downloaded_bytes"] or 0), 0)
        tot_b = max(int(item["total_bytes"] or 0), 0)
        counts["total_downloaded_bytes"] += down_b
        upd = float(item.get("updated_at") or 0)
        if upd > counts["updated_at"]:
            counts["updated_at"] = upd
        if st == "downloading":
            counts["active_count"] += 1
            downloading_tasks.append(item)
            counts["downloading_total_bytes"] += tot_b
            counts["downloading_downloaded_bytes"] += down_b
            if tot_b <= 0:
                counts["downloading_unknown_size_count"] += 1
            counts["in_progress_total_bytes"] += tot_b
            counts["in_progress_downloaded_bytes"] += down_b
        elif st == "pending":
            counts["queued_count"] += 1
        elif st == "paused":
            counts["paused_count"] += 1
            counts["paused_total_bytes"] += tot_b
            counts["paused_downloaded_bytes"] += down_b
            counts["in_progress_total_bytes"] += tot_b
            counts["in_progress_downloaded_bytes"] += down_b
        elif st == "completed":
            counts["completed_count"] += 1
            counts["completed_downloaded_bytes"] += down_b
        elif st == "failed":
            counts["failed_count"] += 1
        elif st == "skipped":
            counts["skipped_count"] += 1

    counts["byte_progress_known"] = bool(
        counts["active_count"] > 0
        and counts["downloading_unknown_size_count"] == 0
        and counts["downloading_total_bytes"] > 0
    )
    downloading_tasks.sort(
        key=lambda item: float(item.get("updated_at") or 0), reverse=True
    )
    if len(downloading_tasks) > safe_limit or counts["active_count"] > safe_limit:
        counts["live_tasks_truncated"] = True
    return downloading_tasks[:safe_limit], counts


def _find_mem_stat(chat_id: Any, message_id: Any) -> Optional[dict[str, Any]]:
    """Return a copy of the matching in-memory stat row if present."""
    return download_stat.get_task_stat(chat_id, message_id)


def pause_task(task_key: str, *, paused_by: str = "task") -> Tuple[bool, str]:
    """Pause a single active, paused, or pending task and persist ``paused`` state."""
    chat_id, message_id = _parse_task_key(task_key)
    if chat_id is None or message_id is None:
        return False, "invalid_task_id"
    rec = task_store.get_task(chat_id, message_id)
    mem_stat = _find_mem_stat(chat_id, message_id)
    if rec is None and mem_stat is None:
        return False, "not_found"
    if rec is not None and rec.get("status") not in ACTIVE_STATUSES:
        return False, "not_active"
    if mem_stat is not None and mem_stat.get("status") in DONE_STATUSES:
        return False, "not_active"
    if not download_stat.request_task_pause(chat_id, message_id, paused_by=paused_by):
        return False, "not_active"
    resume_bytes = None
    resume_path = ""
    if rec is not None:
        resume_bytes = int(rec.get("resume_bytes") or 0)
        resume_path = str(rec.get("resume_path") or "")
    task_store.mark_paused(
        chat_id,
        message_id,
        paused_by=paused_by,
        resume_path=resume_path,
        resume_bytes=resume_bytes,
    )
    return True, "ok"


def cancel_task(task_key: str) -> Tuple[bool, str]:
    """Cancel a pending, paused, or downloading task across memory, queue, and DB."""
    chat_id, message_id = _parse_task_key(task_key)
    if chat_id is None or message_id is None:
        return False, "invalid_task_id"
    rec = task_store.get_task(chat_id, message_id)
    mem_stat = _find_mem_stat(chat_id, message_id)
    if rec is None and mem_stat is None:
        return False, "not_found"

    rec_terminal = rec is not None and rec.get("status") in DONE_STATUSES
    mem_active = mem_stat is not None and mem_stat.get("status") not in DONE_STATUSES
    if (rec is None and not mem_active) or (rec_terminal and not mem_active):
        return False, "not_active"

    if mem_active:
        download_stat.request_task_cancel(chat_id, message_id)
    else:
        download_stat.mark_download_finished(
            chat_id,
            message_id,
            download_stat.TASK_STATUS_SKIPPED,
            file_name=str(rec.get("file_name") or "") if rec else None,
            file_path=str(rec.get("file_path") or "") if rec else None,
            total_size=int(rec.get("total_bytes") or 0) if rec else 0,
            task_id=rec.get("task_id") if rec else None,
            skip_reason="cancelled",
        )
        download_stat.mark_task_cancelled(chat_id, message_id)

    resume_path = str(rec.get("resume_path") or "") if rec else ""
    if resume_path:
        resumable_download.remove_resume_part(resume_path)
    if rec is not None:
        task_store.mark_finished(
            chat_id,
            message_id,
            task_store.TASK_STATUS_SKIPPED,
            skip_reason="cancelled",
        )
    _invalidate_queued(chat_id, message_id)
    return True, "ok"


def cleanup_config_tasks(
    config_key: Any,
    chat_id: Optional[Any] = None,
    *,
    match_legacy_chat_id: bool = False,
    node: Any = None,
) -> int:
    """Delete DB tasks, clear memory/queue state, and remove config resume files."""
    removed_rows = task_store.delete_config_tasks(
        config_key,
        chat_id=chat_id,
        match_legacy_chat_id=match_legacy_chat_id,
    )
    touched: set[tuple[str, str]] = set()
    for row in removed_rows:
        cid = row.get("chat_id")
        mid = row.get("message_id")
        if cid is None or mid is None:
            continue
        touched.add((str(cid), str(mid)))
        _invalidate_queued(cid, mid)
        download_stat.reset_task_stat(cid, mid)
        download_stat.mark_task_cancelled(cid, mid)
        resume_path = str(row.get("resume_path") or "")
        if resume_path:
            resumable_download.remove_resume_part(resume_path)

    if node is not None:
        node_chat_id = getattr(node, "chat_id", None)
        if node_chat_id not in (None, 0, ""):
            for mid in list(getattr(node, "download_status", {}) or ()):
                pair = (str(node_chat_id), str(mid))
                if pair in touched:
                    continue
                _invalidate_queued(node_chat_id, mid)
                download_stat.reset_task_stat(node_chat_id, mid)
                download_stat.mark_task_cancelled(node_chat_id, mid)
    return len(removed_rows)


def delete_task(task_key: str) -> Tuple[bool, str]:
    """Delete one non-downloading task from memory, SQLite, and queue state."""
    chat_id, message_id = _parse_task_key(task_key)
    if chat_id is None or message_id is None:
        return False, "invalid_task_id"
    rec = task_store.get_task(chat_id, message_id)
    stat = _find_mem_stat(chat_id, message_id)
    if rec is None and stat is None:
        return False, "not_found"
    rec_status = str((rec or {}).get("status") or "")
    stat_status = str((stat or {}).get("status") or "")
    if (
        rec_status == task_store.TASK_STATUS_DOWNLOADING
        or stat_status == task_store.TASK_STATUS_DOWNLOADING
        or _is_active_in_worker(chat_id, message_id)
        or task_key in _active_worker_keys()
    ):
        return False, "not_deletable"
    resume_path = str(rec.get("resume_path") or "") if rec else ""
    if not resume_path and stat is not None:
        resume_path = str(stat.get("resume_path") or "")
    # Cancel and invalidate first so any racing worker exits before state removal.
    download_stat.request_task_cancel(chat_id, message_id)
    _invalidate_queued(chat_id, message_id)
    if rec is not None:
        task_store.remove_task(chat_id, message_id)
    if resume_path:
        resumable_download.remove_resume_part(resume_path)
    download_stat.reset_task_stat(chat_id, message_id)
    return True, "ok"


def clear_queued_tasks() -> int:
    """Clear all ``pending`` tasks without touching active workers, paused, or history."""
    active_keys = _active_worker_keys()
    removed_rows = task_store.delete_pending_tasks(exclude_keys=active_keys)
    pairs: list[Tuple[Any, Any]] = []
    for row in removed_rows:
        cid = row.get("chat_id")
        mid = row.get("message_id")
        if cid is None or mid is None:
            continue
        pairs.append((cid, mid))
        download_stat.reset_task_stat(cid, mid)
        resume_path = str(row.get("resume_path") or "")
        if resume_path:
            resumable_download.remove_resume_part(resume_path)
    _invalidate_queued_many(pairs)
    return len(removed_rows)


async def _enqueue_record(
    record: dict[str, Any],
    application: Any,
    *,
    force: bool = False,
    prefetched_message: Any = None,
    fetch_attempted: bool = False,
) -> Tuple[bool, str]:
    """Re-fetch message using the correct client (Bot vs User) and re-enqueue."""
    add_fn = getattr(application, "add_download_task_fn", None)
    client = _resolve_client_for_record(record, application)
    if client is None or not callable(add_fn):
        return False, "client_not_ready"

    chat_id = record.get("chat_id")
    message_id = int(record.get("message_id") or 0)
    key = f"{chat_id}:{message_id}"
    with _inflight_lock:
        if key in _inflight_enqueues:
            return False, "already_retrying"
        _inflight_enqueues.add(key)

    try:
        if _is_active_in_worker(chat_id, message_id):
            return False, "already_active"

        if fetch_attempted:
            message = prefetched_message
        else:
            try:
                message = await client.get_messages(
                    chat_id=chat_id, message_ids=message_id
                )
            except _FLOOD_ERROR_TYPES as wait_err:
                wait_val = max(int(getattr(wait_err, "value", 60) or 60), 1)
                flood_wait.record_flood_wait(wait_val)
                logger.warning(
                    f"FloodWait {wait_val}s fetching {chat_id}:{message_id}; "
                    "leaving task status unchanged"
                )
                return False, "flood_wait"
            except Exception as exc:
                err_msg = f"message fetch failed: {exc}"
                task_store.mark_finished(
                    chat_id,
                    message_id,
                    task_store.TASK_STATUS_FAILED,
                    error=err_msg,
                )
                download_stat.mark_download_finished(
                    chat_id, message_id, "failed", error=err_msg
                )
                return False, err_msg

        if message is None or getattr(message, "empty", False):
            err_msg = "message deleted or inaccessible"
            task_store.mark_finished(
                chat_id,
                message_id,
                task_store.TASK_STATUS_FAILED,
                error=err_msg,
            )
            download_stat.mark_download_finished(
                chat_id, message_id, "failed", error=err_msg
            )
            return False, err_msg

        node = build_node_from_record(record, force=force)
        node.client = client if node.task_source == "dm_forward" else None
        if node.task_source == "dm_forward":
            try:
                import importlib  # pylint: disable=import-outside-toplevel

                dm_intake_mod = importlib.import_module("module.dm_intake")
                origin_sources = await dm_intake_mod.resolve_origin_source_for_node(
                    application, client, message, node
                )
                if origin_sources:
                    # pylint: disable=protected-access
                    node._origin_download_sources = origin_sources  # type: ignore[attr-defined]
                dm_intake_mod.attach_resumed_card_callback(node, chat_id, message_id)
            except Exception as exc:
                logger.debug(f"DM resume hook skipped for {key}: {exc}")
        download_stat.reset_task_stat(chat_id, message_id)
        added = await add_fn(message, node)
        if added:
            task_store.bump_recovery_count(chat_id, message_id)
        return (bool(added), "ok" if added else "skipped")
    finally:
        with _inflight_lock:
            _inflight_enqueues.discard(key)


async def resume_task(
    task_key: str,
    application: Any,
    *,
    force: bool = False,
) -> Tuple[bool, str]:
    """Resume a paused task from its aligned ``.resume.part`` offset."""
    chat_id, message_id = _parse_task_key(task_key)
    if chat_id is None or message_id is None:
        return False, "invalid_task_id"
    rec = task_store.get_task(chat_id, message_id)
    if rec is None:
        return False, "not_found"
    if rec.get("status") != task_store.TASK_STATUS_PAUSED:
        return False, "not_paused"
    return await _enqueue_record(rec, application, force=force)


async def retry_task(
    task_key: str,
    application: Any,
    *,
    force: bool = False,
) -> Tuple[bool, str]:
    """Retry a single failed task using the client matching its source."""
    chat_id, message_id = _parse_task_key(task_key)
    if chat_id is None or message_id is None:
        return False, "invalid_task_id"
    rec = task_store.get_task(chat_id, message_id)
    if rec is None:
        return False, "not_found"
    if rec.get("status") != task_store.TASK_STATUS_FAILED and not (
        force and rec.get("status") == task_store.TASK_STATUS_SKIPPED
    ):
        return False, "not_failed"
    return await _enqueue_record(rec, application, force=force)


async def retry_all_failed(  # pylint: disable=too-many-locals
    application: Any,
    *,
    chat_id: Optional[Any] = None,
    source: Optional[str] = None,
    media_group_id: Optional[str] = None,
    message_ids: Optional[Iterable[Any]] = None,
    force: bool = False,
) -> dict[str, Any]:
    """Batch-retry matching failed tasks, fetching messages once per chat."""
    records = task_store.list_tasks(
        status=task_store.TASK_STATUS_FAILED,
        source=source or None,
        chat_id=chat_id,
    )
    if media_group_id:
        records = [
            r
            for r in records
            if str(r.get("media_group_id") or "") == str(media_group_id)
        ]
    if message_ids is not None:
        allowed_ids = {str(mid) for mid in message_ids}
        records = [r for r in records if str(r.get("message_id")) in allowed_ids]

    grouped: dict[tuple[bool, str], list[dict[str, Any]]] = {}
    for rec in records:
        is_dm = str(rec.get("source") or "") == "dm_forward"
        grouped.setdefault((is_dm, str(rec.get("chat_id"))), []).append(rec)

    retried = 0
    failed = 0
    errors: list[dict[str, str]] = []
    for group in grouped.values():
        client = _resolve_client_for_record(group[0], application)
        add_fn = getattr(application, "add_download_task_fn", None)
        if client is None or not callable(add_fn):
            for rec in group:
                failed += 1
                errors.append(
                    {"key": str(rec.get("key")), "reason": "client_not_ready"}
                )
            continue

        group_chat_id = group[0].get("chat_id")
        msg_ids = [int(rec.get("message_id") or 0) for rec in group]
        by_id: dict[int, Any] = {}
        fetch_error = ""
        for offset in range(0, len(msg_ids), RESUME_BATCH_SIZE):
            chunk = msg_ids[offset : offset + RESUME_BATCH_SIZE]
            fetch_arg: Any = chunk[0] if len(chunk) == 1 else chunk
            if not await flood_wait.wait_for_cooldown():
                fetch_error = "flood_wait"
                break
            try:
                fetched = await client.get_messages(
                    chat_id=group_chat_id, message_ids=fetch_arg
                )
            except _FLOOD_ERROR_TYPES as wait_err:
                wait_val = max(int(getattr(wait_err, "value", 60) or 60), 1)
                flood_wait.record_flood_wait(wait_val)
                logger.warning(
                    f"FloodWait {wait_val}s fetching retry batch for "
                    f"{group_chat_id}; leaving task errors unchanged"
                )
                fetch_error = "flood_wait"
                break
            except Exception as exc:
                fetch_error = f"message fetch failed: {exc}"
                break
            if isinstance(fetched, (list, tuple)):
                for msg in fetched:
                    if msg is not None:
                        by_id[int(getattr(msg, "id", 0) or 0)] = msg
            elif fetched is not None:
                by_id[int(getattr(fetched, "id", 0) or 0)] = fetched

        for rec in group:
            mid = int(rec.get("message_id") or 0)
            if mid not in by_id and fetch_error:
                if fetch_error != "flood_wait":
                    task_store.mark_finished(
                        group_chat_id,
                        mid,
                        task_store.TASK_STATUS_FAILED,
                        error=fetch_error,
                    )
                    download_stat.mark_download_finished(
                        group_chat_id, mid, "failed", error=fetch_error
                    )
                failed += 1
                errors.append({"key": str(rec.get("key")), "reason": fetch_error})
                continue
            ok, reason = await _enqueue_record(
                rec,
                application,
                force=force,
                prefetched_message=by_id.get(mid),
                fetch_attempted=True,
            )
            if ok:
                retried += 1
            else:
                failed += 1
                errors.append({"key": str(rec.get("key")), "reason": reason})
    return {"retried": retried, "failed": failed, "errors": errors}


def pause_all_active_for_global() -> int:
    """Atomically pause all pending/downloading tasks for global pause control."""
    raw_mem, _, _ = download_stat.get_download_snapshot()
    terminal_mem_keys: set[str] = set()
    downloading_mem: list[tuple[Any, Any, str]] = []
    for cid, msgs in raw_mem.items():
        for mid, stat in msgs.items():
            key = f"{cid}:{mid}"
            status = stat.get("status")
            if status in DONE_STATUSES:
                terminal_mem_keys.add(key)
                continue
            if status != "downloading":
                continue
            if not download_stat.request_task_pause(cid, mid, paused_by="global"):
                terminal_mem_keys.add(key)
                continue
            downloading_mem.append((cid, mid, key))

    paused_keys = set(
        task_store.pause_all_unfinished(
            paused_by="global", exclude_keys=terminal_mem_keys
        )
    )
    extra_count = 0
    for cid, mid, key in downloading_mem:
        if key not in paused_keys:
            task_store.mark_paused(cid, mid, paused_by="global")
            extra_count += 1
    return len(paused_keys) + extra_count


def _should_abort_global_resume(application: Any) -> bool:
    """Return True when global resume should stop leaving remaining rows paused."""
    if download_stat.get_download_state() is DownloadState.StopDownload:
        return True
    return getattr(application, "is_running", True) is False


async def _wait_global_resume_cooldown(application: Any) -> bool:
    """Wait out FloodWait cooldown while aborting early on pause or shutdown."""

    async def _sleep_until_resumed(seconds: float, _node: Any = None) -> bool:
        remaining = max(float(seconds or 0), 0.0)
        while remaining > 0:
            if _should_abort_global_resume(application):
                return False
            step = min(remaining, 1.0)
            await asyncio.sleep(step)
            remaining -= step
        return not _should_abort_global_resume(application)

    return await flood_wait.wait_for_cooldown(sleep_func=_sleep_until_resumed)


async def _fetch_resume_chunk(
    client: Any,
    chat_id: Any,
    message_ids: list[int],
    application: Any,
) -> tuple[Optional[dict[int, Any]], str]:
    """Batch-fetch up to 200 messages for global resume with FloodWait cooldown."""
    fetch_arg: Any = message_ids[0] if len(message_ids) == 1 else message_ids
    flood_attempts = 0
    flood_total = 0.0
    while True:
        if not await _wait_global_resume_cooldown(application):
            return None, "paused"
        try:
            fetched = await client.get_messages(chat_id=chat_id, message_ids=fetch_arg)
            break
        except _FLOOD_ERROR_TYPES as wait_err:
            wait_val = max(int(getattr(wait_err, "value", 60) or 60), 1)
            flood_attempts += 1
            flood_total += wait_val
            flood_wait.record_flood_wait(wait_val)
            if (
                flood_attempts > MAX_BATCH_FLOOD_ATTEMPTS
                or flood_total > flood_wait.MAX_FLOOD_WAIT_TOTAL
            ):
                logger.warning(
                    f"resume_globally_paused FloodWait cap exceeded for {chat_id} "
                    f"({int(flood_total)}s); remaining tasks stay paused"
                )
                return None, "flood_wait"
            logger.warning(
                f"resume_globally_paused FloodWait {wait_val}s for {chat_id}; waiting"
            )
        except Exception as exc:
            return None, f"message fetch failed: {exc}"

    by_id: dict[int, Any] = {}
    if isinstance(fetched, (list, tuple)):
        for msg in fetched:
            if msg is not None:
                by_id[int(getattr(msg, "id", 0) or 0)] = msg
    elif fetched is not None:
        by_id[int(getattr(fetched, "id", 0) or 0)] = fetched
    return by_id, ""


async def _resume_record_chunk(
    chunk: list[dict[str, Any]],
    group_chat_id: Any,
    client: Any,
    application: Any,
) -> tuple[int, bool]:
    """Fetch and re-enqueue one <=200-ID chunk for global resume."""
    msg_ids = [int(rec.get("message_id") or 0) for rec in chunk]
    by_id, err = await _fetch_resume_chunk(client, group_chat_id, msg_ids, application)
    if by_id is None:
        if err in ("paused", "flood_wait"):
            return 0, True
        for rec in chunk:
            mid = int(rec.get("message_id") or 0)
            task_store.mark_finished(
                group_chat_id,
                mid,
                task_store.TASK_STATUS_FAILED,
                error=err,
            )
            download_stat.mark_download_finished(
                group_chat_id, mid, "failed", error=err
            )
        return 0, False

    resumed = 0
    for rec in chunk:
        if _should_abort_global_resume(application):
            return resumed, True
        mid = int(rec.get("message_id") or 0)
        ok, _ = await _enqueue_record(
            rec,
            application,
            prefetched_message=by_id.get(mid),
            fetch_attempted=True,
        )
        if ok:
            resumed += 1
    return resumed, False


async def resume_globally_paused(application: Any) -> int:
    """Re-enqueue globally paused tasks in bounded keyset batches."""
    # pylint: disable=global-statement,too-many-locals
    global _global_resume_active, _global_resume_pending
    resumed = 0
    while True:
        with _global_resume_lock:
            if _global_resume_active:
                _global_resume_pending = True
                logger.debug(
                    "resume_globally_paused already running; queued a follow-up pass"
                )
                return resumed
            _global_resume_active = True
            _global_resume_pending = False

        cursor = ""
        try:
            while not _should_abort_global_resume(application):
                batch = task_store.list_paused_by_global_batch(
                    after_key=cursor, limit=RESUME_BATCH_SIZE
                )
                if not batch:
                    break
                cursor = str(batch[-1].get("key") or "")

                grouped: dict[tuple[bool, str], list[dict[str, Any]]] = {}
                for rec in batch:
                    is_dm = str(rec.get("source") or "") == "dm_forward"
                    grouped.setdefault((is_dm, str(rec.get("chat_id"))), []).append(rec)

                aborted = False
                for group in grouped.values():
                    if _should_abort_global_resume(application):
                        aborted = True
                        break
                    client = _resolve_client_for_record(group[0], application)
                    add_fn = getattr(application, "add_download_task_fn", None)
                    if client is None or not callable(add_fn):
                        continue
                    group_chat_id = group[0].get("chat_id")
                    for offset in range(0, len(group), RESUME_BATCH_SIZE):
                        chunk = group[offset : offset + RESUME_BATCH_SIZE]
                        chunk_resumed, aborted = await _resume_record_chunk(
                            chunk, group_chat_id, client, application
                        )
                        resumed += chunk_resumed
                        if aborted:
                            break
                    if aborted:
                        break
                if aborted or len(batch) < RESUME_BATCH_SIZE:
                    break
                await asyncio.sleep(0)
        finally:
            with _global_resume_lock:
                _global_resume_active = False
                rerun = _global_resume_pending
                _global_resume_pending = False
        if not rerun:
            return resumed
