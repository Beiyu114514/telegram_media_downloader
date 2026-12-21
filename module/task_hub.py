"""Unified task view & transfer control hub shared by Web API and Telegram Bot.

Merges live in-memory speed/progress from ``download_stat`` with durable
``error``, ``skip_reason``, ``source``, ``media_group_id``, ``resume_bytes``,
``paused_by``, and ``ad_notice`` metadata from SQLite ``task_store``.
"""

from __future__ import annotations

import os
import sys
import threading
from typing import Any, Iterable, Optional, Tuple

from loguru import logger

from module import download_stat, resumable_download, task_store
from module.app import TaskNode, TaskType
from module.download_stat import DownloadState

ACTIVE_STATUSES = ("downloading", "paused", "pending")
DONE_STATUSES = ("completed", "failed", "skipped")

_inflight_lock = threading.Lock()
_inflight_enqueues: set[str] = set()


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


def _invalidate_queued(chat_id: Any, message_id: Any) -> None:
    """Invalidate any stale queued entry for ``(chat_id, message_id)``."""
    md = _media_downloader_module()
    fn = getattr(md, "invalidate_queued_task", None) if md is not None else None
    if callable(fn):
        fn(chat_id, message_id)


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
        display_status = "paused" if global_paused else "downloading"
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


def build_unified_tasks(*, hide_file_name: bool = False) -> list[dict[str, Any]]:
    """Return merged task DTOs combining live stats and SQLite task metadata."""
    raw_mem, global_state, _ = download_stat.get_download_snapshot()
    global_paused = global_state is DownloadState.StopDownload

    merged: dict[str, dict[str, Any]] = {}
    try:
        stored_records = task_store.list_tasks()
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


def build_live_view(  # pylint: disable=too-many-locals
    *, hide_file_name: bool = False
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Build active task DTOs and exact aggregate counts without parsing history JSON."""
    raw_mem, global_state, total_speed = download_stat.get_download_snapshot()
    global_paused = global_state is DownloadState.StopDownload

    try:
        active_recs, other_rows = task_store.get_live_snapshot_records()
    except Exception as exc:
        logger.debug(f"task_store.get_live_snapshot_records unavailable: {exc}")
        active_recs, other_rows = [], []

    active_merged: dict[str, dict[str, Any]] = {}
    for rec in active_recs:
        dto = _seed_dto_from_record(
            rec, global_paused=global_paused, hide_file_name=hide_file_name
        )
        active_merged[dto["id"]] = dto

    other_by_key = {row["key"]: row for row in other_rows}
    for chat_id, messages in raw_mem.items():
        for msg_id, stat in messages.items():
            key = f"{chat_id}:{msg_id}"
            other = other_by_key.get(key)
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
                    "total_bytes": 0,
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
        "paused_count": 0,
        "completed_count": 0,
        "failed_count": 0,
        "skipped_count": 0,
        "total_downloaded_bytes": 0,
        "in_progress_total_bytes": 0,
        "in_progress_downloaded_bytes": 0,
        "updated_at": 0.0,
        "global_paused": global_paused,
        "total_speed": max(int(total_speed or 0), 0),
    }

    for row in other_rows:
        if row["key"] in active_merged:
            continue
        st = row["status"]
        if st == "paused":
            counts["paused_count"] += 1
            counts["in_progress_downloaded_bytes"] += max(
                int(row.get("downloaded_bytes") or 0), 0
            )
        elif st == "completed":
            counts["completed_count"] += 1
        elif st == "failed":
            counts["failed_count"] += 1
        elif st == "skipped":
            counts["skipped_count"] += 1
        counts["total_downloaded_bytes"] += max(
            int(row.get("downloaded_bytes") or 0), 0
        )
        upd = float(row.get("updated_at") or 0)
        if upd > counts["updated_at"]:
            counts["updated_at"] = upd

    downloading_tasks: list[dict[str, Any]] = []
    for item in active_merged.values():
        st = item["status"]
        counts["total_downloaded_bytes"] += max(int(item["downloaded_bytes"] or 0), 0)
        upd = float(item.get("updated_at") or 0)
        if upd > counts["updated_at"]:
            counts["updated_at"] = upd
        if st == "downloading":
            downloading_tasks.append(item)
            counts["in_progress_total_bytes"] += max(int(item["total_bytes"] or 0), 0)
            counts["in_progress_downloaded_bytes"] += max(
                int(item["downloaded_bytes"] or 0), 0
            )
        elif st == "paused":
            counts["paused_count"] += 1
            counts["in_progress_total_bytes"] += max(int(item["total_bytes"] or 0), 0)
            counts["in_progress_downloaded_bytes"] += max(
                int(item["downloaded_bytes"] or 0), 0
            )
        elif st == "completed":
            counts["completed_count"] += 1
        elif st == "failed":
            counts["failed_count"] += 1
        elif st == "skipped":
            counts["skipped_count"] += 1

    downloading_tasks.sort(
        key=lambda item: float(item.get("updated_at") or 0), reverse=True
    )
    return downloading_tasks, counts


def _find_mem_stat(chat_id: Any, message_id: Any) -> Optional[dict[str, Any]]:
    """Return a copy of the matching in-memory stat row if present."""
    raw_mem, _, _ = download_stat.get_download_snapshot()
    target_chat = str(chat_id)
    target_msg = str(message_id)
    for raw_chat, messages in raw_mem.items():
        if str(raw_chat) != target_chat:
            continue
        for raw_msg, stat in messages.items():
            if str(raw_msg) == target_msg:
                return dict(stat)
    return None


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

    _invalidate_queued(chat_id, message_id)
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
    return True, "ok"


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
        download_stat.reset_task_stat(chat_id, message_id)
        task_store.increment_retry_count(chat_id, message_id)
        added = await add_fn(message, node)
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
        fetch_arg: Any = msg_ids[0] if len(msg_ids) == 1 else msg_ids
        by_id: dict[int, Any] = {}
        fetch_error = ""
        try:
            fetched = await client.get_messages(
                chat_id=group_chat_id, message_ids=fetch_arg
            )
            if isinstance(fetched, (list, tuple)):
                for msg in fetched:
                    if msg is not None:
                        by_id[int(getattr(msg, "id", 0) or 0)] = msg
            elif fetched is not None:
                by_id[int(getattr(fetched, "id", 0) or 0)] = fetched
        except Exception as exc:
            fetch_error = f"message fetch failed: {exc}"

        for rec in group:
            mid = int(rec.get("message_id") or 0)
            if fetch_error:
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
    """Mark all pending/downloading tasks as paused by global pause control."""
    count = 0
    raw_mem, _, _ = download_stat.get_download_snapshot()
    seen: set[str] = set()
    for rec in task_store.get_unfinished_tasks():
        cid = rec.get("chat_id")
        mid = rec.get("message_id")
        key = f"{cid}:{mid}"
        seen.add(key)
        if not download_stat.request_task_pause(cid, mid, paused_by="global"):
            continue
        task_store.mark_paused(
            cid,
            mid,
            paused_by="global",
            resume_path=str(rec.get("resume_path") or ""),
            resume_bytes=int(rec.get("resume_bytes") or 0),
        )
        count += 1
    for cid, msgs in raw_mem.items():
        for mid, stat in msgs.items():
            key = f"{cid}:{mid}"
            if key in seen or stat.get("status") != "downloading":
                continue
            if not download_stat.request_task_pause(cid, mid, paused_by="global"):
                continue
            task_store.mark_paused(cid, mid, paused_by="global")
            count += 1
    return count


async def resume_globally_paused(application: Any) -> int:
    """Re-enqueue tasks that were paused by a global pause action."""
    resumed = 0
    for rec in task_store.list_tasks(status=task_store.TASK_STATUS_PAUSED):
        if rec.get("paused_by") != "global":
            continue
        ok, _ = await _enqueue_record(rec, application)
        if ok:
            resumed += 1
    return resumed
