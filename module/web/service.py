"""Read-only service layer that turns download internals into API DTOs."""

import os
import time
from typing import List, Optional

import utils
from module.download_stat import (
    DownloadState,
    get_download_result,
    get_download_state,
    get_total_download_speed,
)

STATUS_DOWNLOADING = "downloading"
STATUS_PAUSED = "paused"
STATUS_COMPLETED = "completed"
STATUS_FAILED = "failed"
STATUS_SKIPPED = "skipped"

ACTIVE_STATUSES = (STATUS_DOWNLOADING, STATUS_PAUSED)
DONE_STATUSES = (STATUS_COMPLETED, STATUS_FAILED, STATUS_SKIPPED)

SORT_FIELDS = {
    "updated_at",
    "started_at",
    "file_name",
    "progress",
    "speed_bps",
    "total_bytes",
    "downloaded_bytes",
    "message_id",
    "chat_id",
}


def _is_paused() -> bool:
    """Whether the global downloader is currently paused."""
    return get_download_state() is DownloadState.StopDownload


def _as_int(value: object, default: int = 0) -> int:
    """Coerce a value to int without raising on unexpected input."""
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (int, float)):
        return int(value)
    if isinstance(value, str):
        try:
            return int(value)
        except ValueError:
            return default
    return default


def _message_id_value(message_id):
    """Prefer numeric message ids in JSON, fall back to the raw value."""
    try:
        return int(message_id)
    except (TypeError, ValueError):
        return str(message_id)


def _build_task(chat_id, message_id, stat: dict, paused: bool) -> dict:
    """Convert one internal download stat into a stable Task DTO."""
    total_bytes = max(_as_int(stat.get("total_size")), 0)
    downloaded_bytes = max(_as_int(stat.get("down_byte")), 0)

    status = stat.get("status") or STATUS_DOWNLOADING
    if status == STATUS_DOWNLOADING:
        if 0 < total_bytes <= downloaded_bytes:
            status = STATUS_COMPLETED
        elif paused:
            status = STATUS_PAUSED
    elif status == STATUS_COMPLETED and total_bytes <= 0:
        # Completed tasks reported explicitly without a known size.
        status = STATUS_COMPLETED

    if status == STATUS_COMPLETED:
        progress = 100.0
        speed_bps = 0
        eta_seconds = None
    elif status in (STATUS_DOWNLOADING, STATUS_PAUSED):
        progress = (
            round(min(downloaded_bytes / total_bytes * 100, 100.0), 1)
            if total_bytes > 0
            else 0.0
        )
        speed_bps = (
            0
            if status == STATUS_PAUSED
            else max(_as_int(stat.get("download_speed")), 0)
        )
        remaining = total_bytes - downloaded_bytes
        eta_seconds = (
            int(remaining / speed_bps)
            if status == STATUS_DOWNLOADING and remaining > 0 and speed_bps > 0
            else None
        )
    else:
        progress = (
            round(min(downloaded_bytes / total_bytes * 100, 100.0), 1)
            if total_bytes > 0
            else 0.0
        )
        speed_bps = 0
        eta_seconds = None

    raw_path = str(
        stat.get("file_path") or stat.get("save_path") or stat.get("file_name") or ""
    )
    save_path = raw_path.replace("\\", "/")
    raw_display_name = str(stat.get("file_name") or raw_path)
    display_name = os.path.basename(raw_display_name.replace("\\", "/"))
    if not display_name:
        display_name = os.path.basename(save_path)
    started_at = stat.get("started_at", stat.get("start_time"))
    updated_at = stat.get("updated_at", stat.get("end_time"))

    return {
        "id": f"{chat_id}:{message_id}",
        "chat_id": str(chat_id),
        "message_id": _message_id_value(message_id),
        "task_id": stat.get("task_id"),
        "file_name": display_name,
        "save_path": save_path,
        "total_bytes": total_bytes,
        "downloaded_bytes": downloaded_bytes,
        "progress": progress,
        "speed_bps": speed_bps,
        "eta_seconds": eta_seconds,
        "status": status,
        "started_at": started_at,
        "updated_at": updated_at,
    }


def build_tasks() -> List[dict]:
    """Snapshot all known tasks as DTOs, newest activity first."""
    raw = get_download_result()
    paused = _is_paused()
    tasks = []
    for chat_id, messages in raw.items():
        for message_id, stat in messages.items():
            tasks.append(_build_task(chat_id, message_id, stat, paused))
    tasks.sort(key=lambda task: task.get("updated_at") or 0, reverse=True)
    return tasks


def build_summary(tasks: Optional[List[dict]] = None) -> dict:
    """Build the global summary payload."""
    if tasks is None:
        tasks = build_tasks()

    paused = _is_paused()
    active_tasks = [task for task in tasks if task["status"] in ACTIVE_STATUSES]

    summary = {
        "version": utils.__version__,
        "state": "paused" if paused else "running",
        "speed_bps": 0
        if paused or not active_tasks
        else max(_as_int(get_total_download_speed()), 0),
        "active_count": len(active_tasks),
        "completed_count": sum(
            1 for task in tasks if task["status"] == STATUS_COMPLETED
        ),
        "failed_count": sum(1 for task in tasks if task["status"] == STATUS_FAILED),
        "skipped_count": sum(1 for task in tasks if task["status"] == STATUS_SKIPPED),
        "total_downloaded_bytes": sum(task["downloaded_bytes"] for task in tasks),
        "active_total_bytes": sum(task["total_bytes"] for task in active_tasks),
        "active_downloaded_bytes": sum(
            task["downloaded_bytes"] for task in active_tasks
        ),
        "updated_at": time.time(),
    }
    return summary


def _sort_value(task: dict, field: str) -> tuple:
    """Return a comparable sort key handling missing values."""
    value = task.get(field)
    if value is None:
        return (1, 0)
    if isinstance(value, str):
        return (0, value.lower())
    return (0, value)


def query_tasks(
    tasks: List[dict],
    tab: str = "active",
    query: str = "",
    page: int = 1,
    page_size: int = 50,
    sort: str = "updated_at",
    order: str = "desc",
) -> dict:
    """Filter, sort and paginate task DTOs."""
    if tab == "done":
        selected = [task for task in tasks if task["status"] in DONE_STATUSES]
    elif tab == "all":
        selected = list(tasks)
    else:
        selected = [task for task in tasks if task["status"] in ACTIVE_STATUSES]

    needle = (query or "").strip().lower()
    if needle:
        selected = [
            task
            for task in selected
            if needle in task["file_name"].lower()
            or needle in task["save_path"].lower()
            or needle in task["chat_id"].lower()
            or needle in str(task["message_id"]).lower()
            or needle in task["status"].lower()
        ]

    if sort not in SORT_FIELDS:
        sort = "updated_at"
    reverse = order != "asc"
    selected.sort(key=lambda task: _sort_value(task, sort), reverse=reverse)

    page_size = max(1, min(_as_int(page_size, 50), 200))
    total = len(selected)
    total_pages = max(1, (total + page_size - 1) // page_size)
    page = max(1, min(_as_int(page, 1), total_pages))

    start = (page - 1) * page_size
    return {
        "items": selected[start : start + page_size],
        "page": page,
        "page_size": page_size,
        "total": total,
        "total_pages": total_pages,
    }


def list_downloads(
    tab: str = "active",
    query: str = "",
    page: int = 1,
    page_size: int = 50,
    sort: str = "updated_at",
    order: str = "desc",
) -> dict:
    """List download tasks for the REST API."""
    return query_tasks(
        build_tasks(),
        tab=tab,
        query=query,
        page=page,
        page_size=page_size,
        sort=sort,
        order=order,
    )


def build_live_snapshot() -> dict:
    """Build the payload pushed over SSE."""
    tasks = build_tasks()
    active_tasks = [task for task in tasks if task["status"] in ACTIVE_STATUSES]
    summary = build_summary(tasks)
    # Keep the snapshot deterministic while idle so the SSE loop can detect
    # real changes instead of treating the current wall-clock time as one.
    summary["updated_at"] = max(
        (task.get("updated_at") or 0 for task in tasks),
        default=0,
    )
    return {
        "summary": summary,
        "tasks": active_tasks,
    }
