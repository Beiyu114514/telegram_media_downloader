"""Read-only service layer that turns download internals into API DTOs."""

import math
import os
import time
from typing import List, Optional, Tuple

import utils
from module.download_stat import (
    DownloadState,
    get_download_snapshot,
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


def _snapshot() -> Tuple[dict, bool, int]:
    """Return download stats, paused flag, and total speed as a tuple."""
    raw, state, total_speed = get_download_snapshot()
    return raw, state is DownloadState.StopDownload, total_speed


def _as_int(value: object, default: int = 0) -> int:
    """Coerce a value to int without raising on unexpected or non-finite input."""
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if math.isfinite(value) else default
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


def _numeric_sort_key(value) -> float:
    """Convert numeric values to finite floats for stable descending sort."""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value) if math.isfinite(value) else 0.0
    return 0.0


def _build_task(
    chat_id,
    message_id,
    stat: dict,
    paused: bool,
    hide_file_name: bool = False,
) -> dict:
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
    save_path = "" if hide_file_name else raw_path.replace("\\", "/")
    raw_display_name = str(stat.get("file_name") or raw_path)
    display_name = os.path.basename(raw_display_name.replace("\\", "/"))
    if not display_name and not hide_file_name:
        display_name = os.path.basename(save_path)

    started_at = stat.get("started_at")
    if started_at is None:
        started_at = stat.get("start_time")
    updated_at = stat.get("updated_at")
    if updated_at is None:
        updated_at = stat.get("end_time")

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


def _build_tasks_from_raw(
    raw: dict, paused: bool, hide_file_name: bool = False
) -> List[dict]:
    """Build sorted Task DTOs from a raw download stats mapping."""
    tasks = []
    for chat_id, messages in raw.items():
        for message_id, stat in messages.items():
            tasks.append(_build_task(chat_id, message_id, stat, paused, hide_file_name))
    tasks.sort(
        key=lambda task: (
            _numeric_sort_key(task.get("updated_at")),
            str(task.get("chat_id", "")),
            str(task.get("message_id", "")),
        ),
        reverse=True,
    )
    return tasks


def build_tasks(hide_file_name: bool = False) -> List[dict]:
    """Snapshot all known tasks as DTOs, newest activity first."""
    raw, paused, _ = _snapshot()
    return _build_tasks_from_raw(raw, paused, hide_file_name=hide_file_name)


def build_summary(
    tasks: Optional[List[dict]] = None,
    hide_file_name: bool = False,
) -> dict:
    """Build the global summary payload from a single consistent snapshot."""
    raw, paused, total_speed = _snapshot()
    if tasks is None:
        tasks = _build_tasks_from_raw(raw, paused, hide_file_name=hide_file_name)

    active_tasks = [task for task in tasks if task["status"] in ACTIVE_STATUSES]

    return {
        "version": utils.__version__,
        "state": "paused" if paused else "running",
        "speed_bps": 0 if paused or not active_tasks else max(_as_int(total_speed), 0),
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


def _sort_key(value):
    """Build a comparable tuple key placing numeric values before strings."""
    if isinstance(value, bool):
        return (0, float(int(value)))
    if isinstance(value, (int, float)):
        return (0, float(value) if math.isfinite(value) else 0.0)
    return (1, str(value).lower())


def query_tasks(
    tasks: List[dict],
    tab: str = "active",
    query: str = "",
    page: int = 1,
    page_size: int = 50,
    sort: str = "updated_at",
    order: str = "desc",
    hide_file_name: bool = False,
) -> dict:
    """Filter, sort and paginate task DTOs with None always sorted last."""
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
            if needle in str(task.get("file_name", "")).lower()
            or (not hide_file_name and needle in str(task.get("save_path", "")).lower())
            or needle in str(task.get("chat_id", "")).lower()
            or needle in str(task.get("message_id", "")).lower()
            or needle in str(task.get("status", "")).lower()
        ]

    if sort not in SORT_FIELDS:
        sort = "updated_at"
    reverse = order != "asc"
    present = [task for task in selected if task.get(sort) is not None]
    missing = [task for task in selected if task.get(sort) is None]
    present.sort(key=lambda task: _sort_key(task.get(sort)), reverse=reverse)
    selected = present + missing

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
    hide_file_name: bool = False,
) -> dict:
    """List download tasks for the REST API."""
    return query_tasks(
        build_tasks(hide_file_name=hide_file_name),
        tab=tab,
        query=query,
        page=page,
        page_size=page_size,
        sort=sort,
        order=order,
        hide_file_name=hide_file_name,
    )


def build_live_snapshot(hide_file_name: bool = False) -> dict:
    """Build the payload pushed over SSE from a single atomic snapshot."""
    raw, paused, total_speed = _snapshot()
    tasks = _build_tasks_from_raw(raw, paused, hide_file_name=hide_file_name)
    active_tasks = [task for task in tasks if task["status"] in ACTIVE_STATUSES]
    summary = {
        "version": utils.__version__,
        "state": "paused" if paused else "running",
        "speed_bps": 0 if paused or not active_tasks else max(_as_int(total_speed), 0),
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
        "updated_at": max(
            (_numeric_sort_key(task.get("updated_at")) for task in tasks),
            default=0,
        ),
    }
    return {
        "summary": summary,
        "tasks": active_tasks,
    }
