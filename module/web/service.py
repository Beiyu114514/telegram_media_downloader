"""Read-only service layer that turns download internals into API DTOs."""

import math
import os
import secrets
import threading
import time
from collections import OrderedDict
from typing import Any, List, Optional, Sequence, Tuple, cast

from loguru import logger

import utils
from module import task_hub, task_store
from module.download_stat import (
    DownloadState,
    clear_finished_downloads,
    get_download_snapshot,
    get_speed_history,
)

STATUS_DOWNLOADING = "downloading"
STATUS_PENDING = "pending"
STATUS_PAUSED = "paused"
STATUS_COMPLETED = "completed"
STATUS_FAILED = "failed"
STATUS_SKIPPED = "skipped"

ACTIVE_STATUSES = (STATUS_DOWNLOADING,)
DONE_STATUSES = (STATUS_COMPLETED, STATUS_FAILED, STATUS_SKIPPED)
VALID_STATUSES = set(
    (STATUS_DOWNLOADING, STATUS_PENDING, STATUS_PAUSED) + DONE_STATUSES
)

MAX_RETRY_JOBS = 64
_retry_jobs_lock = threading.Lock()
_retry_jobs: OrderedDict[str, dict] = OrderedDict()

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


def build_tasks(
    hide_file_name: bool = False,
    statuses: Optional[Sequence[str]] = None,
) -> List[dict]:
    """Snapshot unified tasks (live memory + SQLite metadata), newest first."""
    tasks = task_hub.build_unified_tasks(
        hide_file_name=hide_file_name,
        statuses=statuses,
    )
    tasks.sort(
        key=lambda task: (
            _numeric_sort_key(task.get("updated_at")),
            str(task.get("chat_id", "")),
            str(task.get("message_id", "")),
        ),
        reverse=True,
    )
    return tasks


def _collect_chat_counts(application) -> dict:
    """Summarize configured chat statuses without mutating application state."""
    counts = {"total": 0, "running": 0, "idle": 0, "stopped": 0, "completed": 0}
    if application is None:
        return counts
    configs = getattr(application, "chat_download_config", None) or {}
    for cfg in list(configs.values()):
        counts["total"] += 1
        scan_task = getattr(cfg, "scan_task", None)
        node = getattr(cfg, "node", None)
        stopped = bool(getattr(node, "is_stop_transmission", False))
        last_error = bool(getattr(cfg, "last_error", ""))
        active = (
            scan_task is not None
            and callable(getattr(scan_task, "done", None))
            and not scan_task.done()
        )
        need_check = bool(getattr(cfg, "need_check", False))
        total_task = int(getattr(cfg, "total_task", 0) or 0)
        finish_task = int(getattr(cfg, "finish_task", 0) or 0)
        if active:
            counts["running"] += 1
        elif stopped or last_error:
            counts["stopped"] += 1
        elif need_check:
            if finish_task < total_task:
                counts["running"] += 1
            else:
                counts["completed"] += 1
        else:
            counts["idle"] += 1
    return counts


def _get_bot_instance():
    """Return the singleton DownloadBot if importable, else None."""
    try:
        from module import bot as bot_module  # pylint: disable=import-outside-toplevel

        return getattr(bot_module, "_bot", None)
    except Exception:  # pylint: disable=broad-except
        return None


def _collect_bot_counts() -> dict:
    """Return lightweight bot task/rule counts for the summary bar and sidebar."""
    bot_inst = _get_bot_instance()
    if bot_inst is None:
        return {"ready": False, "active_count": 0, "listen_count": 0}
    active_getter = getattr(bot_inst, "get_active_tasks_snapshot", None)
    listen_getter = getattr(bot_inst, "get_listen_rules_snapshot", None)
    active_count = len(active_getter()) if callable(active_getter) else 0
    listen_count = len(listen_getter()) if callable(listen_getter) else 0
    ready = getattr(bot_inst, "bot", None) is not None and bool(
        getattr(bot_inst, "is_running", False)
    )
    return {
        "ready": ready,
        "active_count": active_count,
        "listen_count": listen_count,
    }


def _enrich_chat_titles(tasks: List[dict], application) -> None:
    """Attach optional chat_title metadata when configured chats carry it."""
    if application is None or not tasks:
        return
    configs = getattr(application, "chat_download_config", None) or {}
    title_map = {}
    for key, cfg in list(configs.items()):
        node = getattr(cfg, "node", None)
        title = str(
            getattr(node, "chat_title", "") or getattr(cfg, "topic_title", "") or ""
        )
        if title:
            title_map[str(key)] = title
            raw_id = getattr(cfg, "chat_id", None)
            if raw_id is not None:
                title_map[str(raw_id)] = title
    for task in tasks:
        if task["chat_id"] in title_map:
            task["chat_title"] = title_map[task["chat_id"]]


def build_summary(
    tasks: Optional[List[dict]] = None,
    hide_file_name: bool = False,
    application=None,
) -> dict:
    """Build the global summary payload without loading full history/queue JSON."""
    if tasks is None:
        return cast(
            dict,
            build_live_snapshot(hide_file_name=hide_file_name, application=application)[
                "summary"
            ],
        )

    _, paused, total_speed = _snapshot()
    active_tasks = [task for task in tasks if task["status"] in ACTIVE_STATUSES]
    in_progress_tasks = [
        task for task in tasks if task["status"] in (STATUS_DOWNLOADING, STATUS_PAUSED)
    ]

    return {
        "version": utils.__version__,
        "state": "paused" if paused else "running",
        "speed_bps": 0 if paused or not active_tasks else max(_as_int(total_speed), 0),
        "speed_history": get_speed_history(),
        "active_count": len(active_tasks),
        "queued_count": sum(1 for task in tasks if task["status"] == STATUS_PENDING),
        "paused_count": sum(1 for task in tasks if task["status"] == STATUS_PAUSED),
        "completed_count": sum(
            1 for task in tasks if task["status"] == STATUS_COMPLETED
        ),
        "failed_count": sum(1 for task in tasks if task["status"] == STATUS_FAILED),
        "skipped_count": sum(1 for task in tasks if task["status"] == STATUS_SKIPPED),
        "total_downloaded_bytes": sum(task["downloaded_bytes"] for task in tasks),
        "completed_downloaded_bytes": sum(
            task["downloaded_bytes"]
            for task in tasks
            if task["status"] == STATUS_COMPLETED
        ),
        "downloading_total_bytes": sum(task["total_bytes"] for task in active_tasks),
        "downloading_downloaded_bytes": sum(
            task["downloaded_bytes"] for task in active_tasks
        ),
        "byte_progress_known": bool(
            active_tasks and all(task["total_bytes"] > 0 for task in active_tasks)
        ),
        "paused_total_bytes": sum(
            task["total_bytes"] for task in tasks if task["status"] == STATUS_PAUSED
        ),
        "paused_downloaded_bytes": sum(
            task["downloaded_bytes"]
            for task in tasks
            if task["status"] == STATUS_PAUSED
        ),
        "active_total_bytes": sum(task["total_bytes"] for task in in_progress_tasks),
        "active_downloaded_bytes": sum(
            task["downloaded_bytes"] for task in in_progress_tasks
        ),
        "live_tasks_truncated": False,
        "chat_counts": _collect_chat_counts(application),
        "bot_counts": _collect_bot_counts(),
        "updated_at": time.time(),
    }


def _sort_key(value):
    """Build a comparable tuple key placing numeric values before strings."""
    if isinstance(value, bool):
        return (0, float(int(value)))
    if isinstance(value, (int, float)):
        return (0, float(value) if math.isfinite(value) else 0.0)
    return (1, str(value).lower())


def _select_filtered_tasks(
    tasks: List[dict],
    tab: str = "active",
    query: str = "",
    status: str = "",
    source: str = "",
    hide_file_name: bool = False,
) -> List[dict]:
    """Apply tab, status, source and search filters to task DTOs."""
    if tab == "done":
        selected = [task for task in tasks if task["status"] in DONE_STATUSES]
    elif tab == "queued":
        selected = [task for task in tasks if task["status"] == STATUS_PENDING]
    elif tab == "paused":
        selected = [task for task in tasks if task["status"] == STATUS_PAUSED]
    elif tab == "failed":
        selected = [task for task in tasks if task["status"] == STATUS_FAILED]
    elif tab == "all":
        selected = list(tasks)
    else:
        selected = [task for task in tasks if task["status"] in ACTIVE_STATUSES]

    status_filter = (status or "").strip().lower()
    if status_filter:
        selected = [task for task in selected if task.get("status") == status_filter]

    source_filter = (source or "").strip().lower()
    if source_filter:
        selected = [
            task
            for task in selected
            if str(task.get("source") or "").lower() == source_filter
        ]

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
            or needle in str(task.get("source", "")).lower()
            or needle in str(task.get("error", "")).lower()
            or needle in str(task.get("skip_reason", "")).lower()
            or needle in str(task.get("media_group_id", "")).lower()
        ]
    return selected


def query_tasks(
    tasks: List[dict],
    tab: str = "active",
    query: str = "",
    status: str = "",
    source: str = "",
    page: int = 1,
    page_size: int = 50,
    sort: str = "updated_at",
    order: str = "desc",
    hide_file_name: bool = False,
) -> dict:
    """Filter, sort and paginate task DTOs with None always sorted last."""
    selected = _select_filtered_tasks(
        tasks,
        tab=tab,
        query=query,
        status=status,
        source=source,
        hide_file_name=hide_file_name,
    )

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
    status: str = "",
    source: str = "",
    page: int = 1,
    page_size: int = 50,
    sort: str = "updated_at",
    order: str = "desc",
    hide_file_name: bool = False,
) -> dict:
    """List download tasks for the REST API using pure SQL pagination per tab."""
    if tab in ("queued", "paused", "failed", "done"):
        paged = task_hub.list_tab_page(
            tab,
            query=query,
            status=status,
            source=source,
            page=page,
            page_size=page_size,
            sort=sort if sort in SORT_FIELDS else "updated_at",
            order=order,
            hide_file_name=hide_file_name,
        )
        if paged is not None:
            return paged
    if tab == "queued":
        statuses: Optional[Sequence[str]] = (STATUS_PENDING,)
    elif tab == "active":
        statuses = (STATUS_DOWNLOADING,)
    elif tab == "paused":
        _, paused, _ = _snapshot()
        statuses = (
            (STATUS_PAUSED, STATUS_PENDING, STATUS_DOWNLOADING)
            if paused
            else (STATUS_PAUSED,)
        )
    elif tab == "failed":
        statuses = (STATUS_FAILED,)
    elif tab == "done":
        statuses = DONE_STATUSES
    else:
        statuses = None
    return query_tasks(
        build_tasks(hide_file_name=hide_file_name, statuses=statuses),
        tab=tab,
        query=query,
        status=status,
        source=source,
        page=page,
        page_size=page_size,
        sort=sort,
        order=order,
        hide_file_name=hide_file_name,
    )


def list_filtered_download_keys(
    tab: str = "active",
    query: str = "",
    status: str = "",
    source: str = "",
    hide_file_name: bool = False,
    limit: Optional[int] = None,
) -> List[str]:
    """Return every task key matching the current tab/filter from one snapshot."""
    if tab in ("queued", "paused", "failed", "done"):
        keys = task_hub.list_tab_keys(
            tab,
            query=query,
            status=status,
            source=source,
            hide_file_name=hide_file_name,
            limit=limit,
        )
        if keys is not None:
            return keys
    statuses = (STATUS_DOWNLOADING,) if tab == "active" else None
    selected = _select_filtered_tasks(
        build_tasks(hide_file_name=hide_file_name, statuses=statuses),
        tab=tab,
        query=query,
        status=status,
        source=source,
        hide_file_name=hide_file_name,
    )
    keys = [str(item["id"]) for item in selected]
    if limit is not None:
        keys = keys[: max(0, int(limit))]
    return keys


def build_live_snapshot(hide_file_name: bool = False, application=None) -> dict:
    """Build capped live SSE snapshot without parsing full queue/history JSON."""
    active_tasks, counts = task_hub.build_live_view(hide_file_name=hide_file_name)
    active_tasks.sort(
        key=lambda task: (
            _numeric_sort_key(task.get("updated_at")),
            str(task.get("chat_id", "")),
            str(task.get("message_id", "")),
        ),
        reverse=True,
    )
    _enrich_chat_titles(active_tasks, application)
    paused = bool(counts["global_paused"])
    total_speed = max(_as_int(counts["total_speed"]), 0)
    active_count = int(counts["active_count"])
    summary = {
        "version": utils.__version__,
        "state": "paused" if paused else "running",
        "speed_bps": 0 if paused or active_count <= 0 else total_speed,
        "speed_history": get_speed_history(),
        "active_count": active_count,
        "queued_count": int(counts["queued_count"]),
        "paused_count": int(counts["paused_count"]),
        "completed_count": int(counts["completed_count"]),
        "failed_count": int(counts["failed_count"]),
        "skipped_count": int(counts["skipped_count"]),
        "total_downloaded_bytes": int(counts["total_downloaded_bytes"]),
        "completed_downloaded_bytes": int(counts["completed_downloaded_bytes"]),
        "downloading_total_bytes": int(counts["downloading_total_bytes"]),
        "downloading_downloaded_bytes": int(counts["downloading_downloaded_bytes"]),
        "byte_progress_known": bool(counts.get("byte_progress_known", False)),
        "paused_total_bytes": int(counts["paused_total_bytes"]),
        "paused_downloaded_bytes": int(counts["paused_downloaded_bytes"]),
        "active_total_bytes": int(counts["in_progress_total_bytes"]),
        "active_downloaded_bytes": int(counts["in_progress_downloaded_bytes"]),
        "live_tasks_truncated": bool(counts["live_tasks_truncated"]),
        "chat_counts": _collect_chat_counts(application),
        "bot_counts": _collect_bot_counts(),
        "updated_at": _numeric_sort_key(counts["updated_at"]),
    }
    return {
        "summary": summary,
        "tasks": active_tasks,
    }


def _run_coro_on_loop(application, coro):
    """Execute an async coroutine safely on the application event loop."""
    import asyncio  # pylint: disable=import-outside-toplevel

    loop = getattr(application, "loop", None)
    if loop is None or not loop.is_running():
        raise RuntimeError("application event loop is unavailable")
    fut = asyncio.run_coroutine_threadsafe(coro, loop)
    try:
        return fut.result(timeout=20)
    except TimeoutError:
        fut.cancel()
        raise


def pause_download_task(task_key: str) -> Tuple[bool, str]:
    """Pause a single active or pending download task."""
    return task_hub.pause_task(task_key, paused_by="task")


def resume_download_task(
    task_key: str, application, *, force: bool = False
) -> Tuple[bool, str]:
    """Resume a single paused task using the client matching its source."""
    return cast(
        Tuple[bool, str],
        _run_coro_on_loop(
            application, task_hub.resume_task(task_key, application, force=force)
        ),
    )


def retry_download_task(
    task_key: str, application, *, force: bool = False
) -> Tuple[bool, str]:
    """Retry a single failed task using the client matching its source."""
    return cast(
        Tuple[bool, str],
        _run_coro_on_loop(
            application, task_hub.retry_task(task_key, application, force=force)
        ),
    )


def retry_all_failed_downloads(
    application,
    *,
    chat_id: Optional[Any] = None,
    source: Optional[str] = None,
    media_group_id: Optional[str] = None,
    message_ids: Optional[List[Any]] = None,
    force: bool = False,
) -> dict:
    """Batch-retry matching failed tasks across user/bot clients."""
    return cast(
        dict,
        _run_coro_on_loop(
            application,
            task_hub.retry_all_failed(
                application,
                chat_id=chat_id,
                source=source,
                media_group_id=media_group_id,
                message_ids=message_ids,
                force=force,
            ),
        ),
    )


class TooManyJobsError(Exception):
    """Raised when concurrent background retry/batch jobs hit the configured cap."""


JOB_RESULT_TTL_SECONDS = 1800.0
MAX_RETRY_JOB_ERRORS = 200
MAX_CONCURRENT_RETRY_JOBS = 2
MAX_CONCURRENT_BATCH_JOBS = 4
MAX_EXCLUDED_BATCH_KEYS = 2000


def _prune_job_registry_locked(
    store: OrderedDict[str, dict], max_entries: int, now: Optional[float] = None
) -> None:
    """Evict expired finished jobs and enforce ``max_entries`` while holding lock."""
    cur = time.time() if now is None else now
    expired = [
        jid
        for jid, item in store.items()
        if item.get("finished_at") is not None
        and cur - float(item["finished_at"]) >= JOB_RESULT_TTL_SECONDS
    ]
    for jid in expired:
        store.pop(jid, None)
    while len(store) > max_entries:
        evict_id: Optional[str] = None
        for jid, item in store.items():
            if item.get("finished_at") is not None:
                evict_id = jid
                break
        if evict_id is None:
            store.popitem(last=False)
        else:
            store.pop(evict_id, None)


def get_retry_job_status(job_id: str) -> Optional[dict]:
    """Return a snapshot of a background batch-retry job, if known."""
    with _retry_jobs_lock:
        _prune_job_registry_locked(_retry_jobs, MAX_RETRY_JOBS)
        job = _retry_jobs.get(job_id)
        if job is None:
            return None
        snapshot = dict(job)
        snapshot["errors"] = list(job.get("errors") or [])
        return snapshot


def start_retry_all_failed_job(
    application,
    *,
    chat_id: Optional[Any] = None,
    source: Optional[str] = None,
    media_group_id: Optional[str] = None,
    message_ids: Optional[List[Any]] = None,
    force: bool = False,
) -> dict:
    """Schedule batch-retry asynchronously so HTTP requests never time out."""
    import asyncio  # pylint: disable=import-outside-toplevel

    loop = getattr(application, "loop", None)
    if loop is not None and not loop.is_running():
        raise RuntimeError("application event loop is unavailable")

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

    job_id = secrets.token_hex(6)
    job_state = {
        "job_id": job_id,
        "status": "queued",
        "queued": len(records),
        "retried": 0,
        "failed": 0,
        "errors": [],
        "errors_truncated": 0,
        "started_at": time.time(),
        "finished_at": None,
    }
    with _retry_jobs_lock:
        _prune_job_registry_locked(_retry_jobs, MAX_RETRY_JOBS)
        active_count = sum(
            1
            for item in _retry_jobs.values()
            if item.get("status") in ("queued", "running")
        )
        if active_count >= MAX_CONCURRENT_RETRY_JOBS:
            raise TooManyJobsError("too many active retry jobs")
        _retry_jobs[job_id] = job_state
        _prune_job_registry_locked(_retry_jobs, MAX_RETRY_JOBS)

    async def _runner() -> dict:
        with _retry_jobs_lock:
            if job_id in _retry_jobs:
                _retry_jobs[job_id]["status"] = "running"
        try:
            res = await task_hub.retry_all_failed(
                application,
                chat_id=chat_id,
                source=source,
                media_group_id=media_group_id,
                message_ids=message_ids,
                force=force,
            )
            raw_errors = list(res.get("errors") or [])
            capped_errors = raw_errors[:MAX_RETRY_JOB_ERRORS]
            truncated = max(0, len(raw_errors) - len(capped_errors))
            with _retry_jobs_lock:
                if job_id in _retry_jobs:
                    _retry_jobs[job_id].update(
                        {
                            "status": "done",
                            "retried": int(res.get("retried") or 0),
                            "failed": int(res.get("failed") or 0),
                            "errors": capped_errors,
                            "errors_truncated": truncated,
                            "finished_at": time.time(),
                        }
                    )
            return res
        except Exception as exc:  # pylint: disable=broad-except
            logger.warning(f"Background retry job {job_id} failed: {exc}")
            with _retry_jobs_lock:
                if job_id in _retry_jobs:
                    _retry_jobs[job_id].update(
                        {
                            "status": "failed",
                            "errors": [{"key": "*", "reason": str(exc)}],
                            "errors_truncated": 0,
                            "finished_at": time.time(),
                        }
                    )
            return {
                "retried": 0,
                "failed": 0,
                "errors": [{"key": "*", "reason": str(exc)}],
            }

    try:
        if loop is not None and loop.is_running():
            asyncio.run_coroutine_threadsafe(_runner(), loop)
        elif loop is None:
            asyncio.run(_runner())
        else:
            raise RuntimeError("application event loop is unavailable")
    except BaseException:
        with _retry_jobs_lock:
            _retry_jobs.pop(job_id, None)
        raise
    return get_retry_job_status(job_id) or job_state


def cancel_download_task(task_key: str) -> Tuple[bool, str]:
    """Cancel a pending, paused, or downloading task uniformly."""
    return task_hub.cancel_task(task_key)


BATCH_ACTIONS = ("pause", "resume", "retry", "cancel", "delete")
MAX_BATCH_KEYS = 500
MAX_BATCH_JOBS = 64
_batch_jobs_lock = threading.Lock()
_batch_jobs: OrderedDict[str, dict] = OrderedDict()


def batch_download_action(
    action: str,
    task_keys: Sequence[str],
    application=None,
    *,
    force: bool = False,
) -> dict:
    """Apply one management action to many tasks, returning per-task results."""
    if action not in BATCH_ACTIONS:
        return {
            "action": action,
            "succeeded": 0,
            "failed": 0,
            "results": [],
            "error": "invalid_action",
        }
    results = []
    succeeded = 0
    seen: set[str] = set()
    for raw_key in task_keys:
        key = str(raw_key)
        if key in seen:
            continue
        seen.add(key)
        ok = False
        reason = "invalid_request"
        try:
            if action == "pause":
                ok, reason = pause_download_task(key)
            elif action == "cancel":
                ok, reason = cancel_download_task(key)
            elif action == "delete":
                ok, reason = task_hub.delete_task(key)
            elif action == "resume":
                ok, reason = resume_download_task(key, application, force=force)
            elif action == "retry":
                ok, reason = retry_download_task(key, application, force=force)
        except TimeoutError:
            ok, reason = False, "timeout"
        except RuntimeError:
            ok, reason = False, "not_ready"
        except Exception as exc:  # pylint: disable=broad-except
            logger.warning(f"batch {action} failed for {key}: {exc}")
            ok, reason = False, "internal_error"
        if ok:
            succeeded += 1
            reason = "ok"
        results.append({"key": key, "ok": bool(ok), "reason": reason})
    return {
        "action": action,
        "succeeded": succeeded,
        "failed": len(results) - succeeded,
        "results": results,
    }


def get_batch_job_status(job_id: str) -> Optional[dict]:
    """Return a snapshot of an async batch download job, if known."""
    with _batch_jobs_lock:
        _prune_job_registry_locked(_batch_jobs, MAX_BATCH_JOBS)
        job = _batch_jobs.get(job_id)
        if job is None:
            return None
        snapshot = dict(job)
        snapshot["results"] = list(job.get("results") or [])
        return snapshot


async def _execute_async_batch_key(
    action: str, key: str, application, *, force: bool = False
) -> Tuple[bool, str]:
    """Run one async resume/retry key with normalized error mapping."""
    try:
        if action == "resume":
            ok, reason = await task_hub.resume_task(key, application, force=force)
        else:
            ok, reason = await task_hub.retry_task(key, application, force=force)
    except TimeoutError:
        return False, "timeout"
    except RuntimeError:
        return False, "not_ready"
    except Exception as exc:  # pylint: disable=broad-except
        logger.warning(f"batch {action} failed for {key}: {exc}")
        return False, "internal_error"
    return bool(ok), ("ok" if ok else reason)


def start_batch_download_job(
    action: str,
    task_keys: Sequence[str],
    application,
    *,
    force: bool = False,
) -> dict:
    """Schedule bulk resume/retry work asynchronously so HTTP never times out."""
    import asyncio  # pylint: disable=import-outside-toplevel

    if action not in ("resume", "retry"):
        raise ValueError("async batch jobs support resume and retry only")
    loop = getattr(application, "loop", None)
    if loop is not None and not loop.is_running():
        raise RuntimeError("application event loop is unavailable")

    unique_keys = list(dict.fromkeys(str(raw_key) for raw_key in task_keys))
    job_id = secrets.token_hex(6)
    job_state = {
        "job_id": job_id,
        "action": action,
        "status": "queued",
        "matched": len(unique_keys),
        "succeeded": 0,
        "failed": 0,
        "results": [],
        "started_at": time.time(),
        "finished_at": None,
    }
    with _batch_jobs_lock:
        _prune_job_registry_locked(_batch_jobs, MAX_BATCH_JOBS)
        active_count = sum(
            1
            for item in _batch_jobs.values()
            if item.get("status") in ("queued", "running")
        )
        if active_count >= MAX_CONCURRENT_BATCH_JOBS:
            raise TooManyJobsError("too many active batch jobs")
        _batch_jobs[job_id] = job_state
        _prune_job_registry_locked(_batch_jobs, MAX_BATCH_JOBS)

    async def _runner() -> None:
        with _batch_jobs_lock:
            if job_id in _batch_jobs:
                _batch_jobs[job_id]["status"] = "running"
        succeeded = 0
        processed = 0
        try:
            for key in unique_keys:
                ok, reason = await _execute_async_batch_key(
                    action, key, application, force=force
                )
                if ok:
                    succeeded += 1
                processed += 1
                entry = {"key": key, "ok": ok, "reason": reason}
                with _batch_jobs_lock:
                    job = _batch_jobs.get(job_id)
                    if job is not None:
                        job["results"].append(entry)
                        job["succeeded"] = succeeded
                        job["failed"] = processed - succeeded
            with _batch_jobs_lock:
                job = _batch_jobs.get(job_id)
                if job is not None:
                    job["status"] = "done"
                    job["finished_at"] = time.time()
        except Exception as exc:  # pylint: disable=broad-except
            logger.warning(f"Background batch job {job_id} failed: {exc}")
            with _batch_jobs_lock:
                job = _batch_jobs.get(job_id)
                if job is not None:
                    job["status"] = "failed"
                    job["finished_at"] = time.time()

    try:
        if loop is not None and loop.is_running():
            asyncio.run_coroutine_threadsafe(_runner(), loop)
        else:
            asyncio.run(_runner())
    except BaseException:
        with _batch_jobs_lock:
            _batch_jobs.pop(job_id, None)
        raise
    return get_batch_job_status(job_id) or job_state


def clear_queued_downloads() -> dict:
    """Clear pending queued download tasks from DB, memory, and queue generations."""
    cleared = task_hub.clear_queued_tasks()
    return {"cleared": cleared}


def clear_completed_downloads() -> dict:
    """Clear terminal download tasks from memory and SQLite history."""
    mem_removed = clear_finished_downloads()
    db_removed = 0
    try:
        db_removed = task_store.clear_history()
    except Exception:
        pass
    return {"cleared": max(mem_removed, db_removed)}


def build_bot_status() -> dict:
    """Return full Telegram Bot control state for the Web UI Bot Console."""
    bot_inst = _get_bot_instance()
    if bot_inst is None:
        return {
            "ready": False,
            "username": "",
            "default_filter": "",
            "active_tasks": [],
            "listen_rules": [],
        }
    bot_info = getattr(bot_inst, "bot_info", None)
    username = str(getattr(bot_info, "username", "") or "")
    ready = getattr(bot_inst, "bot", None) is not None and bool(
        getattr(bot_inst, "is_running", False)
    )
    active_getter = getattr(bot_inst, "get_active_tasks_snapshot", None)
    listen_getter = getattr(bot_inst, "get_listen_rules_snapshot", None)
    return {
        "ready": ready,
        "username": username,
        "default_filter": str(getattr(bot_inst, "download_filter", "") or ""),
        "active_tasks": active_getter() if callable(active_getter) else [],
        "listen_rules": listen_getter() if callable(listen_getter) else [],
    }


def _run_on_app_loop(application, func):
    """Run a bot state mutation on the application event loop when active."""
    if application is None:
        return func()
    # pylint: disable=import-outside-toplevel
    from module.web import chats as chats_service

    return chats_service._run_on_loop(  # pylint: disable=protected-access
        application, func
    )


def _bot_state_lock(bot_inst):
    """Return the bot instance's state lock when available."""
    getter = getattr(bot_inst, "_get_state_lock", None)
    if callable(getter):
        return getter()
    return None


def _validate_bot_filter_expression(
    expression: Any,
) -> Tuple[Optional[str], Optional[str]]:
    """Validate a bot filter using the shared chats length/control-char/UTF-8 rules."""
    # pylint: disable=import-outside-toplevel
    from module.web import chats as chats_service

    return chats_service.validate_download_filter(expression)


def stop_bot_task(task_id: str, application=None) -> bool:
    """Stop a specific bot task id or 'all' safely across threads."""
    bot_inst = _get_bot_instance()
    if bot_inst is None:
        return False

    def _op() -> bool:
        lock = _bot_state_lock(bot_inst)
        if lock is None:
            return _stop_bot_task_unlocked(bot_inst, task_id)
        with lock:
            return _stop_bot_task_unlocked(bot_inst, task_id)

    return bool(_run_on_app_loop(application, _op))


def _stop_bot_task_unlocked(bot_inst, task_id: str) -> bool:
    """Stop a bot task while holding the bot state lock."""
    if task_id == "all":
        bot_inst.stop_task("all")
        return True
    try:
        numeric_id = int(task_id)
    except ValueError:
        return False
    if numeric_id not in getattr(bot_inst, "task_node", {}):
        return False
    bot_inst.stop_task(task_id)
    return True


def stop_bot_listen_rule(chat_id: str, application=None) -> bool:
    """Stop an active listen_forward monitoring rule safely across threads."""
    bot_inst = _get_bot_instance()
    if bot_inst is None:
        return False

    def _op() -> bool:
        stopper = getattr(bot_inst, "stop_listen_rule", None)
        if not callable(stopper):
            return False
        lock = _bot_state_lock(bot_inst)
        if lock is None:
            return bool(stopper(chat_id))
        with lock:
            return bool(stopper(chat_id))

    return bool(_run_on_app_loop(application, _op))


def update_bot_filter(expression: str, application=None) -> Tuple[bool, str, dict]:
    """Validate (shared rules, thread-safe) and update the Bot's download_filter."""
    bot_inst = _get_bot_instance()
    if bot_inst is None:
        return False, "bot_unavailable", build_bot_status()
    normalized, err = _validate_bot_filter_expression(expression)
    if err is not None:
        return False, str(err), build_bot_status()
    final_filter = normalized or ""

    def _op() -> Tuple[bool, str, dict]:
        lock = _bot_state_lock(bot_inst)
        if lock is None:
            bot_inst.download_filter = final_filter
            if getattr(bot_inst, "_config_loaded", False):
                bot_inst.update_config()
            return True, "", build_bot_status()
        with lock:
            bot_inst.download_filter = final_filter
            if getattr(bot_inst, "_config_loaded", False):
                bot_inst.update_config()
            return True, "", build_bot_status()

    return cast(Tuple[bool, str, dict], _run_on_app_loop(application, _op))
