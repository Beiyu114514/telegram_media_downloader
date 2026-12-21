"""Persistent task store for crash recovery and pending queue.

Task state is kept in a small JSON file (``log/tasks.json`` by default) and
written atomically so a crash or container restart never leaves a truncated
file behind.  Only serializable task metadata is stored; Telegram clients and
message objects are reconstructed from ``chat_id`` / ``message_id`` on
recovery.
"""

from __future__ import annotations

import contextvars
import json
import os
import tempfile
import threading
import time
from contextlib import contextmanager
from typing import Any, Dict, List, Optional

from loguru import logger

TASK_STATUS_PENDING = "pending"
TASK_STATUS_DOWNLOADING = "downloading"
TASK_STATUS_COMPLETED = "completed"
TASK_STATUS_FAILED = "failed"
TASK_STATUS_SKIPPED = "skipped"

UNFINISHED_STATUSES = (TASK_STATUS_PENDING, TASK_STATUS_DOWNLOADING)
HISTORY_STATUSES = (TASK_STATUS_COMPLETED, TASK_STATUS_FAILED, TASK_STATUS_SKIPPED)

# Keep persisted history bounded on long-running deployments.
MAX_HISTORY_TASKS = 2000
# While batching, flush at least this often so a crash loses little progress.
BATCH_MAX_OPS = 100
BATCH_MAX_INTERVAL = 1.0

_lock = threading.RLock()
_configured_path: Optional[str] = None
_tasks: Optional[Dict[str, dict]] = None
_loaded_path: Optional[str] = None


class _BatchState:
    """Tracks deferred task-store persistence for one async task/context."""

    __slots__ = ("dirty", "pending_ops", "last_flush", "max_ops", "max_interval")

    def __init__(self, max_ops: int, max_interval: float):
        self.dirty = False
        self.pending_ops = 0
        self.last_flush = time.monotonic()
        self.max_ops = max_ops
        self.max_interval = max_interval


_batch_state: contextvars.ContextVar[Optional[_BatchState]] = contextvars.ContextVar(
    "task_store_batch", default=None
)


def default_task_file() -> str:
    """Return the default task file location."""
    return os.path.join(os.path.abspath("."), "log", "tasks.json")


def configure(path: Optional[str] = None) -> None:
    """Configure the task file path and drop cached state.

    Passing ``None`` restores the default ``log/tasks.json`` location.
    """
    # pylint: disable=global-statement
    global _configured_path, _tasks, _loaded_path
    with _lock:
        _configured_path = path
        _tasks = None
        _loaded_path = None


def get_task_file() -> str:
    """Return the active task file path."""
    return _configured_path or default_task_file()


def _task_key(chat_id: Any, message_id: Any) -> str:
    """Build the composite key used in the persisted task map."""
    return f"{chat_id}:{message_id}"


def _copy(record: dict) -> dict:
    """Return a shallow copy with a copied nested node dict."""
    result = dict(record)
    node = result.get("node")
    if isinstance(node, dict):
        result["node"] = dict(node)
    return result


def _serialize_value(value: Any) -> Any:
    """Keep JSON scalar values and stringify anything else."""
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return str(value)


def serialize_node(node: Any) -> dict:
    """Serialize the recoverable subset of a TaskNode."""
    if node is None:
        return {}
    task_type = getattr(node, "task_type", None)
    if task_type is not None:
        value = getattr(task_type, "value", None)
        if value is not None:
            task_type = value
        else:
            task_type = getattr(task_type, "name", task_type)
    return {
        "chat_id": _serialize_value(getattr(node, "chat_id", None)),
        "from_user_id": _serialize_value(getattr(node, "from_user_id", None)),
        "reply_message_id": _serialize_value(getattr(node, "reply_message_id", 0)),
        "upload_telegram_chat_id": _serialize_value(
            getattr(node, "upload_telegram_chat_id", None)
        ),
        "has_protected_content": bool(getattr(node, "has_protected_content", False)),
        "download_filter": _serialize_value(getattr(node, "download_filter", None)),
        "limit": _serialize_value(getattr(node, "limit", 0) or 0),
        "start_offset_id": _serialize_value(getattr(node, "start_offset_id", 0) or 0),
        "end_offset_id": _serialize_value(getattr(node, "end_offset_id", 0) or 0),
        "task_type": task_type,
        "task_id": _serialize_value(getattr(node, "task_id", 0) or 0),
        "topic_id": _serialize_value(getattr(node, "topic_id", 0) or 0),
        "topic_title": _serialize_value(getattr(node, "topic_title", None)),
        "config_key": _serialize_value(getattr(node, "config_key", None)),
        "source": getattr(node, "task_source", None)
        or ("bot" if getattr(node, "bot", None) else "config"),
    }


def _load_locked() -> Dict[str, dict]:
    """Load tasks from disk when the cache is missing or path changed."""
    # pylint: disable=global-statement
    global _tasks, _loaded_path
    path = get_task_file()
    if _tasks is not None and _loaded_path == path:
        return _tasks

    tasks: Dict[str, dict] = {}
    if os.path.exists(path):
        try:
            with open(path, encoding="utf-8") as task_file:
                payload = json.load(task_file)
            raw_tasks = payload.get("tasks", {}) if isinstance(payload, dict) else {}
            if isinstance(raw_tasks, dict):
                for key, value in raw_tasks.items():
                    if isinstance(value, dict):
                        tasks[str(key)] = dict(value)
        except Exception as exc:  # pragma: no cover - defensive
            logger.warning(f"Failed to load task store {path}: {exc}")
            try:
                backup_path = f"{path}.corrupt.{int(time.time())}"
                os.replace(path, backup_path)
                logger.warning(f"Backed up corrupt task store to {backup_path}")
            except OSError:
                pass
    _tasks = tasks
    _loaded_path = path
    return _tasks


def _atomic_write_locked() -> bool:
    """Atomically write the full task map to disk. Returns True on success."""
    tasks = _tasks or {}
    path = get_task_file()
    directory = os.path.dirname(os.path.abspath(path))
    os.makedirs(directory, exist_ok=True)
    tmp_path: Optional[str] = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=directory,
            prefix=f".{os.path.basename(path)}.",
            suffix=".tmp",
            delete=False,
        ) as tmp_file:
            tmp_path = tmp_file.name
            json.dump(
                {"version": 1, "tasks": tasks},
                tmp_file,
                ensure_ascii=False,
                indent=2,
                default=str,
            )
            tmp_file.flush()
            os.fsync(tmp_file.fileno())
        os.replace(tmp_path, path)
        tmp_path = None
        if hasattr(os, "O_DIRECTORY"):
            try:
                dir_fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(dir_fd)
                finally:
                    os.close(dir_fd)
            except OSError:
                pass
        return True
    except Exception as exc:  # pragma: no cover - defensive
        logger.warning(f"Failed to persist task store {path}: {exc}")
        return False
    finally:
        if tmp_path and os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass


def _trim_history_locked() -> None:
    """Drop the oldest terminal task records beyond MAX_HISTORY_TASKS."""
    tasks = _tasks if _tasks is not None else {}
    history = [
        (key, record)
        for key, record in tasks.items()
        if record.get("status") in HISTORY_STATUSES
    ]
    overflow = len(history) - MAX_HISTORY_TASKS
    if overflow <= 0:
        return
    history.sort(
        key=lambda item: (item[1].get("finished_at") or item[1].get("updated_at") or 0)
    )
    for key, _ in history[:overflow]:
        tasks.pop(key, None)


def _persist_locked() -> None:
    """Queue a write inside a batch context or write immediately."""
    state = _batch_state.get()
    if state is not None:
        state.dirty = True
        state.pending_ops += 1
        if (
            state.pending_ops >= state.max_ops
            or time.monotonic() - state.last_flush >= state.max_interval
        ):
            _flush_batch_locked(state)
        return
    _trim_history_locked()
    _atomic_write_locked()


def _flush_batch_locked(state: _BatchState) -> None:
    """Trim history and write all pending task-store changes."""
    _trim_history_locked()
    ok = _atomic_write_locked()
    if ok is False:
        return
    state.dirty = False
    state.pending_ops = 0
    state.last_flush = time.monotonic()


@contextmanager
def batch(max_ops: int = BATCH_MAX_OPS, max_interval: float = BATCH_MAX_INTERVAL):
    """Coalesce task-store writes while many tasks are queued at once."""
    outer = _batch_state.get()
    if outer is not None:
        # Reuse active outer batch state so nested blocks do not clobber it.
        yield outer
        return
    state = _BatchState(max_ops=max(1, max_ops), max_interval=max(max_interval, 0.0))
    token = _batch_state.set(state)
    try:
        yield state
    finally:
        try:
            with _lock:
                if state.dirty:
                    _flush_batch_locked(state)
        finally:
            _batch_state.reset(token)


def _build_record(
    chat_id: Any,
    message_id: Any,
    *,
    node: Any = None,
    status: str = TASK_STATUS_PENDING,
    source: Optional[str] = None,
    task_id: Any = None,
    config_key: Any = None,
    now: Optional[float] = None,
) -> dict:
    """Create a new task record with the supplied initial state."""
    now = time.time() if now is None else now
    node_data = serialize_node(node) if node is not None else {}
    if chat_id is None:
        chat_id = node_data.get("chat_id")
    if message_id is None:
        message_id = None
    if source is None:
        source = node_data.get("source") or "config"
    if task_id is None:
        task_id = node_data.get("task_id")
    if config_key is None:
        config_key = node_data.get("config_key")
    node_data["chat_id"] = _serialize_value(chat_id)
    if task_id is not None:
        node_data["task_id"] = _serialize_value(task_id)
    if config_key is not None:
        node_data["config_key"] = _serialize_value(config_key)
    node_data["source"] = source
    return {
        "key": _task_key(chat_id, message_id),
        "chat_id": _serialize_value(chat_id),
        "message_id": _serialize_value(message_id),
        "task_id": _serialize_value(task_id),
        "config_key": _serialize_value(config_key),
        "status": status,
        "source": source,
        "file_name": "",
        "file_path": "",
        "total_bytes": 0,
        "downloaded_bytes": 0,
        "error": "",
        "skip_reason": "",
        "recovery_count": 0,
        "created_at": now,
        "started_at": None,
        "finished_at": None,
        "updated_at": now,
        "node": node_data,
    }


def mark_pending(
    chat_id: Any,
    message_id: Any,
    node: Any = None,
    *,
    source: Optional[str] = None,
    task_id: Any = None,
    config_key: Any = None,
) -> dict:
    """Persist a task in the pending queue before it is downloaded."""
    with _lock:
        tasks = _load_locked()
        resolved_chat_id = (
            getattr(node, "chat_id", None) if chat_id is None else chat_id
        )
        key = _task_key(resolved_chat_id, message_id)
        existing = tasks.get(key)
        record = _build_record(
            resolved_chat_id,
            message_id,
            node=node,
            status=TASK_STATUS_PENDING,
            source=source,
            task_id=task_id,
            config_key=config_key,
        )
        if existing and existing.get("status") in UNFINISHED_STATUSES:
            record["created_at"] = existing.get("created_at", record["created_at"])
            record["recovery_count"] = existing.get("recovery_count", 0)
            if not record.get("task_id") and existing.get("task_id"):
                record["task_id"] = existing["task_id"]
        tasks[key] = record
        _persist_locked()
        return _copy(record)


def mark_downloading(
    chat_id: Any,
    message_id: Any,
    node: Any = None,
    *,
    source: Optional[str] = None,
    task_id: Any = None,
    config_key: Any = None,
) -> dict:
    """Mark a task as actively downloading."""
    now = time.time()
    with _lock:
        tasks = _load_locked()
        resolved_chat_id = (
            getattr(node, "chat_id", None) if chat_id is None else chat_id
        )
        key = _task_key(resolved_chat_id, message_id)
        record = tasks.get(key)
        if record is None:
            record = _build_record(
                resolved_chat_id,
                message_id,
                node=node,
                status=TASK_STATUS_DOWNLOADING,
                source=source,
                task_id=task_id,
                config_key=config_key,
                now=now,
            )
            tasks[key] = record
        else:
            if node is not None:
                node_data = serialize_node(node)
                merged = dict(record.get("node") or {})
                merged.update(node_data)
                record["node"] = merged
            record["status"] = TASK_STATUS_DOWNLOADING
            record["updated_at"] = now
            if not record.get("started_at"):
                record["started_at"] = now
        _persist_locked()
        return _copy(record)


# pylint: disable=too-many-arguments
def mark_finished(
    chat_id: Any,
    message_id: Any,
    status: str,
    *,
    node: Any = None,
    file_name: Optional[str] = None,
    file_path: Optional[str] = None,
    total_bytes: Optional[int] = None,
    downloaded_bytes: Optional[int] = None,
    error: Optional[str] = None,
    skip_reason: Optional[str] = None,
    source: Optional[str] = None,
    task_id: Any = None,
    config_key: Any = None,
) -> Optional[dict]:
    """Persist the terminal state of a task."""
    if status not in HISTORY_STATUSES:
        raise ValueError(f"unsupported terminal task status: {status}")
    now = time.time()
    with _lock:
        tasks = _load_locked()
        resolved_chat_id = (
            getattr(node, "chat_id", None) if chat_id is None else chat_id
        )
        key = _task_key(resolved_chat_id, message_id)
        record = tasks.get(key)
        if record is None:
            record = _build_record(
                resolved_chat_id,
                message_id,
                node=node,
                status=status,
                source=source,
                task_id=task_id,
                config_key=config_key,
                now=now,
            )
            tasks[key] = record
        if node is not None:
            merged = dict(record.get("node") or {})
            merged.update(serialize_node(node))
            record["node"] = merged
        record["status"] = status
        record["updated_at"] = now
        record["finished_at"] = now
        if not record.get("started_at"):
            record["started_at"] = record.get("created_at", now)
        if file_name is not None:
            record["file_name"] = str(file_name)
        if file_path is not None:
            record["file_path"] = str(file_path)
        elif file_name is not None and not record.get("file_path"):
            record["file_path"] = str(file_name)
        if total_bytes is not None:
            record["total_bytes"] = max(int(total_bytes or 0), 0)
        if downloaded_bytes is not None:
            record["downloaded_bytes"] = max(int(downloaded_bytes or 0), 0)
        elif status == TASK_STATUS_COMPLETED and record.get("total_bytes"):
            record["downloaded_bytes"] = record["total_bytes"]
        if error is not None:
            record["error"] = str(error)
        if skip_reason is not None:
            record["skip_reason"] = str(skip_reason)
        _persist_locked()
        return _copy(record)


def mark_recovered(record: dict) -> dict:
    """Reset an interrupted task back to pending for recovery."""
    with _lock:
        tasks = _load_locked()
        key = record.get("key") or _task_key(
            record.get("chat_id"), record.get("message_id")
        )
        stored = tasks.get(key)
        if stored is None:
            return _copy(record)
        stored["status"] = TASK_STATUS_PENDING
        stored["started_at"] = None
        stored["updated_at"] = time.time()
        stored["recovery_count"] = int(stored.get("recovery_count", 0)) + 1
        _persist_locked()
        return _copy(stored)


def get_task(chat_id: Any, message_id: Any) -> Optional[dict]:
    """Return a copy of one task record."""
    with _lock:
        record = _load_locked().get(_task_key(chat_id, message_id))
        return _copy(record) if record else None


def list_tasks(
    status: Optional[str] = None,
    *,
    source: Optional[str] = None,
    chat_id: Optional[Any] = None,
) -> List[dict]:
    """Return task records, optionally filtered."""
    with _lock:
        records = list(_load_locked().values())
    result = []
    for record in records:
        if status is not None and record.get("status") != status:
            continue
        if source is not None and record.get("source") != source:
            continue
        if chat_id is not None and str(record.get("chat_id")) != str(chat_id):
            continue
        result.append(_copy(record))
    result.sort(key=lambda item: item.get("updated_at") or 0)
    return result


def get_unfinished_tasks(
    *,
    source: Optional[str] = None,
    chat_id: Optional[Any] = None,
) -> List[dict]:
    """Return pending/downloading tasks in creation order."""
    records = [
        record
        for record in list_tasks(source=source, chat_id=chat_id)
        if record.get("status") in UNFINISHED_STATUSES
    ]
    records.sort(key=lambda item: (item.get("created_at") or 0, item.get("key") or ""))
    return records


def remove_task(chat_id: Any, message_id: Any) -> bool:
    """Delete a task record."""
    with _lock:
        tasks = _load_locked()
        removed = tasks.pop(_task_key(chat_id, message_id), None) is not None
        if removed:
            _persist_locked()
        return removed


def clear_history() -> int:
    """Remove finished tasks, keeping unfinished ones."""
    with _lock:
        tasks = _load_locked()
        keys = [
            key
            for key, record in tasks.items()
            if record.get("status") in HISTORY_STATUSES
        ]
        for key in keys:
            tasks.pop(key, None)
        if keys:
            _persist_locked()
        return len(keys)


def reset() -> None:
    """Clear in-memory and on-disk state (primarily for tests)."""
    # pylint: disable=global-statement
    global _tasks, _loaded_path
    with _lock:
        path = get_task_file()
        if _tasks is not None and _loaded_path == path:
            _tasks.clear()
        else:
            _tasks = {}
            _loaded_path = path
        if os.path.exists(path):
            try:
                os.remove(path)
            except OSError:
                pass
