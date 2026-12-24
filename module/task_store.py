"""Persistent task store for crash recovery and pending queue.

Task state is kept in a small JSON file (``log/tasks.json`` by default) and
written atomically so a crash or container restart never leaves a truncated
file behind.  Only serializable task metadata is stored; Telegram clients and
message objects are reconstructed from ``chat_id`` / ``message_id`` on
recovery.
"""

# pylint: disable=too-many-lines

from __future__ import annotations

import contextvars
import json
import os
import sqlite3
import sys
import tempfile
import threading
import time
from contextlib import contextmanager
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from loguru import logger

from module import db as state_db

TASK_STATUS_PENDING = "pending"
TASK_STATUS_DOWNLOADING = "downloading"
TASK_STATUS_PAUSED = "paused"
TASK_STATUS_COMPLETED = "completed"
TASK_STATUS_FAILED = "failed"
TASK_STATUS_SKIPPED = "skipped"

UNFINISHED_STATUSES = (TASK_STATUS_PENDING, TASK_STATUS_DOWNLOADING)
PROTECTED_RESUME_STATUSES = (
    TASK_STATUS_PENDING,
    TASK_STATUS_DOWNLOADING,
    TASK_STATUS_PAUSED,
    TASK_STATUS_FAILED,
)
HISTORY_STATUSES = (TASK_STATUS_COMPLETED, TASK_STATUS_FAILED, TASK_STATUS_SKIPPED)

# Keep persisted history bounded on long-running deployments.
MAX_HISTORY_TASKS = 2000
_SQLITE_TRIM_EVERY = 50
# While batching, flush at least this often so a crash loses little progress.
BATCH_MAX_OPS = 100
BATCH_MAX_INTERVAL = 1.0
MAX_KNOWN_KEYS_CACHE = 50_000

_lock = threading.RLock()
_configured_path: Optional[str] = None
_tasks: Optional[Dict[str, dict]] = None
_loaded_path: Optional[str] = None
_sqlite_enabled: bool = False
_sqlite_path: Optional[str] = None
_active_sqlite_batches: int = 0
_sqlite_seq_counter: int = 0
_sqlite_key_seq: Dict[str, int] = {}
_sqlite_trim_counter: int = 0
_sqlite_write_gen: int = 0
_shared_known_keys: Optional[tuple[int, set[str]]] = None
_active_batches: set["_BatchState"] = set()


class _BatchState:
    """Tracks deferred task-store persistence for one async task/context."""

    __slots__ = (
        "dirty",
        "pending_ops",
        "last_flush",
        "max_ops",
        "max_interval",
        "sqlite_ops",
        "sqlite_mode",
        "closed",
    )

    def __init__(self, max_ops: int, max_interval: float, *, sqlite_mode: bool = False):
        self.dirty = False
        self.pending_ops = 0
        self.last_flush = time.monotonic()
        self.max_ops = max_ops
        self.max_interval = max_interval
        self.sqlite_ops: Dict[str, tuple[int, dict, bool]] = {}
        self.sqlite_mode = sqlite_mode
        self.closed = False


_batch_state: contextvars.ContextVar[Optional[_BatchState]] = contextvars.ContextVar(
    "task_store_batch", default=None
)


def _current_batch_state() -> Optional[_BatchState]:
    """Return the active batch state if still open (guards detached child tasks)."""
    state = _batch_state.get()
    if state is not None and state.closed:
        return None
    return state


def default_task_file() -> str:
    """Return the default task file location."""
    return os.path.join(os.path.abspath("."), "log", "tasks.json")


def _is_sqlite_path(path: Optional[str]) -> bool:
    """Return True when path targets a SQLite database file."""
    if not path:
        return False
    return path.lower().endswith((".db", ".sqlite", ".sqlite3"))


def configure(path: Optional[str] = None) -> None:
    """Configure the task store path (JSON or SQLite) and drop cached state.

    Passing ``None`` restores the default ``log/tasks.json`` location.
    """
    # pylint: disable=global-statement
    global _configured_path, _tasks, _loaded_path, _sqlite_enabled, _sqlite_path
    global _sqlite_write_gen, _shared_known_keys
    with _lock:
        _flush_all_batches_locked()
        _configured_path = path
        _tasks = None
        _loaded_path = None
        _shared_known_keys = None
        _sqlite_write_gen += 1
        if _is_sqlite_path(path):
            _sqlite_enabled = True
            _sqlite_path = path
            state_db.configure_db(path)
        else:
            _sqlite_enabled = False
            _sqlite_path = None


def configure_sqlite(path: Optional[str] = None) -> None:
    """Switch task_store persistence to the unified SQLite ``tasks`` table."""
    # pylint: disable=global-statement
    global _configured_path, _tasks, _loaded_path, _sqlite_enabled, _sqlite_path
    global _sqlite_write_gen, _shared_known_keys
    with _lock:
        _flush_all_batches_locked()
        resolved = path or state_db.default_db_path()
        _configured_path = resolved
        _sqlite_enabled = True
        _sqlite_path = resolved
        _tasks = None
        _loaded_path = None
        _shared_known_keys = None
        _sqlite_write_gen += 1
        if state_db.get_db().path != resolved:
            state_db.configure_db(resolved)


def _use_sqlite() -> bool:
    """Whether task_store should read/write via SQLite."""
    return _sqlite_enabled


def _sqlite_db() -> state_db.StateDB:
    """Return the active StateDB backing task_store without hijacking global state."""
    return state_db.get_db()


def _coerce_id(raw: Any) -> Any:
    """Restore integer IDs from SQLite TEXT columns when cleanly ASCII numeric."""
    if raw is None or isinstance(raw, (int, float, bool)):
        return raw
    text = str(raw)
    if (
        text
        and text.isascii()
        and (text.isdigit() or (text.startswith("-") and text[1:].isdigit()))
    ):
        try:
            return int(text)
        except ValueError:
            return text
    return text


def _record_from_row(row: Any) -> dict:
    """Convert a SQLite ``tasks`` row into the public dict format."""
    try:
        node = json.loads(row["node_json"] or "{}")
    except (TypeError, ValueError):
        node = {}
    if not isinstance(node, dict):
        node = {}
    keys = set(row.keys())
    ad_notice: Optional[dict] = None
    if "ad_notice_json" in keys and row["ad_notice_json"]:
        try:
            parsed_notice = json.loads(row["ad_notice_json"])
            if isinstance(parsed_notice, dict):
                ad_notice = parsed_notice
        except (TypeError, ValueError):
            ad_notice = None
    return {
        "key": str(row["key"]),
        "chat_id": _coerce_id(row["chat_id"]),
        "message_id": _coerce_id(row["message_id"]),
        "task_id": _coerce_id(row["task_id"]),
        "config_key": _coerce_id(row["config_key"]),
        "status": str(row["status"]),
        "source": str(row["source"]),
        "file_name": str(row["file_name"] or ""),
        "file_path": str(row["file_path"] or ""),
        "total_bytes": int(row["total_bytes"] or 0),
        "downloaded_bytes": int(row["downloaded_bytes"] or 0),
        "error": str(row["error"] or ""),
        "skip_reason": str(row["skip_reason"] or ""),
        "recovery_count": int(row["recovery_count"] or 0),
        "media_group_id": (
            str(row["media_group_id"] or "") if "media_group_id" in keys else ""
        ),
        "file_unique_id": (
            str(row["file_unique_id"] or "") if "file_unique_id" in keys else ""
        ),
        "resume_path": str(row["resume_path"] or "") if "resume_path" in keys else "",
        "resume_bytes": int(row["resume_bytes"] or 0) if "resume_bytes" in keys else 0,
        "paused_by": str(row["paused_by"] or "") if "paused_by" in keys else "",
        "ad_notice": ad_notice,
        "created_at": row["created_at"],
        "started_at": row["started_at"],
        "finished_at": row["finished_at"],
        "updated_at": row["updated_at"],
        "node": node,
    }


_SQLITE_UPSERT_SQL = """
    INSERT INTO tasks (
        key, chat_id, message_id, task_id, config_key,
        status, source, file_name, file_path,
        total_bytes, downloaded_bytes, error, skip_reason,
        recovery_count, media_group_id, file_unique_id,
        resume_path, resume_bytes, paused_by, ad_notice_json,
        created_at, started_at, finished_at, updated_at, node_json
    ) VALUES (
        ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
        ?, ?, ?, ?, ?
    )
    ON CONFLICT(key) DO UPDATE SET
        chat_id=excluded.chat_id,
        message_id=excluded.message_id,
        task_id=excluded.task_id,
        config_key=excluded.config_key,
        status=excluded.status,
        source=excluded.source,
        file_name=excluded.file_name,
        file_path=excluded.file_path,
        total_bytes=excluded.total_bytes,
        downloaded_bytes=excluded.downloaded_bytes,
        error=excluded.error,
        skip_reason=excluded.skip_reason,
        recovery_count=excluded.recovery_count,
        media_group_id=excluded.media_group_id,
        file_unique_id=excluded.file_unique_id,
        resume_path=excluded.resume_path,
        resume_bytes=excluded.resume_bytes,
        paused_by=excluded.paused_by,
        ad_notice_json=excluded.ad_notice_json,
        created_at=excluded.created_at,
        started_at=excluded.started_at,
        finished_at=excluded.finished_at,
        updated_at=excluded.updated_at,
        node_json=excluded.node_json
"""

_SQLITE_TRIM_HISTORY_SQL = """
    SELECT key FROM tasks
    WHERE status IN ('completed', 'failed', 'skipped')
    ORDER BY COALESCE(finished_at, updated_at) DESC
    LIMIT -1 OFFSET ?
"""


def _key_buffered_in_any_batch_locked(
    key: str, *, exclude: Optional[_BatchState] = None
) -> bool:
    """Return True if any active SQLite batch currently buffers ``key``."""
    for other in _active_batches:
        if other is exclude or not other.sqlite_mode or other.closed:
            continue
        if key in other.sqlite_ops:
            return True
    return False


def _next_key_seq_locked(key: str, *, buffering: bool = False) -> int:
    """Advance per-key write sequence only for keys currently buffered in a batch."""
    # pylint: disable=global-statement
    global _sqlite_seq_counter
    if _active_sqlite_batches <= 0:
        return 0
    if not buffering and not _key_buffered_in_any_batch_locked(key):
        return 0
    _sqlite_seq_counter += 1
    _sqlite_key_seq[key] = _sqlite_seq_counter
    return _sqlite_seq_counter


def _sqlite_record_params(record: dict) -> tuple:
    """Convert one task record dict into SQLite UPSERT bind parameters."""
    node_json = json.dumps(
        record.get("node") if isinstance(record.get("node"), dict) else {},
        ensure_ascii=False,
        default=str,
    )
    ad_notice_raw = record.get("ad_notice")
    ad_notice_json = (
        json.dumps(ad_notice_raw, ensure_ascii=False, default=str)
        if isinstance(ad_notice_raw, dict)
        else ""
    )
    return (
        str(record["key"]),
        "" if record.get("chat_id") is None else str(record.get("chat_id")),
        (None if record.get("message_id") is None else str(record.get("message_id"))),
        None if record.get("task_id") is None else str(record.get("task_id")),
        (None if record.get("config_key") is None else str(record.get("config_key"))),
        str(record.get("status")),
        str(record.get("source") or "config"),
        str(record.get("file_name") or ""),
        str(record.get("file_path") or ""),
        max(int(record.get("total_bytes") or 0), 0),
        max(int(record.get("downloaded_bytes") or 0), 0),
        str(record.get("error") or ""),
        str(record.get("skip_reason") or ""),
        int(record.get("recovery_count") or 0),
        str(record.get("media_group_id") or ""),
        str(record.get("file_unique_id") or ""),
        str(record.get("resume_path") or ""),
        max(int(record.get("resume_bytes") or 0), 0),
        str(record.get("paused_by") or ""),
        ad_notice_json,
        float(record.get("created_at") or time.time()),
        record.get("started_at"),
        record.get("finished_at"),
        float(record.get("updated_at") or time.time()),
        node_json,
    )


def _sqlite_trim_history(conn: sqlite3.Connection) -> None:
    """Trim finished SQLite history rows beyond MAX_HISTORY_TASKS."""
    rows = conn.execute(
        _SQLITE_TRIM_HISTORY_SQL,
        (max(int(MAX_HISTORY_TASKS), 0),),
    ).fetchall()
    if rows:
        conn.executemany(
            "DELETE FROM tasks WHERE key = ?",
            [(row["key"],) for row in rows],
        )


def _should_trim_history_locked() -> bool:
    """Throttle full-history SQLite trim scans while keeping small caps immediate."""
    # pylint: disable=global-statement
    global _sqlite_trim_counter
    if MAX_HISTORY_TASKS <= _SQLITE_TRIM_EVERY:
        _sqlite_trim_counter = 0
        return True
    _sqlite_trim_counter += 1
    if _sqlite_trim_counter >= _SQLITE_TRIM_EVERY:
        _sqlite_trim_counter = 0
        return True
    return False


def _sqlite_upsert(record: dict, *, trim_history: bool = False) -> None:
    """Insert or replace one task record in SQLite, optionally trimming history."""
    global _sqlite_write_gen  # pylint: disable=global-statement
    key = str(record["key"])
    _next_key_seq_locked(key)
    do_trim = trim_history and _should_trim_history_locked()
    with _sqlite_db().transaction() as conn:
        conn.execute(_SQLITE_UPSERT_SQL, _sqlite_record_params(record))
        if do_trim:
            _sqlite_trim_history(conn)
    _sqlite_write_gen += 1


def _notify_terminal_persisted(chat_id: Any, message_id: Any) -> None:
    """Inform ``download_stat`` that a terminal task is safely committed in store."""
    mod = sys.modules.get("module.download_stat")
    mark_fn = getattr(mod, "mark_terminal_persisted", None) if mod is not None else None
    if callable(mark_fn):
        mark_fn(chat_id, message_id)


def _notify_paused_persisted(chat_id: Any, message_id: Any) -> None:
    """Inform ``download_stat`` that a paused task is safely committed in store."""
    mod = sys.modules.get("module.download_stat")
    mark_fn = getattr(mod, "mark_paused_persisted", None) if mod is not None else None
    if callable(mark_fn):
        mark_fn(chat_id, message_id)


def _sqlite_flush_ops_locked(state: _BatchState) -> None:
    """Commit buffered SQLite upserts in a single transaction, skipping stale keys."""
    global _sqlite_write_gen, _shared_known_keys  # pylint: disable=global-statement
    if not state.sqlite_ops:
        state.dirty = False
        state.pending_ops = 0
        state.last_flush = time.monotonic()
        return
    flushed_keys = list(state.sqlite_ops.keys())
    to_write: List[dict] = []
    trim_needed = False
    for key, (seq, record, trim_history) in state.sqlite_ops.items():
        latest_seq = _sqlite_key_seq.get(key, 0)
        if seq and latest_seq > seq:
            continue
        to_write.append(record)
        if trim_history:
            trim_needed = True
    if to_write:
        prev_gen = _sqlite_write_gen
        with _sqlite_db().transaction() as conn:
            conn.executemany(
                _SQLITE_UPSERT_SQL,
                [_sqlite_record_params(rec) for rec in to_write],
            )
            if trim_needed:
                _sqlite_trim_history(conn)
        _sqlite_write_gen += 1
        if _shared_known_keys is not None:
            cached_gen, cached_keys = _shared_known_keys
            if (
                cached_gen == prev_gen
                and not trim_needed
                and len(cached_keys) + len(to_write) <= MAX_KNOWN_KEYS_CACHE
            ):
                for rec in to_write:
                    cached_keys.add(str(rec["key"]))
                _shared_known_keys = (_sqlite_write_gen, cached_keys)
            else:
                _shared_known_keys = None
        for rec in to_write:
            status = rec.get("status")
            if status in HISTORY_STATUSES:
                _notify_terminal_persisted(rec.get("chat_id"), rec.get("message_id"))
            elif status == TASK_STATUS_PAUSED:
                _notify_paused_persisted(rec.get("chat_id"), rec.get("message_id"))
    state.sqlite_ops.clear()
    for key in flushed_keys:
        if not _key_buffered_in_any_batch_locked(key, exclude=state):
            _sqlite_key_seq.pop(key, None)
    state.dirty = False
    state.pending_ops = 0
    state.last_flush = time.monotonic()


def _write_sqlite_record_locked(record: dict, *, trim_history: bool = False) -> None:
    """Persist a SQLite record immediately or buffer it in the active batch()."""
    state = _current_batch_state()
    if state is not None and state.sqlite_mode:
        key = str(record["key"])
        seq = _next_key_seq_locked(key, buffering=True)
        prev = state.sqlite_ops.get(key)
        merged_trim = bool(trim_history or (prev[2] if prev is not None else False))
        state.sqlite_ops[key] = (seq, _copy(record), merged_trim)
        state.dirty = True
        state.pending_ops += 1
        if (
            state.pending_ops >= state.max_ops
            or time.monotonic() - state.last_flush >= state.max_interval
        ):
            _sqlite_flush_ops_locked(state)
        return
    _sqlite_upsert(record, trim_history=trim_history)


def _ensure_batch_known_keys_locked(state: _BatchState) -> Optional[set[str]]:
    """Share one bounded key-set cache across active SQLite batches."""
    global _shared_known_keys  # pylint: disable=global-statement
    del state
    cache = _shared_known_keys
    if cache is not None and cache[0] == _sqlite_write_gen:
        return cache[1]
    with _sqlite_db().connect() as conn:
        rows = conn.execute(
            "SELECT key FROM tasks LIMIT ?", (MAX_KNOWN_KEYS_CACHE + 1,)
        ).fetchall()
    if len(rows) > MAX_KNOWN_KEYS_CACHE:
        _shared_known_keys = None
        return None
    keys = {str(row["key"]) for row in rows}
    _shared_known_keys = (_sqlite_write_gen, keys)
    return keys


def _sqlite_get(key: str) -> Optional[dict]:
    """Fetch a single task record from SQLite (overlaying active batches)."""
    state = _current_batch_state()
    if state is not None and state.sqlite_mode:
        buffered = state.sqlite_ops.get(key)
        if buffered is not None:
            return _copy(buffered[1])
    best_other: Optional[tuple[int, dict]] = None
    for other in _active_batches:
        if other is state or not other.sqlite_mode or other.closed:
            continue
        other_buf = other.sqlite_ops.get(key)
        if other_buf is not None:
            seq, rec, _ = other_buf
            if best_other is None or seq >= best_other[0]:
                best_other = (seq, rec)
    if best_other is not None:
        return _copy(best_other[1])
    if state is not None and state.sqlite_mode:
        known = _ensure_batch_known_keys_locked(state)
        if known is not None and key not in known:
            return None
    with _sqlite_db().connect() as conn:
        row = conn.execute("SELECT * FROM tasks WHERE key = ?", (key,)).fetchone()
    return _record_from_row(row) if row is not None else None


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
        "chat_title": _serialize_value(getattr(node, "chat_title", "")),
        "media_group_id": _serialize_value(getattr(node, "media_group_id", "") or ""),
        "origin_chat_id": _serialize_value(getattr(node, "origin_chat_id", None)),
        "origin_message_id": _serialize_value(getattr(node, "origin_message_id", None)),
        "force_download": bool(getattr(node, "force_download", False)),
        "dedup_scope": _serialize_value(getattr(node, "dedup_scope", None)),
        "keep_local_file": bool(getattr(node, "keep_local_file", False)),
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
    state = _current_batch_state()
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
    if state.sqlite_mode:
        _sqlite_flush_ops_locked(state)
        return
    _trim_history_locked()
    ok = _atomic_write_locked()
    if ok is False:
        return
    state.dirty = False
    state.pending_ops = 0
    state.last_flush = time.monotonic()


def _flush_all_batches_locked() -> None:
    """Flush every active batch across all ContextVars/threads while holding ``_lock``."""
    for st in list(_active_batches):
        if st.dirty or st.sqlite_ops:
            _flush_batch_locked(st)


def flush_batch() -> None:
    """Immediately flush buffered operations for the active batch context."""
    state = _current_batch_state()
    if state is None or not state.dirty:
        return
    with _lock:
        if state.dirty:
            _flush_batch_locked(state)


@contextmanager
def batch(max_ops: int = BATCH_MAX_OPS, max_interval: float = BATCH_MAX_INTERVAL):
    """Coalesce task-store writes while many tasks are queued at once."""
    # pylint: disable=global-statement
    global _active_sqlite_batches, _shared_known_keys
    outer = _current_batch_state()
    if outer is not None:
        # Reuse active outer batch state so nested blocks do not clobber it.
        yield outer
        return
    sqlite_mode = _use_sqlite()
    state = _BatchState(
        max_ops=max(1, max_ops),
        max_interval=max(max_interval, 0.0),
        sqlite_mode=sqlite_mode,
    )
    with _lock:
        _active_batches.add(state)
        if sqlite_mode:
            _active_sqlite_batches += 1
    token = _batch_state.set(state)
    try:
        yield state
    finally:
        try:
            with _lock:
                if state.dirty or state.sqlite_ops:
                    _flush_batch_locked(state)
        finally:
            _batch_state.reset(token)
            with _lock:
                state.closed = True
                _active_batches.discard(state)
                if sqlite_mode:
                    _active_sqlite_batches = max(0, _active_sqlite_batches - 1)
                    if _active_sqlite_batches == 0:
                        _sqlite_key_seq.clear()
                        _shared_known_keys = None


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
        "media_group_id": str(node_data.get("media_group_id") or ""),
        "file_unique_id": "",
        "resume_path": "",
        "resume_bytes": 0,
        "paused_by": "",
        "ad_notice": (
            dict(node.ad_notice)
            if node is not None and isinstance(getattr(node, "ad_notice", None), dict)
            else None
        ),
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
        resolved_chat_id = (
            getattr(node, "chat_id", None) if chat_id is None else chat_id
        )
        key = _task_key(resolved_chat_id, message_id)
        if _use_sqlite():
            existing = _sqlite_get(key)
        else:
            tasks = _load_locked()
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
        if existing and existing.get("status") in PROTECTED_RESUME_STATUSES:
            record["created_at"] = existing.get("created_at", record["created_at"])
            record["recovery_count"] = existing.get("recovery_count", 0)
            if not record.get("task_id") and existing.get("task_id"):
                record["task_id"] = existing["task_id"]
            for field in (
                "file_name",
                "file_path",
                "file_unique_id",
                "resume_path",
                "media_group_id",
            ):
                if not record.get(field) and existing.get(field):
                    record[field] = existing[field]
            for num_field in ("total_bytes", "downloaded_bytes", "resume_bytes"):
                existing_val = max(int(existing.get(num_field) or 0), 0)
                if existing_val > max(int(record.get(num_field) or 0), 0):
                    record[num_field] = existing_val
            if record.get("ad_notice") is None and isinstance(
                existing.get("ad_notice"), dict
            ):
                record["ad_notice"] = dict(existing["ad_notice"])
            existing_node = existing.get("node")
            if isinstance(existing_node, dict):
                merged_node = dict(existing_node)
                for nkey, nval in (record.get("node") or {}).items():
                    if nval not in (None, ""):
                        merged_node[nkey] = nval
                record["node"] = merged_node
        if _use_sqlite():
            _write_sqlite_record_locked(record)
        else:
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
    file_name: Optional[str] = None,
    total_bytes: Optional[int] = None,
) -> dict:
    """Mark a task as actively downloading."""
    now = time.time()
    with _lock:
        resolved_chat_id = (
            getattr(node, "chat_id", None) if chat_id is None else chat_id
        )
        key = _task_key(resolved_chat_id, message_id)
        if _use_sqlite():
            record = _sqlite_get(key)
        else:
            tasks = _load_locked()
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
            if not _use_sqlite():
                tasks[key] = record
        else:
            if node is not None:
                node_data = serialize_node(node)
                merged = dict(record.get("node") or {})
                merged.update(node_data)
                record["node"] = merged
                if node_data.get("media_group_id"):
                    record["media_group_id"] = str(node_data["media_group_id"])
                if isinstance(getattr(node, "ad_notice", None), dict):
                    record["ad_notice"] = dict(node.ad_notice)
            record["status"] = TASK_STATUS_DOWNLOADING
            record["paused_by"] = ""
            record["updated_at"] = now
            if not record.get("started_at"):
                record["started_at"] = now
        if file_name and not record.get("file_name"):
            record["file_name"] = str(file_name)
        if total_bytes is not None and int(total_bytes) > 0:
            record["total_bytes"] = max(
                int(record.get("total_bytes") or 0), int(total_bytes)
            )
        if _use_sqlite():
            _write_sqlite_record_locked(record)
        else:
            _persist_locked()
        return _copy(record)


def _persist_finished_locked(record: dict, chat_id: Any, message_id: Any) -> None:
    """Persist a finished task record and notify ``download_stat`` once committed."""
    if _use_sqlite():
        _write_sqlite_record_locked(record, trim_history=True)
        state = _current_batch_state()
        if state is None or not state.sqlite_mode or not state.sqlite_ops:
            _notify_terminal_persisted(chat_id, message_id)
    else:
        _persist_locked()
        _notify_terminal_persisted(chat_id, message_id)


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
        resolved_chat_id = (
            getattr(node, "chat_id", None) if chat_id is None else chat_id
        )
        key = _task_key(resolved_chat_id, message_id)
        if _use_sqlite():
            record = _sqlite_get(key)
        else:
            tasks = _load_locked()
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
            if not _use_sqlite():
                tasks[key] = record
        if node is not None:
            merged = dict(record.get("node") or {})
            merged.update(serialize_node(node))
            record["node"] = merged
            if merged.get("media_group_id"):
                record["media_group_id"] = str(merged["media_group_id"])
            if isinstance(getattr(node, "ad_notice", None), dict):
                record["ad_notice"] = dict(node.ad_notice)
        record["status"] = status
        record["paused_by"] = ""
        record["updated_at"] = now
        record["finished_at"] = now
        if status in (TASK_STATUS_COMPLETED, TASK_STATUS_SKIPPED):
            record["resume_path"] = ""
            record["resume_bytes"] = 0
        if status == TASK_STATUS_COMPLETED:
            record["error"] = ""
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
        elif status == TASK_STATUS_SKIPPED:
            record["downloaded_bytes"] = 0
        if error is not None:
            record["error"] = str(error)
        if skip_reason is not None:
            record["skip_reason"] = str(skip_reason)
        _persist_finished_locked(record, resolved_chat_id, message_id)
        return _copy(record)


def mark_recovered(record: dict) -> dict:
    """Reset an interrupted task back to pending for recovery."""
    with _lock:
        key = record.get("key") or _task_key(
            record.get("chat_id"), record.get("message_id")
        )
        if _use_sqlite():
            stored = _sqlite_get(str(key))
            if stored is None:
                return _copy(record)
            stored["status"] = TASK_STATUS_PENDING
            stored["started_at"] = None
            stored["updated_at"] = time.time()
            stored["recovery_count"] = int(stored.get("recovery_count", 0)) + 1
            _write_sqlite_record_locked(stored)
            return _copy(stored)
        tasks = _load_locked()
        stored = tasks.get(key)
        if stored is None:
            return _copy(record)
        stored["status"] = TASK_STATUS_PENDING
        stored["started_at"] = None
        stored["updated_at"] = time.time()
        stored["recovery_count"] = int(stored.get("recovery_count", 0)) + 1
        _persist_locked()
        return _copy(stored)


def mark_recovered_many(records: Sequence[dict]) -> int:
    """Batch-reset interrupted records to ``pending`` in one SQLite transaction."""
    if not records:
        return 0
    now = time.time()
    keys = [
        str(
            record.get("key")
            or _task_key(record.get("chat_id"), record.get("message_id"))
        )
        for record in records
    ]
    with _lock:
        if _use_sqlite():
            flush_batch()
            for key in keys:
                _next_key_seq_locked(key)
            updated = 0
            with _sqlite_db().transaction() as conn:
                for idx in range(0, len(keys), 500):
                    chunk = keys[idx : idx + 500]
                    placeholders = ", ".join("?" for _ in chunk)
                    cur = conn.execute(
                        f"""
                        UPDATE tasks
                        SET status = ?,
                            started_at = NULL,
                            updated_at = ?,
                            recovery_count = COALESCE(recovery_count, 0) + 1
                        WHERE key IN ({placeholders})
                        """,
                        [TASK_STATUS_PENDING, now, *chunk],
                    )
                    updated += max(int(cur.rowcount or 0), 0)
            return updated
        updated = 0
        with batch():
            for record in records:
                before = _load_locked().get(
                    record.get("key")
                    or _task_key(record.get("chat_id"), record.get("message_id"))
                )
                if before is not None:
                    mark_recovered(record)
                    updated += 1
        return updated


def get_task(chat_id: Any, message_id: Any) -> Optional[dict]:
    """Return a copy of one task record."""
    with _lock:
        key = _task_key(chat_id, message_id)
        if _use_sqlite():
            return _sqlite_get(key)
        record = _load_locked().get(key)
        return _copy(record) if record else None


def get_tasks_by_keys(keys: Iterable[str]) -> Dict[str, dict]:
    """Return task records indexed by composite key using chunked lookups."""
    unique_keys = sorted({str(k) for k in keys if k is not None})
    if not unique_keys:
        return {}
    result: Dict[str, dict] = {}
    with _lock:
        if _use_sqlite():
            _flush_all_batches_locked()
            with _sqlite_db().connect() as conn:
                for idx in range(0, len(unique_keys), 500):
                    chunk = unique_keys[idx : idx + 500]
                    placeholders = ", ".join("?" for _ in chunk)
                    rows = conn.execute(
                        f"SELECT * FROM tasks WHERE key IN ({placeholders})",
                        chunk,
                    ).fetchall()
                    for row in rows:
                        rec = _record_from_row(row)
                        result[str(rec["key"])] = rec
            return result
        tasks = _load_locked()
        for key in unique_keys:
            record = tasks.get(key)
            if record is not None:
                result[key] = _copy(record)
    return result


def list_tasks(
    status: Optional[str] = None,
    *,
    statuses: Optional[Sequence[str]] = None,
    source: Optional[str] = None,
    chat_id: Optional[Any] = None,
) -> List[dict]:
    """Return task records, optionally filtered."""
    allowed_statuses: Optional[tuple[str, ...]] = None
    if statuses is not None:
        allowed_statuses = tuple(statuses)
        if not allowed_statuses:
            return []
    with _lock:
        if _use_sqlite():
            _flush_all_batches_locked()
            clauses: List[str] = []
            params: List[Any] = []
            if status is not None:
                clauses.append("status = ?")
                params.append(status)
            elif allowed_statuses is not None:
                placeholders = ", ".join("?" for _ in allowed_statuses)
                clauses.append(f"status IN ({placeholders})")
                params.extend(allowed_statuses)
            if source is not None:
                clauses.append("source = ?")
                params.append(source)
            if chat_id is not None:
                clauses.append("chat_id = ?")
                params.append(str(chat_id))
            where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
            sql = f"SELECT * FROM tasks {where} ORDER BY updated_at ASC"
            with _sqlite_db().connect() as conn:
                rows = conn.execute(sql, params).fetchall()
            return [_record_from_row(row) for row in rows]
        records = list(_load_locked().values())
    result = []
    for record in records:
        if status is not None and record.get("status") != status:
            continue
        if (
            allowed_statuses is not None
            and record.get("status") not in allowed_statuses
        ):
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
    with _lock:
        if _use_sqlite():
            _flush_all_batches_locked()
            clauses = ["status IN ('pending', 'downloading')"]
            params: List[Any] = []
            if source is not None:
                clauses.append("source = ?")
                params.append(source)
            if chat_id is not None:
                clauses.append("chat_id = ?")
                params.append(str(chat_id))
            sql = (
                f"SELECT * FROM tasks WHERE {' AND '.join(clauses)} "
                "ORDER BY created_at ASC, key ASC"
            )
            with _sqlite_db().connect() as conn:
                rows = conn.execute(sql, params).fetchall()
            return [_record_from_row(row) for row in rows]
    records = [
        record
        for record in list_tasks(source=source, chat_id=chat_id)
        if record.get("status") in UNFINISHED_STATUSES
    ]
    records.sort(key=lambda item: (item.get("created_at") or 0, item.get("key") or ""))
    return records


def remove_task(chat_id: Any, message_id: Any) -> bool:
    """Delete a task record."""
    global _sqlite_write_gen  # pylint: disable=global-statement
    with _lock:
        key = _task_key(chat_id, message_id)
        if _use_sqlite():
            _flush_all_batches_locked()
            _next_key_seq_locked(key)
            with _sqlite_db().transaction() as conn:
                cur = conn.execute("DELETE FROM tasks WHERE key = ?", (key,))
                removed = bool(cur.rowcount)
            if removed:
                _sqlite_write_gen += 1
            return removed
        tasks = _load_locked()
        removed = tasks.pop(key, None) is not None
        if removed:
            _persist_locked()
        return removed


def delete_config_tasks(
    config_key: Any,
    *,
    chat_id: Optional[Any] = None,
    match_legacy_chat_id: bool = False,
) -> List[dict]:
    """Delete persisted ``source='config'`` tasks owned by ``config_key``."""
    global _sqlite_write_gen  # pylint: disable=global-statement
    str_cfg_key = str(config_key)
    str_chat_id = None if chat_id is None else str(chat_id)
    with _lock:
        if _use_sqlite():
            _flush_all_batches_locked()
            if match_legacy_chat_id and str_chat_id is not None:
                where_sql = (
                    "source = 'config' AND ("
                    "config_key = ? OR "
                    "((config_key IS NULL OR config_key = '') AND chat_id = ?)"
                    ")"
                )
                params: List[Any] = [str_cfg_key, str_chat_id]
            else:
                where_sql = "source = 'config' AND config_key = ?"
                params = [str_cfg_key]
            with _sqlite_db().transaction() as conn:
                rows = conn.execute(
                    f"""
                    SELECT key, chat_id, message_id, resume_path
                    FROM tasks
                    WHERE {where_sql}
                    """,
                    params,
                ).fetchall()
                deleted = [
                    {
                        "key": str(row["key"]),
                        "chat_id": _coerce_id(row["chat_id"]),
                        "message_id": _coerce_id(row["message_id"]),
                        "resume_path": str(row["resume_path"] or ""),
                    }
                    for row in rows
                ]
                if deleted:
                    for item in deleted:
                        _next_key_seq_locked(item["key"])
                    conn.execute(f"DELETE FROM tasks WHERE {where_sql}", params)
            if deleted:
                _sqlite_write_gen += 1
            return deleted

        tasks = _load_locked()
        deleted = []
        keys_to_pop: List[str] = []
        for key, record in tasks.items():
            if record.get("source") != "config":
                continue
            raw_cfg = record.get("config_key")
            matches = raw_cfg is not None and str(raw_cfg) == str_cfg_key
            if (
                not matches
                and match_legacy_chat_id
                and str_chat_id is not None
                and raw_cfg in (None, "")
                and str(record.get("chat_id")) == str_chat_id
            ):
                matches = True
            if matches:
                keys_to_pop.append(str(key))
                deleted.append(
                    {
                        "key": str(key),
                        "chat_id": record.get("chat_id"),
                        "message_id": record.get("message_id"),
                        "resume_path": str(record.get("resume_path") or ""),
                    }
                )
        for key in keys_to_pop:
            tasks.pop(key, None)
        if keys_to_pop:
            _persist_locked()
        return deleted


def reindex_config_keys(mapping: Dict[str, str]) -> int:
    """Two-phase rename of persisted ``source='config'`` ``config_key`` values."""
    normalized = {
        str(old_k): str(new_k)
        for old_k, new_k in mapping.items()
        if str(old_k) != str(new_k)
    }
    if not normalized:
        return 0

    global _sqlite_write_gen  # pylint: disable=global-statement
    with _lock:
        if _use_sqlite():
            _flush_all_batches_locked()
            temp_map = {
                old_k: f"__tmd_reindex__{idx}__{old_k}"
                for idx, old_k in enumerate(normalized)
            }
            updated = 0
            with _sqlite_db().transaction() as conn:
                old_keys = list(normalized.keys())
                rows: List[Any] = []
                for idx in range(0, len(old_keys), 500):
                    chunk = old_keys[idx : idx + 500]
                    placeholders = ", ".join("?" for _ in chunk)
                    rows.extend(
                        conn.execute(
                            f"""
                            SELECT key, config_key, node_json
                            FROM tasks
                            WHERE source = 'config' AND config_key IN ({placeholders})
                            """,
                            chunk,
                        ).fetchall()
                    )
                for row in rows:
                    key = str(row["key"])
                    _next_key_seq_locked(key)
                    new_cfg_key = normalized[str(row["config_key"])]
                    try:
                        node_obj = json.loads(row["node_json"] or "{}")
                    except (TypeError, ValueError):
                        node_obj = {}
                    if isinstance(node_obj, dict):
                        node_obj["config_key"] = _coerce_id(new_cfg_key)
                    conn.execute(
                        "UPDATE tasks SET config_key = ?, node_json = ? WHERE key = ?",
                        (
                            temp_map[str(row["config_key"])],
                            json.dumps(node_obj, ensure_ascii=False, default=str),
                            key,
                        ),
                    )
                    updated += 1
                for old_k, new_k in normalized.items():
                    conn.execute(
                        """
                        UPDATE tasks
                        SET config_key = ?
                        WHERE source = 'config' AND config_key = ?
                        """,
                        (new_k, temp_map[old_k]),
                    )
            if updated:
                _sqlite_write_gen += 1
            return updated

        tasks = _load_locked()
        updated = 0
        for record in tasks.values():
            if record.get("source") != "config":
                continue
            raw_cfg = record.get("config_key")
            if raw_cfg is None or str(raw_cfg) not in normalized:
                continue
            new_cfg_key = normalized[str(raw_cfg)]
            record["config_key"] = _coerce_id(new_cfg_key)
            node = record.get("node")
            if isinstance(node, dict):
                node["config_key"] = _coerce_id(new_cfg_key)
            updated += 1
        if updated:
            _persist_locked()
        return updated


def delete_pending_tasks(
    exclude_keys: Optional[Iterable[str]] = None,
) -> List[dict]:
    """Delete queued (``pending``) tasks while preserving active/paused/history rows."""
    global _sqlite_write_gen  # pylint: disable=global-statement
    excluded = {str(k) for k in exclude_keys} if exclude_keys else set()
    with _lock:
        if _use_sqlite():
            _flush_all_batches_locked()
            with _sqlite_db().transaction() as conn:
                if excluded:
                    excl_list = sorted(excluded)
                    placeholders = ", ".join("?" for _ in excl_list)
                    where_sql = f"status = ? AND key NOT IN ({placeholders})"
                    params: List[Any] = [TASK_STATUS_PENDING, *excl_list]
                else:
                    where_sql = "status = ?"
                    params = [TASK_STATUS_PENDING]
                rows = conn.execute(
                    f"""
                    SELECT key, chat_id, message_id, resume_path
                    FROM tasks
                    WHERE {where_sql}
                    """,
                    params,
                ).fetchall()
                deleted = [
                    {
                        "key": str(row["key"]),
                        "chat_id": _coerce_id(row["chat_id"]),
                        "message_id": _coerce_id(row["message_id"]),
                        "resume_path": str(row["resume_path"] or ""),
                    }
                    for row in rows
                ]
                if deleted:
                    for item in deleted:
                        _next_key_seq_locked(item["key"])
                    conn.execute(f"DELETE FROM tasks WHERE {where_sql}", params)
            if deleted:
                _sqlite_write_gen += 1
            return deleted

        tasks = _load_locked()
        deleted = []
        keys_to_pop: List[str] = []
        for key, record in tasks.items():
            if record.get("status") != TASK_STATUS_PENDING:
                continue
            str_key = str(key)
            if str_key in excluded:
                continue
            keys_to_pop.append(str_key)
            deleted.append(
                {
                    "key": str_key,
                    "chat_id": record.get("chat_id"),
                    "message_id": record.get("message_id"),
                    "resume_path": str(record.get("resume_path") or ""),
                }
            )
        for key in keys_to_pop:
            tasks.pop(key, None)
        if keys_to_pop:
            _persist_locked()
        return deleted


def clear_history() -> int:
    """Remove finished tasks, keeping unfinished ones."""
    global _sqlite_write_gen  # pylint: disable=global-statement
    with _lock:
        if _use_sqlite():
            _flush_all_batches_locked()
            with _sqlite_db().transaction() as conn:
                cur = conn.execute(
                    "DELETE FROM tasks WHERE status IN ('completed', 'failed', 'skipped')"
                )
                count = max(int(cur.rowcount or 0), 0)
            if count:
                _sqlite_write_gen += 1
            return count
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
    global _tasks, _loaded_path, _sqlite_write_gen, _shared_known_keys
    with _lock:
        if _use_sqlite():
            _flush_all_batches_locked()
            _sqlite_key_seq.clear()
            _shared_known_keys = None
            with _sqlite_db().transaction() as conn:
                conn.execute("DELETE FROM tasks")
            _sqlite_write_gen += 1
            return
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


def mark_paused(
    chat_id: Any,
    message_id: Any,
    *,
    paused_by: str = "task",
    resume_path: str = "",
    resume_bytes: Optional[int] = None,
    node: Any = None,
) -> dict:
    """Persist a task in ``paused`` state with resumable progress metadata."""
    now = time.time()
    with _lock:
        resolved_chat_id = (
            getattr(node, "chat_id", None) if chat_id is None else chat_id
        )
        key = _task_key(resolved_chat_id, message_id)
        if _use_sqlite():
            record = _sqlite_get(key)
        else:
            tasks = _load_locked()
            record = tasks.get(key)
        if record is None:
            record = _build_record(
                resolved_chat_id,
                message_id,
                node=node,
                status=TASK_STATUS_PAUSED,
                now=now,
            )
            if not _use_sqlite():
                tasks[key] = record
        if node is not None:
            merged = dict(record.get("node") or {})
            merged.update(serialize_node(node))
            record["node"] = merged
            if merged.get("media_group_id"):
                record["media_group_id"] = str(merged["media_group_id"])
            if isinstance(getattr(node, "ad_notice", None), dict):
                record["ad_notice"] = dict(node.ad_notice)
        record["status"] = TASK_STATUS_PAUSED
        record["paused_by"] = str(paused_by or "task")
        record["updated_at"] = now
        if resume_path:
            record["resume_path"] = str(resume_path)
        if resume_bytes is not None:
            safe_bytes = max(int(resume_bytes), 0)
            record["resume_bytes"] = safe_bytes
            record["downloaded_bytes"] = max(
                int(record.get("downloaded_bytes") or 0), safe_bytes
            )
        if _use_sqlite():
            _write_sqlite_record_locked(record)
            state = _current_batch_state()
            if state is None or not state.sqlite_mode or not state.sqlite_ops:
                _notify_paused_persisted(resolved_chat_id, message_id)
        else:
            _persist_locked()
            _notify_paused_persisted(resolved_chat_id, message_id)
        return _copy(record)


def pause_all_unfinished(
    paused_by: str = "global",
    *,
    exclude_keys: Optional[Iterable[str]] = None,
) -> List[str]:
    """Atomically pause all pending/downloading rows in one transaction."""
    global _sqlite_write_gen  # pylint: disable=global-statement
    now = time.time()
    reason = str(paused_by or "global")
    excluded = sorted({str(k) for k in (exclude_keys or ())})
    with _lock:
        if _use_sqlite():
            _flush_all_batches_locked()
            clauses = ["status IN ('pending', 'downloading')"]
            params: List[Any] = []
            if excluded:
                if len(excluded) <= 500:
                    placeholders = ", ".join("?" for _ in excluded)
                    clauses.append(f"key NOT IN ({placeholders})")
                    params.extend(excluded)
                else:
                    clauses.append("key NOT IN (SELECT value FROM json_each(?))")
                    params.append(json.dumps(excluded, ensure_ascii=False))
            where_sql = " AND ".join(clauses)
            with _sqlite_db().transaction() as conn:
                rows = conn.execute(
                    f"SELECT key, chat_id, message_id FROM tasks WHERE {where_sql}",
                    params,
                ).fetchall()
                keys = [str(row["key"]) for row in rows]
                paused_pairs = [
                    (_coerce_id(row["chat_id"]), _coerce_id(row["message_id"]))
                    for row in rows
                ]
                if keys:
                    for key in keys:
                        _next_key_seq_locked(key)
                    conn.execute(
                        f"""
                        UPDATE tasks
                        SET status = ?, paused_by = ?, updated_at = ?
                        WHERE {where_sql}
                        """,
                        [TASK_STATUS_PAUSED, reason, now, *params],
                    )
            if keys:
                _sqlite_write_gen += 1
                for cid, mid in paused_pairs:
                    _notify_paused_persisted(cid, mid)
            return keys
        excluded_set = set(excluded)
        tasks = _load_locked()
        keys = []
        for key, record in tasks.items():
            if key in excluded_set:
                continue
            if record.get("status") not in UNFINISHED_STATUSES:
                continue
            record["status"] = TASK_STATUS_PAUSED
            record["paused_by"] = reason
            record["updated_at"] = now
            keys.append(str(key))
        if keys:
            _persist_locked()
        return keys


def list_paused_by_global_batch(
    *,
    after_key: str = "",
    limit: int = 200,
) -> List[dict]:
    """Return one keyset-paginated batch of globally paused task records."""
    safe_limit = max(1, min(int(limit or 200), 500))
    cursor = str(after_key or "")
    with _lock:
        if _use_sqlite():
            _flush_all_batches_locked()
            with _sqlite_db().connect() as conn:
                rows = conn.execute(
                    """
                    SELECT * FROM tasks
                    WHERE status = 'paused'
                      AND paused_by = 'global'
                      AND key > ?
                    ORDER BY key ASC
                    LIMIT ?
                    """,
                    (cursor, safe_limit),
                ).fetchall()
            return [_record_from_row(row) for row in rows]
        tasks = _load_locked()
        matching = [
            _copy(rec)
            for rec in tasks.values()
            if rec.get("status") == TASK_STATUS_PAUSED
            and rec.get("paused_by") == "global"
            and str(rec.get("key") or "") > cursor
        ]
    matching.sort(key=lambda item: str(item.get("key") or ""))
    return matching[:safe_limit]


def update_resume_progress(
    chat_id: Any,
    message_id: Any,
    resume_path: str,
    resume_bytes: int,
    *,
    file_unique_id: str = "",
    ad_notice: Optional[dict] = None,
    file_name: Optional[str] = None,
    file_path: Optional[str] = None,
    total_bytes: Optional[int] = None,
) -> None:
    """Persist resumable ``.resume.part`` metadata without rewriting full JSON."""
    global _sqlite_write_gen  # pylint: disable=global-statement
    now = time.time()
    safe_bytes = max(int(resume_bytes or 0), 0)
    safe_path = str(resume_path or "")
    key = _task_key(chat_id, message_id)
    if _use_sqlite():
        assignments = ["updated_at = ?"]
        params: List[Any] = [now]
        if safe_path:
            assignments.append("resume_path = ?")
            params.append(safe_path)
        if safe_path or safe_bytes > 0:
            assignments.append("resume_bytes = MAX(resume_bytes, ?)")
            assignments.append("downloaded_bytes = MAX(downloaded_bytes, ?)")
            params.extend([safe_bytes, safe_bytes])
        if file_unique_id:
            assignments.append("file_unique_id = ?")
            params.append(str(file_unique_id))
        if ad_notice is not None:
            assignments.append("ad_notice_json = ?")
            params.append(
                json.dumps(ad_notice, ensure_ascii=False, default=str)
                if isinstance(ad_notice, dict)
                else ""
            )
        if file_name:
            assignments.append(
                "file_name = CASE WHEN file_name = '' THEN ? ELSE file_name END"
            )
            params.append(str(file_name))
        if file_path:
            assignments.append(
                "file_path = CASE WHEN file_path = '' THEN ? ELSE file_path END"
            )
            params.append(str(file_path))
        if total_bytes is not None and int(total_bytes) > 0:
            assignments.append("total_bytes = MAX(total_bytes, ?)")
            params.append(int(total_bytes))
        params.append(key)
        sql = (
            f"UPDATE tasks SET {', '.join(assignments)} "
            "WHERE key = ? AND status IN ('pending', 'downloading', 'paused', 'failed')"
        )
        with _lock:
            _flush_all_batches_locked()
            _next_key_seq_locked(key)
            with _sqlite_db().transaction() as conn:
                conn.execute(sql, params)
            _sqlite_write_gen += 1
        return
    with _lock:
        tasks = _load_locked()
        record = tasks.get(key)
        if record is None or record.get("status") not in (
            TASK_STATUS_PENDING,
            TASK_STATUS_DOWNLOADING,
            TASK_STATUS_PAUSED,
            TASK_STATUS_FAILED,
        ):
            return
        if safe_path:
            record["resume_path"] = safe_path
        if safe_path or safe_bytes > 0:
            record["resume_bytes"] = max(
                int(record.get("resume_bytes") or 0), safe_bytes
            )
            record["downloaded_bytes"] = max(
                int(record.get("downloaded_bytes") or 0), safe_bytes
            )
        if file_unique_id:
            record["file_unique_id"] = str(file_unique_id)
        if ad_notice is not None:
            record["ad_notice"] = ad_notice
        if file_name and not record.get("file_name"):
            record["file_name"] = str(file_name)
        if file_path and not record.get("file_path"):
            record["file_path"] = str(file_path)
        if total_bytes is not None and int(total_bytes) > 0:
            record["total_bytes"] = max(
                int(record.get("total_bytes") or 0), int(total_bytes)
            )
        record["updated_at"] = now
        _persist_locked()


def _escape_like(value: str) -> str:
    """Escape SQL LIKE wildcard characters using backslash."""
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


_SQL_SORT_EXPR = {
    "updated_at": "updated_at",
    "started_at": "started_at",
    "file_name": "LOWER(file_name)",
    "progress": (
        "CASE "
        "WHEN status = 'completed' THEN 100.0 "
        "WHEN total_bytes > 0 THEN ROUND("
        "MIN(MAX(COALESCE(downloaded_bytes, 0), COALESCE(resume_bytes, 0)) "
        "* 100.0 / total_bytes, 100.0), 1) "
        "ELSE 0.0 END"
    ),
    "speed_bps": "0",
    "total_bytes": "total_bytes",
    "downloaded_bytes": "MAX(COALESCE(downloaded_bytes, 0), COALESCE(resume_bytes, 0))",
    "message_id": "CAST(message_id AS INTEGER)",
    "chat_id": "LOWER(chat_id)",
}


def get_live_snapshot_data(  # pylint: disable=too-many-locals
    mem_keys: Optional[Iterable[str]] = None,
    *,
    limit: int = 50,
) -> dict:
    """Return capped downloading records plus exact SQL aggregate counts.

    Avoids loading or JSON-parsing thousands of ``pending`` or history rows on
    every SSE tick while still supplying exact rows for ``mem_keys`` so live
    in-memory stats can replace DB totals without double counting.
    """
    safe_limit = max(1, int(limit))
    extra_keys = {str(k) for k in (mem_keys or ())}
    if _use_sqlite():
        with _sqlite_db().connect() as conn:
            agg_rows = conn.execute("""
                SELECT
                    status,
                    COUNT(*) AS cnt,
                    SUM(MAX(COALESCE(downloaded_bytes, 0), COALESCE(resume_bytes, 0)))
                        AS down_sum,
                    SUM(COALESCE(total_bytes, 0)) AS total_sum,
                    SUM(CASE WHEN COALESCE(total_bytes, 0) <= 0 THEN 1 ELSE 0 END)
                        AS unknown_size_cnt,
                    MAX(COALESCE(updated_at, 0)) AS max_updated_at
                FROM tasks
                GROUP BY status
                """).fetchall()
            downloading_rows = conn.execute(
                """
                SELECT * FROM tasks
                WHERE status = 'downloading'
                ORDER BY updated_at DESC, key DESC
                LIMIT ?
                """,
                (safe_limit,),
            ).fetchall()
            downloading_records = [_record_from_row(row) for row in downloading_rows]
            override_keys = sorted(
                extra_keys | {str(rec["key"]) for rec in downloading_records}
            )
            override_rows: List[dict] = []
            for idx in range(0, len(override_keys), 500):
                chunk = override_keys[idx : idx + 500]
                placeholders = ", ".join("?" for _ in chunk)
                rows = conn.execute(
                    f"""
                    SELECT key, status, downloaded_bytes, resume_bytes,
                           total_bytes, updated_at
                    FROM tasks
                    WHERE key IN ({placeholders})
                    """,
                    chunk,
                ).fetchall()
                for row in rows:
                    override_rows.append(
                        {
                            "key": str(row["key"]),
                            "status": str(row["status"]),
                            "downloaded_bytes": max(
                                int(row["downloaded_bytes"] or 0),
                                int(row["resume_bytes"] or 0),
                            ),
                            "total_bytes": max(int(row["total_bytes"] or 0), 0),
                            "updated_at": float(row["updated_at"] or 0),
                        }
                    )
        status_buckets = {
            str(row["status"]): {
                "count": int(row["cnt"] or 0),
                "downloaded_bytes": max(int(row["down_sum"] or 0), 0),
                "total_bytes": max(int(row["total_sum"] or 0), 0),
                "unknown_size_count": max(int(row["unknown_size_cnt"] or 0), 0),
                "max_updated_at": float(row["max_updated_at"] or 0),
            }
            for row in agg_rows
        }
        return {
            "downloading_records": downloading_records,
            "status_buckets": status_buckets,
            "override_rows": override_rows,
        }

    status_buckets = {}
    with _lock:
        records = list(_load_locked().values())
    downloading_all: List[dict] = []
    override_rows = []
    for record in records:
        key = str(
            record.get("key")
            or _task_key(record.get("chat_id"), record.get("message_id"))
        )
        st = str(record.get("status") or TASK_STATUS_PENDING)
        down_b = max(
            int(record.get("downloaded_bytes") or 0),
            int(record.get("resume_bytes") or 0),
        )
        tot_b = max(int(record.get("total_bytes") or 0), 0)
        upd = float(record.get("updated_at") or 0)
        bucket = status_buckets.setdefault(
            st,
            {
                "count": 0,
                "downloaded_bytes": 0,
                "total_bytes": 0,
                "unknown_size_count": 0,
                "max_updated_at": 0.0,
            },
        )
        bucket["count"] += 1
        bucket["downloaded_bytes"] += down_b
        bucket["total_bytes"] += tot_b
        if tot_b <= 0:
            bucket["unknown_size_count"] += 1
        if upd > bucket["max_updated_at"]:
            bucket["max_updated_at"] = upd
        if st == TASK_STATUS_DOWNLOADING:
            downloading_all.append(_copy(record))
    downloading_all.sort(
        key=lambda item: (
            float(item.get("updated_at") or 0),
            str(item.get("key") or ""),
        ),
        reverse=True,
    )
    downloading_records = downloading_all[:safe_limit]
    override_keys_set = extra_keys | {str(rec["key"]) for rec in downloading_records}
    for record in records:
        key = str(
            record.get("key")
            or _task_key(record.get("chat_id"), record.get("message_id"))
        )
        if key not in override_keys_set:
            continue
        override_rows.append(
            {
                "key": key,
                "status": str(record.get("status") or TASK_STATUS_PENDING),
                "downloaded_bytes": max(
                    int(record.get("downloaded_bytes") or 0),
                    int(record.get("resume_bytes") or 0),
                ),
                "total_bytes": max(int(record.get("total_bytes") or 0), 0),
                "updated_at": float(record.get("updated_at") or 0),
            }
        )
    return {
        "downloading_records": downloading_records,
        "status_buckets": status_buckets,
        "override_rows": override_rows,
    }


def _build_task_where_clause(
    statuses: Sequence[str],
    *,
    exclude_keys: Optional[Iterable[str]] = None,
    query: str = "",
    source: str = "",
    hide_file_name: bool = False,
    display_status_override: Optional[str] = None,
) -> Optional[Tuple[str, List[Any]]]:
    """Build the shared SQLite WHERE clause used by task list and key queries."""
    if not statuses:
        return None
    excluded = sorted({str(k) for k in (exclude_keys or ())})

    clauses: List[str] = []
    params: List[Any] = []
    placeholders = ", ".join("?" for _ in statuses)
    clauses.append(f"status IN ({placeholders})")
    params.extend(statuses)
    if excluded:
        if len(excluded) <= 500:
            ex_placeholders = ", ".join("?" for _ in excluded)
            clauses.append(f"key NOT IN ({ex_placeholders})")
            params.extend(excluded)
        else:
            clauses.append("key NOT IN (SELECT value FROM json_each(?))")
            params.append(json.dumps(excluded, ensure_ascii=False))

    source_filter = (source or "").strip().lower()
    if source_filter:
        clauses.append("LOWER(source) = ?")
        params.append(source_filter)

    needle = (query or "").strip().lower()
    if needle:
        pattern = f"%{_escape_like(needle)}%"
        search_fields = [
            "LOWER(file_name) LIKE ? ESCAPE '\\'",
            "LOWER(chat_id) LIKE ? ESCAPE '\\'",
            "LOWER(COALESCE(message_id, '')) LIKE ? ESCAPE '\\'",
            "LOWER(source) LIKE ? ESCAPE '\\'",
            "LOWER(error) LIKE ? ESCAPE '\\'",
            "LOWER(skip_reason) LIKE ? ESCAPE '\\'",
            "LOWER(media_group_id) LIKE ? ESCAPE '\\'",
        ]
        search_params = [pattern] * len(search_fields)
        if display_status_override is not None:
            search_fields.append("LOWER(?) LIKE ? ESCAPE '\\'")
            search_params.extend([display_status_override.lower(), pattern])
        else:
            search_fields.append("LOWER(status) LIKE ? ESCAPE '\\'")
            search_params.append(pattern)
        if not hide_file_name:
            search_fields.append("LOWER(file_path) LIKE ? ESCAPE '\\'")
            search_params.append(pattern)
        clauses.append(f"({' OR '.join(search_fields)})")
        params.extend(search_params)

    return f"WHERE {' AND '.join(clauses)}", params


def query_task_keys(
    statuses: Sequence[str],
    *,
    exclude_keys: Optional[Iterable[str]] = None,
    query: str = "",
    source: str = "",
    hide_file_name: bool = False,
    display_status_override: Optional[str] = None,
    limit: Optional[int] = None,
) -> Optional[List[str]]:
    """Return every matching task key from one stable SQLite snapshot query."""
    if not _use_sqlite():
        return None
    built = _build_task_where_clause(
        statuses,
        exclude_keys=exclude_keys,
        query=query,
        source=source,
        hide_file_name=hide_file_name,
        display_status_override=display_status_override,
    )
    if built is None:
        return []
    where_sql, params = built
    sql = f"SELECT key FROM tasks {where_sql} ORDER BY key DESC"
    if limit is not None:
        sql += " LIMIT ?"
        params.append(max(0, int(limit)))
    try:
        with _sqlite_db().connect() as conn:
            rows = conn.execute(sql, params).fetchall()
    except sqlite3.OperationalError:
        return None
    return [str(row["key"]) for row in rows]


def query_tasks_page(  # pylint: disable=too-many-locals
    statuses: Sequence[str],
    *,
    exclude_keys: Optional[Iterable[str]] = None,
    query: str = "",
    source: str = "",
    page: int = 1,
    page_size: int = 50,
    sort: str = "updated_at",
    order: str = "desc",
    hide_file_name: bool = False,
    display_status_override: Optional[str] = None,
    limit_override: Optional[int] = None,
    offset_override: Optional[int] = None,
) -> Optional[dict]:
    """Paginate tasks directly in SQLite so large tables only parse one page."""
    if not _use_sqlite():
        return None
    safe_size = max(1, min(int(page_size or 50), 200))
    if not statuses:
        return {
            "records": [],
            "page": 1,
            "page_size": safe_size,
            "total": 0,
            "total_pages": 1,
        }
    sort_expr = _SQL_SORT_EXPR.get(sort, _SQL_SORT_EXPR["updated_at"])
    built = _build_task_where_clause(
        statuses,
        exclude_keys=exclude_keys,
        query=query,
        source=source,
        hide_file_name=hide_file_name,
        display_status_override=display_status_override,
    )
    if built is None:
        return {
            "records": [],
            "page": 1,
            "page_size": safe_size,
            "total": 0,
            "total_pages": 1,
        }
    where_sql, params = built
    direction = "ASC" if order == "asc" else "DESC"

    try:
        with _sqlite_db().connect() as conn:
            total_row = conn.execute(
                f"SELECT COUNT(*) AS cnt FROM tasks {where_sql}",
                params,
            ).fetchone()
            total = int(total_row["cnt"] or 0) if total_row is not None else 0
            total_pages = max(1, (total + safe_size - 1) // safe_size)
            safe_page = max(1, min(int(page or 1), total_pages))
            if limit_override is not None:
                eff_limit = max(0, int(limit_override))
                eff_offset = max(0, int(offset_override or 0))
            else:
                eff_limit = safe_size
                eff_offset = (safe_page - 1) * safe_size
            if eff_limit == 0:
                rows = []
            else:
                rows = conn.execute(
                    f"""
                    SELECT * FROM tasks
                    {where_sql}
                    ORDER BY ({sort_expr} IS NULL) ASC, {sort_expr} {direction}, key DESC
                    LIMIT ? OFFSET ?
                    """,
                    [*params, eff_limit, eff_offset],
                ).fetchall()
    except sqlite3.OperationalError:
        return None
    return {
        "records": [_record_from_row(row) for row in rows],
        "page": safe_page,
        "page_size": safe_size,
        "total": total,
        "total_pages": total_pages,
    }


def get_live_snapshot_records() -> tuple[List[dict], List[dict]]:
    """Return ``(active_records, light_other_rows)`` without parsing history JSON."""
    if _use_sqlite():
        with _sqlite_db().connect() as conn:
            active_rows = conn.execute(
                "SELECT * FROM tasks WHERE status IN ('pending', 'downloading')"
            ).fetchall()
            other_rows = conn.execute("""
                SELECT key, status, downloaded_bytes, resume_bytes, updated_at
                FROM tasks
                WHERE status NOT IN ('pending', 'downloading')
                """).fetchall()
        return (
            [_record_from_row(row) for row in active_rows],
            [
                {
                    "key": str(row["key"]),
                    "status": str(row["status"]),
                    "downloaded_bytes": max(
                        int(row["downloaded_bytes"] or 0),
                        int(row["resume_bytes"] or 0),
                    ),
                    "updated_at": row["updated_at"],
                }
                for row in other_rows
            ],
        )
    with _lock:
        records = list(_load_locked().values())
    active_recs: List[dict] = []
    other_recs: List[dict] = []
    for record in records:
        if record.get("status") in UNFINISHED_STATUSES:
            active_recs.append(_copy(record))
        else:
            other_recs.append(
                {
                    "key": str(
                        record.get("key")
                        or _task_key(record.get("chat_id"), record.get("message_id"))
                    ),
                    "status": str(record.get("status") or ""),
                    "downloaded_bytes": max(
                        int(record.get("downloaded_bytes") or 0),
                        int(record.get("resume_bytes") or 0),
                    ),
                    "updated_at": record.get("updated_at"),
                }
            )
    return active_recs, other_recs


def set_task_ad_notice(chat_id: Any, message_id: Any, ad_notice: dict) -> None:
    """Attach advisory ad-risk metadata to a task record."""
    with _lock:
        key = _task_key(chat_id, message_id)
        if _use_sqlite():
            record = _sqlite_get(key)
            if record is None:
                return
            record["ad_notice"] = ad_notice
            record["updated_at"] = time.time()
            _write_sqlite_record_locked(record)
            return
        tasks = _load_locked()
        record = tasks.get(key)
        if record is None:
            return
        record["ad_notice"] = ad_notice
        record["updated_at"] = time.time()
        _persist_locked()


def increment_retry_count(chat_id: Any, message_id: Any) -> Optional[dict]:
    """Increment recovery_count and reset a failed/paused task to pending."""
    now = time.time()
    with _lock:
        key = _task_key(chat_id, message_id)
        if _use_sqlite():
            record = _sqlite_get(key)
        else:
            tasks = _load_locked()
            record = tasks.get(key)
        if record is None:
            return None
        record["status"] = TASK_STATUS_PENDING
        record["error"] = ""
        record["paused_by"] = ""
        record["started_at"] = None
        record["finished_at"] = None
        record["updated_at"] = now
        record["recovery_count"] = int(record.get("recovery_count") or 0) + 1
        if _use_sqlite():
            _write_sqlite_record_locked(record)
        else:
            _persist_locked()
        return _copy(record)


def bump_recovery_count(chat_id: Any, message_id: Any) -> None:
    """Increment ``recovery_count`` without regressing the task's current status."""
    now = time.time()
    key = _task_key(chat_id, message_id)
    with _lock:
        if _use_sqlite():
            _flush_all_batches_locked()
            _next_key_seq_locked(key)
            with _sqlite_db().transaction() as conn:
                conn.execute(
                    """
                    UPDATE tasks
                    SET recovery_count = COALESCE(recovery_count, 0) + 1,
                        error = CASE
                            WHEN status IN ('pending', 'downloading') THEN ''
                            ELSE error
                        END,
                        paused_by = CASE
                            WHEN status IN ('pending', 'downloading') THEN ''
                            ELSE paused_by
                        END,
                        updated_at = CASE
                            WHEN status IN ('pending', 'downloading') THEN ?
                            ELSE updated_at
                        END
                    WHERE key = ?
                    """,
                    (now, key),
                )
            return
        tasks = _load_locked()
        record = tasks.get(key)
        if record is None:
            return
        record["recovery_count"] = int(record.get("recovery_count") or 0) + 1
        if record.get("status") in UNFINISHED_STATUSES:
            record["error"] = ""
            record["paused_by"] = ""
            record["updated_at"] = now
        _persist_locked()


def get_protected_resume_paths() -> set[str]:
    """Return absolute ``.resume.part`` paths belonging to active/paused/failed tasks."""
    paths: set[str] = set()
    for record in list_tasks():
        if record.get("status") not in PROTECTED_RESUME_STATUSES:
            continue
        raw_path = str(record.get("resume_path") or "")
        if raw_path:
            paths.add(os.path.abspath(raw_path))
    return paths
