"""Download Stat"""

import threading
import time
from collections import OrderedDict, deque
from enum import Enum
from typing import Deque, Dict, List, Optional, Tuple

from pyrogram import Client

from module.app import TaskNode

TASK_STATUS_DOWNLOADING = "downloading"
TASK_STATUS_PAUSED = "paused"
TASK_STATUS_COMPLETED = "completed"
TASK_STATUS_FAILED = "failed"
TASK_STATUS_SKIPPED = "skipped"
TERMINAL_STATUSES = (
    TASK_STATUS_COMPLETED,
    TASK_STATUS_FAILED,
    TASK_STATUS_SKIPPED,
)

# Keep the in-memory completed history bounded so a long running process
# does not grow without limit.
MAX_COMPLETED_TASKS = 1000
MAX_SPEED_HISTORY = 60
MAX_CANCELLED_TASKS = 1024


class DownloadState(Enum):
    """Download state"""

    Downloading = 1
    StopDownload = 2


_download_result: dict = {}
_completed_order: OrderedDict = OrderedDict()
_speed_history: Deque[Dict[str, float]] = deque(maxlen=MAX_SPEED_HISTORY)
_cancelled_tasks: OrderedDict = OrderedDict()
_paused_tasks: Dict[Tuple[str, str], str] = {}
_last_history_ts: float = 0.0
_total_download_speed: int = 0
_total_download_size: int = 0
_last_download_time: float = time.monotonic()
_download_state: DownloadState = DownloadState.Downloading
_lock = threading.RLock()


def _record_speed_sample_locked(speed_bps: int, now: Optional[float] = None) -> None:
    """Append a throughput sample at most ~1x/sec to the bounded ring buffer."""
    global _last_history_ts  # pylint: disable=global-statement
    ts = time.time() if now is None else now
    if _speed_history and ts - _last_history_ts < 0.8:
        return
    _last_history_ts = ts
    _speed_history.append({"ts": round(ts, 1), "bps": max(int(speed_bps), 0)})


def record_speed_sample(speed_bps: Optional[int] = None) -> None:
    """Actively record a throughput sample outside read-only getters."""
    with _lock:
        if speed_bps is None:
            bps = (
                0
                if _download_state is DownloadState.StopDownload
                else max(int(_total_download_speed), 0)
            )
        else:
            bps = max(int(speed_bps), 0)
        _record_speed_sample_locked(bps)


def get_speed_history() -> List[Dict[str, float]]:
    """Return a pure read-only copy of recent throughput history samples."""
    with _lock:
        return list(_speed_history)


def _cancel_key(chat_id, message_id) -> Tuple[str, str]:
    """Normalize (chat_id, message_id) into a hashable string pair."""
    return (str(chat_id), str(message_id))


def _track_cancelled_locked(key: Tuple[str, str]) -> None:
    """Record a bounded pending cancellation key while holding _lock."""
    if key in _cancelled_tasks:
        _cancelled_tasks.move_to_end(key)
    else:
        _cancelled_tasks[key] = None
    while len(_cancelled_tasks) > MAX_CANCELLED_TASKS:
        _cancelled_tasks.popitem(last=False)


def _find_stat_keys_locked(chat_id, message_id) -> List[Tuple]:
    """Return all matching ``(raw_chat, raw_msg)`` keys comparing as strings."""
    target_chat = str(chat_id)
    target_msg = str(message_id)
    matches: List[Tuple] = []
    for raw_chat, messages in _download_result.items():
        if str(raw_chat) != target_chat:
            continue
        for raw_msg in messages.keys():
            if str(raw_msg) == target_msg:
                matches.append((raw_chat, raw_msg))
    return matches


def request_task_cancel(chat_id, message_id) -> bool:
    """Request cancellation of an existing active or paused download task."""
    with _lock:
        for raw_chat, raw_msg in _find_stat_keys_locked(chat_id, message_id):
            stat = _download_result[raw_chat][raw_msg]
            key = _cancel_key(raw_chat, raw_msg)
            if stat.get("status") in TERMINAL_STATUSES:
                _cancelled_tasks.pop(key, None)
                return False
            now = time.time()
            stat["status"] = TASK_STATUS_SKIPPED
            stat["download_speed"] = 0
            stat.pop("paused_by", None)
            stat["skip_reason"] = stat.get("skip_reason") or "cancelled"
            stat["end_time"] = now
            stat["updated_at"] = now
            _paused_tasks.pop(key, None)
            _track_finished_locked(raw_chat, raw_msg)
            _track_cancelled_locked(key)
            return True
        return False


def mark_task_cancelled(chat_id, message_id) -> None:
    """Record a pending cancellation marker even if no in-memory stat exists yet."""
    with _lock:
        key = _cancel_key(chat_id, message_id)
        _paused_tasks.pop(key, None)
        _track_cancelled_locked(key)


def reset_task_stat(chat_id, message_id) -> None:
    """Remove stale in-memory stat and markers before retrying or re-enqueueing."""
    key = _cancel_key(chat_id, message_id)
    with _lock:
        _paused_tasks.pop(key, None)
        _cancelled_tasks.pop(key, None)
        for raw_chat, raw_msg in _find_stat_keys_locked(chat_id, message_id):
            messages = _download_result.get(raw_chat)
            if messages is not None:
                messages.pop(raw_msg, None)
                if not messages:
                    _download_result.pop(raw_chat, None)
            _completed_order.pop((raw_chat, raw_msg), None)


def clear_task_cancel(chat_id, message_id) -> None:
    """Clear a pending cancellation marker once handled."""
    with _lock:
        _cancelled_tasks.pop(_cancel_key(chat_id, message_id), None)


def is_task_cancelled(chat_id, message_id) -> bool:
    """Return True when a user requested cancelling this specific message download."""
    with _lock:
        return _cancel_key(chat_id, message_id) in _cancelled_tasks


def request_task_pause(chat_id, message_id, paused_by: str = "task") -> bool:
    """Mark a task as paused so the active chunk stream flushes and exits."""
    key = _cancel_key(chat_id, message_id)
    reason = paused_by or "task"
    with _lock:
        matches = _find_stat_keys_locked(chat_id, message_id)
        for raw_chat, raw_msg in matches:
            stat = _download_result[raw_chat][raw_msg]
            if stat.get("status") in TERMINAL_STATUSES:
                _paused_tasks.pop(key, None)
                return False
            now = time.time()
            stat["status"] = TASK_STATUS_PAUSED
            stat["paused_by"] = reason
            stat["download_speed"] = 0
            stat["updated_at"] = now
            _paused_tasks[key] = reason
            return True
        _paused_tasks[key] = reason
        return True


def clear_task_pause(chat_id, message_id) -> None:
    """Clear any per-task pause marker and restore paused in-memory stat."""
    now = time.time()
    with _lock:
        _paused_tasks.pop(_cancel_key(chat_id, message_id), None)
        for raw_chat, raw_msg in _find_stat_keys_locked(chat_id, message_id):
            stat = _download_result[raw_chat][raw_msg]
            if stat.get("status") == TASK_STATUS_PAUSED:
                stat["status"] = TASK_STATUS_DOWNLOADING
                stat.pop("paused_by", None)
                stat["updated_at"] = now


def is_task_paused(chat_id, message_id) -> bool:
    """Return True when this specific task is currently paused."""
    with _lock:
        return _cancel_key(chat_id, message_id) in _paused_tasks


def get_task_pause_reason(chat_id, message_id) -> str:
    """Return who initiated the pause (``task`` or ``global``) or empty string."""
    with _lock:
        return _paused_tasks.get(_cancel_key(chat_id, message_id), "")


def mark_download_paused(
    chat_id,
    message_id,
    *,
    paused_by: str = "task",
    down_byte: Optional[int] = None,
    total_size: Optional[int] = None,
) -> None:
    """Update in-memory stat row to ``paused`` preserving downloaded bytes."""
    key = _cancel_key(chat_id, message_id)
    now = time.time()
    with _lock:
        _paused_tasks[key] = paused_by or "task"
        matches = _find_stat_keys_locked(chat_id, message_id)
        if matches:
            raw_chat, raw_msg = matches[0]
            stat = _download_result[raw_chat][raw_msg]
        else:
            stat = _create_minimal_stat_locked(
                chat_id,
                message_id,
                total_size=total_size or 0,
                down_byte=down_byte or 0,
                status=TASK_STATUS_PAUSED,
            )
        stat["status"] = TASK_STATUS_PAUSED
        stat["paused_by"] = paused_by or "task"
        stat["download_speed"] = 0
        stat["updated_at"] = now
        if down_byte is not None:
            stat["down_byte"] = max(int(down_byte), 0)
        if total_size is not None and total_size > 0:
            stat["total_size"] = max(int(total_size), 0)


def clear_finished_downloads() -> int:
    """Remove all terminal (completed/failed/skipped) tasks from memory."""
    removed = 0
    with _lock:
        for chat_id in list(_download_result.keys()):
            messages = _download_result[chat_id]
            for message_id in list(messages.keys()):
                if messages[message_id].get("status") in TERMINAL_STATUSES:
                    del messages[message_id]
                    _completed_order.pop((chat_id, message_id), None)
                    removed += 1
            if not messages:
                _download_result.pop(chat_id, None)
        _completed_order.clear()
    return removed


def get_download_result() -> dict:
    """get a snapshot of the global download result"""
    with _lock:
        return {
            chat_id: {message_id: dict(stat) for message_id, stat in messages.items()}
            for chat_id, messages in _download_result.items()
        }


def get_download_snapshot() -> Tuple[dict, DownloadState, int]:
    """Return (results_copy, state, total_speed) atomically under one lock."""
    with _lock:
        copied = {
            chat_id: {message_id: dict(stat) for message_id, stat in messages.items()}
            for chat_id, messages in _download_result.items()
        }
        return copied, _download_state, _total_download_speed


def get_total_download_speed() -> int:
    """get total download speed"""
    with _lock:
        return _total_download_speed


def get_download_state() -> DownloadState:
    """get download state"""
    with _lock:
        return _download_state


# pylint: disable = W0603
def set_download_state(state: DownloadState):
    """set download state"""
    global _download_state
    with _lock:
        _download_state = state
        if state is DownloadState.StopDownload:
            _record_speed_sample_locked(0)


def _track_finished_locked(chat_id, message_id):
    """Keep a finished task in the bounded history and evict old entries in O(1)."""
    key = (chat_id, message_id)
    if key in _completed_order:
        _completed_order.move_to_end(key)
    else:
        _completed_order[key] = None

    while len(_completed_order) > MAX_COMPLETED_TASKS:
        old_chat_id, old_message_id = _completed_order.popitem(last=False)[0]
        old_messages = _download_result.get(old_chat_id)
        if old_messages and old_message_id in old_messages:
            del old_messages[old_message_id]
            if not old_messages:
                _download_result.pop(old_chat_id, None)


def _create_minimal_stat_locked(
    chat_id,
    message_id,
    *,
    file_name: Optional[str] = None,
    file_path: Optional[str] = None,
    total_size: int = 0,
    task_id: Optional[int] = None,
    down_byte: Optional[int] = None,
    status: str = TASK_STATUS_DOWNLOADING,
):
    """Create a minimal stat entry for a task that never reported progress."""
    now = time.time()
    total = max(int(total_size or 0), 0)
    down = 0 if down_byte is None else max(int(down_byte), 0)
    stat = {
        "down_byte": down,
        "total_size": total,
        "file_name": file_name or "",
        "file_path": file_path or file_name or "",
        "start_time": now,
        "started_at": now,
        "end_time": now,
        "updated_at": now,
        "download_speed": 0,
        "each_second_total_download": 0,
        "task_id": task_id,
        "status": status,
    }
    _download_result.setdefault(chat_id, {})[message_id] = stat
    return stat


def _mark_task_completed_locked(chat_id, message_id):
    """Mark an existing task as completed and trim old completed history."""
    messages = _download_result.get(chat_id)
    if not messages or message_id not in messages:
        return

    stat = messages[message_id]
    if stat.get("status") == TASK_STATUS_COMPLETED:
        return

    now = time.time()
    stat["status"] = TASK_STATUS_COMPLETED
    stat["download_speed"] = 0
    stat["end_time"] = now
    stat["updated_at"] = now
    if stat.get("total_size", 0) and stat.get("down_byte", 0) < stat["total_size"]:
        stat["down_byte"] = stat["total_size"]
    _track_finished_locked(chat_id, message_id)


def mark_download_finished(  # pylint: disable=too-many-arguments
    chat_id,
    message_id,
    status: str,
    file_name: Optional[str] = None,
    file_path: Optional[str] = None,
    total_size: int = 0,
    task_id: Optional[int] = None,
    error: str = "",
    skip_reason: str = "",
):
    """Explicitly finish a task, even if no progress callback ever fired."""
    if status not in TERMINAL_STATUSES:
        return

    with _lock:
        messages = _download_result.get(chat_id)
        if not messages or message_id not in messages:
            _create_minimal_stat_locked(
                chat_id,
                message_id,
                file_name=file_name,
                file_path=file_path,
                total_size=total_size,
                task_id=task_id,
                down_byte=total_size if status == TASK_STATUS_COMPLETED else 0,
                status=(
                    TASK_STATUS_DOWNLOADING
                    if status == TASK_STATUS_COMPLETED
                    else status
                ),
            )
            messages = _download_result.setdefault(chat_id, {})

        stat = messages[message_id]
        _cancelled_tasks.pop(_cancel_key(chat_id, message_id), None)
        _paused_tasks.pop(_cancel_key(chat_id, message_id), None)
        stat.pop("paused_by", None)
        if status == TASK_STATUS_COMPLETED:
            stat.pop("error", None)
            stat.pop("skip_reason", None)
        if error:
            stat["error"] = str(error)
        if skip_reason:
            stat["skip_reason"] = str(skip_reason)
        if status == TASK_STATUS_COMPLETED:
            _mark_task_completed_locked(chat_id, message_id)
            return

        now = time.time()
        stat["status"] = status
        stat["download_speed"] = 0
        stat["end_time"] = now
        stat["updated_at"] = now
        _track_finished_locked(chat_id, message_id)


# pylint: disable=too-many-locals,too-many-statements
async def update_download_status(
    down_byte: int,
    total_size: int,
    message_id: int,
    file_name: str,
    start_time: float,
    node: TaskNode,
    client: Client,
    file_path: Optional[str] = None,
):
    """update_download_status"""
    cur_time = time.time()
    cur_mono = time.monotonic()

    if node.is_stop_transmission:
        client.stop_transmission()

    chat_id = node.chat_id

    if is_task_cancelled(chat_id, message_id):
        clear_task_cancel(chat_id, message_id)
        client.stop_transmission()
        return

    if (
        is_task_paused(chat_id, message_id)
        or get_download_state() == DownloadState.StopDownload
    ):
        client.stop_transmission()
        return

    with _lock:
        global _total_download_speed
        global _total_download_size
        global _last_download_time

        if not _download_result.get(chat_id):
            _download_result[chat_id] = {}

        existing = _download_result[chat_id].get(message_id)
        if existing:
            # Ignore stale/late progress callbacks once a task reaches a terminal state.
            if existing.get("status") in TERMINAL_STATUSES:
                return
            if existing.get("status") == TASK_STATUS_PAUSED:
                existing["status"] = TASK_STATUS_DOWNLOADING
                existing.pop("paused_by", None)
                existing.pop("error", None)
                existing.pop("skip_reason", None)

            last_download_byte = existing["down_byte"]
            last_time = existing["end_time"]
            download_speed = existing["download_speed"]
            each_second_total_download = existing["each_second_total_download"]
            end_time = existing["end_time"]

            delta = down_byte - last_download_byte
            if delta > 0:
                _total_download_size += delta
                each_second_total_download += delta

            elapsed = cur_time - last_time
            if elapsed >= 1.0:
                download_speed = int(each_second_total_download / elapsed)
                end_time = cur_time
                each_second_total_download = 0

            download_speed = max(download_speed, 0)

            existing["down_byte"] = down_byte
            if total_size:
                existing["total_size"] = total_size
            if file_name and not existing.get("file_name"):
                existing["file_name"] = file_name
            if (file_path or file_name) and not existing.get("file_path"):
                existing["file_path"] = file_path or file_name
            if existing.get("task_id") is None and node.task_id is not None:
                existing["task_id"] = node.task_id
            existing["end_time"] = end_time
            existing["updated_at"] = cur_time
            existing["download_speed"] = download_speed
            existing["each_second_total_download"] = each_second_total_download

            if 0 < total_size <= down_byte:
                _mark_task_completed_locked(chat_id, message_id)
        else:
            each_second_total_download = max(down_byte, 0)
            is_completed = 0 < total_size <= down_byte
            duration = cur_time - start_time
            initial_speed = (
                0 if is_completed or duration <= 0 else max(down_byte / duration, 0)
            )
            _download_result[chat_id][message_id] = {
                "down_byte": down_byte,
                "total_size": total_size,
                "file_name": file_name,
                "file_path": file_path or file_name,
                "start_time": start_time,
                "started_at": start_time,
                "end_time": cur_time,
                "updated_at": cur_time,
                "download_speed": initial_speed,
                "each_second_total_download": each_second_total_download,
                "task_id": node.task_id,
                "status": (
                    TASK_STATUS_COMPLETED if is_completed else TASK_STATUS_DOWNLOADING
                ),
            }
            if is_completed:
                _track_finished_locked(chat_id, message_id)
            if down_byte > 0:
                _total_download_size += down_byte

        # Fallback gracefully if tests manually set _last_download_time using wall clock.
        if _last_download_time > cur_mono + 60:
            _last_download_time = cur_mono - 1.0
        global_elapsed = cur_mono - _last_download_time
        if global_elapsed >= 1.0:
            _total_download_speed = max(int(_total_download_size / global_elapsed), 0)
            _total_download_size = 0
            _last_download_time = cur_mono
            _record_speed_sample_locked(_total_download_speed, cur_time)
