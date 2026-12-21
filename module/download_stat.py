"""Download Stat"""

import asyncio
import threading
import time
from collections import OrderedDict
from enum import Enum
from typing import Optional, Tuple

from pyrogram import Client

from module.app import TaskNode

TASK_STATUS_DOWNLOADING = "downloading"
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


class DownloadState(Enum):
    """Download state"""

    Downloading = 1
    StopDownload = 2


_download_result: dict = {}
_completed_order: OrderedDict = OrderedDict()
_total_download_speed: int = 0
_total_download_size: int = 0
_last_download_time: float = time.monotonic()
_download_state: DownloadState = DownloadState.Downloading
_lock = threading.RLock()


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


def mark_download_finished(
    chat_id,
    message_id,
    status: str,
    file_name: Optional[str] = None,
    file_path: Optional[str] = None,
    total_size: int = 0,
    task_id: Optional[int] = None,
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

    while get_download_state() == DownloadState.StopDownload:
        if node.is_stop_transmission:
            client.stop_transmission()
        await asyncio.sleep(1)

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
