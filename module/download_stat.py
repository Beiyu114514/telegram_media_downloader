"""Download Stat"""
import asyncio
import threading
import time
from enum import Enum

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
_completed_order: list = []
_total_download_speed: int = 0
_total_download_size: int = 0
_last_download_time: float = time.time()
_download_state: DownloadState = DownloadState.Downloading
_lock = threading.RLock()


def get_download_result() -> dict:
    """get a snapshot of the global download result"""
    with _lock:
        return {
            chat_id: {message_id: dict(stat) for message_id, stat in messages.items()}
            for chat_id, messages in _download_result.items()
        }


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
    """Keep a finished task in the bounded history and evict old entries."""
    key = (chat_id, message_id)
    if key in _completed_order:
        _completed_order.remove(key)
    _completed_order.append(key)

    while len(_completed_order) > MAX_COMPLETED_TASKS:
        old_chat_id, old_message_id = _completed_order.pop(0)
        old_messages = _download_result.get(old_chat_id)
        if old_messages and old_message_id in old_messages:
            del old_messages[old_message_id]
            if not old_messages:
                _download_result.pop(old_chat_id, None)


def _create_minimal_stat_locked(
    chat_id,
    message_id,
    *,
    file_name: str = None,
    file_path: str = None,
    total_size: int = 0,
    task_id: int = None,
    down_byte: int = None,
    status: str = TASK_STATUS_DOWNLOADING,
):
    """Create a minimal stat entry for a task that never reported progress."""
    now = time.time()
    total = max(int(total_size or 0), 0)
    if down_byte is None:
        down = 0
    else:
        down = max(int(down_byte), 0)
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

    stat["status"] = TASK_STATUS_COMPLETED
    stat["download_speed"] = 0
    if stat.get("total_size", 0) and stat.get("down_byte", 0) < stat["total_size"]:
        stat["down_byte"] = stat["total_size"]
    _track_finished_locked(chat_id, message_id)


def mark_download_finished(
    chat_id,
    message_id,
    status: str,
    file_name: str = None,
    file_path: str = None,
    total_size: int = 0,
    task_id: int = None,
):
    """Explicitly finish a task, even if no progress callback ever fired.

    Progress callbacks are not guaranteed to fire for every small/failed file,
    so the download pipeline reports the final outcome explicitly.  A minimal
    entry is created when the task was not tracked yet so completed and failed
    counts in the web UI remain accurate.
    """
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
            messages = _download_result.get(chat_id)

        stat = messages[message_id]
        if status == TASK_STATUS_COMPLETED:
            _mark_task_completed_locked(chat_id, message_id)
            return

        stat["status"] = status
        stat["download_speed"] = 0
        _track_finished_locked(chat_id, message_id)


async def update_download_status(
    down_byte: int,
    total_size: int,
    message_id: int,
    file_name: str,
    start_time: float,
    node: TaskNode,
    client: Client,
    file_path: str = None,
):
    """update_download_status"""
    cur_time = time.time()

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

        if _download_result[chat_id].get(message_id):
            last_download_byte = _download_result[chat_id][message_id]["down_byte"]
            last_time = _download_result[chat_id][message_id]["end_time"]
            download_speed = _download_result[chat_id][message_id]["download_speed"]
            each_second_total_download = _download_result[chat_id][message_id][
                "each_second_total_download"
            ]
            end_time = _download_result[chat_id][message_id]["end_time"]

            _total_download_size += down_byte - last_download_byte
            each_second_total_download += down_byte - last_download_byte

            if cur_time - last_time >= 1.0:
                download_speed = int(
                    each_second_total_download / (cur_time - last_time)
                )
                end_time = cur_time
                each_second_total_download = 0

            download_speed = max(download_speed, 0)

            stat = _download_result[chat_id][message_id]
            stat["down_byte"] = down_byte
            if total_size:
                stat["total_size"] = total_size
            stat["end_time"] = end_time
            stat["updated_at"] = cur_time
            stat["download_speed"] = download_speed
            stat["each_second_total_download"] = each_second_total_download

            if total_size > 0 and down_byte >= total_size:
                _mark_task_completed_locked(chat_id, message_id)
        else:
            each_second_total_download = down_byte
            is_completed = total_size > 0 and down_byte >= total_size
            _download_result[chat_id][message_id] = {
                "down_byte": down_byte,
                "total_size": total_size,
                "file_name": file_name,
                "file_path": file_path or file_name,
                "start_time": start_time,
                "started_at": start_time,
                "end_time": cur_time,
                "updated_at": cur_time,
                "download_speed": 0
                if is_completed
                else down_byte / (cur_time - start_time),
                "each_second_total_download": each_second_total_download,
                "task_id": node.task_id,
                "status": TASK_STATUS_COMPLETED
                if is_completed
                else TASK_STATUS_DOWNLOADING,
            }
            if is_completed:
                _track_finished_locked(chat_id, message_id)
            _total_download_size += down_byte

        if cur_time - _last_download_time >= 1.0:
            # update speed
            _total_download_speed = int(
                _total_download_size / (cur_time - _last_download_time)
            )
            _total_download_speed = max(_total_download_speed, 0)
            _total_download_size = 0
            _last_download_time = cur_time
