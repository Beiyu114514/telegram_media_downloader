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
MAX_PAUSED_TASKS = 1024
SPEED_WINDOW_SECONDS = 5.0
SPEED_STALE_SECONDS = 12.0
_INTERNAL_STAT_KEYS = (
    "_speed_samples",
    "_last_delta_mono",
    "_window_start_mono",
    "_last_chunk_gap",
)


class DownloadState(Enum):
    """Download state"""

    Downloading = 1
    StopDownload = 2


_download_result: dict = {}
_active_keys: set = set()
_live_keys: set = set()
_completed_order: OrderedDict = OrderedDict()
_paused_order: OrderedDict = OrderedDict()
_speed_history: Deque[Dict[str, float]] = deque(maxlen=MAX_SPEED_HISTORY)
_global_speed_samples: Deque[Tuple[float, int]] = deque()
_finished_rate_samples: Deque[Tuple[float, int, float]] = deque(maxlen=256)
_last_global_delta_mono: float = 0.0
_global_window_start_mono: float = 0.0
_global_last_chunk_gap: float = 0.0
_cancelled_tasks: OrderedDict = OrderedDict()
_paused_tasks: OrderedDict = OrderedDict()
_last_history_ts: float = 0.0
_total_download_speed: int = 0
_total_download_size: int = 0
_last_download_time: float = time.monotonic()
_download_state: DownloadState = DownloadState.Downloading
_lock = threading.RLock()


def _normalize_speed_sample(sample: tuple) -> Tuple[float, int, float]:
    """Normalize legacy 2-tuples and 3-tuples to ``(end_ts, delta, span)``."""
    if len(sample) >= 3:
        ts, delta, span = sample[0], sample[1], sample[2]
        return float(ts), max(int(delta), 0), max(float(span), 1.0)
    ts, delta = sample[0], sample[1]
    return float(ts), max(int(delta), 0), SPEED_WINDOW_SECONDS


def _prune_and_compute_speed(
    samples: Deque,
    now_mono: float,
    last_delta_mono: float,
    window_start_mono: float,
    last_chunk_gap: float,
) -> int:
    """Compute smoothed bytes/sec from actual transfer durations with overdue decay."""
    del window_start_mono
    if last_delta_mono <= 0 or now_mono - last_delta_mono >= SPEED_STALE_SECONDS:
        samples.clear()
        return 0
    cutoff = now_mono - SPEED_STALE_SECONDS
    while samples and float(samples[0][0]) < cutoff:
        samples.popleft()
    if not samples:
        return 0

    norm_samples = [_normalize_speed_sample(item) for item in samples]
    recent_cutoff = now_mono - SPEED_WINDOW_SECONDS
    recent = [item for item in norm_samples if item[0] >= recent_cutoff]
    if not recent:
        # Slow chunk cadence (5-12s gap): hold the last chunk's true rate until
        # it becomes overdue, then fade smoothly down to 0 at SPEED_STALE_SECONDS.
        recent = [norm_samples[-1]]

    total_bytes = sum(delta for _, delta, _ in recent)
    total_span = max(sum(span for _, _, span in recent), 1.0)
    base_rate = total_bytes / total_span

    age = max(now_mono - last_delta_mono, 0.0)
    hold_until = min(
        max(last_chunk_gap, SPEED_WINDOW_SECONDS),
        max(SPEED_STALE_SECONDS - 1.0, SPEED_WINDOW_SECONDS),
    )
    if age <= hold_until:
        return max(int(base_rate), 0)
    fade_span = max(SPEED_STALE_SECONDS - hold_until, 1.0)
    factor = max(0.0, (SPEED_STALE_SECONDS - age) / fade_span)
    return max(int(base_rate * factor), 0)


def _compute_finished_overlap_speed_locked(now_mono: float) -> int:
    """Compute window-averaged bytes/sec contributed by recently completed tasks."""
    win_start = now_mono - SPEED_WINDOW_SECONDS
    while _finished_rate_samples and _finished_rate_samples[0][0] <= win_start:
        _finished_rate_samples.popleft()
    if not _finished_rate_samples:
        return 0
    overlap_bytes = 0.0
    for end_ts, delta, span in _finished_rate_samples:
        safe_span = max(float(span), 1.0)
        seg_start = end_ts - safe_span
        ov_start = max(seg_start, win_start)
        ov_end = min(end_ts, now_mono)
        if ov_end > ov_start:
            overlap_bytes += float(delta) * ((ov_end - ov_start) / safe_span)
    return max(int(overlap_bytes / SPEED_WINDOW_SECONDS), 0)


def _sync_key_index_locked(chat_id, message_id, status: str) -> None:
    """Keep O(active) and O(live) index sets synchronized under ``_lock``."""
    key = (chat_id, message_id)
    if status == TASK_STATUS_DOWNLOADING:
        _active_keys.add(key)
        _live_keys.add(key)
    else:
        _active_keys.discard(key)
        _live_keys.add(key)


def _remove_key_index_locked(chat_id, message_id) -> None:
    """Drop a removed or evicted stat key from index sets under ``_lock``."""
    key = (chat_id, message_id)
    _active_keys.discard(key)
    _live_keys.discard(key)


def mark_terminal_persisted(chat_id, message_id) -> None:
    """Drop a terminal key from the live SSE overlay once committed to task_store."""
    with _lock:
        if not _live_keys:
            return
        direct_key = (chat_id, message_id)
        if direct_key in _live_keys:
            messages = _download_result.get(chat_id)
            stat = messages.get(message_id) if messages is not None else None
            if stat is None or stat.get("status") in TERMINAL_STATUSES:
                _live_keys.discard(direct_key)
                _active_keys.discard(direct_key)
            return
        target_chat = str(chat_id)
        target_msg = str(message_id)
        for raw_chat, raw_msg in list(_live_keys):
            if str(raw_chat) == target_chat and str(raw_msg) == target_msg:
                messages = _download_result.get(raw_chat)
                stat = messages.get(raw_msg) if messages is not None else None
                if stat is None or stat.get("status") in TERMINAL_STATUSES:
                    _live_keys.discard((raw_chat, raw_msg))
                    _active_keys.discard((raw_chat, raw_msg))


def mark_paused_persisted(chat_id, message_id) -> None:
    """Drop a paused key from the live SSE overlay once persisted to store."""
    with _lock:
        if not _live_keys:
            return
        direct_key = (chat_id, message_id)
        if direct_key in _live_keys:
            messages = _download_result.get(chat_id)
            stat = messages.get(message_id) if messages is not None else None
            if stat is None or stat.get("status") == TASK_STATUS_PAUSED:
                _live_keys.discard(direct_key)
                _active_keys.discard(direct_key)
            return
        target_chat = str(chat_id)
        target_msg = str(message_id)
        for raw_chat, raw_msg in list(_live_keys):
            if str(raw_chat) == target_chat and str(raw_msg) == target_msg:
                messages = _download_result.get(raw_chat)
                stat = messages.get(raw_msg) if messages is not None else None
                if stat is None or stat.get("status") == TASK_STATUS_PAUSED:
                    _live_keys.discard((raw_chat, raw_msg))
                    _active_keys.discard((raw_chat, raw_msg))


def _effective_global_speed_locked(now_mono: Optional[float] = None) -> int:
    """Sum smoothed active per-task rates plus overlap from recently finished tasks."""
    global _total_download_speed  # pylint: disable=global-statement
    if _download_state is DownloadState.StopDownload:
        return 0
    now = time.monotonic() if now_mono is None else now_mono
    if not _download_result:
        _active_keys.clear()
        _live_keys.clear()
    active_total = 0
    for raw_chat, raw_msg in list(_active_keys):
        messages = _download_result.get(raw_chat)
        stat = messages.get(raw_msg) if messages is not None else None
        if stat is None or stat.get("status") != TASK_STATUS_DOWNLOADING:
            _active_keys.discard((raw_chat, raw_msg))
            if stat is None:
                _live_keys.discard((raw_chat, raw_msg))
            continue
        samples = stat.get("_speed_samples")
        if isinstance(samples, deque):
            active_total += _prune_and_compute_speed(
                samples,
                now,
                float(stat.get("_last_delta_mono") or 0.0),
                float(stat.get("_window_start_mono") or 0.0),
                float(stat.get("_last_chunk_gap") or 0.0),
            )
    finished_total = _compute_finished_overlap_speed_locked(now)
    _total_download_speed = max(active_total + finished_total, 0)
    return _total_download_speed


def _copy_stat_locked(stat: dict, now_mono: float) -> dict:
    """Copy one stat dict without internal fields and with live speed decay."""
    copied = {k: v for k, v in stat.items() if k not in _INTERNAL_STAT_KEYS}
    if copied.get("status") != TASK_STATUS_DOWNLOADING:
        copied["download_speed"] = 0
        return copied
    if _download_state is DownloadState.StopDownload:
        copied["download_speed"] = 0
        return copied
    samples = stat.get("_speed_samples")
    if isinstance(samples, deque):
        copied["download_speed"] = _prune_and_compute_speed(
            samples,
            now_mono,
            float(stat.get("_last_delta_mono") or 0.0),
            float(stat.get("_window_start_mono") or 0.0),
            float(stat.get("_last_chunk_gap") or 0.0),
        )
    return copied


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
            bps = _effective_global_speed_locked()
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


def _track_paused_marker_locked(key: Tuple[str, str], reason: str) -> None:
    """Record a bounded pause marker while holding _lock."""
    _paused_tasks[key] = reason
    _paused_tasks.move_to_end(key)
    while len(_paused_tasks) > MAX_PAUSED_TASKS:
        _paused_tasks.popitem(last=False)


def _track_paused_stat_locked(chat_id, message_id) -> None:
    """Keep paused in-memory stats bounded so large pause batches cannot leak RAM."""
    key = (chat_id, message_id)
    if key in _paused_order:
        _paused_order.move_to_end(key)
    else:
        _paused_order[key] = None
    while len(_paused_order) > MAX_PAUSED_TASKS:
        old_chat_id, old_message_id = _paused_order.popitem(last=False)[0]
        _remove_key_index_locked(old_chat_id, old_message_id)
        _paused_tasks.pop(_cancel_key(old_chat_id, old_message_id), None)
        old_messages = _download_result.get(old_chat_id)
        if old_messages and old_message_id in old_messages:
            if old_messages[old_message_id].get("status") == TASK_STATUS_PAUSED:
                del old_messages[old_message_id]
                if not old_messages:
                    _download_result.pop(old_chat_id, None)


def _find_stat_keys_locked(chat_id, message_id) -> List[Tuple]:
    """Return all matching ``(raw_chat, raw_msg)`` keys comparing as strings."""
    # O(1) fast path when key types match directly and there are no string aliases.
    direct_messages = _download_result.get(chat_id)
    if (
        direct_messages is not None
        and message_id in direct_messages
        and len(_download_result) <= 1
    ):
        return [(chat_id, message_id)]
    target_chat = str(chat_id)
    target_msg = str(message_id)
    matches: List[Tuple] = []
    for raw_chat, messages in _download_result.items():
        if str(raw_chat) != target_chat:
            continue
        if message_id in messages:
            matches.append((raw_chat, message_id))
            if target_msg != message_id and target_msg in messages:
                matches.append((raw_chat, target_msg))
            continue
        if target_msg in messages:
            matches.append((raw_chat, target_msg))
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
            _paused_order.pop((raw_chat, raw_msg), None)
            _sync_key_index_locked(raw_chat, raw_msg, TASK_STATUS_SKIPPED)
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
            _paused_order.pop((raw_chat, raw_msg), None)
            _remove_key_index_locked(raw_chat, raw_msg)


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
                _paused_order.pop((raw_chat, raw_msg), None)
                return False
            now = time.time()
            stat["status"] = TASK_STATUS_PAUSED
            stat["paused_by"] = reason
            stat["download_speed"] = 0
            stat["updated_at"] = now
            _sync_key_index_locked(raw_chat, raw_msg, TASK_STATUS_PAUSED)
            _track_paused_marker_locked(key, reason)
            _track_paused_stat_locked(raw_chat, raw_msg)
            return True
        _track_paused_marker_locked(key, reason)
        return True


def clear_task_pause(chat_id, message_id) -> None:
    """Clear any per-task pause marker and restore paused in-memory stat."""
    now = time.time()
    with _lock:
        _paused_tasks.pop(_cancel_key(chat_id, message_id), None)
        for raw_chat, raw_msg in _find_stat_keys_locked(chat_id, message_id):
            _paused_order.pop((raw_chat, raw_msg), None)
            stat = _download_result[raw_chat][raw_msg]
            if stat.get("status") == TASK_STATUS_PAUSED:
                stat["status"] = TASK_STATUS_DOWNLOADING
                stat.pop("paused_by", None)
                stat["updated_at"] = now
                _sync_key_index_locked(raw_chat, raw_msg, TASK_STATUS_DOWNLOADING)


def is_task_paused(chat_id, message_id) -> bool:
    """Return True when this specific task is currently paused."""
    with _lock:
        return _cancel_key(chat_id, message_id) in _paused_tasks


def get_task_pause_reason(chat_id, message_id) -> str:
    """Return who initiated the pause (``task`` or ``global``) or empty string."""
    with _lock:
        return str(_paused_tasks.get(_cancel_key(chat_id, message_id), "") or "")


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
    reason = paused_by or "task"
    with _lock:
        _track_paused_marker_locked(key, reason)
        matches = _find_stat_keys_locked(chat_id, message_id)
        if matches:
            raw_chat, raw_msg = matches[0]
            stat = _download_result[raw_chat][raw_msg]
        else:
            raw_chat, raw_msg = chat_id, message_id
            stat = _create_minimal_stat_locked(
                chat_id,
                message_id,
                total_size=total_size or 0,
                down_byte=down_byte or 0,
                status=TASK_STATUS_PAUSED,
            )
        stat["status"] = TASK_STATUS_PAUSED
        stat["paused_by"] = reason
        stat["download_speed"] = 0
        stat["updated_at"] = now
        _sync_key_index_locked(raw_chat, raw_msg, TASK_STATUS_PAUSED)
        if down_byte is not None:
            stat["down_byte"] = max(int(down_byte), 0)
        if total_size is not None and total_size > 0:
            stat["total_size"] = max(int(total_size), 0)
        _track_paused_stat_locked(raw_chat, raw_msg)


def clear_finished_downloads() -> int:
    """Remove all terminal (completed/failed/skipped) tasks from memory."""
    # pylint: disable=global-statement
    global _total_download_speed, _total_download_size
    global _last_global_delta_mono, _global_window_start_mono, _global_last_chunk_gap
    removed = 0
    has_active = False
    with _lock:
        for chat_id in list(_download_result.keys()):
            messages = _download_result[chat_id]
            for message_id in list(messages.keys()):
                if messages[message_id].get("status") in TERMINAL_STATUSES:
                    del messages[message_id]
                    _completed_order.pop((chat_id, message_id), None)
                    _remove_key_index_locked(chat_id, message_id)
                    removed += 1
                elif messages[message_id].get("status") == TASK_STATUS_DOWNLOADING:
                    has_active = True
            if not messages:
                _download_result.pop(chat_id, None)
        _completed_order.clear()
        if not has_active:
            _global_speed_samples.clear()
            _finished_rate_samples.clear()
            _total_download_speed = 0
            _total_download_size = 0
            _last_global_delta_mono = 0.0
            _global_window_start_mono = 0.0
            _global_last_chunk_gap = 0.0
    return removed


def get_download_result() -> dict:
    """get a snapshot of the global download result"""
    with _lock:
        now_mono = time.monotonic()
        return {
            chat_id: {
                message_id: _copy_stat_locked(stat, now_mono)
                for message_id, stat in messages.items()
            }
            for chat_id, messages in _download_result.items()
        }


def get_download_snapshot() -> Tuple[dict, DownloadState, int]:
    """Return (results_copy, state, total_speed) atomically under one lock."""
    with _lock:
        now_mono = time.monotonic()
        copied = {
            chat_id: {
                message_id: _copy_stat_locked(stat, now_mono)
                for message_id, stat in messages.items()
            }
            for chat_id, messages in _download_result.items()
        }
        return copied, _download_state, _effective_global_speed_locked(now_mono)


def get_live_download_snapshot() -> Tuple[dict, DownloadState, int]:
    """Return only active/paused/unpersisted stats + state + speed in O(live)."""
    with _lock:
        now_mono = time.monotonic()
        if not _download_result:
            _active_keys.clear()
            _live_keys.clear()
        copied: dict = {}
        for raw_chat, raw_msg in list(_live_keys):
            messages = _download_result.get(raw_chat)
            stat = messages.get(raw_msg) if messages is not None else None
            if stat is None:
                _live_keys.discard((raw_chat, raw_msg))
                _active_keys.discard((raw_chat, raw_msg))
                continue
            copied.setdefault(raw_chat, {})[raw_msg] = _copy_stat_locked(stat, now_mono)
        return copied, _download_state, _effective_global_speed_locked(now_mono)


def get_live_state_and_speed() -> Tuple[DownloadState, int]:
    """Return ``(download_state, total_speed)`` in O(active) without copying stats."""
    with _lock:
        return _download_state, _effective_global_speed_locked()


def get_task_stat(chat_id, message_id) -> Optional[dict]:
    """Return a single copied stat row in O(1) without cloning the full table."""
    with _lock:
        matches = _find_stat_keys_locked(chat_id, message_id)
        if not matches:
            return None
        raw_chat, raw_msg = matches[0]
        stat = _download_result[raw_chat][raw_msg]
        return _copy_stat_locked(stat, time.monotonic())


def get_chat_download_stats(chat_id, *, active_only: bool = False) -> dict:
    """Return copied stat rows for one chat (O(active) when ``active_only`` is True)."""
    with _lock:
        now_mono = time.monotonic()
        if active_only:
            if not _download_result:
                _active_keys.clear()
                _live_keys.clear()
                return {}
            out: dict = {}
            for raw_chat, raw_msg in list(_active_keys):
                if raw_chat != chat_id:
                    continue
                messages = _download_result.get(raw_chat)
                stat = messages.get(raw_msg) if messages is not None else None
                if stat is None or stat.get("status") != TASK_STATUS_DOWNLOADING:
                    _active_keys.discard((raw_chat, raw_msg))
                    continue
                out[raw_msg] = _copy_stat_locked(stat, now_mono)
            return out
        messages = _download_result.get(chat_id)
        if not messages:
            return {}
        return {
            msg_id: _copy_stat_locked(stat, now_mono)
            for msg_id, stat in messages.items()
        }


def get_total_download_speed() -> int:
    """get total download speed"""
    with _lock:
        return _effective_global_speed_locked()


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
        _remove_key_index_locked(old_chat_id, old_message_id)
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
    _sync_key_index_locked(chat_id, message_id, status)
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
    samples = stat.get("_speed_samples")
    if isinstance(samples, deque):
        for item in samples:
            _finished_rate_samples.append(_normalize_speed_sample(item))
        samples.clear()
    if stat.get("total_size", 0) and stat.get("down_byte", 0) < stat["total_size"]:
        stat["down_byte"] = stat["total_size"]
    _sync_key_index_locked(chat_id, message_id, TASK_STATUS_COMPLETED)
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
        direct_messages = _download_result.get(chat_id)
        if direct_messages is not None and message_id in direct_messages:
            actual_chat, actual_msg = chat_id, message_id
            stat = direct_messages[message_id]
        else:
            matches = _find_stat_keys_locked(chat_id, message_id)
            if matches:
                actual_chat, actual_msg = matches[0]
                messages = _download_result.get(actual_chat)
                stat = messages.get(actual_msg) if messages else None
            else:
                actual_chat, actual_msg = chat_id, message_id
                stat = None

        if stat is None:
            _create_minimal_stat_locked(
                actual_chat,
                actual_msg,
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
            stat = _download_result[actual_chat][actual_msg]

        _cancelled_tasks.pop(_cancel_key(actual_chat, actual_msg), None)
        _paused_tasks.pop(_cancel_key(actual_chat, actual_msg), None)
        _paused_order.pop((actual_chat, actual_msg), None)
        stat.pop("paused_by", None)
        if status == TASK_STATUS_COMPLETED:
            stat.pop("error", None)
            stat.pop("skip_reason", None)
        if error:
            stat["error"] = str(error)
        if skip_reason:
            stat["skip_reason"] = str(skip_reason)
        if status == TASK_STATUS_COMPLETED:
            _mark_task_completed_locked(actual_chat, actual_msg)
            return

        now = time.time()
        stat["status"] = status
        stat["download_speed"] = 0
        stat["end_time"] = now
        stat["updated_at"] = now
        _sync_key_index_locked(actual_chat, actual_msg, status)
        _track_finished_locked(actual_chat, actual_msg)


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
    *,
    is_baseline: bool = False,
):
    """Update per-task and global throughput using a unified monotonic window."""
    cur_time = time.time()
    cur_mono = time.monotonic()

    if node.is_stop_transmission:
        client.stop_transmission()

    chat_id = node.chat_id

    if is_task_cancelled(chat_id, message_id):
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
        global _last_global_delta_mono

        direct_messages = _download_result.get(chat_id)
        if direct_messages is None or message_id not in direct_messages:
            matches = _find_stat_keys_locked(chat_id, message_id)
            if matches:
                chat_id, message_id = matches[0]
        if not _download_result.get(chat_id):
            _download_result[chat_id] = {}

        existing = _download_result[chat_id].get(message_id)
        if existing:
            # Ignore stale/late progress callbacks once a task reaches a terminal state.
            if existing.get("status") in TERMINAL_STATUSES:
                return
            if existing.get("status") == TASK_STATUS_PAUSED:
                _paused_order.pop((chat_id, message_id), None)
                existing["status"] = TASK_STATUS_DOWNLOADING
                existing.pop("paused_by", None)
                existing.pop("error", None)
                existing.pop("skip_reason", None)
                existing["_window_start_mono"] = cur_mono
                existing["_last_delta_mono"] = cur_mono
                existing["_speed_samples"] = deque()
                _sync_key_index_locked(chat_id, message_id, TASK_STATUS_DOWNLOADING)

            last_download_byte = int(existing["down_byte"] or 0)
            samples = existing.get("_speed_samples")
            if not isinstance(samples, deque):
                samples = deque()
                existing["_speed_samples"] = samples
            if not existing.get("_window_start_mono"):
                existing["_window_start_mono"] = cur_mono

            if is_baseline:
                existing["down_byte"] = max(int(down_byte), last_download_byte)
                existing["_window_start_mono"] = cur_mono
                existing["_last_delta_mono"] = cur_mono
                existing["_last_chunk_gap"] = 0.0
                samples.clear()
                existing["download_speed"] = 0
            else:
                delta = max(int(down_byte) - last_download_byte, 0)
                if delta > 0:
                    prev_mono = float(existing.get("_last_delta_mono") or 0.0)
                    if prev_mono > 0:
                        raw_gap = max(cur_mono - prev_mono, 0.0)
                        gap = min(max(raw_gap, 1.0), SPEED_STALE_SECONDS)
                    else:
                        gap = SPEED_WINDOW_SECONDS
                    existing["_last_chunk_gap"] = gap
                    existing["_last_delta_mono"] = cur_mono
                    samples.append((cur_mono, delta, gap))
                    _last_global_delta_mono = cur_mono
                    _total_download_size += delta
                existing["down_byte"] = down_byte
                existing["download_speed"] = _prune_and_compute_speed(
                    samples,
                    cur_mono,
                    float(existing.get("_last_delta_mono") or 0.0),
                    float(existing.get("_window_start_mono") or cur_mono),
                    float(existing.get("_last_chunk_gap") or 0.0),
                )

            if total_size:
                existing["total_size"] = total_size
            if file_name and not existing.get("file_name"):
                existing["file_name"] = file_name
            if (file_path or file_name) and not existing.get("file_path"):
                existing["file_path"] = file_path or file_name
            if existing.get("task_id") is None and node.task_id is not None:
                existing["task_id"] = node.task_id
            existing["end_time"] = cur_time
            existing["updated_at"] = cur_time

            if 0 < total_size <= down_byte:
                _mark_task_completed_locked(chat_id, message_id)
        else:
            is_completed = 0 < total_size <= down_byte
            task_samples: Deque[Tuple[float, int, float]] = deque()
            initial_speed = 0
            last_delta_mono = cur_mono
            initial_gap = 0.0
            if not is_baseline and down_byte > 0:
                if 0 < start_time <= cur_time:
                    initial_gap = min(
                        max(cur_time - start_time, 1.0), SPEED_STALE_SECONDS
                    )
                else:
                    initial_gap = SPEED_WINDOW_SECONDS
                sample = (cur_mono, int(down_byte), initial_gap)
                task_samples.append(sample)
                _last_global_delta_mono = cur_mono
                _total_download_size += int(down_byte)
                if is_completed:
                    _finished_rate_samples.append(sample)
                else:
                    initial_speed = _prune_and_compute_speed(
                        task_samples, cur_mono, cur_mono, cur_mono, initial_gap
                    )
            _download_result[chat_id][message_id] = {
                "down_byte": max(int(down_byte), 0),
                "total_size": total_size,
                "file_name": file_name,
                "file_path": file_path or file_name,
                "start_time": start_time,
                "started_at": start_time,
                "end_time": cur_time,
                "updated_at": cur_time,
                "download_speed": initial_speed,
                "each_second_total_download": 0,
                "task_id": node.task_id,
                "status": (
                    TASK_STATUS_COMPLETED if is_completed else TASK_STATUS_DOWNLOADING
                ),
                "_speed_samples": task_samples,
                "_last_delta_mono": last_delta_mono,
                "_window_start_mono": cur_mono,
                "_last_chunk_gap": initial_gap,
            }
            if is_completed:
                _sync_key_index_locked(chat_id, message_id, TASK_STATUS_COMPLETED)
                _track_finished_locked(chat_id, message_id)
            else:
                _sync_key_index_locked(chat_id, message_id, TASK_STATUS_DOWNLOADING)

        _total_download_speed = _effective_global_speed_locked(cur_mono)
        if cur_mono - _last_download_time >= 1.0:
            _total_download_size = 0
            _last_download_time = cur_mono
            _record_speed_sample_locked(_total_download_speed, cur_time)
