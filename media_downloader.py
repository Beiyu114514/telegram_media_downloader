"""Downloads media from telegram."""

# pylint: disable=too-many-lines

import asyncio
import errno
import inspect
import logging
import os
import re
import shutil
import signal
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, List, Optional, Tuple, TypeVar, Union, cast

import pyrogram
from loguru import logger
from pyrogram.types import Audio, Document, Photo, Video, VideoNote, Voice
from rich.logging import RichHandler

from module import (
    account_pool,
)
from module import db as state_db
from module import (
    dedup,
    download_stat,
    fast_download,
    fast_transport,
    resumable_download,
    speed_limiter,
    subscriptions,
    sync_engine,
    task_hub,
    task_store,
)
from module.ad_filter import strip_ad_lines
from module.app import (
    Application,
    ChatDownloadConfig,
    DownloadStatus,
    TaskNode,
    TaskType,
)
from module.bot import start_download_bot, stop_download_bot
from module.download_stat import (
    TASK_STATUS_COMPLETED,
    TASK_STATUS_FAILED,
    TASK_STATUS_SKIPPED,
    DownloadState,
    mark_download_finished,
    update_download_status,
)
from module.flood_wait import (
    FLOOD_WAIT_WARN_THRESHOLD,
    MAX_FLOOD_WAIT_EVENTS,
    MAX_FLOOD_WAIT_TOTAL,
    get_cooldown_remaining,
    record_flood_wait,
    sleep_with_stop,
    wait_for_cooldown,
)
from module.get_chat_history_v2 import get_chat_history_v2
from module.language import _t
from module.media_filter import (
    MediaFilterPolicy,
    evaluate_message_media,
)
from module.pyrogram_extension import (
    HookClient,
    fetch_message,
    get_extension,
    record_download_status,
    report_bot_download_status,
    set_max_concurrent_transmissions,
    set_meta_data,
    update_cloud_upload_stat,
    upload_telegram_chat,
    upload_telegram_chat_message,
)
from module.scheduler import SubscriptionScheduler
from module.web import init_web
from utils.format import truncate_filename, validate_title
from utils.log import LogFilter
from utils.meta import print_meta
from utils.meta_data import MetaData
from utils.updates import check_for_updates

logging.basicConfig(
    level=logging.INFO,
    format="%(message)s",
    datefmt="[%X]",
    handlers=[RichHandler()],
)

CONFIG_NAME = "config.yaml"
DATA_FILE_NAME = "data.yaml"
APPLICATION_NAME = "media_downloader"
app = Application(CONFIG_NAME, DATA_FILE_NAME, APPLICATION_NAME)

queue: asyncio.Queue = asyncio.Queue()
_queue_lock = threading.RLock()
_task_generations: dict[Tuple[str, str], int] = {}
_queued_entries: dict[Tuple[str, str], Tuple[int, int]] = {}
_queued_counts: dict[Tuple[str, str], int] = {}
_active_worker_tasks: set[Tuple[str, str]] = set()
_active_worker_node_ids: dict[Tuple[str, str], int] = {}
_active_worker_loops: int = 0
_upload_queue: Optional[asyncio.Queue] = None
_active_upload_workers: int = 0
_pending_uploads: int = 0
_recovery_retry_task: Optional[asyncio.Task] = None
_recovery_retry_attempts: int = 0
RETRY_TIME_OUT = 3
RECOVERY_GET_MESSAGES_BATCH_SIZE = 200
RECOVERY_RETRY_BASE_DELAY = 15.0
RECOVERY_RETRY_MAX_DELAY = 300.0
RECOVERY_MAX_ATTEMPTS = 5
SCAN_QUEUE_HIGH_WATER = 512
SCAN_QUEUE_LOW_WATER = 256
_db_exec_lock = threading.Lock()
_db_write_executor: Optional[ThreadPoolExecutor] = None
_T = TypeVar("_T")


def _get_db_write_executor() -> ThreadPoolExecutor:
    """Return a single-worker FIFO executor for off-loop SQLite task/dedup I/O."""
    global _db_write_executor  # pylint: disable=global-statement
    with _db_exec_lock:
        if _db_write_executor is None:
            _db_write_executor = ThreadPoolExecutor(
                max_workers=1, thread_name_prefix="TaskStoreDB"
            )
        return _db_write_executor


def _shutdown_db_write_executor(*, wait: bool = True) -> None:
    """Shut down and reset the lazy DB write executor cleanly."""
    global _db_write_executor  # pylint: disable=global-statement
    with _db_exec_lock:
        executor = _db_write_executor
        _db_write_executor = None
    if executor is not None:
        try:
            executor.shutdown(wait=wait)
        except Exception:  # pylint: disable=broad-except
            pass


async def _run_db_io(func: Callable[[], _T]) -> _T:
    """Execute one synchronous SQLite call off the asyncio event loop in FIFO order."""
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(_get_db_write_executor(), func)


async def _wait_for_scan_queue_capacity(node: TaskNode) -> None:
    """Apply worker-aware soft backpressure so chat scans cannot exhaust RAM/file_refs."""
    if _active_worker_loops <= 0 or queue.qsize() < SCAN_QUEUE_HIGH_WATER:
        return
    task_store.flush_batch()
    while (
        app.is_running
        and not getattr(node, "is_stop_transmission", False)
        and _active_worker_loops > 0
        and queue.qsize() > SCAN_QUEUE_LOW_WATER
    ):
        await asyncio.sleep(0.1)


def _queue_key(chat_id: Any, message_id: Any) -> Tuple[str, str]:
    """Normalize a ``(chat_id, message_id)`` pair for queue tracking."""
    return (str(chat_id), str(message_id))


def is_task_active_in_worker(chat_id: Any, message_id: Any) -> bool:
    """Return True if a worker is currently executing ``(chat_id, message_id)``."""
    with _queue_lock:
        return _queue_key(chat_id, message_id) in _active_worker_tasks


def _is_task_tracked(chat_id: Any, message_id: Any) -> bool:
    """Return True if ``(chat_id, message_id)`` is queued or active in a worker."""
    key = _queue_key(chat_id, message_id)
    with _queue_lock:
        return key in _active_worker_tasks or key in _queued_entries


def get_active_worker_keys() -> set[Tuple[str, str]]:
    """Return a snapshot of ``(chat_id, message_id)`` pairs active in workers."""
    with _queue_lock:
        return set(_active_worker_tasks)


def invalidate_queued_task(chat_id: Any, message_id: Any) -> None:
    """Bump generation so any queued copy of ``(chat_id, message_id)`` is dropped."""
    key = _queue_key(chat_id, message_id)
    with _queue_lock:
        was_queued = _queued_entries.pop(key, None) is not None
        if was_queued or _queued_counts.get(key, 0) > 0 or key in _task_generations:
            _task_generations[key] = _task_generations.get(key, 0) + 1


def invalidate_queued_tasks(pairs: list[Tuple[Any, Any]]) -> None:
    """Bump generations for multiple queued pairs under a single lock acquisition."""
    if not pairs:
        return
    with _queue_lock:
        for chat_id, message_id in pairs:
            key = _queue_key(chat_id, message_id)
            was_queued = _queued_entries.pop(key, None) is not None
            if was_queued or _queued_counts.get(key, 0) > 0 or key in _task_generations:
                _task_generations[key] = _task_generations.get(key, 0) + 1


_MAX_NODE_NOTE_ENTRIES = 2048


def _prune_bounded_note_dict(store: dict) -> None:
    """Bound per-node error/skip-reason maps against orphaned writes."""
    while len(store) > _MAX_NODE_NOTE_ENTRIES:
        try:
            store.pop(next(iter(store)), None)
        except StopIteration:
            break


def _clear_node_transient_notes(
    node: Any, message_id: Any, *, clear_last: bool = True
) -> None:
    """Remove per-message error/skip entries without inserting empty keys."""
    if node is None:
        return
    if message_id is not None:
        errors = getattr(node, "download_errors", None)
        if isinstance(errors, dict):
            errors.pop(message_id, None)
        reasons = getattr(node, "skip_reasons", None)
        if isinstance(reasons, dict):
            reasons.pop(message_id, None)
    if clear_last:
        node.last_download_error = ""
        node.last_skip_reason = ""


def _set_node_error(node: Any, message_id: Any, error: str) -> None:
    """Record a download error per message without clobbering sibling album tasks."""
    if node is None:
        return
    errors = getattr(node, "download_errors", None)
    if isinstance(errors, dict) and message_id is not None:
        if error:
            errors[message_id] = error
            _prune_bounded_note_dict(errors)
        else:
            errors.pop(message_id, None)
    node.last_download_error = error


def _set_node_skip_reason(node: Any, message_id: Any, reason: str) -> None:
    """Record a skip reason per message without clobbering sibling album tasks."""
    if node is None:
        return
    reasons = getattr(node, "skip_reasons", None)
    if isinstance(reasons, dict) and message_id is not None:
        if reason:
            reasons[message_id] = reason
            _prune_bounded_note_dict(reasons)
        else:
            reasons.pop(message_id, None)
    node.last_skip_reason = reason


def _pop_node_error(node: Any, message_id: Any) -> str:
    """Retrieve and clear the error message recorded for ``message_id``."""
    errors = getattr(node, "download_errors", None)
    if isinstance(errors, dict) and message_id in errors:
        return str(errors.pop(message_id) or "")
    return str(getattr(node, "last_download_error", "") or "")


def _pop_node_skip_reason(node: Any, message_id: Any) -> str:
    """Retrieve and clear the skip reason recorded for ``message_id``."""
    reasons = getattr(node, "skip_reasons", None)
    if isinstance(reasons, dict) and message_id in reasons:
        return str(reasons.pop(message_id) or "")
    return str(getattr(node, "last_skip_reason", "") or "")


NORMAL_RETRY_DELAYS = (10, 60, 300)
TIMEOUT_RETRY_DELAYS = (60, 120, 300)

_FLOOD_ERROR_TYPES = (
    pyrogram.errors.FloodWait,
    pyrogram.errors.FloodPremiumWait,
)

logging.getLogger("pyrogram.session.session").addFilter(LogFilter())
logging.getLogger("pyrogram.client").addFilter(LogFilter())

logging.getLogger("pyrogram").setLevel(logging.WARNING)


def _cleanup_temp_files(temp_file_name: Optional[str]):
    """Remove leftover temporary download files for one task."""
    if not temp_file_name:
        return
    for path in (temp_file_name, f"{temp_file_name}.temp"):
        try:
            if path and os.path.exists(path):
                os.remove(path)
        except OSError as exc:
            logger.debug(f"Failed to remove temp file {path}: {exc}")


def cleanup_stale_temp_files() -> int:
    """Remove stale temporary files left behind by an interrupted run."""
    temp_dir = getattr(app, "temp_save_path", None)
    if not temp_dir or not os.path.isdir(temp_dir):
        return 0
    temp_abs = os.path.abspath(temp_dir)
    save_abs = os.path.abspath(app.save_path)
    try:
        if temp_abs == save_abs or os.path.commonpath([temp_abs, save_abs]) == temp_abs:
            return 0
    except ValueError:
        pass

    try:
        protected_resume = task_store.get_protected_resume_paths()
    except Exception:
        protected_resume = set()

    removed = 0
    for root, dirs, files in os.walk(temp_dir, topdown=False):
        for name in files:
            path = os.path.join(root, name)
            try:
                abs_path = os.path.abspath(path)
                if abs_path in protected_resume or (
                    abs_path.endswith(".bitmap") and abs_path[:-7] in protected_resume
                ):
                    continue
                is_stale_name = name.endswith((".temp", ".part", ".tmp", ".bitmap"))
                is_empty = os.path.getsize(path) == 0
                if is_stale_name or is_empty:
                    os.remove(path)
                    removed += 1
            except OSError:
                pass
        for name in dirs:
            dir_path = os.path.join(root, name)
            try:
                if not os.listdir(dir_path):
                    os.rmdir(dir_path)
            except OSError:
                pass
    if removed:
        logger.info(f"Removed {removed} stale temporary file(s) from {temp_dir}")
    return removed


def _check_download_finish(media_size: int, download_path: str, ui_file_name: str):
    """Check download task if finish

    Parameters
    ----------
    media_size: int
        The size of the downloaded resource
    download_path: str
        Resource download hold path
    ui_file_name: str
        Really show file name

    """
    download_size = os.path.getsize(download_path)
    if media_size == download_size or media_size <= 0 < download_size:
        logger.success(f"{_t('Successfully downloaded')} - {ui_file_name}")
    else:
        logger.warning(
            f"{_t('Media downloaded with wrong size')}: "
            f"{download_size}, {_t('actual')}: "
            f"{media_size}, {_t('file name')}: {ui_file_name}"
        )
        for path in (download_path, f"{download_path}.temp"):
            if os.path.exists(path):
                try:
                    os.remove(path)
                except OSError:
                    pass
        err = pyrogram.errors.exceptions.bad_request_400.BadRequest()
        # pylint: disable=protected-access
        err._is_size_mismatch = True  # type: ignore[attr-defined]
        raise err


def _move_to_download_path(temp_download_path: str, download_path: str):
    """Move file to download path, using an atomic rename when possible.

    When the temporary directory lives on a different filesystem (for example a
    separate Docker volume), fall back to copying into a sibling ``.part`` file
    and renaming it into place, instead of a non-atomic cross-device move.

    Parameters
    ----------
    temp_download_path: str
        Temporary download path

    download_path: str
        Download path

    """

    directory, _ = os.path.split(download_path)
    if directory:
        os.makedirs(directory, exist_ok=True)
    try:
        os.replace(temp_download_path, download_path)
        return
    except OSError as exc:
        if exc.errno not in (None, errno.EXDEV):
            raise
        logger.debug(f"Atomic move failed ({exc}), falling back to copy+replace")

    part_path = f"{download_path}.part"
    try:
        shutil.copy2(temp_download_path, part_path)
        os.replace(part_path, download_path)
    finally:
        if os.path.exists(part_path):
            try:
                os.remove(part_path)
            except OSError:
                pass
    try:
        if os.path.exists(temp_download_path):
            os.remove(temp_download_path)
    except OSError:
        pass


def _backoff_seconds(attempt: int, timeout_error: bool = False) -> float:
    """Return the retry delay for an attempt using tiered backoff."""
    if RETRY_TIME_OUT == 0:
        return 0.0
    delays = TIMEOUT_RETRY_DELAYS if timeout_error else NORMAL_RETRY_DELAYS
    index = min(max(attempt, 0), len(delays) - 1)
    return float(delays[index])


_RETRYABLE_ERRNOS = {
    errno.ECONNABORTED,
    errno.ECONNREFUSED,
    errno.ECONNRESET,
    errno.EHOSTUNREACH,
    errno.ENETDOWN,
    errno.ENETRESET,
    errno.ENETUNREACH,
    errno.EPIPE,
    errno.ETIMEDOUT,
}


def _is_retryable_network_error(exc: Exception) -> bool:
    """Whether an exception is a transient timeout/connection failure."""
    if isinstance(exc, (ConnectionError, TimeoutError, asyncio.TimeoutError)):
        return True
    if isinstance(exc, OSError):
        if exc.errno in _RETRYABLE_ERRNOS:
            return True
        if exc.errno is not None:
            # Local filesystem errors (PermissionError, NoSpaceLeftError, ...)
            # must not be treated as retryable network failures.
            return False
        # Some libraries (e.g. requests) subclass OSError without an errno;
        # fall through to the keyword check for those.
    name = type(exc).__name__.lower()
    text = str(exc).lower()
    keywords = (
        "connection",
        "timeout",
        "timed out",
        "network",
        "socket",
        "disconnected",
    )
    return any(word in name or word in text for word in keywords)


def _record_flood_wait_budget(wait_val: int, flood_state: dict) -> bool:
    """Record a FloodWait against the per-file budget; True when exceeded."""
    record_flood_wait(wait_val)
    flood_state["total"] = flood_state.get("total", 0.0) + wait_val
    flood_state["events"] = flood_state.get("events", 0) + 1
    return bool(
        flood_state["total"] > MAX_FLOOD_WAIT_TOTAL
        or flood_state["events"] > MAX_FLOOD_WAIT_EVENTS
    )


async def _safe_fetch_message(client, message, node=None, flood_state=None):
    """Refresh a message reference while absorbing transient errors.

    Honors any active global FloodWait cooldown before each request, retries
    the fetch after a FloodWait, and stops when ``node`` is stopped or the
    per-file FloodWait budget is exhausted (returning ``None``).
    """
    if flood_state is None:
        flood_state = {}
    message_id = getattr(message, "id", "?")
    while True:
        if not await wait_for_cooldown(node, sleep_func=sleep_with_stop):
            if node is not None:
                _set_node_error(node, message_id, "stopped")
            return None
        try:
            return await fetch_message(client, message)
        except _FLOOD_ERROR_TYPES as wait_err:
            wait_val = max(int(getattr(wait_err, "value", 60) or 60), 1)
            aid = account_pool.global_account_pool.account_id_for_client(client)
            if aid:
                account_pool.global_account_pool.mark_flood_wait(aid, wait_val)
            exceeded = _record_flood_wait_budget(wait_val, flood_state)
            if wait_val > FLOOD_WAIT_WARN_THRESHOLD:
                logger.warning("Message[{}]: FlowWait {}", message_id, wait_val)
            else:
                logger.info("Message[{}]: FlowWait {}", message_id, wait_val)
            if exceeded:
                total = int(flood_state.get("total", wait_val))
                logger.error(
                    f"Message[{message_id}]: FloodWait total "
                    f"{total}s exceeds limit, giving up."
                )
                if node is not None:
                    _set_node_error(
                        node, message_id, f"FloodWait cap exceeded: {total}s"
                    )
                return None
            # Loop back: wait_for_cooldown sleeps out the recorded cooldown
            # (and honors stop requests) before retrying the fetch.
        except Exception as exc:
            logger.warning(f"Message[{message_id}]: refetch failed: {exc}")
            return message


def _check_timeout(retry: int, _: int):
    """Check if message download timeout, then add message id into failed_ids

    Parameters
    ----------
    retry: int
        Retry download message times

    message_id: int
        Try to download message 's id

    """
    if retry == 2:
        return True
    return False


def _can_download(_type: str, file_formats: dict, file_format: Optional[str]) -> bool:
    """
    Check if the given file format can be downloaded.

    Parameters
    ----------
    _type: str
        Type of media object.
    file_formats: dict
        Dictionary containing the list of file_formats
        to be downloaded for `audio`, `document` & `video`
        media types
    file_format: str
        Format of the current file to be downloaded.

    Returns
    -------
    bool
        True if the file format can be downloaded else False.
    """
    if _type in ["audio", "document", "video"]:
        allowed_formats: list = file_formats.get(_type) or []
        if file_format not in allowed_formats and (
            not allowed_formats or allowed_formats[0] != "all"
        ):
            return False
    return True


def _is_exist(file_path: str) -> bool:
    """
    Check if a file exists and it is not a directory.

    Parameters
    ----------
    file_path: str
        Absolute path of the file to be checked.

    Returns
    -------
    bool
        True if the file exists else False.
    """
    return not os.path.isdir(file_path) and os.path.exists(file_path)


# pylint: disable = R0912


async def _get_media_meta(
    chat_id: Union[int, str],
    message: pyrogram.types.Message,
    media_obj: Union[Audio, Document, Photo, Video, VideoNote, Voice],
    _type: str,
    topic_title: Optional[str] = None,
) -> Tuple[str, str, Optional[str]]:
    """Extract file name and file id from media object.

    Parameters
    ----------
    media_obj: Union[Audio, Document, Photo, Video, VideoNote, Voice]
        Media object to be extracted.
    _type: str
        Type of media object.

    Returns
    -------
    Tuple[str, str, Optional[str]]
        file_name, file_format
    """
    if _type in ["audio", "document", "video"]:
        mime_type = getattr(media_obj, "mime_type", None) or ""
        file_format: Optional[str] = mime_type.split("/")[-1] if mime_type else None
    else:
        file_format = None

    file_name = None
    temp_file_name = None
    dirname = validate_title(f"{chat_id}")
    if message.chat and message.chat.title:
        dirname = validate_title(f"{message.chat.title}")

    if message.date:
        datetime_dir_name = message.date.strftime(app.date_format)
    else:
        datetime_dir_name = "0"

    if _type in ["voice", "video_note"]:
        mime_type = getattr(media_obj, "mime_type", None) or ""
        file_format = mime_type.split("/")[-1] if mime_type else "bin"
        file_save_path = app.get_file_save_path(
            _type, dirname, datetime_dir_name, topic_title
        )
        media_date = getattr(media_obj, "date", None) or message.date
        date_tag = media_date.isoformat() if media_date else "0"
        file_name = f"{message.id} - {_type}_{date_tag}.{file_format}"
        file_name = validate_title(file_name)
        temp_file_name = os.path.join(app.temp_save_path, dirname, file_name)

        file_name = os.path.join(file_save_path, file_name)
    else:
        file_name = getattr(media_obj, "file_name", None)
        caption = getattr(message, "caption", None)

        file_name_suffix = ".unknown"
        if not file_name:
            file_name_suffix = get_extension(
                media_obj.file_id, getattr(media_obj, "mime_type", "") or ""
            )
        else:
            _, file_name_without_suffix = os.path.split(os.path.normpath(file_name))
            file_name, file_name_suffix = os.path.splitext(file_name_without_suffix)
            if not file_name_suffix:
                file_name_suffix = get_extension(
                    media_obj.file_id, getattr(media_obj, "mime_type", "") or ""
                )

        if file_name_suffix:
            file_name_suffix = validate_title(file_name_suffix)

        if caption:
            app.set_caption_name(chat_id, message.media_group_id, caption)
            app.set_caption_entities(
                chat_id, message.media_group_id, message.caption_entities
            )
            caption = validate_title(caption)
        else:
            raw_cached = app.get_caption_name(chat_id, message.media_group_id)
            caption = validate_title(raw_cached) if raw_cached else raw_cached

        if not file_name and message.photo:
            file_name = f"{message.photo.file_unique_id}"

        gen_file_name = (
            app.get_file_name(message.id, file_name, caption) + file_name_suffix
        )

        file_save_path = app.get_file_save_path(
            _type, dirname, datetime_dir_name, topic_title
        )

        temp_file_name = os.path.join(app.temp_save_path, dirname, gen_file_name)

        file_name = os.path.join(file_save_path, gen_file_name)
    return truncate_filename(file_name), truncate_filename(temp_file_name), file_format


async def add_download_task(
    message: pyrogram.types.Message,
    node: TaskNode,
):
    """Add Download task"""
    if message.empty:
        return False
    raw_caption = message.caption
    is_dm_forward = getattr(node, "task_source", None) == "dm_forward"
    if not is_dm_forward and getattr(node, "ad_policy_override", None) is None:
        if raw_caption and app.is_match_advertisement(raw_caption):
            node.download_status[message.id] = DownloadStatus.SkipDownload
            _set_node_skip_reason(node, message.id, "advertisement")
            mark_download_finished(
                node.chat_id,
                message.id,
                TASK_STATUS_SKIPPED,
                task_id=node.task_id,
                skip_reason="advertisement",
            )
            task_store.mark_finished(
                node.chat_id,
                message.id,
                task_store.TASK_STATUS_SKIPPED,
                node=node,
                skip_reason="advertisement",
            )
            return False
    qkey = _queue_key(node.chat_id, message.id)
    with _queue_lock:
        if qkey in _active_worker_tasks:
            return False
        prev_entry = _queued_entries.get(qkey)
        gen = _task_generations.get(qkey, 0) + 1
        _task_generations[qkey] = gen
        _queued_entries[qkey] = (gen, id(node))
        _queued_counts[qkey] = _queued_counts.get(qkey, 0) + 1
        same_node_replaced = prev_entry is not None and prev_entry[1] == id(node)
    node.download_status[message.id] = DownloadStatus.Downloading
    try:
        task_store.mark_pending(node.chat_id, message.id, node=node)
        await queue.put((message, node, gen))
    except BaseException:
        with _queue_lock:
            rem = _queued_counts.get(qkey, 0) - 1
            if rem > 0:
                _queued_counts[qkey] = rem
            else:
                _queued_counts.pop(qkey, None)
            cur_entry = _queued_entries.get(qkey)
            if cur_entry is not None and cur_entry[0] == gen:
                if prev_entry is not None:
                    _queued_entries[qkey] = prev_entry
                else:
                    _queued_entries.pop(qkey, None)
            if _queued_counts.get(qkey, 0) <= 0 and qkey not in _queued_entries:
                _task_generations.pop(qkey, None)
        raise
    if not same_node_replaced:
        node.total_task += 1
    return True


async def save_msg_to_file(
    app,
    chat_id: Union[int, str],
    message: pyrogram.types.Message,
    topic_title: Optional[str] = None,
):
    """Write message text into file"""
    dirname = validate_title(
        message.chat.title if message.chat and message.chat.title else str(chat_id)
    )
    datetime_dir_name = message.date.strftime(app.date_format) if message.date else "0"

    file_save_path = app.get_file_save_path(
        "msg", dirname, datetime_dir_name, topic_title
    )
    file_name = os.path.join(
        file_save_path,
        f"{app.get_file_name(message.id, None, None)}.txt",
    )

    os.makedirs(os.path.dirname(file_name), exist_ok=True)

    if _is_exist(file_name):
        return DownloadStatus.SkipDownload, None

    with open(file_name, "w", encoding="utf-8") as f:
        f.write(message.text or "")

    return DownloadStatus.SuccessDownload, file_name


def _extract_message_media_meta(
    message: Any, media_types: list[str]
) -> Tuple[Optional[str], Optional[int]]:
    """Best-effort extract ``(file_name, total_bytes)`` before download starts."""
    for media_type in media_types:
        media_obj = getattr(message, media_type, None)
        if media_obj is None:
            continue
        raw_size = getattr(media_obj, "file_size", None)
        total_bytes = (
            raw_size
            if isinstance(raw_size, int)
            and not isinstance(raw_size, bool)
            and raw_size > 0
            else None
        )
        raw_name = getattr(media_obj, "file_name", None)
        file_name = raw_name if isinstance(raw_name, str) and raw_name else None
        return file_name, total_bytes
    return None, None


async def _run_post_download_upload(  # pylint: disable=too-many-arguments
    client: pyrogram.Client,
    node: TaskNode,
    message: pyrogram.types.Message,
    download_status: DownloadStatus,
    file_name: Optional[str],
    file_size: int,
) -> None:
    """Run Telegram forwarding, cloud drive upload, and bot status reporting."""
    fwd_status = await upload_telegram_chat(
        client,
        node.upload_user if node.upload_user else client,
        app,
        node,
        message,
        download_status,
        file_name,
    )
    fwd_cb = getattr(node, "forward_completion_callback", None)
    if (
        callable(fwd_cb)
        and node.upload_telegram_chat_id
        and download_status is DownloadStatus.SuccessDownload
    ):
        try:
            fwd_cb(node, message, fwd_status)
        except Exception as exc:
            logger.debug(f"forward_completion_callback failed: {exc}")

    # rclone / cloud drive upload
    if (
        not node.upload_telegram_chat_id
        and download_status is DownloadStatus.SuccessDownload
        and file_name
    ):
        ui_file_name = file_name
        if app.hide_file_name:
            ui_file_name = f"****{os.path.splitext(file_name)[-1]}"
        try:
            if await app.upload_file(
                file_name, update_cloud_upload_stat, (node, message.id, ui_file_name)
            ):
                node.upload_success_count += 1
        finally:
            cloud_stats = getattr(node, "cloud_drive_upload_stat_dict", None)
            if isinstance(cloud_stats, dict):
                cloud_stats.pop(message.id, None)

    await report_bot_download_status(
        node.bot,
        node,
        download_status,
        file_size,
    )


async def _upload_worker() -> None:
    """Drain decoupled post-download upload jobs without blocking download workers."""
    global _active_upload_workers, _pending_uploads  # pylint: disable=global-statement
    _active_upload_workers += 1
    try:
        while app.is_running:
            uq = _upload_queue
            if uq is None:
                return
            job = await uq.get()
            try:
                await _run_post_download_upload(*job)
            except Exception as exc:  # pylint: disable=broad-except
                logger.exception(f"Background post-download upload error: {exc}")
            finally:
                _pending_uploads = max(0, _pending_uploads - 1)
    finally:
        _active_upload_workers = max(0, _active_upload_workers - 1)


async def download_task(  # pylint: disable=too-many-statements,too-many-locals
    client: pyrogram.Client, message: pyrogram.types.Message, node: TaskNode
):
    """Download and Forward media"""

    pref_name, pref_size = _extract_message_media_meta(message, app.media_types)
    downloading_rec = await _run_db_io(
        lambda: task_store.mark_downloading(
            node.chat_id,
            message.id,
            node=node,
            file_name=None if app.hide_file_name else pref_name,
            total_bytes=pref_size,
        )
    )
    prefetched_map: Optional[dict[Any, dict]] = None
    if isinstance(downloading_rec, dict):
        raw_prefetched = getattr(node, "_prefetched_task_records", None)
        if not isinstance(raw_prefetched, dict):
            raw_prefetched = {}
            setattr(node, "_prefetched_task_records", raw_prefetched)
        raw_prefetched[message.id] = downloading_rec
        prefetched_map = raw_prefetched

    lease: Optional[account_pool.AccountLease] = None
    active_client = client
    if node.client is None and account_pool.global_account_pool.has_client(client):
        lease = account_pool.global_account_pool.acquire(
            node.chat_id, fallback_client=client
        )
        if lease is not None:
            active_client = lease.client

    try:
        download_status, file_name = await download_media(
            active_client, message, app.media_types, app.file_formats, node
        )
        if lease is not None and lease.account_id:
            if download_status is DownloadStatus.SuccessDownload:
                account_pool.global_account_pool.record_source_access(
                    lease.account_id, node.chat_id, account_pool.ACCESS_ALLOWED
                )
                account_pool.global_account_pool.mark_healthy(lease.account_id)
    finally:
        if prefetched_map is not None:
            prefetched_map.pop(message.id, None)
        origin_sources = getattr(node, "_origin_download_sources", None)
        if isinstance(origin_sources, dict):
            origin_sources.pop(message.id, None)
        if lease is not None:
            lease.release()

    if getattr(node, "_config_deleted", False):
        _clear_node_transient_notes(node, message.id, clear_last=False)
        rec = task_store.get_task(node.chat_id, message.id)
        if rec and rec.get("resume_path"):
            resumable_download.remove_resume_part(str(rec["resume_path"]))
        if rec and rec.get("source") == "config":
            task_store.remove_task(node.chat_id, message.id)
        download_stat.reset_task_stat(node.chat_id, message.id)
        return

    if app.enable_download_txt and message.text and not message.media:
        download_status, file_name = await save_msg_to_file(
            app, node.chat_id, message, getattr(node, "topic_title", None)
        )

    node.download_status[message.id] = download_status
    if download_status is DownloadStatus.Paused:
        _clear_node_transient_notes(node, message.id, clear_last=False)
        album_cb = getattr(node, "album_card_callback", None)
        if callable(album_cb):
            try:
                await album_cb()
            except Exception as exc:
                logger.debug(f"album_card_callback failed on pause: {exc}")
        job_cb = getattr(node, "job_completion_callback", None)
        if callable(job_cb):
            try:
                job_cb(
                    node,
                    message,
                    download_status,
                    file_name="",
                    file_size=0,
                    skip_reason="paused",
                    error="",
                )
            except Exception as exc:
                logger.debug(f"job_completion_callback failed on pause: {exc}")
        return

    file_size = os.path.getsize(file_name) if file_name else 0
    stat_file_name = file_name or ""
    stat_file_path = file_name or ""
    if stat_file_name and app.hide_file_name:
        stat_file_name = f"****{os.path.splitext(stat_file_name)[-1]}"
        stat_file_path = stat_file_name

    stored_file_name = (
        stat_file_name
        if app.hide_file_name and file_name
        else (os.path.basename(file_name) if file_name else "")
    )
    error_message = ""
    skip_reason = ""
    if download_status is DownloadStatus.SuccessDownload:
        mark_download_finished(
            node.chat_id,
            message.id,
            TASK_STATUS_COMPLETED,
            file_name=stat_file_name,
            file_path=stat_file_path,
            total_size=file_size,
            task_id=node.task_id,
        )
        await _run_db_io(
            lambda: task_store.mark_finished(
                node.chat_id,
                message.id,
                task_store.TASK_STATUS_COMPLETED,
                node=node,
                file_name=stored_file_name,
                file_path=file_name or "",
                total_bytes=file_size,
                downloaded_bytes=file_size,
            )
        )
        node_dedup_scope = getattr(node, "dedup_scope", None)
        should_record_dedup = getattr(node, "task_source", None) == "dm_forward" or (
            bool(node_dedup_scope)
            and not callable(getattr(node, "job_completion_callback", None))
        )
        if should_record_dedup:
            uid = dedup.extract_file_unique_id(message)
            if uid:
                target_scope = str(node_dedup_scope or dedup.LOCAL_SCOPE)
                try:
                    await _run_db_io(
                        lambda: dedup.record_media(
                            target_scope,
                            uid,
                            chat_id=node.chat_id,
                            message_id=message.id,
                            file_name=stored_file_name,
                            file_path=file_name or "",
                            size_bytes=file_size,
                            media_type=(
                                str(message.media.value)
                                if getattr(message, "media", None)
                                else ""
                            ),
                        )
                    )
                except Exception as exc:
                    logger.debug(f"dedup.record_media failed for task: {exc}")
    elif download_status is DownloadStatus.FailedDownload:
        error_message = _pop_node_error(node, message.id) or "download failed"
        mark_download_finished(
            node.chat_id,
            message.id,
            TASK_STATUS_FAILED,
            file_name=stat_file_name,
            file_path=file_name or "",
            total_size=file_size,
            task_id=node.task_id,
            error=error_message,
        )
        await _run_db_io(
            lambda: task_store.mark_finished(
                node.chat_id,
                message.id,
                task_store.TASK_STATUS_FAILED,
                node=node,
                file_name=stored_file_name,
                file_path=file_name or "",
                total_bytes=file_size,
                error=error_message,
            )
        )
    elif download_status is DownloadStatus.SkipDownload:
        skip_reason = _pop_node_skip_reason(node, message.id) or "skipped"
        mark_download_finished(
            node.chat_id,
            message.id,
            TASK_STATUS_SKIPPED,
            file_name=stat_file_name,
            file_path=file_name or "",
            total_size=file_size,
            task_id=node.task_id,
            skip_reason=skip_reason,
        )
        await _run_db_io(
            lambda: task_store.mark_finished(
                node.chat_id,
                message.id,
                task_store.TASK_STATUS_SKIPPED,
                node=node,
                skip_reason=skip_reason,
            )
        )

    _clear_node_transient_notes(node, message.id, clear_last=False)
    prune_status = getattr(node, "prune_terminal_download_status", None)
    if callable(prune_status):
        prune_status()

    album_cb = getattr(node, "album_card_callback", None)
    if callable(album_cb):
        try:
            await album_cb(force=True)
        except Exception as exc:
            logger.debug(f"album_card_callback failed: {exc}")

    job_cb = getattr(node, "job_completion_callback", None)
    if callable(job_cb):
        try:
            job_cb(
                node,
                message,
                download_status,
                file_name=file_name or "",
                file_size=file_size,
                skip_reason=skip_reason,
                error=error_message,
            )
        except Exception as exc:
            logger.debug(f"job_completion_callback failed: {exc}")

    has_upload_work = bool(node.upload_telegram_chat_id) or (
        bool(getattr(app.cloud_drive_config, "enable_upload_file", False))
        and download_status is DownloadStatus.SuccessDownload
    )
    if has_upload_work and _active_upload_workers > 0 and _upload_queue is not None:
        global _pending_uploads  # pylint: disable=global-statement
        _pending_uploads += 1
        try:
            await _upload_queue.put(
                (client, node, message, download_status, file_name, file_size)
            )
        except BaseException:
            _pending_uploads = max(0, _pending_uploads - 1)
            raise
        if not node.bot:
            app.set_download_id(node, message.id, download_status)
        return

    await _run_post_download_upload(
        client, node, message, download_status, file_name, file_size
    )
    if not node.bot:
        app.set_download_id(node, message.id, download_status)


# pylint: disable = R0915,R0914


@record_download_status
async def download_media(  # pylint: disable=too-many-return-statements,too-many-nested-blocks
    client: pyrogram.client.Client,
    message: pyrogram.types.Message,
    media_types: List[str],
    file_formats: dict,
    node: TaskNode,
):
    """
    Download media from Telegram.

    Each of the files to download are retried 3 times with tiered backoff.
    FloodWait is handled by an interruptible cooldown without consuming a
    download attempt, and the total wait per file is capped.

    Parameters
    ----------
    client: pyrogram.client.Client
        Client to interact with Telegram APIs.
    message: pyrogram.types.Message
        Message object retrieved from telegram.
    media_types: list
        List of strings of media types to be downloaded.
        Ex : `["audio", "photo"]`
        Supported formats:
            * audio
            * document
            * photo
            * video
            * voice
    file_formats: dict
        Dictionary containing the list of file_formats
        to be downloaded for `audio`, `document` & `video`
        media types.

    Returns
    -------
    tuple
        (DownloadStatus, file_name)
    """

    # pylint: disable = R0912, R0914, R0915

    file_name: str = ""
    ui_file_name: str = ""
    task_start_time: float = time.time()
    media_size = 0
    _media = None
    temp_file_name: Optional[str] = None
    backup_path: Optional[str] = None
    orig_msg_id = message.id
    _clear_node_transient_notes(node, orig_msg_id)

    if getattr(node, "is_stop_transmission", False):
        _set_node_error(node, orig_msg_id, "stopped")
        return DownloadStatus.FailedDownload, None

    override_raw = getattr(node, "media_filter_override", None)
    override_policy = (
        MediaFilterPolicy.from_dict(override_raw)
        if isinstance(override_raw, dict)
        else MediaFilterPolicy()
    )
    has_media_override = not override_policy.is_empty()
    scan_media_types = (
        list(
            dict.fromkeys(
                [
                    *media_types,
                    "audio",
                    "document",
                    "photo",
                    "video",
                    "voice",
                    "video_note",
                    "animation",
                    "sticker",
                ]
            )
        )
        if has_media_override
        else list(media_types)
    )

    flood_state: dict = {}
    has_inline_media = any(
        getattr(message, _t_name, None) is not None for _t_name in scan_media_types
    )
    if not has_inline_media and getattr(message, "media", None):
        message = await _safe_fetch_message(client, message, node, flood_state)
        if message is None:
            return DownloadStatus.FailedDownload, None
    try:
        for _type in scan_media_types:
            _media = getattr(message, _type, None)
            if _media is None:
                continue
            file_name, temp_file_name, file_format = await _get_media_meta(
                node.chat_id,
                message,
                _media,
                _type,
                getattr(node, "topic_title", None),
            )
            media_size = getattr(_media, "file_size", 0) or 0

            ui_file_name = file_name
            if app.hide_file_name:
                ui_file_name = f"****{os.path.splitext(file_name)[-1]}"

            if has_media_override or _can_download(_type, file_formats, file_format):
                media_policy = (
                    override_policy
                    if has_media_override
                    else MediaFilterPolicy.from_dict(
                        getattr(app, "default_media_filter", None)
                    )
                )
                if not media_policy.is_empty():
                    media_decision = evaluate_message_media(message, media_policy)
                    if not media_decision.allowed:
                        _set_node_skip_reason(
                            node, message.id, media_decision.reason or "type_excluded"
                        )
                        return DownloadStatus.SkipDownload, None
                if _is_exist(file_name) and not getattr(node, "force_download", False):
                    file_size = os.path.getsize(file_name)
                    if 0 < media_size == file_size or media_size <= 0 < file_size:
                        logger.info(
                            f"id={message.id} {ui_file_name} "
                            f"{_t('already download,download skipped')}.\n"
                        )
                        _set_node_skip_reason(node, message.id, "file_exists")
                        return DownloadStatus.SkipDownload, None
                    if file_size > 0:
                        backup_path = f"{file_name}.bak"
                        os.replace(file_name, backup_path)
                        logger.info(
                            f"id={message.id} {ui_file_name} size mismatch "
                            f"({file_size} != {media_size}), backing up and "
                            "re-downloading"
                        )
            else:
                _set_node_skip_reason(node, message.id, "file_format")
                return DownloadStatus.SkipDownload, None

            break
    except Exception as e:
        logger.error(
            f"Message[{message.id}]: "
            f"{_t('could not be downloaded due to following exception')}:\n[{e}].",
            exc_info=True,
        )
        _set_node_error(node, message.id, str(e))
        return DownloadStatus.FailedDownload, None
    if _media is None:
        _set_node_skip_reason(node, message.id, "no_media")
        return DownloadStatus.SkipDownload, None

    if not temp_file_name:
        return DownloadStatus.FailedDownload, None

    message_id = message.id
    retry = 0
    prefetched_records = getattr(node, "_prefetched_task_records", None)
    stored_rec = (
        prefetched_records.pop(message_id, None)
        if isinstance(prefetched_records, dict)
        else None
    )
    if stored_rec is None:
        stored_rec = await _run_db_io(
            lambda: task_store.get_task(node.chat_id, message_id)
        )
    stored_unique_id = str(stored_rec.get("file_unique_id") or "") if stored_rec else ""
    current_unique_id = str(getattr(_media, "file_unique_id", None) or "")

    # Optional User-client origin routing for DM forwards (bypasses Bot speed/2GiB caps).
    transfer_client: Any = client
    transfer_message: Any = message
    transfer_media: Any = _media
    using_origin_route = False
    origin_sources = getattr(node, "_origin_download_sources", None)
    if isinstance(origin_sources, dict) and message_id in origin_sources:
        cand_client, cand_msg = origin_sources[message_id]
        cand_media = None
        for _t_name in media_types:
            found = getattr(cand_msg, _t_name, None)
            if found is not None:
                cand_media = found
                break
        if cand_client is not None and cand_media is not None:
            transfer_client = cand_client
            transfer_message = cand_msg
            transfer_media = cand_media
            using_origin_route = True

    def _can_use_resumable_for(cli: Any, med: Any) -> bool:
        cli_dict = getattr(cli, "__dict__", {})
        gf = getattr(cli, "get_file", None)
        mocked_dm = "download_media" in cli_dict and "get_file" not in cli_dict
        return bool(
            not mocked_dm
            and media_size > 0
            and getattr(med, "file_id", None)
            and (isinstance(cli, pyrogram.Client) or inspect.isasyncgenfunction(gf))
        )

    def _should_pause_now() -> bool:
        return (
            download_stat.is_task_paused(node.chat_id, message_id)
            or download_stat.get_download_state() is DownloadState.StopDownload
        )

    def _should_cancel_now() -> bool:
        return bool(
            download_stat.is_task_cancelled(node.chat_id, message_id)
            or getattr(node, "is_stop_transmission", False)
        )

    def _restore_backup_file() -> None:
        """Restore the previous file when a paused/cancelled retry overwrote it."""
        if not backup_path or not os.path.exists(backup_path):
            return
        try:
            if not os.path.exists(file_name):
                os.replace(backup_path, file_name)
            else:
                os.remove(backup_path)
        except OSError:
            pass

    async def _on_chunk_flushed(part_path: str, written: int) -> None:
        loop = asyncio.get_running_loop()
        ad_notice = getattr(node, "ad_notice", None)
        display_name = os.path.basename(ui_file_name.replace("\\", "/"))
        stored_path = ui_file_name if app.hide_file_name else file_name
        await loop.run_in_executor(
            None,
            lambda: task_store.update_resume_progress(
                node.chat_id,
                message_id,
                part_path,
                written,
                file_unique_id=current_unique_id,
                ad_notice=ad_notice,
                file_name=display_name,
                file_path=stored_path,
                total_bytes=media_size,
            ),
        )

    while retry < 3:
        if not await wait_for_cooldown(node, sleep_func=sleep_with_stop):
            _set_node_error(node, message_id, "stopped")
            break
        use_resumable = _can_use_resumable_for(transfer_client, transfer_media)
        try:
            if use_resumable:
                seen_initial_progress = False

                async def _resumable_progress(
                    down_byte: int,
                    total_size: int,
                    *p_args: Any,
                ) -> None:
                    nonlocal seen_initial_progress
                    is_baseline = not seen_initial_progress
                    seen_initial_progress = True
                    await update_download_status(
                        down_byte, total_size, *p_args, is_baseline=is_baseline
                    )

                outcome = await resumable_download.download_media_resumable(
                    transfer_client,
                    transfer_media,
                    temp_file_name,
                    expected_size=media_size,
                    file_unique_id=current_unique_id,
                    stored_unique_id=stored_unique_id,
                    should_pause=_should_pause_now,
                    should_cancel=_should_cancel_now,
                    progress_cb=_resumable_progress,
                    progress_args=(
                        message_id,
                        ui_file_name,
                        task_start_time,
                        node,
                        transfer_client,
                        ui_file_name if app.hide_file_name else file_name,
                    ),
                    on_chunk_flushed=_on_chunk_flushed,
                    speed_limiter=speed_limiter.global_speed_limiter,
                )
                if outcome.status == resumable_download.ResumableDownloadResult.PAUSED:
                    reason = (
                        download_stat.get_task_pause_reason(node.chat_id, message_id)
                        or "global"
                    )
                    download_stat.mark_download_paused(
                        node.chat_id,
                        message_id,
                        paused_by=reason,
                        down_byte=outcome.bytes_written,
                        total_size=media_size,
                    )
                    task_store.mark_paused(
                        node.chat_id,
                        message_id,
                        paused_by=reason,
                        resume_path=outcome.path,
                        resume_bytes=outcome.bytes_written,
                        node=node,
                    )
                    _restore_backup_file()
                    return DownloadStatus.Paused, None
                if (
                    outcome.status
                    == resumable_download.ResumableDownloadResult.CANCELLED
                ):
                    download_stat.clear_task_cancel(node.chat_id, message_id)
                    _set_node_skip_reason(node, message_id, "cancelled")
                    _restore_backup_file()
                    return DownloadStatus.SkipDownload, None
                if (
                    outcome.status
                    == resumable_download.ResumableDownloadResult.NO_SPACE
                ):
                    err_txt = outcome.error or "insufficient disk space"
                    _set_node_error(node, message_id, err_txt)
                    logger.error(f"Message[{message.id}]: {err_txt}")
                    break
                if (
                    outcome.status
                    == resumable_download.ResumableDownloadResult.TRUNCATED
                ):
                    err_txt = outcome.error or "stream truncated"
                    _set_node_error(node, message_id, err_txt)
                    if using_origin_route:
                        logger.info(
                            f"Message[{message.id}]: origin route failed ({err_txt}); "
                            "falling back to bot client"
                        )
                        transfer_client = client
                        transfer_message = message
                        transfer_media = _media
                        using_origin_route = False
                        continue
                    if _check_timeout(retry, message.id):
                        logger.error(f"Message[{message.id}]: {err_txt}")
                        break
                    # When file_reference expired (common after skipping upfront
                    # refetch on old queued tasks), refresh immediately on first
                    # attempt without burning a 60s timeout backoff.
                    delay = (
                        0.0
                        if outcome.file_ref_expired and retry == 0
                        else _backoff_seconds(retry, True)
                    )
                    if delay and not await sleep_with_stop(delay, node):
                        _set_node_error(node, message_id, "stopped")
                        break
                    refetched = await _safe_fetch_message(
                        transfer_client, transfer_message, node, flood_state
                    )
                    if refetched is None:
                        break
                    transfer_message = refetched
                    if not using_origin_route:
                        message = refetched
                    for _t_name in scan_media_types:
                        cand = getattr(transfer_message, _t_name, None)
                        if cand is not None:
                            transfer_media = cand
                            if not using_origin_route:
                                _media = cand
                            media_size = getattr(cand, "file_size", 0) or media_size
                            current_unique_id = str(
                                getattr(cand, "file_unique_id", None)
                                or current_unique_id
                            )
                            break
                    download_stat.reset_task_stat(node.chat_id, message_id)
                    retry += 1
                    continue
                if (
                    outcome.status
                    == resumable_download.ResumableDownloadResult.COMPLETED
                ):
                    temp_download_path = outcome.path
                else:
                    temp_download_path = None
            else:
                last_seen_bytes = 0

                async def _throttled_progress(
                    down_byte: int,
                    total_size: int,
                    *p_args: Any,
                ) -> None:
                    nonlocal last_seen_bytes
                    delta = max(0, int(down_byte) - last_seen_bytes)
                    last_seen_bytes = max(last_seen_bytes, int(down_byte))
                    if delta > 0:
                        allowed = await speed_limiter.global_speed_limiter.acquire(
                            delta,
                            should_abort=lambda: _should_cancel_now()
                            or _should_pause_now(),
                        )
                        if not allowed:
                            transfer_client.stop_transmission()
                            return
                    await update_download_status(down_byte, total_size, *p_args)

                temp_download_path = cast(
                    Optional[str],
                    await transfer_client.download_media(
                        transfer_message,
                        file_name=temp_file_name,
                        progress=_throttled_progress,
                        progress_args=(
                            message_id,
                            ui_file_name,
                            task_start_time,
                            node,
                            transfer_client,
                            ui_file_name if app.hide_file_name else file_name,
                        ),
                    ),
                )

            if temp_download_path and isinstance(temp_download_path, str):

                def _verify_and_move() -> None:
                    _check_download_finish(media_size, temp_download_path, ui_file_name)
                    _move_to_download_path(temp_download_path, file_name)
                    if backup_path and os.path.exists(backup_path):
                        try:
                            os.remove(backup_path)
                        except OSError:
                            pass

                await asyncio.get_running_loop().run_in_executor(None, _verify_and_move)
                return DownloadStatus.SuccessDownload, file_name
            if download_stat.is_task_cancelled(node.chat_id, message_id):
                download_stat.clear_task_cancel(node.chat_id, message_id)
                _cleanup_temp_files(temp_file_name)
                _set_node_skip_reason(node, message_id, "cancelled")
                _restore_backup_file()
                return DownloadStatus.SkipDownload, None
            if _should_pause_now() and not _should_cancel_now():
                reason = (
                    download_stat.get_task_pause_reason(node.chat_id, message_id)
                    or "global"
                )
                download_stat.mark_download_paused(
                    node.chat_id,
                    message_id,
                    paused_by=reason,
                    total_size=media_size,
                )
                task_store.mark_paused(
                    node.chat_id, message_id, paused_by=reason, node=node
                )
                _restore_backup_file()
                return DownloadStatus.Paused, None
            if getattr(node, "is_stop_transmission", False):
                _set_node_error(node, message_id, "stopped")
                break
        except _FLOOD_ERROR_TYPES as wait_err:
            wait_val = max(int(getattr(wait_err, "value", 60) or 60), 1)
            aid = account_pool.global_account_pool.account_id_for_client(
                transfer_client
            )
            if aid:
                account_pool.global_account_pool.mark_flood_wait(aid, wait_val)
            exceeded = _record_flood_wait_budget(wait_val, flood_state)
            if exceeded:
                total = int(flood_state.get("total", wait_val))
                logger.error(
                    f"Message[{message.id}]: FloodWait total "
                    f"{total}s exceeds limit, giving up."
                )
                _set_node_error(node, message_id, f"FloodWait cap exceeded: {total}s")
                break
            if wait_val > FLOOD_WAIT_WARN_THRESHOLD:
                logger.warning("Message[{}]: FlowWait {}", message.id, wait_val)
            else:
                logger.info("Message[{}]: FlowWait {}", message.id, wait_val)
            # FloodWait does not consume a download retry attempt; the next
            # iteration waits out the global cooldown before retrying.
            continue
        except pyrogram.errors.exceptions.bad_request_400.BadRequest as ref_err:
            size_mismatch = bool(getattr(ref_err, "_is_size_mismatch", False))
            last_attempt = _check_timeout(retry, message.id)
            if size_mismatch:
                if not last_attempt:
                    logger.warning(
                        f"Message[{message.id}]: media size mismatch, retrying..."
                    )
                _set_node_error(node, message_id, "size mismatch")
            else:
                if not last_attempt:
                    logger.warning(
                        f"Message[{message.id}]: "
                        f"{_t('file reference expired, refetching')}..."
                    )
                _set_node_error(node, message_id, "file reference expired")
            if last_attempt:
                # pylint: disable = C0301
                if size_mismatch:
                    logger.error(
                        f"Message[{message.id}]: "
                        f"{_t('Media downloaded with wrong size')} after 3 retries, "
                        f"{_t('download skipped.')}"
                    )
                else:
                    logger.error(
                        f"Message[{message.id}]: "
                        f"{_t('file reference expired for 3 retries, download skipped.')}"
                    )
            else:
                if using_origin_route:
                    logger.info(
                        f"Message[{message.id}]: origin route BadRequest; "
                        "falling back to bot client"
                    )
                    transfer_client = client
                    transfer_message = message
                    transfer_media = _media
                    using_origin_route = False
                    continue
                delay = (
                    0.0
                    if not size_mismatch and retry == 0
                    else _backoff_seconds(retry, False)
                )
                if delay and not await sleep_with_stop(delay, node):
                    _set_node_error(node, message_id, "stopped")
                    break
                refetched = await _safe_fetch_message(
                    transfer_client, transfer_message, node, flood_state
                )
                if refetched is None:
                    break
                transfer_message = refetched
                if not using_origin_route:
                    message = refetched
                for _t_name in scan_media_types:
                    cand = getattr(transfer_message, _t_name, None)
                    if cand is not None:
                        transfer_media = cand
                        if not using_origin_route:
                            _media = cand
                        media_size = getattr(cand, "file_size", 0) or media_size
                        current_unique_id = str(
                            getattr(cand, "file_unique_id", None) or current_unique_id
                        )
                        break
                download_stat.reset_task_stat(node.chat_id, message_id)
                retry += 1
        except (TypeError, TimeoutError) as timeout_err:
            last_attempt = _check_timeout(retry, message.id)
            _set_node_error(node, message_id, "timeout")
            logger.debug(f"Message[{message.id}]: timeout/retry error: {timeout_err!r}")
            if last_attempt:
                logger.error(
                    f"Message[{message.id}]: "
                    f"{_t('Timing out after 3 reties, download skipped.')}"
                )
            else:
                delay = _backoff_seconds(retry, True)
                # pylint: disable = C0301
                logger.warning(
                    f"{_t('Timeout Error occurred when downloading Message')}[{message.id}], "
                    f"{_t('retrying after')} {delay or RETRY_TIME_OUT} {_t('seconds')}"
                )
                if delay and not await sleep_with_stop(delay, node):
                    _set_node_error(node, message_id, "stopped")
                    break
        except Exception as e:
            if _is_retryable_network_error(e):
                _set_node_error(node, message_id, str(e))
                if _check_timeout(retry, message.id):
                    logger.error(
                        f"Message[{message.id}]: "
                        f"{_t('could not be downloaded due to following exception')}:\n"
                        f"[{e}]."
                    )
                else:
                    delay = _backoff_seconds(retry, True)
                    logger.warning(
                        f"Message[{message.id}]: network error "
                        f"({type(e).__name__}: {e}), retrying after {delay} seconds"
                    )
                    if delay and not await sleep_with_stop(delay, node):
                        _set_node_error(node, message_id, "stopped")
                        break
            else:
                # pylint: disable = C0301
                logger.error(
                    f"Message[{message.id}]: "
                    f"{_t('could not be downloaded due to following exception')}:\n[{e}].",
                    exc_info=True,
                )
                _set_node_error(node, message_id, str(e))
                break
        retry += 1

    _cleanup_temp_files(temp_file_name)
    _restore_backup_file()
    download_stat.reset_task_stat(node.chat_id, message_id)
    return DownloadStatus.FailedDownload, None


def _load_config():
    """Load config"""
    app.load_config()


def _check_config() -> bool:
    """Check config"""
    print_meta(logger)
    try:
        _load_config()
        logger.add(
            os.path.join(app.log_file_path, "tdl.log"),
            rotation="10 MB",
            retention="10 days",
            level=app.log_level,
            backtrace=False,
            diagnose=False,
        )
    except Exception as e:
        logger.exception(f"load config error: {e}")
        return False

    return True


def _as_int(value, default: int = 0) -> int:
    """Best-effort integer conversion."""
    if value is None or isinstance(value, bool):
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _parse_task_type(value) -> TaskType:
    """Parse a serialized task type back into TaskType."""
    if isinstance(value, TaskType):
        return value
    if isinstance(value, int):
        try:
            return TaskType(value)
        except ValueError:
            return TaskType.Download
    if isinstance(value, str):
        try:
            return TaskType[value]
        except KeyError:
            try:
                return TaskType(int(value))
            except (ValueError, KeyError):
                return TaskType.Download
    return TaskType.Download


def _node_from_task_record(record: dict) -> TaskNode:
    """Reconstruct a TaskNode preserving full DM, origin, and album metadata."""
    return task_hub.build_node_from_record(record, recovered_bot_fallback=True)


def _record_config_key(record: dict):
    """Return the config key owning a persisted task record."""
    value = record.get("config_key")
    if value in (None, ""):
        value = record.get("chat_id")
    return value


def _is_config_managed_record(record: dict) -> bool:
    """Whether a record is recovered by its configured chat scan."""
    if record.get("source") != "config":
        return False
    record_key = _record_config_key(record)
    if record_key in app.chat_download_config:
        return True
    str_record_key = str(record_key)
    for key, cfg in app.chat_download_config.items():
        if str(key) == str_record_key:
            return True
    # Duplicate chat entries ("<chat_id>#<N>") must match strictly by config_key
    # so removed duplicates fall back to orphan recovery instead of stranding.
    if "#" in str_record_key:
        return False
    for cfg in app.chat_download_config.values():
        if str(getattr(cfg, "chat_id", None)) == str(record.get("chat_id")):
            return True
    return False


def _schedule_recovery_retry(client) -> None:
    """Schedule one background backoff retry when recovery fetches failed."""
    # pylint: disable=global-statement
    global _recovery_retry_task
    if not app.is_running or getattr(app, "telegram_client", None) is None:
        return
    if _recovery_retry_task is not None and not _recovery_retry_task.done():
        return
    if _recovery_retry_attempts >= RECOVERY_MAX_ATTEMPTS:
        logger.warning(
            "Recovery retry cap reached; unfinished tasks remain pending in DB"
        )
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    _recovery_retry_task = loop.create_task(_recovery_retry_loop(client))


def _filter_untracked_records(records: list[dict]) -> list[dict]:
    """Keep persisted unfinished records absent from memory queue and workers."""
    with _queue_lock:
        return [
            rec
            for rec in records
            if _queue_key(rec.get("chat_id"), rec.get("message_id"))
            not in _queued_entries
            and _queue_key(rec.get("chat_id"), rec.get("message_id"))
            not in _active_worker_tasks
        ]


async def _recovery_retry_loop(client) -> None:
    """Retry failed recovery batches with exponential backoff."""
    # pylint: disable=global-statement
    global _recovery_retry_attempts, _recovery_retry_task
    try:
        while app.is_running and _recovery_retry_attempts < RECOVERY_MAX_ATTEMPTS:
            attempt = _recovery_retry_attempts
            _recovery_retry_attempts += 1
            base_delay = min(
                RECOVERY_RETRY_BASE_DELAY * (2**attempt), RECOVERY_RETRY_MAX_DELAY
            )
            delay = max(float(get_cooldown_remaining()), base_delay)
            logger.info(
                f"Scheduling recovery retry #{_recovery_retry_attempts} in "
                f"{int(delay)}s"
            )
            elapsed = 0.0
            while elapsed < delay:
                if not app.is_running:
                    return
                await asyncio.sleep(min(1.0, delay - elapsed))
                elapsed += 1.0
            if not app.is_running:
                return
            if download_stat.get_download_state() is DownloadState.StopDownload:
                continue

            await recover_orphaned_tasks(client)
            any_config_failed = False
            for cfg_key, cfg in list(app.chat_download_config.items()):
                if _is_scan_task_active(cfg):
                    continue
                node = getattr(cfg, "node", None)
                if getattr(node, "is_stop_transmission", False):
                    continue
                target_chat_id = getattr(cfg, "chat_id", None) or cfg_key
                pending = _filter_untracked_records(
                    task_store.get_unfinished_tasks(
                        chat_id=target_chat_id, source="config"
                    )
                )
                pending = [
                    rec
                    for rec in pending
                    if str(_record_config_key(rec)) == str(cfg_key)
                ]
                if not pending:
                    continue
                retry_node = (
                    node
                    if node is not None
                    and getattr(node, "chat_id", None) not in (None, 0, "")
                    else TaskNode(
                        chat_id=target_chat_id,
                        config_key=cfg_key,
                        topic_title=getattr(cfg, "topic_title", None),
                    )
                )
                if retry_node.chat_id == 0:
                    retry_node = TaskNode(
                        chat_id=target_chat_id,
                        config_key=cfg_key,
                        topic_title=getattr(cfg, "topic_title", None),
                    )
                cfg.node = retry_node
                before_ids = {_as_int(rec.get("message_id"), -1) for rec in pending}
                processed = await _recover_chat_tasks(
                    client, retry_node, cfg, schedule_retry=False
                )
                if len(processed) < len(before_ids):
                    any_config_failed = True
            remaining = _filter_untracked_records(task_store.get_unfinished_tasks())
            if not remaining and not any_config_failed:
                _recovery_retry_attempts = 0
                return
    finally:
        _recovery_retry_task = None


async def _fetch_recovery_messages(client, chat_id, message_ids, node=None):
    """Fetch messages for crash recovery in <=200-ID batches.

    Returns a list of messages, [] if all were empty/deleted, or ``None`` when
    any batch failed (for example FloodWait) and the caller should leave the
    tasks pending for a later attempt.
    """
    if not message_ids:
        return []
    messages: list = []
    for offset in range(0, len(message_ids), RECOVERY_GET_MESSAGES_BATCH_SIZE):
        chunk = list(message_ids[offset : offset + RECOVERY_GET_MESSAGES_BATCH_SIZE])
        if not await wait_for_cooldown(node, sleep_func=sleep_with_stop):
            return None
        try:
            result = await client.get_messages(chat_id=chat_id, message_ids=chunk)
        except _FLOOD_ERROR_TYPES as wait_err:
            wait_val = max(int(getattr(wait_err, "value", 60) or 60), 1)
            record_flood_wait(wait_val)
            logger.warning(
                f"Recovery get_messages FloodWait {wait_val}s for chat {chat_id}; "
                "tasks remain pending"
            )
            return None
        except Exception as exc:
            logger.warning(
                f"Recovery get_messages failed for chat {chat_id}: {exc}; "
                "tasks remain pending"
            )
            return None
        if result is None:
            continue
        if not isinstance(result, (list, tuple)):
            result = [result]
        messages.extend(
            message
            for message in result
            if message is not None and not getattr(message, "empty", False)
        )
    return messages


async def _recover_chat_tasks(
    client,
    node: TaskNode,
    chat_download_config: ChatDownloadConfig,
    *,
    schedule_retry: bool = True,
):
    """Re-queue unfinished persisted tasks for one configured chat in batches."""
    # pylint: disable=global-statement,too-many-locals
    global _recovery_retry_attempts
    config_key = getattr(node, "config_key", None) or node.chat_id
    records = _filter_untracked_records(
        task_store.get_unfinished_tasks(chat_id=node.chat_id, source="config")
    )
    records = [
        record
        for record in records
        if str(_record_config_key(record)) == str(config_key)
    ]
    if not records:
        return set()

    retry_ids = {
        _as_int(item) for item in getattr(chat_download_config, "ids_to_retry", [])
    }
    processed_ids: set[int] = set()
    pending_records = []
    for record in records:
        message_id = _as_int(record.get("message_id"), -1)
        if message_id < 0:
            continue
        if message_id in retry_ids:
            # The ids_to_retry flow will enqueue this message again.
            continue
        pending_records.append(record)
    if not pending_records:
        return processed_ids

    recovered = 0
    failed_any = False
    for offset in range(0, len(pending_records), RECOVERY_GET_MESSAGES_BATCH_SIZE):
        chunk = pending_records[offset : offset + RECOVERY_GET_MESSAGES_BATCH_SIZE]
        chunk_ids = [_as_int(record.get("message_id")) for record in chunk]
        messages = await _fetch_recovery_messages(
            client, node.chat_id, chunk_ids, node=node
        )
        if messages is None:
            failed_any = True
            task_store.mark_recovered_many(chunk)
            break
        processed_ids.update(chunk_ids)
        by_id = {_as_int(getattr(m, "id", 0)): m for m in messages}
        with task_store.batch():
            for record in chunk:
                message_id = _as_int(record.get("message_id"))
                if _is_task_tracked(node.chat_id, message_id):
                    continue
                task_store.mark_recovered(record)
                recovered_node = node
                message = by_id.get(message_id)
                if message is None:
                    task_store.mark_finished(
                        node.chat_id,
                        message_id,
                        task_store.TASK_STATUS_FAILED,
                        node=recovered_node,
                        error="message unavailable",
                    )
                    continue
                added = await add_download_task(message, recovered_node)
                if added:
                    recovered += 1
                elif not _is_task_tracked(node.chat_id, message_id):
                    task_store.mark_finished(
                        node.chat_id,
                        message_id,
                        task_store.TASK_STATUS_SKIPPED,
                        node=recovered_node,
                        skip_reason=getattr(recovered_node, "last_skip_reason", "")
                        or "skipped",
                    )
    if recovered:
        logger.info(f"Recovered {recovered} unfinished download task(s)")
    if failed_any:
        if schedule_retry:
            _schedule_recovery_retry(client)
    elif recovered > 0:
        _recovery_retry_attempts = 0
    return processed_ids


async def recover_orphaned_tasks(client, *, schedule_retry: bool = True) -> int:
    """Re-queue unfinished tasks that are not covered by a config chat scan."""
    # pylint: disable=too-many-locals
    records = _filter_untracked_records(task_store.get_unfinished_tasks())
    grouped: dict = {}
    skipped_deleted_chats: dict[str, int] = {}
    for record in records:
        if _is_config_managed_record(record):
            continue
        if record.get("source") == "config":
            cid_str = str(record.get("chat_id"))
            skipped_deleted_chats[cid_str] = skipped_deleted_chats.get(cid_str, 0) + 1
            continue
        is_dm = str(record.get("source") or "") == "dm_forward"
        chat_key = (str(record.get("chat_id")), "dm" if is_dm else "user")
        grouped.setdefault(chat_key, []).append(record)
    for cid_str, count in skipped_deleted_chats.items():
        logger.info(
            f"Skipping {count} leftover config task(s) for removed chat {cid_str}"
        )

    recovered = 0
    failed_any = False
    for group in grouped.values():
        chat_id = group[0].get("chat_id")
        group_source = str(group[0].get("source") or "")
        target_client = client
        if group_source == "dm_forward":
            try:
                # pylint: disable=import-outside-toplevel
                from module import bot as bot_module

                bot_inst = getattr(bot_module, "_bot", None)
                target_client = (
                    getattr(bot_inst, "bot", None) if bot_inst is not None else None
                )
            except Exception:
                target_client = None
            if target_client is None:
                continue
        valid_records = [
            record for record in group if _as_int(record.get("message_id"), -1) >= 0
        ]
        if not valid_records:
            continue
        for offset in range(0, len(valid_records), RECOVERY_GET_MESSAGES_BATCH_SIZE):
            chunk = valid_records[offset : offset + RECOVERY_GET_MESSAGES_BATCH_SIZE]
            message_ids = [_as_int(record.get("message_id"), -1) for record in chunk]
            messages = await _fetch_recovery_messages(
                target_client, chat_id, message_ids
            )
            if messages is None:
                failed_any = True
                task_store.mark_recovered_many(chunk)
                break
            by_id = {_as_int(getattr(m, "id", 0)): m for m in messages}
            with task_store.batch():
                for record in chunk:
                    message_id = _as_int(record.get("message_id"), -1)
                    if _is_task_tracked(chat_id, message_id):
                        continue
                    node = _node_from_task_record(record)
                    if node.task_source == "dm_forward":
                        node.client = target_client
                    task_store.mark_recovered(record)
                    message = by_id.get(message_id)
                    if message is None:
                        task_store.mark_finished(
                            chat_id,
                            message_id,
                            task_store.TASK_STATUS_FAILED,
                            node=node,
                            error="message unavailable",
                        )
                        continue
                    added = await add_download_task(message, node)
                    if added:
                        recovered += 1
                    elif not _is_task_tracked(chat_id, message_id):
                        task_store.mark_finished(
                            chat_id,
                            message_id,
                            task_store.TASK_STATUS_SKIPPED,
                            node=node,
                            skip_reason=getattr(node, "last_skip_reason", "")
                            or "skipped",
                        )
    if recovered:
        logger.info(f"Recovered {recovered} pending task(s)")
    if failed_any and schedule_retry:
        _schedule_recovery_retry(client)
    return recovered


async def _finalize_skipped_worker_item(
    node: TaskNode, message: pyrogram.types.Message, skip_reason: str
) -> None:
    """Finalize a queued item skipped due to stop or cancellation."""
    download_stat.clear_task_cancel(node.chat_id, message.id)
    download_stat.clear_task_pause(node.chat_id, message.id)
    if skip_reason == "cancelled":
        rec = task_store.get_task(node.chat_id, message.id)
        if rec and rec.get("resume_path"):
            resumable_download.remove_resume_part(str(rec["resume_path"]))
    node.download_status[message.id] = DownloadStatus.SkipDownload
    _clear_node_transient_notes(node, message.id, clear_last=False)
    counted = getattr(node, "_counted_message_ids", None)
    if counted is None:
        counted = set()
        # pylint: disable=protected-access
        node._counted_message_ids = counted
    if message.id not in counted:
        node.stat(DownloadStatus.SkipDownload)
        if not node.bot:
            app.set_download_id(node, message.id, DownloadStatus.SkipDownload)
        else:
            counted.add(message.id)
    prune_status = getattr(node, "prune_terminal_download_status", None)
    if callable(prune_status):
        prune_status()
    mark_download_finished(
        node.chat_id,
        message.id,
        TASK_STATUS_SKIPPED,
        task_id=node.task_id,
        skip_reason=skip_reason,
    )
    task_store.mark_finished(
        node.chat_id,
        message.id,
        task_store.TASK_STATUS_SKIPPED,
        node=node,
        skip_reason=skip_reason,
    )
    album_cb = getattr(node, "album_card_callback", None)
    if callable(album_cb):
        try:
            await album_cb(force=True)
        except Exception:
            pass
    job_cb = getattr(node, "job_completion_callback", None)
    if callable(job_cb):
        try:
            job_cb(
                node,
                message,
                DownloadStatus.SkipDownload,
                file_name="",
                file_size=0,
                skip_reason=skip_reason,
                error="",
            )
        except Exception:
            pass


def _record_worker_item_exception(
    message: pyrogram.types.Message, node: TaskNode, exc: Exception
) -> None:
    """Record a fatal worker exception consistently for inline or fast-lane tasks."""
    try:
        if getattr(node, "_config_deleted", False):
            download_stat.reset_task_stat(node.chat_id, message.id)
            return
        if getattr(node, "is_stop_transmission", False):
            download_status = DownloadStatus.SkipDownload
        else:
            download_status = DownloadStatus.FailedDownload
            node.stat(DownloadStatus.FailedDownload)
        node.download_status[message.id] = download_status
        if not node.bot:
            counted = getattr(node, "_counted_message_ids", None)
            if counted is None:
                counted = set()
                # pylint: disable=protected-access
                node._counted_message_ids = counted
            if message.id not in counted:
                app.set_download_id(node, message.id, download_status)
        mark_download_finished(
            node.chat_id,
            message.id,
            TASK_STATUS_FAILED,
            task_id=node.task_id,
        )
        task_store.mark_finished(
            node.chat_id,
            message.id,
            task_store.TASK_STATUS_FAILED,
            node=node,
            error=str(exc),
        )
        album_cb = getattr(node, "album_card_callback", None)
        if callable(album_cb):
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                loop = None
            if loop is not None and loop.is_running():
                cb_task = loop.create_task(album_cb(force=True))
                cb_task.add_done_callback(
                    lambda f: f.exception() if not f.cancelled() else None
                )
        job_cb = getattr(node, "job_completion_callback", None)
        if callable(job_cb):
            try:
                job_cb(
                    node,
                    message,
                    download_status,
                    file_name="",
                    file_size=0,
                    skip_reason=(
                        "stopped"
                        if download_status is DownloadStatus.SkipDownload
                        else ""
                    ),
                    error=str(exc),
                )
            except Exception:
                pass
    except Exception:
        logger.exception("Failed to record worker exception")


def _is_small_fast_lane_message(message: Any) -> bool:
    """Return True when ``message`` carries known small media eligible for fast lane."""
    _, media_size = _extract_message_media_meta(message, app.media_types)
    return bool(
        media_size is not None
        and 0 < media_size <= resumable_download.SMALL_FILE_FAST_PATH_BYTES
    )


async def worker(
    client: pyrogram.client.Client,
    *,
    small_file_sem: Optional[asyncio.Semaphore] = None,
    small_tasks: Optional[set[asyncio.Task[Any]]] = None,
):
    """Work for download task"""
    global _active_worker_loops  # pylint: disable=global-statement
    _active_worker_loops += 1
    try:
        while app.is_running:
            item = None
            active_key: Optional[Tuple[str, str]] = None
            try:
                item = await queue.get()
                message = item[0]
                node: TaskNode = item[1]
                gen = item[2] if len(item) >= 3 else None

                qkey = _queue_key(node.chat_id, message.id)
                drop_stale = False
                orphan_candidate = False
                drop_active = False
                notify_dropped_job = False
                with _queue_lock:
                    current_gen = _task_generations.get(qkey)
                    remaining = _queued_counts.get(qkey, 0)
                    if remaining > 1:
                        _queued_counts[qkey] = remaining - 1
                        remaining_after = remaining - 1
                    else:
                        _queued_counts.pop(qkey, None)
                        remaining_after = 0
                    if (
                        gen is not None
                        and current_gen is not None
                        and gen != current_gen
                    ):
                        drop_stale = True
                        queued_now = _queued_entries.get(qkey)
                        orphan_candidate = (
                            queued_now is None and qkey not in _active_worker_tasks
                        )
                        notify_dropped_job = queued_now is None or queued_now[1] != id(
                            node
                        )
                        if remaining_after == 0 and queued_now is None:
                            _task_generations.pop(qkey, None)
                    else:
                        queued = _queued_entries.get(qkey)
                        if queued is not None and (gen is None or queued[0] == gen):
                            _queued_entries.pop(qkey, None)
                        if remaining_after == 0 and qkey not in _queued_entries:
                            _task_generations.pop(qkey, None)
                        if qkey in _active_worker_tasks:
                            drop_active = True
                            notify_dropped_job = _active_worker_node_ids.get(
                                qkey
                            ) != id(node)
                        else:
                            _active_worker_tasks.add(qkey)
                            _active_worker_node_ids[qkey] = id(node)
                            active_key = qkey
                if drop_stale:
                    logger.debug(
                        f"Dropping stale queued task {qkey} "
                        f"(gen={gen}, current={current_gen})"
                    )
                    if notify_dropped_job:
                        is_cancelled = download_stat.is_task_cancelled(
                            node.chat_id, message.id
                        )
                        is_paused = download_stat.is_task_paused(
                            node.chat_id, message.id
                        )
                        if is_cancelled:
                            counted = getattr(node, "_counted_message_ids", None)
                            if counted is None:
                                counted = set()
                                # pylint: disable=protected-access
                                node._counted_message_ids = counted
                            if message.id not in counted:
                                node.stat(DownloadStatus.SkipDownload)
                                counted.add(message.id)
                        job_cb = getattr(node, "job_completion_callback", None)
                        if callable(job_cb):
                            drop_status = (
                                DownloadStatus.Paused
                                if is_paused and not is_cancelled
                                else DownloadStatus.SkipDownload
                            )
                            drop_reason = (
                                "cancelled"
                                if is_cancelled
                                else ("paused" if is_paused else "stale")
                            )
                            try:
                                job_cb(
                                    node,
                                    message,
                                    drop_status,
                                    file_name="",
                                    file_size=0,
                                    skip_reason=drop_reason,
                                    error="",
                                )
                            except Exception:
                                pass
                    if (
                        orphan_candidate
                        and not download_stat.is_task_cancelled(
                            node.chat_id, message.id
                        )
                        and not download_stat.is_task_paused(node.chat_id, message.id)
                    ):
                        stored = task_store.get_task(node.chat_id, message.id)
                        if (
                            stored is not None
                            and stored.get("status") == task_store.TASK_STATUS_PENDING
                        ):
                            logger.warning(
                                f"Stale queued task {qkey} dropped while DB remains "
                                "pending with no replacement queued"
                            )
                            _schedule_recovery_retry(client)
                    continue
                if drop_active:
                    logger.debug(
                        f"Skipping duplicate queued task {qkey} already active in worker"
                    )
                    if notify_dropped_job:
                        job_cb = getattr(node, "job_completion_callback", None)
                        if callable(job_cb):
                            try:
                                job_cb(
                                    node,
                                    message,
                                    DownloadStatus.SkipDownload,
                                    file_name="",
                                    file_size=0,
                                    skip_reason="duplicate_active",
                                    error="",
                                )
                            except Exception:
                                pass
                    continue

                if getattr(node, "_config_deleted", False):
                    download_stat.reset_task_stat(node.chat_id, message.id)
                    continue

                if download_stat.is_task_cancelled(node.chat_id, message.id):
                    await _finalize_skipped_worker_item(node, message, "cancelled")
                    continue

                if node.is_stop_transmission:
                    await _finalize_skipped_worker_item(node, message, "stopped")
                    continue

                per_task_paused = download_stat.is_task_paused(node.chat_id, message.id)
                global_paused = (
                    download_stat.get_download_state() is DownloadState.StopDownload
                )
                if per_task_paused or global_paused:
                    reason = (
                        download_stat.get_task_pause_reason(node.chat_id, message.id)
                        if per_task_paused
                        else "global"
                    ) or "global"
                    download_stat.mark_download_paused(
                        node.chat_id, message.id, paused_by=reason
                    )
                    task_store.mark_paused(
                        node.chat_id, message.id, paused_by=reason, node=node
                    )
                    node.download_status[message.id] = DownloadStatus.Paused
                    album_cb = getattr(node, "album_card_callback", None)
                    if callable(album_cb):
                        try:
                            await album_cb(force=True)
                        except Exception:
                            pass
                    job_cb = getattr(node, "job_completion_callback", None)
                    if callable(job_cb):
                        try:
                            job_cb(
                                node,
                                message,
                                DownloadStatus.Paused,
                                file_name="",
                                file_size=0,
                                skip_reason="paused",
                                error="",
                            )
                        except Exception:
                            pass
                    continue

                target_client = node.client if node.client else client
                if (
                    small_file_sem is not None
                    and small_tasks is not None
                    and _is_small_fast_lane_message(message)
                ):
                    # Dispatch <=1 MiB media onto a wider bounded fast lane so
                    # photo/clip batches saturate the pooled DC sockets without
                    # starving or being blocked behind large video downloads.
                    await small_file_sem.acquire()
                    handed_key = active_key
                    active_key = None

                    async def _run_small_item(
                        cli: Any,
                        msg: pyrogram.types.Message,
                        nd: TaskNode,
                        key_to_release: Optional[Tuple[str, str]],
                    ) -> None:
                        try:
                            await download_task(cli, msg, nd)
                        except Exception as small_exc:  # pylint: disable=broad-except
                            logger.exception(f"{small_exc}")
                            _record_worker_item_exception(msg, nd, small_exc)
                        finally:
                            small_file_sem.release()
                            if key_to_release is not None:
                                with _queue_lock:
                                    _active_worker_tasks.discard(key_to_release)
                                    _active_worker_node_ids.pop(key_to_release, None)

                    bg = asyncio.create_task(
                        _run_small_item(target_client, message, node, handed_key)
                    )
                    small_tasks.add(bg)
                    bg.add_done_callback(small_tasks.discard)
                    continue

                await download_task(target_client, message, node)
            except Exception as e:
                logger.exception(f"{e}")
                if item is not None:
                    _record_worker_item_exception(item[0], item[1], e)
            finally:
                if active_key is not None:
                    with _queue_lock:
                        _active_worker_tasks.discard(active_key)
                        _active_worker_node_ids.pop(active_key, None)
    finally:
        _active_worker_loops = max(0, _active_worker_loops - 1)


async def _resolve_topic_title(
    client: pyrogram.Client,
    node: TaskNode,
    chat_download_config: ChatDownloadConfig,
):
    """Resolve a forum topic title from the download filter when configured."""
    if node.topic_title or getattr(chat_download_config, "topic_title", None):
        node.topic_title = node.topic_title or chat_download_config.topic_title
        return
    download_filter = getattr(chat_download_config, "download_filter", "") or ""
    match = re.search(
        r"(?:message_thread_id|topic_id)\s*==\s*(\d+)", str(download_filter)
    )
    if not match:
        return
    thread_id = int(match.group(1))
    title = str(thread_id)
    try:
        if not await wait_for_cooldown(node, sleep_func=sleep_with_stop):
            return
        peer = await client.resolve_peer(node.chat_id)
        get_topics = pyrogram.raw.functions.channels.GetForumTopics
        result = await client.invoke(
            get_topics(
                channel=peer,  # type: ignore[arg-type]
                offset_date=0,
                offset_id=0,
                offset_topic=0,
                limit=100,
            )
        )
        for topic in getattr(result, "topics", []) or []:
            if getattr(topic, "id", None) == thread_id:
                topic_title = getattr(topic, "title", None)
                if topic_title:
                    title = validate_title(str(topic_title))
                break
    except Exception as exc:
        logger.debug(f"Could not auto-fetch topic title (thread_id={thread_id}): {exc}")
    node.topic_title = title
    chat_download_config.topic_title = title


async def download_chat_task(
    client: pyrogram.Client,
    chat_download_config: ChatDownloadConfig,
    node: TaskNode,
):
    """Download all task"""
    messages_iter = get_chat_history_v2(
        client,
        node.chat_id,
        limit=node.limit,
        max_id=node.end_offset_id,
        offset_id=chat_download_config.last_read_message_id,
        reverse=True,
        node=node,
    )

    chat_download_config.node = node

    await _resolve_topic_title(client, node, chat_download_config)
    recovered_ids = set()
    if node.bot is None and getattr(node, "config_key", None) is not None:
        recovered_ids = await _recover_chat_tasks(client, node, chat_download_config)

    with task_store.batch():
        if chat_download_config.ids_to_retry:
            logger.info(f"{_t('Downloading files failed during last run')}...")
            skipped_messages = await _fetch_recovery_messages(
                client,
                node.chat_id,
                chat_download_config.ids_to_retry,
                node,
            )
            if skipped_messages is None:
                logger.warning(
                    f"Could not fetch retry messages for chat {node.chat_id}; "
                    "retrying them on the next run"
                )
            else:
                for message in skipped_messages:
                    await add_download_task(message, node)

        async for message in messages_iter:  # type: ignore
            meta_data = MetaData()

            raw_caption: Optional[str] = message.caption
            if raw_caption:
                app.set_caption_name(node.chat_id, message.media_group_id, raw_caption)
                app.set_caption_entities(
                    node.chat_id, message.media_group_id, message.caption_entities
                )
            else:
                raw_caption = app.get_caption_name(node.chat_id, message.media_group_id)
            set_meta_data(meta_data, message, raw_caption)

            if app.need_skip_message(chat_download_config, message.id):
                continue

            if message.id in recovered_ids:
                continue

            ad_decision = app.evaluate_ad_message(
                message,
                caption_override=raw_caption,
                policy_override=getattr(node, "ad_policy_override", None),
            )
            legacy_ad = (
                getattr(node, "ad_policy_override", None) is None
                and bool(raw_caption)
                and app.is_match_advertisement(raw_caption)
            )
            if legacy_ad or (ad_decision.matched and ad_decision.action == "skip"):
                reason = (
                    "advertisement" if legacy_ad else f"ad:{ad_decision.primary_rule}"
                )
                if (
                    message.media_group_id and node.upload_telegram_chat_id
                ) or message.id in chat_download_config.ids_to_retry:
                    node.download_status[message.id] = DownloadStatus.SkipDownload
                node.last_skip_reason = reason
                mark_download_finished(
                    node.chat_id,
                    message.id,
                    TASK_STATUS_SKIPPED,
                    task_id=node.task_id,
                )
                task_store.mark_finished(
                    node.chat_id,
                    message.id,
                    task_store.TASK_STATUS_SKIPPED,
                    node=node,
                    skip_reason=reason,
                )
                if message.media_group_id:
                    await upload_telegram_chat(
                        client,
                        node.upload_user,
                        app,
                        node,
                        message,
                        DownloadStatus.SkipDownload,
                    )
                continue

            if app.exec_filter(chat_download_config, meta_data):
                await _wait_for_scan_queue_capacity(node)
                if not await add_download_task(message, node):
                    _clear_node_transient_notes(node, message.id, clear_last=False)
            else:
                if (
                    message.media_group_id and node.upload_telegram_chat_id
                ) or message.id in chat_download_config.ids_to_retry:
                    node.download_status[message.id] = DownloadStatus.SkipDownload
                mark_download_finished(
                    node.chat_id,
                    message.id,
                    TASK_STATUS_SKIPPED,
                    task_id=node.task_id,
                )
                task_store.mark_finished(
                    node.chat_id,
                    message.id,
                    task_store.TASK_STATUS_SKIPPED,
                    node=node,
                    skip_reason="filter",
                )
                if message.media_group_id:
                    await upload_telegram_chat(
                        client,
                        node.upload_user,
                        app,
                        node,
                        message,
                        DownloadStatus.SkipDownload,
                    )

    chat_download_config.need_check = True
    chat_download_config.total_task = node.total_task
    node.is_running = True


async def _download_single_chat(
    client: pyrogram.Client,
    chat_id: Union[int, str],
    chat_download_config: ChatDownloadConfig,
    semaphore: Optional[asyncio.Semaphore] = None,
):
    """Download messages of a single chat, optionally limited by a semaphore."""
    real_chat_id = getattr(chat_download_config, "chat_id", None) or chat_id
    node = TaskNode(
        chat_id=real_chat_id,
        config_key=chat_id,
        topic_title=getattr(chat_download_config, "topic_title", None),
    )
    cancelled = False
    chat_download_config.last_error = ""
    try:
        if semaphore is not None:
            async with semaphore:
                chat_download_config.node = node
                await download_chat_task(client, chat_download_config, node)
        else:
            chat_download_config.node = node
            await download_chat_task(client, chat_download_config, node)
    except asyncio.CancelledError:
        cancelled = True
        node.stop_transmission()
        existing_node = getattr(chat_download_config, "node", None)
        if existing_node is not None and existing_node is not node:
            existing_node.stop_transmission()
        if existing_node is None or existing_node is not node:
            chat_download_config.node = node
        raise
    except Exception as e:
        chat_download_config.last_error = str(e)
        logger.warning(f"Download {getattr(node, 'config_key', chat_id)} error: {e}")
    finally:
        chat_download_config.total_task = node.total_task
        if not cancelled:
            chat_download_config.need_check = True


def _is_scan_task_active(cfg: ChatDownloadConfig) -> bool:
    """Return True when the chat's scan asyncio task is still running."""
    scan_task = getattr(cfg, "scan_task", None)
    return scan_task is not None and not scan_task.done()


def _start_chat_runtime(
    client: pyrogram.Client,
    config_key: Union[int, str],
    chat_download_config: ChatDownloadConfig,
    semaphore: Optional[asyncio.Semaphore] = None,
):
    """Schedule a scan task for one configured chat when not already running."""
    if _is_scan_task_active(chat_download_config):
        return chat_download_config.scan_task
    old_node = getattr(chat_download_config, "node", None)
    old_stopped = bool(getattr(old_node, "is_stop_transmission", False))
    old_errored = bool(getattr(chat_download_config, "last_error", ""))
    if (
        not old_stopped
        and not old_errored
        and getattr(chat_download_config, "need_check", False)
        and chat_download_config.finish_task < chat_download_config.total_task
    ):
        return None
    if old_node is not None:
        old_node.stop_transmission()
    chat_download_config.total_task = 0
    chat_download_config.finish_task = 0
    chat_download_config.need_check = False
    chat_download_config.last_error = ""
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = app.loop
    task = loop.create_task(
        _download_single_chat(client, config_key, chat_download_config, semaphore)
    )
    chat_download_config.scan_task = task
    return task


def _stop_chat_runtime(chat_download_config: ChatDownloadConfig) -> None:
    """Stop a chat's active TaskNode and cancel any running scan task."""
    node = getattr(chat_download_config, "node", None)
    if node is not None:
        node.stop_transmission()
    if _is_scan_task_active(chat_download_config):
        chat_download_config.scan_task.cancel()


async def download_all_chat(client: pyrogram.Client):
    """Download all configured chats concurrently."""
    semaphore = getattr(app, "chat_semaphore", None)
    if semaphore is None and app.max_concurrent_chats > 0:
        semaphore = asyncio.Semaphore(app.max_concurrent_chats)

    tasks = []
    for key, value in list(app.chat_download_config.items()):
        task = asyncio.create_task(_download_single_chat(client, key, value, semaphore))
        value.scan_task = task
        tasks.append(task)
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)


async def run_until_all_task_finish():
    """Normal download (stays alive when Bot or enabled subscriptions exist)."""
    while True:
        finish: bool = True
        for _, value in list(app.chat_download_config.items()):
            if not value.need_check or value.total_task != value.finish_task:
                finish = False

        if _pending_uploads > 0:
            finish = False

        sub_checker = getattr(app, "has_enabled_subscriptions", None)
        has_subs = bool(sub_checker()) if callable(sub_checker) else False
        if (not app.bot_token and not has_subs and finish) or app.restart_program:
            break

        await asyncio.sleep(1)


def _exec_loop():
    """Exec loop"""

    app.loop.run_until_complete(run_until_all_task_finish())


async def start_server(client: pyrogram.Client):
    """
    Start the server using the provided client.
    """
    await client.start()


async def stop_server(client: pyrogram.Client):
    """
    Stop the server using the provided client.
    """
    await fast_download.close_all_pools()
    await client.stop()


_shutting_down = False


def _handle_exit_signal(signum, _frame):
    """Turn the first SIGTERM into KeyboardInterrupt and ignore repeats."""
    global _shutting_down  # pylint: disable=global-statement
    if _shutting_down:
        return
    _shutting_down = True
    try:
        logger.info(f"Received signal {signum}, shutting down gracefully...")
    except Exception:
        pass
    raise KeyboardInterrupt


def _suppress_exit_signals():
    """Ignore repeat SIGTERM while finally-block cleanup is running."""
    global _shutting_down  # pylint: disable=global-statement
    _shutting_down = True
    try:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
    except (ValueError, OSError):
        pass


def _install_signal_handlers():
    """Install process signal handlers for graceful Docker shutdown."""
    global _shutting_down  # pylint: disable=global-statement
    _shutting_down = False
    try:
        signal.signal(signal.SIGTERM, _handle_exit_signal)
    except (ValueError, OSError):
        # signal.signal only works in the main thread / on supported platforms.
        logger.debug("Unable to install SIGTERM handler")


def _compute_small_file_concurrency(
    max_download_task: int, max_concurrent_transmissions: int
) -> int:
    """Compute bounded small-file fast-lane concurrency respecting user limits."""
    tasks_limit = max(int(max_download_task or 1), 1)
    if tasks_limit <= 1:
        return 1
    trans_limit = max(int(max_concurrent_transmissions or tasks_limit), tasks_limit)
    return min(tasks_limit * 3, trans_limit, 24)


def main():
    """Main function of the downloader."""
    _install_signal_handlers()
    tasks = []
    small_tasks: set[asyncio.Task[Any]] = set()
    scan_task = None
    scheduler: Optional[SubscriptionScheduler] = None
    client = HookClient(
        "media_downloader",
        api_id=app.api_id,
        api_hash=app.api_hash,
        proxy=app.proxy,
        workdir=app.session_file_path,
        start_timeout=app.start_timeout,
        no_updates=True,
    )
    try:
        app.pre_run()
        db_path = app.state_db_path or state_db.default_db_path()
        db_inst = state_db.configure_db(db_path)
        db_inst.import_legacy_tasks_json(task_store.default_task_file())
        task_store.configure_sqlite(db_path)
        sync_engine.mark_interrupted_jobs()
        cleanup_stale_temp_files()
        init_web(app)

        set_max_concurrent_transmissions(client, app.max_concurrent_transmissions)
        account_pool.global_account_pool.register(
            "primary",
            client,
            max_connections=max(app.max_concurrent_transmissions, 1),
        )
        crypto_workers = fast_download.configure_pyrogram_crypto_executor()
        dc_pool_size = fast_download.effective_dc_pool_size(
            app.max_concurrent_transmissions
        )
        logger.info(
            f"Concurrency settings: max_download_task={app.max_download_task}, "
            f"max_concurrent_transmissions={app.max_concurrent_transmissions}, "
            f"max_concurrent_chats={app.max_concurrent_chats}, "
            f"download_speed_limit={app.download_speed_limit} KB/s"
        )
        logger.info(
            f"Fast transport: tgcrypto={fast_download.is_tgcrypto_enabled()}, "
            f"crypto_workers={crypto_workers}, dc_pool_size={dc_pool_size}, "
            f"pipeline_depth={fast_download.DEFAULT_PIPELINE_DEPTH}"
        )

        app.loop.run_until_complete(start_server(client))
        # Refresh account pool after login so client.me.is_premium is accurate.
        account_pool.global_account_pool.register(
            "primary",
            client,
            max_connections=max(app.max_concurrent_transmissions, 1),
        )
        logger.success(_t("Successfully started (Press Ctrl+C to stop)"))

        try:
            app.loop.run_until_complete(recover_orphaned_tasks(client))
        except Exception as recover_err:
            logger.warning(f"Recover pending tasks failed: {recover_err}")

        app.chat_semaphore = (
            asyncio.Semaphore(app.max_concurrent_chats)
            if app.max_concurrent_chats > 0
            else None
        )
        app.chat_starter = lambda key, cfg: _start_chat_runtime(
            client, key, cfg, app.chat_semaphore
        )
        app.chat_stopper = _stop_chat_runtime
        app.has_enabled_subscriptions = subscriptions.has_enabled_subscriptions
        app.telegram_client = client  # type: ignore[attr-defined]
        app.add_download_task_fn = add_download_task  # type: ignore[attr-defined]

        async def _forward_adapter(node: TaskNode, message: pyrogram.types.Message):
            import copy  # pylint: disable=import-outside-toplevel

            ad_policy = app.get_ad_policy(getattr(node, "ad_policy_override", None))
            msg_to_send = message
            raw_cap = getattr(message, "caption", None)
            if ad_policy.action == "strip" and raw_cap:
                orig_cap = str(raw_cap)
                stripped = strip_ad_lines(
                    orig_cap,
                    ad_policy,
                    app.replace_advertisement_list,
                    message=message,
                )
                if stripped != orig_cap:
                    msg_to_send = copy.copy(message)
                    msg_to_send.caption = cast(Any, stripped)
                    msg_to_send.caption_entities = cast(Any, None)
            return await upload_telegram_chat_message(
                client, node.upload_user or client, app, node, msg_to_send
            )

        app.forward_task_fn = _forward_adapter  # type: ignore[attr-defined]
        scheduler = SubscriptionScheduler(
            app, client, add_download_task, forward_fn=_forward_adapter
        )
        app.scheduler = scheduler  # type: ignore[attr-defined]

        scan_task = app.loop.create_task(download_all_chat(client))
        small_file_concurrency = _compute_small_file_concurrency(
            app.max_download_task, app.max_concurrent_transmissions
        )
        small_file_sem = (
            asyncio.Semaphore(small_file_concurrency)
            if small_file_concurrency > 1
            else None
        )
        global _upload_queue, _pending_uploads  # pylint: disable=global-statement
        _pending_uploads = 0
        _upload_queue = asyncio.Queue(maxsize=max(app.max_download_task * 2, 8))
        upload_worker_count = max(2, min(app.max_download_task, 4))
        for _ in range(upload_worker_count):
            tasks.append(app.loop.create_task(_upload_worker()))
        for _ in range(app.max_download_task):
            task = app.loop.create_task(
                worker(
                    client,
                    small_file_sem=small_file_sem,
                    small_tasks=small_tasks,
                )
            )
            tasks.append(task)
        scheduler.start(app.loop)

        if app.bot_token:
            app.loop.run_until_complete(
                start_download_bot(app, client, add_download_task, download_chat_task)
            )
            try:
                app.loop.run_until_complete(recover_orphaned_tasks(client))
            except Exception as recover_err:
                logger.warning(f"Recover DM pending tasks failed: {recover_err}")
        _exec_loop()
    except KeyboardInterrupt:
        logger.info(_t("KeyboardInterrupt"))
    except Exception as e:
        logger.exception("{}", e)
    finally:
        _suppress_exit_signals()
        fast_download.mark_all_pools_closing()
        app.is_running = False
        app.chat_starter = None
        app.chat_stopper = None
        app.chat_semaphore = None
        app.has_enabled_subscriptions = None
        if scheduler is not None:
            try:
                app.loop.run_until_complete(scheduler.stop())
            except Exception as exc:
                logger.warning(f"Failed to stop scheduler cleanly: {exc}")
        chat_tasks = [
            cfg.scan_task
            for cfg in list(app.chat_download_config.values())
            if getattr(cfg, "scan_task", None) is not None and not cfg.scan_task.done()
        ]
        pending = [
            t
            for t in (
                [scan_task, _recovery_retry_task]
                + tasks
                + chat_tasks
                + list(small_tasks)
            )
            if t is not None
        ]
        for task in pending:
            task.cancel()
        if pending:
            try:
                app.loop.run_until_complete(
                    asyncio.gather(*pending, return_exceptions=True)
                )
            except Exception as exc:
                logger.warning(f"Error awaiting cancelled tasks: {exc}")
        if app.bot_token:
            try:
                app.loop.run_until_complete(stop_download_bot())
            except Exception as exc:
                logger.warning(f"Failed to stop download bot cleanly: {exc}")
        try:
            app.loop.run_until_complete(stop_server(client))
        except Exception as exc:
            logger.warning(f"Failed to stop Telegram client cleanly: {exc}")
        _shutdown_db_write_executor(wait=True)
        try:
            state_db.close_db()
        except Exception as exc:
            logger.warning(f"Failed to close state database cleanly: {exc}")
        logger.info(_t("Stopped!"))
        logger.info(f"{_t('update config')}......")
        try:
            app.update_config()
        except Exception as exc:
            logger.warning(f"Failed to update config during shutdown: {exc}")
        try:
            app.executor.shutdown(wait=False)
        except Exception:
            pass
        fast_transport.shutdown_proxy_connect_executor(wait=False)
        fast_download.shutdown_crypto_executor()
        _upload_queue = None
        _pending_uploads = 0
        logger.success(
            f"{_t('Updated last read message_id to config file')},"
            f"{_t('total download')} {app.total_download_task}, "
            f"{_t('total upload file')} "
            f"{app.cloud_drive_config.total_upload_success_file_count}"
        )
        try:
            check_for_updates(app.proxy)
        except Exception as exc:
            logger.warning(f"Failed to check for updates: {exc}")
        try:
            if (
                app.loop is not None
                and app.loop.is_closed() is False
                and app.loop.is_running() is False
            ):
                leftover = [
                    task for task in asyncio.all_tasks(app.loop) if not task.done()
                ]
                for task in leftover:
                    task.cancel()
                if leftover:
                    app.loop.run_until_complete(
                        asyncio.gather(*leftover, return_exceptions=True)
                    )
                app.loop.run_until_complete(app.loop.shutdown_asyncgens())
                app.loop.close()
        except Exception:
            pass


if __name__ == "__main__":
    if _check_config():
        main()
