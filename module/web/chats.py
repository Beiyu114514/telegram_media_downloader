"""Chat configuration CRUD, validation, and runtime control service."""

import asyncio
import re
import threading
from contextlib import nullcontext
from datetime import datetime
from typing import Any, Callable, Dict, Optional, Tuple, Union, cast

from module import task_hub, task_store
from module.filter import Filter
from utils.format import extract_info_from_link, replace_date_time
from utils.meta_data import MetaData

MAX_CHAT_ID_LENGTH = 256
MAX_FILTER_LENGTH = 2000
MAX_TOPIC_TITLE_LENGTH = 200
MAX_MESSAGE_ID = (1 << 63) - 1

_NUMERIC_ID_RE = re.compile(r"^-?\d+$")
_USERNAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]{2,63}$")
_TELEGRAM_HOST_PREFIX_RE = re.compile(
    r"^(?:t\.me|telegram\.me|telegram\.dog)/", re.IGNORECASE
)
_INVITE_PATH_RE = re.compile(r"^/(?:\+|joinchat(?:/|$))", re.IGNORECASE)

_ALLOWED_FIELDS = (
    "chat_id",
    "last_read_message_id",
    "download_filter",
    "topic_title",
    "upload_telegram_chat_id",
)
_CREATE_ALLOWED_FIELDS = _ALLOWED_FIELDS + ("start_now",)


class ChatValidationError(Exception):
    """Raised when submitted chat configuration values are invalid."""

    def __init__(self, fields: Dict[str, str]):
        super().__init__("invalid chat configuration")
        self.fields = fields


class ChatNotFoundError(Exception):
    """Raised when the referenced chat configuration key does not exist."""


class ClientNotReadyError(Exception):
    """Raised when a Telegram client action is requested before startup finishes."""


def _is_valid_utf8(text: str) -> bool:
    """Return True when text can be encoded as valid UTF-8."""
    try:
        text.encode("utf-8")
        return True
    except UnicodeEncodeError:
        return False


def _build_validation_filter() -> Filter:
    """Create a Filter seeded with typed sample values for all MetaData fields."""
    validator = Filter()
    validator.set_meta_data(
        MetaData(
            message_date=cast(Any, datetime(2022, 8, 5, 14, 35, 12)),
            message_id=0,
            message_caption="",
            media_file_size=0,
            media_width=0,
            media_height=0,
            media_file_name="",
            media_duration=0,
            media_type="video",
            file_extension="mp4",
            sender_id=0,
            sender_name="",
            reply_to_message_id=0,
            message_thread_id=0,
        )
    )
    return validator


_FILTER_VALIDATOR = _build_validation_filter()
_FILTER_LOCK = threading.Lock()


def _parse_telegram_link(
    cleaned: str, field: str, errors: Dict[str, str]
) -> Optional[Union[int, str]]:
    """Extract a chat id or username from a Telegram link, rejecting invite URLs."""
    candidate = (
        f"https://{cleaned}" if _TELEGRAM_HOST_PREFIX_RE.match(cleaned) else cleaned
    )
    path_part = candidate.split("://", 1)[1]
    slash_idx = path_part.find("/")
    if slash_idx != -1 and _INVITE_PATH_RE.match(path_part[slash_idx:]):
        errors[field] = (
            "invite links are not supported; "
            "use a numeric id, @username, or chat link"
        )
        return None
    link = extract_info_from_link(candidate)
    if link.group_id is None:
        errors[field] = "invalid Telegram link"
        return None
    return link.group_id


def normalize_chat_id(  # pylint: disable=too-many-return-statements
    value: Any,
    field: str,
    errors: Dict[str, str],
    *,
    required: bool = True,
) -> Optional[Union[int, str]]:
    """Validate and normalize a Telegram chat id, @username, me/self, or t.me link."""
    if value is None:
        if required:
            errors[field] = "must not be empty"
        return None
    if isinstance(value, bool):
        errors[field] = "must be a chat id, username, or t.me link"
        return None
    if isinstance(value, int):
        if value == 0:
            errors[field] = "must not be 0"
            return None
        return value
    if not isinstance(value, str):
        errors[field] = "must be a string or integer"
        return None

    cleaned = value.strip()
    if not cleaned:
        if required:
            errors[field] = "must not be empty"
        return None
    if len(cleaned) > MAX_CHAT_ID_LENGTH:
        errors[field] = f"must be at most {MAX_CHAT_ID_LENGTH} characters"
        return None
    if "\x00" in cleaned or "\n" in cleaned or "\r" in cleaned:
        errors[field] = "must not contain control characters or newlines"
        return None
    if not _is_valid_utf8(cleaned):
        errors[field] = "must be valid UTF-8 text"
        return None

    if _NUMERIC_ID_RE.match(cleaned):
        parsed_int = int(cleaned)
        if parsed_int == 0:
            errors[field] = "must not be 0"
            return None
        return parsed_int

    lowered = cleaned.lower()
    if lowered in ("me", "self"):
        return lowered

    if _TELEGRAM_HOST_PREFIX_RE.match(cleaned) or cleaned.startswith(
        ("http://", "https://")
    ):
        return _parse_telegram_link(cleaned, field, errors)

    username = cleaned[1:] if cleaned.startswith("@") else cleaned
    if _USERNAME_RE.match(username):
        return username

    errors[field] = "must be a numeric id, @username, me/self, or t.me link"
    return None


def _validate_last_read_message_id(value: Any, errors: Dict[str, str]) -> Optional[int]:
    """Validate last_read_message_id as a non-negative 64-bit integer."""
    if value is None:
        return 0
    if isinstance(value, bool) or not isinstance(value, int):
        errors["last_read_message_id"] = "must be an integer"
        return None
    if value < 0 or value > MAX_MESSAGE_ID:
        errors["last_read_message_id"] = f"must be between 0 and {MAX_MESSAGE_ID}"
        return None
    return value


def _validate_download_filter(value: Any, errors: Dict[str, str]) -> Optional[str]:
    """Validate and date-normalize a download filter expression."""
    if value is None:
        return ""
    if not isinstance(value, str):
        errors["download_filter"] = "must be a string"
        return None
    cleaned = value.strip()
    if not cleaned:
        return ""
    if len(cleaned) > MAX_FILTER_LENGTH:
        errors["download_filter"] = f"must be at most {MAX_FILTER_LENGTH} characters"
        return None
    if "\x00" in cleaned or "\n" in cleaned or "\r" in cleaned:
        errors["download_filter"] = "must not contain control characters or newlines"
        return None
    if not _is_valid_utf8(cleaned):
        errors["download_filter"] = "must be valid UTF-8 text"
        return None

    normalized = replace_date_time(cleaned)
    with _FILTER_LOCK:
        ok, err = _FILTER_VALIDATOR.check_filter(normalized)
    if not ok:
        errors["download_filter"] = err or "invalid filter expression"
        return None
    return normalized


def validate_download_filter(value: Any) -> Tuple[Optional[str], Optional[str]]:
    """Public thread-safe filter validation returning (normalized, error)."""
    errors: Dict[str, str] = {}
    normalized = _validate_download_filter(value, errors)
    if "download_filter" in errors:
        return None, errors["download_filter"]
    return normalized or "", None


def _validate_topic_title(value: Any, errors: Dict[str, str]) -> Optional[str]:
    """Validate an optional forum topic subfolder name."""
    if value is None:
        return None
    if not isinstance(value, str):
        errors["topic_title"] = "must be a string"
        return None
    cleaned = value.strip()
    if not cleaned:
        return None
    if len(cleaned) > MAX_TOPIC_TITLE_LENGTH:
        errors["topic_title"] = f"must be at most {MAX_TOPIC_TITLE_LENGTH} characters"
        return None
    if "\x00" in cleaned or "\n" in cleaned or "\r" in cleaned:
        errors["topic_title"] = "must not contain control characters or newlines"
        return None
    if not _is_valid_utf8(cleaned):
        errors["topic_title"] = "must be valid UTF-8 text"
        return None
    if "/" in cleaned or "\\" in cleaned or cleaned in (".", ".."):
        errors["topic_title"] = "must not contain path separators"
        return None
    return cleaned


def _validate_payload(
    payload: dict, *, creating: bool
) -> Tuple[Dict[str, Any], Dict[str, str], bool]:
    """Validate a chat create or update payload and return normalized values."""
    if not isinstance(payload, dict):
        raise ChatValidationError({"payload": "must be an object"})

    allowed = set(_CREATE_ALLOWED_FIELDS if creating else _ALLOWED_FIELDS)
    unknown = sorted(set(payload.keys()) - allowed)
    if unknown:
        raise ChatValidationError({key: "unknown field" for key in unknown})

    errors: Dict[str, str] = {}
    normalized: Dict[str, Any] = {}
    start_now = False

    if creating or "chat_id" in payload:
        chat_id = normalize_chat_id(payload.get("chat_id"), "chat_id", errors)
        if chat_id is not None:
            normalized["chat_id"] = chat_id

    if creating or "last_read_message_id" in payload:
        raw_last_id = payload.get("last_read_message_id", 0 if creating else None)
        if not creating and raw_last_id is None:
            errors["last_read_message_id"] = "must be an integer"
        else:
            last_id = _validate_last_read_message_id(raw_last_id, errors)
            if last_id is not None:
                normalized["last_read_message_id"] = last_id

    if "download_filter" in payload:
        filter_value = _validate_download_filter(payload["download_filter"], errors)
        if filter_value is not None:
            normalized["download_filter"] = filter_value
    elif creating:
        normalized["download_filter"] = ""

    if "topic_title" in payload:
        topic_value = _validate_topic_title(payload["topic_title"], errors)
        if "topic_title" not in errors:
            normalized["topic_title"] = topic_value
    elif creating:
        normalized["topic_title"] = None

    if "upload_telegram_chat_id" in payload:
        raw_upload = payload["upload_telegram_chat_id"]
        if raw_upload is None or (
            isinstance(raw_upload, str) and not raw_upload.strip()
        ):
            normalized["upload_telegram_chat_id"] = None
        else:
            upload_id = normalize_chat_id(
                raw_upload, "upload_telegram_chat_id", errors, required=False
            )
            if "upload_telegram_chat_id" not in errors:
                normalized["upload_telegram_chat_id"] = upload_id
    elif creating:
        normalized["upload_telegram_chat_id"] = None

    if creating and "start_now" in payload:
        raw_start = payload["start_now"]
        if not isinstance(raw_start, bool):
            errors["start_now"] = "must be a boolean"
        else:
            start_now = raw_start

    return normalized, errors, start_now


def _task_is_active(scan_task: Any) -> bool:
    """Return True when scan_task looks like an unfinished async task."""
    return (
        scan_task is not None
        and callable(getattr(scan_task, "done", None))
        and not scan_task.done()
    )


def _chat_status(cfg: Any) -> str:
    """Compute a stable display status string for a ChatDownloadConfig."""
    node = getattr(cfg, "node", None)
    stopped = bool(getattr(node, "is_stop_transmission", False))
    last_error = bool(getattr(cfg, "last_error", ""))
    active = _task_is_active(getattr(cfg, "scan_task", None))
    need_check = bool(getattr(cfg, "need_check", False))
    total_task = int(getattr(cfg, "total_task", 0) or 0)
    finish_task = int(getattr(cfg, "finish_task", 0) or 0)

    if active and stopped:
        return "stopping"
    if active:
        return "running"
    if stopped or last_error:
        return "stopped"
    if need_check:
        if finish_task < total_task:
            return "running"
        return "completed"
    return "idle"


def _build_chat_item(config_key: Any, cfg: Any) -> dict:
    """Convert a ChatDownloadConfig into its JSON API representation."""
    raw_chat_id = getattr(cfg, "chat_id", None)
    chat_id = config_key if raw_chat_id is None else raw_chat_id
    upload_id = getattr(cfg, "upload_telegram_chat_id", None)
    retry_ids = getattr(cfg, "ids_to_retry", None) or []
    return {
        "key": str(config_key),
        "chat_id": str(chat_id),
        "last_read_message_id": int(getattr(cfg, "last_read_message_id", 0) or 0),
        "download_filter": str(getattr(cfg, "download_filter", "") or ""),
        "topic_title": str(getattr(cfg, "topic_title", "") or ""),
        "upload_telegram_chat_id": "" if upload_id is None else str(upload_id),
        "total_task": int(getattr(cfg, "total_task", 0) or 0),
        "finish_task": int(getattr(cfg, "finish_task", 0) or 0),
        "retry_count": len(retry_ids),
        "last_error": str(getattr(cfg, "last_error", "") or ""),
        "status": _chat_status(cfg),
    }


def _client_ready(application: Any) -> bool:
    """Return True when the live Telegram client start hook is registered."""
    return callable(getattr(application, "chat_starter", None))


def _list_chats_unlocked(application: Any) -> dict:
    """Build the chat list payload assuming config_lock is already held."""
    configs = getattr(application, "chat_download_config", None) or {}
    return {
        "items": [_build_chat_item(key, cfg) for key, cfg in list(configs.items())],
        "client_ready": _client_ready(application),
    }


def list_chats(application: Any) -> dict:
    """Return all configured chats with live status."""
    app_lock = getattr(application, "config_lock", None)
    with app_lock if app_lock is not None else nullcontext():
        return _list_chats_unlocked(application)


def _run_on_loop(application: Any, func: Callable[[], dict]) -> dict:
    """Execute a state mutation/control call on the application event loop."""
    loop = getattr(application, "loop", None)
    if loop is not None and loop.is_running():

        async def _coro():
            return func()

        future = asyncio.run_coroutine_threadsafe(_coro(), loop)
        try:
            return cast(dict, future.result(timeout=30))
        except TimeoutError:
            future.cancel()
            raise
    return func()


def _stop_runtime_chat(application: Any, cfg: Any, *, deleted: bool = False) -> None:
    """Stop a chat's active TaskNode and cancel its scan task if present."""
    node = getattr(cfg, "node", None)
    if deleted and node is not None:
        # pylint: disable=protected-access
        node._config_deleted = True
    stopper = getattr(application, "chat_stopper", None)
    if callable(stopper):
        stopper(cfg)
        return
    if node is not None and callable(getattr(node, "stop_transmission", None)):
        node.stop_transmission()
    scan_task = getattr(cfg, "scan_task", None)
    cancel = getattr(scan_task, "cancel", None)
    if scan_task is not None and _task_is_active(scan_task) and callable(cancel):
        cancel()


def _start_runtime_chat(application: Any, config_key: Any, cfg: Any) -> None:
    """Schedule scanning for a configured chat on the running Telegram client."""
    starter = getattr(application, "chat_starter", None)
    if not callable(starter):
        raise ClientNotReadyError("telegram client is not ready")
    starter(config_key, cfg)


def create_chat(application: Any, payload: dict) -> dict:
    """Validate, persist, and optionally start a new chat configuration."""
    normalized, errors, start_now = _validate_payload(payload, creating=True)
    if errors:
        raise ChatValidationError(errors)

    def _op() -> dict:
        new_key, new_cfg = application.add_chat_config(normalized)
        started = False
        if start_now and _client_ready(application):
            _start_runtime_chat(application, new_key, new_cfg)
            started = True
        response = _list_chats_unlocked(application)
        response["item"] = _build_chat_item(new_key, new_cfg)
        response["started"] = started
        return response

    return _run_on_loop(application, _op)


def update_chat(application: Any, chat_key: str, payload: dict) -> dict:
    """Validate and update an existing chat configuration."""
    if not payload:
        app_lock = getattr(application, "config_lock", None)
        with app_lock if app_lock is not None else nullcontext():
            existing_key = application.find_chat_config_key(chat_key)
            if existing_key is None:
                raise ChatNotFoundError(chat_key)
            cfg = application.chat_download_config[existing_key]
            response = _list_chats_unlocked(application)
            response["item"] = _build_chat_item(existing_key, cfg)
            return response

    normalized, errors, _ = _validate_payload(payload, creating=False)
    if errors:
        raise ChatValidationError(errors)

    def _op() -> dict:
        cleared_tasks = 0
        update_with_reindex = getattr(
            application, "update_chat_config_with_reindex", None
        )
        try:
            if callable(update_with_reindex):
                (
                    new_key,
                    cfg,
                    previous_cfg,
                    old_key,
                    key_remap,
                    prev_chat_orphaned,
                ) = update_with_reindex(chat_key, normalized)
            else:
                new_key, cfg, previous_cfg = application.update_chat_config(
                    chat_key, normalized
                )
                old_key = str(chat_key)
                key_remap = {}
                prev_chat_orphaned = False
        except KeyError as exc:
            raise ChatNotFoundError(chat_key) from exc
        if previous_cfg is not None:
            _stop_runtime_chat(application, previous_cfg, deleted=True)
            cleared_tasks = task_hub.cleanup_config_tasks(
                getattr(previous_cfg, "config_key", None) or old_key,
                getattr(previous_cfg, "chat_id", None),
                match_legacy_chat_id=prev_chat_orphaned and "#" not in str(old_key),
                node=getattr(previous_cfg, "node", None),
            )
            if key_remap:
                task_store.reindex_config_keys(key_remap)
        response = _list_chats_unlocked(application)
        response["item"] = _build_chat_item(new_key, cfg)
        if cleared_tasks:
            response["cleared_tasks"] = cleared_tasks
        return response

    return _run_on_loop(application, _op)


def delete_chat(application: Any, chat_key: str) -> dict:
    """Remove an existing chat configuration, stop it, and clean up its tasks."""

    def _op() -> dict:
        remove_with_reindex = getattr(
            application, "remove_chat_config_with_reindex", None
        )
        try:
            if callable(remove_with_reindex):
                removed_cfg, removed_key, key_remap, has_same_chat = (
                    remove_with_reindex(chat_key)
                )
            else:
                removed_cfg = application.remove_chat_config(chat_key)
                removed_key = str(chat_key)
                key_remap = {}
                has_same_chat = False
        except KeyError as exc:
            raise ChatNotFoundError(chat_key) from exc
        cleared_tasks = 0
        if removed_cfg is not None:
            _stop_runtime_chat(application, removed_cfg, deleted=True)
            cleared_tasks = task_hub.cleanup_config_tasks(
                removed_key,
                getattr(removed_cfg, "chat_id", None),
                match_legacy_chat_id=not has_same_chat and "#" not in str(removed_key),
                node=getattr(removed_cfg, "node", None),
            )
            if key_remap:
                task_store.reindex_config_keys(key_remap)
        response = _list_chats_unlocked(application)
        response["deleted"] = str(chat_key)
        response["cleared_tasks"] = cleared_tasks
        return response

    return _run_on_loop(application, _op)


def start_chat(application: Any, chat_key: str) -> dict:
    """Start scanning a configured chat on demand."""

    def _op() -> dict:
        app_lock = getattr(application, "config_lock", None)
        with app_lock if app_lock is not None else nullcontext():
            resolved_key = application.find_chat_config_key(chat_key)
            if resolved_key is None:
                raise ChatNotFoundError(chat_key)
            cfg = application.chat_download_config[resolved_key]
        _start_runtime_chat(application, resolved_key, cfg)
        response = _list_chats_unlocked(application)
        response["item"] = _build_chat_item(resolved_key, cfg)
        return response

    return _run_on_loop(application, _op)


def stop_chat(application: Any, chat_key: str) -> dict:
    """Stop an active scan/download for a configured chat."""

    def _op() -> dict:
        app_lock = getattr(application, "config_lock", None)
        with app_lock if app_lock is not None else nullcontext():
            resolved_key = application.find_chat_config_key(chat_key)
            if resolved_key is None:
                raise ChatNotFoundError(chat_key)
            cfg = application.chat_download_config[resolved_key]
        _stop_runtime_chat(application, cfg)
        response = _list_chats_unlocked(application)
        response["item"] = _build_chat_item(resolved_key, cfg)
        return response

    return _run_on_loop(application, _op)
