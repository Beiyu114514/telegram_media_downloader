"""Configuration read/write service for the web UI.

Only whitelisted, user-facing download settings can be changed. Sensitive
fields (Telegram credentials and the web password) are returned masked.
"""

import asyncio
import copy
import os
import threading
from contextlib import nullcontext
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional, Set, Tuple, cast

import utils
from module import fast_download
from module.ad_filter import AdFilterPolicy, validate_ad_filter_policy
from module.media_filter import MediaFilterPolicy, validate_media_filter_policy
from module.speed_limiter import set_global_speed_limit_kbps

MEDIA_TYPE_OPTIONS = [
    "audio",
    "document",
    "photo",
    "video",
    "voice",
    "video_note",
    "animation",
    "sticker",
    "new_chat_photo",
]
FILE_PATH_PREFIX_OPTIONS = ["chat_title", "media_datetime", "media_type"]
FILE_NAME_PREFIX_OPTIONS = ["message_id", "file_name", "caption"]

WRITABLE_FIELDS = (
    "save_path",
    "media_types",
    "file_path_prefix",
    "file_name_prefix",
    "file_name_prefix_split",
    "hide_file_name",
    "enable_download_txt",
    "date_format",
    "max_download_task",
    "max_concurrent_chats",
    "max_concurrent_transmissions",
    "download_speed_limit",
    "dc_pool_size_cap",
    "pipeline_depth",
    "transport_flood_base_delay",
    "transport_flood_max_delay",
    "download_byte_budget_mb",
    "download_small_bucket",
    "download_pacing_ms",
    "filter_advertisement_list",
    "replace_advertisement_list",
    "ad_filter",
    "default_media_filter",
    "dedup_enabled",
    "re_download_if_deleted",
)

RESTART_FIELDS = {
    "max_download_task",
    "max_concurrent_chats",
    "max_concurrent_transmissions",
}

_FIELD_ATTRS = {
    "save_path": "save_path",
    "media_types": "media_types",
    "file_path_prefix": "file_path_prefix",
    "file_name_prefix": "file_name_prefix",
    "file_name_prefix_split": "file_name_prefix_split",
    "hide_file_name": "hide_file_name",
    "enable_download_txt": "enable_download_txt",
    "date_format": "date_format",
    "max_download_task": "max_download_task",
    "max_concurrent_chats": "max_concurrent_chats",
    "max_concurrent_transmissions": "max_concurrent_transmissions",
    "download_speed_limit": "download_speed_limit",
    "dc_pool_size_cap": "dc_pool_size_cap",
    "pipeline_depth": "pipeline_depth",
    "transport_flood_base_delay": "transport_flood_base_delay",
    "transport_flood_max_delay": "transport_flood_max_delay",
    "download_byte_budget_mb": "download_byte_budget_mb",
    "download_small_bucket": "download_small_bucket",
    "download_pacing_ms": "download_pacing_ms",
    "filter_advertisement_list": "filter_advertisement_list",
    "replace_advertisement_list": "replace_advertisement_list",
    "ad_filter": "ad_filter",
    "default_media_filter": "default_media_filter",
    "dedup_enabled": "dedup_enabled",
    "re_download_if_deleted": "re_download_if_deleted",
}

_SAFE_STRFTIME_DIRECTIVES = set("YymdHMSbBaAjUWwVG%")
_MISSING = object()
_config_lock = threading.RLock()


class ConfigValidationError(Exception):
    """Raised when submitted configuration values are invalid."""

    def __init__(self, fields: Dict[str, str]):
        super().__init__("invalid configuration values")
        self.fields = fields


def _as_list(value) -> List[str]:
    """Return a JSON-friendly list of strings."""
    if not value:
        return []
    return [str(item) for item in value]


def _mask_secret(value) -> dict:
    """Describe a sensitive value without exposing it."""
    configured = bool(str(value or "").strip())
    return {
        "configured": configured,
        "masked": "••••••••" if configured else "",
    }


def _runtime_info(application) -> dict:
    """Read-only runtime information that needs a restart or file edit."""
    language = getattr(getattr(application, "language", None), "name", None)
    cloud_drive = getattr(application, "cloud_drive_config", None)
    raw_port = getattr(application, "web_port", 0) or 0
    try:
        web_port = int(raw_port)
    except (TypeError, ValueError):
        web_port = 0
    return {
        "version": utils.__version__,
        "web_host": str(getattr(application, "web_host", "")),
        "web_port": web_port,
        "language": str(language or getattr(application, "language", "")),
        "upload_drive_enabled": bool(getattr(cloud_drive, "enable_upload_file", False)),
    }


def _build_config_unlocked(application) -> dict:
    """Build the config payload assuming the caller holds config_lock."""
    values = {
        "save_path": str(getattr(application, "save_path", "") or ""),
        "media_types": _as_list(getattr(application, "media_types", None)),
        "file_path_prefix": _as_list(getattr(application, "file_path_prefix", None)),
        "file_name_prefix": _as_list(getattr(application, "file_name_prefix", None)),
        "file_name_prefix_split": str(
            getattr(application, "file_name_prefix_split", "") or ""
        ),
        "hide_file_name": bool(getattr(application, "hide_file_name", False)),
        "enable_download_txt": bool(getattr(application, "enable_download_txt", False)),
        "date_format": str(getattr(application, "date_format", "") or ""),
        "max_download_task": int(getattr(application, "max_download_task", 0) or 0),
        "max_concurrent_chats": int(
            getattr(application, "max_concurrent_chats", 0) or 0
        ),
        "max_concurrent_transmissions": int(
            getattr(application, "max_concurrent_transmissions", 0)
            or max(int(getattr(application, "max_download_task", 1) or 1), 1) * 5
        ),
        "download_speed_limit": int(
            getattr(application, "download_speed_limit", 0) or 0
        ),
        "dc_pool_size_cap": int(
            getattr(application, "dc_pool_size_cap", fast_download.MAX_DC_POOL_SIZE)
            or fast_download.MAX_DC_POOL_SIZE
        ),
        "pipeline_depth": int(
            getattr(application, "pipeline_depth", fast_download.DEFAULT_PIPELINE_DEPTH)
            or fast_download.DEFAULT_PIPELINE_DEPTH
        ),
        "transport_flood_base_delay": int(
            getattr(
                application,
                "transport_flood_base_delay",
                int(fast_download.TRANSPORT_FLOOD_BASE_DELAY),
            )
            or int(fast_download.TRANSPORT_FLOOD_BASE_DELAY)
        ),
        "transport_flood_max_delay": int(
            getattr(
                application,
                "transport_flood_max_delay",
                int(fast_download.TRANSPORT_FLOOD_MAX_DELAY),
            )
            or int(fast_download.TRANSPORT_FLOOD_MAX_DELAY)
        ),
        "download_byte_budget_mb": int(
            getattr(application, "download_byte_budget_mb", 0) or 0
        ),
        "download_small_bucket": bool(
            getattr(application, "download_small_bucket", True)
        ),
        "download_pacing_ms": int(getattr(application, "download_pacing_ms", 0) or 0),
        "filter_advertisement_list": _as_list(
            getattr(application, "filter_advertisement_list", None)
        ),
        "replace_advertisement_list": _as_list(
            getattr(application, "replace_advertisement_list", None)
        ),
        "ad_filter": AdFilterPolicy.from_dict(
            getattr(application, "ad_filter", None)
        ).to_dict(),
        "default_media_filter": MediaFilterPolicy.from_dict(
            getattr(application, "default_media_filter", None)
        ).to_dict(),
        "dedup_enabled": bool(getattr(application, "dedup_enabled", True)),
        "re_download_if_deleted": bool(
            getattr(application, "re_download_if_deleted", False)
        ),
    }

    secrets = {
        "api_id": _mask_secret(getattr(application, "api_id", "")),
        "api_hash": _mask_secret(getattr(application, "api_hash", "")),
        "bot_token": _mask_secret(getattr(application, "bot_token", "")),
        "web_login_secret": _mask_secret(getattr(application, "web_login_secret", "")),
    }

    return {
        "values": values,
        "secrets": secrets,
        "runtime": _runtime_info(application),
        "options": {
            "media_types": MEDIA_TYPE_OPTIONS,
            "file_path_prefix": FILE_PATH_PREFIX_OPTIONS,
            "file_name_prefix": FILE_NAME_PREFIX_OPTIONS,
        },
    }


def build_config(application) -> dict:
    """Build the GET/PATCH response payload from live application state."""
    app_lock = getattr(application, "config_lock", None)
    with app_lock if app_lock is not None else nullcontext():
        return _build_config_unlocked(application)


def _is_valid_utf8(text: str) -> bool:
    """Return True when text can be encoded as valid UTF-8."""
    try:
        text.encode("utf-8")
        return True
    except UnicodeEncodeError:
        return False


def _validate_string(
    field: str,
    value,
    errors: Dict[str, str],
    *,
    required: bool = True,
    max_length: int = 4096,
    allow_newlines: bool = False,
    strip: bool = True,
) -> Optional[str]:
    """Validate an optional/required plain string field."""
    if not isinstance(value, str):
        errors[field] = "must be a string"
        return None
    cleaned = value.strip() if strip else value
    if required and not cleaned:
        errors[field] = "must not be empty"
        return None
    if len(cleaned) > max_length:
        errors[field] = f"must be at most {max_length} characters"
        return None
    if "\x00" in cleaned:
        errors[field] = "must not contain null bytes"
        return None
    if not _is_valid_utf8(cleaned):
        errors[field] = "must be valid UTF-8 text"
        return None
    if not allow_newlines and ("\n" in cleaned or "\r" in cleaned):
        errors[field] = "must not contain newlines"
        return None
    return cleaned


def _is_same_or_inside(path: str, parent: str) -> bool:
    """Return True when ``path`` equals ``parent`` or sits beneath ``parent``."""
    try:
        return os.path.commonpath([path, parent]) == parent
    except ValueError:
        return False


def _validate_save_path(value: str, errors: Dict[str, str]) -> Optional[str]:
    """Reject traversal, option prefixes, app internals, and sensitive host dirs."""
    if value.startswith("-"):
        errors["save_path"] = "must not start with '-'"
        return None
    parts = [p for p in value.replace("\\", "/").split("/") if p]
    if ".." in parts:
        errors["save_path"] = "must not contain '..' path segments"
        return None
    if os.path.exists(value) and not os.path.isdir(value):
        errors["save_path"] = "must not point to an existing file"
        return None

    app_root = os.path.realpath(
        os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    )
    resolved = os.path.realpath(value)

    # Reject the application root itself and any ancestor directory (e.g. "/" or "$HOME").
    if resolved == app_root or _is_same_or_inside(app_root, resolved):
        errors["save_path"] = "must not point to the application root or an ancestor"
        return None

    forbidden_app_dirs = [
        os.path.join(app_root, name)
        for name in (
            "sessions",
            "module",
            "utils",
            "log",
            "rclone",
            "web-ui",
            "tests",
            ".git",
            ".github",
        )
    ]
    for target in forbidden_app_dirs:
        if _is_same_or_inside(resolved, os.path.realpath(target)):
            errors["save_path"] = "must not point to a sensitive application directory"
            return None

    sensitive_host_dirs = [
        "/etc",
        "/bin",
        "/sbin",
        "/usr",
        "/proc",
        "/sys",
        "/boot",
        "/dev",
        "/lib",
        "/lib64",
        "/run",
        "/var/run",
        os.path.expanduser("~/.ssh"),
        os.path.expanduser("~/.gnupg"),
        os.path.expanduser("~/.aws"),
        os.path.expanduser("~/.kube"),
        os.path.expanduser("~/.config/rclone"),
    ]
    for target in sensitive_host_dirs:
        if not target:
            continue
        real_target = os.path.realpath(target)
        if _is_same_or_inside(resolved, real_target):
            errors["save_path"] = "must not point to a sensitive system directory"
            return None

    raw_allowed = (os.environ.get("TMD_ALLOWED_SAVE_ROOTS") or "").strip()
    if raw_allowed:
        allowed_roots = [
            os.path.realpath(entry.strip())
            for entry in raw_allowed.split(os.pathsep)
            if entry.strip()
        ]
        if allowed_roots and not any(
            _is_same_or_inside(resolved, root) for root in allowed_roots
        ):
            errors["save_path"] = (
                "must be located inside an allowed save root directory"
            )
            return None
    return value


def _validate_date_format(value: str, errors: Dict[str, str]) -> Optional[str]:
    """Validate date_format against path separators and unsafe strftime directives."""
    if "/" in value or "\\" in value or ".." in value:
        errors["date_format"] = "must not contain path separators"
        return None
    # Disallow dangling '%' and non-allowlisted directives (no width modifiers).
    idx = 0
    while idx < len(value):
        if value[idx] == "%":
            if idx + 1 >= len(value) or value[idx + 1] not in _SAFE_STRFTIME_DIRECTIVES:
                errors["date_format"] = "contains unsupported date format directive"
                return None
            idx += 2
        else:
            idx += 1
    try:
        rendered = datetime.now().strftime(value)
    except (ValueError, TypeError):
        errors["date_format"] = "is not a valid date format"
        return None
    if (
        not rendered
        or rendered in (".", "..")
        or any(sep in rendered for sep in ("/", "\\", "..", "\x00", "\n", "\r"))
    ):
        errors["date_format"] = "must not render path separators or control characters"
        return None
    return value


def _validate_bool(field: str, value, errors: Dict[str, str]) -> Optional[bool]:
    """Validate a strict boolean field."""
    if not isinstance(value, bool):
        errors[field] = "must be a boolean"
        return None
    return value


def _validate_int(
    field: str,
    value,
    errors: Dict[str, str],
    *,
    minimum: int,
    maximum: int,
) -> Optional[int]:
    """Validate a strict integer range."""
    if isinstance(value, bool) or not isinstance(value, int):
        errors[field] = "must be an integer"
        return None
    if value < minimum or value > maximum:
        errors[field] = f"must be between {minimum} and {maximum}"
        return None
    return value


# pylint: disable=too-many-return-statements
def _validate_string_list(
    field: str,
    value,
    errors: Dict[str, str],
    *,
    allowed: Optional[List[str]] = None,
    min_items: int = 0,
    max_items: int = 500,
    max_length: int = 500,
    drop_empty: bool = False,
) -> Optional[List[str]]:
    """Validate a list of strings, optionally restricted to allowed values."""
    if not isinstance(value, list):
        errors[field] = "must be a list of strings"
        return None
    if len(value) > max_items:
        errors[field] = f"must contain at most {max_items} items"
        return None

    result: List[str] = []
    seen: Set[str] = set()
    for item in value:
        if not isinstance(item, str):
            errors[field] = "must contain only strings"
            return None
        cleaned = item.strip()
        if not cleaned:
            if drop_empty:
                continue
            errors[field] = "must not contain empty strings"
            return None
        if "\x00" in cleaned:
            errors[field] = "must not contain null bytes"
            return None
        if not _is_valid_utf8(cleaned):
            errors[field] = "must contain valid UTF-8 strings"
            return None
        if len(cleaned) > max_length:
            errors[field] = f"items must be at most {max_length} characters"
            return None
        if allowed is not None and cleaned not in allowed:
            errors[field] = f"unsupported value: {cleaned}"
            return None
        if cleaned in seen:
            errors[field] = f"duplicate value: {cleaned}"
            return None
        seen.add(cleaned)
        result.append(cleaned)

    if len(result) < min_items:
        errors[field] = f"requires at least {min_items} item(s)"
        return None
    return result


# pylint: disable=too-many-locals,too-many-branches,too-many-statements
def _validate_values(values: dict) -> Tuple[Dict[str, Any], Dict[str, str]]:
    """Validate and normalize a partial values payload."""
    if not isinstance(values, dict):
        raise ConfigValidationError({"values": "must be an object"})

    errors: Dict[str, str] = {}
    normalized: Dict[str, Any] = {}

    unknown = sorted(set(values.keys()) - set(WRITABLE_FIELDS))
    if unknown:
        raise ConfigValidationError(
            {key: "unknown or read-only field" for key in unknown}
        )

    if "save_path" in values:
        save_path_value = _validate_string("save_path", values["save_path"], errors)
        if save_path_value is not None:
            safe_path = _validate_save_path(save_path_value, errors)
            if safe_path is not None:
                normalized["save_path"] = safe_path

    if "media_types" in values:
        media_types_value = _validate_string_list(
            "media_types",
            values["media_types"],
            errors,
            allowed=MEDIA_TYPE_OPTIONS,
            min_items=1,
            max_items=len(MEDIA_TYPE_OPTIONS),
        )
        if media_types_value is not None:
            normalized["media_types"] = media_types_value

    if "file_path_prefix" in values:
        file_path_prefix_value = _validate_string_list(
            "file_path_prefix",
            values["file_path_prefix"],
            errors,
            allowed=FILE_PATH_PREFIX_OPTIONS,
            max_items=len(FILE_PATH_PREFIX_OPTIONS),
        )
        if file_path_prefix_value is not None:
            normalized["file_path_prefix"] = file_path_prefix_value

    if "file_name_prefix" in values:
        file_name_prefix_value = _validate_string_list(
            "file_name_prefix",
            values["file_name_prefix"],
            errors,
            allowed=FILE_NAME_PREFIX_OPTIONS,
            min_items=1,
            max_items=len(FILE_NAME_PREFIX_OPTIONS),
        )
        if file_name_prefix_value is not None:
            normalized["file_name_prefix"] = file_name_prefix_value

    if "file_name_prefix_split" in values:
        split_value = _validate_string(
            "file_name_prefix_split",
            values["file_name_prefix_split"],
            errors,
            required=False,
            max_length=50,
            strip=False,
        )
        if split_value is not None:
            normalized["file_name_prefix_split"] = split_value

    for bool_field in (
        "hide_file_name",
        "enable_download_txt",
        "dedup_enabled",
        "re_download_if_deleted",
        "download_small_bucket",
    ):
        if bool_field in values:
            bool_value = _validate_bool(bool_field, values[bool_field], errors)
            if bool_value is not None:
                normalized[bool_field] = bool_value

    if "date_format" in values:
        date_value = _validate_string(
            "date_format",
            values["date_format"],
            errors,
            max_length=100,
        )
        if date_value is not None:
            valid_date = _validate_date_format(date_value, errors)
            if valid_date is not None:
                normalized["date_format"] = valid_date

    if "max_download_task" in values:
        max_download_value = _validate_int(
            "max_download_task",
            values["max_download_task"],
            errors,
            minimum=1,
            maximum=100,
        )
        if max_download_value is not None:
            normalized["max_download_task"] = max_download_value

    if "max_concurrent_chats" in values:
        max_chats_value = _validate_int(
            "max_concurrent_chats",
            values["max_concurrent_chats"],
            errors,
            minimum=0,
            maximum=1000,
        )
        if max_chats_value is not None:
            normalized["max_concurrent_chats"] = max_chats_value

    if "max_concurrent_transmissions" in values:
        max_trans_value = _validate_int(
            "max_concurrent_transmissions",
            values["max_concurrent_transmissions"],
            errors,
            minimum=1,
            maximum=500,
        )
        if max_trans_value is not None:
            normalized["max_concurrent_transmissions"] = max_trans_value

    if "download_speed_limit" in values:
        speed_limit_value = _validate_int(
            "download_speed_limit",
            values["download_speed_limit"],
            errors,
            minimum=0,
            maximum=1048576,
        )
        if speed_limit_value is not None:
            normalized["download_speed_limit"] = speed_limit_value

    for field, minimum, maximum in (
        ("dc_pool_size_cap", 1, fast_download.MAX_DC_POOL_SIZE),
        ("pipeline_depth", 1, fast_download.MAX_PIPELINE_DEPTH),
        ("transport_flood_base_delay", 1, 60),
        ("transport_flood_max_delay", 5, 600),
        ("download_byte_budget_mb", 0, fast_download.MAX_DOWNLOAD_BYTE_BUDGET_MB),
        ("download_pacing_ms", 0, 500),
    ):
        if field in values:
            val = _validate_int(
                field, values[field], errors, minimum=minimum, maximum=maximum
            )
            if val is not None:
                normalized[field] = val

    if (
        "transport_flood_base_delay" in normalized
        and "transport_flood_max_delay" in normalized
        and normalized["transport_flood_max_delay"]
        < normalized["transport_flood_base_delay"]
    ):
        errors["transport_flood_max_delay"] = (
            "must be greater than or equal to transport_flood_base_delay"
        )

    for list_field in (
        "filter_advertisement_list",
        "replace_advertisement_list",
    ):
        if list_field in values:
            list_value = _validate_string_list(
                list_field,
                values[list_field],
                errors,
                max_items=500,
                max_length=500,
                drop_empty=True,
            )
            if list_value is not None:
                normalized[list_field] = list_value

    if "ad_filter" in values:
        ad_norm, ad_errs = validate_ad_filter_policy(values["ad_filter"])
        if ad_errs:
            errors.update(ad_errs)
        else:
            normalized["ad_filter"] = ad_norm

    if "default_media_filter" in values:
        media_norm, media_errs = validate_media_filter_policy(
            values["default_media_filter"]
        )
        if media_errs:
            errors.update(media_errs)
        else:
            normalized["default_media_filter"] = media_norm

    return normalized, errors


def _apply_normalized(application, normalized: dict) -> dict:
    """Capture snapshot, apply validated values, and persist under config_lock."""
    app_lock = getattr(application, "config_lock", None)
    with app_lock if app_lock is not None else nullcontext():
        config_dict = getattr(application, "config", None)
        old_values = _build_config_unlocked(application)["values"]
        old_attributes = {}
        old_config_entries = {}
        for key in normalized:
            attr = _FIELD_ATTRS[key]
            old_attributes[key] = copy.deepcopy(getattr(application, attr, None))
            if isinstance(config_dict, dict):
                old_config_entries[key] = (
                    copy.deepcopy(config_dict[key]) if key in config_dict else _MISSING
                )

        if (
            "max_download_task" in normalized
            or "max_concurrent_transmissions" in normalized
        ):
            effective_tasks = int(
                normalized.get(
                    "max_download_task",
                    getattr(application, "max_download_task", 1) or 1,
                )
                or 1
            )
            current_trans = int(
                getattr(application, "max_concurrent_transmissions", 0)
                or effective_tasks * 5
            )
            effective_trans = int(
                normalized.get("max_concurrent_transmissions", current_trans) or 1
            )
            if effective_trans < effective_tasks:
                normalized["max_concurrent_transmissions"] = effective_tasks
        if (
            "transport_flood_base_delay" in normalized
            or "transport_flood_max_delay" in normalized
        ):
            eff_base = int(
                normalized.get(
                    "transport_flood_base_delay",
                    getattr(application, "transport_flood_base_delay", 2) or 2,
                )
            )
            eff_max = int(
                normalized.get(
                    "transport_flood_max_delay",
                    getattr(application, "transport_flood_max_delay", 60) or 60,
                )
            )
            if eff_max < eff_base:
                normalized["transport_flood_max_delay"] = eff_base
        transport_fields = (
            "dc_pool_size_cap",
            "pipeline_depth",
            "transport_flood_base_delay",
            "transport_flood_max_delay",
            "download_byte_budget_mb",
            "download_small_bucket",
            "download_pacing_ms",
        )
        transport_changed = any(field in normalized for field in transport_fields)
        old_temp_save_path = getattr(application, "temp_save_path", None)
        for key in normalized:
            if key not in old_attributes:
                old_attributes[key] = copy.deepcopy(
                    getattr(application, _FIELD_ATTRS[key], None)
                )
            if isinstance(config_dict, dict) and key not in old_config_entries:
                old_config_entries[key] = (
                    copy.deepcopy(config_dict[key]) if key in config_dict else _MISSING
                )
        try:
            for key, value in normalized.items():
                attr = _FIELD_ATTRS[key]
                setattr(application, attr, copy.deepcopy(value))
                if isinstance(config_dict, dict):
                    config_dict[key] = copy.deepcopy(value)
            if "save_path" in normalized and not (
                isinstance(config_dict, dict) and config_dict.get("temp_save_path")
            ):
                application.temp_save_path = os.path.join(
                    str(getattr(application, "save_path", "")), "temp"
                )
            if "download_speed_limit" in normalized:
                set_global_speed_limit_kbps(normalized["download_speed_limit"])
            if transport_changed:
                fast_download.set_transport_config(
                    dc_pool_size_cap=normalized.get("dc_pool_size_cap"),
                    pipeline_depth=normalized.get("pipeline_depth"),
                    transport_flood_base_delay=normalized.get(
                        "transport_flood_base_delay"
                    ),
                    transport_flood_max_delay=normalized.get(
                        "transport_flood_max_delay"
                    ),
                    download_byte_budget_mb=normalized.get("download_byte_budget_mb"),
                    download_small_bucket=normalized.get("download_small_bucket"),
                    download_pacing_ms=normalized.get("download_pacing_ms"),
                )
            application.update_config(immediate=False)
            persist = getattr(application, "persist_config", None)
            try:
                running_loop = asyncio.get_running_loop()
            except RuntimeError:
                running_loop = None
            if (
                callable(persist)
                and running_loop is not None
                and running_loop is getattr(application, "loop", None)
            ):
                persist(force=True)
            else:
                application.update_config(immediate=True)
        except Exception:
            for key in normalized:
                attr = _FIELD_ATTRS[key]
                setattr(application, attr, old_attributes[key])
                if isinstance(config_dict, dict):
                    old_entry = old_config_entries.get(key, _MISSING)
                    if old_entry is _MISSING:
                        config_dict.pop(key, None)
                    else:
                        config_dict[key] = old_entry
            if "download_speed_limit" in normalized:
                set_global_speed_limit_kbps(
                    int(old_values.get("download_speed_limit") or 0)
                )
            if transport_changed:
                fast_download.set_transport_config(
                    dc_pool_size_cap=int(
                        old_values.get("dc_pool_size_cap")
                        or fast_download.MAX_DC_POOL_SIZE
                    ),
                    pipeline_depth=int(
                        old_values.get("pipeline_depth")
                        or fast_download.DEFAULT_PIPELINE_DEPTH
                    ),
                    transport_flood_base_delay=int(
                        old_values.get("transport_flood_base_delay")
                        or int(fast_download.TRANSPORT_FLOOD_BASE_DELAY)
                    ),
                    transport_flood_max_delay=int(
                        old_values.get("transport_flood_max_delay")
                        or int(fast_download.TRANSPORT_FLOOD_MAX_DELAY)
                    ),
                    download_byte_budget_mb=int(
                        old_values.get("download_byte_budget_mb") or 0
                    ),
                    download_small_bucket=bool(
                        old_values.get("download_small_bucket", True)
                    ),
                    download_pacing_ms=int(old_values.get("download_pacing_ms") or 0),
                )
            if old_temp_save_path is not None:
                application.temp_save_path = old_temp_save_path
            raise

        restart_required = any(
            key in RESTART_FIELDS and value != old_values.get(key)
            for key, value in normalized.items()
        )
        payload = _build_config_unlocked(application)
        payload["restart_required"] = restart_required
        return payload


def _run_application_update(application, func: Callable[[], dict]) -> dict:
    """Run an update on the application's event loop when it is active."""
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


def update_config(application, values: dict) -> dict:
    """Validate, apply and persist a partial configuration update.

    Returns the updated config payload plus a ``restart_required`` flag.
    """
    normalized, errors = _validate_values(values)
    if errors:
        raise ConfigValidationError(errors)

    if not normalized:
        payload = build_config(application)
        payload["restart_required"] = False
        return payload

    with _config_lock:
        return _run_application_update(
            application,
            lambda: _apply_normalized(application, normalized),
        )
