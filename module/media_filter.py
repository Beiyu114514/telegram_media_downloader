"""Built-in file type presets, extension normalization, and structured filtering."""

from __future__ import annotations

import math
import os
from dataclasses import dataclass, field
from typing import Any, Iterable, Optional, Sequence

from pyrogram import enums

MEDIA_TYPE_PRESETS: dict[str, dict[str, Any]] = {
    "video": {
        "label_key": "video",
        "media_types": ("video", "video_note"),
        "extensions": (
            "mp4",
            "mkv",
            "mov",
            "avi",
            "webm",
            "flv",
            "m4v",
            "ts",
            "wmv",
            "3gp",
        ),
    },
    "image": {
        "label_key": "image",
        "media_types": ("photo", "animation", "sticker"),
        "extensions": (
            "jpg",
            "jpeg",
            "png",
            "webp",
            "gif",
            "bmp",
            "heic",
            "avif",
            "svg",
            "tiff",
        ),
    },
    "audio": {
        "label_key": "audio",
        "media_types": ("audio", "voice"),
        "extensions": (
            "mp3",
            "flac",
            "wav",
            "ogg",
            "opus",
            "m4a",
            "aac",
            "ape",
            "wma",
        ),
    },
    "document": {
        "label_key": "document",
        "media_types": ("document",),
        "extensions": (
            "pdf",
            "doc",
            "docx",
            "xls",
            "xlsx",
            "ppt",
            "pptx",
            "txt",
            "md",
            "rtf",
            "csv",
            "json",
        ),
    },
    "ebook": {
        "label_key": "ebook",
        "media_types": ("document",),
        "extensions": ("epub", "mobi", "azw3", "pdf", "fb2", "djvu"),
    },
    "archive": {
        "label_key": "archive",
        "media_types": ("document",),
        "extensions": (
            "zip",
            "rar",
            "7z",
            "tar",
            "gz",
            "bz2",
            "xz",
            "zst",
            "iso",
            "tar.gz",
            "tar.bz2",
            "tar.xz",
            "tar.zst",
        ),
    },
    "subtitle": {
        "label_key": "subtitle",
        "media_types": ("document",),
        "extensions": ("srt", "ass", "ssa", "vtt", "sub"),
    },
    "software": {
        "label_key": "software",
        "media_types": ("document",),
        "extensions": (
            "apk",
            "ipa",
            "exe",
            "msi",
            "dmg",
            "pkg",
            "deb",
            "rpm",
            "appimage",
            "torrent",
            "bat",
            "url",
            "lnk",
        ),
    },
}

_COMPOUND_EXTS = ("tar.gz", "tar.bz2", "tar.xz", "tar.zst")

_MIME_TO_EXT: dict[str, str] = {
    "video/mp4": "mp4",
    "video/x-matroska": "mkv",
    "video/quicktime": "mov",
    "video/x-msvideo": "avi",
    "video/webm": "webm",
    "video/x-flv": "flv",
    "video/x-m4v": "m4v",
    "video/mp2t": "ts",
    "video/x-ms-wmv": "wmv",
    "video/3gpp": "3gp",
    "image/jpeg": "jpg",
    "image/png": "png",
    "image/webp": "webp",
    "image/gif": "gif",
    "image/bmp": "bmp",
    "image/heic": "heic",
    "image/avif": "avif",
    "image/svg+xml": "svg",
    "image/tiff": "tiff",
    "audio/mpeg": "mp3",
    "audio/mp3": "mp3",
    "audio/flac": "flac",
    "audio/x-flac": "flac",
    "audio/wav": "wav",
    "audio/x-wav": "wav",
    "audio/ogg": "ogg",
    "audio/opus": "opus",
    "audio/mp4": "m4a",
    "audio/x-m4a": "m4a",
    "audio/aac": "aac",
    "audio/x-ms-wma": "wma",
    "application/pdf": "pdf",
    "application/msword": "doc",
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document": "docx",
    "application/vnd.ms-excel": "xls",
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": "xlsx",
    "application/vnd.ms-powerpoint": "ppt",
    "application/vnd.openxmlformats-officedocument.presentationml.presentation": "pptx",
    "application/epub+zip": "epub",
    "application/x-mobipocket-ebook": "mobi",
    "application/rtf": "rtf",
    "text/plain": "txt",
    "text/markdown": "md",
    "text/csv": "csv",
    "application/json": "json",
    "application/zip": "zip",
    "application/x-zip-compressed": "zip",
    "application/x-rar-compressed": "rar",
    "application/vnd.rar": "rar",
    "application/x-7z-compressed": "7z",
    "application/x-tar": "tar",
    "application/gzip": "gz",
    "application/x-bzip2": "bz2",
    "application/x-xz": "xz",
    "application/zstd": "zst",
    "application/vnd.android.package-archive": "apk",
    "application/x-msdownload": "exe",
    "application/x-bittorrent": "torrent",
}

_EXT_TO_PRESET: dict[str, str] = {}
for _preset_id, _preset_meta in MEDIA_TYPE_PRESETS.items():
    for _ext in _preset_meta["extensions"]:
        _EXT_TO_PRESET.setdefault(_ext, _preset_id)

ALL_MEDIA_KINDS = (
    "audio",
    "document",
    "photo",
    "video",
    "voice",
    "video_note",
    "animation",
    "sticker",
    "new_chat_photo",
)


def normalize_ext(value: Optional[str]) -> str:
    """Normalize a file extension to lowercase without a leading dot."""
    if not value:
        return ""
    cleaned = str(value).strip().lower().lstrip(".")
    return cleaned


def normalize_ext_list(values: Optional[Iterable[Any]]) -> list[str]:
    """Normalize and deduplicate a list of file extensions."""
    result: list[str] = []
    seen: set[str] = set()
    for raw in values or ():
        for part in str(raw).replace(";", ",").split(","):
            ext = normalize_ext(part)
            if ext and ext not in seen:
                seen.add(ext)
                result.append(ext)
    return result


def resolve_extension_from_name(file_name: Optional[str]) -> str:
    """Extract normalized extension (including compound .tar.*) from file_name."""
    if not file_name:
        return ""
    base = os.path.basename(str(file_name).strip()).lower()
    if not base or "." not in base:
        return ""
    for compound in _COMPOUND_EXTS:
        if base.endswith(f".{compound}"):
            return compound
    _, ext = os.path.splitext(base)
    return normalize_ext(ext)


def resolve_file_extension(
    media_obj: Any,
    media_type: str = "",
    fallback_ext: str = "",
) -> str:
    """Resolve canonical file extension: file_name -> MIME map -> fallback."""
    file_name = getattr(media_obj, "file_name", None)
    by_name = resolve_extension_from_name(file_name)
    if by_name:
        return by_name

    mime_type = str(getattr(media_obj, "mime_type", None) or "").strip().lower()
    if mime_type:
        mime_base = mime_type.split(";", 1)[0].strip()
        if mime_base not in ("application/octet-stream", "binary/octet-stream"):
            mapped = _MIME_TO_EXT.get(mime_base)
            if mapped:
                return mapped
            subtype = mime_base.split("/", 1)[-1].strip()
            if subtype and subtype.replace("-", "").replace("+", "").isalnum():
                if subtype == "mpeg" and media_type == "audio":
                    return "mp3"
                return subtype.removeprefix("x-")

    if media_type == "photo":
        return "jpg"
    if media_type == "voice":
        return "ogg"
    if media_type in ("video", "video_note", "animation"):
        return "mp4"
    if media_type == "sticker":
        return "webp"
    return normalize_ext(fallback_ext)


def resolve_media_info(
    message: Any,
    allowed_kinds: Sequence[str] = ALL_MEDIA_KINDS,
) -> tuple[Optional[str], Any]:
    """Return the first matching (media_type, media_obj) on a message."""
    for kind in allowed_kinds:
        media_obj = getattr(message, kind, None)
        if media_obj is not None:
            return kind, media_obj
    return None, None


def infer_category(ext: str, media_type: str = "") -> str:
    """Infer preset category name for display or breakdown counts."""
    normalized = normalize_ext(ext)
    if normalized in _EXT_TO_PRESET:
        return _EXT_TO_PRESET[normalized]
    if media_type in ("video", "video_note"):
        return "video"
    if media_type in ("photo", "animation", "sticker", "new_chat_photo"):
        return "image"
    if media_type in ("audio", "voice"):
        return "audio"
    if media_type == "document":
        return "document"
    return "other"


def _opt_int(value: Any) -> Optional[int]:
    """Parse an optional non-negative integer, returning None when unset."""
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return None
    return max(parsed, 0)


@dataclass
class MediaFilterDecision:
    """Result of evaluating a message or sample against MediaFilterPolicy."""

    allowed: bool
    reason: str = ""
    media_type: str = ""
    extension: str = ""
    category: str = ""
    size_bytes: int = 0


@dataclass
class MediaFilterPolicy:  # pylint: disable=too-many-instance-attributes
    """Structured file-type, extension, size, duration, and resolution policy."""

    presets: list[str] = field(default_factory=list)
    media_types: list[str] = field(default_factory=list)
    include_exts: list[str] = field(default_factory=list)
    exclude_exts: list[str] = field(default_factory=list)
    min_size_bytes: Optional[int] = None
    max_size_bytes: Optional[int] = None
    min_duration_sec: Optional[int] = None
    max_duration_sec: Optional[int] = None
    min_width: Optional[int] = None
    min_height: Optional[int] = None
    skip_no_extension: bool = False

    @classmethod
    def from_dict(cls, raw: Optional[dict[str, Any]]) -> "MediaFilterPolicy":
        """Build a normalized policy from JSON/YAML config dict."""
        if not isinstance(raw, dict):
            return cls()
        presets = [
            str(p).strip().lower()
            for p in (raw.get("presets") or [])
            if str(p).strip().lower() in MEDIA_TYPE_PRESETS
        ]
        media_types = [
            str(m).strip().lower()
            for m in (raw.get("media_types") or [])
            if str(m).strip().lower() in ALL_MEDIA_KINDS
        ]
        return cls(
            presets=list(dict.fromkeys(presets)),
            media_types=list(dict.fromkeys(media_types)),
            include_exts=normalize_ext_list(raw.get("include_exts")),
            exclude_exts=normalize_ext_list(raw.get("exclude_exts")),
            min_size_bytes=_opt_int(raw.get("min_size_bytes")),
            max_size_bytes=_opt_int(raw.get("max_size_bytes")),
            min_duration_sec=_opt_int(raw.get("min_duration_sec")),
            max_duration_sec=_opt_int(raw.get("max_duration_sec")),
            min_width=_opt_int(raw.get("min_width")),
            min_height=_opt_int(raw.get("min_height")),
            skip_no_extension=bool(raw.get("skip_no_extension", False)),
        )

    def to_dict(self) -> dict[str, Any]:
        """Serialize policy to a JSON-friendly dictionary."""
        return {
            "presets": list(self.presets),
            "media_types": list(self.media_types),
            "include_exts": list(self.include_exts),
            "exclude_exts": list(self.exclude_exts),
            "min_size_bytes": self.min_size_bytes,
            "max_size_bytes": self.max_size_bytes,
            "min_duration_sec": self.min_duration_sec,
            "max_duration_sec": self.max_duration_sec,
            "min_width": self.min_width,
            "min_height": self.min_height,
            "skip_no_extension": self.skip_no_extension,
        }

    def is_empty(self) -> bool:
        """Return True when no structured constraint is configured."""
        return not (
            self.presets
            or self.media_types
            or self.include_exts
            or self.exclude_exts
            or self.min_size_bytes is not None
            or self.max_size_bytes is not None
            or self.min_duration_sec is not None
            or self.max_duration_sec is not None
            or self.min_width is not None
            or self.min_height is not None
            or self.skip_no_extension
        )

    def allowed_extensions(self) -> set[str]:
        """Compute union of preset and explicit include_exts."""
        allowed: set[str] = set(self.include_exts)
        for preset in self.presets:
            meta = MEDIA_TYPE_PRESETS.get(preset)
            if meta:
                allowed.update(meta["extensions"])
        return allowed

    def allowed_media_types(self) -> set[str]:
        """Compute union of explicit media_types and preset media_types."""
        allowed: set[str] = set(self.media_types)
        for preset in self.presets:
            meta = MEDIA_TYPE_PRESETS.get(preset)
            if meta:
                allowed.update(meta["media_types"])
        return allowed


def validate_media_filter_policy(raw: Any) -> tuple[dict[str, Any], dict[str, str]]:
    """Validate a raw media filter dict and return (normalized, errors)."""
    if raw is None:
        return MediaFilterPolicy().to_dict(), {}
    if not isinstance(raw, dict):
        return {}, {"media_filter": "must be an object"}
    errors: dict[str, str] = {}
    raw_presets = raw.get("presets")
    if raw_presets is not None:
        if not isinstance(raw_presets, list):
            errors["media_filter.presets"] = "must be a list"
        else:
            bad = [
                str(p)
                for p in raw_presets
                if str(p).strip().lower() not in MEDIA_TYPE_PRESETS
            ]
            if bad:
                errors["media_filter.presets"] = f"unknown preset(s): {', '.join(bad)}"

    for list_field in ("include_exts", "exclude_exts", "media_types"):
        val = raw.get(list_field)
        if val is not None and not isinstance(val, list):
            errors[f"media_filter.{list_field}"] = "must be a list"
    for num_field in (
        "min_size_bytes",
        "max_size_bytes",
        "min_duration_sec",
        "max_duration_sec",
        "min_width",
        "min_height",
    ):
        val = raw.get(num_field)
        if val in (None, ""):
            continue
        if isinstance(val, bool):
            errors[f"media_filter.{num_field}"] = "must be a non-negative integer"
            continue
        try:
            fval = float(val)
            if not math.isfinite(fval) or int(fval) < 0:
                errors[f"media_filter.{num_field}"] = "must be a non-negative integer"
        except (TypeError, ValueError, OverflowError):
            errors[f"media_filter.{num_field}"] = "must be a non-negative integer"
    if errors:
        return {}, errors

    policy = MediaFilterPolicy.from_dict(raw)
    if (
        policy.min_size_bytes is not None
        and policy.max_size_bytes is not None
        and 0 < policy.max_size_bytes < policy.min_size_bytes
    ):
        errors["media_filter.size"] = "min_size_bytes must not exceed max_size_bytes"
    if (
        policy.min_duration_sec is not None
        and policy.max_duration_sec is not None
        and 0 < policy.max_duration_sec < policy.min_duration_sec
    ):
        errors["media_filter.duration"] = (
            "min_duration_sec must not exceed max_duration_sec"
        )
    return policy.to_dict(), errors


def _check_ext_and_type(
    policy: MediaFilterPolicy,
    media_type: str,
    ext: str,
) -> Optional[str]:
    """Return skip reason when extension or media type violates policy."""
    if ext and ext in policy.exclude_exts:
        return "ext_excluded"
    if policy.skip_no_extension and media_type == "document" and not ext:
        return "ext_missing"

    allowed_types = policy.allowed_media_types()
    allowed_exts = policy.allowed_extensions()
    preset_types: set[str] = set()
    preset_exts: set[str] = set()
    for preset in policy.presets:
        meta = MEDIA_TYPE_PRESETS.get(preset)
        if meta:
            preset_types.update(meta["media_types"])
            preset_exts.update(meta["extensions"])
    doc_allowed_by_preset_ext = (
        media_type == "document" and bool(ext) and ext in preset_exts
    )
    if (
        allowed_types
        and media_type not in allowed_types
        and not policy.include_exts
        and not doc_allowed_by_preset_ext
    ):
        return "type_excluded"

    if allowed_exts:
        explicit_extra_type = (
            media_type in policy.media_types and media_type not in preset_types
        )
        if explicit_extra_type and not policy.include_exts:
            return None
        native_media_types = (
            "photo",
            "video",
            "audio",
            "voice",
            "video_note",
            "animation",
            "sticker",
        )
        if (
            media_type in native_media_types
            and allowed_types
            and media_type in allowed_types
            and not policy.include_exts
        ):
            return None
        if not ext:
            if media_type in native_media_types:
                if allowed_types and media_type in allowed_types:
                    return None
            return "ext_not_allowed"
        if ext not in allowed_exts:
            return "ext_not_allowed"
    return None


def _check_constraints(
    policy: MediaFilterPolicy,
    size_bytes: int,
    duration: Optional[int],
    width: Optional[int],
    height: Optional[int],
) -> Optional[str]:
    """Return skip reason when size, duration, or resolution violates policy."""
    if policy.min_size_bytes is not None and size_bytes < policy.min_size_bytes:
        return "size_too_small"
    if policy.max_size_bytes is not None and 0 < policy.max_size_bytes < size_bytes:
        return "size_too_large"
    if policy.min_duration_sec is not None and policy.min_duration_sec > 0:
        if duration is None or duration < policy.min_duration_sec:
            return "duration_too_short"
    if policy.max_duration_sec is not None and policy.max_duration_sec > 0:
        if duration is not None and duration > policy.max_duration_sec:
            return "duration_too_long"
    if (
        policy.min_width is not None
        and policy.min_width > 0
        and (width is None or width < policy.min_width)
    ):
        return "resolution_too_low"
    if (
        policy.min_height is not None
        and policy.min_height > 0
        and (height is None or height < policy.min_height)
    ):
        return "resolution_too_low"
    return None


def evaluate_media_attributes(
    policy: MediaFilterPolicy,
    *,
    media_type: str,
    extension: str,
    size_bytes: int = 0,
    duration: Optional[int] = None,
    width: Optional[int] = None,
    height: Optional[int] = None,
) -> MediaFilterDecision:
    """Evaluate normalized media attributes against a MediaFilterPolicy."""
    ext = normalize_ext(extension)
    category = infer_category(ext, media_type)
    if not media_type:
        return MediaFilterDecision(
            allowed=False, reason="no_media", category="other", size_bytes=0
        )
    if policy.is_empty():
        return MediaFilterDecision(
            allowed=True,
            media_type=media_type,
            extension=ext,
            category=category,
            size_bytes=size_bytes,
        )
    reason = _check_ext_and_type(policy, media_type, ext) or _check_constraints(
        policy, size_bytes, duration, width, height
    )
    return MediaFilterDecision(
        allowed=reason is None,
        reason=reason or "",
        media_type=media_type,
        extension=ext,
        category=category,
        size_bytes=size_bytes,
    )


def evaluate_message_media(
    message: Any,
    policy: MediaFilterPolicy,
    *,
    global_media_types: Optional[Sequence[str]] = None,
) -> MediaFilterDecision:
    """Evaluate a Pyrogram Message against a MediaFilterPolicy."""
    kinds = (
        tuple(global_media_types)
        if global_media_types and policy.is_empty()
        else ALL_MEDIA_KINDS
    )
    media_type, media_obj = resolve_media_info(message, kinds)
    if media_type is None or media_obj is None:
        return MediaFilterDecision(allowed=False, reason="no_media", category="other")
    ext = resolve_file_extension(media_obj, media_type)
    size_bytes = max(int(getattr(media_obj, "file_size", 0) or 0), 0)
    duration = _opt_int(getattr(media_obj, "duration", None))
    width = _opt_int(getattr(media_obj, "width", None))
    height = _opt_int(getattr(media_obj, "height", None))
    return evaluate_media_attributes(
        policy,
        media_type=media_type,
        extension=ext,
        size_bytes=size_bytes,
        duration=duration,
        width=width,
        height=height,
    )


def suggest_telegram_search_filter(policy: MediaFilterPolicy) -> enums.MessagesFilter:
    """Pick a safe server-side MessagesFilter pre-filter for messages.Search."""
    if policy.include_exts:
        return enums.MessagesFilter.EMPTY
    types = policy.allowed_media_types()
    if not types:
        return enums.MessagesFilter.EMPTY
    if types <= {"photo"}:
        return enums.MessagesFilter.PHOTO
    if types <= {"video", "video_note"}:
        return (
            enums.MessagesFilter.VIDEO
            if "video_note" not in types
            else enums.MessagesFilter.EMPTY
        )
    if types <= {"photo", "video"}:
        return enums.MessagesFilter.PHOTO_VIDEO
    if types <= {"document"}:
        return enums.MessagesFilter.DOCUMENT
    if types <= {"audio"}:
        return enums.MessagesFilter.AUDIO
    if types <= {"voice"}:
        return enums.MessagesFilter.VOICE_NOTE
    return enums.MessagesFilter.EMPTY


def list_presets() -> list[dict[str, Any]]:
    """Return serializable metadata for all built-in media filter presets."""
    return [
        {
            "id": preset_id,
            "label_key": meta["label_key"],
            "media_types": list(meta["media_types"]),
            "extensions": list(meta["extensions"]),
        }
        for preset_id, meta in MEDIA_TYPE_PRESETS.items()
    ]
