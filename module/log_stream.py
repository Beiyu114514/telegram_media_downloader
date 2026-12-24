"""Thread-safe in-memory ring-buffer log capture for the web UI live stream.

Captures both ``loguru`` messages (application logs) and Python standard
``logging`` records (e.g. Pyrogram's ``Server sent transport error: 429``)
without altering console or file logging behavior.
"""

from __future__ import annotations

import logging
import os
import re
import threading
import time
from collections import OrderedDict, deque
from typing import Any, Deque, Dict, List, Optional, Tuple

MAX_BUFFERED_LINES = 1000
MAX_LINE_LENGTH = 4000
SEED_TAIL_BYTES = 64 * 1024
VALID_LOG_LEVELS = ("DEBUG", "INFO", "SUCCESS", "WARNING", "ERROR", "CRITICAL")
_LEVEL_RANK = {
    "DEBUG": 10,
    "INFO": 20,
    "SUCCESS": 25,
    "WARNING": 30,
    "ERROR": 40,
    "CRITICAL": 50,
}
_LOGURU_LINE_RE = re.compile(
    r"^(?P<ts>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d+(?: [+-]\d{2}:\d{2})?)"
    r"\s*\|\s*(?P<level>[A-Z]+)\s*\|\s*(?P<source>[^-]+?)\s*-\s*(?P<message>.*)$"
)

_lock = threading.Lock()
_condition = threading.Condition(_lock)
_buffer: Deque[Dict[str, Any]] = deque(maxlen=MAX_BUFFERED_LINES)
_next_id = 1
MAX_SEEDED_PATHS = 32
_installed_loguru_id: Optional[int] = None
_installed_loguru_level: str = "DEBUG"
_installed_stdlib_handler: Optional[logging.Handler] = None
_seeded_paths: OrderedDict[str, None] = OrderedDict()
_registered_secrets: set[str] = set()
_app_secrets: set[str] = set()
_sorted_secrets_cache: Tuple[str, ...] = ()
_tls = threading.local()

_SECRET_PATTERNS: Tuple[Tuple[re.Pattern[str], str], ...] = (
    # Telegram bot tokens: <digits>:<35+ token chars>
    (re.compile(r"\b\d{6,15}:[A-Za-z0-9_-]{25,}\b"), "[REDACTED_BOT_TOKEN]"),
    # Proxy / URL embedded credentials: scheme://user:password@host
    (
        re.compile(
            r"(?P<scheme>[a-zA-Z][a-zA-Z0-9+.-]*://)(?P<user>[^:/@\s]+):(?P<pwd>[^@\s]+)@"
        ),
        r"\g<scheme>\g<user>:[REDACTED]@",
    ),
    # Authorization / Bearer tokens
    (
        re.compile(r"(?i)(authorization\s*[:=]\s*(?:bearer|basic)\s+)[^\s\"',;]+"),
        r"\1[REDACTED]",
    ),
    (
        re.compile(r"(?i)(\bbearer\s+)[A-Za-z0-9._~+/=-]{8,}"),
        r"\1[REDACTED]",
    ),
    # Explicit sensitive key=value or key: value pairs
    (
        re.compile(
            r"(?i)((?:api_hash|bot_token|web_login_secret|secret_key|password|passwd)"
            r"\s*[:=]\s*['\"]?)([^'\"\s,;}]+)"
        ),
        r"\1[REDACTED]",
    ),
)


def _rebuild_sorted_secrets_locked() -> None:
    """Recompute cached descending-length secret tuple while holding ``_lock``."""
    global _sorted_secrets_cache  # pylint: disable=global-statement
    combined = _registered_secrets | _app_secrets
    _sorted_secrets_cache = tuple(sorted(combined, key=len, reverse=True))


def register_secret(value: Any) -> None:
    """Register a runtime secret literal to be masked out of all log entries."""
    if not isinstance(value, str):
        return
    cleaned = value.strip()
    if len(cleaned) < 6:
        return
    with _lock:
        if cleaned not in _registered_secrets:
            _registered_secrets.add(cleaned)
            _rebuild_sorted_secrets_locked()


def _collect_app_secrets(app: Any) -> set[str]:
    """Extract sanitized secret strings currently configured on ``app``."""
    collected: set[str] = set()

    def _add(val: Any) -> None:
        if isinstance(val, str):
            cleaned = val.strip()
            if len(cleaned) >= 6:
                collected.add(cleaned)

    for attr in ("api_hash", "bot_token", "web_login_secret"):
        _add(getattr(app, attr, None))
    proxy = getattr(app, "proxy", None)
    if isinstance(proxy, dict):
        _add(proxy.get("password"))
    extra_accounts = getattr(app, "extra_accounts", None)
    if isinstance(extra_accounts, list):
        for acc in extra_accounts:
            if isinstance(acc, dict):
                for key in ("api_hash", "bot_token", "session_string"):
                    _add(acc.get(key))
                acc_proxy = acc.get("proxy")
                if isinstance(acc_proxy, dict):
                    _add(acc_proxy.get("password"))
    return collected


def register_app_secrets(app: Any) -> None:
    """Replace application-scoped secrets from an Application instance."""
    if app is None:
        return
    fresh = _collect_app_secrets(app)
    with _lock:
        _app_secrets.clear()
        _app_secrets.update(fresh)
        _rebuild_sorted_secrets_locked()


def scrub_secrets(text: str) -> str:
    """Redact registered secrets and common credential patterns from log text."""
    if not text:
        return text
    with _lock:
        secrets_snapshot = _sorted_secrets_cache
    result = text
    for secret in secrets_snapshot:
        if secret in result:
            result = result.replace(secret, "[REDACTED]")
    for pattern, repl in _SECRET_PATTERNS:
        result = pattern.sub(repl, result)
    return result


def _normalize_level(raw: Any) -> str:
    """Normalize log level aliases into canonical uppercase names."""
    text = str(raw or "INFO").strip().upper()
    if text == "WARN":
        return "WARNING"
    if text == "FATAL":
        return "CRITICAL"
    if text in _LEVEL_RANK:
        return text
    return "INFO"


def _truncate(text: str) -> str:
    """Strip null bytes and cap log message length to ``MAX_LINE_LENGTH``."""
    cleaned = text.replace("\x00", "")
    if len(cleaned) > MAX_LINE_LENGTH:
        return cleaned[:MAX_LINE_LENGTH] + " …[truncated]"
    return cleaned


def append_entry(
    level: str,
    source: str,
    message: str,
    *,
    ts: Optional[str] = None,
) -> Dict[str, Any]:
    """Append a structured log entry and wake any active SSE listeners."""
    global _next_id  # pylint: disable=global-statement
    norm_level = _normalize_level(level)
    stamp = ts or time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())
    entry = {
        "id": 0,
        "ts": stamp,
        "level": norm_level,
        "source": _truncate(scrub_secrets(str(source or "").strip()))[:160],
        "message": _truncate(scrub_secrets(str(message or "").rstrip("\r\n"))),
    }
    with _condition:
        entry["id"] = _next_id
        _next_id += 1
        _buffer.append(entry)
        _condition.notify_all()
    return entry


def _loguru_sink(message: Any) -> None:
    """Capture structured loguru records into the ring buffer."""
    if getattr(_tls, "in_sink", False):
        return
    _tls.in_sink = True
    try:
        record = message.record
        ts_obj = record.get("time")
        ts_str = (
            ts_obj.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
            if hasattr(ts_obj, "strftime")
            else None
        )
        level_obj = record.get("level")
        level_name = getattr(level_obj, "name", "INFO")
        source = (
            f"{record.get('name', '')}:"
            f"{record.get('function', '')}:"
            f"{record.get('line', 0)}"
        )
        append_entry(level_name, source, record.get("message", ""), ts=ts_str)
    except Exception:
        pass
    finally:
        _tls.in_sink = False


class _StdlibRingHandler(logging.Handler):
    """Forwards stdlib logging records (e.g. Pyrogram) into the ring buffer."""

    def emit(self, record: logging.LogRecord) -> None:
        if getattr(_tls, "in_sink", False):
            return
        _tls.in_sink = True
        try:
            msg = record.getMessage()
            if record.exc_info:
                try:
                    msg = f"{msg}\n{self.format(record)}"
                except Exception:
                    pass
            ts_str = (
                time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(record.created))
                + f".{int(record.msecs):03d}"
            )
            append_entry(record.levelname, record.name, msg, ts=ts_str)
        except Exception:
            pass
        finally:
            _tls.in_sink = False


def install_log_capture(level: Optional[str] = None) -> None:
    """Idempotently attach loguru and stdlib logging ring-buffer sinks."""
    global _installed_loguru_id, _installed_loguru_level, _installed_stdlib_handler  # pylint: disable=global-statement
    target_level = _normalize_level(level) if level else "DEBUG"
    with _lock:
        from loguru import logger  # pylint: disable=import-outside-toplevel

        if _installed_loguru_id is None or (
            level is not None and target_level != _installed_loguru_level
        ):
            if _installed_loguru_id is not None:
                try:
                    logger.remove(_installed_loguru_id)
                except ValueError:
                    pass
            _installed_loguru_id = logger.add(
                _loguru_sink,
                level=target_level,
                enqueue=False,
                format="{message}",
                backtrace=False,
                diagnose=False,
            )
            _installed_loguru_level = target_level
        if _installed_stdlib_handler is None:
            handler = _StdlibRingHandler(level=logging.INFO)
            logging.getLogger().addHandler(handler)
            _installed_stdlib_handler = handler


def seed_from_file(log_path: str, max_lines: int = 200) -> int:
    """Optionally load recent lines from ``tdl.log`` once if buffer is sparse."""
    if not log_path:
        return 0
    real = os.path.realpath(log_path)
    with _lock:
        if real in _seeded_paths:
            return 0
        if not os.path.isfile(real):
            return 0
        _seeded_paths[real] = None
        _seeded_paths.move_to_end(real)
        while len(_seeded_paths) > MAX_SEEDED_PATHS:
            _seeded_paths.popitem(last=False)
    try:
        file_size = os.path.getsize(real)
        offset = max(0, file_size - SEED_TAIL_BYTES)
        with open(real, "rb") as fh:
            if offset > 0:
                fh.seek(offset)
            raw = fh.read()
    except OSError:
        return 0
    text = raw.decode("utf-8", errors="replace")
    lines = text.splitlines()
    if offset > 0 and lines:
        lines = lines[1:]
    parsed: List[Tuple[str, str, str, Optional[str]]] = []
    for line in lines[-max(1, min(int(max_lines), MAX_BUFFERED_LINES)) :]:
        if not line.strip():
            continue
        match = _LOGURU_LINE_RE.match(line)
        if match:
            parsed.append(
                (
                    match.group("level"),
                    match.group("source").strip(),
                    match.group("message"),
                    match.group("ts").split(" +")[0].split(" -")[0],
                )
            )
        elif parsed:
            lvl, src, prev_msg, ts_val = parsed[-1]
            parsed[-1] = (lvl, src, f"{prev_msg}\n{line}", ts_val)
        else:
            parsed.append(("INFO", "file", line, None))
    for lvl, src, msg, ts_val in parsed:
        append_entry(lvl, src, msg, ts=ts_val)
    return len(parsed)


def _matches(entry: Dict[str, Any], *, min_rank: int, query_lower: str) -> bool:
    """Check whether one buffered log entry matches level and search filters."""
    if min_rank > 0 and _LEVEL_RANK.get(entry["level"], 0) < min_rank:
        return False
    if query_lower:
        haystack = f"{entry['source']} {entry['message']}".lower()
        return query_lower in haystack
    return True


def snapshot(
    *,
    after_id: int = 0,
    limit: int = 200,
    level: str = "",
    query: str = "",
) -> Dict[str, Any]:
    """Return buffered log entries matching filters after ``after_id``."""
    safe_limit = max(1, min(int(limit or 200), MAX_BUFFERED_LINES))
    norm_level = _normalize_level(level) if str(level or "").strip() else ""
    min_rank = _LEVEL_RANK.get(norm_level, 0) if level and norm_level else 0
    query_lower = str(query or "").strip().lower()[:256]
    after = max(0, int(after_id or 0))

    with _lock:
        latest_id = _next_id - 1
        buffered = len(_buffer)
        earliest_id = _buffer[0]["id"] if _buffer else latest_id + 1
        dropped = buffered > 0 and 0 < after < earliest_id - 1
        items = [
            dict(entry)
            for entry in _buffer
            if entry["id"] > after
            and _matches(entry, min_rank=min_rank, query_lower=query_lower)
        ]
    if after == 0 and len(items) > safe_limit:
        items = items[-safe_limit:]
    elif len(items) > safe_limit:
        items = items[:safe_limit]
    cursor_id = items[-1]["id"] if items else latest_id
    return {
        "items": items,
        "latest_id": cursor_id,
        "buffered": buffered,
        "max_size": MAX_BUFFERED_LINES,
        "dropped": dropped,
    }


def wait_since(after_id: int, timeout: float = 1.0) -> int:
    """Wait until a newer log entry arrives or ``timeout`` elapses."""
    target = max(0, int(after_id or 0))
    deadline = time.monotonic() + max(0.05, float(timeout))
    with _condition:
        while _next_id - 1 <= target:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            _condition.wait(timeout=remaining)
        return _next_id - 1


def clear_buffer() -> int:
    """Clear the in-memory ring buffer without touching log files on disk."""
    with _lock:
        count = len(_buffer)
        _buffer.clear()
        return count


def stats() -> Dict[str, int]:
    """Return ring-buffer utilization stats."""
    with _lock:
        return {
            "buffered": len(_buffer),
            "max_size": MAX_BUFFERED_LINES,
            "latest_id": _next_id - 1,
        }


def reset_for_tests() -> None:
    """Clear buffer contents and reset sequence ID (for unit tests only)."""
    global _next_id, _sorted_secrets_cache  # pylint: disable=global-statement
    with _lock:
        _buffer.clear()
        _next_id = 1
        _seeded_paths.clear()
        _registered_secrets.clear()
        _app_secrets.clear()
        _sorted_secrets_cache = ()
