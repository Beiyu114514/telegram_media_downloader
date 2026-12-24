"""Server-Sent Events stream for live download updates."""

import hashlib
import json
import threading
import time
from typing import Any, Optional, Tuple

from flask import Blueprint, Response, current_app, jsonify, request
from flask_login import current_user, login_required
from loguru import logger

from module import log_stream
from module.download_stat import record_speed_sample
from module.web import service
from module.web.auth import (
    AUTH_REQUIRED_KEY,
    auth_required,
    load_user,
    read_authorized,
)

events_bp = Blueprint("events", __name__, url_prefix="/api/v1")

POLL_INTERVAL_SECONDS = 1.0
HEARTBEAT_INTERVAL_SECONDS = 15.0
MAX_SSE_CONNECTIONS = 8
MAX_LOG_SSE_CONNECTIONS = 4


def _session_still_valid(
    flask_app, initial_auth_required: bool, session_id: str
) -> bool:
    """Re-verify auth/session validity on each SSE tick outside request context."""
    now_auth_required = bool(flask_app.config.get(AUTH_REQUIRED_KEY, False))
    if not now_auth_required:
        return True
    if not initial_auth_required or not session_id:
        return False
    return load_user(session_id) is not None


_stream_lock = threading.Lock()
_active_streams = 0
_active_log_streams = 0
_cache_payload: Optional[str] = None
_cache_time: float = 0.0
_cache_hide_flag: Optional[bool] = None
_cache_app_id: Optional[int] = None


def _snapshot_payload(
    hide_file_name: bool = False,
    now: Optional[float] = None,
    application=None,
) -> str:
    """Serialize the live snapshot deterministically with short shared caching."""
    global _cache_payload, _cache_time, _cache_hide_flag, _cache_app_id  # pylint: disable=global-statement
    if now is None:
        now = time.monotonic()
    app_id = id(application) if application is not None else None
    with _stream_lock:
        if (
            _active_streams > 1
            and _cache_payload is not None
            and _cache_hide_flag == hide_file_name
            and _cache_app_id == app_id
            and now - _cache_time < POLL_INTERVAL_SECONDS * 0.8
        ):
            return _cache_payload

    record_speed_sample()
    payload = json.dumps(
        service.build_live_snapshot(
            hide_file_name=hide_file_name, application=application
        ),
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
        sort_keys=True,
    )
    with _stream_lock:
        if _active_streams > 1:
            _cache_payload = payload
            _cache_time = now
            _cache_hide_flag = hide_file_name
            _cache_app_id = app_id
        else:
            _cache_payload = None
            _cache_time = 0.0
    return payload


def _make_sse_response(body: Any, on_close: Any = None) -> Response:
    """Build an SSE response with standard no-cache/no-buffering headers."""
    resp = Response(body, mimetype="text/event-stream")
    if on_close is not None:
        resp.call_on_close(on_close)
    resp.headers["Cache-Control"] = "no-cache"
    resp.headers["X-Accel-Buffering"] = "no"
    return resp


def _parse_log_stream_params() -> (
    Tuple[Optional[Tuple[int, str, str]], Optional[Tuple[Any, int]]]
):
    """Validate and parse query/header filters for the live log SSE stream."""
    raw_after = request.args.get("after_id") or request.headers.get("Last-Event-ID")
    level = request.args.get("level", "").strip().upper()
    query = request.args.get("q", "")[:256]
    try:
        cursor = int(raw_after) if raw_after not in (None, "") else 0
    except ValueError:
        return None, (
            jsonify(
                {"error": "invalid_request", "message": "after_id must be an integer"}
            ),
            400,
        )
    if level and level not in log_stream.VALID_LOG_LEVELS:
        return None, (
            jsonify(
                {"error": "invalid_request", "message": "unsupported log level filter"}
            ),
            400,
        )
    return (cursor, level, query), None


@events_bp.route("/events")
@login_required
def events():
    """Stream snapshot events to connected browsers with bounded concurrency."""
    global _active_streams  # pylint: disable=global-statement
    if not read_authorized():
        return (
            jsonify(
                {
                    "error": "auth_required",
                    "message": "configure web_login_secret to access remotely",
                }
            ),
            403,
        )

    if request.method == "HEAD":
        return _make_sse_response("")

    application = current_app.config.get("TMD_APPLICATION")
    flask_app = current_app._get_current_object()  # pylint: disable=protected-access
    initial_auth_required = auth_required()
    session_id = str(current_user.get_id() or "") if initial_auth_required else ""

    with _stream_lock:
        if _active_streams >= MAX_SSE_CONNECTIONS:
            return (
                jsonify(
                    {
                        "error": "too_many_connections",
                        "message": "too many active event streams",
                    }
                ),
                429,
            )
        _active_streams += 1

    released = False

    def _release_slot() -> None:
        # pylint: disable=global-statement
        global _active_streams, _cache_payload, _cache_time
        nonlocal released
        with _stream_lock:
            if released:
                return
            released = True
            _active_streams = max(0, _active_streams - 1)
            if _active_streams == 0:
                _cache_payload = None
                _cache_time = 0.0

    def generate():
        last_digest: Optional[bytes] = None
        last_heartbeat = time.monotonic()
        try:
            while True:
                if application is not None and not getattr(
                    application, "is_running", True
                ):
                    break
                if not _session_still_valid(
                    flask_app, initial_auth_required, session_id
                ):
                    yield 'event: unauthorized\ndata: {"error":"session_revoked"}\n\n'
                    break
                now = time.monotonic()
                hide_file_name = bool(getattr(application, "hide_file_name", False))
                try:
                    payload = _snapshot_payload(
                        hide_file_name=hide_file_name,
                        now=now,
                        application=application,
                    )
                except Exception as exc:  # pylint: disable=broad-except
                    logger.warning(f"SSE snapshot failed: {exc}")
                    yield 'event: error\ndata: {"error":"snapshot_failed"}\n\n'
                    time.sleep(POLL_INTERVAL_SECONDS)
                    continue

                digest = hashlib.blake2b(
                    payload.encode("utf-8"), digest_size=16
                ).digest()
                if digest != last_digest:
                    last_digest = digest
                    last_heartbeat = now
                    yield f"event: snapshot\ndata: {payload}\n\n"
                elif now - last_heartbeat >= HEARTBEAT_INTERVAL_SECONDS:
                    last_heartbeat = now
                    yield ": heartbeat\n\n"
                time.sleep(POLL_INTERVAL_SECONDS)
        finally:
            _release_slot()

    return _make_sse_response(generate(), _release_slot)


@events_bp.route("/logs/stream")
@login_required
def log_stream_events():
    """Stream live log buffer entries over SSE with bounded concurrency."""
    global _active_log_streams  # pylint: disable=global-statement
    if not read_authorized():
        return (
            jsonify(
                {
                    "error": "auth_required",
                    "message": "configure web_login_secret to access remotely",
                }
            ),
            403,
        )

    params, error_response = _parse_log_stream_params()
    if error_response is not None or params is None:
        return error_response
    cursor, level, query = params

    if request.method == "HEAD":
        return _make_sse_response("")

    application = current_app.config.get("TMD_APPLICATION")
    flask_app = current_app._get_current_object()  # pylint: disable=protected-access
    initial_auth_required = auth_required()
    session_id = str(current_user.get_id() or "") if initial_auth_required else ""
    with _stream_lock:
        if _active_log_streams >= MAX_LOG_SSE_CONNECTIONS:
            return (
                jsonify(
                    {
                        "error": "too_many_connections",
                        "message": "too many active log streams",
                    }
                ),
                429,
            )
        _active_log_streams += 1

    released = False

    def _release_log_slot() -> None:
        global _active_log_streams  # pylint: disable=global-statement
        nonlocal released
        with _stream_lock:
            if released:
                return
            released = True
            _active_log_streams = max(0, _active_log_streams - 1)

    def generate():
        local_cursor = max(0, cursor)
        last_heartbeat = time.monotonic()
        try:
            if not _session_still_valid(flask_app, initial_auth_required, session_id):
                yield 'event: unauthorized\ndata: {"error":"session_revoked"}\n\n'
                return
            initial = log_stream.snapshot(
                after_id=local_cursor,
                limit=200,
                level=level,
                query=query,
            )
            local_cursor = initial["latest_id"]
            payload = json.dumps(initial, ensure_ascii=False, separators=(",", ":"))
            yield f"id: {local_cursor}\nevent: logs\ndata: {payload}\n\n"

            while True:
                if application is not None and not getattr(
                    application, "is_running", True
                ):
                    break
                if not _session_still_valid(
                    flask_app, initial_auth_required, session_id
                ):
                    yield 'event: unauthorized\ndata: {"error":"session_revoked"}\n\n'
                    break
                latest = log_stream.wait_since(
                    local_cursor, timeout=POLL_INTERVAL_SECONDS
                )
                now = time.monotonic()
                if latest > local_cursor:
                    batch = log_stream.snapshot(
                        after_id=local_cursor,
                        limit=200,
                        level=level,
                        query=query,
                    )
                    local_cursor = batch["latest_id"]
                    if batch["items"] or batch["dropped"]:
                        last_heartbeat = now
                        data = json.dumps(
                            batch, ensure_ascii=False, separators=(",", ":")
                        )
                        yield f"id: {local_cursor}\nevent: logs\ndata: {data}\n\n"
                        continue
                    if level or query:
                        time.sleep(0.05)
                if now - last_heartbeat >= HEARTBEAT_INTERVAL_SECONDS:
                    last_heartbeat = now
                    yield ": heartbeat\n\n"
        finally:
            _release_log_slot()

    return _make_sse_response(generate(), _release_log_slot)
