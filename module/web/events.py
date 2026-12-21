"""Server-Sent Events stream for live download updates."""

import json
import threading
import time
from typing import Optional

from flask import Blueprint, Response, current_app, jsonify
from flask_login import login_required
from loguru import logger

from module.download_stat import record_speed_sample
from module.web import service
from module.web.auth import read_authorized

events_bp = Blueprint("events", __name__, url_prefix="/api/v1")

POLL_INTERVAL_SECONDS = 1.0
HEARTBEAT_INTERVAL_SECONDS = 15.0
MAX_SSE_CONNECTIONS = 16

_stream_lock = threading.Lock()
_active_streams = 0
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
        _cache_payload = payload
        _cache_time = now
        _cache_hide_flag = hide_file_name
        _cache_app_id = app_id
    return payload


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

    application = current_app.config.get("TMD_APPLICATION")
    hide_file_name = bool(getattr(application, "hide_file_name", False))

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

    def generate():
        global _active_streams  # pylint: disable=global-statement
        last_payload = None
        last_heartbeat = time.monotonic()
        try:
            while True:
                if application is not None and not getattr(
                    application, "is_running", True
                ):
                    break
                now = time.monotonic()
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

                if payload != last_payload:
                    last_payload = payload
                    last_heartbeat = now
                    yield f"event: snapshot\ndata: {payload}\n\n"
                elif now - last_heartbeat >= HEARTBEAT_INTERVAL_SECONDS:
                    last_heartbeat = now
                    yield ": heartbeat\n\n"
                time.sleep(POLL_INTERVAL_SECONDS)
        finally:
            with _stream_lock:
                _active_streams = max(0, _active_streams - 1)

    response = Response(generate(), mimetype="text/event-stream")
    response.headers["Cache-Control"] = "no-cache"
    response.headers["X-Accel-Buffering"] = "no"
    return response
