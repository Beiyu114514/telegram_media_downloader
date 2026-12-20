"""Server-Sent Events stream for live download updates."""

import json
import time

from flask import Blueprint, Response
from flask_login import login_required

from module.web import service

events_bp = Blueprint("events", __name__, url_prefix="/api/v1")

POLL_INTERVAL_SECONDS = 1.0
HEARTBEAT_INTERVAL_SECONDS = 15.0


def _snapshot_payload() -> str:
    """Serialize the live snapshot deterministically for change detection."""
    return json.dumps(
        service.build_live_snapshot(),
        ensure_ascii=False,
        separators=(",", ":"),
    )


@events_bp.route("/events")
@login_required
def events():
    """Stream snapshot events to connected browsers."""

    def generate():
        last_payload = None
        last_heartbeat = time.time()
        while True:
            payload = _snapshot_payload()
            if payload != last_payload:
                last_payload = payload
                last_heartbeat = time.time()
                yield f"event: snapshot\ndata: {payload}\n\n"
            elif time.time() - last_heartbeat >= HEARTBEAT_INTERVAL_SECONDS:
                last_heartbeat = time.time()
                yield ": heartbeat\n\n"
            time.sleep(POLL_INTERVAL_SECONDS)

    response = Response(generate(), mimetype="text/event-stream")
    response.headers["Cache-Control"] = "no-cache"
    response.headers["Connection"] = "keep-alive"
    response.headers["X-Accel-Buffering"] = "no"
    return response
