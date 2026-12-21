"""JSON API blueprint for the web UI."""

import threading
import time
from collections import defaultdict, deque
from typing import Deque, Dict

from flask import Blueprint, current_app, jsonify, request, session
from flask_login import current_user, login_required, login_user, logout_user
from loguru import logger

import utils
from module.download_stat import DownloadState, get_download_state, set_download_state
from module.web import config as config_service
from module.web import service
from module.web.auth import (
    MAX_PASSWORD_LENGTH,
    auth_required,
    check_password,
    create_session_user,
    is_same_origin_request,
    mutation_authorized,
    read_authorized,
    revoke_session,
)

api_bp = Blueprint("api", __name__, url_prefix="/api/v1")

LOGIN_WINDOW_SECONDS = 60.0
LOGIN_MAX_FAILURES_PER_IP = 10
LOGIN_MAX_FAILURES_GLOBAL = 50
MAX_QUERY_LENGTH = 256

_rate_lock = threading.Lock()
_ip_failures: Dict[str, Deque[float]] = defaultdict(deque)
_global_failures: Deque[float] = deque()


def _application():
    """Return the Application instance bound to the Flask app."""
    return current_app.config.get("TMD_APPLICATION")


def _error(code: str, message: str, status: int):
    """Build a consistent JSON error response."""
    return jsonify({"error": code, "message": message}), status


def _json_object():
    """Return request JSON when it is a dict, otherwise None."""
    data = request.get_json(silent=True)
    return data if isinstance(data, dict) else None


def _prune_deque(bucket: Deque[float], cutoff: float) -> None:
    """Drop timestamps older than or equal to cutoff from the front."""
    while bucket and bucket[0] <= cutoff:
        bucket.popleft()


def _check_login_rate_limit(remote_ip: str) -> int:
    """Return Retry-After seconds if rate-limited, else 0."""
    now = time.monotonic()
    cutoff = now - LOGIN_WINDOW_SECONDS
    with _rate_lock:
        _prune_deque(_global_failures, cutoff)
        ip_bucket = _ip_failures[remote_ip]
        _prune_deque(ip_bucket, cutoff)
        if not ip_bucket:
            _ip_failures.pop(remote_ip, None)
        elif len(ip_bucket) >= LOGIN_MAX_FAILURES_PER_IP:
            return max(1, int(LOGIN_WINDOW_SECONDS - (now - ip_bucket[0])))
        if len(_global_failures) >= LOGIN_MAX_FAILURES_GLOBAL:
            return max(1, int(LOGIN_WINDOW_SECONDS - (now - _global_failures[0])))
    return 0


def _record_login_failure(remote_ip: str) -> None:
    """Record a failed login attempt for the client IP and global bucket."""
    now = time.monotonic()
    with _rate_lock:
        _ip_failures[remote_ip].append(now)
        _global_failures.append(now)


def _clear_login_failures(remote_ip: str) -> None:
    """Clear recorded login failure history for the given client IP."""
    with _rate_lock:
        _ip_failures.pop(remote_ip, None)


def _hide_file_name_flag() -> bool:
    """Return whether file names/paths should be redacted in API responses."""
    application = _application()
    return bool(getattr(application, "hide_file_name", False))


@api_bp.route("/meta")
def meta():
    """Public bootstrap metadata."""
    requires_auth = auth_required()
    authenticated = True if not requires_auth else bool(current_user.is_authenticated)
    return jsonify(
        {
            "version": utils.__version__,
            "auth_required": requires_auth,
            "authenticated": authenticated,
        }
    )


@api_bp.route("/auth/login", methods=["POST"])
def login():
    """Authenticate with the configured web password."""
    if not is_same_origin_request():
        return _error("forbidden", "cross-origin request rejected", 403)

    if not auth_required():
        return jsonify({"authenticated": True})

    remote_ip = request.remote_addr or "unknown"
    retry_after = _check_login_rate_limit(remote_ip)
    if retry_after > 0:
        resp, status = _error("rate_limited", "too many failed login attempts", 429)
        resp.headers["Retry-After"] = str(retry_after)
        return resp, status

    data = _json_object()
    if data is None:
        return _error("invalid_request", "body must be a JSON object", 400)
    password = data.get("password")

    if not isinstance(password, str) or not password:
        return _error("invalid_request", "password is required", 400)
    if len(password) > MAX_PASSWORD_LENGTH:
        return _error("invalid_request", "password is too long", 400)

    if not check_password(password):
        _record_login_failure(remote_ip)
        logger.warning(f"Failed web login attempt from {remote_ip}")
        return _error("invalid_password", "password is incorrect", 401)

    _clear_login_failures(remote_ip)
    session.clear()
    login_user(create_session_user())
    return jsonify({"authenticated": True})


@api_bp.route("/auth/logout", methods=["POST"])
def logout():
    """Clear and revoke the current web session."""
    if not is_same_origin_request():
        return _error("forbidden", "cross-origin request rejected", 403)
    sid = current_user.get_id() if current_user.is_authenticated else None
    revoke_session(sid)
    logout_user()
    session.clear()
    return jsonify({"authenticated": False})


@api_bp.route("/summary")
@login_required
def summary():
    """Global downloader summary."""
    if not read_authorized():
        return _error(
            "auth_required",
            "configure web_login_secret to access remotely",
            403,
        )
    return jsonify(service.build_summary(hide_file_name=_hide_file_name_flag()))


@api_bp.route("/downloads")
@login_required
def downloads():
    """List tasks with filtering, sorting and pagination."""
    if not read_authorized():
        return _error(
            "auth_required",
            "configure web_login_secret to access remotely",
            403,
        )

    tab = request.args.get("tab", "active")
    query = request.args.get("q", "")[:MAX_QUERY_LENGTH]
    raw_page = request.args.get("page")
    raw_page_size = request.args.get("page_size")
    sort = request.args.get("sort", "updated_at")
    order = request.args.get("order", "desc")

    try:
        page = 1 if raw_page is None else int(raw_page)
        page_size = 50 if raw_page_size is None else int(raw_page_size)
    except ValueError:
        return _error("invalid_request", "page and page_size must be integers", 400)

    if tab not in ("active", "done", "all"):
        return _error("invalid_request", "tab must be active, done or all", 400)
    if sort not in service.SORT_FIELDS:
        return _error("invalid_request", "unsupported sort field", 400)
    if order not in ("asc", "desc"):
        return _error("invalid_request", "order must be asc or desc", 400)

    return jsonify(
        service.list_downloads(
            tab=tab,
            query=query,
            page=page,
            page_size=page_size,
            sort=sort,
            order=order,
            hide_file_name=_hide_file_name_flag(),
        )
    )


@api_bp.route("/control", methods=["POST"])
@login_required
def control():
    """Pause or resume downloads idempotently."""
    if not is_same_origin_request():
        return _error("forbidden", "cross-origin request rejected", 403)
    application = _application()
    if application is None:
        return _error("not_ready", "application is not initialized", 503)
    if not mutation_authorized():
        return _error(
            "auth_required",
            "configure web_login_secret to control downloads remotely",
            403,
        )

    data = _json_object()
    if data is None:
        return _error("invalid_request", "body must be a JSON object", 400)
    action = data.get("action")
    current = get_download_state()

    if action == "pause":
        if current is DownloadState.Downloading:
            set_download_state(DownloadState.StopDownload)
    elif action == "resume":
        if current is DownloadState.StopDownload:
            set_download_state(DownloadState.Downloading)
    else:
        return _error("invalid_request", "action must be pause or resume", 400)

    return jsonify(service.build_summary(hide_file_name=_hide_file_name_flag()))


@api_bp.route("/config", methods=["GET", "PATCH"])
@login_required
def config():  # pylint: disable=too-many-return-statements
    """Read or update whitelisted download settings."""
    application = _application()
    if application is None:
        return _error("not_ready", "application is not initialized", 503)

    if request.method == "GET":
        if not read_authorized():
            return _error(
                "auth_required",
                "configure web_login_secret to access remotely",
                403,
            )
        return jsonify(config_service.build_config(application))

    if not is_same_origin_request():
        return _error("forbidden", "cross-origin request rejected", 403)
    if not mutation_authorized():
        return _error(
            "auth_required",
            "configure web_login_secret to modify settings remotely",
            403,
        )

    payload = _json_object()
    if payload is None or not isinstance(payload.get("values"), dict):
        return _error("invalid_request", 'body must be {"values": {...}}', 400)

    try:
        result = config_service.update_config(application, payload["values"])
    except config_service.ConfigValidationError as exc:
        return (
            jsonify(
                {
                    "error": "invalid_request",
                    "message": "invalid configuration values",
                    "fields": exc.fields,
                }
            ),
            400,
        )
    except TimeoutError:
        logger.warning("Timed out waiting for event loop to apply config update")
        return _error("timeout", "timed out applying configuration update", 504)
    except RuntimeError:
        logger.exception("Event loop unavailable while applying config update")
        return _error("not_ready", "application event loop is unavailable", 503)
    except OSError:
        logger.exception("Failed to persist configuration update")
        return _error("write_failed", "failed to write config file", 500)

    return jsonify(result)
