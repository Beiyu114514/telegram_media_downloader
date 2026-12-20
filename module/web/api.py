"""JSON API blueprint for the web UI."""

from flask import Blueprint, current_app, jsonify, request
from flask_login import current_user, login_required, login_user, logout_user

import utils
from module.download_stat import DownloadState, get_download_state, set_download_state
from module.web import config as config_service
from module.web import service
from module.web.auth import (
    User,
    auth_required,
    check_password,
    mutation_authorized,
)

api_bp = Blueprint("api", __name__, url_prefix="/api/v1")


def _application():
    """Return the Application instance bound to the Flask app."""
    return current_app.config.get("TMD_APPLICATION")


def _error(code: str, message: str, status: int):
    """Build a consistent JSON error response."""
    return jsonify({"error": code, "message": message}), status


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
    data = request.get_json(silent=True) or {}
    password = data.get("password")

    if not auth_required():
        return jsonify({"authenticated": True})

    if not isinstance(password, str) or not password:
        return _error("invalid_request", "password is required", 400)

    if not check_password(password):
        return _error("invalid_password", "password is incorrect", 401)

    login_user(User())
    return jsonify({"authenticated": True})


@api_bp.route("/auth/logout", methods=["POST"])
def logout():
    """Clear the current web session."""
    logout_user()
    return jsonify({"authenticated": False})


@api_bp.route("/summary")
@login_required
def summary():
    """Global downloader summary."""
    return jsonify(service.build_summary())


@api_bp.route("/downloads")
@login_required
def downloads():
    """List tasks with filtering, sorting and pagination."""
    tab = request.args.get("tab", "active")
    query = request.args.get("q", "")
    page = request.args.get("page", 1, type=int)
    page_size = request.args.get("page_size", 50, type=int)
    sort = request.args.get("sort", "updated_at")
    order = request.args.get("order", "desc")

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
        )
    )


@api_bp.route("/control", methods=["POST"])
@login_required
def control():
    """Pause or resume downloads idempotently."""
    application = _application()
    if application is None:
        return _error("not_ready", "application is not initialized", 503)
    if not mutation_authorized():
        return _error(
            "auth_required",
            "configure web_login_secret to modify settings remotely",
            403,
        )

    data = request.get_json(silent=True) or {}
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

    return jsonify(service.build_summary())


@api_bp.route("/config", methods=["GET", "PATCH"])
@login_required
def config():
    """Read or update whitelisted download settings."""
    application = _application()
    if application is None:
        return _error("not_ready", "application is not initialized", 503)

    if request.method == "GET":
        return jsonify(config_service.build_config(application))

    if not mutation_authorized():
        return _error(
            "auth_required",
            "configure web_login_secret to modify settings remotely",
            403,
        )

    payload = request.get_json(silent=True)
    if not isinstance(payload, dict) or not isinstance(payload.get("values"), dict):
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
    except OSError:
        return _error("write_failed", "failed to write config file", 500)

    return jsonify(result)
