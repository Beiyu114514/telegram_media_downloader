"""JSON API blueprint for the web UI."""

import functools
import ipaddress
import threading
import time
from collections import deque
from typing import Deque, Dict

from flask import Blueprint, current_app, jsonify, request, session
from flask_login import current_user, login_required, login_user, logout_user
from loguru import logger

import utils
from module import fast_download, log_stream, task_hub
from module.download_stat import DownloadState, get_download_state, set_download_state
from module.web import chats as chats_service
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
LOGIN_MAX_FAILURES_GLOBAL = 200
LOGIN_MAX_TRACKED_IPS = 1024
MAX_QUERY_LENGTH = 256

_rate_lock = threading.Lock()
_control_lock = threading.Lock()
_ip_failures: Dict[str, Deque[float]] = {}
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


def _require_mutation(auth_message: str):
    """Guard mutation endpoints with same-origin and remote-auth checks."""

    def _decorator(view_fn):
        @functools.wraps(view_fn)
        def _wrapped(*args, **kwargs):
            if not is_same_origin_request():
                return _error("forbidden", "cross-origin request rejected", 403)
            if not mutation_authorized():
                return _error("auth_required", auth_message, 403)
            return view_fn(*args, **kwargs)

        return _wrapped

    return _decorator


def _prune_deque(bucket: Deque[float], cutoff: float) -> None:
    """Drop timestamps older than or equal to cutoff from the front."""
    while bucket and bucket[0] <= cutoff:
        bucket.popleft()


def _is_loopback_ip(remote_ip: str) -> bool:
    """Return True when ``remote_ip`` parses as a loopback address."""
    try:
        return ipaddress.ip_address(remote_ip).is_loopback
    except ValueError:
        return False


def _prune_ip_failures_locked(cutoff: float) -> None:
    """Drop expired per-IP buckets and cap the tracked-IP table."""
    for ip in list(_ip_failures):
        bucket = _ip_failures[ip]
        _prune_deque(bucket, cutoff)
        if not bucket:
            _ip_failures.pop(ip, None)
    while len(_ip_failures) > LOGIN_MAX_TRACKED_IPS:
        _ip_failures.pop(next(iter(_ip_failures)), None)


def _check_login_rate_limit(remote_ip: str) -> int:
    """Return Retry-After seconds if rate-limited, else 0."""
    now = time.monotonic()
    cutoff = now - LOGIN_WINDOW_SECONDS
    with _rate_lock:
        _prune_deque(_global_failures, cutoff)
        _prune_ip_failures_locked(cutoff)
        ip_bucket = _ip_failures.get(remote_ip)
        if ip_bucket and len(ip_bucket) >= LOGIN_MAX_FAILURES_PER_IP:
            return max(1, int(LOGIN_WINDOW_SECONDS - (now - ip_bucket[0])))
        # A global lock protects the instance from distributed guessing, but
        # must never lock out the local administrator.
        if (
            not _is_loopback_ip(remote_ip)
            and len(_global_failures) >= LOGIN_MAX_FAILURES_GLOBAL
        ):
            return max(1, int(LOGIN_WINDOW_SECONDS - (now - _global_failures[0])))
    return 0


def _record_login_failure(remote_ip: str) -> None:
    """Record a failed login attempt for the client IP and global bucket."""
    now = time.monotonic()
    cutoff = now - LOGIN_WINDOW_SECONDS
    with _rate_lock:
        _prune_ip_failures_locked(cutoff)
        bucket = _ip_failures.get(remote_ip)
        if bucket is None:
            bucket = deque()
            _ip_failures[remote_ip] = bucket
        bucket.append(now)
        _global_failures.append(now)
        while len(_ip_failures) > LOGIN_MAX_TRACKED_IPS:
            _ip_failures.pop(next(iter(_ip_failures)), None)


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
    if current_user.is_authenticated:
        revoke_session(current_user.get_id())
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
    return jsonify(
        service.build_summary(
            hide_file_name=_hide_file_name_flag(),
            application=_application(),
        )
    )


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
    status_filter = request.args.get("status", "").strip().lower()
    source_filter = request.args.get("source", "").strip().lower()
    raw_page = request.args.get("page")
    raw_page_size = request.args.get("page_size")
    sort = request.args.get("sort", "updated_at")
    order = request.args.get("order", "desc")

    try:
        page = 1 if raw_page is None else int(raw_page)
        page_size = 50 if raw_page_size is None else int(raw_page_size)
    except ValueError:
        return _error("invalid_request", "page and page_size must be integers", 400)

    if tab not in ("active", "queued", "paused", "failed", "done", "all"):
        return _error(
            "invalid_request",
            "tab must be active, queued, paused, failed, done or all",
            400,
        )
    if status_filter and status_filter not in service.VALID_STATUSES:
        return _error("invalid_request", "unsupported status filter", 400)
    if sort not in service.SORT_FIELDS:
        return _error("invalid_request", "unsupported sort field", 400)
    if order not in ("asc", "desc"):
        return _error("invalid_request", "order must be asc or desc", 400)

    return jsonify(
        service.list_downloads(
            tab=tab,
            query=query,
            status=status_filter,
            source=source_filter,
            page=page,
            page_size=page_size,
            sort=sort,
            order=order,
            hide_file_name=_hide_file_name_flag(),
        )
    )


@api_bp.route("/control", methods=["POST"])
@login_required
@_require_mutation("configure web_login_secret to control downloads remotely")
def control():
    """Pause or resume downloads idempotently."""
    application = _application()
    if application is None:
        return _error("not_ready", "application is not initialized", 503)

    data = _json_object()
    if data is None:
        return _error("invalid_request", "body must be a JSON object", 400)
    action = data.get("action")

    with _control_lock:
        current = get_download_state()

        if action == "pause":
            if current is DownloadState.Downloading:
                set_download_state(DownloadState.StopDownload)
                task_hub.pause_all_active_for_global()
        elif action == "resume":
            if current is DownloadState.StopDownload:
                set_download_state(DownloadState.Downloading)
                try:
                    import asyncio  # pylint: disable=import-outside-toplevel

                    loop = getattr(application, "loop", None)
                    if loop is not None and loop.is_running():
                        fut = asyncio.run_coroutine_threadsafe(
                            task_hub.resume_globally_paused(application), loop
                        )
                        fut.add_done_callback(
                            lambda f: (
                                logger.warning(
                                    f"resume_globally_paused failed: {f.exception()}"
                                )
                                if not f.cancelled() and f.exception() is not None
                                else None
                            )
                        )
                    elif loop is None:
                        asyncio.run(task_hub.resume_globally_paused(application))
                    else:
                        raise RuntimeError("application event loop is unavailable")
                except Exception as exc:
                    logger.warning(f"resume_globally_paused failed: {exc}")
                    set_download_state(DownloadState.StopDownload)
                    return _error(
                        "task_start_failed",
                        "failed to schedule global resume",
                        503,
                    )
        else:
            return _error("invalid_request", "action must be pause or resume", 400)

    return jsonify(
        service.build_summary(
            hide_file_name=_hide_file_name_flag(),
            application=application,
        )
    )


@api_bp.route("/downloads/<path:task_key>/pause", methods=["POST"])
@login_required
@_require_mutation("configure web_login_secret to control downloads remotely")
def pause_download(task_key: str):
    """Pause a single active or pending download task."""
    ok, reason = service.pause_download_task(task_key)
    if not ok:
        status = 400 if reason in ("invalid_task_id", "not_active") else 404
        return _error(reason, "unable to pause download task", status)
    return jsonify(
        service.build_summary(
            hide_file_name=_hide_file_name_flag(),
            application=_application(),
        )
    )


@api_bp.route("/downloads/<path:task_key>/resume", methods=["POST"])
@login_required
@_require_mutation("configure web_login_secret to control downloads remotely")
def resume_download(task_key: str):
    """Resume a single paused download task from its aligned offset."""
    application = _application()
    if application is None:
        return _error("not_ready", "application is not initialized", 503)
    body = _json_object() or {}
    try:
        ok, reason = service.resume_download_task(
            task_key, application, force=bool(body.get("force"))
        )
    except TimeoutError:
        return _error("timeout", "timed out resuming download task", 504)
    except RuntimeError:
        return _error("not_ready", "application event loop is unavailable", 503)
    except Exception as exc:  # pylint: disable=broad-except
        logger.warning(f"resume_download failed for {task_key}: {exc}")
        return _error("internal_error", "failed to resume download task", 500)
    if not ok:
        status = (
            400
            if reason in ("invalid_task_id", "not_paused")
            else (
                409
                if reason in ("already_retrying", "already_active")
                else (503 if reason == "client_not_ready" else 404)
            )
        )
        return _error(reason, "unable to resume download task", status)
    return jsonify(
        service.build_summary(
            hide_file_name=_hide_file_name_flag(),
            application=application,
        )
    )


@api_bp.route("/downloads/<path:task_key>/retry", methods=["POST"])
@login_required
@_require_mutation("configure web_login_secret to control downloads remotely")
def retry_download(task_key: str):
    """Retry a single failed download task."""
    application = _application()
    if application is None:
        return _error("not_ready", "application is not initialized", 503)
    body = _json_object() or {}
    try:
        ok, reason = service.retry_download_task(
            task_key, application, force=bool(body.get("force"))
        )
    except TimeoutError:
        return _error("timeout", "timed out retrying download task", 504)
    except RuntimeError:
        return _error("not_ready", "application event loop is unavailable", 503)
    except Exception as exc:  # pylint: disable=broad-except
        logger.warning(f"retry_download failed for {task_key}: {exc}")
        return _error("internal_error", "failed to retry download task", 500)
    if not ok:
        status = (
            400
            if reason in ("invalid_task_id", "not_failed")
            else (
                409
                if reason in ("already_retrying", "already_active")
                else (503 if reason == "client_not_ready" else 404)
            )
        )
        return _error(reason, "unable to retry download task", status)
    return jsonify(
        service.build_summary(
            hide_file_name=_hide_file_name_flag(),
            application=application,
        )
    )


@api_bp.route("/downloads/retry-failed", methods=["POST"])
@login_required
@_require_mutation("configure web_login_secret to control downloads remotely")
def retry_failed_downloads():
    """Schedule a background batch-retry job for matching failed tasks."""
    application = _application()
    if application is None:
        return _error("not_ready", "application is not initialized", 503)
    body = _json_object() or {}
    raw_msg_ids = body.get("message_ids")
    message_ids = raw_msg_ids if isinstance(raw_msg_ids, list) else None
    try:
        result = service.start_retry_all_failed_job(
            application,
            chat_id=body.get("chat_id"),
            source=body.get("source") or None,
            media_group_id=body.get("media_group_id") or None,
            message_ids=message_ids,
            force=bool(body.get("force")),
        )
    except service.TooManyJobsError as exc:
        return _error("too_many_jobs", str(exc), 429)
    except RuntimeError:
        return _error("not_ready", "application event loop is unavailable", 503)
    except Exception as exc:  # pylint: disable=broad-except
        logger.warning(f"retry_failed_downloads failed: {exc}")
        return _error("internal_error", "failed to schedule batch retry", 500)
    result["summary"] = service.build_summary(
        hide_file_name=_hide_file_name_flag(),
        application=application,
    )
    return jsonify(result), 202


@api_bp.route("/downloads/retry-failed/<string:job_id>", methods=["GET"])
@login_required
def retry_failed_job_status(job_id: str):
    """Read the status of an async batch-retry job."""
    if not read_authorized():
        return _error(
            "auth_required",
            "configure web_login_secret to access remotely",
            403,
        )
    job = service.get_retry_job_status(job_id)
    if job is None:
        return _error("not_found", "retry job not found", 404)
    return jsonify(job)


@api_bp.route("/downloads/<path:task_key>/cancel", methods=["POST"])
@login_required
@_require_mutation("configure web_login_secret to control downloads remotely")
def cancel_download(task_key: str):
    """Cancel a single pending, paused, or downloading task."""
    ok, reason = service.cancel_download_task(task_key)
    if not ok:
        status = 400 if reason == "invalid_task_id" else 404
        return _error(reason, "unable to cancel download task", status)
    return jsonify(
        service.build_summary(
            hide_file_name=_hide_file_name_flag(),
            application=_application(),
        )
    )


@api_bp.route("/downloads/batch", methods=["POST"])
@login_required
@_require_mutation("configure web_login_secret to control downloads remotely")
def batch_downloads():  # pylint: disable=too-many-return-statements
    """Apply pause/resume/retry/cancel/delete to selected download tasks."""
    data = _json_object()
    if data is None:
        return _error("invalid_request", "body must be a JSON object", 400)
    action = data.get("action")
    if action not in service.BATCH_ACTIONS:
        return _error(
            "invalid_request",
            "action must be pause, resume, retry, cancel or delete",
            400,
        )
    raw_keys = data.get("task_keys")
    raw_filter = data.get("filter")
    hide_file_name = _hide_file_name_flag()
    if raw_filter is not None:
        if not isinstance(raw_filter, dict):
            return _error("invalid_request", "filter must be an object", 400)
        if "tab" not in raw_filter or raw_filter.get("tab") in (None, ""):
            return _error("invalid_request", "filter.tab is required", 400)
        filter_tab = str(raw_filter.get("tab")).strip()
        if filter_tab not in ("active", "queued", "paused", "failed", "done", "all"):
            return _error(
                "invalid_request",
                "filter.tab must be active, queued, paused, failed, done or all",
                400,
            )
        filter_status = str(raw_filter.get("status") or "").strip().lower()
        if filter_status and filter_status not in service.VALID_STATUSES:
            return _error("invalid_request", "unsupported status filter", 400)
        filter_query = str(raw_filter.get("q") or "")[:MAX_QUERY_LENGTH]
        filter_source = str(raw_filter.get("source") or "").strip().lower()
        raw_excluded = raw_filter.get("excluded_task_keys")
        if raw_excluded is None:
            raw_excluded = data.get("excluded_task_keys")
        excluded_keys: set[str] = set()
        if raw_excluded is not None:
            if not isinstance(raw_excluded, list):
                return _error(
                    "invalid_request", "excluded_task_keys must be a list", 400
                )
            if len(raw_excluded) > service.MAX_EXCLUDED_BATCH_KEYS:
                return _error(
                    "invalid_request",
                    (
                        f"at most {service.MAX_EXCLUDED_BATCH_KEYS} "
                        "excluded_task_keys are allowed"
                    ),
                    400,
                )
            excluded_keys = {str(item) for item in raw_excluded if str(item).strip()}
        resolved_keys = service.list_filtered_download_keys(
            tab=filter_tab,
            query=filter_query,
            status=filter_status,
            source=filter_source,
            hide_file_name=hide_file_name,
            limit=service.MAX_BATCH_KEYS + len(excluded_keys) + 1,
        )
        if not resolved_keys:
            application = _application()
            return jsonify(
                {
                    "action": action,
                    "succeeded": 0,
                    "failed": 0,
                    "matched": 0,
                    "results": [],
                    "summary": service.build_summary(
                        hide_file_name=hide_file_name,
                        application=application,
                    ),
                }
            )
        task_keys = [key for key in resolved_keys if key not in excluded_keys]
        if not task_keys:
            application = _application()
            return jsonify(
                {
                    "action": action,
                    "succeeded": 0,
                    "failed": 0,
                    "matched": 0,
                    "results": [],
                    "summary": service.build_summary(
                        hide_file_name=hide_file_name,
                        application=application,
                    ),
                }
            )
    else:
        if not isinstance(raw_keys, list):
            return _error("invalid_request", "task_keys must be a list", 400)
        task_keys = [str(item) for item in raw_keys if str(item).strip()]
        if not task_keys:
            return _error("invalid_request", "task_keys must not be empty", 400)
    if len(task_keys) > service.MAX_BATCH_KEYS:
        return _error(
            "invalid_request",
            f"at most {service.MAX_BATCH_KEYS} task_keys are allowed",
            400,
        )
    application = _application()
    if action in ("resume", "retry"):
        if application is None:
            return _error("not_ready", "application is not initialized", 503)
        try:
            result = service.start_batch_download_job(
                action,
                task_keys,
                application,
                force=bool(data.get("force")),
            )
        except service.TooManyJobsError as exc:
            return _error("too_many_jobs", str(exc), 429)
        except RuntimeError:
            return _error("not_ready", "application event loop is unavailable", 503)
        result["matched"] = len(task_keys)
        result["summary"] = service.build_summary(
            hide_file_name=hide_file_name,
            application=application,
        )
        return jsonify(result), 202
    result = service.batch_download_action(
        action,
        task_keys,
        application,
        force=bool(data.get("force")),
    )
    result["matched"] = len(task_keys)
    result["summary"] = service.build_summary(
        hide_file_name=hide_file_name,
        application=application,
    )
    return jsonify(result)


@api_bp.route("/downloads/batch/<string:job_id>", methods=["GET"])
@login_required
def batch_download_job_status(job_id: str):
    """Read the status of an async batch resume/retry job."""
    if not read_authorized():
        return _error(
            "auth_required",
            "configure web_login_secret to access remotely",
            403,
        )
    job = service.get_batch_job_status(job_id)
    if job is None:
        return _error("not_found", "batch job not found", 404)
    job["summary"] = service.build_summary(
        hide_file_name=_hide_file_name_flag(),
        application=_application(),
    )
    return jsonify(job)


@api_bp.route("/downloads/clear-queued", methods=["POST"])
@login_required
@_require_mutation("configure web_login_secret to control downloads remotely")
def clear_queued():
    """Clear pending queued tasks without touching downloading/paused/history rows."""
    result = service.clear_queued_downloads()
    result["summary"] = service.build_summary(
        hide_file_name=_hide_file_name_flag(),
        application=_application(),
    )
    return jsonify(result)


@api_bp.route("/downloads/clear-done", methods=["POST"])
@login_required
@_require_mutation("configure web_login_secret to control downloads remotely")
def clear_done():
    """Clear completed/failed/skipped task history from memory."""
    result = service.clear_completed_downloads()
    result["summary"] = service.build_summary(
        hide_file_name=_hide_file_name_flag(),
        application=_application(),
    )
    return jsonify(result)


@api_bp.route("/bot", methods=["GET"])
@login_required
def bot_status():
    """Read live Telegram Bot tasks, listen rules, and global filter."""
    if not read_authorized():
        return _error(
            "auth_required",
            "configure web_login_secret to access remotely",
            403,
        )
    return jsonify(service.build_bot_status())


@api_bp.route("/bot/filter", methods=["PATCH"])
@login_required
@_require_mutation("configure web_login_secret to modify settings remotely")
def bot_filter():
    """Validate and update the Bot's global download filter."""
    payload = _json_object()
    if payload is None or "download_filter" not in payload:
        return _error("invalid_request", 'body must be {"download_filter": "..."}', 400)
    raw_filter = payload.get("download_filter")
    if raw_filter is not None and not isinstance(raw_filter, str):
        return _error("invalid_request", "download_filter must be a string", 400)
    try:
        ok, err, state = service.update_bot_filter(
            raw_filter or "", application=_application()
        )
    except TimeoutError:
        logger.warning("Timed out waiting for event loop to update bot filter")
        return _error("timeout", "timed out updating bot filter", 504)
    except RuntimeError:
        logger.exception("Event loop unavailable while updating bot filter")
        return _error("not_ready", "application event loop is unavailable", 503)
    except OSError:
        logger.exception("Failed to persist bot.yaml update")
        return _error("write_failed", "failed to write bot config file", 500)
    if not ok:
        if err == "bot_unavailable":
            return _error("not_ready", "telegram bot is not available", 503)
        return _error("invalid_request", err, 400)
    return jsonify(state)


@api_bp.route("/bot/tasks/<string:task_id>/stop", methods=["POST"])
@login_required
@_require_mutation("configure web_login_secret to control downloads remotely")
def bot_stop_task(task_id: str):
    """Stop a specific Bot task or all Bot tasks."""
    try:
        stopped = service.stop_bot_task(task_id, application=_application())
    except TimeoutError:
        return _error("timeout", "timed out stopping bot task", 504)
    except RuntimeError:
        return _error("not_ready", "application event loop is unavailable", 503)
    if not stopped:
        return _error("not_found", "bot task not found", 404)
    return jsonify(service.build_bot_status())


@api_bp.route("/bot/listen/<path:chat_id>", methods=["DELETE"])
@login_required
@_require_mutation("configure web_login_secret to control downloads remotely")
def bot_stop_listen(chat_id: str):
    """Stop an active Bot listen_forward rule."""
    try:
        stopped = service.stop_bot_listen_rule(chat_id, application=_application())
    except TimeoutError:
        return _error("timeout", "timed out stopping listen rule", 504)
    except RuntimeError:
        return _error("not_ready", "application event loop is unavailable", 503)
    if not stopped:
        return _error("not_found", "listen rule not found", 404)
    return jsonify(service.build_bot_status())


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


def _handle_chat_error(exc: Exception):
    """Map chat service exceptions to consistent JSON API responses."""
    if isinstance(exc, chats_service.ChatNotFoundError):
        return _error("not_found", "chat configuration not found", 404)
    if isinstance(exc, chats_service.ChatValidationError):
        return (
            jsonify(
                {
                    "error": "invalid_request",
                    "message": "invalid chat configuration",
                    "fields": exc.fields,
                }
            ),
            400,
        )
    if isinstance(exc, chats_service.ClientNotReadyError):
        return _error("client_not_ready", "telegram client is not ready", 503)
    if isinstance(exc, TimeoutError):
        logger.warning("Timed out waiting for event loop to apply chat update")
        return _error("timeout", "timed out applying chat update", 504)
    if isinstance(exc, RuntimeError):
        logger.exception("Event loop unavailable while applying chat update")
        return _error("not_ready", "application event loop is unavailable", 503)
    if isinstance(exc, OSError):
        logger.exception("Failed to persist chat configuration update")
        return _error("write_failed", "failed to write config file", 500)
    raise exc


@api_bp.route("/chats", methods=["GET", "POST"])
@login_required
def chats():
    """List or create configured Telegram chats/channels."""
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
        return jsonify(chats_service.list_chats(application))

    if not is_same_origin_request():
        return _error("forbidden", "cross-origin request rejected", 403)
    if not mutation_authorized():
        return _error(
            "auth_required",
            "configure web_login_secret to modify settings remotely",
            403,
        )

    payload = _json_object()
    if payload is None:
        return _error("invalid_request", "body must be a JSON object", 400)

    try:
        return jsonify(chats_service.create_chat(application, payload)), 201
    except (
        chats_service.ChatValidationError,
        chats_service.ClientNotReadyError,
        TimeoutError,
        RuntimeError,
        OSError,
    ) as exc:
        return _handle_chat_error(exc)


@api_bp.route("/chats/<string:chat_key>", methods=["PATCH", "DELETE"])
@login_required
def chat_item(chat_key: str):
    """Update or delete a single configured Telegram chat/channel."""
    application = _application()
    if application is None:
        return _error("not_ready", "application is not initialized", 503)
    if not is_same_origin_request():
        return _error("forbidden", "cross-origin request rejected", 403)
    if not mutation_authorized():
        return _error(
            "auth_required",
            "configure web_login_secret to modify settings remotely",
            403,
        )

    if request.method == "DELETE":
        try:
            return jsonify(chats_service.delete_chat(application, chat_key))
        except (
            chats_service.ChatNotFoundError,
            TimeoutError,
            RuntimeError,
            OSError,
        ) as exc:
            return _handle_chat_error(exc)

    payload = _json_object()
    if payload is None:
        return _error("invalid_request", "body must be a JSON object", 400)

    try:
        return jsonify(chats_service.update_chat(application, chat_key, payload))
    except (
        chats_service.ChatNotFoundError,
        chats_service.ChatValidationError,
        TimeoutError,
        RuntimeError,
        OSError,
    ) as exc:
        return _handle_chat_error(exc)


@api_bp.route("/chats/<string:chat_key>/<string:action>", methods=["POST"])
@login_required
def chat_action(chat_key: str, action: str):
    """Start or stop scanning/downloading for a single configured chat."""
    if action not in ("start", "stop"):
        return _error("invalid_request", "action must be start or stop", 400)
    application = _application()
    if application is None:
        return _error("not_ready", "application is not initialized", 503)
    if not is_same_origin_request():
        return _error("forbidden", "cross-origin request rejected", 403)
    if not mutation_authorized():
        return _error(
            "auth_required",
            "configure web_login_secret to control downloads remotely",
            403,
        )

    try:
        if action == "start":
            return jsonify(chats_service.start_chat(application, chat_key))
        return jsonify(chats_service.stop_chat(application, chat_key))
    except (
        chats_service.ChatNotFoundError,
        chats_service.ClientNotReadyError,
        TimeoutError,
        RuntimeError,
    ) as exc:
        return _handle_chat_error(exc)


@api_bp.route("/transport/status", methods=["GET"])
@login_required
def transport_status():
    """Return live transport-429, RPC FloodWait, DC pool, and AIMD telemetry."""
    if not read_authorized():
        return _error(
            "auth_required",
            "configure web_login_secret to access remotely",
            403,
        )
    application = _application()
    client = getattr(application, "telegram_client", None) if application else None
    return jsonify(fast_download.get_transport_status(client))


@api_bp.route("/transport/clear-cooldown", methods=["POST"])
@login_required
@_require_mutation("configure web_login_secret to control downloads remotely")
def transport_clear_cooldown():
    """Clear active transport-429 and RPC FloodWait cooldown timers."""
    body = _json_object() or {}
    fast_download.clear_transport_cooldowns(reset_events=bool(body.get("reset_events")))
    application = _application()
    client = getattr(application, "telegram_client", None) if application else None
    return jsonify(fast_download.get_transport_status(client))


@api_bp.route("/logs", methods=["GET"])
@login_required
def get_logs():
    """Return buffered log entries matching optional level and keyword filters."""
    if not read_authorized():
        return _error(
            "auth_required",
            "configure web_login_secret to access remotely",
            403,
        )
    raw_after = request.args.get("after_id", "0")
    raw_limit = request.args.get("limit", "200")
    level = request.args.get("level", "").strip().upper()
    query = request.args.get("q", "")[:MAX_QUERY_LENGTH]
    try:
        after_id = int(raw_after)
        limit = int(raw_limit)
    except ValueError:
        return _error("invalid_request", "after_id and limit must be integers", 400)
    if level and level not in log_stream.VALID_LOG_LEVELS:
        return _error("invalid_request", "unsupported log level filter", 400)
    return jsonify(
        log_stream.snapshot(
            after_id=after_id,
            limit=limit,
            level=level,
            query=query,
        )
    )


@api_bp.route("/logs/clear", methods=["POST"])
@login_required
@_require_mutation("configure web_login_secret to clear logs remotely")
def clear_logs():
    """Clear the in-memory live log buffer without deleting disk log files."""
    cleared = log_stream.clear_buffer()
    payload = {"cleared": cleared}
    payload.update(log_stream.stats())
    return jsonify(payload)
