"""REST API blueprint for filters, history pull jobs, and Cron subscriptions."""

from __future__ import annotations

import asyncio
import functools
import time
from typing import Any, Callable, cast

from flask import Blueprint, current_app, jsonify, request
from flask_login import login_required
from loguru import logger

from module import dedup, subscriptions, sync_engine
from module.ad_filter import (
    AD_ACTIONS,
    AD_MODES,
    AdFilterPolicy,
    evaluate_sample_ad,
    list_rule_packs,
    validate_ad_filter_policy,
)
from module.media_filter import (
    MediaFilterPolicy,
    evaluate_media_attributes,
    list_presets,
    resolve_file_extension,
    validate_media_filter_policy,
)
from module.message_source import normalize_hashtags, parse_date_to_epoch
from module.web.auth import is_same_origin_request, mutation_authorized, read_authorized
from module.web.chats import normalize_chat_id, validate_download_filter

sync_bp = Blueprint("sync_api", __name__, url_prefix="/api/v1")


def _application():
    """Return the bound Application instance from Flask config."""
    return current_app.config.get("TMD_APPLICATION")


def _error(code: str, message: str, status: int, fields: dict[str, str] | None = None):
    """Build a standardized JSON error response tuple."""
    body: dict[str, Any] = {"error": code, "message": message}
    if fields:
        body["fields"] = fields
    return jsonify(body), status


def _json_object() -> dict[str, Any] | None:
    """Parse request JSON and return it only when it is a dict."""
    data = request.get_json(silent=True)
    return data if isinstance(data, dict) else None


def _require_mutation(auth_message: str):
    """Enforce same-origin and remote authentication checks for mutations."""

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


def _require_read():
    """Return a 403 error response when remote read access is unauthorized."""
    if not read_authorized():
        return _error(
            "auth_required",
            "configure web_login_secret to access remotely",
            403,
        )
    return None


def _run_coro_on_loop(
    application: Any, coro_factory: Callable[[], Any], timeout: float = 60.0
):
    """Execute an async coroutine safely on the application event loop."""
    loop = getattr(application, "loop", None)
    if loop is not None and loop.is_running():
        future = asyncio.run_coroutine_threadsafe(coro_factory(), loop)
        try:
            return future.result(timeout=timeout)
        except TimeoutError:
            future.cancel()
            raise
    raise RuntimeError("application event loop is unavailable")


def _build_sync_spec(  # pylint: disable=too-many-locals
    payload: dict[str, Any], application: Any
) -> tuple[sync_engine.SyncSpec | None, dict[str, str]]:
    """Validate and construct a SyncSpec from a REST request payload."""
    errors: dict[str, str] = {}
    chat_id = normalize_chat_id(payload.get("chat_id"), "chat_id", errors)
    kind = str(payload.get("kind") or "download").strip().lower()
    if kind not in ("download", "forward", "both"):
        errors["kind"] = "must be download, forward, or both"

    upload_dst = None
    raw_dst = payload.get("upload_telegram_chat_id")
    if raw_dst not in (None, ""):
        upload_dst = normalize_chat_id(
            raw_dst, "upload_telegram_chat_id", errors, required=False
        )
    if kind in ("forward", "both") and upload_dst is None:
        errors["upload_telegram_chat_id"] = "destination chat is required"

    tz_name = str(payload.get("timezone") or "UTC").strip() or "UTC"
    start_date = str(payload.get("start_date") or "").strip() or None
    end_date = str(payload.get("end_date") or "").strip() or None
    start_ts = (
        parse_date_to_epoch(start_date, tz_name=tz_name, end_of_day=False)
        if start_date
        else None
    )
    end_ts = (
        parse_date_to_epoch(end_date, tz_name=tz_name, end_of_day=True)
        if end_date
        else None
    )
    if start_date and start_ts is None:
        errors["start_date"] = "invalid date format (expected YYYY-MM-DD or ISO)"
    if end_date and end_ts is None:
        errors["end_date"] = "invalid date format (expected YYYY-MM-DD or ISO)"
    if start_ts is not None and end_ts is not None and start_ts > end_ts:
        errors["end_date"] = "end_date must not precede start_date"

    media_norm, media_errs = validate_media_filter_policy(payload.get("media_filter"))
    errors.update(media_errs)
    ad_raw = payload.get("ad_policy")
    ad_norm, ad_errs = validate_ad_filter_policy(
        ad_raw if ad_raw is not None else getattr(application, "ad_filter", None)
    )
    errors.update(ad_errs)
    custom_norm, custom_err = validate_download_filter(
        payload.get("custom_filter") or ""
    )
    if custom_err:
        errors["custom_filter"] = custom_err

    if errors or chat_id is None:
        return None, errors

    try:
        source_topic_id = max(int(payload.get("source_topic_id") or 0), 0)
        target_topic_id = max(int(payload.get("target_topic_id") or 0), 0)
        limit = max(int(payload.get("limit") or 0), 0)
    except (TypeError, ValueError):
        return None, {"payload": "topic IDs and limit must be integers"}
    if limit > 1_000_000:
        return None, {"limit": "limit must be <= 1000000"}

    spec = sync_engine.SyncSpec(
        job_type="history_pull",
        chat_id=str(chat_id),
        chat_title=str(payload.get("chat_title") or chat_id),
        source_topic_id=source_topic_id,
        source_topic_title=str(payload.get("source_topic_title") or ""),
        kind=kind,
        upload_telegram_chat_id=str(upload_dst) if upload_dst is not None else None,
        target_topic_id=target_topic_id,
        has_protected_content=bool(payload.get("has_protected_content", False)),
        start_date=start_date,
        end_date=end_date,
        timezone=tz_name,
        start_ts=start_ts,
        end_ts=end_ts,
        hashtags=normalize_hashtags(payload.get("hashtags")),
        tag_mode="all" if str(payload.get("tag_mode")).lower() == "all" else "any",
        include_album=bool(payload.get("include_album", True)),
        media_filter=media_norm,
        ad_policy=ad_norm,
        custom_filter=custom_norm or "",
        dedup_enabled=bool(
            payload.get("dedup_enabled", getattr(application, "dedup_enabled", True))
        ),
        re_download_if_deleted=bool(
            payload.get(
                "re_download_if_deleted",
                getattr(application, "re_download_if_deleted", False),
            )
        ),
        limit=limit,
    )
    return spec, {}


@sync_bp.route("/filters/presets", methods=["GET"])
@login_required
def filter_presets():
    """Return built-in file type presets, ad rule packs, and dedup stats."""
    denied = _require_read()
    if denied:
        return denied
    return jsonify(
        {
            "media_presets": list_presets(),
            "ad_packs": list_rule_packs(),
            "ad_modes": [
                {"id": mode_id, "threshold": threshold}
                for mode_id, threshold in AD_MODES.items()
            ],
            "ad_actions": list(AD_ACTIONS),
            "dedup_stats": dedup.get_dedup_stats(),
        }
    )


@sync_bp.route("/filters/test", methods=["POST"])
@login_required
@_require_mutation("configure web_login_secret to test filter rules remotely")
def test_filters():  # pylint: disable=too-many-locals
    """Dry-test a sample message against media and ad filter rules."""
    application = _application()
    payload = _json_object()
    if payload is None:
        return _error("invalid_request", "body must be a JSON object", 400)
    sample = (
        payload.get("sample") if isinstance(payload.get("sample"), dict) else payload
    )

    media_raw = payload.get("media_filter")
    if media_raw is None:
        media_policy = MediaFilterPolicy.from_dict(
            getattr(application, "default_media_filter", None)
        )
    else:
        media_norm, media_errs = validate_media_filter_policy(media_raw)
        if media_errs:
            return _error("invalid_request", "invalid media filter", 400, media_errs)
        media_policy = MediaFilterPolicy.from_dict(media_norm)

    ad_raw = payload.get("ad_policy")
    if ad_raw is None:
        ad_policy = (
            application.get_ad_policy()
            if application is not None and hasattr(application, "get_ad_policy")
            else AdFilterPolicy()
        )
    else:
        ad_norm, ad_errs = validate_ad_filter_policy(ad_raw)
        if ad_errs:
            return _error("invalid_request", "invalid ad filter", 400, ad_errs)
        ad_policy = AdFilterPolicy.from_dict(ad_norm)
        if application is not None:
            ad_policy = ad_policy.merge_legacy_keywords(
                getattr(application, "filter_advertisement_list", None)
            )

    class _SampleMedia:
        """Lightweight mock media carrier for extension evaluation."""

        def __init__(self, data: dict[str, Any]):
            self.file_name = data.get("file_name") or ""
            self.mime_type = data.get("mime_type") or ""

    def _parse_sample_int(key: str, *, allow_none: bool = False):
        raw_val = sample.get(key)
        if raw_val in (None, ""):
            return None if allow_none else 0, None
        if isinstance(raw_val, bool):
            return None, f"sample.{key} must be a non-negative integer"
        try:
            parsed = int(raw_val)
        except (TypeError, ValueError):
            return None, f"sample.{key} must be a non-negative integer"
        if parsed < 0:
            return None, f"sample.{key} must be a non-negative integer"
        return parsed, None

    size_bytes, err_s = _parse_sample_int("size_bytes", allow_none=False)
    duration, err_d = _parse_sample_int("duration", allow_none=True)
    width, err_w = _parse_sample_int("width", allow_none=True)
    height, err_h = _parse_sample_int("height", allow_none=True)
    sample_errs = {
        k: v
        for k, v in (
            ("sample.size_bytes", err_s),
            ("sample.duration", err_d),
            ("sample.width", err_w),
            ("sample.height", err_h),
        )
        if v
    }
    if sample_errs:
        return _error("invalid_request", "invalid sample attributes", 400, sample_errs)

    media_type = str(sample.get("media_type") or "document")
    ext = resolve_file_extension(_SampleMedia(sample), media_type)

    media_dec = evaluate_media_attributes(
        media_policy,
        media_type=media_type,
        extension=ext,
        size_bytes=int(size_bytes or 0),
        duration=duration,
        width=width,
        height=height,
    )
    ad_dec = evaluate_sample_ad(sample, ad_policy)
    return jsonify(
        {
            "media": {
                "allowed": media_dec.allowed,
                "reason": media_dec.reason,
                "media_type": media_dec.media_type,
                "extension": media_dec.extension,
                "category": media_dec.category,
                "size_bytes": media_dec.size_bytes,
            },
            "ad": ad_dec.to_dict(),
        }
    )


@sync_bp.route("/history/preview", methods=["POST"])
@login_required
@_require_mutation("configure web_login_secret to preview history remotely")
def history_preview():
    """Run a bounded dry-run scan over date range / hashtags / topic."""
    application = _application()
    if application is None:
        return _error("not_ready", "application is not initialized", 503)
    client = getattr(application, "telegram_client", None)
    if client is None:
        return _error("client_not_ready", "telegram client is not ready", 503)

    payload = _json_object()
    if payload is None:
        return _error("invalid_request", "body must be a JSON object", 400)
    spec, errs = _build_sync_spec(payload, application)
    if errs or spec is None:
        return _error("invalid_request", "invalid history query", 400, errs)

    raw_max = payload.get("max_scan", 200)
    try:
        max_scan = max(1, min(int(raw_max or 200), 500))
    except (TypeError, ValueError):
        max_scan = 200

    try:
        result = _run_coro_on_loop(
            application,
            lambda: sync_engine.preview_history(
                client, application, spec, max_scan=max_scan
            ),
            timeout=60.0,
        )
    except TimeoutError:
        return _error("timeout", "history preview timed out", 504)
    except Exception as exc:
        logger.warning(f"history_preview failed: {exc}")
        return _error("preview_failed", str(exc), 500)
    return jsonify(result)


@sync_bp.route("/jobs", methods=["GET", "POST"])
@login_required
def jobs_collection():
    """List sync jobs or launch a new batch history pull job."""
    application = _application()
    if application is None:
        return _error("not_ready", "application is not initialized", 503)

    if request.method == "GET":
        denied = _require_read()
        if denied:
            return denied
        status_filter = request.args.get("status", "").strip() or None
        job_type = request.args.get("job_type", "").strip() or None
        sub_id = request.args.get("subscription_id", "").strip() or None
        raw_limit = request.args.get("limit", "50")
        try:
            limit = int(raw_limit)
        except ValueError:
            limit = 50
        return jsonify(
            {
                "items": sync_engine.list_jobs(
                    status=status_filter,
                    job_type=job_type,
                    subscription_id=sub_id,
                    limit=limit,
                )
            }
        )

    if not is_same_origin_request():
        return _error("forbidden", "cross-origin request rejected", 403)
    if not mutation_authorized():
        return _error("auth_required", "configure web_login_secret to start jobs", 403)

    client = getattr(application, "telegram_client", None)
    add_fn = getattr(application, "add_download_task_fn", None)
    forward_fn = getattr(application, "forward_task_fn", None)
    loop = getattr(application, "loop", None)
    if client is None or not callable(add_fn) or loop is None or not loop.is_running():
        return _error("client_not_ready", "telegram client is not ready", 503)

    payload = _json_object()
    if payload is None:
        return _error("invalid_request", "body must be a JSON object", 400)
    spec, errs = _build_sync_spec(payload, application)
    if errs or spec is None:
        return _error("invalid_request", "invalid job specification", 400, errs)

    slot_token = f"pending:{id(spec)}:{time.monotonic_ns()}"
    if not sync_engine.try_reserve_job_slot(slot_token):
        return _error(
            "too_many_jobs",
            (
                f"at most {sync_engine.MAX_CONCURRENT_SYNC_JOBS} "
                "concurrent sync jobs are allowed"
            ),
            429,
        )

    try:
        job = sync_engine.create_job(spec)
        fut = asyncio.run_coroutine_threadsafe(
            sync_engine.execute_sync_job(
                client,
                application,
                job["id"],
                spec,
                add_download_fn=add_fn,
                forward_fn=forward_fn,
                wait_for_downloads=True,
            ),
            loop,
        )
    except BaseException:
        sync_engine.release_job_slot(slot_token)
        raise

    def _on_job_done(done_fut):
        sync_engine.release_job_slot(slot_token)
        if not done_fut.cancelled() and done_fut.exception() is not None:
            logger.warning(f"Sync job {job['id']} failed: {done_fut.exception()}")

    fut.add_done_callback(_on_job_done)
    return jsonify({"item": job}), 201


@sync_bp.route("/jobs/<string:job_id>", methods=["GET", "DELETE"])
@login_required
def job_detail(job_id: str):
    """Fetch or delete a single sync job."""
    if request.method == "GET":
        denied = _require_read()
        if denied:
            return denied
        job = sync_engine.get_job(job_id)
        if job is None:
            return _error("not_found", "job not found", 404)
        return jsonify({"item": job})

    if not is_same_origin_request():
        return _error("forbidden", "cross-origin request rejected", 403)
    if not mutation_authorized():
        return _error("auth_required", "configure web_login_secret to delete jobs", 403)
    if not sync_engine.delete_job(job_id):
        return _error("not_found", "job not found", 404)
    return jsonify({"deleted": job_id})


@sync_bp.route("/jobs/<string:job_id>/items", methods=["GET"])
@login_required
def job_items(job_id: str):
    """List per-message outcomes (with skip reasons and ad scores) for a job."""
    denied = _require_read()
    if denied:
        return denied
    if sync_engine.get_job(job_id) is None:
        return _error("not_found", "job not found", 404)
    status_filter = request.args.get("status", "").strip() or None
    try:
        limit = max(1, min(int(request.args.get("limit", "100")), 500))
    except ValueError:
        limit = 100
    items = sync_engine.list_job_items(job_id, status=status_filter, limit=limit)
    application = _application()
    if bool(getattr(application, "hide_file_name", False)):
        for item in items:
            if item.get("file_name"):
                item["file_name"] = "****"
            item["file_path"] = ""
    return jsonify({"items": items})


@sync_bp.route("/jobs/<string:job_id>/cancel", methods=["POST"])
@login_required
@_require_mutation("configure web_login_secret to cancel jobs remotely")
def job_cancel(job_id: str):
    """Cancel an active sync job."""
    if not sync_engine.cancel_job(job_id):
        return _error("not_found", "job not found", 404)
    return jsonify({"item": sync_engine.get_job(job_id)})


@sync_bp.route("/subscriptions/validate-cron", methods=["POST"])
@login_required
@_require_mutation("configure web_login_secret to validate schedules remotely")
def validate_cron_endpoint():
    """Validate a Cron/daily/interval schedule and return the next 5 run times."""
    payload = _json_object()
    if payload is None:
        return _error("invalid_request", "body must be a JSON object", 400)
    raw_sched = (
        payload.get("schedule")
        if isinstance(payload.get("schedule"), dict)
        else payload
    )
    norm, errs = subscriptions.validate_schedule(raw_sched)
    if errs:
        return _error("invalid_request", "invalid schedule", 400, errs)
    return jsonify(
        {
            "valid": True,
            "schedule": norm,
            "next_runs": subscriptions.preview_schedule_runs(norm, count=5),
        }
    )


@sync_bp.route("/subscriptions", methods=["GET", "POST"])
@login_required
def subscriptions_collection():
    """List or create persistent scheduled subscriptions."""
    application = _application()
    if request.method == "GET":
        denied = _require_read()
        if denied:
            return denied
        return jsonify(
            {
                "items": subscriptions.list_subscriptions(),
                "scheduler_ready": getattr(application, "scheduler", None) is not None,
            }
        )

    if not is_same_origin_request():
        return _error("forbidden", "cross-origin request rejected", 403)
    if not mutation_authorized():
        return _error(
            "auth_required",
            "configure web_login_secret to manage subscriptions remotely",
            403,
        )
    payload = _json_object()
    if payload is None:
        return _error("invalid_request", "body must be a JSON object", 400)
    run_now = bool(payload.pop("run_now", False))
    norm, errs = subscriptions.validate_subscription_payload(payload, creating=True)
    if errs:
        return _error("invalid_request", "invalid subscription", 400, errs)
    created = subscriptions.create_subscription(norm, run_immediately=run_now)
    scheduler = getattr(application, "scheduler", None)
    if scheduler is not None:
        scheduler.wake()
    return jsonify({"item": created, "items": subscriptions.list_subscriptions()}), 201


@sync_bp.route("/subscriptions/<string:sub_id>", methods=["GET", "PATCH", "DELETE"])
@login_required
def subscription_detail(sub_id: str):  # pylint: disable=too-many-return-statements
    """Fetch, update, or delete one subscription."""
    application = _application()
    if request.method == "GET":
        denied = _require_read()
        if denied:
            return denied
        sub = subscriptions.get_subscription(sub_id)
        if sub is None:
            return _error("not_found", "subscription not found", 404)
        return jsonify({"item": sub})

    if not is_same_origin_request():
        return _error("forbidden", "cross-origin request rejected", 403)
    if not mutation_authorized():
        return _error(
            "auth_required",
            "configure web_login_secret to manage subscriptions remotely",
            403,
        )

    if request.method == "DELETE":
        if not subscriptions.delete_subscription(sub_id):
            return _error("not_found", "subscription not found", 404)
        scheduler = getattr(application, "scheduler", None)
        if scheduler is not None:
            discard_fn = getattr(scheduler, "discard_subscription", None)
            if callable(discard_fn):
                discard_fn(sub_id)
            scheduler.wake()
        return jsonify({"deleted": sub_id, "items": subscriptions.list_subscriptions()})

    payload = _json_object()
    if payload is None:
        return _error("invalid_request", "body must be a JSON object", 400)
    existing = subscriptions.get_subscription(sub_id)
    if existing is None:
        return _error("not_found", "subscription not found", 404)
    norm, errs = subscriptions.validate_subscription_payload(payload, creating=False)
    if not errs:
        eff_kind = norm.get("kind", existing.get("kind"))
        eff_dst = (
            norm["upload_telegram_chat_id"]
            if "upload_telegram_chat_id" in norm
            else existing.get("upload_telegram_chat_id")
        )
        if eff_kind in ("forward", "both") and not eff_dst:
            errs["upload_telegram_chat_id"] = (
                "destination chat is required for forward/both subscriptions"
            )
    if errs:
        return _error("invalid_request", "invalid subscription update", 400, errs)
    updated = subscriptions.update_subscription(sub_id, norm)
    if updated is None:
        return _error("not_found", "subscription not found", 404)
    scheduler = getattr(application, "scheduler", None)
    if scheduler is not None:
        scheduler.wake()
    return jsonify({"item": updated, "items": subscriptions.list_subscriptions()})


@sync_bp.route("/subscriptions/<string:sub_id>/toggle", methods=["POST"])
@login_required
@_require_mutation("configure web_login_secret to toggle subscriptions remotely")
def subscription_toggle(sub_id: str):
    """Enable or disable a subscription."""
    existing = subscriptions.get_subscription(sub_id)
    if existing is None:
        return _error("not_found", "subscription not found", 404)
    updated = subscriptions.update_subscription(
        sub_id, {"enabled": not existing["enabled"]}
    )
    application = _application()
    scheduler = getattr(application, "scheduler", None)
    if scheduler is not None:
        scheduler.wake()
    return jsonify({"item": updated, "items": subscriptions.list_subscriptions()})


@sync_bp.route("/subscriptions/<string:sub_id>/run", methods=["POST"])
@login_required
@_require_mutation("configure web_login_secret to trigger subscriptions remotely")
def subscription_run(sub_id: str):
    """Manually trigger one immediate tick of a subscription."""
    existing = subscriptions.get_subscription(sub_id)
    if existing is None:
        return _error("not_found", "subscription not found", 404)
    application = _application()
    scheduler = getattr(application, "scheduler", None)
    if scheduler is None:
        return _error("client_not_ready", "scheduler is not ready", 503)
    loop = getattr(application, "loop", None)
    if loop is not None and loop.is_running():
        is_running_fn = getattr(scheduler, "is_subscription_running", None)
        if callable(is_running_fn) and is_running_fn(sub_id):
            return (
                jsonify(
                    {"triggered": False, "already_running": True, "item": existing}
                ),
                409,
            )
        fut = asyncio.run_coroutine_threadsafe(scheduler.run_subscription(sub_id), loop)
        fut.add_done_callback(
            lambda f: (
                logger.warning(f"Subscription {sub_id} run failed: {f.exception()}")
                if not f.cancelled() and f.exception() is not None
                else None
            )
        )
        return jsonify({"triggered": True, "item": existing}), 202
    if loop is not None:
        return _error("not_ready", "application event loop is unavailable", 503)
    res = cast(dict[str, Any], asyncio.run(scheduler.run_subscription(sub_id)) or {})
    return jsonify(
        {
            "triggered": True,
            "result": res,
            "item": subscriptions.get_subscription(sub_id),
        }
    )
