"""Subscription CRUD, Cron/interval/daily scheduling math, and retry queue."""

from __future__ import annotations

import json
import re
import secrets
import time
from datetime import datetime, timezone
from typing import Any, Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from croniter import croniter

from module import db as state_db
from module.ad_filter import AdFilterPolicy, validate_ad_filter_policy
from module.media_filter import MediaFilterPolicy, validate_media_filter_policy
from module.message_source import normalize_hashtags

SUB_KINDS = ("download", "forward", "both")
SCHEDULE_TYPES = ("interval", "daily", "cron")
INITIAL_SYNC_MODES = ("new_only", "since_date", "backfill_n")
_TIME_OF_DAY_RE = re.compile(r"^([01]?\d|2[0-3]):([0-5]\d)$")


def _new_sub_id() -> str:
    """Generate a compact unique subscription identifier."""
    return f"sub_{secrets.token_hex(6)}"


def _validate_timezone(tz_name: Any) -> tuple[str, Optional[str]]:
    """Validate an IANA timezone name, falling back to UTC on error."""
    cleaned = str(tz_name or "UTC").strip() or "UTC"
    try:
        ZoneInfo(cleaned)
    except (ZoneInfoNotFoundError, ValueError):
        return "UTC", f"unknown timezone: {cleaned}"
    return cleaned, None


def _schedule_to_cron(schedule: dict[str, Any]) -> Optional[str]:
    """Convert cron or daily schedule dicts into a 5-field cron expression."""
    stype = str(schedule.get("type") or "interval")
    if stype == "cron":
        return str(schedule.get("expr") or "").strip() or None
    if stype == "daily":
        raw_time = str(schedule.get("time_of_day") or "03:00").strip()
        match = _TIME_OF_DAY_RE.match(raw_time)
        if not match:
            return None
        hour, minute = int(match.group(1)), int(match.group(2))
        return f"{minute} {hour} * * *"
    return None


def validate_schedule(raw: Any) -> tuple[dict[str, Any], dict[str, str]]:
    """Validate and normalize a subscription schedule specification."""
    if not isinstance(raw, dict):
        return {}, {"schedule": "must be an object"}
    errors: dict[str, str] = {}
    stype = str(raw.get("type") or "interval").strip().lower()
    if stype not in SCHEDULE_TYPES:
        return {}, {"schedule.type": "must be interval, daily, or cron"}

    tz_name, tz_err = _validate_timezone(raw.get("timezone") or "UTC")
    if tz_err:
        errors["schedule.timezone"] = tz_err

    if stype == "interval":
        raw_minutes = raw.get("interval_minutes", 30)
        if isinstance(raw_minutes, (bool, float)):
            if not isinstance(raw_minutes, bool) and raw_minutes.is_integer():
                raw_minutes = int(raw_minutes)
            else:
                errors["schedule.interval_minutes"] = "must be an integer"
                raw_minutes = 30
        elif not isinstance(raw_minutes, int):
            if (
                isinstance(raw_minutes, str)
                and raw_minutes.strip().lstrip("-").isdigit()
            ):
                raw_minutes = int(raw_minutes.strip())
            else:
                errors["schedule.interval_minutes"] = "must be an integer"
                raw_minutes = 30
        if raw_minutes < 1 or raw_minutes > 10080:
            errors["schedule.interval_minutes"] = "must be between 1 and 10080"
        return {
            "type": "interval",
            "interval_minutes": max(1, min(int(raw_minutes), 10080)),
            "timezone": tz_name,
        }, errors

    if stype == "daily":
        raw_val = raw.get("time_of_day")
        raw_time = "03:00" if raw_val is None else str(raw_val).strip()
        match = _TIME_OF_DAY_RE.match(raw_time)
        if not match:
            errors["schedule.time_of_day"] = "must match HH:MM (24-hour)"
            return {
                "type": "daily",
                "time_of_day": raw_time,
                "timezone": tz_name,
            }, errors
        formatted = f"{int(match.group(1)):02d}:{int(match.group(2)):02d}"
        return {
            "type": "daily",
            "time_of_day": formatted,
            "timezone": tz_name,
        }, errors

    expr = " ".join(str(raw.get("expr") or "").strip().split())
    if not expr:
        errors["schedule.expr"] = "cron expression is required"
    elif len(expr.split()) != 5:
        errors["schedule.expr"] = "must be a 5-field cron expression"
    else:
        try:
            is_ok = croniter.is_valid(expr, strict=True)
        except TypeError:
            is_ok = croniter.is_valid(expr)
        if not is_ok:
            errors["schedule.expr"] = "invalid cron expression"
        else:
            try:
                croniter(expr, datetime.now(ZoneInfo(tz_name))).get_next(datetime)
            except Exception:
                errors["schedule.expr"] = "cron expression yields no valid date"
    return {"type": "cron", "expr": expr, "timezone": tz_name}, errors


def compute_next_run(
    schedule: dict[str, Any],
    after_ts: Optional[float] = None,
) -> float:
    """Compute the next UTC Unix epoch trigger timestamp for a schedule."""
    base_ts = time.time() if after_ts is None else float(after_ts)
    stype = str(schedule.get("type") or "interval")
    if stype == "interval":
        minutes = max(1, int(schedule.get("interval_minutes") or 30))
        return base_ts + minutes * 60.0

    tz_name, _ = _validate_timezone(schedule.get("timezone") or "UTC")
    tz = ZoneInfo(tz_name)
    cron_expr = _schedule_to_cron(schedule)
    if not cron_expr:
        return base_ts + 1800.0
    try:
        is_ok = croniter.is_valid(cron_expr, strict=True)
    except TypeError:
        is_ok = croniter.is_valid(cron_expr)
    if not is_ok:
        return base_ts + 1800.0
    base_dt = datetime.fromtimestamp(base_ts, tz=tz)
    try:
        next_dt = croniter(cron_expr, base_dt).get_next(datetime)
    except Exception:
        return base_ts + 1800.0
    if next_dt.tzinfo is None:
        next_dt = next_dt.replace(tzinfo=tz)
    return float(next_dt.astimezone(timezone.utc).timestamp())


def preview_schedule_runs(
    schedule: dict[str, Any],
    *,
    count: int = 5,
    after_ts: Optional[float] = None,
) -> list[dict[str, Any]]:
    """Return the next ``count`` trigger times as UTC epochs and local ISO strings."""
    tz_name, _ = _validate_timezone(schedule.get("timezone") or "UTC")
    tz = ZoneInfo(tz_name)
    cursor = time.time() if after_ts is None else float(after_ts)
    runs: list[dict[str, Any]] = []
    for _ in range(max(1, min(int(count), 10))):
        cursor = compute_next_run(schedule, after_ts=cursor)
        local_dt = datetime.fromtimestamp(cursor, tz=tz)
        runs.append(
            {
                "epoch": cursor,
                "iso": local_dt.isoformat(),
                "timezone": tz_name,
            }
        )
    return runs


def _parse_json(raw: Any, default: Any) -> Any:
    """Safely parse a JSON column, returning default on mismatch or error."""
    try:
        parsed = json.loads(raw or "")
    except (TypeError, ValueError):
        return default
    return parsed if isinstance(parsed, type(default)) else default


def _sub_from_row(row: Any) -> dict[str, Any]:
    """Convert a SQLite ``subscriptions`` row into a JSON-friendly dict."""
    schedule = _parse_json(row["schedule_json"], {})
    filters = _parse_json(row["filters_json"], {})
    ad_policy = _parse_json(row["ad_policy_json"], {})
    hashtags = _parse_json(row["hashtags_json"], [])
    return {
        "id": str(row["id"]),
        "name": str(row["name"]),
        "enabled": bool(row["enabled"]),
        "kind": str(row["kind"]),
        "chat_id": str(row["chat_id"]),
        "chat_title": str(row["chat_title"] or ""),
        "source_topic_id": int(row["source_topic_id"] or 0),
        "source_topic_title": str(row["source_topic_title"] or ""),
        "upload_telegram_chat_id": (
            ""
            if row["upload_telegram_chat_id"] is None
            else str(row["upload_telegram_chat_id"])
        ),
        "target_topic_id": int(row["target_topic_id"] or 0),
        "has_protected_content": bool(row["has_protected_content"]),
        "hashtags": hashtags,
        "tag_mode": str(row["tag_mode"] or "any"),
        "include_album": bool(row["include_album"]),
        "schedule": schedule,
        "filters": filters,
        "ad_policy": ad_policy,
        "initial_sync": str(row["initial_sync"] or "new_only"),
        "initial_lookback": str(row["initial_lookback"] or ""),
        "re_download_if_deleted": bool(row["re_download_if_deleted"]),
        "last_seen_message_id": int(row["last_seen_message_id"] or 0),
        "last_seen_ts": row["last_seen_ts"],
        "next_run_at": row["next_run_at"],
        "last_run_at": row["last_run_at"],
        "last_status": str(row["last_status"] or "idle"),
        "last_error": str(row["last_error"] or ""),
        "consecutive_failures": int(row["consecutive_failures"] or 0),
        "total_downloaded": int(row["total_downloaded"] or 0),
        "total_forwarded": int(row["total_forwarded"] or 0),
        "total_skipped_ad": int(row["total_skipped_ad"] or 0),
        "total_skipped_dup": int(row["total_skipped_dup"] or 0),
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


# pylint: disable=too-many-locals,too-many-branches,too-many-statements
def validate_subscription_payload(
    payload: dict[str, Any],
    *,
    creating: bool = True,
) -> tuple[dict[str, Any], dict[str, str]]:
    """Validate create/update payload for a subscription."""
    from module.web.chats import (  # pylint: disable=import-outside-toplevel
        normalize_chat_id,
        validate_download_filter,
    )

    errors: dict[str, str] = {}
    out: dict[str, Any] = {}

    if creating or "chat_id" in payload:
        chat_id = normalize_chat_id(payload.get("chat_id"), "chat_id", errors)
        if chat_id is not None:
            out["chat_id"] = str(chat_id)

    if creating or "name" in payload:
        raw_name = str(payload.get("name") or "").strip()
        if not raw_name and creating:
            raw_name = str(
                out.get("chat_id") or payload.get("chat_id") or "Subscription"
            )
        if len(raw_name) > 120:
            errors["name"] = "must be at most 120 characters"
        else:
            out["name"] = raw_name

    if creating or "kind" in payload:
        kind = str(payload.get("kind") or "download").strip().lower()
        if kind not in SUB_KINDS:
            errors["kind"] = "must be download, forward, or both"
        else:
            out["kind"] = kind

    if creating or "upload_telegram_chat_id" in payload:
        raw_dst = payload.get("upload_telegram_chat_id")
        if raw_dst is None or (isinstance(raw_dst, str) and not raw_dst.strip()):
            out["upload_telegram_chat_id"] = None
        else:
            dst_id = normalize_chat_id(
                raw_dst, "upload_telegram_chat_id", errors, required=False
            )
            if "upload_telegram_chat_id" not in errors:
                out["upload_telegram_chat_id"] = str(dst_id)

    effective_kind = out.get("kind", payload.get("kind", "download"))
    if creating and effective_kind in ("forward", "both"):
        if not out.get("upload_telegram_chat_id"):
            errors["upload_telegram_chat_id"] = (
                "destination chat is required for forward/both subscriptions"
            )

    for int_field in ("source_topic_id", "target_topic_id"):
        if int_field in payload or creating:
            raw_val = payload.get(int_field, 0)
            if isinstance(raw_val, bool):
                errors[int_field] = "must be an integer"
            else:
                try:
                    parsed = int(raw_val or 0)
                except (TypeError, ValueError):
                    errors[int_field] = "must be an integer"
                else:
                    if parsed < 0:
                        errors[int_field] = "must be >= 0"
                    else:
                        out[int_field] = parsed

    if "source_topic_title" in payload or creating:
        out["source_topic_title"] = str(
            payload.get("source_topic_title") or ""
        ).strip()[:120]
    if "chat_title" in payload or creating:
        out["chat_title"] = str(payload.get("chat_title") or "").strip()[:160]
    for bool_field, default_bool in (
        ("has_protected_content", False),
        ("enabled", True),
        ("include_album", True),
        ("re_download_if_deleted", False),
    ):
        if bool_field in payload or creating:
            raw_b = payload.get(bool_field, default_bool)
            if not isinstance(raw_b, bool):
                errors[bool_field] = "must be a boolean"
            else:
                out[bool_field] = raw_b
    if "hashtags" in payload or creating:
        out["hashtags"] = normalize_hashtags(payload.get("hashtags"))
    if "tag_mode" in payload or creating:
        raw_mode = payload.get("tag_mode", "any")
        mode = str("any" if raw_mode is None else raw_mode).strip().lower()
        if mode not in ("any", "all"):
            errors["tag_mode"] = "must be any or all"
        else:
            out["tag_mode"] = mode
    if "initial_sync" in payload or creating:
        init_mode = str(payload.get("initial_sync") or "new_only").strip().lower()
        if init_mode not in INITIAL_SYNC_MODES:
            errors["initial_sync"] = "must be new_only, since_date, or backfill_n"
        else:
            out["initial_sync"] = init_mode
    if "initial_lookback" in payload or creating:
        lookback = str(payload.get("initial_lookback") or "").strip()[:64]
        eff_init = out.get("initial_sync", payload.get("initial_sync", "new_only"))
        if eff_init == "backfill_n" and lookback:
            if not lookback.isdigit() or int(lookback) < 1:
                errors["initial_lookback"] = "must be a positive integer"
        elif eff_init == "since_date" and lookback:
            from module.message_source import (  # pylint: disable=import-outside-toplevel
                parse_date_to_epoch,
            )

            if parse_date_to_epoch(lookback) is None:
                errors["initial_lookback"] = "invalid date format"
        out["initial_lookback"] = lookback

    if "schedule" in payload or creating:
        if "schedule" in payload and payload["schedule"] is not None:
            raw_sched = payload["schedule"]
        else:
            raw_sched = {
                "type": "interval",
                "interval_minutes": 30,
                "timezone": "UTC",
            }
        sched, sched_errors = validate_schedule(raw_sched)
        errors.update(sched_errors)
        out["schedule"] = sched

    if "filters" in payload or creating:
        raw_filters = (
            payload["filters"]
            if "filters" in payload and payload["filters"] is not None
            else {}
        )
        if not isinstance(raw_filters, dict):
            errors["filters"] = "must be an object"
        else:
            raw_mf = raw_filters.get("media_filter")
            if raw_mf is not None and not isinstance(raw_mf, dict):
                errors["filters.media_filter"] = "must be an object"
                media_norm = MediaFilterPolicy().to_dict()
            else:
                media_raw = raw_mf if raw_mf is not None else raw_filters
                media_norm, media_errs = validate_media_filter_policy(media_raw)
                errors.update(media_errs)
            custom_raw = raw_filters.get("custom_filter") or raw_filters.get(
                "download_filter", ""
            )
            custom_norm, custom_err = validate_download_filter(custom_raw)
            if custom_err:
                errors["filters.custom_filter"] = custom_err
            out["filters"] = {
                "media_filter": media_norm,
                "custom_filter": custom_norm or "",
                "dedup_enabled": bool(raw_filters.get("dedup_enabled", True)),
            }

    if "ad_policy" in payload or creating:
        raw_ad = payload.get("ad_policy")
        ad_norm, ad_errs = validate_ad_filter_policy(raw_ad)
        errors.update(ad_errs)
        out["ad_policy"] = ad_norm if ad_norm else AdFilterPolicy().to_dict()

    if "last_seen_message_id" in payload:
        raw_last = payload["last_seen_message_id"]
        if isinstance(raw_last, bool) or not isinstance(raw_last, int) or raw_last < 0:
            errors["last_seen_message_id"] = "must be a non-negative integer"
        else:
            out["last_seen_message_id"] = raw_last

    return out, errors


def create_subscription(
    data: dict[str, Any],
    *,
    sub_id: Optional[str] = None,
    run_immediately: bool = False,
) -> dict[str, Any]:
    """Insert a new subscription row and return its serialized representation."""
    now = time.time()
    resolved_id = sub_id or _new_sub_id()
    schedule = data.get("schedule") or {"type": "interval", "interval_minutes": 30}
    enabled = bool(data.get("enabled", True))
    next_run = (
        now
        if (enabled and run_immediately)
        else (compute_next_run(schedule, now) if enabled else None)
    )
    filters = data.get("filters") or {
        "media_filter": MediaFilterPolicy().to_dict(),
        "custom_filter": "",
        "dedup_enabled": True,
    }
    ad_policy = data.get("ad_policy") or AdFilterPolicy().to_dict()
    with state_db.get_db().transaction() as conn:
        conn.execute(
            """
            INSERT INTO subscriptions (
                id, name, enabled, kind, chat_id, chat_title,
                source_topic_id, source_topic_title,
                upload_telegram_chat_id, target_topic_id,
                has_protected_content, hashtags_json, tag_mode, include_album,
                schedule_json, filters_json, ad_policy_json,
                initial_sync, initial_lookback, re_download_if_deleted,
                last_seen_message_id, next_run_at, created_at, updated_at
            ) VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
            """,
            (
                resolved_id,
                str(data.get("name") or data["chat_id"]),
                1 if enabled else 0,
                str(data.get("kind") or "download"),
                str(data["chat_id"]),
                str(data.get("chat_title") or ""),
                int(data.get("source_topic_id") or 0),
                str(data.get("source_topic_title") or ""),
                data.get("upload_telegram_chat_id"),
                int(data.get("target_topic_id") or 0),
                1 if data.get("has_protected_content") else 0,
                json.dumps(data.get("hashtags") or [], ensure_ascii=False),
                str(data.get("tag_mode") or "any"),
                1 if data.get("include_album", True) else 0,
                json.dumps(schedule, ensure_ascii=False),
                json.dumps(filters, ensure_ascii=False),
                json.dumps(ad_policy, ensure_ascii=False),
                str(data.get("initial_sync") or "new_only"),
                str(data.get("initial_lookback") or ""),
                1 if data.get("re_download_if_deleted") else 0,
                int(data.get("last_seen_message_id") or 0),
                next_run,
                now,
                now,
            ),
        )
        row = conn.execute(
            "SELECT * FROM subscriptions WHERE id = ?", (resolved_id,)
        ).fetchone()
    return _sub_from_row(row)


def get_subscription(sub_id: str) -> Optional[dict[str, Any]]:
    """Fetch one subscription by ID."""
    with state_db.get_db().connect() as conn:
        row = conn.execute(
            "SELECT * FROM subscriptions WHERE id = ?", (sub_id,)
        ).fetchone()
    return _sub_from_row(row) if row is not None else None


def list_subscriptions(
    *,
    enabled: Optional[bool] = None,
    kinds: Optional[tuple[str, ...]] = None,
    chat_id: Optional[str] = None,
) -> list[dict[str, Any]]:
    """List persisted subscriptions with optional filtering."""
    clauses: list[str] = []
    params: list[Any] = []
    if enabled is not None:
        clauses.append("enabled = ?")
        params.append(1 if enabled else 0)
    if kinds:
        placeholders = ",".join("?" for _ in kinds)
        clauses.append(f"kind IN ({placeholders})")
        params.extend(kinds)
    if chat_id is not None:
        clauses.append("chat_id = ?")
        params.append(str(chat_id))
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    with state_db.get_db().connect() as conn:
        rows = conn.execute(
            f"SELECT * FROM subscriptions {where} ORDER BY created_at DESC",
            params,
        ).fetchall()
    return [_sub_from_row(row) for row in rows]


def list_due_subscriptions(now: Optional[float] = None) -> list[dict[str, Any]]:
    """Return enabled subscriptions whose next_run_at has elapsed."""
    ts = time.time() if now is None else now
    with state_db.get_db().connect() as conn:
        rows = conn.execute(
            """
            SELECT * FROM subscriptions
            WHERE enabled = 1 AND next_run_at IS NOT NULL AND next_run_at <= ?
            ORDER BY next_run_at ASC
            """,
            (ts,),
        ).fetchall()
    return [_sub_from_row(row) for row in rows]


def next_due_timestamp() -> Optional[float]:
    """Return the earliest upcoming next_run_at across enabled subscriptions."""
    with state_db.get_db().connect() as conn:
        row = conn.execute("""
            SELECT MIN(next_run_at) AS min_next
            FROM subscriptions
            WHERE enabled = 1 AND next_run_at IS NOT NULL
            """).fetchone()
    if row is None or row["min_next"] is None:
        return None
    return float(row["min_next"])


def has_enabled_subscriptions() -> bool:
    """Return True when at least one subscription is enabled."""
    with state_db.get_db().connect() as conn:
        row = conn.execute(
            "SELECT 1 FROM subscriptions WHERE enabled = 1 LIMIT 1"
        ).fetchone()
    return row is not None


def update_subscription(
    sub_id: str,
    updates: dict[str, Any],
) -> Optional[dict[str, Any]]:
    """Apply validated partial updates to a subscription row atomically."""
    col_map: dict[str, tuple[str, Any]] = {
        "name": ("name", str),
        "kind": ("kind", str),
        "chat_id": ("chat_id", str),
        "chat_title": ("chat_title", str),
        "source_topic_id": ("source_topic_id", int),
        "source_topic_title": ("source_topic_title", str),
        "upload_telegram_chat_id": (
            "upload_telegram_chat_id",
            lambda v: None if v is None or str(v).strip() == "" else str(v).strip(),
        ),
        "target_topic_id": ("target_topic_id", int),
        "has_protected_content": ("has_protected_content", lambda v: 1 if v else 0),
        "enabled": ("enabled", lambda v: 1 if v else 0),
        "tag_mode": ("tag_mode", str),
        "include_album": ("include_album", lambda v: 1 if v else 0),
        "initial_sync": ("initial_sync", str),
        "initial_lookback": ("initial_lookback", str),
        "re_download_if_deleted": ("re_download_if_deleted", lambda v: 1 if v else 0),
        "last_seen_message_id": ("last_seen_message_id", int),
        "last_seen_ts": ("last_seen_ts", lambda v: v),
        "next_run_at": ("next_run_at", lambda v: v),
        "last_run_at": ("last_run_at", lambda v: v),
        "last_status": ("last_status", str),
        "last_error": ("last_error", str),
        "consecutive_failures": ("consecutive_failures", int),
    }
    with state_db.get_db().transaction() as conn:
        raw_existing = conn.execute(
            "SELECT * FROM subscriptions WHERE id = ?", (sub_id,)
        ).fetchone()
        if raw_existing is None:
            return None
        existing = _sub_from_row(raw_existing)
        sets: list[str] = ["updated_at = ?"]
        params: list[Any] = [time.time()]
        for key, val in updates.items():
            if key in col_map:
                col, conv = col_map[key]
                sets.append(f"{col} = ?")
                params.append(conv(val))
            elif key == "hashtags":
                sets.append("hashtags_json = ?")
                params.append(json.dumps(val or [], ensure_ascii=False))
            elif key == "schedule":
                sets.append("schedule_json = ?")
                params.append(json.dumps(val or {}, ensure_ascii=False))
            elif key == "filters":
                sets.append("filters_json = ?")
                params.append(json.dumps(val or {}, ensure_ascii=False))
            elif key == "ad_policy":
                sets.append("ad_policy_json = ?")
                params.append(json.dumps(val or {}, ensure_ascii=False))

        if (
            "schedule" in updates or "enabled" in updates
        ) and "next_run_at" not in updates:
            merged_enabled = bool(updates.get("enabled", existing["enabled"]))
            merged_sched = updates.get("schedule", existing["schedule"])
            sets.append("next_run_at = ?")
            params.append(compute_next_run(merged_sched) if merged_enabled else None)

        params.append(sub_id)
        conn.execute(f"UPDATE subscriptions SET {', '.join(sets)} WHERE id = ?", params)
        row = conn.execute(
            "SELECT * FROM subscriptions WHERE id = ?", (sub_id,)
        ).fetchone()
    return _sub_from_row(row) if row is not None else None


def increment_subscription_stats(
    sub_id: str,
    *,
    downloaded: int = 0,
    forwarded: int = 0,
    skipped_ad: int = 0,
    skipped_dup: int = 0,
) -> None:
    """Increment cumulative counters on a subscription."""
    with state_db.get_db().transaction() as conn:
        conn.execute(
            """
            UPDATE subscriptions
            SET total_downloaded = total_downloaded + ?,
                total_forwarded = total_forwarded + ?,
                total_skipped_ad = total_skipped_ad + ?,
                total_skipped_dup = total_skipped_dup + ?,
                updated_at = ?
            WHERE id = ?
            """,
            (
                max(int(downloaded), 0),
                max(int(forwarded), 0),
                max(int(skipped_ad), 0),
                max(int(skipped_dup), 0),
                time.time(),
                sub_id,
            ),
        )


def delete_subscription(sub_id: str) -> bool:
    """Delete a subscription and its retry records."""
    with state_db.get_db().transaction() as conn:
        cur = conn.execute("DELETE FROM subscriptions WHERE id = ?", (sub_id,))
        return bool(cur.rowcount)


def upsert_retry(
    sub_id: str, message_id: int, error: str, *, delay_seconds: float = 300.0
) -> None:
    """Schedule a failed subscription message for delayed retry."""
    now = time.time()
    with state_db.get_db().transaction() as conn:
        conn.execute(
            """
            INSERT INTO subscription_retries (
                subscription_id, message_id, attempts, last_error, next_retry_at
            ) VALUES (?, ?, 1, ?, ?)
            ON CONFLICT(subscription_id, message_id) DO UPDATE SET
                attempts = subscription_retries.attempts + 1,
                last_error = excluded.last_error,
                next_retry_at = excluded.next_retry_at
            """,
            (sub_id, int(message_id), str(error or "")[:500], now + delay_seconds),
        )


def list_due_retries(
    sub_id: str, *, max_attempts: int = 5, now: Optional[float] = None
) -> list[int]:
    """Return message IDs ready to retry for a subscription."""
    ts = time.time() if now is None else now
    with state_db.get_db().connect() as conn:
        rows = conn.execute(
            """
            SELECT message_id FROM subscription_retries
            WHERE subscription_id = ? AND next_retry_at <= ? AND attempts < ?
            ORDER BY next_retry_at ASC
            LIMIT 50
            """,
            (sub_id, ts, max_attempts),
        ).fetchall()
    return [int(row["message_id"]) for row in rows]


def clear_retry(sub_id: str, message_id: int) -> None:
    """Remove a message from a subscription's retry queue."""
    with state_db.get_db().transaction() as conn:
        conn.execute(
            """
            DELETE FROM subscription_retries
            WHERE subscription_id = ? AND message_id = ?
            """,
            (sub_id, int(message_id)),
        )


def find_listen_subscriptions() -> list[dict[str, Any]]:
    """Return active forward/both subscriptions exposed as listen rules."""
    return list_subscriptions(enabled=True, kinds=("forward", "both"))


def upsert_listen_subscription(
    *,
    chat_id: Any,
    chat_title: str,
    upload_telegram_chat_id: Any,
    target_topic_id: int = 0,
    has_protected_content: bool = False,
    custom_filter: str = "",
) -> dict[str, Any]:
    """Create or update a persistent 1-minute forward/both subscription atomically."""
    with state_db.get_db().transaction() as conn:
        rows = conn.execute(
            """
            SELECT * FROM subscriptions
            WHERE chat_id = ? AND kind IN ('forward', 'both')
            ORDER BY created_at ASC
            """,
            (str(chat_id),),
        ).fetchall()
        matched: Optional[dict[str, Any]] = None
        for row in rows:
            sub = _sub_from_row(row)
            if str(sub["upload_telegram_chat_id"]) == str(upload_telegram_chat_id):
                matched = sub
                break
        if matched is not None:
            raw_filters = matched.get("filters")
            existing_filters: dict[str, Any] = (
                raw_filters if isinstance(raw_filters, dict) else {}
            )
            new_filters = {
                "media_filter": existing_filters.get(
                    "media_filter", MediaFilterPolicy().to_dict()
                ),
                "custom_filter": custom_filter or "",
                "dedup_enabled": bool(existing_filters.get("dedup_enabled", True)),
            }
            now = time.time()
            conn.execute(
                """
                UPDATE subscriptions
                SET enabled = 1,
                    chat_title = ?,
                    target_topic_id = ?,
                    has_protected_content = ?,
                    filters_json = ?,
                    next_run_at = ?,
                    updated_at = ?
                WHERE id = ?
                """,
                (
                    chat_title or matched["chat_title"],
                    int(target_topic_id or 0),
                    1 if has_protected_content else 0,
                    json.dumps(new_filters, ensure_ascii=False),
                    now,
                    now,
                    matched["id"],
                ),
            )
            updated_row = conn.execute(
                "SELECT * FROM subscriptions WHERE id = ?", (matched["id"],)
            ).fetchone()
            if updated_row is not None:
                return _sub_from_row(updated_row)

    return create_subscription(
        {
            "name": chat_title or f"Forward {chat_id}",
            "kind": "forward",
            "enabled": True,
            "chat_id": str(chat_id),
            "chat_title": chat_title or str(chat_id),
            "upload_telegram_chat_id": str(upload_telegram_chat_id),
            "target_topic_id": int(target_topic_id or 0),
            "has_protected_content": bool(has_protected_content),
            "schedule": {"type": "interval", "interval_minutes": 1, "timezone": "UTC"},
            "filters": {
                "media_filter": MediaFilterPolicy().to_dict(),
                "custom_filter": custom_filter or "",
                "dedup_enabled": True,
            },
            "ad_policy": AdFilterPolicy().to_dict(),
            "initial_sync": "new_only",
        },
        run_immediately=True,
    )
