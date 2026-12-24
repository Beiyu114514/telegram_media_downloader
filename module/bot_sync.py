"""Bot commands and inline cards for /pull (history pull) and /sub (subscriptions)."""

from __future__ import annotations

import asyncio
import html
from typing import Any, Callable, Optional, Tuple

import pyrogram
from loguru import logger
from pyrogram.types import InlineKeyboardButton, InlineKeyboardMarkup

from module import bot_ui, download_stat, subscriptions, sync_engine, task_hub
from module.ad_filter import AD_MODES
from module.dm_intake import DMIntakeManager
from module.download_stat import DownloadState, get_live_state_and_speed
from module.language import _t
from module.media_filter import MEDIA_TYPE_PRESETS
from module.message_source import normalize_hashtags, parse_date_to_epoch
from module.pyrogram_extension import parse_link, resolve_chat
from utils.format import format_byte

dm_intake = DMIntakeManager()

_PULL_USAGE = (
    "📦 <b>/pull</b>\n"
    "<code>/pull &lt;chat_link&gt; [--from YYYY-MM-DD] [--to YYYY-MM-DD] "
    "[--tag #a,#b] [--mode any|all] [--type video,doc] "
    "[--ad off|lenient|balanced|strict] [--topic ID] [--limit N]</code>"
)
_SUB_USAGE = (
    "🗓 <b>/sub</b>\n"
    "• <code>/sub</code> — list &amp; manage subscriptions\n"
    '• <code>/sub add &lt;link&gt; "&lt;cron&gt;" '
    "[--tag #a] [--type video] [--to dst]</code>\n"
    "• <code>/sub run &lt;id&gt;</code> · <code>pause &lt;id&gt;</code> · "
    "<code>resume &lt;id&gt;</code> · <code>del &lt;id&gt;</code>"
)


_BOOL_FLAGS = {"keep"}


def _split_flags(tokens: list[str]) -> Tuple[list[str], dict[str, str]]:
    """Separate positional arguments, boolean flags, and ``--flag value`` options."""
    positional: list[str] = []
    flags: dict[str, str] = {}
    idx = 0
    while idx < len(tokens):
        tok = tokens[idx]
        if tok.startswith("--"):
            name = tok[2:].lower()
            if name in _BOOL_FLAGS:
                flags[name] = "1"
                idx += 1
                continue
            if idx + 1 < len(tokens):
                flags[name] = tokens[idx + 1]
                idx += 2
                continue
        positional.append(tok)
        idx += 1
    return positional, flags


def _parse_type_presets(raw: Optional[str]) -> Tuple[list[str], list[str]]:
    """Parse comma-separated preset names, returning ``(valid, invalid)``."""
    if not raw:
        return [], []
    aliases = {"doc": "document", "img": "image", "pic": "image", "photo": "image"}
    result: list[str] = []
    invalid: list[str] = []
    for part in raw.split(","):
        key = aliases.get(part.strip().lower(), part.strip().lower())
        if not key:
            continue
        if key in MEDIA_TYPE_PRESETS:
            if key not in result:
                result.append(key)
        else:
            invalid.append(key)
    return result, invalid


def build_subscriptions_card() -> Tuple[str, InlineKeyboardMarkup]:
    """Render the interactive /sub management card from SQLite."""
    items = subscriptions.list_subscriptions()
    lines = [f"🗓 <b>{_t('Subscriptions')}</b> ({len(items)})", ""]
    buttons: list[list[InlineKeyboardButton]] = []
    if not items:
        lines.append(f"<i>{_t('No Subscriptions')}</i>")
    else:
        for sub in items[:10]:
            state_icon = "🟢" if sub["enabled"] else "⏸"
            kind_icon = {"download": "📥", "forward": "↪️", "both": "🔁"}.get(
                sub["kind"], "📥"
            )
            sched = sub.get("schedule") or {}
            sched_txt = (
                f"cron:{sched.get('expr')}"
                if sched.get("type") == "cron"
                else (
                    f"{sched.get('time_of_day')} daily"
                    if sched.get("type") == "daily"
                    else f"{sched.get('interval_minutes', 30)}m"
                )
            )
            safe_name = html.escape(bot_ui.clip_label(sub["name"], 22))
            lines.append(
                f"{state_icon} {kind_icon} <b>{safe_name}</b> "
                f"(<code>{sub['id']}</code>)\n"
                f"   <code>{html.escape(sched_txt)}</code> · "
                f"↓{sub['total_downloaded']} ↪{sub['total_forwarded']} · "
                f"ad:{sub['total_skipped_ad']} dup:{sub['total_skipped_dup']}"
            )
            toggle_cb = f"sub:toggle:{sub['id']}"
            run_cb = f"sub:run:{sub['id']}"
            del_cb = f"sub:del:{sub['id']}"
            buttons.append(
                [
                    InlineKeyboardButton(
                        f"▶️ {bot_ui.clip_label(sub['name'], 10)}",
                        callback_data=run_cb[:64],
                    ),
                    InlineKeyboardButton(
                        "⏸" if sub["enabled"] else "🟢",
                        callback_data=toggle_cb[:64],
                    ),
                    InlineKeyboardButton("🗑", callback_data=del_cb[:64]),
                ]
            )
    buttons.append(
        [
            InlineKeyboardButton(f"🔄 {_t('Refresh')}", callback_data="sub:refresh"),
            InlineKeyboardButton(f"🏠 {_t('Main Menu')}", callback_data="menu:home"),
        ]
    )
    return "\n".join(lines), InlineKeyboardMarkup(buttons)


async def handle_pull_command(  # pylint: disable=too-many-locals,too-many-statements
    bot_inst: Any,
    client: pyrogram.Client,
    message: pyrogram.types.Message,
    user_id: Any,
) -> None:
    """Handle /pull with flags or display interactive usage/wizard entry."""
    text = (message.text or "").strip()
    parts = text.split()[1:]
    if not parts:
        await client.send_message(
            user_id,
            _PULL_USAGE,
            parse_mode=pyrogram.enums.ParseMode.HTML,
        )
        return

    positional, flags = _split_flags(parts)
    if not positional:
        await client.send_message(
            user_id,
            _PULL_USAGE,
            parse_mode=pyrogram.enums.ParseMode.HTML,
        )
        return

    link = positional[0]
    try:
        chat_id, _, topic_id = await parse_link(bot_inst.client, link)
    except Exception as exc:
        await client.send_message(user_id, f"❌ {html.escape(str(exc))}")
        return
    if not chat_id:
        await client.send_message(user_id, _t("Invalid chat link"))
        return

    try:
        entity = await resolve_chat(bot_inst.client, chat_id)
        title = bot_ui.chat_display_name(entity, chat_id)
        resolved_chat_id = str(entity.id)
    except Exception:
        title = str(chat_id)
        resolved_chat_id = str(chat_id)

    presets, bad_presets = _parse_type_presets(flags.get("type"))
    if bad_presets:
        await client.send_message(
            user_id,
            f"❌ Unknown --type preset(s): {html.escape(', '.join(bad_presets))}",
            parse_mode=pyrogram.enums.ParseMode.HTML,
        )
        return
    ad_mode = (flags.get("ad") or "balanced").strip().lower()
    if ad_mode not in AD_MODES:
        ad_mode = "balanced"
    raw_topic = flags.get("topic")
    if raw_topic is not None:
        try:
            src_topic = max(int(raw_topic), 0)
        except ValueError:
            await client.send_message(
                user_id, "❌ Invalid --topic (must be an integer)"
            )
            return
    else:
        src_topic = int(topic_id or 0)
    raw_limit = flags.get("limit")
    if raw_limit is not None:
        try:
            limit = int(raw_limit)
        except ValueError:
            await client.send_message(
                user_id, "❌ Invalid --limit (must be an integer)"
            )
            return
        if limit < 0:
            await client.send_message(user_id, "❌ Invalid --limit (must be >= 0)")
            return
    else:
        limit = 0
    tz_name = flags.get("tz") or "UTC"
    hashtags = normalize_hashtags(flags.get("tag"))
    tag_mode = "all" if (flags.get("mode") or "any").lower() == "all" else "any"

    spec = sync_engine.SyncSpec(
        job_type="history_pull",
        chat_id=resolved_chat_id,
        chat_title=title,
        source_topic_id=src_topic,
        kind="download",
        start_date=flags.get("from"),
        end_date=flags.get("to"),
        timezone=tz_name,
        hashtags=hashtags,
        tag_mode=tag_mode,
        media_filter={"presets": presets} if presets else {},
        ad_policy={"mode": ad_mode, "action": "skip"},
        limit=limit,
        dedup_enabled=True,
    )
    if (
        flags.get("from")
        and parse_date_to_epoch(flags["from"], tz_name=tz_name) is None
    ):
        await client.send_message(user_id, "❌ Invalid --from date (use YYYY-MM-DD)")
        return
    if flags.get("to") and parse_date_to_epoch(flags["to"], tz_name=tz_name) is None:
        await client.send_message(user_id, "❌ Invalid --to date (use YYYY-MM-DD)")
        return

    job = sync_engine.create_job(spec)
    tags_label = html.escape(", ".join("#" + t for t in hashtags) or "-")
    status_msg = await client.send_message(
        user_id,
        f"📦 <b>{_t('Batch Pull Started')}</b>\n"
        f"• Job: <code>{job['id']}</code>\n"
        f"• Chat: {html.escape(title)}\n"
        f"• Tags: <code>{tags_label}</code>\n"
        f"• Type: <code>{html.escape(', '.join(presets) or 'all')}</code> · "
        f"Ad: <code>{ad_mode}</code>",
        parse_mode=pyrogram.enums.ParseMode.HTML,
        reply_markup=InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton(
                        f"⏹ {_t('Cancel')}", callback_data=f"pull:cancel:{job['id']}"
                    )
                ]
            ]
        ),
    )

    status_msg_id = status_msg.id
    job_id = job["id"]

    async def _run() -> None:
        try:
            await sync_engine.execute_sync_job(
                bot_inst.client,
                bot_inst.app,
                job_id,
                spec,
                add_download_fn=bot_inst.add_download_task,
                wait_for_downloads=True,
            )
            done_job = sync_engine.get_job(job_id) or {}
            job_status = str(done_job.get("status", "done"))
            status_icon = (
                "✅"
                if job_status == "completed"
                else (
                    "⏹"
                    if job_status == "cancelled"
                    else ("⚠️" if job_status == "partial" else "❌")
                )
            )
            await client.edit_message_text(
                user_id,
                status_msg_id,
                f"{status_icon} <b>{html.escape(title)}</b> · <code>{job_status}</code>\n"
                f"• Scanned: {done_job.get('scanned_count', 0)} · "
                f"Downloaded: {done_job.get('downloaded_count', 0)} "
                f"({format_byte(done_job.get('total_bytes', 0))})\n"
                f"• Skipped type: {done_job.get('skipped_type_count', 0)} · "
                f"ad: {done_job.get('skipped_ad_count', 0)} · "
                f"dup: {done_job.get('skipped_dup_count', 0)} · "
                f"failed: {done_job.get('failed_count', 0)}",
                parse_mode=pyrogram.enums.ParseMode.HTML,
            )
        except Exception as exc:
            logger.warning(f"Bot /pull job {job_id} failed: {exc}")

    spawn_fn = getattr(bot_inst, "spawn_background_task", None)
    if callable(spawn_fn):
        spawn_fn(_run())
    else:
        bot_inst.app.loop.create_task(_run())


async def handle_sub_command(  # pylint: disable=too-many-locals,too-many-statements,too-many-return-statements
    bot_inst: Any,
    client: pyrogram.Client,
    message: pyrogram.types.Message,
    user_id: Any,
) -> None:
    """Handle /sub list|add|run|pause|resume|del commands."""
    import shlex  # pylint: disable=import-outside-toplevel

    text = (message.text or "").strip()
    try:
        tokens = shlex.split(text)[1:]
    except ValueError:
        await client.send_message(
            user_id, _SUB_USAGE, parse_mode=pyrogram.enums.ParseMode.HTML
        )
        return

    if not tokens or tokens[0].lower() == "list":
        card, markup = build_subscriptions_card()
        await client.send_message(
            user_id,
            card,
            parse_mode=pyrogram.enums.ParseMode.HTML,
            reply_markup=markup,
        )
        return

    action = tokens[0].lower()
    scheduler = getattr(bot_inst.app, "scheduler", None)
    if action in ("pause", "resume", "del", "run") and len(tokens) >= 2:
        sub_id = tokens[1]
        if action == "pause":
            subscriptions.update_subscription(sub_id, {"enabled": False})
        elif action == "resume":
            subscriptions.update_subscription(sub_id, {"enabled": True})
        elif action == "del":
            subscriptions.delete_subscription(sub_id)
            if scheduler is not None:
                discard_fn = getattr(scheduler, "discard_subscription", None)
                if callable(discard_fn):
                    discard_fn(sub_id)
        elif action == "run" and scheduler is not None:
            spawn_sub = getattr(scheduler, "spawn_subscription", None)
            if callable(spawn_sub):
                spawn_sub(sub_id, loop=getattr(bot_inst.app, "loop", None))
            else:
                bot_inst.app.loop.create_task(scheduler.run_subscription(sub_id))
        if scheduler is not None:
            scheduler.wake()
        card, markup = build_subscriptions_card()
        await client.send_message(
            user_id,
            card,
            parse_mode=pyrogram.enums.ParseMode.HTML,
            reply_markup=markup,
        )
        return

    if action == "add" and len(tokens) >= 3:
        link = tokens[1]
        cron_or_interval = tokens[2].strip()
        _, flags = _split_flags(tokens[3:])
        try:
            chat_id, _, topic_id = await parse_link(bot_inst.client, link)
        except Exception as exc:
            await client.send_message(user_id, f"❌ {html.escape(str(exc))}")
            return
        if not chat_id:
            await client.send_message(user_id, _t("Invalid chat link"))
            return
        src_entity = None
        try:
            src_entity = await resolve_chat(bot_inst.client, chat_id)
            chat_id = src_entity.id
        except Exception:
            pass
        schedule: dict[str, Any]
        if cron_or_interval.endswith("m") and cron_or_interval[:-1].isdigit():
            schedule = {
                "type": "interval",
                "interval_minutes": int(cron_or_interval[:-1]),
                "timezone": flags.get("tz", "UTC"),
            }
        else:
            schedule = {
                "type": "cron",
                "expr": cron_or_interval,
                "timezone": flags.get("tz", "UTC"),
            }
        dst_link = flags.get("to")
        dst_id = None
        dst_topic = 0
        if dst_link:
            try:
                dst_id, _, dst_topic = await parse_link(bot_inst.client, dst_link)
            except Exception as exc:
                await client.send_message(user_id, f"❌ {html.escape(str(exc))}")
                return
            if not dst_id:
                await client.send_message(user_id, _t("Invalid chat link"))
                return
            try:
                dst_entity = await resolve_chat(bot_inst.client, dst_id)
                dst_id = dst_entity.id
            except Exception:
                pass
        presets, bad_presets = _parse_type_presets(flags.get("type"))
        if bad_presets:
            await client.send_message(
                user_id,
                f"❌ Unknown --type preset(s): {html.escape(', '.join(bad_presets))}",
                parse_mode=pyrogram.enums.ParseMode.HTML,
            )
            return
        raw_topic = flags.get("topic")
        if raw_topic is not None:
            try:
                source_topic_id = max(int(raw_topic), 0)
            except ValueError:
                await client.send_message(
                    user_id, "❌ Invalid --topic (must be an integer)"
                )
                return
        else:
            source_topic_id = int(topic_id or 0)
        payload = {
            "chat_id": str(chat_id),
            "name": flags.get("name") or str(chat_id),
            "kind": (
                "both"
                if (dst_id and flags.get("keep"))
                else ("forward" if dst_id else "download")
            ),
            "upload_telegram_chat_id": str(dst_id) if dst_id else None,
            "source_topic_id": source_topic_id,
            "target_topic_id": int(dst_topic or 0),
            "has_protected_content": bool(
                getattr(src_entity, "has_protected_content", False)
            ),
            "hashtags": normalize_hashtags(flags.get("tag")),
            "schedule": schedule,
            "filters": {
                "media_filter": {"presets": presets} if presets else {},
                "dedup_enabled": True,
            },
            "ad_policy": {"mode": flags.get("ad", "balanced"), "action": "skip"},
        }
        norm, errs = subscriptions.validate_subscription_payload(payload, creating=True)
        if errs:
            await client.send_message(
                user_id,
                "❌ " + html.escape("; ".join(f"{k}: {v}" for k, v in errs.items())),
            )
            return
        created = subscriptions.create_subscription(norm)
        if scheduler is not None:
            scheduler.wake()
        await client.send_message(
            user_id,
            f"✅ <b>{_t('Subscription created')}</b>: <code>{created['id']}</code>",
            parse_mode=pyrogram.enums.ParseMode.HTML,
        )
        return

    await client.send_message(
        user_id, _SUB_USAGE, parse_mode=pyrogram.enums.ParseMode.HTML
    )


async def handle_sync_callback(
    bot_inst: Any,
    client: pyrogram.Client,
    query: pyrogram.types.CallbackQuery,
    data: str,
    target_id: Any,
    edit_or_send: Callable[..., Any],
) -> bool:
    """Handle ``sub:*`` and ``pull:*`` inline keyboard callbacks."""
    scheduler = getattr(bot_inst.app, "scheduler", None)
    if data.startswith("pull:cancel:"):
        job_id = data.split(":", 2)[2]
        cancelled = sync_engine.cancel_job(job_id)
        msg_text = (
            f"⏹ Cancelled <code>{html.escape(job_id)}</code>"
            if cancelled
            else f"⚠️ Job not found: <code>{html.escape(job_id)}</code>"
        )
        await edit_or_send(client, target_id, msg_text, query=query)
        return True

    if not data.startswith("sub:"):
        return False

    if data == "sub:refresh":
        pass
    elif data.startswith("sub:toggle:"):
        sub_id = data.split(":", 2)[2]
        existing = subscriptions.get_subscription(sub_id)
        if existing is not None:
            subscriptions.update_subscription(
                sub_id, {"enabled": not existing["enabled"]}
            )
    elif data.startswith("sub:del:"):
        del_id = data.split(":", 2)[2]
        subscriptions.delete_subscription(del_id)
        if scheduler is not None:
            discard_fn = getattr(scheduler, "discard_subscription", None)
            if callable(discard_fn):
                discard_fn(del_id)
    elif data.startswith("sub:run:"):
        sub_id = data.split(":", 2)[2]
        if scheduler is not None:
            spawn_sub = getattr(scheduler, "spawn_subscription", None)
            if callable(spawn_sub):
                spawn_sub(sub_id, loop=asyncio.get_running_loop())
            else:
                asyncio.get_running_loop().create_task(
                    scheduler.run_subscription(sub_id)
                )

    if scheduler is not None:
        scheduler.wake()
    text, markup = build_subscriptions_card()
    await edit_or_send(client, target_id, text, reply_markup=markup, query=query)
    return True


def build_listen_rules_snapshot(bot_inst: Any) -> list[dict[str, Any]]:
    """Return active forward rules backed by SQLite subscriptions + runtime nodes."""
    items: list[dict[str, Any]] = []
    seen_chats: set[str] = set()
    try:
        for sub in subscriptions.find_listen_subscriptions():
            seen_chats.add(str(sub["chat_id"]))
            items.append(
                {
                    "sub_id": str(sub["id"]),
                    "persisted": True,
                    "kind": str(sub["kind"]),
                    "chat_id": str(sub["chat_id"]),
                    "chat_title": str(sub.get("chat_title") or sub["chat_id"]),
                    "upload_telegram_chat_id": str(
                        sub.get("upload_telegram_chat_id") or ""
                    ),
                    "download_filter": str(
                        (sub.get("filters") or {}).get("custom_filter") or ""
                    ),
                    "schedule": sub.get("schedule") or {},
                    "task_id": 0,
                    "forwarded_count": int(sub.get("total_forwarded") or 0),
                    "total_forward_task": int(sub.get("total_forwarded") or 0),
                }
            )
    except Exception as exc:
        logger.debug(f"Could not read persisted listen subscriptions: {exc}")
    with bot_inst._get_state_lock():  # pylint: disable=protected-access
        entries = list(bot_inst.listen_forward_chat.items())
    for chat_id, node in entries:
        if str(chat_id) in seen_chats or getattr(node, "is_stop_transmission", False):
            continue
        items.append(
            {
                "sub_id": "",
                "persisted": False,
                "kind": "forward",
                "chat_id": str(chat_id),
                "chat_title": str(getattr(node, "chat_title", "") or chat_id),
                "upload_telegram_chat_id": str(
                    getattr(node, "upload_telegram_chat_id", "") or ""
                ),
                "download_filter": str(getattr(node, "download_filter", "") or ""),
                "task_id": int(getattr(node, "task_id", 0) or 0),
                "forwarded_count": int(getattr(node, "success_forward_task", 0) or 0),
                "total_forward_task": int(getattr(node, "total_forward_task", 0) or 0),
            }
        )
    return items


def stop_listen_rule(bot_inst: Any, chat_id_str: str) -> bool:
    """Disable matching persisted listen subscription and stop any runtime node."""
    stopped = False
    target_chat_ids: set[str] = {str(chat_id_str)}
    try:
        sub = subscriptions.get_subscription(str(chat_id_str))
        if sub is not None:
            subscriptions.update_subscription(sub["id"], {"enabled": False})
            target_chat_ids.add(str(sub["chat_id"]))
            stopped = True
        else:
            for row in subscriptions.find_listen_subscriptions():
                if str(row["chat_id"]) == str(chat_id_str):
                    subscriptions.update_subscription(row["id"], {"enabled": False})
                    target_chat_ids.add(str(row["chat_id"]))
                    stopped = True
    except Exception as exc:
        logger.debug(f"Failed disabling persisted listen subscription: {exc}")
    scheduler = getattr(bot_inst.app, "scheduler", None)
    if scheduler is not None and stopped:
        scheduler.wake()
    with bot_inst._get_state_lock():  # pylint: disable=protected-access
        for key, node in list(bot_inst.listen_forward_chat.items()):
            if str(key) in target_chat_ids:
                node.stop_transmission()
                bot_inst.listen_forward_chat.pop(key, None)
                bot_inst.task_node.pop(node.task_id, None)
                stopped = True
    return stopped


def _safe_cb(prefix: str, key: str) -> Optional[str]:
    """Return callback_data only when it fits Telegram's 64-byte limit."""
    cb = f"{prefix}:{key}"
    return cb if len(cb.encode("utf-8")) <= 64 else None


def build_unified_status_card(  # pylint: disable=too-many-locals
    bot_inst: Any,
) -> Tuple[str, InlineKeyboardMarkup]:
    """Render unified live progress, speed, paused, and failed tasks card."""
    state, total_speed = get_live_state_and_speed()
    is_paused = state is DownloadState.StopDownload
    hide_name = bool(getattr(getattr(bot_inst, "app", None), "hide_file_name", False))
    unified = task_hub.build_unified_tasks(
        hide_file_name=hide_name,
        statuses=("downloading", "paused", "failed"),
        live_only=True,
    )
    active = [t for t in unified if t["status"] == "downloading"]
    paused = [t for t in unified if t["status"] == "paused"]
    failed = [t for t in unified if t["status"] == "failed"]

    state_label = f"⏸ {_t('Paused')}" if is_paused else f"🟢 {_t('Running')}"
    speed_text = "0 B/s" if is_paused else f"{format_byte(max(total_speed, 0))}/s"
    lines = [
        f"📊 <b>{_t('Active Tasks')}</b> · {state_label}",
        f"{_t('Speed')}: <code>{speed_text}</code> · "
        f"🔄 <b>{len(active)}</b> · ⏸ <b>{len(paused)}</b> · ❌ <b>{len(failed)}</b>",
        "",
    ]
    buttons: list[list[InlineKeyboardButton]] = []

    shown_active = (active + paused)[:5]
    if not shown_active and not failed:
        lines.append(f"<i>{_t('No Active Tasks')}</i>")
    for item in shown_active:
        icon = "⏸" if item["status"] == "paused" else "🔄"
        name = html.escape(bot_ui.clip_label(item.get("file_name") or item["id"], 26))
        pct = item.get("progress", 0)
        spd = format_byte(int(item.get("speed_bps") or 0))
        ad_tag = " ⚠️" if item.get("ad_notice") else ""
        lines.append(
            f"{icon} {name}{ad_tag}\n"
            f"   <code>{pct}%</code> · <code>{spd}/s</code> · "
            f"<code>{html.escape(item.get('source', 'config'))}</code>"
        )
        cb_action = (
            _safe_cb("hub:resume", item["id"])
            if item["status"] == "paused"
            else _safe_cb("hub:pause", item["id"])
        )
        if cb_action:
            lbl = (
                f"▶️ #{item['message_id']}"
                if item["status"] == "paused"
                else f"⏸ #{item['message_id']}"
            )
            buttons.append([InlineKeyboardButton(lbl, callback_data=cb_action)])

    if failed:
        lines.append("")
        lines.append(f"<b>❌ {_t('Failed')} ({len(failed)})</b>")
        for item in failed[:5]:
            name = html.escape(
                bot_ui.clip_label(item.get("file_name") or item["id"], 22)
            )
            err = html.escape(bot_ui.clip_label(item.get("error") or "-", 36))
            lines.append(f"• {name}: <code>{err}</code>")
            cb_retry = _safe_cb("hub:retry", item["id"])
            if cb_retry:
                buttons.append(
                    [
                        InlineKeyboardButton(
                            f"🔁 {_t('Retry')} #{item['message_id']}",
                            callback_data=cb_retry,
                        )
                    ]
                )

    ctrl_row = [
        (
            InlineKeyboardButton(
                f"▶️ {_t('Global Resume')}", callback_data="ctrl:resume"
            )
            if is_paused
            else InlineKeyboardButton(
                f"⏸ {_t('Global Pause')}", callback_data="ctrl:pause"
            )
        )
    ]
    if failed:
        ctrl_row.append(
            InlineKeyboardButton(
                f"🔁 {_t('Retry Failed')}", callback_data="hub:retry_all"
            )
        )
    buttons.append(ctrl_row)
    buttons.append(
        [
            InlineKeyboardButton(f"🔄 {_t('Refresh')}", callback_data="menu:status"),
            InlineKeyboardButton(f"🏠 {_t('Main Menu')}", callback_data="menu:home"),
        ]
    )
    return "\n".join(lines), InlineKeyboardMarkup(buttons)


async def handle_hub_callback(
    bot_inst: Any,
    client: pyrogram.Client,
    query: pyrogram.types.CallbackQuery,
    data: str,
    target_id: Any,
    edit_or_send: Callable[..., Any],
) -> bool:
    """Handle ``hub:*`` unified pause, resume, retry, and retry-all callbacks."""
    if not data.startswith("hub:"):
        return False
    if data == "hub:retry_all":
        await task_hub.retry_all_failed(bot_inst.app)
    elif data.startswith("hub:pause:"):
        task_hub.pause_task(data.split(":", 2)[2], paused_by="task")
    elif data.startswith("hub:resume:"):
        await task_hub.resume_task(data.split(":", 2)[2], bot_inst.app)
    elif data.startswith("hub:retry:"):
        await task_hub.retry_task(data.split(":", 2)[2], bot_inst.app)
    else:
        return False
    download_stat.record_speed_sample()
    text, markup = build_unified_status_card(bot_inst)
    await edit_or_send(client, target_id, text, reply_markup=markup, query=query)
    return True
