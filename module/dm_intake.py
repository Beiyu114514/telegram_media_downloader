"""Private-DM media intake with album debounce aggregation and single status cards.

Implements the confirmed UX rules:
- ``private_only`` scope (checked by handler filter in module/bot.py)
- ``album_single_card``: debounces (chat_id, media_group_id) for 0.8s quiet
  (2.5s max cap), inherits shared caption, and emits ONE status card
- ``allow_with_notice``: never silently drops user-forwarded ads; attaches
  advisory ad risk score & rule list
- ``skip_with_force_btn``: skips ``file_unique_id`` duplicates with a compact
  notice and inline "Force re-download" button
"""

from __future__ import annotations

import asyncio
import html
import secrets
import threading
import time
import weakref
from collections import OrderedDict
from typing import Any, Optional, cast

import pyrogram
from loguru import logger
from pyrogram.types import InlineKeyboardButton, InlineKeyboardMarkup

from module import account_pool, dedup, download_stat, task_hub, task_store
from module.app import DownloadStatus, TaskNode
from module.download_stat import (
    DownloadState,
    get_chat_download_stats,
    get_download_result,
)

_STOCK_GET_DOWNLOAD_RESULT = get_download_result
from module.language import _t
from module.media_filter import resolve_media_info
from utils.format import create_progress_bar, format_byte

ALBUM_QUIET_SECONDS = 0.8
ALBUM_MAX_WAIT_SECONDS = 2.5
FORCE_CACHE_TTL_SECONDS = 3600.0
MAX_FORCE_CACHE = 256
GROUP_FINISHED_TTL_SECONDS = 3600.0
_FLOOD_ERRORS = (
    pyrogram.errors.FloodWait,
    pyrogram.errors.FloodPremiumWait,
)
_PERMANENT_ORIGIN_ERRORS = (
    pyrogram.errors.ChannelPrivate,
    pyrogram.errors.ChatForbidden,
    pyrogram.errors.PeerIdInvalid,
    pyrogram.errors.ChatAdminRequired,
    pyrogram.errors.UserNotParticipant,
    pyrogram.errors.UsernameNotOccupied,
)
MAX_GROUPS = 256


def _extract_ad_notice(
    app: Any, message: Any, caption: str
) -> Optional[dict[str, Any]]:
    """Run ad evaluation in advisory mode (never blocks private DM forwards)."""
    if app is None or not hasattr(app, "evaluate_ad_message"):
        return None
    try:
        dec = app.evaluate_ad_message(message, caption_override=caption)
    except Exception:
        return None
    if not dec.matched:
        return None
    return {
        "score": int(dec.score),
        "rules": [r.to_dict() for r in dec.reasons],
    }


def _origin_meta(message: Any) -> tuple[Any, Optional[int], str]:
    """Extract origin chat id, message id, and display title for a DM forward."""
    fwd_chat = getattr(message, "forward_from_chat", None)
    origin_chat_id = getattr(fwd_chat, "id", None)
    origin_msg_id = getattr(message, "forward_from_message_id", None)
    title = (
        getattr(fwd_chat, "title", None)
        or getattr(getattr(message, "chat", None), "first_name", None)
        or str(getattr(getattr(message, "chat", None), "id", ""))
    )
    return origin_chat_id, origin_msg_id, str(title or "")


async def _resolve_user_origin_sources(  # pylint: disable=too-many-locals
    bot_inst: Any,
    bot_client: Any,
    messages: list[pyrogram.types.Message],
) -> dict[int, tuple[Any, Any]]:
    """Resolve forwarded DM media on the faster User client when origin is accessible.

    Bots are non-Premium, hit strict Telegram rate limits, and are capped at
    2 GiB.  When a DM forward carries ``forward_from_chat`` +
    ``forward_from_message_id`` and the logged-in User client can read that
    origin message with a matching ``file_unique_id``, we attach it so
    ``download_media`` pulls bytes via the User client while preserving DM
    status cards and task keys.
    """
    user_client = getattr(bot_inst, "client", None)
    if (
        user_client is None
        or user_client is bot_client
        or not callable(getattr(user_client, "get_messages", None))
    ):
        return {}

    grouped: dict[Any, list[tuple[int, int, str]]] = {}
    for msg in messages:
        fwd_chat = getattr(msg, "forward_from_chat", None)
        origin_chat_id = getattr(fwd_chat, "id", None)
        origin_msg_id = getattr(msg, "forward_from_message_id", None)
        if origin_chat_id is None or not isinstance(origin_msg_id, int):
            continue
        uid = dedup.extract_file_unique_id(msg)
        if not uid:
            continue
        grouped.setdefault(origin_chat_id, []).append((int(msg.id), origin_msg_id, uid))

    if not grouped:
        return {}

    sources: dict[int, tuple[Any, Any]] = {}
    acc_id = account_pool.global_account_pool.account_id_for_client(user_client)
    for origin_chat_id, entries in grouped.items():
        ids_to_fetch = [origin_mid for _, origin_mid, _ in entries]
        fetch_arg: Any = ids_to_fetch[0] if len(ids_to_fetch) == 1 else ids_to_fetch
        try:
            fetched = await user_client.get_messages(origin_chat_id, fetch_arg)
        except _FLOOD_ERRORS as exc:
            wait_val = max(int(getattr(exc, "value", 60) or 60), 1)
            if acc_id:
                account_pool.global_account_pool.mark_flood_wait(acc_id, wait_val)
            logger.warning(
                f"DM origin route FloodWait {wait_val}s for chat {origin_chat_id}; "
                "falling back to bot for this batch"
            )
            continue
        except Exception as exc:
            logger.debug(
                f"DM origin route fallback to bot for chat {origin_chat_id}: {exc}"
            )
            # Only permanent permission/peer failures should poison the account
            # route; timeouts and transient network errors must not.
            if acc_id and isinstance(exc, _PERMANENT_ORIGIN_ERRORS):
                account_pool.global_account_pool.record_source_access(
                    acc_id, origin_chat_id, account_pool.ACCESS_DENIED
                )
            continue
        fetched_list = (
            list(fetched)
            if isinstance(fetched, (list, tuple))
            else ([fetched] if fetched is not None else [])
        )
        by_origin_id = {
            int(getattr(item, "id", 0)): item
            for item in fetched_list
            if item is not None and not getattr(item, "empty", False)
        }
        matched_any = False
        for dm_mid, origin_mid, expected_uid in entries:
            origin_msg = by_origin_id.get(origin_mid)
            if origin_msg is None:
                continue
            origin_uid = dedup.extract_file_unique_id(origin_msg)
            if origin_uid and origin_uid == expected_uid:
                sources[dm_mid] = (user_client, origin_msg)
                matched_any = True
        if matched_any and acc_id:
            account_pool.global_account_pool.record_source_access(
                acc_id, origin_chat_id, account_pool.ACCESS_ALLOWED
            )
    return sources


def _status_icon(status_str: str) -> str:
    """Map a normalized task status string to a compact status emoji."""
    if status_str == "completed":
        return "✅"
    if status_str == "failed":
        return "❌"
    if status_str == "skipped":
        return "⏩"
    if status_str == "paused":
        return "⏸"
    return "🔄"


def _effective_item_status(
    node: TaskNode,
    msg_id: int,
    stat: dict[str, Any],
    *,
    group_paused: bool,
) -> str:
    """Resolve one album item's display status from live stats and pause flags."""
    raw = str(stat.get("status") or "")
    if raw in ("completed", "failed", "skipped", "paused"):
        return raw
    if (
        group_paused
        or download_stat.is_task_paused(node.chat_id, msg_id)
        or download_stat.get_download_state() is DownloadState.StopDownload
    ):
        return "paused"
    node_st = node.download_status.get(msg_id, DownloadStatus.Downloading)
    if node_st is DownloadStatus.SuccessDownload:
        return "completed"
    if node_st is DownloadStatus.FailedDownload:
        return "failed"
    if node_st is DownloadStatus.SkipDownload:
        return "skipped"
    if node_st is DownloadStatus.Paused:
        return "paused"
    return "downloading"


def _render_album_card(  # pylint: disable=too-many-locals
    title: str,
    node: TaskNode,
    msg_ids: list[int],
    *,
    skipped_dups: int = 0,
    ad_notice: Optional[dict[str, Any]] = None,
    paused: bool = False,
    group_token: Optional[str] = None,
) -> tuple[str, InlineKeyboardMarkup]:
    """Render one consolidated status card for a single DM file or album."""
    dl_map = (
        get_chat_download_stats(node.chat_id)
        if get_download_result is _STOCK_GET_DOWNLOAD_RESULT
        else get_download_result().get(node.chat_id, {})
    )
    done_ok = 0
    failed = 0
    skipped = skipped_dups
    paused_items = 0
    downloading_items = 0
    speed_bps = 0
    total_down_bytes = 0
    item_lines: list[str] = []

    for msg_id in msg_ids:
        stat = dl_map.get(msg_id, {})
        item_status = _effective_item_status(node, msg_id, stat, group_paused=paused)
        total_down_bytes += max(int(stat.get("down_byte") or 0), 0)
        if item_status == "completed":
            done_ok += 1
        elif item_status == "failed":
            failed += 1
        elif item_status == "skipped":
            skipped += 1
        elif item_status == "paused":
            paused_items += 1
        else:
            downloading_items += 1
            speed_bps += max(int(stat.get("download_speed") or 0), 0)
        icon = _status_icon(item_status)
        if len(item_lines) < 10:
            name = html.escape(str(stat.get("file_name") or f"#{msg_id}")[:32])
            item_lines.append(f"{icon} <code>#{msg_id}</code> {name}")

    total = len(msg_ids) + skipped_dups
    finished = done_ok + failed + skipped
    all_paused = finished < total and downloading_items == 0 and paused_items > 0
    pct = int(finished / total * 100) if total > 0 else 0
    state_txt = (
        f"⏸ {_t('Paused')}"
        if all_paused
        else (f"✅ {_t('Finished')}" if finished >= total else f"🔄 {_t('Running')}")
    )
    shown_bytes = max(total_down_bytes, int(node.total_download_byte or 0))
    lines = [
        f"📥 <b>{html.escape(title)}</b> · {state_txt}",
        f"<code>{create_progress_bar(pct)}</code> {finished}/{total} · "
        f"<code>{format_byte(shown_bytes)}</code>"
        + (
            f" · <code>{format_byte(speed_bps)}/s</code>"
            if speed_bps > 0 and not all_paused
            else ""
        ),
        f"✅ {done_ok} · ❌ {failed} · ⏩ {skipped}",
    ]
    if ad_notice:
        lines.append(
            f"⚠️ {_t('Ad notice')}: score=<code>{ad_notice.get('score', 0)}</code>"
        )
    if item_lines:
        lines.append("")
        lines.extend(item_lines)

    resolved_token = group_token or (
        f"{node.media_group_id}:{msg_ids[0]}"[:48]
        if node.media_group_id
        else f"{node.chat_id}:{msg_ids[0]}"
    )
    buttons: list[list[InlineKeyboardButton]] = []
    if finished < total:
        toggle_btn = (
            InlineKeyboardButton(
                f"▶️ {_t('Global Resume')}",
                callback_data=f"dm:resume:{resolved_token}"[:64],
            )
            if all_paused
            else InlineKeyboardButton(
                f"⏸ {_t('Pause')}", callback_data=f"dm:pause:{resolved_token}"[:64]
            )
        )
        buttons.append(
            [
                toggle_btn,
                InlineKeyboardButton(
                    f"✖️ {_t('Cancel')}",
                    callback_data=f"dm:cancel:{resolved_token}"[:64],
                ),
            ]
        )
    elif failed > 0:
        buttons.append(
            [
                InlineKeyboardButton(
                    f"🔁 {_t('Retry Failed')}",
                    callback_data=f"dm:retry:{resolved_token}"[:64],
                )
            ]
        )
    buttons.append(
        [
            InlineKeyboardButton(
                f"📊 {_t('Active Tasks')}", callback_data="menu:status"
            ),
        ]
    )
    return "\n".join(lines), InlineKeyboardMarkup(buttons)


_LIVE_MANAGERS: "weakref.WeakSet[DMIntakeManager]" = weakref.WeakSet()
_MANAGERS_LOCK = threading.Lock()


async def resolve_origin_source_for_node(
    application: Any,
    bot_client: Any,
    message: Any,
    node: TaskNode,
) -> dict[int, tuple[Any, Any]]:
    """Resolve the User-client origin message for a resumed/retried DM task."""
    user_client = getattr(application, "telegram_client", None)
    if (
        user_client is None
        or user_client is bot_client
        or not callable(getattr(user_client, "get_messages", None))
    ):
        return {}
    origin_chat_id = getattr(node, "origin_chat_id", None)
    origin_msg_id = getattr(node, "origin_message_id", None)
    if origin_chat_id is None:
        origin_chat_id = getattr(
            getattr(message, "forward_from_chat", None), "id", None
        )
    if origin_msg_id is None:
        origin_msg_id = getattr(message, "forward_from_message_id", None)
    if origin_chat_id is None or not isinstance(origin_msg_id, int):
        return {}
    expected_uid = dedup.extract_file_unique_id(message)
    if not expected_uid:
        return {}
    try:
        origin_msg = await user_client.get_messages(origin_chat_id, origin_msg_id)
    except Exception as exc:
        logger.debug(
            f"DM resume origin route fallback to bot for chat {origin_chat_id}: {exc}"
        )
        return {}
    if origin_msg is None or getattr(origin_msg, "empty", False):
        return {}
    origin_uid = dedup.extract_file_unique_id(origin_msg)
    if origin_uid and origin_uid == expected_uid:
        return {int(getattr(message, "id", 0) or 0): (user_client, origin_msg)}
    return {}


def attach_resumed_card_callback(
    new_node: TaskNode, chat_id: Any, message_id: int
) -> bool:
    """Attach the active DM status-card refresher to a resumed/retried TaskNode."""
    with _MANAGERS_LOCK:
        managers = list(_LIVE_MANAGERS)
    for mgr in managers:
        if mgr.bind_resumed_node(new_node, chat_id, message_id):
            return True
    return False


class DMIntakeManager:
    """Aggregates private DM forwarded media/albums and dispatches unified tasks."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._pending: dict[tuple[Any, str], dict[str, Any]] = {}
        self._flush_tasks: set[asyncio.Task[Any]] = set()
        self._force_cache: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._groups: OrderedDict[str, dict[str, Any]] = OrderedDict()
        with _MANAGERS_LOCK:
            _LIVE_MANAGERS.add(self)

    def cancel_pending(self) -> None:
        """Cancel pending album debounce timers and active flush tasks on shutdown."""
        with self._lock:
            buckets = list(self._pending.values())
            self._pending.clear()
            tasks = list(self._flush_tasks)
        for bucket in buckets:
            handle = bucket.get("handle")
            if handle is not None:
                try:
                    handle.cancel()
                except Exception:
                    pass
        for task in tasks:
            if not task.done():
                task.cancel()

    def bind_resumed_node(
        self, new_node: TaskNode, chat_id: Any, message_id: int
    ) -> bool:
        """Mirror resumed/retried task progress back onto the active DM status card."""
        mid = int(message_id)
        mgid = str(getattr(new_node, "media_group_id", "") or "")
        single_token = f"{chat_id}:{mid}"
        with self._lock:
            group = (self._groups.get(mgid) if mgid else None) or self._groups.get(
                single_token
            )
            if group is None:
                for candidate in self._groups.values():
                    cand_node = candidate.get("node")
                    if (
                        cand_node is not None
                        and str(getattr(cand_node, "chat_id", "")) == str(chat_id)
                        and mid in (candidate.get("msg_ids") or ())
                    ):
                        group = candidate
                        break
        if group is None:
            return False

        group_node: TaskNode = group["node"]
        group["paused"] = False
        group["finished_at"] = None
        group_node.download_status[mid] = DownloadStatus.Downloading
        base_cb = getattr(group_node, "album_card_callback", None)
        if not callable(base_cb):
            return False

        new_node_ref = weakref.ref(new_node)
        group_node_ref = weakref.ref(group_node)

        async def _mirrored_refresh(force: bool = False) -> None:
            cur_new = new_node_ref()
            cur_group = group_node_ref()
            if cur_new is not None and cur_group is not None:
                if mid in cur_new.download_status:
                    cur_group.download_status[mid] = cur_new.download_status[mid]
            await base_cb(force=force)

        new_node.reply_message_id = group_node.reply_message_id
        new_node.album_card_callback = _mirrored_refresh
        return True

    def _is_group_finished(self, group: dict[str, Any]) -> bool:
        """Return True when every message in a tracked group reached a terminal state."""
        node = group.get("node")
        msg_ids = group.get("msg_ids") or []
        if node is None:
            return True
        if getattr(node, "is_stop_transmission", False):
            return True
        if not msg_ids:
            return True
        chat_id = getattr(node, "chat_id", None)
        dl_map = (
            get_chat_download_stats(chat_id)
            if get_download_result is _STOCK_GET_DOWNLOAD_RESULT
            else get_download_result().get(chat_id, {})
        )
        for mid in msg_ids:
            st = _effective_item_status(
                node,
                int(mid),
                dl_map.get(mid, {}),
                group_paused=bool(group.get("paused")),
            )
            if st not in ("completed", "failed", "skipped"):
                return False
        return True

    @staticmethod
    def _release_group_resources(
        group: Optional[dict[str, Any]], *, clear_callback: bool = False
    ) -> None:
        """Drop retained origin Message graphs and optional callback cycle on a group."""
        if not isinstance(group, dict):
            return
        node = group.get("node")
        if node is None:
            return
        if getattr(node, "_origin_download_sources", None) is not None:
            setattr(node, "_origin_download_sources", None)
        if clear_callback:
            node.album_card_callback = None

    def _prune_groups_locked(self) -> None:
        """Evict expired finished groups and enforce ``MAX_GROUPS`` LRU cap."""
        now = time.monotonic()
        expired: list[str] = []
        for tok, group in self._groups.items():
            finished_at = group.get("finished_at")
            if (
                finished_at is not None
                and now - float(finished_at) > GROUP_FINISHED_TTL_SECONDS
            ):
                expired.append(tok)
        for tok in expired:
            self._release_group_resources(
                self._groups.pop(tok, None), clear_callback=True
            )

        while len(self._groups) > MAX_GROUPS:
            evict_tok: Optional[str] = None
            for tok, group in self._groups.items():
                if group.get("finished_at") is not None:
                    evict_tok = tok
                    break
            if evict_tok is None:
                _, evicted = self._groups.popitem(last=False)
                self._release_group_resources(evicted, clear_callback=True)
            else:
                self._release_group_resources(
                    self._groups.pop(evict_tok, None), clear_callback=True
                )

    def _register_group_card(
        self,
        bot_inst: Any,
        user_id: Any,
        status_msg_id: int,
        node: TaskNode,
        msg_ids: list[int],
        title: str,
        *,
        skipped_dups: int = 0,
        ad_notice: Optional[dict[str, Any]] = None,
    ) -> str:
        """Track a DM group/single-file card and bind its throttled refresher."""
        group_token = (
            f"{node.media_group_id}:{msg_ids[0]}"[:48]
            if node.media_group_id
            else f"{node.chat_id}:{msg_ids[0]}"
        )
        group_state: dict[str, Any] = {
            "node": node,
            "msg_ids": msg_ids,
            "title": title,
            "skipped_dups": skipped_dups,
            "ad_notice": ad_notice,
            "last_edit": 0.0,
            "paused": False,
            "finished_at": None,
        }
        with self._lock:
            self._groups[group_token] = group_state
            self._groups.move_to_end(group_token)
            self._prune_groups_locked()

        node_ref = weakref.ref(node)

        async def _refresh_card(force: bool = False) -> None:
            cur_node = node_ref()
            if cur_node is None:
                return
            now = time.monotonic()
            if not force and now - float(group_state["last_edit"]) < 1.0:
                return
            group_state["last_edit"] = now
            if self._is_group_finished(group_state):
                if group_state["finished_at"] is None:
                    group_state["finished_at"] = now
                self._release_group_resources(group_state, clear_callback=False)
                remove_node_fn = getattr(bot_inst, "remove_task_node", None)
                if callable(remove_node_fn) and getattr(cur_node, "task_id", None):
                    remove_node_fn(cur_node.task_id)
            else:
                group_state["finished_at"] = None
            with self._lock:
                if group_token in self._groups:
                    self._groups.move_to_end(group_token)
                self._prune_groups_locked()
            card_text, card_kb = _render_album_card(
                title,
                cur_node,
                msg_ids,
                skipped_dups=skipped_dups,
                ad_notice=ad_notice,
                paused=bool(group_state["paused"]),
                group_token=group_token,
            )
            try:
                await bot_inst.bot.edit_message_text(
                    user_id,
                    status_msg_id,
                    card_text,
                    parse_mode=pyrogram.enums.ParseMode.HTML,
                    reply_markup=card_kb,
                )
            except Exception as exc:
                if "MESSAGE_NOT_MODIFIED" not in str(exc).upper():
                    logger.debug(f"Album card refresh skipped: {exc}")

        node.reply_message_id = status_msg_id
        node.album_card_callback = _refresh_card
        return group_token

    def _prune_force_cache_locked(self) -> None:
        """Evict expired or overflow entries from the duplicate force cache."""
        now = time.monotonic()
        expired = [
            tok
            for tok, item in self._force_cache.items()
            if now - float(item.get("ts") or now) > FORCE_CACHE_TTL_SECONDS
        ]
        for tok in expired:
            self._force_cache.pop(tok, None)
        while len(self._force_cache) > MAX_FORCE_CACHE:
            self._force_cache.popitem(last=False)

    def _store_force_entry(self, chat_id: Any, message_id: int, title: str) -> str:
        """Record a skipped duplicate message and return a short callback token."""
        token = secrets.token_hex(4)
        with self._lock:
            self._force_cache[token] = {
                "chat_id": chat_id,
                "message_id": int(message_id),
                "title": title,
                "ts": time.monotonic(),
            }
            self._prune_force_cache_locked()
        return token

    def pop_force_entry(self, token: str) -> Optional[dict[str, Any]]:
        """Retrieve and remove a cached duplicate entry for force re-download."""
        with self._lock:
            self._prune_force_cache_locked()
            return self._force_cache.pop(token, None)

    def get_album_callback(
        self, chat_id: Any, media_group_id: str, message_id: int
    ) -> Optional[Any]:
        """Look up the existing consolidated card refresher for a DM item."""
        mid = int(message_id)
        candidates = (
            [f"{media_group_id}:{mid}"[:48], media_group_id] if media_group_id else []
        )
        candidates.append(f"{chat_id}:{mid}")
        with self._lock:
            self._prune_groups_locked()
            group = None
            for tok in candidates:
                if tok in self._groups:
                    group = self._groups[tok]
                    self._groups.move_to_end(tok)
                    break
            if group is None:
                for tok, candidate in self._groups.items():
                    cand_node = candidate.get("node")
                    if (
                        cand_node is not None
                        and str(getattr(cand_node, "chat_id", "")) == str(chat_id)
                        and mid in (candidate.get("msg_ids") or ())
                    ):
                        group = candidate
                        self._groups.move_to_end(tok)
                        break
        if not group:
            return None
        node = group.get("node")
        return getattr(node, "album_card_callback", None)

    def _schedule_flush_task(
        self, loop: asyncio.AbstractEventLoop, key: tuple[Any, str]
    ) -> None:
        """Spawn a strongly-referenced album flush task and log any errors."""
        task = loop.create_task(self._flush_bucket(key))
        with self._lock:
            self._flush_tasks.add(task)

        def _on_done(done_task: asyncio.Task[Any]) -> None:
            with self._lock:
                self._flush_tasks.discard(done_task)
            if done_task.cancelled():
                return
            exc = done_task.exception()
            if exc is not None:
                logger.warning(f"DM album flush failed for {key}: {exc}")

        task.add_done_callback(_on_done)

    async def enqueue(
        self,
        bot_inst: Any,
        client: pyrogram.Client,
        message: pyrogram.types.Message,
    ) -> None:
        """Accept one private DM media message; debounce albums before queueing."""
        group_id = str(getattr(message, "media_group_id", None) or "")
        if not group_id:
            await self._dispatch_batch(bot_inst, client, [message], "")
            return

        chat_id = getattr(getattr(message, "chat", None), "id", None)
        key = (chat_id, group_id)
        loop = asyncio.get_running_loop()
        with self._lock:
            bucket = self._pending.get(key)
            if bucket is None:
                bucket = {
                    "messages": [],
                    "first_ts": time.monotonic(),
                    "handle": None,
                    "bot_inst": bot_inst,
                    "client": client,
                }
                self._pending[key] = bucket
            bucket["messages"].append(message)
            old_handle = bucket.get("handle")
            if old_handle is not None:
                old_handle.cancel()
            elapsed = time.monotonic() - float(bucket["first_ts"])
            delay = min(
                ALBUM_QUIET_SECONDS, max(0.05, ALBUM_MAX_WAIT_SECONDS - elapsed)
            )
            bucket["handle"] = loop.call_later(
                delay,
                self._schedule_flush_task,
                loop,
                key,
            )

    async def _flush_bucket(self, key: tuple[Any, str]) -> None:
        """Drain one debounced media group bucket and dispatch it as a single card."""
        with self._lock:
            bucket = self._pending.pop(key, None)
        if not bucket:
            return
        messages = sorted(
            bucket["messages"], key=lambda m: int(getattr(m, "id", 0) or 0)
        )
        await self._dispatch_batch(
            bucket["bot_inst"], bucket["client"], messages, key[1]
        )

    async def _dispatch_batch(  # pylint: disable=too-many-locals,too-many-statements
        self,
        bot_inst: Any,
        client: pyrogram.Client,
        messages: list[pyrogram.types.Message],
        group_id: str,
    ) -> None:
        """Create one TaskNode and status card for a private DM file or album."""
        if not messages:
            return
        first = messages[0]
        raw_user_id = getattr(getattr(first, "chat", None), "id", None)
        if raw_user_id is None:
            return
        user_id = raw_user_id
        origin_chat_id, origin_msg_id, title = _origin_meta(first)

        # Share the first non-empty caption across the whole album.
        shared_caption = ""
        for msg in messages:
            cap = getattr(msg, "caption", None) or ""
            if cap:
                shared_caption = cap
                break

        ad_notice = _extract_ad_notice(bot_inst.app, first, shared_caption)
        queued_msgs: list[pyrogram.types.Message] = []
        dup_msgs: list[tuple[pyrogram.types.Message, str]] = []

        for msg in messages:
            uid = dedup.extract_file_unique_id(msg)
            if bool(getattr(bot_inst.app, "dedup_enabled", True)) and uid:
                dup = dedup.check_duplicate(dedup.LOCAL_SCOPE, uid, record_hit=True)
                if dup is not None:
                    dup_msgs.append((msg, uid))
                    continue
            queued_msgs.append(msg)

        for dup_msg, _ in dup_msgs:
            token = self._store_force_entry(user_id, int(dup_msg.id), title)
            await client.send_message(
                user_id,
                f"⏩ {_t('Duplicate file skipped')}: <code>#{dup_msg.id}</code>",
                parse_mode=pyrogram.enums.ParseMode.HTML,
                reply_to_message_id=int(dup_msg.id),
                reply_markup=InlineKeyboardMarkup(
                    [
                        [
                            InlineKeyboardButton(
                                f"⬇️ {_t('Force Re-download')}",
                                callback_data=f"dm:force:{token}",
                            )
                        ]
                    ]
                ),
            )

        if not queued_msgs:
            return

        node = TaskNode(
            chat_id=user_id,
            from_user_id=user_id,
            limit=len(queued_msgs),
            bot=bot_inst.bot,
            task_id=bot_inst.gen_task_id(),
        )
        node.chat_title = title
        node.client = client
        node.task_source = "dm_forward"
        node.media_group_id = group_id
        node.origin_chat_id = origin_chat_id
        node.origin_message_id = origin_msg_id
        node.ad_notice = ad_notice
        node.skip_cursor_update = True
        origin_sources = await _resolve_user_origin_sources(
            bot_inst, client, queued_msgs
        )
        if origin_sources:
            # pylint: disable=protected-access
            node._origin_download_sources = origin_sources  # type: ignore[attr-defined]

        msg_ids = [int(m.id) for m in queued_msgs]
        text, markup = _render_album_card(
            title, node, msg_ids, skipped_dups=len(dup_msgs), ad_notice=ad_notice
        )
        status_msg = await bot_inst.bot.send_message(
            user_id,
            text,
            parse_mode=pyrogram.enums.ParseMode.HTML,
            reply_to_message_id=int(first.id),
            reply_markup=markup,
        )
        group_key = self._register_group_card(
            bot_inst,
            user_id,
            status_msg.id,
            node,
            msg_ids,
            title,
            skipped_dups=len(dup_msgs),
            ad_notice=ad_notice,
        )
        bot_inst.add_task_node(node)

        enqueued = 0
        try:
            for msg in queued_msgs:
                if shared_caption and not getattr(msg, "caption", None):
                    msg.caption = cast(Any, shared_caption)
                _, media_obj = resolve_media_info(msg)
                uid = str(getattr(media_obj, "file_unique_id", None) or "")
                added = await bot_inst.add_download_task(msg, node)
                if added is not False:
                    enqueued += 1
                    if uid or ad_notice:
                        task_store.update_resume_progress(
                            node.chat_id,
                            int(msg.id),
                            "",
                            0,
                            file_unique_id=uid,
                            ad_notice=ad_notice,
                        )
        except BaseException:
            if enqueued == 0:
                node.stop_transmission()
                rm_fn = getattr(bot_inst, "remove_task_node", None)
                if callable(rm_fn):
                    rm_fn(node.task_id)
                with self._lock:
                    self._groups.pop(group_key, None)
            else:
                node.is_running = True
            raise
        if enqueued == 0:
            node.stop_transmission()
            rm_fn = getattr(bot_inst, "remove_task_node", None)
            if callable(rm_fn):
                rm_fn(node.task_id)
            with self._lock:
                entry_state = self._groups.get(group_key)
                if entry_state is not None:
                    entry_state["finished_at"] = time.monotonic()
            return
        node.is_running = True

    async def handle_callback(  # pylint: disable=too-many-locals,too-many-statements
        self,
        bot_inst: Any,
        client: pyrogram.Client,
        query: pyrogram.types.CallbackQuery,
        data: str,
    ) -> bool:
        """Handle ``dm:*`` inline buttons (force, pause, resume, cancel, retry)."""
        if not data.startswith("dm:"):
            return False
        parts = data.split(":", 2)
        if len(parts) != 3:
            return True
        action, token = parts[1], parts[2]
        raw_cb_user = getattr(getattr(query.message, "chat", None), "id", None)
        if raw_cb_user is None:
            return True
        user_id = raw_cb_user

        if action == "force":
            entry = self.pop_force_entry(token)
            if not entry:
                await client.edit_message_text(
                    user_id, query.message.id, _t("Link expired or not found")
                )
                return True
            try:
                msg = await client.get_messages(entry["chat_id"], entry["message_id"])
            except Exception as exc:
                await client.edit_message_text(
                    user_id,
                    query.message.id,
                    f"❌ {html.escape(str(exc)[:160])}",
                    parse_mode=pyrogram.enums.ParseMode.HTML,
                )
                return True
            if not msg or getattr(msg, "empty", False):
                await client.edit_message_text(
                    user_id,
                    query.message.id,
                    f"❌ {_t('Message deleted or inaccessible')}: "
                    f"<code>#{entry['message_id']}</code>",
                    parse_mode=pyrogram.enums.ParseMode.HTML,
                )
                return True

            force_node = TaskNode(
                chat_id=entry["chat_id"],
                from_user_id=user_id,
                limit=1,
                bot=bot_inst.bot,
                task_id=bot_inst.gen_task_id(),
            )
            force_node.chat_title = entry["title"]
            force_node.client = client
            force_node.task_source = "dm_forward"
            force_node.force_download = True
            force_node.skip_cursor_update = True
            force_node.ad_notice = _extract_ad_notice(
                bot_inst.app, msg, str(getattr(msg, "caption", None) or "")
            )
            force_origin_sources = await _resolve_user_origin_sources(
                bot_inst, client, [cast(Any, msg)]
            )
            if force_origin_sources:
                # pylint: disable=protected-access
                force_node._origin_download_sources = force_origin_sources  # type: ignore[attr-defined]
            force_msg_ids = [int(entry["message_id"])]
            force_node.media_group_id = f"{force_node.chat_id}:{force_msg_ids[0]}"
            card_text, card_kb = _render_album_card(
                entry["title"],
                force_node,
                force_msg_ids,
                ad_notice=force_node.ad_notice,
            )
            await client.edit_message_text(
                user_id,
                query.message.id,
                card_text,
                parse_mode=pyrogram.enums.ParseMode.HTML,
                reply_markup=card_kb,
            )
            force_group_key = self._register_group_card(
                bot_inst,
                user_id,
                query.message.id,
                force_node,
                force_msg_ids,
                entry["title"],
                ad_notice=force_node.ad_notice,
            )
            bot_inst.add_task_node(force_node)
            _, media_obj = resolve_media_info(msg)
            uid = str(getattr(media_obj, "file_unique_id", None) or "")
            try:
                added = await bot_inst.add_download_task(msg, force_node)
                if added is not False and (uid or force_node.ad_notice):
                    task_store.update_resume_progress(
                        force_node.chat_id,
                        int(entry["message_id"]),
                        "",
                        0,
                        file_unique_id=uid,
                        ad_notice=force_node.ad_notice,
                    )
            except BaseException:
                force_node.stop_transmission()
                rm_fn = getattr(bot_inst, "remove_task_node", None)
                if callable(rm_fn):
                    rm_fn(force_node.task_id)
                with self._lock:
                    self._groups.pop(force_group_key, None)
                raise
            if added is False:
                force_node.stop_transmission()
                rm_fn = getattr(bot_inst, "remove_task_node", None)
                if callable(rm_fn):
                    rm_fn(force_node.task_id)
                with self._lock:
                    entry_state = self._groups.get(force_group_key)
                    if entry_state is not None:
                        entry_state["finished_at"] = time.monotonic()
                return True
            force_node.is_running = True
            return True

        with self._lock:
            self._prune_groups_locked()
            group = self._groups.get(token)
            if group is not None:
                self._groups.move_to_end(token)
        if group is None:
            return True
        node: TaskNode = group["node"]
        msg_ids: list[int] = group["msg_ids"]

        if action == "pause":
            group["paused"] = True
            for mid in msg_ids:
                task_hub.pause_task(f"{node.chat_id}:{mid}", paused_by="task")
        elif action == "resume":
            group["paused"] = False
            group["finished_at"] = None
            for mid in msg_ids:
                if node.download_status.get(mid) is DownloadStatus.Paused:
                    node.download_status[mid] = DownloadStatus.Downloading
                await task_hub.resume_task(f"{node.chat_id}:{mid}", bot_inst.app)
        elif action == "cancel":
            node.stop_transmission()
            self._release_group_resources(group, clear_callback=False)
            for mid in msg_ids:
                task_hub.cancel_task(f"{node.chat_id}:{mid}")
            remove_node_fn = getattr(bot_inst, "remove_task_node", None)
            if callable(remove_node_fn) and getattr(node, "task_id", None):
                remove_node_fn(node.task_id)
        elif action == "retry":
            group["paused"] = False
            group["finished_at"] = None
            for mid in msg_ids:
                if node.download_status.get(mid) is DownloadStatus.FailedDownload:
                    node.download_status[mid] = DownloadStatus.Downloading
            if node.media_group_id:
                await task_hub.retry_all_failed(
                    bot_inst.app,
                    chat_id=node.chat_id,
                    source="dm_forward",
                    media_group_id=node.media_group_id,
                )
            else:
                await task_hub.retry_all_failed(
                    bot_inst.app,
                    chat_id=node.chat_id,
                    source="dm_forward",
                    message_ids=msg_ids,
                )
        cb = getattr(group["node"], "album_card_callback", None)
        if callable(cb):
            await cb(force=True)
        return True
