"""Bot for media downloader"""

# pylint: disable=too-many-lines

import asyncio
import errno
import html
import io
import os
import secrets
import tempfile
import threading
import time
from collections import OrderedDict
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional, Tuple, Union, cast

import pyrogram
from loguru import logger
from pyrogram.handlers import CallbackQueryHandler, MessageHandler
from pyrogram.types import InlineKeyboardMarkup
from ruamel import yaml

from module import bot_sync, bot_ui, bot_wizard, subscriptions, task_hub
from module.app import (
    Application,
    ChatDownloadConfig,
    ForwardStatus,
    QueryHandler,
    QueryHandlerStr,
    TaskNode,
    TaskType,
    UploadStatus,
)
from module.download_stat import (
    DownloadState,
    get_download_snapshot,
    get_live_state_and_speed,
    set_download_state,
)
from module.filter import Filter
from module.get_chat_history_v2 import get_chat_history_v2
from module.language import Language, _t
from module.pyrogram_extension import (
    HookClient,
    check_user_permission,
    parse_link,
    proc_cache_forward,
    report_bot_forward_status,
    report_bot_status,
    resolve_chat,
    retry,
    set_max_concurrent_transmissions,
    set_meta_data,
    upload_telegram_chat_message,
)
from utils.format import replace_date_time, validate_title
from utils.meta_data import MetaData

# pylint: disable = C0301, R0902, R0904, R0912, R0914, R0915, W0718

MAX_LINK_CACHE = 128
MAX_USER_STATES = 256
USER_STATE_TTL_SECONDS = 1800.0
_STOCK_PYROGRAM_CLIENT = pyrogram.Client


def _build_validation_filter() -> Filter:
    """Create a Filter seeded with typed sample values for all MetaData fields."""
    validator = Filter()
    validator.set_meta_data(
        MetaData(
            message_date=cast(Any, datetime(2022, 8, 5, 14, 35, 12)),
            message_id=0,
            message_caption="",
            media_file_size=0,
            media_width=0,
            media_height=0,
            media_file_name="",
            media_duration=0,
            media_type="video",
            file_extension="mp4",
            sender_id=0,
            sender_name="",
            reply_to_message_id=0,
            message_thread_id=0,
        )
    )
    return validator


_DOWNLOADABLE_MEDIA_TYPES = frozenset(
    {
        "photo",
        "video",
        "document",
        "audio",
        "voice",
        "video_note",
        "animation",
        "sticker",
    }
)


def _user_target_id(message: Any):
    """Return the user/chat id to reply to for a Pyrogram message.

    CallbackQuery.message is authored by the bot itself (``from_user.is_bot=True``),
    so fall back to ``message.chat.id`` when ``from_user`` is a bot or matches
    our own bot id.
    """
    from_user = getattr(message, "from_user", None)
    chat = getattr(message, "chat", None)
    chat_id = getattr(chat, "id", None)
    if from_user is not None and getattr(from_user, "id", None) is not None:
        is_bot = bool(getattr(from_user, "is_bot", False))
        self_bot_id = getattr(getattr(_bot, "bot_info", None), "id", None)
        if is_bot or (self_bot_id is not None and from_user.id == self_bot_id):
            if chat_id is not None:
                return chat_id
        return from_user.id
    return chat_id


def _callback_user_id(query: Any):
    """Return the acting user id for a callback query (falls back to chat id)."""
    from_user = getattr(query, "from_user", None)
    if from_user is not None and getattr(from_user, "id", None) is not None:
        return from_user.id
    msg = getattr(query, "message", None)
    chat = getattr(msg, "chat", None) if msg is not None else None
    return getattr(chat, "id", None)


def _callback_chat_id(query: Any):
    """Return the chat id of a callback query message when present."""
    msg = getattr(query, "message", None)
    chat = getattr(msg, "chat", None) if msg is not None else None
    return getattr(chat, "id", None)


def _decode_callback_data(raw_data: Any) -> str:
    """Normalize callback query data bytes/str to str."""
    if isinstance(raw_data, bytes):
        return raw_data.decode("utf-8", errors="replace")
    return str(raw_data or "")


def _reply_kwargs(
    reply_to_message_id: Optional[int] = None,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
    parse_mode: Optional[pyrogram.enums.ParseMode] = None,
) -> Dict[str, Any]:
    """Build optional send_message kwargs without passing None to strict stubs."""
    kwargs: Dict[str, Any] = {}
    if parse_mode is not None:
        kwargs["parse_mode"] = parse_mode
    if reply_to_message_id is not None:
        kwargs["reply_to_message_id"] = int(reply_to_message_id)
    if reply_markup is not None:
        kwargs["reply_markup"] = reply_markup
    return kwargs


class DownloadBot:
    """Download bot"""

    def __init__(self):
        self.bot = None
        self.client = None
        self.add_download_task: Callable = None
        self.download_chat_task: Callable = None
        self.app = None
        self.listen_forward_chat: dict = {}
        self.config: dict = {}
        self._yaml = yaml.YAML()
        self.config_path = os.path.join(os.path.abspath("."), "bot.yaml")
        self.download_command: dict = {}
        self.filter = _build_validation_filter()
        self._validation_filter = _build_validation_filter()
        self.bot_info = None
        self.task_node: dict = {}
        self.is_running = True
        self.allowed_user_ids: List[Union[int, str]] = []
        self.monitor_task = None
        self._config_loaded = False
        self._state_lock = threading.RLock()
        self.user_states: Dict[Any, dict] = {}
        self.link_cache: OrderedDict = OrderedDict()

        self.download_filter: str = ""
        self.task_id: int = 0
        self.reply_task = None
        self._bg_tasks: set[asyncio.Task] = set()

    def spawn_background_task(
        self, coro: Any, *, loop: Optional[asyncio.AbstractEventLoop] = None
    ) -> Any:
        """Schedule a tracked background task that is discarded on completion."""
        target_loop = loop or getattr(self.app, "loop", None)
        if target_loop is None:
            target_loop = asyncio.get_running_loop()
        task = target_loop.create_task(coro)
        tasks_set = getattr(self, "_bg_tasks", None)
        if not isinstance(tasks_set, set):
            tasks_set = set()
            self._bg_tasks = tasks_set
        if hasattr(task, "add_done_callback"):
            tasks_set.add(task)

            def _on_bg_done(done_task: Any) -> None:
                tasks_set.discard(done_task)
                try:
                    if hasattr(done_task, "cancelled") and done_task.cancelled():
                        return
                    exc = done_task.exception()
                except (asyncio.CancelledError, AttributeError):
                    return
                if exc is not None:
                    logger.warning(f"Bot background task failed: {exc}")

            task.add_done_callback(_on_bg_done)
        return task

    def _get_state_lock(self) -> threading.RLock:
        """Return the bot state lock, creating it lazily for legacy/cloned instances."""
        lock = getattr(self, "_state_lock", None)
        if lock is None:
            lock = threading.RLock()
            self._state_lock = lock
        return lock

    def gen_task_id(self) -> int:
        """Gen task id"""
        self.task_id += 1
        return self.task_id

    def add_task_node(self, node: TaskNode):
        """Add task node"""
        with self._get_state_lock():
            setattr(node, "_bot_registered_at", time.monotonic())
            self.task_node[node.task_id] = node

    def remove_task_node(self, task_id: int):
        """Remove task node"""
        with self._get_state_lock():
            self.task_node.pop(task_id, None)

    def clear_user_state(self, user_id: Any):
        """Clear any active interactive wizard state for user_id."""
        with self._get_state_lock():
            self.user_states.pop(user_id, None)

    def prune_user_states(self, now: Optional[float] = None) -> int:
        """Drop expired wizard sessions and enforce MAX_USER_STATES cap."""
        ts = time.monotonic() if now is None else now
        removed = 0
        with self._get_state_lock():
            expired = [
                key
                for key, state in self.user_states.items()
                if isinstance(state, dict)
                and ts - float(state.get("_updated_at", ts)) > USER_STATE_TTL_SECONDS
            ]
            for key in expired:
                self.user_states.pop(key, None)
                removed += 1
            if len(self.user_states) > MAX_USER_STATES:
                ordered = sorted(
                    self.user_states.items(),
                    key=lambda kv: (
                        float(kv[1].get("_updated_at", 0.0))
                        if isinstance(kv[1], dict)
                        else 0.0
                    ),
                )
                overflow = len(self.user_states) - MAX_USER_STATES
                for key, _ in ordered[:overflow]:
                    self.user_states.pop(key, None)
                    removed += 1
        return removed

    def set_user_state(
        self, user_id: Any, state: dict, now: Optional[float] = None
    ) -> None:
        """Store or refresh a user's wizard state with TTL timestamping."""
        ts = time.monotonic() if now is None else now
        state["_updated_at"] = ts
        with self._get_state_lock():
            self.user_states[user_id] = state
            self.prune_user_states(now=ts)

    def get_user_state(
        self, user_id: Any, now: Optional[float] = None
    ) -> Optional[dict]:
        """Return a non-expired wizard state for user_id, pruning stale entries."""
        ts = time.monotonic() if now is None else now
        with self._get_state_lock():
            self.prune_user_states(now=ts)
            state = self.user_states.get(user_id)
            if isinstance(state, dict):
                state["_updated_at"] = ts
            return state

    def store_link_context(
        self,
        url: str,
        chat_id: Any,
        message_id: Optional[int] = None,
        topic_id: Optional[int] = None,
        title: str = "",
    ) -> str:
        """Store a parsed Telegram link under a compact callback token."""
        if not hasattr(self, "link_cache") or not isinstance(
            self.link_cache, OrderedDict
        ):
            self.link_cache = OrderedDict()
        token = secrets.token_hex(4)
        self.link_cache[token] = {
            "url": url,
            "chat_id": chat_id,
            "message_id": message_id,
            "topic_id": topic_id,
            "title": title or str(chat_id),
        }
        while len(self.link_cache) > MAX_LINK_CACHE:
            self.link_cache.popitem(last=False)
        return token

    def get_link_context(self, token: str) -> Optional[dict]:
        """Retrieve a cached link context by token."""
        cache = getattr(self, "link_cache", None)
        if not isinstance(cache, OrderedDict):
            return None
        return cache.get(token)

    def get_active_tasks_snapshot(self) -> List[dict]:
        """Return JSON-friendly active bot tasks for bot UI and web API."""
        items: List[dict] = []
        with self._get_state_lock():
            entries = list(self.task_node.items())
        for task_id, node in entries:
            is_finished = False
            checker = getattr(node, "is_finish", None)
            if callable(checker):
                try:
                    is_finished = bool(checker())
                except Exception:
                    is_finished = False
            if is_finished:
                continue
            task_type_obj = getattr(node, "task_type", None)
            task_type_name = getattr(task_type_obj, "name", "Download")
            items.append(
                {
                    "task_id": int(task_id),
                    "task_type": str(task_type_name),
                    "chat_id": str(getattr(node, "chat_id", "")),
                    "chat_title": str(
                        getattr(node, "chat_title", "") or getattr(node, "chat_id", "")
                    ),
                    "upload_telegram_chat_id": (
                        ""
                        if getattr(node, "upload_telegram_chat_id", None) is None
                        else str(node.upload_telegram_chat_id)
                    ),
                    "download_filter": str(getattr(node, "download_filter", "") or ""),
                    "total_task": int(getattr(node, "total_task", 0) or 0),
                    "total_download_task": int(
                        getattr(node, "total_download_task", 0) or 0
                    ),
                    "success_download_task": int(
                        getattr(node, "success_download_task", 0) or 0
                    ),
                    "failed_download_task": int(
                        getattr(node, "failed_download_task", 0) or 0
                    ),
                    "skip_download_task": int(
                        getattr(node, "skip_download_task", 0) or 0
                    ),
                    "total_forward_task": int(
                        getattr(node, "total_forward_task", 0) or 0
                    ),
                    "success_forward_task": int(
                        getattr(node, "success_forward_task", 0) or 0
                    ),
                    "total_download_byte": int(
                        getattr(node, "total_download_byte", 0) or 0
                    ),
                    "is_running": bool(getattr(node, "is_running", False)),
                }
            )
        return items

    def get_listen_rules_snapshot(self) -> List[dict]:
        """Return active forward rules backed by SQLite subscriptions (+ legacy nodes)."""
        return bot_sync.build_listen_rules_snapshot(self)

    def stop_listen_rule(self, chat_id_str: str) -> bool:
        """Stop an active listen_forward rule (SQLite subscription or runtime node)."""
        return bot_sync.stop_listen_rule(self, chat_id_str)

    def stop_task(self, task_id: str, task_type: Optional[TaskType] = None):
        """Stop one task or all tasks, optionally restricted to a task type."""
        with self._get_state_lock():
            if task_id == "all":
                for value in list(self.task_node.values()):
                    if task_type is None or value.task_type is task_type:
                        value.stop_transmission()
            else:
                try:
                    task = self.task_node.get(int(task_id))
                    if task and (task_type is None or task.task_type is task_type):
                        task.stop_transmission()
                except Exception:
                    pass

    _ORPHAN_UNSTARTED_NODE_TTL = 600.0
    _STALE_NODE_TTL = 6 * 3600.0

    def _is_orphan_or_stale_node(self, value: TaskNode, now_mono: float) -> bool:
        """Return True if a non-ListenForward node is permanently stalled/orphaned."""
        if getattr(value, "task_type", None) is TaskType.ListenForward:
            return False
        registered_at = getattr(value, "_bot_registered_at", None)
        if registered_at is None:
            setattr(value, "_bot_registered_at", now_mono)
            return False
        if (
            not value.is_running
            and now_mono - float(registered_at) >= self._ORPHAN_UNSTARTED_NODE_TTL
        ):
            return True
        if value.is_running and now_mono - float(registered_at) >= self._STALE_NODE_TTL:
            last_reply = float(getattr(value, "last_reply_time", 0.0) or 0.0)
            if time.time() - last_reply >= self._STALE_NODE_TTL:
                return True
        return False

    async def _reap_task_node(self, key: Any, value: TaskNode) -> None:
        """Flush final status (if running) and remove a finished/orphaned node."""
        if value.is_running:
            # Bypass the 1s throttle so the terminal card is not lost
            # right before the node is removed.
            try:
                await report_bot_status(self.bot, value, immediate_reply=True)
            except Exception as exc:
                logger.debug(f"Final report_bot_status failed for task {key}: {exc}")
        self.remove_task_node(key)

    async def update_reply_message(self):
        """Update reply message"""
        while self.is_running:
            try:
                with self._get_state_lock():
                    snapshot = list(self.task_node.items())
                for _, value in snapshot:
                    if value.is_running and not value.is_finish():
                        await report_bot_status(self.bot, value)

                now_mono = time.monotonic()
                with self._get_state_lock():
                    snapshot = list(self.task_node.items())
                for key, value in snapshot:
                    should_reap = (
                        value.is_stop_transmission
                        or (value.is_running and value.is_finish())
                        or self._is_orphan_or_stale_node(value, now_mono)
                    )
                    if should_reap:
                        await self._reap_task_node(key, value)
            except Exception as exc:
                logger.warning(f"update_reply_message iteration failed: {exc}")
            await asyncio.sleep(3)

    def assign_config(self, _config: dict):
        """assign config from dict."""
        download_filter = _config.get("download_filter", self.download_filter)
        if isinstance(download_filter, list):
            download_filter = download_filter[0] if download_filter else ""
        self.download_filter = download_filter or ""
        return True

    def update_config(self):
        """Atomically persist bot configuration with single-file mount fallback."""
        self.config["download_filter"] = self.download_filter
        target_dir = os.path.dirname(os.path.abspath(self.config_path)) or "."
        os.makedirs(target_dir, exist_ok=True)
        buf = io.StringIO()
        self._yaml.dump(self.config, buf)
        rendered = buf.getvalue()
        tmp_path: Optional[str] = None
        try:
            fd, tmp_path = tempfile.mkstemp(
                prefix=".bot_yaml_", suffix=".tmp", dir=target_dir
            )
            with os.fdopen(fd, "w", encoding="utf-8") as yaml_file:
                yaml_file.write(rendered)
                yaml_file.flush()
                os.fsync(yaml_file.fileno())
            os.replace(tmp_path, self.config_path)
            return
        except OSError as exc:
            if tmp_path:
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass
            if exc.errno not in (errno.EBUSY, errno.EXDEV, errno.EACCES, errno.EROFS):
                raise
        except Exception:
            if tmp_path:
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass
            raise
        with open(self.config_path, "w", encoding="utf-8") as yaml_file:
            yaml_file.write(rendered)
            yaml_file.flush()
            os.fsync(yaml_file.fileno())

    async def start(
        self,
        app: Application,
        client: pyrogram.Client,
        add_download_task: Callable,
        download_chat_task: Callable,
    ):
        """Start bot"""
        bot_cls: Any = (
            HookClient if pyrogram.Client is _STOCK_PYROGRAM_CLIENT else pyrogram.Client
        )
        bot_kwargs: Dict[str, Any] = {
            "api_hash": app.api_hash,
            "api_id": app.api_id,
            "bot_token": app.bot_token,
            "workdir": app.session_file_path,
            "proxy": app.proxy,
        }
        raw_start_timeout = getattr(app, "start_timeout", None)
        if (
            bot_cls is HookClient
            and isinstance(raw_start_timeout, int)
            and not isinstance(raw_start_timeout, bool)
            and raw_start_timeout > 0
        ):
            bot_kwargs["start_timeout"] = raw_start_timeout
        self.bot = bot_cls(app.application_name + "_bot", **bot_kwargs)
        raw_bot_trans = getattr(app, "max_concurrent_transmissions", 1)
        bot_transmissions = (
            max(raw_bot_trans, 1)
            if isinstance(raw_bot_trans, int) and not isinstance(raw_bot_trans, bool)
            else 1
        )
        set_max_concurrent_transmissions(self.bot, bot_transmissions)
        logger.info(
            f"Bot concurrency configured: "
            f"max_concurrent_transmissions={bot_transmissions}"
        )

        self.is_running = True
        self.allowed_user_ids = []
        self.app = app
        self.client = client
        self.add_download_task = add_download_task
        self.download_chat_task = download_chat_task

        if os.path.exists(self.config_path):
            with open(self.config_path, encoding="utf-8") as f:
                config = self._yaml.load(f.read())
                if config:
                    self.config = config
                    self.assign_config(self.config)
        self._config_loaded = True

        await self.bot.start()
        self.bot_info = await self.bot.get_me()

        for allowed_user_id in self.app.allowed_user_ids:
            try:
                chat = await self.client.get_chat(allowed_user_id)
                self.allowed_user_ids.append(chat.id)
            except Exception as e:
                logger.warning(f"set allowed_user_ids error: {e}")

        admin = await self.client.get_me()
        self.allowed_user_ids.append(admin.id)

        await self.bot.set_bot_commands(bot_ui.bot_commands())

        user_filter = pyrogram.filters.user(self.allowed_user_ids)
        self.bot.add_handler(
            MessageHandler(
                help_command,
                filters=pyrogram.filters.command(["start", "help"]) & user_filter,
            )
        )
        self.bot.add_handler(
            MessageHandler(
                status_command,
                filters=pyrogram.filters.command(["status"]) & user_filter,
            )
        )
        self.bot.add_handler(
            MessageHandler(
                download_from_bot,
                filters=pyrogram.filters.command(["download"]) & user_filter,
            )
        )
        self.bot.add_handler(
            MessageHandler(
                forward_messages,
                filters=pyrogram.filters.command(["forward"]) & user_filter,
            )
        )
        self.bot.add_handler(
            MessageHandler(
                forward_to_comments,
                filters=pyrogram.filters.command(["forward_to_comments"]) & user_filter,
            )
        )
        self.bot.add_handler(
            MessageHandler(
                set_listen_forward_msg,
                filters=pyrogram.filters.command(["listen_forward"]) & user_filter,
            )
        )
        self.bot.add_handler(
            MessageHandler(
                add_filter,
                filters=pyrogram.filters.command(["add_filter"]) & user_filter,
            )
        )
        self.bot.add_handler(
            MessageHandler(
                set_language,
                filters=pyrogram.filters.command(["set_language"]) & user_filter,
            )
        )
        self.bot.add_handler(
            MessageHandler(
                pause_command,
                filters=pyrogram.filters.command(["pause"]) & user_filter,
            )
        )
        self.bot.add_handler(
            MessageHandler(
                resume_command,
                filters=pyrogram.filters.command(["resume"]) & user_filter,
            )
        )
        self.bot.add_handler(
            MessageHandler(
                get_info,
                filters=pyrogram.filters.command(["get_info"]) & user_filter,
            )
        )
        self.bot.add_handler(
            MessageHandler(
                cancel_command,
                filters=pyrogram.filters.command(["cancel"]) & user_filter,
            )
        )
        self.bot.add_handler(
            MessageHandler(
                stop,
                filters=pyrogram.filters.command(["stop"]) & user_filter,
            )
        )
        self.bot.add_handler(
            MessageHandler(
                pull_command,
                filters=pyrogram.filters.command(["pull"]) & user_filter,
            )
        )
        self.bot.add_handler(
            MessageHandler(
                sub_command,
                filters=pyrogram.filters.command(["sub"]) & user_filter,
            )
        )
        downloadable_media_filter = (
            pyrogram.filters.photo
            | pyrogram.filters.video
            | pyrogram.filters.document
            | pyrogram.filters.audio
            | pyrogram.filters.voice
            | pyrogram.filters.video_note
            | pyrogram.filters.animation
            | pyrogram.filters.sticker
        )
        self.bot.add_handler(
            MessageHandler(
                _dispatch_wizard_input,
                filters=pyrogram.filters.text & user_filter,
            ),
            group=-1,
        )
        self.bot.add_handler(
            MessageHandler(
                download_forward_media,
                filters=pyrogram.filters.private
                & downloadable_media_filter
                & user_filter,
            )
        )
        self.bot.add_handler(
            MessageHandler(
                download_from_link,
                filters=pyrogram.filters.regex(r"^https://t\.me(/|$)") & user_filter,
            )
        )
        self.bot.add_handler(
            CallbackQueryHandler(on_query_handler, filters=user_filter)
        )

        try:
            await send_help_str(self.bot, admin.id)
        except Exception:
            pass

        if self.reply_task is not None:
            try:
                if not self.reply_task.done():
                    self.reply_task.cancel()
            except Exception:
                pass
        self.reply_task = _bot.app.loop.create_task(_bot.update_reply_message())


_bot = DownloadBot()


async def start_download_bot(
    app: Application,
    client: pyrogram.Client,
    add_download_task: Callable,
    download_chat_task: Callable,
):
    """Start download bot"""
    await _bot.start(app, client, add_download_task, download_chat_task)


async def stop_download_bot():
    """Stop download bot"""
    if getattr(_bot, "_config_loaded", False):
        _bot.update_config()
    _bot.is_running = False
    bot_sync.dm_intake.cancel_pending()
    if _bot.reply_task:
        _bot.reply_task.cancel()
    bg_tasks = getattr(_bot, "_bg_tasks", None)
    if isinstance(bg_tasks, set):
        for bg_task in list(bg_tasks):
            try:
                if not bg_task.done():
                    bg_task.cancel()
            except Exception:
                pass
        bg_tasks.clear()
    _bot.stop_task("all")
    with _bot._get_state_lock():  # pylint: disable=protected-access
        _bot.task_node.clear()
    if _bot.bot:
        await _bot.bot.stop()
    if _bot.monitor_task:
        _bot.monitor_task.cancel()
        _bot.monitor_task = None


async def _edit_or_send(
    client: pyrogram.Client,
    chat_id: Any,
    text: str,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
    query: Any = None,
):
    """Edit the callback message when available, otherwise send a new message."""
    kwargs = _reply_kwargs(
        reply_markup=reply_markup, parse_mode=pyrogram.enums.ParseMode.HTML
    )
    if query is not None and getattr(query, "message", None) is not None:
        try:
            return await client.edit_message_text(
                query.message.chat.id, query.message.id, text, **kwargs
            )
        except Exception as exc:
            if "MESSAGE_NOT_MODIFIED" in str(exc).upper():
                return None
            logger.debug(f"edit_message_text fallback to send_message: {exc}")
    return await client.send_message(chat_id, text, **kwargs)


_STOCK_GET_DOWNLOAD_SNAPSHOT = get_download_snapshot


def _main_menu() -> Tuple[str, InlineKeyboardMarkup]:
    """Snapshot live state and render the Control Center card."""
    if get_download_snapshot is _STOCK_GET_DOWNLOAD_SNAPSHOT:
        state, total_speed = get_live_state_and_speed()
    else:
        _, state, total_speed = get_download_snapshot()
    return bot_ui.build_main_menu_payload(
        is_paused=state is DownloadState.StopDownload,
        total_speed=total_speed,
        active_count=len(_bot.get_active_tasks_snapshot()),
        listen_count=len(_bot.get_listen_rules_snapshot()),
        download_filter=_bot.download_filter,
    )


def _status_card() -> Tuple[str, InlineKeyboardMarkup]:
    """Snapshot live state and render the unified active/paused/failed card."""
    return bot_sync.build_unified_status_card(_bot)


def _stop_categories() -> Tuple[str, InlineKeyboardMarkup]:
    """Count active tasks per category and build the /stop keyboard."""
    counts = {TaskType.Download: 0, TaskType.Forward: 0, TaskType.ListenForward: 0}
    for value in _bot.task_node.copy().values():
        if not value.is_finish() and value.task_type in counts:
            counts[value.task_type] += 1
    return bot_ui.build_stop_category_payload(counts)


async def send_help_str(client: pyrogram.Client, chat_id):
    """Send the redesigned Control Center menu card."""
    text, keyboard = _main_menu()
    await client.send_message(
        chat_id,
        text,
        parse_mode=pyrogram.enums.ParseMode.HTML,
        reply_markup=keyboard,
    )


async def help_command(client: pyrogram.Client, message: pyrogram.types.Message):
    """Handle /start and /help by displaying the interactive Control Center."""
    await send_help_str(client, message.chat.id)


async def status_command(client: pyrogram.Client, message: pyrogram.types.Message):
    """Handle /status by displaying active tasks and global controls."""
    text, keyboard = _status_card()
    await client.send_message(
        message.chat.id,
        text,
        parse_mode=pyrogram.enums.ParseMode.HTML,
        reply_markup=keyboard,
    )


async def pause_command(client: pyrogram.Client, message: pyrogram.types.Message):
    """Pause all downloads globally."""
    set_download_state(DownloadState.StopDownload)
    task_hub.pause_all_active_for_global()
    text, keyboard = _main_menu()
    await client.send_message(
        message.chat.id,
        f"⏸ <b>{_t('Downloads paused globally')}</b>\n\n{text}",
        parse_mode=pyrogram.enums.ParseMode.HTML,
        reply_markup=keyboard,
    )


async def resume_command(client: pyrogram.Client, message: pyrogram.types.Message):
    """Resume all downloads globally."""
    set_download_state(DownloadState.Downloading)
    await task_hub.resume_globally_paused(_bot.app)
    text, keyboard = _main_menu()
    await client.send_message(
        message.chat.id,
        f"▶️ <b>{_t('Downloads resumed globally')}</b>\n\n{text}",
        parse_mode=pyrogram.enums.ParseMode.HTML,
        reply_markup=keyboard,
    )


async def cancel_command(client: pyrogram.Client, message: pyrogram.types.Message):
    """Cancel any active interactive wizard session for the user."""
    user_id = _user_target_id(message)
    _bot.clear_user_state(user_id)
    text, keyboard = _main_menu()
    await client.send_message(
        user_id,
        f"✅ {_t('Cancelled')}\n\n{text}",
        parse_mode=pyrogram.enums.ParseMode.HTML,
        reply_markup=keyboard,
    )


async def set_language(client: pyrogram.Client, message: pyrogram.types.Message):
    """Set bot language directly with an argument or show an inline picker."""
    user_id = _user_target_id(message)
    if not message.text or len(message.text.split()) == 1:
        text, keyboard = bot_ui.build_language_payload()
        await client.send_message(
            user_id,
            text,
            parse_mode=pyrogram.enums.ParseMode.HTML,
            reply_markup=keyboard,
        )
        return

    parts = message.text.split()
    if len(parts) != 2:
        await client.send_message(
            user_id,
            _t("Invalid command format. Please use /set_language en/ru/zh/ua"),
        )
        return

    try:
        language = Language[parts[1].upper()]
        _bot.app.set_language(language)
        if hasattr(client, "set_bot_commands") and callable(client.set_bot_commands):
            try:
                await client.set_bot_commands(bot_ui.bot_commands())
            except Exception as exc:
                logger.debug(f"set_bot_commands after language change failed: {exc}")
        await client.send_message(
            user_id,
            f"✅ {_t('Language set to')} <b>{html.escape(language.name)}</b>",
            parse_mode=pyrogram.enums.ParseMode.HTML,
        )
    except KeyError:
        await client.send_message(
            user_id,
            _t("Invalid command format. Please use /set_language en/ru/zh/ua"),
        )


async def _send_link_info(
    client: pyrogram.Client,
    target_chat_id: Any,
    link: str,
    query: Any = None,
):
    """Inspect a Telegram link and render a formatted HTML metadata card."""
    fallback_msg = _t("Invalid command format. Please use /get_info group_message_link")
    try:
        chat_id, message_id, topic_id = await parse_link(_bot.client, link)
    except Exception as exc:
        logger.warning(f"get_info parse_link failed: {exc}")
        await _edit_or_send(
            client, target_chat_id, html.escape(fallback_msg), query=query
        )
        return

    entity = await resolve_chat(_bot.client, chat_id) if chat_id else None
    if not entity:
        await _edit_or_send(
            client, target_chat_id, html.escape(fallback_msg), query=query
        )
        return

    resolved_chat_id = entity.id
    title = bot_ui.chat_display_name(entity, resolved_chat_id)
    meta_items = None
    if message_id:
        _message = await retry(
            _bot.client.get_messages, args=(resolved_chat_id, message_id)
        )
        if _message:
            meta_data = MetaData()
            set_meta_data(meta_data, _message)
            meta_items = meta_data.data()

    token = _bot.store_link_context(link, resolved_chat_id, message_id, topic_id, title)
    card_text, keyboard = bot_ui.build_link_info_payload(
        entity=entity,
        chat_id=chat_id,
        title=title,
        token=token,
        message_id=message_id,
        topic_id=topic_id,
        meta_items=meta_items,
    )
    await _edit_or_send(
        client, target_chat_id, card_text, reply_markup=keyboard, query=query
    )


async def get_info(client: pyrogram.Client, message: pyrogram.types.Message):
    """Retrieve formatted info from a Telegram link."""
    user_id = _user_target_id(message)
    msg = _t("Invalid command format. Please use /get_info group_message_link")
    if not message.text or len(message.text.split()) != 2:
        await client.send_message(user_id, msg)
        return
    await _send_link_info(client, user_id, message.text.split()[1])


async def add_filter(client: pyrogram.Client, message: pyrogram.types.Message):
    """Set global download filter directly or open the interactive filter card."""
    user_id = _user_target_id(message)
    if not message.text:
        await client.send_message(
            user_id,
            _t("Invalid command format. Please use /add_filter your filter"),
        )
        return

    args = message.text.split(maxsplit=1)
    if len(args) != 2:
        text, keyboard = bot_ui.build_filter_payload(_bot.download_filter)
        await client.send_message(
            user_id,
            text,
            parse_mode=pyrogram.enums.ParseMode.HTML,
            reply_markup=keyboard,
        )
        return

    raw_expr = args[1]
    filter_str = replace_date_time(raw_expr)
    res, err = _bot._validation_filter.check_filter(  # pylint: disable=protected-access
        filter_str
    )
    if res:
        _bot.download_filter = filter_str
        _bot.update_config()
        await client.send_message(
            user_id,
            f"✅ {_t('Add download filter')}: <code>{html.escape(raw_expr)}</code>",
            parse_mode=pyrogram.enums.ParseMode.HTML,
        )
    else:
        await client.send_message(
            user_id,
            f"❌ {html.escape(str(err))}\n{_t('Check error, please add again!')}",
            parse_mode=pyrogram.enums.ParseMode.HTML,
        )


async def direct_download(
    download_bot: DownloadBot,
    chat_id: Union[str, int],
    message: pyrogram.types.Message,
    download_message: pyrogram.types.Message,
    client: Optional[pyrogram.Client] = None,
    chat_title: str = "",
):
    """Direct Download"""
    user_id = _user_target_id(message)
    replay_message = f"📥 {_t('Downloading')}..."
    last_reply_message = await download_bot.bot.send_message(
        user_id,
        replay_message,
        **_reply_kwargs(
            reply_to_message_id=getattr(message, "id", None),
            parse_mode=pyrogram.enums.ParseMode.HTML,
        ),
    )

    node = TaskNode(
        chat_id=chat_id,
        from_user_id=user_id,
        reply_message_id=last_reply_message.id,
        replay_message=replay_message,
        limit=1,
        bot=download_bot.bot,
        task_id=_bot.gen_task_id(),
    )
    node.chat_title = chat_title or str(chat_id)
    node.client = client

    _bot.add_task_node(node)
    try:
        added = await _bot.add_download_task(download_message, node)
    except BaseException:
        node.stop_transmission()
        _bot.remove_task_node(node.task_id)
        raise
    if added is False:
        node.stop_transmission()
        _bot.remove_task_node(node.task_id)
        return
    node.is_running = True


async def download_forward_media(
    client: pyrogram.Client, message: pyrogram.types.Message
):
    """Queue media forwarded directly in a private chat (with album aggregation)."""
    media_type = getattr(getattr(message, "media", None), "value", None)
    if (
        media_type in _DOWNLOADABLE_MEDIA_TYPES
        and getattr(message, media_type, None) is not None
    ):
        await bot_sync.dm_intake.enqueue(_bot, client, message)
        return
    await client.send_message(
        _user_target_id(message),
        f"1. {_t('Direct download, directly forward the message to your robot')}\n\n",
        parse_mode=pyrogram.enums.ParseMode.HTML,
    )


async def download_from_link(client: pyrogram.Client, message: pyrogram.types.Message):
    """Present a Quick Action Card for any sent Telegram link (message or channel)."""
    if not message.text or not message.text.startswith("https://t.me"):
        return

    user_id = _user_target_id(message)
    msg = (
        f"1. {_t('Directly download a single message')}\n"
        "<i>https://t.me/12000000/1</i>\n\n"
    )
    text = message.text.split()
    if len(text) != 1:
        await client.send_message(
            user_id, msg, parse_mode=pyrogram.enums.ParseMode.HTML
        )
        return

    url = text[0]
    try:
        chat_id, message_id, topic_id = await parse_link(_bot.client, url)
    except Exception as exc:
        logger.warning(f"download_from_link parse_link failed: {exc}")
        await client.send_message(
            user_id, msg, parse_mode=pyrogram.enums.ParseMode.HTML
        )
        return

    entity = await resolve_chat(_bot.client, chat_id) if chat_id else None
    if not entity:
        await client.send_message(
            user_id, msg, parse_mode=pyrogram.enums.ParseMode.HTML
        )
        return

    title = bot_ui.chat_display_name(entity, chat_id)
    token = _bot.store_link_context(url, entity.id, message_id, topic_id, title)
    card_text, keyboard = bot_ui.build_link_card_payload(
        url, title, token, message_id=message_id, topic_id=topic_id
    )
    await client.send_message(
        user_id,
        card_text,
        **_reply_kwargs(
            reply_to_message_id=getattr(message, "id", None),
            reply_markup=keyboard,
            parse_mode=pyrogram.enums.ParseMode.HTML,
        ),
    )


async def _start_range_download(
    client: pyrogram.Client,
    user_id: Any,
    url: str,
    start_offset_id: int,
    end_offset_id: int,
    download_filter: Optional[str] = None,
    reply_to_message_id: Optional[int] = None,
):
    """Create and schedule a TaskNode for a chat range download."""
    limit = 0
    if end_offset_id:
        if end_offset_id < start_offset_id:
            await client.send_message(
                user_id,
                f"end_offset_id({end_offset_id}) < start_offset_id({start_offset_id})",
                **_reply_kwargs(reply_to_message_id=reply_to_message_id),
            )
            return
        limit = end_offset_id - start_offset_id + 1

    if not download_filter:
        download_filter = _bot.download_filter or None

    if download_filter:
        download_filter = replace_date_time(download_filter)
        res, err = (
            _bot._validation_filter.check_filter(  # pylint: disable=protected-access
                download_filter
            )
        )
        if not res:
            await client.send_message(
                user_id,
                f"❌ {html.escape(str(err))}",
                **_reply_kwargs(
                    reply_to_message_id=reply_to_message_id,
                    parse_mode=pyrogram.enums.ParseMode.HTML,
                ),
            )
            return

    try:
        chat_id, _, _ = await parse_link(_bot.client, url)
        entity = await resolve_chat(_bot.client, chat_id) if chat_id else None
        if not entity:
            await client.send_message(
                user_id,
                _t("Invalid chat link"),
                **_reply_kwargs(reply_to_message_id=reply_to_message_id),
            )
            return
        chat_title = bot_ui.chat_display_name(entity, chat_id)
        end_label = str(end_offset_id) if end_offset_id else "∞"
        reply_message = (
            f"📥 <b>{html.escape(chat_title)}</b>\n"
            f"{_t('Message ID')}: <code>{start_offset_id} → {end_label}</code>"
        )
        chat_download_config = ChatDownloadConfig()
        chat_download_config.last_read_message_id = start_offset_id
        chat_download_config.download_filter = download_filter
        last_reply_message = await client.send_message(
            user_id,
            reply_message,
            **_reply_kwargs(
                reply_to_message_id=reply_to_message_id,
                parse_mode=pyrogram.enums.ParseMode.HTML,
            ),
        )
        node = TaskNode(
            chat_id=entity.id,
            from_user_id=user_id,
            reply_message_id=last_reply_message.id,
            replay_message=reply_message,
            limit=limit,
            start_offset_id=start_offset_id,
            end_offset_id=end_offset_id,
            bot=_bot.bot,
            task_id=_bot.gen_task_id(),
        )
        node.chat_title = chat_title
        _bot.add_task_node(node)
        task = _bot.app.loop.create_task(
            _bot.download_chat_task(_bot.client, chat_download_config, node)
        )
        bg_tasks = getattr(_bot, "_bg_tasks", None)
        if not isinstance(bg_tasks, set):
            bg_tasks = set()
            # pylint: disable=protected-access
            _bot._bg_tasks = bg_tasks

        def _on_download_done(fut):
            bg_tasks.discard(fut)
            if hasattr(fut, "cancelled") and fut.cancelled():
                node.stop_transmission()
                _bot.remove_task_node(node.task_id)
                return
            try:
                exc = fut.exception()
            except asyncio.CancelledError:
                node.stop_transmission()
                _bot.remove_task_node(node.task_id)
                return
            except AttributeError:
                return
            if exc:
                logger.error(f"Bot download task {node.task_id} failed: {exc}")
                node.stop_transmission()
                _bot.remove_task_node(node.task_id)

        if hasattr(task, "add_done_callback"):
            bg_tasks.add(task)
            task.add_done_callback(_on_download_done)
    except Exception as e:
        await client.send_message(
            user_id,
            f"⚠️ {_t('chat input error, please enter the channel or group link')}\n\n"
            f"<code>{html.escape(str(e))}</code>",
            parse_mode=pyrogram.enums.ParseMode.HTML,
        )


async def download_from_bot(client: pyrogram.Client, message: pyrogram.types.Message):
    """Handle /download with CLI args or launch the guided download wizard."""
    user_id = _user_target_id(message)
    if not message.text or len(message.text.split()) == 1:
        await _begin_wizard(client, user_id, "download")
        return

    msg = (
        f"{_t('Parameter error, please enter according to the reference format')}:\n\n"
        f"1. {_t('Download all messages of common group')}\n"
        "<i>/download https://t.me/fkdhlg 1 0</i>\n\n"
        f"{_t('The private group (channel) link is a random group message link')}\n\n"
        f"2. {_t('The download starts from the N message to the end of the M message')}. "
        f"{_t('When M is 0, it means the last message. The filter is optional')}\n"
        f"<i>/download https://t.me/12000000 N M [filter]</i>\n\n"
    )
    args = message.text.split(maxsplit=4)
    if len(args) < 4:
        await client.send_message(
            user_id, msg, parse_mode=pyrogram.enums.ParseMode.HTML
        )
        return

    try:
        start_offset_id = int(args[2])
        end_offset_id = int(args[3])
    except Exception:
        await client.send_message(
            user_id, msg, parse_mode=pyrogram.enums.ParseMode.HTML
        )
        return

    await _start_range_download(
        client,
        user_id,
        args[1],
        start_offset_id,
        end_offset_id,
        download_filter=args[4] if len(args) > 4 else None,
        reply_to_message_id=getattr(message, "id", None),
    )


async def get_forward_task_node(
    client: pyrogram.Client,
    message: pyrogram.types.Message,
    task_type: TaskType,
    src_chat_link: str,
    dst_chat_link: str,
    offset_id: int = 0,
    end_offset_id: int = 0,
    download_filter: Optional[str] = None,
    reply_comment: bool = False,
):
    """Get task node"""
    user_id = _user_target_id(message)
    reply_to_id = getattr(message, "id", None)
    limit: int = 0

    if end_offset_id:
        if end_offset_id < offset_id:
            await client.send_message(
                user_id,
                f" end_offset_id({end_offset_id}) < start_offset_id({offset_id}),"
                f" end_offset_id {_t('must be greater than')} offset_id",
            )
            return None
        limit = end_offset_id - offset_id + 1

    src_chat_id, _, _ = await parse_link(_bot.client, src_chat_link)
    dst_chat_id, target_msg_id, topic_id = await parse_link(_bot.client, dst_chat_link)
    if not src_chat_id or not dst_chat_id:
        logger.info(f"{src_chat_id} {dst_chat_id}")
        await client.send_message(
            user_id,
            _t("Invalid chat link") + f" {src_chat_id} {dst_chat_id}",
            **_reply_kwargs(reply_to_message_id=reply_to_id),
        )
        return None

    try:
        src_chat = await resolve_chat(_bot.client, src_chat_id)
        dst_chat = await resolve_chat(_bot.client, dst_chat_id)
    except Exception as e:
        await client.send_message(
            user_id,
            f"{_t('Invalid chat link')} <code>{html.escape(str(e))}</code>",
            **_reply_kwargs(
                reply_to_message_id=reply_to_id,
                parse_mode=pyrogram.enums.ParseMode.HTML,
            ),
        )
        logger.exception(f"get chat error: {e}")
        return None

    me = await client.get_me()
    if dst_chat.id == me.id:
        await client.send_message(
            user_id,
            _t("Cannot be forwarded to this bot, will cause an infinite loop"),
            **_reply_kwargs(reply_to_message_id=reply_to_id),
        )
        return None

    if not download_filter:
        download_filter = _bot.download_filter or None
    if download_filter:
        download_filter = replace_date_time(download_filter)
        res, err = (
            _bot._validation_filter.check_filter(  # pylint: disable=protected-access
                download_filter
            )
        )
        if not res:
            await client.send_message(
                user_id, err, **_reply_kwargs(reply_to_message_id=reply_to_id)
            )
            return None

    last_reply_message = await client.send_message(
        user_id,
        "Forwarding message, please wait...",
        **_reply_kwargs(reply_to_message_id=reply_to_id),
    )

    node = TaskNode(
        chat_id=src_chat.id,
        from_user_id=user_id,
        upload_telegram_chat_id=dst_chat.id,
        reply_message_id=last_reply_message.id,
        replay_message=last_reply_message.text,
        has_protected_content=src_chat.has_protected_content,
        download_filter=download_filter,
        limit=limit,
        start_offset_id=offset_id,
        end_offset_id=end_offset_id,
        bot=_bot.bot,
        task_id=_bot.gen_task_id(),
        task_type=task_type,
        topic_id=topic_id,
    )
    node.chat_title = bot_ui.chat_display_name(src_chat, src_chat.id)

    if target_msg_id and reply_comment:
        try:
            node.reply_to_message = await _bot.client.get_discussion_message(
                dst_chat.id, target_msg_id
            )
        except Exception as exc:
            logger.warning(f"Failed to fetch discussion message: {exc}")

    node.upload_user = _bot.client
    if not dst_chat.type is pyrogram.enums.ChatType.BOT:
        has_permission = await check_user_permission(_bot.client, me.id, dst_chat.id)
        if has_permission:
            node.upload_user = _bot.bot

    if node.upload_user is _bot.client:
        await client.edit_message_text(
            user_id,
            last_reply_message.id,
            "Note that the robot may not be in the target group,"
            " use the user account to forward",
        )

    _bot.add_task_node(node)
    return node


async def _execute_forward_node(
    client: pyrogram.Client,
    user_id: Any,
    node: TaskNode,
    offset_id: int,
):
    """Run forwarding loop for an already-created TaskNode."""
    if not node.has_protected_content:
        node.is_running = True
        stopped_or_errored = False
        try:
            async for item in get_chat_history_v2(  # type: ignore
                _bot.client,
                node.chat_id,
                limit=node.limit,
                max_id=node.end_offset_id,
                offset_id=offset_id,
                reverse=True,
                node=node,
            ):
                await forward_normal_content(client, node, item)
                if node.is_stop_transmission:
                    stopped_or_errored = True
                    await client.edit_message_text(
                        user_id, node.reply_message_id, f"{_t('Stop Forward')}"
                    )
                    break
        except Exception as e:
            stopped_or_errored = True
            await client.edit_message_text(
                user_id,
                node.reply_message_id,
                f"⚠️ {_t('Error forwarding message')}: <code>{html.escape(str(e))}</code>",
                parse_mode=pyrogram.enums.ParseMode.HTML,
            )
        finally:
            if not stopped_or_errored:
                await report_bot_status(client, node, immediate_reply=True)
            node.stop_transmission()
    else:
        await forward_msg(node, offset_id)


async def forward_message_impl(
    client: pyrogram.Client, message: pyrogram.types.Message, reply_comment: bool
):
    """Forward message."""
    user_id = _user_target_id(message)

    async def report_error():
        await client.send_message(
            user_id,
            f"{_t('Invalid command format')}. {_t('Please use')} "
            "/forward https://t.me/c/src_chat https://t.me/c/dst_chat "
            f"1 400 [{_t('Filter')}]\n",
        )

    if not message.text:
        await report_error()
        return
    args = message.text.split(maxsplit=5)
    if len(args) < 5:
        await report_error()
        return
    try:
        offset_id = int(args[3])
        end_offset_id = int(args[4])
    except Exception:
        await report_error()
        return

    node = await get_forward_task_node(
        client,
        message,
        TaskType.Forward,
        args[1],
        args[2],
        offset_id,
        end_offset_id,
        args[5] if len(args) > 5 else None,
        reply_comment,
    )
    if node:
        await _execute_forward_node(client, user_id, node, offset_id)


async def forward_messages(client: pyrogram.Client, message: pyrogram.types.Message):
    """Handle /forward with CLI args or launch the guided forward wizard."""
    if not message.text or len(message.text.split()) == 1:
        await _begin_wizard(client, _user_target_id(message), "forward")
        return None
    return await forward_message_impl(client, message, False)


async def forward_normal_content(
    client: pyrogram.Client, node: TaskNode, message: pyrogram.types.Message
):
    """Forward normal content"""
    forward_ret = ForwardStatus.FailedForward
    raw_caption = message.caption
    if raw_caption:
        _bot.app.set_caption_name(node.chat_id, message.media_group_id, raw_caption)
    else:
        raw_caption = _bot.app.get_caption_name(node.chat_id, message.media_group_id)

    if raw_caption and _bot.app.is_match_advertisement(raw_caption):
        forward_ret = ForwardStatus.SkipForward
        if message.media_group_id:
            node.upload_status[message.id] = UploadStatus.SkipUpload
            await proc_cache_forward(_bot.client, node, message, False, _bot.app)
        await report_bot_forward_status(client, node, forward_ret)
        return

    caption = validate_title(raw_caption) if raw_caption else raw_caption
    if node.download_filter:
        meta_data = MetaData()
        set_meta_data(meta_data, message, caption)
        _bot.filter.set_meta_data(meta_data)
        if not _bot.filter.exec(node.download_filter):
            forward_ret = ForwardStatus.SkipForward
            if message.media_group_id:
                node.upload_status[message.id] = UploadStatus.SkipUpload
                await proc_cache_forward(_bot.client, node, message, False, _bot.app)
            await report_bot_forward_status(client, node, forward_ret)
            return

    await upload_telegram_chat_message(
        _bot.client, node.upload_user, _bot.app, node, message
    )


async def forward_msg(node: TaskNode, message_id: int):
    """Forward protected message by downloading then uploading."""
    chat_download_config = ChatDownloadConfig()
    chat_download_config.last_read_message_id = message_id
    chat_download_config.download_filter = node.download_filter  # type: ignore
    try:
        await _bot.download_chat_task(_bot.client, chat_download_config, node)
    except BaseException:
        node.stop_transmission()
        _bot.remove_task_node(node.task_id)
        raise


async def check_new_messages(
    client: pyrogram.Client, chat_id: int, node: TaskNode, last_message_id: int = 0
):
    """Checks for new messages in the chat and forwards them."""
    try:
        if last_message_id == 0:
            async for message in get_chat_history_v2(  # type: ignore
                client, chat_id, limit=1, node=node
            ):
                return message.id

        async for message in get_chat_history_v2(  # type: ignore
            client,
            chat_id,
            limit=100,
            offset_id=last_message_id,
            reverse=True,
            node=node,
        ):
            if message.id > last_message_id:
                if node.is_stop_transmission:
                    return last_message_id
                if not node.has_protected_content:
                    await forward_normal_content(client, node, message)
                    await report_bot_status(client, node, immediate_reply=True)
                else:
                    await _bot.add_download_task(message, node)
                last_message_id = message.id
    except Exception as e:
        logger.exception(f"Error checking new messages in chat {chat_id}: {e}")
    return last_message_id


async def start_message_monitor():
    """Monitors all chats registered for listen_forward every 60 seconds."""
    last_message_ids: dict = {}
    while _bot.is_running:
        try:
            with _bot._get_state_lock():  # pylint: disable=protected-access
                active_items = list(_bot.listen_forward_chat.items())
            active_chat_ids = {cid for cid, _ in active_items}
            for stale_cid in [
                cid for cid in last_message_ids if cid not in active_chat_ids
            ]:
                last_message_ids.pop(stale_cid, None)
            for chat_id, node in active_items:
                if not node.is_running or node.is_stop_transmission:
                    with _bot._get_state_lock():  # pylint: disable=protected-access
                        if _bot.listen_forward_chat.get(chat_id) is node:
                            _bot.listen_forward_chat.pop(chat_id, None)
                    last_message_ids.pop(chat_id, None)
                    continue
                last_id = last_message_ids.get(chat_id, 0)
                new_last_id = await check_new_messages(
                    _bot.client, chat_id, node, last_id
                )
                with _bot._get_state_lock():  # pylint: disable=protected-access
                    still_active = _bot.listen_forward_chat.get(chat_id) is node
                if still_active:
                    last_message_ids[chat_id] = new_last_id
                else:
                    last_message_ids.pop(chat_id, None)
        except Exception as e:
            logger.exception(f"Error in message monitor: {e}")
        await asyncio.sleep(60)


def _register_listen_node(node: TaskNode):
    """Persist ListenForward rule into SQLite subscriptions and wake scheduler."""
    with _bot._get_state_lock():  # pylint: disable=protected-access
        if node.chat_id in _bot.listen_forward_chat:
            existing_node = _bot.listen_forward_chat[node.chat_id]
            existing_node.stop_transmission()
            _bot.remove_task_node(existing_node.task_id)

        node.is_running = True
        _bot.listen_forward_chat[node.chat_id] = node

    scheduler = getattr(_bot.app, "scheduler", None)
    if scheduler is not None and node.upload_telegram_chat_id is not None:
        try:
            subscriptions.upsert_listen_subscription(
                chat_id=node.chat_id,
                chat_title=getattr(node, "chat_title", "") or str(node.chat_id),
                upload_telegram_chat_id=node.upload_telegram_chat_id,
                target_topic_id=int(getattr(node, "topic_id", 0) or 0),
                has_protected_content=bool(
                    getattr(node, "has_protected_content", False)
                ),
                custom_filter=str(getattr(node, "download_filter", "") or ""),
            )
            with _bot._get_state_lock():  # pylint: disable=protected-access
                if _bot.listen_forward_chat.get(node.chat_id) is node:
                    _bot.listen_forward_chat.pop(node.chat_id, None)
            _bot.remove_task_node(node.task_id)
            scheduler.wake()
            return
        except Exception as exc:
            logger.warning(
                f"Failed to persist listen rule, using monitor fallback: {exc}"
            )

    if (
        not hasattr(_bot, "monitor_task")
        or _bot.monitor_task is None
        or (
            hasattr(_bot.monitor_task, "done")
            and callable(_bot.monitor_task.done)
            and _bot.monitor_task.done()
        )
    ):
        _bot.monitor_task = _bot.app.loop.create_task(start_message_monitor())


async def set_listen_forward_msg(
    client: pyrogram.Client, message: pyrogram.types.Message
):
    """Handle /listen_forward with CLI args or launch the guided wizard."""
    user_id = _user_target_id(message)
    if not message.text or len(message.text.split()) == 1:
        await _begin_wizard(client, user_id, "listen")
        return

    args = message.text.split(maxsplit=3)
    if len(args) < 3:
        await client.send_message(
            user_id,
            f"{_t('Invalid command format')}. {_t('Please use')} /listen_forward "
            f"https://t.me/c/src_chat https://t.me/c/dst_chat [{_t('Filter')}]\n",
        )
        return

    node = await get_forward_task_node(
        client,
        message,
        TaskType.ListenForward,
        args[1],
        args[2],
        download_filter=args[3] if len(args) > 3 else None,
    )
    if node:
        _register_listen_node(node)


def _wizard_deps() -> bot_wizard.WizardDeps:
    """Assemble live module callbacks for bot_wizard."""
    return bot_wizard.WizardDeps(
        bot=_bot,
        edit_or_send=_edit_or_send,
        main_menu=_main_menu,
        status_card=_status_card,
        stop_categories=_stop_categories,
        user_target_id=_user_target_id,
        callback_user_id=_callback_user_id,
        callback_chat_id=_callback_chat_id,
        direct_download=direct_download,
        send_link_info=_send_link_info,
        start_range_download=_start_range_download,
        get_forward_task_node=get_forward_task_node,
        execute_forward_node=_execute_forward_node,
        register_listen_node=_register_listen_node,
        retry_call=retry,
    )


async def _begin_wizard(
    client: pyrogram.Client,
    user_id: Any,
    mode: str,
    *,
    state_key: Any = None,
    src_link: Optional[str] = None,
    src_title: str = "",
    query: Any = None,
):
    """Delegate wizard startup to module.bot_wizard."""
    return await bot_wizard.begin_wizard(
        _wizard_deps(),
        client,
        user_id,
        mode,
        state_key=state_key,
        src_link=src_link,
        src_title=src_title,
        query=query,
    )


async def _resolve_latest_range(chat_id_or_link: str, count: int) -> Tuple[int, int]:
    """Delegate latest-range resolution to module.bot_wizard."""
    return await bot_wizard.resolve_latest_range(_wizard_deps(), chat_id_or_link, count)


async def handle_wizard_input(client: pyrogram.Client, message: pyrogram.types.Message):
    """Delegate wizard text input handling to module.bot_wizard."""
    return await bot_wizard.handle_wizard_input(_wizard_deps(), client, message)


async def _dispatch_wizard_input(
    client: pyrogram.Client, message: pyrogram.types.Message
):
    """Run wizard text handler in group -1 and stop propagation when consumed."""
    consumed = await handle_wizard_input(client, message)
    if consumed:
        raise pyrogram.StopPropagation


async def stop(client: pyrogram.Client, message: pyrogram.types.Message):
    """Display interactive stop category menu with active task counts."""
    text, keyboard = _stop_categories()
    await client.send_message(
        message.chat.id,
        text,
        parse_mode=pyrogram.enums.ParseMode.HTML,
        reply_markup=keyboard,
    )


async def stop_task(
    client: pyrogram.Client,
    query: pyrogram.types.CallbackQuery,
    queryHandler: str,
    task_type: TaskType,
):
    """Delegate legacy/descriptive stop task picker to module.bot_wizard."""
    return await bot_wizard.handle_stop_task(
        _wizard_deps(),
        client,
        query,
        queryHandler,
        task_type,
        _decode_callback_data(query.data),
    )


async def _handle_link_callback(
    client: pyrogram.Client, query: pyrogram.types.CallbackQuery, data: str
):
    """Delegate link callback handling to module.bot_wizard."""
    return await bot_wizard.handle_link_callback(_wizard_deps(), client, query, data)


async def _handle_wizard_callback(
    client: pyrogram.Client, query: pyrogram.types.CallbackQuery, data: str
):
    """Delegate wizard callback handling to module.bot_wizard."""
    return await bot_wizard.handle_wizard_callback(_wizard_deps(), client, query, data)


async def _handle_control_or_menu(
    client: pyrogram.Client,
    query: pyrogram.types.CallbackQuery,
    data: str,
    target_id: Any,
) -> bool:
    """Delegate menu/control/filter/task/listen callbacks to module.bot_wizard."""
    return await bot_wizard.handle_control_or_menu(
        _wizard_deps(), client, query, data, target_id
    )


async def _answer_query(query: Any, text: str = "") -> None:
    """Safely answer a Telegram callback query with an optional toast message."""
    if hasattr(query, "answer") and callable(query.answer):
        if text:
            await query.answer(text)
        else:
            await query.answer()


async def on_query_handler(
    client: pyrogram.Client, query: pyrogram.types.CallbackQuery
):
    """Unified callback dispatcher for menus, tasks, links, wizards, filters, and legacy stop."""
    data = _decode_callback_data(query.data)
    target_id = _callback_chat_id(query)

    if data.startswith("task:refresh:"):
        node = None
        try:
            node = _bot.task_node.get(int(data.split(":", 2)[2]))
        except ValueError:
            node = None
        if node is None:
            await _answer_query(query, _t("No Task"))
            return
        await _answer_query(query)
        await report_bot_status(client, node, immediate_reply=True)
        return

    await _answer_query(query)

    if await _handle_control_or_menu(client, query, data, target_id):
        return
    if await bot_sync.handle_hub_callback(
        _bot, client, query, data, target_id, _edit_or_send
    ):
        return
    if await bot_sync.dm_intake.handle_callback(_bot, client, query, data):
        return
    if await bot_sync.handle_sync_callback(
        _bot, client, query, data, target_id, _edit_or_send
    ):
        return
    if data.startswith("link:"):
        await _handle_link_callback(client, query, data)
        return
    if data.startswith("wiz:"):
        await _handle_wizard_callback(client, query, data)
        return

    for it in QueryHandler:
        queryHandler = QueryHandlerStr.get_str(it.value)
        if data == queryHandler or data.startswith(f"{queryHandler} "):
            await stop_task(client, query, queryHandler, TaskType(it.value))
            break


async def pull_command(client: pyrogram.Client, message: pyrogram.types.Message):
    """Handle /pull batch history pull by date range or hashtag."""
    return await bot_sync.handle_pull_command(
        _bot, client, message, _user_target_id(message)
    )


async def sub_command(client: pyrogram.Client, message: pyrogram.types.Message):
    """Handle /sub persistent subscription management."""
    return await bot_sync.handle_sub_command(
        _bot, client, message, _user_target_id(message)
    )


async def forward_to_comments(client: pyrogram.Client, message: pyrogram.types.Message):
    """Forwards specified media to a designated comment section."""
    return await forward_message_impl(client, message, True)
