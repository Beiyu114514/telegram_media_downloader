"""Pure UI builders and format helpers for the Telegram downloader bot."""

import html
from typing import Any, List, Optional, Tuple

from pyrogram import types
from pyrogram.types import InlineKeyboardButton, InlineKeyboardMarkup

import utils
from module.app import TaskType
from module.language import _t
from utils.format import format_byte

# pylint: disable=C0301

FILTER_PRESETS: List[Tuple[str, str, str]] = [
    ("video", "Video Only", "media_type == 'video'"),
    ("photo", "Photo Only", "media_type == 'photo'"),
    ("audio", "Audio Only", "media_type == 'audio'"),
    ("document", "Document Only", "media_type == 'document'"),
    ("size10m", "Size >= 10MB", "media_file_size >= 10485760"),
]


def chat_display_name(entity: Any, fallback: Any = "") -> str:
    """Extract a readable display name from a Telegram chat/user object."""
    if entity is None:
        return str(fallback or "")
    title = getattr(entity, "title", None)
    if title:
        return str(title)
    parts = [
        str(p)
        for p in (
            getattr(entity, "first_name", None),
            getattr(entity, "last_name", None),
        )
        if p
    ]
    if parts:
        return " ".join(parts)
    username = getattr(entity, "username", None)
    if username:
        return f"@{username}"
    return str(getattr(entity, "id", fallback or ""))


def clip_label(text: str, max_len: int = 24) -> str:
    """Trim button labels cleanly so Telegram keyboards stay compact."""
    cleaned = " ".join(str(text).split())
    if len(cleaned) <= max_len:
        return cleaned
    return cleaned[: max_len - 1] + "…"


def parse_range_text(text: str) -> Optional[Tuple[int, int]]:
    """Parse user-entered message range like '1 0', '10-200', or '42'."""
    cleaned = text.strip().replace("->", " ").replace("→", " ").replace("-", " ")
    parts = [p for p in cleaned.split() if p]
    if len(parts) == 1:
        try:
            msg_id = int(parts[0])
        except ValueError:
            return None
        if msg_id < 0:
            return None
        return (1, 0) if msg_id == 0 else (msg_id, msg_id)
    if len(parts) == 2:
        try:
            start_id = int(parts[0])
            end_id = int(parts[1])
        except ValueError:
            return None
        if start_id < 0 or end_id < 0:
            return None
        if end_id != 0 and end_id < start_id:
            return None
        return start_id, end_id
    return None


def bot_commands() -> List[types.BotCommand]:
    """Build the localized Telegram slash-command menu."""
    return [
        types.BotCommand("start", _t("Control Center")),
        types.BotCommand("status", _t("Show live status dashboard")),
        types.BotCommand(
            "download",
            _t(
                "To download the video, use the method to directly enter /download to view"
            ),
        ),
        types.BotCommand(
            "forward",
            _t("Forward video, use the method to directly enter /forward to view"),
        ),
        types.BotCommand(
            "listen_forward",
            _t(
                "Listen forward, use the method to directly enter /listen_forward to view"
            ),
        ),
        types.BotCommand(
            "forward_to_comments",
            _t("Forward a specific media to a comment section"),
        ),
        types.BotCommand(
            "add_filter",
            _t(
                "Add download filter, use the method to directly enter /add_filter to view"
            ),
        ),
        types.BotCommand("pause", _t("Pause all downloads globally")),
        types.BotCommand("resume", _t("Resume all downloads globally")),
        types.BotCommand("pull", _t("Batch pull history by date or hashtag")),
        types.BotCommand("sub", _t("Manage persistent Cron subscriptions")),
        types.BotCommand("stop", _t("Stop bot download or forward")),
        types.BotCommand("set_language", _t("Set language")),
        types.BotCommand("get_info", _t("Get group and user info from message link")),
        types.BotCommand("cancel", _t("Cancel active wizard")),
        types.BotCommand("help", _t("Help")),
    ]


def cancel_kb() -> InlineKeyboardMarkup:
    """Build a single-button Cancel inline keyboard."""
    return InlineKeyboardMarkup(
        [[InlineKeyboardButton(f"✖️ {_t('Cancel')}", callback_data="wiz:cancel")]]
    )


def range_kb() -> InlineKeyboardMarkup:
    """Build quick range presets for the download/forward wizard."""
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(_t("All (1 → 0)"), callback_data="wiz:range:1:0"),
                InlineKeyboardButton(
                    _t("Latest 50"), callback_data="wiz:range:latest:50"
                ),
            ],
            [
                InlineKeyboardButton(
                    _t("Latest 200"), callback_data="wiz:range:latest:200"
                ),
                InlineKeyboardButton(
                    f"✏️ {_t('Custom N M')}", callback_data="wiz:range:custom"
                ),
            ],
            [InlineKeyboardButton(f"✖️ {_t('Cancel')}", callback_data="wiz:cancel")],
        ]
    )


def wizard_filter_kb() -> InlineKeyboardMarkup:
    """Build filter preset buttons for the guided wizard."""
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(
                    f"⏭ {_t('Skip Filter')}", callback_data="wiz:filter:skip"
                ),
                InlineKeyboardButton(
                    _t("Video Only"), callback_data="wiz:filter:video"
                ),
            ],
            [
                InlineKeyboardButton(
                    _t("Photo Only"), callback_data="wiz:filter:photo"
                ),
                InlineKeyboardButton(
                    f"✏️ {_t('Custom Filter')}", callback_data="wiz:filter:custom"
                ),
            ],
            [InlineKeyboardButton(f"✖️ {_t('Cancel')}", callback_data="wiz:cancel")],
        ]
    )


def build_main_menu_payload(
    *,
    is_paused: bool,
    total_speed: int,
    active_count: int,
    listen_count: int,
    download_filter: str,
) -> Tuple[str, InlineKeyboardMarkup]:
    """Build the Control Center HTML card and inline keyboard."""
    state_label = f"⏸ {_t('Paused')}" if is_paused else f"🟢 {_t('Running')}"
    filter_text = html.escape(download_filter) if download_filter else _t("None")
    speed_text = "0 B/s" if is_paused else f"{format_byte(max(total_speed, 0))}/s"

    text = (
        f"🤖 <b>{_t('Telegram Media Downloader')}</b>  <code>v{html.escape(utils.__version__)}</code>\n"
        f"{_t('Control Center')}\n\n"
        f"• {_t('Status')}: <b>{state_label}</b>\n"
        f"• {_t('Speed')}: <code>{speed_text}</code>\n"
        f"• {_t('Active Tasks')}: <b>{active_count}</b>  ·  "
        f"{_t('Monitor Rules')}: <b>{listen_count}</b>\n"
        f"• {_t('Current Filter')}: <code>{filter_text}</code>\n\n"
        f"<i>{_t('Direct download, directly forward the message to your robot')}</i>"
    )

    toggle_btn = (
        InlineKeyboardButton(f"▶️ {_t('Global Resume')}", callback_data="ctrl:resume")
        if is_paused
        else InlineKeyboardButton(f"⏸ {_t('Global Pause')}", callback_data="ctrl:pause")
    )

    keyboard = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(
                    f"📊 {_t('Active Tasks')} ({active_count})",
                    callback_data="menu:status",
                ),
                InlineKeyboardButton(
                    f"📥 {_t('New Download')}", callback_data="wiz:start:download"
                ),
            ],
            [
                InlineKeyboardButton(
                    f"↪️ {_t('Forward')}", callback_data="wiz:start:forward"
                ),
                InlineKeyboardButton(
                    f"📡 {_t('Monitor Rules')} ({listen_count})",
                    callback_data="menu:listen",
                ),
            ],
            [
                InlineKeyboardButton(
                    f"🔍 {_t('Filter Rules')}", callback_data="menu:filter"
                ),
                toggle_btn,
            ],
            [
                InlineKeyboardButton(f"🌐 {_t('Language')}", callback_data="menu:lang"),
                InlineKeyboardButton(f"⏹ {_t('Stop')}", callback_data="menu:stop"),
            ],
            [
                InlineKeyboardButton(f"❓ {_t('Help')}", callback_data="menu:help"),
                InlineKeyboardButton(f"🔄 {_t('Refresh')}", callback_data="menu:home"),
            ],
        ]
    )
    return text, keyboard


def build_help_payload() -> Tuple[str, InlineKeyboardMarkup]:
    """Build the command reference card with quick menu links."""
    text = (
        f"❓ <b>{_t('Telegram Media Downloader')}</b> · <code>v{html.escape(utils.__version__)}</code>\n\n"
        f"<b>{_t('Available commands:')}</b>\n"
        f"• <code>/start</code> · <code>/help</code> — {_t('Control Center')}\n"
        f"• <code>/status</code> — {_t('Show live status dashboard')}\n"
        f"• <code>/download</code> [url N M filter] — {_t('Download messages')}\n"
        f"• <code>/pull</code> url [--from --to --tag --type --ad] — {_t('Batch pull history by date or hashtag')}\n"
        f"• <code>/sub</code> [list|add|run|pause|resume|del] — {_t('Manage persistent Cron subscriptions')}\n"
        f"• <code>/forward</code> [src dst N M filter] — {_t('Forward messages')}\n"
        f"• <code>/listen_forward</code> [src dst filter] — {_t('Listen for forwarded messages')}\n"
        f"• <code>/forward_to_comments</code> src dst N M — {_t('Forward a specific media to a comment section')}\n"
        f"• <code>/add_filter</code> [expr] — {_t('Global download filter')}\n"
        f"• <code>/pause</code> · <code>/resume</code> — {_t('Global Pause')} / {_t('Global Resume')}\n"
        f"• <code>/stop</code> — {_t('Stop bot download or forward')}\n"
        f"• <code>/set_language</code> [en/zh/ru/ua] — {_t('Set language')}\n"
        f"• <code>/get_info</code> url — {_t('Get group and user info from message link')}\n"
        f"• <code>/cancel</code> — {_t('Cancel active wizard')}\n\n"
        f"{_t('**Note**: 1 means the start of the entire chat')}, "
        f"{_t('0 means the end of the entire chat')}\n"
        f"<code>[ ]</code> {_t('means optional, not required')}"
    )
    keyboard = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(
                    f"🏠 {_t('Main Menu')}", callback_data="menu:home"
                ),
                InlineKeyboardButton(
                    f"📊 {_t('Active Tasks')}", callback_data="menu:status"
                ),
            ],
            [
                InlineKeyboardButton(
                    "GitHub",
                    url="https://github.com/Beiyu114514/telegram_media_downloader",
                ),
                InlineKeyboardButton(
                    "Issues",
                    url="https://github.com/Beiyu114514/telegram_media_downloader/issues",
                ),
            ],
        ]
    )
    return text, keyboard


def build_status_payload(
    *,
    is_paused: bool,
    total_speed: int,
    active_tasks: List[dict],
) -> Tuple[str, InlineKeyboardMarkup]:
    """Build the live status dashboard showing active tasks and global controls."""
    state_label = f"⏸ {_t('Paused')}" if is_paused else f"🟢 {_t('Running')}"
    speed_text = "0 B/s" if is_paused else f"{format_byte(max(total_speed, 0))}/s"

    lines = [
        f"📊 <b>{_t('Active Tasks')}</b> · {state_label}",
        f"{_t('Speed')}: <code>{speed_text}</code> · {_t('Active')}: <b>{len(active_tasks)}</b>",
        "",
    ]

    buttons: List[List[InlineKeyboardButton]] = []
    if not active_tasks:
        lines.append(f"<i>{_t('No Active Tasks')}</i>")
    else:
        for item in active_tasks[:8]:
            icon = {"Download": "📥", "Forward": "↪️", "ListenForward": "📡"}.get(
                item["task_type"], "📥"
            )
            title = html.escape(clip_label(item["chat_title"], 28))
            progress_info = (
                f"{item['success_forward_task']}/{item['total_forward_task']}"
                if item["task_type"] in ("Forward", "ListenForward")
                else f"{item['success_download_task']}/{item['total_task'] or item['total_download_task']}"
            )
            lines.append(
                f"{icon} <b>#{item['task_id']}</b> {title}\n"
                f"   <code>{progress_info}</code> · <code>{format_byte(item['total_download_byte'])}</code>"
                f" · ❌ {item['failed_download_task']} · ⏩ {item['skip_download_task']}"
            )
            buttons.append(
                [
                    InlineKeyboardButton(
                        f"⏹ #{item['task_id']} · {clip_label(item['chat_title'], 16)}",
                        callback_data=f"task:stop:{item['task_id']}",
                    )
                ]
            )
        if len(active_tasks) > 8:
            lines.append(f"<i>… {_t('and more')} {len(active_tasks) - 8}</i>")

    toggle_btn = (
        InlineKeyboardButton(f"▶️ {_t('Global Resume')}", callback_data="ctrl:resume")
        if is_paused
        else InlineKeyboardButton(f"⏸ {_t('Global Pause')}", callback_data="ctrl:pause")
    )
    control_row = [toggle_btn]
    if active_tasks:
        control_row.append(
            InlineKeyboardButton(f"⏹ {_t('Stop All')}", callback_data="task:stop:all")
        )
    buttons.append(control_row)
    buttons.append(
        [
            InlineKeyboardButton(f"🔄 {_t('Refresh')}", callback_data="menu:status"),
            InlineKeyboardButton(f"🏠 {_t('Main Menu')}", callback_data="menu:home"),
        ]
    )
    return "\n".join(lines), InlineKeyboardMarkup(buttons)


def build_listen_payload(rules: List[dict]) -> Tuple[str, InlineKeyboardMarkup]:
    """Build the active listen_forward rules management card."""
    lines = [f"📡 <b>{_t('Monitor Rules')}</b> ({len(rules)})", ""]
    buttons: List[List[InlineKeyboardButton]] = []

    if not rules:
        lines.append(f"<i>{_t('No Listen Rules')}</i>")
    else:
        for rule in rules[:10]:
            src_label = html.escape(clip_label(rule["chat_title"], 24))
            dst_label = html.escape(clip_label(rule["upload_telegram_chat_id"], 18))
            lines.append(
                f"• <b>{src_label}</b> → <code>{dst_label}</code>\n"
                f"  {_t('Forward')}: <code>{rule['forwarded_count']}</code>"
                + (
                    f" · <code>{html.escape(clip_label(rule['download_filter'], 32))}</code>"
                    if rule["download_filter"]
                    else ""
                )
            )
            cb_stop = f"listen:stop:{rule['chat_id']}"
            if len(cb_stop.encode("utf-8")) <= 64:
                buttons.append(
                    [
                        InlineKeyboardButton(
                            f"⏹ {clip_label(rule['chat_title'], 20)}",
                            callback_data=cb_stop,
                        )
                    ]
                )

    action_row = [
        InlineKeyboardButton(f"➕ {_t('Add Rule')}", callback_data="wiz:start:listen")
    ]
    if rules:
        action_row.append(
            InlineKeyboardButton(f"⏹ {_t('Stop All')}", callback_data="listen:stop_all")
        )
    buttons.append(action_row)
    buttons.append(
        [
            InlineKeyboardButton(f"🔄 {_t('Refresh')}", callback_data="menu:listen"),
            InlineKeyboardButton(f"🏠 {_t('Main Menu')}", callback_data="menu:home"),
        ]
    )
    return "\n".join(lines), InlineKeyboardMarkup(buttons)


def _truncate_html_card(lines: List[str], limit: int = 4000) -> str:
    """Join card lines and trim whole trailing lines under Telegram's UTF-16 cap."""
    text = "\n".join(lines)
    if len(text.encode("utf-16-le")) // 2 <= limit:
        return text
    trimmed = list(lines)
    while len(trimmed) > 3 and len("\n".join(trimmed).encode("utf-16-le")) // 2 > limit:
        trimmed.pop()
    return "\n".join(trimmed) + "\n…"


def build_link_info_payload(
    *,
    entity: Any,
    chat_id: Any,
    title: str,
    token: str,
    message_id: Optional[int] = None,
    topic_id: Optional[int] = None,
    meta_items: Optional[dict] = None,
) -> Tuple[str, InlineKeyboardMarkup]:
    """Build the formatted HTML metadata card for /get_info and link:info."""
    lines = [
        f"ℹ️ <b>{_t('Group/Channel')}</b>",
        f"• <b>{_t('id')}</b>: <code>{html.escape(str(getattr(entity, 'id', chat_id)))}</code>",
    ]
    if title:
        lines.append(f"• <b>Title</b>: {html.escape(title)}")
    first_name = getattr(entity, "first_name", None)
    last_name = getattr(entity, "last_name", None)
    username = getattr(entity, "username", None)
    if first_name is not None:
        lines.append(f"• <b>{_t('first name')}</b>: {html.escape(str(first_name))}")
    if last_name is not None:
        lines.append(f"• <b>{_t('last name')}</b>: {html.escape(str(last_name))}")
    if username is not None:
        lines.append(f"• <b>{_t('name')}</b>: @{html.escape(str(username))}")
    if topic_id:
        lines.append(f"• <b>topic_id</b>: <code>{topic_id}</code>")

    if message_id and meta_items:
        lines.append("")
        lines.append(f"📨 <b>{_t('Message')}</b> <code>#{message_id}</code>")
        for key, value in meta_items.items():
            key_text = clip_label(str(key), 80)
            value_text = clip_label(str(value or ""), 240)
            lines.append(
                f"• <code>{html.escape(key_text)}</code>: {html.escape(value_text)}"
            )

    buttons: List[List[InlineKeyboardButton]] = []
    if message_id:
        buttons.append(
            [
                InlineKeyboardButton(
                    f"⬇️ {_t('Download This Message')}",
                    callback_data=f"link:dl:{token}",
                )
            ]
        )
    buttons.append(
        [
            InlineKeyboardButton(
                f"📦 {_t('Download Range')}", callback_data=f"link:range:{token}"
            ),
            InlineKeyboardButton(f"🏠 {_t('Main Menu')}", callback_data="menu:home"),
        ]
    )
    return _truncate_html_card(lines), InlineKeyboardMarkup(buttons)


def build_filter_payload(download_filter: str) -> Tuple[str, InlineKeyboardMarkup]:
    """Build the interactive global filter selector card."""
    current = (
        f"<code>{html.escape(download_filter)}</code>"
        if download_filter
        else f"<i>{_t('None')}</i>"
    )
    text = (
        f"🔍 <b>{_t('Filter Rules')}</b>\n\n"
        f"{_t('Current Filter')}: {current}\n\n"
        f"{_t('Please select:')}"
    )
    buttons: List[List[InlineKeyboardButton]] = []
    row: List[InlineKeyboardButton] = []
    for preset_id, label_key, _ in FILTER_PRESETS:
        row.append(
            InlineKeyboardButton(_t(label_key), callback_data=f"filter:set:{preset_id}")
        )
        if len(row) == 2:
            buttons.append(row)
            row = []
    if row:
        buttons.append(row)
    buttons.append(
        [
            InlineKeyboardButton(
                f"✏️ {_t('Custom Filter')}", callback_data="filter:custom"
            ),
            InlineKeyboardButton(
                f"🗑 {_t('Clear Filter')}", callback_data="filter:clear"
            ),
        ]
    )
    buttons.append(
        [InlineKeyboardButton(f"🏠 {_t('Main Menu')}", callback_data="menu:home")]
    )
    return text, InlineKeyboardMarkup(buttons)


def build_language_payload() -> Tuple[str, InlineKeyboardMarkup]:
    """Build the 2x2 inline language picker."""
    text = f"🌐 <b>{_t('Language')}</b>\n\n{_t('Choose a language:')}"
    keyboard = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("🇺🇸 English", callback_data="lang:EN"),
                InlineKeyboardButton("🇨🇳 简体中文", callback_data="lang:ZH"),
            ],
            [
                InlineKeyboardButton("🇷🇺 Русский", callback_data="lang:RU"),
                InlineKeyboardButton("🇺🇦 Українська", callback_data="lang:UA"),
            ],
            [InlineKeyboardButton(f"🏠 {_t('Main Menu')}", callback_data="menu:home")],
        ]
    )
    return text, keyboard


def build_stop_category_payload(
    counts: dict,
) -> Tuple[str, InlineKeyboardMarkup]:
    """Build the /stop category keyboard preserving legacy callback names."""
    text = f"⏹ <b>{_t('Stop')}</b>\n\n{_t('Please select:')}"
    keyboard = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(
                    f"📥 {_t('Stop Download')} ({counts.get(TaskType.Download, 0)})",
                    callback_data="stop_download",
                ),
                InlineKeyboardButton(
                    f"↪️ {_t('Stop Forward')} ({counts.get(TaskType.Forward, 0)})",
                    callback_data="stop_forward",
                ),
            ],
            [
                InlineKeyboardButton(
                    f"📡 {_t('Stop Listen Forward')} ({counts.get(TaskType.ListenForward, 0)})",
                    callback_data="stop_listen_forward",
                )
            ],
            [InlineKeyboardButton(f"🏠 {_t('Main Menu')}", callback_data="menu:home")],
        ]
    )
    return text, keyboard


def build_link_card_payload(
    url: str,
    title: str,
    token: str,
    message_id: Optional[int] = None,
    topic_id: Optional[int] = None,
) -> Tuple[str, InlineKeyboardMarkup]:
    """Build the Quick Action Card for a Telegram message or channel link."""
    card_lines = [
        f"🔗 <b>{_t('Quick Actions')}</b>",
        f"💬 <b>{html.escape(title)}</b>",
    ]
    if message_id:
        card_lines.append(f"🔢 {_t('Message ID')}: <code>#{message_id}</code>")
    if topic_id:
        card_lines.append(f"🧵 topic_id: <code>{topic_id}</code>")
    card_lines.append(f"<code>{html.escape(url)}</code>")

    buttons: List[List[InlineKeyboardButton]] = []
    if message_id:
        buttons.append(
            [
                InlineKeyboardButton(
                    f"⬇️ {_t('Download This Message')}",
                    callback_data=f"link:dl:{token}",
                ),
                InlineKeyboardButton(
                    f"📦 {_t('Download Range')}",
                    callback_data=f"link:range:{token}",
                ),
            ]
        )
    else:
        buttons.append(
            [
                InlineKeyboardButton(
                    f"⬇️ {_t('Download All')}", callback_data=f"link:all:{token}"
                ),
                InlineKeyboardButton(
                    f"📦 {_t('Download Range')}", callback_data=f"link:range:{token}"
                ),
            ]
        )
    buttons.append(
        [
            InlineKeyboardButton(
                f"↪️ {_t('Forward This Chat')}", callback_data=f"link:fwd:{token}"
            ),
            InlineKeyboardButton(
                f"📡 {_t('Listen This Chat')}", callback_data=f"link:listen:{token}"
            ),
        ]
    )
    buttons.append(
        [
            InlineKeyboardButton(
                f"ℹ️ {_t('Inspect Info')}", callback_data=f"link:info:{token}"
            ),
            InlineKeyboardButton(f"✖️ {_t('Cancel')}", callback_data="wiz:cancel"),
        ]
    )
    return "\n".join(card_lines), InlineKeyboardMarkup(buttons)


def build_wizard_confirm_payload(
    state: dict, default_filter: str
) -> Tuple[str, InlineKeyboardMarkup]:
    """Build the final confirmation summary card for a guided wizard."""
    mode = state.get("mode", "download")
    src_label = html.escape(str(state.get("src_title") or state.get("src", "")))
    filter_expr = state.get("filter") or default_filter or ""
    filter_label = (
        f"<code>{html.escape(filter_expr)}</code>" if filter_expr else _t("None")
    )

    lines = [f"<b>{_t('Start Task')}?</b>", ""]
    if mode == "download":
        lines.append(f"• {_t('Mode')}: 📥 {_t('Download')}")
        lines.append(f"• {_t('Source')}: {src_label}")
        end_id = state.get("end", 0)
        lines.append(
            f"• {_t('Range')}: <code>{state.get('start', 1)} → {end_id if end_id else '∞'}</code>"
        )
    elif mode == "forward":
        lines.append(f"• {_t('Mode')}: ↪️ {_t('Forward')}")
        lines.append(f"• {_t('Source')}: {src_label}")
        lines.append(
            f"• {_t('Target')}: <code>{html.escape(str(state.get('dst', '')))}</code>"
        )
        end_id = state.get("end", 0)
        lines.append(
            f"• {_t('Range')}: <code>{state.get('start', 1)} → {end_id if end_id else '∞'}</code>"
        )
    else:
        lines.append(f"• {_t('Mode')}: 📡 {_t('ListenForward')}")
        lines.append(f"• {_t('Source')}: {src_label}")
        lines.append(
            f"• {_t('Target')}: <code>{html.escape(str(state.get('dst', '')))}</code>"
        )

    lines.append(f"• {_t('Filter')}: {filter_label}")
    keyboard = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(
                    f"✅ {_t('Start Task')}", callback_data="wiz:confirm"
                ),
                InlineKeyboardButton(f"✖️ {_t('Cancel')}", callback_data="wiz:cancel"),
            ]
        ]
    )
    return "\n".join(lines), keyboard
