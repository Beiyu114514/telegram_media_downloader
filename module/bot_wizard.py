"""Guided multi-step wizard FSM and link quick-action callback handlers."""

import html
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Optional, Tuple, cast

import pyrogram
from pyrogram.types import InlineKeyboardButton, InlineKeyboardMarkup

from module import bot_ui
from module.app import TaskType
from module.get_chat_history_v2 import get_chat_history_v2
from module.language import _t
from module.pyrogram_extension import parse_link, resolve_chat
from utils.format import replace_date_time

# pylint: disable=C0301, R0911, R0912, R0913, R0914, R0915, W0212


@dataclass
class WizardDeps:  # pylint: disable=R0902
    """Injected hooks from module.bot to avoid circular imports."""

    bot: Any
    edit_or_send: Callable[..., Awaitable[Any]]
    main_menu: Callable[[], Tuple[str, InlineKeyboardMarkup]]
    status_card: Callable[[], Tuple[str, InlineKeyboardMarkup]]
    stop_categories: Callable[[], Tuple[str, InlineKeyboardMarkup]]
    user_target_id: Callable[[Any], Any]
    callback_user_id: Callable[[Any], Any]
    callback_chat_id: Callable[[Any], Any]
    direct_download: Callable[..., Awaitable[Any]]
    send_link_info: Callable[..., Awaitable[Any]]
    start_range_download: Callable[..., Awaitable[Any]]
    get_forward_task_node: Callable[..., Awaitable[Any]]
    execute_forward_node: Callable[..., Awaitable[Any]]
    register_listen_node: Callable[[Any], None]
    retry_call: Callable[..., Awaitable[Any]]


async def begin_wizard(
    deps: WizardDeps,
    client: pyrogram.Client,
    user_id: Any,
    mode: str,
    *,
    state_key: Any = None,
    src_link: Optional[str] = None,
    src_title: str = "",
    query: Any = None,
):
    """Start or advance a guided download/forward/listen wizard."""
    owner_key = user_id if state_key is None else state_key
    state: dict = {"mode": mode}
    if src_link:
        state["src"] = src_link
        state["src_title"] = src_title or src_link
        if mode == "download":
            state["step"] = "range"
            deps.bot.set_user_state(owner_key, state)
            await deps.edit_or_send(
                client,
                user_id,
                f"📥 <b>{_t('New Download')}</b> (1/2)\n"
                f"💬 {html.escape(state['src_title'])}\n\n{_t('Please select:')}",
                reply_markup=bot_ui.range_kb(),
                query=query,
            )
            return
        state["step"] = "dst"
        deps.bot.set_user_state(owner_key, state)
        title_key = "Forward" if mode == "forward" else "Monitor Rules"
        await deps.edit_or_send(
            client,
            user_id,
            f"↪️ <b>{_t(title_key)}</b> (1/3)\n"
            f"{_t('Source')}: {html.escape(state['src_title'])}\n\n"
            f"{_t('Send destination link (<code>https://t.me/...</code>, <code>@username</code>, or numeric ID):')}",
            reply_markup=bot_ui.cancel_kb(),
            query=query,
        )
        return

    state["step"] = "src"
    deps.bot.set_user_state(owner_key, state)
    title_map = {
        "download": f"📥 <b>{_t('New Download')}</b>",
        "forward": f"↪️ <b>{_t('Forward')}</b>",
        "listen": f"📡 <b>{_t('Monitor Rules')}</b>",
    }
    await deps.edit_or_send(
        client,
        user_id,
        f"{title_map.get(mode, '')}\n\n"
        f"{_t('Send source channel/group link (<code>https://t.me/...</code>, <code>@username</code>, or numeric ID):')}",
        reply_markup=bot_ui.cancel_kb(),
        query=query,
    )


async def resolve_latest_range(
    deps: WizardDeps, chat_id_or_link: str, count: int
) -> Tuple[int, int]:
    """Compute (start_id, end_id) for the latest `count` messages in a chat."""
    latest_id = 0
    chat_id, _, _ = await parse_link(deps.bot.client, chat_id_or_link)
    if chat_id:
        resolved_id = chat_id
        try:
            entity = await resolve_chat(deps.bot.client, chat_id)
            if getattr(entity, "id", None) is not None:
                resolved_id = entity.id
        except Exception:  # pylint: disable=broad-except
            pass
        async for msg in get_chat_history_v2(deps.bot.client, resolved_id, limit=1):  # type: ignore
            latest_id = int(getattr(msg, "id", 0) or 0)
            break
    if latest_id <= 0:
        return 1, 0
    return max(1, latest_id - count + 1), latest_id


async def handle_wizard_input(
    deps: WizardDeps, client: pyrogram.Client, message: pyrogram.types.Message
) -> bool:
    """Consume plain text input when a user has an active wizard step.

    Returns ``True`` when the message was consumed by an active wizard step so
    the dispatcher can stop propagation to downstream handlers.
    """
    user_id = deps.user_target_id(message)
    state = deps.bot.get_user_state(user_id)
    if not state or not message.text or message.text.strip().startswith("/"):
        return False

    text = message.text.strip()
    step = state.get("step")
    mode = state.get("mode")

    if mode == "global_filter" and step == "expr":
        filter_str = replace_date_time(text)
        ok, err = deps.bot._validation_filter.check_filter(filter_str)
        if not ok:
            await client.send_message(
                user_id,
                f"❌ {html.escape(str(err))}\n{_t('Check error, please add again!')}",
                parse_mode=pyrogram.enums.ParseMode.HTML,
                reply_markup=bot_ui.cancel_kb(),
            )
            return True
        deps.bot.download_filter = filter_str
        deps.bot.update_config()
        deps.bot.clear_user_state(user_id)
        await client.send_message(
            user_id,
            f"✅ {_t('Add download filter')}: <code>{html.escape(text)}</code>",
            parse_mode=pyrogram.enums.ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup(
                [
                    [
                        InlineKeyboardButton(
                            f"🏠 {_t('Main Menu')}", callback_data="menu:home"
                        )
                    ]
                ]
            ),
        )
        return True

    if step == "src":
        state["src"] = text
        state["src_title"] = text
        if mode == "download":
            state["step"] = "range"
            deps.bot.set_user_state(user_id, state)
            await client.send_message(
                user_id,
                f"📥 <b>{_t('New Download')}</b>\n{_t('Please select:')}",
                parse_mode=pyrogram.enums.ParseMode.HTML,
                reply_markup=bot_ui.range_kb(),
            )
        else:
            state["step"] = "dst"
            deps.bot.set_user_state(user_id, state)
            await client.send_message(
                user_id,
                _t(
                    "Send destination link (<code>https://t.me/...</code>, <code>@username</code>, or numeric ID):"
                ),
                parse_mode=pyrogram.enums.ParseMode.HTML,
                reply_markup=bot_ui.cancel_kb(),
            )
        return True
    if step == "dst":
        state["dst"] = text
        if mode == "listen":
            state["step"] = "filter"
            deps.bot.set_user_state(user_id, state)
            await client.send_message(
                user_id,
                f"🔍 {_t('Filter')} ({_t('Please select:')})",
                parse_mode=pyrogram.enums.ParseMode.HTML,
                reply_markup=bot_ui.wizard_filter_kb(),
            )
        else:
            state["step"] = "range"
            deps.bot.set_user_state(user_id, state)
            await client.send_message(
                user_id,
                f"↪️ <b>{_t('Forward')}</b>\n{_t('Please select:')}",
                parse_mode=pyrogram.enums.ParseMode.HTML,
                reply_markup=bot_ui.range_kb(),
            )
        return True
    if step == "range_custom":
        parsed = bot_ui.parse_range_text(text)
        if not parsed:
            await client.send_message(
                user_id,
                _t(
                    "Send range as <code>start end</code> (e.g. <code>1 0</code> or <code>100 500</code>):"
                ),
                parse_mode=pyrogram.enums.ParseMode.HTML,
                reply_markup=bot_ui.cancel_kb(),
            )
            return True
        state["start"], state["end"] = parsed
        state["step"] = "filter"
        deps.bot.set_user_state(user_id, state)
        await client.send_message(
            user_id,
            f"🔍 {_t('Filter')} ({_t('Please select:')})",
            parse_mode=pyrogram.enums.ParseMode.HTML,
            reply_markup=bot_ui.wizard_filter_kb(),
        )
        return True
    if step == "filter_custom":
        filter_str = replace_date_time(text)
        ok, err = deps.bot._validation_filter.check_filter(filter_str)
        if not ok:
            await client.send_message(
                user_id,
                f"❌ {html.escape(str(err))}\n{_t('Check error, please add again!')}",
                parse_mode=pyrogram.enums.ParseMode.HTML,
                reply_markup=bot_ui.cancel_kb(),
            )
            return True
        state["filter"] = filter_str
        state["step"] = "confirm"
        deps.bot.set_user_state(user_id, state)
        card_text, keyboard = bot_ui.build_wizard_confirm_payload(
            state, deps.bot.download_filter
        )
        await deps.edit_or_send(client, user_id, card_text, reply_markup=keyboard)
        return True
    return False


async def handle_link_callback(
    deps: WizardDeps,
    client: pyrogram.Client,
    query: pyrogram.types.CallbackQuery,
    data: str,
):
    """Handle link:<action>:<token> buttons."""
    parts = data.split(":", 2)
    if len(parts) != 3:
        return
    action, token = parts[1], parts[2]
    target_id = deps.callback_chat_id(query)
    state_key = deps.callback_user_id(query)
    if target_id is None:
        return
    ctx = deps.bot.get_link_context(token)
    if not ctx:
        await deps.edit_or_send(
            client, target_id, _t("Link expired or not found"), query=query
        )
        return

    if action == "dl" and ctx.get("message_id"):
        dl_msg = await deps.retry_call(
            deps.bot.client.get_messages, args=(ctx["chat_id"], ctx["message_id"])
        )
        if dl_msg:
            await deps.direct_download(
                deps.bot,
                ctx["chat_id"],
                query.message,
                dl_msg,
                chat_title=ctx.get("title", ""),
            )
        else:
            await deps.edit_or_send(
                client,
                target_id,
                f"{_t('From')} {html.escape(ctx.get('title', ''))} "
                f"{_t('download')} {ctx['message_id']} {_t('error')}!",
                query=query,
            )
    elif action == "all":
        await deps.start_range_download(client, target_id, ctx["url"], 1, 0)
    elif action in ("range", "fwd", "listen"):
        mode = {"range": "download", "fwd": "forward", "listen": "listen"}[action]
        await begin_wizard(
            deps,
            client,
            target_id,
            mode,
            state_key=state_key,
            src_link=ctx["url"],
            src_title=ctx.get("title", ""),
            query=query,
        )
    elif action == "info":
        await deps.send_link_info(client, target_id, ctx["url"], query=query)


async def handle_wizard_callback(
    deps: WizardDeps,
    client: pyrogram.Client,
    query: pyrogram.types.CallbackQuery,
    data: str,
):
    """Handle wiz:* inline button steps."""
    target_id = deps.callback_chat_id(query)
    state_key = deps.callback_user_id(query)
    if target_id is None:
        return
    if data == "wiz:cancel":
        deps.bot.clear_user_state(state_key)
        text, keyboard = deps.main_menu()
        await deps.edit_or_send(
            client,
            target_id,
            f"✅ {_t('Cancelled')}\n\n{text}",
            reply_markup=keyboard,
            query=query,
        )
        return

    if data.startswith("wiz:start:"):
        await begin_wizard(
            deps,
            client,
            target_id,
            data.split(":", 2)[2],
            state_key=state_key,
            query=query,
        )
        return

    state = deps.bot.get_user_state(state_key)
    if not state:
        text, keyboard = deps.main_menu()
        await deps.edit_or_send(
            client, target_id, text, reply_markup=keyboard, query=query
        )
        return

    if data.startswith("wiz:range:"):
        spec = data.split(":", 2)[2]
        if spec == "custom":
            state["step"] = "range_custom"
            deps.bot.set_user_state(state_key, state)
            await deps.edit_or_send(
                client,
                target_id,
                _t(
                    "Send range as <code>start end</code> (e.g. <code>1 0</code> or <code>100 500</code>):"
                ),
                reply_markup=bot_ui.cancel_kb(),
                query=query,
            )
            return
        if spec == "1:0":
            state["start"], state["end"] = 1, 0
        elif spec.startswith("latest:"):
            count = int(spec.split(":", 1)[1])
            state["start"], state["end"] = await resolve_latest_range(
                deps, state["src"], count
            )
        state["step"] = "filter"
        deps.bot.set_user_state(state_key, state)
        await deps.edit_or_send(
            client,
            target_id,
            f"🔍 {_t('Filter')} ({_t('Please select:')})",
            reply_markup=bot_ui.wizard_filter_kb(),
            query=query,
        )
        return

    if data.startswith("wiz:filter:"):
        choice = data.split(":", 2)[2]
        if choice == "custom":
            state["step"] = "filter_custom"
            deps.bot.set_user_state(state_key, state)
            await deps.edit_or_send(
                client,
                target_id,
                _t(
                    "Send filter expression (e.g. <code>media_type == 'video' and media_file_size >= 10485760</code>):"
                ),
                reply_markup=bot_ui.cancel_kb(),
                query=query,
            )
            return
        preset_map = {pid: expr for pid, _, expr in bot_ui.FILTER_PRESETS}
        state["filter"] = None if choice == "skip" else preset_map.get(choice)
        state["step"] = "confirm"
        deps.bot.set_user_state(state_key, state)
        card_text, keyboard = bot_ui.build_wizard_confirm_payload(
            state, deps.bot.download_filter
        )
        await deps.edit_or_send(
            client, target_id, card_text, reply_markup=keyboard, query=query
        )
        return

    if data == "wiz:confirm":
        deps.bot.clear_user_state(state_key)
        mode = state.get("mode", "download")
        if mode == "download":
            await deps.start_range_download(
                client,
                target_id,
                state["src"],
                int(state.get("start", 1)),
                int(state.get("end", 0)),
                download_filter=state.get("filter"),
            )
            return
        fake_msg = type(
            "WizMsg",
            (),
            {
                "from_user": type("U", (), {"id": target_id})(),
                "chat": query.message.chat,
                "id": None,
            },
        )()
        task_type = TaskType.Forward if mode == "forward" else TaskType.ListenForward
        node = await deps.get_forward_task_node(
            client,
            cast(pyrogram.types.Message, fake_msg),
            task_type,
            state["src"],
            state["dst"],
            int(state.get("start", 1)) if mode == "forward" else 0,
            int(state.get("end", 0)) if mode == "forward" else 0,
            download_filter=state.get("filter"),
        )
        if node:
            if mode == "forward":
                await deps.execute_forward_node(
                    client, target_id, node, int(state.get("start", 1))
                )
            else:
                deps.register_listen_node(node)


async def handle_control_or_menu(
    deps: WizardDeps,
    client: pyrogram.Client,
    query: pyrogram.types.CallbackQuery,
    data: str,
    target_id: Any,
) -> bool:
    """Handle menu/control/language/filter/task/listen callbacks."""
    from loguru import logger  # pylint: disable=import-outside-toplevel

    from module.download_stat import (  # pylint: disable=import-outside-toplevel
        DownloadState,
        set_download_state,
    )
    from module.language import Language  # pylint: disable=import-outside-toplevel

    menu_builders = {
        "menu:home": deps.main_menu,
        "menu:help": bot_ui.build_help_payload,
        "menu:status": deps.status_card,
        "menu:listen": lambda: bot_ui.build_listen_payload(
            deps.bot.get_listen_rules_snapshot()
        ),
        "menu:filter": lambda: bot_ui.build_filter_payload(deps.bot.download_filter),
        "menu:lang": bot_ui.build_language_payload,
        "menu:stop": deps.stop_categories,
    }
    if data in menu_builders:
        text, keyboard = menu_builders[data]()
        await deps.edit_or_send(
            client, target_id, text, reply_markup=keyboard, query=query
        )
        return True

    if data in ("ctrl:pause", "ctrl:resume"):
        from module import task_hub  # pylint: disable=import-outside-toplevel

        if data == "ctrl:pause":
            set_download_state(DownloadState.StopDownload)
            task_hub.pause_all_active_for_global()
        else:
            set_download_state(DownloadState.Downloading)
            await task_hub.resume_globally_paused(deps.bot.app)
        text, keyboard = deps.main_menu()
        await deps.edit_or_send(
            client, target_id, text, reply_markup=keyboard, query=query
        )
        return True

    if data.startswith("lang:"):
        code = data.split(":", 1)[1].upper()
        if code in Language.__members__:
            deps.bot.app.set_language(Language[code])
            if hasattr(client, "set_bot_commands") and callable(
                client.set_bot_commands
            ):
                try:
                    await client.set_bot_commands(bot_ui.bot_commands())
                except Exception as exc:  # pylint: disable=broad-except
                    logger.debug(f"set_bot_commands failed: {exc}")
        text, keyboard = deps.main_menu()
        await deps.edit_or_send(
            client, target_id, text, reply_markup=keyboard, query=query
        )
        return True

    if data == "filter:custom":
        if target_id is None:
            return True
        state_key = deps.callback_user_id(query)
        deps.bot.set_user_state(state_key, {"mode": "global_filter", "step": "expr"})
        await deps.edit_or_send(
            client,
            target_id,
            _t(
                "Send global filter expression (e.g. <code>media_type == 'video'</code>):"
            ),
            reply_markup=bot_ui.cancel_kb(),
            query=query,
        )
        return True

    if data == "filter:clear" or data.startswith("filter:set:"):
        prefix = ""
        if data == "filter:clear":
            deps.bot.download_filter = ""
            deps.bot.update_config()
            prefix = f"✅ {_t('Filter cleared')}\n\n"
        else:
            preset_map = {pid: expr for pid, _, expr in bot_ui.FILTER_PRESETS}
            preset_id = data.split(":", 2)[2]
            if preset_id in preset_map:
                deps.bot.download_filter = preset_map[preset_id]
                deps.bot.update_config()
        text, keyboard = bot_ui.build_filter_payload(deps.bot.download_filter)
        await deps.edit_or_send(
            client, target_id, f"{prefix}{text}", reply_markup=keyboard, query=query
        )
        return True

    if data.startswith("task:stop:"):
        deps.bot.stop_task(data.split(":", 2)[2])
        text, keyboard = deps.status_card()
        await deps.edit_or_send(
            client, target_id, text, reply_markup=keyboard, query=query
        )
        return True

    if data.startswith("listen:"):
        if data == "listen:stop_all":
            for rule_id in [r["chat_id"] for r in deps.bot.get_listen_rules_snapshot()]:
                deps.bot.stop_listen_rule(rule_id)
        elif data.startswith("listen:stop:"):
            deps.bot.stop_listen_rule(data.split(":", 2)[2])
        text, keyboard = bot_ui.build_listen_payload(
            deps.bot.get_listen_rules_snapshot()
        )
        await deps.edit_or_send(
            client, target_id, text, reply_markup=keyboard, query=query
        )
        return True

    return False


async def handle_stop_task(
    deps: WizardDeps,
    client: pyrogram.Client,
    query: pyrogram.types.CallbackQuery,
    query_handler: str,
    task_type: TaskType,
    data_text: str,
):
    """Stop task picker with descriptive chat labels (legacy callback compatible)."""
    if data_text == query_handler:
        buttons: list = []
        for key, value in deps.bot.task_node.copy().items():
            if not value.is_finish() and value.task_type is task_type:
                label_title = bot_ui.clip_label(
                    getattr(value, "chat_title", "") or str(value.chat_id), 18
                )
                progress_txt = (
                    f"{value.success_forward_task}/{value.total_forward_task}"
                    if task_type in (TaskType.Forward, TaskType.ListenForward)
                    else f"{value.success_download_task}/{value.total_task or value.total_download_task}"
                )
                buttons.append(
                    [
                        InlineKeyboardButton(
                            f"#{key} · {label_title} ({progress_txt})",
                            callback_data=f"{query_handler} task {key}",
                        )
                    ]
                )
        if task_type is TaskType.ListenForward:
            for rule in deps.bot.get_listen_rules_snapshot():
                rule_id = str(rule.get("sub_id") or rule.get("chat_id") or "")
                if not rule_id:
                    continue
                label_title = bot_ui.clip_label(
                    rule.get("chat_title") or rule.get("chat_id") or rule_id, 18
                )
                buttons.append(
                    [
                        InlineKeyboardButton(
                            f"📡 {label_title} ({rule.get('forwarded_count', 0)})",
                            callback_data=f"{query_handler} task listen:{rule_id}",
                        )
                    ]
                )

        if buttons:
            buttons.insert(
                0,
                [
                    InlineKeyboardButton(
                        f"⏹ {_t('all')}", callback_data=f"{query_handler} task all"
                    )
                ],
            )
            buttons.append(
                [InlineKeyboardButton(f"⬅️ {_t('Back')}", callback_data="menu:stop")]
            )
            await client.edit_message_text(
                query.message.chat.id,
                query.message.id,
                f"{_t('Stop')} {_t(task_type.name)}...",
                reply_markup=InlineKeyboardMarkup(buttons),
            )
        else:
            await client.edit_message_text(
                query.message.chat.id,
                query.message.id,
                f"{_t('No Task')}",
                reply_markup=InlineKeyboardMarkup(
                    [
                        [
                            InlineKeyboardButton(
                                f"⬅️ {_t('Back')}", callback_data="menu:stop"
                            ),
                            InlineKeyboardButton(
                                f"🏠 {_t('Main Menu')}", callback_data="menu:home"
                            ),
                        ]
                    ]
                ),
            )
    else:
        parts = data_text.split(" ")
        if len(parts) < 3:
            return
        task_id = parts[2]
        await client.edit_message_text(
            query.message.chat.id,
            query.message.id,
            f"{_t('Stop')} {_t(task_type.name)}...",
            reply_markup=InlineKeyboardMarkup(
                [
                    [
                        InlineKeyboardButton(
                            f"📊 {_t('Active Tasks')}", callback_data="menu:status"
                        ),
                        InlineKeyboardButton(
                            f"🏠 {_t('Main Menu')}", callback_data="menu:home"
                        ),
                    ]
                ]
            ),
        )
        if task_id == "all":
            deps.bot.stop_task("all", task_type=task_type)
            if task_type is TaskType.ListenForward:
                for rule in deps.bot.get_listen_rules_snapshot():
                    deps.bot.stop_listen_rule(
                        str(rule.get("sub_id") or rule.get("chat_id") or "")
                    )
        elif task_id.startswith("listen:"):
            deps.bot.stop_listen_rule(task_id.split(":", 1)[1])
        else:
            deps.bot.stop_task(task_id, task_type=task_type)
