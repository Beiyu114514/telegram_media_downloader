"""Rewrite pyrogram.get_chat_history"""

from datetime import datetime
from typing import Any, AsyncGenerator, Union, cast

import pyrogram
from loguru import logger

# pylint: disable = W0611
from pyrogram import raw, types, utils

from module.flood_wait import (
    MAX_FLOOD_WAIT_TOTAL,
    record_flood_wait,
    sleep_with_stop,
    wait_for_cooldown,
)

_FLOOD_ERROR_TYPES = (
    pyrogram.errors.FloodWait,
    pyrogram.errors.FloodPremiumWait,
)


async def get_chunk_v2(
    *,
    client: pyrogram.Client,
    chat_id: Union[int, str],
    limit: int = 0,
    offset: int = 0,
    max_id: int = 0,
    from_message_id: int = 0,
    from_date: datetime = utils.zero_datetime(),
    reverse: bool = False,
):
    """get chunk"""
    from_message_id = from_message_id or (1 if reverse else 0)

    messages = await utils.parse_messages(
        client,
        await client.invoke(
            raw.functions.messages.GetHistory(
                peer=cast(Any, await client.resolve_peer(chat_id)),
                offset_id=from_message_id,
                offset_date=utils.datetime_to_timestamp(from_date) or 0,
                add_offset=offset * (-1 if reverse else 1) - (limit if reverse else 0),
                limit=limit,
                max_id=max_id,
                min_id=0,
                hash=0,
            ),
            sleep_threshold=0,
        ),
        replies=0,
    )

    if reverse:
        messages.reverse()

    return messages


# pylint: disable = C0301,too-many-locals
async def get_chat_history_v2(
    self: pyrogram.Client,
    chat_id: Union[int, str],
    limit: int = 0,
    max_id: int = 0,
    offset: int = 0,
    offset_id: int = 0,
    offset_date: datetime = utils.zero_datetime(),
    reverse: bool = False,
    node=None,
) -> AsyncGenerator["types.Message", None]:
    """Get messages from a chat history."""
    current = 0
    total = limit or (1 << 31) - 1
    first_chunk = True

    while True:
        chunk_limit = min(100, total - current)
        if chunk_limit <= 0:
            return
        chunk_offset = offset if first_chunk else 0
        first_chunk = False

        flood_attempts = 0
        chunk_flood_total = 0.0
        while True:
            if not await wait_for_cooldown(node, sleep_func=sleep_with_stop):
                return
            try:
                messages = await get_chunk_v2(
                    client=self,
                    chat_id=chat_id,
                    limit=chunk_limit,
                    offset=chunk_offset,
                    max_id=max_id + 1 if max_id else 0,
                    from_message_id=offset_id,
                    from_date=offset_date,
                    reverse=reverse,
                )
                break
            except _FLOOD_ERROR_TYPES as wait_err:
                wait_val = max(int(getattr(wait_err, "value", 60) or 60), 1)
                flood_attempts += 1
                chunk_flood_total += wait_val
                record_flood_wait(wait_val)
                if flood_attempts > 5 or chunk_flood_total > MAX_FLOOD_WAIT_TOTAL:
                    logger.error(
                        f"get_chat_history FloodWait cap exceeded for chat "
                        f"{chat_id} ({int(chunk_flood_total)}s)"
                    )
                    raise
                logger.warning(
                    f"get_chat_history FloodWait {wait_val}s for chat {chat_id}, waiting"
                )

        if not messages:
            # Avoid scanning an entire chat or looping on reverse=True end-of-history.
            if reverse or max_id or offset_id <= 0:
                return
            if not await wait_for_cooldown(node, sleep_func=sleep_with_stop):
                return
            break_count = max(offset_id - 1, 0)
            fallback_count = 0
            try:
                async for message in self.get_chat_history(chat_id):
                    if node and getattr(node, "is_stop_transmission", False):
                        return
                    if break_count > 0:
                        break_count -= 1
                        continue
                    messages.append(message)
                    fallback_count += 1
                    if fallback_count >= chunk_limit + 1:
                        break
            except _FLOOD_ERROR_TYPES as wait_err:
                wait_val = max(int(getattr(wait_err, "value", 60) or 60), 1)
                record_flood_wait(wait_val)
                raise
            if not messages:
                return

        offset_id = messages[-1].id + (1 if reverse else 0)

        for message in messages:
            yield message

            current += 1

            if current >= total:
                return
