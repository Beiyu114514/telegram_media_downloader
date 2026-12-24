"""Unified Telegram message retrieval by date range, hashtag, topic, or cursor.

Note on Pyrogram 2.1.22 timestamps: ``utils.timestamp_to_datetime`` returns a
naive local-time ``datetime``. Calling ``dt.timestamp()`` converts both naive
local and timezone-aware datetimes accurately to UTC Unix epoch seconds.
"""

from __future__ import annotations

import heapq
import math
import re
from collections import deque
from datetime import datetime, timezone
from typing import Any, AsyncGenerator, Iterable, Optional, Sequence, cast
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import pyrogram
from loguru import logger
from pyrogram import enums, raw, utils

from module.flood_wait import (
    MAX_FLOOD_WAIT_TOTAL,
    record_flood_wait,
    sleep_with_stop,
    wait_for_cooldown,
)
from module.get_chat_history_v2 import get_chat_history_v2
from module.media_filter import MediaFilterPolicy, suggest_telegram_search_filter
from module.pyrogram_extension import extract_hashtags, normalize_hashtag

_FLOOD_ERROR_TYPES = (
    pyrogram.errors.FloodWait,
    pyrogram.errors.FloodPremiumWait,
)
_FALLBACK_HASHTAG_RE = re.compile(r"#([\w\u4e00-\u9fff]+)")

_RAW_FILTER_MAP: dict[enums.MessagesFilter, Any] = {
    enums.MessagesFilter.EMPTY: raw.types.InputMessagesFilterEmpty,
    enums.MessagesFilter.PHOTO: raw.types.InputMessagesFilterPhotos,
    enums.MessagesFilter.VIDEO: raw.types.InputMessagesFilterVideo,
    enums.MessagesFilter.PHOTO_VIDEO: raw.types.InputMessagesFilterPhotoVideo,
    enums.MessagesFilter.DOCUMENT: raw.types.InputMessagesFilterDocument,
    enums.MessagesFilter.AUDIO: raw.types.InputMessagesFilterMusic,
    enums.MessagesFilter.VOICE_NOTE: raw.types.InputMessagesFilterVoice,
}


def resolve_timezone(tz_name: Optional[str] = None) -> ZoneInfo:
    """Resolve an IANA timezone name, falling back cleanly to UTC."""
    if tz_name:
        try:
            return ZoneInfo(str(tz_name).strip())
        except (ZoneInfoNotFoundError, ValueError):
            logger.warning(f"Unknown timezone {tz_name!r}, falling back to UTC")
    return ZoneInfo("UTC")


def parse_date_to_epoch(
    value: Any,
    *,
    tz_name: Optional[str] = "UTC",
    end_of_day: bool = False,
) -> Optional[float]:
    """Parse ISO date/datetime string or numeric epoch into UTC Unix seconds."""
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=resolve_timezone(tz_name)).timestamp()
        return value.timestamp()

    text = str(value).strip()
    if not text:
        return None
    if text.isdigit():
        return float(int(text))
    tz = resolve_timezone(tz_name)
    for fmt, is_date_only in (
        ("%Y-%m-%d %H:%M:%S", False),
        ("%Y-%m-%dT%H:%M:%S", False),
        ("%Y-%m-%d %H:%M", False),
        ("%Y-%m-%dT%H:%M", False),
        ("%Y-%m-%d", True),
    ):
        try:
            parsed = datetime.strptime(text.replace("/", "-"), fmt)
            if is_date_only and end_of_day:
                parsed = parsed.replace(hour=23, minute=59, second=59)
            return parsed.replace(tzinfo=tz).timestamp()
        except ValueError:
            continue
    try:
        iso = text.replace("Z", "+00:00")
        parsed = datetime.fromisoformat(iso)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=tz)
        return parsed.timestamp()
    except ValueError:
        return None


def message_timestamp(message: Any) -> Optional[float]:
    """Extract UTC Unix epoch seconds from a Pyrogram message.date."""
    dt = getattr(message, "date", None)
    if dt is None:
        return None
    if isinstance(dt, (int, float)) and not isinstance(dt, bool):
        return float(dt)
    if isinstance(dt, datetime):
        return dt.timestamp()
    return None


def normalize_hashtags(raw_tags: Optional[Iterable[Any]]) -> list[str]:
    """Normalize and deduplicate hashtags (stripping leading '#')."""
    if raw_tags is None:
        return []
    if isinstance(raw_tags, str):
        parts = re.split(r"[\s,;]+", raw_tags)
    else:
        parts = [str(item) for item in raw_tags]
    result: list[str] = []
    seen: set[str] = set()
    for part in parts:
        norm = normalize_hashtag(part)
        if norm and norm not in seen:
            seen.add(norm)
            result.append(norm)
    return result


def collect_message_hashtags(
    message: Any,
    caption_override: Optional[str] = None,
) -> set[str]:
    """Collect normalized hashtags from entities (fallback to regex scan)."""
    tags = set(extract_hashtags(message, caption_override=caption_override))
    if tags:
        return tags
    raw_caption = (
        caption_override
        if caption_override is not None
        else (getattr(message, "caption", None) or "")
    )
    raw_text = getattr(message, "text", None) or ""
    for text in (raw_caption, raw_text):
        for match in _FALLBACK_HASHTAG_RE.findall(text):
            norm = normalize_hashtag(match)
            if norm:
                tags.add(norm)
    return tags


def message_matches_hashtags(
    message: Any,
    required_tags: Sequence[str],
    tag_mode: str = "any",
    caption_override: Optional[str] = None,
) -> bool:
    """Return True when message hashtags satisfy any/all required_tags."""
    if not required_tags:
        return True
    present = collect_message_hashtags(message, caption_override=caption_override)
    if tag_mode == "all":
        return all(tag in present for tag in required_tags)
    return any(tag in present for tag in required_tags)


def _raw_filter_instance(msg_filter: enums.MessagesFilter) -> Any:
    """Instantiate the raw MTProto filter matching a MessagesFilter enum."""
    factory = _RAW_FILTER_MAP.get(msg_filter, raw.types.InputMessagesFilterEmpty)
    return factory()


# pylint: disable=too-many-arguments,too-many-locals
async def search_messages_raw(
    client: pyrogram.Client,
    chat_id: Any,
    *,
    query: str = "",
    msg_filter: enums.MessagesFilter = enums.MessagesFilter.EMPTY,
    min_date_ts: Optional[float] = None,
    max_date_ts: Optional[float] = None,
    top_msg_id: int = 0,
    min_id: int = 0,
    max_id: int = 0,
    limit: int = 0,
    node: Any = None,
) -> AsyncGenerator[Any, None]:
    """Paginate ``raw.functions.messages.Search`` with topic and FloodWait support."""
    offset_id = 0
    yielded = 0
    total_limit = limit if limit and limit > 0 else (1 << 31) - 1
    min_date_int = max(int(min_date_ts) - 1, 0) if min_date_ts is not None else 0
    max_date_int = max(math.ceil(max_date_ts) + 1, 0) if max_date_ts is not None else 0
    peer: Any = None
    resolve_flood_attempts = 0
    resolve_flood_total = 0.0
    while peer is None:
        if not await wait_for_cooldown(node, sleep_func=sleep_with_stop):
            return
        try:
            peer = cast(Any, await client.resolve_peer(chat_id))
        except _FLOOD_ERROR_TYPES as wait_err:
            raw_wait = getattr(wait_err, "value", None)
            wait_val = 60 if raw_wait is None else max(int(raw_wait), 0)
            resolve_flood_attempts += 1
            resolve_flood_total += wait_val
            record_flood_wait(wait_val)
            if resolve_flood_attempts > 5 or resolve_flood_total > MAX_FLOOD_WAIT_TOTAL:
                logger.error(f"resolve_peer FloodWait cap exceeded for {chat_id}")
                raise

    while yielded < total_limit:
        chunk_limit = min(100, total_limit - yielded)
        flood_attempts = 0
        chunk_flood_total = 0.0
        while True:
            if not await wait_for_cooldown(node, sleep_func=sleep_with_stop):
                return
            try:
                kwargs: dict[str, Any] = {
                    "peer": peer,
                    "q": query,
                    "filter": _raw_filter_instance(msg_filter),
                    "min_date": min_date_int,
                    "max_date": max_date_int,
                    "offset_id": offset_id,
                    "add_offset": 0,
                    "limit": chunk_limit,
                    "max_id": max_id + 1 if max_id else 0,
                    "min_id": max(min_id, 0),
                    "hash": 0,
                }
                if top_msg_id and top_msg_id > 0:
                    kwargs["top_msg_id"] = int(top_msg_id)
                response = await client.invoke(
                    raw.functions.messages.Search(**kwargs),
                    sleep_threshold=0,
                )
                messages = await utils.parse_messages(client, response, replies=0)
                break
            except _FLOOD_ERROR_TYPES as wait_err:
                raw_wait = getattr(wait_err, "value", None)
                wait_val = 60 if raw_wait is None else max(int(raw_wait), 0)
                flood_attempts += 1
                chunk_flood_total += wait_val
                record_flood_wait(wait_val)
                if flood_attempts > 5 or chunk_flood_total > MAX_FLOOD_WAIT_TOTAL:
                    logger.error(
                        f"messages.Search FloodWait cap exceeded for {chat_id}"
                    )
                    raise
                logger.warning(
                    f"messages.Search FloodWait {wait_val}s for {chat_id}, waiting"
                )

        if not messages:
            return

        next_offset = int(messages[-1].id)
        if offset_id and next_offset >= offset_id:
            return
        offset_id = next_offset

        for message in messages:
            if node and getattr(node, "is_stop_transmission", False):
                return
            yield message
            yielded += 1
            if yielded >= total_limit:
                return


def _in_bounds(
    message: Any,
    *,
    start_ts: Optional[float],
    end_ts: Optional[float],
    min_id: int,
    max_id: int,
) -> bool:
    """Check whether message ID and UTC timestamp fall within configured bounds."""
    msg_id = int(getattr(message, "id", 0) or 0)
    if min_id and msg_id <= min_id:
        return False
    if max_id and msg_id > max_id:
        return False
    ts = message_timestamp(message)
    if start_ts is not None and ts is not None and ts < start_ts:
        return False
    if end_ts is not None and ts is not None and ts > end_ts:
        return False
    return True


# pylint: disable=too-many-arguments,too-many-locals,too-many-statements
async def iter_history_messages(
    client: pyrogram.Client,
    chat_id: Any,
    *,
    start_ts: Optional[float] = None,
    end_ts: Optional[float] = None,
    hashtags: Optional[Sequence[str]] = None,
    tag_mode: str = "any",
    source_topic_id: int = 0,
    min_id: int = 0,
    max_id: int = 0,
    media_policy: Optional[MediaFilterPolicy] = None,
    limit: int = 0,
    node: Any = None,
) -> AsyncGenerator[Any, None]:
    """Yield matching messages across date range, topic, and hashtag filters."""
    tags = normalize_hashtags(hashtags)
    search_filter = (
        suggest_telegram_search_filter(media_policy)
        if media_policy is not None
        else enums.MessagesFilter.EMPTY
    )
    yielded = 0
    cap = limit if limit and limit > 0 else (1 << 31) - 1

    if tags:
        # Query each tag (or first tag for 'all'), then verify entities client-side.
        query_tags = [tags[0]] if tag_mode == "all" else tags

        async def _iter_tag_matches(tag: str) -> AsyncGenerator[Any, None]:
            async for message in search_messages_raw(
                client,
                chat_id,
                query=f"#{tag}",
                msg_filter=search_filter,
                min_date_ts=start_ts,
                max_date_ts=end_ts,
                top_msg_id=source_topic_id,
                min_id=min_id,
                max_id=max_id,
                node=node,
            ):
                if not _in_bounds(
                    message,
                    start_ts=start_ts,
                    end_ts=end_ts,
                    min_id=min_id,
                    max_id=max_id,
                ):
                    continue
                if not message_matches_hashtags(message, tags, tag_mode):
                    continue
                yield message

        if len(query_tags) == 1:
            last_yielded_id: Optional[int] = None
            async for message in _iter_tag_matches(query_tags[0]):
                msg_id = int(getattr(message, "id", 0) or 0)
                if last_yielded_id is not None and msg_id == last_yielded_id:
                    continue
                last_yielded_id = msg_id
                yield message
                yielded += 1
                if yielded >= cap:
                    return
            return

        # Streaming k-way max-heap merge across tag streams: holds at most
        # O(len(query_tags)) Message objects in memory and deduplicates in O(1)
        # because search_messages_raw yields strictly descending message IDs.
        streams = [_iter_tag_matches(tag) for tag in query_tags]
        heap: list[tuple[int, int, Any]] = []
        last_yielded_id = None
        try:
            for idx, stream in enumerate(streams):
                first_msg = await anext(stream, None)
                if first_msg is None:
                    continue
                msg_id = int(getattr(first_msg, "id", 0) or 0)
                heapq.heappush(heap, (-msg_id, idx, first_msg))

            while heap and yielded < cap:
                neg_id, idx, message = heapq.heappop(heap)
                msg_id = -neg_id
                nxt = await anext(streams[idx], None)
                if nxt is not None:
                    nxt_id = int(getattr(nxt, "id", 0) or 0)
                    heapq.heappush(heap, (-nxt_id, idx, nxt))

                if last_yielded_id is not None and msg_id == last_yielded_id:
                    continue
                last_yielded_id = msg_id
                yield message
                yielded += 1
        finally:
            for stream in streams:
                try:
                    await stream.aclose()
                except Exception:
                    pass
        return

    # Use messages.Search when topic filter or server-side media filter helps.
    use_search = bool(
        source_topic_id > 0
        or search_filter != enums.MessagesFilter.EMPTY
        or start_ts is not None
        or end_ts is not None
    )
    if use_search:
        try:
            async for message in search_messages_raw(
                client,
                chat_id,
                query="",
                msg_filter=search_filter,
                min_date_ts=start_ts,
                max_date_ts=end_ts,
                top_msg_id=source_topic_id,
                min_id=min_id,
                max_id=max_id,
                node=node,
            ):
                if not _in_bounds(
                    message,
                    start_ts=start_ts,
                    end_ts=end_ts,
                    min_id=min_id,
                    max_id=max_id,
                ):
                    continue
                yield message
                yielded += 1
                if yielded >= cap:
                    return
            return
        except _FLOOD_ERROR_TYPES:
            raise
        except Exception as exc:
            if source_topic_id > 0:
                logger.warning(f"Topic search failed for {chat_id}: {exc}")
                raise
            logger.debug(
                f"messages.Search unavailable for {chat_id}, "
                f"falling back to history: {exc}"
            )

    # Walk backward from end_ts using GetHistory and stop cleanly before start_ts.
    offset_date = (
        datetime.fromtimestamp(end_ts, tz=timezone.utc)
        if end_ts is not None
        else utils.zero_datetime()
    )
    older_streak = 0
    async for message in get_chat_history_v2(
        client,
        chat_id,
        max_id=max_id,
        offset_date=offset_date,
        reverse=False,
        node=node,
    ):
        if node and getattr(node, "is_stop_transmission", False):
            return
        msg_id = int(getattr(message, "id", 0) or 0)
        if min_id and msg_id <= min_id:
            return
        ts = message_timestamp(message)
        if start_ts is not None and ts is not None and ts < start_ts:
            older_streak += 1
            if older_streak >= 5:
                return
            continue
        older_streak = 0
        if end_ts is not None and ts is not None and ts > end_ts:
            continue
        yield message
        yielded += 1
        if yielded >= cap:
            return


async def fetch_latest_message_id(
    client: pyrogram.Client,
    chat_id: Any,
    *,
    source_topic_id: int = 0,
    node: Any = None,
) -> int:
    """Return the newest message ID in a chat (or forum topic), or 0 if empty."""
    if source_topic_id > 0:
        async for message in search_messages_raw(
            client, chat_id, top_msg_id=source_topic_id, limit=1, node=node
        ):
            return int(getattr(message, "id", 0) or 0)
        return 0
    async for message in get_chat_history_v2(client, chat_id, limit=1, node=node):
        return int(getattr(message, "id", 0) or 0)
    return 0


async def iter_incremental_messages(
    client: pyrogram.Client,
    chat_id: Any,
    *,
    last_seen_message_id: int,
    source_topic_id: int = 0,
    limit: int = 100,
    node: Any = None,
) -> AsyncGenerator[Any, None]:
    """Yield messages newer than ``last_seen_message_id`` in ascending ID order."""
    if source_topic_id > 0:
        # Search returns newest-first; keep only the oldest ``limit`` messages
        # after the cursor so a long topic cannot grow an unbounded list.
        bounded_limit = max(1, int(limit or 100))
        collected: deque[Any] = deque(maxlen=bounded_limit)
        scanned = 0
        max_scan = max(bounded_limit * 20, 2000)
        async for message in search_messages_raw(
            client,
            chat_id,
            top_msg_id=source_topic_id,
            min_id=last_seen_message_id,
            limit=0,
            node=node,
        ):
            if int(getattr(message, "id", 0) or 0) <= last_seen_message_id:
                continue
            collected.appendleft(message)
            scanned += 1
            if scanned >= max_scan:
                break
        for message in collected:
            yield message
        return

    async for message in get_chat_history_v2(
        client,
        chat_id,
        limit=limit,
        offset_id=last_seen_message_id,
        reverse=True,
        node=node,
    ):
        if int(getattr(message, "id", 0) or 0) > last_seen_message_id:
            yield message
