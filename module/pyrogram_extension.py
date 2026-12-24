"""Pyrogram ext"""

import asyncio
import html
import os
import secrets
import struct
import time
from copy import deepcopy
from datetime import datetime
from functools import wraps
from io import BytesIO, StringIO
from mimetypes import MimeTypes
from typing import Any, Callable, Iterable, List, Optional, Tuple, Union, cast

import pyrogram
from loguru import logger
from pyrogram import enums, parser, types, utils
from pyrogram.client import Cache
from pyrogram.enums import MessageEntityType
from pyrogram.file_id import (
    FILE_REFERENCE_FLAG,
    PHOTO_TYPES,
    WEB_LOCATION_FLAG,
    FileType,
    b64_decode,
    rle_decode,
)
from pyrogram.mime_types import mime_types

from module.app import (
    Application,
    CloudDriveUploadStat,
    DownloadStatus,
    ForwardStatus,
    TaskNode,
    UploadProgressStat,
    UploadStatus,
)
from module.download_stat import get_chat_download_stats, get_download_result

_STOCK_GET_DOWNLOAD_RESULT = get_download_result
from module.fast_download import ResilientSession, close_client_pools
from module.flood_wait import record_flood_wait, sleep_with_stop, wait_for_cooldown
from module.language import Language, _t
from module.media_filter import resolve_media_info
from module.send_media_group_v2 import cache_media, send_media_group_v2
from utils.format import (
    create_progress_bar,
    extract_info_from_link,
    format_byte,
    truncate_filename,
)
from utils.meta_data import MetaData

_mimetypes = MimeTypes()
_mimetypes.readfp(StringIO(mime_types))
_download_cache = Cache(100_000)


def reset_download_cache():
    """Reset download cache"""
    _download_cache.store.clear()


def _guess_mime_type(filename: str) -> Optional[str]:
    """Guess mime type"""
    return _mimetypes.guess_type(filename)[0]


def _guess_extension(mime_type: str) -> Optional[str]:
    """Guess extension"""
    return _mimetypes.guess_extension(mime_type)


def get_utf16_length(text: str) -> int:
    """
    Returns the length of UTF-16 units for the string text.

    Notes:
      - Using 'utf-16-le' encoding (without BOM), dividing the number of bytes by 2 gives the number of UTF-16 units in the string.
      - This correctly counts both regular characters (1 unit) and emoji characters outside the BMP (2 units).
    """
    # After encoding to utf-16-le, every 2 bytes represent 1 UTF-16 unit
    return len(text.encode("utf-16-le")) // 2


def get_media_obj(
    message: pyrogram.types.Message,
    media: Optional[str] = None,
    caption: Optional[str] = None,
    caption_entities: Optional[List[pyrogram.types.MessageEntity]] = None,
    parse_mode: Optional[enums.ParseMode] = None,
) -> Optional[
    Union[
        types.InputMediaPhoto,
        types.InputMediaVideo,
        types.InputMediaAudio,
        types.InputMediaDocument,
        types.InputMediaAnimation,
    ]
]:
    """Get media object"""
    media_type = message.media
    media_arg = cast(str, media)
    caption_arg = cast(str, caption)
    entities_arg = cast(Any, caption_entities)
    if media_type == pyrogram.enums.MessageMediaType.PHOTO:
        return types.InputMediaPhoto(
            media_arg,
            caption=caption_arg,
            caption_entities=entities_arg,
            parse_mode=parse_mode,
        )

    if media_type == pyrogram.enums.MessageMediaType.VIDEO:
        return types.InputMediaVideo(
            media_arg,
            caption=caption_arg,
            caption_entities=entities_arg,
            width=message.video.width,
            height=message.video.height,
            duration=message.video.duration,
            parse_mode=parse_mode,
        )

    if media_type in [
        pyrogram.enums.MessageMediaType.AUDIO,
        pyrogram.enums.MessageMediaType.VOICE,
    ]:
        return types.InputMediaAudio(
            media_arg,
            caption=caption_arg,
            caption_entities=entities_arg,
            parse_mode=parse_mode,
        )

    if media_type == pyrogram.enums.MessageMediaType.DOCUMENT:
        return types.InputMediaDocument(
            media_arg,
            caption=caption_arg,
            caption_entities=entities_arg,
            parse_mode=parse_mode,
        )

    if media_type == pyrogram.enums.MessageMediaType.ANIMATION:
        return types.InputMediaAnimation(
            media_arg,
            caption=caption_arg,
            caption_entities=entities_arg,
            parse_mode=parse_mode,
        )

    return None


def _get_file_type(file_id: str):
    """Get file type"""
    decoded = rle_decode(b64_decode(file_id))

    # File id versioning. Major versions lower than 4 don't have a minor version
    major = decoded[-1]

    if major < 4:
        buffer = BytesIO(decoded[:-1])
    else:
        buffer = BytesIO(decoded[:-2])

    file_type, _ = struct.unpack("<ii", buffer.read(8))

    file_type &= ~WEB_LOCATION_FLAG
    file_type &= ~FILE_REFERENCE_FLAG

    try:
        file_type = FileType(file_type)
    except ValueError as exc:
        raise ValueError(f"Unknown file_type {file_type} of file_id {file_id}") from exc

    return file_type


def get_extension(file_id: str, mime_type: str, dot: bool = True) -> str:
    """Get extension"""

    if not file_id:
        if dot:
            return ".unknown"
        return "unknown"

    file_type = _get_file_type(file_id)

    guessed_extension = _guess_extension(mime_type)

    if file_type in PHOTO_TYPES:
        extension = "jpg"
    elif file_type == FileType.VOICE:
        extension = guessed_extension or "ogg"
    elif file_type in (FileType.VIDEO, FileType.ANIMATION, FileType.VIDEO_NOTE):
        extension = guessed_extension or "mp4"
    elif file_type == FileType.DOCUMENT:
        extension = guessed_extension or "zip"
    elif file_type == FileType.STICKER:
        extension = guessed_extension or "webp"
    elif file_type == FileType.AUDIO:
        extension = guessed_extension or "mp3"
    else:
        extension = "unknown"

    if dot:
        extension = "." + extension
    return extension


async def send_message_by_language(
    client: pyrogram.client.Client,
    language: Language,
    chat_id: Union[int, str],
    reply_to_message_id: int,
    language_str: List[str],
):
    """Record download status"""
    msg = language_str[language.value - 1]

    return await client.send_message(
        chat_id, msg, reply_to_message_id=reply_to_message_id
    )


async def download_thumbnail(
    client: pyrogram.Client,
    temp_path: str,
    message: pyrogram.types.Message,
):
    """Downloads the thumbnail of a video message to a temporary file.

    Args:
        client: A Pyrogram client instance.
        temp_path: The path to a temporary directory where the thumbnail file
                   will be stored.
        message: A Pyrogram Message object representing the video message.

    Returns:
        A string representing the path of the thumbnail file, or None if the
        download failed.

    Raises:
        ValueError: If the downloaded thumbnail file size doesn't match the
                    expected file size.
    """
    thumbnail_file = None
    if message and getattr(message, "video", None) and message.video.thumbs:
        message = await fetch_message(client, message)
        if (
            not message
            or not getattr(message, "video", None)
            or not message.video.thumbs
        ):
            return None
        thumbnail: Optional[types.Thumbnail] = message.video.thumbs[0]
        thumb_dir = os.path.join(temp_path, "thumbnail")
        os.makedirs(thumb_dir, exist_ok=True)
        unique_name = os.path.join(
            thumb_dir,
            f"thumb-{int(time.time())}-{secrets.token_hex(8)}.jpg",
        )

        max_attempts = 3
        for attempt in range(1, max_attempts + 1):
            try:
                if not thumbnail:
                    raise ValueError("Missing thumbnail reference")
                downloaded = await client.download_media(
                    cast(Any, thumbnail), file_name=unique_name
                )
                if not isinstance(downloaded, str) or not os.path.exists(downloaded):
                    raise ValueError("Thumbnail download returned no file")
                thumbnail_file = downloaded

                if os.path.getsize(thumbnail_file) == thumbnail.file_size:
                    break

                actual_size = os.path.getsize(thumbnail_file)
                try:
                    os.remove(thumbnail_file)
                except OSError:
                    pass
                raise ValueError(
                    f"Thumbnail file size is {actual_size}"
                    f" bytes, actual {thumbnail.file_size}: {thumbnail_file}"
                )

            except Exception as e:
                thumbnail_file = None
                if attempt == max_attempts:
                    logger.exception(
                        f"Failed to download thumbnail after {max_attempts}"
                        f" attempts: {e}"
                    )
                else:
                    logger.warning(
                        f"Attempt {attempt} to download thumbnail failed: {e}"
                    )
                    await asyncio.sleep(2)
                    refetched = await fetch_message(client, message)
                    if (
                        refetched
                        and getattr(refetched, "video", None)
                        and refetched.video.thumbs
                    ):
                        message = refetched
                        thumbnail = refetched.video.thumbs[0]
                    else:
                        thumbnail = None
    return thumbnail_file


async def upload_telegram_chat(
    client: pyrogram.Client,
    upload_user: Optional[pyrogram.Client],
    app: Application,
    node: TaskNode,
    message: pyrogram.types.Message,
    download_status: DownloadStatus,
    file_name: Optional[str] = None,
):
    """Upload telegram chat"""
    # upload telegram
    if node.upload_telegram_chat_id:
        if download_status is DownloadStatus.FailedDownload or (
            download_status is DownloadStatus.SkipDownload and message.media
        ):
            if message.media_group_id:
                await proc_cache_forward(client, node, message, True, app)
            return

        if download_status is DownloadStatus.SuccessDownload or (
            download_status is DownloadStatus.SkipDownload and not message.media
        ):
            import copy  # pylint: disable=import-outside-toplevel

            msg_to_send = message
            ad_policy = (
                app.get_ad_policy(getattr(node, "ad_policy_override", None))
                if hasattr(app, "get_ad_policy")
                else None
            )
            raw_cap = getattr(message, "caption", None)
            if ad_policy is not None and ad_policy.action == "strip" and raw_cap:
                from module.ad_filter import (  # pylint: disable=import-outside-toplevel
                    strip_ad_lines,
                )

                orig_cap = str(raw_cap)
                stripped = strip_ad_lines(
                    orig_cap,
                    ad_policy,
                    app.replace_advertisement_list,
                    message=message,
                )
                if stripped != orig_cap:
                    msg_to_send = copy.copy(message)
                    msg_to_send.caption = cast(Any, stripped)
                    msg_to_send.caption_entities = cast(Any, None)
            uploaded = False
            fwd_status: Optional[ForwardStatus] = None
            try:
                fwd_status = await upload_telegram_chat_message(
                    client,
                    upload_user,
                    app,
                    node,
                    msg_to_send,
                    file_name,
                )
                uploaded = fwd_status not in (
                    ForwardStatus.FailedForward,
                    ForwardStatus.SkipForward,
                )
            except Exception as e:
                logger.exception(f"Upload file {file_name} error: {e}")
                fwd_status = ForwardStatus.FailedForward
            finally:
                if (
                    uploaded
                    and file_name
                    and app.after_upload_telegram_delete
                    and not getattr(node, "keep_local_file", False)
                ):
                    try:
                        os.remove(file_name)
                    except FileNotFoundError:
                        pass
            return fwd_status
    return None

    # forward text
    # FIXME: fix upload text
    # if (
    #     download_status is DownloadStatus.SkipDownload
    #     and message.text
    #     and bot
    # ):
    #     await upload_telegram_chat(
    #         client, app, node.upload_telegram_chat_id, message, file_name
    #     )


async def upload_telegram_chat_message(
    client: pyrogram.Client,
    upload_user: Optional[pyrogram.Client],
    app: Application,
    node: TaskNode,
    message: pyrogram.types.Message,
    file_name: Optional[str] = None,
) -> ForwardStatus:
    """See upload telegram_chat"""
    forward_status = ForwardStatus.FailedForward
    max_attempts = 3
    for _ in range(1, max_attempts + 1):
        try:
            forward_status = await _upload_telegram_chat_message(
                client, upload_user, app, node, message, file_name
            )
            break
        except pyrogram.errors.exceptions.flood_420.FloodWait as wait_err:
            await asyncio.sleep(wait_err.value * 2)
            logger.warning(
                "Upload Message[{}]: FlowWait {}", message.id, wait_err.value
            )
        except Exception as e:
            logger.exception(f"Upload file {file_name} error: {e}")
            return ForwardStatus.FailedForward

    if forward_status != ForwardStatus.CacheForward:
        node.stat_forward(forward_status)
    return forward_status


# pylint: disable=R0912
async def _upload_signal_message(
    client: pyrogram.Client,
    upload_user: pyrogram.Client,
    app: Application,
    node: TaskNode,
    upload_telegram_chat_id: Union[int, str, None],
    message: pyrogram.types.Message,
    file_name: Optional[str],
    caption: Optional[str] = None,
    text: Optional[str] = None,
):
    """Upload a single media/text message and release its upload progress entry."""
    try:
        return await _upload_signal_message_impl(
            client,
            upload_user,
            app,
            node,
            upload_telegram_chat_id,
            message,
            file_name,
            caption=caption,
            text=text,
        )
    finally:
        upload_stats = getattr(node, "upload_stat_dict", None)
        if isinstance(upload_stats, dict):
            upload_stats.pop(message.id, None)


# pylint: disable=R0912
async def _upload_signal_message_impl(
    client: pyrogram.Client,
    upload_user: pyrogram.Client,
    app: Application,
    node: TaskNode,
    upload_telegram_chat_id: Union[int, str, None],
    message: pyrogram.types.Message,
    file_name: Optional[str],
    caption: Optional[str] = None,
    text: Optional[str] = None,
):
    """
    Uploads a video or message to a Telegram chat.

    Parameters:
        client (pyrogram.Client): The pyrogram client.
        upload_telegram_chat_id (Union[int, str]): The ID of the chat to upload to.
        message (pyrogram.types.Message): The message to upload.
        file_name (str): The name of the file to upload.
    """
    ui_file_name = file_name
    if file_name:
        ui_file_name = (
            f"****{os.path.splitext(file_name)[-1]}"
            if app.hide_file_name
            else file_name
        )

    if message.video:
        # Download thumbnail
        thumbnail_file = await download_thumbnail(client, app.temp_save_path, message)
        try:
            # TODO(tangyoha): add more log when upload video more than 2000MB failed
            # Send video to the destination chat
            if node.reply_to_message:
                await node.reply_to_message.reply_video(
                    file_name,
                    caption=caption,
                    message_thread_id=node.topic_id,
                    thumb=thumbnail_file,
                    width=message.video.width,
                    height=message.video.height,
                    duration=message.video.duration,
                    parse_mode=pyrogram.enums.ParseMode.HTML,
                )
            else:
                await upload_user.send_video(
                    cast(Union[int, str], upload_telegram_chat_id),
                    cast(str, file_name),
                    thumb=thumbnail_file,
                    width=message.video.width,
                    height=message.video.height,
                    duration=message.video.duration,
                    caption=caption or "",
                    parse_mode=pyrogram.enums.ParseMode.HTML,
                    progress=update_upload_stat,
                    progress_args=(
                        message.id,
                        ui_file_name,
                        time.time(),
                        node,
                        upload_user,
                    ),
                    message_thread_id=node.topic_id,
                )
        except Exception as e:
            raise e
        finally:
            if thumbnail_file:
                os.remove(str(thumbnail_file))

    elif message.photo:
        if node.reply_to_message:
            await node.reply_to_message.reply_photo(
                file_name,
                caption=caption,
                message_thread_id=node.topic_id,
            )
        else:
            await upload_user.send_photo(
                cast(Union[int, str], upload_telegram_chat_id),
                cast(str, file_name),
                caption=caption or "",
                progress=update_upload_stat,
                progress_args=(
                    message.id,
                    ui_file_name,
                    time.time(),
                    node,
                    upload_user,
                ),
                message_thread_id=node.topic_id,
            )
    elif message.document:
        if node.reply_to_message:
            await node.reply_to_message.reply_document(
                file_name,
                caption=caption,
                message_thread_id=node.topic_id,
            )
        else:
            await upload_user.send_document(
                cast(Union[int, str], upload_telegram_chat_id),
                cast(str, file_name),
                caption=caption or "",
                progress=update_upload_stat,
                progress_args=(
                    message.id,
                    ui_file_name,
                    time.time(),
                    node,
                    upload_user,
                ),
                message_thread_id=node.topic_id,
            )
    elif message.voice:
        if node.reply_to_message:
            await node.reply_to_message.reply_voice(
                file_name,
                caption=caption,
                message_thread_id=node.topic_id,
            )
        else:
            await upload_user.send_voice(
                cast(Union[int, str], upload_telegram_chat_id),
                cast(str, file_name),
                caption=caption or "",
                progress=update_upload_stat,
                progress_args=(
                    message.id,
                    ui_file_name,
                    time.time(),
                    node,
                    upload_user,
                ),
                message_thread_id=node.topic_id,
            )
    elif message.video_note:
        if node.reply_to_message:
            await node.reply_to_message.reply_video_note(
                file_name,
                message_thread_id=node.topic_id,
            )
        else:
            await upload_user.send_video_note(
                cast(Union[int, str], upload_telegram_chat_id),
                cast(str, file_name),
                progress=update_upload_stat,
                progress_args=(
                    message.id,
                    ui_file_name,
                    time.time(),
                    node,
                    upload_user,
                ),
                message_thread_id=node.topic_id,
            )
    elif getattr(message, "audio", None):
        audio_obj = message.audio
        if node.reply_to_message:
            await node.reply_to_message.reply_audio(
                file_name,
                caption=caption,
                duration=getattr(audio_obj, "duration", 0) or 0,
                performer=getattr(audio_obj, "performer", None),
                title=getattr(audio_obj, "title", None),
                message_thread_id=node.topic_id,
                parse_mode=pyrogram.enums.ParseMode.HTML,
            )
        else:
            await upload_user.send_audio(
                cast(Union[int, str], upload_telegram_chat_id),
                cast(str, file_name),
                caption=caption or "",
                duration=getattr(audio_obj, "duration", 0) or 0,
                performer=cast(Any, getattr(audio_obj, "performer", None)),
                title=cast(Any, getattr(audio_obj, "title", None)),
                parse_mode=pyrogram.enums.ParseMode.HTML,
                progress=update_upload_stat,
                progress_args=(
                    message.id,
                    ui_file_name,
                    time.time(),
                    node,
                    upload_user,
                ),
                message_thread_id=node.topic_id,
            )
    elif getattr(message, "animation", None):
        anim_obj = message.animation
        if node.reply_to_message:
            await node.reply_to_message.reply_animation(
                file_name,
                caption=caption,
                duration=getattr(anim_obj, "duration", 0) or 0,
                width=getattr(anim_obj, "width", 0) or 0,
                height=getattr(anim_obj, "height", 0) or 0,
                message_thread_id=node.topic_id,
                parse_mode=pyrogram.enums.ParseMode.HTML,
            )
        else:
            await upload_user.send_animation(
                cast(Union[int, str], upload_telegram_chat_id),
                cast(str, file_name),
                caption=caption or "",
                duration=getattr(anim_obj, "duration", 0) or 0,
                width=getattr(anim_obj, "width", 0) or 0,
                height=getattr(anim_obj, "height", 0) or 0,
                parse_mode=pyrogram.enums.ParseMode.HTML,
                progress=update_upload_stat,
                progress_args=(
                    message.id,
                    ui_file_name,
                    time.time(),
                    node,
                    upload_user,
                ),
                message_thread_id=node.topic_id,
            )
    elif message.text:
        if node.reply_to_message:
            await node.reply_to_message.reply(
                message.text if text is None else text,
                message_thread_id=node.topic_id,
                parse_mode=enums.ParseMode.HTML if text is not None else None,
            )
        else:
            await upload_user.send_message(
                cast(Union[int, str], upload_telegram_chat_id),
                message.text if text is None else text,
                message_thread_id=node.topic_id,
                parse_mode=enums.ParseMode.HTML if text is not None else None,
            )
    else:
        return False
    return True


def truncate_caption(
    text: str,
    entities: Optional[List[Any]] = None,
    limit: int = 1024,
) -> Tuple[str, Optional[List[Any]]]:
    """
    Truncate caption to ensure it doesn't exceed Telegram limits

    Args:
        text: Original text
        entities: List of text entities
        limit: UTF-16 encoding unit limit (default 1024)

    Returns:
        Tuple[str, Optional[List[pyrogram.raw.types.MessageEntity]]]: Truncated text and corresponding entity list
    """
    if not text:
        return text, entities

    # Calculate UTF-16 length
    utf16_length = get_utf16_length(text)

    if utf16_length <= limit:
        return text, entities

    # If exceeds limit, need to truncate
    # Use binary search to find suitable truncation position
    left, right = 0, len(text)
    while left < right:
        mid = (left + right + 1) // 2
        if get_utf16_length(text[:mid]) <= limit:
            left = mid
        else:
            right = mid - 1

    truncated_text = text[:left]
    utf16_limit = get_utf16_length(truncated_text)

    # If there are entities, adjust offsets/lengths using UTF-16 code units.
    if entities:
        truncated_entities = []
        for entity in entities:
            if entity.offset >= utf16_limit:
                continue
            if entity.offset + entity.length <= utf16_limit:
                truncated_entities.append(entity)
            else:
                new_entity = deepcopy(entity)
                new_entity.length = utf16_limit - entity.offset
                truncated_entities.append(new_entity)
        return truncated_text, truncated_entities

    return truncated_text, None


async def process_caption(
    client,
    app,
    upload_telegram_chat_id,
    caption: str,
    caption_entities: Optional[List[pyrogram.types.MessageEntity]],
    max_length: Optional[int] = None,
):
    """
    Process message caption or text: remove ads, append escaped per-chat ad,
    and truncate using UTF-16 Telegram limits.
    """
    if not caption:
        return None

    update_caption = caption
    if caption_entities:
        update_caption = pyrogram.parser.Parser.unparse(caption, caption_entities, True)

    for ad_text in app.replace_advertisement_list:
        if ad_text:
            update_caption = update_caption.replace(ad_text, "")

    advertisement = app.group_add_advertisement.get(upload_telegram_chat_id, "")
    escaped_ad = html.escape(advertisement) if advertisement else ""

    ad_length = get_utf16_length(f"\n{advertisement}" if advertisement else "")

    is_premium = bool(getattr(getattr(client, "me", None), "is_premium", False))
    if max_length is None:
        max_caption_length = 2048 if is_premium else 1024
    else:
        max_caption_length = max_length
    available_length = max(0, max_caption_length - ad_length)

    try:
        new_caption, new_entities = await convect_caption_entities(
            client, update_caption
        )
    except Exception as e:
        logger.exception(f"Error parsing caption: {e}")
        new_caption = update_caption
        new_entities = None

    truncated_caption, truncated_entities = truncate_caption(
        new_caption, new_entities, available_length
    )

    if escaped_ad:
        truncated_caption += f"\n{escaped_ad}"

    try:
        if truncated_entities:
            truncated_entities = convert_entities(truncated_entities)
            return pyrogram.parser.Parser.unparse(
                truncated_caption, truncated_entities, True
            )
    except Exception as e:
        logger.exception(f"Error unparsing caption: {e}")
        return truncated_caption

    return truncated_caption


def convert_message_entity(
    client, entity: "pyrogram.raw.base.MessageEntity"
) -> Optional["pyrogram.types.MessageEntity"]:
    # Special case for InputMessageEntityMentionName -> MessageEntityType.TEXT_MENTION
    # This happens in case of UpdateShortSentMessage inside send_message() where entities are parsed from the input
    if isinstance(entity, pyrogram.raw.types.InputMessageEntityMentionName):
        entity_type = enums.MessageEntityType.TEXT_MENTION
        user_id = getattr(getattr(entity, "user_id", None), "user_id", None)
    else:
        entity_type = enums.MessageEntityType(entity.__class__)
        user_id = getattr(entity, "user_id", None)

    return pyrogram.types.MessageEntity(
        type=entity_type,
        offset=entity.offset,
        length=entity.length,
        url=cast(Any, getattr(entity, "url", None)),
        user=cast(Any, types.User(id=user_id) if user_id is not None else None),
        language=cast(Any, getattr(entity, "language", None)),
        custom_emoji_id=cast(Any, getattr(entity, "document_id", None)),
        expandable=cast(Any, getattr(entity, "collapsed", None)),
        client=client,
    )


def convert_entities(
    entities: List[pyrogram.raw.base.MessageEntity],
) -> List[pyrogram.types.MessageEntity]:
    """Convert raw message entities to types message entities"""
    if not entities:
        return []

    converted = []
    for entity in entities:
        try:
            item = convert_message_entity(None, entity)
            if item is not None:
                converted.append(item)
        except Exception as e:
            logger.warning(f"Failed to convert entity {type(entity).__name__}: {e}")
    return converted


async def convect_caption_entities(client, text):
    # Convert back to entities format
    try:
        return (await client.parser.parse(text, enums.ParseMode.HTML)).values()
    except Exception as e:
        logger.warning(f"Error parsing HTML caption: {e}")
        return text, None


async def _upload_telegram_chat_message(
    client: pyrogram.Client,
    upload_user: Optional[pyrogram.Client],
    app: Application,
    node: TaskNode,
    message: pyrogram.types.Message,
    file_name: Optional[str] = None,
):
    """
    Uploads a Telegram chat message to the destination chat.

    Args:
        client (pyrogram.Client): The client used to interact with the Telegram API.
        upload_user (pyrogram.Client): The client used to upload the message.
        app (Application): The application instance.
        node (TaskNode): The task node associated with the message.
        message (pyrogram.types.Message): The Telegram chat message to be uploaded.
        file_name (str): The name of the file to be uploaded.

    Returns:
        None
    """
    await app.forward_limit_call.wait(node)

    caption = await process_caption(
        client,
        app,
        node.upload_telegram_chat_id,
        message.caption,
        message.caption_entities,
    )

    new_text = None
    # proc only text
    if not message.media and message.text:
        new_text = await process_caption(
            client,
            app,
            node.upload_telegram_chat_id,
            message.text,
            message.entities,
            max_length=4096,
        )

    if message.caption and message.media_group_id:
        app.set_caption_name(node.chat_id, message.media_group_id, message.caption)
        app.set_caption_entities(
            node.chat_id, message.media_group_id, message.caption_entities
        )

    if not message.media_group_id:
        if not node.has_protected_content:
            if node.reply_to_message:
                if message.text:
                    await node.reply_to_message.reply(
                        new_text if new_text is not None else message.text,
                        message_thread_id=node.topic_id,
                        parse_mode=(
                            enums.ParseMode.HTML if new_text is not None else None
                        ),
                    )
                elif message.photo:
                    await node.reply_to_message.reply_photo(
                        message.photo.file_id,
                        caption=caption,
                        message_thread_id=node.topic_id,
                    )
                elif message.video:
                    await node.reply_to_message.reply_video(
                        message.video.file_id,
                        caption=caption,
                        message_thread_id=node.topic_id,
                    )
                elif message.document:
                    await node.reply_to_message.reply_document(
                        message.document.file_id,
                        caption=caption,
                        message_thread_id=node.topic_id,
                    )
                elif message.audio:
                    await node.reply_to_message.reply_audio(
                        message.audio.file_id,
                        caption=caption,
                        message_thread_id=node.topic_id,
                    )
            else:
                if new_text:
                    await client.send_message(
                        node.upload_telegram_chat_id,
                        new_text,
                        parse_mode=enums.ParseMode.HTML,
                        message_thread_id=node.topic_id,
                    )
                else:
                    await message.copy(
                        cast(Union[int, str], node.upload_telegram_chat_id),
                        caption=caption,
                        parse_mode=enums.ParseMode.HTML,
                        message_thread_id=node.topic_id,
                    )
        else:
            sent = await _upload_signal_message(
                client,
                cast(pyrogram.Client, upload_user),
                app,
                node,
                node.upload_telegram_chat_id,
                message,
                file_name,
                caption,
                new_text,
            )
            if sent is False:
                return ForwardStatus.SkipForward
        return ForwardStatus.SuccessForward

    return await forward_multi_media(
        client, upload_user, app, node, message, caption, file_name
    )


_MAX_PENDING_MEDIA_GROUPS = 256
_MEDIA_GROUP_CACHE_TTL_SECONDS = 3600.0
_MAX_UPLOAD_STATUS_ENTRIES = 4096


def _cleanup_media_group_members_locked(
    node: TaskNode, group_map: Any, *, preserve_failed: bool = False
) -> None:
    """Release per-message upload_status entries belonging to a finalized/evicted album."""
    upload_status = getattr(node, "upload_status", None)
    if isinstance(upload_status, dict) and isinstance(group_map, dict):
        for key in list(group_map.keys()):
            if preserve_failed and upload_status.get(key) == UploadStatus.FailedUpload:
                continue
            upload_status.pop(key, None)


def _prune_stale_media_groups_locked(
    node: TaskNode, now: Optional[float] = None
) -> None:
    """Evict expired or overflowing pending media groups so InputSingleMedia cannot leak."""
    groups = getattr(node, "media_group_ids", None)
    if not isinstance(groups, dict):
        return
    ts_map = getattr(node, "_media_group_timestamps", None)
    if not isinstance(ts_map, dict):
        ts_map = {}
        setattr(node, "_media_group_timestamps", ts_map)
    cur = time.monotonic() if now is None else now
    for gid in list(ts_map.keys()):
        if gid not in groups:
            ts_map.pop(gid, None)
    for gid in list(groups.keys()):
        created_at = ts_map.get(gid)
        if created_at is None:
            ts_map[gid] = cur
            continue
        if cur - created_at >= _MEDIA_GROUP_CACHE_TTL_SECONDS:
            evicted = groups.pop(gid, None)
            ts_map.pop(gid, None)
            _cleanup_media_group_members_locked(node, evicted)
    while len(groups) > _MAX_PENDING_MEDIA_GROUPS:
        oldest_gid = next(iter(groups))
        evicted = groups.pop(oldest_gid, None)
        ts_map.pop(oldest_gid, None)
        _cleanup_media_group_members_locked(node, evicted)
    upload_status = getattr(node, "upload_status", None)
    if (
        isinstance(upload_status, dict)
        and len(upload_status) > _MAX_UPLOAD_STATUS_ENTRIES
    ):
        active_keys: set = set()
        for gmap in groups.values():
            if isinstance(gmap, dict):
                active_keys.update(gmap.keys())
        excess = len(upload_status) - _MAX_UPLOAD_STATUS_ENTRIES
        for key in list(upload_status.keys()):
            if excess <= 0:
                break
            if key not in active_keys:
                upload_status.pop(key, None)
                excess -= 1


# pylint: disable=R0912
async def forward_multi_media(
    client: pyrogram.Client,
    _: Optional[pyrogram.Client],
    app: Application,
    node: TaskNode,
    message: pyrogram.types.Message,
    caption: Optional[str] = None,
    file_name: Optional[str] = None,
):
    """Forward multi media by cache"""
    media_obj = get_media_obj(
        message, file_name, caption, parse_mode=enums.ParseMode.HTML
    )
    if media_obj is None:
        return ForwardStatus.SkipForward
    if not node.has_protected_content:
        if not message.media:
            return ForwardStatus.SkipForward
        media = getattr(message, message.media.value, None)
        if not media:
            return ForwardStatus.SkipForward
        media_obj.media = media.file_id

    need_fetch = False
    fetch_event: Optional[asyncio.Event] = None
    wait_event: Optional[asyncio.Event] = None
    fetch_events = getattr(node, "_media_group_fetch_events", None)
    if not isinstance(fetch_events, dict):
        fetch_events = {}
        setattr(node, "_media_group_fetch_events", fetch_events)

    async with node.media_group_ids_lock:
        if not node.media_group_ids.get(message.media_group_id):
            existing_event = fetch_events.get(message.media_group_id)
            if existing_event is not None:
                wait_event = existing_event
            else:
                fetch_event = asyncio.Event()
                fetch_events[message.media_group_id] = fetch_event
                need_fetch = True

    if need_fetch:
        try:
            media_group = await get_media_group_with_retry(
                client, node.chat_id, message.id, 5
            )
            if not media_group:
                logger.error("Get Media Group Error! message id: {}", message.id)
                async with node.media_group_ids_lock:
                    node.media_group_ids.pop(message.media_group_id, None)
                return ForwardStatus.FailedForward
            async with node.media_group_ids_lock:
                _prune_stale_media_groups_locked(node)
                group_map = node.media_group_ids.setdefault(message.media_group_id, {})
                ts_map = getattr(node, "_media_group_timestamps", None)
                if not isinstance(ts_map, dict):
                    ts_map = {}
                    setattr(node, "_media_group_timestamps", ts_map)
                ts_map.setdefault(message.media_group_id, time.monotonic())
                if not group_map:
                    for it in media_group:
                        group_map[it.id] = None
                        node.upload_status.setdefault(it.id, UploadStatus.Uploading)
        finally:
            async with node.media_group_ids_lock:
                fetch_events.pop(message.media_group_id, None)
            if fetch_event is not None:
                fetch_event.set()
    elif wait_event is not None:
        await wait_event.wait()

    need_upload = False
    async with node.media_group_ids_lock:
        group_map = node.media_group_ids.get(message.media_group_id, {})
        if message.id not in group_map:
            return ForwardStatus.SkipForward
        if not group_map.get(message.id):
            node.upload_status[message.id] = UploadStatus.Uploading
            need_upload = True

    _media = None
    if need_upload:
        try:
            ui_file_name = file_name
            if file_name:
                ui_file_name = (
                    f"****{os.path.splitext(file_name)[-1]}"
                    if app.hide_file_name
                    else file_name
                )
                if not isinstance(media_obj, types.InputMediaPhoto):
                    media_obj.thumb = cast(
                        Any,
                        (
                            await download_thumbnail(
                                client, app.temp_save_path, message
                            )
                            if message.video
                            else None
                        ),
                    )

            _media = await cache_media(
                client,
                node.upload_telegram_chat_id,  # type: ignore
                media_obj,
                progress=update_upload_stat,
                progress_args=(
                    message.id,
                    ui_file_name,
                    time.time(),
                    node,
                    client,
                ),
            )
        except Exception as e:
            logger.exception(f"{e}")
        finally:
            upload_stats = getattr(node, "upload_stat_dict", None)
            if isinstance(upload_stats, dict):
                upload_stats.pop(message.id, None)
            if (
                file_name
                and message.video
                and not isinstance(media_obj, types.InputMediaPhoto)
                and media_obj.thumb
            ):
                try:
                    os.remove(str(media_obj.thumb))
                except FileNotFoundError:
                    pass

        async with node.media_group_ids_lock:
            if not _media:
                node.upload_status[message.id] = UploadStatus.FailedUpload
            else:
                node.media_group_ids.setdefault(message.media_group_id, {})[
                    message.id
                ] = _media
                node.upload_status[message.id] = UploadStatus.SuccessUpload

    res = await proc_cache_forward(client, node, message, bool(file_name), app)
    return ForwardStatus.FailedForward if need_upload and not _media else res


async def proc_cache_forward(
    client: pyrogram.Client,
    node: TaskNode,
    message: pyrogram.types.Message,
    check_download_status: bool,
    app: Application,
):
    """Process other cache forward"""
    multi_media: List[pyrogram.raw.types.InputSingleMedia] = []

    async with node.media_group_ids_lock:
        # Check if the message's media group is valid
        media_group = node.media_group_ids.get(message.media_group_id)
        if not media_group:
            return

        # Check if all items are in a valid state for forwarding
        for key, media_item in media_group.items():
            download_status = node.download_status.get(key, DownloadStatus.Downloading)
            upload_status = node.upload_status.get(key, UploadStatus.Uploading)

            # Skip if download is not needed or failed, or upload was skipped
            if (
                node.skip_msg_id(key)
                or download_status
                in {
                    DownloadStatus.SkipDownload,
                    DownloadStatus.FailedDownload,
                }
                or upload_status == UploadStatus.SkipUpload
            ):
                continue

            # Return if any media is still downloading or uploading
            if (
                (
                    check_download_status
                    and download_status == DownloadStatus.Downloading
                )
                or upload_status is None
                or upload_status == UploadStatus.Uploading
            ):
                return ForwardStatus.CacheForward

            # Collect the media items that are valid for forwarding
            if media_item:
                multi_media.append(media_item)

        if len(multi_media) > 1:
            caption_item = None
            for item in multi_media:
                if item.message:
                    caption_item = item
                    break
            if caption_item:
                for item in multi_media:
                    if item is not caption_item:
                        item.message = ""
                        item.entities = None

        node.media_group_ids.pop(message.media_group_id)
        ts_map = getattr(node, "_media_group_timestamps", None)
        if isinstance(ts_map, dict):
            ts_map.pop(message.media_group_id, None)
        removed_group = media_group
        _cleanup_media_group_members_locked(
            node, removed_group, preserve_failed=not multi_media
        )

    forward_status = ForwardStatus.SuccessForward

    reply_to_message_id = None
    message_thread_id = node.topic_id
    business_connection_id = None
    upload_telegram_chat_id = node.upload_telegram_chat_id
    if node.reply_to_message:
        if node.reply_to_message.chat.type != pyrogram.enums.ChatType.PRIVATE:
            reply_to_message_id = node.reply_to_message.id
        message_thread_id = node.reply_to_message.message_thread_id
        business_connection_id = node.reply_to_message.business_connection_id
        upload_telegram_chat_id = node.reply_to_message.chat.id
    if not multi_media:
        return ForwardStatus.SkipForward

    sent = False
    for attempt in range(2):
        try:
            sent = bool(
                await send_media_group_v2(
                    client,
                    upload_telegram_chat_id,  # type: ignore
                    multi_media,
                    message_thread_id=message_thread_id,
                    reply_to_message_id=reply_to_message_id,
                )
            )
            break
        except (
            pyrogram.errors.FloodWait,
            pyrogram.errors.FloodPremiumWait,
        ) as wait_err:
            wait_val = max(int(getattr(wait_err, "value", 60) or 60), 1)
            record_flood_wait(wait_val)
            logger.warning(
                f"Cache forward FloodWait {wait_val}s for group "
                f"{message.media_group_id}"
            )
            if attempt > 0 or not await wait_for_cooldown(
                node, sleep_func=sleep_with_stop
            ):
                node.stat_forward(ForwardStatus.FailedForward, len(multi_media))
                return ForwardStatus.FailedForward

    if not sent:
        forward_status = ForwardStatus.FailedForward

    node.stat_forward(forward_status, len(multi_media))

    return ForwardStatus.CacheForward


def record_download_status(func):
    """Record download status"""

    @wraps(func)
    async def inner(
        client: pyrogram.client.Client,
        message: pyrogram.types.Message,
        media_types: List[str],
        file_formats: dict,
        node: TaskNode,
    ):
        if _download_cache[(node.chat_id, message.id)] is DownloadStatus.Downloading:
            return DownloadStatus.Downloading, None

        _download_cache[(node.chat_id, message.id)] = DownloadStatus.Downloading
        try:
            status, file_name = await func(
                client, message, media_types, file_formats, node
            )
        except BaseException:
            _download_cache[(node.chat_id, message.id)] = DownloadStatus.FailedDownload
            raise

        _download_cache[(node.chat_id, message.id)] = status

        return status, file_name

    return inner


async def report_bot_download_status(
    client: pyrogram.Client,
    node: TaskNode,
    download_status: DownloadStatus,
    download_size: int = 0,
):
    """
    Sends a message with the current status of the download bot.

    Parameters:
        client (pyrogram.Client): The client instance.
        node (TaskNode): The download task node.
        download_status (DownloadStatus): The current download status.

    Returns:
        None
    """
    if download_status is DownloadStatus.Paused:
        return
    node.stat(download_status)
    node.total_download_byte += download_size
    await report_bot_status(
        client,
        node,
        immediate_reply=download_status is not DownloadStatus.Downloading,
    )


async def report_bot_forward_status(
    client: pyrogram.Client,
    node: TaskNode,
    status: ForwardStatus,
):
    """
    Sends a message with the current status of the download bot.

    Parameters:
        client (pyrogram.Client): The client instance.
        node (TaskNode): The download task node.
        status (ForwardStatus): The current forward status.

    Returns:
        None
    """
    node.stat_forward(status)
    await report_bot_status(
        client,
        node,
        immediate_reply=status is not ForwardStatus.Forwarding,
    )


async def report_bot_status(
    client: pyrogram.Client,
    node: TaskNode,
    immediate_reply=False,
):
    """see _report_bot_status"""
    try:
        return await _report_bot_status(client, node, immediate_reply)
    except Exception as e:
        logger.debug(f"{e}")


def _format_eta(remaining_bytes: float, speed_bps: float) -> str:
    """Format an estimated remaining time concisely for bot cards."""
    if remaining_bytes <= 0 or speed_bps <= 0:
        return ""
    total = int(remaining_bytes / speed_bps)
    if total <= 0:
        return ""
    hours, rem = divmod(total, 3600)
    minutes, secs = divmod(rem, 60)
    if hours > 0:
        return f"{hours}h{minutes:02d}m"
    if minutes > 0:
        return f"{minutes}m{secs:02d}s"
    return f"{secs}s"


def _build_task_status_keyboard(node: TaskNode, is_finished: bool):
    """Build inline action buttons for a bot task status card."""
    if is_finished:
        return types.InlineKeyboardMarkup(
            [
                [
                    types.InlineKeyboardButton(
                        f"📊 {_t('Active Tasks')}", callback_data="menu:status"
                    ),
                    types.InlineKeyboardButton(
                        f"🏠 {_t('Main Menu')}", callback_data="menu:home"
                    ),
                ]
            ]
        )
    return types.InlineKeyboardMarkup(
        [
            [
                types.InlineKeyboardButton(
                    f"⏹ {_t('Stop')}", callback_data=f"task:stop:{node.task_id}"
                ),
                types.InlineKeyboardButton(
                    f"🔄 {_t('Refresh')}", callback_data=f"task:refresh:{node.task_id}"
                ),
                types.InlineKeyboardButton(
                    f"🏠 {_t('Main Menu')}", callback_data="menu:home"
                ),
            ]
        ]
    )


def _node_state_header(node: TaskNode) -> Tuple[str, bool]:
    """Return (status badge text, is_finished) for a TaskNode."""
    if getattr(node, "is_stop_transmission", False):
        return f"⏹ {_t('Stopped')}", True
    is_finished = False
    checker = getattr(node, "is_finish", None)
    if callable(checker):
        try:
            is_finished = bool(checker())
        except Exception:
            is_finished = False
    if is_finished:
        return f"✅ {_t('Finished')}", True
    return f"🔄 {_t('Running')}", False


async def _report_bot_status(
    client: pyrogram.Client,
    node: TaskNode,
    immediate_reply=False,
):
    """
    Sends an HTML-formatted interactive status card for a bot task.

    Parameters:
        client (pyrogram.Client): The client instance.
        node (TaskNode): The download task node.
        immediate_reply(bool): Immediate reply

    Returns:
        None
    """
    if not node.reply_message_id or not node.bot:
        return
    if getattr(node, "task_source", None) == "dm_forward" or callable(
        getattr(node, "album_card_callback", None)
    ):
        return

    if not (immediate_reply or node.can_reply()):
        return

    state_badge, is_finished = _node_state_header(node)
    task_type_obj = getattr(node, "task_type", None)
    task_type_name = getattr(task_type_obj, "name", "Download")
    task_icon = {"Download": "📥", "Forward": "↪️", "ListenForward": "📡"}.get(
        task_type_name, "📥"
    )
    chat_label = str(getattr(node, "chat_title", "") or node.chat_id)
    safe_chat_label = html.escape(chat_label)

    header_lines = [
        f"{task_icon} <b>{_t(task_type_name)} #{node.task_id}</b> · {state_badge}",
        f"💬 <b>{safe_chat_label}</b>",
    ]
    if node.start_offset_id or node.end_offset_id:
        end_label = str(node.end_offset_id) if node.end_offset_id else "∞"
        header_lines.append(
            f"🔢 {_t('Message ID')}: <code>{node.start_offset_id or 1} → {end_label}</code>"
        )

    chat_downloads = (
        get_chat_download_stats(node.chat_id, active_only=True)
        if get_download_result is _STOCK_GET_DOWNLOAD_RESULT
        else get_download_result().get(node.chat_id, {})
    )
    active_downloads: List[Tuple[Any, dict]] = []
    total_speed_bps = 0.0
    for idx, value in chat_downloads.items():
        if value.get("task_id") != node.task_id:
            continue
        total_size = max(int(value.get("total_size", 0) or 0), 0)
        down_byte = max(int(value.get("down_byte", 0) or 0), 0)
        if total_size > 0 and down_byte >= total_size:
            continue
        total_speed_bps += max(float(value.get("download_speed", 0) or 0), 0.0)
        active_downloads.append((idx, value))

    summary_lines = [
        "",
        (
            f"📥 <b>{_t('Downloading')}</b>: <code>{format_byte(node.total_download_byte)}</code>"
            + (
                f" · <code>{format_byte(total_speed_bps)}/s</code>"
                if total_speed_bps > 0 and not is_finished
                else ""
            )
        ),
        (
            f"📁 {node.total_download_task}  ·  "
            f"✅ {node.success_download_task}  ·  "
            f"❌ {node.failed_download_task}  ·  "
            f"⏩ {node.skip_download_task}"
        ),
    ]

    if node.upload_telegram_chat_id:
        node.forward_msg_detail_str = (
            f"\n🔄 <b>{_t('Forward')}</b>: "
            f"📁 {node.total_forward_task}  ·  "
            f"✅ {node.success_forward_task}  ·  "
            f"❌ {node.failed_forward_task}  ·  "
            f"⏩ {node.skip_forward_task}"
        )
    else:
        node.forward_msg_detail_str = ""

    upload_msg_detail_str = ""
    if node.upload_success_count:
        upload_msg_detail_str = (
            f"\n☁️ <b>{_t('Upload')}</b>: ✅ {node.upload_success_count}"
        )

    max_items = 6
    cloud_lines: List[str] = []
    for idx, value in list(node.cloud_drive_upload_stat_dict.items()):
        if value.transferred == value.total:
            continue
        pct_text = str(value.percentage).replace("%", "").strip()
        try:
            pct_val = int(float(pct_text))
        except (TypeError, ValueError):
            pct_val = 0
        temp_file_name = html.escape(
            truncate_filename(os.path.basename(str(value.file_name)), 48)
        )
        cloud_lines.append(
            f"• <code>#{idx}</code> {temp_file_name}\n"
            f"  <code>{create_progress_bar(pct_val)}</code> {html.escape(pct_text)}% · "
            f"{html.escape(str(value.total))} · {html.escape(str(value.speed))}"
        )
    if cloud_lines:
        shown = cloud_lines[:max_items]
        extra = len(cloud_lines) - len(shown)
        if extra > 0:
            shown.append(f"<i>… {_t('and more')} {extra}</i>")
        upload_msg_detail_str += "\n" + "\n".join(shown)

    upload_lines: List[str] = []
    for idx, value in list(node.upload_stat_dict.items()):
        if value.total_size == value.upload_size:
            continue
        temp_file_name = html.escape(
            truncate_filename(os.path.basename(str(value.file_name)), 48)
        )
        progress = (
            int(value.upload_size / value.total_size * 100)
            if value.total_size > 0
            else 0
        )
        eta = _format_eta(value.total_size - value.upload_size, value.upload_speed)
        eta_str = f" · ETA {eta}" if eta else ""
        upload_lines.append(
            f"• <code>#{idx}</code> {temp_file_name}\n"
            f"  <code>{create_progress_bar(progress)}</code> {progress}% · "
            f"{format_byte(value.total_size)} · "
            f"{format_byte(value.upload_speed)}/s{eta_str}"
        )
    upload_result_str = ""
    if upload_lines:
        shown = upload_lines[:max_items]
        extra = len(upload_lines) - len(shown)
        if extra > 0:
            shown.append(f"<i>… {_t('and more')} {extra}</i>")
        upload_result_str = f"\n\n📤 <b>{_t('Upload Progresses')}</b>:\n" + "\n".join(
            shown
        )

    download_lines: List[str] = []
    for idx, value in active_downloads:
        total_size = max(int(value.get("total_size", 0) or 0), 0)
        down_byte = max(int(value.get("down_byte", 0) or 0), 0)
        speed = max(float(value.get("download_speed", 0) or 0), 0.0)
        temp_file_name = html.escape(
            truncate_filename(os.path.basename(str(value.get("file_name", ""))), 48)
        )
        progress = int(down_byte / total_size * 100) if total_size > 0 else 0
        eta = _format_eta(total_size - down_byte, speed)
        eta_str = f" · ETA {eta}" if eta else ""
        download_lines.append(
            f"• <code>#{idx}</code> {temp_file_name}\n"
            f"  <code>{create_progress_bar(progress)}</code> {progress}% · "
            f"{format_byte(down_byte)}/{format_byte(total_size)} · "
            f"{format_byte(speed)}/s{eta_str}"
        )
    download_result_str = ""
    if download_lines:
        shown = download_lines[:max_items]
        extra = len(download_lines) - len(shown)
        if extra > 0:
            shown.append(f"<i>… {_t('and more')} {extra}</i>")
        download_result_str = (
            f"\n\n📥 <b>{_t('Download Progresses')}</b>:\n" + "\n".join(shown)
        )

    new_msg_str = (
        "\n".join(header_lines + summary_lines)
        + node.forward_msg_detail_str
        + upload_msg_detail_str
        + upload_result_str
        + download_result_str
    )

    last_finished = getattr(node, "_last_edit_finished", None)
    if new_msg_str != node.last_edit_msg or last_finished != is_finished:
        node.last_edit_msg = new_msg_str
        setattr(node, "_last_edit_finished", is_finished)
        await client.edit_message_text(
            cast(Union[int, str], node.from_user_id),
            node.reply_message_id,
            new_msg_str,
            parse_mode=pyrogram.enums.ParseMode.HTML,
            reply_markup=_build_task_status_keyboard(node, is_finished),
        )


def _create_semaphore(limit: int) -> asyncio.Semaphore:
    """Create a semaphore even on Python versions that require a current loop."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        try:
            asyncio.get_event_loop()
        except RuntimeError:
            asyncio.set_event_loop(asyncio.new_event_loop())
    return asyncio.Semaphore(limit)


def set_max_concurrent_transmissions(
    client: pyrogram.Client, max_concurrent_transmissions: int
):
    """Set maximum concurrent transmissions"""
    if getattr(client, "max_concurrent_transmissions", None):
        client.max_concurrent_transmissions = max_concurrent_transmissions
        client.save_file_semaphore = _create_semaphore(
            client.max_concurrent_transmissions
        )
        client.get_file_semaphore = _create_semaphore(
            client.max_concurrent_transmissions
        )


async def fetch_message(client: pyrogram.Client, message: pyrogram.types.Message):
    """
    This function retrieves a message from a specified chat using the Pyrogram library.
     Args:
        client (pyrogram.Client): A client instance created using Pyrogram.
        message (pyrogram.types.Message): A message instance returned from Pyrogram.
     Returns:
        pyrogram.types.Message: A message object retrieved from the specified chat.
    """
    return await client.get_messages(
        chat_id=message.chat.id,
        message_ids=message.id,
    )


async def retry(func: Callable, args: tuple = (), max_attempts=3, wait_second=15):
    """
    Asynchronously retries the provided function
    a specified number of times with a specified wait time between retries.

    :param func: The function to be retried.
    :param args: The arguments to be passed to the function.
    :param max_attempts: The maximum number of attempts to retry the function.
        Defaults to 3.
    :param wait_second: The wait time in seconds between each retry attempt.
        Defaults to 15.

    :return: The result of the function
    if it succeeds within the maximum number of attempts, otherwise None.
    """

    for attempt in range(1, max_attempts + 1):
        try:
            return await func(*args)
        except pyrogram.errors.exceptions.flood_420.FloodWait as wait_err:
            record_flood_wait(wait_err.value)
            logger.warning("bad call retry: FlowWait {}", wait_err.value)
            if attempt < max_attempts:
                await asyncio.sleep(wait_err.value)
        except Exception as e:
            logger.exception("Error: {}", e)
            if attempt < max_attempts:
                await asyncio.sleep(wait_second)

    logger.error("Failed after {} attempts", max_attempts)
    return None


async def get_media_group_with_retry(
    client: pyrogram.Client,
    chat_id: Union[int, str],
    message_id: int,
    max_attempts: int = 3,
    wait_second: int = 15,
    node: Optional[TaskNode] = None,
):
    """
    get_media_group_with_retry with global FloodWait cooldown and stop support.
    """
    flood_types = (
        pyrogram.errors.FloodWait,
        pyrogram.errors.FloodPremiumWait,
    )
    for attempt in range(1, max_attempts + 1):
        if node is not None and not await wait_for_cooldown(
            node, sleep_func=sleep_with_stop
        ):
            return types.List()
        if node is not None and getattr(node, "is_stop_transmission", False):
            return types.List()
        try:
            return await client.get_media_group(chat_id, message_id)
        except flood_types as wait_err:
            raw_wait = getattr(wait_err, "value", None)
            wait_val = 60 if raw_wait is None else max(int(raw_wait), 0)
            record_flood_wait(wait_val)
            logger.warning("Get Media Group[{}]: FlowWait {}", message_id, wait_val)
            if attempt == max_attempts:
                return types.List()
            if node is not None:
                if not await wait_for_cooldown(node, sleep_func=sleep_with_stop):
                    return types.List()
            else:
                await asyncio.sleep(wait_val)
        except Exception as e:
            if attempt == max_attempts:
                logger.error("Failed Get Media Group[{}]", message_id)
                return types.List()

            logger.exception("Get Message[{}]: Error {}", message_id, e)
            if node is not None:
                if not await sleep_with_stop(wait_second, node):
                    return types.List()
            else:
                await asyncio.sleep(wait_second)
    return types.List()


async def check_user_permission(
    client: pyrogram.Client, user_id: Union[int, str], chat_id: Union[int, str]
) -> bool:
    """
    Check if the user has permission to send videos in the group.

    Args:
        client (pyrogram.Client): A client instance created using Pyrogram.
        user_id (Union[int, str]): User Id
        chat_id (Union[int, str]): Chat Id

     Returns:
        if can_send_media_messages return True
    """
    try:
        member = await client.get_chat_member(chat_id, user_id)
        if not member:
            return False
        status = getattr(member, "status", None)
        if status in (
            enums.ChatMemberStatus.BANNED,
            enums.ChatMemberStatus.LEFT,
        ):
            return False
        if status in (
            enums.ChatMemberStatus.OWNER,
            enums.ChatMemberStatus.ADMINISTRATOR,
        ):
            return True
        if member.permissions is not None:
            return bool(member.permissions.can_send_media_messages)
        return status is enums.ChatMemberStatus.MEMBER
    except Exception as exc:
        logger.debug(f"check_user_permission failed for {user_id} in {chat_id}: {exc}")

    return False


def _slice_utf16(text: str, offset: int, length: int) -> str:
    """Slice a string by Telegram UTF-16 code unit offset and length."""
    if not text or offset < 0 or length <= 0:
        return ""
    encoded = text.encode("utf-16-le")
    start = offset * 2
    end = (offset + length) * 2
    return encoded[start:end].decode("utf-16-le", errors="ignore")


def normalize_hashtag(tag: str) -> str:
    """Normalize a hashtag (strip leading '#', whitespace, and case-fold)."""
    return str(tag or "").strip().lstrip("#").casefold()


def extract_hashtags(
    message: Any,
    caption_override: Optional[str] = None,
) -> List[str]:
    """Extract normalized hashtags from Telegram MessageEntity.HASHTAG entries."""
    found: List[str] = []
    seen: set = set()
    sources = (
        (
            (
                caption_override
                if caption_override is not None
                else (getattr(message, "caption", None) or "")
            ),
            getattr(message, "caption_entities", None) or (),
        ),
        (
            getattr(message, "text", None) or "",
            getattr(message, "entities", None) or (),
        ),
    )
    for raw_text, entities in sources:
        if not raw_text:
            continue
        for entity in entities:
            entity_type = getattr(entity, "type", None)
            if entity_type != MessageEntityType.HASHTAG:
                continue
            token = _slice_utf16(
                raw_text,
                int(getattr(entity, "offset", 0) or 0),
                int(getattr(entity, "length", 0) or 0),
            )
            norm = normalize_hashtag(token)
            if norm and norm not in seen:
                seen.add(norm)
                found.append(norm)
    return found


def set_meta_data(
    meta_data: MetaData,
    message: pyrogram.types.Message,
    caption: Optional[str] = None,
):
    """Get all meta data"""
    # message
    meta_data.message_date = getattr(message, "date", None)
    if caption:
        meta_data.message_caption = caption
    else:
        meta_data.message_caption = getattr(message, "caption", None) or ""
    meta_data.message_id = getattr(message, "id", None)

    from_user = getattr(message, "from_user", None)
    meta_data.sender_id = from_user.id if from_user else 0
    meta_data.sender_name = (from_user.username if from_user else "") or ""
    reply_msg_id = getattr(message, "reply_to_message_id", None)
    meta_data.reply_to_message_id = (
        1 if reply_msg_id is None else reply_msg_id
    )  # 1 for General

    meta_data.message_thread_id = getattr(message, "message_thread_id", 1)
    meta_data.hashtags = extract_hashtags(message, caption_override=caption)
    # media
    kind, media_obj = resolve_media_info(message, meta_data.AVAILABLE_MEDIA)
    if kind is None or media_obj is None:
        return
    meta_data.media_type = kind
    meta_data.media_file_name = getattr(media_obj, "file_name", None) or ""
    meta_data.media_file_size = getattr(media_obj, "file_size", None)
    meta_data.media_width = getattr(media_obj, "width", None)
    meta_data.media_height = getattr(media_obj, "height", None)
    meta_data.media_duration = getattr(media_obj, "duration", None)
    meta_data.file_extension = get_extension(
        media_obj.file_id, getattr(media_obj, "mime_type", ""), False
    )


_PEER_FALLBACK_ERRORS = (
    ValueError,
    KeyError,
    pyrogram.errors.PeerIdInvalid,
    pyrogram.errors.ChannelInvalid,
    pyrogram.errors.UsernameInvalid,
    pyrogram.errors.UsernameNotOccupied,
)


async def resolve_chat(client: pyrogram.Client, chat_id: Any):
    """Resolve a Telegram chat, retrying raw positive channel/supergroup IDs with ``-100``."""
    try:
        return await client.get_chat(chat_id)
    except _PEER_FALLBACK_ERRORS as first_exc:
        if isinstance(chat_id, int) and not isinstance(chat_id, bool) and chat_id > 0:
            try:
                return await client.get_chat(int(f"-100{chat_id}"))
            except Exception:
                pass
        raise first_exc


async def parse_link(client: pyrogram.Client, link_str: str):
    """Parse link"""
    link = extract_info_from_link(link_str)
    if link.comment_id:
        if link.group_id is None:
            return None, None, link.topic_id
        chat = await resolve_chat(client, link.group_id)
        linked_chat = getattr(chat, "linked_chat", None)
        if chat and linked_chat:
            return linked_chat.id, link.comment_id, link.topic_id
        return None, None, link.topic_id

    return link.group_id, link.post_id, link.topic_id


async def update_cloud_upload_stat(
    transferred: str,
    total: str,
    percentage: str,
    speed: str,
    eta: str,
    node: TaskNode,
    message_id: int,
    file_name: str,
):
    """
    Update the cloud upload statistics with the given information.

    Args:
        transferred (str): The amount of data transferred.
        total (str): The total size of the file.
        percentage (str): The percentage of the file uploaded.
        speed (str): The upload speed.
        eta (str): The estimated time of arrival for the upload to complete.
        node (TaskNode): The task node associated with the upload.
        message_id (int): The ID of the message.
        file_name (str): The name of the file being uploaded.

    Returns:
        None
    """
    node.cloud_drive_upload_stat_dict[message_id] = CloudDriveUploadStat(
        file_name=file_name,
        transferred=transferred,
        total=total,
        percentage=percentage,
        speed=speed,
        eta=eta,
    )


async def update_upload_stat(
    upload_size: int,
    total_size: int,
    message_id: int,
    file_name: str,
    start_time: float,
    node: TaskNode,
    client: pyrogram.Client,
):
    """update_upload_status"""
    cur_time = time.time()

    if node.is_stop_transmission:
        client.stop_transmission()

    # TODO(tyh): web control upload stop

    if node.upload_stat_dict.get(message_id):
        upload_stat = node.upload_stat_dict[message_id]
        elapsed = cur_time - upload_stat.last_stat_time
        if elapsed >= 1.0 or (total_size > 0 and upload_size >= total_size):
            upload_stat.upload_speed = (
                max(int((upload_size - upload_stat.upload_size) / elapsed), 0)
                if elapsed > 0
                else 0
            )
            upload_stat.last_stat_time = cur_time
        upload_stat.upload_size = upload_size

        node.upload_stat_dict[message_id] = upload_stat
    else:
        duration = cur_time - start_time
        upload_stat = UploadProgressStat(
            file_name=file_name,
            total_size=total_size,
            upload_size=upload_size,
            start_time=start_time,
            last_stat_time=cur_time,
            upload_speed=upload_size / (duration if duration > 0 else 1),
        )
        node.upload_stat_dict[message_id] = upload_stat


# pylint: enable=W0201
class HookSession(ResilientSession):
    """Hook Session with transport-429 backoff and orphan-restart guards."""

    def start_timeout(self: pyrogram.session.Session, start_timeout: int):
        """
        Set the start timeout for the session.

        Args:
            start_timeout (int): The start timeout value in seconds.

        Returns:
            None
        """
        self.START_TIMEOUT = start_timeout


# pylint: disable=all
class HookClient(pyrogram.Client):
    """Hook Client"""

    # pylint: disable=R0901
    START_TIME_OUT = 60

    def __init__(self, name: str, **kwargs):
        if "start_timeout" in kwargs:
            value = kwargs.get("start_timeout")
            if value:
                self.START_TIME_OUT = value
            kwargs.pop("start_timeout")

        super().__init__(name, **kwargs)

    async def connect(
        self,
    ) -> bool:
        """
        Connects the client to the server.

        Returns:
            bool: True if the client successfully
                connects to the server, False otherwise.

        Raises:
            ConnectionError: If the client is already connected.

        """
        if self.is_connected:  # type: ignore
            raise ConnectionError("Client is already connected")

        await self.load_session()

        self.session = HookSession(
            self,
            await self.storage.dc_id(),
            await self.storage.auth_key(),
            await self.storage.test_mode(),
        )
        self.session.start_timeout(self.START_TIME_OUT)

        await self.session.start()

        self.is_connected = True

        return bool(await self.storage.user_id())

    async def disconnect(self):
        """Disconnect client and release all pooled fast_download sessions."""
        try:
            await close_client_pools(self)
        except Exception as exc:
            logger.debug(f"HookClient close_client_pools failed: {exc}")
        return await super().disconnect()

    async def start(self):
        """
        Starts the client by performing necessary initialization steps.

        Returns:
            The initialized client instance.
        """
        is_authorized = await self.connect()

        try:
            if not is_authorized:
                await self.authorize()

            if not await self.storage.is_bot() and self.takeout:
                self.takeout_id = (
                    await self.invoke(
                        pyrogram.raw.functions.account.InitTakeoutSession()
                    )
                ).id
                logger.warning(f"Takeout session {self.takeout_id} initiated")

            await self.invoke(pyrogram.raw.functions.updates.GetState())
        except BaseException:
            await self.disconnect()
            raise
        else:
            self.me = await self.get_me()
            await self.initialize()

            return self


# pylint: disable=R0914,R0913
async def forward_messages(
    client: pyrogram.Client,
    chat_id: Union[int, str, None],
    from_chat_id: Union[int, str],
    message_ids: Union[int, Iterable[int]],
    disable_notification: Optional[bool] = None,
    schedule_date: Optional[datetime] = None,
    protect_content: Optional[bool] = None,
    drop_author: Optional[bool] = None,
    topic_id: Optional[int] = None,
    caption: Optional[str] = None,
    caption_entities: Optional[List[pyrogram.types.MessageEntity]] = None,
) -> Union["types.Message", List["types.Message"]]:
    """Forward messages of any kind."""

    is_iterable = not isinstance(message_ids, int)
    message_ids = list(message_ids) if is_iterable else [message_ids]  # type: ignore

    r = await client.invoke(
        pyrogram.raw.functions.messages.ForwardMessages(
            to_peer=cast(Any, await client.resolve_peer(cast(Any, chat_id))),
            from_peer=cast(Any, await client.resolve_peer(from_chat_id)),
            id=message_ids,
            silent=disable_notification or None,
            random_id=[client.rnd_id() for _ in message_ids],
            schedule_date=pyrogram.utils.datetime_to_timestamp(schedule_date),
            noforwards=protect_content,
            drop_author=drop_author,
            top_msg_id=topic_id,
        )
    )

    forwarded_messages = []

    users = {i.id: i for i in r.users}
    chats = {i.id: i for i in r.chats}

    for i in r.updates:
        if isinstance(
            i,
            (
                pyrogram.raw.types.UpdateNewMessage,
                pyrogram.raw.types.UpdateNewChannelMessage,
                pyrogram.raw.types.UpdateNewScheduledMessage,
            ),
        ):
            forwarded_messages.append(
                # pylint: disable=W0212
                await types.Message._parse(client, i.message, users, chats)
            )

    if caption and not is_iterable and forwarded_messages:
        await client.edit_message_caption(
            cast(Union[int, str], chat_id),
            forwarded_messages[0].id,
            caption=caption,
            caption_entities=cast(Any, caption_entities),
        )

    if not is_iterable and not forwarded_messages:
        raise RuntimeError(
            f"Failed to forward message {message_ids} from {from_chat_id}"
        )
    return types.List(forwarded_messages) if is_iterable else forwarded_messages[0]
