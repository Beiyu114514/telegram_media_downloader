"""Tests for module.pyrogram_extension."""

import asyncio
import os
import struct
import tempfile
import time
import unittest
from types import SimpleNamespace
from unittest import mock

import pyrogram
from pyrogram import enums, raw, types
from pyrogram.file_id import FileType, b64_encode, rle_encode

from module import pyrogram_extension as pe
from module.app import (
    Application,
    DownloadStatus,
    ForwardStatus,
    TaskNode,
    UploadStatus,
)


def _run(coro):
    return asyncio.run(coro)


def _file_id(ft: FileType, major: int = 4, minor: int = 0) -> str:
    if major < 4:
        decoded = struct.pack("<ii", ft.value, 2) + bytes([major])
    else:
        decoded = struct.pack("<ii", ft.value, 2) + bytes([minor, major])
    return b64_encode(rle_encode(decoded))


class HelperTestCase(unittest.TestCase):
    def test_guess_mime_and_extension(self):
        self.assertEqual(pe._guess_mime_type("video.mp4"), "video/mp4")
        self.assertIn(".mp4", pe._guess_extension("video/mp4") or "")

    def test_get_utf16_length(self):
        self.assertEqual(pe.get_utf16_length("abc"), 3)
        self.assertEqual(pe.get_utf16_length("😀"), 2)

    def test_get_media_obj(self):
        message = mock.Mock()
        for media_type, expected in [
            (enums.MessageMediaType.PHOTO, types.InputMediaPhoto),
            (enums.MessageMediaType.VIDEO, types.InputMediaVideo),
            (
                enums.MessageMediaType.AUDIO,
                types.InputMediaAudio,
            ),
            (
                enums.MessageMediaType.VOICE,
                types.InputMediaAudio,
            ),
            (
                enums.MessageMediaType.DOCUMENT,
                types.InputMediaDocument,
            ),
            (
                enums.MessageMediaType.ANIMATION,
                types.InputMediaAnimation,
            ),
        ]:
            message.media = media_type
            message.video = SimpleNamespace(width=10, height=20, duration=30)
            result = pe.get_media_obj(
                message, media="file", caption="cap", parse_mode=None
            )
            self.assertIsInstance(result, expected)

        message.media = enums.MessageMediaType.CONTACT
        self.assertIsNone(pe.get_media_obj(message, media="file"))

    def test_get_file_type_and_extension(self):
        for ft in (
            FileType.PHOTO,
            FileType.VIDEO,
            FileType.AUDIO,
            FileType.DOCUMENT,
            FileType.STICKER,
            FileType.VOICE,
            FileType.VIDEO_NOTE,
            FileType.ANIMATION,
        ):
            self.assertEqual(pe._get_file_type(_file_id(ft, major=4)), ft)
            self.assertEqual(pe._get_file_type(_file_id(ft, major=3)), ft)

        self.assertEqual(pe.get_extension("", "video/mp4"), ".unknown")
        self.assertEqual(pe.get_extension("", "video/mp4", dot=False), "unknown")

        photo_id = _file_id(FileType.PHOTO)
        self.assertEqual(pe.get_extension(photo_id, "image/jpeg"), ".jpg")

        with mock.patch.object(pe, "_guess_extension", return_value=None):
            for ft, expected in [
                (FileType.VOICE, "ogg"),
                (FileType.VIDEO, "mp4"),
                (FileType.ANIMATION, "mp4"),
                (FileType.VIDEO_NOTE, "mp4"),
                (FileType.DOCUMENT, "zip"),
                (FileType.STICKER, "webp"),
                (FileType.AUDIO, "mp3"),
                (FileType.BACKGROUND, "unknown"),
            ]:
                self.assertEqual(
                    pe.get_extension(_file_id(ft), "application/octet-stream", False),
                    expected,
                )

        with mock.patch.object(pe, "_guess_extension", return_value=".xyz"):
            self.assertEqual(
                pe.get_extension(_file_id(FileType.VIDEO), "video/mp4"), "..xyz"
            )
            self.assertEqual(
                pe.get_extension(_file_id(FileType.VIDEO), "video/mp4", dot=False),
                ".xyz",
            )

        bad = b64_encode(rle_encode(struct.pack("<ii", 999, 1) + bytes([0, 4])))
        with self.assertRaises(ValueError):
            pe._get_file_type(bad)

    def test_truncate_caption(self):
        self.assertEqual(pe.truncate_caption("", None), ("", None))
        self.assertEqual(pe.truncate_caption("abc", None, 10), ("abc", None))

        text = "a" * 20
        truncated, entities = pe.truncate_caption(text, None, 10)
        self.assertEqual(truncated, "a" * 10)
        self.assertIsNone(entities)

        entities = [
            SimpleNamespace(offset=0, length=2),
            SimpleNamespace(offset=5, length=10),
            SimpleNamespace(offset=15, length=2),
        ]
        truncated, result_entities = pe.truncate_caption(text, entities, 10)
        self.assertEqual(truncated, "a" * 10)
        self.assertEqual(len(result_entities), 2)
        self.assertEqual(result_entities[1].length, 5)

    def test_convert_entities(self):
        self.assertEqual(pe.convert_entities([]), [])
        entity = raw.types.MessageEntityBold(offset=0, length=3)
        converted = pe.convert_entities([entity])
        self.assertEqual(converted[0].offset, 0)
        self.assertEqual(converted[0].length, 3)

        mention = raw.types.InputMessageEntityMentionName(
            offset=0,
            length=2,
            user_id=raw.types.InputUser(user_id=7, access_hash=1),
        )
        converted = pe.convert_message_entity(None, mention)
        self.assertEqual(converted.type, enums.MessageEntityType.TEXT_MENTION)

        with mock.patch.object(
            pe, "convert_message_entity", side_effect=RuntimeError("bad")
        ):
            self.assertEqual(pe.convert_entities([entity]), [])

    def test_convect_caption_entities(self):
        client = mock.Mock()
        client.parser.parse = mock.AsyncMock(
            return_value={"message": "text", "entities": ["e"]}
        )
        result = _run(pe.convect_caption_entities(client, "text"))
        self.assertEqual(list(result), ["text", ["e"]])

        client.parser.parse = mock.AsyncMock(side_effect=RuntimeError("bad"))
        self.assertEqual(
            _run(pe.convect_caption_entities(client, "text")), ("text", None)
        )

    def test_process_caption(self):
        app = mock.Mock()
        app.replace_advertisement_list = ["ad"]
        app.group_add_advertisement = {1: "promo"}
        client = mock.Mock()
        client.me = SimpleNamespace(is_premium=False)
        client.parser = mock.Mock()

        self.assertIsNone(_run(pe.process_caption(client, app, 1, "", None)))

        with mock.patch.object(
            pe,
            "convect_caption_entities",
            new=mock.AsyncMock(return_value=("clean ad", [])),
        ):
            result = _run(pe.process_caption(client, app, 1, "clean ad", None))
        self.assertIn("promo", result)

        app.group_add_advertisement = {}
        with mock.patch.object(
            pe,
            "convect_caption_entities",
            new=mock.AsyncMock(side_effect=RuntimeError("bad")),
        ):
            result = _run(pe.process_caption(client, app, 1, "caption", None))
        self.assertEqual(result, "caption")

        entity = types.MessageEntity(
            type=enums.MessageEntityType.BOLD, offset=0, length=1
        )
        app.group_add_advertisement = {}
        with mock.patch.object(
            pe,
            "convect_caption_entities",
            new=mock.AsyncMock(return_value=("caption", [])),
        ), mock.patch.object(
            pyrogram.parser.Parser, "unparse", return_value="<b>caption</b>"
        ):
            result = _run(pe.process_caption(client, app, 1, "caption", [entity]))
        self.assertEqual(result, "caption")

        with mock.patch.object(
            pe,
            "convect_caption_entities",
            new=mock.AsyncMock(return_value=("caption", [entity])),
        ), mock.patch.object(
            pe, "convert_entities", return_value=[entity]
        ), mock.patch.object(
            pyrogram.parser.Parser, "unparse", return_value="<b>caption</b>"
        ):
            result = _run(pe.process_caption(client, app, 1, "caption", None))
        self.assertEqual(result, "<b>caption</b>")

        with mock.patch.object(
            pe,
            "convect_caption_entities",
            new=mock.AsyncMock(return_value=("caption", [entity])),
        ), mock.patch.object(
            pe, "convert_entities", return_value=[entity]
        ), mock.patch.object(
            pyrogram.parser.Parser,
            "unparse",
            side_effect=RuntimeError("bad"),
        ):
            result = _run(pe.process_caption(client, app, 1, "caption", None))
        self.assertEqual(result, "caption")

    def test_send_message_by_language(self):
        client = mock.Mock()
        client.send_message = mock.AsyncMock(return_value="sent")
        result = _run(
            pe.send_message_by_language(client, mock.Mock(value=2), 1, 2, ["a", "b"])
        )
        self.assertEqual(result, "sent")
        client.send_message.assert_awaited_once_with(1, "b", reply_to_message_id=2)


class DownloadThumbnailTestCase(unittest.TestCase):
    def test_download_thumbnail_without_thumbs(self):
        message = SimpleNamespace(video=SimpleNamespace(thumbs=None))
        self.assertIsNone(_run(pe.download_thumbnail(mock.Mock(), "/tmp", message)))

    def test_download_thumbnail_success(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            thumb = SimpleNamespace(file_size=3)
            message = SimpleNamespace(
                id=1,
                chat=SimpleNamespace(id=2),
                video=SimpleNamespace(thumbs=[thumb]),
            )

            def download(_thumb, file_name):
                os.makedirs(os.path.dirname(file_name), exist_ok=True)
                with open(file_name, "wb") as handle:
                    handle.write(b"abc")
                return file_name

            client = mock.Mock()
            client.get_messages = mock.AsyncMock(return_value=message)
            client.download_media = mock.AsyncMock(side_effect=download)
            result = _run(pe.download_thumbnail(client, tmp, message))
            self.assertTrue(result.endswith(".jpg"))

    def test_download_thumbnail_retries_and_gives_up(self):
        message = SimpleNamespace(
            id=1,
            chat=SimpleNamespace(id=2),
            video=SimpleNamespace(thumbs=[SimpleNamespace(file_size=3)]),
        )
        client = mock.Mock()
        client.get_messages = mock.AsyncMock(return_value=message)
        client.download_media = mock.AsyncMock(side_effect=RuntimeError("boom"))
        with mock.patch.object(pe.asyncio, "sleep", new=mock.AsyncMock()):
            result = _run(pe.download_thumbnail(client, "/tmp", message))
        self.assertIsNone(result)
        self.assertEqual(client.download_media.await_count, 3)


class UploadTestCase(unittest.TestCase):
    def test_upload_telegram_chat(self):
        app = SimpleNamespace(after_upload_telegram_delete=True)
        node = TaskNode(1, upload_telegram_chat_id=2)
        message = SimpleNamespace(media=True, media_group_id="g")
        with mock.patch.object(pe, "proc_cache_forward", new=mock.AsyncMock()) as proc:
            _run(
                pe.upload_telegram_chat(
                    mock.Mock(),
                    mock.Mock(),
                    app,
                    node,
                    message,
                    DownloadStatus.SkipDownload,
                )
            )
            proc.assert_awaited_once()

        message = SimpleNamespace(media=True, media_group_id=None)
        self.assertIsNone(
            _run(
                pe.upload_telegram_chat(
                    mock.Mock(),
                    mock.Mock(),
                    app,
                    node,
                    message,
                    DownloadStatus.SkipDownload,
                )
            )
        )

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            path = os.path.join(tmp, "f.mp4")
            open(path, "w", encoding="utf-8").close()
            with mock.patch.object(
                pe, "upload_telegram_chat_message", new=mock.AsyncMock()
            ) as upload_mock:
                _run(
                    pe.upload_telegram_chat(
                        mock.Mock(),
                        mock.Mock(),
                        app,
                        node,
                        SimpleNamespace(media=True),
                        DownloadStatus.SuccessDownload,
                        path,
                    )
                )
                upload_mock.assert_awaited_once()
            self.assertFalse(os.path.exists(path))

        with mock.patch.object(
            pe,
            "upload_telegram_chat_message",
            new=mock.AsyncMock(side_effect=RuntimeError("bad")),
        ):
            _run(
                pe.upload_telegram_chat(
                    mock.Mock(),
                    mock.Mock(),
                    app,
                    node,
                    SimpleNamespace(media=None, text="hi"),
                    DownloadStatus.SkipDownload,
                )
            )

    def test_upload_telegram_chat_message_retry_and_errors(self):
        node = TaskNode(1, upload_telegram_chat_id=2)
        message = SimpleNamespace(id=9)
        args = (mock.Mock(), mock.Mock(), mock.Mock(), node, message)

        with mock.patch.object(
            pe,
            "_upload_telegram_chat_message",
            new=mock.AsyncMock(return_value=ForwardStatus.SuccessForward),
        ), mock.patch.object(node, "stat_forward") as stat_forward:
            result = _run(pe.upload_telegram_chat_message(*args))
        self.assertEqual(result, ForwardStatus.SuccessForward)
        stat_forward.assert_called_once_with(ForwardStatus.SuccessForward)

        with mock.patch.object(
            pe,
            "_upload_telegram_chat_message",
            new=mock.AsyncMock(return_value=ForwardStatus.CacheForward),
        ), mock.patch.object(node, "stat_forward") as stat_forward:
            _run(pe.upload_telegram_chat_message(*args))
        stat_forward.assert_not_called()

        with mock.patch.object(
            pe,
            "_upload_telegram_chat_message",
            new=mock.AsyncMock(
                side_effect=[
                    pyrogram.errors.FloodWait(2),
                    ForwardStatus.SuccessForward,
                ]
            ),
        ), mock.patch.object(pe.asyncio, "sleep", new=mock.AsyncMock()) as sleep_mock:
            result = _run(pe.upload_telegram_chat_message(*args))
        self.assertEqual(result, ForwardStatus.SuccessForward)
        sleep_mock.assert_awaited_once_with(4)

        with mock.patch.object(
            pe,
            "_upload_telegram_chat_message",
            new=mock.AsyncMock(side_effect=RuntimeError("bad")),
        ):
            result = _run(pe.upload_telegram_chat_message(*args))
        self.assertEqual(result, ForwardStatus.FailedForward)


class UploadSignalMessageTestCase(unittest.TestCase):
    def _node(self, reply_to_message=None, topic_id=3):
        return SimpleNamespace(reply_to_message=reply_to_message, topic_id=topic_id)

    def _app(self, hide_file_name=False):
        return SimpleNamespace(hide_file_name=hide_file_name, temp_save_path="/tmp")

    def test_video_branches(self):
        video_msg = SimpleNamespace(
            video=SimpleNamespace(width=10, height=20, duration=30),
            photo=None,
            document=None,
            voice=None,
            video_note=None,
            text=None,
            id=1,
        )
        reply = mock.Mock()
        reply.reply_video = mock.AsyncMock()
        with mock.patch.object(
            pe, "download_thumbnail", new=mock.AsyncMock(return_value=None)
        ):
            _run(
                pe._upload_signal_message(
                    mock.Mock(),
                    mock.Mock(),
                    self._app(),
                    self._node(reply),
                    2,
                    video_msg,
                    "f.mp4",
                )
            )
        reply.reply_video.assert_awaited_once()

        upload_user = mock.Mock()
        upload_user.send_video = mock.AsyncMock()
        thumb = "/tmp/thumb.jpg"
        open(thumb, "w", encoding="utf-8").close()
        with mock.patch.object(
            pe, "download_thumbnail", new=mock.AsyncMock(return_value=thumb)
        ):
            _run(
                pe._upload_signal_message(
                    mock.Mock(),
                    upload_user,
                    self._app(True),
                    self._node(),
                    2,
                    video_msg,
                    "f.mp4",
                )
            )
        upload_user.send_video.assert_awaited_once()
        self.assertFalse(os.path.exists(thumb))

    def test_other_media_branches(self):
        message = SimpleNamespace(
            video=None,
            photo=object(),
            document=None,
            voice=None,
            video_note=None,
            text=None,
            id=1,
        )
        reply = mock.Mock()
        for attr in (
            "reply_photo",
            "reply_document",
            "reply_voice",
            "reply_video_note",
            "reply",
        ):
            setattr(reply, attr, mock.AsyncMock())
        upload_user = mock.Mock()
        for attr in (
            "send_photo",
            "send_document",
            "send_voice",
            "send_video_note",
            "send_message",
        ):
            setattr(upload_user, attr, mock.AsyncMock())

        for kind in ("photo", "document", "voice", "video_note", "text"):
            msg = SimpleNamespace(
                video=None,
                photo=None,
                document=None,
                voice=None,
                video_note=None,
                text=None,
                id=1,
            )
            setattr(msg, kind, "value")
            _run(
                pe._upload_signal_message(
                    mock.Mock(),
                    upload_user,
                    self._app(),
                    self._node(reply),
                    2,
                    msg,
                    "f.bin",
                )
            )
            _run(
                pe._upload_signal_message(
                    mock.Mock(),
                    upload_user,
                    self._app(),
                    self._node(),
                    2,
                    msg,
                    "f.bin",
                )
            )
        upload_user.send_message.assert_awaited()


class ChatMessageUploadTestCase(unittest.TestCase):
    def _node(self, **kwargs):
        node = TaskNode(1, upload_telegram_chat_id=2, **kwargs)
        node.forward_limit_call = mock.Mock()
        return node

    def _app(self):
        app = mock.Mock()
        app.forward_limit_call = mock.Mock()
        app.forward_limit_call.wait = mock.AsyncMock()
        app.replace_advertisement_list = []
        app.group_add_advertisement = {}
        app.hide_file_name = False
        app.temp_save_path = "/tmp"
        app.set_caption_name = mock.Mock()
        app.set_caption_entities = mock.Mock()
        return app

    def test_text_and_copy_paths(self):
        app = self._app()
        client = mock.Mock()
        client.me = SimpleNamespace(is_premium=False)
        client.parser = mock.Mock()
        client.parser.parse = mock.AsyncMock(
            return_value={"message": "caption", "entities": []}
        )
        client.send_message = mock.AsyncMock()

        node = self._node()
        message = SimpleNamespace(
            media=None,
            text="hello",
            caption=None,
            caption_entities=None,
            entities=None,
            media_group_id=None,
            has_protected_content=False,
        )
        with mock.patch.object(
            pe, "process_caption", new=mock.AsyncMock(return_value="hello")
        ):
            result = _run(
                pe._upload_telegram_chat_message(
                    client, mock.Mock(), app, node, message
                )
            )
        self.assertEqual(result, ForwardStatus.SuccessForward)
        client.send_message.assert_awaited_once()

        message_copy = mock.Mock()
        message_copy.copy = mock.AsyncMock()
        message_copy.media = object()
        message_copy.text = None
        message_copy.caption = "cap"
        message_copy.caption_entities = None
        message_copy.media_group_id = None
        message_copy.has_protected_content = False
        with mock.patch.object(
            pe, "process_caption", new=mock.AsyncMock(return_value="cap")
        ):
            result = _run(
                pe._upload_telegram_chat_message(
                    client, mock.Mock(), app, node, message_copy
                )
            )
        self.assertEqual(result, ForwardStatus.SuccessForward)
        message_copy.copy.assert_awaited_once()

    def test_reply_paths(self):
        app = self._app()
        client = mock.Mock()
        client.me = SimpleNamespace(is_premium=False)
        client.parser = mock.Mock()
        client.parser.parse = mock.AsyncMock(
            return_value={"message": "caption", "entities": []}
        )
        reply = mock.Mock()
        for attr in (
            "reply",
            "reply_photo",
            "reply_video",
            "reply_document",
            "reply_audio",
        ):
            setattr(reply, attr, mock.AsyncMock())

        base = dict(
            media=object(),
            caption="cap",
            caption_entities=None,
            entities=None,
            media_group_id=None,
            has_protected_content=False,
        )
        for kind in ("text", "photo", "video", "document", "audio"):
            message = mock.Mock()
            for attr in ("text", "photo", "video", "document", "audio"):
                setattr(message, attr, None)
            for key, value in base.items():
                setattr(message, key, value)
            setattr(message, kind, SimpleNamespace(file_id="fid"))
            node = self._node()
            node.reply_to_message = reply
            with mock.patch.object(
                pe, "process_caption", new=mock.AsyncMock(return_value="cap")
            ):
                _run(
                    pe._upload_telegram_chat_message(
                        client, mock.Mock(), app, node, message
                    )
                )
        reply.reply.assert_awaited()
        reply.reply_photo.assert_awaited()
        reply.reply_video.assert_awaited()
        reply.reply_document.assert_awaited()
        reply.reply_audio.assert_awaited()

    def test_protected_and_media_group_paths(self):
        app = self._app()
        client = mock.Mock()
        client.me = SimpleNamespace(is_premium=False)
        client.parser = mock.Mock()
        client.parser.parse = mock.AsyncMock(
            return_value={"message": "caption", "entities": []}
        )
        node = self._node()
        node.has_protected_content = True
        message = SimpleNamespace(
            media=object(),
            text=None,
            caption="cap",
            caption_entities=[object()],
            entities=None,
            media_group_id="g1",
            has_protected_content=True,
            id=5,
        )
        with mock.patch.object(
            pe, "process_caption", new=mock.AsyncMock(return_value="cap")
        ), mock.patch.object(
            pe,
            "forward_multi_media",
            new=mock.AsyncMock(return_value=ForwardStatus.CacheForward),
        ) as forward_multi:
            result = _run(
                pe._upload_telegram_chat_message(
                    client, mock.Mock(), app, node, message
                )
            )
        self.assertEqual(result, ForwardStatus.CacheForward)
        app.set_caption_name.assert_called_once()
        app.set_caption_entities.assert_called_once()
        forward_multi.assert_awaited_once()

        node = self._node()
        node.has_protected_content = True
        message = SimpleNamespace(
            media=object(),
            text=None,
            caption=None,
            caption_entities=None,
            entities=None,
            media_group_id=None,
            has_protected_content=True,
            id=5,
        )
        with mock.patch.object(
            pe, "process_caption", new=mock.AsyncMock(return_value=None)
        ), mock.patch.object(
            pe, "_upload_signal_message", new=mock.AsyncMock()
        ) as signal_mock:
            result = _run(
                pe._upload_telegram_chat_message(
                    client, mock.Mock(), app, node, message, "f.mp4"
                )
            )
        self.assertEqual(result, ForwardStatus.SuccessForward)
        signal_mock.assert_awaited_once()


class ForwardMultiMediaTestCase(unittest.TestCase):
    def _node(self):
        node = TaskNode(1, upload_telegram_chat_id=2)
        node.media_group_ids = {}
        node.download_status = {}
        node.upload_status = {}
        return node

    def test_skip_when_media_missing(self):
        node = self._node()
        message = mock.Mock()
        message.media = SimpleNamespace(value="photo")
        message.media_group_id = "g"
        message.id = 1
        with mock.patch.object(pe, "get_media_obj", return_value=mock.Mock()):
            setattr(message, "photo", None)
            result = _run(
                pe.forward_multi_media(
                    mock.Mock(), mock.Mock(), mock.Mock(), node, message
                )
            )
        self.assertEqual(result, ForwardStatus.SkipForward)

    def test_media_group_fetch_failure(self):
        node = self._node()
        message = mock.Mock()
        message.media = SimpleNamespace(value="photo")
        message.media_group_id = "g"
        message.id = 1
        message.photo = SimpleNamespace(file_id="fid")
        with mock.patch.object(
            pe, "get_media_obj", return_value=mock.Mock()
        ), mock.patch.object(
            pe, "get_media_group_with_retry", new=mock.AsyncMock(return_value=[])
        ):
            result = _run(
                pe.forward_multi_media(
                    mock.Mock(), mock.Mock(), mock.Mock(), node, message
                )
            )
        self.assertEqual(result, ForwardStatus.FailedForward)

    def test_upload_and_forward(self):
        node = self._node()
        message = mock.Mock()
        message.media = SimpleNamespace(value="photo")
        message.media_group_id = "g"
        message.id = 1
        message.photo = SimpleNamespace(file_id="fid")
        message.video = None
        messages = [SimpleNamespace(id=1), SimpleNamespace(id=2)]
        media_obj = mock.Mock()
        media_obj.thumb = None
        app = mock.Mock()
        app.hide_file_name = False
        app.temp_save_path = "/tmp"
        with mock.patch.object(
            pe, "get_media_obj", return_value=media_obj
        ), mock.patch.object(
            pe,
            "get_media_group_with_retry",
            new=mock.AsyncMock(return_value=messages),
        ), mock.patch.object(
            pe, "cache_media", new=mock.AsyncMock(return_value="cached")
        ) as cache_mock, mock.patch.object(
            pe,
            "proc_cache_forward",
            new=mock.AsyncMock(return_value=ForwardStatus.CacheForward),
        ) as proc_mock:
            result = _run(
                pe.forward_multi_media(
                    mock.Mock(),
                    mock.Mock(),
                    app,
                    node,
                    message,
                    caption="cap",
                    file_name="f.jpg",
                )
            )
        self.assertEqual(result, ForwardStatus.CacheForward)
        cache_mock.assert_awaited_once()
        proc_mock.assert_awaited_once()
        self.assertEqual(node.media_group_ids["g"][1], "cached")

    def test_upload_failure_and_existing_cache(self):
        node = self._node()
        message = mock.Mock()
        message.media = SimpleNamespace(value="photo")
        message.media_group_id = "g"
        message.id = 1
        message.photo = SimpleNamespace(file_id="fid")
        message.video = None
        media_obj = mock.Mock()
        media_obj.thumb = None
        with mock.patch.object(
            pe, "get_media_obj", return_value=media_obj
        ), mock.patch.object(
            pe,
            "get_media_group_with_retry",
            new=mock.AsyncMock(return_value=[SimpleNamespace(id=1)]),
        ), mock.patch.object(
            pe,
            "cache_media",
            new=mock.AsyncMock(side_effect=RuntimeError("bad")),
        ):
            result = _run(
                pe.forward_multi_media(
                    mock.Mock(), mock.Mock(), mock.Mock(), node, message
                )
            )
        self.assertEqual(result, ForwardStatus.FailedForward)
        self.assertEqual(node.upload_status[1], UploadStatus.FailedUpload)

        node = self._node()
        node.media_group_ids = {"g": {1: "cached"}}
        with mock.patch.object(
            pe, "get_media_obj", return_value=media_obj
        ), mock.patch.object(
            pe,
            "proc_cache_forward",
            new=mock.AsyncMock(return_value=ForwardStatus.CacheForward),
        ) as proc_mock:
            result = _run(
                pe.forward_multi_media(
                    mock.Mock(), mock.Mock(), mock.Mock(), node, message
                )
            )
        self.assertEqual(result, ForwardStatus.CacheForward)
        proc_mock.assert_awaited_once()

    def test_video_thumbnail_cleanup(self):
        node = self._node()
        message = mock.Mock()
        message.media = SimpleNamespace(value="video")
        message.media_group_id = "g"
        message.id = 1
        message.video = SimpleNamespace(file_id="vid")
        media_obj = mock.Mock()
        thumb_path = "/tmp/thumb-test.jpg"
        open(thumb_path, "w", encoding="utf-8").close()
        media_obj.thumb = thumb_path
        app = mock.Mock(hide_file_name=True, temp_save_path="/tmp")
        with mock.patch.object(
            pe, "get_media_obj", return_value=media_obj
        ), mock.patch.object(
            pe,
            "get_media_group_with_retry",
            new=mock.AsyncMock(return_value=[SimpleNamespace(id=1)]),
        ), mock.patch.object(
            pe,
            "download_thumbnail",
            new=mock.AsyncMock(return_value=thumb_path),
        ), mock.patch.object(
            pe, "cache_media", new=mock.AsyncMock(return_value="cached")
        ), mock.patch.object(
            pe,
            "proc_cache_forward",
            new=mock.AsyncMock(return_value=ForwardStatus.CacheForward),
        ):
            _run(
                pe.forward_multi_media(
                    mock.Mock(),
                    mock.Mock(),
                    app,
                    node,
                    message,
                    file_name="f.mp4",
                )
            )
        self.assertFalse(os.path.exists(thumb_path))


class ProcCacheForwardTestCase(unittest.TestCase):
    def _node(self):
        node = TaskNode(1, upload_telegram_chat_id=2, topic_id=3)
        node.media_group_ids = {}
        node.download_status = {}
        node.upload_status = {}
        return node

    def test_no_media_group_returns(self):
        node = self._node()
        message = SimpleNamespace(media_group_id="g")
        self.assertIsNone(
            _run(pe.proc_cache_forward(mock.Mock(), node, message, False, mock.Mock()))
        )

    def test_waiting_states_return_cache(self):
        node = self._node()
        node.media_group_ids = {"g": {1: "item"}}
        node.download_status = {1: DownloadStatus.Downloading}
        node.upload_status = {1: UploadStatus.Uploading}
        message = SimpleNamespace(media_group_id="g")
        result = _run(
            pe.proc_cache_forward(mock.Mock(), node, message, True, mock.Mock())
        )
        self.assertEqual(result, ForwardStatus.CacheForward)

        node.download_status = {1: DownloadStatus.SuccessDownload}
        node.upload_status = {1: None}
        result = _run(
            pe.proc_cache_forward(mock.Mock(), node, message, True, mock.Mock())
        )
        self.assertEqual(result, ForwardStatus.CacheForward)

        node.upload_status = {1: UploadStatus.SkipUpload}
        result = _run(
            pe.proc_cache_forward(mock.Mock(), node, message, True, mock.Mock())
        )
        self.assertEqual(result, ForwardStatus.SkipForward)

    def test_send_media_group_success_and_reply(self):
        node = self._node()
        item1 = SimpleNamespace(message="cap", entities=["e"])
        item2 = SimpleNamespace(message="", entities=None)
        item3 = SimpleNamespace(message="", entities=None)
        node.media_group_ids = {"g": {1: item1, 2: item2, 3: item3}}
        node.download_status = {
            1: DownloadStatus.SuccessDownload,
            2: DownloadStatus.SuccessDownload,
            3: DownloadStatus.SuccessDownload,
        }
        node.upload_status = {
            1: UploadStatus.SuccessUpload,
            2: UploadStatus.SuccessUpload,
            3: UploadStatus.SuccessUpload,
        }
        message = SimpleNamespace(media_group_id="g")
        reply = SimpleNamespace(
            id=7,
            chat=SimpleNamespace(type=enums.ChatType.CHANNEL, id=9),
            message_thread_id=8,
            business_connection_id="biz",
        )
        node.reply_to_message = reply
        with mock.patch.object(
            pe, "send_media_group_v2", new=mock.AsyncMock(return_value=True)
        ) as send_mock, mock.patch.object(node, "stat_forward") as stat_mock:
            result = _run(
                pe.proc_cache_forward(mock.Mock(), node, message, False, mock.Mock())
            )
        self.assertEqual(result, ForwardStatus.CacheForward)
        send_mock.assert_awaited_once()
        args = send_mock.await_args
        self.assertEqual(args.args[1], 9)
        self.assertEqual(args.kwargs["reply_to_message_id"], 7)
        self.assertEqual(args.kwargs["message_thread_id"], 8)
        # Only the first item keeps caption.
        self.assertEqual(item1.entities, ["e"])
        self.assertIsNone(item2.entities)
        stat_mock.assert_called_once()
        self.assertNotIn("g", node.media_group_ids)

    def test_send_media_group_failure_and_private_reply(self):
        node = self._node()
        node.media_group_ids = {"g": {1: SimpleNamespace(message="cap")}}
        node.download_status = {1: DownloadStatus.SuccessDownload}
        node.upload_status = {1: UploadStatus.SuccessUpload}
        node.reply_to_message = SimpleNamespace(
            id=7,
            chat=SimpleNamespace(type=enums.ChatType.PRIVATE, id=9),
            message_thread_id=None,
            business_connection_id=None,
        )
        message = SimpleNamespace(media_group_id="g")
        with mock.patch.object(
            pe, "send_media_group_v2", new=mock.AsyncMock(return_value=None)
        ) as send_mock, mock.patch.object(node, "stat_forward") as stat_mock:
            result = _run(
                pe.proc_cache_forward(mock.Mock(), node, message, False, mock.Mock())
            )
        self.assertEqual(result, ForwardStatus.CacheForward)
        self.assertIsNone(send_mock.await_args.kwargs["reply_to_message_id"])
        stat_mock.assert_called_once_with(ForwardStatus.FailedForward, 1)

    def test_skipped_items_are_ignored(self):
        node = self._node()
        node.media_group_ids = {"g": {1: "item1", 2: "item2"}}
        node.download_status = {1: DownloadStatus.SkipDownload}
        node.upload_status = {
            1: UploadStatus.SuccessUpload,
            2: UploadStatus.SuccessUpload,
        }
        message = SimpleNamespace(media_group_id="g")
        with mock.patch.object(
            pe, "send_media_group_v2", new=mock.AsyncMock(return_value=True)
        ) as send_mock:
            result = _run(
                pe.proc_cache_forward(mock.Mock(), node, message, False, mock.Mock())
            )
        self.assertEqual(result, ForwardStatus.CacheForward)
        self.assertEqual(send_mock.await_args.args[2], ["item2"])


class StatusAndUtilityTestCase(unittest.TestCase):
    def setUp(self):
        pe.reset_download_cache()

    def test_record_download_status_decorator(self):
        calls = []

        @pe.record_download_status
        async def download(client, message, media_types, file_formats, node):
            calls.append(1)
            return DownloadStatus.SuccessDownload, "file.mp4"

        node = TaskNode(1)
        message = SimpleNamespace(id=2)
        result = _run(download(mock.Mock(), message, [], {}, node))
        self.assertEqual(result, (DownloadStatus.SuccessDownload, "file.mp4"))
        node2 = TaskNode(1)
        # cache hit path (still Downloading)
        pe._download_cache[(1, 2)] = DownloadStatus.Downloading
        result = _run(download(mock.Mock(), message, [], {}, node2))
        self.assertEqual(result, (DownloadStatus.Downloading, None))
        self.assertEqual(len(calls), 1)

    def test_report_bot_status_helpers(self):
        node = TaskNode(1)
        with mock.patch.object(
            pe, "report_bot_status", new=mock.AsyncMock()
        ) as report_mock, mock.patch.object(node, "stat") as stat_mock:
            _run(
                pe.report_bot_download_status(
                    mock.Mock(), node, DownloadStatus.SuccessDownload, 10
                )
            )
            stat_mock.assert_called_once_with(DownloadStatus.SuccessDownload)
            self.assertEqual(node.total_download_byte, 10)
            report_mock.assert_awaited_once()

        with mock.patch.object(
            pe, "report_bot_status", new=mock.AsyncMock()
        ) as report_mock, mock.patch.object(node, "stat_forward") as stat_mock:
            _run(
                pe.report_bot_forward_status(
                    mock.Mock(), node, ForwardStatus.SuccessForward
                )
            )
            stat_mock.assert_called_once_with(ForwardStatus.SuccessForward)
            report_mock.assert_awaited_once()

        with mock.patch.object(
            pe,
            "_report_bot_status",
            new=mock.AsyncMock(side_effect=RuntimeError("bad")),
        ):
            self.assertIsNone(_run(pe.report_bot_status(mock.Mock(), node)))

    def test_report_bot_status_full(self):
        node = TaskNode(1, from_user_id=5, reply_message_id=6)
        node.upload_telegram_chat_id = 2
        node.bot = object()
        node.task_id = 1
        node.total_download_task = 3
        node.success_download_task = 1
        node.failed_download_task = 1
        node.skip_download_task = 1
        node.upload_success_count = 1
        node.upload_stat_dict = {
            1: SimpleNamespace(
                file_name="up.mp4",
                total_size=100,
                upload_size=50,
                upload_speed=10,
            )
        }
        node.cloud_drive_upload_stat_dict = {
            2: SimpleNamespace(
                file_name="cloud.mp4",
                transferred="1",
                total="2",
                percentage="50%",
                speed="10",
            )
        }
        download_result = {
            1: {
                1: {
                    "task_id": 1,
                    "down_byte": 50,
                    "total_size": 100,
                    "file_name": "down.mp4",
                    "download_speed": 10,
                }
            }
        }
        client = mock.Mock()
        client.edit_message_text = mock.AsyncMock()
        with mock.patch.object(pe, "get_download_result", return_value=download_result):
            _run(pe._report_bot_status(client, node, immediate_reply=True))
        client.edit_message_text.assert_awaited_once()
        self.assertIn("Download Progresses", node.last_edit_msg)

        # unchanged message is not edited again
        client.edit_message_text.reset_mock()
        with mock.patch.object(pe, "get_download_result", return_value=download_result):
            _run(pe._report_bot_status(client, node, immediate_reply=True))
        client.edit_message_text.assert_not_awaited()

    def test_report_bot_status_early_returns(self):
        node = TaskNode(1)
        self.assertIsNone(_run(pe._report_bot_status(mock.Mock(), node)))
        node.reply_message_id = 1
        node.bot = object()
        node.last_reply_time = time.time() + 100
        with mock.patch.object(node, "can_reply", return_value=False):
            self.assertIsNone(_run(pe._report_bot_status(mock.Mock(), node)))

    def test_set_max_concurrent_transmissions(self):
        client = SimpleNamespace(max_concurrent_transmissions=1)
        pe.set_max_concurrent_transmissions(client, 3)
        self.assertEqual(client.max_concurrent_transmissions, 3)
        self.assertEqual(client.save_file_semaphore._value, 3)
        self.assertEqual(client.get_file_semaphore._value, 3)

        empty = SimpleNamespace()
        pe.set_max_concurrent_transmissions(empty, 3)
        self.assertFalse(hasattr(empty, "max_concurrent_transmissions"))

    def test_fetch_message(self):
        client = mock.Mock()
        client.get_messages = mock.AsyncMock(return_value="msg")
        message = SimpleNamespace(id=2, chat=SimpleNamespace(id=1))
        self.assertEqual(_run(pe.fetch_message(client, message)), "msg")
        client.get_messages.assert_awaited_once_with(chat_id=1, message_ids=2)

    def test_retry(self):
        async def ok(*args):
            return args

        self.assertEqual(_run(pe.retry(ok, (1, 2))), (1, 2))

        attempts = {"n": 0}

        async def flood(*_args):
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise pyrogram.errors.FloodWait(2)
            return "ok"

        with mock.patch.object(
            pe.asyncio, "sleep", new=mock.AsyncMock()
        ) as sleep_mock, mock.patch.object(pe, "record_flood_wait") as record:
            self.assertEqual(_run(pe.retry(flood)), "ok")
        record.assert_called_once_with(2)
        sleep_mock.assert_awaited_once_with(2)

        async def fail(*_args):
            raise RuntimeError("bad")

        with mock.patch.object(pe.asyncio, "sleep", new=mock.AsyncMock()):
            self.assertIsNone(_run(pe.retry(fail, max_attempts=2, wait_second=1)))

    def test_get_media_group_with_retry(self):
        client = mock.Mock()
        client.get_media_group = mock.AsyncMock(return_value=["m"])
        self.assertEqual(_run(pe.get_media_group_with_retry(client, 1, 2)), ["m"])

        client.get_media_group = mock.AsyncMock(
            side_effect=[RuntimeError("bad"), ["m"]]
        )
        with mock.patch.object(pe.asyncio, "sleep", new=mock.AsyncMock()):
            self.assertEqual(_run(pe.get_media_group_with_retry(client, 1, 2)), ["m"])

        client.get_media_group = mock.AsyncMock(side_effect=RuntimeError("bad"))
        with mock.patch.object(pe.asyncio, "sleep", new=mock.AsyncMock()):
            result = _run(pe.get_media_group_with_retry(client, 1, 2, max_attempts=2))
        self.assertEqual(len(result), 0)

    def test_check_user_permission(self):
        client = mock.Mock()
        client.get_chat_member = mock.AsyncMock(
            return_value=SimpleNamespace(
                status=pe.enums.ChatMemberStatus.MEMBER, permissions=None
            )
        )
        self.assertTrue(_run(pe.check_user_permission(client, 1, 2)))
        client.get_chat_member = mock.AsyncMock(
            return_value=SimpleNamespace(
                status=pe.enums.ChatMemberStatus.BANNED, permissions=None
            )
        )
        self.assertFalse(_run(pe.check_user_permission(client, 1, 2)))
        client.get_chat_member = mock.AsyncMock(
            return_value=SimpleNamespace(
                permissions=SimpleNamespace(can_send_media_messages=True)
            )
        )
        self.assertTrue(_run(pe.check_user_permission(client, 1, 2)))
        client.get_chat_member = mock.AsyncMock(
            return_value=SimpleNamespace(
                permissions=SimpleNamespace(can_send_media_messages=False)
            )
        )
        self.assertFalse(_run(pe.check_user_permission(client, 1, 2)))
        client.get_chat_member = mock.AsyncMock(side_effect=RuntimeError("bad"))
        self.assertFalse(_run(pe.check_user_permission(client, 1, 2)))

    def test_set_meta_data(self):
        meta = SimpleNamespace(
            AVAILABLE_MEDIA=["photo", "video"],
            message_date=None,
            message_caption="",
            message_id=None,
            sender_id=0,
            sender_name="",
            reply_to_message_id=1,
            message_thread_id=1,
            media_type=None,
            media_file_name="",
            media_file_size=None,
            media_width=None,
            media_height=None,
            media_duration=None,
            file_extension=None,
        )
        message = SimpleNamespace(
            date="date",
            caption="cap",
            id=1,
            from_user=SimpleNamespace(id=9, username="user"),
            reply_to_message_id=2,
            message_thread_id=3,
            photo=None,
            video=SimpleNamespace(
                file_id=_file_id(FileType.VIDEO),
                file_name="v.mp4",
                file_size=10,
                width=1,
                height=2,
                duration=3,
                mime_type="video/mp4",
            ),
        )
        pe.set_meta_data(meta, message)
        self.assertEqual(meta.media_type, "video")
        self.assertEqual(meta.file_extension, ".mp4")

        meta2 = SimpleNamespace(
            AVAILABLE_MEDIA=["photo"],
            message_caption="",
        )
        pe.set_meta_data(
            meta2,
            SimpleNamespace(date=None, caption="", id=1, from_user=None, photo=None),
        )

    def test_parse_link(self):
        client = mock.Mock()
        client.get_chat = mock.AsyncMock(
            return_value=SimpleNamespace(linked_chat=SimpleNamespace(id=-100))
        )
        with mock.patch.object(
            pe,
            "extract_info_from_link",
            return_value=SimpleNamespace(
                group_id=1, comment_id=2, topic_id=3, post_id=4
            ),
        ):
            self.assertEqual(_run(pe.parse_link(client, "link")), (-100, 2, 3))
        with mock.patch.object(
            pe,
            "extract_info_from_link",
            return_value=SimpleNamespace(
                group_id=1, comment_id=None, topic_id=3, post_id=4
            ),
        ):
            self.assertEqual(_run(pe.parse_link(client, "link")), (1, 4, 3))

    def test_resolve_chat_retries_raw_positive_id_with_channel_prefix(self):
        channel = SimpleNamespace(id=-1002305214820, title="Private Channel")
        client = mock.Mock()
        client.get_chat = mock.AsyncMock(
            side_effect=[pe.pyrogram.errors.PeerIdInvalid(), channel]
        )
        resolved = _run(pe.resolve_chat(client, 2305214820))
        self.assertIs(resolved, channel)
        self.assertEqual(
            [c.args[0] for c in client.get_chat.call_args_list],
            [2305214820, -1002305214820],
        )

        # Does not mask FloodWait with a second lookup
        fw_client = mock.Mock()
        fw_client.get_chat = mock.AsyncMock(side_effect=pe.pyrogram.errors.FloodWait(5))
        with self.assertRaises(pe.pyrogram.errors.FloodWait):
            _run(pe.resolve_chat(fw_client, 2305214820))
        self.assertEqual(fw_client.get_chat.call_count, 1)

        # Re-raises original error if -100 retry also fails
        miss_client = mock.Mock()
        miss_client.get_chat = mock.AsyncMock(
            side_effect=[ValueError("bad user"), ValueError("bad channel")]
        )
        with self.assertRaisesRegex(ValueError, "bad user"):
            _run(pe.resolve_chat(miss_client, 2305214820))

    def test_update_cloud_upload_stat(self):
        node = SimpleNamespace(cloud_drive_upload_stat_dict={})
        _run(pe.update_cloud_upload_stat("1", "2", "50", "3", "4", node, 9, "f"))
        self.assertIn(9, node.cloud_drive_upload_stat_dict)

    def test_update_upload_stat(self):
        node = TaskNode(1)
        client = mock.Mock()
        now = 1000.0
        with mock.patch.object(pe.time, "time", return_value=now):
            _run(pe.update_upload_stat(10, 100, 1, "f", now - 2, node, client))
        self.assertIn(1, node.upload_stat_dict)

        stat = node.upload_stat_dict[1]
        stat.last_stat_time = now - 2
        with mock.patch.object(pe.time, "time", return_value=now):
            _run(pe.update_upload_stat(30, 100, 1, "f", now - 2, node, client))
        self.assertEqual(stat.upload_size, 30)
        self.assertGreaterEqual(stat.upload_speed, 0)

        node.is_stop_transmission = True
        with mock.patch.object(pe.time, "time", return_value=now):
            _run(pe.update_upload_stat(40, 100, 1, "f", now - 2, node, client))
        client.stop_transmission.assert_called_once()

    def test_update_upload_stat_without_existing(self):
        node = TaskNode(1)
        now = 500.0
        with mock.patch.object(pe.time, "time", return_value=now):
            _run(pe.update_upload_stat(10, 100, 5, "f", now - 1, node, mock.Mock()))
        self.assertEqual(node.upload_stat_dict[5].upload_speed, 10)


class HookSessionAndClientTestCase(unittest.TestCase):
    def test_hook_session_start_timeout(self):
        from module.fast_download import ResilientSession

        self.assertTrue(issubclass(pe.HookSession, ResilientSession))
        session = SimpleNamespace()
        pe.HookSession.start_timeout(session, 42)
        self.assertEqual(session.START_TIMEOUT, 42)

    def test_hook_client_init(self):
        with mock.patch.object(pyrogram.Client, "__init__", return_value=None):
            client = pe.HookClient("name", start_timeout=10)
            self.assertEqual(client.START_TIME_OUT, 10)
            client = pe.HookClient("name", start_timeout=0)
            self.assertEqual(client.START_TIME_OUT, 60)
            client = pe.HookClient("name")
            self.assertEqual(client.START_TIME_OUT, 60)

    def test_hook_client_connect(self):
        client = object.__new__(pe.HookClient)
        client.is_connected = True
        with self.assertRaises(ConnectionError):
            _run(client.connect())

        client.is_connected = False
        client.START_TIME_OUT = 33
        client.load_session = mock.AsyncMock()
        client.storage = mock.Mock()
        client.storage.dc_id = mock.AsyncMock(return_value=1)
        client.storage.auth_key = mock.AsyncMock(return_value=b"key")
        client.storage.test_mode = mock.AsyncMock(return_value=False)
        client.storage.user_id = mock.AsyncMock(return_value=99)
        session = mock.Mock()
        session.start = mock.AsyncMock()
        session.start_timeout = mock.Mock()
        with mock.patch.object(pe, "HookSession", return_value=session) as hs:
            result = _run(client.connect())
        self.assertTrue(result)
        self.assertTrue(client.is_connected)
        session.start_timeout.assert_called_once_with(33)
        session.start.assert_awaited_once()

    def test_hook_client_start_success_and_error(self):
        client = object.__new__(pe.HookClient)
        client.connect = mock.AsyncMock(return_value=False)
        client.authorize = mock.AsyncMock()
        client.storage = mock.Mock()
        client.storage.is_bot = mock.AsyncMock(return_value=False)
        client.takeout = True
        client.invoke = mock.AsyncMock(return_value=SimpleNamespace(id=123))
        client.get_me = mock.AsyncMock(return_value="me")
        client.initialize = mock.AsyncMock()
        client.disconnect = mock.AsyncMock()
        result = _run(client.start())
        self.assertIs(result, client)
        self.assertEqual(client.takeout_id, 123)
        self.assertEqual(client.me, "me")

        client = object.__new__(pe.HookClient)
        client.connect = mock.AsyncMock(return_value=True)
        client.storage = mock.Mock()
        client.storage.is_bot = mock.AsyncMock(return_value=True)
        client.takeout = False
        client.invoke = mock.AsyncMock(side_effect=RuntimeError("bad"))
        client.disconnect = mock.AsyncMock()
        with self.assertRaises(RuntimeError):
            _run(client.start())
        client.disconnect.assert_awaited_once()


class ForwardMessagesTestCase(unittest.TestCase):
    def test_forward_messages_single_and_multiple(self):
        client = mock.Mock()
        client.resolve_peer = mock.AsyncMock(return_value="peer")
        client.rnd_id = mock.Mock(return_value=1)
        client.invoke = mock.AsyncMock(
            return_value=SimpleNamespace(users=[], chats=[], updates=[])
        )
        update = raw.types.UpdateNewMessage(message=object(), pts=1, pts_count=1)
        client.invoke.return_value.updates = [update]
        client.edit_message_caption = mock.AsyncMock()
        parsed = SimpleNamespace(id=10)
        with mock.patch.object(
            types.Message, "_parse", new=mock.AsyncMock(return_value=parsed)
        ):
            result = _run(
                pe.forward_messages(client, 1, 2, 5, caption="new", caption_entities=[])
            )
        self.assertIs(result, parsed)
        client.edit_message_caption.assert_awaited_once()

        client.edit_message_caption.reset_mock()
        with mock.patch.object(
            types.Message, "_parse", new=mock.AsyncMock(return_value=parsed)
        ):
            result = _run(pe.forward_messages(client, 1, 2, [5, 6], caption="new"))
        self.assertEqual(len(result), 1)
        client.edit_message_caption.assert_not_awaited()
