"""Tests for module.send_media_group_v2."""

import asyncio
import io
import os
import tempfile
import unittest
from unittest import mock

from pyrogram import raw, types

from module import send_media_group_v2 as smg


class _FakeClient:
    def __init__(self):
        self.resolve_peer = mock.AsyncMock(return_value="peer")
        self.save_file = mock.AsyncMock(return_value="saved-file")
        self.guess_mime_type = mock.Mock(return_value="")
        self.rnd_id = mock.Mock(return_value=42)
        self.parser = mock.Mock()
        self.parser.parse = mock.AsyncMock(
            return_value={"message": "cap", "entities": []}
        )
        self.invoke = mock.AsyncMock(
            return_value=mock.Mock(
                photo=mock.Mock(id=1, access_hash=2, file_reference=b"ref"),
                document=mock.Mock(id=3, access_hash=4, file_reference=b"ref"),
            )
        )


def _run(coro):
    return asyncio.run(coro)


class CacheMediaTestCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.tmp = self._tmp.name
        self.file_path = os.path.join(self.tmp, "clip.mp4")
        with open(self.file_path, "wb") as handle:
            handle.write(b"data")

    def tearDown(self):
        self._tmp.cleanup()

    def _assert_common(self, result, client):
        self.assertIsInstance(result, raw.types.InputSingleMedia)
        self.assertEqual(result.random_id, 42)
        client.parser.parse.assert_awaited_once_with("cap", None)
        client.parser.parse.reset_mock()

    def test_photo_branches(self):
        client = _FakeClient()
        photo_file = os.path.join(self.tmp, "photo.jpg")
        with open(photo_file, "wb") as handle:
            handle.write(b"jpg")

        result = _run(
            smg.cache_media(
                client, 1, types.InputMediaPhoto(media=photo_file, caption="cap")
            )
        )
        self._assert_common(result, client)
        self.assertIsInstance(result.media, raw.types.InputMediaPhoto)

        result = _run(
            smg.cache_media(
                client,
                1,
                types.InputMediaPhoto(media="https://example.com/a.jpg", caption="cap"),
            )
        )
        self._assert_common(result, client)

        sentinel = raw.types.InputMediaPhoto(
            id=raw.types.InputPhoto(id=9, access_hash=8, file_reference=b"r")
        )
        with mock.patch(
            "module.send_media_group_v2.utils.get_input_media_from_file_id",
            return_value=sentinel,
        ) as get_input_media:
            result = _run(
                smg.cache_media(
                    client,
                    1,
                    types.InputMediaPhoto(media="photo-file-id", caption="cap"),
                )
            )
            get_input_media.assert_called_once()
        self.assertIs(result.media, sentinel)

        result = _run(
            smg.cache_media(
                client,
                1,
                types.InputMediaPhoto(media=io.BytesIO(b"data"), caption="cap"),
            )
        )
        self.assertIsInstance(result.media, raw.types.InputMediaPhoto)

    def test_video_branches(self):
        client = _FakeClient()

        result = _run(
            smg.cache_media(
                client,
                1,
                types.InputMediaVideo(
                    media=self.file_path,
                    thumb=None,
                    caption="cap",
                    width=10,
                    height=20,
                    duration=5,
                ),
            )
        )
        self._assert_common(result, client)
        self.assertIsInstance(result.media, raw.types.InputMediaDocument)

        result = _run(
            smg.cache_media(
                client,
                1,
                types.InputMediaVideo(media="https://example.com/a.mp4", caption="cap"),
            )
        )
        self._assert_common(result, client)

        sentinel = raw.types.InputMediaDocument(
            id=raw.types.InputDocument(id=1, access_hash=2, file_reference=b"r")
        )
        with mock.patch(
            "module.send_media_group_v2.utils.get_input_media_from_file_id",
            return_value=sentinel,
        ):
            result = _run(
                smg.cache_media(
                    client,
                    1,
                    types.InputMediaVideo(media="video-file-id", caption="cap"),
                )
            )
        self.assertIs(result.media, sentinel)

        result = _run(
            smg.cache_media(
                client,
                1,
                types.InputMediaVideo(media=io.BytesIO(b"data"), caption="cap"),
            )
        )
        self.assertIsInstance(result.media, raw.types.InputMediaDocument)

    def test_audio_branches(self):
        client = _FakeClient()
        audio_file = os.path.join(self.tmp, "track.mp3")
        with open(audio_file, "wb") as handle:
            handle.write(b"mp3")

        result = _run(
            smg.cache_media(
                client,
                1,
                types.InputMediaAudio(
                    media=audio_file, caption="cap", duration=3, title="t"
                ),
            )
        )
        self._assert_common(result, client)
        self.assertIsInstance(result.media, raw.types.InputMediaDocument)

        result = _run(
            smg.cache_media(
                client,
                1,
                types.InputMediaAudio(media="https://example.com/a.mp3", caption="cap"),
            )
        )
        self._assert_common(result, client)

        sentinel = raw.types.InputMediaDocument(
            id=raw.types.InputDocument(id=1, access_hash=2, file_reference=b"r")
        )
        with mock.patch(
            "module.send_media_group_v2.utils.get_input_media_from_file_id",
            return_value=sentinel,
        ):
            result = _run(
                smg.cache_media(
                    client,
                    1,
                    types.InputMediaAudio(media="audio-file-id", caption="cap"),
                )
            )
        self.assertIs(result.media, sentinel)

        result = _run(
            smg.cache_media(
                client,
                1,
                types.InputMediaAudio(media=io.BytesIO(b"data"), caption="cap"),
            )
        )
        self.assertIsInstance(result.media, raw.types.InputMediaDocument)

    def test_document_branches(self):
        client = _FakeClient()
        doc_file = os.path.join(self.tmp, "file.zip")
        with open(doc_file, "wb") as handle:
            handle.write(b"zip")

        result = _run(
            smg.cache_media(
                client,
                1,
                types.InputMediaDocument(media=doc_file, caption="cap"),
            )
        )
        self._assert_common(result, client)
        self.assertIsInstance(result.media, raw.types.InputMediaDocument)

        result = _run(
            smg.cache_media(
                client,
                1,
                types.InputMediaDocument(
                    media="https://example.com/a.zip", caption="cap"
                ),
            )
        )
        self._assert_common(result, client)

        sentinel = raw.types.InputMediaDocument(
            id=raw.types.InputDocument(id=1, access_hash=2, file_reference=b"r")
        )
        with mock.patch(
            "module.send_media_group_v2.utils.get_input_media_from_file_id",
            return_value=sentinel,
        ):
            result = _run(
                smg.cache_media(
                    client,
                    1,
                    types.InputMediaDocument(media="document-file-id", caption="cap"),
                )
            )
        self.assertIs(result.media, sentinel)

        result = _run(
            smg.cache_media(
                client,
                1,
                types.InputMediaDocument(media=io.BytesIO(b"data"), caption="cap"),
            )
        )
        self.assertIsInstance(result.media, raw.types.InputMediaDocument)

    def test_empty_caption_and_unsupported_type(self):
        client = _FakeClient()
        result = _run(
            smg.cache_media(
                client,
                1,
                types.InputMediaPhoto(
                    media="https://example.com/a.jpg", caption="None"
                ),
            )
        )
        self.assertEqual(result.random_id, 42)
        client.parser.parse.assert_awaited_once_with("None", None)

        with self.assertRaises(ValueError):
            _run(smg.cache_media(client, 1, object()))


class SendMediaGroupTestCase(unittest.TestCase):
    def test_send_media_group_v2(self):
        client = _FakeClient()
        client.invoke.return_value = mock.Mock(updates=[], users=[], chats=[])
        parsed = [mock.Mock()]
        with mock.patch(
            "module.send_media_group_v2.utils.parse_text_entities",
            new=mock.AsyncMock(
                return_value={
                    "quote_text": "quote",
                    "quote_entities": [],
                }
            ),
        ) as parse_text, mock.patch(
            "module.send_media_group_v2.utils.get_reply_to",
            return_value="reply",
        ) as get_reply_to, mock.patch(
            "module.send_media_group_v2.utils.parse_messages",
            new=mock.AsyncMock(return_value=parsed),
        ) as parse_messages:
            result = _run(
                smg.send_media_group_v2(
                    client,
                    123,
                    ["media"],
                    disable_notification=True,
                    quote_text="hi",
                    reply_to_message_id=5,
                    reply_to_chat_id=456,
                )
            )
        self.assertIs(result, parsed)
        get_reply_to.assert_called_once()
        self.assertEqual(get_reply_to.call_args.kwargs["reply_to_message_id"], 5)
        self.assertEqual(get_reply_to.call_args.kwargs["reply_to_peer"], "peer")
        parse_messages.assert_awaited_once()
        parse_text.assert_awaited_once()
        client.invoke.assert_awaited_once()
