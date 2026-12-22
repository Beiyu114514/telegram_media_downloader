"""Tests for module.get_chat_history_v2."""

import asyncio
import unittest
from datetime import datetime
from unittest import mock

import pyrogram

from module import flood_wait
from module.get_chat_history_v2 import get_chat_history_v2, get_chunk_v2


class _Message:
    def __init__(self, message_id):
        self.id = message_id


class _Client:
    def __init__(self, fallback_messages=None):
        self.resolve_peer = mock.AsyncMock(return_value="peer")
        self.invoke = mock.AsyncMock()
        self._fallback_messages = fallback_messages or []

    async def get_chat_history(self, chat_id):
        for message in self._fallback_messages:
            yield message


async def _collect(generator):
    result = []
    if generator is None:
        return result
    async for item in generator:
        result.append(item)
    return result


class GetChatHistoryTestCase(unittest.TestCase):
    def setUp(self):
        flood_wait.clear_cooldown()

    def test_get_chunk_v2_forward(self):
        client = _Client()
        client.invoke.return_value = "response"
        with mock.patch(
            "module.get_chat_history_v2.utils.parse_messages",
            new=mock.AsyncMock(return_value=[_Message(1), _Message(2)]),
        ) as parse_messages:
            result = asyncio.run(
                get_chunk_v2(
                    client=client,
                    chat_id=123,
                    limit=10,
                    offset=2,
                    max_id=5,
                    from_message_id=7,
                    from_date=datetime(2024, 1, 1),
                    reverse=False,
                )
            )
        self.assertEqual([m.id for m in result], [1, 2])
        client.resolve_peer.assert_awaited_once_with(123)
        parse_messages.assert_awaited_once()
        kwargs = client.invoke.await_args.args[0]
        self.assertEqual(kwargs.add_offset, 2)
        self.assertEqual(kwargs.limit, 10)
        self.assertEqual(kwargs.max_id, 5)

    def test_get_chunk_v2_reverse(self):
        client = _Client()
        client.invoke.return_value = "response"
        with mock.patch(
            "module.get_chat_history_v2.utils.parse_messages",
            new=mock.AsyncMock(return_value=[_Message(1), _Message(2)]),
        ):
            result = asyncio.run(
                get_chunk_v2(
                    client=client,
                    chat_id=123,
                    limit=10,
                    offset=3,
                    reverse=True,
                )
            )
        self.assertEqual([m.id for m in result], [2, 1])
        kwargs = client.invoke.await_args.args[0]
        self.assertEqual(kwargs.add_offset, -3 - 10)

    def test_get_chat_history_paginates_and_honors_total(self):
        client = _Client()
        chunks = [
            [_Message(10), _Message(9)],
            [_Message(8), _Message(7)],
            [],
        ]
        with mock.patch(
            "module.get_chat_history_v2.get_chunk_v2",
            new=mock.AsyncMock(side_effect=chunks),
        ), mock.patch(
            "module.get_chat_history_v2.wait_for_cooldown",
            new=mock.AsyncMock(return_value=True),
        ):
            result = asyncio.run(_collect(get_chat_history_v2(client, 123, limit=3)))
        self.assertEqual([m.id for m in result], [10, 9, 8])

    def test_get_chat_history_empty_chunk_stops_instead_of_looping(self):
        client = _Client(fallback_messages=[_Message(5), _Message(4)])
        with mock.patch(
            "module.get_chat_history_v2.get_chunk_v2",
            new=mock.AsyncMock(side_effect=[[_Message(5), _Message(4)], []]),
        ) as chunk_mock, mock.patch(
            "module.get_chat_history_v2.wait_for_cooldown",
            new=mock.AsyncMock(return_value=True),
        ):
            result = asyncio.run(
                _collect(get_chat_history_v2(client, 123, limit=10, reverse=False))
            )
        self.assertEqual([m.id for m in result], [5, 4])
        self.assertEqual(chunk_mock.await_count, 2)

    def test_get_chat_history_empty_fallback_returns_none(self):
        client = _Client()
        with mock.patch(
            "module.get_chat_history_v2.get_chunk_v2",
            new=mock.AsyncMock(return_value=[]),
        ), mock.patch(
            "module.get_chat_history_v2.wait_for_cooldown",
            new=mock.AsyncMock(return_value=True),
        ):
            result = asyncio.run(_collect(get_chat_history_v2(client, 123)))
        self.assertEqual(result, [])

    def test_get_chat_history_stops_when_stopped(self):
        client = _Client()
        with mock.patch(
            "module.get_chat_history_v2.wait_for_cooldown",
            new=mock.AsyncMock(return_value=False),
        ), mock.patch(
            "module.get_chat_history_v2.get_chunk_v2", new=mock.AsyncMock()
        ) as chunk_mock:
            result = asyncio.run(_collect(get_chat_history_v2(client, 123)))
        self.assertEqual(result, [])
        chunk_mock.assert_not_awaited()

    def test_get_chat_history_retries_flood_wait(self):
        client = _Client()
        error = pyrogram.errors.FloodWait(5)
        with mock.patch(
            "module.get_chat_history_v2.get_chunk_v2",
            new=mock.AsyncMock(side_effect=[error, [_Message(1)]]),
        ), mock.patch(
            "module.get_chat_history_v2.wait_for_cooldown",
            new=mock.AsyncMock(return_value=True),
        ) as wait_mock, mock.patch(
            "module.get_chat_history_v2.record_flood_wait"
        ) as record_mock:
            result = asyncio.run(_collect(get_chat_history_v2(client, 123, limit=1)))
        self.assertEqual([m.id for m in result], [1])
        self.assertEqual(wait_mock.await_count, 2)
        record_mock.assert_called_once_with(5)

    def test_get_chat_history_raises_after_flood_wait_cap(self):
        client = _Client()
        errors = [pyrogram.errors.FloodWait(1000)] * 2
        with mock.patch(
            "module.get_chat_history_v2.get_chunk_v2",
            new=mock.AsyncMock(side_effect=errors),
        ), mock.patch(
            "module.get_chat_history_v2.wait_for_cooldown",
            new=mock.AsyncMock(return_value=True),
        ), mock.patch(
            "module.get_chat_history_v2.record_flood_wait"
        ) as record_mock:
            with self.assertRaises(pyrogram.errors.FloodWait):
                asyncio.run(_collect(get_chat_history_v2(client, 123)))
        self.assertEqual(record_mock.call_count, 1)

    def test_get_chat_history_raises_after_too_many_flood_waits(self):
        client = _Client()
        with mock.patch(
            "module.get_chat_history_v2.get_chunk_v2",
            new=mock.AsyncMock(side_effect=pyrogram.errors.FloodWait(1)),
        ), mock.patch(
            "module.get_chat_history_v2.wait_for_cooldown",
            new=mock.AsyncMock(return_value=True),
        ), mock.patch(
            "module.get_chat_history_v2.record_flood_wait"
        ) as record_mock:
            with self.assertRaises(pyrogram.errors.FloodWait):
                asyncio.run(_collect(get_chat_history_v2(client, 123)))
        self.assertEqual(record_mock.call_count, 6)
