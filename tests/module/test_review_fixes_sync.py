"""Regression tests for fixes addressing code review of 6fac701 and 1bd4fbd."""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

import media_downloader
from module import (
    ad_filter,
    bot_sync,
)
from module import db as state_db
from module import dedup, media_filter, message_source, subscriptions, sync_engine
from module.app import Application, DownloadStatus, ForwardStatus, TaskNode
from module.web import get_flask_app


class ReviewFixesSyncTestCase(unittest.TestCase):
    """Verify high- and medium-priority fixes across 6fac701 modules."""

    def setUp(self):
        dedup.clear_inflight()

    def tearDown(self):
        dedup.clear_inflight()

    def test_validate_safe_regex_blocks_redos_variants(self):
        for pattern in ("((a+))+", "(a{1,})+", "(a|aa)+", "(x+x+)+y"):
            ok, err = ad_filter.validate_safe_regex(pattern)
            self.assertFalse(ok, f"expected ReDoS pattern {pattern!r} to fail")
            self.assertTrue(err)
        ok_good, err_good = ad_filter.validate_safe_regex(r"promo[_-]code\d+")
        self.assertTrue(ok_good)
        self.assertIsNone(err_good)

    def test_ad_filter_boundaries_whitelist_strip_and_hidden_urls(self):
        policy = ad_filter.AdFilterPolicy(mode="balanced", action="skip")
        for clean_text in (
            "#adobe release notes",
            "#admin notice",
            "#adventure video",
            "доставки сегодня",
            "выставки искусства",
        ):
            dec = ad_filter.evaluate_content(text=clean_text, policy=policy)
            self.assertFalse(dec.matched, f"false positive on {clean_text!r}: {dec}")

        # Real markers still match.
        self.assertTrue(
            ad_filter.evaluate_content(text="buy now #ad", policy=policy).matched
        )
        self.assertTrue(
            ad_filter.evaluate_content(
                text="лучшие ставки онлайн", policy=policy
            ).matched
        )

        # Validation rejects non-list keyword/domain/sender fields.
        _, errs = ad_filter.validate_ad_filter_policy(
            {"whitelist_keywords": "ok", "blacklist_keywords": "ad"}
        )
        self.assertIn("ad_filter.whitelist_keywords", errs)
        self.assertIn("ad_filter.blacklist_keywords", errs)

        # Hidden text_link entity URLs are scanned against URL rules.
        msg = SimpleNamespace(
            caption="Click here",
            text="",
            caption_entities=[
                SimpleNamespace(url="https://t.me/+AbCdEf12345"),
                SimpleNamespace(url="https://bit.ly/spam"),
            ],
            entities=None,
            from_user=None,
            sender_chat=None,
            forward_from=None,
            forward_from_chat=None,
            reply_markup=None,
        )
        strict = ad_filter.AdFilterPolicy(mode="strict", action="skip")
        self.assertTrue(ad_filter.evaluate_message_ad(msg, strict).matched)

        # strip_ad_lines honors whole-message whitelist and removes multiline ad lines.
        wl_policy = ad_filter.AdFilterPolicy(
            mode="balanced", action="strip", whitelist_domains=["github.com"]
        )
        wl_text = "Release https://github.com/a/b\nJoin t.me/+abcdef123 #ad"
        self.assertEqual(
            ad_filter.strip_ad_lines(wl_text, wl_policy),
            wl_text,
        )
        ml_text = "关注频道\nt.me/+abcdef123"
        self.assertEqual(ad_filter.strip_ad_lines(ml_text, policy), "")

    def test_media_filter_documents_tar_zst_mime_and_list_validation(self):
        video_policy = media_filter.MediaFilterPolicy(presets=["video"])
        self.assertTrue(
            media_filter.evaluate_media_attributes(
                video_policy, media_type="document", extension="mkv", size_bytes=1024
            ).allowed
        )
        archive_policy = media_filter.MediaFilterPolicy(presets=["archive"])
        self.assertTrue(
            media_filter.evaluate_media_attributes(
                archive_policy,
                media_type="document",
                extension="tar.zst",
                size_bytes=1024,
            ).allowed
        )

        # MIME parameters and octet-stream handling.
        self.assertEqual(
            media_filter.resolve_file_extension(
                SimpleNamespace(file_name="", mime_type="video/x-matroska; codecs=vp9"),
                "document",
            ),
            "mkv",
        )
        self.assertEqual(
            media_filter.resolve_file_extension(
                SimpleNamespace(file_name="", mime_type="application/octet-stream"),
                "document",
            ),
            "",
        )

        # Non-list validation.
        _, errs = media_filter.validate_media_filter_policy(
            {"include_exts": "mp4,mkv", "exclude_exts": "exe", "media_types": "video"}
        )
        self.assertIn("media_filter.include_exts", errs)
        self.assertIn("media_filter.exclude_exts", errs)
        self.assertIn("media_filter.media_types", errs)

        # include_exts disables restrictive server-side MessagesFilter.
        from pyrogram import enums

        combo = media_filter.MediaFilterPolicy(
            media_types=["photo"], include_exts=["pdf"]
        )
        self.assertEqual(
            media_filter.suggest_telegram_search_filter(combo),
            enums.MessagesFilter.EMPTY,
        )

    def test_db_import_legacy_tolerates_malformed_numeric_field(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
            json_path = os.path.join(tmpdir, "tasks.json")
            with open(json_path, "w", encoding="utf-8") as fh:
                json.dump(
                    {
                        "tasks": {
                            "1:1": {
                                "key": "1:1",
                                "chat_id": 1,
                                "message_id": 1,
                                "total_bytes": "bad",
                            },
                            "1:2": {
                                "key": "1:2",
                                "chat_id": 1,
                                "message_id": 2,
                                "total_bytes": 512,
                            },
                        }
                    },
                    fh,
                )
            imported = state_db.get_db().import_legacy_tasks_json(json_path)
            self.assertEqual(imported, 2)

    def test_upsert_listen_reuses_both_and_preserves_dedup_enabled(self):
        created = subscriptions.create_subscription(
            {
                "name": "Both Sub",
                "kind": "both",
                "enabled": True,
                "chat_id": "-10010",
                "upload_telegram_chat_id": "-10020",
                "schedule": {
                    "type": "interval",
                    "interval_minutes": 5,
                    "timezone": "UTC",
                },
                "filters": {"dedup_enabled": False},
            }
        )
        upserted = subscriptions.upsert_listen_subscription(
            chat_id=-10010,
            chat_title="Both Sub",
            upload_telegram_chat_id=-10020,
            custom_filter="media_type == 'video'",
        )
        self.assertEqual(upserted["id"], created["id"])
        self.assertFalse(upserted["filters"]["dedup_enabled"])

    def test_sync_engine_failed_forward_not_marked_completed_or_deduped(self):
        spec = sync_engine.SyncSpec(
            job_type="subscription_tick",
            chat_id="-10030",
            kind="forward",
            upload_telegram_chat_id="-10040",
            dedup_enabled=True,
        )
        job = sync_engine.create_job(spec)
        msg = SimpleNamespace(
            id=11,
            caption="",
            text="",
            media=SimpleNamespace(value="document"),
            document=SimpleNamespace(
                file_unique_id="fwd-fail-uid",
                file_size=1024,
                file_name="a.pdf",
                mime_type="application/pdf",
            ),
            photo=None,
            video=None,
            audio=None,
            voice=None,
            video_note=None,
            animation=None,
            sticker=None,
            media_group_id=None,
            empty=False,
        )
        fake_app = Application("config.yaml", "data.yaml", "test")

        async def _iter(*_args, **_kwargs):
            yield msg

        async def _fail_fwd(_node, _msg):
            return ForwardStatus.FailedForward

        with mock.patch.object(
            sync_engine, "iter_incremental_messages", side_effect=_iter
        ):
            res = asyncio.run(
                sync_engine.execute_sync_job(
                    mock.Mock(),
                    fake_app,
                    job["id"],
                    spec,
                    add_download_fn=mock.AsyncMock(return_value=True),
                    forward_fn=_fail_fwd,
                    incremental=True,
                    last_seen_message_id=10,
                )
            )
        self.assertEqual(res["status"], "partial")
        self.assertEqual(res["failed_ids"], [11])
        self.assertEqual(res["last_seen_message_id"], 10)
        self.assertIsNone(
            dedup.check_duplicate(dedup.forward_scope("-10040"), "fwd-fail-uid")
        )
        self.assertEqual(sync_engine.get_job(job["id"])["forwarded_count"], 0)
        self.assertEqual(sync_engine.get_job(job["id"])["failed_count"], 1)

    def test_wait_for_downloads_unblocks_on_worker_skip_and_releases_inflight(self):
        spec = sync_engine.SyncSpec(
            job_type="history_pull",
            chat_id="55",
            kind="download",
            dedup_enabled=True,
        )
        job = sync_engine.create_job(spec)
        msg = SimpleNamespace(
            id=1,
            caption="",
            text="",
            media=SimpleNamespace(value="document"),
            document=SimpleNamespace(
                file_unique_id="skip-uid-1",
                file_size=1024,
                file_name="x.pdf",
                mime_type="application/pdf",
            ),
            photo=None,
            video=None,
            audio=None,
            voice=None,
            video_note=None,
            animation=None,
            sticker=None,
            media_group_id=None,
            empty=False,
        )
        fake_app = Application("config.yaml", "data.yaml", "test")

        async def _iter(*_args, **_kwargs):
            yield msg

        async def _add_and_skip(item, node):
            await media_downloader._finalize_skipped_worker_item(node, item, "stopped")
            return True

        with mock.patch.object(sync_engine, "iter_history_messages", side_effect=_iter):
            res = asyncio.run(
                asyncio.wait_for(
                    sync_engine.execute_sync_job(
                        mock.Mock(),
                        fake_app,
                        job["id"],
                        spec,
                        add_download_fn=_add_and_skip,
                        wait_for_downloads=True,
                    ),
                    timeout=3.0,
                )
            )
        self.assertEqual(res["status"], "completed")
        self.assertTrue(dedup.acquire_inflight(dedup.LOCAL_SCOPE, "skip-uid-1"))

    def test_bot_sync_split_flags_and_stop_listen_rule_by_sub_id(self):
        pos, flags = bot_sync._split_flags(
            ["add", "https://t.me/a", "5m", "--keep", "--to", "https://t.me/b"]
        )
        self.assertEqual(flags["keep"], "1")
        self.assertEqual(flags["to"], "https://t.me/b")
        self.assertEqual(pos, ["add", "https://t.me/a", "5m"])

        sub = subscriptions.create_subscription(
            {
                "name": "Rule 1",
                "kind": "forward",
                "enabled": True,
                "chat_id": "-10088",
                "upload_telegram_chat_id": "-10099",
                "schedule": {
                    "type": "interval",
                    "interval_minutes": 1,
                    "timezone": "UTC",
                },
            }
        )
        node = TaskNode(chat_id=-10088, task_id=3)
        fake_bot = SimpleNamespace(
            app=SimpleNamespace(scheduler=None),
            listen_forward_chat={-10088: node},
            task_node={3: node},
            _get_state_lock=lambda: __import__("threading").RLock(),
        )
        self.assertTrue(bot_sync.stop_listen_rule(fake_bot, sub["id"]))
        self.assertNotIn(-10088, fake_bot.listen_forward_chat)
        self.assertFalse(subscriptions.get_subscription(sub["id"])["enabled"])

    def test_message_source_topic_incremental_does_not_drop_older_new_msgs(self):
        msgs = [SimpleNamespace(id=i) for i in range(200, 100, -1)]

        async def _fake_search(*_args, **kwargs):
            self.assertEqual(kwargs.get("limit"), 0)
            for m in msgs:
                yield m

        async def _run():
            with mock.patch.object(
                message_source, "search_messages_raw", side_effect=_fake_search
            ):
                return [
                    m.id
                    async for m in message_source.iter_incremental_messages(
                        mock.Mock(),
                        -100,
                        last_seen_message_id=100,
                        source_topic_id=7,
                        limit=5,
                    )
                ]

        self.assertEqual(asyncio.run(_run()), [101, 102, 103, 104, 105])

    def test_sync_api_validates_sample_ints_and_patch_forward_destination(self):
        app = Application("config.yaml", "data.yaml", "test")
        flask_app = get_flask_app()
        flask_app.config["TESTING"] = True
        flask_app.config["LOGIN_DISABLED"] = True
        flask_app.config["AUTH_REQUIRED"] = False
        flask_app.config["TMD_APPLICATION"] = app
        client = flask_app.test_client()

        bad = client.post(
            "/api/v1/filters/test",
            json={"sample": {"size_bytes": "not-an-int"}},
        )
        self.assertEqual(bad.status_code, 400)

        sub = subscriptions.create_subscription(
            {
                "name": "DL Sub",
                "kind": "download",
                "enabled": True,
                "chat_id": "-10077",
                "schedule": {
                    "type": "interval",
                    "interval_minutes": 5,
                    "timezone": "UTC",
                },
            }
        )
        patch_bad = client.patch(
            f"/api/v1/subscriptions/{sub['id']}",
            json={"kind": "forward"},
        )
        self.assertEqual(patch_bad.status_code, 400)
