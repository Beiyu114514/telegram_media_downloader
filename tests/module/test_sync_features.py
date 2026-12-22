"""Tests for SQLite DB, media/ad filters, dedup, search, Cron scheduler, API, and Bot sync."""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
import time
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest import mock

from pyrogram import enums

import media_downloader
from module import (
    ad_filter,
    bot_sync,
)
from module import db as state_db
from module import (
    dedup,
    media_filter,
    message_source,
    scheduler,
    subscriptions,
    sync_engine,
    task_store,
)
from module.app import Application, DownloadStatus, TaskNode
from module.pyrogram_extension import extract_hashtags
from module.web import get_flask_app


class _FakeMedia:
    def __init__(
        self,
        *,
        file_name="",
        mime_type="",
        file_size=1024,
        file_unique_id="uid_1",
        duration=None,
        width=None,
        height=None,
    ):
        self.file_name = file_name
        self.mime_type = mime_type
        self.file_size = file_size
        self.file_unique_id = file_unique_id
        self.duration = duration
        self.width = width
        self.height = height


def _make_msg(
    msg_id: int,
    *,
    chat_id: int = -1001,
    date=None,
    caption: str = "",
    text: str = "",
    document=None,
    video=None,
    photo=None,
    media_group_id=None,
    caption_entities=None,
    entities=None,
    reply_markup=None,
    sender_id=None,
):
    return SimpleNamespace(
        id=msg_id,
        chat=SimpleNamespace(id=chat_id, title="Test"),
        date=date or datetime(2026, 5, 1, 12, 0, 0),
        caption=caption,
        text=text,
        document=document,
        video=video,
        photo=photo,
        audio=None,
        voice=None,
        video_note=None,
        animation=None,
        sticker=None,
        new_chat_photo=None,
        media_group_id=media_group_id,
        caption_entities=caption_entities or [],
        entities=entities or [],
        reply_markup=reply_markup,
        from_user=SimpleNamespace(id=sender_id, username="u") if sender_id else None,
        sender_chat=None,
        forward_from=None,
        forward_from_chat=None,
        empty=False,
    )


class SyncFeaturesTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.db_path = os.path.join(self.tmp.name, "tmd.db")
        state_db.configure_db(self.db_path)
        task_store.configure_sqlite(self.db_path)
        dedup.clear_inflight()

    def tearDown(self):
        task_store.configure(None)
        state_db.close_db(reset_path=True)
        dedup.clear_inflight()
        self.tmp.cleanup()

    def test_db_migration_legacy_import_and_task_store_sqlite(self):
        legacy_path = os.path.join(self.tmp.name, "tasks.json")
        with open(legacy_path, "w", encoding="utf-8") as fh:
            json.dump(
                {
                    "version": 1,
                    "tasks": {
                        "10:20": {
                            "key": "10:20",
                            "chat_id": 10,
                            "message_id": 20,
                            "status": "completed",
                            "source": "config",
                            "file_name": "a.mp4",
                            "total_bytes": 100,
                            "downloaded_bytes": 100,
                            "created_at": 1.0,
                            "updated_at": 2.0,
                            "node": {"chat_id": 10},
                        }
                    },
                },
                fh,
            )
        imported = state_db.get_db().import_legacy_tasks_json(legacy_path)
        self.assertEqual(imported, 1)
        self.assertFalse(os.path.exists(legacy_path))
        self.assertTrue(os.path.exists(f"{legacy_path}.migrated"))
        got = task_store.get_task(10, 20)
        self.assertEqual(got["status"], "completed")
        self.assertEqual(got["file_name"], "a.mp4")

        node = TaskNode(chat_id=99, task_id=3)
        task_store.mark_pending(99, 1, node=node)
        task_store.mark_downloading(99, 1, node=node)
        task_store.mark_finished(
            99, 1, task_store.TASK_STATUS_SKIPPED, node=node, skip_reason="ad:sponsor"
        )
        rec = task_store.get_task(99, 1)
        self.assertEqual(rec["skip_reason"], "ad:sponsor")

    def test_media_filter_extension_normalization_and_rules(self):
        docx_obj = _FakeMedia(
            file_name="",
            mime_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        )
        self.assertEqual(
            media_filter.resolve_file_extension(docx_obj, "document"), "docx"
        )
        targz_obj = _FakeMedia(
            file_name="backup.tar.gz", mime_type="application/octet-stream"
        )
        self.assertEqual(
            media_filter.resolve_file_extension(targz_obj, "document"), "tar.gz"
        )
        policy = media_filter.MediaFilterPolicy.from_dict(
            {
                "presets": ["video", "document"],
                "exclude_exts": ["pdf"],
                "min_size_bytes": 500,
                "max_size_bytes": 5000,
            }
        )
        self.assertTrue(
            media_filter.evaluate_media_attributes(
                policy, media_type="video", extension="mkv", size_bytes=2000
            ).allowed
        )
        self.assertEqual(
            media_filter.evaluate_media_attributes(
                policy, media_type="document", extension="pdf", size_bytes=2000
            ).reason,
            "ext_excluded",
        )
        self.assertEqual(
            media_filter.evaluate_media_attributes(
                policy, media_type="video", extension="mp4", size_bytes=100
            ).reason,
            "size_too_small",
        )
        self.assertEqual(
            media_filter.suggest_telegram_search_filter(
                media_filter.MediaFilterPolicy.from_dict({"presets": ["document"]})
            ),
            enums.MessagesFilter.DOCUMENT,
        )

    def test_ad_filter_balanced_whitelist_buttons_redos_and_album(self):
        policy = ad_filter.AdFilterPolicy()
        self.assertEqual(policy.mode, "balanced")

        # Pure media bypasses heuristic scoring.
        pure_msg = _make_msg(1, document=_FakeMedia(file_name="a.zip"))
        self.assertFalse(ad_filter.evaluate_message_ad(pure_msg, policy).matched)

        # Invite link (3) + CTA (2) => score 5 >= 4 (balanced skip).
        promo_msg = _make_msg(2, caption="点击加入 https://t.me/+AbCdEf123456")
        dec = ad_filter.evaluate_message_ad(promo_msg, policy)
        self.assertTrue(dec.matched)
        self.assertGreaterEqual(dec.score, 4)

        # Whitelist overrides even explicit sponsor markers.
        wl_policy = ad_filter.AdFilterPolicy.from_dict(
            {"mode": "strict", "whitelist_keywords": ["trusted-source"]}
        )
        wl_msg = _make_msg(3, caption="#ad trusted-source release")
        wl_dec = ad_filter.evaluate_message_ad(wl_msg, wl_policy)
        self.assertFalse(wl_dec.matched)
        self.assertTrue(wl_dec.whitelisted)

        # Inline button URL + CTA triggers inline_promo_buttons pack.
        btn_markup = SimpleNamespace(
            inline_keyboard=[
                [SimpleNamespace(text="点击加入频道", url="https://t.me/+ZzYyXx123456")]
            ]
        )
        btn_msg = _make_msg(4, caption="normal", reply_markup=btn_markup)
        btn_dec = ad_filter.evaluate_message_ad(btn_msg, policy)
        self.assertEqual(btn_dec.score, 3)
        self.assertFalse(btn_dec.matched)  # balanced needs >= 4

        # Invalid/nested quantifier regex rejected.
        ok, err = ad_filter.validate_safe_regex("(a+)+$")
        self.assertFalse(ok)
        self.assertIn("ReDoS", err or "")

        # Strip mode removes only offending lines.
        stripped = ad_filter.strip_ad_lines(
            "Nice video\n#广告 联系商务合作\nEnjoy!",
            policy,
        )
        self.assertEqual(stripped, "Nice video\nEnjoy!")

        # Album cache propagates ad rejection to captionless sibling.
        app = Application("config.yaml", "data.yaml", "test")
        app.filter_advertisement_list = []
        app.album_ad_cache = ad_filter.AlbumDecisionCache()
        first = _make_msg(10, media_group_id="g1", caption="彩金首存 关注频道")
        second = _make_msg(11, media_group_id="g1", caption="")
        self.assertTrue(app.evaluate_ad_message(first).matched)
        self.assertTrue(app.evaluate_ad_message(second).matched)

    def test_scoped_file_unique_id_dedup_and_inflight(self):
        saved_file = os.path.join(self.tmp.name, "clip.mp4")
        with open(saved_file, "wb") as fh:
            fh.write(b"123456")

        dedup.record_media(
            dedup.LOCAL_SCOPE,
            "uid_abc",
            chat_id=-1001,
            message_id=5,
            file_name="clip.mp4",
            file_path=saved_file,
            size_bytes=6,
            media_type="video",
        )
        # Local duplicate hit!
        hit = dedup.check_duplicate(dedup.LOCAL_SCOPE, "uid_abc")
        self.assertIsNotNone(hit)
        self.assertEqual(hit["hit_count"], 2)

        # Forward scope is independent of local scope.
        fwd_scope = dedup.forward_scope(-1009)
        self.assertIsNone(dedup.check_duplicate(fwd_scope, "uid_abc"))
        dedup.record_media(
            fwd_scope,
            "uid_abc",
            chat_id=-1001,
            message_id=5,
            media_type="video",
            status="forwarded",
        )
        self.assertIsNotNone(dedup.check_duplicate(fwd_scope, "uid_abc"))

        # Deleted local file behavior.
        os.remove(saved_file)
        self.assertIsNotNone(
            dedup.check_duplicate(
                dedup.LOCAL_SCOPE, "uid_abc", re_download_if_deleted=False
            )
        )
        self.assertIsNone(
            dedup.check_duplicate(
                dedup.LOCAL_SCOPE, "uid_abc", re_download_if_deleted=True
            )
        )

        # In-flight guard blocks concurrent double-acquire.
        self.assertTrue(dedup.acquire_inflight(dedup.LOCAL_SCOPE, "uid_race"))
        self.assertFalse(dedup.acquire_inflight(dedup.LOCAL_SCOPE, "uid_race"))
        dedup.release_inflight(dedup.LOCAL_SCOPE, "uid_race")
        self.assertTrue(dedup.acquire_inflight(dedup.LOCAL_SCOPE, "uid_race"))

    def test_hashtag_utf16_extraction_and_date_timezone_parsing(self):
        # Emoji before hashtag shifts UTF-16 offset by 2 code units.
        caption = "🔥 #Design #教程"
        e1_off = len("🔥 ".encode("utf-16-le")) // 2
        e1_len = len("#Design".encode("utf-16-le")) // 2
        e2_off = len("🔥 #Design ".encode("utf-16-le")) // 2
        e2_len = len("#教程".encode("utf-16-le")) // 2
        msg = _make_msg(
            1,
            caption=caption,
            caption_entities=[
                SimpleNamespace(
                    type=enums.MessageEntityType.HASHTAG, offset=e1_off, length=e1_len
                ),
                SimpleNamespace(
                    type=enums.MessageEntityType.HASHTAG, offset=e2_off, length=e2_len
                ),
            ],
        )
        tags = extract_hashtags(msg)
        self.assertEqual(tags, ["design", "教程"])
        self.assertTrue(
            message_source.message_matches_hashtags(msg, ["design", "教程"], "all")
        )
        self.assertFalse(
            message_source.message_matches_hashtags(msg, ["design", "missing"], "all")
        )
        self.assertTrue(
            message_source.message_matches_hashtags(msg, ["design", "missing"], "any")
        )

        # Timezone check: Asia/Shanghai midnight == UTC 16:00 previous day.
        sh_ts = message_source.parse_date_to_epoch(
            "2026-05-01", tz_name="Asia/Shanghai"
        )
        utc_ts = message_source.parse_date_to_epoch("2026-04-30T16:00:00Z")
        self.assertEqual(int(sh_ts), int(utc_ts))

        # Aware datetime timestamp matches UTC epoch.
        aware = datetime(2026, 5, 1, 0, 0, 0, tzinfo=timezone.utc)
        self.assertEqual(
            message_source.message_timestamp(_make_msg(2, date=aware)),
            aware.timestamp(),
        )

    def test_subscriptions_cron_validation_and_listen_merge(self):
        norm, errs = subscriptions.validate_schedule(
            {"type": "cron", "expr": "0 3 * * *", "timezone": "Asia/Shanghai"}
        )
        self.assertEqual(errs, {})
        runs = subscriptions.preview_schedule_runs(norm, count=5)
        self.assertEqual(len(runs), 5)
        self.assertTrue(all(runs[i]["epoch"] < runs[i + 1]["epoch"] for i in range(4)))

        _, bad_errs = subscriptions.validate_schedule(
            {"type": "cron", "expr": "not a cron", "timezone": "UTC"}
        )
        self.assertIn("schedule.expr", bad_errs)

        # Unified listen_forward persistence.
        s1 = subscriptions.upsert_listen_subscription(
            chat_id=-1001,
            chat_title="Src",
            upload_telegram_chat_id=-1002,
            target_topic_id=42,
        )
        self.assertEqual(s1["kind"], "forward")
        self.assertEqual(s1["target_topic_id"], 42)
        self.assertTrue(subscriptions.has_enabled_subscriptions())
        self.assertEqual(len(subscriptions.find_listen_subscriptions()), 1)

        # Re-upserting same src->dst updates instead of duplicating.
        s2 = subscriptions.upsert_listen_subscription(
            chat_id=-1001,
            chat_title="Src Updated",
            upload_telegram_chat_id=-1002,
            target_topic_id=99,
        )
        self.assertEqual(s1["id"], s2["id"])
        self.assertEqual(s2["target_topic_id"], 99)

        # Retry queue lifecycle.
        subscriptions.upsert_retry(s1["id"], 77, "timeout", delay_seconds=-1)
        self.assertEqual(subscriptions.list_due_retries(s1["id"]), [77])
        subscriptions.clear_retry(s1["id"], 77)
        self.assertEqual(subscriptions.list_due_retries(s1["id"]), [])

    def test_sync_engine_preview_and_execute_with_cursor_isolation(self):
        app = Application("config.yaml", "data.yaml", "test")
        app.filter_advertisement_list = []
        app.media_types = ["document", "video"]
        app.album_ad_cache = ad_filter.AlbumDecisionCache()

        # Pre-seed duplicate file_unique_id.
        existing = os.path.join(self.tmp.name, "dup.mp4")
        with open(existing, "wb") as fh:
            fh.write(b"1234")
        dedup.record_media(
            dedup.LOCAL_SCOPE,
            "uid_dup",
            chat_id=-1001,
            message_id=1,
            file_path=existing,
            size_bytes=4,
        )

        msgs = [
            _make_msg(
                10,
                video=_FakeMedia(
                    file_name="good.mp4",
                    mime_type="video/mp4",
                    file_size=2048,
                    file_unique_id="uid_ok",
                ),
            ),
            _make_msg(
                11,
                caption="彩金首存 广告位招租",
                video=_FakeMedia(
                    file_name="spam.mp4",
                    mime_type="video/mp4",
                    file_size=2048,
                    file_unique_id="uid_spam",
                ),
            ),
            _make_msg(
                12,
                document=_FakeMedia(
                    file_name="installer.apk",
                    mime_type="application/vnd.android.package-archive",
                    file_size=2048,
                    file_unique_id="uid_apk",
                ),
            ),
            _make_msg(
                13,
                video=_FakeMedia(
                    file_name="dup.mp4",
                    mime_type="video/mp4",
                    file_size=4,
                    file_unique_id="uid_dup",
                ),
            ),
        ]

        async def fake_iter(*_args, **_kwargs):
            for msg in msgs:
                yield msg

        spec = sync_engine.SyncSpec(
            chat_id="-1001",
            chat_title="Demo",
            media_filter={"presets": ["video"], "exclude_exts": ["apk"]},
            ad_policy={"mode": "balanced", "action": "skip"},
            dedup_enabled=True,
        )

        with mock.patch("module.sync_engine.iter_history_messages", new=fake_iter):
            prev = asyncio.run(sync_engine.preview_history(object(), app, spec))
        self.assertEqual(prev["scanned_count"], 4)
        self.assertEqual(prev["matched_count"], 1)
        self.assertEqual(prev["skipped_ad"], 1)
        self.assertEqual(prev["skipped_type"], 1)
        self.assertEqual(prev["skipped_dup"], 1)

        queued = []

        async def fake_add(msg, node):
            self.assertTrue(node.skip_cursor_update)
            queued.append(msg.id)
            node.job_completion_callback(
                node,
                msg,
                DownloadStatus.SuccessDownload,
                file_name="/tmp/good.mp4",
                file_size=2048,
            )
            return True

        job = sync_engine.create_job(spec)
        with mock.patch("module.sync_engine.iter_history_messages", new=fake_iter):
            res = asyncio.run(
                sync_engine.execute_sync_job(
                    object(), app, job["id"], spec, add_download_fn=fake_add
                )
            )
        self.assertEqual(queued, [10])
        self.assertEqual(res["status"], "completed")
        done = sync_engine.get_job(job["id"])
        self.assertEqual(done["downloaded_count"], 1)
        self.assertEqual(done["skipped_ad_count"], 1)
        self.assertEqual(done["skipped_type_count"], 1)
        self.assertEqual(done["skipped_dup_count"], 1)
        items = sync_engine.list_job_items(job["id"])
        self.assertEqual(len(items), 4)

    def test_web_sync_api_endpoints(self):
        app = Application("config.yaml", "data.yaml", "test")
        app.filter_advertisement_list = []
        app.web_login_secret = ""
        app.web_host = "127.0.0.1"
        flask_app = get_flask_app()
        flask_app.config["TESTING"] = True
        flask_app.config["LOGIN_DISABLED"] = True
        flask_app.config["AUTH_REQUIRED"] = False
        flask_app.config["TMD_APPLICATION"] = app
        client = flask_app.test_client()

        resp = client.get("/api/v1/filters/presets")
        self.assertEqual(resp.status_code, 200)
        data = resp.get_json()
        self.assertTrue(any(p["id"] == "video" for p in data["media_presets"]))
        self.assertTrue(any(p["id"] == "tg_promo" for p in data["ad_packs"]))

        test_resp = client.post(
            "/api/v1/filters/test",
            json={
                "sample": {
                    "text": "关注频道 https://t.me/+Invite12345",
                    "file_name": "demo.mkv",
                    "media_type": "video",
                    "size_bytes": 10000,
                }
            },
        )
        self.assertEqual(test_resp.status_code, 200)
        self.assertTrue(test_resp.get_json()["ad"]["matched"])
        self.assertEqual(test_resp.get_json()["media"]["extension"], "mkv")

        cron_resp = client.post(
            "/api/v1/subscriptions/validate-cron",
            json={
                "schedule": {"type": "cron", "expr": "*/15 * * * *", "timezone": "UTC"}
            },
        )
        self.assertEqual(cron_resp.status_code, 200)
        self.assertEqual(len(cron_resp.get_json()["next_runs"]), 5)

        create_resp = client.post(
            "/api/v1/subscriptions",
            json={
                "name": "API Sub",
                "kind": "download",
                "chat_id": "@testchannel",
                "schedule": {"type": "cron", "expr": "0 * * * *", "timezone": "UTC"},
                "hashtags": ["#release"],
            },
        )
        self.assertEqual(create_resp.status_code, 201)
        sub_id = create_resp.get_json()["item"]["id"]

        toggle_resp = client.post(f"/api/v1/subscriptions/{sub_id}/toggle")
        self.assertEqual(toggle_resp.status_code, 200)
        self.assertFalse(toggle_resp.get_json()["item"]["enabled"])

        del_resp = client.delete(f"/api/v1/subscriptions/{sub_id}")
        self.assertEqual(del_resp.status_code, 200)

    def test_bot_sync_helpers_and_scheduler_keepalive(self):
        created = subscriptions.create_subscription(
            {
                "name": "Bot Card Sub",
                "kind": "download",
                "chat_id": "-10055",
                "schedule": {"type": "cron", "expr": "*/10 * * * *", "timezone": "UTC"},
            }
        )
        card, markup = bot_sync.build_subscriptions_card()
        self.assertIn("Bot Card Sub", card)
        self.assertIn(created["id"], card)
        self.assertTrue(markup.inline_keyboard)

        # run_until_all_task_finish must stay alive when subscriptions exist even with no bot_token.
        old_bot = media_downloader.app.bot_token
        old_checker = media_downloader.app.has_enabled_subscriptions
        old_restart = media_downloader.app.restart_program
        old_cfg = media_downloader.app.chat_download_config
        try:
            media_downloader.app.bot_token = ""
            media_downloader.app.chat_download_config = {}
            media_downloader.app.restart_program = False
            media_downloader.app.has_enabled_subscriptions = lambda: True

            ticks = {"n": 0}

            async def fake_sleep(_sec):
                ticks["n"] += 1
                media_downloader.app.restart_program = True

            with mock.patch("media_downloader.asyncio.sleep", new=fake_sleep):
                asyncio.run(media_downloader.run_until_all_task_finish())
            self.assertEqual(ticks["n"], 1)
        finally:
            media_downloader.app.bot_token = old_bot
            media_downloader.app.has_enabled_subscriptions = old_checker
            media_downloader.app.restart_program = old_restart
            media_downloader.app.chat_download_config = old_cfg

        # Scheduler overdue coalescing resets missed ticks cleanly.
        subscriptions.update_subscription(
            created["id"], {"next_run_at": time.time() - 3600}
        )
        sched = scheduler.SubscriptionScheduler(
            Application("config.yaml", "data.yaml", "test"),
            object(),
            mock.AsyncMock(),
        )
        sched._coalesce_overdue_on_start()
        refreshed = subscriptions.get_subscription(created["id"])
        self.assertGreaterEqual(refreshed["next_run_at"], time.time() - 5)
