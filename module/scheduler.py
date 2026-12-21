"""Lightweight asyncio scheduler for Cron/interval/daily subscriptions."""

from __future__ import annotations

import asyncio
import random
import time
from typing import Any, Callable, Optional

from loguru import logger

from module import db as state_db
from module import flood_wait, subscriptions, sync_engine
from module.app import Application
from module.download_stat import DownloadState, get_download_state

MAX_TICK_SLEEP = 15.0
JITTER_SECONDS_MAX = 10.0
PRUNE_INTERVAL_SECONDS = 86400.0
_BACKOFF_BASE = 60.0
_BACKOFF_CAP = 3600.0


def _build_spec_from_sub(sub: dict[str, Any]) -> sync_engine.SyncSpec:
    """Build a SyncSpec from a serialized subscription record."""
    raw_filters = sub.get("filters")
    filters: dict[str, Any] = raw_filters if isinstance(raw_filters, dict) else {}
    raw_media = filters.get("media_filter")
    media_filter: dict[str, Any] = raw_media if isinstance(raw_media, dict) else {}
    job_type = "listen_forward" if sub.get("kind") == "forward" else "subscription_tick"
    start_date = None
    if int(sub.get("last_seen_message_id") or 0) == 0 and (
        sub.get("initial_sync") == "since_date" and sub.get("initial_lookback")
    ):
        start_date = str(sub["initial_lookback"])
    limit = 0
    if int(sub.get("last_seen_message_id") or 0) == 0 and (
        sub.get("initial_sync") == "backfill_n" and sub.get("initial_lookback")
    ):
        try:
            limit = max(1, min(int(sub["initial_lookback"]), 5000))
        except ValueError:
            limit = 50
    return sync_engine.SyncSpec(
        job_type=job_type,
        chat_id=str(sub["chat_id"]),
        chat_title=str(sub.get("chat_title") or sub["chat_id"]),
        source_topic_id=int(sub.get("source_topic_id") or 0),
        source_topic_title=str(sub.get("source_topic_title") or ""),
        kind=str(sub.get("kind") or "download"),
        upload_telegram_chat_id=sub.get("upload_telegram_chat_id") or None,
        target_topic_id=int(sub.get("target_topic_id") or 0),
        has_protected_content=bool(sub.get("has_protected_content", False)),
        start_date=start_date,
        timezone=str((sub.get("schedule") or {}).get("timezone") or "UTC"),
        hashtags=list(sub.get("hashtags") or []),
        tag_mode=str(sub.get("tag_mode") or "any"),
        include_album=bool(sub.get("include_album", True)),
        media_filter=dict(media_filter),
        ad_policy=dict(sub.get("ad_policy") or {}),
        custom_filter=str(filters.get("custom_filter") or ""),
        dedup_enabled=bool(filters.get("dedup_enabled", True)),
        re_download_if_deleted=bool(sub.get("re_download_if_deleted", False)),
        limit=limit,
        subscription_id=str(sub["id"]),
        initial_sync=str(sub.get("initial_sync") or "new_only"),
        initial_lookback=str(sub.get("initial_lookback") or ""),
    )


class SubscriptionScheduler:  # pylint: disable=too-many-instance-attributes
    """Runs due subscriptions without overlapping ticks and handles recovery."""

    def __init__(
        self,
        app: Application,
        client: Any,
        add_download_fn: Callable[..., Any],
        forward_fn: Optional[Callable[..., Any]] = None,
    ):
        self.app = app
        self.client = client
        self.add_download_fn = add_download_fn
        self.forward_fn = forward_fn
        self._wake_event: Optional[asyncio.Event] = None
        self._sub_locks: dict[str, asyncio.Lock] = {}
        self._running = False
        self._task: Optional[asyncio.Task] = None
        self._last_prune_ts = 0.0

    def _get_lock(self, sub_id: str) -> asyncio.Lock:
        """Return or create the per-subscription non-overlap lock."""
        lock = self._sub_locks.get(sub_id)
        if lock is None:
            lock = asyncio.Lock()
            self._sub_locks[sub_id] = lock
        return lock

    def wake(self) -> None:
        """Interrupt scheduler sleep immediately when subscriptions change."""
        if self._wake_event is not None:
            self._wake_event.set()

    def start(self, loop: Optional[asyncio.AbstractEventLoop] = None) -> asyncio.Task:
        """Start the background scheduler loop on the active event loop."""
        target_loop = loop or asyncio.get_running_loop()
        self._running = True
        self._wake_event = asyncio.Event()
        self._coalesce_overdue_on_start()
        self._task = target_loop.create_task(self._loop())
        return self._task

    async def stop(self) -> None:
        """Stop the scheduler loop cleanly."""
        self._running = False
        self.wake()
        if self._task is not None and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None

    def _coalesce_overdue_on_start(self) -> None:
        """Ensure overdue subscriptions run once (with small jitter), not in a storm."""
        now = time.time()
        due = subscriptions.list_due_subscriptions(now)
        for idx, sub in enumerate(due):
            jitter = min(idx * 2.0, JITTER_SECONDS_MAX)
            subscriptions.update_subscription(sub["id"], {"next_run_at": now + jitter})
        # Ensure enabled subscriptions missing next_run_at get scheduled cleanly.
        for sub in subscriptions.list_subscriptions(enabled=True):
            if sub.get("next_run_at") is None:
                subscriptions.update_subscription(
                    sub["id"],
                    {
                        "next_run_at": subscriptions.compute_next_run(
                            sub["schedule"], now
                        )
                    },
                )

    async def _loop(self) -> None:
        """Background scheduling loop waking on earliest next_run_at."""
        while self._running and self.app.is_running:
            try:
                now = time.time()
                if now - self._last_prune_ts >= PRUNE_INTERVAL_SECONDS:
                    self._last_prune_ts = now
                    try:
                        state_db.get_db().prune_history()
                    except Exception as exc:
                        logger.warning(f"DB prune failed: {exc}")

                if (
                    get_download_state() is not DownloadState.StopDownload
                    and not flood_wait.is_flood_wait_active()
                ):
                    due = subscriptions.list_due_subscriptions(now)
                    for idx, sub in enumerate(due):
                        if not self._running or not self.app.is_running:
                            break
                        if idx > 0:
                            await asyncio.sleep(random.uniform(0.5, 2.5))
                        asyncio.create_task(self.run_subscription(sub["id"]))

                next_due = subscriptions.next_due_timestamp()
                wait_s = MAX_TICK_SLEEP
                if next_due is not None:
                    wait_s = max(0.5, min(MAX_TICK_SLEEP, next_due - time.time()))
                if self._wake_event is None:
                    await asyncio.sleep(wait_s)
                else:
                    self._wake_event.clear()
                    try:
                        await asyncio.wait_for(self._wake_event.wait(), timeout=wait_s)
                    except asyncio.TimeoutError:
                        pass
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.exception(f"Scheduler loop error: {exc}")
                await asyncio.sleep(5)

    async def run_subscription(  # pylint: disable=too-many-locals
        self, sub_id: str
    ) -> Optional[dict[str, Any]]:
        """Execute one subscription tick under a per-subscription non-overlap lock."""
        lock = self._get_lock(sub_id)
        if lock.locked():
            return None
        async with lock:
            sub = subscriptions.get_subscription(sub_id)
            if sub is None:
                return None

            started_at = time.time()
            # Push next_run_at forward right away to avoid tight re-triggering.
            next_ts = (
                subscriptions.compute_next_run(sub["schedule"], started_at)
                if sub["enabled"]
                else None
            )
            subscriptions.update_subscription(
                sub_id,
                {
                    "last_run_at": started_at,
                    "last_status": "running",
                    "last_error": "",
                    "next_run_at": next_ts,
                },
            )

            spec = _build_spec_from_sub(sub)
            last_seen = int(sub.get("last_seen_message_id") or 0)
            incremental = last_seen > 0 or sub.get("initial_sync") == "new_only"
            job = sync_engine.create_job(spec)

            try:
                result = await sync_engine.execute_sync_job(
                    self.client,
                    self.app,
                    job["id"],
                    spec,
                    add_download_fn=self.add_download_fn,
                    forward_fn=self.forward_fn,
                    incremental=incremental,
                    last_seen_message_id=last_seen,
                    wait_for_downloads=(spec.kind != "forward"),
                )
            except Exception as exc:
                failures = int(sub.get("consecutive_failures") or 0) + 1
                backoff = min(_BACKOFF_BASE * (2 ** min(failures - 1, 6)), _BACKOFF_CAP)
                retry_next = time.time() + backoff if sub["enabled"] else None
                subscriptions.update_subscription(
                    sub_id,
                    {
                        "last_status": "failed",
                        "last_error": str(exc)[:500],
                        "consecutive_failures": failures,
                        "next_run_at": retry_next,
                    },
                )
                logger.warning(f"Subscription {sub_id} failed ({failures}): {exc}")
                return {"job_id": job["id"], "status": "failed", "error": str(exc)}

            final_job = sync_engine.get_job(job["id"]) or {}
            status = str(result.get("status") or "completed")
            new_high_water = last_seen
            if status == "completed":
                new_high_water = max(
                    last_seen, int(result.get("last_seen_message_id") or 0)
                )
            elif status == "partial":
                new_high_water = max(
                    last_seen, int(result.get("last_seen_message_id") or 0)
                )
            for failed_msg_id in result.get("failed_ids") or ():
                subscriptions.upsert_retry(
                    sub_id, int(failed_msg_id), "sync download failed"
                )
            if status in ("completed", "partial"):
                due_retries = subscriptions.list_due_retries(sub_id)[:20]
                if due_retries:
                    await self._drain_due_retries(sub_id, spec, due_retries)
            subscriptions.increment_subscription_stats(
                sub_id,
                downloaded=int(final_job.get("downloaded_count") or 0),
                forwarded=int(final_job.get("forwarded_count") or 0),
                skipped_ad=int(final_job.get("skipped_ad_count") or 0),
                skipped_dup=int(final_job.get("skipped_dup_count") or 0),
            )
            updates: dict[str, Any] = {
                "last_seen_message_id": new_high_water,
                "last_seen_ts": time.time(),
                "last_status": "ok" if status == "completed" else status,
                "last_error": str(result.get("error") or ""),
            }
            if status in ("completed", "partial"):
                updates["consecutive_failures"] = 0
            else:
                failures = int(sub.get("consecutive_failures") or 0) + 1
                updates["consecutive_failures"] = failures
                if sub["enabled"]:
                    backoff = min(
                        _BACKOFF_BASE * (2 ** min(failures - 1, 6)), _BACKOFF_CAP
                    )
                    updates["next_run_at"] = time.time() + backoff
            subscriptions.update_subscription(sub_id, updates)
            return {"job_id": job["id"], "status": status, "last_seen": new_high_water}

    async def _drain_due_retries(
        self,
        sub_id: str,
        spec: sync_engine.SyncSpec,
        due_ids: list[int],
    ) -> None:
        """Re-enqueue due retry message IDs for a subscription."""
        try:
            chat_id = (
                int(spec.chat_id)
                if str(spec.chat_id).lstrip("-").isdigit()
                else spec.chat_id
            )
            fetched = await self.client.get_messages(
                chat_id=chat_id, message_ids=due_ids if len(due_ids) > 1 else due_ids[0]
            )
            msgs = (
                fetched
                if isinstance(fetched, (list, tuple))
                else ([fetched] if fetched is not None else [])
            )
        except Exception as exc:
            logger.debug(f"Retry fetch failed for subscription {sub_id}: {exc}")
            for mid in due_ids:
                subscriptions.upsert_retry(sub_id, int(mid), str(exc)[:200])
            return

        by_id = {
            int(getattr(m, "id", 0) or 0): m
            for m in msgs
            if m is not None and not getattr(m, "empty", False)
        }
        node = sync_engine.TaskNode(
            chat_id=chat_id,
            upload_telegram_chat_id=(
                int(spec.upload_telegram_chat_id)
                if spec.upload_telegram_chat_id
                and str(spec.upload_telegram_chat_id).lstrip("-").isdigit()
                else spec.upload_telegram_chat_id
            ),
            has_protected_content=spec.has_protected_content,
            task_type=sync_engine.TaskType.Download,
            topic_id=spec.target_topic_id,
        )
        node.subscription_id = sub_id
        node.skip_cursor_update = True
        node.ad_policy_override = dict(spec.ad_policy or {})
        node.media_filter_override = dict(spec.media_filter or {})
        node.task_source = spec.job_type
        for mid in due_ids:
            msg = by_id.get(int(mid))
            if msg is None:
                subscriptions.clear_retry(sub_id, int(mid))
                continue
            try:
                if spec.kind == "forward" and callable(self.forward_fn):
                    res = await self.forward_fn(node, msg)
                    if (
                        res is not None
                        and getattr(res, "name", None) == "FailedForward"
                    ):
                        subscriptions.upsert_retry(
                            sub_id, int(mid), "forward retry failed"
                        )
                    else:
                        subscriptions.clear_retry(sub_id, int(mid))
                else:
                    await self.add_download_fn(msg, node)
                    subscriptions.clear_retry(sub_id, int(mid))
            except Exception as exc:
                subscriptions.upsert_retry(sub_id, int(mid), str(exc)[:200])
