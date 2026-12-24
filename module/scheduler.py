"""Lightweight asyncio scheduler for Cron/interval/daily subscriptions."""

from __future__ import annotations

import asyncio
import random
import threading
import time
from typing import Any, Callable, Optional

from loguru import logger

from module import db as state_db
from module import dedup, flood_wait, subscriptions, sync_engine
from module.app import Application, DownloadStatus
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
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._sub_locks: dict[str, asyncio.Lock] = {}
        self._running_subs_lock = threading.Lock()
        self._running_sub_ids: set[str] = set()
        self._active_tasks: set[asyncio.Task[Any]] = set()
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

    def discard_subscription(self, sub_id: str) -> None:
        """Remove the cached lock for a deleted or obsolete subscription if idle."""
        lock = self._sub_locks.get(sub_id)
        if lock is not None and not lock.locked():
            self._sub_locks.pop(sub_id, None)

    def _prune_stale_locks(self) -> None:
        """Drop idle locks for subscriptions that no longer exist in SQLite."""
        if not self._sub_locks:
            return
        active_ids = {str(sub["id"]) for sub in subscriptions.list_subscriptions()}
        for sub_id in list(self._sub_locks.keys()):
            if str(sub_id) not in active_ids:
                self.discard_subscription(sub_id)

    def is_subscription_running(self, sub_id: str) -> bool:
        """Thread-safely report whether ``sub_id`` is currently executing a tick."""
        with self._running_subs_lock:
            return str(sub_id) in self._running_sub_ids

    def wake(self) -> None:
        """Thread-safely interrupt scheduler sleep when subscriptions change."""
        event = self._wake_event
        if event is None:
            return
        loop = self._loop
        if loop is not None and not loop.is_closed():
            try:
                running_loop = asyncio.get_running_loop()
            except RuntimeError:
                running_loop = None
            if running_loop is not loop:
                try:
                    loop.call_soon_threadsafe(event.set)
                except RuntimeError:
                    pass
                return
        event.set()

    def spawn_subscription(
        self, sub_id: str, *, loop: Optional[asyncio.AbstractEventLoop] = None
    ) -> asyncio.Task:
        """Schedule a tracked subscription run that is cancelled cleanly on stop()."""
        target_loop = loop or self._loop
        if target_loop is None or target_loop.is_closed():
            target_loop = asyncio.get_running_loop()
        task = target_loop.create_task(self.run_subscription(sub_id))
        self._active_tasks.add(task)

        def _on_done(done_task: asyncio.Task[Any]) -> None:
            self._active_tasks.discard(done_task)
            if done_task.cancelled():
                return
            exc = done_task.exception()
            if exc is not None:
                logger.warning(f"Manual subscription run {sub_id} failed: {exc}")

        task.add_done_callback(_on_done)
        return task

    def start(self, loop: Optional[asyncio.AbstractEventLoop] = None) -> asyncio.Task:
        """Start the background scheduler loop on the active event loop."""
        target_loop = loop or asyncio.get_running_loop()
        self._loop = target_loop
        self._running = True
        self._wake_event = asyncio.Event()
        self._coalesce_overdue_on_start()
        self._task = target_loop.create_task(self._loop_runner())
        return self._task

    async def stop(self) -> None:
        """Stop the scheduler loop and cancel any in-flight tick tasks cleanly."""
        self._running = False
        self.wake()
        to_cancel: list[asyncio.Task[Any]] = []
        if self._task is not None and not self._task.done():
            to_cancel.append(self._task)
        for active in list(self._active_tasks):
            if not active.done():
                to_cancel.append(active)
        for task in to_cancel:
            task.cancel()
        if to_cancel:
            await asyncio.gather(*to_cancel, return_exceptions=True)
        self._active_tasks.clear()
        self._sub_locks.clear()
        self._task = None

    def _coalesce_overdue_on_start(self) -> None:
        """Reset stale running rows and coalesce overdue ticks with jitter."""
        now = time.time()
        for sub in subscriptions.list_subscriptions():
            if sub.get("last_status") == "running":
                subscriptions.update_subscription(
                    sub["id"], {"last_status": "interrupted"}
                )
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

    def _next_idle_due_timestamp(self) -> Optional[float]:
        """Earliest ``next_run_at`` across enabled subscriptions not currently running."""
        earliest: Optional[float] = None
        for sub in subscriptions.list_subscriptions(enabled=True):
            if self.is_subscription_running(sub["id"]):
                continue
            ts = sub.get("next_run_at")
            if ts is None:
                continue
            val = float(ts)
            if earliest is None or val < earliest:
                earliest = val
        return earliest

    async def _loop_runner(self) -> None:
        """Background scheduling loop waking on earliest idle next_run_at."""
        while self._running and self.app.is_running:
            try:
                now = time.time()
                if now - self._last_prune_ts >= PRUNE_INTERVAL_SECONDS:
                    self._last_prune_ts = now
                    try:
                        state_db.get_db().prune_history()
                    except Exception as exc:
                        logger.warning(f"DB prune failed: {exc}")
                    self._prune_stale_locks()

                if (
                    get_download_state() is not DownloadState.StopDownload
                    and not flood_wait.is_flood_wait_active()
                ):
                    due = [
                        sub
                        for sub in subscriptions.list_due_subscriptions(now)
                        if not self.is_subscription_running(sub["id"])
                    ]
                    for idx, sub in enumerate(due):
                        if not self._running or not self.app.is_running:
                            break
                        if idx > 0:
                            await asyncio.sleep(random.uniform(0.5, 2.5))
                        if self.is_subscription_running(sub["id"]):
                            continue
                        task = asyncio.create_task(self.run_subscription(sub["id"]))
                        self._active_tasks.add(task)
                        task.add_done_callback(self._active_tasks.discard)

                next_due = self._next_idle_due_timestamp()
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

    async def run_subscription(  # pylint: disable=too-many-locals,too-many-branches
        self, sub_id: str
    ) -> Optional[dict[str, Any]]:
        """Execute one subscription tick under a per-subscription non-overlap lock."""
        if subscriptions.get_subscription(sub_id) is None:
            self.discard_subscription(sub_id)
            return None
        lock = self._get_lock(sub_id)
        if lock.locked():
            return None
        async with lock:
            with self._running_subs_lock:
                self._running_sub_ids.add(str(sub_id))
            try:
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
                        wait_for_downloads=(
                            spec.kind != "forward" or spec.has_protected_content
                        ),
                    )
                except asyncio.CancelledError:
                    subscriptions.update_subscription(
                        sub_id, {"last_status": "cancelled"}
                    )
                    raise
                except Exception as exc:
                    failures = int(sub.get("consecutive_failures") or 0) + 1
                    backoff = min(
                        _BACKOFF_BASE * (2 ** min(failures - 1, 6)), _BACKOFF_CAP
                    )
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
                for failed_msg_id in result.get("failed_ids") or ():
                    subscriptions.upsert_retry(
                        sub_id, int(failed_msg_id), "sync download failed"
                    )
                new_high_water = last_seen
                if status in ("completed", "partial"):
                    # Failed IDs are durably recorded in subscription_retries above,
                    # so advance cursor to scanned_high_water to prevent wedging.
                    new_high_water = max(
                        last_seen,
                        int(
                            result.get("scanned_high_water")
                            or result.get("last_seen_message_id")
                            or 0
                        ),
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
                finished_at = time.time()
                updates: dict[str, Any] = {
                    "last_seen_message_id": new_high_water,
                    "last_seen_ts": finished_at,
                    "last_status": "ok" if status == "completed" else status,
                    "last_error": str(result.get("error") or ""),
                }
                if status in ("completed", "partial"):
                    updates["consecutive_failures"] = 0
                    if sub["enabled"] and (next_ts is None or next_ts <= finished_at):
                        updates["next_run_at"] = subscriptions.compute_next_run(
                            sub["schedule"], finished_at
                        )
                elif status in ("cancelled", "paused"):
                    if sub["enabled"] and (next_ts is None or next_ts <= finished_at):
                        updates["next_run_at"] = subscriptions.compute_next_run(
                            sub["schedule"], finished_at
                        )
                else:
                    failures = int(sub.get("consecutive_failures") or 0) + 1
                    updates["consecutive_failures"] = failures
                    if sub["enabled"]:
                        backoff = min(
                            _BACKOFF_BASE * (2 ** min(failures - 1, 6)), _BACKOFF_CAP
                        )
                        updates["next_run_at"] = finished_at + backoff
                subscriptions.update_subscription(sub_id, updates)
                return {
                    "job_id": job["id"],
                    "status": status,
                    "last_seen": new_high_water,
                }
            finally:
                with self._running_subs_lock:
                    self._running_sub_ids.discard(str(sub_id))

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
        scope = (
            dedup.forward_scope(spec.upload_telegram_chat_id)
            if spec.kind == "forward" and spec.upload_telegram_chat_id
            else dedup.LOCAL_SCOPE
        )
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
        node.keep_local_file = spec.kind == "both"
        node.ad_policy_override = dict(spec.ad_policy or {})
        node.media_filter_override = dict(spec.media_filter or {})
        node.task_source = spec.job_type

        def _on_retry_download_done(
            _node: sync_engine.TaskNode,
            message: Any,
            download_status: DownloadStatus,
            *,
            file_name: str = "",
            file_size: int = 0,
            skip_reason: str = "",
            error: str = "",
        ) -> None:
            del skip_reason
            mid_done = int(getattr(message, "id", 0) or 0)
            if download_status is DownloadStatus.FailedDownload:
                subscriptions.upsert_retry(
                    sub_id, mid_done, error or "retry download failed"
                )
                return
            if download_status is DownloadStatus.Paused:
                return
            if download_status is DownloadStatus.SuccessDownload and spec.dedup_enabled:
                uid = dedup.extract_file_unique_id(message)
                if uid:
                    dedup.record_media(
                        scope,
                        uid,
                        chat_id=_node.chat_id,
                        message_id=mid_done,
                        file_name=file_name,
                        file_path=file_name,
                        size_bytes=file_size,
                        status="present",
                    )
            subscriptions.clear_retry(sub_id, mid_done)

        node.job_completion_callback = _on_retry_download_done

        for mid in due_ids:
            msg = by_id.get(int(mid))
            if msg is None:
                subscriptions.clear_retry(sub_id, int(mid))
                continue
            uid = dedup.extract_file_unique_id(msg)
            if (
                spec.dedup_enabled
                and uid
                and dedup.check_duplicate(
                    scope, uid, re_download_if_deleted=spec.re_download_if_deleted
                )
                is not None
            ):
                subscriptions.clear_retry(sub_id, int(mid))
                continue
            try:
                if (
                    spec.kind == "forward"
                    and not spec.has_protected_content
                    and callable(self.forward_fn)
                ):
                    res = await self.forward_fn(node, msg)
                    if (
                        res is not None
                        and getattr(res, "name", None) == "FailedForward"
                    ):
                        subscriptions.upsert_retry(
                            sub_id, int(mid), "forward retry failed"
                        )
                    else:
                        if spec.dedup_enabled and uid:
                            dedup.record_media(
                                scope,
                                uid,
                                chat_id=chat_id,
                                message_id=int(mid),
                                status="forwarded",
                            )
                        subscriptions.clear_retry(sub_id, int(mid))
                else:
                    added = await self.add_download_fn(msg, node)
                    if not added:
                        subscriptions.clear_retry(sub_id, int(mid))
            except Exception as exc:
                subscriptions.upsert_retry(sub_id, int(mid), str(exc)[:200])
