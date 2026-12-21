"""Unified SQLite state database with WAL mode and versioned migrations.

Stores persistent subscriptions (including unified listen_forward rules),
batch history pull jobs, per-job item diagnostics, subscription retry queues,
scoped ``file_unique_id`` deduplication state, and downloader tasks.
"""

from __future__ import annotations

import json
import math
import os
import sqlite3
import threading
import time
from contextlib import contextmanager
from typing import Any, Iterator, Optional

from loguru import logger

SCHEMA_VERSION = 2

_MIGRATIONS: list[tuple[int, tuple[str, ...]]] = [
    (
        1,
        (
            """
            CREATE TABLE IF NOT EXISTS tasks (
                key TEXT PRIMARY KEY,
                chat_id TEXT NOT NULL,
                message_id TEXT,
                task_id TEXT,
                config_key TEXT,
                status TEXT NOT NULL,
                source TEXT NOT NULL,
                file_name TEXT NOT NULL DEFAULT '',
                file_path TEXT NOT NULL DEFAULT '',
                total_bytes INTEGER NOT NULL DEFAULT 0,
                downloaded_bytes INTEGER NOT NULL DEFAULT 0,
                error TEXT NOT NULL DEFAULT '',
                skip_reason TEXT NOT NULL DEFAULT '',
                recovery_count INTEGER NOT NULL DEFAULT 0,
                created_at REAL NOT NULL,
                started_at REAL,
                finished_at REAL,
                updated_at REAL NOT NULL,
                node_json TEXT NOT NULL DEFAULT '{}'
            )
            """,
            "CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status, updated_at)",
            "CREATE INDEX IF NOT EXISTS idx_tasks_chat ON tasks(chat_id, source)",
            """
            CREATE TABLE IF NOT EXISTS subscriptions (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                enabled INTEGER NOT NULL DEFAULT 1,
                kind TEXT NOT NULL CHECK(kind IN ('download', 'forward', 'both')),
                chat_id TEXT NOT NULL,
                chat_title TEXT NOT NULL DEFAULT '',
                source_topic_id INTEGER NOT NULL DEFAULT 0,
                source_topic_title TEXT NOT NULL DEFAULT '',
                upload_telegram_chat_id TEXT,
                target_topic_id INTEGER NOT NULL DEFAULT 0,
                has_protected_content INTEGER NOT NULL DEFAULT 0,
                hashtags_json TEXT NOT NULL DEFAULT '[]',
                tag_mode TEXT NOT NULL DEFAULT 'any',
                include_album INTEGER NOT NULL DEFAULT 1,
                schedule_json TEXT NOT NULL,
                filters_json TEXT NOT NULL DEFAULT '{}',
                ad_policy_json TEXT NOT NULL DEFAULT '{}',
                initial_sync TEXT NOT NULL DEFAULT 'new_only',
                initial_lookback TEXT NOT NULL DEFAULT '',
                re_download_if_deleted INTEGER NOT NULL DEFAULT 0,
                last_seen_message_id INTEGER NOT NULL DEFAULT 0,
                last_seen_ts REAL,
                next_run_at REAL,
                last_run_at REAL,
                last_status TEXT NOT NULL DEFAULT 'idle',
                last_error TEXT NOT NULL DEFAULT '',
                consecutive_failures INTEGER NOT NULL DEFAULT 0,
                total_downloaded INTEGER NOT NULL DEFAULT 0,
                total_forwarded INTEGER NOT NULL DEFAULT 0,
                total_skipped_ad INTEGER NOT NULL DEFAULT 0,
                total_skipped_dup INTEGER NOT NULL DEFAULT 0,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """,
            (
                "CREATE INDEX IF NOT EXISTS idx_subscriptions_due "
                "ON subscriptions(enabled, next_run_at)"
            ),
            (
                "CREATE INDEX IF NOT EXISTS idx_subscriptions_chat "
                "ON subscriptions(chat_id, kind)"
            ),
            """
            CREATE TABLE IF NOT EXISTS sync_jobs (
                id TEXT PRIMARY KEY,
                subscription_id TEXT
                    REFERENCES subscriptions(id) ON DELETE SET NULL,
                job_type TEXT NOT NULL
                    CHECK(job_type IN (
                        'history_pull', 'subscription_tick', 'listen_forward'
                    )),
                status TEXT NOT NULL
                    CHECK(status IN (
                        'queued', 'running', 'paused', 'completed',
                        'partial', 'failed', 'cancelled'
                    )),
                chat_id TEXT NOT NULL,
                chat_title TEXT NOT NULL DEFAULT '',
                source_topic_id INTEGER NOT NULL DEFAULT 0,
                spec_json TEXT NOT NULL DEFAULT '{}',
                scanned_count INTEGER NOT NULL DEFAULT 0,
                matched_count INTEGER NOT NULL DEFAULT 0,
                queued_count INTEGER NOT NULL DEFAULT 0,
                downloaded_count INTEGER NOT NULL DEFAULT 0,
                forwarded_count INTEGER NOT NULL DEFAULT 0,
                failed_count INTEGER NOT NULL DEFAULT 0,
                skipped_type_count INTEGER NOT NULL DEFAULT 0,
                skipped_ad_count INTEGER NOT NULL DEFAULT 0,
                skipped_dup_count INTEGER NOT NULL DEFAULT 0,
                total_bytes INTEGER NOT NULL DEFAULT 0,
                resume_offset_id INTEGER NOT NULL DEFAULT 0,
                error TEXT NOT NULL DEFAULT '',
                created_at REAL NOT NULL,
                started_at REAL,
                finished_at REAL,
                updated_at REAL NOT NULL
            )
            """,
            (
                "CREATE INDEX IF NOT EXISTS idx_sync_jobs_status "
                "ON sync_jobs(status, updated_at)"
            ),
            (
                "CREATE INDEX IF NOT EXISTS idx_sync_jobs_sub "
                "ON sync_jobs(subscription_id, created_at)"
            ),
            """
            CREATE TABLE IF NOT EXISTS job_items (
                job_id TEXT NOT NULL REFERENCES sync_jobs(id) ON DELETE CASCADE,
                chat_id TEXT NOT NULL,
                message_id INTEGER NOT NULL,
                media_group_id TEXT NOT NULL DEFAULT '',
                file_unique_id TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL,
                skip_reason TEXT NOT NULL DEFAULT '',
                ad_score INTEGER NOT NULL DEFAULT 0,
                ad_rules_json TEXT NOT NULL DEFAULT '[]',
                file_name TEXT NOT NULL DEFAULT '',
                file_path TEXT NOT NULL DEFAULT '',
                size_bytes INTEGER NOT NULL DEFAULT 0,
                error TEXT NOT NULL DEFAULT '',
                retry_count INTEGER NOT NULL DEFAULT 0,
                updated_at REAL NOT NULL,
                PRIMARY KEY(job_id, chat_id, message_id)
            )
            """,
            (
                "CREATE INDEX IF NOT EXISTS idx_job_items_status "
                "ON job_items(job_id, status)"
            ),
            """
            CREATE TABLE IF NOT EXISTS subscription_retries (
                subscription_id TEXT NOT NULL
                    REFERENCES subscriptions(id) ON DELETE CASCADE,
                message_id INTEGER NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT NOT NULL DEFAULT '',
                next_retry_at REAL NOT NULL,
                PRIMARY KEY(subscription_id, message_id)
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS media_dedup (
                dedup_scope TEXT NOT NULL,
                file_unique_id TEXT NOT NULL,
                chat_id TEXT NOT NULL,
                message_id INTEGER NOT NULL,
                file_name TEXT NOT NULL DEFAULT '',
                file_path TEXT NOT NULL DEFAULT '',
                size_bytes INTEGER NOT NULL DEFAULT 0,
                media_type TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'present',
                first_seen_at REAL NOT NULL,
                last_seen_at REAL NOT NULL,
                hit_count INTEGER NOT NULL DEFAULT 1,
                PRIMARY KEY(dedup_scope, file_unique_id)
            )
            """,
            (
                "CREATE INDEX IF NOT EXISTS idx_media_dedup_chat_msg "
                "ON media_dedup(chat_id, message_id)"
            ),
        ),
    ),
    (
        2,
        (
            "ALTER TABLE tasks ADD COLUMN media_group_id TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE tasks ADD COLUMN file_unique_id TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE tasks ADD COLUMN resume_path TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE tasks ADD COLUMN resume_bytes INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE tasks ADD COLUMN paused_by TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE tasks ADD COLUMN ad_notice_json TEXT NOT NULL DEFAULT ''",
            "CREATE INDEX IF NOT EXISTS idx_tasks_group ON tasks(media_group_id)",
        ),
    ),
]


def _safe_int(raw: Any, default: int = 0) -> int:
    """Convert a JSON scalar to int safely without aborting legacy import."""
    if raw in (None, "") or isinstance(raw, bool):
        return default
    try:
        return int(raw)
    except (TypeError, ValueError, OverflowError):
        return default


def _safe_float(raw: Any, default: float = 0.0) -> float:
    """Convert a JSON scalar to finite float safely."""
    if raw in (None, "") or isinstance(raw, bool):
        return default
    try:
        val = float(raw)
        return val if math.isfinite(val) else default
    except (TypeError, ValueError, OverflowError):
        return default


def default_db_path() -> str:
    """Return the default SQLite state database location."""
    return os.path.join(os.path.abspath("."), "log", "tmd.db")


class StateDB:
    """Thread-safe SQLite connection manager with WAL and schema migrations."""

    def __init__(self, path: Optional[str] = None):
        self.path = path or default_db_path()
        self._lock = threading.RLock()
        self._conn: Optional[sqlite3.Connection] = None

    def _ensure_conn_locked(self) -> sqlite3.Connection:
        """Open the SQLite WAL connection and apply pending migrations."""
        if self._conn is not None:
            return self._conn
        directory = os.path.dirname(os.path.abspath(self.path))
        if directory:
            os.makedirs(directory, exist_ok=True)
        conn = sqlite3.connect(
            self.path,
            timeout=10.0,
            check_same_thread=False,
            isolation_level=None,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA busy_timeout=10000")
        conn.execute("PRAGMA foreign_keys=ON")
        self._run_migrations_locked(conn)
        self._conn = conn
        return conn

    def _run_migrations_locked(self, conn: sqlite3.Connection) -> None:
        """Apply unapplied schema migrations atomically across processes."""
        now = time.time()
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS schema_migrations (
                    version INTEGER PRIMARY KEY,
                    applied_at REAL NOT NULL
                )
                """)
            applied = {
                int(row["version"])
                for row in conn.execute("SELECT version FROM schema_migrations")
            }
            for version, statements in _MIGRATIONS:
                if version in applied:
                    continue
                for stmt in statements:
                    conn.execute(stmt)
                conn.execute(
                    "INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)",
                    (version, now),
                )
            conn.execute("COMMIT")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise

    @contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        """Yield the managed SQLite connection under the writer lock."""
        with self._lock:
            yield self._ensure_conn_locked()

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Execute a serialized write transaction with automatic rollback."""
        with self._lock:
            conn = self._ensure_conn_locked()
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
                conn.execute("COMMIT")
            except Exception:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise

    def close(self) -> None:
        """Close the SQLite connection if open."""
        with self._lock:
            if self._conn is not None:
                try:
                    self._conn.close()
                finally:
                    self._conn = None

    def prune_history(
        self,
        *,
        max_finished_jobs: int = 500,
        job_item_retention_days: int = 30,
        now: Optional[float] = None,
    ) -> dict[str, int]:
        """Prune old finished sync jobs and job_items to keep DB bounded."""
        current = time.time() if now is None else now
        cutoff = current - max(job_item_retention_days, 1) * 86400
        deleted_jobs = 0
        deleted_items = 0
        with self.transaction() as conn:
            rows = conn.execute(
                """
                SELECT id FROM sync_jobs
                WHERE status IN ('completed', 'partial', 'failed', 'cancelled')
                ORDER BY COALESCE(finished_at, updated_at) DESC
                LIMIT -1 OFFSET ?
                """,
                (max(max_finished_jobs, 0),),
            ).fetchall()
            if rows:
                ids = [(row["id"],) for row in rows]
                conn.executemany("DELETE FROM sync_jobs WHERE id = ?", ids)
                deleted_jobs = len(ids)
            cur = conn.execute(
                """
                DELETE FROM job_items
                WHERE updated_at < ?
                  AND job_id IN (
                    SELECT id FROM sync_jobs
                    WHERE status IN ('completed', 'partial', 'failed', 'cancelled')
                  )
                """,
                (cutoff,),
            )
            deleted_items = max(int(cur.rowcount or 0), 0)
        return {"deleted_jobs": deleted_jobs, "deleted_items": deleted_items}

    def import_legacy_tasks_json(self, json_path: str) -> int:
        """Idempotently import legacy ``log/tasks.json`` rows into ``tasks``."""
        if not json_path or not os.path.exists(json_path):
            return 0
        try:
            with open(json_path, encoding="utf-8") as task_file:
                payload = json.load(task_file)
        except Exception as exc:
            logger.warning(f"Failed to read legacy task store {json_path}: {exc}")
            return 0

        raw_tasks = payload.get("tasks", {}) if isinstance(payload, dict) else {}
        if not isinstance(raw_tasks, dict) or not raw_tasks:
            return 0

        imported = 0
        now = time.time()
        with self.transaction() as conn:
            for key, record in raw_tasks.items():
                if not isinstance(record, dict):
                    continue
                node = record.get("node")
                node_json = json.dumps(
                    node if isinstance(node, dict) else {},
                    ensure_ascii=False,
                    default=str,
                )
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO tasks (
                        key, chat_id, message_id, task_id, config_key,
                        status, source, file_name, file_path,
                        total_bytes, downloaded_bytes, error, skip_reason,
                        recovery_count, created_at, started_at, finished_at,
                        updated_at, node_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        str(record.get("key") or key),
                        str(record.get("chat_id") or ""),
                        (
                            None
                            if record.get("message_id") is None
                            else str(record.get("message_id"))
                        ),
                        (
                            None
                            if record.get("task_id") is None
                            else str(record.get("task_id"))
                        ),
                        (
                            None
                            if record.get("config_key") is None
                            else str(record.get("config_key"))
                        ),
                        str(record.get("status") or "pending"),
                        str(record.get("source") or "config"),
                        str(record.get("file_name") or ""),
                        str(record.get("file_path") or ""),
                        max(_safe_int(record.get("total_bytes"), 0), 0),
                        max(_safe_int(record.get("downloaded_bytes"), 0), 0),
                        str(record.get("error") or ""),
                        str(record.get("skip_reason") or ""),
                        max(_safe_int(record.get("recovery_count"), 0), 0),
                        _safe_float(record.get("created_at"), now),
                        record.get("started_at"),
                        record.get("finished_at"),
                        _safe_float(record.get("updated_at"), now),
                        node_json,
                    ),
                )
                if cur.rowcount:
                    imported += 1
        migrated_path = f"{json_path}.migrated"
        try:
            if not os.path.exists(migrated_path):
                os.replace(json_path, migrated_path)
        except OSError as exc:
            logger.warning(f"Could not rename migrated task store {json_path}: {exc}")
        if imported:
            logger.info(f"Imported {imported} legacy task record(s) into {self.path}")
        return imported


_global_lock = threading.RLock()
_configured_path: Optional[str] = None
_db_instance: Optional[StateDB] = None


def configure_db(path: Optional[str] = None) -> StateDB:
    """Configure the singleton SQLite database path and reopen cleanly."""
    # pylint: disable=global-statement
    global _configured_path, _db_instance
    with _global_lock:
        if _db_instance is not None:
            _db_instance.close()
        _configured_path = path
        _db_instance = StateDB(path or default_db_path())
        return _db_instance


def get_db() -> StateDB:
    """Return the active singleton StateDB instance."""
    # pylint: disable=global-statement
    global _db_instance
    with _global_lock:
        target = _configured_path or default_db_path()
        if _db_instance is None or _db_instance.path != target:
            if _db_instance is not None:
                _db_instance.close()
            _db_instance = StateDB(target)
        return _db_instance


def close_db(*, reset_path: bool = False) -> None:
    """Close the singleton StateDB connection if open."""
    # pylint: disable=global-statement
    global _db_instance, _configured_path
    with _global_lock:
        if _db_instance is not None:
            _db_instance.close()
            _db_instance = None
        if reset_path:
            _configured_path = None


def row_to_dict(row: Optional[sqlite3.Row]) -> Optional[dict[str, Any]]:
    """Convert an optional sqlite3.Row to a plain dict."""
    return dict(row) if row is not None else None
