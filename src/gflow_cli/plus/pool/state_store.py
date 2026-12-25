"""Independent SQLite persistence for Plus jobs and account cooldowns.

Stored in ``<GFLOW_CLI_HOME>/plus_state.db`` so upstream ``gflow.db`` schema
and migrations are never touched.
"""

from __future__ import annotations

import atexit
import json
import sqlite3
import threading
import weakref
from collections.abc import Callable, Collection, Generator, Mapping, Sequence
from contextlib import contextmanager, suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Self, TypeVar, cast

from gflow_cli.plus.pool.models import JobKind, JobStatus, PoolJob

_T = TypeVar("_T")

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS plus_jobs (
    job_id TEXT PRIMARY KEY,
    batch_id TEXT,
    label TEXT,
    kind TEXT NOT NULL,
    task_type TEXT NOT NULL,
    status TEXT NOT NULL,
    preferred_profile TEXT,
    assigned_profile TEXT,
    payload_json TEXT NOT NULL,
    result_json TEXT,
    error_json TEXT,
    may_have_spent INTEGER NOT NULL DEFAULT 0,
    attempts_json TEXT NOT NULL DEFAULT '[]',
    depends_on_json TEXT NOT NULL DEFAULT '[]',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    owner TEXT,
    superseded_by TEXT,
    skip_if_exists INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS idx_plus_jobs_batch ON plus_jobs(batch_id);
CREATE INDEX IF NOT EXISTS idx_plus_jobs_status ON plus_jobs(status);
CREATE INDEX IF NOT EXISTS idx_plus_jobs_status_updated ON plus_jobs(status, updated_at);
CREATE INDEX IF NOT EXISTS idx_plus_jobs_batch_status ON plus_jobs(batch_id, status);
CREATE INDEX IF NOT EXISTS idx_plus_jobs_label ON plus_jobs(label);
CREATE INDEX IF NOT EXISTS idx_plus_jobs_created_at ON plus_jobs(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_plus_jobs_status_created ON plus_jobs(status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_plus_jobs_updated_at ON plus_jobs(updated_at DESC, attempts_json);

CREATE TABLE IF NOT EXISTS plus_account_state (
    profile TEXT PRIMARY KEY,
    credits INTEGER,
    credits_checked_at REAL,
    credits_attempt_at REAL,
    cooldown_until REAL,
    cooldown_reason TEXT,
    capability_cooldowns_json TEXT NOT NULL DEFAULT '{}',
    about_streak INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    last_used_at REAL,
    disabled INTEGER NOT NULL DEFAULT 0,
    proxy TEXT,
    sticky_project_id TEXT,
    sticky_project_updated_at REAL,
    sticky_project_uses INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS plus_egress_state (
    egress_key TEXT PRIMARY KEY,
    cooldown_until REAL,
    cooldown_reason TEXT,
    last_used_at REAL,
    last_profile TEXT,
    backoff_multiplier REAL NOT NULL DEFAULT 1.0,
    consecutive_successes INTEGER NOT NULL DEFAULT 0,
    videos_since_breather INTEGER NOT NULL DEFAULT 0,
    last_submit_ts REAL,
    last_finish_ts REAL,
    last_finish_profile TEXT,
    current_cap INTEGER,
    adaptive_clean_successes INTEGER NOT NULL DEFAULT 0,
    speed_gear INTEGER,
    gear_clean_successes INTEGER NOT NULL DEFAULT 0,
    waf_events_json TEXT NOT NULL DEFAULT '[]',
    gear_reason TEXT
);
"""

_EGRESS_EXTRA_COLUMNS: tuple[tuple[str, str], ...] = (
    ("last_submit_ts", "REAL"),
    ("last_finish_ts", "REAL"),
    ("last_finish_profile", "TEXT"),
    ("current_cap", "INTEGER"),
    ("adaptive_clean_successes", "INTEGER NOT NULL DEFAULT 0"),
    ("speed_gear", "INTEGER"),
    ("gear_clean_successes", "INTEGER NOT NULL DEFAULT 0"),
    ("waf_events_json", "TEXT NOT NULL DEFAULT '[]'"),
    ("gear_reason", "TEXT"),
)


def utc_now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def open_readonly_sqlite(db_path: Path, *, timeout: float = 5.0) -> sqlite3.Connection:
    """Open ``db_path`` read-only via an encoded ``file:`` URI (safe for ``#``/``?``/``%``)."""
    return sqlite3.connect(f"{db_path.resolve().as_uri()}?mode=ro", uri=True, timeout=timeout)


_OPEN_HOLDERS_LOCK = threading.Lock()
_OPEN_HOLDERS: set[_ConnectionHolder] = set()


class _ConnectionHolder:
    """Owns one persistent WAL SQLite connection without referencing ``PlusStateStore``.

    Keeping the handle outside the store object lets ``weakref.finalize`` and ``atexit``
    close connections deterministically on GC or process exit with zero reference cycles.
    """

    __slots__ = ("con", "db_path", "lock", "tx_depth")

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.lock = threading.RLock()
        self.con: sqlite3.Connection | None = None
        self.tx_depth = 0

    def ensure(self, *, init_wal: bool = False) -> sqlite3.Connection:
        with self.lock:
            con = self.con
            if con is None:
                con = sqlite3.connect(
                    self.db_path,
                    timeout=10.0,
                    isolation_level=None,
                    check_same_thread=False,
                )
                try:
                    con.row_factory = sqlite3.Row
                    con.execute("PRAGMA synchronous=NORMAL")
                    if init_wal:
                        con.execute("PRAGMA journal_mode=WAL")
                except BaseException:
                    con.close()
                    raise
                self.con = con
                with _OPEN_HOLDERS_LOCK:
                    _OPEN_HOLDERS.add(self)
            elif init_wal and not con.in_transaction:
                con.execute("PRAGMA journal_mode=WAL")
            return con

    def close(self) -> None:
        with self.lock:
            con = self.con
            self.con = None
            self.tx_depth = 0
            if con is None:
                return
            with _OPEN_HOLDERS_LOCK:
                _OPEN_HOLDERS.discard(self)
            with suppress(sqlite3.Error):
                if con.in_transaction:
                    con.execute("ROLLBACK")
            with suppress(sqlite3.Error):
                con.close()


def _close_all_open_stores() -> None:
    with _OPEN_HOLDERS_LOCK:
        holders = list(_OPEN_HOLDERS)
    for holder in holders:
        holder.close()


atexit.register(_close_all_open_stores)


class _StoreBase:
    _db_path: Path
    _conn_holder: _ConnectionHolder
    _finalizer: weakref.finalize[[], Any]

    def _init_connection_holder(self, db_path: Path) -> None:
        holder = _ConnectionHolder(db_path)
        self._conn_holder = holder
        self._finalizer = weakref.finalize(self, holder.close)

    def close(self) -> None:
        """Close the persistent SQLite connection and release OS file handles."""
        self._conn_holder.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    @contextmanager
    def _connect(
        self, *, init_wal: bool = False, readonly: bool = False
    ) -> Generator[sqlite3.Connection]:
        """Serialize access to the persistent autocommit WAL connection under ``RLock``.

        ``isolation_level=None`` keeps reads in autocommit mode so every ``SELECT`` sees
        cross-instance/cross-process WAL commits immediately and never pins a snapshot.
        Explicit ``BEGIN IMMEDIATE`` blocks commit on clean exit and roll back on error.
        """
        holder = self._conn_holder
        with holder.lock:
            con = holder.ensure(init_wal=init_wal)
            outermost = holder.tx_depth == 0
            holder.tx_depth += 1
            try:
                yield con
            except BaseException:
                if outermost and holder.con is con and con.in_transaction:
                    with suppress(sqlite3.Error):
                        con.execute("ROLLBACK")
                raise
            else:
                if outermost and holder.con is con and con.in_transaction:
                    con.execute("ROLLBACK" if readonly else "COMMIT")
            finally:
                holder.tx_depth = max(0, holder.tx_depth - 1)


class _EgressPacingOps(_StoreBase):
    """Submit cadence per egress shared by every gflow process using this database."""

    def reserve_egress_submit(
        self,
        egress_key: str,
        *,
        earliest: float,
        gap: float,
        switch_gap: float,
        profile: str,
    ) -> float:
        """Book the next submit slot on ``egress_key`` and return its timestamp.

        In one ``BEGIN IMMEDIATE`` transaction, so two processes never book the same slot:
        the slot is at least ``gap`` after the last booked submit and, when another profile
        finished last on this egress, ``switch_gap`` after that finish.
        """
        with self._connect() as con:
            con.execute("BEGIN IMMEDIATE")
            row = con.execute(
                "SELECT last_submit_ts, last_finish_ts, last_finish_profile "
                "FROM plus_egress_state WHERE egress_key = ?",
                (egress_key,),
            ).fetchone()
            slot = earliest
            if row is not None:
                if row["last_submit_ts"] is not None and gap > 0:
                    slot = max(slot, float(row["last_submit_ts"]) + gap)
                finisher = row["last_finish_profile"]
                if finisher and finisher != profile and row["last_finish_ts"] is not None:
                    slot = max(slot, float(row["last_finish_ts"]) + switch_gap)
            con.execute(
                "INSERT INTO plus_egress_state (egress_key, last_submit_ts) VALUES (?, ?) "
                "ON CONFLICT(egress_key) DO UPDATE SET last_submit_ts = "
                "MAX(COALESCE(last_submit_ts, 0), excluded.last_submit_ts)",
                (egress_key, slot),
            )
            return slot

    def note_egress_finish(self, egress_key: str, profile: str, at: float) -> None:
        """Record which profile last finished on ``egress_key``, for the switch gap."""
        with self._connect() as con:
            con.execute(
                "INSERT INTO plus_egress_state (egress_key, last_finish_ts, last_finish_profile) "
                "VALUES (?, ?, ?) ON CONFLICT(egress_key) DO UPDATE SET "
                "last_finish_ts = excluded.last_finish_ts, "
                "last_finish_profile = excluded.last_finish_profile",
                (egress_key, at, profile),
            )

    def set_active_profiles(
        self,
        active: Collection[str],
        all_profiles: Collection[str],
    ) -> tuple[list[str], list[str]]:
        """Atomically enable ``active`` and disable every other known profile in one transaction."""
        active_set = set(active)
        known = set(all_profiles) | active_set
        enabled = sorted(active_set)
        with self._connect() as con:
            con.execute("BEGIN IMMEDIATE")
            stored = {
                str(r["profile"])
                for r in con.execute("SELECT profile FROM plus_account_state").fetchall()
            }
            disabled = sorted((known | stored) - active_set)
            for name in enabled:
                con.execute(
                    "INSERT INTO plus_account_state (profile, disabled) VALUES (?, 0) "
                    "ON CONFLICT(profile) DO UPDATE SET disabled = 0",
                    (name,),
                )
            for name in disabled:
                con.execute(
                    "INSERT INTO plus_account_state (profile, disabled) VALUES (?, 1) "
                    "ON CONFLICT(profile) DO UPDATE SET disabled = 1",
                    (name,),
                )
        return enabled, disabled


class _JobStatusOps(_StoreBase):
    """Targeted job-row updates and counts that never rewrite a whole row.

    Kept apart from ``PlusStateStore`` (which inherits them) to bound each class's surface.
    """

    def claim_orphan(self, job_id: str, old_owner: str | None, new_owner: str) -> bool:
        """Atomically take an unfinished job from ``old_owner``; False if another process won."""
        with self._connect() as con:
            cur = con.execute(
                "UPDATE plus_jobs SET owner = ?, updated_at = ? "
                "WHERE job_id = ? AND owner IS ? AND status IN ('queued', 'running')",
                (new_owner, utc_now_iso(), job_id, old_owner),
            )
            return cur.rowcount == 1

    def create_retry_jobs_atomic(
        self,
        new_jobs: Sequence[PoolJob],
        replacements: Mapping[str, str],
    ) -> list[PoolJob]:
        """Atomically supersede originals and insert only claimed replacement jobs."""
        if not new_jobs:
            return []
        now = utc_now_iso()
        by_new_id = {job.job_id: job for job in new_jobs}
        claimed: list[PoolJob] = []
        with self._connect() as con:
            con.execute("BEGIN IMMEDIATE")
            for orig_id, new_id in replacements.items():
                cur = con.execute(
                    "UPDATE plus_jobs SET superseded_by = ?, updated_at = ? "
                    "WHERE job_id = ? AND superseded_by IS NULL",
                    (new_id, now, orig_id),
                )
                if cur.rowcount == 1 and (job := by_new_id.get(new_id)) is not None:
                    con.execute(_INSERT_JOB_SQL, _job_to_insert_row(job, now))
                    claimed.append(job)
        return claimed

    def claim_queued_to_running(self, job_id: str, profile: str) -> bool:
        """Atomically move a queued job to running; False if cancelled or already started."""
        with self._connect() as con:
            cur = con.execute(
                "UPDATE plus_jobs SET status = 'running', assigned_profile = ?, updated_at = ? "
                "WHERE job_id = ? AND status = 'queued'",
                (profile, utc_now_iso(), job_id),
            )
            return cur.rowcount == 1

    def apply_account_success_tx(
        self,
        profile: str,
        *,
        now: float,
        deduct_credits: int | None = None,
        sticky_project_id: str | None = None,
        skipped_existing: bool = False,
        clear_capability: str | None = None,
    ) -> None:
        """Atomically record a profile success without clobbering an active cooldown."""
        with self._connect() as con:
            con.execute("BEGIN IMMEDIATE")
            row = con.execute(
                "SELECT credits, cooldown_until, sticky_project_id, sticky_project_uses, "
                "capability_cooldowns_json "
                "FROM plus_account_state WHERE profile = ?",
                (profile,),
            ).fetchone()
            updated_credits: int | None = None
            updated_cap_json: str | None = None
            clear_cd = True
            sticky_uses: int | None = None
            if row is not None:
                if deduct_credits is not None and isinstance(row["credits"], int):
                    # Local deduction estimates spend; never advance credits_checked_at so
                    # stale cached balances still refresh once credit_cache_ttl_s expires.
                    updated_credits = max(0, row["credits"] - max(0, deduct_credits))
                cd_until = row["cooldown_until"]
                clear_cd = cd_until is None or float(cd_until) <= now
                if clear_capability:
                    updated_cap_json = _remove_capability_cooldown_json(
                        row["capability_cooldowns_json"], clear_capability, now=now
                    )
                if sticky_project_id:
                    prev_pid = row["sticky_project_id"]
                    prev_uses = int(row["sticky_project_uses"] or 0)
                    if skipped_existing:
                        sticky_uses = prev_uses if prev_pid == sticky_project_id else 0
                    else:
                        sticky_uses = (prev_uses + 1) if prev_pid == sticky_project_id else 1
            elif sticky_project_id:
                sticky_uses = 0 if skipped_existing else 1
            _upsert_account_row_in_tx(
                con,
                profile=profile,
                credits=updated_credits,
                last_used_at=now,
                last_error="",
                clear_cooldown=clear_cd,
                capability_cooldowns_json=updated_cap_json,
                about_streak=0 if not skipped_existing else None,
                sticky_project_id=sticky_project_id,
                sticky_project_updated_at=now if sticky_project_id else None,
                sticky_project_uses=sticky_uses,
            )

    def apply_egress_update_tx(
        self,
        egress_key: str,
        compute: Callable[[dict[str, Any]], tuple[_T, dict[str, Any]]],
    ) -> _T:
        """Read-modify-write one ``plus_egress_state`` row inside ``BEGIN IMMEDIATE``.

        ``compute(eg_st)`` returns ``(result, updates_dict)``.
        """
        with self._connect() as con:
            con.execute("BEGIN IMMEDIATE")
            row = con.execute(
                "SELECT * FROM plus_egress_state WHERE egress_key = ?", (egress_key,)
            ).fetchone()
            eg_st = dict(row) if row is not None else {}
            result, updates = compute(eg_st)
            if updates:
                _upsert_egress_row_in_tx(con, egress_key, **updates)
            return result

    def mark_job_recovered_atomic(
        self,
        job_id: str,
        *,
        profile: str,
        media_id: str,
        project_id: str | None,
        final_path: str,
    ) -> bool:
        """Atomically mark a non-running job succeeded with recovered output."""
        with self._connect() as con:
            con.execute("BEGIN IMMEDIATE")
            row = con.execute(
                "SELECT status, result_json FROM plus_jobs WHERE job_id = ?",
                (job_id,),
            ).fetchone()
            if row is None or str(row["status"]) == "running":
                return False
            existing_result = _parse_json_object(row["result_json"])
            merged: dict[str, Any] = {
                **existing_result,
                "profile": profile,
                "media_id": media_id,
                "output_paths": [final_path],
                "local_paths": [final_path],
                "recovered": True,
            }
            if project_id:
                merged["project_id"] = project_id
            cur = con.execute(
                "UPDATE plus_jobs SET "
                "status = 'succeeded', assigned_profile = ?, result_json = ?, "
                "error_json = NULL, may_have_spent = 0, updated_at = ? "
                "WHERE job_id = ? AND status != 'running'",
                (profile, json.dumps(merged, ensure_ascii=False), utc_now_iso(), job_id),
            )
            return cur.rowcount == 1

    def cancel_queued_job(self, job_id: str) -> bool:
        """Mark a still-queued job cancelled without overwriting the rest of its row."""
        with self._connect() as con:
            cur = con.execute(
                "UPDATE plus_jobs SET status = 'cancelled', updated_at = ? "
                "WHERE job_id = ? AND status = 'queued'",
                (utc_now_iso(), job_id),
            )
            return cur.rowcount == 1

    def count_job_statuses(self, batch_id: str | None = None) -> dict[str, int]:
        """Job count per status, over one batch or every job, with no row limit."""
        with self._connect(readonly=True) as con:
            if batch_id is None:
                rows = con.execute(
                    "SELECT status, COUNT(*) AS n FROM plus_jobs GROUP BY status"
                ).fetchall()
            else:
                rows = con.execute(
                    "SELECT status, COUNT(*) AS n FROM plus_jobs WHERE batch_id = ? "
                    "GROUP BY status",
                    (batch_id,),
                ).fetchall()
        counts = dict.fromkeys(_ALL_STATUSES, 0)
        for row in rows:
            counts[str(row["status"])] = int(row["n"])
        return counts

    def mark_jobs_superseded(self, replacements: Mapping[str, str]) -> int:
        """Record ``superseded_by`` on retried jobs so repeated retries never double-queue them."""
        if not replacements:
            return 0
        now = utc_now_iso()
        changed = 0
        with self._connect() as con:
            con.execute("BEGIN IMMEDIATE")
            for orig_id, new_id in replacements.items():
                cur = con.execute(
                    "UPDATE plus_jobs SET superseded_by = ?, updated_at = ? "
                    "WHERE job_id = ? AND superseded_by IS NULL",
                    (new_id, now, orig_id),
                )
                changed += cur.rowcount
        return changed

    def count_recent_jobs(self, *, limit: int = 20) -> int:
        """Lightweight count of up to ``limit`` rows without deserializing ``PoolJob`` JSON."""
        capped = max(1, min(limit, 500))
        with self._connect(readonly=True) as con:
            row = con.execute(
                "SELECT COUNT(*) AS n FROM (SELECT 1 FROM plus_jobs LIMIT ?)",
                (capped,),
            ).fetchone()
        return int(row["n"]) if row is not None else 0

    def cancel_queued_jobs(
        self,
        *,
        job_ids: Sequence[str] | None = None,
        batch_id: str | None = None,
    ) -> tuple[list[str], dict[str, int]]:
        """Atomically cancel queued jobs in a batch or ID list; return cancelled IDs and counts."""
        now = utc_now_iso()
        cancelled_ids: list[str] = []
        counts = dict.fromkeys(_ALL_STATUSES, 0)
        with self._connect() as con:
            con.execute("BEGIN IMMEDIATE")
            if batch_id is not None:
                cancelled_ids, counts = _cancel_batch_in_tx(con, batch_id, now)
            elif job_ids:
                cancelled_ids, counts = _cancel_job_ids_in_tx(con, job_ids, now)
        return cancelled_ids, counts

    def list_batches(
        self,
        *,
        limit: int = 20,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        """List recent ``batch_id`` summaries via indexed ``GROUP BY``."""
        capped = max(1, min(limit, 200))
        sql, params = _batch_list_query(status, capped)
        with self._connect(readonly=True) as con:
            rows = con.execute(sql, params).fetchall()
        return [_row_to_batch_summary(row) for row in rows]

    def list_jobs_by_label(
        self,
        pattern: str,
        *,
        batch_id: str | None = None,
    ) -> list[PoolJob]:
        """Return jobs whose ``label`` matches SQL ``LIKE`` ``pattern``."""
        with self._connect(readonly=True) as con:
            if batch_id is not None:
                rows = con.execute(
                    "SELECT * FROM plus_jobs WHERE batch_id = ? AND label LIKE ? "
                    "ORDER BY created_at DESC",
                    (batch_id, pattern),
                ).fetchall()
            else:
                rows = con.execute(
                    "SELECT * FROM plus_jobs WHERE label LIKE ? ORDER BY created_at DESC",
                    (pattern,),
                ).fetchall()
        return [_row_to_job(r) for r in rows]


class PlusStateStore(_JobStatusOps, _EgressPacingOps):
    """Thread-safe lightweight SQLite repository for Plus runtime state."""

    def __init__(self, db_path: Path) -> None:
        self._db_path = db_path
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_connection_holder(db_path)
        try:
            with self._connect(init_wal=True) as con:
                con.executescript(_SCHEMA_SQL)
                columns = {r["name"] for r in con.execute("PRAGMA table_info(plus_jobs)")}
                if "owner" not in columns:
                    con.execute("ALTER TABLE plus_jobs ADD COLUMN owner TEXT")
                if "depends_on_json" not in columns:
                    con.execute(
                        "ALTER TABLE plus_jobs ADD COLUMN "
                        "depends_on_json TEXT NOT NULL DEFAULT '[]'"
                    )
                if "superseded_by" not in columns:
                    con.execute("ALTER TABLE plus_jobs ADD COLUMN superseded_by TEXT")
                if "skip_if_exists" not in columns:
                    con.execute(
                        "ALTER TABLE plus_jobs ADD COLUMN skip_if_exists INTEGER NOT NULL DEFAULT 1"
                    )
                self._upgrade_account_columns(con)
                self._upgrade_egress_columns(con)
        except BaseException:
            self.close()
            raise

    @staticmethod
    def _upgrade_account_columns(con: sqlite3.Connection) -> None:
        acc_cols = {r["name"] for r in con.execute("PRAGMA table_info(plus_account_state)")}
        for column, decl in (
            ("disabled", "INTEGER NOT NULL DEFAULT 0"),
            ("proxy", "TEXT"),
            ("sticky_project_id", "TEXT"),
            ("sticky_project_updated_at", "REAL"),
            ("sticky_project_uses", "INTEGER NOT NULL DEFAULT 0"),
            ("credits_attempt_at", "REAL"),
            ("capability_cooldowns_json", "TEXT NOT NULL DEFAULT '{}'"),
            ("about_streak", "INTEGER NOT NULL DEFAULT 0"),
        ):
            if column not in acc_cols:
                con.execute(f"ALTER TABLE plus_account_state ADD COLUMN {column} {decl}")

    @staticmethod
    def _upgrade_egress_columns(con: sqlite3.Connection) -> None:
        eg_cols = {r["name"] for r in con.execute("PRAGMA table_info(plus_egress_state)")}
        if "backoff_multiplier" not in eg_cols:
            con.execute(
                "ALTER TABLE plus_egress_state ADD COLUMN "
                "backoff_multiplier REAL NOT NULL DEFAULT 1.0"
            )
        if "consecutive_successes" not in eg_cols:
            con.execute(
                "ALTER TABLE plus_egress_state ADD COLUMN "
                "consecutive_successes INTEGER NOT NULL DEFAULT 0"
            )
        if "videos_since_breather" not in eg_cols:
            con.execute(
                "ALTER TABLE plus_egress_state ADD COLUMN "
                "videos_since_breather INTEGER NOT NULL DEFAULT 0"
            )
        for column, decl in _EGRESS_EXTRA_COLUMNS:
            if column not in eg_cols:
                con.execute(f"ALTER TABLE plus_egress_state ADD COLUMN {column} {decl}")

    @property
    def db_path(self) -> Path:
        return self._db_path

    # --- Account state ------------------------------------------------------

    def get_account_state(self, profile: str) -> dict[str, Any]:
        with self._connect(readonly=True) as con:
            row = con.execute(
                "SELECT * FROM plus_account_state WHERE profile = ?", (profile,)
            ).fetchone()
        return dict(row) if row is not None else {}

    def list_account_states(self) -> dict[str, dict[str, Any]]:
        with self._connect(readonly=True) as con:
            rows = con.execute("SELECT * FROM plus_account_state").fetchall()
        return {str(r["profile"]): dict(r) for r in rows}

    def upsert_account_state(
        self,
        profile: str,
        *,
        credits: int | None = None,
        credits_checked_at: float | None = None,
        credits_attempt_at: float | None = None,
        cooldown_until: float | None = None,
        cooldown_reason: str | None = None,
        capability_cooldowns_json: str | None = None,
        clear_capability_cooldowns: bool = False,
        about_streak: int | None = None,
        last_error: str | None = None,
        last_used_at: float | None = None,
        clear_cooldown: bool = False,
        disabled: bool | None = None,
        proxy: str | None = None,
        clear_proxy: bool = False,
        sticky_project_id: str | None = None,
        sticky_project_updated_at: float | None = None,
        sticky_project_uses: int | None = None,
        clear_sticky_project: bool = False,
    ) -> None:
        with self._connect() as con:
            _upsert_account_row_in_tx(
                con,
                profile=profile,
                credits=credits,
                credits_checked_at=credits_checked_at,
                credits_attempt_at=credits_attempt_at,
                cooldown_until=cooldown_until,
                cooldown_reason=cooldown_reason,
                capability_cooldowns_json=capability_cooldowns_json,
                clear_capability_cooldowns=clear_capability_cooldowns,
                about_streak=about_streak,
                last_error=last_error,
                last_used_at=last_used_at,
                clear_cooldown=clear_cooldown,
                disabled=disabled,
                proxy=proxy,
                clear_proxy=clear_proxy,
                sticky_project_id=sticky_project_id,
                sticky_project_updated_at=sticky_project_updated_at,
                sticky_project_uses=sticky_project_uses,
                clear_sticky_project=clear_sticky_project,
            )

    def clear_all_cooldowns(self) -> int:
        """Clear cooldowns across every stored profile and egress group."""
        with self._connect() as con:
            con.execute("BEGIN IMMEDIATE")
            cur = con.execute(
                "UPDATE plus_account_state SET cooldown_until = NULL, cooldown_reason = NULL, "
                "capability_cooldowns_json = '{}', about_streak = 0 "
                "WHERE cooldown_until IS NOT NULL OR cooldown_reason IS NOT NULL "
                "OR capability_cooldowns_json != '{}' OR about_streak != 0"
            )
            con.execute(
                "UPDATE plus_egress_state "
                "SET cooldown_until = NULL, cooldown_reason = NULL, "
                "backoff_multiplier = 1.0, consecutive_successes = 0, "
                "current_cap = NULL, adaptive_clean_successes = 0, "
                "speed_gear = NULL, gear_clean_successes = 0, "
                "waf_events_json = '[]', gear_reason = NULL "
                "WHERE cooldown_until IS NOT NULL OR cooldown_reason IS NOT NULL "
                "OR backoff_multiplier != 1.0 OR current_cap IS NOT NULL "
                "OR adaptive_clean_successes != 0 "
                "OR speed_gear IS NOT NULL OR gear_clean_successes != 0 "
                "OR waf_events_json != '[]' OR gear_reason IS NOT NULL"
            )
            return cur.rowcount

    def clear_all_sticky_projects(self) -> int:
        """Clear cached sticky Flow projects across every stored profile."""
        with self._connect() as con:
            cur = con.execute(
                "UPDATE plus_account_state "
                "SET sticky_project_id = NULL, sticky_project_updated_at = NULL, "
                "sticky_project_uses = 0 "
                "WHERE sticky_project_id IS NOT NULL OR sticky_project_uses != 0"
            )
            return cur.rowcount

    def clear_all_proxies(self) -> int:
        """Clear persisted per-profile proxy overrides across every stored profile."""
        with self._connect() as con:
            cur = con.execute("UPDATE plus_account_state SET proxy = NULL WHERE proxy IS NOT NULL")
            return cur.rowcount

    # --- Egress state -------------------------------------------------------

    def get_egress_state(self, egress_key: str) -> dict[str, Any]:
        with self._connect(readonly=True) as con:
            row = con.execute(
                "SELECT * FROM plus_egress_state WHERE egress_key = ?", (egress_key,)
            ).fetchone()
        return dict(row) if row is not None else {}

    def list_egress_states(self) -> dict[str, dict[str, Any]]:
        with self._connect(readonly=True) as con:
            rows = con.execute("SELECT * FROM plus_egress_state").fetchall()
        return {str(r["egress_key"]): dict(r) for r in rows}

    def upsert_egress_state(
        self,
        egress_key: str,
        *,
        cooldown_until: float | None = None,
        cooldown_reason: str | None = None,
        last_used_at: float | None = None,
        last_profile: str | None = None,
        backoff_multiplier: float | None = None,
        consecutive_successes: int | None = None,
        videos_since_breather: int | None = None,
        current_cap: int | None = None,
        adaptive_clean_successes: int | None = None,
        clear_current_cap: bool = False,
        clear_cooldown: bool = False,
        speed_gear: int | None = None,
        gear_clean_successes: int | None = None,
        waf_events_json: str | None = None,
        gear_reason: str | None = None,
        clear_gear: bool = False,
    ) -> None:
        with self._connect() as con:
            _upsert_egress_row_in_tx(
                con,
                egress_key,
                cooldown_until=cooldown_until,
                cooldown_reason=cooldown_reason,
                last_used_at=last_used_at,
                last_profile=last_profile,
                backoff_multiplier=backoff_multiplier,
                consecutive_successes=consecutive_successes,
                videos_since_breather=videos_since_breather,
                current_cap=current_cap,
                adaptive_clean_successes=adaptive_clean_successes,
                clear_current_cap=clear_current_cap,
                clear_cooldown=clear_cooldown,
                speed_gear=speed_gear,
                gear_clean_successes=gear_clean_successes,
                waf_events_json=waf_events_json,
                gear_reason=gear_reason,
                clear_gear=clear_gear,
            )

    def prune_account_states(self, valid_profiles: Collection[str]) -> list[str]:
        """Delete state rows whose profile no longer exists on disk and return their names."""
        keep = set(valid_profiles)
        with self._connect() as con:
            con.execute("BEGIN IMMEDIATE")
            rows = con.execute("SELECT profile FROM plus_account_state").fetchall()
            stale = sorted(str(r["profile"]) for r in rows if str(r["profile"]) not in keep)
            if stale:
                marks = ",".join("?" * len(stale))
                con.execute(
                    f"DELETE FROM plus_account_state WHERE profile IN ({marks})",  # noqa: S608
                    tuple(stale),
                )
        return stale

    # --- Jobs ---------------------------------------------------------------

    def create_jobs(self, jobs: Sequence[PoolJob]) -> None:
        """Persist multiple newly created jobs in one SQLite transaction."""
        if not jobs:
            return
        now = utc_now_iso()
        rows = [_job_to_insert_row(job, now) for job in jobs]
        with self._connect() as con:
            if len(rows) == 1:
                con.execute(_INSERT_JOB_SQL, rows[0])
            else:
                con.execute("BEGIN IMMEDIATE")
                con.executemany(_INSERT_JOB_SQL, rows)

    def create_job(self, job: PoolJob) -> PoolJob:
        self.create_jobs([job])
        return job

    def save_job(self, job: PoolJob) -> None:
        job.updated_at = utc_now_iso()
        with self._connect() as con:
            con.execute(
                """
                UPDATE plus_jobs SET
                    status = ?,
                    preferred_profile = ?,
                    assigned_profile = ?,
                    payload_json = ?,
                    result_json = ?,
                    error_json = ?,
                    may_have_spent = ?,
                    attempts_json = ?,
                    depends_on_json = ?,
                    updated_at = ?,
                    owner = ?,
                    superseded_by = ?
                WHERE job_id = ?
                """,
                (
                    job.status,
                    job.preferred_profile,
                    job.assigned_profile,
                    json.dumps(job.payload, ensure_ascii=False),
                    json.dumps(job.result, ensure_ascii=False) if job.result is not None else None,
                    json.dumps(job.error, ensure_ascii=False) if job.error is not None else None,
                    1 if job.may_have_spent else 0,
                    json.dumps(job.attempts, ensure_ascii=False),
                    json.dumps(job.depends_on, ensure_ascii=False),
                    job.updated_at,
                    job.owner,
                    job.superseded_by,
                    job.job_id,
                ),
            )

    def get_job_status(self, job_id: str) -> JobStatus | None:
        with self._connect(readonly=True) as con:
            row = con.execute("SELECT status FROM plus_jobs WHERE job_id = ?", (job_id,)).fetchone()
        return cast("JobStatus", str(row["status"])) if row is not None else None

    def get_job(self, job_id: str) -> PoolJob | None:
        with self._connect(readonly=True) as con:
            row = con.execute("SELECT * FROM plus_jobs WHERE job_id = ?", (job_id,)).fetchone()
        return _row_to_job(row) if row is not None else None

    def get_jobs(self, job_ids: Sequence[str]) -> list[PoolJob]:
        """The jobs that exist among ``job_ids``, in order, chunked under SQLite bind limits."""
        if not job_ids:
            return []
        unique_ids = list(dict.fromkeys(job_ids))
        by_id: dict[str, PoolJob] = {}
        with self._connect(readonly=True) as con:
            for start in range(0, len(unique_ids), _SQLITE_IN_CHUNK):
                chunk = unique_ids[start : start + _SQLITE_IN_CHUNK]
                marks = ",".join("?" * len(chunk))
                rows = con.execute(
                    f"SELECT * FROM plus_jobs WHERE job_id IN ({marks})",  # noqa: S608 — only placeholders
                    tuple(chunk),
                ).fetchall()
                for row in rows:
                    job = _row_to_job(row)
                    by_id[job.job_id] = job
        return [by_id[jid] for jid in job_ids if jid in by_id]

    def list_jobs(
        self,
        *,
        batch_id: str | None = None,
        status: JobStatus | None = None,
        limit: int | None = 50,
    ) -> list[PoolJob]:
        """Newest jobs first, at most ``limit`` (capped at 500); ``None`` returns every match."""
        capped = -1 if limit is None else max(1, min(limit, 500))
        with self._connect(readonly=True) as con:
            if batch_id is not None and status is not None:
                rows = con.execute(
                    "SELECT * FROM plus_jobs WHERE batch_id = ? AND status = ? "
                    "ORDER BY created_at DESC LIMIT ?",
                    (batch_id, status, capped),
                ).fetchall()
            elif batch_id is not None:
                rows = con.execute(
                    "SELECT * FROM plus_jobs WHERE batch_id = ? ORDER BY created_at DESC LIMIT ?",
                    (batch_id, capped),
                ).fetchall()
            elif status is not None:
                rows = con.execute(
                    "SELECT * FROM plus_jobs WHERE status = ? ORDER BY created_at DESC LIMIT ?",
                    (status, capped),
                ).fetchall()
            else:
                rows = con.execute(
                    "SELECT * FROM plus_jobs ORDER BY created_at DESC LIMIT ?",
                    (capped,),
                ).fetchall()
        return [_row_to_job(r) for r in rows]

    def list_unfinished_jobs(self, batch_id: str | None = None) -> list[PoolJob]:
        with self._connect(readonly=True) as con:
            if batch_id is None:
                rows = con.execute(
                    "SELECT * FROM plus_jobs WHERE status IN ('queued', 'running') "
                    "ORDER BY created_at"
                ).fetchall()
            else:
                rows = con.execute(
                    "SELECT * FROM plus_jobs WHERE batch_id = ? "
                    "AND status IN ('queued', 'running') ORDER BY created_at",
                    (batch_id,),
                ).fetchall()
        return [_row_to_job(r) for r in rows]


_SQLITE_IN_CHUNK = 400
_VALID_KINDS: frozenset[str] = frozenset({"image", "video", "upscale", "extend"})
_ALL_STATUSES: tuple[str, ...] = (
    "queued",
    "running",
    "succeeded",
    "failed",
    "indeterminate",
    "cancelled",
)


def _cancel_batch_in_tx(
    con: sqlite3.Connection, batch_id: str, now: str
) -> tuple[list[str], dict[str, int]]:
    rows = con.execute(
        "SELECT job_id FROM plus_jobs WHERE batch_id = ? AND status = 'queued'",
        (batch_id,),
    ).fetchall()
    cancelled_ids = [str(r["job_id"]) for r in rows]
    if cancelled_ids:
        con.execute(
            "UPDATE plus_jobs SET status = 'cancelled', updated_at = ? "
            "WHERE batch_id = ? AND status = 'queued'",
            (now, batch_id),
        )
    counts = dict.fromkeys(_ALL_STATUSES, 0)
    for row in con.execute(
        "SELECT status, COUNT(*) AS n FROM plus_jobs WHERE batch_id = ? GROUP BY status",
        (batch_id,),
    ).fetchall():
        counts[str(row["status"])] = int(row["n"])
    return cancelled_ids, counts


def _cancel_job_ids_in_tx(
    con: sqlite3.Connection, job_ids: Sequence[str], now: str
) -> tuple[list[str], dict[str, int]]:
    unique = list(dict.fromkeys(job_ids))
    cancelled_ids: list[str] = []
    counts = dict.fromkeys(_ALL_STATUSES, 0)
    for start in range(0, len(unique), _SQLITE_IN_CHUNK):
        chunk = unique[start : start + _SQLITE_IN_CHUNK]
        marks = ",".join("?" * len(chunk))
        q_rows = con.execute(
            f"SELECT job_id FROM plus_jobs WHERE job_id IN ({marks}) AND status = 'queued'",  # noqa: S608
            tuple(chunk),
        ).fetchall()
        cancelled_ids.extend(str(r["job_id"]) for r in q_rows)
        con.execute(
            f"UPDATE plus_jobs SET status = 'cancelled', updated_at = ? "  # noqa: S608
            f"WHERE job_id IN ({marks}) AND status = 'queued'",
            (now, *chunk),
        )
        for row in con.execute(
            f"SELECT status, COUNT(*) AS n FROM plus_jobs WHERE job_id IN ({marks}) "  # noqa: S608
            "GROUP BY status",
            tuple(chunk),
        ).fetchall():
            counts[str(row["status"])] = counts.get(str(row["status"]), 0) + int(row["n"])
    return cancelled_ids, counts


_BATCH_SUMMARY_HEAD = (
    "SELECT batch_id, MIN(created_at) AS created_at, MAX(updated_at) AS updated_at, "
    "COUNT(*) AS total, "
    "SUM(CASE WHEN status = 'queued' THEN 1 ELSE 0 END) AS queued, "
    "SUM(CASE WHEN status = 'running' THEN 1 ELSE 0 END) AS running, "
    "SUM(CASE WHEN status = 'succeeded' THEN 1 ELSE 0 END) AS succeeded, "
    "SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed, "
    "SUM(CASE WHEN status = 'indeterminate' THEN 1 ELSE 0 END) AS indeterminate, "
    "SUM(CASE WHEN status = 'cancelled' THEN 1 ELSE 0 END) AS cancelled "
    "FROM plus_jobs WHERE batch_id IS NOT NULL GROUP BY batch_id "
)
_BATCH_SUMMARY_TAIL = "ORDER BY MAX(updated_at) DESC LIMIT ?"


def _batch_list_query(status: str | None, limit: int) -> tuple[str, tuple[Any, ...]]:
    if not status or not status.strip():
        return _BATCH_SUMMARY_HEAD + _BATCH_SUMMARY_TAIL, (limit,)
    norm = status.strip().lower()
    if norm == "active":
        having = "HAVING SUM(CASE WHEN status IN ('queued', 'running') THEN 1 ELSE 0 END) > 0 "
        return _BATCH_SUMMARY_HEAD + having + _BATCH_SUMMARY_TAIL, (limit,)
    if norm == "done":
        having = "HAVING SUM(CASE WHEN status IN ('queued', 'running') THEN 1 ELSE 0 END) = 0 "
        return _BATCH_SUMMARY_HEAD + having + _BATCH_SUMMARY_TAIL, (limit,)
    if norm in _ALL_STATUSES:
        having = "HAVING SUM(CASE WHEN status = ? THEN 1 ELSE 0 END) > 0 "
        return _BATCH_SUMMARY_HEAD + having + _BATCH_SUMMARY_TAIL, (norm, limit)
    valid = ", ".join((*_ALL_STATUSES, "active", "done"))
    msg = f"Invalid batch status filter {status!r}; choose from {valid}"
    raise ValueError(msg)


def _row_to_batch_summary(row: sqlite3.Row) -> dict[str, Any]:
    counts = {st: int(row[st] or 0) for st in _ALL_STATUSES}
    return {
        "batch_id": str(row["batch_id"]),
        "created_at": str(row["created_at"]),
        "updated_at": str(row["updated_at"]),
        "done": (counts["queued"] + counts["running"]) == 0,
        "total": int(row["total"] or 0),
        "counts": counts,
    }


def _row_to_job(row: sqlite3.Row) -> PoolJob:
    raw_kind = str(row["kind"])
    kind: JobKind = cast("JobKind", raw_kind) if raw_kind in _VALID_KINDS else "video"
    status: JobStatus = row["status"]
    keys = row.keys()
    raw_deps = row["depends_on_json"] if "depends_on_json" in keys else None
    superseded = row["superseded_by"] if "superseded_by" in keys else None
    raw_skip = row["skip_if_exists"] if "skip_if_exists" in keys else 1
    return PoolJob(
        job_id=str(row["job_id"]),
        batch_id=row["batch_id"],
        label=row["label"],
        kind=kind,
        task_type=str(row["task_type"]),
        status=status,
        preferred_profile=row["preferred_profile"],
        assigned_profile=row["assigned_profile"],
        payload=json.loads(row["payload_json"]),
        result=json.loads(row["result_json"]) if row["result_json"] else None,
        error=json.loads(row["error_json"]) if row["error_json"] else None,
        may_have_spent=bool(row["may_have_spent"]),
        attempts=json.loads(row["attempts_json"]) if row["attempts_json"] else [],
        depends_on=json.loads(raw_deps) if raw_deps else [],
        created_at=str(row["created_at"]),
        updated_at=str(row["updated_at"]),
        owner=row["owner"],
        superseded_by=str(superseded) if superseded else None,
        skip_if_exists=bool(raw_skip),
    )


_INSERT_JOB_SQL = """
INSERT INTO plus_jobs (
    job_id, batch_id, label, kind, task_type, status,
    preferred_profile, assigned_profile, payload_json,
    result_json, error_json, may_have_spent, attempts_json,
    depends_on_json, created_at, updated_at, owner, superseded_by,
    skip_if_exists
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""


def _job_to_insert_row(job: PoolJob, now: str) -> tuple[Any, ...]:
    job.created_at = job.created_at or now
    job.updated_at = job.updated_at or now
    return (
        job.job_id,
        job.batch_id,
        job.label,
        job.kind,
        job.task_type,
        job.status,
        job.preferred_profile,
        job.assigned_profile,
        json.dumps(job.payload, ensure_ascii=False),
        json.dumps(job.result, ensure_ascii=False) if job.result is not None else None,
        json.dumps(job.error, ensure_ascii=False) if job.error is not None else None,
        1 if job.may_have_spent else 0,
        json.dumps(job.attempts, ensure_ascii=False),
        json.dumps(job.depends_on, ensure_ascii=False),
        job.created_at,
        job.updated_at,
        job.owner,
        job.superseded_by,
        1 if job.skip_if_exists else 0,
    )


def _parse_json_object(raw: object) -> dict[str, Any]:
    if not isinstance(raw, str) or not raw.strip():
        return {}
    try:
        parsed = json.loads(raw)
    except ValueError:
        return {}
    return cast("dict[str, Any]", parsed) if isinstance(parsed, dict) else {}


def _remove_capability_cooldown_json(raw: object, capability: str, *, now: float) -> str:
    if not isinstance(raw, str) or not raw.strip():
        return "{}"
    try:
        parsed = json.loads(raw)
    except ValueError:
        return "{}"
    if not isinstance(parsed, dict):
        return "{}"
    kept: dict[str, dict[str, Any]] = {}
    for key, entry in cast("dict[str, Any]", parsed).items():
        if key == capability or not isinstance(entry, dict):
            continue
        until = cast("dict[str, Any]", entry).get("until")
        if isinstance(until, (int, float)) and not isinstance(until, bool) and float(until) > now:
            kept[str(key)] = {
                "until": float(until),
                "reason": str(cast("dict[str, Any]", entry).get("reason") or ""),
            }
    return json.dumps(kept, separators=(",", ":"))


def _upsert_account_row_in_tx(
    con: sqlite3.Connection,
    *,
    profile: str,
    credits: int | None = None,
    credits_checked_at: float | None = None,
    credits_attempt_at: float | None = None,
    cooldown_until: float | None = None,
    cooldown_reason: str | None = None,
    capability_cooldowns_json: str | None = None,
    clear_capability_cooldowns: bool = False,
    about_streak: int | None = None,
    last_error: str | None = None,
    last_used_at: float | None = None,
    clear_cooldown: bool = False,
    disabled: bool | None = None,
    proxy: str | None = None,
    clear_proxy: bool = False,
    sticky_project_id: str | None = None,
    sticky_project_updated_at: float | None = None,
    sticky_project_uses: int | None = None,
    clear_sticky_project: bool = False,
) -> None:
    disabled_val = None if disabled is None else (1 if disabled else 0)
    proxy_val = None if clear_proxy else proxy
    proj_val = None if clear_sticky_project else sticky_project_id
    proj_ts_val = None if clear_sticky_project else sticky_project_updated_at
    proj_uses_val = 0 if clear_sticky_project else sticky_project_uses
    clear_caps = clear_capability_cooldowns
    cap_val = "{}" if clear_caps else capability_cooldowns_json
    streak_val = about_streak
    con.execute(
        """
        INSERT INTO plus_account_state (
            profile, credits, credits_checked_at, credits_attempt_at,
            cooldown_until, cooldown_reason, capability_cooldowns_json,
            about_streak, last_error, last_used_at, disabled, proxy,
            sticky_project_id, sticky_project_updated_at, sticky_project_uses
        ) VALUES (
            ?, ?, ?, ?, ?, ?, COALESCE(?, '{}'), COALESCE(?, 0),
            ?, ?, COALESCE(?, 0), ?, ?, ?, COALESCE(?, 0)
        )
        ON CONFLICT(profile) DO UPDATE SET
            credits = COALESCE(excluded.credits, credits),
            credits_checked_at = COALESCE(excluded.credits_checked_at, credits_checked_at),
            credits_attempt_at = COALESCE(excluded.credits_attempt_at, credits_attempt_at),
            cooldown_until = CASE
                WHEN ? THEN NULL
                WHEN excluded.cooldown_until IS NULL THEN cooldown_until
                WHEN cooldown_until IS NULL OR excluded.cooldown_until >= cooldown_until
                    THEN excluded.cooldown_until
                ELSE cooldown_until
            END,
            cooldown_reason = CASE
                WHEN ? THEN NULL
                WHEN excluded.cooldown_until IS NULL THEN CASE
                    WHEN cooldown_until IS NULL
                        THEN COALESCE(excluded.cooldown_reason, cooldown_reason)
                    ELSE cooldown_reason
                END
                WHEN cooldown_until IS NULL OR excluded.cooldown_until >= cooldown_until
                    THEN COALESCE(excluded.cooldown_reason, cooldown_reason)
                ELSE cooldown_reason
            END,
            capability_cooldowns_json = CASE WHEN ? THEN '{}'
                ELSE COALESCE(?, capability_cooldowns_json) END,
            about_streak = COALESCE(?, about_streak),
            last_error = COALESCE(excluded.last_error, last_error),
            last_used_at = COALESCE(excluded.last_used_at, last_used_at),
            disabled = COALESCE(?, disabled),
            proxy = CASE WHEN ? THEN NULL
                ELSE COALESCE(excluded.proxy, proxy) END,
            sticky_project_id = CASE WHEN ? THEN NULL
                ELSE COALESCE(excluded.sticky_project_id, sticky_project_id) END,
            sticky_project_updated_at = CASE WHEN ? THEN NULL
                ELSE COALESCE(
                    excluded.sticky_project_updated_at, sticky_project_updated_at
                ) END,
            sticky_project_uses = CASE WHEN ? THEN 0
                ELSE COALESCE(?, sticky_project_uses) END
        """,
        (
            profile,
            credits,
            credits_checked_at,
            credits_attempt_at,
            None if clear_cooldown else cooldown_until,
            None if clear_cooldown else cooldown_reason,
            cap_val,
            streak_val,
            last_error,
            last_used_at,
            disabled_val,
            proxy_val,
            proj_val,
            proj_ts_val,
            proj_uses_val,
            clear_cooldown,
            clear_cooldown,
            clear_caps,
            cap_val,
            streak_val,
            disabled_val,
            clear_proxy,
            clear_sticky_project,
            clear_sticky_project,
            clear_sticky_project,
            proj_uses_val,
        ),
    )


def _upsert_egress_row_in_tx(
    con: sqlite3.Connection,
    egress_key: str,
    *,
    cooldown_until: float | None = None,
    cooldown_reason: str | None = None,
    last_used_at: float | None = None,
    last_profile: str | None = None,
    backoff_multiplier: float | None = None,
    consecutive_successes: int | None = None,
    videos_since_breather: int | None = None,
    current_cap: int | None = None,
    adaptive_clean_successes: int | None = None,
    clear_current_cap: bool = False,
    clear_cooldown: bool = False,
    speed_gear: int | None = None,
    gear_clean_successes: int | None = None,
    waf_events_json: str | None = None,
    gear_reason: str | None = None,
    clear_gear: bool = False,
) -> None:
    cap_val = None if clear_current_cap else current_cap
    gear_val = None if clear_gear else speed_gear
    gear_clean_val = 0 if clear_gear else gear_clean_successes
    waf_json_val = "[]" if clear_gear else waf_events_json
    gear_reason_val = None if clear_gear else gear_reason
    con.execute(
        """
        INSERT INTO plus_egress_state (
            egress_key, cooldown_until, cooldown_reason, last_used_at, last_profile,
            backoff_multiplier, consecutive_successes, videos_since_breather,
            current_cap, adaptive_clean_successes,
            speed_gear, gear_clean_successes, waf_events_json, gear_reason
        ) VALUES (
            ?, ?, ?, ?, ?, COALESCE(?, 1.0), COALESCE(?, 0), COALESCE(?, 0),
            ?, COALESCE(?, 0),
            ?, COALESCE(?, 0), COALESCE(?, '[]'), ?
        )
        ON CONFLICT(egress_key) DO UPDATE SET
            cooldown_until = CASE
                WHEN ? THEN NULL
                WHEN excluded.cooldown_until IS NULL THEN cooldown_until
                WHEN cooldown_until IS NULL OR excluded.cooldown_until >= cooldown_until
                    THEN excluded.cooldown_until
                ELSE cooldown_until
            END,
            cooldown_reason = CASE
                WHEN ? THEN NULL
                WHEN excluded.cooldown_until IS NULL THEN CASE
                    WHEN cooldown_until IS NULL
                        THEN COALESCE(excluded.cooldown_reason, cooldown_reason)
                    ELSE cooldown_reason
                END
                WHEN cooldown_until IS NULL OR excluded.cooldown_until >= cooldown_until
                    THEN COALESCE(excluded.cooldown_reason, cooldown_reason)
                ELSE cooldown_reason
            END,
            last_used_at = COALESCE(excluded.last_used_at, last_used_at),
            last_profile = COALESCE(excluded.last_profile, last_profile),
            backoff_multiplier = COALESCE(?, backoff_multiplier),
            consecutive_successes = COALESCE(?, consecutive_successes),
            videos_since_breather = COALESCE(?, videos_since_breather),
            current_cap = CASE WHEN ? THEN NULL
                ELSE COALESCE(?, current_cap) END,
            adaptive_clean_successes = COALESCE(?, adaptive_clean_successes),
            speed_gear = CASE WHEN ? THEN NULL
                ELSE COALESCE(?, speed_gear) END,
            gear_clean_successes = CASE WHEN ? THEN 0
                ELSE COALESCE(?, gear_clean_successes) END,
            waf_events_json = CASE WHEN ? THEN '[]'
                ELSE COALESCE(?, waf_events_json) END,
            gear_reason = CASE WHEN ? THEN NULL
                ELSE COALESCE(?, gear_reason) END
        """,
        (
            egress_key,
            None if clear_cooldown else cooldown_until,
            None if clear_cooldown else cooldown_reason,
            last_used_at,
            last_profile,
            backoff_multiplier,
            consecutive_successes,
            videos_since_breather,
            cap_val,
            adaptive_clean_successes,
            gear_val,
            gear_clean_val,
            waf_json_val,
            gear_reason_val,
            clear_cooldown,
            clear_cooldown,
            backoff_multiplier,
            consecutive_successes,
            videos_since_breather,
            clear_current_cap,
            cap_val,
            adaptive_clean_successes,
            clear_gear,
            gear_val,
            clear_gear,
            gear_clean_val,
            clear_gear,
            waf_json_val,
            clear_gear,
            gear_reason_val,
        ),
    )
