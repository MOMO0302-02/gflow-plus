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
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Self, TypeVar, cast

from gflow_cli.plus.pool.models import (
    ALL_JOB_STATUSES,
    VALID_JOB_KINDS,
    JobKind,
    JobStatus,
    PoolJob,
    parse_json_dict,
    remove_capability_cooldown,
    utc_now_iso,
)

_T = TypeVar("_T")

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS plus_jobs (
    job_id TEXT PRIMARY KEY, batch_id TEXT, label TEXT, kind TEXT NOT NULL,
    task_type TEXT NOT NULL, status TEXT NOT NULL, preferred_profile TEXT,
    assigned_profile TEXT, payload_json TEXT NOT NULL, result_json TEXT, error_json TEXT,
    may_have_spent INTEGER NOT NULL DEFAULT 0, attempts_json TEXT NOT NULL DEFAULT '[]',
    depends_on_json TEXT NOT NULL DEFAULT '[]', created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL, owner TEXT, superseded_by TEXT,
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
    profile TEXT PRIMARY KEY, credits INTEGER, credits_checked_at REAL, credits_attempt_at REAL,
    cooldown_until REAL, cooldown_reason TEXT, capability_cooldowns_json TEXT NOT NULL DEFAULT '{}',
    about_streak INTEGER NOT NULL DEFAULT 0, last_error TEXT, last_used_at REAL,
    disabled INTEGER NOT NULL DEFAULT 0, proxy TEXT, sticky_project_id TEXT,
    sticky_project_updated_at REAL, sticky_project_uses INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS plus_egress_state (
    egress_key TEXT PRIMARY KEY, cooldown_until REAL, cooldown_reason TEXT, last_used_at REAL,
    last_profile TEXT, backoff_multiplier REAL NOT NULL DEFAULT 1.0,
    consecutive_successes INTEGER NOT NULL DEFAULT 0,
    videos_since_breather INTEGER NOT NULL DEFAULT 0, last_submit_ts REAL, last_finish_ts REAL,
    last_finish_profile TEXT, current_cap INTEGER,
    adaptive_clean_successes INTEGER NOT NULL DEFAULT 0, speed_gear INTEGER,
    gear_clean_successes INTEGER NOT NULL DEFAULT 0, waf_events_json TEXT NOT NULL DEFAULT '[]',
    gear_reason TEXT
);
"""

_JOB_UPGRADE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("owner", "TEXT"),
    ("depends_on_json", "TEXT NOT NULL DEFAULT '[]'"),
    ("superseded_by", "TEXT"),
    ("skip_if_exists", "INTEGER NOT NULL DEFAULT 1"),
)
_ACCOUNT_UPGRADE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("disabled", "INTEGER NOT NULL DEFAULT 0"),
    ("proxy", "TEXT"),
    ("sticky_project_id", "TEXT"),
    ("sticky_project_updated_at", "REAL"),
    ("sticky_project_uses", "INTEGER NOT NULL DEFAULT 0"),
    ("credits_attempt_at", "REAL"),
    ("capability_cooldowns_json", "TEXT NOT NULL DEFAULT '{}'"),
    ("about_streak", "INTEGER NOT NULL DEFAULT 0"),
)
_EGRESS_UPGRADE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("backoff_multiplier", "REAL NOT NULL DEFAULT 1.0"),
    ("consecutive_successes", "INTEGER NOT NULL DEFAULT 0"),
    ("videos_since_breather", "INTEGER NOT NULL DEFAULT 0"),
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


@dataclass(frozen=True)
class _TableUpsertSpec:
    table: str
    pk_col: str
    insert_ignore_sql: str
    columns: frozenset[str]
    clear_groups: Mapping[str, Mapping[str, Any]]
    bool_columns: frozenset[str] = frozenset()


_ACCOUNT_SPEC = _TableUpsertSpec(
    table="plus_account_state",
    pk_col="profile",
    insert_ignore_sql="INSERT OR IGNORE INTO plus_account_state (profile) VALUES (?)",
    columns=frozenset(
        {
            "credits",
            "credits_checked_at",
            "cooldown_until",
            "cooldown_reason",
            "last_error",
            "last_used_at",
            *(col for col, _ in _ACCOUNT_UPGRADE_COLUMNS),
        }
    ),
    clear_groups={
        "clear_cooldown": {"cooldown_until": None, "cooldown_reason": None},
        "clear_capability_cooldowns": {"capability_cooldowns_json": "{}"},
        "clear_proxy": {"proxy": None},
        "clear_sticky_project": {
            "sticky_project_id": None,
            "sticky_project_updated_at": None,
            "sticky_project_uses": 0,
        },
    },
    bool_columns=frozenset({"disabled"}),
)
_EGRESS_SPEC = _TableUpsertSpec(
    table="plus_egress_state",
    pk_col="egress_key",
    insert_ignore_sql="INSERT OR IGNORE INTO plus_egress_state (egress_key) VALUES (?)",
    columns=frozenset(
        {
            "cooldown_until",
            "cooldown_reason",
            "last_used_at",
            "last_profile",
            *(col for col, _ in _EGRESS_UPGRADE_COLUMNS),
        }
    ),
    clear_groups={
        "clear_cooldown": {"cooldown_until": None, "cooldown_reason": None},
        "clear_current_cap": {"current_cap": None},
        "clear_gear": {
            "speed_gear": None,
            "gear_clean_successes": 0,
            "waf_events_json": "[]",
            "gear_reason": None,
        },
    },
)


def _ensure_columns(
    con: sqlite3.Connection, table: str, specs: tuple[tuple[str, str], ...]
) -> None:
    existing = {r["name"] for r in con.execute(f"PRAGMA table_info({table})")}
    for column, decl in specs:
        if column not in existing:
            con.execute(f"ALTER TABLE {table} ADD COLUMN {column} {decl}")


def _collect_patch_values(
    spec: _TableUpsertSpec, patch: Mapping[str, Any]
) -> tuple[dict[str, Any], bool]:
    values: dict[str, Any] = {}
    clear_flags: list[str] = []
    for key, val in patch.items():
        if key in spec.clear_groups:
            if val:
                clear_flags.append(key)
        elif key in spec.columns:
            if val is not None:
                values[key] = (1 if val else 0) if key in spec.bool_columns else val
        else:
            raise ValueError(f"Unsupported column {key!r} for {spec.table}")
    for flag in clear_flags:
        values.update(spec.clear_groups[flag])
    return values, ("clear_cooldown" in clear_flags)


def _upsert_assignment_sql(col: str, values: Mapping[str, Any], *, clear_cooldown: bool) -> str:
    if not clear_cooldown and col == "cooldown_until":
        return (
            "cooldown_until = CASE "
            "WHEN cooldown_until IS NULL OR excluded.cooldown_until >= cooldown_until "
            "THEN excluded.cooldown_until ELSE cooldown_until END"
        )
    if not clear_cooldown and col == "cooldown_reason":
        if "cooldown_until" in values:
            return (
                "cooldown_reason = CASE "
                "WHEN cooldown_until IS NULL OR excluded.cooldown_until >= cooldown_until "
                "THEN excluded.cooldown_reason ELSE cooldown_reason END"
            )
        return (
            "cooldown_reason = CASE WHEN cooldown_until IS NULL "
            "THEN excluded.cooldown_reason ELSE cooldown_reason END"
        )
    return f"{col} = excluded.{col}"


def _patch_state_row(
    con: sqlite3.Connection, spec: _TableUpsertSpec, pk_val: str, patch: Mapping[str, Any]
) -> None:
    """Apply a column-allowlisted partial upsert preserving untouched columns and CE-1/2/3."""
    values, clear_cooldown = _collect_patch_values(spec, patch)
    if not values:
        con.execute(spec.insert_ignore_sql, (pk_val,))
        return
    cols = list(values.keys())
    col_list = ", ".join((spec.pk_col, *cols))
    marks = ", ".join("?" * (len(cols) + 1))
    assignments = ", ".join(
        _upsert_assignment_sql(col, values, clear_cooldown=clear_cooldown) for col in cols
    )
    con.execute(
        f"INSERT INTO {spec.table} ({col_list}) VALUES ({marks}) "  # noqa: S608
        f"ON CONFLICT({spec.pk_col}) DO UPDATE SET {assignments}",
        (pk_val, *(values[col] for col in cols)),
    )


def open_readonly_sqlite(db_path: Path, *, timeout: float = 5.0) -> sqlite3.Connection:
    """Open ``db_path`` read-only via an encoded ``file:`` URI (safe for ``#``/``?``/``%``)."""
    return sqlite3.connect(f"{db_path.resolve().as_uri()}?mode=ro", uri=True, timeout=timeout)


_OPEN_HOLDERS_LOCK = threading.Lock()
_OPEN_HOLDERS: set[_ConnectionHolder] = set()


class _ConnectionHolder:
    """Owns one persistent WAL SQLite connection without referencing ``PlusStateStore``."""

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
                    self.db_path, timeout=10.0, isolation_level=None, check_same_thread=False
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


class _ReadOpsMixin:
    """Read-only queries shared by ``PlusStateStore`` and ``ReadOnlyStateStore``."""

    _db_path: Path

    @property
    def db_path(self) -> Path:
        return self._db_path

    def _query_rows(self, sql: str, params: tuple[Any, ...] = ()) -> list[sqlite3.Row]:
        raise NotImplementedError

    def get_account_state(self, profile: str) -> dict[str, Any]:
        rows = self._query_rows("SELECT * FROM plus_account_state WHERE profile = ?", (profile,))
        return dict(rows[0]) if rows else {}

    def list_account_states(self) -> dict[str, dict[str, Any]]:
        return {
            str(r["profile"]): dict(r) for r in self._query_rows("SELECT * FROM plus_account_state")
        }

    def get_egress_state(self, egress_key: str) -> dict[str, Any]:
        rows = self._query_rows(
            "SELECT * FROM plus_egress_state WHERE egress_key = ?", (egress_key,)
        )
        return dict(rows[0]) if rows else {}

    def list_egress_states(self) -> dict[str, dict[str, Any]]:
        return {
            str(r["egress_key"]): dict(r)
            for r in self._query_rows("SELECT * FROM plus_egress_state")
        }

    def count_recent_jobs(self, *, limit: int = 20) -> int:
        rows = self._query_rows(
            "SELECT COUNT(*) AS n FROM (SELECT 1 FROM plus_jobs LIMIT ?)",
            (max(1, min(limit, 500)),),
        )
        return int(rows[0]["n"]) if rows else 0

    def list_batches(self, *, limit: int = 20, status: str | None = None) -> list[dict[str, Any]]:
        sql, params = _batch_list_query(status, max(1, min(limit, 200)))
        return [_row_to_batch_summary(row) for row in self._query_rows(sql, params)]


class _StoreBase(_ReadOpsMixin):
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

    def _query_rows(self, sql: str, params: tuple[Any, ...] = ()) -> list[sqlite3.Row]:
        with self._connect(readonly=True) as con:
            return con.execute(sql, params).fetchall()

    @contextmanager
    def _connect(
        self, *, init_wal: bool = False, readonly: bool = False
    ) -> Generator[sqlite3.Connection]:
        """Serialize access to the persistent autocommit WAL connection under ``RLock``."""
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
        """Book the next submit slot on ``egress_key`` and return its timestamp."""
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
        self, active: Collection[str], all_profiles: Collection[str]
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
                _patch_state_row(con, _ACCOUNT_SPEC, name, {"disabled": False})
            for name in disabled:
                _patch_state_row(con, _ACCOUNT_SPEC, name, {"disabled": True})
        return enabled, disabled


class _JobStatusOps(_StoreBase):
    """Targeted job-row updates and counts that never rewrite a whole row."""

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
        self, new_jobs: Sequence[PoolJob], replacements: Mapping[str, str]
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
                "capability_cooldowns_json FROM plus_account_state WHERE profile = ?",
                (profile,),
            ).fetchone()
            patch = _build_account_success_patch(
                row,
                now=now,
                deduct_credits=deduct_credits,
                sticky_project_id=sticky_project_id,
                skipped_existing=skipped_existing,
                clear_capability=clear_capability,
            )
            _patch_state_row(con, _ACCOUNT_SPEC, profile, patch)

    def apply_egress_update_tx(
        self,
        egress_key: str,
        compute: Callable[[dict[str, Any]], tuple[_T, dict[str, Any]]],
    ) -> _T:
        """Read-modify-write one ``plus_egress_state`` row inside ``BEGIN IMMEDIATE``."""
        with self._connect() as con:
            con.execute("BEGIN IMMEDIATE")
            row = con.execute(
                "SELECT * FROM plus_egress_state WHERE egress_key = ?", (egress_key,)
            ).fetchone()
            result, updates = compute(dict(row) if row is not None else {})
            if updates:
                _patch_state_row(con, _EGRESS_SPEC, egress_key, updates)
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
                "SELECT status, result_json FROM plus_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            if row is None or str(row["status"]) == "running":
                return False
            merged: dict[str, Any] = {
                **parse_json_dict(row["result_json"]),
                "profile": profile,
                "media_id": media_id,
                "output_paths": [final_path],
                "local_paths": [final_path],
                "recovered": True,
            }
            if project_id:
                merged["project_id"] = project_id
            cur = con.execute(
                "UPDATE plus_jobs SET status = 'succeeded', assigned_profile = ?, "
                "result_json = ?, error_json = NULL, may_have_spent = 0, updated_at = ? "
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
        sql = (
            "SELECT status, COUNT(*) AS n FROM plus_jobs WHERE batch_id = ? GROUP BY status"
            if batch_id is not None
            else "SELECT status, COUNT(*) AS n FROM plus_jobs GROUP BY status"
        )
        rows = self._query_rows(sql, (batch_id,) if batch_id is not None else ())
        counts = dict.fromkeys(ALL_JOB_STATUSES, 0)
        for row in rows:
            counts[str(row["status"])] = int(row["n"])
        return counts

    def cancel_queued_jobs(
        self, *, job_ids: Sequence[str] | None = None, batch_id: str | None = None
    ) -> tuple[list[str], dict[str, int]]:
        """Atomically cancel queued jobs in a batch or ID list; return cancelled IDs and counts."""
        now = utc_now_iso()
        with self._connect() as con:
            con.execute("BEGIN IMMEDIATE")
            if batch_id is not None:
                return _cancel_scope_in_tx(con, by_batch=True, param=batch_id, now=now)
            if job_ids:
                unique_json = json.dumps(list(dict.fromkeys(job_ids)))
                return _cancel_scope_in_tx(con, by_batch=False, param=unique_json, now=now)
        return [], dict.fromkeys(ALL_JOB_STATUSES, 0)

    def list_jobs_by_label(self, pattern: str, *, batch_id: str | None = None) -> list[PoolJob]:
        """Return jobs whose ``label`` matches SQL ``LIKE`` ``pattern``."""
        if batch_id is not None:
            sql = (
                "SELECT * FROM plus_jobs WHERE batch_id = ? AND label LIKE ? "
                "ORDER BY created_at DESC"
            )
            params: tuple[Any, ...] = (batch_id, pattern)
        else:
            sql = "SELECT * FROM plus_jobs WHERE label LIKE ? ORDER BY created_at DESC"
            params = (pattern,)
        return [_row_to_job(r) for r in self._query_rows(sql, params)]


class PlusStateStore(_JobStatusOps, _EgressPacingOps):
    """Thread-safe lightweight SQLite repository for Plus runtime state."""

    def __init__(self, db_path: Path) -> None:
        self._db_path = db_path
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_connection_holder(db_path)
        try:
            with self._connect(init_wal=True) as con:
                con.executescript(_SCHEMA_SQL)
                _ensure_columns(con, "plus_jobs", _JOB_UPGRADE_COLUMNS)
                _ensure_columns(con, "plus_account_state", _ACCOUNT_UPGRADE_COLUMNS)
                _ensure_columns(con, "plus_egress_state", _EGRESS_UPGRADE_COLUMNS)
        except BaseException:
            self.close()
            raise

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
        patch = {k: v for k, v in locals().items() if k not in ("self", "profile")}
        with self._connect() as con:
            _patch_state_row(con, _ACCOUNT_SPEC, profile, patch)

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
                "UPDATE plus_egress_state SET cooldown_until = NULL, cooldown_reason = NULL, "
                "backoff_multiplier = 1.0, consecutive_successes = 0, current_cap = NULL, "
                "adaptive_clean_successes = 0, speed_gear = NULL, gear_clean_successes = 0, "
                "waf_events_json = '[]', gear_reason = NULL "
                "WHERE cooldown_until IS NOT NULL OR cooldown_reason IS NOT NULL "
                "OR backoff_multiplier != 1.0 OR current_cap IS NOT NULL "
                "OR adaptive_clean_successes != 0 OR speed_gear IS NOT NULL "
                "OR gear_clean_successes != 0 OR waf_events_json != '[]' "
                "OR gear_reason IS NOT NULL"
            )
            return cur.rowcount

    def clear_all_sticky_projects(self) -> int:
        """Clear cached sticky Flow projects across every stored profile."""
        with self._connect() as con:
            return con.execute(
                "UPDATE plus_account_state "
                "SET sticky_project_id = NULL, sticky_project_updated_at = NULL, "
                "sticky_project_uses = 0 "
                "WHERE sticky_project_id IS NOT NULL OR sticky_project_uses != 0"
            ).rowcount

    def clear_all_proxies(self) -> int:
        """Clear persisted per-profile proxy overrides across every stored profile."""
        with self._connect() as con:
            return con.execute(
                "UPDATE plus_account_state SET proxy = NULL WHERE proxy IS NOT NULL"
            ).rowcount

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
        patch = {k: v for k, v in locals().items() if k not in ("self", "egress_key")}
        with self._connect() as con:
            _patch_state_row(con, _EGRESS_SPEC, egress_key, patch)

    def prune_account_states(self, valid_profiles: Collection[str]) -> list[str]:
        """Delete state rows whose profile no longer exists on disk and return their names."""
        keep = set(valid_profiles)
        with self._connect() as con:
            con.execute("BEGIN IMMEDIATE")
            rows = con.execute("SELECT profile FROM plus_account_state").fetchall()
            stale = sorted(str(r["profile"]) for r in rows if str(r["profile"]) not in keep)
            if stale:
                con.execute(
                    "DELETE FROM plus_account_state WHERE profile IN "
                    "(SELECT value FROM json_each(?))",
                    (json.dumps(stale),),
                )
        return stale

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
                "UPDATE plus_jobs SET status = ?, preferred_profile = ?, assigned_profile = ?, "
                "payload_json = ?, result_json = ?, error_json = ?, may_have_spent = ?, "
                "attempts_json = ?, depends_on_json = ?, updated_at = ?, owner = ?, "
                "superseded_by = ? WHERE job_id = ?",
                (
                    job.status,
                    job.preferred_profile,
                    job.assigned_profile,
                    *_job_serialized_blobs(job),
                    job.updated_at,
                    job.owner,
                    job.superseded_by,
                    job.job_id,
                ),
            )

    def get_job_status(self, job_id: str) -> JobStatus | None:
        rows = self._query_rows("SELECT status FROM plus_jobs WHERE job_id = ?", (job_id,))
        return cast("JobStatus", str(rows[0]["status"])) if rows else None

    def get_job(self, job_id: str) -> PoolJob | None:
        rows = self._query_rows("SELECT * FROM plus_jobs WHERE job_id = ?", (job_id,))
        return _row_to_job(rows[0]) if rows else None

    def get_jobs(self, job_ids: Sequence[str]) -> list[PoolJob]:
        """The jobs that exist among ``job_ids``, preserving caller order."""
        if not job_ids:
            return []
        unique_json = json.dumps(list(dict.fromkeys(job_ids)))
        rows = self._query_rows(
            "SELECT * FROM plus_jobs WHERE job_id IN (SELECT value FROM json_each(?))",
            (unique_json,),
        )
        by_id = {job.job_id: job for row in rows for job in (_row_to_job(row),)}
        return [by_id[jid] for jid in job_ids if jid in by_id]

    def list_jobs(
        self,
        *,
        batch_id: str | None = None,
        status: JobStatus | None = None,
        limit: int | None = 50,
    ) -> list[PoolJob]:
        """Newest jobs first, at most ``limit`` (capped at 500); ``None`` returns every match."""
        sql, params = _list_jobs_query(batch_id=batch_id, status=status, limit=limit)
        return [_row_to_job(r) for r in self._query_rows(sql, params)]

    def list_unfinished_jobs(self, batch_id: str | None = None) -> list[PoolJob]:
        if batch_id is None:
            sql = (
                "SELECT * FROM plus_jobs WHERE status IN ('queued', 'running') ORDER BY created_at"
            )
            params: tuple[Any, ...] = ()
        else:
            sql = (
                "SELECT * FROM plus_jobs WHERE batch_id = ? "
                "AND status IN ('queued', 'running') ORDER BY created_at"
            )
            params = (batch_id,)
        return [_row_to_job(r) for r in self._query_rows(sql, params)]


class ReadOnlyStateStore(_ReadOpsMixin):
    """Strictly read-only SQLite view of ``plus_state.db`` for CLI inspection commands."""

    def __init__(self, db_path: Path) -> None:
        self._db_path = db_path

    def _query_rows(self, sql: str, params: tuple[Any, ...] = ()) -> list[sqlite3.Row]:
        if not self._db_path.is_file():
            return []
        try:
            con = open_readonly_sqlite(self._db_path, timeout=5.0)
            try:
                con.row_factory = sqlite3.Row
                con.execute("PRAGMA query_only = ON")
                return con.execute(sql, params).fetchall()
            finally:
                con.close()
        except sqlite3.OperationalError:
            return []

    def list_jobs_public(
        self, *, batch_id: str | None = None, status: JobStatus | None = None, limit: int = 50
    ) -> list[dict[str, Any]]:
        sql, params = _list_jobs_query(batch_id=batch_id, status=status, limit=limit)
        return [_row_to_job(row).to_public_dict() for row in self._query_rows(sql, params)]


_LIST_JOBS_SQL: dict[tuple[bool, bool], str] = {
    (True, True): (
        "SELECT * FROM plus_jobs WHERE batch_id = ? AND status = ? ORDER BY created_at DESC LIMIT ?"
    ),
    (True, False): "SELECT * FROM plus_jobs WHERE batch_id = ? ORDER BY created_at DESC LIMIT ?",
    (False, True): "SELECT * FROM plus_jobs WHERE status = ? ORDER BY created_at DESC LIMIT ?",
    (False, False): "SELECT * FROM plus_jobs ORDER BY created_at DESC LIMIT ?",
}


def _list_jobs_query(
    *, batch_id: str | None, status: str | None, limit: int | None
) -> tuple[str, tuple[Any, ...]]:
    capped = -1 if limit is None else max(1, min(limit, 500))
    params: list[Any] = [p for p in (batch_id, status) if p is not None]
    params.append(capped)
    return _LIST_JOBS_SQL[(batch_id is not None, status is not None)], tuple(params)


def _build_account_success_patch(
    row: sqlite3.Row | None,
    *,
    now: float,
    deduct_credits: int | None,
    sticky_project_id: str | None,
    skipped_existing: bool,
    clear_capability: str | None,
) -> dict[str, Any]:
    patch: dict[str, Any] = {
        "last_used_at": now,
        "last_error": "",
        "clear_cooldown": True,
        "about_streak": 0 if not skipped_existing else None,
        "sticky_project_id": sticky_project_id,
        "sticky_project_updated_at": now if sticky_project_id else None,
    }
    if row is None:
        if sticky_project_id:
            patch["sticky_project_uses"] = 0 if skipped_existing else 1
        return patch
    if deduct_credits is not None and isinstance(row["credits"], int):
        # Local deduction estimates spend; never advance credits_checked_at so
        # stale cached balances still refresh once credit_cache_ttl_s expires.
        patch["credits"] = max(0, row["credits"] - max(0, deduct_credits))
    cd_until = row["cooldown_until"]
    patch["clear_cooldown"] = cd_until is None or float(cd_until) <= now
    if clear_capability:
        patch["capability_cooldowns_json"] = remove_capability_cooldown(
            row["capability_cooldowns_json"], capability=clear_capability, now=now
        )
    if sticky_project_id:
        same_proj = row["sticky_project_id"] == sticky_project_id
        prev_uses = int(row["sticky_project_uses"] or 0)
        patch["sticky_project_uses"] = (
            (prev_uses if same_proj else 0)
            if skipped_existing
            else (prev_uses + 1 if same_proj else 1)
        )
    return patch


def _cancel_scope_in_tx(
    con: sqlite3.Connection, *, by_batch: bool, param: str, now: str
) -> tuple[list[str], dict[str, int]]:
    if by_batch:
        sel = "SELECT job_id FROM plus_jobs WHERE batch_id = ? AND status = 'queued'"
        upd = (
            "UPDATE plus_jobs SET status = 'cancelled', updated_at = ? "
            "WHERE batch_id = ? AND status = 'queued'"
        )
        cnt = "SELECT status, COUNT(*) AS n FROM plus_jobs WHERE batch_id = ? GROUP BY status"
    else:
        sel = (
            "SELECT job_id FROM plus_jobs "
            "WHERE job_id IN (SELECT value FROM json_each(?)) AND status = 'queued'"
        )
        upd = (
            "UPDATE plus_jobs SET status = 'cancelled', updated_at = ? "
            "WHERE job_id IN (SELECT value FROM json_each(?)) AND status = 'queued'"
        )
        cnt = (
            "SELECT status, COUNT(*) AS n FROM plus_jobs "
            "WHERE job_id IN (SELECT value FROM json_each(?)) GROUP BY status"
        )
    cancelled_ids = [str(r["job_id"]) for r in con.execute(sel, (param,)).fetchall()]
    if cancelled_ids:
        con.execute(upd, (now, param))
    counts = dict.fromkeys(ALL_JOB_STATUSES, 0)
    for row in con.execute(cnt, (param,)).fetchall():
        counts[str(row["status"])] = int(row["n"])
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
    if norm in ("active", "done"):
        op = ">" if norm == "active" else "="
        having = f"HAVING SUM(CASE WHEN status IN ('queued', 'running') THEN 1 ELSE 0 END) {op} 0 "
        return _BATCH_SUMMARY_HEAD + having + _BATCH_SUMMARY_TAIL, (limit,)
    if norm in ALL_JOB_STATUSES:
        having = "HAVING SUM(CASE WHEN status = ? THEN 1 ELSE 0 END) > 0 "
        return _BATCH_SUMMARY_HEAD + having + _BATCH_SUMMARY_TAIL, (norm, limit)
    valid = ", ".join((*ALL_JOB_STATUSES, "active", "done"))
    raise ValueError(f"Invalid batch status filter {status!r}; choose from {valid}")


def _row_to_batch_summary(row: sqlite3.Row) -> dict[str, Any]:
    counts = {st: int(row[st] or 0) for st in ALL_JOB_STATUSES}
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
    kind: JobKind = cast("JobKind", raw_kind) if raw_kind in VALID_JOB_KINDS else "video"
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
        status=row["status"],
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


_INSERT_JOB_SQL = (
    "INSERT INTO plus_jobs (job_id, batch_id, label, kind, task_type, status, "
    "preferred_profile, assigned_profile, payload_json, result_json, error_json, "
    "may_have_spent, attempts_json, depends_on_json, created_at, updated_at, owner, "
    "superseded_by, skip_if_exists) VALUES "
    "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
)


def _job_serialized_blobs(job: PoolJob) -> tuple[Any, ...]:
    return (
        json.dumps(job.payload, ensure_ascii=False),
        json.dumps(job.result, ensure_ascii=False) if job.result is not None else None,
        json.dumps(job.error, ensure_ascii=False) if job.error is not None else None,
        1 if job.may_have_spent else 0,
        json.dumps(job.attempts, ensure_ascii=False),
        json.dumps(job.depends_on, ensure_ascii=False),
    )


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
        *_job_serialized_blobs(job),
        job.created_at,
        job.updated_at,
        job.owner,
        job.superseded_by,
        1 if job.skip_if_exists else 0,
    )
