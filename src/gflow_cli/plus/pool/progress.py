"""Fast read-only SQL progress reporting for ``plus pool progress`` / ``gflow_plus_progress``."""

from __future__ import annotations

import json
import sqlite3
import statistics
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast

from gflow_cli.plus.batch_runner import format_duration_short
from gflow_cli.plus.pool.state_store import open_readonly_sqlite

_ALL_STATUSES: tuple[str, ...] = (
    "queued",
    "running",
    "succeeded",
    "failed",
    "indeterminate",
    "cancelled",
)
_MAX_DURATION_SAMPLE = 2000
_MAX_RUNNING_ROWS = 200
_TOP_FAILURES_LIMIT = 10


def _iso_utc(dt: datetime) -> str:
    return dt.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _parse_iso(raw: str | None) -> datetime | None:
    if not raw:
        return None
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def _filter_sql(
    batch_id: str | None,
    label: str | None,
    *,
    since_hours: float | None = None,
    now_utc: datetime | None = None,
) -> tuple[str, list[Any]]:
    if batch_id and label:
        msg = "Pass either batch_id or label, not both."
        raise ValueError(msg)
    clauses: list[str] = []
    params: list[Any] = []
    if batch_id:
        clauses.append("batch_id = ?")
        params.append(batch_id)
    elif label:
        clauses.append("label LIKE ?")
        params.append(label)
    if since_hours is not None:
        if since_hours <= 0:
            msg = "since_hours must be greater than 0."
            raise ValueError(msg)
        anchor = (now_utc or datetime.now(UTC)).astimezone(UTC)
        clauses.append("created_at >= ?")
        params.append(_iso_utc(anchor - timedelta(hours=since_hours)))
    return (" AND ".join(clauses) if clauses else "1 = 1"), params


def _read_active_worker_phases(worker_db_path: Path | None) -> dict[str, str]:
    """Best-effort read-only lookup of current worker checkpoint phase per profile."""
    if worker_db_path is None or not worker_db_path.is_file():
        return {}
    try:
        con = open_readonly_sqlite(worker_db_path, timeout=2.0)
    except sqlite3.Error:
        return {}
    try:
        con.row_factory = sqlite3.Row
        rows = con.execute(
            "SELECT profile_name, checkpoint_json FROM generation_queue "
            "WHERE status = 'processing' ORDER BY updated_at DESC"
        ).fetchall()
    except sqlite3.Error:
        return {}
    finally:
        con.close()

    phases: dict[str, str] = {}
    for row in rows:
        profile = str(row["profile_name"] or "")
        if not profile or profile in phases:
            continue
        raw_cp = row["checkpoint_json"]
        if not raw_cp:
            continue
        try:
            cp = json.loads(raw_cp)
        except ValueError:
            continue
        phase = cast("dict[str, Any]", cp).get("phase") if isinstance(cp, dict) else None
        if isinstance(phase, str) and phase:
            phases[profile] = phase
    return phases


def _attempt_duration_s(
    attempts_json: str | None, created_at: str | None, updated_at: str | None
) -> float | None:
    if attempts_json:
        try:
            attempts = json.loads(attempts_json)
        except ValueError:
            attempts = []
        if isinstance(attempts, list):
            for entry in reversed(cast("list[Any]", attempts)):
                if not isinstance(entry, dict):
                    continue
                attempt = cast("dict[str, Any]", entry)
                if attempt.get("status") != "succeeded":
                    continue
                started = _parse_iso(attempt.get("started_at"))
                finished = _parse_iso(attempt.get("finished_at"))
                if started and finished and finished >= started:
                    return (finished - started).total_seconds()
    c_dt = _parse_iso(created_at)
    u_dt = _parse_iso(updated_at)
    if c_dt and u_dt and u_dt >= c_dt:
        return (u_dt - c_dt).total_seconds()
    return None


def _query_counts(con: sqlite3.Connection, where_sql: str, params: list[Any]) -> dict[str, int]:
    rows = con.execute(
        f"SELECT status, COUNT(*) AS n FROM plus_jobs WHERE {where_sql} GROUP BY status",  # noqa: S608
        tuple(params),
    ).fetchall()
    counts = dict.fromkeys(_ALL_STATUSES, 0)
    for row in rows:
        counts[str(row["status"])] = int(row["n"])
    return counts


def _query_top_failures(
    con: sqlite3.Connection, where_sql: str, params: list[Any]
) -> list[dict[str, Any]]:
    rows = con.execute(
        f"""
        SELECT COALESCE(json_extract(error_json, '$.type'), 'unknown') AS error_type,
               COUNT(*) AS n
        FROM plus_jobs
        WHERE status IN ('failed', 'indeterminate') AND ({where_sql})
        GROUP BY error_type
        ORDER BY n DESC, error_type ASC
        LIMIT ?
        """,  # noqa: S608
        (*params, _TOP_FAILURES_LIMIT),
    ).fetchall()
    return [{"error_type": str(r["error_type"]), "count": int(r["n"])} for r in rows]


def _query_profile_metrics(
    con: sqlite3.Connection,
    where_sql: str,
    params: list[Any],
    *,
    cut_15m: str,
    cut_60m: str,
) -> list[dict[str, Any]]:
    throughput_rows = con.execute(
        f"""
        SELECT COALESCE(assigned_profile, 'unknown') AS profile,
               SUM(CASE WHEN updated_at >= ? THEN 1 ELSE 0 END) AS s15,
               COUNT(*) AS s60
        FROM plus_jobs
        WHERE status = 'succeeded'
          AND updated_at >= ?
          AND COALESCE(json_extract(result_json, '$.skipped_existing'), 0) = 0
          AND COALESCE(json_extract(result_json, '$.recovered'), 0) = 0
          AND ({where_sql})
        GROUP BY profile
        ORDER BY s15 DESC, s60 DESC, profile ASC
        """,  # noqa: S608
        (cut_15m, cut_60m, *params),
    ).fetchall()

    duration_rows = con.execute(
        f"""
        SELECT COALESCE(assigned_profile, 'unknown') AS profile,
               attempts_json, created_at, updated_at
        FROM plus_jobs
        WHERE status = 'succeeded'
          AND updated_at >= ?
          AND COALESCE(json_extract(result_json, '$.skipped_existing'), 0) = 0
          AND COALESCE(json_extract(result_json, '$.recovered'), 0) = 0
          AND ({where_sql})
        ORDER BY updated_at DESC
        LIMIT ?
        """,  # noqa: S608
        (cut_60m, *params, _MAX_DURATION_SAMPLE),
    ).fetchall()

    durations_by_profile: dict[str, list[float]] = {}
    for row in duration_rows:
        dur = _attempt_duration_s(row["attempts_json"], row["created_at"], row["updated_at"])
        if dur is not None:
            durations_by_profile.setdefault(str(row["profile"]), []).append(dur)

    profiles: list[dict[str, Any]] = []
    for row in throughput_rows:
        prof = str(row["profile"])
        s15 = int(row["s15"] or 0)
        s60 = int(row["s60"] or 0)
        durs = durations_by_profile.get(prof, [])
        profiles.append(
            {
                "profile": prof,
                "succeeded_15m": s15,
                "succeeded_60m": s60,
                "rate_15m_per_min": round(s15 / 15.0, 2),
                "rate_60m_per_min": round(s60 / 60.0, 2),
                "median_duration_s": round(statistics.median(durs), 1) if durs else None,
            }
        )
    return profiles


def _query_running_jobs(
    con: sqlite3.Connection,
    where_sql: str,
    params: list[Any],
    *,
    now_utc: datetime,
    active_phases: dict[str, str],
) -> list[dict[str, Any]]:
    rows = con.execute(
        f"""
        SELECT job_id, batch_id, label, kind, task_type, assigned_profile, updated_at
        FROM plus_jobs
        WHERE status = 'running' AND ({where_sql})
        ORDER BY updated_at ASC
        LIMIT ?
        """,  # noqa: S608
        (*params, _MAX_RUNNING_ROWS),
    ).fetchall()
    running: list[dict[str, Any]] = []
    for row in rows:
        started = _parse_iso(row["updated_at"])
        elapsed_s = round(max(0.0, (now_utc - started).total_seconds()), 1) if started else None
        profile = row["assigned_profile"]
        running.append(
            {
                "job_id": str(row["job_id"]),
                "batch_id": row["batch_id"],
                "label": row["label"],
                "kind": str(row["kind"]),
                "task_type": str(row["task_type"]),
                "profile": profile,
                "phase": active_phases.get(str(profile)) if profile else None,
                "elapsed_s": elapsed_s,
            }
        )
    return running


def _is_synthetic_result(raw_res: object) -> bool:
    if not isinstance(raw_res, str) or not raw_res.strip():
        return False
    try:
        res_obj = json.loads(raw_res)
    except ValueError:
        return False
    if not isinstance(res_obj, dict):
        return False
    res_dict = cast("dict[str, Any]", res_obj)
    return bool(res_dict.get("skipped_existing") or res_dict.get("recovered"))


def _sum_attempt_durations(att_list: list[Any]) -> tuple[float, float]:
    ok_s = 0.0
    fail_s = 0.0
    for entry in att_list:
        if not isinstance(entry, dict):
            continue
        att = cast("dict[str, Any]", entry)
        started = _parse_iso(att.get("started_at"))
        finished = _parse_iso(att.get("finished_at"))
        if started is None or finished is None or finished < started:
            continue
        dur = (finished - started).total_seconds()
        if att.get("status") == "succeeded":
            ok_s += dur
        else:
            fail_s += dur
    return ok_s, fail_s


def _parse_attempt_list(raw_attempts: object) -> list[Any]:
    if not isinstance(raw_attempts, str) or not raw_attempts.strip():
        return []
    try:
        parsed = json.loads(raw_attempts)
    except ValueError:
        return []
    return cast("list[Any]", parsed) if isinstance(parsed, list) else []


def _query_quality_metrics(
    con: sqlite3.Connection, where_sql: str, params: list[Any]
) -> dict[str, Any]:
    """Compute effective throughput counts, first-try rate, and attempt time waste."""
    row = con.execute(
        f"""
        SELECT
            SUM(CASE WHEN COALESCE(json_extract(result_json, '$.skipped_existing'), 0) = 0
                      AND COALESCE(json_extract(result_json, '$.recovered'), 0) = 0
                     THEN 1 ELSE 0 END) AS effective_succeeded,
            SUM(CASE WHEN COALESCE(json_extract(result_json, '$.skipped_existing'), 0) = 1
                     THEN 1 ELSE 0 END) AS skipped_existing,
            SUM(CASE WHEN COALESCE(json_extract(result_json, '$.recovered'), 0) = 1
                     THEN 1 ELSE 0 END) AS recovered
        FROM plus_jobs
        WHERE status = 'succeeded' AND ({where_sql})
        """,  # noqa: S608
        tuple(params),
    ).fetchone()
    effective_succeeded = int(row["effective_succeeded"] or 0) if row is not None else 0
    skipped_existing = int(row["skipped_existing"] or 0) if row is not None else 0
    recovered = int(row["recovered"] or 0) if row is not None else 0

    sample_rows = con.execute(
        f"""
        SELECT status, result_json, attempts_json
        FROM plus_jobs
        WHERE ({where_sql})
        ORDER BY updated_at DESC
        LIMIT ?
        """,  # noqa: S608
        (*params, _MAX_DURATION_SAMPLE),
    ).fetchall()
    first_try_hits = 0
    effective_sample = 0
    succeeded_exec_s = 0.0
    failed_exec_s = 0.0
    for sr in sample_rows:
        att_list = _parse_attempt_list(sr["attempts_json"])
        if not att_list:
            continue
        if str(sr["status"]) == "succeeded" and not _is_synthetic_result(sr["result_json"]):
            effective_sample += 1
            if len(att_list) == 1:
                first_try_hits += 1
        ok_s, fail_s = _sum_attempt_durations(att_list)
        succeeded_exec_s += ok_s
        failed_exec_s += fail_s
    total_exec_s = succeeded_exec_s + failed_exec_s
    return {
        "effective_succeeded": effective_succeeded,
        "skipped_existing": skipped_existing,
        "recovered": recovered,
        "first_try_success_rate": (
            round(first_try_hits / effective_sample, 4) if effective_sample > 0 else None
        ),
        "attempt_waste": {
            "succeeded_exec_s": round(succeeded_exec_s, 1),
            "failed_exec_s": round(failed_exec_s, 1),
            "failed_exec_ratio": (
                round(failed_exec_s / total_exec_s, 4) if total_exec_s > 0 else None
            ),
        },
    }


def _empty_progress(
    batch_id: str | None, label: str | None, since_hours: float | None = None
) -> dict[str, Any]:
    filt: dict[str, Any] = {"batch_id": batch_id, "label": label}
    if since_hours is not None:
        filt["since_hours"] = since_hours
    return {
        "status": "ok",
        "filter": filt,
        "done": True,
        "total": 0,
        "remaining": 0,
        "counts": dict.fromkeys(_ALL_STATUSES, 0),
        "effective_succeeded": 0,
        "skipped_existing": 0,
        "recovered": 0,
        "first_try_success_rate": None,
        "attempt_waste": {
            "succeeded_exec_s": 0.0,
            "failed_exec_s": 0.0,
            "failed_exec_ratio": None,
        },
        "recent_rate_per_min": 0.0,
        "succeeded_15m": 0,
        "succeeded_60m": 0,
        "eta_seconds": 0.0,
        "eta_human": "0s",
        "top_failures": [],
        "profiles": [],
        "running_jobs": [],
    }


def build_progress_report(
    db_path: Path,
    *,
    batch_id: str | None = None,
    label: str | None = None,
    since_hours: float | None = None,
    now: datetime | None = None,
    worker_db_path: Path | None = None,
) -> dict[str, Any]:
    """Compute a read-only SQL progress summary over ``plus_state.db`` (no 500-row cap)."""
    now_utc = (now or datetime.now(UTC)).astimezone(UTC)
    where_sql, params = _filter_sql(batch_id, label, since_hours=since_hours, now_utc=now_utc)
    if not db_path.is_file():
        return _empty_progress(batch_id, label, since_hours)

    cut_15m = _iso_utc(now_utc - timedelta(minutes=15))
    cut_60m = _iso_utc(now_utc - timedelta(minutes=60))
    active_phases = _read_active_worker_phases(worker_db_path)

    con = open_readonly_sqlite(db_path, timeout=5.0)
    try:
        con.row_factory = sqlite3.Row
        counts = _query_counts(con, where_sql, params)
        quality = _query_quality_metrics(con, where_sql, params)
        top_failures = _query_top_failures(con, where_sql, params)
        profiles = _query_profile_metrics(con, where_sql, params, cut_15m=cut_15m, cut_60m=cut_60m)
        running_jobs = _query_running_jobs(
            con, where_sql, params, now_utc=now_utc, active_phases=active_phases
        )
    finally:
        con.close()

    total = sum(counts.values())
    remaining = counts["queued"] + counts["running"]
    s15 = sum(int(p["succeeded_15m"]) for p in profiles)
    s60 = sum(int(p["succeeded_60m"]) for p in profiles)
    recent_rate = (s15 / 15.0) if s15 > 0 else ((s60 / 60.0) if s60 > 0 else 0.0)
    if remaining == 0:
        eta_seconds: float | None = 0.0
        eta_human = "0s"
    elif recent_rate > 0:
        eta_seconds = round((remaining / recent_rate) * 60.0, 1)
        eta_human = format_duration_short(eta_seconds)
    else:
        eta_seconds = None
        eta_human = "--"

    filt: dict[str, Any] = {"batch_id": batch_id, "label": label}
    if since_hours is not None:
        filt["since_hours"] = since_hours
    return {
        "status": "ok",
        "filter": filt,
        "done": remaining == 0,
        "total": total,
        "remaining": remaining,
        "counts": counts,
        **quality,
        "recent_rate_per_min": round(recent_rate, 2),
        "succeeded_15m": s15,
        "succeeded_60m": s60,
        "eta_seconds": eta_seconds,
        "eta_human": eta_human,
        "top_failures": top_failures,
        "profiles": profiles,
        "running_jobs": running_jobs,
    }
