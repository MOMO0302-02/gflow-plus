"""Capability-level cooldown helpers and multi-window risk metrics for Plus pool."""

from __future__ import annotations

import json
import re
import sqlite3
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast

from gflow_cli.api.video import is_media_uuid
from gflow_cli.plus.pool.models import ExecutionOutcome
from gflow_cli.plus.pool.state_store import open_readonly_sqlite

CAPABILITY_UPLOAD = "upload"
AUTH_BLOCK_REASONS: frozenset[str] = frozenset({"auth_required", "manual_verification_required"})

_UPLOAD_TASK_TYPES: frozenset[str] = frozenset({"i2i", "i2v", "r2v"})
_UPLOAD_FIELDS: tuple[str, ...] = (
    "image",
    "images",
    "ref_paths",
    "reference_images",
    "reference_videos",
    "start_image",
    "end_image",
    "first_frame",
    "last_frame",
    "input_images",
)
_UPLOAD_DRIFT_TOKENS: tuple[str, ...] = (
    "upload",
    "add_2",
    "file chooser",
    "upload menu",
    "upload button",
    "reference",
    "frame",
    "attach",
    "asset",
)
_WAF_OR_RATE_TOKENS: tuple[str, ...] = (
    "waf-rejection",
    "unusual_activity",
    "unusual-activity",
    "recaptcha",
    "rate-limit",
    "ratelimit",
)


def has_http_status(text: str, code: int) -> bool:
    """True when ``text`` names HTTP status ``code`` as a standalone number.

    ``429`` inside ``0a429b1c-...`` or ``4.29s`` or ``1429ms`` is not a status code.
    """
    return re.search(rf"(?<![\w.]){code}(?![\w.])", text) is not None


_AUTH_TOKENS: tuple[str, ...] = (
    "auth",
    "identity-recheck",
    "identityrecheck",
    "flow-landing",
    "account-chooser",
    "flow.google.com/about",
    "redirected to its public landing page",
)


def _contains_local_file(value: object) -> bool:
    if isinstance(value, str):
        text = value.strip()
        return bool(text) and not is_media_uuid(text) and not text.startswith("job:")
    if isinstance(value, Sequence) and not isinstance(value, (bytes, bytearray, str)):
        return any(_contains_local_file(item) for item in cast("Sequence[object]", value))
    return False


def job_requires_upload(task_type: str, payload: Mapping[str, Any]) -> bool:
    """True when ``payload`` carries a local image/frame/reference file that must be uploaded."""
    if task_type not in _UPLOAD_TASK_TYPES:
        return False
    return any(_contains_local_file(payload.get(field)) for field in _UPLOAD_FIELDS)


def required_capabilities_for_job(task_type: str, payload: Mapping[str, Any]) -> frozenset[str]:
    """Return the capability set a profile must currently support to run this job."""
    if job_requires_upload(task_type, payload):
        return frozenset({CAPABILITY_UPLOAD})
    return frozenset()


def _parse_capability_dict(raw: object, *, now: float) -> dict[str, dict[str, Any]]:
    if isinstance(raw, str) and raw.strip():
        try:
            parsed: Any = json.loads(raw)
        except ValueError:
            return {}
    elif isinstance(raw, dict):
        parsed = cast("dict[str, Any]", raw)
    else:
        return {}
    if not isinstance(parsed, dict):
        return {}
    kept: dict[str, dict[str, Any]] = {}
    for key, val in cast("dict[str, Any]", parsed).items():
        if not isinstance(val, dict):
            continue
        entry = cast("dict[str, Any]", val)
        until = entry.get("until")
        if isinstance(until, (int, float)) and not isinstance(until, bool) and float(until) > now:
            kept[str(key)] = {
                "until": float(until),
                "reason": str(entry.get("reason") or ""),
            }
    return kept


def parse_capability_cooldowns(raw: object, *, now: float) -> tuple[tuple[str, float, str], ...]:
    """Parse ``capability_cooldowns_json`` into sorted active ``(cap, until, reason)`` tuples."""
    active = _parse_capability_dict(raw, now=now)
    return tuple(
        sorted((cap, float(entry["until"]), str(entry["reason"])) for cap, entry in active.items())
    )


def merge_capability_cooldown(
    raw: object,
    *,
    capability: str,
    until: float,
    reason: str,
    now: float,
) -> str:
    """Add or update one capability cooldown while pruning expired entries."""
    active = _parse_capability_dict(raw, now=now)
    if until > now:
        active[capability] = {"until": float(until), "reason": reason}
    else:
        active.pop(capability, None)
    return json.dumps(active, separators=(",", ":"))


def remove_capability_cooldown(raw: object, *, capability: str, now: float) -> str:
    """Remove one capability cooldown while pruning expired entries."""
    active = _parse_capability_dict(raw, now=now)
    active.pop(capability, None)
    return json.dumps(active, separators=(",", ":"))


def is_upload_selector_drift(outcome: ExecutionOutcome) -> bool:
    """True for an uncharged upload/attachment ``UiSelectorDriftError``."""
    if outcome.status != "failed" or outcome.charged != "no":
        return False
    token = f"{outcome.error_type or ''} {outcome.error_detail or ''}".lower()
    is_drift = "ui-selector-drift" in token or "uiselectordrift" in token
    return is_drift and any(marker in token for marker in _UPLOAD_DRIFT_TOKENS)


def _parse_iso(raw: object) -> datetime | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def _iso_utc(dt: datetime) -> str:
    return dt.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _finalize_window(stats: dict[str, Any]) -> dict[str, Any]:
    attempts = int(stats["attempts"])
    refusals = int(stats["waf_or_rate_limit"]) + int(stats["auth_errors"])
    affected = sorted(cast("set[str]", stats["affected_profiles"]))
    return {
        "attempts": attempts,
        "failed": int(stats["failed"]),
        "waf_or_rate_limit": int(stats["waf_or_rate_limit"]),
        "auth_errors": int(stats["auth_errors"]),
        "refusal_rate": round(refusals / attempts, 4) if attempts > 0 else None,
        "affected_profiles": affected,
    }


def _record_attempt_in_window(
    stats: dict[str, Any],
    *,
    status: str,
    profile: str,
    token: str,
) -> None:
    stats["attempts"] += 1
    if status == "succeeded":
        return
    stats["failed"] += 1
    is_waf_or_rate = any(t in token for t in _WAF_OR_RATE_TOKENS) or has_http_status(token, 429)
    is_auth = any(t in token for t in _AUTH_TOKENS)
    if is_waf_or_rate:
        stats["waf_or_rate_limit"] += 1
    if is_auth:
        stats["auth_errors"] += 1
    if (is_waf_or_rate or is_auth) and profile:
        cast("set[str]", stats["affected_profiles"]).add(profile)


def _iter_recent_attempts(db_path: Path, cut_24h_iso: str) -> list[dict[str, Any]]:
    if not db_path.is_file():
        return []
    try:
        con = open_readonly_sqlite(db_path, timeout=2.0)
    except sqlite3.Error:
        return []
    try:
        rows = con.execute(
            "SELECT attempts_json FROM plus_jobs WHERE updated_at >= ?",
            (cut_24h_iso,),
        ).fetchall()
    except sqlite3.Error:
        return []
    finally:
        con.close()
    attempts: list[dict[str, Any]] = []
    for (raw_attempts,) in rows:
        if not isinstance(raw_attempts, str) or not raw_attempts.strip():
            continue
        try:
            parsed = json.loads(raw_attempts)
        except ValueError:
            continue
        if isinstance(parsed, list):
            attempts.extend(
                cast("dict[str, Any]", entry)
                for entry in cast("list[Any]", parsed)
                if isinstance(entry, dict)
            )
    return attempts


def _new_window_acc() -> dict[str, Any]:
    return {
        "attempts": 0,
        "failed": 0,
        "waf_or_rate_limit": 0,
        "auth_errors": 0,
        "affected_profiles": set(),
    }


def query_risk_windows(db_path: Path, *, now_utc: datetime | None = None) -> dict[str, Any]:
    """Read-only 1h and 24h refusal/error metrics over ``plus_jobs.attempts_json``."""
    anchor = (now_utc or datetime.now(UTC)).astimezone(UTC)
    cut_1h = anchor - timedelta(hours=1)
    cut_24h = anchor - timedelta(hours=24)
    w1, w24 = _new_window_acc(), _new_window_acc()
    for att in _iter_recent_attempts(db_path, _iso_utc(cut_24h)):
        ts = _parse_iso(att.get("finished_at")) or _parse_iso(att.get("started_at"))
        if ts is None or ts < cut_24h:
            continue
        status = str(att.get("status") or "")
        profile = str(att.get("profile") or "")
        token = f"{att.get('error_type') or ''} {att.get('error_detail') or ''}".lower()
        _record_attempt_in_window(w24, status=status, profile=profile, token=token)
        if ts >= cut_1h:
            _record_attempt_in_window(w1, status=status, profile=profile, token=token)
    win_1h, win_24h = _finalize_window(w1), _finalize_window(w24)
    return {
        "window_1h": win_1h,
        "window_24h": win_24h,
        "cross_account_incident": len(win_1h["affected_profiles"]) >= 2,
    }
