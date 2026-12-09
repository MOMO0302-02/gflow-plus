"""RFC 9457 Problem Details and proactive pool-warning helpers for Plus pool/MCP."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any

from gflow_cli.errors import NextAction, outcome_members

if TYPE_CHECKING:
    from gflow_cli.plus.pool.models import AccountHealth
    from gflow_cli.plus.pool.scheduler import AccountPoolScheduler

BAD_PARAM_TYPE = "https://gflow-cli.dev/errors/bad-parameter"
NOT_FOUND_TYPE = "https://gflow-cli.dev/errors/not-found"
POOL_UNHEALTHY_TYPE = "https://gflow-cli.dev/errors/pool-unhealthy"


def problem_envelope(
    title: str,
    detail: str,
    *,
    status: int = 400,
    problem_type: str = BAD_PARAM_TYPE,
    next_action: NextAction = "fix_input",
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build a standard RFC 9457 Problem Details error envelope for MCP / pool callers."""
    envelope: dict[str, Any] = {
        "status": "error",
        "error": {
            "type": problem_type,
            "title": title,
            "status": status,
            "detail": detail,
            **outcome_members("no", next_action),
        },
    }
    if extra:
        envelope.update(extra)
    return envelope


def _account_unhealthy_reason(acc: AccountHealth, now: float) -> tuple[str, float | None]:
    if acc.disabled:
        return "manually_disabled", None
    if not acc.cookies_present:
        return "missing_cookies", None
    acc_rem = (acc.cooldown_until - now) if acc.cooldown_until and acc.cooldown_until > now else 0.0
    eg_rem = (
        (acc.egress_cooldown_until - now)
        if acc.egress_cooldown_until and acc.egress_cooldown_until > now
        else 0.0
    )
    if acc_rem >= eg_rem and acc_rem > 0:
        return acc.cooldown_reason or "profile_cooldown", acc_rem
    if eg_rem > 0:
        return acc.egress_cooldown_reason or "egress_waf_cooldown", eg_rem
    return "unavailable", None


def _pool_warning_hint(reasons: list[str], min_cd: float | None) -> str:
    if "no_profiles" in reasons:
        return "Sign in at least one account via `gflow auth login`."
    if min_cd is not None:
        return (
            f"All profiles are cooling down (~{min_cd}s remaining). Wait for cooldown or "
            "clear manually with gflow_plus_profile_control('clear_cooldown')."
        )
    if "manually_disabled" in reasons:
        return "Re-enable a profile with gflow_plus_profile_control('include', profile=...)."
    return "Run gflow_plus_health() or renew/re-login affected profiles."


def build_pool_warning(scheduler: AccountPoolScheduler) -> dict[str, Any] | None:
    """Return a proactive warning dict when zero healthy profiles can accept work, else None."""
    accounts = scheduler.snapshot_health()
    if any(a.healthy for a in accounts):
        return None
    now = time.time()
    if not accounts:
        reasons = ["no_profiles"]
        return {
            "healthy_profiles": 0,
            "total_profiles": 0,
            "min_cooldown_remaining_s": None,
            "reasons": reasons,
            "hint": _pool_warning_hint(reasons, None),
        }
    reason_set: set[str] = set()
    cooldowns: list[float] = []
    for acc in accounts:
        reason, rem = _account_unhealthy_reason(acc, now)
        reason_set.add(reason)
        if rem is not None and rem > 0:
            cooldowns.append(rem)
    reasons = sorted(reason_set)
    min_cd = round(min(cooldowns), 1) if cooldowns else None
    return {
        "healthy_profiles": 0,
        "total_profiles": len(accounts),
        "min_cooldown_remaining_s": min_cd,
        "reasons": reasons,
        "hint": _pool_warning_hint(reasons, min_cd),
    }
