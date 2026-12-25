"""5-gear automatic speed controller (G1-G5) for per-egress concurrency and pacing."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal, cast

SpeedMode = Literal["auto", "manual"]

MIN_GEAR = 1
MAX_GEAR = 5
DEFAULT_GEAR = 3

WAF_WINDOW_S = 300.0
IDLE_WARMUP_S = 300.0
MEDIUM_BRAKE_COOLDOWN_S = 45.0
HARD_BRAKE_COOLDOWN_S = 120.0
_MAX_STORED_WAF_EVENTS = 20


@dataclass(frozen=True)
class GearSpec:
    """Concurrency, pacing, jitter, breather, and upshift policy for one speed gear."""

    gear: int
    name: str
    cap: int
    image_gap_s: float
    image_switch_gap_s: float
    video_gap_s: float
    video_switch_gap_s: float
    jitter_ratio: float
    breather_s: float
    upshift_after: int | None

    @property
    def label(self) -> str:
        return f"G{self.gear} ({self.name})"

    @property
    def cli_tag(self) -> str:
        return f"G{self.gear}({self.name})"


SPEED_GEARS: dict[int, GearSpec] = {
    1: GearSpec(1, "crawl", 1, 10.0, 15.0, 30.0, 35.0, 0.40, 45.0, 3),
    2: GearSpec(2, "cautious", 2, 6.0, 10.0, 20.0, 22.0, 0.35, 35.0, 4),
    3: GearSpec(3, "cruise", 3, 3.5, 7.0, 15.0, 15.0, 0.25, 25.0, 6),
    4: GearSpec(4, "fast", 4, 2.5, 5.0, 12.0, 14.0, 0.20, 20.0, 10),
    5: GearSpec(5, "turbo", 4, 2.0, 3.5, 10.0, 12.0, 0.15, 15.0, None),
}


@dataclass(frozen=True)
class ResolvedGearState:
    """Effective point-in-time gear state for one egress group after window pruning & warmup."""

    spec: GearSpec
    clean_successes: int
    recent_wafs: tuple[float, ...]
    reason: str | None
    warmed_up: bool = False

    @property
    def next_upshift_in(self) -> int | None:
        if self.spec.upshift_after is None:
            return None
        return max(1, self.spec.upshift_after - self.clean_successes)


@dataclass(frozen=True)
class GearTransition:
    """New persisted gear fields and egress cooldown returned after a job outcome."""

    gear: int
    clean_successes: int
    waf_events: tuple[float, ...]
    egress_cooldown_s: float
    reason: str | None


def clamp_gear(value: object) -> int:
    """Normalize a stored gear value to ``[MIN_GEAR, MAX_GEAR]`` (``None`` -> ``DEFAULT_GEAR``)."""
    if isinstance(value, bool) or not isinstance(value, int):
        return DEFAULT_GEAR
    return max(MIN_GEAR, min(MAX_GEAR, value))


def parse_waf_events(raw: object, *, now: float) -> tuple[float, ...]:
    """Parse ``waf_events_json`` and keep only timestamps within the active 5-minute window."""
    items: list[Any]
    if isinstance(raw, str) and raw.strip():
        try:
            parsed: Any = json.loads(raw)
        except ValueError:
            return ()
        items = cast("list[Any]", parsed) if isinstance(parsed, list) else []
    elif isinstance(raw, (list, tuple)):
        items = list(cast("Sequence[Any]", raw))
    else:
        return ()

    cutoff, upper = now - WAF_WINDOW_S, now + 60.0
    kept = sorted(
        float(ts)
        for ts in items
        if isinstance(ts, (int, float))
        and not isinstance(ts, bool)
        and cutoff <= float(ts) <= upper
    )
    return tuple(kept[-_MAX_STORED_WAF_EVENTS:])


def serialize_waf_events(events: Sequence[float]) -> str:
    """Serialize pruned WAF timestamps as compact JSON for ``plus_egress_state``."""
    return json.dumps([round(float(ts), 3) for ts in events[-_MAX_STORED_WAF_EVENTS:]])


def _active_cooldown(eg_st: Mapping[str, Any], now: float) -> bool:
    cd_until = eg_st.get("cooldown_until")
    return isinstance(cd_until, (int, float)) and float(cd_until) > now


def _last_activity_ts(eg_st: Mapping[str, Any], override: float) -> float:
    vals = [max(0.0, override)]
    for key in ("last_used_at", "last_submit_ts", "last_finish_ts"):
        val = eg_st.get(key)
        if isinstance(val, (int, float)):
            vals.append(float(val))
    return max(vals)


def resolve_gear_state(
    eg_st: Mapping[str, Any], *, now: float, last_activity_override: float = 0.0
) -> ResolvedGearState:
    """Compute effective gear state, applying 5-min WAF window pruning and idle warmup to G3."""
    gear = clamp_gear(eg_st.get("speed_gear"))
    raw_clean = eg_st.get("gear_clean_successes")
    clean = (
        max(0, int(raw_clean))
        if isinstance(raw_clean, int) and not isinstance(raw_clean, bool)
        else 0
    )
    recent_wafs = parse_waf_events(eg_st.get("waf_events_json"), now=now)
    raw_reason = eg_st.get("gear_reason")
    reason = str(raw_reason) if isinstance(raw_reason, str) and raw_reason else None

    raw_cd = eg_st.get("cooldown_until")
    cd_until = (
        float(raw_cd) if isinstance(raw_cd, (int, float)) and not isinstance(raw_cd, bool) else 0.0
    )
    quiet_since = max(_last_activity_ts(eg_st, last_activity_override), cd_until)
    if (
        gear < DEFAULT_GEAR
        and not _active_cooldown(eg_st, now)
        and not recent_wafs
        and quiet_since > 0.0
        and (now - quiet_since) >= IDLE_WARMUP_S
    ):
        return ResolvedGearState(
            SPEED_GEARS[DEFAULT_GEAR], 0, recent_wafs, "idle_warmup", warmed_up=True
        )
    return ResolvedGearState(SPEED_GEARS[gear], clean, recent_wafs, reason)


def transition_on_success(
    eg_st: Mapping[str, Any],
    *,
    now: float,
    skipped_existing: bool = False,
    last_activity_override: float = 0.0,
) -> GearTransition:
    """Advance clean streak and upshift when eligible (never during active egress cooldown)."""
    resolved = resolve_gear_state(eg_st, now=now, last_activity_override=last_activity_override)
    if skipped_existing or _active_cooldown(eg_st, now):
        return GearTransition(
            resolved.spec.gear, resolved.clean_successes, resolved.recent_wafs, 0.0, resolved.reason
        )
    next_clean = resolved.clean_successes + 1
    if resolved.spec.upshift_after is not None and next_clean >= resolved.spec.upshift_after:
        return GearTransition(
            min(MAX_GEAR, resolved.spec.gear + 1),
            0,
            resolved.recent_wafs,
            0.0,
            "upshift_clean_streak",
        )
    return GearTransition(
        resolved.spec.gear, next_clean, resolved.recent_wafs, 0.0, resolved.reason
    )


def transition_on_waf(
    eg_st: Mapping[str, Any],
    *,
    now: float,
    egress_waf_cooldown_cap_s: float,
    last_activity_override: float = 0.0,
) -> GearTransition:
    """Apply two-tier continuous-flow braking based on WAF count in the trailing 5-min window."""
    resolved = resolve_gear_state(eg_st, now=now, last_activity_override=last_activity_override)
    events = (*resolved.recent_wafs, now)[-_MAX_STORED_WAF_EVENTS:]
    cur = resolved.spec.gear
    if len(events) == 1:
        new_gear = DEFAULT_GEAR if cur == MAX_GEAR else max(MIN_GEAR, cur - 1)
        raw_cooldown, reason = 0.0, "soft_brake_waf_1"
    elif len(events) == 2:
        new_gear, raw_cooldown, reason = (
            max(MIN_GEAR, min(cur - 1, 2)),
            MEDIUM_BRAKE_COOLDOWN_S,
            "medium_brake_waf_2",
        )
    else:
        new_gear, raw_cooldown, reason = MIN_GEAR, HARD_BRAKE_COOLDOWN_S, "hard_brake_waf_storm"
    cooldown_s = min(raw_cooldown, max(0.0, egress_waf_cooldown_cap_s)) if raw_cooldown > 0 else 0.0
    return GearTransition(new_gear, 0, events, cooldown_s, reason)


def transition_on_rate_limit(
    eg_st: Mapping[str, Any], *, now: float, last_activity_override: float = 0.0
) -> GearTransition:
    """Softly drop one gear on HTTP 429 without freezing sibling accounts or tripping WAF storm."""
    resolved = resolve_gear_state(eg_st, now=now, last_activity_override=last_activity_override)
    return GearTransition(
        max(MIN_GEAR, resolved.spec.gear - 1), 0, resolved.recent_wafs, 0.0, "soft_drop_rate_limit"
    )
