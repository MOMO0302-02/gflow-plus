"""5-gear automatic speed controller (G1-G5) for per-egress concurrency and pacing.

Pure state-transition functions shared by the scheduler and persisted across processes via
``plus_egress_state``. Designed around continuous-flow braking on a shared IP:

- Separate image vs. video submit and cross-account switch intervals in every gear.
- No ``backoff_multiplier`` stacking on top of gear delays.
- Sliding 5-minute WAF window:
  - 1st WAF -> soft brake (0s egress freeze, downshift so sibling accounts keep flowing).
  - 2nd WAF -> medium brake (45s egress pause, cap at G2).
  - 3rd+ WAF -> hard brake (120s egress pause, drop to G1).
- Automatic idle warmup back to G3 after 5 quiet minutes once any cooldown has cleared.
"""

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
    1: GearSpec(
        gear=1,
        name="crawl",
        cap=1,
        image_gap_s=10.0,
        image_switch_gap_s=15.0,
        video_gap_s=30.0,
        video_switch_gap_s=35.0,
        jitter_ratio=0.40,
        breather_s=45.0,
        upshift_after=3,
    ),
    2: GearSpec(
        gear=2,
        name="cautious",
        cap=2,
        image_gap_s=6.0,
        image_switch_gap_s=10.0,
        video_gap_s=20.0,
        video_switch_gap_s=22.0,
        jitter_ratio=0.35,
        breather_s=35.0,
        upshift_after=4,
    ),
    3: GearSpec(
        gear=3,
        name="cruise",
        cap=3,
        image_gap_s=3.5,
        image_switch_gap_s=7.0,
        video_gap_s=15.0,
        video_switch_gap_s=15.0,
        jitter_ratio=0.25,
        breather_s=25.0,
        upshift_after=6,
    ),
    4: GearSpec(
        gear=4,
        name="fast",
        cap=4,
        image_gap_s=2.5,
        image_switch_gap_s=5.0,
        video_gap_s=12.0,
        video_switch_gap_s=14.0,
        jitter_ratio=0.20,
        breather_s=20.0,
        upshift_after=10,
    ),
    5: GearSpec(
        gear=5,
        name="turbo",
        cap=4,
        image_gap_s=2.0,
        image_switch_gap_s=3.5,
        video_gap_s=10.0,
        video_switch_gap_s=12.0,
        jitter_ratio=0.15,
        breather_s=15.0,
        upshift_after=None,
    ),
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


def get_gear_spec(gear: object) -> GearSpec:
    return SPEED_GEARS[clamp_gear(gear)]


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

    cutoff = now - WAF_WINDOW_S
    upper = now + 60.0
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
    best = max(0.0, override)
    for key in ("last_used_at", "last_submit_ts", "last_finish_ts"):
        val = eg_st.get(key)
        if isinstance(val, (int, float)) and float(val) > best:
            best = float(val)
    return best


def resolve_gear_state(
    eg_st: Mapping[str, Any],
    *,
    now: float,
    last_activity_override: float = 0.0,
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

    last_activity = _last_activity_ts(eg_st, last_activity_override)
    raw_cd = eg_st.get("cooldown_until")
    cd_until = (
        float(raw_cd) if isinstance(raw_cd, (int, float)) and not isinstance(raw_cd, bool) else 0.0
    )
    quiet_since = max(last_activity, cd_until)
    if (
        gear < DEFAULT_GEAR
        and not _active_cooldown(eg_st, now)
        and not recent_wafs
        and quiet_since > 0.0
        and (now - quiet_since) >= IDLE_WARMUP_S
    ):
        return ResolvedGearState(
            spec=SPEED_GEARS[DEFAULT_GEAR],
            clean_successes=0,
            recent_wafs=recent_wafs,
            reason="idle_warmup",
            warmed_up=True,
        )

    return ResolvedGearState(
        spec=SPEED_GEARS[gear],
        clean_successes=clean,
        recent_wafs=recent_wafs,
        reason=reason,
        warmed_up=False,
    )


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
            gear=resolved.spec.gear,
            clean_successes=resolved.clean_successes,
            waf_events=resolved.recent_wafs,
            egress_cooldown_s=0.0,
            reason=resolved.reason,
        )

    next_clean = resolved.clean_successes + 1
    if resolved.spec.upshift_after is not None and next_clean >= resolved.spec.upshift_after:
        return GearTransition(
            gear=min(MAX_GEAR, resolved.spec.gear + 1),
            clean_successes=0,
            waf_events=resolved.recent_wafs,
            egress_cooldown_s=0.0,
            reason="upshift_clean_streak",
        )
    return GearTransition(
        gear=resolved.spec.gear,
        clean_successes=next_clean,
        waf_events=resolved.recent_wafs,
        egress_cooldown_s=0.0,
        reason=resolved.reason,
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
    count = len(events)
    cur = resolved.spec.gear

    if count == 1:
        new_gear = DEFAULT_GEAR if cur == MAX_GEAR else max(MIN_GEAR, cur - 1)
        raw_cooldown = 0.0
        reason = "soft_brake_waf_1"
    elif count == 2:
        new_gear = max(MIN_GEAR, min(cur - 1, 2))
        raw_cooldown = MEDIUM_BRAKE_COOLDOWN_S
        reason = "medium_brake_waf_2"
    else:
        new_gear = MIN_GEAR
        raw_cooldown = HARD_BRAKE_COOLDOWN_S
        reason = "hard_brake_waf_storm"

    cooldown_s = min(raw_cooldown, max(0.0, egress_waf_cooldown_cap_s)) if raw_cooldown > 0 else 0.0
    return GearTransition(
        gear=new_gear,
        clean_successes=0,
        waf_events=events,
        egress_cooldown_s=cooldown_s,
        reason=reason,
    )


def transition_on_rate_limit(
    eg_st: Mapping[str, Any],
    *,
    now: float,
    last_activity_override: float = 0.0,
) -> GearTransition:
    """Softly drop one gear on HTTP 429 without freezing sibling accounts or tripping WAF storm."""
    resolved = resolve_gear_state(eg_st, now=now, last_activity_override=last_activity_override)
    return GearTransition(
        gear=max(MIN_GEAR, resolved.spec.gear - 1),
        clean_successes=0,
        waf_events=resolved.recent_wafs,
        egress_cooldown_s=0.0,
        reason="soft_drop_rate_limit",
    )
