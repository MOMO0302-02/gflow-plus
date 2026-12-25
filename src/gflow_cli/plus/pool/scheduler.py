"""Multi-account scheduler: health check, credit-aware picking, lane locks, stagger & failover."""

from __future__ import annotations

import asyncio
import random
import re
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import structlog

from gflow_cli import profile_store
from gflow_cli.config import get_settings, validate_browser_proxy_url
from gflow_cli.errors import (
    AuthExpiredError,
    FlowAccessUnavailableError,
    NetworkError,
    ProfileLockedError,
    RateLimitError,
    SecurityError,
)
from gflow_cli.image_batch import resolve_jitter_range
from gflow_cli.plus.config import PlusSettings, get_plus_settings
from gflow_cli.plus.pool import flow_adapter
from gflow_cli.plus.pool._health_metrics import (
    AUTH_BLOCK_REASONS,
    AUTH_ERROR_TOKENS,
    CAPABILITY_UPLOAD,
    RATE_LIMIT_TOKENS,
    WAF_TOKENS,
    has_http_status,
    is_upload_selector_drift,
    merge_capability_cooldown,
    parse_capability_cooldowns,
    query_risk_windows,
)
from gflow_cli.plus.pool.browser_pool import WarmBrowserPool, get_warm_browser_pool
from gflow_cli.plus.pool.gear import (
    GearTransition,
    ResolvedGearState,
    resolve_gear_state,
    serialize_waf_events,
    transition_on_rate_limit,
    transition_on_success,
    transition_on_waf,
)
from gflow_cli.plus.pool.models import AccountHealth, ExecutionOutcome, JobKind
from gflow_cli.plus.pool.state_store import PlusStateStore

log = structlog.get_logger(__name__)

CreditsInspector = Callable[..., Awaitable[dict[str, Any]]]

_CREDIT_ERROR_TOKENS = ("insufficient-credits", "insufficientcredits")
_LOCK_ERROR_TOKENS = ("profile-locked", "profilelocked")
# A balance read never proves the Flow editor can get past /about auth checks.
_COOLDOWNS_A_READ_CLEARS = frozenset({"credits_read_failed", "insufficient_credits"})
_TRANSIENT_PRE_SUBMIT_TOKENS = (
    "ui-selector-drift",
    "uiselectordrift",
    "transport-timeout",
    "presubmit-stall",
)
_CLEAR_PROJECT_TOKENS = (
    "project not found",
    "no project found",
    "is not in this project's grid",
    "did not attach as a reference",
)
_HEALTH_SETTING_KEYS = (
    "max_concurrent_per_egress",
    "adaptive_concurrency",
    "speed_mode",
    "max_inflight_videos_per_profile",
    "max_inflight_images_per_profile",
    "sticky_profile_per_egress",
    "sticky_project",
    "sticky_project_max_uses",
)
_COMPACT_PROFILE_KEYS = ("profile", "healthy", "credits", "credits_stale", "busy", "disabled")
_COMPACT_OPTIONAL_KEYS = ("cooldown_remaining_s", "cooldown_reason", "capability_cooldowns")
_NETWORK_ERROR_RE = re.compile(r"\bnetwork(?:[-_ ]?error)?\b")


def _has_any(text: str, needles: Sequence[str]) -> bool:
    return any(k in text for k in needles)


def is_profile_locked(outcome: ExecutionOutcome) -> bool:
    """True for a free failure caused by another process holding the profile's browser."""
    token = f"{outcome.error_type or ''} {outcome.error_detail or ''}".lower()
    return (
        outcome.status == "failed"
        and outcome.charged == "no"
        and _has_any(token, _LOCK_ERROR_TOKENS)
    )


@dataclass(frozen=True)
class FailoverDecision:
    """Action to take after an attempt fails on one profile."""

    retry_other_profile: bool
    cooldown_s: float
    cooldown_reason: str | None
    mark_credits_zero: bool = False
    capability: str | None = None


_NO_FAILOVER = FailoverDecision(False, 0.0, None)


@dataclass(frozen=True)
class NodeEvaluation:
    """Unified scheduling verdict for one account against one job's requirements."""

    eligible: bool
    reason: str | None = None
    retry_at: float | None = None
    recoverable_hold: bool = False


class ProfileControlError(ValueError):
    """Input validation error raised by :func:`dispatch_profile_control`."""

    def __init__(self, title: str, detail: str, *, param_hint: str | None = None) -> None:
        super().__init__(detail)
        self.title = title
        self.param_hint = param_hint


def _classify_account_refusal(token: str, settings: PlusSettings) -> FailoverDecision | None:
    """Classify uncharged account-level refusals (lock, quota, access, rate, credits, auth)."""
    rules: tuple[tuple[bool, float, str | None, bool], ...] = (
        (_has_any(token, _LOCK_ERROR_TOKENS), 0.0, None, False),
        (
            _has_any(token, ("model-quota-reached", "per_model_daily_quota_reached")),
            settings.rate_limit_cooldown_s,
            "model_quota_reached",
            False,
        ),
        (_has_any(token, ("model-access-denied", "model_access_denied")), 0.0, None, False),
        (
            _has_any(token, RATE_LIMIT_TOKENS) or has_http_status(token, 429),
            settings.rate_limit_cooldown_s,
            "rate_limited",
            False,
        ),
        (
            _has_any(token, _CREDIT_ERROR_TOKENS),
            settings.rate_limit_cooldown_s,
            "insufficient_credits",
            "insufficient" in token,
        ),
        (
            _has_any(token, AUTH_ERROR_TOKENS),
            settings.auth_error_cooldown_s,
            "auth_required",
            False,
        ),
    )
    for matched, cooldown_s, reason, zero_credits in rules:
        if matched:
            return FailoverDecision(True, cooldown_s, reason, zero_credits)
    return None


def classify_failover(
    outcome: ExecutionOutcome,
    settings: PlusSettings,
) -> FailoverDecision:
    """Decide whether a failed attempt may safely fail over to another profile.

    Hard safety invariant: if ``outcome.charged`` is not ``"no"``, NEVER retry
    on another profile — that risks double-spending credits.
    """
    token = f"{outcome.error_type or ''} {outcome.error_detail or ''}".lower()
    # A reCAPTCHA refusal is Flow scoring the session as a bot: cool down like a WAF refusal.
    if outcome.status == "failed" and _has_any(token, WAF_TOKENS):
        # Cool the profile down even when the submit may have been charged: another
        # request on it while Flow flags unusual activity is refused again.
        return FailoverDecision(
            outcome.charged == "no", settings.waf_cooldown_s, "waf_unusual_activity"
        )
    if outcome.status != "failed" or outcome.charged != "no":
        return _NO_FAILOVER
    # A caller-supplied max_credits cap is a request constraint, not a failing account:
    # retrying on other profiles or cooling healthy accounts would never pass the cap.
    if _has_any(token, ("credit-cap-exceeded", "creditcapexceeded")):
        return _NO_FAILOVER
    if (account_decision := _classify_account_refusal(token, settings)) is not None:
        return account_decision
    if is_upload_selector_drift(outcome):
        return FailoverDecision(
            True,
            settings.upload_drift_cooldown_s,
            "upload_selector_drift",
            capability=CAPABILITY_UPLOAD,
        )
    if (
        flow_adapter.is_unanswered_upload_timeout(outcome.error_type, token)
        or _has_any(token, _TRANSIENT_PRE_SUBMIT_TOKENS)
        or _NETWORK_ERROR_RE.search(token)
    ):
        return FailoverDecision(True, settings.transient_cooldown_s, "transient_pre_submit_error")
    return _NO_FAILOVER


def _compute_egress_cap(
    settings: PlusSettings,
    eg_st: dict[str, Any],
    eligible_count: int,
    *,
    now: float | None = None,
    last_activity_override: float = 0.0,
) -> int | None:
    """Effective concurrency cap for one egress group (``None`` = static uncapped)."""
    static_limit = settings.max_concurrent_per_egress
    if not settings.adaptive_concurrency:
        return static_limit if static_limit > 0 else None
    max_cap = static_limit if static_limit > 0 else max(1, eligible_count)
    if settings.speed_mode == "auto":
        resolved = resolve_gear_state(
            eg_st,
            now=now if now is not None else time.time(),
            last_activity_override=last_activity_override,
        )
        return min(resolved.spec.cap, max_cap)
    stored = eg_st.get("current_cap")
    return min(stored if isinstance(stored, int) and stored >= 1 else 2, max_cap)


def _resolve_sticky_egress(
    *,
    enabled: bool,
    candidates: Sequence[AccountHealth],
    egress_states: Mapping[str, dict[str, Any]] | None,
    in_memory: Mapping[str, str],
    store: PlusStateStore,
) -> Mapping[str, dict[str, Any]]:
    if not enabled:
        return {}
    if egress_states is not None:
        return egress_states
    if all(in_memory.get(a.egress_group) for a in candidates):
        return {}
    return store.list_egress_states()


class _LaneRoutingMixin:
    """Proxy resolution, egress grouping, and sticky-project routing for lanes."""

    _settings: PlusSettings
    _store: PlusStateStore
    _list_profiles: Callable[[], list[profile_store.ProfileMeta]]
    _clock: Callable[[], float]

    def resolve_profile_proxy(
        self,
        profile: str,
        *,
        account_state: dict[str, Any] | None = None,
    ) -> str | None:
        """Return effective normalized proxy URL for ``profile`` (DB > env map > global)."""
        st = account_state if account_state is not None else self._store.get_account_state(profile)
        raw_db = st.get("proxy")
        if isinstance(raw_db, str) and raw_db.strip():
            return validate_browser_proxy_url(raw_db)
        env_map = self._settings.parsed_profile_proxies()
        return env_map[profile] if profile in env_map else get_settings().browser_proxy

    def egress_group(
        self,
        profile: str,
        *,
        account_state: dict[str, Any] | None = None,
    ) -> str:
        """Canonical egress group key shared by profiles leaving via the same IP/proxy."""
        return self.resolve_profile_proxy(profile, account_state=account_state) or "direct"

    def _active_sticky_project(self, st: dict[str, Any], now: float) -> tuple[str | None, int]:
        raw_proj = st.get("sticky_project_id")
        raw_proj_ts = st.get("sticky_project_updated_at")
        raw_proj_uses = int(st.get("sticky_project_uses") or 0)
        under_cap = (
            self._settings.sticky_project_max_uses <= 0
            or raw_proj_uses < self._settings.sticky_project_max_uses
        )
        within_ttl = (
            self._settings.sticky_project_ttl_s <= 0
            or not isinstance(raw_proj_ts, (int, float))
            or (now - float(raw_proj_ts)) <= self._settings.sticky_project_ttl_s
        )
        if (
            self._settings.sticky_project
            and isinstance(raw_proj, str)
            and raw_proj.strip()
            and under_cap
            and within_ttl
        ):
            return raw_proj.strip(), raw_proj_uses
        return None, 0

    def get_sticky_project(self, profile: str) -> str | None:
        """Return the active non-expired, non-saturated sticky Flow project ID for ``profile``."""
        if not self._settings.sticky_project or self._settings.sticky_project_ttl_s <= 0:
            return None
        pid, _ = self._active_sticky_project(self._store.get_account_state(profile), self._clock())
        return pid

    def _validate_profile_name(self, profile: str, *, allow_stored: bool = False) -> str:
        """Ensure ``profile`` names a real discovered profile (or stored state when allowed)."""
        cleaned = profile.strip()
        if not cleaned:
            raise ValueError("profile name must not be empty")
        known = {meta.name for meta in self._list_profiles()}
        if allow_stored:
            known |= set(self._store.list_account_states())
        if cleaned not in known:
            available = ", ".join(sorted(known)) or "(none)"
            raise ValueError(f"Unknown profile {cleaned!r} (available: {available})")
        return cleaned

    def set_sticky_project(self, profile: str, project_id: str) -> None:
        """Persist ``project_id`` as ``profile``'s sticky project."""
        name = self._validate_profile_name(profile)
        if not self._settings.sticky_project or not project_id.strip():
            return
        self._store.upsert_account_state(
            name,
            sticky_project_id=project_id.strip(),
            sticky_project_updated_at=self._clock(),
            sticky_project_uses=0,
        )


class _LaneScheduler(_LaneRoutingMixin):
    """Reserve execution lanes and pace browser starts and submissions."""

    def __init__(
        self,
        *,
        store: PlusStateStore | None = None,
        settings: PlusSettings | None = None,
        profile_lister: Callable[[], list[profile_store.ProfileMeta]] | None = None,
        credits_inspector: CreditsInspector | None = None,
        clock: Callable[[], float] | None = None,
        sleeper: Callable[[float], Awaitable[None]] | None = None,
        jitter_range: Callable[[str | None], tuple[float, float]] | None = None,
        browser_pool: WarmBrowserPool | None = None,
    ) -> None:
        self._settings = settings or get_plus_settings()
        self._store = store or PlusStateStore(self._settings.resolved_state_db_path())
        self._list_profiles = profile_lister or profile_store.list_profiles
        self._inspect = credits_inspector or flow_adapter.inspect_profile_credits
        self._clock = clock or time.time
        self._sleep = sleeper or asyncio.sleep
        self._jitter_range = jitter_range or resolve_jitter_range
        self._browser_pool = browser_pool or get_warm_browser_pool()

        self._lane_locks: dict[str, asyncio.Lock] = {}
        self._busy_profiles: set[str] = set()
        self._submitting_profiles: set[str] = set()
        self._inflight_videos: dict[str, int] = {}
        self._inflight_images: dict[str, int] = {}
        self._reserved_credits: dict[str, int] = {}
        self._egress_active: dict[str, int] = {}
        self._egress_active_profiles: dict[str, dict[str, int]] = {}
        self._egress_pacing_locks: dict[str, asyncio.Lock] = {}
        self._egress_last_submit: dict[str, float] = {}
        self._egress_last_finish: dict[str, float] = {}
        self._egress_last_profile: dict[str, str] = {}
        self._last_snapshot_egress: dict[str, dict[str, Any]] | None = None
        self._used_lanes: set[str] = set()
        self._stagger_lock = asyncio.Lock()
        self._refresh_lock = asyncio.Lock()
        self._last_launch_ts: float = 0.0
        self._state_listeners: list[Callable[[bool], None]] = []

    def _notify_state_changed(self, *, all_waiters: bool = False) -> None:
        for callback in list(self._state_listeners):
            callback(all_waiters)

    @property
    def store(self) -> PlusStateStore:
        return self._store

    @property
    def settings(self) -> PlusSettings:
        return self._settings

    @property
    def browser_pool(self) -> WarmBrowserPool:
        return self._browser_pool

    def now(self) -> float:
        return self._clock()

    def lane_lock(self, profile: str) -> asyncio.Lock:
        return self._lane_locks.setdefault(profile, asyncio.Lock())

    def is_busy(self, profile: str) -> bool:
        return (
            profile in self._busy_profiles
            or profile in self._submitting_profiles
            or self._inflight_videos.get(profile, 0) > 0
            or self._inflight_images.get(profile, 0) > 0
        )

    def inflight_videos(self, profile: str) -> int:
        return self._inflight_videos.get(profile, 0)

    def inflight_images(self, profile: str) -> int:
        return self._inflight_images.get(profile, 0)

    def reserved_credits(self, profile: str) -> int:
        return self._reserved_credits.get(profile, 0)

    def mark_busy(self, profile: str, busy: bool) -> None:
        if busy:
            self._busy_profiles.add(profile)
        else:
            self._busy_profiles.discard(profile)
            self._notify_state_changed()

    def _eligible_profiles(self) -> list[profile_store.ProfileMeta]:
        allow = self._settings.allowlist()
        block = self._settings.blocklist()
        metas = self._list_profiles()
        if allow:
            allow_set = set(allow)
            metas = [m for m in metas if m.name in allow_set]
        return [m for m in metas if m.name not in block]

    def _egress_max_cap(self, egress_key: str, *, eligible_count: int | None = None) -> int:
        if self._settings.max_concurrent_per_egress > 0:
            return self._settings.max_concurrent_per_egress
        if eligible_count is None:
            states = self._store.list_account_states()
            eligible_count = sum(
                1
                for m in self._eligible_profiles()
                if m.cookies_present
                and not bool(states.get(m.name, {}).get("disabled", 0))
                and self.egress_group(m.name, account_state=states.get(m.name, {})) == egress_key
            )
        return max(1, eligible_count)

    def _auto_gear_enabled(self) -> bool:
        return self._settings.speed_mode == "auto"

    def _egress_in_memory_activity(self, egress_key: str) -> float:
        return max(
            self._egress_last_submit.get(egress_key, 0.0),
            self._egress_last_finish.get(egress_key, 0.0),
        )

    def _resolve_egress_cap(
        self,
        egress_key: str,
        *,
        eg_st: dict[str, Any] | None = None,
        eligible_count: int | None = None,
    ) -> int | None:
        if not self._settings.adaptive_concurrency:
            limit = self._settings.max_concurrent_per_egress
            return limit if limit > 0 else None
        state = eg_st if eg_st is not None else self._store.get_egress_state(egress_key)
        max_cap = self._egress_max_cap(egress_key, eligible_count=eligible_count)
        return _compute_egress_cap(
            self._settings,
            state,
            max_cap,
            now=self._clock(),
            last_activity_override=self._egress_in_memory_activity(egress_key),
        )

    def _is_egress_busy(self, egress_key: str, *, cap: int | None = None) -> bool:
        limit = cap if cap is not None else self._resolve_egress_cap(egress_key)
        if limit is None or limit <= 0:
            return False
        if self._egress_active.get(egress_key, 0) >= limit:
            return True
        active_profs = self._egress_active_profiles.get(egress_key)
        return bool(active_profs and len(active_profs) >= limit)

    def can_schedule_profile_now(
        self,
        profile: str,
        egress_key: str,
        kind: JobKind,
        *,
        cap: int | None = None,
    ) -> bool:
        """True if ``profile`` can enter the submit gate right now for ``kind``."""
        if profile in self._submitting_profiles or profile in self._busy_profiles:
            return False
        inflight_v = self._inflight_videos.get(profile, 0)
        inflight_i = self._inflight_images.get(profile, 0)
        if kind == "video":
            if inflight_v >= self._settings.max_inflight_videos_per_profile:
                return False
        elif kind == "image":
            if inflight_i >= self._settings.max_inflight_images_per_profile:
                return False
        elif inflight_v > 0 or inflight_i > 0:
            return False

        limit = cap if cap is not None else self._resolve_egress_cap(egress_key)
        if limit is not None and limit > 0:
            if self._egress_active.get(egress_key, 0) >= limit:
                return False
            active_profs = self._egress_active_profiles.get(egress_key, {})
            if profile not in active_profs and len(active_profs) >= limit:
                return False
        return True

    def reserve_lane(
        self,
        profile: str,
        *,
        kind: JobKind = "image",
        reserve_credits: int = 0,
    ) -> str:
        """Synchronously reserve profile submit gate, inflight slot, egress slot, and budget."""
        egress = self.egress_group(profile)
        self._submitting_profiles.add(profile)
        self._egress_active[egress] = self._egress_active.get(egress, 0) + 1
        if reserve_credits > 0:
            self._reserved_credits[profile] = (
                self._reserved_credits.get(profile, 0) + reserve_credits
            )
        if kind == "video":
            self._inflight_videos[profile] = self._inflight_videos.get(profile, 0) + 1
        elif kind == "image":
            self._inflight_images[profile] = self._inflight_images.get(profile, 0) + 1
        else:
            self._busy_profiles.add(profile)
        per_egress = self._egress_active_profiles.setdefault(egress, {})
        per_egress[profile] = per_egress.get(profile, 0) + 1
        return egress

    def release_submit_gate(self, profile: str, egress_key: str) -> None:
        """Release the submit gate after Flow accepts a pipelined video or image submit."""
        if profile in self._submitting_profiles:
            self._submitting_profiles.discard(profile)
            _decrement_map(self._egress_active, egress_key)
            self._notify_state_changed()

    def release_lane(
        self,
        profile: str,
        egress_key: str,
        *,
        kind: JobKind = "image",
        submit_already_released: bool = False,
        reserved_credits: int = 0,
    ) -> None:
        """Release all remaining reservations (submit gate if still held + inflight slot)."""
        if not submit_already_released:
            self.release_submit_gate(profile, egress_key)
        if reserved_credits > 0:
            _decrement_map(self._reserved_credits, profile, reserved_credits)
        if kind == "video":
            _decrement_map(self._inflight_videos, profile)
        elif kind == "image":
            _decrement_map(self._inflight_images, profile)
        else:
            self._busy_profiles.discard(profile)
        per_egress = self._egress_active_profiles.get(egress_key)
        if per_egress is not None:
            _decrement_map(per_egress, profile)
            if not per_egress:
                self._egress_active_profiles.pop(egress_key, None)
        self._notify_state_changed()

    def note_egress_finished(self, egress_key: str, profile: str) -> None:
        """Record completion timestamp on ``egress_key`` for cross-account spacing."""
        now = self._clock()
        self._egress_last_finish[egress_key] = now
        self._egress_last_profile[egress_key] = profile
        if (
            self._settings.egress_min_interval_s > 0
            or self._settings.image_egress_min_interval_s > 0
        ):
            self._store.note_egress_finish(egress_key, profile, now)

    async def wait_egress_pacing(
        self,
        egress_key: str,
        profile: str,
        *,
        kind: JobKind = "video",
    ) -> float:
        """Enforce adaptive, jittered, kind-aware spacing on ``egress_key``."""
        if not self._auto_gear_enabled() and self._settings.egress_min_interval_s <= 0:
            if kind != "image" or self._settings.image_egress_min_interval_s <= 0:
                return 0.0
        lock = self._egress_pacing_locks.setdefault(egress_key, asyncio.Lock())
        async with lock:
            now = self._clock()
            egress_st = self._store.get_egress_state(egress_key)
            last_submit, last_finish, last_profile = self._egress_timing(egress_key, egress_st)
            gap, switch_gap, backoff, breather, gear_num = self._resolve_pacing_gaps(
                egress_key=egress_key,
                egress_st=egress_st,
                kind=kind,
                now=now,
                last_submit=last_submit,
                last_finish=last_finish,
                videos_since=int(egress_st.get("videos_since_breather") or 0),
            )
            if gap <= 0 and switch_gap <= 0:
                return 0.0
            wait_s = _egress_floor_wait(
                now=now,
                profile=profile,
                last_submit=last_submit,
                last_finish=last_finish,
                last_profile=last_profile,
                gap=gap,
                switch_gap=switch_gap,
                breather=breather,
            )
            # Book the slot in the shared database too, so a CLI run and the MCP server on
            # the same egress keep one cadence (the in-memory timing above is a fast floor).
            slot = self._store.reserve_egress_submit(
                egress_key, earliest=now + wait_s, gap=gap, switch_gap=switch_gap, profile=profile
            )
            wait_s = max(0.0, slot - now)
            if wait_s > 0:
                log.debug(
                    "plus.pool.egress_pacing",
                    egress_group=egress_key,
                    profile=profile,
                    kind=kind,
                    wait_s=round(wait_s, 2),
                    backoff=backoff,
                    gear=gear_num,
                    breather=breather,
                )
                await self._sleep(wait_s)
            if breather:
                self._store.upsert_egress_state(egress_key, videos_since_breather=0)
            self._egress_last_submit[egress_key] = self._clock()
            self._egress_last_profile[egress_key] = profile
            return wait_s

    def _resolve_gear(
        self, egress_key: str, eg_st: dict[str, Any], now: float, *, override: float | None = None
    ) -> ResolvedGearState:
        return resolve_gear_state(
            eg_st,
            now=now,
            last_activity_override=(
                override if override is not None else self._egress_in_memory_activity(egress_key)
            ),
        )

    def _resolve_pacing_gaps(
        self,
        *,
        egress_key: str,
        egress_st: dict[str, Any],
        kind: JobKind,
        now: float,
        last_submit: float,
        last_finish: float,
        videos_since: int,
    ) -> tuple[float, float, float, bool, int | None]:
        s = self._settings
        breather = (
            kind in ("video", "extend")
            and s.egress_breather_every > 0
            and s.egress_breather_s > 0
            and videos_since >= s.egress_breather_every
        )
        if self._auto_gear_enabled():
            base_gap, switch_gap, breather_s, jitter_ratio, gear = self._auto_gap_params(
                egress_key, egress_st, kind, now, max(last_submit, last_finish)
            )
            backoff = 1.0
        else:
            base_gap = s.image_egress_min_interval_s if kind == "image" else s.egress_min_interval_s
            switch_gap, breather_s, jitter_ratio, gear = (
                s.egress_min_interval_s,
                s.egress_breather_s,
                s.egress_jitter_ratio,
                None,
            )
            backoff = self._decay_idle_backoff(
                egress_key, egress_st, now, _backoff_multiplier(egress_st), last_submit, last_finish
            )
        scale = backoff * _jitter_factor(jitter_ratio)
        eff_gap = max(base_gap * scale, breather_s * scale) if breather else base_gap * scale
        return eff_gap, max(base_gap, switch_gap) * scale, backoff, breather, gear

    def _auto_gap_params(
        self, egress_key: str, egress_st: dict[str, Any], kind: JobKind, now: float, override: float
    ) -> tuple[float, float, float, float, int]:
        resolved = self._resolve_gear(egress_key, egress_st, now, override=override)
        if resolved.warmed_up:
            resolved = self._persist_gear_warmup(egress_key, now=now, override=override)
        spec = resolved.spec
        if kind == "image":
            off = self._settings.image_egress_min_interval_s <= 0
            base_gap, switch_gap = (
                (0.0, 0.0) if off else (spec.image_gap_s, spec.image_switch_gap_s)
            )
        else:
            off = self._settings.egress_min_interval_s <= 0
            base_gap, switch_gap = (
                (0.0, 0.0) if off else (spec.video_gap_s, spec.video_switch_gap_s)
            )
        jitter = 0.0 if self._settings.egress_jitter_ratio <= 0 else spec.jitter_ratio
        return base_gap, switch_gap, spec.breather_s, jitter, spec.gear

    def _persist_gear_warmup(
        self, egress_key: str, *, now: float, override: float
    ) -> ResolvedGearState:
        def _compute(eg_st: dict[str, Any]) -> tuple[ResolvedGearState, dict[str, Any]]:
            fresh = resolve_gear_state(eg_st, now=now, last_activity_override=override)
            if not fresh.warmed_up:
                return fresh, {}
            return fresh, _gear_patch_fields(fresh.spec.gear, 0, fresh.recent_wafs, fresh.reason)

        return self._store.apply_egress_update_tx(egress_key, _compute)

    def _egress_timing(
        self, egress_key: str, state: dict[str, Any]
    ) -> tuple[float, float, str | None]:
        last_submit = self._egress_last_submit.get(egress_key, 0.0)
        last_finish = self._egress_last_finish.get(egress_key, 0.0)
        last_profile = self._egress_last_profile.get(egress_key)
        if last_profile is None:
            stored_ts = state.get("last_used_at")
            if isinstance(stored_ts, (int, float)) and stored_ts > last_finish:
                last_finish = float(stored_ts)
            stored_profile = state.get("last_profile")
            if isinstance(stored_profile, str) and stored_profile:
                last_profile = stored_profile
        return last_submit, last_finish, last_profile

    def _decay_idle_backoff(
        self,
        egress_key: str,
        state: dict[str, Any],
        now: float,
        backoff: float,
        last_submit: float,
        last_finish: float,
    ) -> float:
        stored_ts = state.get("last_used_at")
        last_activity = max(
            last_submit,
            last_finish,
            float(stored_ts) if isinstance(stored_ts, (int, float)) else 0.0,
        )
        decay_unit_s = max(self._settings.egress_waf_cooldown_s, 180.0)
        if backoff <= 1.0 or last_activity <= 0.0 or (now - last_activity) < decay_unit_s:
            return backoff
        quiet_windows = int((now - last_activity) // decay_unit_s)
        decayed = (
            1.0
            if quiet_windows >= 3
            else max(1.0, round(1.0 + (backoff - 1.0) * (0.5**quiet_windows), 2))
        )
        if decayed < backoff:
            self._store.upsert_egress_state(
                egress_key, backoff_multiplier=decayed, consecutive_successes=0
            )
        return decayed

    async def wait_stagger(self) -> float:
        """Stagger browser launches across profiles to avoid Windows focus theft."""
        gap = self._settings.stagger_seconds
        if gap <= 0:
            return 0.0
        async with self._stagger_lock:
            now = self._clock()
            wait_s = max(0.0, gap - (now - self._last_launch_ts)) if self._last_launch_ts else 0.0
            if wait_s > 0:
                await self._sleep(wait_s)
            self._last_launch_ts = self._clock()
            return wait_s

    async def wait_lane_jitter(self, profile: str) -> float:
        """Pause between consecutive submits on one profile, as upstream batches do."""
        if profile not in self._used_lanes:
            self._used_lanes.add(profile)
            return 0.0
        low, high = self._jitter_range(None)
        delay = random.uniform(low, high)  # noqa: S311 — pacing, not crypto
        if delay > 0:
            await self._sleep(delay)
        return delay


class AccountPoolScheduler(_LaneScheduler):
    """Coordinates profile health, account selection, and job outcome bookkeeping."""

    def add_state_listener(self, callback: Callable[[bool], None]) -> None:
        """Register a synchronous callback invoked when lane or account availability changes."""
        self._state_listeners.append(callback)

    def snapshot_health(self) -> list[AccountHealth]:
        """Return cached account health without triggering network or browser calls."""
        now = self._clock()
        states = self._store.list_account_states()
        egress_states = self._store.list_egress_states()
        self._last_snapshot_egress = egress_states
        resolved_routes: list[
            tuple[profile_store.ProfileMeta, dict[str, Any], str | None, str]
        ] = []
        egress_counts: dict[str, int] = {}
        for meta in self._eligible_profiles():
            st = states.get(meta.name, {})
            proxy = self.resolve_profile_proxy(meta.name, account_state=st)
            egress = proxy or "direct"
            resolved_routes.append((meta, st, proxy, egress))
            if meta.cookies_present and not bool(st.get("disabled", 0)):
                egress_counts[egress] = egress_counts.get(egress, 0) + 1
        return [
            self._build_account_health(
                meta, st, proxy, egress, egress_states.get(egress, {}), egress_counts, now
            )
            for meta, st, proxy, egress in resolved_routes
        ]

    def _build_account_health(
        self,
        meta: profile_store.ProfileMeta,
        st: dict[str, Any],
        proxy: str | None,
        egress: str,
        eg_st: dict[str, Any],
        egress_counts: Mapping[str, int],
        now: float,
    ) -> AccountHealth:
        cd_until = _opt_float(st.get("cooldown_until"))
        eg_cd_until = _opt_float(eg_st.get("cooldown_until"))
        disabled = bool(st.get("disabled", 0))
        eg_cap = _compute_egress_cap(
            self._settings,
            eg_st,
            egress_counts.get(egress, 0),
            now=now,
            last_activity_override=self._egress_in_memory_activity(egress),
        )
        sticky_proj, sticky_uses = self._active_sticky_project(st, now)
        checked_ts = _opt_float(st.get("credits_checked_at"))
        ttl = self._settings.credit_cache_ttl_s
        return AccountHealth(
            profile=meta.name,
            email=meta.google_account,
            is_default=meta.is_default,
            cookies_present=meta.cookies_present,
            credits=st.get("credits"),
            credits_checked_at=checked_ts,
            busy=self.is_busy(meta.name),
            cooldown_until=cd_until,
            cooldown_reason=st.get("cooldown_reason"),
            last_error=st.get("last_error"),
            last_used_at=st.get("last_used_at"),
            healthy=(
                meta.cookies_present
                and not disabled
                and (cd_until is None or cd_until <= now)
                and (eg_cd_until is None or eg_cd_until <= now)
            ),
            disabled=disabled,
            proxy=proxy,
            egress_group=egress,
            egress_busy=self._is_egress_busy(egress, cap=eg_cap),
            egress_current_cap=eg_cap,
            egress_cooldown_until=eg_cd_until,
            egress_cooldown_reason=eg_st.get("cooldown_reason"),
            sticky_project_id=sticky_proj,
            sticky_project_uses=sticky_uses,
            inflight_videos=self.inflight_videos(meta.name),
            inflight_images=self.inflight_images(meta.name),
            credits_attempt_at=_opt_float(st.get("credits_attempt_at")),
            credits_stale=ttl > 0 and (checked_ts is None or (now - checked_ts) >= ttl),
            reserved_credits=self.reserved_credits(meta.name),
            capability_cooldowns=parse_capability_cooldowns(
                st.get("capability_cooldowns_json"), now=now
            ),
            about_streak=int(st.get("about_streak") or 0),
        )

    async def refresh_credits(self, *, force: bool = False, renew: bool = False) -> dict[str, Any]:
        """Refresh idle profiles' balances concurrently and update the local cache."""
        async with self._refresh_lock:
            now = self._clock()
            if not force and self._cache_fresh(now):
                return self.health_report()
            targets = self._refresh_targets(force=force, now=now)
            if targets:
                await asyncio.gather(*(self._refresh_one(name, renew=renew) for name in targets))
        self._notify_state_changed(all_waiters=True)
        return self.health_report()

    def _refresh_targets(self, *, force: bool, now: float) -> list[str]:
        if force:
            return [
                m.name
                for m in self._eligible_profiles()
                if m.cookies_present and not self.is_busy(m.name)
            ]
        ttl = self._settings.credit_cache_ttl_s
        retry_floor = min(ttl, 60.0) if ttl > 0 else 0.0
        return [
            h.profile
            for h in self.snapshot_health()
            if h.cookies_present
            and not h.disabled
            and not h.busy
            and (ttl <= 0 or h.credits_checked_at is None or (now - h.credits_checked_at) >= ttl)
            and not (
                h.cooldown_until is not None
                and h.cooldown_until > now
                and h.credits_attempt_at is not None
                and (now - h.credits_attempt_at) < retry_floor
            )
        ]

    async def _refresh_one(self, name: str, *, renew: bool) -> None:
        proxy = self.resolve_profile_proxy(name)
        async with self.lane_lock(name):
            self.mark_busy(name, True)
            try:
                await self._browser_pool.evict(name)
                if self._inspect is flow_adapter.inspect_profile_credits:
                    reply = await self._inspect(name, refresh=renew, proxy=proxy)
                else:
                    reply = await self._inspect(name, refresh=renew)
            except SecurityError:
                raise
            except (ProfileLockedError, NetworkError) as exc:
                self._store.upsert_account_state(name, last_error=f"{type(exc).__name__}")
                return
            except Exception as exc:
                self._cool_down_after_read_failure(name, exc)
                return
            finally:
                self.mark_busy(name, False)
        # A balance read proves credits, not the WAF score, rate limit, or editor /about state.
        # Only an explicit session renewal may clear a soft auth_required cooldown; repeated
        # /about escalations (manual_verification_required) stay blocked until cleared.
        reason = self._store.get_account_state(name).get("cooldown_reason")
        clear_cd = reason in _COOLDOWNS_A_READ_CLEARS or (renew and reason == "auth_required")
        now = self._clock()
        self._store.upsert_account_state(
            name,
            credits=int(reply["credits"]),
            credits_checked_at=now,
            credits_attempt_at=now,
            last_error="",
            clear_cooldown=clear_cd,
        )

    def _cool_down_after_read_failure(self, name: str, exc: Exception) -> None:
        if isinstance(exc, RateLimitError):
            cooldown_s, reason = self._settings.rate_limit_cooldown_s, "rate_limited"
        elif isinstance(exc, (AuthExpiredError, FlowAccessUnavailableError)):
            cooldown_s, reason = self._settings.auth_error_cooldown_s, "auth_required"
        else:
            cooldown_s, reason = self._settings.transient_cooldown_s, "credits_read_failed"
        now = self._clock()
        # Record the attempt timestamp only: preserving credits_checked_at ensures stale
        # balances stay visibly stale and are never mistaken for freshly confirmed credits.
        self._store.upsert_account_state(
            name,
            credits_attempt_at=now,
            cooldown_until=now + cooldown_s,
            cooldown_reason=reason,
            last_error=f"{type(exc).__name__}: {exc}",
        )

    def _cache_fresh(self, now: float) -> bool:
        ttl = self._settings.credit_cache_ttl_s
        if ttl <= 0:
            return False
        health = [h for h in self.snapshot_health() if h.cookies_present and not h.disabled]
        return bool(health) and all(
            h.credits_checked_at is not None and (now - h.credits_checked_at) < ttl for h in health
        )

    def health_report(self, *, compact: bool = False) -> dict[str, Any]:
        now, s = self._clock(), self._settings
        self._last_snapshot_egress = None
        accounts = self.snapshot_health()
        egress_states = (
            self._last_snapshot_egress
            if self._last_snapshot_egress is not None
            else self._store.list_egress_states()
        )
        healthy = [a for a in accounts if a.healthy]
        known = [a.credits for a in accounts if a.credits is not None and not a.disabled]
        usable = [
            max(0, a.credits - a.reserved_credits)
            for a in healthy
            if a.credits is not None and not a.credits_stale
        ]
        base: dict[str, Any] = {
            "status": "ok" if healthy else "degraded",
            "total_profiles": len(accounts),
            "healthy_profiles": len(healthy),
            "busy_profiles": sum(1 for a in accounts if a.busy),
            "total_credits": sum(known) if known else None,
            "usable_credits": sum(usable) if usable else None,
            "recommended_image_profile": self.pick_profile(
                "image", accounts=accounts, egress_states=egress_states
            ),
            "recommended_video_profile": self.pick_profile(
                "video", accounts=accounts, egress_states=egress_states
            ),
            "warm_browsers": self._browser_pool.warm_profiles(),
        }
        if compact:
            return {**base, "profiles": [_compact_profile_dict(a, now) for a in accounts]}
        disabled_cached = [a.credits for a in accounts if a.disabled and a.credits is not None]
        egress_summary = self._build_egress_summary(accounts, egress_states, now)
        hint = (
            {
                "scheduling_hint": (
                    "All profiles share one IP. Omit `profile` to let the pool prefer "
                    "the last-used eligible account, use other free lanes, and observe "
                    "the shared pacing and cooldown."
                )
            }
            if len(egress_summary) == 1 and len(accounts) > 1 and s.sticky_profile_per_egress
            else {}
        )
        return {
            **base,
            "disabled_cached_credits": sum(disabled_cached) if disabled_cached else 0,
            "egress_groups": list(egress_summary.values()),
            "risk_windows": query_risk_windows(self._store.db_path),
            **{k: getattr(s, k) for k in _HEALTH_SETTING_KEYS},
            **hint,
            "profiles": [a.to_dict(now=now) for a in accounts],
        }

    def _build_egress_summary(
        self,
        accounts: Sequence[AccountHealth],
        egress_states: dict[str, dict[str, Any]],
        now: float,
    ) -> dict[str, dict[str, Any]]:
        summary: dict[str, dict[str, Any]] = {}
        for acc in accounts:
            eg = acc.egress_group
            if eg not in summary:
                cd_until = acc.egress_cooldown_until
                rem = round(cd_until - now, 1) if cd_until is not None and cd_until > now else 0.0
                eg_st = egress_states.get(eg, {})
                raw_mult = eg_st.get("backoff_multiplier")
                sticky = self._egress_last_profile.get(eg) or eg_st.get("last_profile")
                summary[eg] = {
                    "egress_group": eg,
                    "profiles": [],
                    "sticky_profile": sticky if self._settings.sticky_profile_per_egress else None,
                    "active": self._egress_active.get(eg, 0),
                    "inflight": sum(self._egress_active_profiles.get(eg, {}).values()),
                    "busy": acc.egress_busy,
                    "current_cap": acc.egress_current_cap,
                    "backoff_multiplier": (
                        round(float(raw_mult), 2) if isinstance(raw_mult, (int, float)) else 1.0
                    ),
                    "cooldown_remaining_s": rem,
                    "cooldown_reason": acc.egress_cooldown_reason if rem > 0 else None,
                    **self._gear_summary_fields(eg, eg_st, now),
                }
            summary[eg]["profiles"].append(acc.profile)
        return summary

    def _gear_summary_fields(
        self, egress_key: str, eg_st: dict[str, Any], now: float
    ) -> dict[str, Any]:
        s = self._settings
        if not self._auto_gear_enabled():
            return {
                "speed_mode": s.speed_mode,
                "gear": None,
                "gear_label": None,
                "next_upshift_in": None,
                "recent_wafs_5m": 0,
                "gear_reason": None,
            }
        resolved = self._resolve_gear(egress_key, eg_st, now)
        spec = resolved.spec
        img_off, vid_off = s.image_egress_min_interval_s <= 0, s.egress_min_interval_s <= 0
        return {
            "speed_mode": s.speed_mode,
            "gear": spec.gear,
            "gear_name": spec.name,
            "gear_label": spec.label,
            "gear_cli_tag": spec.cli_tag,
            "image_gap_s": 0.0 if img_off else spec.image_gap_s,
            "image_switch_gap_s": 0.0 if img_off else spec.image_switch_gap_s,
            "video_gap_s": 0.0 if vid_off else spec.video_gap_s,
            "video_switch_gap_s": 0.0 if vid_off else spec.video_switch_gap_s,
            "next_upshift_in": resolved.next_upshift_in,
            "recent_wafs_5m": len(resolved.recent_wafs),
            "gear_reason": resolved.reason,
        }

    def clear_sticky_project(self, profile: str | None = None) -> int:
        """Clear cached sticky Flow project for one profile or all profiles."""
        if profile is None or profile == "*":
            return self._store.clear_all_sticky_projects()
        name = self._validate_profile_name(profile, allow_stored=True)
        self._store.upsert_account_state(name, clear_sticky_project=True)
        return 1

    def clear_cooldown(self, profile: str | None = None) -> int:
        """Clear cooldown state for one profile (and its egress group) or every stored profile."""
        if profile is None or profile == "*":
            cleared = self._store.clear_all_cooldowns()
            self._notify_state_changed()
            return cleared
        name = self._validate_profile_name(profile, allow_stored=True)
        egress = self.egress_group(name)
        self._store.upsert_account_state(
            name,
            clear_cooldown=True,
            clear_capability_cooldowns=True,
            about_streak=0,
            last_error="",
        )
        self._store.upsert_egress_state(
            egress,
            clear_cooldown=True,
            backoff_multiplier=1.0,
            consecutive_successes=0,
            clear_current_cap=True,
            adaptive_clean_successes=0,
            clear_gear=True,
        )
        self._notify_state_changed()
        return 1

    async def set_proxy(self, profile: str, proxy: str) -> str:
        """Validate and persist a per-profile proxy, evicting any warm browser on the old route."""
        name = self._validate_profile_name(profile)
        normalized = validate_browser_proxy_url(proxy)
        if normalized is None:
            raise ValueError("proxy must be a non-empty scheme://host:port URL")
        self._store.upsert_account_state(name, proxy=normalized)
        await self._browser_pool.evict(name)
        return normalized

    async def clear_proxy(self, profile: str | None = None) -> int:
        """Clear per-profile proxy override for one profile or all profiles."""
        if profile is None or profile == "*":
            cleared = self._store.clear_all_proxies()
            await self._browser_pool.close_all()
            return cleared
        name = self._validate_profile_name(profile, allow_stored=True)
        self._store.upsert_account_state(name, clear_proxy=True)
        await self._browser_pool.evict(name)
        return 1

    def set_disabled(self, profile: str, *, disabled: bool) -> None:
        """Persist a manual disable/enable toggle for ``profile``."""
        name = self._validate_profile_name(profile)
        self._store.upsert_account_state(name, disabled=disabled)
        self._notify_state_changed(all_waiters=disabled)

    async def set_active_profiles(self, profiles: Sequence[str]) -> dict[str, list[str]]:
        """Atomically enable ``profiles`` and disable all others in one DB transaction."""
        cleaned = list(dict.fromkeys(p.strip() for p in profiles if p and p.strip()))
        if not cleaned:
            raise ValueError("set-active requires at least one profile name")
        known = {meta.name for meta in self._list_profiles()}
        if known:
            unknown = [p for p in cleaned if p not in known]
            if unknown:
                raise ValueError(
                    f"Unknown profile(s): {', '.join(unknown)} "
                    f"(available: {', '.join(sorted(known))})"
                )
        enabled, disabled = self._store.set_active_profiles(cleaned, known)
        for name in disabled:
            await self._browser_pool.evict(name)
        self._notify_state_changed(all_waiters=True)
        return {"enabled": enabled, "disabled": disabled}

    async def renew_profile(self, profile: str) -> dict[str, Any]:
        """Headlessly renew one profile's session and refresh its credit balance."""
        return await self._refresh_profile_impl(profile, renew=True)

    async def refresh_profile(self, profile: str) -> dict[str, Any]:
        """Refresh one profile's credit balance without renewing its session."""
        return await self._refresh_profile_impl(profile, renew=False)

    async def _refresh_profile_impl(self, profile: str, *, renew: bool) -> dict[str, Any]:
        name = self._validate_profile_name(profile)
        await self._refresh_one(name, renew=renew)
        now = self._clock()
        match = next((a for a in self.snapshot_health() if a.profile == name), None)
        return match.to_dict(now=now) if match is not None else {"profile": name, "healthy": False}

    async def close_warm_browsers(self, profile: str | None = None) -> int:
        """Close warm Chrome windows for one profile or all profiles."""
        if profile is None or profile == "*":
            return await self._browser_pool.close_all()
        return 1 if await self._browser_pool.evict(profile) else 0

    def prune_stale_accounts(self) -> list[str]:
        """Remove ``plus_state.db`` rows whose profile directories no longer exist on disk."""
        return self._store.prune_account_states({meta.name for meta in self._list_profiles()})

    async def sync_accounts(
        self,
        *,
        from_homes: Sequence[str | Path] | None = None,
        overwrite_newer: bool = False,
        prune_state: bool = True,
        refresh: bool = True,
        renew: bool = False,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        """Synchronize logged-in accounts from legacy/other homes and align pool state."""
        from gflow_cli.plus.pool.sync import sync_accounts_into_pool

        return await sync_accounts_into_pool(
            self,
            from_homes=from_homes,
            overwrite_newer=overwrite_newer,
            prune_state=prune_state,
            refresh=refresh,
            renew=renew,
            dry_run=dry_run,
        )

    def pick_profile(
        self,
        kind: JobKind,
        *,
        preferred: str | None = None,
        exclude: frozenset[str] = frozenset(),
        required_credits: int | None = None,
        required_capabilities: frozenset[str] = frozenset(),
        allow_busy: bool = False,
        pin_preferred: bool = False,
        accounts: Sequence[AccountHealth] | None = None,
        egress_states: Mapping[str, dict[str, Any]] | None = None,
    ) -> str | None:
        """Select the best eligible profile for a job using :func:`evaluate_node`."""
        now = self._clock()
        if accounts is None:
            self._last_snapshot_egress = None
            snapshot = self.snapshot_health()
            resolved_egress: Mapping[str, dict[str, Any]] | None = (
                self._last_snapshot_egress if egress_states is None else egress_states
            )
        else:
            snapshot, resolved_egress = accounts, egress_states
        candidates = [
            acc
            for acc in snapshot
            if evaluate_node(
                self,
                acc,
                kind=kind,
                preferred=preferred,
                exclude=exclude,
                required_credits=required_credits,
                required_capabilities=required_capabilities,
                pin_preferred=pin_preferred,
                now=now,
                allow_busy=allow_busy,
            ).eligible
        ]
        if not candidates:
            return None
        if preferred and any(a.profile == preferred for a in candidates):
            return preferred
        if pin_preferred:
            return None
        return self._rank_candidates(candidates, kind=kind, egress_states=resolved_egress)

    def _rank_candidates(
        self,
        candidates: list[AccountHealth],
        *,
        kind: JobKind,
        egress_states: Mapping[str, dict[str, Any]] | None,
    ) -> str:
        sticky_egress = _resolve_sticky_egress(
            enabled=self._settings.sticky_profile_per_egress,
            candidates=candidates,
            egress_states=egress_states,
            in_memory=self._egress_last_profile,
            store=self._store,
        )

        def _sticky_rank(acc: AccountHealth) -> int:
            if not self._settings.sticky_profile_per_egress:
                return 0
            sticky = self._egress_last_profile.get(acc.egress_group) or sticky_egress.get(
                acc.egress_group, {}
            ).get("last_profile")
            return 1 if not sticky else (0 if acc.profile == sticky else 2)

        def _sort_key(a: AccountHealth) -> tuple[Any, ...]:
            ready = (
                0
                if self.can_schedule_profile_now(
                    a.profile, a.egress_group, kind, cap=a.egress_current_cap
                )
                else 1
            )
            if kind in ("video", "extend"):
                avail = max(0, a.credits - a.reserved_credits) if a.credits is not None else -1
                return (ready, _sticky_rank(a), -avail, a.last_used_at or 0.0)
            return (ready, _sticky_rank(a), a.last_used_at or 0.0)

        candidates.sort(key=_sort_key)
        return candidates[0].profile

    def lane_cooldown_wait(
        self,
        kind: JobKind,
        *,
        preferred: str | None,
        exclude: frozenset[str],
        required_credits: int | None,
        required_capabilities: frozenset[str] = frozenset(),
        pin_preferred: bool,
        accounts: Sequence[AccountHealth] | None = None,
    ) -> float | None:
        """Seconds until the first otherwise eligible account and egress can run."""
        snapshot = accounts if accounts is not None else self.snapshot_health()
        wait_s, _ = evaluate_wait_state(
            self,
            snapshot,
            kind=kind,
            preferred=preferred,
            exclude=exclude,
            required_credits=required_credits,
            required_capabilities=required_capabilities,
            pin_preferred=pin_preferred,
        )
        return wait_s

    def record_attempt(
        self,
        profile: str,
        outcome: ExecutionOutcome,
        *,
        kind: JobKind = "image",
        capabilities: frozenset[str] = frozenset(),
    ) -> FailoverDecision:
        """Update account/egress cooldown, AIMD backoff, sticky project, and local credits."""
        now = self._clock()
        egress = self.egress_group(profile)
        if outcome.status == "succeeded":
            self._record_success(profile, outcome, kind, now, egress, capabilities=capabilities)
            self._notify_state_changed()
            return FailoverDecision(retry_other_profile=False, cooldown_s=0.0, cooldown_reason=None)

        decision = self._record_failure_account_state(
            profile, outcome, classify_failover(outcome, self._settings), now
        )
        new_mult = self._store.apply_egress_update_tx(
            egress,
            lambda eg_st: self._compute_failure_egress_update(
                egress=egress, eg_st=eg_st, decision=decision, now=now
            ),
        )
        log.info(
            "plus.pool.attempt_failed",
            profile=profile,
            egress_group=egress,
            error_type=outcome.error_type,
            charged=outcome.charged,
            retry_other=decision.retry_other_profile,
            cooldown_s=decision.cooldown_s,
            cooldown_reason=decision.cooldown_reason,
            capability=decision.capability,
            backoff_multiplier=new_mult,
        )
        self._notify_state_changed(all_waiters=decision.cooldown_reason in AUTH_BLOCK_REASONS)
        return decision

    def _record_failure_account_state(
        self,
        profile: str,
        outcome: ExecutionOutcome,
        decision: FailoverDecision,
        now: float,
    ) -> FailoverDecision:
        err_msg = outcome.error_detail or outcome.error_type or outcome.status
        err_text = err_msg.lower()
        clear_proj = has_http_status(err_text, 404) or _has_any(err_text, _CLEAR_PROJECT_TOKENS)
        if decision.capability is not None:
            cur_caps = self._store.get_account_state(profile).get("capability_cooldowns_json")
            updated_caps = merge_capability_cooldown(
                cur_caps,
                capability=decision.capability,
                until=now + max(0.0, decision.cooldown_s),
                reason=decision.cooldown_reason or "capability_cooldown",
                now=now,
            )
            self._store.upsert_account_state(
                profile,
                capability_cooldowns_json=updated_caps,
                last_error=err_msg,
                last_used_at=now,
                clear_sticky_project=clear_proj,
            )
            return decision
        cd_reason, cd_s, new_streak = decision.cooldown_reason, decision.cooldown_s, None
        if cd_reason == "auth_required":
            new_streak = int(self._store.get_account_state(profile).get("about_streak") or 0) + 1
            if new_streak >= self._settings.about_escalation_threshold:
                cd_reason = "manual_verification_required"
                cd_s = max(cd_s, self._settings.manual_verification_cooldown_s)
        self._store.upsert_account_state(
            profile,
            credits=0 if decision.mark_credits_zero else None,
            cooldown_until=(now + cd_s) if cd_s > 0 else None,
            cooldown_reason=cd_reason,
            about_streak=new_streak,
            last_error=err_msg,
            last_used_at=now,
            clear_sticky_project=clear_proj,
        )
        return replace(decision, cooldown_s=cd_s, cooldown_reason=cd_reason)

    def _compute_failure_egress_update(
        self,
        *,
        egress: str,
        eg_st: dict[str, Any],
        decision: FailoverDecision,
        now: float,
    ) -> tuple[float, dict[str, Any]]:
        cur_mult = _backoff_multiplier(eg_st)
        if self._auto_gear_enabled():
            return cur_mult, self._auto_failure_updates(egress, eg_st, decision, now)
        return self._manual_failure_updates(
            egress, eg_st, decision, now, cur_mult, int(eg_st.get("consecutive_successes") or 0)
        )

    def _auto_failure_updates(
        self, egress: str, eg_st: dict[str, Any], decision: FailoverDecision, now: float
    ) -> dict[str, Any]:
        override = self._egress_in_memory_activity(egress)
        if decision.cooldown_reason == "waf_unusual_activity":
            trans = transition_on_waf(
                eg_st,
                now=now,
                egress_waf_cooldown_cap_s=self._settings.egress_waf_cooldown_s,
                last_activity_override=override,
            )
            cd_until = (now + trans.egress_cooldown_s) if trans.egress_cooldown_s > 0 else None
            return {
                "cooldown_until": cd_until,
                "cooldown_reason": "egress_waf_unusual_activity" if cd_until else None,
                "last_used_at": now,
                **_gear_transition_fields(trans),
            }
        if decision.cooldown_reason == "rate_limited":
            trans = transition_on_rate_limit(eg_st, now=now, last_activity_override=override)
            return {"last_used_at": now, **_gear_transition_fields(trans)}
        return {"last_used_at": now}

    def _manual_failure_updates(
        self,
        egress: str,
        eg_st: dict[str, Any],
        decision: FailoverDecision,
        now: float,
        cur_mult: float,
        cur_streak: int,
    ) -> tuple[float, dict[str, Any]]:
        is_waf = decision.cooldown_reason == "waf_unusual_activity"
        is_waf_or_rate = is_waf or decision.cooldown_reason == "rate_limited"
        new_mult = min(4.0, round(cur_mult * 1.8, 2)) if is_waf_or_rate else cur_mult
        new_cap = (
            max(1, (self._resolve_egress_cap(egress, eg_st=eg_st) or 1) - 1)
            if (is_waf and self._settings.adaptive_concurrency)
            else None
        )
        updates: dict[str, Any] = {
            "last_used_at": now,
            "backoff_multiplier": new_mult,
            "consecutive_successes": 0 if is_waf_or_rate else cur_streak,
            "current_cap": new_cap,
            "adaptive_clean_successes": 0 if new_cap is not None else None,
        }
        if is_waf and self._settings.egress_waf_cooldown_s > 0:
            updates["cooldown_until"] = now + self._settings.egress_waf_cooldown_s
            updates["cooldown_reason"] = "egress_waf_unusual_activity"
        return new_mult, updates

    def _record_success(
        self,
        profile: str,
        outcome: ExecutionOutcome,
        kind: JobKind,
        now: float,
        egress: str,
        *,
        capabilities: frozenset[str] = frozenset(),
    ) -> None:
        deduct = (
            (
                outcome.quoted_credits
                if outcome.quoted_credits is not None
                else self._settings.min_video_credits
            )
            if (kind in ("video", "extend") and not outcome.skipped_existing)
            else None
        )
        self._store.apply_account_success_tx(
            profile,
            now=now,
            deduct_credits=deduct,
            sticky_project_id=(
                outcome.project_id
                if (self._settings.sticky_project and outcome.project_id)
                else None
            ),
            skipped_existing=outcome.skipped_existing,
            clear_capability=(
                CAPABILITY_UPLOAD
                if (CAPABILITY_UPLOAD in capabilities and not outcome.skipped_existing)
                else None
            ),
        )
        self._store.apply_egress_update_tx(
            egress,
            lambda eg_st: (
                None,
                self._success_egress_updates(profile, outcome, kind, now, egress, eg_st),
            ),
        )
        self._egress_last_profile[egress] = profile

    def _success_egress_updates(
        self,
        profile: str,
        outcome: ExecutionOutcome,
        kind: JobKind,
        now: float,
        egress: str,
        eg_st: dict[str, Any],
    ) -> dict[str, Any]:
        base = {
            "last_used_at": now,
            "last_profile": profile,
            "videos_since_breather": int(eg_st.get("videos_since_breather") or 0)
            + (1 if kind in ("video", "extend") else 0),
            "clear_cooldown": (eg_st.get("cooldown_until") or 0) <= now,
        }
        if self._auto_gear_enabled():
            trans = transition_on_success(
                eg_st,
                now=now,
                skipped_existing=outcome.skipped_existing,
                last_activity_override=self._egress_in_memory_activity(egress),
            )
            return {**base, **_gear_transition_fields(trans)}
        cur_mult = _backoff_multiplier(eg_st)
        new_streak = int(eg_st.get("consecutive_successes") or 0) + 1
        new_mult = cur_mult
        if cur_mult > 1.0 and new_streak >= 5:
            new_mult, new_streak = max(1.0, round(cur_mult * 0.8, 2)), 0
        new_cap, new_clean = (
            self._next_adaptive_success_cap(egress, eg_st)
            if (self._settings.adaptive_concurrency and not outcome.skipped_existing)
            else (None, None)
        )
        return {
            **base,
            "backoff_multiplier": new_mult,
            "consecutive_successes": new_streak,
            "current_cap": new_cap,
            "adaptive_clean_successes": new_clean,
        }

    def _next_adaptive_success_cap(self, egress: str, eg_st: dict[str, Any]) -> tuple[int, int]:
        clean = int(eg_st.get("adaptive_clean_successes") or 0) + 1
        stored = eg_st.get("current_cap")
        if (
            isinstance(stored, int)
            and stored >= 1
            and clean < self._settings.adaptive_step_up_after
        ):
            return stored, clean
        max_cap = self._egress_max_cap(egress)
        cur_cap = _compute_egress_cap(self._settings, eg_st, max_cap) or 1
        if clean >= self._settings.adaptive_step_up_after:
            return min(max_cap, cur_cap + 1), 0
        return cur_cap, clean


def _needed_credits(settings: PlusSettings, kind: JobKind, required_credits: int | None) -> int:
    if kind in ("video", "extend"):
        return max(settings.min_video_credits, required_credits or 0)
    if kind == "upscale" and required_credits and required_credits > 0:
        return required_credits
    return 0


def _evaluate_hard_block(
    account: AccountHealth,
    *,
    preferred: str | None,
    exclude: frozenset[str],
    pin_preferred: bool,
    now: float,
) -> NodeEvaluation | None:
    if account.profile in exclude or (pin_preferred and account.profile != preferred):
        return NodeEvaluation(eligible=False, reason="filtered")
    if account.disabled:
        return NodeEvaluation(eligible=False, reason="manually_disabled", recoverable_hold=True)
    if not account.cookies_present:
        return NodeEvaluation(eligible=False, reason="no_cookies", recoverable_hold=True)
    if account.cooldown_reason in AUTH_BLOCK_REASONS and (account.cooldown_until or 0.0) > now:
        return NodeEvaluation(eligible=False, reason=account.cooldown_reason, recoverable_hold=True)
    return None


def evaluate_node(
    scheduler: AccountPoolScheduler,
    account: AccountHealth,
    *,
    kind: JobKind,
    preferred: str | None = None,
    exclude: frozenset[str] = frozenset(),
    required_credits: int | None = None,
    required_capabilities: frozenset[str] = frozenset(),
    pin_preferred: bool = False,
    now: float | None = None,
    allow_busy: bool = False,
) -> NodeEvaluation:
    """Single source of truth for account eligibility across pick, wait, and probe paths."""
    ts = now if now is not None else scheduler.now()
    if (
        blocked := _evaluate_hard_block(
            account, preferred=preferred, exclude=exclude, pin_preferred=pin_preferred, now=ts
        )
    ) is not None:
        return blocked
    needed = _needed_credits(scheduler.settings, kind, required_credits)
    if needed > 0 and account.credits is not None and account.credits < needed:
        return NodeEvaluation(eligible=False, reason="insufficient_credits")
    max_cd = max(
        account.cooldown_until or 0.0,
        account.egress_cooldown_until or 0.0,
        _max_capability_cooldown(account, required_capabilities, ts),
    )
    if max_cd > ts:
        return NodeEvaluation(eligible=False, reason="cooldown", retry_at=max_cd)
    if not account.healthy:
        return NodeEvaluation(eligible=False, reason="unhealthy")
    if needed > 0 and account.credits is not None:
        reserved = max(account.reserved_credits, scheduler.reserved_credits(account.profile))
        if max(0, account.credits - reserved) < needed:
            return NodeEvaluation(eligible=False, reason="credits_reserved", retry_at=ts)
    if not allow_busy and not scheduler.can_schedule_profile_now(
        account.profile, account.egress_group, kind, cap=account.egress_current_cap
    ):
        return NodeEvaluation(eligible=False, reason="busy", retry_at=ts)
    return NodeEvaluation(eligible=True)


def evaluate_wait_state(
    scheduler: AccountPoolScheduler,
    accounts: Sequence[AccountHealth],
    *,
    kind: JobKind,
    preferred: str | None,
    exclude: frozenset[str],
    required_credits: int | None,
    required_capabilities: frozenset[str] = frozenset(),
    pin_preferred: bool,
    now: float | None = None,
) -> tuple[float | None, bool]:
    """Return ``(cooldown_wait_s, recoverable_hold)`` in one :func:`evaluate_node` pass."""
    ts = now if now is not None else scheduler.now()
    ready_at: list[float] = []
    recoverable = False
    for account in accounts:
        ev = evaluate_node(
            scheduler,
            account,
            kind=kind,
            preferred=preferred,
            exclude=exclude,
            required_credits=required_credits,
            required_capabilities=required_capabilities,
            pin_preferred=pin_preferred,
            now=ts,
        )
        if ev.eligible:
            ready_at.append(ts)
        elif ev.retry_at is not None:
            ready_at.append(ev.retry_at)
        if ev.recoverable_hold:
            recoverable = True
    return (max(0.0, min(ready_at) - ts) if ready_at else None), recoverable


def has_schedulable_profile(
    scheduler: AccountPoolScheduler,
    accounts: Sequence[AccountHealth],
    *,
    kind: JobKind,
    preferred: str | None = None,
    exclude: frozenset[str] = frozenset(),
    required_credits: int | None = None,
    required_capabilities: frozenset[str] = frozenset(),
    pin_preferred: bool = False,
    now: float | None = None,
) -> bool:
    """Pure in-memory eligibility check aligned with ``pick_profile`` (no SQLite calls)."""
    ts = now if now is not None else scheduler.now()
    return any(
        evaluate_node(
            scheduler,
            acc,
            kind=kind,
            preferred=preferred,
            exclude=exclude,
            required_credits=required_credits,
            required_capabilities=required_capabilities,
            pin_preferred=pin_preferred,
            now=ts,
        ).eligible
        for acc in accounts
    )


def _require_nonempty(val: str | None, title: str, detail: str, param_hint: str) -> str:
    if not val or not val.strip():
        raise ProfileControlError(title, detail, param_hint=param_hint)
    return val.strip()


async def _dispatch_single_profile_control(
    scheduler: AccountPoolScheduler,
    action: str,
    *,
    profile: str,
    proxy: str | None,
    project_id: str | None,
) -> dict[str, Any]:
    if action == "set_proxy":
        raw_proxy = _require_nonempty(
            proxy,
            "Proxy Required",
            "action='set_proxy' requires a proxy URL (scheme://host:port).",
            "'--proxy'",
        )
        try:
            normalized = await scheduler.set_proxy(profile, raw_proxy)
        except ValueError as exc:
            raise ProfileControlError("Invalid Proxy", str(exc), param_hint="'--proxy'") from exc
        return {
            "status": "ok",
            "action": "set_proxy",
            "profile": profile,
            "proxy": normalized,
            "egress_group": normalized,
        }
    if action == "set_sticky_project":
        pid = _require_nonempty(
            project_id,
            "Project ID Required",
            "action='set_sticky_project' requires a Flow project_id.",
            "'--project-id'",
        )
        if not flow_adapter.is_valid_flow_id(pid):
            raise ProfileControlError(
                "Invalid Project ID",
                f"project_id {pid!r} must be 1-128 letters, digits, or hyphens.",
                param_hint="'--project-id'",
            )
        scheduler.set_sticky_project(profile, pid)
        return {"status": "ok", "action": action, "profile": profile, "project_id": pid}
    if action in ("include", "exclude"):
        disabled = action == "exclude"
        scheduler.set_disabled(profile, disabled=disabled)
        if disabled:
            await scheduler.close_warm_browsers(profile)
        return {"status": "ok", "action": action, "profile": profile, "disabled": disabled}
    fn = scheduler.refresh_profile if action == "refresh" else scheduler.renew_profile
    return {"status": "ok", "action": action, "profile": profile, "account": await fn(profile)}


def _parse_active_profiles_input(action: str, profiles: list[str] | str | None) -> list[str]:
    raw = profiles.split(",") if isinstance(profiles, str) else (profiles or [])
    if parsed := [str(p).strip() for p in raw if str(p).strip()]:
        return parsed
    raise ProfileControlError(
        "Profiles Required",
        f"action={action!r} requires a non-empty profiles list or comma-separated string.",
        param_hint="'--profiles'",
    )


async def dispatch_profile_control(
    scheduler: AccountPoolScheduler,
    action: str,
    *,
    profile: str | None = None,
    profiles: list[str] | str | None = None,
    proxy: str | None = None,
    project_id: str | None = None,
) -> dict[str, Any]:
    """Unified 13-action runtime pool maintenance dispatcher shared by CLI and MCP."""
    if action in ("set-active", "set_active"):
        try:
            res = await scheduler.set_active_profiles(
                _parse_active_profiles_input(action, profiles)
            )
        except ValueError as exc:
            raise ProfileControlError(
                "Invalid Profiles", str(exc), param_hint="'--profiles'"
            ) from exc
        return {"status": "ok", "action": action, **res}
    if action == "prune":
        pruned = scheduler.prune_stale_accounts()
        return {"status": "ok", "action": action, "pruned": pruned, "pruned_count": len(pruned)}
    bulk: dict[str, tuple[str, Callable[[str | None], Any], bool]] = {
        "clear_cooldown": ("cleared", scheduler.clear_cooldown, False),
        "clear_sticky_project": ("cleared", scheduler.clear_sticky_project, False),
        "close_browser": ("closed", scheduler.close_warm_browsers, True),
        "clear_proxy": ("cleared", scheduler.clear_proxy, True),
    }
    if action in bulk:
        key, fn, is_async = bulk[action]
        val = await fn(profile) if is_async else fn(profile)
        return {"status": "ok", "action": action, "profile": profile or "*", key: val}
    if not profile or profile == "*":
        raise ProfileControlError(
            "Profile Required",
            f"action={action!r} requires a specific profile name.",
            param_hint="'--profile'",
        )
    return await _dispatch_single_profile_control(
        scheduler, action, profile=profile, proxy=proxy, project_id=project_id
    )


def _backoff_multiplier(eg_st: Mapping[str, Any]) -> float:
    raw = eg_st.get("backoff_multiplier")
    return max(1.0, float(raw)) if isinstance(raw, (int, float)) else 1.0


def _gear_patch_fields(
    gear: int, clean: int, waf_events: Sequence[float], reason: str | None
) -> dict[str, Any]:
    return {
        "speed_gear": gear,
        "gear_clean_successes": clean,
        "waf_events_json": serialize_waf_events(waf_events),
        "gear_reason": reason,
    }


def _gear_transition_fields(trans: GearTransition) -> dict[str, Any]:
    return _gear_patch_fields(trans.gear, trans.clean_successes, trans.waf_events, trans.reason)


def _opt_float(val: object) -> float | None:
    return float(val) if isinstance(val, (int, float)) else None


def _jitter_factor(ratio: float) -> float:
    return 1.0 + (random.uniform(0.0, ratio) if ratio > 0 else 0.0)  # noqa: S311


def _egress_floor_wait(
    *,
    now: float,
    profile: str,
    last_submit: float,
    last_finish: float,
    last_profile: str | None,
    gap: float,
    switch_gap: float,
    breather: bool,
) -> float:
    wait_s = max(0.0, gap - (now - last_submit)) if (last_submit > 0 and gap > 0) else 0.0
    if last_finish > 0 and last_profile and last_profile != profile and switch_gap > 0:
        wait_s = max(wait_s, switch_gap - (now - last_finish))
    return gap if (breather and wait_s == 0.0 and last_submit == 0.0) else wait_s


def _decrement_map(mapping: dict[str, int], key: str, amount: int = 1) -> None:
    rem = mapping.get(key, 0) - amount
    if rem <= 0:
        mapping.pop(key, None)
    else:
        mapping[key] = rem


def _max_capability_cooldown(
    account: AccountHealth, required_capabilities: frozenset[str], now: float
) -> float:
    if not required_capabilities or not account.capability_cooldowns:
        return 0.0
    return max(
        (
            until
            for cap, until, _ in account.capability_cooldowns
            if cap in required_capabilities and until > now
        ),
        default=0.0,
    )


def _compact_profile_dict(acc: AccountHealth, now: float) -> dict[str, Any]:
    full = acc.to_dict(now=now)
    item: dict[str, Any] = {k: full[k] for k in _COMPACT_PROFILE_KEYS}
    for k in _COMPACT_OPTIONAL_KEYS:
        if full[k]:
            item[k] = full[k]
    return item
