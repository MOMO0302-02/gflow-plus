"""Multi-account scheduler: health check, credit-aware picking, lane locks, stagger & failover."""

from __future__ import annotations

import asyncio
import random
import re
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import structlog

from gflow_cli import profile_store
from gflow_cli.config import get_settings, validate_browser_proxy_url
from gflow_cli.errors import (
    AuthExpiredError,
    FlowAccessUnavailableError,
    MediaUploadRejectedError,
    NetworkError,
    ProfileLockedError,
    RateLimitError,
    SecurityError,
)
from gflow_cli.image_batch import resolve_jitter_range
from gflow_cli.plus.config import PlusSettings, get_plus_settings
from gflow_cli.plus.pool._health_metrics import (
    AUTH_BLOCK_REASONS,
    CAPABILITY_UPLOAD,
    has_http_status,
    is_upload_selector_drift,
    merge_capability_cooldown,
    parse_capability_cooldowns,
    query_risk_windows,
)
from gflow_cli.plus.pool.browser_pool import WarmBrowserPool, get_warm_browser_pool
from gflow_cli.plus.pool.gear import (
    ResolvedGearState,
    resolve_gear_state,
    serialize_waf_events,
    transition_on_rate_limit,
    transition_on_success,
    transition_on_waf,
)
from gflow_cli.plus.pool.models import AccountHealth, ExecutionOutcome, JobKind
from gflow_cli.plus.pool.state_store import PlusStateStore
from gflow_cli.services import credits as credits_service

log = structlog.get_logger(__name__)

CreditsInspector = Callable[..., Awaitable[dict[str, Any]]]

_AUTH_ERROR_TOKENS = (
    "auth",
    "identity-recheck",
    "identityrecheck",
    "flow-landing",
    "account-chooser",
    "redirected to its public landing page",
    "flow.google.com/about",
)
_RATE_LIMIT_TOKENS = ("rate-limit", "ratelimit")
_CREDIT_ERROR_TOKENS = ("insufficient-credits", "insufficientcredits")
_LOCK_ERROR_TOKENS = ("profile-locked", "profilelocked")
# A reCAPTCHA refusal is Flow scoring the session as a bot: cool down like a WAF refusal.
_WAF_TOKENS = ("waf-rejection", "unusual_activity", "unusual-activity", "recaptcha")
# A balance read never proves the Flow editor can get past /about auth checks.
_COOLDOWNS_A_READ_CLEARS = frozenset({"credits_read_failed", "insufficient_credits"})
_TRANSIENT_PRE_SUBMIT_TOKENS = (
    "ui-selector-drift",
    "uiselectordrift",
    "transport-timeout",
    "presubmit-stall",
)
# Whole words only: a bare substring also matches inside media UUIDs, timings and prompts.
_NETWORK_ERROR_RE = re.compile(r"\bnetwork(?:[-_ ]?error)?\b")


def is_profile_locked(outcome: ExecutionOutcome) -> bool:
    """True for a free failure caused by another process holding the profile's browser."""
    token = f"{outcome.error_type or ''} {outcome.error_detail or ''}".lower()
    return (
        outcome.status == "failed"
        and outcome.charged == "no"
        and any(k in token for k in _LOCK_ERROR_TOKENS)
    )


@dataclass(frozen=True)
class FailoverDecision:
    """Action to take after an attempt fails on one profile."""

    retry_other_profile: bool
    cooldown_s: float
    cooldown_reason: str | None
    mark_credits_zero: bool = False
    capability: str | None = None


def _classify_account_refusal(token: str, settings: PlusSettings) -> FailoverDecision | None:
    """Classify uncharged account-level refusals (lock, quota, access, rate, credits, auth)."""
    if any(k in token for k in _LOCK_ERROR_TOKENS):
        return FailoverDecision(retry_other_profile=True, cooldown_s=0.0, cooldown_reason=None)
    if "model-quota-reached" in token or "per_model_daily_quota_reached" in token:
        return FailoverDecision(
            retry_other_profile=True,
            cooldown_s=settings.rate_limit_cooldown_s,
            cooldown_reason="model_quota_reached",
        )
    if "model-access-denied" in token or "model_access_denied" in token:
        return FailoverDecision(retry_other_profile=True, cooldown_s=0.0, cooldown_reason=None)
    if any(k in token for k in _RATE_LIMIT_TOKENS) or has_http_status(token, 429):
        return FailoverDecision(
            retry_other_profile=True,
            cooldown_s=settings.rate_limit_cooldown_s,
            cooldown_reason="rate_limited",
        )
    if any(k in token for k in _CREDIT_ERROR_TOKENS):
        return FailoverDecision(
            retry_other_profile=True,
            cooldown_s=settings.rate_limit_cooldown_s,
            cooldown_reason="insufficient_credits",
            mark_credits_zero="insufficient" in token,
        )
    if any(k in token for k in _AUTH_ERROR_TOKENS):
        return FailoverDecision(
            retry_other_profile=True,
            cooldown_s=settings.auth_error_cooldown_s,
            cooldown_reason="auth_required",
        )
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
    if outcome.status == "failed" and any(k in token for k in _WAF_TOKENS):
        # Cool the profile down even when the submit may have been charged: another
        # request on it while Flow flags unusual activity is refused again.
        return FailoverDecision(
            retry_other_profile=outcome.charged == "no",
            cooldown_s=settings.waf_cooldown_s,
            cooldown_reason="waf_unusual_activity",
        )
    if outcome.status != "failed" or outcome.charged != "no":
        return FailoverDecision(retry_other_profile=False, cooldown_s=0.0, cooldown_reason=None)
    # A caller-supplied max_credits cap is a request constraint, not a failing account:
    # retrying on other profiles or cooling healthy accounts would never pass the cap.
    if "credit-cap-exceeded" in token or "creditcapexceeded" in token:
        return FailoverDecision(retry_other_profile=False, cooldown_s=0.0, cooldown_reason=None)

    if (account_decision := _classify_account_refusal(token, settings)) is not None:
        return account_decision
    if is_upload_selector_drift(outcome):
        return FailoverDecision(
            retry_other_profile=True,
            cooldown_s=settings.upload_drift_cooldown_s,
            cooldown_reason="upload_selector_drift",
            capability=CAPABILITY_UPLOAD,
        )
    # The upload transport distinguishes an unanswered request from a blocked chooser or
    # a response with no media ID. Only the first is treated as a transient upload failure.
    sent_upload_timed_out = (
        outcome.error_type == MediaUploadRejectedError.problem_type
        and "no maseq reply" in token
        and "the request left the page and flow did not answer in time" in token
    )
    if (
        sent_upload_timed_out
        or any(k in token for k in _TRANSIENT_PRE_SUBMIT_TOKENS)
        or _NETWORK_ERROR_RE.search(token)
    ):
        return FailoverDecision(
            retry_other_profile=True,
            cooldown_s=settings.transient_cooldown_s,
            cooldown_reason="transient_pre_submit_error",
        )
    return FailoverDecision(retry_other_profile=False, cooldown_s=0.0, cooldown_reason=None)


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
    if isinstance(stored, int) and stored >= 1:
        return min(stored, max_cap)
    return min(2, max_cap)


def _match_preferred(
    candidates: Sequence[AccountHealth],
    *,
    preferred: str | None,
    exclude: frozenset[str],
) -> str | None:
    if not preferred or preferred in exclude:
        return None
    return next((item.profile for item in candidates if item.profile == preferred), None)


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
        if profile in env_map:
            return env_map[profile]
        return get_settings().browser_proxy

    def egress_group(
        self,
        profile: str,
        *,
        account_state: dict[str, Any] | None = None,
    ) -> str:
        """Canonical egress group key shared by profiles leaving via the same IP/proxy."""
        return self.resolve_profile_proxy(profile, account_state=account_state) or "direct"

    def get_sticky_project(self, profile: str) -> str | None:
        """Return the active non-expired, non-saturated sticky Flow project ID for ``profile``."""
        if not self._settings.sticky_project or self._settings.sticky_project_ttl_s <= 0:
            return None
        st = self._store.get_account_state(profile)
        pid = st.get("sticky_project_id")
        updated = st.get("sticky_project_updated_at")
        uses = int(st.get("sticky_project_uses") or 0)
        if not isinstance(pid, str) or not pid.strip():
            return None
        if (
            self._settings.sticky_project_max_uses > 0
            and uses >= self._settings.sticky_project_max_uses
        ):
            return None
        if isinstance(updated, (int, float)):
            if (self._clock() - float(updated)) > self._settings.sticky_project_ttl_s:
                return None
        return pid.strip()

    def _validate_profile_name(self, profile: str, *, allow_stored: bool = False) -> str:
        """Ensure ``profile`` names a real discovered profile (or stored state when allowed)."""
        cleaned = profile.strip()
        if not cleaned:
            msg = "profile name must not be empty"
            raise ValueError(msg)
        known = {meta.name for meta in self._list_profiles()}
        if allow_stored:
            known |= set(self._store.list_account_states())
        if cleaned not in known:
            available = ", ".join(sorted(known)) or "(none)"
            msg = f"Unknown profile {cleaned!r} (available: {available})"
            raise ValueError(msg)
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
        self._inspect = credits_inspector or credits_service.inspect_profile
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
        lock = self._lane_locks.get(profile)
        if lock is None:
            lock = asyncio.Lock()
            self._lane_locks[profile] = lock
        return lock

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
        """True if ``profile`` can enter the submit gate right now for ``kind``.

        Enforces two invariants simultaneously:
        1. Same-egress submit concurrency never exceeds the effective cap (adaptive
           ``current_cap`` when enabled, or static ``max_concurrent_per_egress``) and never
           mixes distinct accounts beyond that cap.
        2. A single account may pipeline up to ``max_inflight_videos_per_profile``
           videos and ``max_inflight_images_per_profile`` images in independent dedicated
           tabs (submit clicks strictly serialized; rendering tabs concurrent), while
           exclusive jobs (``upscale``/``extend``) require zero in-flight tabs.
        """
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
            cur = self._egress_active.get(egress_key, 0)
            if cur <= 1:
                self._egress_active.pop(egress_key, None)
            else:
                self._egress_active[egress_key] = cur - 1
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
        """Enforce adaptive, jittered, kind-aware spacing on ``egress_key``.

        - In ``auto`` speed mode, the active gear (G1-G5) supplies separate image/video
          submit and cross-account switch gaps, jitter, and breather duration without
          stacking ``backoff_multiplier`` on top.
        - In ``manual`` speed mode, uses ``image_egress_min_interval_s`` /
          ``egress_min_interval_s`` multiplied by AIMD ``backoff_multiplier``.
        - Applies uniform human-like jitter ``[1.0, 1.0 + jitter_ratio]`` and inserts a
          periodic breather pause every ``egress_breather_every`` videos.
        """
        if not self._auto_gear_enabled():
            if self._settings.egress_min_interval_s <= 0 and (
                kind != "image" or self._settings.image_egress_min_interval_s <= 0
            ):
                return 0.0
        lock = self._egress_pacing_locks.get(egress_key)
        if lock is None:
            lock = asyncio.Lock()
            self._egress_pacing_locks[egress_key] = lock
        async with lock:
            now = self._clock()
            egress_st = self._store.get_egress_state(egress_key)
            videos_since = int(egress_st.get("videos_since_breather") or 0)
            last_submit, last_finish, last_profile = self._egress_timing(egress_key, egress_st)

            (
                effective_gap,
                effective_switch_gap,
                backoff,
                breather_triggered,
                gear_num,
            ) = self._resolve_pacing_gaps(
                egress_key=egress_key,
                egress_st=egress_st,
                kind=kind,
                now=now,
                last_submit=last_submit,
                last_finish=last_finish,
                videos_since=videos_since,
            )
            if effective_gap <= 0 and effective_switch_gap <= 0:
                return 0.0

            wait_s = 0.0
            if last_submit > 0 and effective_gap > 0:
                wait_s = max(wait_s, effective_gap - (now - last_submit))
            if (
                last_finish > 0
                and last_profile
                and last_profile != profile
                and effective_switch_gap > 0
            ):
                wait_s = max(wait_s, effective_switch_gap - (now - last_finish))
            if breather_triggered and wait_s == 0.0 and last_submit == 0.0:
                wait_s = effective_gap
            # Book the slot in the shared database too, so a CLI run and the MCP server on
            # the same egress keep one cadence (the in-memory timing above is a fast floor).
            slot = self._store.reserve_egress_submit(
                egress_key,
                earliest=now + wait_s,
                gap=effective_gap,
                switch_gap=effective_switch_gap,
                profile=profile,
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
                    breather=breather_triggered,
                )
                await self._sleep(wait_s)
            if breather_triggered:
                self._store.upsert_egress_state(egress_key, videos_since_breather=0)
            self._egress_last_submit[egress_key] = self._clock()
            self._egress_last_profile[egress_key] = profile
            return wait_s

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
        breather_triggered = (
            kind in ("video", "extend")
            and self._settings.egress_breather_every > 0
            and self._settings.egress_breather_s > 0
            and videos_since >= self._settings.egress_breather_every
        )
        if self._auto_gear_enabled():
            override = max(last_submit, last_finish)
            resolved = resolve_gear_state(
                egress_st,
                now=now,
                last_activity_override=override,
            )
            if resolved.warmed_up:
                resolved = self._persist_gear_warmup(egress_key, now=now, override=override)
            spec = resolved.spec
            if kind == "image":
                disabled = self._settings.image_egress_min_interval_s <= 0
                base_gap = 0.0 if disabled else spec.image_gap_s
                switch_gap = 0.0 if disabled else spec.image_switch_gap_s
            else:
                disabled = self._settings.egress_min_interval_s <= 0
                base_gap = 0.0 if disabled else spec.video_gap_s
                switch_gap = 0.0 if disabled else spec.video_switch_gap_s
            jitter_ratio = 0.0 if self._settings.egress_jitter_ratio <= 0 else spec.jitter_ratio
            jitter_factor = 1.0 + (
                random.uniform(0.0, jitter_ratio) if jitter_ratio > 0 else 0.0  # noqa: S311
            )
            effective_gap = base_gap * jitter_factor
            effective_switch_gap = max(base_gap, switch_gap) * jitter_factor
            if breather_triggered:
                effective_gap = max(effective_gap, spec.breather_s * jitter_factor)
            return effective_gap, effective_switch_gap, 1.0, breather_triggered, spec.gear

        base_gap = (
            self._settings.image_egress_min_interval_s
            if kind == "image"
            else self._settings.egress_min_interval_s
        )
        switch_gap = self._settings.egress_min_interval_s
        raw_mult = egress_st.get("backoff_multiplier")
        backoff = max(1.0, float(raw_mult)) if isinstance(raw_mult, (int, float)) else 1.0
        backoff = self._decay_idle_backoff(
            egress_key, egress_st, now, backoff, last_submit, last_finish
        )
        jitter_ratio = self._settings.egress_jitter_ratio
        jitter_factor = 1.0 + (
            random.uniform(0.0, jitter_ratio) if jitter_ratio > 0 else 0.0  # noqa: S311
        )
        effective_gap = base_gap * backoff * jitter_factor
        effective_switch_gap = max(base_gap, switch_gap) * backoff * jitter_factor
        if breather_triggered:
            breather_gap = self._settings.egress_breather_s * backoff * jitter_factor
            effective_gap = max(effective_gap, breather_gap)
        return effective_gap, effective_switch_gap, backoff, breather_triggered, None

    def _persist_gear_warmup(
        self, egress_key: str, *, now: float, override: float
    ) -> ResolvedGearState:
        def _compute(eg_st: dict[str, Any]) -> tuple[ResolvedGearState, dict[str, Any]]:
            fresh = resolve_gear_state(eg_st, now=now, last_activity_override=override)
            if not fresh.warmed_up:
                return fresh, {}
            return fresh, {
                "speed_gear": fresh.spec.gear,
                "gear_clean_successes": 0,
                "waf_events_json": serialize_waf_events(fresh.recent_wafs),
                "gear_reason": fresh.reason,
            }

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
        # After a quiet cooldown window the previous backoff gradually expires.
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
            elapsed = now - self._last_launch_ts
            wait_s = max(0.0, gap - elapsed) if self._last_launch_ts > 0 else 0.0
            if wait_s > 0:
                await self._sleep(wait_s)
            self._last_launch_ts = self._clock()
            return wait_s

    async def wait_lane_jitter(self, profile: str) -> float:
        """Pause between consecutive submits on one profile, as upstream batches do.

        ``GFLOW_CLI_JITTER_RANGE`` sets the range (default 0.5-1.5 s); a back-to-back
        burst on one profile is what raises its WAF score.
        """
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
        eligible = self._eligible_profiles()
        resolved_routes: list[
            tuple[profile_store.ProfileMeta, dict[str, Any], str | None, str]
        ] = []
        egress_eligible_counts: dict[str, int] = {}
        for meta in eligible:
            st = states.get(meta.name, {})
            proxy = self.resolve_profile_proxy(meta.name, account_state=st)
            egress = proxy or "direct"
            resolved_routes.append((meta, st, proxy, egress))
            if meta.cookies_present and not bool(st.get("disabled", 0)):
                egress_eligible_counts[egress] = egress_eligible_counts.get(egress, 0) + 1

        out: list[AccountHealth] = []
        for meta, st, proxy, egress in resolved_routes:
            cd_until = st.get("cooldown_until")
            in_cooldown = isinstance(cd_until, (int, float)) and float(cd_until) > now
            disabled = bool(st.get("disabled", 0))
            eg_st = egress_states.get(egress, {})
            eg_cd_until = eg_st.get("cooldown_until")
            eg_in_cooldown = isinstance(eg_cd_until, (int, float)) and float(eg_cd_until) > now
            eg_cap = _compute_egress_cap(
                self._settings,
                eg_st,
                egress_eligible_counts.get(egress, 0),
                now=now,
                last_activity_override=self._egress_in_memory_activity(egress),
            )
            sticky_proj, sticky_uses = self._active_sticky_project(st, now)
            checked_at = st.get("credits_checked_at")
            checked_ts = float(checked_at) if isinstance(checked_at, (int, float)) else None
            attempt_at = st.get("credits_attempt_at")
            attempt_ts = float(attempt_at) if isinstance(attempt_at, (int, float)) else None
            ttl = self._settings.credit_cache_ttl_s
            credits_stale = ttl > 0 and (checked_ts is None or (now - checked_ts) >= ttl)
            out.append(
                AccountHealth(
                    profile=meta.name,
                    email=meta.google_account,
                    is_default=meta.is_default,
                    cookies_present=meta.cookies_present,
                    credits=st.get("credits"),
                    credits_checked_at=checked_ts,
                    busy=self.is_busy(meta.name),
                    cooldown_until=float(cd_until) if isinstance(cd_until, (int, float)) else None,
                    cooldown_reason=st.get("cooldown_reason"),
                    last_error=st.get("last_error"),
                    last_used_at=st.get("last_used_at"),
                    healthy=(
                        meta.cookies_present
                        and not in_cooldown
                        and not eg_in_cooldown
                        and not disabled
                    ),
                    disabled=disabled,
                    proxy=proxy,
                    egress_group=egress,
                    egress_busy=self._is_egress_busy(egress, cap=eg_cap),
                    egress_current_cap=eg_cap,
                    egress_cooldown_until=(
                        float(eg_cd_until) if isinstance(eg_cd_until, (int, float)) else None
                    ),
                    egress_cooldown_reason=eg_st.get("cooldown_reason"),
                    sticky_project_id=sticky_proj,
                    sticky_project_uses=sticky_uses,
                    inflight_videos=self.inflight_videos(meta.name),
                    inflight_images=self.inflight_images(meta.name),
                    credits_attempt_at=attempt_ts,
                    credits_stale=credits_stale,
                    reserved_credits=self.reserved_credits(meta.name),
                    capability_cooldowns=parse_capability_cooldowns(
                        st.get("capability_cooldowns_json"), now=now
                    ),
                    about_streak=int(st.get("about_streak") or 0),
                )
            )
        return out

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

    async def refresh_credits(self, *, force: bool = False, renew: bool = False) -> dict[str, Any]:
        """Refresh idle profiles' balances concurrently and update the local cache.

        When ``force=False``, only profiles whose cached balance is missing or older than
        ``credit_cache_ttl_s`` are refreshed (preserving warm browsers on fresh profiles).
        """
        async with self._refresh_lock:
            now = self._clock()
            if not force and self._cache_fresh(now):
                return self.health_report()
            if force:
                targets = [
                    m.name
                    for m in self._eligible_profiles()
                    if m.cookies_present and not self.is_busy(m.name)
                ]
            else:
                ttl = self._settings.credit_cache_ttl_s
                retry_floor = min(ttl, 60.0) if ttl > 0 else 0.0
                targets = [
                    h.profile
                    for h in self.snapshot_health()
                    if h.cookies_present
                    and not h.disabled
                    and not h.busy
                    and (
                        ttl <= 0
                        or h.credits_checked_at is None
                        or (now - h.credits_checked_at) >= ttl
                    )
                    and not (
                        h.cooldown_until is not None
                        and h.cooldown_until > now
                        and h.credits_attempt_at is not None
                        and (now - h.credits_attempt_at) < retry_floor
                    )
                ]
            if targets:
                await asyncio.gather(*(self._refresh_one(name, renew=renew) for name in targets))
        self._notify_state_changed(all_waiters=True)
        return self.health_report()

    async def _refresh_one(self, name: str, *, renew: bool) -> None:
        proxy = self.resolve_profile_proxy(name)
        async with self.lane_lock(name):
            self.mark_busy(name, True)
            try:
                await self._browser_pool.evict(name)
                if self._inspect is credits_service.inspect_profile:
                    reply = await self._inspect(name, refresh=renew, proxy=proxy)
                else:
                    reply = await self._inspect(name, refresh=renew)
            except SecurityError:
                raise
            except (ProfileLockedError, NetworkError) as exc:
                # Held by another gflow process, or a network blip: the account is fine.
                self._store.upsert_account_state(name, last_error=f"{type(exc).__name__}")
                return
            except Exception as exc:  # noqa: BLE001 — one account's failure must not hide the rest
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
        if not health:
            return False
        return all(
            h.credits_checked_at is not None and (now - h.credits_checked_at) < ttl for h in health
        )

    def health_report(self, *, compact: bool = False) -> dict[str, Any]:
        now = self._clock()
        self._last_snapshot_egress = None
        accounts = self.snapshot_health()
        egress_states = (
            self._last_snapshot_egress
            if self._last_snapshot_egress is not None
            else self._store.list_egress_states()
        )
        healthy_accounts = [a for a in accounts if a.healthy]
        known_credits = [a.credits for a in accounts if a.credits is not None and not a.disabled]
        usable_credits = [
            max(0, a.credits - a.reserved_credits)
            for a in healthy_accounts
            if a.credits is not None and not a.credits_stale
        ]
        disabled_cached = [a.credits for a in accounts if a.disabled and a.credits is not None]
        recommended_image = self.pick_profile(
            "image", accounts=accounts, egress_states=egress_states
        )
        recommended_video = self.pick_profile(
            "video", accounts=accounts, egress_states=egress_states
        )
        total_credits = sum(known_credits) if known_credits else None
        usable_total = sum(usable_credits) if usable_credits else None
        if compact:
            return _compact_health_report(
                accounts=accounts,
                healthy_count=len(healthy_accounts),
                total_credits=total_credits,
                usable_credits=usable_total,
                recommended_image=recommended_image,
                recommended_video=recommended_video,
                warm_browsers=self._browser_pool.warm_profiles(),
                now=now,
            )
        egress_summary = self._build_egress_summary(accounts, egress_states, now)
        shared_single_ip = (
            len(egress_summary) == 1
            and len(accounts) > 1
            and self._settings.sticky_profile_per_egress
        )
        return {
            "status": "ok" if healthy_accounts else "degraded",
            "total_profiles": len(accounts),
            "healthy_profiles": len(healthy_accounts),
            "busy_profiles": sum(1 for a in accounts if a.busy),
            "total_credits": total_credits,
            "usable_credits": usable_total,
            "disabled_cached_credits": sum(disabled_cached) if disabled_cached else 0,
            "recommended_image_profile": recommended_image,
            "recommended_video_profile": recommended_video,
            "warm_browsers": self._browser_pool.warm_profiles(),
            "egress_groups": list(egress_summary.values()),
            "risk_windows": query_risk_windows(self._store.db_path),
            "max_concurrent_per_egress": self._settings.max_concurrent_per_egress,
            "adaptive_concurrency": self._settings.adaptive_concurrency,
            "speed_mode": self._settings.speed_mode,
            "max_inflight_videos_per_profile": self._settings.max_inflight_videos_per_profile,
            "max_inflight_images_per_profile": self._settings.max_inflight_images_per_profile,
            "sticky_profile_per_egress": self._settings.sticky_profile_per_egress,
            "sticky_project": self._settings.sticky_project,
            "sticky_project_max_uses": self._settings.sticky_project_max_uses,
            **(
                {
                    "scheduling_hint": (
                        "All profiles share one IP. Omit `profile` to let the pool prefer "
                        "the last-used eligible account, use other free lanes, and observe "
                        "the shared pacing and cooldown."
                    )
                }
                if shared_single_ip
                else {}
            ),
            "profiles": [a.to_dict(now=now) for a in accounts],
        }

    def _build_egress_summary(
        self,
        accounts: Sequence[AccountHealth],
        egress_states: dict[str, dict[str, Any]],
        now: float,
    ) -> dict[str, dict[str, Any]]:
        egress_summary: dict[str, dict[str, Any]] = {}
        egress_profiles: dict[str, list[str]] = {}
        for acc in accounts:
            if acc.egress_group not in egress_summary:
                rem = (
                    round(acc.egress_cooldown_until - now, 1)
                    if acc.egress_cooldown_until is not None and acc.egress_cooldown_until > now
                    else 0.0
                )
                eg_st = egress_states.get(acc.egress_group, {})
                raw_mult = eg_st.get("backoff_multiplier")
                backoff = round(float(raw_mult), 2) if isinstance(raw_mult, (int, float)) else 1.0
                sticky_prof = self._egress_last_profile.get(acc.egress_group) or eg_st.get(
                    "last_profile"
                )
                active_map = self._egress_active_profiles.get(acc.egress_group, {})
                prof_list: list[str] = []
                egress_profiles[acc.egress_group] = prof_list
                gear_fields = self._gear_summary_fields(acc.egress_group, eg_st, now)
                egress_summary[acc.egress_group] = {
                    "egress_group": acc.egress_group,
                    "profiles": prof_list,
                    "sticky_profile": (
                        sticky_prof if self._settings.sticky_profile_per_egress else None
                    ),
                    "active": self._egress_active.get(acc.egress_group, 0),
                    "inflight": sum(active_map.values()),
                    "busy": acc.egress_busy,
                    "current_cap": acc.egress_current_cap,
                    "backoff_multiplier": backoff,
                    "cooldown_remaining_s": rem,
                    "cooldown_reason": acc.egress_cooldown_reason if rem > 0 else None,
                    **gear_fields,
                }
            egress_profiles[acc.egress_group].append(acc.profile)
        return egress_summary

    def _gear_summary_fields(
        self, egress_key: str, eg_st: dict[str, Any], now: float
    ) -> dict[str, Any]:
        if not self._auto_gear_enabled():
            return {
                "speed_mode": self._settings.speed_mode,
                "gear": None,
                "gear_label": None,
                "next_upshift_in": None,
                "recent_wafs_5m": 0,
                "gear_reason": None,
            }
        resolved = resolve_gear_state(
            eg_st,
            now=now,
            last_activity_override=self._egress_in_memory_activity(egress_key),
        )
        spec = resolved.spec
        img_off = self._settings.image_egress_min_interval_s <= 0
        vid_off = self._settings.egress_min_interval_s <= 0
        return {
            "speed_mode": self._settings.speed_mode,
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
            msg = "proxy must be a non-empty scheme://host:port URL"
            raise ValueError(msg)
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
        """Atomically enable ``profiles`` and disable all others in one DB transaction.

        Fires the state listener once after the transaction commits, so waiting jobs
        never observe an intermediate state where zero profiles are eligible.
        """
        cleaned = list(dict.fromkeys(p.strip() for p in profiles if p and p.strip()))
        if not cleaned:
            msg = "set-active requires at least one profile name"
            raise ValueError(msg)
        known = {meta.name for meta in self._list_profiles()}
        if known:
            unknown = [p for p in cleaned if p not in known]
            if unknown:
                msg = (
                    f"Unknown profile(s): {', '.join(unknown)} "
                    f"(available: {', '.join(sorted(known))})"
                )
                raise ValueError(msg)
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
        for account in self.snapshot_health():
            if account.profile == name:
                return account.to_dict(now=now)
        return {"profile": name, "healthy": False}

    async def close_warm_browsers(self, profile: str | None = None) -> int:
        """Close warm Chrome windows for one profile or all profiles."""
        if profile is None or profile == "*":
            return await self._browser_pool.close_all()
        return 1 if await self._browser_pool.evict(profile) else 0

    def prune_stale_accounts(self) -> list[str]:
        """Remove ``plus_state.db`` rows whose profile directories no longer exist on disk."""
        disk_profiles = {meta.name for meta in self._list_profiles()}
        return self._store.prune_account_states(disk_profiles)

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
        """Select the best available profile for a job.

        - Enforces per-egress concurrency, single-profile pipelining, capability cooldowns,
          and available credit balance (cached credits minus in-flight reservations).
        - When ``sticky_profile_per_egress`` is enabled, keeps routing work on each
          egress group's established primary account instead of round-robin switching
          accounts on the same IP; automatically fails over when that primary cools
          down or runs low on credits.
        """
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
            a
            for a in snapshot
            if a.healthy
            and a.profile not in exclude
            and not _blocked_by_capability(a, required_capabilities, now)
        ]
        if not allow_busy:
            candidates = [
                a
                for a in candidates
                if self.can_schedule_profile_now(
                    a.profile, a.egress_group, kind, cap=a.egress_current_cap
                )
            ]
        if not candidates:
            return None

        preferred_hit = self._resolve_preferred_hit(
            candidates,
            kind=kind,
            preferred=preferred,
            exclude=exclude,
            required_credits=required_credits,
        )
        if preferred_hit is not None or pin_preferred:
            return preferred_hit

        candidates = [
            a for a in candidates if self._has_required_credits(a, kind, required_credits)
        ]
        if not candidates:
            return None

        sticky_egress = _resolve_sticky_egress(
            enabled=self._settings.sticky_profile_per_egress,
            candidates=candidates,
            egress_states=resolved_egress,
            in_memory=self._egress_last_profile,
            store=self._store,
        )

        def _sticky_rank(acc: AccountHealth) -> int:
            if not self._settings.sticky_profile_per_egress:
                return 0
            sticky = self._egress_last_profile.get(acc.egress_group) or sticky_egress.get(
                acc.egress_group, {}
            ).get("last_profile")
            if not sticky:
                return 1
            return 0 if acc.profile == sticky else 2

        if kind in ("video", "extend"):
            candidates.sort(
                key=lambda a: (
                    0
                    if self.can_schedule_profile_now(
                        a.profile, a.egress_group, kind, cap=a.egress_current_cap
                    )
                    else 1,
                    _sticky_rank(a),
                    -(max(0, a.credits - a.reserved_credits) if a.credits is not None else -1),
                    a.last_used_at or 0.0,
                )
            )
            return candidates[0].profile

        candidates.sort(
            key=lambda a: (
                0
                if self.can_schedule_profile_now(
                    a.profile, a.egress_group, kind, cap=a.egress_current_cap
                )
                else 1,
                _sticky_rank(a),
                a.last_used_at or 0.0,
            )
        )
        return candidates[0].profile

    def _resolve_preferred_hit(
        self,
        candidates: Sequence[AccountHealth],
        *,
        kind: JobKind,
        preferred: str | None,
        exclude: frozenset[str],
        required_credits: int | None,
    ) -> str | None:
        preferred_hit = _match_preferred(candidates, preferred=preferred, exclude=exclude)
        if preferred_hit is None:
            return None
        pref_acc = next(a for a in candidates if a.profile == preferred_hit)
        return (
            preferred_hit if self._has_required_credits(pref_acc, kind, required_credits) else None
        )

    def _has_required_credits(
        self, account: AccountHealth, kind: JobKind, required_credits: int | None
    ) -> bool:
        needed = _needed_credits(self._settings, kind, required_credits)
        if needed <= 0 or account.credits is None:
            return True
        return max(0, account.credits - account.reserved_credits) >= needed

    def _could_have_required_credits(
        self, account: AccountHealth, kind: JobKind, required_credits: int | None
    ) -> bool:
        """True if ``account`` can satisfy credits now or once in-flight reservations settle."""
        needed = _needed_credits(self._settings, kind, required_credits)
        if needed <= 0 or account.credits is None:
            return True
        return account.credits >= needed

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
        now = self._clock()
        ready_at: list[float] = []
        snapshot = accounts if accounts is not None else self.snapshot_health()
        for account in snapshot:
            egress_until = account.egress_cooldown_until or 0.0
            account_until = account.cooldown_until or 0.0
            if (
                account.disabled
                or not account.cookies_present
                or account.profile in exclude
                or (account.cooldown_reason in AUTH_BLOCK_REASONS and account_until > now)
                or (pin_preferred and account.profile != preferred)
                or not self._could_have_required_credits(account, kind, required_credits)
            ):
                continue
            cap_until = _max_capability_cooldown(account, required_capabilities, now)
            ready_at.append(max(egress_until, account_until, cap_until))
        return max(0.0, min(ready_at) - now) if ready_at else None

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

        decision = classify_failover(outcome, self._settings)
        err_text = (outcome.error_detail or outcome.error_type or outcome.status or "").lower()
        clear_stale_proj = has_http_status(err_text, 404) or any(
            tok in err_text
            for tok in (
                "project not found",
                "no project found",
                "is not in this project's grid",
                "did not attach as a reference",
            )
        )
        if decision.capability is not None:
            cur_st = self._store.get_account_state(profile)
            updated_caps = merge_capability_cooldown(
                cur_st.get("capability_cooldowns_json"),
                capability=decision.capability,
                until=now + max(0.0, decision.cooldown_s),
                reason=decision.cooldown_reason or "capability_cooldown",
                now=now,
            )
            self._store.upsert_account_state(
                profile,
                capability_cooldowns_json=updated_caps,
                last_error=outcome.error_detail or outcome.error_type or outcome.status,
                last_used_at=now,
                clear_sticky_project=clear_stale_proj,
            )
        else:
            cd_reason = decision.cooldown_reason
            cd_s = decision.cooldown_s
            new_streak: int | None = None
            if cd_reason == "auth_required":
                cur_streak = int(self._store.get_account_state(profile).get("about_streak") or 0)
                new_streak = cur_streak + 1
                if new_streak >= self._settings.about_escalation_threshold:
                    cd_reason = "manual_verification_required"
                    cd_s = max(cd_s, self._settings.manual_verification_cooldown_s)
            cd_until = now + cd_s if cd_s > 0 else None
            self._store.upsert_account_state(
                profile,
                credits=0 if decision.mark_credits_zero else None,
                cooldown_until=cd_until,
                cooldown_reason=cd_reason,
                about_streak=new_streak,
                last_error=outcome.error_detail or outcome.error_type or outcome.status,
                last_used_at=now,
                clear_sticky_project=clear_stale_proj,
            )
            decision = FailoverDecision(
                retry_other_profile=decision.retry_other_profile,
                cooldown_s=cd_s,
                cooldown_reason=cd_reason,
                mark_credits_zero=decision.mark_credits_zero,
                capability=decision.capability,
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

    def _compute_failure_egress_update(
        self,
        *,
        egress: str,
        eg_st: dict[str, Any],
        decision: FailoverDecision,
        now: float,
    ) -> tuple[float, dict[str, Any]]:
        raw_mult = eg_st.get("backoff_multiplier")
        cur_mult = max(1.0, float(raw_mult)) if isinstance(raw_mult, (int, float)) else 1.0
        cur_streak = int(eg_st.get("consecutive_successes") or 0)
        if self._auto_gear_enabled():
            return self._auto_failure_updates(
                egress=egress, eg_st=eg_st, decision=decision, now=now, cur_mult=cur_mult
            )
        return self._manual_failure_updates(
            egress=egress,
            eg_st=eg_st,
            decision=decision,
            now=now,
            cur_mult=cur_mult,
            cur_streak=cur_streak,
        )

    def _auto_failure_updates(
        self,
        *,
        egress: str,
        eg_st: dict[str, Any],
        decision: FailoverDecision,
        now: float,
        cur_mult: float,
    ) -> tuple[float, dict[str, Any]]:
        override = self._egress_in_memory_activity(egress)
        if decision.cooldown_reason == "waf_unusual_activity":
            trans = transition_on_waf(
                eg_st,
                now=now,
                egress_waf_cooldown_cap_s=self._settings.egress_waf_cooldown_s,
                last_activity_override=override,
            )
            cd_until = (now + trans.egress_cooldown_s) if trans.egress_cooldown_s > 0 else None
            cd_reason = "egress_waf_unusual_activity" if trans.egress_cooldown_s > 0 else None
            return cur_mult, {
                "cooldown_until": cd_until,
                "cooldown_reason": cd_reason,
                "last_used_at": now,
                "speed_gear": trans.gear,
                "gear_clean_successes": trans.clean_successes,
                "waf_events_json": serialize_waf_events(trans.waf_events),
                "gear_reason": trans.reason,
            }
        if decision.cooldown_reason == "rate_limited":
            trans = transition_on_rate_limit(eg_st, now=now, last_activity_override=override)
            return cur_mult, {
                "last_used_at": now,
                "speed_gear": trans.gear,
                "gear_clean_successes": trans.clean_successes,
                "waf_events_json": serialize_waf_events(trans.waf_events),
                "gear_reason": trans.reason,
            }
        return cur_mult, {"last_used_at": now}

    def _manual_failure_updates(
        self,
        *,
        egress: str,
        eg_st: dict[str, Any],
        decision: FailoverDecision,
        now: float,
        cur_mult: float,
        cur_streak: int,
    ) -> tuple[float, dict[str, Any]]:
        if decision.cooldown_reason in ("waf_unusual_activity", "rate_limited"):
            new_mult = min(4.0, round(cur_mult * 1.8, 2))
            new_streak = 0
        else:
            new_mult = cur_mult
            new_streak = cur_streak

        new_cap: int | None = None
        new_clean: int | None = None
        if (
            decision.cooldown_reason == "waf_unusual_activity"
            and self._settings.adaptive_concurrency
        ):
            cur_cap = self._resolve_egress_cap(egress, eg_st=eg_st) or 1
            new_cap = max(1, cur_cap - 1)
            new_clean = 0

        updates: dict[str, Any] = {
            "last_used_at": now,
            "backoff_multiplier": new_mult,
            "consecutive_successes": new_streak,
            "current_cap": new_cap,
            "adaptive_clean_successes": new_clean,
        }
        if (
            decision.cooldown_reason == "waf_unusual_activity"
            and self._settings.egress_waf_cooldown_s > 0
        ):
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
        deduct: int | None = None
        if kind in ("video", "extend") and not outcome.skipped_existing:
            deduct = (
                outcome.quoted_credits
                if outcome.quoted_credits is not None
                else self._settings.min_video_credits
            )
        sticky_pid = (
            outcome.project_id if (self._settings.sticky_project and outcome.project_id) else None
        )
        clear_cap = (
            CAPABILITY_UPLOAD
            if (CAPABILITY_UPLOAD in capabilities and not outcome.skipped_existing)
            else None
        )
        self._store.apply_account_success_tx(
            profile,
            now=now,
            deduct_credits=deduct,
            sticky_project_id=sticky_pid,
            skipped_existing=outcome.skipped_existing,
            clear_capability=clear_cap,
        )
        self._store.apply_egress_update_tx(
            egress,
            lambda eg_st: (
                None,
                self._success_egress_updates(
                    profile=profile, outcome=outcome, kind=kind, now=now, egress=egress, eg_st=eg_st
                ),
            ),
        )
        self._egress_last_profile[egress] = profile

    def _success_egress_updates(
        self,
        *,
        profile: str,
        outcome: ExecutionOutcome,
        kind: JobKind,
        now: float,
        egress: str,
        eg_st: dict[str, Any],
    ) -> dict[str, Any]:
        raw_mult = eg_st.get("backoff_multiplier")
        cur_mult = max(1.0, float(raw_mult)) if isinstance(raw_mult, (int, float)) else 1.0
        cur_streak = int(eg_st.get("consecutive_successes") or 0)
        cur_vids = int(eg_st.get("videos_since_breather") or 0)
        new_streak = cur_streak + 1
        new_mult = cur_mult
        if cur_mult > 1.0 and new_streak >= 5:
            new_mult = max(1.0, round(cur_mult * 0.8, 2))
            new_streak = 0
        new_vids = cur_vids + (1 if kind in ("video", "extend") else 0)
        clear_cd = (eg_st.get("cooldown_until") or 0) <= now
        if self._auto_gear_enabled():
            trans = transition_on_success(
                eg_st,
                now=now,
                skipped_existing=outcome.skipped_existing,
                last_activity_override=self._egress_in_memory_activity(egress),
            )
            return {
                "last_used_at": now,
                "last_profile": profile,
                "videos_since_breather": new_vids,
                "speed_gear": trans.gear,
                "gear_clean_successes": trans.clean_successes,
                "waf_events_json": serialize_waf_events(trans.waf_events),
                "gear_reason": trans.reason,
                "clear_cooldown": clear_cd,
            }
        new_cap: int | None = None
        new_clean: int | None = None
        if self._settings.adaptive_concurrency and not outcome.skipped_existing:
            new_cap, new_clean = self._next_adaptive_success_cap(egress, eg_st)
        return {
            "last_used_at": now,
            "last_profile": profile,
            "backoff_multiplier": new_mult,
            "consecutive_successes": new_streak,
            "videos_since_breather": new_vids,
            "current_cap": new_cap,
            "adaptive_clean_successes": new_clean,
            "clear_cooldown": clear_cd,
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
    needed = _needed_credits(scheduler.settings, kind, required_credits)
    for acc in accounts:
        if (
            not acc.healthy
            or acc.profile in exclude
            or (pin_preferred and acc.profile != preferred)
            or _blocked_by_capability(acc, required_capabilities, ts)
        ):
            continue
        if needed > 0 and acc.credits is not None:
            reserved = max(acc.reserved_credits, scheduler.reserved_credits(acc.profile))
            if max(0, acc.credits - reserved) < needed:
                continue
        if scheduler.can_schedule_profile_now(
            acc.profile, acc.egress_group, kind, cap=acc.egress_current_cap
        ):
            return True
    return False


def _decrement_map(mapping: dict[str, int], key: str, amount: int = 1) -> None:
    rem = mapping.get(key, 0) - amount
    if rem <= 0:
        mapping.pop(key, None)
    else:
        mapping[key] = rem


def _blocked_by_capability(
    account: AccountHealth, required_capabilities: frozenset[str], now: float
) -> bool:
    if not required_capabilities or not account.capability_cooldowns:
        return False
    return any(
        cap in required_capabilities and until > now
        for cap, until, _reason in account.capability_cooldowns
    )


def _max_capability_cooldown(
    account: AccountHealth, required_capabilities: frozenset[str], now: float
) -> float:
    if not required_capabilities or not account.capability_cooldowns:
        return 0.0
    until_values = [
        until
        for cap, until, _reason in account.capability_cooldowns
        if cap in required_capabilities and until > now
    ]
    return max(until_values) if until_values else 0.0


def _compact_health_report(
    *,
    accounts: Sequence[AccountHealth],
    healthy_count: int,
    total_credits: int | None,
    usable_credits: int | None = None,
    recommended_image: str | None,
    recommended_video: str | None,
    warm_browsers: list[str],
    now: float,
) -> dict[str, Any]:
    """Token-lean health report omitting static config knobs and scheduling hints."""
    compact_profiles: list[dict[str, Any]] = []
    for acc in accounts:
        full = acc.to_dict(now=now)
        item: dict[str, Any] = {
            "profile": full["profile"],
            "healthy": full["healthy"],
            "credits": full["credits"],
            "credits_stale": full["credits_stale"],
            "busy": full["busy"],
            "disabled": full["disabled"],
        }
        if full["cooldown_remaining_s"] > 0:
            item["cooldown_remaining_s"] = full["cooldown_remaining_s"]
        if full["cooldown_reason"]:
            item["cooldown_reason"] = full["cooldown_reason"]
        if full["capability_cooldowns"]:
            item["capability_cooldowns"] = full["capability_cooldowns"]
        compact_profiles.append(item)
    return {
        "status": "ok" if healthy_count else "degraded",
        "total_profiles": len(accounts),
        "healthy_profiles": healthy_count,
        "busy_profiles": sum(1 for a in accounts if a.busy),
        "total_credits": total_credits,
        "usable_credits": usable_credits,
        "recommended_image_profile": recommended_image,
        "recommended_video_profile": recommended_video,
        "warm_browsers": warm_browsers,
        "profiles": compact_profiles,
    }
