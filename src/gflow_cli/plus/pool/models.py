"""Typed data structures for the multi-account pool and async job runner."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal

JobKind = Literal["image", "video", "upscale", "extend"]
JobStatus = Literal["queued", "running", "succeeded", "failed", "indeterminate", "cancelled"]
ChargedState = Literal["no", "maybe", "yes"]


@dataclass(frozen=True)
class AccountHealth:
    """Point-in-time health and scheduling state for one gflow profile."""

    profile: str
    email: str | None
    is_default: bool
    cookies_present: bool
    credits: int | None
    credits_checked_at: float | None
    busy: bool
    cooldown_until: float | None
    cooldown_reason: str | None
    last_error: str | None
    last_used_at: float | None
    healthy: bool
    disabled: bool = False
    proxy: str | None = None
    egress_group: str = "direct"
    egress_busy: bool = False
    egress_current_cap: int | None = None
    egress_cooldown_until: float | None = None
    egress_cooldown_reason: str | None = None
    sticky_project_id: str | None = None
    sticky_project_uses: int = 0
    inflight_videos: int = 0
    inflight_images: int = 0
    credits_attempt_at: float | None = None
    credits_stale: bool = False
    reserved_credits: int = 0
    capability_cooldowns: tuple[tuple[str, float, str], ...] = ()
    about_streak: int = 0

    def to_dict(self, *, now: float) -> dict[str, Any]:
        remaining = 0.0
        if self.cooldown_until is not None and self.cooldown_until > now:
            remaining = round(self.cooldown_until - now, 1)
        egress_remaining = 0.0
        if self.egress_cooldown_until is not None and self.egress_cooldown_until > now:
            egress_remaining = round(self.egress_cooldown_until - now, 1)
        effective_remaining = max(remaining, egress_remaining)
        if self.disabled:
            reason: str | None = "manually_disabled"
        elif remaining > 0:
            reason = self.cooldown_reason
        elif egress_remaining > 0:
            reason = self.egress_cooldown_reason or "egress_waf_cooldown"
        else:
            reason = None
        credits_age_s = (
            round(max(0.0, now - self.credits_checked_at), 1)
            if self.credits_checked_at is not None
            else None
        )
        available_credits = (
            max(0, self.credits - self.reserved_credits) if self.credits is not None else None
        )
        active_caps = {
            cap: {"remaining_s": round(until - now, 1), "reason": cap_reason}
            for cap, until, cap_reason in self.capability_cooldowns
            if until > now
        }
        return {
            "profile": self.profile,
            "email": self.email,
            "is_default": self.is_default,
            "cookies_present": self.cookies_present,
            "credits": self.credits,
            "credits_checked_at": self.credits_checked_at,
            "credits_age_s": credits_age_s,
            "credits_stale": self.credits_stale,
            "reserved_credits": self.reserved_credits,
            "available_credits": available_credits,
            "busy": self.busy,
            "inflight_videos": self.inflight_videos,
            "inflight_images": self.inflight_images,
            "disabled": self.disabled,
            "proxy": self.proxy,
            "egress_group": self.egress_group,
            "egress_busy": self.egress_busy,
            "egress_cooldown_remaining_s": egress_remaining,
            "sticky_project_id": self.sticky_project_id,
            "sticky_project_uses": self.sticky_project_uses,
            "cooldown_remaining_s": effective_remaining,
            "cooldown_reason": reason,
            "capability_cooldowns": active_caps,
            "about_streak": self.about_streak,
            "last_error": self.last_error,
            "healthy": self.healthy,
        }


@dataclass(frozen=True)
class AttemptRecord:
    """One profile attempt recorded on a PoolJob for observability and auditing."""

    profile: str
    status: Literal["succeeded", "failed", "indeterminate"]
    error_type: str | None = None
    error_detail: str | None = None
    charged: ChargedState = "no"
    started_at: str = ""
    finished_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "profile": self.profile,
            "status": self.status,
            "error_type": self.error_type,
            "error_detail": self.error_detail,
            "charged": self.charged,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
        }


@dataclass(frozen=True)
class ExecutionOutcome:
    """Result of executing one generation payload against one concrete profile."""

    status: Literal["succeeded", "failed", "indeterminate"]
    profile: str
    media_id: str | None = None
    project_id: str | None = None
    display_name: str | None = None
    quoted_credits: int | None = None
    output_paths: tuple[str, ...] = ()
    model: str | None = None
    aspect: str | None = None
    duration: float | None = None
    error_type: str | None = None
    error_detail: str | None = None
    charged: ChargedState = "no"
    exit_code: int | None = None
    skipped_existing: bool = False

    def ledger_dict(self) -> dict[str, Any]:
        """Standard delivery ledger aligned with multi-account production tracking."""
        data: dict[str, Any] = {
            "profile": self.profile,
            "media_id": self.media_id,
            "output_paths": list(self.output_paths),
            "model": self.model,
            "aspect": self.aspect,
            "duration": self.duration,
            "skipped_existing": self.skipped_existing,
        }
        if self.project_id:
            data["project_id"] = self.project_id
        if self.display_name:
            data["display_name"] = self.display_name
        if self.quoted_credits is not None:
            data["quoted_credits"] = self.quoted_credits
        return data


def _empty_attempts() -> list[dict[str, Any]]:
    return []


def _empty_deps() -> list[str]:
    return []


@dataclass
class PoolJob:
    """Persistent state of an async multi-account generation job."""

    job_id: str
    kind: JobKind
    task_type: str
    status: JobStatus
    payload: dict[str, Any]
    batch_id: str | None = None
    label: str | None = None
    preferred_profile: str | None = None
    assigned_profile: str | None = None
    result: dict[str, Any] | None = None
    error: dict[str, Any] | None = None
    may_have_spent: bool = False
    attempts: list[dict[str, Any]] = field(default_factory=_empty_attempts)
    depends_on: list[str] = field(default_factory=_empty_deps)
    created_at: str = ""
    updated_at: str = ""
    owner: str | None = None
    superseded_by: str | None = None
    skip_if_exists: bool = True

    def to_public_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "job_id": self.job_id,
            "batch_id": self.batch_id,
            "label": self.label,
            "kind": self.kind,
            "task_type": self.task_type,
            "status": self.status,
            "profile": self.assigned_profile,
            "result": self.result,
            "error": self.error,
            "may_have_spent": self.may_have_spent,
            "attempts": self.attempts,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }
        if self.depends_on:
            data["depends_on"] = list(self.depends_on)
        if self.superseded_by:
            data["superseded_by"] = self.superseded_by
        return data

    def to_brief_dict(self) -> dict[str, Any]:
        """Compact polling view (omits attempt traces and timestamps to save tokens)."""
        data: dict[str, Any] = {
            "job_id": self.job_id,
            "label": self.label,
            "status": self.status,
            "profile": self.assigned_profile,
            "result": self.result,
            "error": self.error,
            "may_have_spent": self.may_have_spent,
        }
        if self.depends_on:
            data["depends_on"] = list(self.depends_on)
        if self.superseded_by:
            data["superseded_by"] = self.superseded_by
        return data
