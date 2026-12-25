"""Typed data structures, shared time/JSON helpers, and JobSpec payload builders."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from difflib import get_close_matches
from typing import Any, Literal, cast

JobKind = Literal["image", "video", "upscale", "extend"]
JobStatus = Literal["queued", "running", "succeeded", "failed", "indeterminate", "cancelled"]
ChargedState = Literal["no", "maybe", "yes"]

ALL_JOB_STATUSES: tuple[str, ...] = (
    "queued",
    "running",
    "succeeded",
    "failed",
    "indeterminate",
    "cancelled",
)
TERMINAL_JOB_STATUSES: frozenset[JobStatus] = frozenset(
    {"succeeded", "failed", "indeterminate", "cancelled"}
)
VALID_JOB_KINDS: frozenset[str] = frozenset({"image", "video", "upscale", "extend"})

_COMMON_BATCH_KEYS: frozenset[str] = frozenset(
    {
        "kind",
        "mode",
        "task_type",
        "label",
        "profile",
        "depends_on",
        "skip_if_exists",
        "out_file",
        "output_file",
        "out_dir",
        "project_id",
        "project_name",
    }
)


def iso_utc(dt: datetime) -> str:
    """Format ``dt`` as UTC ISO-8601 millisecond timestamp ending in ``Z``."""
    return dt.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def utc_now_iso() -> str:
    """Return current UTC timestamp formatted via :func:`iso_utc`."""
    return iso_utc(datetime.now(UTC))


def parse_iso_utc(raw: object) -> datetime | None:
    """Parse an ISO-8601 timestamp string into a timezone-aware UTC ``datetime``."""
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def parse_json_dict(raw: object) -> dict[str, Any]:
    """Decode a JSON object string into a ``dict``; return ``{}`` on invalid/non-dict input."""
    if not isinstance(raw, str) or not raw.strip():
        return {}
    try:
        parsed = json.loads(raw)
    except ValueError:
        return {}
    return cast("dict[str, Any]", parsed) if isinstance(parsed, dict) else {}


def parse_capability_dict(raw: object, *, now: float) -> dict[str, dict[str, Any]]:
    """Decode ``capability_cooldowns_json`` and keep only entries active past ``now``."""
    parsed: Any = parse_json_dict(raw) if isinstance(raw, str) else raw
    if not isinstance(parsed, dict):
        return {}
    kept: dict[str, dict[str, Any]] = {}
    for key, val in cast("dict[str, Any]", parsed).items():
        if not isinstance(val, dict):
            continue
        entry = cast("dict[str, Any]", val)
        until = entry.get("until")
        if isinstance(until, (int, float)) and not isinstance(until, bool) and float(until) > now:
            kept[str(key)] = {"until": float(until), "reason": str(entry.get("reason") or "")}
    return kept


def remove_capability_cooldown(raw: object, *, capability: str, now: float) -> str:
    """Remove one capability cooldown while pruning expired entries."""
    active = parse_capability_dict(raw, now=now)
    active.pop(capability, None)
    return json.dumps(active, separators=(",", ":"))


@dataclass(frozen=True)
class JobSpec:
    """Declarative batch/MCP/CLI schema for one pool ``JobKind``."""

    kind: JobKind
    optional_keys: tuple[str, ...]
    extra_keys: tuple[str, ...] = ()
    aliases: tuple[tuple[str, str], ...] = ()

    @property
    def allowed_keys(self) -> frozenset[str]:
        return (
            _COMMON_BATCH_KEYS
            | frozenset(self.optional_keys)
            | frozenset(self.extra_keys)
            | frozenset(alias for alias, _ in self.aliases)
        )

    def reject_unknown_keys(self, item: Mapping[str, Any]) -> None:
        """Fail fast on misspelled batch item keys with close-match suggestions."""
        allowed = self.allowed_keys
        unknown = sorted(k for k in item if k not in allowed)
        if not unknown:
            return
        allowed_list = sorted(allowed)
        hints = [
            f"{k!r} (did you mean {m[0]!r}?)"
            if (m := get_close_matches(k, allowed_list, 1, 0.55))
            else repr(k)
            for k in unknown
        ]
        raise ValueError(f"Unknown field(s) for {self.kind} batch item: {', '.join(hints)}")

    def copy_optional(self, source: Mapping[str, Any], payload: dict[str, Any]) -> dict[str, Any]:
        """Copy non-None optional fields and canonicalize aliases into ``payload``."""
        for key in self.optional_keys:
            if (val := source.get(key)) is not None:
                payload[key] = val
        for alias, canonical in self.aliases:
            if canonical not in payload and (val := source.get(alias)) is not None:
                payload[canonical] = val
        if out_file := (source.get("output_file") or source.get("out_file")):
            payload["output_file"] = str(out_file)
        return payload


IMAGE_JOB_SPEC = JobSpec(
    kind="image",
    optional_keys=(
        "refs",
        "reference_entities",
        "reference_entity_names",
        "project_id",
        "project_name",
        "out_dir",
        "resolution",
        "thinking_level",
    ),
    extra_keys=("prompt", "aspect", "model", "count", "ref_paths", "reference_images"),
)
VIDEO_JOB_SPEC = JobSpec(
    kind="video",
    optional_keys=(
        "end_image",
        "duration",
        "max_credits",
        "reference_images",
        "reference_videos",
        "reference_entities",
        "reference_entity_names",
        "project_id",
        "project_name",
        "out_dir",
        "resolution",
        "strip_audio",
    ),
    extra_keys=("prompt", "aspect", "model", "count", "start_image", "initial_frame"),
)
UPSCALE_JOB_SPEC = JobSpec(
    kind="upscale",
    optional_keys=("project_id", "out_dir"),
    extra_keys=("media_id", "media_kind", "scale"),
    aliases=(("project", "project_id"),),
)
EXTEND_JOB_SPEC = JobSpec(
    kind="extend",
    optional_keys=("aspect", "project_id", "max_credits", "out_dir"),
    extra_keys=("media_id", "prompt"),
    aliases=(("project", "project_id"),),
)


def classify_item_kind(item: Mapping[str, Any]) -> JobKind:
    """Classify an item dict into one of the four ``JobKind`` values."""
    raw_kind = str(item.get("kind") or "").strip().lower()
    raw_mode = str(item.get("mode") or item.get("task_type") or "").strip().lower()
    if raw_kind in ("upscale_image", "upscale_video", "upscale") or raw_mode in (
        "upscale_image",
        "upscale_video",
    ):
        return "upscale"
    if raw_kind in ("extend", "extend_video") or raw_mode in ("extend", "extend_video"):
        return "extend"
    return "image" if (raw_kind == "image" or raw_mode in ("t2i", "i2i")) else "video"


def infer_upscale_task_type(
    item: Mapping[str, Any], *, upstream_kind: JobKind | None = None
) -> str:
    """Infer ``upscale_image`` vs ``upscale_video`` from kind, mode, media_kind, or scale."""
    raw_kind = str(item.get("kind") or "").strip().lower()
    raw_mode = str(item.get("mode") or item.get("task_type") or "").strip().lower()
    for explicit in ("upscale_image", "upscale_video"):
        if raw_kind == explicit or raw_mode == explicit:
            return explicit
    media_kind = str(item.get("media_kind") or "").strip().lower()
    if media_kind in ("image", "video"):
        return f"upscale_{media_kind}"
    scale = str(item.get("scale") or "").strip().lower()
    if scale in ("1080p", "720p", "270p"):
        return "upscale_video"
    if scale == "2k":
        return "upscale_image"
    return "upscale_video" if upstream_kind in ("video", "extend") else "upscale_image"


def infer_video_mode(item: Mapping[str, Any]) -> str:
    """Infer ``i2v``, ``r2v``, or ``t2v`` from video payload inputs."""
    if item.get("start_image") or item.get("initial_frame") or item.get("end_image"):
        return "i2v"
    if (
        item.get("reference_images")
        or item.get("reference_videos")
        or item.get("reference_entities")
    ):
        return "r2v"
    return "t2v"


def is_video_item(item: Mapping[str, Any]) -> bool:
    """True when a batch item writes video output (local-only confinement rule)."""
    kind = classify_item_kind(item)
    if kind == "image":
        return False
    return infer_upscale_task_type(item) == "upscale_video" if kind == "upscale" else True


def build_image_payload(item: Mapping[str, Any], *, require_prompt: bool = True) -> dict[str, Any]:
    """Build a canonical image generation payload from MCP or batch inputs."""
    prompt = str(item.get("prompt") or "")
    if require_prompt and not (prompt := prompt.strip()):
        raise ValueError("image batch item requires a non-empty 'prompt'")
    payload: dict[str, Any] = {
        "prompt": prompt,
        "aspect": item.get("aspect", "9:16"),
        "model": item.get("model", "nano3"),
        "count": int(item.get("count", 1)),
    }
    if ref_paths := list(item.get("ref_paths") or item.get("reference_images") or []):
        payload["ref_paths"] = ref_paths
    return IMAGE_JOB_SPEC.copy_optional(item, payload)


def build_video_payload(
    item: Mapping[str, Any], *, mode: str | None = None, require_prompt: bool = True
) -> dict[str, Any]:
    """Build a canonical video generation payload from MCP or batch inputs."""
    prompt = str(item.get("prompt") or "")
    if require_prompt and not (prompt := prompt.strip()):
        raise ValueError("video batch item requires a non-empty 'prompt'")
    payload: dict[str, Any] = {
        "prompt": prompt,
        "mode": mode or infer_video_mode(item),
        "aspect": item.get("aspect", "9:16"),
        "model": item.get("model", "omni-1.2-flash"),
        "count": int(item.get("count", 1)),
    }
    if start := (item.get("start_image") or item.get("initial_frame")):
        payload["start_image"] = str(start)
    return VIDEO_JOB_SPEC.copy_optional(item, payload)


def build_upscale_payload(item: Mapping[str, Any], task_type: str) -> dict[str, Any]:
    """Build a canonical upscale payload from CLI, MCP, or batch inputs."""
    default_scale = "2k" if task_type == "upscale_image" else "1080p"
    payload: dict[str, Any] = {
        "media_id": str(item.get("media_id") or ""),
        "scale": str(item.get("scale") or default_scale).strip().lower(),
    }
    return UPSCALE_JOB_SPEC.copy_optional(item, payload)


def build_extend_payload(item: Mapping[str, Any]) -> dict[str, Any]:
    """Build a canonical video-extend payload from CLI, MCP, or batch inputs."""
    payload: dict[str, Any] = {
        "media_id": str(item.get("media_id") or ""),
        "prompt": str(item.get("prompt") or ""),
    }
    return EXTEND_JOB_SPEC.copy_optional(item, payload)


def _remaining_s(until: float | None, now: float) -> float:
    return round(until - now, 1) if until is not None and until > now else 0.0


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
        remaining = _remaining_s(self.cooldown_until, now)
        egress_remaining = _remaining_s(self.egress_cooldown_until, now)
        reason = (
            "manually_disabled"
            if self.disabled
            else (
                self.cooldown_reason
                if remaining > 0
                else (
                    (self.egress_cooldown_reason or "egress_waf_cooldown")
                    if egress_remaining > 0
                    else None
                )
            )
        )
        return {
            "profile": self.profile,
            "email": self.email,
            "is_default": self.is_default,
            "cookies_present": self.cookies_present,
            "credits": self.credits,
            "credits_checked_at": self.credits_checked_at,
            "credits_age_s": (
                round(max(0.0, now - self.credits_checked_at), 1)
                if self.credits_checked_at is not None
                else None
            ),
            "credits_stale": self.credits_stale,
            "reserved_credits": self.reserved_credits,
            "available_credits": (
                max(0, self.credits - self.reserved_credits) if self.credits is not None else None
            ),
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
            "cooldown_remaining_s": max(remaining, egress_remaining),
            "cooldown_reason": reason,
            "capability_cooldowns": {
                cap: {"remaining_s": round(until - now, 1), "reason": cap_reason}
                for cap, until, cap_reason in self.capability_cooldowns
                if until > now
            },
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
        return asdict(self)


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
    attempts: list[dict[str, Any]] = field(default_factory=lambda: [])
    depends_on: list[str] = field(default_factory=lambda: [])
    created_at: str = ""
    updated_at: str = ""
    owner: str | None = None
    superseded_by: str | None = None
    skip_if_exists: bool = True

    def _with_lineage(self, data: dict[str, Any]) -> dict[str, Any]:
        if self.depends_on:
            data["depends_on"] = list(self.depends_on)
        if self.superseded_by:
            data["superseded_by"] = self.superseded_by
        return data

    def to_public_dict(self) -> dict[str, Any]:
        return {
            **self.to_brief_dict(),
            "batch_id": self.batch_id,
            "kind": self.kind,
            "task_type": self.task_type,
            "attempts": self.attempts,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }

    def to_brief_dict(self) -> dict[str, Any]:
        """Compact polling view (omits attempt traces and timestamps to save tokens)."""
        return self._with_lineage(
            {
                "job_id": self.job_id,
                "label": self.label,
                "status": self.status,
                "profile": self.assigned_profile,
                "result": self.result,
                "error": self.error,
                "may_have_spent": self.may_have_spent,
            }
        )
