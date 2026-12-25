"""Independent configuration for gflow-cli Plus (``GFLOW_PLUS_*`` env vars)."""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from gflow_cli.config import get_settings, validate_browser_proxy_url


class PlusSettings(BaseSettings):
    """Runtime settings for the multi-account pool and async batch runner."""

    model_config = SettingsConfigDict(env_prefix="GFLOW_PLUS_", extra="ignore")

    profiles: str = Field(default="", description="Comma-separated allowlist of profile names.")
    excluded_profiles: str = Field(
        default="", description="Comma-separated profile names excluded from auto scheduling."
    )
    min_video_credits: int = Field(
        default=20, ge=0, description="Minimum Veo credits required to route a video job."
    )
    credit_cache_ttl_s: float = Field(
        default=600.0, ge=0.0, description="Seconds to reuse cached balances before refreshing."
    )
    stagger_seconds: float = Field(
        default=2.5, ge=0.0, description="Minimum delay between browser cold-starts."
    )
    rate_limit_cooldown_s: float = Field(
        default=180.0, ge=0.0, description="Cooldown after HTTP 429 / rate-limit errors."
    )
    auth_error_cooldown_s: float = Field(
        default=1800.0, ge=0.0, description="Cooldown after auth expiry or /about recheck."
    )
    manual_verification_cooldown_s: float = Field(
        default=21600.0, ge=0.0, description="Extended cooldown after repeated /about escalations."
    )
    about_escalation_threshold: int = Field(
        default=2, ge=1, description="Consecutive /about failures before manual-verification block."
    )
    upload_drift_cooldown_s: float = Field(
        default=300.0, ge=0.0, description="Upload-only capability cooldown after selector drift."
    )
    transient_cooldown_s: float = Field(
        default=30.0, ge=0.0, description="Short cooldown after pre-submit transient errors."
    )
    waf_cooldown_s: float = Field(
        default=600.0, ge=0.0, description="Cooldown after Flow WAF PUBLIC_ERROR_UNUSUAL_ACTIVITY."
    )
    max_failover_attempts: int = Field(
        default=3, ge=1, le=10, description="Maximum distinct profile attempts for free failures."
    )
    no_profile_hold_s: float = Field(
        default=1800.0,
        ge=0.0,
        description="Seconds a job holds when all candidates are disabled/logged-out/auth-blocked.",
    )
    recovery_interval_s: float = Field(
        default=60.0, ge=0.0, description="Seconds between orphan-recovery passes in MCP server."
    )
    presubmit_watchdog_s: float = Field(
        default=480.0, ge=0.0, description="Pre-submit stall timeout before evict and failover."
    )
    default_wait_timeout_s: float = Field(
        default=25.0, ge=1.0, le=35.0, description="Default MCP wait cap (under 50s client limit)."
    )
    warm_browser_ttl_s: float = Field(
        default=600.0, ge=0.0, description="Idle seconds to keep per-profile Chrome warm."
    )
    hide_sync_tools: bool = Field(
        default=True, description="Hide legacy blocking MCP tools in favor of gflow_plus_submit_*."
    )
    profile_proxies: str = Field(
        default="",
        description="Comma-separated per-profile proxy map (profile=scheme://host:port).",
    )
    max_concurrent_per_egress: int = Field(
        default=0, ge=0, description="Static per-egress concurrency cap (0 = uncapped)."
    )
    adaptive_concurrency: bool = Field(
        default=True, description="Enable dynamic per-egress concurrency control."
    )
    speed_mode: Literal["auto", "manual"] = Field(
        default="auto",
        description="Egress pacing mode: 'auto' (G1-G5 gears) or 'manual' (legacy AIMD).",
    )
    adaptive_step_up_after: int = Field(
        default=8, ge=1, description="Clean successes before manual AIMD steps up concurrency."
    )
    egress_min_interval_s: float = Field(
        default=15.0, ge=0.0, description="Minimum spacing between video submits per egress IP."
    )
    image_egress_min_interval_s: float = Field(
        default=4.0, ge=0.0, description="Minimum spacing between image submits per egress IP."
    )
    egress_jitter_ratio: float = Field(
        default=0.4, ge=0.0, le=2.0, description="Random jitter ratio applied to egress spacing."
    )
    egress_breather_every: int = Field(
        default=7, ge=0, description="Insert breather pause every N video submits per egress."
    )
    egress_breather_s: float = Field(
        default=35.0, ge=0.0, description="Base breather pause duration in seconds."
    )
    egress_waf_cooldown_s: float = Field(
        default=180.0, ge=0.0, description="Egress-wide cooldown cap after WAF refusal."
    )
    sticky_profile_per_egress: bool = Field(
        default=True, description="Prefer last-used eligible account on the same egress IP."
    )
    sticky_project: bool = Field(
        default=True, description="Reuse one Flow project per batch/profile when omitted."
    )
    sticky_project_ttl_s: float = Field(
        default=3600.0, ge=0.0, description="Sticky Flow project TTL in seconds."
    )
    sticky_project_max_uses: int = Field(
        default=20, ge=0, description="Max completed jobs per sticky Flow project before rotating."
    )
    max_inflight_videos_per_profile: int = Field(
        default=2, ge=1, le=4, description="Max pipelined video renders per profile."
    )
    max_inflight_images_per_profile: int = Field(
        default=2, ge=1, le=4, description="Max pipelined image renders per profile."
    )
    state_db_path: Path | None = Field(
        default=None, description="Optional override path for Plus SQLite state DB."
    )

    @field_validator("profile_proxies", mode="before")
    @classmethod
    def _validate_profile_proxies(cls, value: object) -> str:
        if value is None or value == "":
            return ""
        if not isinstance(value, str):
            raise ValueError("GFLOW_PLUS_PROFILE_PROXIES must be a string")
        parse_profile_proxies(value)
        return value.strip()

    def parsed_profile_proxies(self) -> dict[str, str]:
        return parse_profile_proxies(self.profile_proxies)

    def allowlist(self) -> tuple[str, ...]:
        return _split_csv(self.profiles)

    def blocklist(self) -> frozenset[str]:
        return frozenset(_split_csv(self.excluded_profiles))

    def resolved_state_db_path(self) -> Path:
        return (
            self.state_db_path
            if self.state_db_path is not None
            else (get_settings().home / "plus_state.db")
        )


def parse_profile_proxies(raw: str) -> dict[str, str]:
    """Parse ``profile=proxy_url,...`` into a normalized ``{profile: proxy_url}`` map."""
    out: dict[str, str] = {}
    if not raw or not raw.strip():
        return out
    for entry in raw.replace(";", ",").split(","):
        if not (part := entry.strip()):
            continue
        if "=" not in part:
            raise ValueError(
                "GFLOW_PLUS_PROFILE_PROXIES entries must be 'profile=scheme://host:port' "
                "separated by commas"
            )
        profile_name, raw_proxy = part.split("=", 1)
        profile_name = profile_name.strip()
        if not profile_name:
            raise ValueError("GFLOW_PLUS_PROFILE_PROXIES entry has an empty profile name")
        normalized = validate_browser_proxy_url(raw_proxy)
        if normalized is None:
            raise ValueError(
                f"GFLOW_PLUS_PROFILE_PROXIES entry for {profile_name!r} has an empty proxy URL"
            )
        out[profile_name] = normalized
    return out


def _split_csv(raw: str) -> tuple[str, ...]:
    return tuple(dict.fromkeys(part.strip() for part in raw.split(",") if part.strip()))


@lru_cache(maxsize=1)
def get_plus_settings() -> PlusSettings:
    return PlusSettings()


def reset_plus_settings() -> None:
    get_plus_settings.cache_clear()
