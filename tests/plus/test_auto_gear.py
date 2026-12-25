"""Tests for the 5-gear automatic speed controller (G1-G5) and two-tier WAF braking."""

from __future__ import annotations

import asyncio
import sqlite3
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from gflow_cli.cli import main as cli_main
from gflow_cli.config import reset_settings
from gflow_cli.plus import cli_plus
from gflow_cli.plus.config import PlusSettings, reset_plus_settings
from gflow_cli.plus.pool.browser_pool import WarmBrowserPool
from gflow_cli.plus.pool.manager import PoolJobManager
from gflow_cli.plus.pool.models import ExecutionOutcome
from gflow_cli.plus.pool.scheduler import AccountPoolScheduler
from gflow_cli.plus.pool.state_store import PlusStateStore
from gflow_cli.profile_store import ProfileMeta


def _profiles(tmp_path: Path, *names: str) -> list[ProfileMeta]:
    return [
        ProfileMeta(
            name=name,
            profile_dir=tmp_path / f"p_{name}",
            cookies_present=True,
            last_used_at=None,
            is_default=(idx == 0),
            google_account=f"{name}@example.com",
        )
        for idx, name in enumerate(names)
    ]


def _make_auto_pool(
    tmp_path: Path,
    *,
    names: tuple[str, ...] = ("acc_a", "acc_b", "acc_c", "acc_d"),
    now_ref: list[float] | None = None,
    sleeps: list[float] | None = None,
    executor: Any = None,
    **overrides: Any,
) -> tuple[PoolJobManager, AccountPoolScheduler, list[float]]:
    clock_box = now_ref if now_ref is not None else [10_000.0]

    async def fake_sleep(seconds: float) -> None:
        if sleeps is not None:
            sleeps.append(seconds)
        clock_box[0] += seconds

    async def fake_inspect(name: str, *, refresh: bool = False) -> dict[str, Any]:
        del refresh
        return {"profile": name, "authenticated": True, "credits": 5000}

    async def default_exec(profile: str, _t: str, _pl: dict[str, Any]) -> ExecutionOutcome:
        return ExecutionOutcome(status="succeeded", profile=profile)

    defaults: dict[str, Any] = {
        "state_db_path": tmp_path / "plus_state.db",
        "stagger_seconds": 0.0,
        "egress_jitter_ratio": 0.0,
    }
    defaults.update(overrides)
    settings = PlusSettings(**defaults)
    store = PlusStateStore(tmp_path / "plus_state.db")
    scheduler = AccountPoolScheduler(
        store=store,
        settings=settings,
        profile_lister=lambda: _profiles(tmp_path, *names),
        credits_inspector=fake_inspect,
        clock=lambda: clock_box[0],
        sleeper=fake_sleep if sleeps is not None else asyncio.sleep,
        jitter_range=lambda _spec: (0.0, 0.0),
        browser_pool=WarmBrowserPool(settings=settings),
    )
    manager = PoolJobManager(
        scheduler=scheduler,
        executor=executor or default_exec,
        settings=settings,
        store=store,
    )
    return manager, scheduler, clock_box


def _waf_outcome(profile: str, *, error_type: str = "waf-rejection") -> ExecutionOutcome:
    return ExecutionOutcome(
        status="failed",
        profile=profile,
        error_type=error_type,
        error_detail="PUBLIC_ERROR_UNUSUAL_ACTIVITY",
        charged="no",
    )


def _rate_limit_outcome(profile: str) -> ExecutionOutcome:
    return ExecutionOutcome(
        status="failed",
        profile=profile,
        error_type="rate-limit",
        error_detail="HTTP 429",
        charged="no",
    )


def test_auto_gear_default_config_and_cap_clamping(tmp_path: Path) -> None:
    assert PlusSettings().speed_mode == "auto"

    _, sched4, _ = _make_auto_pool(tmp_path / "four")
    report4 = sched4.health_report()
    assert report4["speed_mode"] == "auto"
    eg4 = report4["egress_groups"][0]
    assert eg4["speed_mode"] == "auto"
    assert eg4["gear"] == 3
    assert eg4["gear_label"] == "G3 (cruise)"
    assert eg4["current_cap"] == 3
    assert eg4["next_upshift_in"] == 6
    assert eg4["recent_wafs_5m"] == 0

    # Dedicated single-profile egress clamps cap to 1 while keeping G3 gear pacing
    _, sched1, _ = _make_auto_pool(tmp_path / "one", names=("acc_a",))
    eg1 = sched1.health_report()["egress_groups"][0]
    assert eg1["gear"] == 3
    assert eg1["current_cap"] == 1

    # Explicit max_concurrent_per_egress acts as hard ceiling
    _, capped, _ = _make_auto_pool(tmp_path / "capped", max_concurrent_per_egress=2)
    assert capped.health_report()["egress_groups"][0]["current_cap"] == 2

    # adaptive_concurrency=False leaves concurrency static
    _, static, _ = _make_auto_pool(
        tmp_path / "static",
        adaptive_concurrency=False,
        max_concurrent_per_egress=0,
    )
    assert static.health_report()["egress_groups"][0]["current_cap"] is None


def test_auto_gear_upshift_ladder_and_skipped_existing_ignored(tmp_path: Path) -> None:
    _, sched, clock = _make_auto_pool(tmp_path)

    # Skipped existing outputs must not advance clean streak
    for _ in range(10):
        sched.record_attempt(
            "acc_a", ExecutionOutcome(status="succeeded", profile="acc_a", skipped_existing=True)
        )
    assert sched.health_report()["egress_groups"][0]["gear"] == 3
    assert sched.health_report()["egress_groups"][0]["next_upshift_in"] == 6

    # 6 clean successes: G3 -> G4 (cap 4)
    for step in range(5):
        clock[0] += 5.0
        sched.record_attempt("acc_a", ExecutionOutcome(status="succeeded", profile="acc_a"))
        eg = sched.health_report()["egress_groups"][0]
        assert eg["gear"] == 3
        assert eg["next_upshift_in"] == 5 - step

    clock[0] += 5.0
    sched.record_attempt("acc_a", ExecutionOutcome(status="succeeded", profile="acc_a"))
    eg_g4 = sched.health_report()["egress_groups"][0]
    assert eg_g4["gear"] == 4
    assert eg_g4["gear_label"] == "G4 (fast)"
    assert eg_g4["current_cap"] == 4
    assert eg_g4["next_upshift_in"] == 10
    assert eg_g4["gear_reason"] == "upshift_clean_streak"

    # 10 clean successes: G4 -> G5 (top gear)
    for _ in range(10):
        clock[0] += 5.0
        sched.record_attempt("acc_a", ExecutionOutcome(status="succeeded", profile="acc_a"))
    eg_g5 = sched.health_report()["egress_groups"][0]
    assert eg_g5["gear"] == 5
    assert eg_g5["gear_label"] == "G5 (turbo)"
    assert eg_g5["current_cap"] == 4
    assert eg_g5["next_upshift_in"] is None

    # Further successes stay capped at G5
    clock[0] += 5.0
    sched.record_attempt("acc_a", ExecutionOutcome(status="succeeded", profile="acc_a"))
    assert sched.health_report()["egress_groups"][0]["gear"] == 5


@pytest.mark.asyncio
async def test_auto_gear_pacing_separates_image_and_video_switch_gaps(tmp_path: Path) -> None:
    sleeps: list[float] = []
    _, sched, clock = _make_auto_pool(tmp_path, sleeps=sleeps, egress_breather_every=2)

    # G3 (cruise): img 3.5s / img_switch 7.0s | vid 15.0s / vid_switch 15.0s | breather 25.0s
    assert await sched.wait_egress_pacing("direct", "acc_a", kind="image") == 0.0
    assert await sched.wait_egress_pacing("direct", "acc_a", kind="image") == pytest.approx(3.5)

    # Simulate acc_a finishing an image, then switching to acc_b for another image -> 7.0s (NOT 15s)
    sched.note_egress_finished("direct", "acc_a")
    w_img_switch = await sched.wait_egress_pacing("direct", "acc_b", kind="image")
    assert w_img_switch == pytest.approx(7.0)

    # Video submit uses G3 video gap 15.0s
    w_vid = await sched.wait_egress_pacing("direct", "acc_b", kind="video")
    assert w_vid == pytest.approx(15.0)

    # Video breather at G3 = 25.0s after 2 videos
    vid_ok = ExecutionOutcome(status="succeeded", profile="acc_b")
    sched.record_attempt("acc_b", vid_ok, kind="video")
    sched.record_attempt("acc_b", vid_ok, kind="video")
    w_breather_g3 = await sched.wait_egress_pacing("direct", "acc_b", kind="video")
    assert w_breather_g3 == pytest.approx(25.0)

    # Jump to G5 and verify turbo timings: img 2.0s / switch 3.5s | vid 10.0s / switch 12.0s
    sched.store.upsert_egress_state("direct", speed_gear=5, videos_since_breather=0)
    clock[0] += 100.0
    assert await sched.wait_egress_pacing("direct", "acc_a", kind="image") == 0.0
    assert await sched.wait_egress_pacing("direct", "acc_a", kind="image") == pytest.approx(2.0)
    sched.note_egress_finished("direct", "acc_a")
    assert await sched.wait_egress_pacing("direct", "acc_b", kind="image") == pytest.approx(3.5)
    assert await sched.wait_egress_pacing("direct", "acc_b", kind="video") == pytest.approx(10.0)
    sched.note_egress_finished("direct", "acc_b")
    assert await sched.wait_egress_pacing("direct", "acc_c", kind="video") == pytest.approx(12.0)

    # Jump to G1 and verify crawl timings + NO backoff_multiplier stacking
    sched.store.upsert_egress_state(
        "direct", speed_gear=1, backoff_multiplier=3.5, videos_since_breather=2
    )
    clock[0] += 100.0
    assert await sched.wait_egress_pacing("direct", "acc_a", kind="image") == 0.0
    assert await sched.wait_egress_pacing("direct", "acc_a", kind="image") == pytest.approx(10.0)
    sched.note_egress_finished("direct", "acc_a")
    assert await sched.wait_egress_pacing("direct", "acc_b", kind="image") == pytest.approx(15.0)
    # Breather at G1 = 45.0s (not 45 * 3.5)
    assert await sched.wait_egress_pacing("direct", "acc_b", kind="video") == pytest.approx(45.0)


@pytest.mark.asyncio
async def test_auto_gear_explicit_zero_knobs_disable_waits_and_cooldowns(tmp_path: Path) -> None:
    sleeps: list[float] = []
    _, sched, _ = _make_auto_pool(
        tmp_path,
        sleeps=sleeps,
        image_egress_min_interval_s=0.0,
        egress_min_interval_s=0.0,
        egress_breather_every=0,
        egress_waf_cooldown_s=0.0,
    )
    assert await sched.wait_egress_pacing("direct", "acc_a", kind="image") == 0.0
    assert await sched.wait_egress_pacing("direct", "acc_b", kind="image") == 0.0
    assert await sched.wait_egress_pacing("direct", "acc_a", kind="video") == 0.0

    # Even 3 WAFs in 5 min respect egress_waf_cooldown_s=0.0 (no egress freeze)
    for prof in ("acc_a", "acc_b", "acc_c"):
        sched.record_attempt(prof, _waf_outcome(prof))
    eg = sched.health_report()["egress_groups"][0]
    assert eg["gear"] == 1
    assert eg["cooldown_remaining_s"] == 0.0


def test_continuous_flow_two_tier_waf_braking_and_window_expiry(tmp_path: Path) -> None:
    _, sched, clock = _make_auto_pool(tmp_path)
    # Start at G5 to verify G5 -> G3 soft drop on 1st WAF
    sched.store.upsert_egress_state("direct", speed_gear=5, gear_clean_successes=4)

    # 1st WAF in 5 min: soft brake -> G5 -> G3, 0s egress freeze, sibling profiles stay healthy!
    sched.record_attempt("acc_a", _waf_outcome("acc_a"))
    eg1 = sched.health_report()["egress_groups"][0]
    assert eg1["gear"] == 3
    assert eg1["gear_reason"] == "soft_brake_waf_1"
    assert eg1["cooldown_remaining_s"] == 0.0
    assert eg1["recent_wafs_5m"] == 1
    assert sched.store.get_account_state("acc_a")["cooldown_until"] == clock[0] + 600.0
    assert sched.pick_profile("image") in {"acc_b", "acc_c", "acc_d"}

    # 2nd WAF within 5 min: medium brake -> 45s egress pause, gear drops to G2
    clock[0] += 60.0
    sched.record_attempt("acc_b", _waf_outcome("acc_b"))
    eg2 = sched.health_report()["egress_groups"][0]
    assert eg2["gear"] == 2
    assert eg2["gear_reason"] == "medium_brake_waf_2"
    assert eg2["cooldown_remaining_s"] == pytest.approx(45.0)
    assert eg2["recent_wafs_5m"] == 2
    assert sched.pick_profile("image") is None  # all profiles paused during 45s cooldown

    # In-flight success finishing during active 45s cooldown must NOT clear cooldown or upshift!
    clock[0] += 10.0
    sched.record_attempt("acc_c", ExecutionOutcome(status="succeeded", profile="acc_c"))
    eg_mid = sched.health_report()["egress_groups"][0]
    assert eg_mid["cooldown_remaining_s"] == pytest.approx(35.0)
    assert eg_mid["gear"] == 2
    assert eg_mid["next_upshift_in"] == 4  # streak did not advance during cooldown

    # 3rd WAF within 5 min: hard brake -> 120s egress pause, straight to G1
    clock[0] += 50.0
    sched.record_attempt("acc_c", _waf_outcome("acc_c", error_type="recaptcha-failed"))
    eg3 = sched.health_report()["egress_groups"][0]
    assert eg3["gear"] == 1
    assert eg3["gear_reason"] == "hard_brake_waf_storm"
    assert eg3["cooldown_remaining_s"] == pytest.approx(120.0)
    assert eg3["recent_wafs_5m"] == 3

    # At 120s post-cooldown (WAFs still in 5m window) and 240s post-cooldown (gap < 300s),
    # idle warmup must NOT fire yet.
    clock[0] += 240.0
    eg_waf_in_window = sched.health_report()["egress_groups"][0]
    assert eg_waf_in_window["gear"] == 1
    assert eg_waf_in_window["cooldown_remaining_s"] == 0.0
    assert eg_waf_in_window["recent_wafs_5m"] >= 1

    clock[0] += 120.0  # 360s after 3rd WAF = 240s post-cooldown (< 300s quiet requirement)
    eg_too_soon = sched.health_report()["egress_groups"][0]
    assert eg_too_soon["gear"] == 1
    assert eg_too_soon["cooldown_remaining_s"] == 0.0
    assert eg_too_soon["recent_wafs_5m"] == 0

    # Wait > 300s after cooldown expires (421s total after 3rd WAF) -> idle warmup to G3
    clock[0] += 61.0
    eg_warm = sched.health_report()["egress_groups"][0]
    assert eg_warm["gear"] == 3
    assert eg_warm["recent_wafs_5m"] == 0
    assert eg_warm["cooldown_remaining_s"] == 0.0

    # A new WAF after > 5 min is treated as 1st soft brake again (0s egress pause, G3 -> G2)
    sched.record_attempt("acc_d", _waf_outcome("acc_d"))
    eg_fresh = sched.health_report()["egress_groups"][0]
    assert eg_fresh["gear"] == 2
    assert eg_fresh["gear_reason"] == "soft_brake_waf_1"
    assert eg_fresh["cooldown_remaining_s"] == 0.0
    assert eg_fresh["recent_wafs_5m"] == 1


def test_http_429_soft_drops_one_gear_without_waf_storm_or_egress_freeze(tmp_path: Path) -> None:
    _, sched, clock = _make_auto_pool(tmp_path)
    sched.store.upsert_egress_state("direct", speed_gear=5)

    sched.record_attempt("acc_a", _rate_limit_outcome("acc_a"))
    eg = sched.health_report()["egress_groups"][0]
    assert eg["gear"] == 4
    assert eg["gear_reason"] == "soft_drop_rate_limit"
    assert eg["cooldown_remaining_s"] == 0.0
    assert eg["recent_wafs_5m"] == 0
    assert sched.store.get_account_state("acc_a")["cooldown_until"] == clock[0] + 180.0
    assert sched.pick_profile("video") in {"acc_b", "acc_c", "acc_d"}


def test_idle_warmup_raises_low_gear_to_g3_but_preserves_high_gear(tmp_path: Path) -> None:
    _, sched, clock = _make_auto_pool(tmp_path)

    # Low gear G1 with last_used_at 301s ago and no active cooldown -> warms up to G3
    sched.store.upsert_egress_state("direct", speed_gear=1, last_used_at=clock[0])
    clock[0] += 301.0
    sched.record_attempt("acc_a", ExecutionOutcome(status="succeeded", profile="acc_a"))
    eg = sched.health_report()["egress_groups"][0]
    assert eg["gear"] == 3
    assert eg["next_upshift_in"] == 5  # warmed to G3, then this clean success counted 1/6

    # High gear G5 stays G5 even after long idle
    sched.store.upsert_egress_state("direct", speed_gear=5, last_used_at=clock[0])
    clock[0] += 1000.0
    assert sched.health_report()["egress_groups"][0]["gear"] == 5


def test_gear_persists_migrates_old_db_resets_on_clear_and_renders_cli(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "plus_state.db"
    # Simulate legacy SQLite DB missing the 4 new gear columns
    con = sqlite3.connect(db_path)
    con.execute(
        """
        CREATE TABLE plus_egress_state (
            egress_key TEXT PRIMARY KEY,
            cooldown_until REAL,
            cooldown_reason TEXT,
            last_used_at REAL,
            last_profile TEXT,
            backoff_multiplier REAL NOT NULL DEFAULT 1.0,
            consecutive_successes INTEGER NOT NULL DEFAULT 0,
            videos_since_breather INTEGER NOT NULL DEFAULT 0,
            last_submit_ts REAL,
            last_finish_ts REAL,
            last_finish_profile TEXT,
            current_cap INTEGER,
            adaptive_clean_successes INTEGER NOT NULL DEFAULT 0
        )
        """
    )
    con.execute("INSERT INTO plus_egress_state (egress_key, current_cap) VALUES ('direct', 2)")
    con.commit()
    con.close()

    # Opening PlusStateStore migrates cleanly and defaults to G3
    _, sched, clock = _make_auto_pool(tmp_path)
    assert sched.health_report()["egress_groups"][0]["gear"] == 3

    # Step up to G4 and verify reload from SQLite preserves gear & streak
    for _ in range(7):
        clock[0] += 5.0
        sched.record_attempt("acc_a", ExecutionOutcome(status="succeeded", profile="acc_a"))
    _, reloaded, _ = _make_auto_pool(tmp_path, now_ref=clock)
    eg = reloaded.health_report()["egress_groups"][0]
    assert eg["gear"] == 4
    assert eg["next_upshift_in"] == 9

    # CLI `plus pool status` displays gear info cleanly
    monkeypatch.setenv("GFLOW_CLI_HOME", str(tmp_path))
    monkeypatch.setenv("GFLOW_PLUS_STATE_DB_PATH", str(db_path))
    reset_settings()
    reset_plus_settings()
    monkeypatch.setattr(
        cli_plus,
        "get_pool_manager",
        lambda: _make_auto_pool(tmp_path, now_ref=clock)[0],
    )
    res = CliRunner().invoke(cli_main, ["plus", "pool", "status"])
    assert res.exit_code == 0, res.output
    assert "G4(fast)" in res.output
    assert "waf5m=0" in res.output

    # clear_cooldown resets gear back to G3 and clears WAF window
    reloaded.record_attempt("acc_a", _waf_outcome("acc_a"))
    reloaded.record_attempt("acc_b", _waf_outcome("acc_b"))
    assert reloaded.health_report()["egress_groups"][0]["gear"] == 2
    reloaded.clear_cooldown("acc_a")
    eg_reset = reloaded.health_report()["egress_groups"][0]
    assert eg_reset["gear"] == 3
    assert eg_reset["recent_wafs_5m"] == 0
    assert eg_reset["cooldown_remaining_s"] == 0.0


def test_manual_mode_preserves_legacy_cap_and_backoff_behavior(tmp_path: Path) -> None:
    _, sched, clock = _make_auto_pool(
        tmp_path,
        speed_mode="manual",
        egress_waf_cooldown_s=180.0,
        adaptive_step_up_after=3,
    )
    eg0 = sched.health_report()["egress_groups"][0]
    assert eg0["speed_mode"] == "manual"
    assert eg0["gear"] is None
    assert eg0["current_cap"] == 2

    sched.record_attempt("acc_a", _waf_outcome("acc_a"))
    eg1 = sched.health_report()["egress_groups"][0]
    assert eg1["current_cap"] == 1
    assert eg1["backoff_multiplier"] == pytest.approx(1.8)
    assert eg1["cooldown_remaining_s"] == pytest.approx(180.0)
    assert sched.store.get_egress_state("direct")["cooldown_until"] == clock[0] + 180.0


@pytest.mark.asyncio
async def test_auto_gear_end_to_end_concurrency_and_continuous_flow_failover(
    tmp_path: Path,
) -> None:
    """Default G3 caps 4 accounts at 3, upshifts to 4 at G4, and keeps flowing on 1st WAF."""
    active = 0
    max_active = 0
    fail_once = {"fired": False}

    async def fake_exec(profile: str, _t: str, payload: dict[str, Any]) -> ExecutionOutcome:
        nonlocal active, max_active
        if payload.get("trigger_waf") and not fail_once["fired"]:
            fail_once["fired"] = True
            return _waf_outcome(profile)
        active += 1
        max_active = max(max_active, active)
        await asyncio.sleep(0.05)
        active -= 1
        return ExecutionOutcome(status="succeeded", profile=profile)

    manager, sched, _ = _make_auto_pool(
        tmp_path,
        executor=fake_exec,
        image_egress_min_interval_s=0.0,
        egress_min_interval_s=0.0,
        egress_breather_every=0,
    )
    # 1. Starting at G3 -> at most 3 concurrent out of 4 profiles
    b1 = await manager.submit_batch([{"kind": "image", "prompt": f"p{i}"} for i in range(4)])
    w1 = await manager.wait_jobs(batch_id=b1["batch_id"], timeout_s=5.0)
    assert w1["counts"]["succeeded"] == 4
    assert max_active == 3

    # 2. Two more clean successes reach 6/6 -> upshift to G4 (cap=4)
    b2 = await manager.submit_batch([{"kind": "image", "prompt": f"u{i}"} for i in range(2)])
    w2 = await manager.wait_jobs(batch_id=b2["batch_id"], timeout_s=5.0)
    assert w2["counts"]["succeeded"] == 2
    assert sched.health_report()["egress_groups"][0]["gear"] == 4

    # 3. At G4, all 4 accounts run concurrently!
    max_active = 0
    b3 = await manager.submit_batch([{"kind": "image", "prompt": f"f{i}"} for i in range(4)])
    w3 = await manager.wait_jobs(batch_id=b3["batch_id"], timeout_s=5.0)
    assert w3["counts"]["succeeded"] == 4
    assert max_active == 4

    # 4. Single sporadic WAF fails over immediately to a sibling with 0s egress freeze (G4 -> G3)
    j_waf = await manager.submit_job(
        kind="image", task_type="t2i", payload={"prompt": "waf", "trigger_waf": True}
    )
    w_waf = await manager.wait_jobs(job_ids=[j_waf.job_id], timeout_s=5.0)
    assert w_waf["counts"]["succeeded"] == 1
    eg = sched.health_report()["egress_groups"][0]
    assert eg["gear"] == 3
    assert eg["cooldown_remaining_s"] == 0.0
    assert eg["recent_wafs_5m"] == 1
