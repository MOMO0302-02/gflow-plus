"""Deterministic stateful property tests & counterexample regression locks for Plus pool.

Covers all 13 reproduced ``plus/`` v1.16.0 counterexamples (CE-1a/1b, CE-2, CE-3, CE-4,
CE-5, CE-6, CE-7, CE-8, CE-9a/9b, CE-10a, CE-11, CE-12, CE-14, CE-15) plus seeded
multi-step randomized state machines across:
  1. PlusStateStore + AccountPoolScheduler + gear.py
  2. PoolJobManager + LaneWaitQueue
  3. media_recovery + _health_metrics
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import random
import sqlite3
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal, cast

import pytest

from gflow_cli.api.transports.base import SupportsTransportSetup, TransportSetup
from gflow_cli.config import Settings
from gflow_cli.errors import FlowAppError, UiSelectorDriftError
from gflow_cli.plus.config import PlusSettings
from gflow_cli.plus.pool import _wait as wait_module
from gflow_cli.plus.pool import manager as manager_module
from gflow_cli.plus.pool._health_metrics import (
    CAPABILITY_UPLOAD,
    has_http_status,
    job_requires_upload,
    merge_capability_cooldown,
    parse_capability_cooldowns,
    query_risk_windows,
    required_capabilities_for_job,
)
from gflow_cli.plus.pool._lane_wait import WaiterRequirements, probe_scheduler_availability
from gflow_cli.plus.pool.browser_pool import WarmBrowserPool
from gflow_cli.plus.pool.executor import _resolve_catalog_metadata, _resolve_output_paths
from gflow_cli.plus.pool.gear import (
    DEFAULT_GEAR,
    IDLE_WARMUP_S,
    MAX_GEAR,
    MIN_GEAR,
    resolve_gear_state,
    serialize_waf_events,
)
from gflow_cli.plus.pool.manager import PoolJobManager
from gflow_cli.plus.pool.media_recovery import lookup_orphan_queue_handles, recover_pool_media
from gflow_cli.plus.pool.models import ExecutionOutcome, JobKind, PoolJob
from gflow_cli.plus.pool.scheduler import AccountPoolScheduler
from gflow_cli.plus.pool.state_store import PlusStateStore
from gflow_cli.profile_store import ProfileMeta

_SEEDS: tuple[int, ...] = (11, 29, 73, 137, 251)
_UUID_A = "11111111-1111-1111-1111-111111111111"
_UUID_B = "0a429b1c-1234-5678-9abc-def012345678"


class _QuietLog:
    """Suppress Rich/Pygments syntax-highlighting tracebacks on intentionally injected errors."""

    def debug(self, *_args: object, **_kwargs: object) -> None:
        return None

    def info(self, *_args: object, **_kwargs: object) -> None:
        return None

    def warning(self, *_args: object, **_kwargs: object) -> None:
        return None

    def error(self, *_args: object, **_kwargs: object) -> None:
        return None


@pytest.fixture(autouse=True)
def _fast_test_harness(monkeypatch: pytest.MonkeyPatch) -> None:
    """Avoid wait_jobs timer quantization and Rich traceback lexing in state-machine tests."""
    monkeypatch.setattr(wait_module, "_JOB_POLL_S", 0.0)
    monkeypatch.setattr(manager_module, "log", _QuietLog())


@contextlib.contextmanager
def _reuse_store_connection(store: PlusStateStore) -> Iterator[None]:
    """Reuse one SQLite WAL connection for fast deterministic state-machine loops."""
    con = sqlite3.connect(store.db_path, timeout=10.0)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA synchronous=NORMAL")
    orig_connect = store._connect

    @contextlib.contextmanager
    def _pooled_connect(
        *, init_wal: bool = False, readonly: bool = False
    ) -> Iterator[sqlite3.Connection]:
        if init_wal:
            con.execute("PRAGMA journal_mode=WAL")
        if readonly:
            yield con
        else:
            with con:
                yield con

    store._connect = _pooled_connect  # type: ignore[method-assign]
    try:
        yield
    finally:
        store._connect = orig_connect  # type: ignore[method-assign]
        con.close()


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


def _make_pool(
    tmp_path: Path,
    *,
    names: tuple[str, ...] = ("acc_a", "acc_b"),
    clock: list[float] | None = None,
    executor: Any = None,
    credits_map: dict[str, int] | None = None,
    **overrides: Any,
) -> tuple[PoolJobManager, AccountPoolScheduler, PlusStateStore, list[float]]:
    now_ref = clock if clock is not None else [10_000.0]
    balances = dict(credits_map) if credits_map is not None else dict.fromkeys(names, 1000)

    async def _noop_sleep(seconds: float) -> None:
        now_ref[0] += seconds

    async def _inspect(name: str, *, refresh: bool = False) -> dict[str, Any]:
        del refresh
        return {"profile": name, "authenticated": True, "credits": balances.get(name, 1000)}

    async def _default_exec(profile: str, _t: str, _pl: dict[str, Any]) -> ExecutionOutcome:
        return ExecutionOutcome(status="succeeded", profile=profile, media_id=_UUID_A)

    cfg_kwargs: dict[str, Any] = {
        "state_db_path": tmp_path / "plus_state.db",
        "min_video_credits": 20,
        "credit_cache_ttl_s": 600.0,
        "stagger_seconds": 0.0,
        "egress_min_interval_s": 0.0,
        "image_egress_min_interval_s": 0.0,
        "egress_jitter_ratio": 0.0,
        "egress_breather_every": 0,
        "sticky_profile_per_egress": False,
        "auth_error_cooldown_s": 1800.0,
        "manual_verification_cooldown_s": 21600.0,
        "about_escalation_threshold": 2,
        "upload_drift_cooldown_s": 300.0,
        "transient_cooldown_s": 30.0,
        "rate_limit_cooldown_s": 180.0,
        "max_failover_attempts": 3,
    }
    cfg_kwargs.update(overrides)
    settings = PlusSettings(**cfg_kwargs)
    store = PlusStateStore(settings.resolved_state_db_path())
    scheduler = AccountPoolScheduler(
        store=store,
        settings=settings,
        profile_lister=lambda: _profiles(tmp_path, *names),
        credits_inspector=_inspect,
        clock=lambda: now_ref[0],
        sleeper=_noop_sleep,
        jitter_range=lambda _spec: (0.0, 0.0),
        browser_pool=WarmBrowserPool(settings=settings),
    )
    manager = PoolJobManager(
        scheduler=scheduler,
        executor=executor or _default_exec,
        settings=settings,
        store=store,
    )
    return manager, scheduler, store, now_ref


def _upload_drift_outcome(profile: str) -> ExecutionOutcome:
    return ExecutionOutcome(
        status="failed",
        profile=profile,
        error_type=UiSelectorDriftError.problem_type,
        error_detail="upload menu button (add_2) missing",
        charged="no",
    )


def _about_outcome(profile: str) -> ExecutionOutcome:
    return ExecutionOutcome(
        status="failed",
        profile=profile,
        error_type=FlowAppError.problem_type,
        error_detail="Flow redirected to https://flow.google.com/about",
        charged="no",
    )


def _waf_outcome(profile: str) -> ExecutionOutcome:
    return ExecutionOutcome(
        status="failed",
        profile=profile,
        error_type="waf-rejection",
        error_detail="PUBLIC_ERROR_UNUSUAL_ACTIVITY",
        charged="no",
    )


def _transient_outcome(profile: str) -> ExecutionOutcome:
    return ExecutionOutcome(
        status="failed",
        profile=profile,
        error_type="transport-timeout",
        error_detail="pre-submit timeout",
        charged="no",
    )


def _assert_scheduler_clean(
    sched: AccountPoolScheduler,
    profiles: tuple[str, ...],
    *,
    full_report: bool = False,
) -> None:
    for prof in profiles:
        assert sched.reserved_credits(prof) == 0, f"leaked reserved_credits on {prof}"
        assert sched.inflight_videos(prof) == 0, f"leaked inflight_videos on {prof}"
        assert sched.inflight_images(prof) == 0, f"leaked inflight_images on {prof}"
        assert sched.is_busy(prof) is False, f"leaked busy/submitting state on {prof}"
    assert sum(sched._egress_active.values()) == 0, "leaked egress active counter"
    assert all(not m for m in sched._egress_active_profiles.values()), "leaked egress inflight"
    if full_report:
        for eg in sched.health_report()["egress_groups"]:
            assert eg["active"] == 0, f"leaked egress active on {eg['egress_group']}"
            assert eg["inflight"] == 0, f"leaked egress inflight on {eg['egress_group']}"


# ---------------------------------------------------------------------------
# Explicit Counterexample Regression Locks (All 13 plus/ v1.16.0 CEs)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_ce1a_and_ce1b_capability_cooldown_isolated_from_text_success_and_refresh(
    tmp_path: Path,
) -> None:
    """CE-1a/1b: Text-only t2i/t2v success and refresh_credits() never wipe upload cooldown."""
    _, sched, store, now = _make_pool(tmp_path)
    with _reuse_store_connection(store):
        sched.record_attempt("acc_a", _upload_drift_outcome("acc_a"), kind="image")
        # Seed a second capability cooldown to verify selective clearing on upload success.
        raw_caps = store.get_account_state("acc_a")["capability_cooldowns_json"]
        merged = merge_capability_cooldown(
            raw_caps, capability="extra_cap", until=now[0] + 600.0, reason="test", now=now[0]
        )
        store.upsert_account_state("acc_a", capability_cooldowns_json=merged, about_streak=1)

        # CE-1a: text-only image and video successes leave upload capability cooldown intact.
        sched.record_attempt(
            "acc_a", ExecutionOutcome(status="succeeded", profile="acc_a"), kind="image"
        )
        sched.record_attempt(
            "acc_a", ExecutionOutcome(status="succeeded", profile="acc_a"), kind="video"
        )
        caps_after_text = {
            c: u
            for c, u, _ in parse_capability_cooldowns(
                store.get_account_state("acc_a")["capability_cooldowns_json"], now=now[0]
            )
        }
        assert CAPABILITY_UPLOAD in caps_after_text
        assert "extra_cap" in caps_after_text

        # CE-1b: routine refresh_credits (renew=False and True) preserves upload cooldown.
        store.upsert_account_state("acc_a", about_streak=1)
        await sched.refresh_credits(force=True, renew=False)
        await sched.refresh_credits(force=True, renew=True)
        st_after_refresh = store.get_account_state("acc_a")
        caps_after_refresh = {
            c
            for c, _u, _r in parse_capability_cooldowns(
                st_after_refresh["capability_cooldowns_json"], now=now[0]
            )
        }
        assert CAPABILITY_UPLOAD in caps_after_refresh
        assert st_after_refresh["about_streak"] == 1

        # Upload success clears ONLY "upload", keeping sibling capability cooldown intact.
        sched.record_attempt(
            "acc_a",
            ExecutionOutcome(status="succeeded", profile="acc_a"),
            kind="image",
            capabilities=frozenset({CAPABILITY_UPLOAD}),
        )
        caps_after_upload = {
            c
            for c, _u, _r in parse_capability_cooldowns(
                store.get_account_state("acc_a")["capability_cooldowns_json"], now=now[0]
            )
        }
        assert CAPABILITY_UPLOAD not in caps_after_upload
        assert "extra_cap" in caps_after_upload

        # Explicit admin clear_cooldown wipes capability cooldowns and resets about_streak.
        store.upsert_account_state("acc_a", about_streak=2)
        sched.clear_cooldown("acc_a")
        cleared = store.get_account_state("acc_a")
        assert parse_capability_cooldowns(cleared["capability_cooldowns_json"], now=now[0]) == ()
        assert cleared["about_streak"] == 0


def test_ce2_skipped_existing_preserves_about_streak(tmp_path: Path) -> None:
    """CE-2: skipped_existing=True never wipes about_streak; second /about still escalates."""
    _, sched, store, now = _make_pool(tmp_path)
    d1 = sched.record_attempt("acc_a", _about_outcome("acc_a"), kind="image")
    assert d1.cooldown_reason == "auth_required"
    assert store.get_account_state("acc_a")["about_streak"] == 1

    now[0] += 2000.0  # cooldown expired
    sched.record_attempt(
        "acc_a",
        ExecutionOutcome(status="succeeded", profile="acc_a", skipped_existing=True),
        kind="image",
    )
    assert store.get_account_state("acc_a")["about_streak"] == 1

    d2 = sched.record_attempt("acc_a", _about_outcome("acc_a"), kind="image")
    assert d2.cooldown_reason == "manual_verification_required"
    assert store.get_account_state("acc_a")["about_streak"] == 2

    now[0] += 25_000.0
    sched.record_attempt(
        "acc_a",
        ExecutionOutcome(status="succeeded", profile="acc_a", skipped_existing=False),
        kind="image",
    )
    assert store.get_account_state("acc_a")["about_streak"] == 0


def test_ce3_monotonic_cooldown_never_shortened_by_shorter_failure(tmp_path: Path) -> None:
    """CE-3: Shorter failure cooldowns never overwrite longer active account/egress cooldowns."""
    _, sched, store, now = _make_pool(tmp_path)
    with _reuse_store_connection(store):
        sched.record_attempt("acc_a", _about_outcome("acc_a"), kind="image")
        now[0] += 1.0
        sched.record_attempt("acc_a", _about_outcome("acc_a"), kind="image")
        long_until = store.get_account_state("acc_a")["cooldown_until"]
        assert store.get_account_state("acc_a")["cooldown_reason"] == "manual_verification_required"

        # Sibling pipelined job fails with 30s transient error -> must not shorten 6h block.
        now[0] += 1.0
        sched.record_attempt("acc_a", _transient_outcome("acc_a"), kind="image")
        st_acc = store.get_account_state("acc_a")
        assert st_acc["cooldown_until"] == long_until
        assert st_acc["cooldown_reason"] == "manual_verification_required"

        # Longer failure DOES extend a shorter active cooldown and update cooldown_reason.
        sched.record_attempt("acc_b", _transient_outcome("acc_b"), kind="image")
        short_b = store.get_account_state("acc_b")["cooldown_until"]
        sched.record_attempt("acc_b", _waf_outcome("acc_b"), kind="image")
        st_b = store.get_account_state("acc_b")
        assert st_b["cooldown_until"] > short_b
        assert st_b["cooldown_reason"] == "waf_unusual_activity"

        # Egress monotonicity: 45s medium brake cannot shorten 120s hard brake.
        store.upsert_egress_state(
            "direct", cooldown_until=now[0] + 120.0, cooldown_reason="hard_brake_waf_storm"
        )
        store.upsert_egress_state(
            "direct", cooldown_until=now[0] + 45.0, cooldown_reason="medium_brake_waf_2"
        )
        eg_st = store.get_egress_state("direct")
        assert eg_st["cooldown_until"] == pytest.approx(now[0] + 120.0)
        assert eg_st["cooldown_reason"] == "hard_brake_waf_storm"


@pytest.mark.asyncio
async def test_ce4_low_credit_preferred_terminates_without_livelock(tmp_path: Path) -> None:
    """CE-4: Low-credit preferred profile fails finitely instead of spinning forever."""
    manager, sched, store, now = _make_pool(
        tmp_path, names=("acc_a",), credits_map={"acc_a": 5}, no_profile_hold_s=0.1
    )
    store.upsert_account_state("acc_a", credits=5, credits_checked_at=now[0])

    assert sched.pick_profile("extend", preferred="acc_a", pin_preferred=True) is None
    assert (
        sched.lane_cooldown_wait(
            "extend",
            preferred="acc_a",
            exclude=frozenset(),
            required_credits=None,
            pin_preferred=True,
        )
        is None
    )

    job = await manager.submit_job(
        kind="extend",
        task_type="extend_video",
        payload={"prompt": "continue", "media_id": _UUID_A},
        preferred_profile="acc_a",
    )
    waited = await manager.wait_jobs(job_ids=[job.job_id], timeout_s=2.0)
    assert waited["done"] is True
    assert waited["jobs"][0]["status"] == "failed"
    assert waited["jobs"][0]["error"]["type"] == "no-healthy-profile"
    assert waited["jobs"][0]["may_have_spent"] is False

    # Also verify non-pinned video on sole low-credit profile terminates finitely.
    vid_job = await manager.submit_job(
        kind="video",
        task_type="t2v",
        payload={"prompt": "sole low-credit", "mode": "t2v"},
        preferred_profile="acc_a",
    )
    waited_vid = await manager.wait_jobs(job_ids=[vid_job.job_id], timeout_s=2.0)
    assert waited_vid["done"] is True
    assert waited_vid["jobs"][0]["status"] == "failed"
    assert waited_vid["jobs"][0]["error"]["type"] == "no-healthy-profile"


@pytest.mark.asyncio
async def test_ce5_inflight_reservation_waits_instead_of_false_exhaustion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CE-5: Second video waits for in-flight reservation when raw credits >= min_video_credits."""
    monkeypatch.setattr(manager_module, "_LANE_POLL_S", 0.01)
    gate = asyncio.Event()
    v1_started = asyncio.Event()
    calls: list[str] = []

    async def _exec(profile: str, _t: str, payload: dict[str, Any]) -> ExecutionOutcome:
        calls.append(payload["prompt"])
        if payload["prompt"] == "v1":
            v1_started.set()
            await gate.wait()
            return ExecutionOutcome(
                status="succeeded", profile=profile, media_id=_UUID_A, quoted_credits=5
            )
        return ExecutionOutcome(
            status="succeeded", profile=profile, media_id=_UUID_B, quoted_credits=5
        )

    manager, sched, store, now = _make_pool(
        tmp_path,
        names=("acc_a",),
        credits_map={"acc_a": 30},
        executor=_exec,
        max_inflight_videos_per_profile=2,
    )
    with _reuse_store_connection(store):
        store.upsert_account_state("acc_a", credits=30, credits_checked_at=now[0])

        j1 = await manager.submit_job(
            kind="video", task_type="t2v", payload={"prompt": "v1", "mode": "t2v"}
        )
        await asyncio.wait_for(v1_started.wait(), timeout=2.0)
        assert sched.reserved_credits("acc_a") == 20
        assert sched.pick_profile("video") is None
        assert (
            sched.lane_cooldown_wait(
                "video",
                preferred=None,
                exclude=frozenset(),
                required_credits=None,
                pin_preferred=False,
            )
            is not None
        )

        j2 = await manager.submit_job(
            kind="video", task_type="t2v", payload={"prompt": "v2", "mode": "t2v"}
        )
        await asyncio.sleep(0.03)
        assert manager.store.get_job_status(j2.job_id) == "queued"

        gate.set()
        waited = await manager.wait_jobs(job_ids=[j1.job_id, j2.job_id], timeout_s=3.0)
        assert waited["done"] is True
        assert waited["counts"]["succeeded"] == 2
        assert calls == ["v1", "v2"]
        _assert_scheduler_clean(sched, ("acc_a",), full_report=True)


@pytest.mark.asyncio
async def test_ce6_pre_try_proxy_error_never_leaks_lane_or_credits(tmp_path: Path) -> None:
    """CE-6: Exception in resolve_profile_proxy releases lane, submitting flag, and credits."""
    manager, sched, store, now = _make_pool(tmp_path, names=("acc_a",))
    with _reuse_store_connection(store):
        store.upsert_account_state("acc_a", credits=500, credits_checked_at=now[0])
        orig_proxy = sched.resolve_profile_proxy
        boom_fired = 0

        def _boom(profile: str, *, account_state: dict[str, Any] | None = None) -> str | None:
            nonlocal boom_fired
            if account_state is None and sched.inflight_videos(profile) > 0:
                boom_fired += 1
                raise sqlite3.OperationalError("database is locked")
            return orig_proxy(profile, account_state=account_state)

        sched.resolve_profile_proxy = _boom  # type: ignore[method-assign]
        job = await manager.submit_job(
            kind="video", task_type="t2v", payload={"prompt": "clip", "mode": "t2v"}
        )
        waited = await manager.wait_jobs(job_ids=[job.job_id], timeout_s=2.0)
        assert waited["done"] is True
        assert waited["jobs"][0]["status"] == "failed"
        assert boom_fired >= 1
        _assert_scheduler_clean(sched, ("acc_a",), full_report=True)
        assert sched.can_schedule_profile_now("acc_a", "direct", "video") is True


@pytest.mark.asyncio
async def test_ce7_post_submit_exception_fails_closed_and_catalog_sqlite_guarded(
    tmp_path: Path,
) -> None:
    """CE-7: Escaping SQLite/runtime errors after billed start fail closed as indeterminate."""
    corrupt_db = tmp_path / "corrupt_gflow.db"
    corrupt_db.write_bytes(b"not-a-valid-sqlite-database")
    fake_task = SimpleNamespace(payload={}, flow_media_id=_UUID_A)
    assert _resolve_output_paths(cast("Any", fake_task), db_path=corrupt_db) == ()
    assert _resolve_catalog_metadata(_UUID_A, db_path=corrupt_db) == {}

    calls: list[str] = []

    async def _raise_post_submit(profile: str, _t: str, _pl: dict[str, Any]) -> ExecutionOutcome:
        calls.append(profile)
        raise sqlite3.OperationalError("database is locked after render")

    manager, sched, store, now = _make_pool(tmp_path, executor=_raise_post_submit)
    with _reuse_store_connection(store):
        for prof in ("acc_a", "acc_b"):
            store.upsert_account_state(prof, credits=500, credits_checked_at=now[0])

        vid = await manager.submit_job(
            kind="video", task_type="t2v", payload={"prompt": "paid", "mode": "t2v"}
        )
        waited = await manager.wait_jobs(job_ids=[vid.job_id], timeout_s=2.0)
        assert waited["done"] is True
        assert calls == [waited["jobs"][0]["profile"]]
        assert waited["jobs"][0]["status"] == "indeterminate"
        assert waited["jobs"][0]["may_have_spent"] is True
        assert waited["jobs"][0]["error"]["charged"] == "maybe"

        # Safe retry (force_spent=False) refuses to double-bill the indeterminate video.
        retried = await manager.retry_jobs(job_id=vid.job_id, force_spent=False)
        assert retried["retried_count"] == 0
        assert retried["skipped_count"] == 1
        _assert_scheduler_clean(sched, ("acc_a", "acc_b"), full_report=True)


@pytest.mark.asyncio
async def test_ce8_cancelling_running_billed_job_marks_indeterminate_not_zombie(
    tmp_path: Path,
) -> None:
    """CE-8: Cancelling a running billed job persists indeterminate + releases reservations."""
    started = asyncio.Event()

    async def _hang(_profile: str, _t: str, _pl: dict[str, Any]) -> ExecutionOutcome:
        started.set()
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    manager, sched, store, now = _make_pool(tmp_path, names=("acc_a",), executor=_hang)
    store.upsert_account_state("acc_a", credits=500, credits_checked_at=now[0])

    job = await manager.submit_job(
        kind="video", task_type="t2v", payload={"prompt": "cancel-me", "mode": "t2v"}
    )
    await asyncio.wait_for(started.wait(), timeout=2.0)
    task = manager._tasks[job.job_id]
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

    final = manager.get_job(job.job_id)
    assert final is not None
    assert final.status == "indeterminate"
    assert final.may_have_spent is True
    assert final.error is not None
    assert final.error["charged"] == "maybe"
    assert job.job_id not in manager._tasks
    _assert_scheduler_clean(sched, ("acc_a",))


def test_ce9a_and_ce9b_gear_warmup_precondition_and_atomic_persistence(tmp_path: Path) -> None:
    """CE-9a/9b: No premature warmup during WAF window/post-cooldown gap; atomic warmup write."""
    # CE-9a: 3 WAFs at [1000, 1020, 1050], 120s hard brake -> cooldown_until=1170.0.
    eg_st = {
        "speed_gear": 1,
        "gear_clean_successes": 0,
        "waf_events_json": serialize_waf_events([1000.0, 1020.0, 1050.0]),
        "cooldown_until": 1170.0,
        "last_used_at": 1050.0,
        "gear_reason": "hard_brake_waf_storm",
    }
    # At 1350.0: 180s post-cooldown AND 1050.0 still inside 5m WAF window -> no warmup.
    r_waf = resolve_gear_state(eg_st, now=1350.0)
    assert r_waf.spec.gear == 1
    assert r_waf.warmed_up is False
    assert r_waf.recent_wafs == (1050.0,)

    # At 1469.0: WAF window cleared, 299s post-cooldown (< 300s) -> still no warmup.
    r_short = resolve_gear_state(eg_st, now=1469.0)
    assert r_short.spec.gear == 1
    assert r_short.warmed_up is False
    assert r_short.recent_wafs == ()

    # At 1470.0: 300s quiet after cooldown expired and empty WAF window -> warms to G3.
    r_warm = resolve_gear_state(eg_st, now=1470.0)
    assert r_warm.spec.gear == DEFAULT_GEAR
    assert r_warm.warmed_up is True

    # CE-9b: Concurrent WAF written before _persist_gear_warmup is NOT clobbered to G3.
    _, sched, store, now = _make_pool(tmp_path, clock=[1500.0])
    store.upsert_egress_state(
        "direct",
        speed_gear=1,
        waf_events_json=serialize_waf_events([1495.0]),
        cooldown_until=1540.0,
        last_used_at=1495.0,
        gear_reason="medium_brake_waf_2",
    )
    fresh = sched._persist_gear_warmup("direct", now=now[0], override=0.0)
    assert fresh.warmed_up is False
    assert fresh.spec.gear == 1
    persisted = store.get_egress_state("direct")
    assert persisted["speed_gear"] == 1
    assert persisted["cooldown_until"] == pytest.approx(1540.0)


@pytest.mark.asyncio
async def test_ce10a_media_recovery_like_escape_profile_isolation_and_running_409(
    tmp_path: Path,
) -> None:
    """CE-10a: LIKE wildcards escaped, profile isolated, multi-segment suffix ignored, 409 guard."""
    gflow_db = tmp_path / "gflow.db"
    con = sqlite3.connect(gflow_db)
    con.executescript(
        """
        CREATE TABLE generation_queue (
            task_id TEXT PRIMARY KEY,
            profile_name TEXT,
            task_type TEXT,
            status TEXT,
            flow_media_id TEXT,
            checkpoint_json TEXT,
            payload_json TEXT,
            created_at TEXT,
            updated_at TEXT
        );
        INSERT INTO generation_queue VALUES (
            'plus-shotA1-deadbe', 'other_prof', 't2v', 'completed',
            'mid-wrong-user', '{"project_id":"proj-wrong"}', '{"prompt":"x"}',
            '2026-01-01T00:00:00Z', '2026-01-01T00:01:00Z'
        );
        INSERT INTO generation_queue VALUES (
            'plus-shot1-alt-deadbe', 'my_prof', 't2v', 'completed',
            'mid-prefix-collision', '{"project_id":"proj-collision"}', '{"prompt":"x"}',
            '2026-01-01T00:00:00Z', '2026-01-01T00:02:00Z'
        );
        INSERT INTO generation_queue VALUES (
            'plus-shot_1-abc123', 'my_prof', 't2v', 'completed',
            'mid-right', '{"project_id":"proj-right"}', '{"prompt":"x"}',
            '2026-01-01T00:00:00Z', '2026-01-01T00:00:30Z'
        );
        """
    )
    con.commit()
    con.close()

    # Wildcard '_' must NOT match 'shotA1' on other_prof; matches exact 'plus-shot_1-abc123'.
    job_under = PoolJob(
        job_id="shot_1",
        kind="video",
        task_type="t2v",
        status="indeterminate",
        assigned_profile="my_prof",
        payload={"prompt": "other"},
    )
    assert lookup_orphan_queue_handles(job_under, db_path=gflow_db) == ("mid-right", "proj-right")

    # Wrong profile must NOT match my_prof's row.
    job_other = PoolJob(
        job_id="shot_1",
        kind="video",
        task_type="t2v",
        status="indeterminate",
        assigned_profile="third_prof",
        payload={"prompt": "other"},
    )
    assert lookup_orphan_queue_handles(job_other, db_path=gflow_db) == (None, None)

    # Prefix 'shot1' must NOT match multi-segment 'plus-shot1-alt-deadbe'.
    job_prefix = PoolJob(
        job_id="shot1",
        kind="video",
        task_type="t2v",
        status="indeterminate",
        assigned_profile="my_prof",
        payload={"prompt": "other"},
    )
    assert lookup_orphan_queue_handles(job_prefix, db_path=gflow_db) == (None, None)

    # Running job returns 409 and mark_job_recovered_atomic refuses running rows.
    manager, _, store, _ = _make_pool(tmp_path)
    running = PoolJob(
        job_id="job-running-1",
        kind="video",
        task_type="t2v",
        status="running",
        assigned_profile="acc_a",
        payload={"prompt": "still rendering"},
    )
    store.create_job(running)
    resp = await recover_pool_media(manager, job_id=running.job_id, media_id=_UUID_A)
    assert resp["status"] == "error"
    assert resp["error"]["status"] == 409
    assert (
        store.mark_job_recovered_atomic(
            running.job_id,
            profile="acc_a",
            media_id=_UUID_A,
            project_id="proj-1",
            final_path=str(tmp_path / "out.mp4"),
        )
        is False
    )


@pytest.mark.asyncio
async def test_ce11_lane_wait_queue_bounded_probes_under_unmatchable_capability(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CE-11: Unmatchable upload capability cooldown does not cause O(N) thundering herd."""
    monkeypatch.setattr(manager_module, "_LANE_POLL_S", 0.02)
    ref_img = tmp_path / "frame.png"
    ref_img.write_bytes(b"\x89PNG\r\n\x1a\n")

    manager, sched, store, now = _make_pool(tmp_path, names=("acc_a",), no_profile_hold_s=5.0)
    with _reuse_store_connection(store):
        store.upsert_account_state("acc_a", credits=500, credits_checked_at=now[0])
        sched.record_attempt("acc_a", _upload_drift_outcome("acc_a"), kind="image")

        req = WaiterRequirements(
            kind="image",
            required_capabilities=frozenset({CAPABILITY_UPLOAD}),
        )
        matchable, any_eligible, _disabled = probe_scheduler_availability(sched, {req})
        assert matchable == frozenset()
        assert any_eligible is True

        orig_snapshot = sched.snapshot_health
        calls = 0

        def _counting_snapshot() -> Any:
            nonlocal calls
            calls += 1
            return orig_snapshot()

        sched.snapshot_health = _counting_snapshot  # type: ignore[method-assign]
        submitted = await manager.submit_batch(
            [
                {"kind": "image", "prompt": f"i2i-{i}", "ref_paths": [str(ref_img)]}
                for i in range(10)
            ]
        )
        await asyncio.sleep(0.05)  # initial registration scan
        before = calls
        await asyncio.sleep(0.14)  # ~7 monitor ticks
        delta = calls - before
        assert delta <= 14, f"O(N) thundering herd detected: {delta} snapshot calls in 140ms"

        # Cancel all queued jobs cleanly so background tasks exit before teardown.
        manager.cancel_jobs(batch_id=submitted["batch_id"])
        await manager.wait_jobs(batch_id=submitted["batch_id"], timeout_s=2.0)


@pytest.mark.asyncio
async def test_ce12_warm_browser_rebind_updates_private_out_dir_and_guards_concurrent_leases(
    tmp_path: Path,
) -> None:
    """CE-12: Rebind sets _out_dir + applies transport setup only on sole active lease."""

    class _FakeTransport(SupportsTransportSetup):
        def __init__(self) -> None:
            self.applied: list[TransportSetup] = []

        def apply_setup(self, config: TransportSetup) -> None:
            self.applied.append(config)

    class _FakeCtx:
        def is_closed(self) -> bool:
            return False

    class _FakeClient:
        def __init__(
            self,
            *,
            profile_dir: Path,
            headless: bool,
            transport: str | None,
            out_dir: Path,
            settings: Settings | None,
        ) -> None:
            del profile_dir, headless, transport
            self._out_dir = out_dir
            self.settings = settings
            self._context = _FakeCtx()
            self._page = _FakeCtx()
            self.transport = _FakeTransport()

        def _build_transport_setup(self) -> TransportSetup:
            return cast("TransportSetup", SimpleNamespace(out_dir=self._out_dir))

        async def __aenter__(self) -> _FakeClient:
            return self

        async def __aexit__(self, *_args: object) -> None:
            return None

    cfg = PlusSettings(state_db_path=tmp_path / "plus_state.db", warm_browser_ttl_s=60.0)
    pool = WarmBrowserPool(settings=cfg, client_factory=_FakeClient)
    d1, d2, d3 = tmp_path / "d1", tmp_path / "d2", tmp_path / "d3"
    s1 = Settings(home=tmp_path / "h1")
    s2 = Settings(home=tmp_path / "h2")
    s3 = Settings(home=tmp_path / "h3")

    try:
        async with pool.checkout(
            "acc_a",
            profile_dir=tmp_path / "p_a",
            headless=True,
            transport="ui",
            out_dir=d1,
            settings=s1,
        ) as c1:
            assert c1._out_dir == d1
            assert c1.settings is s1
            assert len(c1.transport.applied) == 0

        # Sequential reuse (active_leases == 1): MUST update _out_dir, settings, transport setup.
        async with pool.checkout(
            "acc_a",
            profile_dir=tmp_path / "p_a",
            headless=True,
            transport="ui",
            out_dir=d2,
            settings=s2,
        ) as c2:
            assert c2 is c1
            assert c2._out_dir == d2
            assert c2.settings is s2
            assert len(c2.transport.applied) == 1

            # Concurrent second lease (active_leases == 2): MUST NOT mutate shared client state!
            async with pool.checkout(
                "acc_a",
                profile_dir=tmp_path / "p_a",
                headless=True,
                transport="ui",
                out_dir=d3,
                settings=s3,
            ) as c3:
                assert c3 is c2
                assert c2._out_dir == d2
                assert c2.settings is s2
                assert len(c2.transport.applied) == 1
    finally:
        await pool.close_all()


def test_ce14_and_ce15_upload_reference_videos_and_http_429_immunity(tmp_path: Path) -> None:
    """CE-14 & CE-15: reference_videos requires upload; UUIDs containing '429' aren't HTTP 429."""
    # CE-14
    assert job_requires_upload("r2v", {"reference_videos": ["/tmp/clip.mp4"]}) is True
    assert required_capabilities_for_job("r2v", {"reference_videos": ["/tmp/clip.mp4"]}) == (
        frozenset({CAPABILITY_UPLOAD})
    )
    assert job_requires_upload("r2v", {"reference_videos": [_UUID_A]}) is False
    assert job_requires_upload("r2v", {"reference_videos": ["job:upstream"]}) is False
    assert job_requires_upload("r2v", {"reference_videos": [_UUID_A, "/tmp/local.mp4"]}) is True

    # CE-15
    assert has_http_status(f"asset {_UUID_B} failed after 4.29s (1429ms)", 429) is False
    assert has_http_status("HTTP 429 Too Many Requests", 429) is True

    store = PlusStateStore(tmp_path / "plus_state.db")
    now_utc = datetime(2026, 12, 24, 12, 0, 0, tzinfo=UTC)
    recent_iso = (now_utc - timedelta(minutes=5)).isoformat().replace("+00:00", "Z")
    store.create_jobs(
        [
            PoolJob(
                job_id="j-uuid-1",
                kind="video",
                task_type="t2v",
                status="failed",
                payload={"prompt": "a"},
                attempts=[
                    {
                        "profile": "acc_a",
                        "status": "failed",
                        "error_type": "asset-error",
                        "error_detail": f"missing {_UUID_B} after 4.29s",
                        "finished_at": recent_iso,
                    }
                ],
                updated_at=recent_iso,
            ),
            PoolJob(
                job_id="j-uuid-2",
                kind="video",
                task_type="t2v",
                status="failed",
                payload={"prompt": "b"},
                attempts=[
                    {
                        "profile": "acc_b",
                        "status": "failed",
                        "error_type": "asset-error",
                        "error_detail": "retry in 1429ms for id 94291",
                        "finished_at": recent_iso,
                    }
                ],
                updated_at=recent_iso,
            ),
        ]
    )
    clean_risk = query_risk_windows(store.db_path, now_utc=now_utc)
    assert clean_risk["window_1h"]["waf_or_rate_limit"] == 0
    assert clean_risk["cross_account_incident"] is False

    # Genuine HTTP 429 on two profiles IS counted and flags cross_account_incident.
    store.create_jobs(
        [
            PoolJob(
                job_id=f"j-429-{idx}",
                kind="video",
                task_type="t2v",
                status="failed",
                payload={"prompt": f"r{idx}"},
                attempts=[
                    {
                        "profile": prof,
                        "status": "failed",
                        "error_type": "http-error",
                        "error_detail": "Upstream returned HTTP 429",
                        "finished_at": recent_iso,
                    }
                ],
                updated_at=recent_iso,
            )
            for idx, prof in enumerate(("acc_a", "acc_b"))
        ]
    )
    hit_risk = query_risk_windows(store.db_path, now_utc=now_utc)
    assert hit_risk["window_1h"]["waf_or_rate_limit"] == 2
    assert hit_risk["cross_account_incident"] is True


# ---------------------------------------------------------------------------
# Deterministic Seeded Multi-Step State Machines (5 seeds each)
# ---------------------------------------------------------------------------


def _assert_store_scheduler_gear_invariants(
    sched: AccountPoolScheduler,
    store: PlusStateStore,
    *,
    now: float,
    profiles: tuple[str, ...],
    expected_upload_until: dict[str, float],
    expected_about_streak: dict[str, int],
    expected_reserved: dict[str, int],
    expected_cd_floor: dict[str, float],
    expected_egress_cd_floor: float,
) -> None:
    accounts = {a.profile: a for a in sched.snapshot_health()}
    for prof in profiles:
        st = store.get_account_state(prof)
        acc = accounts[prof]
        assert acc.credits is None or acc.credits >= 0
        assert acc.reserved_credits == expected_reserved[prof]
        assert acc.reserved_credits >= 0
        assert int(st.get("about_streak") or 0) == expected_about_streak[prof]
        assert int(st.get("about_streak") or 0) >= 0

        caps = {
            c: u
            for c, u, _r in parse_capability_cooldowns(st["capability_cooldowns_json"], now=now)
        }
        if expected_upload_until[prof] > now:
            assert caps.get(CAPABILITY_UPLOAD) == pytest.approx(expected_upload_until[prof])
        else:
            assert CAPABILITY_UPLOAD not in caps

        cd_until = float(st["cooldown_until"]) if st.get("cooldown_until") is not None else 0.0
        if expected_cd_floor[prof] > now:
            assert cd_until >= expected_cd_floor[prof] - 1e-6

        # Pick/wait consistency on pinned low-credit healthy account with zero reservations.
        if (
            acc.healthy
            and acc.credits is not None
            and acc.credits < sched.settings.min_video_credits
            and acc.reserved_credits == 0
        ):
            assert sched.pick_profile("video", preferred=prof, pin_preferred=True) is None
            assert (
                sched.lane_cooldown_wait(
                    "video",
                    preferred=prof,
                    exclude=frozenset(),
                    required_credits=None,
                    pin_preferred=True,
                    accounts=list(accounts.values()),
                )
                is None
            )

    eg_st = store.get_egress_state("direct")
    eg_cd = float(eg_st["cooldown_until"]) if eg_st.get("cooldown_until") is not None else 0.0
    if expected_egress_cd_floor > now:
        assert eg_cd >= expected_egress_cd_floor - 1e-6

    resolved = resolve_gear_state(eg_st, now=now)
    assert MIN_GEAR <= resolved.spec.gear <= MAX_GEAR
    if resolved.warmed_up:
        assert not resolved.recent_wafs
        last_act = max(
            float(eg_st.get(k) or 0.0)
            for k in ("last_used_at", "last_submit_ts", "last_finish_ts", "cooldown_until")
        )
        assert (now - last_act) >= IDLE_WARMUP_S - 1e-6


@pytest.mark.asyncio
@pytest.mark.parametrize("seed", _SEEDS)
async def test_state_machine_store_scheduler_gear(tmp_path: Path, seed: int) -> None:
    """Seeded 100-step state machine over PlusStateStore + AccountPoolScheduler + gear.py."""
    rng = random.Random(seed)  # noqa: S311 - deterministic test RNG
    profiles: tuple[str, ...] = ("p1", "p2", "p3")
    balances: dict[str, int] = {"p1": 100, "p2": 30, "p3": 10}
    _, sched, store, now = _make_pool(
        tmp_path / f"s_{seed}",
        names=profiles,
        credits_map=balances,
        max_inflight_videos_per_profile=2,
    )
    expected_upload_until: dict[str, float] = dict.fromkeys(profiles, 0.0)
    expected_about_streak: dict[str, int] = dict.fromkeys(profiles, 0)
    expected_reserved: dict[str, int] = dict.fromkeys(profiles, 0)
    expected_cd_floor: dict[str, float] = dict.fromkeys(profiles, 0.0)
    expected_egress_cd_floor = 0.0
    active_leases: list[tuple[str, str, JobKind, int]] = []

    with _reuse_store_connection(store):
        for prof in profiles:
            store.upsert_account_state(prof, credits=balances[prof], credits_checked_at=now[0])

        for _step in range(100):
            action = rng.choice(
                (
                    "tick",
                    "upload_drift",
                    "text_ok",
                    "text_skip",
                    "upload_ok",
                    "about_fail",
                    "transient_fail",
                    "waf_fail",
                    "rate_limit",
                    "refresh",
                    "lease",
                    "admin_clear",
                )
            )
            prof = rng.choice(profiles)

            if action == "tick":
                now[0] += rng.choice((5.0, 25.0, 60.0, 180.0, 310.0, 1900.0))
                for p in profiles:
                    if expected_cd_floor[p] <= now[0]:
                        expected_cd_floor[p] = 0.0
                if expected_egress_cd_floor <= now[0]:
                    expected_egress_cd_floor = 0.0
            elif action == "upload_drift":
                sched.record_attempt(prof, _upload_drift_outcome(prof), kind="image")
                expected_upload_until[prof] = now[0] + sched.settings.upload_drift_cooldown_s
            elif action == "text_ok":
                kind: JobKind = rng.choice(("image", "video"))
                sched.record_attempt(
                    prof,
                    ExecutionOutcome(
                        status="succeeded",
                        profile=prof,
                        quoted_credits=20 if kind == "video" else 0,
                    ),
                    kind=kind,
                )
                expected_about_streak[prof] = 0
                if expected_cd_floor[prof] <= now[0]:
                    expected_cd_floor[prof] = 0.0
            elif action == "text_skip":
                sched.record_attempt(
                    prof,
                    ExecutionOutcome(status="succeeded", profile=prof, skipped_existing=True),
                    kind="image",
                )
            elif action == "upload_ok":
                sched.record_attempt(
                    prof,
                    ExecutionOutcome(status="succeeded", profile=prof),
                    kind="image",
                    capabilities=frozenset({CAPABILITY_UPLOAD}),
                )
                expected_upload_until[prof] = 0.0
                expected_about_streak[prof] = 0
            elif action == "about_fail":
                dec = sched.record_attempt(prof, _about_outcome(prof), kind="image")
                expected_about_streak[prof] += 1
                expected_cd_floor[prof] = max(expected_cd_floor[prof], now[0] + dec.cooldown_s)
                if expected_about_streak[prof] >= sched.settings.about_escalation_threshold:
                    assert dec.cooldown_reason == "manual_verification_required"
            elif action == "transient_fail":
                dec = sched.record_attempt(prof, _transient_outcome(prof), kind="image")
                expected_cd_floor[prof] = max(expected_cd_floor[prof], now[0] + dec.cooldown_s)
            elif action == "waf_fail":
                dec = sched.record_attempt(prof, _waf_outcome(prof), kind="image")
                expected_cd_floor[prof] = max(expected_cd_floor[prof], now[0] + dec.cooldown_s)
                eg_cd = store.get_egress_state("direct").get("cooldown_until")
                if isinstance(eg_cd, (int, float)):
                    expected_egress_cd_floor = max(expected_egress_cd_floor, float(eg_cd))
            elif action == "rate_limit":
                dec = sched.record_attempt(
                    prof,
                    ExecutionOutcome(
                        status="failed",
                        profile=prof,
                        error_type="rate-limit",
                        error_detail="HTTP 429",
                        charged="no",
                    ),
                    kind="video",
                )
                expected_cd_floor[prof] = max(expected_cd_floor[prof], now[0] + dec.cooldown_s)
            elif action == "refresh":
                renew = rng.choice((False, True))
                balances[prof] = rng.choice((5, 25, 100, 300))
                pre_reasons = {
                    p: store.get_account_state(p).get("cooldown_reason") for p in profiles
                }
                await sched.refresh_credits(force=True, renew=renew)
                for p, prev_reason in pre_reasons.items():
                    if prev_reason in ("credits_read_failed", "insufficient_credits") or (
                        renew and prev_reason == "auth_required"
                    ):
                        expected_cd_floor[p] = 0.0
            elif action == "lease":
                if active_leases and rng.random() < 0.5:
                    lp, leg, lkind, lres = active_leases.pop(0)
                    sched.release_lane(lp, leg, kind=lkind, reserved_credits=lres)
                    expected_reserved[lp] -= lres
                else:
                    lkind = rng.choice(("image", "video"))
                    need_up = rng.random() < 0.4
                    req_caps = frozenset({CAPABILITY_UPLOAD}) if need_up else frozenset()
                    picked = sched.pick_profile(lkind, required_capabilities=req_caps)
                    if picked is not None:
                        if need_up:
                            assert expected_upload_until[picked] <= now[0]
                        lres = 20 if lkind == "video" else 0
                        leg = sched.reserve_lane(picked, kind=lkind, reserve_credits=lres)
                        expected_reserved[picked] += lres
                        active_leases.append((picked, leg, lkind, lres))
            elif action == "admin_clear":
                sched.clear_cooldown(prof)
                expected_upload_until[prof] = 0.0
                expected_about_streak[prof] = 0
                expected_cd_floor[prof] = 0.0
                expected_egress_cd_floor = 0.0

            _assert_store_scheduler_gear_invariants(
                sched,
                store,
                now=now[0],
                profiles=profiles,
                expected_upload_until=expected_upload_until,
                expected_about_streak=expected_about_streak,
                expected_reserved=expected_reserved,
                expected_cd_floor=expected_cd_floor,
                expected_egress_cd_floor=expected_egress_cd_floor,
            )

        for lp, leg, lkind, lres in active_leases:
            sched.release_lane(lp, leg, kind=lkind, reserved_credits=lres)
        _assert_scheduler_clean(sched, profiles)


@pytest.mark.asyncio
@pytest.mark.parametrize("seed", _SEEDS)
async def test_state_machine_manager_and_wait_queue(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, seed: int
) -> None:
    """Seeded multi-step state machine over PoolJobManager + LaneWaitQueue accounting."""
    monkeypatch.setattr(manager_module, "_LANE_POLL_S", 0.01)
    rng = random.Random(seed)  # noqa: S311 - deterministic test RNG
    profiles = ("acc_a", "acc_b")
    cancel_started = asyncio.Event()
    fail_proxy_once = {"armed": False}

    async def _exec(profile: str, _t: str, payload: dict[str, Any]) -> ExecutionOutcome:
        mode = str(payload.get("prompt") or "")
        if mode.startswith("boom:"):
            raise sqlite3.OperationalError("simulated post-submit lock")
        if mode.startswith("cancel:"):
            cancel_started.set()
            await asyncio.Event().wait()
            raise AssertionError("unreachable")
        if mode.startswith("uncharged:"):
            return _transient_outcome(profile)
        return ExecutionOutcome(status="succeeded", profile=profile, media_id=_UUID_A)

    manager, sched, store, now = _make_pool(
        tmp_path / f"m_{seed}",
        names=profiles,
        executor=_exec,
        no_profile_hold_s=0.08,
    )
    orig_proxy = sched.resolve_profile_proxy

    def _flaky_proxy(profile: str, *, account_state: dict[str, Any] | None = None) -> str | None:
        if (
            fail_proxy_once["armed"]
            and account_state is None
            and sched.inflight_videos(profile) > 0
        ):
            fail_proxy_once["armed"] = False
            raise sqlite3.OperationalError("proxy lookup transient error")
        return orig_proxy(profile, account_state=account_state)

    sched.resolve_profile_proxy = _flaky_proxy  # type: ignore[method-assign]

    with _reuse_store_connection(store):
        for prof in profiles:
            store.upsert_account_state(prof, credits=500, credits_checked_at=now[0])

        for step in range(80):
            op = rng.choice(
                (
                    "ok_video",
                    "ok_image",
                    "post_submit_boom_video",
                    "post_submit_boom_image",
                    "pre_try_proxy_boom",
                    "cancel_running_video",
                    "low_credit_pinned",
                    "unmatchable_upload_probe",
                )
            )
            if op == "ok_video":
                store.upsert_account_state("acc_a", credits=500, credits_checked_at=now[0])
                job = await manager.submit_job(
                    kind="video", task_type="t2v", payload={"prompt": f"okv-{step}", "mode": "t2v"}
                )
                w = await manager.wait_jobs(job_ids=[job.job_id], timeout_s=2.0)
                assert w["done"] is True
            elif op == "ok_image":
                job = await manager.submit_job(
                    kind="image", task_type="t2i", payload={"prompt": f"oki-{step}"}
                )
                w = await manager.wait_jobs(job_ids=[job.job_id], timeout_s=2.0)
                assert w["done"] is True
                assert w["jobs"][0]["status"] == "succeeded"
            elif op == "post_submit_boom_video":
                store.upsert_account_state("acc_a", credits=500, credits_checked_at=now[0])
                job = await manager.submit_job(
                    kind="video",
                    task_type="t2v",
                    payload={"prompt": f"boom:{step}", "mode": "t2v"},
                )
                w = await manager.wait_jobs(job_ids=[job.job_id], timeout_s=2.0)
                assert w["done"] is True
                res = w["jobs"][0]
                assert res["status"] == "indeterminate"
                assert res["may_have_spent"] is True
                assert res["error"]["charged"] == "maybe"
            elif op == "post_submit_boom_image":
                job = await manager.submit_job(
                    kind="image", task_type="t2i", payload={"prompt": f"boom:{step}"}
                )
                w = await manager.wait_jobs(job_ids=[job.job_id], timeout_s=2.0)
                assert w["done"] is True
                assert w["jobs"][0]["status"] == "failed"
                assert w["jobs"][0]["may_have_spent"] is False
            elif op == "pre_try_proxy_boom":
                store.upsert_account_state("acc_a", credits=500, credits_checked_at=now[0])
                fail_proxy_once["armed"] = True
                job = await manager.submit_job(
                    kind="video", task_type="t2v", payload={"prompt": f"px-{step}", "mode": "t2v"}
                )
                w = await manager.wait_jobs(job_ids=[job.job_id], timeout_s=2.0)
                assert w["done"] is True
            elif op == "cancel_running_video":
                store.upsert_account_state("acc_a", credits=500, credits_checked_at=now[0])
                cancel_started.clear()
                job = await manager.submit_job(
                    kind="video",
                    task_type="t2v",
                    payload={"prompt": f"cancel:{step}", "mode": "t2v"},
                )
                await asyncio.wait_for(cancel_started.wait(), timeout=2.0)
                task = manager._tasks[job.job_id]
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                stored = manager.get_job(job.job_id)
                assert stored is not None
                assert stored.status == "indeterminate"
                assert stored.may_have_spent is True
            elif op == "low_credit_pinned":
                store.upsert_account_state("acc_b", credits=5, credits_checked_at=now[0])
                job = await manager.submit_job(
                    kind="extend",
                    task_type="extend_video",
                    payload={"prompt": f"low-{step}", "media_id": _UUID_A},
                    preferred_profile="acc_b",
                )
                w = await manager.wait_jobs(job_ids=[job.job_id], timeout_s=2.0)
                assert w["done"] is True
                assert w["jobs"][0]["status"] == "failed"
                assert w["jobs"][0]["error"]["type"] == "no-healthy-profile"
                store.upsert_account_state("acc_b", credits=500, credits_checked_at=now[0])
            elif op == "unmatchable_upload_probe":
                for p in profiles:
                    sched.record_attempt(p, _upload_drift_outcome(p), kind="image")
                req = WaiterRequirements(
                    kind="image", required_capabilities=frozenset({CAPABILITY_UPLOAD})
                )
                matchable, _any_el, _dis = probe_scheduler_availability(sched, {req})
                assert matchable == frozenset()
                for p in profiles:
                    sched.clear_cooldown(p)

            _assert_scheduler_clean(sched, profiles)
        _assert_scheduler_clean(sched, profiles, full_report=True)


@pytest.mark.parametrize("seed", _SEEDS)
def test_state_machine_recovery_and_metrics(tmp_path: Path, seed: int) -> None:
    """Seeded 60-step state machine over media_recovery LIKE/409 and _health_metrics."""
    rng = random.Random(seed)  # noqa: S311 - deterministic test RNG
    root = tmp_path / f"r_{seed}"
    root.mkdir()
    gflow_db = root / "gflow.db"
    con = sqlite3.connect(gflow_db)
    con.execute("PRAGMA synchronous=OFF")
    con.execute(
        """
        CREATE TABLE generation_queue (
            task_id TEXT PRIMARY KEY,
            profile_name TEXT,
            task_type TEXT,
            status TEXT,
            flow_media_id TEXT,
            checkpoint_json TEXT,
            payload_json TEXT,
            created_at TEXT,
            updated_at TEXT
        )
        """
    )
    con.commit()

    store = PlusStateStore(root / "plus_state.db")
    profiles = ("p1", "p2", "p3")
    now_utc = datetime(2026, 12, 24, 12, 0, 0, tzinfo=UTC)
    recent_iso = (now_utc - timedelta(minutes=10)).isoformat().replace("+00:00", "Z")
    expected_exact: dict[tuple[str, str], tuple[str, str]] = {}
    expected_waf_count = 0
    expected_waf_profiles: set[str] = set()
    upload_fields = (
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

    with _reuse_store_connection(store):
        for step in range(90):
            op = rng.choice(("queue_row", "recover_atomic", "upload_oracle", "risk_attempt"))

            if op == "queue_row":
                prof = rng.choice(profiles)
                base_id = rng.choice((f"shot_{step}", f"shot%{step}", f"s\\{step}", f"id{step}"))
                mid = f"mid-{step}-{prof}"
                pid = f"proj-{step}-{prof}"
                # Insert real row AND adversarial wildcard/prefix decoys on sibling profiles.
                con.execute(
                    "INSERT INTO generation_queue VALUES (?, ?, 't2v', 'completed', ?, ?, ?, ?, ?)",
                    (
                        f"plus-{base_id}-a1b2c3",
                        prof,
                        mid,
                        json.dumps({"project_id": pid}),
                        json.dumps({"prompt": f"p-{step}"}),
                        recent_iso,
                        recent_iso,
                    ),
                )
                other_prof = next(p for p in profiles if p != prof)
                decoy_id = base_id.replace("_", "X").replace("%", "YY")
                con.execute(
                    "INSERT OR IGNORE INTO generation_queue VALUES "
                    "(?, ?, 't2v', 'completed', 'mid-decoy', ?, ?, ?, ?)",
                    (
                        f"plus-{decoy_id}-fff999",
                        other_prof,
                        '{"project_id":"proj-decoy"}',
                        '{"prompt":"decoy"}',
                        recent_iso,
                        recent_iso,
                    ),
                )
                con.execute(
                    "INSERT OR IGNORE INTO generation_queue VALUES "
                    "(?, ?, 't2v', 'completed', 'mid-seg', ?, ?, ?, ?)",
                    (
                        f"plus-{base_id}-extra-999",
                        prof,
                        '{"project_id":"proj-seg"}',
                        '{"prompt":"seg"}',
                        recent_iso,
                        recent_iso,
                    ),
                )
                con.commit()
                expected_exact[(base_id, prof)] = (mid, pid)

                # Verify exact profile match and zero cross-profile theft.
                hit_job = PoolJob(
                    job_id=base_id,
                    kind="video",
                    task_type="t2v",
                    status="indeterminate",
                    assigned_profile=prof,
                    payload={"prompt": "unrelated"},
                )
                assert lookup_orphan_queue_handles(hit_job, db_path=gflow_db) == (mid, pid)
                miss_job = PoolJob(
                    job_id=base_id,
                    kind="video",
                    task_type="t2v",
                    status="indeterminate",
                    assigned_profile=other_prof,
                    payload={"prompt": "unrelated"},
                )
                got_miss = lookup_orphan_queue_handles(miss_job, db_path=gflow_db)
                assert got_miss != (mid, pid)

            elif op == "recover_atomic":
                status = cast(
                    Literal["queued", "running", "failed", "indeterminate"],
                    rng.choice(("queued", "running", "failed", "indeterminate")),
                )
                jid = f"rec-{step}"
                store.create_job(
                    PoolJob(
                        job_id=jid,
                        kind="video",
                        task_type="t2v",
                        status=status,
                        assigned_profile="p1",
                        payload={"prompt": jid},
                    )
                )
                ok = store.mark_job_recovered_atomic(
                    jid,
                    profile="p1",
                    media_id=f"m-{step}",
                    project_id="proj-1",
                    final_path=str(root / f"{jid}.mp4"),
                )
                assert ok is (status != "running")
                after = store.get_job(jid)
                assert after is not None
                if status == "running":
                    assert after.status == "running"
                else:
                    assert after.status == "succeeded"
                    assert after.result is not None
                    assert after.result["recovered"] is True

            elif op == "upload_oracle":
                tt = rng.choice(("t2i", "t2v", "i2i", "i2v", "r2v"))
                field = rng.choice(upload_fields)
                val_kind = rng.choice(("local", "uuid", "jobref", "list_local", "list_uuid"))
                if val_kind == "local":
                    val: Any = f"/tmp/file_{step}.mp4"
                elif val_kind == "uuid":
                    val = _UUID_A
                elif val_kind == "jobref":
                    val = "job:shot1"
                elif val_kind == "list_local":
                    val = [_UUID_A, f"/tmp/ref_{step}.png"]
                else:
                    val = [_UUID_A, "job:shot2"]
                expected_upload = tt in {"i2i", "i2v", "r2v"} and val_kind in {
                    "local",
                    "list_local",
                }
                assert job_requires_upload(tt, {field: val}) is expected_upload

            elif op == "risk_attempt":
                prof = rng.choice(profiles)
                kind_err = rng.choice(("uuid_429", "ms_429", "real_429", "real_waf"))
                if kind_err == "uuid_429":
                    detail = f"failed for asset 0a429b1c-{step:04d}-1111-2222-333344445555"
                elif kind_err == "ms_429":
                    detail = f"timed out after 4.29s (1429ms) ref=9429{step}"
                elif kind_err == "real_429":
                    detail = "Upstream returned HTTP 429 Too Many Requests"
                    expected_waf_count += 1
                    expected_waf_profiles.add(prof)
                else:
                    detail = "PUBLIC_ERROR_UNUSUAL_ACTIVITY"
                    expected_waf_count += 1
                    expected_waf_profiles.add(prof)
                store.create_job(
                    PoolJob(
                        job_id=f"risk-{step}",
                        kind="video",
                        task_type="t2v",
                        status="failed",
                        payload={"prompt": f"rk-{step}"},
                        attempts=[
                            {
                                "profile": prof,
                                "status": "failed",
                                "error_type": "err",
                                "error_detail": detail,
                                "finished_at": recent_iso,
                            }
                        ],
                        updated_at=recent_iso,
                    )
                )

        # Spot-check every recorded exact handle & final risk window oracle.
        for (base_id, prof), expected in expected_exact.items():
            probe_job = PoolJob(
                job_id=base_id,
                kind="video",
                task_type="t2v",
                status="indeterminate",
                assigned_profile=prof,
                payload={"prompt": "unrelated"},
            )
            assert lookup_orphan_queue_handles(probe_job, db_path=gflow_db) == expected

    con.close()
    risk = query_risk_windows(store.db_path, now_utc=now_utc)
    assert risk["window_1h"]["waf_or_rate_limit"] == expected_waf_count
    assert risk["cross_account_incident"] is (len(expected_waf_profiles) >= 2)
