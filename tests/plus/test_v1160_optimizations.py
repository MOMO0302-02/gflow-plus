"""Unit tests covering gflow-plus v1.16.0 P0/P1 optimization behaviors."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from gflow_cli import profile_store
from gflow_cli.api.transports._mc_error_watch import watch_composer_error
from gflow_cli.errors import (
    AuthExpiredError,
    FlowAppError,
    TransportTimeoutError,
    UiSelectorDriftError,
)
from gflow_cli.plus.config import PlusSettings
from gflow_cli.plus.pool._health_metrics import CAPABILITY_UPLOAD, query_risk_windows
from gflow_cli.plus.pool.manager import PoolJobManager
from gflow_cli.plus.pool.media_recovery import lookup_orphan_queue_handles
from gflow_cli.plus.pool.models import ExecutionOutcome, PoolJob
from gflow_cli.plus.pool.progress import build_progress_report
from gflow_cli.plus.pool.scheduler import AccountPoolScheduler, classify_failover
from gflow_cli.plus.pool.state_store import PlusStateStore


def _meta(name: str, *, default: bool = False) -> profile_store.ProfileMeta:
    return profile_store.ProfileMeta(
        name=name,
        profile_dir=Path(f"C:/tmp/{name}"),
        google_account=f"{name}@example.com",
        is_default=default,
        cookies_present=True,
        last_used_at=None,
    )


def _make_scheduler(
    tmp_path: Path,
    profiles: list[profile_store.ProfileMeta],
    now_ref: list[float],
    *,
    settings: PlusSettings | None = None,
    credits_inspector: Any = None,
) -> AccountPoolScheduler:
    async def _noop_sleep(_s: float) -> None:
        return None

    async def _default_inspect(profile: str, *, refresh: bool = False) -> dict[str, Any]:
        del refresh
        return {"profile": profile, "authenticated": True, "credits": 100}

    cfg = settings or PlusSettings(
        state_db_path=tmp_path / "plus_state.db",
        min_video_credits=20,
        credit_cache_ttl_s=600.0,
        stagger_seconds=0.0,
        egress_min_interval_s=0.0,
        image_egress_min_interval_s=0.0,
        egress_jitter_ratio=0.0,
        sticky_profile_per_egress=False,
        auth_error_cooldown_s=1800.0,
        manual_verification_cooldown_s=21600.0,
        about_escalation_threshold=2,
        upload_drift_cooldown_s=300.0,
    )
    store = PlusStateStore(cfg.resolved_state_db_path())
    return AccountPoolScheduler(
        store=store,
        settings=cfg,
        profile_lister=lambda: profiles,
        credits_inspector=credits_inspector or _default_inspect,
        clock=lambda: now_ref[0],
        sleeper=_noop_sleep,
        jitter_range=lambda _spec: (0.0, 0.0),
    )


def test_local_credit_deduction_does_not_refresh_credits_checked_at(tmp_path: Path) -> None:
    store = PlusStateStore(tmp_path / "plus_state.db")
    store.upsert_account_state("acc_a", credits=100, credits_checked_at=1000.0)
    store.apply_account_success_tx("acc_a", now=2500.0, deduct_credits=20)
    st = store.get_account_state("acc_a")
    assert st["credits"] == 80
    assert st["credits_checked_at"] == 1000.0


@pytest.mark.asyncio
async def test_read_failure_updates_attempt_at_without_advancing_checked_at(tmp_path: Path) -> None:
    now = [2000.0]

    async def _fail_inspect(_name: str, *, refresh: bool = False) -> dict[str, Any]:
        del refresh
        raise AuthExpiredError("expired")

    sched = _make_scheduler(tmp_path, [_meta("acc_a")], now, credits_inspector=_fail_inspect)
    sched.store.upsert_account_state("acc_a", credits=500, credits_checked_at=1000.0)
    await sched.refresh_credits(force=True)
    st = sched.store.get_account_state("acc_a")
    assert st["credits"] == 500
    assert st["credits_checked_at"] == 1000.0
    assert st["credits_attempt_at"] == 2000.0
    health = sched.snapshot_health()[0]
    assert health.credits_stale is True


def test_health_report_excludes_disabled_from_totals_and_computes_usable(tmp_path: Path) -> None:
    now = [1200.0]
    sched = _make_scheduler(tmp_path, [_meta("ok_fresh"), _meta("ok_stale"), _meta("off")], now)
    sched.store.upsert_account_state("ok_fresh", credits=100, credits_checked_at=1100.0)
    sched.store.upsert_account_state("ok_stale", credits=200, credits_checked_at=100.0)
    sched.store.upsert_account_state("off", credits=14000, credits_checked_at=1100.0, disabled=True)
    sched.reserve_lane("ok_fresh", kind="video", reserve_credits=30)

    report = sched.health_report()
    assert report["total_credits"] == 300
    assert report["usable_credits"] == 70
    assert report["disabled_cached_credits"] == 14000
    compact = sched.health_report(compact=True)
    assert compact["total_credits"] == 300
    assert compact["usable_credits"] == 70


def test_inflight_credit_reservation_prevents_overcommit(tmp_path: Path) -> None:
    now = [1000.0]
    cfg = PlusSettings(
        state_db_path=tmp_path / "plus_state.db",
        min_video_credits=20,
        max_inflight_videos_per_profile=2,
        sticky_profile_per_egress=False,
    )
    sched = _make_scheduler(tmp_path, [_meta("acc_a")], now, settings=cfg)
    sched.store.upsert_account_state("acc_a", credits=30, credits_checked_at=990.0)

    assert sched.pick_profile("video") == "acc_a"
    egress = sched.reserve_lane("acc_a", kind="video", reserve_credits=20)
    sched.release_submit_gate("acc_a", egress)
    # 30 - 20 = 10 < min_video_credits (20), so a second video cannot pick acc_a.
    assert sched.pick_profile("video") is None
    sched.release_lane(
        "acc_a", egress, kind="video", submit_already_released=True, reserved_credits=20
    )
    assert sched.pick_profile("video") == "acc_a"


def test_pick_profile_checks_credits_before_returning_preferred(tmp_path: Path) -> None:
    now = [1000.0]
    sched = _make_scheduler(tmp_path, [_meta("low"), _meta("rich")], now)
    sched.store.upsert_account_state("low", credits=5, credits_checked_at=990.0)
    sched.store.upsert_account_state("rich", credits=500, credits_checked_at=990.0)

    assert sched.pick_profile("video", preferred="low", pin_preferred=False) == "rich"
    assert sched.pick_profile("video", preferred="low", pin_preferred=True) is None


@pytest.mark.asyncio
async def test_about_escalation_and_success_reset(tmp_path: Path) -> None:
    now = [1000.0]
    sched = _make_scheduler(tmp_path, [_meta("mmdzxy")], now)
    about_fail = ExecutionOutcome(
        status="failed",
        profile="mmdzxy",
        error_type=FlowAppError.problem_type,
        error_detail="Flow redirected to https://flow.google.com/about",
        charged="no",
    )
    d1 = sched.record_attempt("mmdzxy", about_fail, kind="image")
    assert d1.cooldown_reason == "auth_required"
    assert sched.store.get_account_state("mmdzxy")["about_streak"] == 1

    now[0] = 3000.0
    d2 = sched.record_attempt("mmdzxy", about_fail, kind="image")
    assert d2.cooldown_reason == "manual_verification_required"
    assert d2.cooldown_s == 21600.0
    assert sched.store.get_account_state("mmdzxy")["about_streak"] == 2

    # Even explicit renew=True does NOT clear manual_verification_required.
    await sched.refresh_credits(force=True, renew=True)
    st = sched.store.get_account_state("mmdzxy")
    assert st["cooldown_reason"] == "manual_verification_required"

    # A real editor success resets about_streak to 0.
    now[0] = 30000.0
    sched.record_attempt(
        "mmdzxy",
        ExecutionOutcome(status="succeeded", profile="mmdzxy"),
        kind="image",
    )
    assert sched.store.get_account_state("mmdzxy")["about_streak"] == 0


def test_upload_selector_drift_cools_only_upload_capability(tmp_path: Path) -> None:
    now = [1000.0]
    sched = _make_scheduler(tmp_path, [_meta("mmdzxy"), _meta("backup")], now)
    drift = ExecutionOutcome(
        status="failed",
        profile="mmdzxy",
        error_type=UiSelectorDriftError.problem_type,
        error_detail="upload menu button (add_2) missing",
        charged="no",
    )
    decision = classify_failover(drift, sched.settings)
    assert decision.capability == CAPABILITY_UPLOAD
    assert decision.cooldown_reason == "upload_selector_drift"

    sched.record_attempt("mmdzxy", drift, kind="image")
    sched.store.upsert_account_state("mmdzxy", last_used_at=900.0)
    sched.store.upsert_account_state("backup", last_used_at=950.0)

    # Text-only job (no upload cap) still sees mmdzxy as healthy.
    assert sched.pick_profile("image") == "mmdzxy"
    # Upload job skips mmdzxy and picks backup.
    assert (
        sched.pick_profile("image", required_capabilities=frozenset({CAPABILITY_UPLOAD}))
        == "backup"
    )
    # Upload success clears the upload capability cooldown immediately.
    sched.record_attempt(
        "mmdzxy",
        ExecutionOutcome(status="succeeded", profile="mmdzxy"),
        kind="image",
        capabilities=frozenset({CAPABILITY_UPLOAD}),
    )
    mmdzxy_health = next(h for h in sched.snapshot_health() if h.profile == "mmdzxy")
    assert mmdzxy_health.capability_cooldowns == ()
    assert (
        sched.pick_profile(
            "image",
            preferred="mmdzxy",
            required_capabilities=frozenset({CAPABILITY_UPLOAD}),
        )
        == "mmdzxy"
    )


class _FakePage:
    def __init__(self, responses: list[Any]) -> None:
        self._responses = list(responses)
        self.calls = 0

    async def evaluate(self, _script: str, _arg: Any = None) -> Any:
        self.calls += 1
        val = self._responses.pop(0) if self._responses else False
        if isinstance(val, Exception):
            raise val
        return val


@pytest.mark.asyncio
async def test_watch_composer_error_fast_fail_and_guards(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "gflow_cli.api.transports._mc_error_watch.AGENT_COMPOSER_ERROR_POLL_S", 0.01
    )
    # 1. New error icon resolves future early.
    page = _FakePage([None, True])
    async with watch_composer_error(page, watch=True) as err_fut:
        result = await asyncio.wait_for(err_fut, timeout=0.5)
    assert isinstance(result, TransportTimeoutError)
    assert result.next_action == "reconcile"

    # 2. Lost reply body prevents composer error from ending the wait.
    page_lost = _FakePage([None, True])
    async with watch_composer_error(page_lost, watch=True, lost=lambda: True) as err_fut:
        await asyncio.sleep(0.05)
        assert not err_fut.done()

    # 3. watch=False leaves future unresolved (multi-image run).
    page_multi = _FakePage([True])
    async with watch_composer_error(page_multi, watch=False) as err_fut:
        await asyncio.sleep(0.03)
        assert not err_fut.done()
        assert page_multi.calls == 0

    # 4. page.evaluate error degrades cleanly without raising.
    page_err = _FakePage([RuntimeError("detached")])
    async with watch_composer_error(page_err, watch=True) as err_fut:
        await asyncio.sleep(0.03)
        assert not err_fut.done()


def test_recover_orphans_protects_extend_and_paid_upscales(tmp_path: Path) -> None:
    sched = _make_scheduler(tmp_path, [_meta("acc_a")], [1000.0])
    mgr = PoolJobManager(scheduler=sched, store=sched.store)
    dead_owner = "dead-999999-test"
    for jid, kind, task_type, payload in (
        ("j-ext", "extend", "extend_video", {"media_id": "m1", "prompt": "go"}),
        ("j-up4k", "upscale", "upscale_image", {"media_id": "m2", "scale": "4k"}),
        ("j-upv", "upscale", "upscale_video", {"media_id": "m3", "scale": "1080p"}),
        ("j-up2k", "upscale", "upscale_image", {"media_id": "m4", "scale": "2k"}),
        ("j-img", "image", "t2i", {"prompt": "cat"}),
    ):
        sched.store.create_job(
            PoolJob(
                job_id=jid,
                kind=kind,  # type: ignore[arg-type]
                task_type=task_type,
                status="running",
                assigned_profile="acc_a",
                payload=payload,
                owner=dead_owner,
            )
        )
    # Prevent actual background task execution during synchronous unit test.
    mgr._start = lambda _jid: None  # type: ignore[method-assign]
    summary = mgr.recover_orphans()
    assert sorted(summary["abandoned"]) == ["j-ext", "j-up4k", "j-upv"]
    assert sorted(summary["restarted"]) == ["j-img", "j-up2k"]
    assert mgr.get_job("j-up4k") is not None and mgr.get_job("j-up4k").may_have_spent is True  # type: ignore[union-attr]
    assert mgr.get_job("j-ext") is not None and mgr.get_job("j-ext").status == "indeterminate"  # type: ignore[union-attr]


def test_lookup_orphan_queue_handles_refuses_ambiguous_prompts(tmp_path: Path) -> None:
    db_path = tmp_path / "gflow.db"
    con = sqlite3.connect(db_path)
    con.execute(
        """
        CREATE TABLE generation_queue (
            task_id TEXT,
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
    now_iso = "2026-12-24T04:00:00.000Z"
    for tid, mid in (("other-1", "mid-1"), ("other-2", "mid-2")):
        con.execute(
            "INSERT INTO generation_queue VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                tid,
                "acc_a",
                "t2v",
                "completed",
                mid,
                json.dumps({"project_id": "proj-1"}),
                json.dumps({"prompt": "same prompt"}),
                now_iso,
                now_iso,
            ),
        )
    con.commit()
    con.close()

    ambig_job = PoolJob(
        job_id="job-ambig",
        kind="video",
        task_type="t2v",
        status="running",
        assigned_profile="acc_a",
        payload={"prompt": "same prompt"},
        created_at=now_iso,
        updated_at=now_iso,
    )
    assert lookup_orphan_queue_handles(ambig_job, db_path=db_path) == (None, None)

    # Exact task_id prefix always wins unambiguously.
    exact_job = PoolJob(
        job_id="job-exact",
        kind="video",
        task_type="t2v",
        status="running",
        assigned_profile="acc_a",
        payload={"prompt": "different"},
        created_at=now_iso,
        updated_at=now_iso,
    )
    con = sqlite3.connect(db_path)
    con.execute(
        "INSERT INTO generation_queue VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            "plus-job-exact-abc123",
            "acc_a",
            "t2v",
            "completed",
            "mid-exact",
            json.dumps({"project_id": "proj-exact"}),
            json.dumps({"prompt": "different"}),
            now_iso,
            now_iso,
        ),
    )
    con.commit()
    con.close()
    assert lookup_orphan_queue_handles(exact_job, db_path=db_path) == ("mid-exact", "proj-exact")


def test_progress_quality_metrics_and_risk_windows(tmp_path: Path) -> None:
    db_path = tmp_path / "plus_state.db"
    store = PlusStateStore(db_path)
    anchor = datetime(2026, 12, 24, 12, 0, tzinfo=UTC)
    t0 = (anchor - timedelta(seconds=100)).isoformat().replace("+00:00", "Z")
    t1 = (anchor - timedelta(seconds=70)).isoformat().replace("+00:00", "Z")
    t2 = (anchor - timedelta(seconds=40)).isoformat().replace("+00:00", "Z")
    t3 = (anchor - timedelta(seconds=10)).isoformat().replace("+00:00", "Z")

    store.create_job(
        PoolJob(
            job_id="eff-1",
            kind="image",
            task_type="t2i",
            status="succeeded",
            assigned_profile="a",
            payload={"prompt": "1"},
            result={"profile": "a", "skipped_existing": False},
            attempts=[{"profile": "a", "status": "succeeded", "started_at": t0, "finished_at": t1}],
            created_at=t0,
            updated_at=t1,
        )
    )
    store.create_job(
        PoolJob(
            job_id="eff-2",
            kind="image",
            task_type="t2i",
            status="succeeded",
            assigned_profile="b",
            payload={"prompt": "2"},
            result={"profile": "b", "skipped_existing": False},
            attempts=[
                {
                    "profile": "a",
                    "status": "failed",
                    "error_type": "waf-rejection",
                    "started_at": t0,
                    "finished_at": t1,
                },
                {"profile": "b", "status": "succeeded", "started_at": t2, "finished_at": t3},
            ],
            created_at=t0,
            updated_at=t3,
        )
    )
    store.create_job(
        PoolJob(
            job_id="skip-1",
            kind="image",
            task_type="t2i",
            status="succeeded",
            assigned_profile="a",
            payload={"prompt": "3"},
            result={"profile": "a", "skipped_existing": True},
            created_at=t0,
            updated_at=t3,
        )
    )
    store.create_job(
        PoolJob(
            job_id="rec-1",
            kind="image",
            task_type="t2i",
            status="succeeded",
            assigned_profile="b",
            payload={"prompt": "4"},
            result={"profile": "b", "recovered": True},
            created_at=t0,
            updated_at=t3,
        )
    )
    store.create_job(
        PoolJob(
            job_id="fail-b",
            kind="image",
            task_type="t2i",
            status="failed",
            assigned_profile="b",
            payload={"prompt": "5"},
            attempts=[
                {
                    "profile": "b",
                    "status": "failed",
                    "error_type": "auth-expired",
                    "started_at": t2,
                    "finished_at": t3,
                }
            ],
            created_at=t2,
            updated_at=t3,
        )
    )

    rep = build_progress_report(db_path, now=anchor)
    assert rep["effective_succeeded"] == 2
    assert rep["skipped_existing"] == 1
    assert rep["recovered"] == 1
    assert rep["first_try_success_rate"] == 0.5
    assert rep["attempt_waste"]["succeeded_exec_s"] == 60.0
    assert rep["attempt_waste"]["failed_exec_s"] == 60.0
    assert rep["attempt_waste"]["failed_exec_ratio"] == 0.5

    rw = query_risk_windows(db_path, now_utc=anchor)
    assert rw["cross_account_incident"] is True
    assert rw["window_1h"]["affected_profiles"] == ["a", "b"]


@pytest.mark.asyncio
async def test_submit_batch_preflight_and_require_healthy(tmp_path: Path) -> None:
    sched = _make_scheduler(tmp_path, [_meta("acc_a")], [1000.0])
    sched.set_disabled("acc_a", disabled=True)
    mgr = PoolJobManager(scheduler=sched, store=sched.store)

    dry = await mgr.submit_batch([{"kind": "image", "prompt": "hi"}], dry_run=True)
    assert dry["preflight"]["healthy_profiles"] == []
    assert dry["preflight"]["blocked_profiles"]["acc_a"] == "manually_disabled"
    assert dry["preflight"]["warnings"]

    refused = await mgr.submit_batch([{"kind": "image", "prompt": "hi"}], require_healthy=True)
    assert refused["status"] == "error"
    assert refused["error"]["status"] == 503
    assert mgr.list_jobs() == []
