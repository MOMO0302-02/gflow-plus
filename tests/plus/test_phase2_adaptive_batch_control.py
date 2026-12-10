"""Phase 2 tests: adaptive per-egress concurrency, multi-manifest run-batch with
progress/retries, and atomic set-active profile control."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from gflow_cli.cli import main as cli_main
from gflow_cli.plus import cli_plus, mcp_plus_ops
from gflow_cli.plus.config import PlusSettings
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


def _make_pool(
    tmp_path: Path,
    executor_fn: Any,
    *,
    names: tuple[str, ...] = ("acc_a", "acc_b", "acc_c", "acc_d"),
    **overrides: Any,
) -> tuple[PoolJobManager, AccountPoolScheduler]:
    settings = PlusSettings(
        state_db_path=tmp_path / "plus_state.db",
        stagger_seconds=0.0,
        egress_min_interval_s=0.0,
        image_egress_min_interval_s=0.0,
        egress_jitter_ratio=0.0,
        egress_breather_every=0,
        egress_waf_cooldown_s=0.0,
        waf_cooldown_s=0.0,
        transient_cooldown_s=0.0,
        **overrides,
    )
    store = PlusStateStore(tmp_path / "plus_state.db")

    async def fake_inspect(name: str, *, refresh: bool = False) -> dict[str, Any]:
        del refresh
        return {"profile": name, "authenticated": True, "credits": 1000}

    scheduler = AccountPoolScheduler(
        store=store,
        settings=settings,
        profile_lister=lambda: _profiles(tmp_path, *names),
        credits_inspector=fake_inspect,
        jitter_range=lambda _spec: (0.0, 0.0),
        browser_pool=WarmBrowserPool(settings=settings),
    )
    manager = PoolJobManager(
        scheduler=scheduler, executor=executor_fn, settings=settings, store=store
    )
    return manager, scheduler


# --- Adaptive per-egress concurrency (AIMD) -----------------------------------------


def test_adaptive_cap_starts_at_min_2_and_max_cap_and_persists_aimd(tmp_path: Path) -> None:
    async def noop(*_args: Any, **_kwargs: Any) -> ExecutionOutcome:
        return ExecutionOutcome(status="succeeded", profile="acc_a")

    _, scheduler = _make_pool(
        tmp_path,
        noop,
        names=("acc_a", "acc_b", "acc_c", "acc_d"),
        adaptive_step_up_after=3,
        speed_mode="manual",
    )
    report = scheduler.health_report()
    assert report["adaptive_concurrency"] is True
    assert report["egress_groups"][0]["current_cap"] == 2

    # WAF drops cap from 2 -> 1 and resets clean streak
    scheduler.record_attempt(
        "acc_a",
        ExecutionOutcome(
            status="failed",
            profile="acc_a",
            error_type="waf-rejection",
            error_detail="PUBLIC_ERROR_UNUSUAL_ACTIVITY",
            charged="no",
        ),
    )
    assert scheduler.health_report()["egress_groups"][0]["current_cap"] == 1
    assert scheduler.store.get_egress_state("direct")["current_cap"] == 1

    # Another reCAPTCHA never drops below floor 1
    scheduler.record_attempt(
        "acc_b",
        ExecutionOutcome(
            status="failed",
            profile="acc_b",
            error_type="recaptcha-failed",
            error_detail="reCAPTCHA verification failed",
            charged="no",
        ),
    )
    assert scheduler.health_report()["egress_groups"][0]["current_cap"] == 1

    # Skipped-existing successes do not advance the clean streak
    for _ in range(5):
        scheduler.record_attempt(
            "acc_a",
            ExecutionOutcome(status="succeeded", profile="acc_a", skipped_existing=True),
        )
    assert scheduler.health_report()["egress_groups"][0]["current_cap"] == 1

    # 3 consecutive clean successes step cap up 1 -> 2, next 3 step 2 -> 3, next 3 -> 4, capped at 4
    for expected in (1, 1, 2, 2, 2, 3, 3, 3, 4, 4, 4, 4):
        scheduler.record_attempt("acc_a", ExecutionOutcome(status="succeeded", profile="acc_a"))
        assert scheduler.health_report()["egress_groups"][0]["current_cap"] == expected

    # Persisted across a fresh scheduler reading the same SQLite DB
    _, reloaded = _make_pool(
        tmp_path,
        noop,
        names=("acc_a", "acc_b", "acc_c", "acc_d"),
        adaptive_step_up_after=3,
        speed_mode="manual",
    )
    assert reloaded.health_report()["egress_groups"][0]["current_cap"] == 4


def test_adaptive_cap_respects_max_concurrent_and_single_profile_and_static_mode(
    tmp_path: Path,
) -> None:
    async def noop(*_args: Any, **_kwargs: Any) -> ExecutionOutcome:
        return ExecutionOutcome(status="succeeded", profile="acc_a")

    _, single = _make_pool(tmp_path / "one", noop, names=("acc_a",))
    assert single.health_report()["egress_groups"][0]["current_cap"] == 1

    _, explicit_cap = _make_pool(
        tmp_path / "capped",
        noop,
        names=("acc_a", "acc_b", "acc_c"),
        max_concurrent_per_egress=1,
    )
    assert explicit_cap.health_report()["egress_groups"][0]["current_cap"] == 1

    _, static = _make_pool(
        tmp_path / "static",
        noop,
        names=("acc_a", "acc_b", "acc_c"),
        adaptive_concurrency=False,
        max_concurrent_per_egress=0,
    )
    assert static.health_report()["adaptive_concurrency"] is False
    assert static.health_report()["egress_groups"][0]["current_cap"] is None


@pytest.mark.asyncio
async def test_can_schedule_enforces_adaptive_current_cap(tmp_path: Path) -> None:
    active = 0
    max_active = 0

    async def fake_exec(
        profile: str, _task_type: str, _payload: dict[str, Any]
    ) -> ExecutionOutcome:
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        await asyncio.sleep(0.06)
        active -= 1
        return ExecutionOutcome(status="succeeded", profile=profile)

    manager, scheduler = _make_pool(
        tmp_path,
        fake_exec,
        names=("acc_a", "acc_b", "acc_c", "acc_d"),
        adaptive_step_up_after=20,
        speed_mode="manual",
    )
    # Default adaptive cap starts at 2 -> at most 2 concurrent out of 4 profiles
    batch = await manager.submit_batch([{"kind": "image", "prompt": f"p{i}"} for i in range(4)])
    waited = await manager.wait_jobs(batch_id=batch["batch_id"], timeout_s=5.0)
    assert waited["counts"]["succeeded"] == 4
    assert max_active == 2

    # Static mode (adaptive_concurrency=False) lets all 4 run concurrently
    active = 0
    max_active = 0
    static_mgr, _ = _make_pool(
        tmp_path / "static",
        fake_exec,
        names=("acc_a", "acc_b", "acc_c", "acc_d"),
        adaptive_concurrency=False,
        max_concurrent_per_egress=0,
    )
    batch2 = await static_mgr.submit_batch([{"kind": "image", "prompt": f"q{i}"} for i in range(4)])
    waited2 = await static_mgr.wait_jobs(batch_id=batch2["batch_id"], timeout_s=5.0)
    assert waited2["counts"]["succeeded"] == 4
    assert max_active == 4
    assert scheduler.can_schedule_profile_now("acc_a", "direct", "image") is True


# --- Multi-manifest run-batch with progress and retries -----------------------------


def test_run_batch_multi_manifest_progress_to_stderr_and_json_compat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    m1 = tmp_path / "m1.json"
    m2 = tmp_path / "m2.json"
    m1.write_text(json.dumps([{"kind": "image", "prompt": "a1", "label": "s1"}]), encoding="utf-8")
    m2.write_text(
        json.dumps({"items": [{"kind": "image", "prompt": "b1", "label": "s1"}]}),
        encoding="utf-8",
    )

    seen_managers: list[int] = []

    async def fake_exec(
        profile: str, _task_type: str, _payload: dict[str, Any]
    ) -> ExecutionOutcome:
        await asyncio.sleep(0.08)
        return ExecutionOutcome(status="succeeded", profile=profile, media_id="m")

    manager, _ = _make_pool(tmp_path, fake_exec, names=("acc_a", "acc_b"))

    def get_mgr() -> PoolJobManager:
        seen_managers.append(id(manager))
        return manager

    monkeypatch.setattr(cli_plus, "get_pool_manager", get_mgr)
    runner = CliRunner()
    res = runner.invoke(
        cli_plus.plus,
        ["run-batch", str(m1), str(m2), "--progress-interval", "0.05", "--json"],
    )
    assert res.exit_code == 0, res.output
    data = json.loads(res.stdout)
    assert data["done"] is True
    assert data["total"] == 2
    assert data["counts"]["succeeded"] == 2
    assert len(data["batches"]) == 2
    assert len(data["batch_ids"]) == 2
    assert len(set(seen_managers)) == 1
    # Progress lines go to stderr in --json mode
    assert "done=" in res.stderr
    assert "img/min" in res.stderr
    assert "ETA" in res.stderr


def test_run_batch_retries_only_charged_no_failures_and_respects_skip_if_exists(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    out_ok = tmp_path / "ok.png"
    out_retry = tmp_path / "retry.png"
    out_spent = tmp_path / "spent.png"
    manifest = tmp_path / "batch.json"
    manifest.write_text(
        json.dumps(
            [
                {"kind": "image", "prompt": "ok", "label": "ok", "out_file": str(out_ok)},
                {"kind": "image", "prompt": "flaky", "label": "flaky", "out_file": str(out_retry)},
                {
                    "kind": "video",
                    "prompt": "spent",
                    "label": "spent",
                    "out_file": str(out_spent),
                },
            ]
        ),
        encoding="utf-8",
    )

    attempts_by_prompt: dict[str, int] = {}

    async def fake_exec(profile: str, _task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        prompt = str(payload["prompt"])
        attempts_by_prompt[prompt] = attempts_by_prompt.get(prompt, 0) + 1
        if prompt == "ok":
            out_ok.write_bytes(b"ok")
            return ExecutionOutcome(
                status="succeeded", profile=profile, output_paths=(str(out_ok),)
            )
        if prompt == "flaky":
            if attempts_by_prompt[prompt] == 1:
                return ExecutionOutcome(
                    status="failed",
                    profile=profile,
                    error_type="custom-final-error",
                    error_detail="failed cleanly before submit",
                    charged="no",
                )
            out_retry.write_bytes(b"ok")
            return ExecutionOutcome(
                status="succeeded", profile=profile, output_paths=(str(out_retry),)
            )
        return ExecutionOutcome(
            status="indeterminate",
            profile=profile,
            error_type="post-submit-timeout",
            error_detail="may have spent",
            charged="maybe",
        )

    manager, _ = _make_pool(
        tmp_path,
        fake_exec,
        names=("acc_a",),
        max_failover_attempts=1,
    )
    monkeypatch.setattr(cli_plus, "get_pool_manager", lambda: manager)
    runner = CliRunner()
    res = runner.invoke(
        cli_main,
        [
            "plus",
            "run-batch",
            str(manifest),
            "--retries",
            "2",
            "--progress-interval",
            "0",
            "--json",
        ],
    )
    assert res.exit_code == 0, res.output
    data = json.loads(res.stdout)
    assert data["total"] == 3
    assert data["counts"]["succeeded"] == 2
    assert data["counts"]["failed"] == 0
    assert data["counts"]["indeterminate"] == 1
    assert data["retries_performed"] == 1
    assert attempts_by_prompt["ok"] == 1
    assert attempts_by_prompt["flaky"] == 2
    assert attempts_by_prompt["spent"] == 1  # never retried charged=maybe/indeterminate!


# --- Atomic set-active --------------------------------------------------------------


@pytest.mark.asyncio
async def test_set_active_switches_atomically_and_fires_listener_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def noop(*_args: Any, **_kwargs: Any) -> ExecutionOutcome:
        return ExecutionOutcome(status="succeeded", profile="acc_a")

    manager, scheduler = _make_pool(tmp_path, noop, names=("acc_a", "acc_b", "acc_c"))
    # Start with only acc_a active
    scheduler.set_disabled("acc_b", disabled=True)
    scheduler.set_disabled("acc_c", disabled=True)

    listener_snapshots: list[list[str]] = []

    def on_change(_all_waiters: bool) -> None:
        enabled_now = [a.profile for a in scheduler.snapshot_health() if not a.disabled]
        listener_snapshots.append(enabled_now)

    scheduler.add_state_listener(on_change)
    monkeypatch.setattr(mcp_plus_ops.core, "_pool", lambda: manager)

    # Atomically switch from {acc_a} -> {acc_b, acc_c} via MCP
    res = await mcp_plus_ops.gflow_plus_profile_control("set-active", profiles=["acc_b", "acc_c"])
    assert res["status"] == "ok"
    assert res["enabled"] == ["acc_b", "acc_c"]
    assert res["disabled"] == ["acc_a"]
    # Fired ONCE, and never observed an empty active set
    assert listener_snapshots == [["acc_b", "acc_c"]]

    # Reject unknown profile cleanly without modifying DB
    bad = await mcp_plus_ops.gflow_plus_profile_control("set_active", profiles="nonexistent")
    assert bad["status"] == "error"
    assert [a.profile for a in scheduler.snapshot_health() if not a.disabled] == ["acc_b", "acc_c"]


def test_cli_set_active_switches_atomically(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def noop(*_args: Any, **_kwargs: Any) -> ExecutionOutcome:
        return ExecutionOutcome(status="succeeded", profile="acc_a")

    manager, scheduler = _make_pool(tmp_path, noop, names=("acc_a", "acc_b", "acc_c"))
    scheduler.set_disabled("acc_a", disabled=True)
    snapshots: list[list[str]] = []
    scheduler.add_state_listener(
        lambda _all: snapshots.append(
            [a.profile for a in scheduler.snapshot_health() if not a.disabled]
        )
    )
    monkeypatch.setattr(cli_plus, "get_pool_manager", lambda: manager)
    runner = CliRunner()
    cli_res = runner.invoke(
        cli_main,
        ["plus", "pool", "profile-control", "set-active", "--profiles", "acc_a,acc_c", "--json"],
    )
    assert cli_res.exit_code == 0, cli_res.output
    parsed = json.loads(cli_res.stdout)
    assert parsed["enabled"] == ["acc_a", "acc_c"]
    assert parsed["disabled"] == ["acc_b"]
    assert snapshots == [["acc_a", "acc_c"]]
