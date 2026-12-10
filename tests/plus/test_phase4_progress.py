"""Phase 4 tests: read-only SQL progress reporting (including 10k-row DB) and pool status."""

from __future__ import annotations

import json
import sqlite3
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from gflow_cli.cli import main as cli_main
from gflow_cli.config import reset_settings
from gflow_cli.plus import cli_plus, mcp_plus_ops
from gflow_cli.plus.config import PlusSettings, reset_plus_settings
from gflow_cli.plus.pool.browser_pool import WarmBrowserPool
from gflow_cli.plus.pool.manager import PoolJobManager
from gflow_cli.plus.pool.models import ExecutionOutcome
from gflow_cli.plus.pool.progress import build_progress_report
from gflow_cli.plus.pool.scheduler import AccountPoolScheduler
from gflow_cli.plus.pool.state_store import PlusStateStore
from gflow_cli.profile_store import ProfileMeta


def _iso(dt: datetime) -> str:
    return dt.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def test_progress_report_on_10k_rows_counts_failures_throughput_eta_and_phase(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "plus_state.db"
    PlusStateStore(db_path)  # initializes schema + indexes

    worker_db = tmp_path / "gflow.db"
    wcon = sqlite3.connect(worker_db)
    try:
        wcon.execute(
            "CREATE TABLE generation_queue ("
            "task_id TEXT PRIMARY KEY, profile_name TEXT, status TEXT, "
            "checkpoint_json TEXT, updated_at TEXT)"
        )
        wcon.execute(
            "INSERT INTO generation_queue VALUES (?, ?, ?, ?, ?)",
            (
                "wt-1",
                "acc_a",
                "processing",
                json.dumps({"phase": "submit_attempted"}),
                "2026-12-06T12:00:00.000Z",
            ),
        )
        wcon.commit()
    finally:
        wcon.close()

    now = datetime(2026, 12, 6, 12, 0, 0, tzinfo=UTC)
    rows: list[tuple[Any, ...]] = []
    # 9,000 old succeeded jobs (> 60m ago)
    old_ts = _iso(now - timedelta(hours=3))
    for i in range(9000):
        rows.append(
            (
                f"job-old-{i}",
                "batch-big",
                f"scene_{i:05d}",
                "image",
                "t2i",
                "succeeded",
                None,
                "acc_a" if i % 2 == 0 else "acc_b",
                "{}",
                json.dumps({"skipped_existing": False}),
                None,
                0,
                "[]",
                "[]",
                old_ts,
                old_ts,
                None,
            )
        )
    # 30 succeeded in last 15m (20 on acc_a with 20s duration, 10 on acc_b with 40s duration)
    for i in range(30):
        prof = "acc_a" if i < 20 else "acc_b"
        dur_s = 20 if prof == "acc_a" else 40
        fin = now - timedelta(minutes=5)
        start = fin - timedelta(seconds=dur_s)
        attempts = [
            {
                "profile": prof,
                "status": "succeeded",
                "started_at": _iso(start),
                "finished_at": _iso(fin),
            }
        ]
        rows.append(
            (
                f"job-15m-{i}",
                "batch-big",
                f"scene_recent_{i:03d}",
                "image",
                "t2i",
                "succeeded",
                None,
                prof,
                "{}",
                json.dumps({"skipped_existing": False}),
                None,
                0,
                json.dumps(attempts),
                "[]",
                _iso(start),
                _iso(fin),
                None,
            )
        )
    # 15 succeeded between 15m and 60m ago on acc_b (60s duration)
    for i in range(15):
        fin = now - timedelta(minutes=30)
        start = fin - timedelta(seconds=60)
        attempts = [
            {
                "profile": "acc_b",
                "status": "succeeded",
                "started_at": _iso(start),
                "finished_at": _iso(fin),
            }
        ]
        rows.append(
            (
                f"job-60m-{i}",
                "batch-big",
                f"scene_mid_{i:03d}",
                "image",
                "t2i",
                "succeeded",
                None,
                "acc_b",
                "{}",
                json.dumps({"skipped_existing": False}),
                None,
                0,
                json.dumps(attempts),
                "[]",
                _iso(start),
                _iso(fin),
                None,
            )
        )
    # 5 skipped_existing within 15m (must NOT inflate throughput)
    for i in range(5):
        ts = _iso(now - timedelta(minutes=2))
        rows.append(
            (
                f"job-skip-{i}",
                "batch-big",
                f"scene_skip_{i}",
                "image",
                "t2i",
                "succeeded",
                None,
                "cached",
                "{}",
                json.dumps({"skipped_existing": True}),
                None,
                0,
                "[]",
                "[]",
                ts,
                ts,
                None,
            )
        )
    # 500 failed (300 waf-rejection, 200 presubmit-stall) + 50 indeterminate
    for i in range(500):
        etype = "waf-rejection" if i < 300 else "presubmit-stall"
        rows.append(
            (
                f"job-fail-{i}",
                "batch-big",
                f"scene_fail_{i}",
                "image",
                "t2i",
                "failed",
                None,
                "acc_a",
                "{}",
                None,
                json.dumps({"type": etype, "detail": "err"}),
                0,
                "[]",
                "[]",
                old_ts,
                old_ts,
                None,
            )
        )
    for i in range(50):
        rows.append(
            (
                f"job-ind-{i}",
                "batch-big",
                f"scene_ind_{i}",
                "video",
                "t2v",
                "indeterminate",
                None,
                "acc_a",
                "{}",
                None,
                json.dumps({"type": "owner-exited", "detail": "lost"}),
                1,
                "[]",
                "[]",
                old_ts,
                old_ts,
                None,
            )
        )
    # 398 queued + 2 running (total = 10,000 rows!)
    for i in range(398):
        rows.append(
            (
                f"job-q-{i}",
                "batch-big",
                f"scene_q_{i}",
                "image",
                "t2i",
                "queued",
                None,
                None,
                "{}",
                None,
                None,
                0,
                "[]",
                "[]",
                old_ts,
                old_ts,
                None,
            )
        )
    for idx, (prof, sec_ago) in enumerate((("acc_a", 45), ("acc_b", 12))):
        run_ts = _iso(now - timedelta(seconds=sec_ago))
        rows.append(
            (
                f"job-run-{idx}",
                "batch-big",
                f"hero_run_{idx}",
                "image",
                "t2i",
                "running",
                None,
                prof,
                "{}",
                None,
                None,
                0,
                "[]",
                "[]",
                run_ts,
                run_ts,
                "owner-1",
            )
        )

    assert len(rows) == 10000
    con = sqlite3.connect(db_path)
    try:
        con.executemany(
            "INSERT INTO plus_jobs ("
            "job_id, batch_id, label, kind, task_type, status, preferred_profile, "
            "assigned_profile, payload_json, result_json, error_json, may_have_spent, "
            "attempts_json, depends_on_json, created_at, updated_at, owner"
            ") VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            rows,
        )
        con.commit()
    finally:
        con.close()

    t0 = time.perf_counter()
    report = build_progress_report(db_path, batch_id="batch-big", now=now, worker_db_path=worker_db)
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    assert elapsed_ms < 2000.0  # fast indexed read-only SQL on 10k rows

    assert report["total"] == 10000
    assert report["done"] is False
    assert report["remaining"] == 400
    assert report["counts"] == {
        "queued": 398,
        "running": 2,
        "succeeded": 9050,
        "failed": 500,
        "indeterminate": 50,
        "cancelled": 0,
    }
    assert report["top_failures"] == [
        {"error_type": "waf-rejection", "count": 300},
        {"error_type": "presubmit-stall", "count": 200},
        {"error_type": "owner-exited", "count": 50},
    ]
    assert report["succeeded_15m"] == 30
    assert report["succeeded_60m"] == 45
    assert report["recent_rate_per_min"] == 2.0  # 30 / 15m
    assert report["eta_seconds"] == 12000.0  # 400 / (2/min) * 60s
    assert report["eta_human"] == "3h20m"

    by_prof = {p["profile"]: p for p in report["profiles"]}
    assert by_prof["acc_a"]["succeeded_15m"] == 20
    assert by_prof["acc_a"]["succeeded_60m"] == 20
    assert by_prof["acc_a"]["median_duration_s"] == 20.0
    assert by_prof["acc_b"]["succeeded_15m"] == 10
    assert by_prof["acc_b"]["succeeded_60m"] == 25
    assert by_prof["acc_b"]["median_duration_s"] == 60.0  # 10x40s + 15x60s -> median 60s

    assert len(report["running_jobs"]) == 2
    assert report["running_jobs"][0]["label"] == "hero_run_0"
    assert report["running_jobs"][0]["profile"] == "acc_a"
    assert report["running_jobs"][0]["phase"] == "submit_attempted"
    assert report["running_jobs"][0]["elapsed_s"] == 45.0
    assert report["running_jobs"][1]["label"] == "hero_run_1"
    assert report["running_jobs"][1]["phase"] is None
    assert report["running_jobs"][1]["elapsed_s"] == 12.0

    # Label LIKE filter works accurately
    like_report = build_progress_report(db_path, label="hero_run_%", now=now)
    assert like_report["total"] == 2
    assert like_report["counts"]["running"] == 2

    # Mutually exclusive filter raises ValueError
    with pytest.raises(ValueError, match="not both"):
        build_progress_report(db_path, batch_id="batch-big", label="hero_%")


@pytest.mark.asyncio
async def test_mcp_and_cli_progress_and_pool_status_display_cap_and_backoff(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "plus_state.db"
    store = PlusStateStore(db_path)
    store.upsert_egress_state("direct", current_cap=1, backoff_multiplier=1.8)

    monkeypatch.setenv("GFLOW_CLI_HOME", str(tmp_path))
    monkeypatch.setenv("GFLOW_PLUS_STATE_DB_PATH", str(db_path))
    reset_settings()
    reset_plus_settings()

    mcp_res = await mcp_plus_ops.gflow_plus_progress()
    assert mcp_res["status"] == "ok"
    assert mcp_res["total"] == 0
    bad = await mcp_plus_ops.gflow_plus_progress(batch_id="b1", label="x%")
    assert bad["status"] == "error"

    settings = PlusSettings(state_db_path=db_path, stagger_seconds=0.0, speed_mode="manual")
    profiles = [
        ProfileMeta(
            name=name,
            profile_dir=tmp_path / f"p_{name}",
            cookies_present=True,
            last_used_at=None,
            is_default=(name == "acc_a"),
            google_account=f"{name}@example.com",
        )
        for name in ("acc_a", "acc_b", "acc_c")
    ]
    scheduler = AccountPoolScheduler(
        store=store,
        settings=settings,
        profile_lister=lambda: profiles,
        browser_pool=WarmBrowserPool(settings=settings),
    )

    async def noop(*_args: Any, **_kwargs: Any) -> ExecutionOutcome:
        return ExecutionOutcome(status="succeeded", profile="acc_a")

    manager = PoolJobManager(scheduler=scheduler, executor=noop, settings=settings, store=store)
    monkeypatch.setattr(cli_plus, "get_pool_manager", lambda: manager)

    runner = CliRunner()
    status_res = runner.invoke(cli_main, ["plus", "pool", "status"])
    assert status_res.exit_code == 0, status_res.output
    assert "cap=1" in status_res.output
    assert "backoff=1.8x" in status_res.output

    prog_res = runner.invoke(cli_main, ["plus", "pool", "progress", "--json"])
    assert prog_res.exit_code == 0, prog_res.output
    prog_data = json.loads(prog_res.stdout)
    assert prog_data["status"] == "ok"
    assert prog_data["total"] == 0
