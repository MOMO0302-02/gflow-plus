"""Unit tests for Track 2 Commit 2 (E1-E5 efficiency & N1-N6 new MCP features)."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import av  # type: ignore[import-untyped]
import numpy as np
import pytest

from gflow_cli.api.transports.migrated_recover import RecoveredClip
from gflow_cli.config import reset_settings
from gflow_cli.data.store import DataStore
from gflow_cli.errors import QueueSchemaError
from gflow_cli.mcp import resources as mcp_resources
from gflow_cli.mcp import server as mcp_server_mod
from gflow_cli.mcp import tools as mcp_tools
from gflow_cli.plus import mcp_plus, mcp_plus_ops
from gflow_cli.plus.config import PlusSettings
from gflow_cli.plus.pool import executor as executor_mod
from gflow_cli.plus.pool.browser_pool import WarmBrowserPool
from gflow_cli.plus.pool.manager import PoolJobManager
from gflow_cli.plus.pool.models import ExecutionOutcome, PoolJob
from gflow_cli.plus.pool.progress import build_progress_report
from gflow_cli.plus.pool.scheduler import AccountPoolScheduler
from gflow_cli.plus.pool.state_store import PlusStateStore
from gflow_cli.profile_store import ProfileMeta
from gflow_cli.services.video_audio import strip_video_audio
from gflow_cli.worker.daemon import FlowWorker
from gflow_cli.worker.queue import QueueTask

_UUID_1 = "11111111-1111-1111-1111-111111111111"
_UUID_PROJ = "cccccccc-cccc-cccc-cccc-cccccccccccc"


def _make_manager(
    tmp_path: Path,
    executor: Any | None = None,
    *,
    inspect_fn: Any | None = None,
    now_ref: list[float] | None = None,
    **overrides: Any,
) -> PoolJobManager:
    settings = PlusSettings(
        state_db_path=tmp_path / "plus_state.db",
        stagger_seconds=0.0,
        egress_min_interval_s=0.0,
        image_egress_min_interval_s=0.0,
        egress_jitter_ratio=0.0,
        egress_breather_every=0,
        max_concurrent_per_egress=0,
        rate_limit_cooldown_s=60.0,
        transient_cooldown_s=15.0,
        max_failover_attempts=3,
        **overrides,
    )
    store = PlusStateStore(tmp_path / "plus_state.db")

    async def default_inspect(name: str, *, refresh: bool = False) -> dict[str, Any]:
        return {"profile": name, "authenticated": True, "credits": 900 if refresh else 500}

    profiles = [
        ProfileMeta(
            name=name,
            profile_dir=tmp_path / f"p_{name}",
            cookies_present=True,
            last_used_at=None,
            is_default=(name == "acc_a"),
            google_account=f"{name}@example.com",
        )
        for name in ("acc_a", "acc_b")
    ]
    scheduler = AccountPoolScheduler(
        store=store,
        settings=settings,
        profile_lister=lambda: profiles,
        credits_inspector=inspect_fn or default_inspect,
        clock=(lambda: now_ref[0]) if now_ref is not None else None,
        jitter_range=lambda _spec: (0.0, 0.0),
        browser_pool=WarmBrowserPool(settings=settings),
    )

    async def noop_exec(profile: str, _t: str, _pl: dict[str, Any]) -> ExecutionOutcome:
        return ExecutionOutcome(status="succeeded", profile=profile, media_id=_UUID_1)

    return PoolJobManager(
        scheduler=scheduler,
        executor=executor or noop_exec,
        settings=settings,
        store=store,
    )


# --- E1: Safe gflow_plus_health default & stale refresh ---------------------


@pytest.mark.asyncio
async def test_e1_health_defaults_to_cached_and_stale_refreshes_only_expired(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    refreshed: list[tuple[str, bool]] = []
    now_ref = [10_000.0]

    async def tracking_inspect(name: str, *, refresh: bool = False) -> dict[str, Any]:
        refreshed.append((name, refresh))
        return {"profile": name, "authenticated": True, "credits": 888}

    manager = _make_manager(
        tmp_path,
        inspect_fn=tracking_inspect,
        now_ref=now_ref,
        credit_cache_ttl_s=600.0,
    )
    # acc_a is fresh (checked 100s ago); acc_b is stale (checked 900s ago)
    manager.store.upsert_account_state("acc_a", credits=400, credits_checked_at=9900.0)
    manager.store.upsert_account_state("acc_b", credits=300, credits_checked_at=9100.0)
    monkeypatch.setattr(mcp_plus, "_pool", lambda: manager)

    # Default refresh=False does NOT hit network or evict browsers
    cached = await mcp_plus.gflow_plus_health()
    assert cached["status"] == "ok"
    assert refreshed == []

    # refresh="stale" refreshes ONLY acc_b, leaving fresh acc_a untouched
    stale_res = await mcp_plus.gflow_plus_health(refresh="stale")
    assert stale_res["status"] == "ok"
    assert refreshed == [("acc_b", False)]

    # refresh=True force-refreshes all idle profiles
    refreshed.clear()
    forced = await mcp_plus.gflow_plus_health(refresh=True)
    assert forced["status"] == "ok"
    assert sorted(p for p, _ in refreshed) == ["acc_a", "acc_b"]


# --- E2 & E3: Lean polling, job_ids status, compact, since_hours, no dup IO -


@pytest.mark.asyncio
async def test_e2_wait_jobs_include_jobs_and_job_status_job_ids(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = _make_manager(tmp_path)
    monkeypatch.setattr(mcp_plus, "_pool", lambda: manager)

    old_ts = "2020-01-01T00:00:00.000Z"
    jobs = [
        PoolJob(
            job_id=f"j-{i:03d}",
            batch_id="b-big",
            label=f"s{i:03d}",
            kind="image",
            task_type="t2i",
            status="failed" if i < 3 else "succeeded",
            payload={"prompt": "x"},
            created_at=old_ts,
            updated_at=old_ts,
        )
        for i in range(60)
    ]
    manager.store.create_jobs(jobs)

    active = await mcp_plus.gflow_plus_wait_jobs(
        batch_id="b-big", timeout_seconds=0.1, include_jobs="active"
    )
    assert active["done"] is True
    assert active["truncated"] is True
    assert len(active["jobs"]) == 3
    assert all(j["status"] == "failed" for j in active["jobs"])

    none_res = await mcp_plus.gflow_plus_wait_jobs(
        batch_id="b-big", timeout_seconds=0.1, include_jobs="none"
    )
    assert none_res["jobs"] == []
    assert none_res["truncated"] is True

    failed_res = await mcp_plus.gflow_plus_wait_jobs(
        batch_id="b-big", timeout_seconds=0.1, include_jobs="failed"
    )
    assert len(failed_res["jobs"]) == 3

    all_res = await mcp_plus.gflow_plus_wait_jobs(
        batch_id="b-big", timeout_seconds=0.1, include_jobs="all"
    )
    assert len(all_res["jobs"]) == 60
    assert all_res["truncated"] is False

    # Multi-ID non-blocking status lookup
    multi = await mcp_plus.gflow_plus_job_status(job_ids=["j-000", "j-010", "missing-id"])
    assert multi["status"] == "ok"
    assert multi["count"] == 2
    assert multi["missing_job_ids"] == ["missing-id"]


@pytest.mark.asyncio
async def test_e2_compact_responses_and_progress_since_hours(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = _make_manager(tmp_path)
    monkeypatch.setattr(mcp_plus, "_pool", lambda: manager)

    full_health = await mcp_plus.gflow_plus_health(compact=False)
    lean_health = await mcp_plus.gflow_plus_health(compact=True)
    assert "max_concurrent_per_egress" in full_health
    assert "max_concurrent_per_egress" not in lean_health
    assert len(json.dumps(lean_health)) < len(json.dumps(full_health))

    lean_status = await mcp_plus.gflow_plus_pool_status(compact=True)
    assert "egress_groups" not in lean_status
    assert "active_jobs" in lean_status

    full_models = await mcp_tools.gflow_list_models()
    lean_models = await mcp_tools.gflow_list_models(compact=True)
    assert "aliases" in full_models["image"]["models"][0]
    assert "aliases" not in lean_models["image"]["models"][0]
    assert len(json.dumps(lean_models)) < len(json.dumps(full_models))

    # since_hours scopes progress to recent jobs
    now = datetime(2026, 12, 9, 12, 0, 0, tzinfo=UTC)
    recent_iso = (now - timedelta(minutes=30)).isoformat().replace("+00:00", "Z")
    old_iso = (now - timedelta(hours=48)).isoformat().replace("+00:00", "Z")
    manager.store.create_jobs(
        [
            PoolJob(
                job_id="old-1",
                kind="image",
                task_type="t2i",
                status="succeeded",
                payload={"prompt": "old"},
                created_at=old_iso,
                updated_at=old_iso,
            ),
            PoolJob(
                job_id="new-1",
                kind="image",
                task_type="t2i",
                status="succeeded",
                payload={"prompt": "new"},
                created_at=recent_iso,
                updated_at=recent_iso,
            ),
        ]
    )
    scoped = build_progress_report(manager.store.db_path, since_hours=2.0, now=now)
    assert scoped["total"] == 1
    assert scoped["filter"]["since_hours"] == 2.0
    with pytest.raises(ValueError, match="since_hours"):
        build_progress_report(manager.store.db_path, since_hours=0.0, now=now)


@pytest.mark.asyncio
async def test_e3_single_startup_recovery_and_single_snapshot_health_and_lightweight_count(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = _make_manager(tmp_path)
    monkeypatch.setattr(mcp_plus, "get_pool_manager", lambda: manager)

    recover_calls = 0
    orig_recover = manager.recover_orphans

    def counting_recover() -> dict[str, list[str]]:
        nonlocal recover_calls
        recover_calls += 1
        return orig_recover()

    monkeypatch.setattr(manager, "recover_orphans", counting_recover)
    mcp_plus._pool()  # pyright: ignore[reportPrivateUsage]
    mcp_plus._pool()  # pyright: ignore[reportPrivateUsage]
    mcp_plus._pool()  # pyright: ignore[reportPrivateUsage]
    assert recover_calls == 1

    snap_calls = 0
    orig_snap = manager.scheduler.snapshot_health

    def counting_snap() -> Any:
        nonlocal snap_calls
        snap_calls += 1
        return orig_snap()

    monkeypatch.setattr(manager.scheduler, "snapshot_health", counting_snap)
    manager.scheduler.health_report()
    assert snap_calls == 1

    # gflow_plus_pool_status does not deserialize full jobs via list_jobs
    def boom_list(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("pool_status should use count_recent_jobs, not list_jobs")

    monkeypatch.setattr(manager, "list_jobs", boom_list)
    res = await mcp_plus.gflow_plus_pool_status()
    assert res["status"] == "ok"
    assert res["recent_jobs_count"] == 0


# --- E4: Proactive pool_warning & fail_if_unhealthy -------------------------


@pytest.mark.asyncio
async def test_e4_pool_warning_and_fail_if_unhealthy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    gate = asyncio.Event()

    async def slow_exec(profile: str, _t: str, _pl: dict[str, Any]) -> ExecutionOutcome:
        await gate.wait()
        return ExecutionOutcome(status="succeeded", profile=profile)

    manager = _make_manager(tmp_path, slow_exec)
    manager.scheduler.set_disabled("acc_a", disabled=True)
    manager.scheduler.set_disabled("acc_b", disabled=True)
    monkeypatch.setattr(mcp_plus, "_pool", lambda: manager)

    # fail_if_unhealthy=True refuses before persisting any job
    refused_img = await mcp_plus.gflow_plus_submit_image("cat", fail_if_unhealthy=True)
    assert refused_img["status"] == "error"
    assert refused_img["error"]["status"] == 503
    assert refused_img["pool_warning"]["healthy_profiles"] == 0
    assert manager.list_jobs() == []

    refused_vid = await mcp_plus.gflow_plus_submit_video("waves", fail_if_unhealthy=True)
    assert refused_vid["status"] == "error"
    assert refused_vid["error"]["status"] == 503

    refused_batch = await mcp_plus.gflow_plus_submit_batch(
        [{"kind": "image", "prompt": "x"}], fail_if_unhealthy=True
    )
    assert refused_batch["status"] == "error"
    assert refused_batch["error"]["status"] == 503

    # Default fail_if_unhealthy=False still queues AND attaches pool_warning
    queued = await mcp_plus.gflow_plus_submit_image("cat")
    assert queued["status"] == "ok"
    assert queued["pool_warning"]["healthy_profiles"] == 0
    assert "manually_disabled" in queued["pool_warning"]["reasons"]

    # Unfinished wait_jobs also attaches pool_warning
    waited = await mcp_plus.gflow_plus_wait_jobs(
        job_ids=[queued["job"]["job_id"]], timeout_seconds=0.08
    )
    assert waited["done"] is False
    assert waited["pool_warning"]["healthy_profiles"] == 0
    manager.cancel_job(queued["job"]["job_id"])
    gate.set()


# --- E5: Default hide_sync_tools & MCP guide truth rule ---------------------


@pytest.mark.asyncio
async def test_e5_hide_sync_default_true_and_no_spend_guide_lists_all_plus_spend_tools(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("GFLOW_PLUS_HIDE_SYNC_TOOLS", raising=False)
    assert PlusSettings().hide_sync_tools is True
    assert mcp_server_mod.hide_sync_tools_active() is True

    monkeypatch.setenv("GFLOW_MCP_NO_SPEND", "1")
    guide = await mcp_resources.mcp_guide()
    for tool_name in mcp_plus.PLUS_SPEND_TOOLS:
        assert tool_name in guide, f"no-spend guide missing {tool_name}"


# --- N1: Atomic Batch Cancel ------------------------------------------------


@pytest.mark.asyncio
async def test_n1_batch_and_multi_id_cancel(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = _make_manager(tmp_path)
    monkeypatch.setattr(mcp_plus, "_pool", lambda: manager)

    manager.store.create_jobs(
        [
            PoolJob("q1", "image", "t2i", "queued", {"prompt": "a"}, batch_id="b-can"),
            PoolJob("q2", "image", "t2i", "queued", {"prompt": "b"}, batch_id="b-can"),
            PoolJob("r1", "image", "t2i", "running", {"prompt": "c"}, batch_id="b-can"),
            PoolJob("s1", "image", "t2i", "succeeded", {"prompt": "d"}, batch_id="b-can"),
        ]
    )
    res = await mcp_plus.gflow_plus_cancel_job(batch_id="b-can")
    assert res["status"] == "ok"
    assert res["cancelled_count"] == 2
    assert res["already_terminal_or_running_count"] == 2
    assert res["counts"]["cancelled"] == 2
    assert res["counts"]["running"] == 1
    assert res["counts"]["succeeded"] == 1

    # Explicit job_ids cancel with missing ID reporting
    manager.store.create_job(PoolJob("q3", "image", "t2i", "queued", {"prompt": "e"}))
    res2 = await mcp_plus.gflow_plus_cancel_job(job_ids=["q3", "ghost-job"])
    assert res2["status"] == "ok"
    assert res2["cancelled_count"] == 1
    assert res2["missing_job_ids"] == ["ghost-job"]

    # Missing target refused
    bad = await mcp_plus.gflow_plus_cancel_job()
    assert bad["status"] == "error"


# --- N2: Batch Discovery + Enhanced Retry -----------------------------------


@pytest.mark.asyncio
async def test_n2_list_batches_and_enhanced_retry_by_label_and_job_ids(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[str] = []

    async def ok_exec(profile: str, _t: str, pl: dict[str, Any]) -> ExecutionOutcome:
        seen.append(str(pl["prompt"]))
        return ExecutionOutcome(status="succeeded", profile=profile, media_id=_UUID_1)

    manager = _make_manager(tmp_path, ok_exec)
    monkeypatch.setattr(mcp_plus, "_pool", lambda: manager)

    out_file = tmp_path / "existing.png"
    out_file.write_bytes(b"png")
    manager.store.create_jobs(
        [
            PoolJob(
                "b1-j1",
                "image",
                "t2i",
                "failed",
                {"prompt": "scene one", "output_file": str(out_file)},
                batch_id="b-one",
                label="scene_01",
                created_at="2026-12-09T01:00:00Z",
                updated_at="2026-12-09T01:05:00Z",
            ),
            PoolJob(
                "b1-j2",
                "image",
                "t2i",
                "succeeded",
                {"prompt": "other"},
                batch_id="b-one",
                label="hero_01",
                created_at="2026-12-09T01:00:00Z",
                updated_at="2026-12-09T01:06:00Z",
            ),
            PoolJob(
                "b2-j1",
                "image",
                "t2i",
                "running",
                {"prompt": "active"},
                batch_id="b-two",
                label="scene_02",
                created_at="2026-12-09T02:00:00Z",
                updated_at="2026-12-09T02:01:00Z",
            ),
        ]
    )

    all_batches = await mcp_plus_ops.gflow_plus_list_batches(limit=10)
    assert all_batches["status"] == "ok"
    assert [b["batch_id"] for b in all_batches["batches"]] == ["b-two", "b-one"]

    active_only = await mcp_plus_ops.gflow_plus_list_batches(status="active")
    assert [b["batch_id"] for b in active_only["batches"]] == ["b-two"]

    failed_only = await mcp_plus_ops.gflow_plus_list_batches(status="failed")
    assert [b["batch_id"] for b in failed_only["batches"]] == ["b-one"]

    # Retry by SQL LIKE label with skip_if_exists=False forces re-execution despite existing file
    retried = await mcp_plus_ops.gflow_plus_retry_job(label="scene_%", skip_if_exists=False)
    assert retried["status"] == "ok"
    assert retried["retried_count"] == 1
    new_id = retried["retried"][0]["new_job"]["job_id"]
    await manager.wait_jobs(job_ids=[new_id], timeout_s=5.0)
    assert seen == ["scene one"]


# --- N3: Pool-Aware Media Recovery ------------------------------------------


@pytest.mark.asyncio
async def test_n3_recover_media_updates_plus_job_at_zero_credits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    out_dir = tmp_path / "out"
    out_dir.mkdir()
    db_path = tmp_path / "gflow.db"
    DataStore.open(db_path).close()

    monkeypatch.setenv("GFLOW_CLI_HOME", str(tmp_path))
    monkeypatch.setenv("GFLOW_CLI_DB_PATH", str(db_path))
    monkeypatch.setenv("GFLOW_CLI_OUTPUT_DIR", str(out_dir))
    reset_settings()

    class _FakeClient:
        page = object()
        _context = type("Ctx", (), {"is_closed": lambda self: False})()
        _page = type("Pg", (), {"is_closed": lambda self: False})()

        def __init__(self, **kwargs: Any) -> None:
            self.out_dir = kwargs.get("out_dir")
            self.settings = kwargs.get("settings")

        async def __aenter__(self) -> _FakeClient:
            return self

        async def __aexit__(self, *_: object) -> None:
            return None

    settings = PlusSettings(state_db_path=tmp_path / "plus_state.db", warm_browser_ttl_s=60.0)
    warm_pool = WarmBrowserPool(settings=settings, client_factory=_FakeClient)
    store = PlusStateStore(tmp_path / "plus_state.db")
    scheduler = AccountPoolScheduler(
        store=store,
        settings=settings,
        profile_lister=lambda: [
            ProfileMeta("acc_a", tmp_path / "p_acc_a", True, None, True, "a@example.com")
        ],
        browser_pool=warm_pool,
    )
    manager = PoolJobManager(scheduler=scheduler, settings=settings, store=store)
    target_mp4 = out_dir / "recovered.mp4"
    store.create_job(
        PoolJob(
            job_id="job-orphan-rec",
            kind="video",
            task_type="t2v",
            status="indeterminate",
            assigned_profile="acc_a",
            payload={"prompt": "paid clip", "output_file": str(target_mp4)},
            result={"profile": "acc_a", "media_id": _UUID_1, "project_id": _UUID_PROJ},
            error={"type": "owner-exited", "media_id": _UUID_1, "project_id": _UUID_PROJ},
            may_have_spent=True,
        )
    )

    async def fake_recover(_page: Any, **kwargs: Any) -> RecoveredClip:
        raw_out = kwargs["out_dir"] / f"{kwargs['media_id']}.mp4"
        raw_out.write_bytes(b"\x00\x00\x00\x18ftypmp42" + b"\x00" * 16)
        return RecoveredClip(
            media_id=kwargs["media_id"],
            workflow_id="wf-rec",
            path=raw_out,
            bytes=raw_out.stat().st_size,
        )

    monkeypatch.setattr(mcp_plus, "_pool", lambda: manager)
    monkeypatch.setattr(
        "gflow_cli._cli_helpers._make_provider_dir", lambda _n: tmp_path / "p_acc_a"
    )
    monkeypatch.setattr("gflow_cli.api.transports.migrated_recover.recover_clip", fake_recover)
    try:
        res = await mcp_plus_ops.gflow_plus_recover_media(job_id="job-orphan-rec")
        assert res["status"] == "ok"
        assert Path(res["path"]) == target_mp4
        assert target_mp4.is_file()
        updated = manager.get_job("job-orphan-rec")
        assert updated is not None
        assert updated.status == "succeeded"
        assert updated.error is None
        assert updated.result is not None
        assert updated.result["local_paths"] == [str(target_mp4)]
    finally:
        await warm_pool.close_all()
        reset_settings()


# --- N4: Manifest Batch Submit + dry_run + Multi-root Output Allowlist ------


@pytest.mark.asyncio
async def test_n4_manifest_dry_run_and_multi_root_allowlist(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root_default = tmp_path / "out_default"
    root_extra = tmp_path / "out_extra"
    root_outside = tmp_path / "out_outside"
    root_default.mkdir()
    root_extra.mkdir()
    root_outside.mkdir()

    existing_file = root_extra / "already_done.png"
    existing_file.write_bytes(b"png")

    monkeypatch.setenv("GFLOW_CLI_OUTPUT_DIR", str(root_default))
    monkeypatch.setenv("GFLOW_CLI_ALLOWED_OUTPUT_DIRS", f"{root_default};{root_extra}")
    reset_settings()

    manager = _make_manager(tmp_path)
    monkeypatch.setattr(mcp_plus, "_pool", lambda: manager)
    try:
        # Multi-root confinement accepts paths inside extra root, refuses outside
        assert (
            mcp_tools._confine_to_output_dir(str(root_extra / "a.png"))
            == (  # pyright: ignore[reportPrivateUsage]
                root_extra / "a.png"
            ).resolve()
        )
        with pytest.raises(ValueError, match="outside"):
            mcp_tools._confine_to_output_dir(str(root_outside / "a.png"))  # pyright: ignore[reportPrivateUsage]

        manifest = tmp_path / "batch.json"
        manifest.write_text(
            json.dumps(
                {
                    "items": [
                        {
                            "kind": "image",
                            "label": "k1",
                            "prompt": "already there",
                            "out_file": str(existing_file),
                        },
                        {
                            "kind": "video",
                            "label": "v1",
                            "prompt": "animate",
                            "start_image": "job:k1",
                            "out_file": str(root_extra / "v1.mp4"),
                        },
                    ]
                }
            ),
            encoding="utf-8",
        )

        # Dry run validates everything without touching SQLite
        preview = await mcp_plus.gflow_plus_submit_batch(manifest_path=str(manifest), dry_run=True)
        assert preview["status"] == "ok"
        assert preview["dry_run"] is True
        assert preview["total"] == 2
        assert preview["skipped_existing"] == 1
        assert preview["would_queue"] == 1
        assert preview["pool_health"]["healthy_profiles"] == 2
        assert manager.list_jobs() == []

        # Passing both items and manifest_path is rejected
        amb = await mcp_plus.gflow_plus_submit_batch(
            items=[{"kind": "image", "prompt": "x"}], manifest_path=str(manifest)
        )
        assert amb["status"] == "error"
    finally:
        reset_settings()


# --- N5: r2v Reference Video Audio Stripping --------------------------------


def _write_mp4_with_audio(path: Path) -> None:
    with av.open(str(path), mode="w") as out:
        vs = out.add_stream("mpeg4", rate=24)
        vs.width = 64
        vs.height = 64
        vs.pix_fmt = "yuv420p"
        aus = out.add_stream("aac", rate=44100)
        for _ in range(6):
            vf = av.VideoFrame.from_ndarray(np.zeros((64, 64, 3), dtype=np.uint8), format="rgb24")
            for pkt in vs.encode(vf):
                out.mux(pkt)
        for pkt in vs.encode():
            out.mux(pkt)
        af = av.AudioFrame.from_ndarray(
            np.zeros((1, 1024), dtype=np.float32), format="fltp", layout="mono"
        )
        af.sample_rate = 44100
        for pkt in aus.encode(af):
            out.mux(pkt)
        for pkt in aus.encode():
            out.mux(pkt)


@pytest.mark.asyncio
async def test_n5_strip_video_audio_remuxes_losslessly_and_executes_with_temp_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    src = tmp_path / "ref_with_audio.mp4"
    dst = tmp_path / "ref_silent.mp4"
    _write_mp4_with_audio(src)

    strip_video_audio(src, dst)
    with av.open(str(src), mode="r") as orig_c:
        assert len(orig_c.streams.video) == 1
        assert len(orig_c.streams.audio) == 1
    with av.open(str(dst), mode="r") as stripped_c:
        assert len(stripped_c.streams.video) == 1
        assert len(stripped_c.streams.audio) == 0

    # strip_audio without reference_videos is rejected upfront
    with pytest.raises(QueueSchemaError, match="strip_audio"):
        executor_mod.validate_payload("t2v", {"prompt": "test", "mode": "t2v", "strip_audio": True})

    # execute_via_worker remuxes into temp file and deletes temp file after completion
    monkeypatch.setenv("GFLOW_CLI_HOME", str(tmp_path))
    monkeypatch.setenv("GFLOW_CLI_DB_PATH", str(tmp_path / "gflow.db"))
    reset_settings()
    seen_temp_paths: list[Path] = []

    async def fake_run_task(worker: FlowWorker, task: QueueTask) -> None:
        vids = task.payload["reference_videos"]
        assert len(vids) == 1
        temp_vid = Path(vids[0])
        assert temp_vid != src
        assert temp_vid.is_file()
        with av.open(str(temp_vid), mode="r") as chk:
            assert len(chk.streams.audio) == 0
            assert len(chk.streams.video) == 1
        seen_temp_paths.append(temp_vid)
        worker.repo.update_task_status(task.task_id, "completed")

    monkeypatch.setattr(FlowWorker, "run_task", fake_run_task)
    try:
        outcome = await executor_mod.execute_via_worker(
            "acc_a",
            "r2v",
            {
                "prompt": "follow motion",
                "mode": "r2v",
                "reference_videos": [str(src)],
                "strip_audio": True,
            },
        )
        assert outcome.status == "succeeded", outcome.error_detail
        assert len(seen_temp_paths) == 1
        assert not seen_temp_paths[0].exists()  # temp file cleaned up!
        assert src.is_file()  # source file untouched!
    finally:
        reset_settings()


# --- N6: Complete gflow_plus_profile_control --------------------------------


@pytest.mark.asyncio
async def test_n6_profile_control_refresh_prune_and_set_sticky_project(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    inspected: list[tuple[str, bool]] = []

    async def fake_inspect(name: str, *, refresh: bool = False) -> dict[str, Any]:
        inspected.append((name, refresh))
        return {"profile": name, "authenticated": True, "credits": 650}

    manager = _make_manager(tmp_path, inspect_fn=fake_inspect)
    # Seed a stale row for a deleted profile
    manager.store.upsert_account_state("deleted_ghost", credits=100)
    monkeypatch.setattr(mcp_plus, "_pool", lambda: manager)

    # refresh -> single-profile credit refresh with renew=False
    ref = await mcp_plus_ops.gflow_plus_profile_control("refresh", profile="acc_a")
    assert ref["status"] == "ok"
    assert inspected == [("acc_a", False)]
    assert ref["account"]["credits"] == 650

    # prune -> removes deleted_ghost
    pruned = await mcp_plus_ops.gflow_plus_profile_control("prune")
    assert pruned["status"] == "ok"
    assert pruned["pruned"] == ["deleted_ghost"]
    assert pruned["pruned_count"] == 1

    # set_sticky_project -> persists project_id and validates format
    pinned = await mcp_plus_ops.gflow_plus_profile_control(
        "set_sticky_project", profile="acc_a", project_id=_UUID_PROJ
    )
    assert pinned["status"] == "ok"
    assert manager.scheduler.get_sticky_project("acc_a") == _UUID_PROJ

    bad_proj = await mcp_plus_ops.gflow_plus_profile_control(
        "set_sticky_project", profile="acc_a", project_id="../evil"
    )
    assert bad_proj["status"] == "error"

    # clear_sticky_project supports "*"
    cleared = await mcp_plus_ops.gflow_plus_profile_control("clear_sticky_project", profile="*")
    assert cleared["status"] == "ok"
    assert manager.scheduler.get_sticky_project("acc_a") is None


def test_n3_recover_media_prefers_catalog_project_over_stale_payload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gflow_cli.data.models import AssetKind, AssetLookup
    from gflow_cli.plus.pool import media_recovery

    manager = _make_manager(tmp_path)
    stale_proj = "99f4349d-99a6-4726-852c-2024b9332da7"
    real_proj = "f5e4f19b-449f-4459-b8bf-10090ffeaeee"
    job = PoolJob(
        "job-stale-proj",
        "video",
        "i2v",
        "failed",
        {"prompt": "p", "project_id": stale_proj},
        assigned_profile="acc_a",
        error={"type": "media-download", "media_id": _UUID_1},
    )
    manager.store.create_job(job)

    monkeypatch.setattr(
        media_recovery,
        "_try_resolve_asset",
        lambda _mid, *, profile: AssetLookup(
            id="asset-1",
            profile_name="acc_a",
            flow_project_id=real_proj,
            flow_media_id=_UUID_1,
            flow_workflow_id="wf-1",
            kind=AssetKind.VIDEO,
            local_files=[],
            metadata_json={},
        ),
    )
    target = media_recovery._resolve_job_recovery_target(  # pyright: ignore[reportPrivateUsage]
        manager,
        job_id="job-stale-proj",
        media_id=None,
        profile=None,
        out_file=None,
        out_dir=None,
    )
    assert not isinstance(target, dict)
    assert target.project_id == real_proj
