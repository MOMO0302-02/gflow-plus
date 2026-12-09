"""Regression tests for Track 2 Commit 1 P0 fixes (M3, M6, M7, M8, M10)."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

import pytest

from gflow_cli.api.transports.migrated_recover import RecoveredClip
from gflow_cli.config import reset_settings
from gflow_cli.data.store import DataStore
from gflow_cli.errors import QueueSchemaError
from gflow_cli.mcp import tools as mcp_tools
from gflow_cli.plus import mcp_plus, mcp_plus_ops
from gflow_cli.plus.config import PlusSettings
from gflow_cli.plus.pool import executor as executor_mod
from gflow_cli.plus.pool.browser_pool import WarmBrowserPool
from gflow_cli.plus.pool.manager import PoolJobManager
from gflow_cli.plus.pool.models import ExecutionOutcome, PoolJob
from gflow_cli.plus.pool.scheduler import AccountPoolScheduler
from gflow_cli.plus.pool.state_store import PlusStateStore
from gflow_cli.profile_store import ProfileMeta

_UUID_1 = "11111111-1111-1111-1111-111111111111"
_UUID_2 = "22222222-2222-2222-2222-222222222222"
_UUID_PROJ = "cccccccc-cccc-cccc-cccc-cccccccccccc"


def _make_manager(tmp_path: Path, executor: Any, **overrides: Any) -> PoolJobManager:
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

    async def fake_inspect(name: str, *, refresh: bool = False) -> dict[str, Any]:
        del refresh
        return {"profile": name, "authenticated": True, "credits": 1000}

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
        credits_inspector=fake_inspect,
        jitter_range=lambda _spec: (0.0, 0.0),
        browser_pool=WarmBrowserPool(settings=settings),
    )
    return PoolJobManager(scheduler=scheduler, executor=executor, settings=settings, store=store)


# --- M3: Batch NB3 resolution & thinking_level ------------------------------


@pytest.mark.asyncio
async def test_m3_batch_accepts_nb3_resolution_and_thinking_level(tmp_path: Path) -> None:
    seen: list[dict[str, Any]] = []

    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        del task_type
        seen.append(dict(payload))
        return ExecutionOutcome(status="succeeded", profile=profile, media_id=_UUID_1)

    manager = _make_manager(tmp_path, fake_exec)
    submitted = await manager.submit_batch(
        [
            {
                "kind": "image",
                "label": "nb3_hi",
                "prompt": "crisp product photo",
                "model": "nano3",
                "resolution": "2k",
                "thinking_level": "high",
            }
        ]
    )
    waited = await manager.wait_jobs(batch_id=submitted["batch_id"], timeout_s=5.0)
    assert waited["done"] is True
    assert seen[0]["resolution"] == "2k"
    assert seen[0]["thinking_level"] == "high"

    with pytest.raises(QueueSchemaError, match="Nano Banana 3"):
        await manager.submit_batch(
            [
                {
                    "kind": "image",
                    "prompt": "bad combo",
                    "model": "nano2",
                    "resolution": "2k",
                }
            ]
        )


# --- M6: Superseding retried jobs + cross-profile DAG retry 404 fix ---------


@pytest.mark.asyncio
async def test_m6_repeated_batch_retry_never_double_queues_superseded_jobs(tmp_path: Path) -> None:
    calls = 0

    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        nonlocal calls
        del task_type, payload
        calls += 1
        if calls <= 2:
            return ExecutionOutcome(
                status="failed",
                profile=profile,
                error_type="policy-refusal",
                error_detail="blocked",
                charged="no",
            )
        return ExecutionOutcome(status="succeeded", profile=profile, media_id=_UUID_1)

    manager = _make_manager(tmp_path, fake_exec)
    batch = await manager.submit_batch([{"kind": "image", "label": "s1", "prompt": "hero"}])
    orig_id = batch["jobs"][0]["job_id"]
    await manager.wait_jobs(batch_id=batch["batch_id"], timeout_s=5.0)

    # First retry creates replacement #1 (fails again on attempt 2)
    r1 = await manager.retry_jobs(batch_id=batch["batch_id"])
    assert r1["retried_count"] == 1
    rep1_id = r1["retried"][0]["new_job"]["job_id"]
    orig_after = manager.get_job(orig_id)
    assert orig_after is not None
    assert orig_after.superseded_by == rep1_id

    # Explicit re-retry of already-superseded original job is skipped
    explicit_dup = await manager.retry_jobs(job_id=orig_id)
    assert explicit_dup["retried_count"] == 0
    assert explicit_dup["skipped_count"] == 1
    assert rep1_id in explicit_dup["skipped"][0]["reason"]

    # Wait for replacement #1 to fail, then retry batch -> retries ONLY rep1 (not orig!)
    await manager.wait_jobs(job_ids=[rep1_id], timeout_s=5.0)
    r2 = await manager.retry_jobs(batch_id=batch["batch_id"])
    assert r2["retried_count"] == 1
    assert r2["retried"][0]["original_job_id"] == rep1_id
    rep2_id = r2["retried"][0]["new_job"]["job_id"]
    await manager.wait_jobs(job_ids=[rep2_id], timeout_s=5.0)

    # Third retry when rep2 succeeded -> nothing left to retry!
    r3 = await manager.retry_jobs(batch_id=batch["batch_id"])
    assert r3["retried_count"] == 0


@pytest.mark.asyncio
async def test_m6_cross_profile_dag_retry_strips_origin_flow_ids_and_restores_local_path(
    tmp_path: Path,
) -> None:
    kf = tmp_path / "kf.png"
    kf.write_bytes(b"\x89PNG\r\n\x1a\ndata")
    seen: list[tuple[str, dict[str, Any]]] = []

    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        del task_type
        seen.append((profile, dict(payload)))
        return ExecutionOutcome(status="succeeded", profile=profile, media_id=_UUID_2)

    manager = _make_manager(tmp_path, fake_exec)
    orig = PoolJob(
        job_id="job-cross-1",
        batch_id="batch-x",
        label="clip1",
        kind="video",
        task_type="i2v",
        status="failed",
        preferred_profile="acc_a",
        assigned_profile="acc_a",
        payload={
            "prompt": "pan camera",
            "mode": "i2v",
            "aspect": "9:16",
            "model": "omni-1.2-flash",
            "project_id": _UUID_PROJ,
            "start_image_ref": _UUID_1,
            "start_image_ref_display_name": "kf.png",
            "start_image_ref_local_path": str(kf),
            "start_image_ref_local_sha256": "abc123",
        },
        error={"type": "waf-rejection", "detail": "waf", "charged": "no"},
    )
    manager.store.create_job(orig)

    retried = await manager.retry_jobs(job_id=orig.job_id, preferred_profile="acc_b")
    assert retried["retried_count"] == 1
    new_id = retried["retried"][0]["new_job"]["job_id"]
    waited = await manager.wait_jobs(job_ids=[new_id], timeout_s=5.0)
    assert waited["done"] is True
    assert seen[0][0] == "acc_b"
    payload = seen[0][1]
    assert payload["start_image"] == str(kf)
    assert "start_image_ref" not in payload
    assert "project_id" not in payload


# --- M7: Video resolution, DAG upfront validation, dup labels, imagen4 ------


@pytest.mark.asyncio
async def test_m7_submit_video_resolution_and_dag_upfront_validation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[dict[str, Any]] = []

    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        del task_type
        seen.append(dict(payload))
        return ExecutionOutcome(status="succeeded", profile=profile, media_id=_UUID_1)

    manager = _make_manager(tmp_path, fake_exec)
    monkeypatch.setattr(mcp_plus, "_pool", lambda: manager)

    # Valid resolution forwarded
    ok = await mcp_plus.gflow_plus_submit_video(
        "waves crashing", model="omni-1.2-flash", resolution="720p"
    )
    assert ok["status"] == "ok"
    await manager.wait_jobs(job_ids=[ok["job"]["job_id"]], timeout_s=5.0)
    assert seen[0]["resolution"] == "720p"

    # Invalid resolution rejected upfront
    bad_res = await mcp_plus.gflow_plus_submit_video("waves", resolution="4k")
    assert bad_res["status"] == "error"
    assert bad_res["error"]["title"] == "Invalid Video Request"

    # DAG video item with invalid duration / resolution / i2v+r2v clash rejected UP FRONT
    for bad_video in (
        {"kind": "video", "label": "v1", "prompt": "x", "start_image": "job:k1", "duration": 99},
        {
            "kind": "video",
            "label": "v1",
            "prompt": "x",
            "start_image": "job:k1",
            "resolution": "1080p",
        },
        {
            "kind": "video",
            "label": "v1",
            "prompt": "x",
            "start_image": "job:k1",
            "reference_images": ["job:k1"],
        },
    ):
        with pytest.raises(QueueSchemaError):
            await manager.submit_batch(
                [{"kind": "image", "label": "k1", "prompt": "frame"}, bad_video]
            )


@pytest.mark.asyncio
async def test_m7_duplicate_labels_rejected_and_out_of_order_upscale_classified(
    tmp_path: Path,
) -> None:
    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        del payload
        if task_type == "t2v":
            return ExecutionOutcome(
                status="succeeded", profile=profile, media_id=_UUID_1, project_id=_UUID_PROJ
            )
        return ExecutionOutcome(status="succeeded", profile=profile, media_id=_UUID_1)

    manager = _make_manager(tmp_path, fake_exec)

    # Duplicate labels rejected
    with pytest.raises(ValueError, match="Duplicate batch item label"):
        await manager.submit_batch(
            [
                {"kind": "image", "label": "dup", "prompt": "a"},
                {"kind": "image", "label": "dup", "prompt": "b"},
            ]
        )

    # Out-of-order upscale referencing video declared later in same batch -> upscale_video!
    batch = await manager.submit_batch(
        [
            {"kind": "upscale", "label": "up_v", "media_id": "job:vid1"},
            {"kind": "video", "label": "vid1", "prompt": "ocean"},
        ]
    )
    up_job = next(j for j in batch["jobs"] if j["label"] == "up_v")
    assert up_job["task_type"] == "upscale_video"
    vid_id = next(j["job_id"] for j in batch["jobs"] if j["label"] == "vid1")
    await manager.wait_jobs(batch_id=batch["batch_id"], timeout_s=5.0)

    # Upscale referencing an existing persisted video job_id -> upscale_video!
    batch2 = await manager.submit_batch(
        [{"kind": "upscale", "label": "up_existing", "media_id": f"job:{vid_id}"}]
    )
    assert batch2["jobs"][0]["task_type"] == "upscale_video"
    await manager.wait_jobs(batch_id=batch2["batch_id"], timeout_s=5.0)


def test_m7_refuses_retired_imagen4_on_default_flow_host(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("GFLOW_CLI_FLOW_HOST", raising=False)
    reset_settings()
    try:
        with pytest.raises(QueueSchemaError, match="imagen4"):
            executor_mod.validate_payload("t2i", {"prompt": "test", "model": "imagen4"})
        monkeypatch.setenv("GFLOW_CLI_FLOW_HOST", "labs.google")
        reset_settings()
        encoded = executor_mod.validate_payload("t2i", {"prompt": "test", "model": "imagen4"})
        assert encoded["model"] == "imagen4"
    finally:
        reset_settings()

    tool = mcp_plus.server._tool_manager.get_tool("gflow_plus_submit_image")  # pyright: ignore[reportPrivateUsage]
    assert tool is not None
    model_desc = tool.parameters["properties"]["model"]["description"]
    assert "imagen4" not in model_desc


# --- M8: Preserve media_id on owner-exited + pool-aware gflow_download_media -


@pytest.mark.asyncio
async def test_m8_recover_orphans_preserves_media_id_and_project_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "gflow.db"
    store = DataStore.open(db_path)
    store.close()
    con = sqlite3.connect(db_path)
    try:
        with con:
            con.execute(
                "INSERT INTO generation_queue "
                "(task_id, profile_name, task_type, payload_json, status, flow_media_id, "
                "checkpoint_json, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    "plus-orphan-vid-1-abcdef",
                    "acc_a",
                    "t2v",
                    json.dumps({"prompt": "paid clip", "mode": "t2v"}),
                    "processing",
                    _UUID_1,
                    json.dumps({"phase": "submitted", "project_id": _UUID_PROJ}),
                    "2026-12-09T01:00:00Z",
                    "2026-12-09T01:00:10Z",
                ),
            )
    finally:
        con.close()

    monkeypatch.setenv("GFLOW_CLI_HOME", str(tmp_path))
    monkeypatch.setenv("GFLOW_CLI_DB_PATH", str(db_path))
    reset_settings()
    try:
        manager = _make_manager(tmp_path, lambda p, _t, _pl: ExecutionOutcome("succeeded", p))
        manager.store.create_job(
            PoolJob(
                job_id="orphan-vid-1",
                kind="video",
                task_type="t2v",
                status="running",
                assigned_profile="acc_a",
                payload={"prompt": "paid clip", "mode": "t2v"},
                owner="dead-pid-99999",
            )
        )
        rec = manager.recover_orphans()
        assert rec["abandoned"] == ["orphan-vid-1"]
        saved = manager.get_job("orphan-vid-1")
        assert saved is not None
        assert saved.status == "indeterminate"
        assert saved.error is not None
        assert saved.error["media_id"] == _UUID_1
        assert saved.error["project_id"] == _UUID_PROJ
        assert saved.result is not None
        assert saved.result["media_id"] == _UUID_1
        assert saved.result["project_id"] == _UUID_PROJ
    finally:
        reset_settings()


@pytest.mark.asyncio
async def test_m8_gflow_download_media_reuses_warm_browser_pool(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    out_dir = tmp_path / "out"
    out_dir.mkdir()
    db_path = tmp_path / "gflow.db"
    store = DataStore.open(db_path)
    store.close()
    con = sqlite3.connect(db_path)
    try:
        with con:
            con.execute(
                "INSERT INTO assets (id, profile_name, flow_project_id, flow_media_id, kind, "
                "status, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                ("a1", "acc_a", _UUID_PROJ, _UUID_1, "video", "ready", "2026-12-09T01:00:00Z"),
            )
    finally:
        con.close()

    monkeypatch.setenv("GFLOW_CLI_HOME", str(tmp_path))
    monkeypatch.setenv("GFLOW_CLI_DB_PATH", str(db_path))
    monkeypatch.setenv("GFLOW_CLI_OUTPUT_DIR", str(out_dir))
    reset_settings()

    created_clients = 0

    class _FakeClient:
        page = object()
        _context = type("Ctx", (), {"is_closed": lambda self: False})()
        _page = type("Pg", (), {"is_closed": lambda self: False})()

        def __init__(self, **kwargs: Any) -> None:
            nonlocal created_clients
            created_clients += 1
            self.out_dir = kwargs.get("out_dir")
            self.settings = kwargs.get("settings")

        async def __aenter__(self) -> _FakeClient:
            return self

        async def __aexit__(self, *_: object) -> None:
            return None

    warm_pool = WarmBrowserPool(
        settings=PlusSettings(warm_browser_ttl_s=60.0),
        client_factory=_FakeClient,
    )
    settings = PlusSettings(state_db_path=tmp_path / "plus_state.db", warm_browser_ttl_s=60.0)
    scheduler = AccountPoolScheduler(
        store=PlusStateStore(tmp_path / "plus_state.db"),
        settings=settings,
        profile_lister=lambda: [
            ProfileMeta(
                name="acc_a",
                profile_dir=tmp_path / "p_acc_a",
                cookies_present=True,
                last_used_at=None,
                is_default=True,
                google_account="a@example.com",
            )
        ],
        browser_pool=warm_pool,
    )
    manager = PoolJobManager(scheduler=scheduler, settings=settings, store=scheduler.store)
    written = out_dir / f"{_UUID_1}.mp4"
    written.write_bytes(b"\x00\x00\x00\x18ftypmp42" + b"\x00" * 16)

    async def fake_recover(page: Any, **kwargs: Any) -> RecoveredClip:
        del page
        return RecoveredClip(
            media_id=kwargs["media_id"],
            workflow_id="wf-1",
            path=written,
            bytes=written.stat().st_size,
        )

    monkeypatch.setattr("gflow_cli.plus.pool.manager.get_pool_manager", lambda: manager)
    monkeypatch.setattr(
        "gflow_cli._cli_helpers._make_provider_dir", lambda _n: tmp_path / "p_acc_a"
    )
    monkeypatch.setattr("gflow_cli.api.transports.migrated_recover.recover_clip", fake_recover)
    try:
        # Pre-warm the browser slot for acc_a
        async with warm_pool.checkout(
            "acc_a",
            profile_dir=tmp_path / "p_acc_a",
            headless=False,
            transport=None,
            out_dir=out_dir,
        ):
            pass
        assert created_clients == 1

        # gflow_download_media reuses the EXACT warm browser (no second FlowApiClient!)
        res = await mcp_tools.gflow_download_media(media_id=_UUID_1, profile="acc_a")
        assert res["status"] == "ok"
        assert res["path"] == str(written)
        assert created_clients == 1
    finally:
        await warm_pool.close_all()
        reset_settings()


# --- M10: wait_jobs, chunked get_jobs, job_status, profile validation, SQL media, confine ---


@pytest.mark.asyncio
async def test_m10_wait_jobs_validation_missing_ids_and_chunked_get_jobs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def ok_exec(profile: str, _t: str, _pl: dict[str, Any]) -> ExecutionOutcome:
        return ExecutionOutcome(status="succeeded", profile=profile, media_id=_UUID_1)

    manager = _make_manager(tmp_path, ok_exec)
    monkeypatch.setattr(mcp_plus, "_pool", lambda: manager)

    # Neither job_ids nor batch_id -> RFC-9457 400 error (never done: True)
    neither = await mcp_plus.gflow_plus_wait_jobs()
    assert neither["status"] == "error"
    assert isinstance(neither["error"], dict)
    assert "done" not in neither

    # Both job_ids and batch_id -> RFC-9457 400 error
    both = await mcp_plus.gflow_plus_wait_jobs(job_ids=["j1"], batch_id="b1")
    assert both["status"] == "error"
    assert both["error"]["title"] == "Ambiguous Wait Target"

    # Unknown batch_id -> RFC-9457 404 error
    missing_batch = await mcp_plus.gflow_plus_wait_jobs(batch_id="nonexistent")
    assert missing_batch["status"] == "error"
    assert missing_batch["error"]["status"] == 404

    # All unknown job_ids -> RFC-9457 404 error with missing_job_ids
    missing_all = await mcp_plus.gflow_plus_wait_jobs(job_ids=["nope-1", "nope-2"])
    assert missing_all["status"] == "error"
    assert missing_all["error"]["status"] == 404
    assert missing_all["missing_job_ids"] == ["nope-1", "nope-2"]

    # Partial missing job_ids -> succeeds on known jobs and reports missing_job_ids
    job = await manager.submit_job(kind="image", task_type="t2i", payload={"prompt": "cat"})
    partial = await mcp_plus.gflow_plus_wait_jobs(
        job_ids=[job.job_id, "ghost-id"], timeout_seconds=5
    )
    assert partial["status"] == "ok"
    assert partial["done"] is True
    assert partial["missing_job_ids"] == ["ghost-id"]

    # Chunked get_jobs handles > 1000 IDs without SQLite 999 bind-variable crash
    many_jobs = [
        PoolJob(
            job_id=f"bulk-{i:04d}",
            kind="image",
            task_type="t2i",
            status="succeeded",
            payload={"prompt": "x"},
        )
        for i in range(1100)
    ]
    manager.store.create_jobs(many_jobs)
    fetched = manager.store.get_jobs([j.job_id for j in many_jobs])
    assert len(fetched) == 1100
    assert fetched[0].job_id == "bulk-0000"
    assert fetched[-1].job_id == "bulk-1099"


@pytest.mark.asyncio
async def test_m10_job_status_filters_batch_in_single_query_and_rfc9457_envelopes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = _make_manager(tmp_path, lambda p, _t, _pl: ExecutionOutcome("succeeded", p))
    monkeypatch.setattr(mcp_plus, "_pool", lambda: manager)
    for i in range(5):
        manager.store.create_job(
            PoolJob(
                job_id=f"j-{i}",
                batch_id="b-mix",
                kind="image",
                task_type="t2i",
                status="failed" if i < 3 else "succeeded",
                payload={"prompt": "x"},
            )
        )

    list_calls = 0
    orig_list = manager.store.list_jobs

    def counting_list(*args: Any, **kwargs: Any) -> list[PoolJob]:
        nonlocal list_calls
        list_calls += 1
        return orig_list(*args, **kwargs)

    monkeypatch.setattr(manager.store, "list_jobs", counting_list)

    res = await mcp_plus.gflow_plus_job_status(batch_id="b-mix", job_status="failed", limit=2)
    assert res["status"] == "ok"
    assert list_calls == 1
    assert res["total"] == 5
    assert len(res["jobs"]) == 2
    assert all(j["status"] == "failed" for j in res["jobs"])

    # Standardized RFC-9457 error envelopes on unknown job_id
    for err_res in (
        await mcp_plus.gflow_plus_job_status(job_id="unknown-1"),
        await mcp_plus.gflow_plus_cancel_job("unknown-1"),
        await mcp_plus_ops.gflow_plus_retry_job(job_id="unknown-1"),
    ):
        assert err_res["status"] == "error"
        assert isinstance(err_res["error"], dict)
        assert err_res["error"]["status"] == 404


@pytest.mark.asyncio
async def test_m10_scheduler_rejects_misspelled_profile_names(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = _make_manager(tmp_path, lambda p, _t, _pl: ExecutionOutcome("succeeded", p))
    monkeypatch.setattr(mcp_plus, "_pool", lambda: manager)

    for action, extra in (
        ("exclude", {}),
        ("include", {}),
        ("set_proxy", {"proxy": "http://127.0.0.1:7891"}),
        ("clear_cooldown", {}),
        ("clear_sticky_project", {}),
        ("renew", {}),
    ):
        res = await mcp_plus_ops.gflow_plus_profile_control(action, profile="typo_prof", **extra)
        assert res["status"] == "error", f"{action} should reject misspelled profile"
        assert "typo_prof" in res["error"]["detail"]
    # Zero ghost rows written to plus_account_state
    assert "typo_prof" not in manager.store.list_account_states()


@pytest.mark.asyncio
async def test_m10_list_media_sql_finds_items_beyond_200_and_filters_project(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "gflow.db"
    store = DataStore.open(db_path)
    store.close()
    con = sqlite3.connect(db_path)
    try:
        with con:
            # Insert 250 newer rows + 1 older target row (#251)
            con.execute(
                "INSERT INTO assets (id, profile_name, flow_project_id, flow_media_id, kind, "
                "status, model, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    "old-target",
                    "acc_a",
                    _UUID_PROJ,
                    _UUID_1,
                    "video",
                    "ready",
                    "omni-1.2-flash",
                    "2026-01-01T00:00:00Z",
                ),
            )
            con.execute(
                "INSERT INTO operations (id, profile_name, mode, status, prompt, started_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (
                    "op-old",
                    "acc_a",
                    "t2v",
                    "succeeded",
                    "needle_rare_scene_251",
                    "2026-01-01T00:00:00Z",
                ),
            )
            con.execute(
                "INSERT INTO operation_assets (operation_id, asset_id, role, position) "
                "VALUES (?, ?, ?, ?)",
                ("op-old", "old-target", "output", 0),
            )
            for i in range(250):
                con.execute(
                    "INSERT INTO assets (id, profile_name, flow_project_id, flow_media_id, kind, "
                    "status, model, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        f"new-{i}",
                        "acc_a",
                        "other-proj",
                        f"00000000-0000-0000-0000-{i:012d}",
                        "image",
                        "ready",
                        "nano3",
                        f"2026-12-01T00:{i // 60:02d}:{i % 60:02d}Z",
                    ),
                )
    finally:
        con.close()

    monkeypatch.setenv("GFLOW_CLI_HOME", str(tmp_path))
    monkeypatch.setenv("GFLOW_CLI_DB_PATH", str(db_path))
    reset_settings()
    try:
        found = await mcp_plus_ops.gflow_plus_list_media(query="needle_rare_scene_251")
        assert found["count"] == 1
        assert found["total_matched"] == 1
        assert found["items"][0]["media_id"] == _UUID_1

        by_proj = await mcp_plus_ops.gflow_plus_list_media(project_id=_UUID_PROJ)
        assert by_proj["count"] == 1
        assert by_proj["items"][0]["media_id"] == _UUID_1
    finally:
        reset_settings()


@pytest.mark.asyncio
async def test_m10_confine_outputs_validates_project_id_file_out_dir_and_video_local_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    out_dir = tmp_path / "out"
    out_dir.mkdir()
    regular_file = out_dir / "not_a_dir.txt"
    regular_file.write_text("hi", encoding="utf-8")

    monkeypatch.setenv("GFLOW_CLI_OUTPUT_DIR", str(out_dir))
    monkeypatch.delenv("GFLOW_CLI_STORAGE_URI", raising=False)
    reset_settings()
    try:
        # Reject regular file passed as out_dir
        res_file_dir = await mcp_plus.gflow_plus_submit_image("cat", out_dir="not_a_dir.txt")
        assert res_file_dir["status"] == "error"
        assert "existing file" in res_file_dir["error"]["detail"]

        # Reject invalid project_id format
        res_bad_proj = await mcp_plus.gflow_plus_submit_image("cat", project_id="../bad/id")
        assert res_bad_proj["status"] == "error"
        assert res_bad_proj["error"]["title"] == "Invalid Project ID"

        # Video out_file refuses cloud storage (local_only=True)
        monkeypatch.setenv("GFLOW_CLI_STORAGE_URI", "memory://bucket/prefix")
        reset_settings()
        res_cloud = await mcp_plus.gflow_plus_submit_video("waves", out_file="clip.mp4")
        assert res_cloud["status"] == "error"
    finally:
        reset_settings()
