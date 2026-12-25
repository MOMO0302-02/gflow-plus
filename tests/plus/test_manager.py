"""Unit tests for PoolJobManager: 3-lane concurrency, failover, skip-existing, bounded wait."""

from __future__ import annotations

import asyncio
import contextlib
import sqlite3
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from gflow_cli.plus.config import PlusSettings
from gflow_cli.plus.pool import manager as manager_module
from gflow_cli.plus.pool.executor import _resolve_output_paths, check_existing_output
from gflow_cli.plus.pool.manager import PoolJobManager
from gflow_cli.plus.pool.models import ExecutionOutcome, PoolJob
from gflow_cli.plus.pool.owner import OwnerRegistry
from gflow_cli.plus.pool.scheduler import AccountPoolScheduler
from gflow_cli.plus.pool.state_store import PlusStateStore
from gflow_cli.profile_store import ProfileMeta


def _profiles() -> list[ProfileMeta]:
    return [
        ProfileMeta(
            name=name,
            profile_dir=Path(f"tmp/p_{name}"),
            cookies_present=True,
            last_used_at=None,
            is_default=(name == "acc_a"),
            google_account=f"{name}@example.com",
        )
        for name in ("acc_a", "acc_b", "acc_c")
    ]


def _make_manager(tmp_path: Path, executor: Any, **overrides: Any) -> PoolJobManager:
    settings = PlusSettings(
        state_db_path=tmp_path / "plus_state.db",
        stagger_seconds=0.0,
        egress_min_interval_s=0.0,
        image_egress_min_interval_s=0.0,
        egress_jitter_ratio=0.0,
        egress_breather_every=0,
        profile_proxies=(
            "acc_a=http://127.0.0.1:7891,acc_b=http://127.0.0.1:7892,acc_c=http://127.0.0.1:7893"
        ),
        rate_limit_cooldown_s=60.0,
        transient_cooldown_s=15.0,
        max_failover_attempts=3,
        **overrides,
    )
    store = PlusStateStore(tmp_path / "plus_state.db")

    async def fake_inspect(name: str, *, refresh: bool = False) -> dict[str, Any]:
        del refresh
        return {"profile": name, "authenticated": True, "credits": 1000}

    scheduler = AccountPoolScheduler(
        store=store,
        settings=settings,
        profile_lister=_profiles,
        credits_inspector=fake_inspect,
        jitter_range=lambda _spec: (0.0, 0.0),
    )
    return PoolJobManager(scheduler=scheduler, executor=executor, settings=settings, store=store)


@contextlib.contextmanager
def _reuse_store_connection(store: PlusStateStore) -> Iterator[None]:
    """Reuse one WAL connection in high-volume tests to avoid NTFS close-checkpoint stalls."""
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


@pytest.mark.asyncio
@pytest.mark.sharpit(allow_n_plus_one=True)  # one job-row read per job across three jobs
async def test_three_lanes_run_in_parallel_without_same_profile_collision(tmp_path: Path) -> None:
    active_per_profile: dict[str, int] = {}
    max_concurrent = 0
    current_total = 0

    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        nonlocal max_concurrent, current_total
        assert active_per_profile.get(profile, 0) == 0, f"Concurrent collision on {profile}"
        active_per_profile[profile] = active_per_profile.get(profile, 0) + 1
        current_total += 1
        max_concurrent = max(max_concurrent, current_total)
        await asyncio.sleep(0.08)
        current_total -= 1
        active_per_profile[profile] -= 1
        return ExecutionOutcome(
            status="succeeded",
            profile=profile,
            media_id=f"media-{profile}",
            output_paths=(str(tmp_path / f"{profile}.png"),),
            model=payload.get("model"),
            aspect=payload.get("aspect"),
        )

    manager = _make_manager(tmp_path, fake_exec)
    submitted = await manager.submit_batch(
        [
            {"kind": "image", "prompt": "shot 1", "label": "kf01"},
            {"kind": "image", "prompt": "shot 2", "label": "kf02"},
            {"kind": "image", "prompt": "shot 3", "label": "kf03"},
        ]
    )
    waited = await manager.wait_jobs(batch_id=submitted["batch_id"], timeout_s=5.0)

    assert waited["done"] is True
    assert max_concurrent == 3
    used_profiles = {j["profile"] for j in waited["jobs"]}
    assert used_profiles == {"acc_a", "acc_b", "acc_c"}


@pytest.mark.asyncio
@pytest.mark.sharpit(
    allow_n_plus_one=True
)  # one pool-state read per scheduling decision, once per attempt
async def test_non_charged_ui_failure_fails_over_to_second_account(tmp_path: Path) -> None:
    calls: list[str] = []

    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        calls.append(profile)
        if len(calls) == 1:
            return ExecutionOutcome(
                status="failed",
                profile=profile,
                error_type="https://gflow-cli.dev/errors/ui-selector-drift",
                error_detail="upload entry opened no file chooser within 8s",
                charged="no",
                exit_code=23,
            )
        return ExecutionOutcome(
            status="succeeded",
            profile=profile,
            media_id="vid-001",
            output_paths=(str(tmp_path / "shot1.mp4"),),
            model=payload.get("model"),
            aspect=payload.get("aspect"),
        )

    manager = _make_manager(tmp_path, fake_exec)
    job = await manager.submit_job(
        kind="video",
        task_type="t2v",
        payload={"prompt": "test clip", "mode": "t2v", "aspect": "9:16", "model": "omni-1.2-flash"},
    )
    waited = await manager.wait_jobs(job_ids=[job.job_id], timeout_s=5.0)
    final = waited["jobs"][0]

    assert final["status"] == "succeeded"
    assert len(calls) == 2
    assert calls[0] != calls[1]
    full = manager.get_job(job.job_id)
    assert full is not None
    assert len(full.attempts) == 2
    assert final["result"]["media_id"] == "vid-001"


@pytest.mark.asyncio
@pytest.mark.sharpit(
    allow_n_plus_one=True
)  # one pool-state read per scheduling decision, once per attempt
async def test_maybe_charged_failure_never_retries_another_account(tmp_path: Path) -> None:
    calls: list[str] = []

    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        calls.append(profile)
        return ExecutionOutcome(
            status="indeterminate",
            profile=profile,
            error_type="indeterminate-outcome",
            error_detail="interrupted after submit",
            charged="maybe",
        )

    manager = _make_manager(tmp_path, fake_exec)
    job = await manager.submit_job(
        kind="video",
        task_type="t2v",
        payload={"prompt": "paid clip", "mode": "t2v", "aspect": "9:16", "model": "omni-1.2-flash"},
    )
    waited = await manager.wait_jobs(job_ids=[job.job_id], timeout_s=5.0)
    final = waited["jobs"][0]

    assert len(calls) == 1
    assert final["status"] == "indeterminate"
    assert final["may_have_spent"] is True


@pytest.mark.asyncio
async def test_skip_if_exists_skips_completed_output_without_running_executor(
    tmp_path: Path,
) -> None:
    existing = tmp_path / "kf01.png"
    existing.write_bytes(b"png-bytes")
    called = False

    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        nonlocal called
        called = True
        return ExecutionOutcome(status="succeeded", profile=profile)

    manager = _make_manager(tmp_path, fake_exec)
    job = await manager.submit_job(
        kind="image",
        task_type="t2i",
        payload={"prompt": "skip me", "output_file": str(existing)},
        skip_if_exists=True,
    )
    assert called is False
    assert job.status == "succeeded"
    assert job.result is not None
    assert job.result["skipped_existing"] is True


@pytest.mark.asyncio
async def test_wait_jobs_respects_short_timeout_without_cancelling_background_job(
    tmp_path: Path,
) -> None:
    gate = asyncio.Event()

    async def slow_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        await gate.wait()
        return ExecutionOutcome(status="succeeded", profile=profile, media_id="done-later")

    manager = _make_manager(tmp_path, slow_exec)
    job = await manager.submit_job(
        kind="image",
        task_type="t2i",
        payload={"prompt": "slow shot"},
    )
    first = await manager.wait_jobs(job_ids=[job.job_id], timeout_s=0.08)
    assert first["done"] is False
    assert first["timed_out"] is True

    gate.set()
    second = await manager.wait_jobs(job_ids=[job.job_id], timeout_s=5.0)
    assert second["done"] is True
    assert second["jobs"][0]["status"] == "succeeded"
    assert second["jobs"][0]["result"]["media_id"] == "done-later"


@pytest.mark.asyncio
@pytest.mark.sharpit(allow_n_plus_one=True)  # polls the pool every 1 ms until a lane frees
async def test_jobs_beyond_lane_count_queue_until_a_lane_frees(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Live 2026-11-24: shots 5 and 6 of a 6-shot batch failed "no-healthy-profile"
    # after a bounded ~30 s wait, while every lane was busy on a ~35 s image.
    monkeypatch.setattr(manager_module, "_LANE_POLL_S", 0.001)
    gate = asyncio.Event()

    async def gated_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        await gate.wait()
        return ExecutionOutcome(status="succeeded", profile=profile, media_id=f"m-{profile}")

    manager = _make_manager(tmp_path, gated_exec)
    submitted = await manager.submit_batch(
        [{"kind": "image", "prompt": f"shot {i}"} for i in range(1, 7)]
    )
    await asyncio.sleep(1.0)  # far more polls than any fixed retry budget
    queued = await manager.wait_jobs(batch_id=submitted["batch_id"], timeout_s=0.05)
    assert sorted(j["status"] for j in queued["jobs"]) == ["queued"] * 3 + ["running"] * 3

    gate.set()
    waited = await manager.wait_jobs(batch_id=submitted["batch_id"], timeout_s=5.0)
    assert waited["done"] is True
    assert [j["status"] for j in waited["jobs"]] == ["succeeded"] * 6


def test_existing_output_matches_the_corrected_image_extension(tmp_path: Path) -> None:
    # Flow serves JPEG bytes for a .png request; gflow renames the file to .jpg.
    (tmp_path / "shot_01.jpg").write_bytes(b"jpeg-bytes")
    found = check_existing_output({"output_file": str(tmp_path / "shot_01.png")})
    assert found == tmp_path / "shot_01.jpg"
    assert check_existing_output({"output_file": str(tmp_path / "shot_02.png")}) is None


def test_output_paths_resolve_from_the_catalog_by_media_id(tmp_path: Path) -> None:
    db = tmp_path / "gflow.db"
    con = sqlite3.connect(db)
    con.executescript(
        """
        CREATE TABLE assets (id INTEGER PRIMARY KEY, flow_media_id TEXT);
        CREATE TABLE local_files (
            id INTEGER PRIMARY KEY, asset_id INTEGER, path TEXT, superseded_at TEXT
        );
        INSERT INTO assets VALUES (1, 'media-1');
        INSERT INTO local_files VALUES (1, 1, 'D:/old.jpg', '2026-11-01');
        INSERT INTO local_files VALUES (2, 1, 'D:/out/a.jpg', NULL);
        """
    )
    con.commit()
    con.close()
    task = SimpleNamespace(payload={}, flow_media_id="media-1")
    assert _resolve_output_paths(task, db_path=db) == ("D:/out/a.jpg",)  # type: ignore[arg-type]


def _orphan(store: PlusStateStore, job_id: str, kind: str, status: str, owner: str | None) -> None:
    store.create_job(
        PoolJob(
            job_id=job_id,
            kind="video" if kind == "video" else "image",
            task_type="t2v" if kind == "video" else "t2i",
            status="running" if status == "running" else "queued",
            payload={"prompt": job_id, "mode": "t2v"} if kind == "video" else {"prompt": job_id},
            assigned_profile="acc_a" if status == "running" else None,
            owner=owner,
        )
    )


@pytest.mark.asyncio
@pytest.mark.sharpit(allow_n_plus_one=True)  # one job-row read per recovered job
async def test_restarted_process_takes_over_orphans_but_never_reruns_a_video(
    tmp_path: Path,
) -> None:
    ran: list[str] = []

    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        ran.append(payload["prompt"])
        return ExecutionOutcome(status="succeeded", profile=profile, media_id="m")

    manager = _make_manager(tmp_path, fake_exec)
    live = OwnerRegistry(tmp_path / "plus_owners")  # stands in for another running gflow
    _orphan(manager.store, "queued-img", "image", "queued", "gone-owner")
    _orphan(manager.store, "running-img", "image", "running", None)
    _orphan(manager.store, "running-vid", "video", "running", "gone-owner")
    _orphan(manager.store, "live-img", "image", "queued", live.owner_id)

    recovered = manager.recover_orphans()
    assert sorted(recovered["restarted"]) == ["queued-img", "running-img"]
    assert recovered["abandoned"] == ["running-vid"]
    assert manager.recover_orphans() == {"restarted": [], "abandoned": []}

    waited = await manager.wait_jobs(job_ids=["queued-img", "running-img"], timeout_s=5.0)
    assert waited["counts"]["succeeded"] == 2
    assert sorted(ran) == ["queued-img", "running-img"]
    video = manager.get_job("running-vid")
    assert video is not None
    assert video.status == "indeterminate"
    assert video.may_have_spent is True
    still_theirs = manager.get_job("live-img")
    assert still_theirs is not None
    assert still_theirs.status == "queued"


@pytest.mark.asyncio
async def test_wait_returns_brief_jobs_with_counts(tmp_path: Path) -> None:
    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        return ExecutionOutcome(status="succeeded", profile=profile, media_id="m1")

    manager = _make_manager(tmp_path, fake_exec)
    job = await manager.submit_job(kind="image", task_type="t2i", payload={"prompt": "a"})
    waited = await manager.wait_jobs(job_ids=[job.job_id], timeout_s=5.0)

    assert waited["counts"]["succeeded"] == 1
    assert set(waited["jobs"][0]) == {
        "job_id",
        "label",
        "status",
        "profile",
        "result",
        "error",
        "may_have_spent",
    }


@pytest.mark.asyncio
async def test_a_crashed_runner_fails_its_job_instead_of_leaving_it_queued(
    tmp_path: Path,
) -> None:
    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        return ExecutionOutcome(status="succeeded", profile=profile)

    manager = _make_manager(tmp_path, fake_exec)

    async def broken_refresh(*, force: bool = False, renew: bool = False) -> dict[str, Any]:
        raise RuntimeError("credits store unreadable")

    manager.scheduler.refresh_credits = broken_refresh  # type: ignore[method-assign]
    job = await manager.submit_job(
        kind="video", task_type="t2v", payload={"prompt": "clip", "mode": "t2v"}
    )
    waited = await manager.wait_jobs(job_ids=[job.job_id], timeout_s=5.0)

    final = waited["jobs"][0]
    assert final["status"] == "failed"
    assert final["error"]["type"] == "RuntimeError"
    assert final["may_have_spent"] is False


@pytest.mark.asyncio
async def test_hundreds_of_queued_jobs_do_not_starve_event_loop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Regression: 350+ queued jobs behind a busy lane must stay O(1) and never starve asyncio."""
    import time

    monkeypatch.setattr(manager_module, "_LANE_POLL_S", 0.05)
    gate = asyncio.Event()
    started_first = asyncio.Event()

    async def gated_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        started_first.set()
        await gate.wait()
        return ExecutionOutcome(status="succeeded", profile=profile, media_id=f"m-{profile}")

    manager = _make_manager(tmp_path, gated_exec)
    with _reuse_store_connection(manager.store):
        manager.scheduler.set_disabled("acc_b", disabled=True)
        manager.scheduler.set_disabled("acc_c", disabled=True)
        orig_snapshot = manager.scheduler.snapshot_health
        snapshot_calls = 0

        def counting_snapshot() -> Any:
            nonlocal snapshot_calls
            snapshot_calls += 1
            return orig_snapshot()

        manager.scheduler.snapshot_health = counting_snapshot  # type: ignore[method-assign]

        submitted = await manager.submit_batch(
            [{"kind": "image", "prompt": f"shot {i}"} for i in range(400)]
        )
        await asyncio.wait_for(started_first.wait(), timeout=2.0)

        # While 399 jobs wait behind the 1 busy lane, snapshot_health must be O(1) (shared monitor),
        # NOT 399x per tick, and event-loop timers must wake on time without starvation.
        calls_before = snapshot_calls
        max_lag = 0.0
        for _ in range(4):
            t0 = time.perf_counter()
            await asyncio.sleep(0.05)
            max_lag = max(max_lag, time.perf_counter() - t0 - 0.05)
        calls_during_wait = snapshot_calls - calls_before

        assert max_lag < 0.2, f"event loop starved under 399 queued jobs: lag={max_lag:.3f}s"
        assert calls_during_wait <= 12, (
            f"busy-polling detected: {calls_during_wait} snapshots in 200ms"
        )

        gate.set()
        waited = await manager.wait_jobs(batch_id=submitted["batch_id"], timeout_s=15.0)
        assert waited["done"] is True
        assert waited["counts"]["succeeded"] == 400


@pytest.mark.asyncio
async def test_pinned_head_waiter_relays_freed_lane_to_unfiltered_job(tmp_path: Path) -> None:
    """Head waiter pinned to busy acc_b must relay a freed acc_a slot to a later job."""
    gate_a = asyncio.Event()
    gate_b = asyncio.Event()
    b_done = asyncio.Event()

    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        if payload.get("prompt") == "hold-a":
            await gate_a.wait()
        elif payload.get("prompt") == "hold-b":
            await gate_b.wait()
        elif payload.get("prompt") == "free-runner":
            b_done.set()
        return ExecutionOutcome(status="succeeded", profile=profile, media_id=f"m-{profile}")

    manager = _make_manager(tmp_path, fake_exec)
    manager.scheduler.set_disabled("acc_c", disabled=True)
    hold_a = await manager.submit_job(
        kind="image", task_type="t2i", payload={"prompt": "hold-a"}, preferred_profile="acc_a"
    )
    hold_b = await manager.submit_job(
        kind="image", task_type="t2i", payload={"prompt": "hold-b"}, preferred_profile="acc_b"
    )
    await asyncio.sleep(0.05)

    # Head waiter is pinned to busy acc_b (upscale pins preferred); next waiter is unfiltered.
    pinned_b = await manager.submit_job(
        kind="upscale",
        task_type="upscale_image",
        payload={"media_id": "11111111-1111-1111-1111-111111111111", "scale": "2k"},
        preferred_profile="acc_b",
    )
    unfiltered = await manager.submit_job(
        kind="image", task_type="t2i", payload={"prompt": "free-runner"}
    )
    await asyncio.sleep(0.05)

    # Free acc_a while acc_b stays busy: pinned_b cannot take acc_a and must relay to unfiltered.
    gate_a.set()
    await asyncio.wait_for(b_done.wait(), timeout=2.0)

    gate_b.set()
    waited = await manager.wait_jobs(
        job_ids=[hold_a.job_id, hold_b.job_id, pinned_b.job_id, unfiltered.job_id], timeout_s=5.0
    )
    assert waited["done"] is True
    by_id = {j["job_id"]: j for j in waited["jobs"]}
    assert by_id[unfiltered.job_id]["profile"] == "acc_a"
    assert by_id[pinned_b.job_id]["profile"] == "acc_b"


@pytest.mark.asyncio
async def test_external_db_disable_wakes_waiting_jobs_to_fail_after_the_hold(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If another process disables every account in SQLite, the shared monitor wakes waiters,
    which hold for ``no_profile_hold_s`` and then fail."""
    monkeypatch.setattr(manager_module, "_LANE_POLL_S", 0.02)
    gate = asyncio.Event()
    started = asyncio.Event()

    async def gated_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        started.set()
        await gate.wait()
        return ExecutionOutcome(status="succeeded", profile=profile)

    manager = _make_manager(tmp_path, gated_exec, no_profile_hold_s=0.2)
    manager.scheduler.set_disabled("acc_b", disabled=True)
    manager.scheduler.set_disabled("acc_c", disabled=True)
    first = await manager.submit_job(kind="image", task_type="t2i", payload={"prompt": "first"})
    await asyncio.wait_for(started.wait(), timeout=2.0)
    second = await manager.submit_job(kind="image", task_type="t2i", payload={"prompt": "second"})
    await asyncio.sleep(0.05)

    # Simulate an external CLI process disabling acc_a directly in SQLite (no in-process callback).
    external_store = PlusStateStore(tmp_path / "plus_state.db")
    external_store.upsert_account_state("acc_a", disabled=True)

    waited_second = await manager.wait_jobs(job_ids=[second.job_id], timeout_s=2.0)
    assert waited_second["done"] is True
    assert waited_second["jobs"][0]["status"] == "failed"
    assert waited_second["jobs"][0]["error"]["type"] == "no-healthy-profile"

    gate.set()
    await manager.wait_jobs(job_ids=[first.job_id], timeout_s=2.0)


@pytest.mark.asyncio
async def test_reenabling_a_profile_within_the_hold_lets_the_queued_job_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Live 2026-12-05: 858 jobs failed at once when every profile was briefly disabled."""
    monkeypatch.setattr(manager_module, "_LANE_POLL_S", 0.02)

    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        return ExecutionOutcome(status="succeeded", profile=profile, media_id="m")

    manager = _make_manager(tmp_path, fake_exec, no_profile_hold_s=10.0)
    for name in ("acc_a", "acc_b", "acc_c"):
        manager.scheduler.set_disabled(name, disabled=True)
    job = await manager.submit_job(kind="image", task_type="t2i", payload={"prompt": "held"})
    await asyncio.sleep(0.1)
    assert manager.store.get_job_status(job.job_id) == "queued"

    PlusStateStore(tmp_path / "plus_state.db").upsert_account_state("acc_b", disabled=False)

    waited = await manager.wait_jobs(job_ids=[job.job_id], timeout_s=3.0)
    assert waited["jobs"][0]["status"] == "succeeded"
    assert waited["jobs"][0]["profile"] == "acc_b"


@pytest.mark.asyncio
async def test_a_job_holding_for_a_profile_can_still_be_cancelled(tmp_path: Path) -> None:
    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        return ExecutionOutcome(status="succeeded", profile=profile)

    manager = _make_manager(tmp_path, fake_exec, no_profile_hold_s=60.0)
    for name in ("acc_a", "acc_b", "acc_c"):
        manager.scheduler.set_disabled(name, disabled=True)
    job = await manager.submit_job(kind="image", task_type="t2i", payload={"prompt": "held"})
    await asyncio.sleep(0.1)

    assert manager.cancel_job(job.job_id)["changed"] is True
    waited = await manager.wait_jobs(job_ids=[job.job_id], timeout_s=1.0)
    assert waited["jobs"][0]["status"] == "cancelled"


@pytest.mark.asyncio
async def test_no_hold_when_no_profile_could_ever_take_the_job(tmp_path: Path) -> None:
    """A job pinned to a profile the pool does not have fails at once, hold or not."""

    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        return ExecutionOutcome(status="succeeded", profile=profile)

    manager = _make_manager(tmp_path, fake_exec, no_profile_hold_s=60.0)
    job = await manager.submit_job(
        kind="upscale",
        task_type="upscale_image",
        payload={"media_id": "11111111-1111-1111-1111-111111111111", "scale": "2k"},
        preferred_profile="ghost",
    )
    waited = await manager.wait_jobs(job_ids=[job.job_id], timeout_s=2.0)
    assert waited["jobs"][0]["status"] == "failed"
    assert waited["jobs"][0]["error"]["type"] == "no-healthy-profile"


def _bulk_jobs(store: PlusStateStore, batch_id: str, status: str, count: int, stamp: str) -> None:
    store.create_jobs(
        [
            PoolJob(
                job_id=f"{status}-{i}",
                batch_id=batch_id,
                kind="image",
                task_type="t2i",
                status=status,  # type: ignore[arg-type]
                payload={"prompt": f"{status} {i}"},
                created_at=stamp,
            )
            for i in range(count)
        ]
    )


@pytest.mark.asyncio
async def test_a_batch_past_500_jobs_is_not_reported_done_while_older_jobs_run(
    tmp_path: Path,
) -> None:
    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        return ExecutionOutcome(status="succeeded", profile=profile)

    manager = _make_manager(tmp_path, fake_exec)
    # The oldest jobs are still queued; 510 newer ones finished and filled the 500-row window.
    _bulk_jobs(manager.store, "big", "queued", 10, "2026-01-01T00:00:00.000Z")
    _bulk_jobs(manager.store, "big", "succeeded", 510, "2026-01-02T00:00:00.000Z")

    summary = manager.batch_summary("big")
    assert summary["done"] is False
    assert summary["total"] == 520
    assert summary["counts"]["queued"] == 10

    waited = await manager.wait_jobs(batch_id="big", timeout_s=0.1)
    assert waited["done"] is False
    assert waited["counts"]["succeeded"] == 510
    assert sorted(waited["remaining_job_ids"]) == sorted(f"queued-{i}" for i in range(10))


def test_active_job_count_covers_more_than_the_latest_twenty_jobs(tmp_path: Path) -> None:
    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        return ExecutionOutcome(status="succeeded", profile=profile)

    manager = _make_manager(tmp_path, fake_exec)
    _bulk_jobs(manager.store, "b1", "queued", 25, "2026-01-01T00:00:00.000Z")
    _bulk_jobs(manager.store, "b1", "succeeded", 30, "2026-01-02T00:00:00.000Z")
    assert manager.active_job_count() == 25


@pytest.mark.asyncio
async def test_two_processes_recovering_at_once_adopt_an_orphan_only_once(tmp_path: Path) -> None:
    ran: list[str] = []

    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        ran.append(payload["prompt"])
        return ExecutionOutcome(status="succeeded", profile=profile, media_id="m")

    first = _make_manager(tmp_path, fake_exec)
    second = _make_manager(tmp_path, fake_exec)
    _orphan(first.store, "orphan", "image", "queued", "gone-owner")
    # The second process listed the orphan before the first one adopted it.
    stale = second.store.list_unfinished_jobs()

    assert first.recover_orphans()["restarted"] == ["orphan"]
    second.store.list_unfinished_jobs = lambda batch_id=None: stale  # type: ignore[method-assign]
    assert second.recover_orphans() == {"restarted": [], "abandoned": []}

    await first.wait_jobs(job_ids=["orphan"], timeout_s=5.0)
    await asyncio.sleep(0.05)
    assert ran == ["orphan"]


def test_owner_probe_never_deletes_lock_files_and_survives_windows_sharing_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gflow_cli.plus.pool import owner as owner_module

    registry = OwnerRegistry(tmp_path)
    dead = tmp_path / "dead-owner.lock"
    dead.write_bytes(b"\0")
    assert registry.is_alive("dead-owner") is False
    assert dead.exists()  # deletion only happens after a successful claim

    def sharing_violation(path: Path) -> int:
        raise PermissionError(13, "file is being deleted", str(path))

    monkeypatch.setattr(owner_module, "_open_lock_file", sharing_violation)
    assert registry.is_alive("dead-owner") is True
    monkeypatch.undo()

    registry.forget("dead-owner")
    assert not dead.exists()


@pytest.mark.asyncio
async def test_a_batch_with_one_invalid_item_queues_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        return ExecutionOutcome(status="succeeded", profile=profile)

    real_validate = manager_module.validate_payload

    def validate(task_type: str, payload: dict[str, Any], **kw: Any) -> dict[str, Any]:
        if payload.get("prompt") == "bad":
            raise ValueError("start_image does not exist")
        return real_validate(task_type, payload, **kw)

    monkeypatch.setattr(manager_module, "validate_payload", validate)
    manager = _make_manager(tmp_path, fake_exec)
    with pytest.raises(ValueError, match="does not exist"):
        await manager.submit_batch(
            [
                {"kind": "image", "prompt": "good 1"},
                {"kind": "image", "prompt": "good 2"},
                {"kind": "image", "prompt": "bad"},
            ],
            batch_id="b-invalid",
        )
    assert manager.store.count_job_statuses("b-invalid") == dict.fromkeys(
        ("queued", "running", "succeeded", "failed", "indeterminate", "cancelled"), 0
    )


@pytest.mark.asyncio
async def test_a_retry_with_one_invalid_job_queues_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        return ExecutionOutcome(status="succeeded", profile=profile)

    manager = _make_manager(tmp_path, fake_exec)
    _bulk_jobs(manager.store, "b-retry", "failed", 2, "2026-01-01T00:00:00.000Z")

    def validate(task_type: str, payload: dict[str, Any], **kw: Any) -> dict[str, Any]:
        if payload.get("prompt") == "failed 1":
            raise ValueError("reference file is gone")
        return dict(payload)

    monkeypatch.setattr(manager_module, "validate_payload", validate)
    with pytest.raises(ValueError, match="gone"):
        await manager.retry_jobs(batch_id="b-retry")
    assert manager.store.count_job_statuses("b-retry")["failed"] == 2
    assert len(manager.list_jobs(batch_id="b-retry")) == 2


def test_cancel_does_not_overwrite_a_job_another_process_just_started(tmp_path: Path) -> None:
    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        return ExecutionOutcome(status="succeeded", profile=profile)

    manager = _make_manager(tmp_path, fake_exec)
    _orphan(manager.store, "j", "video", "queued", "other-owner")
    stale = manager.store.get_job("j")
    assert stale is not None
    # Another process starts the job between this process's read and its write.
    started = manager.store.get_job("j")
    assert started is not None
    started.status = "running"
    started.assigned_profile = "acc_b"
    manager.store.save_job(started)
    manager.store.get_job = lambda job_id: stale  # type: ignore[method-assign]

    result = manager.cancel_job("j")
    assert result["changed"] is False
    assert result["job_status"] == "running"
    assert manager.store.get_job_status("j") == "running"


@pytest.mark.asyncio
async def test_interrupting_the_runner_leaves_unsubmitted_jobs_queued_for_recovery(
    tmp_path: Path,
) -> None:
    """asyncio.run cancels every task on Ctrl+C; what never reached Flow must stay queued."""
    started = asyncio.Event()

    async def gated_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        started.set()
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    manager = _make_manager(tmp_path, gated_exec)
    for name in ("acc_b", "acc_c"):
        manager.scheduler.set_disabled(name, disabled=True)
    submitted = await manager.submit_batch(
        [{"kind": "image", "prompt": f"shot {i}"} for i in range(4)], batch_id="b-int"
    )
    await asyncio.wait_for(started.wait(), timeout=2.0)
    tasks = [t for t in asyncio.all_tasks() if t.get_name().startswith("gflow-plus-job-")]
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)

    counts = manager.store.count_job_statuses(submitted["batch_id"])
    assert counts["running"] == 1  # reached the executor: recovery treats it conservatively
    assert counts["queued"] == 3
    assert counts["failed"] == 0


def test_cli_retry_waits_for_the_retried_jobs_to_finish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import json

    from click.testing import CliRunner

    from gflow_cli.plus import cli_plus

    ran: list[str] = []

    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        await asyncio.sleep(0.05)
        ran.append(payload["prompt"])
        return ExecutionOutcome(status="succeeded", profile=profile, media_id="m")

    manager = _make_manager(tmp_path, fake_exec)
    _bulk_jobs(manager.store, "b-cli", "failed", 1, "2026-01-01T00:00:00.000Z")
    monkeypatch.setattr(cli_plus, "get_pool_manager", lambda: manager)

    result = CliRunner().invoke(cli_plus.plus, ["pool", "retry", "--job-id", "failed-0", "--json"])

    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload["retried"][0]["new_job"]["status"] == "succeeded"
    assert ran == ["failed 0"]


@pytest.mark.asyncio
async def test_jobs_queued_behind_a_job_that_starts_holding_fail_after_the_hold_too(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(manager_module, "_LANE_POLL_S", 0.02)
    gate = asyncio.Event()
    started = asyncio.Event()

    async def gated_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        started.set()
        await gate.wait()
        return ExecutionOutcome(status="succeeded", profile=profile)

    manager = _make_manager(tmp_path, gated_exec, no_profile_hold_s=0.3)
    for name in ("acc_b", "acc_c"):
        manager.scheduler.set_disabled(name, disabled=True)
    first = await manager.submit_job(kind="image", task_type="t2i", payload={"prompt": "first"})
    await asyncio.wait_for(started.wait(), timeout=2.0)
    queued = [
        await manager.submit_job(kind="image", task_type="t2i", payload={"prompt": f"q{i}"})
        for i in range(3)
    ]
    await asyncio.sleep(0.05)

    PlusStateStore(tmp_path / "plus_state.db").upsert_account_state("acc_a", disabled=True)

    waited = await manager.wait_jobs(job_ids=[j.job_id for j in queued], timeout_s=3.0)
    assert waited["done"] is True
    assert {j["error"]["type"] for j in waited["jobs"]} == {"no-healthy-profile"}
    gate.set()
    await manager.wait_jobs(job_ids=[first.job_id], timeout_s=2.0)


@pytest.mark.asyncio
async def test_hundreds_of_jobs_holding_for_a_profile_do_not_busy_poll(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(manager_module, "_LANE_POLL_S", 0.05)

    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        return ExecutionOutcome(status="succeeded", profile=profile)

    manager = _make_manager(tmp_path, fake_exec, no_profile_hold_s=60.0)
    with _reuse_store_connection(manager.store):
        for name in ("acc_a", "acc_b", "acc_c"):
            manager.scheduler.set_disabled(name, disabled=True)
        orig_snapshot = manager.scheduler.snapshot_health
        calls = 0

        def counting_snapshot() -> Any:
            nonlocal calls
            calls += 1
            return orig_snapshot()

        manager.scheduler.snapshot_health = counting_snapshot  # type: ignore[method-assign]
        submitted = await manager.submit_batch(
            [{"kind": "image", "prompt": f"shot {i}"} for i in range(150)]
        )
        for _ in range(200):  # every job scans the accounts once, then holds
            if calls >= 150:
                break
            await asyncio.sleep(0.01)
        before = calls
        await asyncio.sleep(0.3)
        assert calls - before <= 12, f"busy-polling while holding: {calls - before} snapshots"

        manager.scheduler.set_disabled("acc_a", disabled=False)
        waited = await manager.wait_jobs(batch_id=submitted["batch_id"], timeout_s=15.0)
        assert waited["counts"]["succeeded"] == 150
