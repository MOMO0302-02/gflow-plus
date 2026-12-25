"""Phase 1 self-healing: startup/periodic recovery, pre-submit watchdog, profile-lock
waits, cross-process egress pacing and readable unknown errors."""

from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from playwright.async_api import TimeoutError as PlaywrightTimeoutError

from gflow_cli.config import Settings
from gflow_cli.observability import exception_summary
from gflow_cli.plus.config import PlusSettings
from gflow_cli.plus.pool import executor, recovery
from gflow_cli.plus.pool import manager as manager_module
from gflow_cli.plus.pool.manager import PoolJobManager
from gflow_cli.plus.pool.models import ExecutionOutcome, PoolJob
from gflow_cli.plus.pool.scheduler import AccountPoolScheduler, classify_failover
from gflow_cli.plus.pool.state_store import PlusStateStore
from gflow_cli.profile_store import ProfileMeta
from gflow_cli.worker.daemon import FlowWorker
from gflow_cli.worker.queue import QueueTask


def _profiles(*names: str) -> list[ProfileMeta]:
    return [
        ProfileMeta(
            name=name,
            profile_dir=Path(f"tmp/p_{name}"),
            cookies_present=True,
            last_used_at=None,
            is_default=False,
            google_account=f"{name}@example.com",
        )
        for name in names
    ]


def _manager(tmp_path: Path, executor_fn: Any, **overrides: Any) -> PoolJobManager:
    settings = PlusSettings(
        state_db_path=tmp_path / "plus_state.db",
        stagger_seconds=0.0,
        egress_min_interval_s=0.0,
        image_egress_min_interval_s=0.0,
        egress_jitter_ratio=0.0,
        egress_breather_every=0,
        **overrides,
    )
    store = PlusStateStore(tmp_path / "plus_state.db")

    async def fake_inspect(name: str, *, refresh: bool = False) -> dict[str, Any]:
        return {"profile": name, "authenticated": True, "credits": 1000}

    scheduler = AccountPoolScheduler(
        store=store,
        settings=settings,
        profile_lister=lambda: _profiles("acc_a"),
        credits_inspector=fake_inspect,
        jitter_range=lambda _spec: (0.0, 0.0),
    )
    return PoolJobManager(scheduler=scheduler, executor=executor_fn, settings=settings, store=store)


# --- S1: recovery at startup and periodically -----------------------------------------


@pytest.mark.asyncio
async def test_recovery_loop_runs_at_once_then_periodically_and_survives_a_failure() -> None:
    calls: list[int] = []
    reached = asyncio.Event()

    class _Manager:
        def recover_orphans(self) -> dict[str, list[str]]:
            calls.append(1)
            if len(calls) >= 3:
                reached.set()
            if len(calls) == 1:
                raise OSError("database is locked")
            return {"restarted": [], "abandoned": []}

    fake = _Manager()
    task = asyncio.create_task(
        recovery.run_recovery_loop(lambda: fake, interval_s=0.02)  # type: ignore[arg-type,return-value]
    )
    try:
        await asyncio.wait_for(reached.wait(), timeout=2.0)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    assert len(calls) >= 3


@pytest.mark.asyncio
async def test_recovery_interval_zero_runs_only_the_startup_pass() -> None:
    calls: list[int] = []

    class _Manager:
        def recover_orphans(self) -> dict[str, list[str]]:
            calls.append(1)
            return {"restarted": [], "abandoned": []}

    fake = _Manager()
    await asyncio.wait_for(
        recovery.run_recovery_loop(lambda: fake, interval_s=0),  # type: ignore[arg-type,return-value]
        timeout=1.0,
    )
    assert calls == [1]


@pytest.mark.asyncio
async def test_the_mcp_server_starts_recovery_with_the_server(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from gflow_cli.mcp import server as server_module

    started: list[asyncio.Task[None]] = []

    def fake_start() -> asyncio.Task[None]:
        task = asyncio.get_running_loop().create_task(asyncio.sleep(3600))
        started.append(task)
        return task

    async def fake_serve(app: Any, *, host: str, port: int) -> None:
        assert started and not started[0].done()

    monkeypatch.setattr(recovery, "start_recovery_loop", fake_start)
    monkeypatch.setattr(server_module, "_serve", fake_serve)
    monkeypatch.setenv("GFLOW_PLUS_HIDE_SYNC_TOOLS", "0")
    await server_module.run_http(host="127.0.0.1", port=0)
    await asyncio.sleep(0)
    assert len(started) == 1
    assert started[0].cancelled()


def test_cli_commands_adopt_orphans_and_wait_for_them(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gflow_cli.plus import cli_plus

    ran: list[str] = []

    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        await asyncio.sleep(0.05)
        ran.append(payload["prompt"])
        return ExecutionOutcome(status="succeeded", profile=profile, media_id="m")

    manager = _manager(tmp_path, fake_exec)
    manager.store.create_job(
        PoolJob(
            job_id="orphan",
            kind="image",
            task_type="t2i",
            status="queued",
            payload={"prompt": "left behind"},
            owner="gone-owner",
        )
    )
    monkeypatch.setattr(cli_plus, "get_pool_manager", lambda: manager)

    async def work() -> dict[str, Any]:
        return {}

    cli_plus._run_recovering(work)  # pyright: ignore[reportPrivateUsage]
    assert ran == ["left behind"]
    assert manager.store.get_job_status("orphan") == "succeeded"


# --- S2: pre-submit watchdog ------------------------------------------------------------


class _FakeRepo:
    def __init__(self, phase: str | None) -> None:
        self.phase = phase

    def read_checkpoint(self, task_id: str) -> dict[str, Any] | None:
        return {"phase": self.phase} if self.phase else None


def _claimed() -> QueueTask:
    return QueueTask(
        task_id="t", profile_name="acc_a", task_type="t2i", payload={}, status="processing"
    )


@pytest.mark.asyncio
async def test_watchdog_stops_a_job_stuck_before_its_submit() -> None:
    cancelled = asyncio.Event()

    async def run_task(task: QueueTask) -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    worker = SimpleNamespace(run_task=run_task, repo=_FakeRepo("claimed"))
    stalled = await executor.run_with_presubmit_watchdog(worker, _claimed(), limit_s=0.05)
    assert stalled is True
    assert cancelled.is_set()


@pytest.mark.asyncio
async def test_watchdog_never_stops_a_job_past_its_submit() -> None:
    async def run_task(task: QueueTask) -> None:
        await asyncio.sleep(0.15)

    worker = SimpleNamespace(run_task=run_task, repo=_FakeRepo("submit_attempted"))
    stalled = await executor.run_with_presubmit_watchdog(worker, _claimed(), limit_s=0.05)
    assert stalled is False


@pytest.mark.asyncio
async def test_a_stalled_job_fails_charged_no_and_retires_its_browser(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = Settings(home=tmp_path, db_path=tmp_path / "gflow.db")
    settings.profile_subdir("acc_a").mkdir(parents=True)
    monkeypatch.setattr(executor, "get_settings", lambda: settings)
    monkeypatch.setattr(
        executor, "get_plus_settings", lambda: PlusSettings(presubmit_watchdog_s=0.05)
    )
    evicted: list[str] = []

    class _Pool:
        async def evict(self, profile: str) -> bool:
            evicted.append(profile)
            return True

        def checkout(self, *args: Any, **kwargs: Any) -> Any:
            raise AssertionError("not used")

    monkeypatch.setattr(executor, "get_warm_browser_pool", lambda: _Pool())

    async def hang(worker: FlowWorker, task: QueueTask) -> None:
        await asyncio.Event().wait()

    monkeypatch.setattr(FlowWorker, "run_task", hang)
    outcome = await executor.execute_via_worker("acc_a", "t2i", {"prompt": "stuck"})

    assert outcome.status == "failed"
    assert outcome.charged == "no"
    assert outcome.error_type == executor.PRESUBMIT_STALL
    assert evicted == ["acc_a"]
    decision = classify_failover(outcome, PlusSettings())
    assert decision.retry_other_profile is True
    assert decision.cooldown_reason == "transient_pre_submit_error"


# --- S3: a profile held by another process does not spend a failover attempt ----------


@pytest.mark.asyncio
async def test_a_locked_profile_is_waited_for_instead_of_failed_over(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(manager_module, "_PROFILE_LOCK_RETRY_S", 0.01)
    calls: list[str] = []

    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        calls.append(profile)
        if len(calls) < 3:
            return ExecutionOutcome(
                status="failed",
                profile=profile,
                error_type="https://gflow-cli.dev/errors/profile-locked",
                error_detail="profile is in use by another gflow process",
                charged="no",
            )
        return ExecutionOutcome(status="succeeded", profile=profile, media_id="m")

    manager = _manager(tmp_path, fake_exec, max_failover_attempts=1)
    job = await manager.submit_job(kind="image", task_type="t2i", payload={"prompt": "p"})
    waited = await manager.wait_jobs(job_ids=[job.job_id], timeout_s=5.0)
    assert waited["jobs"][0]["status"] == "succeeded"
    assert calls == ["acc_a", "acc_a", "acc_a"]


@pytest.mark.asyncio
async def test_a_profile_locked_for_too_long_falls_back_to_failover(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(manager_module, "_PROFILE_LOCK_RETRY_S", 0.01)
    monkeypatch.setattr(manager_module, "_PROFILE_LOCK_MAX_WAIT_S", 0.03)

    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        return ExecutionOutcome(
            status="failed",
            profile=profile,
            error_type="ProfileLockedError",
            error_detail="locked",
            charged="no",
        )

    manager = _manager(tmp_path, fake_exec, max_failover_attempts=1)
    job = await manager.submit_job(kind="image", task_type="t2i", payload={"prompt": "p"})
    waited = await manager.wait_jobs(job_ids=[job.job_id], timeout_s=5.0)
    assert waited["jobs"][0]["status"] == "failed"
    assert waited["jobs"][0]["error"]["type"] == "failover-exhausted"


# --- S4: one submit cadence per egress across processes ----------------------------------


def _pacing_scheduler(
    tmp_path: Path, now: list[float], sleeps: list[float]
) -> AccountPoolScheduler:
    async def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        now[0] += seconds

    return AccountPoolScheduler(
        store=PlusStateStore(tmp_path / "plus_state.db"),
        settings=PlusSettings(
            state_db_path=tmp_path / "plus_state.db",
            image_egress_min_interval_s=10.0,
            egress_min_interval_s=10.0,
            egress_jitter_ratio=0.0,
            egress_breather_every=0,
            speed_mode="manual",
        ),
        profile_lister=lambda: _profiles("acc_a", "acc_b"),
        clock=lambda: now[0],
        sleeper=fake_sleep,
    )


@pytest.mark.asyncio
async def test_two_processes_on_one_egress_share_one_submit_cadence(tmp_path: Path) -> None:
    now = [1000.0]
    sleeps_cli: list[float] = []
    sleeps_mcp: list[float] = []
    cli = _pacing_scheduler(tmp_path, now, sleeps_cli)
    mcp = _pacing_scheduler(tmp_path, now, sleeps_mcp)  # separate memory, same database

    assert await cli.wait_egress_pacing("direct", "acc_a", kind="image") == 0.0
    assert await mcp.wait_egress_pacing("direct", "acc_a", kind="image") == pytest.approx(10.0)


@pytest.mark.asyncio
async def test_a_finish_in_another_process_applies_the_account_switch_gap(tmp_path: Path) -> None:
    now = [1000.0]
    other = _pacing_scheduler(tmp_path, now, [])
    other.note_egress_finished("direct", "acc_b")
    here = _pacing_scheduler(tmp_path, now, [])
    assert await here.wait_egress_pacing("direct", "acc_a", kind="image") == pytest.approx(10.0)


def test_booking_the_same_slot_twice_spaces_the_second_one(tmp_path: Path) -> None:
    store = PlusStateStore(tmp_path / "plus_state.db")
    first = store.reserve_egress_submit(
        "direct", earliest=100.0, gap=5.0, switch_gap=0.0, profile="acc_a"
    )
    second = PlusStateStore(tmp_path / "plus_state.db").reserve_egress_submit(
        "direct", earliest=100.0, gap=5.0, switch_gap=0.0, profile="acc_a"
    )
    assert (first, second) == (100.0, 105.0)


# --- S5: readable unknown errors --------------------------------------------------------


def test_exception_summary_names_the_call_and_locator_without_urls_or_message() -> None:
    exc = PlaywrightTimeoutError(
        "Locator.click: Timeout 30000ms exceeded.\nCall log:\n"
        "  - waiting for locator(\"button[aria-haspopup='menu']\").first\n"
        "  - navigated to https://labs.google/fx?token=SECRET123"
    )
    summary = exception_summary(exc)
    assert summary["exception"] == "TimeoutError"
    assert summary["call"] == "Locator.click"
    assert summary["locator"].startswith("locator(\"button[aria-haspopup='menu']\")")
    assert "SECRET123" not in str(summary)
    assert "https://" not in str(summary)


def test_exception_summary_names_the_innermost_gflow_function() -> None:
    from gflow_cli.worker import codec

    with pytest.raises(Exception) as caught:  # noqa: PT011 — any failure in codec will do
        codec.decode_payload("t2i", {})
    summary = exception_summary(caught.value)
    assert summary["function"].startswith("codec.")
    assert "locator" not in summary


def test_an_unknown_error_detail_says_where_it_failed(tmp_path: Path) -> None:
    exc_class = f"{PlaywrightTimeoutError.__module__}.{PlaywrightTimeoutError.__qualname__}"
    task = QueueTask(
        task_id="t",
        profile_name="acc_a",
        task_type="t2v",
        payload={"prompt": "a very private prompt"},
        status="indeterminate",
        checkpoint={"phase": "submit_attempted", "may_have_spent": True},
        error={
            "type": "https://gflow-cli.dev/errors/unknown",
            "class": exc_class,
            "detail": "sha256:abc",
            "summary": {
                "exception": "TimeoutError",
                "function": "video.wait_for_tile",
                "call": "Locator.wait_for",
                "locator": "locator('[data-tile]')",
            },
            "charged": "maybe",
        },
    )
    outcome = executor._outcome_from_task(task, profile="acc_a", db_path=tmp_path / "gflow.db")  # pyright: ignore[reportPrivateUsage]
    detail = outcome.error_detail or ""
    assert "in video.wait_for_tile (phase=submit_attempted)" in detail
    assert "Locator.wait_for waiting for locator('[data-tile]')" in detail
    assert "sha256:abc" in detail
    assert "private prompt" not in detail
