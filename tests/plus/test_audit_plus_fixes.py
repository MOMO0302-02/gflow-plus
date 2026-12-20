"""Regression tests for Phase 2 audit-plus bug fixes."""

from __future__ import annotations

import asyncio
import sqlite3
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest

from gflow_cli.config import reset_settings
from gflow_cli.errors import ProfileLockedError
from gflow_cli.mcp import media_trash_tools
from gflow_cli.mcp import tools as mcp_tools
from gflow_cli.plus import mcp_plus
from gflow_cli.plus.config import PlusSettings
from gflow_cli.plus.pool import _retry, executor, media_recovery, workflows
from gflow_cli.plus.pool.browser_pool import WarmBrowserPool
from gflow_cli.plus.pool.manager import PoolJobManager
from gflow_cli.plus.pool.models import ExecutionOutcome, PoolJob
from gflow_cli.plus.pool.scheduler import AccountPoolScheduler
from gflow_cli.plus.pool.state_store import PlusStateStore
from gflow_cli.profile_store import ProfileMeta


def _profile(name: str, tmp_path: Path) -> ProfileMeta:
    pdir = tmp_path / f"profile_{name}"
    pdir.mkdir(parents=True, exist_ok=True)
    return ProfileMeta(
        name=name,
        profile_dir=pdir,
        cookies_present=True,
        last_used_at=None,
        is_default=(name == "acctA"),
        google_account=f"{name}@example.com",
    )


def _make_store_and_scheduler(
    tmp_path: Path, profiles: Sequence[str] = ("acctA", "acctB"), **setting_kw: Any
) -> tuple[PlusStateStore, AccountPoolScheduler]:
    db = tmp_path / "plus_state.db"
    store = PlusStateStore(db)
    settings = PlusSettings(state_db_path=db, stagger_seconds=0.0, **setting_kw)
    metas = [_profile(p, tmp_path) for p in profiles]
    scheduler = AccountPoolScheduler(
        store=store,
        settings=settings,
        profile_lister=lambda: metas,
        credits_inspector=AsyncMock(return_value={"credits": 500}),
        browser_pool=WarmBrowserPool(settings=PlusSettings(warm_browser_ttl_s=0.0)),
    )
    return store, scheduler


# --- P0 #1: atomic claim_queued_to_running -----------------------------------


@pytest.mark.asyncio
async def test_cancelled_job_never_transitions_to_running_or_executes(tmp_path: Path) -> None:
    store, scheduler = _make_store_and_scheduler(tmp_path)
    called = False

    async def fake_exec(profile: str, task_type: str, payload: dict[str, Any]) -> ExecutionOutcome:
        nonlocal called
        called = True
        return ExecutionOutcome(status="succeeded", profile=profile)

    mgr = PoolJobManager(scheduler=scheduler, executor=fake_exec)
    job = await mgr.submit_job(
        kind="video",
        task_type="t2v",
        payload={"prompt": "test", "aspect": "9:16", "model": "omni-1.2-flash"},
        start_background=False,
    )
    assert store.cancel_queued_job(job.job_id) is True
    assert store.claim_queued_to_running(job.job_id, "acctA") is False
    assert store.get_job_status(job.job_id) == "cancelled"

    outcome = await mgr._execute_on_lane(job, "acctA", "direct")  # pyright: ignore[reportPrivateUsage]
    assert outcome is None
    assert called is False
    assert store.get_job_status(job.job_id) == "cancelled"


# --- P0 #2: atomic retry_jobs ------------------------------------------------


def test_create_retry_jobs_atomic_claims_each_original_once(tmp_path: Path) -> None:
    store, _ = _make_store_and_scheduler(tmp_path)
    orig = PoolJob(
        job_id="job-orig",
        kind="image",
        task_type="t2i",
        status="failed",
        payload={"prompt": "a"},
    )
    store.create_job(orig)
    rep1 = PoolJob(
        job_id="job-rep1",
        kind="image",
        task_type="t2i",
        status="queued",
        payload={"prompt": "a"},
    )
    rep2 = PoolJob(
        job_id="job-rep2",
        kind="image",
        task_type="t2i",
        status="queued",
        payload={"prompt": "a"},
    )

    claimed1 = store.create_retry_jobs_atomic([rep1], {"job-orig": "job-rep1"})
    claimed2 = store.create_retry_jobs_atomic([rep2], {"job-orig": "job-rep2"})

    assert [j.job_id for j in claimed1] == ["job-rep1"]
    assert claimed2 == []
    assert store.get_job("job-rep1") is not None
    assert store.get_job("job-rep2") is None
    reloaded = store.get_job("job-orig")
    assert reloaded is not None and reloaded.superseded_by == "job-rep1"


# --- P0 #3: post-submit unexpected exceptions fail closed --------------------


@pytest.mark.asyncio
async def test_media_edit_unexpected_exception_after_billing_is_indeterminate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    mid = "11111111-1111-4111-8111-111111111111"
    pid = "22222222-2222-4222-8222-222222222222"

    class _FakeClient:
        async def extend_video_migrated(self, **kwargs: Any) -> Any:
            kwargs["on_started"](object())
            raise RuntimeError("boom after submit")

    class _FakePool:
        @asynccontextmanager
        async def checkout(self, *_a: Any, **_kw: Any) -> AsyncIterator[_FakeClient]:
            yield _FakeClient()

    monkeypatch.setattr(executor, "get_warm_browser_pool", lambda: _FakePool())
    monkeypatch.setenv("GFLOW_CLI_OUTPUT_DIR", str(tmp_path))
    reset_settings()
    try:
        outcome = await executor._execute_media_edit(  # pyright: ignore[reportPrivateUsage]
            "acctA",
            "extend_video",
            {"media_id": mid, "project_id": pid, "prompt": "continue"},
        )
        assert outcome.status == "indeterminate"
        assert outcome.charged == "maybe"
        assert outcome.error_type == "RuntimeError"
    finally:
        reset_settings()


# --- P0 #4: UNC/SMB network input guards -------------------------------------


@pytest.mark.asyncio
async def test_mcp_plus_and_instructions_reject_unc_inputs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GFLOW_CLI_OUTPUT_DIR", str(tmp_path))
    reset_settings()
    try:
        unc = r"\\attacker.example\share\evil.png"
        r_img = await mcp_plus.gflow_plus_submit_image("cat", ref_paths=[unc])
        assert r_img["status"] == "error"
        assert "network path" in r_img["error"]["detail"].lower()

        r_vid = await mcp_plus.gflow_plus_submit_video("cat", mode="i2v", start_image=unc)
        assert r_vid["status"] == "error"
        assert "network path" in r_vid["error"]["detail"].lower()

        r_batch = await mcp_plus.gflow_plus_submit_batch(manifest_path=r"\\evil\share\m.json")
        assert r_batch["status"] == "error"
        assert "network path" in r_batch["error"]["detail"].lower()

        r_add = await mcp_tools.gflow_instructions_add(
            project="proj-1", title="t", text="x", refs=[unc]
        )
        assert r_add["status"] == "error"
        assert "network path" in r_add["error"]["detail"].lower()

        r_apply = await mcp_tools.gflow_instructions_apply(
            project="proj-1", cards=[{"title": "t", "text": "x", "ref": [unc]}]
        )
        assert r_apply["status"] == "error"
        assert "network path" in r_apply["error"]["detail"].lower()
    finally:
        reset_settings()


# --- P1 #5: atomic account success & egress transition -----------------------


def test_account_success_tx_preserves_active_cooldown(tmp_path: Path) -> None:
    store, _ = _make_store_and_scheduler(tmp_path)
    now = 1000.0
    store.upsert_account_state(
        "acctA", credits=100, cooldown_until=now + 300.0, cooldown_reason="waf_unusual_activity"
    )
    store.apply_account_success_tx("acctA", now=now, deduct_credits=20)
    st = store.get_account_state("acctA")
    assert st["credits"] == 80
    assert st["cooldown_until"] == now + 300.0
    assert st["cooldown_reason"] == "waf_unusual_activity"

    store.apply_account_success_tx("acctA", now=now + 301.0)
    st2 = store.get_account_state("acctA")
    assert st2["cooldown_until"] is None
    assert st2["cooldown_reason"] is None


def test_record_attempt_waf_events_accumulate_without_clobbering(tmp_path: Path) -> None:
    store, scheduler = _make_store_and_scheduler(tmp_path, speed_mode="auto")
    now = 2000.0
    scheduler._clock = lambda: now  # pyright: ignore[reportPrivateUsage]
    waf = ExecutionOutcome(
        status="failed",
        profile="acctA",
        error_type="waf-rejection",
        error_detail="PUBLIC_ERROR_UNUSUAL_ACTIVITY",
        charged="no",
    )
    scheduler.record_attempt("acctA", waf, kind="image")
    scheduler.record_attempt("acctB", waf, kind="image")
    eg = store.get_egress_state("direct")
    assert eg["cooldown_until"] is not None and eg["cooldown_until"] > now
    assert eg["gear_reason"] == "medium_brake_waf_2"


# --- P1 #6: dedicated tab when pipelined renders are active ------------------


@pytest.mark.asyncio
async def test_recovery_page_uses_new_tab_when_inflight(tmp_path: Path) -> None:
    _, scheduler = _make_store_and_scheduler(tmp_path)
    scheduler.reserve_lane("acctA", kind="video")

    class _FakePage:
        def __init__(self) -> None:
            self.closed = False

        async def close(self) -> None:
            self.closed = True

    tab = _FakePage()
    main_page = _FakePage()

    class _FakeCtx:
        async def new_page(self) -> _FakePage:
            return tab

    class _FakeClient:
        _context = _FakeCtx()
        page = main_page

    async with media_recovery._recovery_page(scheduler, "acctA", _FakeClient()) as page:  # pyright: ignore[reportPrivateUsage]
        assert page is tab
        assert main_page.closed is False
    assert tab.closed is True

    class _NoNewPageClient:
        _context = object()
        page = main_page

    with pytest.raises(ProfileLockedError):
        async with media_recovery._recovery_page(scheduler, "acctA", _NoNewPageClient()):  # pyright: ignore[reportPrivateUsage]
            pass


# --- P1 #7: orphan handle lookup never grabs unrelated single row ------------


def test_lookup_orphan_queue_handles_ignores_unrelated_single_row(tmp_path: Path) -> None:
    db = tmp_path / "gflow.db"
    con = sqlite3.connect(db)
    con.execute(
        """
        CREATE TABLE generation_queue (
            task_id TEXT, profile_name TEXT, task_type TEXT, status TEXT,
            flow_media_id TEXT, checkpoint_json TEXT, payload_json TEXT, updated_at TEXT
        )
        """
    )
    con.execute(
        "INSERT INTO generation_queue VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (
            "unrelated-task",
            "acctA",
            "t2v",
            "completed",
            "99999999-9999-4999-8999-999999999999",
            "{}",
            '{"prompt": "totally different", "output_file": "other.mp4"}',
            "2026-01-01T00:00:00Z",
        ),
    )
    con.commit()
    con.close()

    orphan = PoolJob(
        job_id="job-orphan",
        kind="video",
        task_type="t2v",
        status="running",
        assigned_profile="acctA",
        payload={"prompt": "my real prompt", "output_file": "mine.mp4"},
    )
    assert media_recovery.lookup_orphan_queue_handles(orphan, db_path=db) == (None, None)


# --- P1 #8: WarmBrowserPool serializes concurrent cold launches --------------


@pytest.mark.asyncio
async def test_warm_pool_serializes_concurrent_cold_launches(tmp_path: Path) -> None:
    launches = 0

    class _Ctx:
        def is_closed(self) -> bool:
            return False

    class _SlowClient:
        def __init__(self, **_kw: Any) -> None:
            self._context = _Ctx()
            self.out_dir = _kw["out_dir"]
            self.settings = _kw.get("settings")

        async def __aenter__(self) -> _SlowClient:
            nonlocal launches
            launches += 1
            await asyncio.sleep(0.05)
            return self

        async def __aexit__(self, *_exc: object) -> None:
            pass

    pool = WarmBrowserPool(
        settings=PlusSettings(warm_browser_ttl_s=60.0), client_factory=_SlowClient
    )

    async def borrow() -> Any:
        async with pool.checkout(
            "acctA",
            profile_dir=tmp_path / "p",
            headless=True,
            transport="ui_automation",
            out_dir=tmp_path,
        ) as c:
            await asyncio.sleep(0.01)
            return c

    try:
        c1, c2 = await asyncio.gather(borrow(), borrow())
        assert c1 is c2
        assert launches == 1
    finally:
        await pool.close_all()


# --- P1 #9: build_retry_payload strips foreign refs when auto-routed ---------


def test_build_retry_payload_strips_foreign_refs_when_unpinned() -> None:
    mid = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    orig = PoolJob(
        job_id="job-1",
        kind="video",
        task_type="i2v",
        status="failed",
        preferred_profile=None,
        assigned_profile="acctA",
        payload={
            "prompt": "go",
            "project_id": "proj-A",
            "start_image_ref": mid,
            "start_image_ref_local_path": "C:/tmp/a.png",
        },
    )
    cloned = _retry.build_retry_payload(orig, remap=lambda x: x, preferred_profile=None)
    assert "start_image_ref" not in cloned
    assert "project_id" not in cloned
    assert cloned["start_image"] == "C:/tmp/a.png"


def test_strip_image_refs_raises_when_missing_local_fallback() -> None:
    with pytest.raises(ValueError, match="Cannot strip cross-profile image reference"):
        _retry.strip_cross_profile_refs(
            {"refs": ["not-a-uuid-1"], "ref_meta": {}},
            kind="image",
            target_profile="acctB",
        )


# --- P1 #10: workflows respects explicit downstream preferred_profile --------


def test_materialize_payload_respects_downstream_preferred_profile(tmp_path: Path) -> None:
    img = tmp_path / "up.png"
    img.write_bytes(b"png-bytes")
    mid = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
    upstream = PoolJob(
        job_id="job-up",
        kind="image",
        task_type="t2i",
        status="succeeded",
        assigned_profile="acctA",
        payload={"project_id": "proj-A"},
        result={
            "media_id": mid,
            "display_name": "up.png",
            "project_id": "proj-A",
            "output_paths": [str(img)],
        },
    )
    downstream = PoolJob(
        job_id="job-down",
        kind="video",
        task_type="i2v",
        status="queued",
        preferred_profile="acctB",
        payload={"prompt": "anim", "start_image": "job:job-up"},
        depends_on=["job-up"],
    )
    resolved, inferred = workflows.materialize_payload(downstream, {"job-up": upstream})
    assert "start_image_ref" not in resolved
    assert resolved["start_image"] == str(img)
    assert inferred is None


# --- P2 quick wins -----------------------------------------------------------


@pytest.mark.asyncio
async def test_dependent_job_honors_skip_if_exists_false(tmp_path: Path) -> None:
    out = tmp_path / "already.png"
    out.write_bytes(b"existing")
    _, scheduler = _make_store_and_scheduler(tmp_path)
    mgr = PoolJobManager(scheduler=scheduler)
    up = await mgr.submit_job(
        kind="image",
        task_type="t2i",
        payload={"prompt": "up"},
        start_background=False,
    )
    up.status = "succeeded"
    up.assigned_profile = "acctA"
    up.result = {"output_paths": [str(out)]}
    mgr.store.save_job(up)

    down = await mgr.submit_job(
        kind="image",
        task_type="i2i",
        payload={"prompt": "down", "ref_paths": ["job:" + up.job_id], "output_file": str(out)},
        depends_on=[up.job_id],
        skip_if_exists=False,
        start_background=False,
    )
    assert down.skip_if_exists is False
    ready = await mgr._resolve_dependencies_for_run(down)  # pyright: ignore[reportPrivateUsage]
    assert ready is True


@pytest.mark.asyncio
async def test_character_list_and_show_validate_project_and_batch_upscale_flag() -> None:
    r_list = await mcp_tools.gflow_character_list(project="../bad")
    assert r_list["status"] == "error"
    r_show = await mcp_tools.gflow_character_show(project="../bad", entity_id="e1")
    assert r_show["status"] == "error"

    assert mcp_plus._is_video_batch_item({"kind": "upscale", "scale": "1080p"}) is True  # pyright: ignore[reportPrivateUsage]
    assert mcp_plus._is_video_batch_item({"kind": "upscale", "scale": "2k"}) is False  # pyright: ignore[reportPrivateUsage]


def test_media_trash_resolved_lock_profile_uses_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(media_trash_tools, "resolve_profile", lambda _p: "real-default")
    assert media_trash_tools._resolved_lock_profile(None) == "real-default"  # pyright: ignore[reportPrivateUsage]


# --- Phase 3 upgrades: shared stealth watcher + safe readonly SQLite URI ----


@pytest.mark.asyncio
async def test_taskbar_stealth_guard_shares_single_off_loop_watcher(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import threading

    from gflow_cli.plus import win_stealth

    loop_thread = threading.get_ident()
    seen_threads: list[int] = []

    monkeypatch.setattr(win_stealth, "is_stealth_enabled", lambda: True)
    monkeypatch.setattr(
        win_stealth,
        "hide_offscreen_chrome_windows",
        lambda: seen_threads.append(threading.get_ident()) or 0,
    )

    loop = asyncio.get_running_loop()
    async with win_stealth.taskbar_stealth_guard(poll_interval_s=0.05):
        watcher = win_stealth._WATCHERS[loop]  # pyright: ignore[reportPrivateUsage]
        task1 = watcher.task
        assert watcher.refcount == 1
        assert task1 is not None
        async with win_stealth.taskbar_stealth_guard(poll_interval_s=0.05):
            assert watcher.refcount == 2
            assert watcher.task is task1
            await asyncio.sleep(0.08)
        assert watcher.refcount == 1
        assert not task1.done()
    assert watcher.refcount == 0
    assert watcher.task is None
    assert task1.done()
    assert seen_threads and all(tid != loop_thread for tid in seen_threads)


def test_open_readonly_sqlite_handles_hash_and_percent_in_path(tmp_path: Path) -> None:
    from gflow_cli.plus.pool.state_store import open_readonly_sqlite

    special = tmp_path / "dir#1%20"
    special.mkdir()
    db = special / "test.db"
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE t (v INTEGER)")
    con.execute("INSERT INTO t VALUES (42)")
    con.commit()
    con.close()

    ro = open_readonly_sqlite(db, timeout=2.0)
    try:
        assert ro.execute("SELECT v FROM t").fetchone()[0] == 42
    finally:
        ro.close()


def test_win_stealth_caches_win64_ctypes_signatures() -> None:
    import ctypes
    import sys

    from gflow_cli.plus import win_stealth

    if sys.platform != "win32":
        pytest.skip("Windows-only ctypes check")
    apis1 = win_stealth._get_win32_apis()  # pyright: ignore[reportPrivateUsage]
    apis2 = win_stealth._get_win32_apis()  # pyright: ignore[reportPrivateUsage]
    assert apis1 is apis2
    user32, _kernel32 = apis1
    assert user32.GetWindowLongPtrW.restype is ctypes.c_ssize_t
    assert user32.SetWindowLongPtrW.restype is ctypes.c_ssize_t
    assert user32.GetWindow.restype is not None
