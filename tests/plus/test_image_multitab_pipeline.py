"""Tests for single-account multi-tab image pipelining and video-render piggyback images."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest

from gflow_cli.api.dto import GeneratedImage
from gflow_cli.api.image import Aspect, GenerateImageRequest
from gflow_cli.api.image import Model as ImageModel
from gflow_cli.api.transports import _mc_submit_observe as mc_obs
from gflow_cli.api.transports import migrated_composer
from gflow_cli.api.transports.ui_automation import UiAutomationTransport
from gflow_cli.plus.config import PlusSettings
from gflow_cli.plus.pool.browser_pool import WarmBrowserPool
from gflow_cli.plus.pool.manager import PoolJobManager
from gflow_cli.plus.pool.models import ExecutionOutcome
from gflow_cli.plus.pool.scheduler import AccountPoolScheduler
from gflow_cli.plus.pool.state_store import PlusStateStore
from gflow_cli.profile_store import ProfileMeta

_UUID_PROJ = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
_UUID_IMG1 = "11111111-1111-4111-8111-111111111111"
_UUID_IMG2 = "22222222-2222-4222-8222-222222222222"
_UUID_REF1 = "33333333-3333-4333-8333-333333333333"
_UUID_VID1 = "44444444-4444-4444-8444-444444444444"
_OGIZ0B_URL = "https://flow.google.com/_/batchexecute?rpcids=ogiZ0b"


def _fake_img(media_id: str, prompt: str = "shot") -> GeneratedImage:
    return GeneratedImage(
        media_name=media_id,
        workflow_id=media_id,
        seed=42,
        prompt=prompt,
        model_name_type=None,
        aspect_ratio=str(Aspect.PORTRAIT),
        fife_url=f"https://example.invalid/{media_id}.png",
        dimensions=(768, 1344),
    )


def _make_pool(
    tmp_path: Path,
    executor: Any,
    *,
    names: tuple[str, ...] = ("acc_a",),
    **overrides: Any,
) -> tuple[PoolJobManager, AccountPoolScheduler]:
    defaults: dict[str, Any] = {
        "state_db_path": tmp_path / "plus_state.db",
        "stagger_seconds": 0.0,
        "egress_min_interval_s": 0.0,
        "image_egress_min_interval_s": 0.0,
        "egress_jitter_ratio": 0.0,
        "egress_breather_every": 0,
        "egress_waf_cooldown_s": 0.0,
        "max_concurrent_per_egress": 1,
        "sticky_profile_per_egress": True,
        "sticky_project": True,
    }
    defaults.update(overrides)
    settings = PlusSettings(**defaults)
    store = PlusStateStore(tmp_path / "plus_state.db")

    async def fake_inspect(name: str, *, refresh: bool = False) -> dict[str, Any]:
        del refresh
        return {"profile": name, "authenticated": True, "credits": 5000}

    profiles = [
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
    scheduler = AccountPoolScheduler(
        store=store,
        settings=settings,
        profile_lister=lambda: profiles,
        credits_inspector=fake_inspect,
        jitter_range=lambda _spec: (0.0, 0.0),
        browser_pool=WarmBrowserPool(settings=settings),
    )
    manager = PoolJobManager(
        scheduler=scheduler,
        executor=executor,
        settings=settings,
        store=store,
    )
    return manager, scheduler


def test_default_max_inflight_images_and_health_telemetry(tmp_path: Path) -> None:
    assert PlusSettings().max_inflight_images_per_profile == 2

    async def noop(*_args: Any, **_kwargs: Any) -> ExecutionOutcome:
        return ExecutionOutcome(status="succeeded", profile="acc_a")

    _, sched = _make_pool(tmp_path, noop)
    report = sched.health_report()
    assert report["max_inflight_images_per_profile"] == 2
    assert report["profiles"][0]["inflight_images"] == 0
    assert report["profiles"][0]["inflight_videos"] == 0


@pytest.mark.asyncio
async def test_single_profile_pipelines_two_concurrent_images_with_serialized_submits(
    tmp_path: Path,
) -> None:
    """One profile pipelines 2 concurrent image renders while strictly serializing submit clicks."""
    submit_active = 0
    max_submit_active = 0
    render_active = 0
    max_render_active = 0
    two_rendering = asyncio.Event()
    release_renders = asyncio.Event()

    async def pipelined_exec(
        profile: str,
        _task_type: str,
        payload: dict[str, Any],
        *,
        on_submit_done: Callable[[], None] | None = None,
    ) -> ExecutionOutcome:
        nonlocal submit_active, max_submit_active, render_active, max_render_active
        submit_active += 1
        max_submit_active = max(max_submit_active, submit_active)
        await asyncio.sleep(0.03)
        submit_active -= 1
        if on_submit_done is not None:
            on_submit_done()

        render_active += 1
        max_render_active = max(max_render_active, render_active)
        if render_active >= 2:
            two_rendering.set()
        await asyncio.wait_for(release_renders.wait(), timeout=5.0)
        render_active -= 1
        return ExecutionOutcome(
            status="succeeded",
            profile=profile,
            media_id=f"img-{payload['prompt']}",
            project_id=_UUID_PROJ,
        )

    manager, sched = _make_pool(
        tmp_path,
        pipelined_exec,
        names=("acc_a",),
        max_inflight_images_per_profile=2,
    )
    batch = await manager.submit_batch(
        [
            {"kind": "image", "prompt": "frame_1"},
            {"kind": "image", "prompt": "frame_2"},
            {"kind": "image", "prompt": "frame_3"},
        ]
    )
    await asyncio.wait_for(two_rendering.wait(), timeout=3.0)
    # While 2 images render in flight, 3rd image waits (cap=2) and health reports inflight_images=2
    mid_health = sched.health_report()
    assert mid_health["profiles"][0]["inflight_images"] == 2
    assert mid_health["profiles"][0]["busy"] is True
    assert sched.is_busy("acc_a") is True
    assert sched.can_schedule_profile_now("acc_a", "direct", "image") is False
    assert sched.can_schedule_profile_now("acc_a", "direct", "upscale") is False

    release_renders.set()
    waited = await manager.wait_jobs(batch_id=batch["batch_id"], timeout_s=5.0)
    assert waited["done"] is True
    assert waited["counts"]["succeeded"] == 3
    assert max_submit_active == 1
    assert max_render_active == 2
    assert sched.health_report()["profiles"][0]["inflight_images"] == 0


@pytest.mark.asyncio
async def test_max_inflight_images_1_keeps_single_profile_images_serial(tmp_path: Path) -> None:
    render_active = 0
    max_render_active = 0

    async def exec_fn(
        profile: str,
        _task_type: str,
        _payload: dict[str, Any],
        *,
        on_submit_done: Callable[[], None] | None = None,
    ) -> ExecutionOutcome:
        nonlocal render_active, max_render_active
        if on_submit_done is not None:
            on_submit_done()
        render_active += 1
        max_render_active = max(max_render_active, render_active)
        await asyncio.sleep(0.04)
        render_active -= 1
        return ExecutionOutcome(status="succeeded", profile=profile, project_id=_UUID_PROJ)

    manager, _ = _make_pool(
        tmp_path,
        exec_fn,
        names=("acc_a",),
        max_inflight_images_per_profile=1,
        max_inflight_videos_per_profile=2,
    )
    batch = await manager.submit_batch(
        [{"kind": "image", "prompt": "a"}, {"kind": "image", "prompt": "b"}]
    )
    waited = await manager.wait_jobs(batch_id=batch["batch_id"], timeout_s=5.0)
    assert waited["counts"]["succeeded"] == 2
    assert max_render_active == 1


@pytest.mark.asyncio
async def test_video_render_allows_piggyback_images_without_blocking(tmp_path: Path) -> None:
    """While a video waits 60-90s to render, the same profile can run 2 images in parallel tabs."""
    video_rendering = asyncio.Event()
    release_video = asyncio.Event()
    images_finished_during_video = 0

    async def mixed_exec(
        profile: str,
        task_type: str,
        _payload: dict[str, Any],
        *,
        on_submit_done: Callable[[], None] | None = None,
    ) -> ExecutionOutcome:
        nonlocal images_finished_during_video
        await asyncio.sleep(0.02)
        if on_submit_done is not None:
            on_submit_done()
        if task_type == "t2v":
            video_rendering.set()
            await asyncio.wait_for(release_video.wait(), timeout=5.0)
            return ExecutionOutcome(
                status="succeeded", profile=profile, media_id=_UUID_VID1, project_id=_UUID_PROJ
            )
        await asyncio.sleep(0.02)
        if not release_video.is_set():
            images_finished_during_video += 1
        return ExecutionOutcome(status="succeeded", profile=profile, project_id=_UUID_PROJ)

    manager, sched = _make_pool(
        tmp_path,
        mixed_exec,
        names=("acc_a",),
        max_inflight_videos_per_profile=2,
        max_inflight_images_per_profile=2,
    )
    await sched.refresh_credits(force=True)
    v_job = await manager.submit_job(kind="video", task_type="t2v", payload={"prompt": "clip 1"})
    await asyncio.wait_for(video_rendering.wait(), timeout=3.0)

    # Video is still rendering! Profile must still accept images, while blocking upscale/extend.
    assert sched.can_schedule_profile_now("acc_a", "direct", "image") is True
    assert sched.can_schedule_profile_now("acc_a", "direct", "upscale") is False
    assert sched.can_schedule_profile_now("acc_a", "direct", "extend") is False

    img_batch = await manager.submit_batch(
        [{"kind": "image", "prompt": "kf1"}, {"kind": "image", "prompt": "kf2"}]
    )
    img_done = await manager.wait_jobs(batch_id=img_batch["batch_id"], timeout_s=5.0)
    assert img_done["done"] is True
    assert img_done["counts"]["succeeded"] == 2
    assert images_finished_during_video == 2

    release_video.set()
    vid_done = await manager.wait_jobs(job_ids=[v_job.job_id], timeout_s=5.0)
    assert vid_done["counts"]["succeeded"] == 1
    assert sched.health_report()["profiles"][0]["inflight_videos"] == 0
    assert sched.health_report()["profiles"][0]["inflight_images"] == 0


@pytest.mark.asyncio
async def test_ui_image_pipelined_opens_tab_releases_lock_and_closes_tab(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Migrated image with on_submit_done runs in ctx.new_page(), releases lock, closes tab."""
    opened_tabs: list[Any] = []
    closed_tabs: list[Any] = []

    class _FakeTab:
        def __init__(self, idx: int) -> None:
            self.idx = idx
            self.url = "about:blank"

        async def close(self) -> None:
            closed_tabs.append(self.idx)

    class _FakeContext:
        async def new_page(self) -> _FakeTab:
            tab = _FakeTab(len(opened_tabs) + 1)
            opened_tabs.append(tab)
            return tab

    class _FakeMainPage:
        url = "https://flow.google.com/fx/tools/flow"
        context = _FakeContext()

    transport = UiAutomationTransport()
    transport._setup_done = True  # pyright: ignore[reportPrivateUsage]
    transport._page = _FakeMainPage()  # type: ignore[assignment]  # pyright: ignore[reportPrivateUsage]
    transport._out_dir = tmp_path  # pyright: ignore[reportPrivateUsage]

    tab1_submitted = asyncio.Event()
    tab2_started_inside_lock = asyncio.Event()
    release_tab1 = asyncio.Event()
    submit_callbacks = 0

    async def fake_run_images(
        page: Any,
        request: GenerateImageRequest,
        *,
        project_id: str | None = None,
        out_dir: Path | None = None,
        name_resolver: Any = None,
        uploaded: Any = None,
        on_submit_done: Callable[[], None] | None = None,
        exclude_media_ids: Any = (),
    ) -> list[GeneratedImage]:
        del project_id, out_dir, name_resolver, uploaded, exclude_media_ids
        assert isinstance(page, _FakeTab)
        if page.idx == 1:
            assert on_submit_done is not None
            on_submit_done()
            tab1_submitted.set()
            await asyncio.wait_for(release_tab1.wait(), timeout=3.0)
            return [_fake_img(_UUID_IMG1, request.prompt)]
        tab2_started_inside_lock.set()
        if on_submit_done is not None:
            on_submit_done()
        if request.prompt == "boom":
            raise RuntimeError("render failed")
        return [_fake_img(_UUID_IMG2, request.prompt)]

    monkeypatch.setattr(migrated_composer, "run_images", fake_run_images)

    def _on_done() -> None:
        nonlocal submit_callbacks
        submit_callbacks += 1

    req1 = GenerateImageRequest(
        prompt="shot1", model=ImageModel.BELUGA_THINKING_MED, aspect=Aspect.PORTRAIT
    )
    req2 = GenerateImageRequest(
        prompt="boom", model=ImageModel.BELUGA_THINKING_MED, aspect=Aspect.PORTRAIT
    )

    t1 = asyncio.create_task(
        transport.generate_images(project_id=_UUID_PROJ, request=req1, on_submit_done=_on_done)
    )
    await asyncio.wait_for(tab1_submitted.wait(), timeout=2.0)

    # Lock must ALREADY be released while Tab 1 is still waiting for its reply!
    t2 = asyncio.create_task(
        transport.generate_images(project_id=_UUID_PROJ, request=req2, on_submit_done=_on_done)
    )
    await asyncio.wait_for(tab2_started_inside_lock.wait(), timeout=2.0)

    with pytest.raises(RuntimeError, match="render failed"):
        await t2

    release_tab1.set()
    res1 = await t1
    assert res1[0].media_name == _UUID_IMG1
    assert submit_callbacks == 2
    assert len(opened_tabs) == 2
    assert sorted(closed_tabs) == [1, 2]
    assert transport._deferred_park_pending is False  # pyright: ignore[reportPrivateUsage]


@pytest.mark.asyncio
async def test_submit_images_and_observe_fires_on_submit_done_and_guards_body_lost(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """on_submit_done fires on valid dispatch only, and exclude_media_ids isolates recovery."""

    class _FakeEventPage:
        def __init__(self) -> None:
            self.listeners: dict[str, list[Callable[..., Any]]] = {"request": [], "response": []}
            self.route_handler: Any = None
            self.on_click: Callable[[], Any] | None = None

        def on(self, event: str, fn: Callable[..., Any]) -> None:
            self.listeners[event].append(fn)

        def remove_listener(self, event: str, fn: Callable[..., Any]) -> None:
            if fn in self.listeners[event]:
                self.listeners[event].remove(fn)

        async def route(self, _pred: Any, handler: Callable[..., Any]) -> None:
            self.route_handler = handler

        async def unroute(self, _pred: Any, _handler: Callable[..., Any]) -> None:
            self.route_handler = None

    composer = migrated_composer.MigratedComposer()
    req = GenerateImageRequest(
        prompt="hero", model=ImageModel.BELUGA_THINKING_MED, aspect=Aspect.PORTRAIT
    )

    monkeypatch.setattr(composer, "_pre_submit_gate", AsyncMock(return_value="submit-btn"))
    monkeypatch.setattr(composer, "_await_submit_enabled", AsyncMock(return_value=None))
    monkeypatch.setattr(mc_obs, "_grid_images", AsyncMock(return_value=set()))

    # Case 1: unguarded t2i -> on_submit_done fires on valid outgoing ogiZ0b BEFORE response arrives
    page1 = _FakeEventPage()
    events: list[str] = []

    async def _click_t2i(_p: Any, _s: Any, **_kw: Any) -> None:
        fake_req = type("Req", (), {"url": _OGIZ0B_URL, "post_data": ""})()
        for fn in list(page1.listeners["request"]):
            fn(fake_req)
        events.append("after_request")
        fake_resp = type(
            "Resp",
            (),
            {
                "url": _OGIZ0B_URL,
                "status": 200,
                "text": AsyncMock(return_value="stub"),
            },
        )()
        for fn in list(page1.listeners["response"]):
            await fn(fake_resp)

    monkeypatch.setattr(composer, "_click", _click_t2i)
    monkeypatch.setattr(mc_obs, "_image_body_problem", lambda *_a, **_kw: None)
    monkeypatch.setattr(
        mc_obs,
        "ogiz0b_reply_images",
        lambda _txt, _req: [_fake_img(_UUID_IMG1, "hero")],
    )

    out1 = await composer.submit_images_and_observe(
        page1,  # type: ignore[arg-type]
        req,
        on_submit_done=lambda: events.append("submit_done"),
    )
    assert out1[0].media_name == _UUID_IMG1
    assert events == ["submit_done", "after_request"]

    # Case 2: guarded i2i aborted by guard -> on_submit_done MUST NOT fire!
    page2 = _FakeEventPage()
    fired_on_abort: list[str] = []

    async def _click_guarded_abort(_p: Any, _s: Any, **_kw: Any) -> None:
        assert page2.route_handler is not None
        fake_route = type("Route", (), {"abort": AsyncMock(), "continue_": AsyncMock()})()
        fake_req = type("Req", (), {"url": _OGIZ0B_URL, "post_data": ""})()
        await page2.route_handler(fake_route, fake_req)

    monkeypatch.setattr(composer, "_click", _click_guarded_abort)
    monkeypatch.setattr(mc_obs, "_guard_image_submit", AsyncMock(return_value="missing reference"))

    with pytest.raises(Exception, match="missing reference"):
        await composer.submit_images_and_observe(
            page2,  # type: ignore[arg-type]
            req,
            reference_ids=(_UUID_REF1,),
            on_submit_done=lambda: fired_on_abort.append("fired"),
        )
    assert fired_on_abort == []

    # Case 3: body_lost recovery receives exclude_media_ids merged into baseline
    page3 = _FakeEventPage()
    seen_baseline: list[set[str] | None] = []

    async def _click_body_lost(_p: Any, _s: Any, **_kw: Any) -> None:
        fake_resp = type(
            "Resp",
            (),
            {
                "url": "https://flow.google.com/_/batchexecute?rpcids=ogiZ0b",
                "status": 200,
                "text": AsyncMock(side_effect=RuntimeError("body evicted")),
            },
        )()
        for fn in list(page3.listeners["response"]):
            await fn(fake_resp)

    async def _fake_recover(_p: Any, _r: Any, baseline: set[str] | None) -> list[GeneratedImage]:
        seen_baseline.append(baseline)
        return [_fake_img(_UUID_IMG2, "hero")]

    monkeypatch.setattr(composer, "_click", _click_body_lost)
    monkeypatch.setattr(mc_obs, "_recover_images", _fake_recover)

    out3 = await composer.submit_images_and_observe(
        page3,  # type: ignore[arg-type]
        req,
        exclude_media_ids={_UUID_IMG1},
    )
    assert out3[0].media_name == _UUID_IMG2
    assert seen_baseline == [{_UUID_IMG1}]

    # Case 4: guarded i2i PASSES -> on_submit_done fires ONCE in guard (not on_request) before reply
    page4 = _FakeEventPage()
    guarded_events: list[str] = []

    async def _click_guarded_pass(_p: Any, _s: Any, **_kw: Any) -> None:
        assert page4.route_handler is not None
        fake_route = type("Route", (), {"abort": AsyncMock(), "continue_": AsyncMock()})()
        fake_req = type("Req", (), {"url": _OGIZ0B_URL, "post_data": ""})()
        # Request event arrives first (must NOT fire on_submit_done when guarded=True)
        for fn in list(page4.listeners["request"]):
            fn(fake_req)
        guarded_events.append("after_request")
        await page4.route_handler(fake_route, fake_req)
        guarded_events.append("after_guard")
        fake_resp = type(
            "Resp",
            (),
            {"url": _OGIZ0B_URL, "status": 200, "text": AsyncMock(return_value="stub")},
        )()
        for fn in list(page4.listeners["response"]):
            await fn(fake_resp)

    monkeypatch.setattr(composer, "_click", _click_guarded_pass)
    monkeypatch.setattr(mc_obs, "_guard_image_submit", AsyncMock(return_value=None))

    out4 = await composer.submit_images_and_observe(
        page4,  # type: ignore[arg-type]
        req,
        reference_ids=(_UUID_REF1,),
        on_submit_done=lambda: guarded_events.append("submit_done"),
    )
    assert out4[0].media_name == _UUID_IMG1
    assert guarded_events == ["after_request", "submit_done", "after_guard"]

    # Case 5: sibling tab claims an ID AFTER submit; body_lost still excludes that late claim
    page5 = _FakeEventPage()
    live_claims: set[str] = set()
    late_seen_baseline: list[set[str] | None] = []

    async def _click_late_claim_body_lost(_p: Any, _s: Any, **_kw: Any) -> None:
        live_claims.add(_UUID_IMG1)
        fake_resp = type(
            "Resp",
            (),
            {
                "url": _OGIZ0B_URL,
                "status": 200,
                "text": AsyncMock(side_effect=RuntimeError("body evicted")),
            },
        )()
        for fn in list(page5.listeners["response"]):
            await fn(fake_resp)

    async def _fake_recover_late(
        _p: Any, _r: Any, baseline: set[str] | None
    ) -> list[GeneratedImage]:
        late_seen_baseline.append(baseline)
        return [_fake_img(_UUID_IMG2, "hero")]

    monkeypatch.setattr(composer, "_click", _click_late_claim_body_lost)
    monkeypatch.setattr(mc_obs, "_recover_images", _fake_recover_late)

    out5 = await composer.submit_images_and_observe(
        page5,  # type: ignore[arg-type]
        req,
        exclude_media_ids=live_claims,
    )
    assert out5[0].media_name == _UUID_IMG2
    assert late_seen_baseline == [{_UUID_IMG1}]


@pytest.mark.asyncio
async def test_ui_image_pipelined_presubmit_error_releases_lock_without_firing_callback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Pre-submit failure closes tab and frees _generate_lock without falsely firing callback."""
    closed = False

    class _FakeTab:
        url = "about:blank"

        async def close(self) -> None:
            nonlocal closed
            closed = True

    class _FakeContext:
        async def new_page(self) -> _FakeTab:
            return _FakeTab()

    class _FakeMainPage:
        url = "https://flow.google.com/fx/tools/flow"
        context = _FakeContext()

    transport = UiAutomationTransport()
    transport._setup_done = True  # pyright: ignore[reportPrivateUsage]
    transport._page = _FakeMainPage()  # type: ignore[assignment]  # pyright: ignore[reportPrivateUsage]
    transport._out_dir = tmp_path  # pyright: ignore[reportPrivateUsage]

    async def fake_run_images_fail(*_args: Any, **_kwargs: Any) -> list[GeneratedImage]:
        raise RuntimeError("pre-submit selector drift")

    monkeypatch.setattr(migrated_composer, "run_images", fake_run_images_fail)

    fired: list[bool] = []
    req = GenerateImageRequest(
        prompt="fail", model=ImageModel.BELUGA_THINKING_MED, aspect=Aspect.PORTRAIT
    )
    with pytest.raises(RuntimeError, match="pre-submit selector drift"):
        await transport.generate_images(
            project_id=_UUID_PROJ,
            request=req,
            on_submit_done=lambda: fired.append(True),
        )

    assert fired == []
    assert closed is True
    assert transport._generate_lock.locked() is False  # pyright: ignore[reportPrivateUsage]
