"""Regression tests for production video/image failures uncovered in W52."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest

from gflow_cli.api.dto import GeneratedImage
from gflow_cli.api.image import Aspect, GenerateImageRequest
from gflow_cli.api.image import Model as ImageModel
from gflow_cli.api.transports import _mc_common as mc_common
from gflow_cli.api.transports import _mc_media as mc_media
from gflow_cli.api.transports import _mc_submit_observe as mc_obs
from gflow_cli.api.transports import _mc_upload_frame as mc_upload
from gflow_cli.api.transports import migrated_composer, migrated_recover
from gflow_cli.api.transports.batchexecute import GenerationRecord
from gflow_cli.errors import (
    CONTENT_SAFETY_REASONS,
    CreditCapExceededError,
    MediaDownloadError,
    MediaUploadRejectedError,
    WafRejectionError,
)
from gflow_cli.plus import mcp_plus
from gflow_cli.plus.config import PlusSettings
from gflow_cli.plus.pool.browser_pool import WarmBrowserPool
from gflow_cli.plus.pool.manager import PoolJobManager
from gflow_cli.plus.pool.models import ExecutionOutcome, PoolJob
from gflow_cli.plus.pool.scheduler import AccountPoolScheduler, classify_failover
from gflow_cli.plus.pool.state_store import PlusStateStore
from gflow_cli.profile_store import ProfileMeta
from gflow_cli.services.mentions import parse_mentions
from gflow_cli.worker.codec import decode_payload
from gflow_cli.worker.daemon import FlowWorker

_UUID_PROJ = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
_UUID_IMG1 = "11111111-1111-4111-8111-111111111111"
_UUID_IMG_OTHER = "22222222-2222-4222-8222-222222222222"
_UUID_WF1 = "33333333-3333-4333-8333-333333333333"
_UUID_MED1 = "44444444-4444-4444-8444-444444444444"


def _make_manager(tmp_path: Path) -> PoolJobManager:
    settings = PlusSettings(
        state_db_path=tmp_path / "plus_state.db",
        stagger_seconds=0.0,
        egress_min_interval_s=0.0,
        image_egress_min_interval_s=0.0,
        egress_jitter_ratio=0.0,
        egress_breather_every=0,
        sticky_project=True,
    )
    store = PlusStateStore(tmp_path / "plus_state.db")

    async def fake_inspect(name: str, *, refresh: bool = False) -> dict[str, Any]:
        del refresh
        return {"profile": name, "authenticated": True, "credits": 5000}

    profiles = [
        ProfileMeta(
            name="acc_a",
            profile_dir=tmp_path / "p_acc_a",
            cookies_present=True,
            last_used_at=None,
            is_default=True,
            google_account="acc_a@example.com",
        )
    ]
    sched = AccountPoolScheduler(
        store=store,
        settings=settings,
        profile_lister=lambda: profiles,
        credits_inspector=fake_inspect,
        jitter_range=lambda _spec: (0.0, 0.0),
        browser_pool=WarmBrowserPool(settings=settings),
    )

    async def noop_exec(*_args: Any, **_kwargs: Any) -> ExecutionOutcome:
        return ExecutionOutcome(status="succeeded", profile="acc_a")

    return PoolJobManager(scheduler=sched, executor=noop_exec, settings=settings, store=store)


class _FakeEventPage:
    def __init__(self) -> None:
        self.url = f"https://flow.google.com/project/{_UUID_PROJ}"
        self.listeners: dict[str, list[Any]] = {"request": [], "response": []}

    def on(self, event: str, fn: Any) -> None:
        self.listeners[event].append(fn)

    def remove_listener(self, event: str, fn: Any) -> None:
        if fn in self.listeners[event]:
            self.listeners[event].remove(fn)

    async def route(self, _pred: Any, _handler: Any) -> None:
        return None

    async def unroute(self, _pred: Any, _handler: Any) -> None:
        return None


def _batchexecute_rpc_error_frame(rpcid: str, code: int, reason: str) -> str:
    payload = [["wrb.fr", rpcid, None, None, None, [code, reason], "generic"]]
    return ")]}'\n" + json.dumps(payload) + "\n"


@pytest.mark.asyncio
async def test_submit_images_and_observe_recovers_async_grid_without_ogiz0b(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Async cohort images omit ogiZ0b and settle in the grid via jwpduf/asb."""
    monkeypatch.setattr(mc_common, "IMAGE_REPLY_BUDGET_S", 2.0)
    monkeypatch.setattr(mc_common, "IMAGE_RECOVERY_SETTLE_S", 0.01)
    if hasattr(mc_common, "ASYNC_IMAGE_GRID_GRACE_S"):
        monkeypatch.setattr(mc_common, "ASYNC_IMAGE_GRID_GRACE_S", 0.05)
    if hasattr(mc_common, "ASYNC_IMAGE_GRID_POLL_S"):
        monkeypatch.setattr(mc_common, "ASYNC_IMAGE_GRID_POLL_S", 0.02)
    if hasattr(mc_obs, "IMAGE_REPLY_BUDGET_S"):
        monkeypatch.setattr(mc_obs, "IMAGE_REPLY_BUDGET_S", 2.0)
    if hasattr(mc_obs, "IMAGE_RECOVERY_SETTLE_S"):
        monkeypatch.setattr(mc_obs, "IMAGE_RECOVERY_SETTLE_S", 0.01)
    if hasattr(mc_obs, "ASYNC_IMAGE_GRID_GRACE_S"):
        monkeypatch.setattr(mc_obs, "ASYNC_IMAGE_GRID_GRACE_S", 0.05)
    if hasattr(mc_obs, "ASYNC_IMAGE_GRID_POLL_S"):
        monkeypatch.setattr(mc_obs, "ASYNC_IMAGE_GRID_POLL_S", 0.02)

    composer = migrated_composer.MigratedComposer()
    req = GenerateImageRequest(
        prompt="product shot", model=ImageModel.BELUGA_THINKING_MED, aspect=Aspect.PORTRAIT
    )
    page = _FakeEventPage()
    grid_state: dict[str, str] = {_UUID_IMG_OTHER: "https://flow.google.com/asb/other"}

    async def fake_grid(_p: Any) -> dict[str, str]:
        return dict(grid_state)

    monkeypatch.setattr(composer, "_pre_submit_gate", AsyncMock(return_value="submit-btn"))
    monkeypatch.setattr(composer, "_await_submit_enabled", AsyncMock(return_value=None))
    monkeypatch.setattr(mc_obs, "_grid_images", fake_grid)
    monkeypatch.setattr(mc_common, "_grid_images", fake_grid)

    from gflow_cli.api.transports import agent_only_composer as agent

    monkeypatch.setattr(agent, "_natural_size", AsyncMock(return_value=(768, 1344)))

    submit_done_calls: list[str] = []

    async def _click_async(_p: Any, _s: Any, **_kw: Any) -> None:
        resp_poll = type(
            "Resp",
            (),
            {
                "url": "https://flow.google.com/_/batchexecute?rpcids=jwpduf",
                "status": 200,
                "text": AsyncMock(return_value=")]}'\n[]"),
            },
        )()
        for fn in list(page.listeners["response"]):
            await fn(resp_poll)
        grid_state[_UUID_IMG1] = "https://flow.google.com/asb/token123=w512"

    monkeypatch.setattr(composer, "_click", _click_async)

    images = await composer.submit_images_and_observe(
        page,  # type: ignore[arg-type]
        req,
        exclude_media_ids={_UUID_IMG_OTHER},
        on_submit_done=lambda: submit_done_calls.append("early"),
    )
    assert len(images) == 1
    assert isinstance(images[0], GeneratedImage)
    assert images[0].media_name == _UUID_IMG1
    assert images[0].fife_url.endswith("=s0")
    assert submit_done_calls == []


@pytest.mark.asyncio
async def test_submit_images_and_observe_fails_fast_on_non_ogiz0b_waf(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Async image submit WAF refusal on another rpcid must raise WafRejectionError immediately."""
    monkeypatch.setattr(mc_obs, "IMAGE_REPLY_BUDGET_S", 2.0)
    composer = migrated_composer.MigratedComposer()
    req = GenerateImageRequest(
        prompt="product shot", model=ImageModel.BELUGA_THINKING_MED, aspect=Aspect.PORTRAIT
    )
    page = _FakeEventPage()

    monkeypatch.setattr(composer, "_pre_submit_gate", AsyncMock(return_value="submit-btn"))
    monkeypatch.setattr(composer, "_await_submit_enabled", AsyncMock(return_value=None))
    monkeypatch.setattr(mc_obs, "_grid_images", AsyncMock(return_value=set()))

    waf_text = _batchexecute_rpc_error_frame("newImg1", 7, "PUBLIC_ERROR_UNUSUAL_ACTIVITY")

    async def _click_waf(_p: Any, _s: Any, **_kw: Any) -> None:
        resp_waf = type(
            "Resp",
            (),
            {
                "url": "https://flow.google.com/_/batchexecute?rpcids=newImg1",
                "status": 200,
                "text": AsyncMock(return_value=waf_text),
            },
        )()
        for fn in list(page.listeners["response"]):
            await fn(resp_waf)

    monkeypatch.setattr(composer, "_click", _click_waf)

    with pytest.raises(WafRejectionError):
        await composer.submit_images_and_observe(page, req)  # type: ignore[arg-type]


def test_credit_cap_exceeded_never_fails_over_or_cools_down_account() -> None:
    settings = PlusSettings()
    cap_decision = classify_failover(
        ExecutionOutcome(
            status="failed",
            profile="acc_a",
            error_type=CreditCapExceededError.problem_type,
            error_detail="Flow quoted 12 credits, exceeding the maximum of 0.",
            charged="no",
        ),
        settings,
    )
    assert cap_decision.retry_other_profile is False
    assert cap_decision.cooldown_s == 0.0
    assert cap_decision.cooldown_reason is None

    insuff_decision = classify_failover(
        ExecutionOutcome(
            status="failed",
            profile="acc_a",
            error_type="https://gflow-cli.dev/errors/insufficient-credits",
            error_detail="Account has insufficient credits.",
            charged="no",
        ),
        settings,
    )
    assert insuff_decision.retry_other_profile is True
    assert insuff_decision.cooldown_reason == "insufficient_credits"


def test_parse_mentions_treats_space_after_at_as_literal_and_sticky_project_isolated(
    tmp_path: Path,
) -> None:
    assert parse_mentions("with factory '@ tonivent' imprint") == []
    assert parse_mentions("hello @ world") == []
    assert len(parse_mentions("Hello @Zoro walks")) == 1
    assert parse_mentions("Hello @Captain Zoro walks")[0].candidate_text == "Captain Zoro walks"
    assert parse_mentions("@@@Zoro")[0].start_idx == 2

    manager = _make_manager(tmp_path)
    manager.scheduler.set_sticky_project("acc_a", _UUID_PROJ)

    auto_job = PoolJob(
        job_id="job-auto",
        batch_id=None,
        label=None,
        kind="video",
        task_type="t2v",
        status="queued",
        payload={"prompt": "Keep '@tonivent' badge sharp"},
    )
    prepared_auto = manager._prepare_execution_payload(auto_job, "acc_a")  # noqa: SLF001
    assert prepared_auto["project_id"] == _UUID_PROJ
    assert prepared_auto.get("_sticky_project_injected") is True
    # Must still decode cleanly under worker codec without QueueSchemaError
    decoded = decode_payload("t2v", prepared_auto)
    assert decoded.fields.get("_sticky_project_injected") is True

    explicit_job = PoolJob(
        job_id="job-explicit",
        batch_id=None,
        label=None,
        kind="video",
        task_type="t2v",
        status="queued",
        payload={"prompt": "Hello @Zoro", "project_id": _UUID_PROJ},
    )
    prepared_explicit = manager._prepare_execution_payload(explicit_job, "acc_a")  # noqa: SLF001
    assert prepared_explicit["project_id"] == _UUID_PROJ
    assert not prepared_explicit.get("_sticky_project_injected")


@pytest.mark.asyncio
async def test_clip_bytes_retries_once_after_transient_read_clip_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(mc_media, "_CLIP_READ_RETRY_DELAY_S", 0.0, raising=False)
    calls = 0

    async def flaky_read_clip(
        _page: Any, *, project_id: str, media_id: str, workflow_id: str | None = None
    ) -> tuple[str, bytes]:
        nonlocal calls
        del project_id, media_id, workflow_id
        calls += 1
        if calls == 1:
            raise migrated_recover.WireFormatError(detail="slow as29s")
        return _UUID_WF1, b"\x00\x00\x00\x18ftypmp42"

    monkeypatch.setattr(migrated_recover, "read_clip", flaky_read_clip)
    rec = GenerationRecord(
        workflow_id=_UUID_WF1,
        media_id=_UUID_MED1,
        project_id=_UUID_PROJ,
        status=2,
        video_url="",
    )
    data = await migrated_composer.MigratedComposer.clip_bytes(object(), rec)  # type: ignore[arg-type]
    assert data.startswith(b"\x00\x00\x00\x18ftyp")
    assert calls == 2

    async def always_fail(
        _page: Any, *, project_id: str, media_id: str, workflow_id: str | None = None
    ) -> tuple[str, bytes]:
        del project_id, media_id, workflow_id
        raise migrated_recover.WireFormatError(detail="still missing")

    monkeypatch.setattr(migrated_recover, "read_clip", always_fail)
    with pytest.raises(MediaDownloadError, match="could not be read from its own route"):
        await migrated_composer.MigratedComposer.clip_bytes(object(), rec)  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_await_terminal_recovers_from_listing_on_silence_or_timeout() -> None:
    loop = asyncio.get_running_loop()
    terminal: asyncio.Future[GenerationRecord] = loop.create_future()
    done_no_url: asyncio.Future[GenerationRecord] = loop.create_future()
    finished = GenerationRecord(
        workflow_id=_UUID_WF1,
        media_id=_UUID_MED1,
        project_id=_UUID_PROJ,
        status=3,
        video_url="https://flow-content.google/video/clip.mp4",
    )
    rescue_calls = 0

    async def fake_rescue() -> GenerationRecord | None:
        nonlocal rescue_calls
        rescue_calls += 1
        return finished

    res = await migrated_composer.MigratedComposer._await_terminal(  # noqa: SLF001
        terminal,
        done_no_url,
        deadline=asyncio.get_running_loop().time() + 10.0,
        workflow_id=_UUID_WF1,
        on_silence=fake_rescue,
        silence_s=0.05,
    )
    assert res == finished
    assert rescue_calls == 1


@pytest.mark.asyncio
async def test_upload_maseq_waf_and_safety_reasons_and_wait_jobs_bool_coercion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert "PUBLIC_ERROR_PROMINENT_PEOPLE_FILTER_FAILED" in CONTENT_SAFETY_REASONS
    assert "PUBLIC_ERROR_SEXUAL" in CONTENT_SAFETY_REASONS

    # maseQ 200 carrying WAF refusal raises WafRejectionError instead of plain "without a media id"
    class _UploadPage:
        url = f"https://flow.google.com/project/{_UUID_PROJ}"

        def __init__(self, reply_text: str) -> None:
            self._reply_text = reply_text
            self._listeners: dict[str, list[Any]] = {"request": [], "response": []}

        def on(self, ev: str, fn: Any) -> None:
            self._listeners[ev].append(fn)

        def remove_listener(self, ev: str, fn: Any) -> None:
            if fn in self._listeners[ev]:
                self._listeners[ev].remove(fn)

        class _FcCtx:
            def __init__(self, p: _UploadPage) -> None:
                self._p = p
                self.value: asyncio.Future[Any] = asyncio.get_running_loop().create_future()

            async def __aenter__(self) -> _UploadPage._FcCtx:
                p = self._p

                class _Chooser:
                    async def set_files(self, _payload: Any) -> None:
                        resp = type(
                            "Resp",
                            (),
                            {
                                "url": "https://flow.google.com/_/batchexecute?rpcids=maseQ",
                                "status": 200,
                                "text": AsyncMock(return_value=p._reply_text),
                            },
                        )()
                        for fn in list(p._listeners["response"]):
                            await fn(resp)

                self.value.set_result(_Chooser())
                return self

            async def __aexit__(self, *_a: Any) -> None:
                return None

        def expect_file_chooser(self, **_kw: Any) -> _FcCtx:
            return self._FcCtx(self)

        class _Loc:
            def __init__(self) -> None:
                self.first = self

            async def count(self) -> int:
                return 1

            async def wait_for(self, **_kw: Any) -> None:
                return None

            async def click(self, **_kw: Any) -> None:
                return None

        def locator(self, sel: str) -> _Loc:
            loc = self._Loc()
            if "dialog" in sel:
                loc.count = AsyncMock(return_value=0)  # type: ignore[method-assign]
            return loc

    composer = migrated_composer.MigratedComposer()
    monkeypatch.setattr(mc_upload.Path, "read_bytes", lambda _self: b"png", raising=False)
    img_path = tmp_path / "ref.png"
    img_path.write_bytes(b"png")

    waf_reply = _batchexecute_rpc_error_frame("maseQ", 7, "PUBLIC_ERROR_UNUSUAL_ACTIVITY")
    with pytest.raises(WafRejectionError):
        await composer._upload_via_toolbar(  # noqa: SLF001
            _UploadPage(waf_reply),
            _UUID_PROJ,
            img_path,  # type: ignore[arg-type]
        )

    empty_reply = ")]}'\n[]"
    with pytest.raises(MediaUploadRejectedError, match="answered 200 without a media id"):
        await composer._upload_via_toolbar(  # noqa: SLF001
            _UploadPage(empty_reply),
            _UUID_PROJ,
            img_path,  # type: ignore[arg-type]
        )

    # gflow_plus_wait_jobs accepts bool include_jobs=True / False
    manager = _make_manager(tmp_path)
    monkeypatch.setattr(mcp_plus, "_pool", lambda: manager)
    job = PoolJob(
        job_id="j-wait",
        batch_id="b-wait",
        label="x",
        kind="image",
        task_type="t2i",
        status="succeeded",
        payload={"prompt": "ok"},
    )
    manager.store.create_jobs([job])
    res_true = await mcp_plus.gflow_plus_wait_jobs(
        batch_id="b-wait",
        timeout_seconds=0.1,
        include_jobs=True,  # type: ignore[arg-type]
    )
    assert len(res_true["jobs"]) == 1
    res_false = await mcp_plus.gflow_plus_wait_jobs(
        batch_id="b-wait",
        timeout_seconds=0.1,
        include_jobs=False,  # type: ignore[arg-type]
    )
    assert res_false["jobs"] == []


@pytest.mark.asyncio
async def test_worker_passes_none_project_id_to_resolve_and_apply_when_sticky_injected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FlowWorker must not pass auto-injected sticky project_id to resolve_and_apply."""
    from contextlib import asynccontextmanager

    from gflow_cli.api.video import VideoResult, VideoStatus
    from gflow_cli.data.repository import DataRepository
    from gflow_cli.services import mentions as mentions_svc

    seen_mention_projects: list[str | None] = []

    async def fake_resolve_and_apply(
        _client: Any, req: Any, *, path: str, project_id: str | None, **_kw: Any
    ) -> Any:
        del path
        seen_mention_projects.append(project_id)
        return req

    monkeypatch.setattr(mentions_svc, "resolve_and_apply", fake_resolve_and_apply)

    class _FakeClient:
        async def generate_video(self, **_kw: Any) -> VideoResult:
            return VideoResult(
                status=VideoStatus(media_id=_UUID_MED1, status="MEDIA_GENERATION_STATUS_SUCCEEDED"),
                local_path=tmp_path / "out.mp4",
                project_id=_UUID_PROJ,
                flow_operation_id=_UUID_WF1,
                workflow_id=_UUID_WF1,
            )

    @asynccontextmanager
    async def _fake_open(**_kw: Any) -> AsyncIterator[Any]:
        yield _FakeClient()

    (tmp_path / "out.mp4").write_bytes(b"\x00\x00\x00\x18ftypmp42")
    db_path = tmp_path / "gflow.db"
    worker = FlowWorker(profile_name="acc_a", db_path=str(db_path), client_opener=_fake_open)
    try:
        DataRepository(worker.db).upsert_profile("acc_a", tmp_path / "profile_acc_a")
        worker.repo.enqueue_task(
            task_id="t-sticky",
            profile_name="acc_a",
            task_type="t2v",
            payload={
                "prompt": "Keep '@tonivent' badge",
                "project_id": _UUID_PROJ,
                "_sticky_project_injected": True,
            },
        )
        worker.repo.enqueue_task(
            task_id="t-explicit",
            profile_name="acc_a",
            task_type="t2v",
            payload={"prompt": "Hello @Zoro", "project_id": _UUID_PROJ},
        )
        t1 = worker.repo.claim_task("t-sticky", "c1")
        t2 = worker.repo.claim_task("t-explicit", "c2")
        assert t1 is not None and t2 is not None
        await worker.process_task(t1)
        await worker.process_task(t2)
    finally:
        worker.close()

    assert seen_mention_projects == [None, _UUID_PROJ]
