"""Regression tests for Google Flow 2026-12-15 redesign and dual-model fixes."""

from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from gflow_cli.api.dto import GeneratedImage
from gflow_cli.api.image import Aspect as ImageAspect
from gflow_cli.api.image import GenerateImageRequest
from gflow_cli.api.image import Model as ImageModel
from gflow_cli.api.transports import _mc_common as mc_common
from gflow_cli.api.transports import _mc_direct_command as mc_direct
from gflow_cli.api.transports import _mc_submit_observe as mc_obs
from gflow_cli.api.transports import _mc_upload_frame as mc_upload
from gflow_cli.api.transports import migrated_composer as mc
from gflow_cli.api.video import Aspect, GenerateVideoRequest, Mode, VideoModel
from gflow_cli.auth.verification import _verify_migrated_workspace
from gflow_cli.plus.config import PlusSettings
from gflow_cli.plus.pool.browser_pool import WarmBrowserPool
from gflow_cli.plus.pool.manager import PoolJobManager
from gflow_cli.plus.pool.models import ExecutionOutcome, PoolJob
from gflow_cli.plus.pool.scheduler import AccountPoolScheduler
from gflow_cli.plus.pool.state_store import PlusStateStore
from gflow_cli.profile_store import ProfileMeta

_UUID_PROJ_A = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
_UUID_PROJ_B = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
_UUID_START = "11111111-1111-4111-8111-111111111111"
_UUID_END = "22222222-2222-4222-8222-222222222222"
_UUID_NEW_IMG = "33333333-3333-4333-8333-333333333333"
_UUID_UPLOADED = "44444444-4444-4444-8444-444444444444"


def _frame(rpcid: str, payload: Any) -> str:
    import json

    return ")]}'\n" + json.dumps([["wrb.fr", rpcid, json.dumps(payload)]]) + "\n"


@pytest.mark.asyncio
async def test_create_project_clicks_projects_tab_on_redesigned_home() -> None:
    """Redesigned Flow home opens on Quick Flows; create_project switches to Projects first."""
    clicks: list[str] = []
    handlers: list[Any] = []
    state = {"projects_tab_selected": False, "grid_visible": False}

    class _Loc:
        def __init__(self, sel: str) -> None:
            self.sel = sel
            self.first = self

        def _present(self) -> bool:
            if self.sel == mc.PROJECTS_TAB:
                return True
            if self.sel == mc.NEW_PROJECT_BUTTON:
                return state["grid_visible"]
            if self.sel == mc.PROJECTS_HOME_READY:
                return True
            return False

        async def wait_for(self, **_: Any) -> None:
            if not self._present():
                raise mc.PlaywrightTimeoutError(f"missing {self.sel}")

        async def count(self) -> int:
            return 1 if self._present() else 0

        async def is_visible(self) -> bool:
            return False

        async def get_attribute(self, name: str) -> str | None:
            if self.sel == mc.PROJECTS_TAB and name == "aria-selected":
                return "true" if state["projects_tab_selected"] else "false"
            return None

        async def click(self, **_: Any) -> None:
            clicks.append(self.sel)
            if self.sel == mc.PROJECTS_TAB:
                state["projects_tab_selected"] = True
                state["grid_visible"] = True
                return
            if self.sel == mc.NEW_PROJECT_BUTTON:
                resp = SimpleNamespace(
                    url=f"https://flow.google.com/_/batchexecute?rpcids={mc.CREATE_PROJECT_RPC}",
                    status=200,
                    text=AsyncMock(
                        return_value=_frame(mc.CREATE_PROJECT_RPC, [_UUID_PROJ_A, ["Test"]])
                    ),
                )
                for h in list(handlers):
                    await h(resp)

    class _Page:
        url = "https://flow.google.com/"

        async def goto(self, url: str, **_: Any) -> None:
            self.url = url

        def locator(self, sel: str) -> _Loc:
            return _Loc(sel)

        def on(self, ev: str, fn: Any) -> None:
            if ev == "response":
                handlers.append(fn)

        def remove_listener(self, ev: str, fn: Any) -> None:
            if ev == "response" and fn in handlers:
                handlers.remove(fn)

    info = await mc.create_project(_Page(), "Test")  # type: ignore[arg-type]
    assert info.project_id == _UUID_PROJ_A
    assert clicks == [mc.PROJECTS_TAB, mc.NEW_PROJECT_BUTTON]


@pytest.mark.asyncio
async def test_verify_migrated_workspace_accepts_projects_home_ready_selector() -> None:
    """Auth workspace oracle checks PROJECTS_HOME_READY so Quick Flows still verifies."""
    seen_selectors: list[str] = []
    page = MagicMock()
    page.url = "https://flow.google.com/"
    page.goto = AsyncMock(return_value=MagicMock(status=200))
    anchor = MagicMock()
    anchor.wait_for = AsyncMock(return_value=None)
    anchor.is_visible = AsyncMock(return_value=True)
    label = MagicMock()
    label.count = AsyncMock(return_value=1)
    label.get_attribute = AsyncMock(return_value="Google Account: Test (a@example.com)")

    def _loc(sel: str) -> MagicMock:
        seen_selectors.append(sel)
        return MagicMock(first=label if "SignOutOptions" in sel else anchor)

    page.locator.side_effect = _loc
    ctx = MagicMock(new_page=AsyncMock(return_value=page))
    status = await _verify_migrated_workspace(ctx, "test")
    assert status is not None and status.authenticated
    assert mc.PROJECTS_HOME_READY in seen_selectors


@pytest.mark.asyncio
async def test_editor_gate_unlocks_direct_command_surface_and_settings_skip_legacy_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Agent-centric composer unlocks via '/' direct command and skips legacy mode/submode."""
    composer = mc.MigratedComposer()
    selected_commands: list[str] = []

    monkeypatch.setattr(
        mc_direct,
        "is_direct_command_surface",
        AsyncMock(return_value=True),
    )

    async def fake_ensure(_page: Any, command: str) -> bool:
        selected_commands.append(command)
        return True

    monkeypatch.setattr(mc_direct, "ensure_direct_command", fake_ensure)
    # Patch imported bindings in editor gate & settings pane too
    from gflow_cli.api.transports import _mc_editor_gate as gate_mod
    from gflow_cli.api.transports import _mc_settings_pane as pane_mod

    monkeypatch.setattr(gate_mod, "is_direct_command_surface", AsyncMock(return_value=True))
    monkeypatch.setattr(gate_mod, "ensure_direct_command", fake_ensure)
    monkeypatch.setattr(pane_mod, "ensure_direct_command", fake_ensure)

    page = SimpleNamespace(url=f"https://flow.google.com/project/{_UUID_PROJ_A}")
    verdict = await composer._absent_chip_verdict(  # noqa: SLF001
        page,  # type: ignore[arg-type]
        _UUID_PROJ_A,
        MagicMock(),
        timeout_s=5.0,
        early_s=5.0,
        error=TimeoutError("hidden"),
    )
    assert verdict == "classic"
    assert selected_commands == ["videocam"]

    # Image settings activates /image and skips legacy mode="image"
    selected_axes: list[str] = []
    pane = MagicMock()
    monkeypatch.setattr(composer, "_open_pane", AsyncMock(return_value=pane))
    monkeypatch.setattr(composer, "_close_pane", AsyncMock(return_value=None))
    monkeypatch.setattr(composer, "_select_image_aspect", AsyncMock(return_value=None))
    monkeypatch.setattr(composer, "_select_image_model", AsyncMock(return_value=None))
    monkeypatch.setattr(composer, "_model_picker_visible", AsyncMock(return_value=True))
    monkeypatch.setattr(composer, "_select_model", AsyncMock(return_value=None))
    monkeypatch.setattr(composer, "_apply_duration_setting", AsyncMock(return_value=None))
    monkeypatch.setattr(pane_mod, "_read_credit_quote", AsyncMock(return_value=10))

    async def track_select(_p: Any, _pane: Any, *, axis: str, **_kw: Any) -> None:
        selected_axes.append(axis)

    monkeypatch.setattr(composer, "_select", track_select)

    img_req = GenerateImageRequest(
        prompt="studio shot", model=ImageModel.BELUGA_THINKING_MED, aspect=ImageAspect.PORTRAIT
    )
    await composer.apply_image_settings(page, img_req)  # type: ignore[arg-type]
    assert selected_commands[-1] == "image"
    assert "mode" not in selected_axes

    # Video I2V activates /animate (motion_blur) and skips legacy mode/submode
    selected_axes.clear()
    i2v_req = GenerateVideoRequest(
        prompt="pan left",
        mode=Mode.I2V,
        start_image_ref_id=_UUID_START,
        model=VideoModel.VEO_3_1_LITE,
        aspect=Aspect.PORTRAIT,
        duration=4,
    )
    await composer.apply_video_settings(page, i2v_req)  # type: ignore[arg-type]
    assert selected_commands[-1] == "motion_blur"
    assert "mode" not in selected_axes
    assert "submode" not in selected_axes

    # Video T2V activates /video (videocam)
    t2v_req = GenerateVideoRequest(
        prompt="keep subject",
        mode=Mode.T2V,
        model=VideoModel.OMNI_1_2_FLASH,
        aspect=Aspect.PORTRAIT,
        duration=8,
    )
    await composer.apply_video_settings(page, t2v_req)  # type: ignore[arg-type]
    assert selected_commands[-1] == "videocam"


@pytest.mark.asyncio
async def test_upload_via_toolbar_uses_popover_on_direct_command_surface_and_dismisses(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Direct-command composer uploads through flow-add-menu-popover-content and closes it."""
    clicks: list[str] = []
    keys: list[str] = []
    listeners: dict[str, list[Any]] = {"request": [], "response": []}
    popover_open = {"value": False}

    class _Loc:
        def __init__(self, sel: str) -> None:
            self.sel = sel
            self.first = self

        async def count(self) -> int:
            if self.sel == mc_common.TOOLBAR_ADD:
                return 0
            if self.sel in (
                mc_direct.DIRECT_COMMAND_ANCHOR,
                mc_common.READY_ANCHOR,
                mc_direct.PROMPT_BOX_ADD,
                mc_direct.POPOVER_UPLOAD_BUTTON,
            ):
                return 1
            if self.sel == f"{mc_common.OVERLAY} {mc_common.PICKER}":
                return 1 if popover_open["value"] else 0
            return 0

        async def is_visible(self) -> bool:
            if self.sel == mc_direct.PROMPT_BOX_ADD:
                return True
            if self.sel == f"{mc_common.OVERLAY} {mc_common.PICKER}":
                return popover_open["value"]
            return False

        async def wait_for(self, *, state: str = "visible", **_: Any) -> None:
            if state == "hidden":
                popover_open["value"] = False

        async def click(self, **_: Any) -> None:
            clicks.append(self.sel)
            if self.sel == mc_direct.PROMPT_BOX_ADD:
                popover_open["value"] = True

    class _FcCtx:
        def __init__(self) -> None:
            self.value: asyncio.Future[Any] = asyncio.get_running_loop().create_future()

        async def __aenter__(self) -> _FcCtx:
            class _Chooser:
                async def set_files(self, _payload: Any) -> None:
                    resp = SimpleNamespace(
                        url=f"https://flow.google.com/_/batchexecute?rpcids={mc_common.UPLOAD_RPC}",
                        status=200,
                        text=AsyncMock(return_value=_frame(mc_common.UPLOAD_RPC, [_UUID_UPLOADED])),
                    )
                    for fn in list(listeners["response"]):
                        await fn(resp)

            self.value.set_result(_Chooser())
            return self

        async def __aexit__(self, *_a: Any) -> None:
            return None

    class _Keyboard:
        async def press(self, key: str) -> None:
            keys.append(key)
            if key == "Escape":
                popover_open["value"] = False

    class _Page:
        url = f"https://flow.google.com/project/{_UUID_PROJ_A}"
        keyboard = _Keyboard()

        def locator(self, sel: str) -> _Loc:
            return _Loc(sel)

        def expect_file_chooser(self, **_: Any) -> _FcCtx:
            return _FcCtx()

        def on(self, ev: str, fn: Any) -> None:
            listeners[ev].append(fn)

        def remove_listener(self, ev: str, fn: Any) -> None:
            if fn in listeners[ev]:
                listeners[ev].remove(fn)

    img_path = tmp_path / "ref.png"
    img_path.write_bytes(b"png")
    monkeypatch.setattr(mc_upload.Path, "read_bytes", lambda _s: b"png", raising=False)

    composer = mc.MigratedComposer()
    media_id, _ = await composer._upload_via_toolbar(  # noqa: SLF001
        _Page(),  # type: ignore[arg-type]
        _UUID_PROJ_A,
        img_path,
    )
    assert media_id == _UUID_UPLOADED
    assert mc_direct.PROMPT_BOX_ADD in clicks
    assert mc_direct.POPOVER_UPLOAD_BUTTON in clicks
    assert "Escape" in keys


def test_direct_command_wire_guards_and_veo_lite_4s_fl_interpolation_keys() -> None:
    """bOKtO bypasses video payload checks, SubmitWatch spots WebChannel, and *_4s_fl passes."""
    assert (
        mc_common._submit_body_problem(  # noqa: SLF001
            mc_common.DIRECT_COMMAND_SUBMIT_RPC,
            '["only-record-id"]',
            expect_media_id=_UUID_START,
            expect_end_media_id=_UUID_END,
            expect_reference_ids=(),
        )
        is None
    )

    listeners: list[Any] = []
    fake_page = SimpleNamespace(
        on=lambda _ev, fn: listeners.append(fn),
        remove_listener=lambda _ev, fn: listeners.remove(fn) if fn in listeners else None,
    )
    with mc_common.SubmitWatch(fake_page) as watch:
        listeners[0](
            SimpleNamespace(
                url="https://flow.google.com/flowCreationAgent/streamCreationAgentChat/bind",
                post_data="",
            )
        )
        assert watch.seen() is True

    # Interpolation keys: Omni 1.2 + Veo 3.1 Lite 4s _fl variants accepted; plain 4s rejected
    for valid_key in (
        "veo_3_1_i2v_s_lite_4s_fl",
        "veo_3_1_i2v_s_lite_4s_fl_low_priority",
        "macaron_cookie_i2v_fl_8s",
        "macaron_cookie_i2v_fl_8s_360p",
    ):
        body = f'["{valid_key}", "{_UUID_START}", "{_UUID_END}"]'
        assert (
            mc_common._interpolation_body_problem(  # noqa: SLF001
                body, mc_common.INTERPOLATION_SUBMIT_RPC, _UUID_START, _UUID_END
            )
            is None
        )

    bad_body = f'["veo_3_1_i2v_s_lite_4s", "{_UUID_START}", "{_UUID_END}"]'
    err = mc_common._interpolation_body_problem(  # noqa: SLF001
        bad_body, mc_common.INTERPOLATION_SUBMIT_RPC, _UUID_START, _UUID_END
    )
    assert err is not None and "expected an interpolation model key" in err


@pytest.mark.asyncio
async def test_submit_images_wakes_async_grid_immediately_on_bokto_or_ifxmud(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Direct-command bOKtO / iFxMud responses wake the async grid watcher immediately."""
    monkeypatch.setattr(mc_obs, "IMAGE_REPLY_BUDGET_S", 2.0)
    monkeypatch.setattr(mc_obs, "IMAGE_RECOVERY_SETTLE_S", 0.01)
    monkeypatch.setattr(mc_obs, "ASYNC_IMAGE_GRID_GRACE_S", 10.0)
    monkeypatch.setattr(mc_obs, "ASYNC_IMAGE_GRID_POLL_S", 0.02)

    composer = mc.MigratedComposer()
    req = GenerateImageRequest(
        prompt="desk lamp", model=ImageModel.BELUGA_THINKING_MED, aspect=ImageAspect.PORTRAIT
    )
    listeners: dict[str, list[Any]] = {"request": [], "response": []}
    grid_state: dict[str, str] = {}

    class _Page:
        url = f"https://flow.google.com/project/{_UUID_PROJ_A}"

        def on(self, ev: str, fn: Any) -> None:
            listeners[ev].append(fn)

        def remove_listener(self, ev: str, fn: Any) -> None:
            if fn in listeners[ev]:
                listeners[ev].remove(fn)

    monkeypatch.setattr(composer, "_pre_submit_gate", AsyncMock(return_value="submit-btn"))
    monkeypatch.setattr(composer, "_await_submit_enabled", AsyncMock(return_value=None))
    monkeypatch.setattr(mc_obs, "_grid_images", AsyncMock(side_effect=lambda _p: dict(grid_state)))
    from gflow_cli.api.transports import agent_only_composer as agent

    monkeypatch.setattr(agent, "_natural_size", AsyncMock(return_value=(768, 1344)))

    async def _click(_p: Any, _s: Any, **_kw: Any) -> None:
        resp = SimpleNamespace(
            url=f"https://flow.google.com/_/batchexecute?rpcids={mc_common.DIRECT_COMMAND_SUBMIT_RPC}",
            status=200,
            text=AsyncMock(return_value=")]}'\n[]"),
        )
        for fn in list(listeners["response"]):
            await fn(resp)
        grid_state[_UUID_NEW_IMG] = "https://flow.google.com/asb/tok=w512"

    monkeypatch.setattr(composer, "_click", _click)
    images = await composer.submit_images_and_observe(_Page(), req)  # type: ignore[arg-type]
    assert len(images) == 1
    assert isinstance(images[0], GeneratedImage)
    assert images[0].media_name == _UUID_NEW_IMG


def test_prepare_execution_payload_strips_preferred_project_id_on_failover(tmp_path: Path) -> None:
    """Failover from preferred_profile strips its private project_id and uses target's sticky id."""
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
            name=name,
            profile_dir=tmp_path / f"p_{name}",
            cookies_present=True,
            last_used_at=None,
            is_default=(name == "acc_a"),
            google_account=f"{name}@example.com",
        )
        for name in ("acc_a", "acc_b")
    ]
    sched = AccountPoolScheduler(
        store=store,
        settings=settings,
        profile_lister=lambda: profiles,
        credits_inspector=fake_inspect,
        jitter_range=lambda _spec: (0.0, 0.0),
        browser_pool=WarmBrowserPool(settings=settings),
    )
    sched.set_sticky_project("acc_b", _UUID_PROJ_B)

    async def noop_exec(*_a: Any, **_kw: Any) -> ExecutionOutcome:
        return ExecutionOutcome(status="succeeded", profile="acc_b")

    manager = PoolJobManager(scheduler=sched, executor=noop_exec, settings=settings, store=store)
    job = PoolJob(
        job_id="job-failover-404",
        batch_id=None,
        label=None,
        kind="image",
        task_type="i2i",
        status="queued",
        preferred_profile="acc_a",
        payload={
            "prompt": "product photo",
            "ref_paths": [str(tmp_path / "local.jpg")],
            "project_id": _UUID_PROJ_A,
        },
    )

    # On preferred profile, caller's project_id is preserved
    same_payload = manager._prepare_execution_payload(job, "acc_a")  # noqa: SLF001
    assert same_payload["project_id"] == _UUID_PROJ_A
    assert not same_payload.get("_sticky_project_injected")

    # On failover to acc_b, acc_a's private project_id is stripped and acc_b's sticky id is used
    failover_payload = manager._prepare_execution_payload(job, "acc_b")  # noqa: SLF001
    assert failover_payload["project_id"] == _UUID_PROJ_B
    assert failover_payload.get("_sticky_project_injected") is True
