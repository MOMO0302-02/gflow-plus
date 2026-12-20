"""Regression tests for Phase 2 audit fixes across src/gflow_cli/api/."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from playwright.async_api import Error as PlaywrightError

from gflow_cli.api import flow_wire
from gflow_cli.api._retry import parse_retry_after
from gflow_cli.api.client import FlowApiClient
from gflow_cli.api.dto import GeneratedImage
from gflow_cli.api.image import AgentInstruction, GenerateImageRequest
from gflow_cli.api.transports import (
    _mc_direct_command,
    _mc_submit_observe,
    _ui_capture,
    batchexecute,
    migrated_composer,
    migrated_upscale,
    migrated_video_upscale,
)
from gflow_cli.api.transports._common import extract_project_id
from gflow_cli.api.transports.drivers import agentic as agentic_mod
from gflow_cli.errors import (
    CreditCapExceededError,
    NetworkError,
    RateLimitError,
    TransportTimeoutError,
    WireFormatError,
)


class TestRetryAfterAndFlowWire:
    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("-5", 0.0),
            ("0", 0.0),
            ("nan", None),
            ("NaN", None),
            ("120", 60.0),
            ("12.5", 12.5),
            ("not-a-number", None),
        ],
    )
    def test_parse_retry_after_clamps_and_rejects_nan(
        self, raw: str, expected: float | None
    ) -> None:
        assert parse_retry_after({"retry-after": raw}) == expected

    def test_flow_wire_profile_lock_scoped_per_event_loop(self) -> None:
        flow_wire.reset_state()
        profile = Path("D:/tmp/fake-profile-lock-test")

        async def _get_lock() -> asyncio.Lock:
            return flow_wire._profile_lock(profile)

        lock1 = asyncio.run(_get_lock())
        lock2 = asyncio.run(_get_lock())
        assert lock1 is not lock2
        flow_wire.reset_state()

    def test_flow_wire_pgcyoe_429_does_not_poison_credits_throttle(self) -> None:
        flow_wire.reset_state()
        profile = Path("D:/tmp/fake-profile-pgcyoe")
        resp = httpx.Response(429, headers={"retry-after": "-5"})
        with pytest.raises(RateLimitError) as exc_info:
            flow_wire._check(resp, profile, rpcid="pGCYOe")
        assert exc_info.value.route == "media_trash_wire"
        assert exc_info.value.retry_after == 60.0
        assert profile not in flow_wire._throttled
        flow_wire.reset_state()

    def test_flow_wire_nzlxg_negative_retry_after_uses_default_window(self) -> None:
        flow_wire.reset_state()
        profile = Path("D:/tmp/fake-profile-nzlxg")
        resp = httpx.Response(429, headers={"retry-after": "-10"})
        with pytest.raises(RateLimitError) as exc_info:
            flow_wire._check(resp, profile, rpcid="nzlxg")
        assert exc_info.value.route == "credits_wire"
        assert exc_info.value.retry_after == 60.0
        assert profile in flow_wire._throttled
        flow_wire.reset_state()


class TestClientAndCoreSurfaces:
    @pytest.mark.asyncio
    async def test_client_aexit_runs_transport_teardown_on_cancel(self) -> None:
        client = FlowApiClient(Path("D:/tmp/fake-client-profile"))
        transport = MagicMock()
        transport.teardown = AsyncMock()
        client.transport = transport
        client._owns_transport = True
        client._close_browser_resources = AsyncMock(side_effect=asyncio.CancelledError())

        with pytest.raises(asyncio.CancelledError):
            await client.__aexit__(None, None, None)

        transport.teardown.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_character_missing_workflow_ids_raises_charged_wire_error(self) -> None:
        client = FlowApiClient(Path("D:/tmp/fake-char-profile"))
        transport = MagicMock()
        transport.generate_character_images = AsyncMock(
            return_value=(
                [],
                [{"parentEntityId": "22222222-2222-2222-2222-222222222222", "metadata": {}}],
            )
        )
        client.transport = transport
        req = MagicMock()

        with pytest.raises(WireFormatError) as exc_info:
            await client._generate_character_image_impl(
                project_id="11111111-1111-1111-1111-111111111111",
                entity_id="22222222-2222-2222-2222-222222222222",
                req=req,
            )

        assert exc_info.value.charged == "yes"
        assert exc_info.value.retryable is False
        assert exc_info.value.next_action == "reconcile"

    @pytest.mark.asyncio
    async def test_download_image_body_error_is_non_retryable_charged(self, tmp_path: Path) -> None:
        client = FlowApiClient(tmp_path)
        fake_resp = MagicMock()
        fake_resp.url = "https://flow-content.google/img.png"
        fake_resp.status = 200
        fake_resp.body = AsyncMock(side_effect=PlaywrightError("Target closed"))

        async def _fake_retry(_attempt: Any, *, route: str, billed: bool = False) -> Any:
            del route, billed
            return fake_resp

        client._run_with_retry = _fake_retry  # type: ignore[method-assign]
        image = GeneratedImage(
            media_name="m1",
            workflow_id="w1",
            seed=1,
            prompt="test",
            model_name_type=None,
            aspect_ratio="IMAGE_ASPECT_RATIO_SQUARE",
            fife_url="https://flow-content.google/img.png",
            dimensions=(1024, 1024),
        )
        with pytest.raises(NetworkError) as exc_info:
            await client.download_image(image, tmp_path / "out.png")

        assert exc_info.value.retryable is False
        assert exc_info.value.charged == "yes"
        assert exc_info.value.next_action == "reconcile"


class TestCommonAndBatchexecute:
    @pytest.mark.parametrize(
        ("url", "expected"),
        [
            ("https://flow.google.com/project/abc-123", "abc-123"),
            ("https://flow.google.com/project/abc-123?foo=bar", "abc-123"),
            ("https://flow.google.com/project/abc-123#section", "abc-123"),
            ("https://flow.google.com/project/abc-123/character/ent-9", "abc-123"),
            ("https://flow.google.com/", None),
        ],
    )
    def test_extract_project_id_handles_query_fragment_and_subpath(
        self, url: str, expected: str | None
    ) -> None:
        assert extract_project_id(url) == expected

    def test_parse_frames_skips_invalid_json_payload(self) -> None:
        body = ')]}\'\n[["wrb.fr","good","[1,2]"],["wrb.fr","bad","{not-json"]]'
        assert batchexecute.parse_frames(body) == [("good", [1, 2])]


class TestListenerLeaksAndAgenticDriver:
    @pytest.mark.asyncio
    async def test_capture_batch_response_detaches_on_error(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        detached = False

        def _fake_attach(_page: Any) -> tuple[list[dict[str, Any]], Any]:
            def _detach() -> None:
                nonlocal detached
                detached = True

            return [], _detach

        async def _fake_await(*_args: Any, **_kwargs: Any) -> list[dict[str, Any]]:
            raise RuntimeError("boom")

        monkeypatch.setattr(
            _ui_capture.UiAutomationTransport, "_attach_batch_response_listener", _fake_attach
        )
        monkeypatch.setattr(_ui_capture.UiAutomationTransport, "_await_captured", _fake_await)

        with pytest.raises(RuntimeError, match="boom"):
            await _ui_capture.UiAutomationTransport._capture_batch_response(MagicMock())

        assert detached is True

    @pytest.mark.asyncio
    async def test_agentic_submit_images_captures_baseline_before_send(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        events: list[str] = []

        async def _fake_scrape(_page: Any) -> list[str]:
            events.append("scrape")
            return ["https://flow.google.com/img?name=aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"]

        async def _fake_sleep(_delay: float) -> None:
            return None

        monkeypatch.setattr(agentic_mod, "_scrape_img_srcs", _fake_scrape)
        monkeypatch.setattr(agentic_mod.asyncio, "sleep", _fake_sleep)

        driver = agentic_mod.AgenticFlowUiDriver()

        async def _fake_send(*_args: Any, **_kwargs: Any) -> None:
            events.append("send")

        captured_baseline: set[str] | None = None

        async def _fake_await(*_args: Any, **kwargs: Any) -> list[GeneratedImage]:
            nonlocal captured_baseline
            captured_baseline = kwargs.get("baseline_uuids")
            events.append("await")
            return []

        monkeypatch.setattr(driver, "send_prompt", _fake_send)
        monkeypatch.setattr(driver, "await_images", _fake_await)

        req = GenerateImageRequest(prompt="test prompt")
        await driver.submit_images(MagicMock(), req, expected_count=1)
        assert events == ["scrape", "scrape", "send", "await"]
        assert captured_baseline == {"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"}

    @pytest.mark.asyncio
    async def test_agentic_await_images_timeout_is_reconcile(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(agentic_mod, "_AWAIT_TIMEOUT_S", 0.0)
        monkeypatch.setattr(agentic_mod, "_POLL_INTERVAL_S", 0.0)
        driver = agentic_mod.AgenticFlowUiDriver()
        with pytest.raises(TransportTimeoutError) as exc_info:
            await driver.await_images(MagicMock(), 1, baseline_uuids=set())
        assert exc_info.value.next_action == "reconcile"

    @pytest.mark.asyncio
    async def test_agentic_reconcile_instructions_swallows_session_error(self) -> None:
        page = MagicMock()
        page.url = "https://labs.google/fx/tools/flow/project/11111111-1111-1111-1111-111111111111"
        page.request.get = AsyncMock(side_effect=RuntimeError("network down"))
        page.request.patch = AsyncMock()
        driver = agentic_mod.AgenticFlowUiDriver()
        await driver._reconcile_instructions(page, (AgentInstruction(text="keep warm"),))
        page.request.patch.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_agentic_reconcile_instructions_skips_empty_token(self) -> None:
        page = MagicMock()
        page.url = "https://labs.google/fx/tools/flow/project/11111111-1111-1111-1111-111111111111"
        resp = MagicMock()
        resp.status = 200
        resp.json = AsyncMock(return_value={})
        page.request.get = AsyncMock(return_value=resp)
        page.request.patch = AsyncMock()
        driver = agentic_mod.AgenticFlowUiDriver()
        await driver._reconcile_instructions(page, (AgentInstruction(text="keep warm"),))
        page.request.patch.assert_not_awaited()


class TestMigratedAndUpscaleFixes:
    def test_upscale_failure_outcome_case_insensitive(self) -> None:
        for scale in ("4k", "4K", "8k", "8K"):
            out = migrated_upscale.upscale_failure_outcome(scale)
            assert out["charged"] == "maybe"
            assert out["next_action"] == "reconcile"

    def test_video_bad_export_stamps_4k_reconcile(self) -> None:
        err = migrated_video_upscale._bad_export("corrupt mp4", "4k")
        assert err.charged == "maybe"
        assert err.next_action == "reconcile"
        assert err.retryable is False

    @pytest.mark.asyncio
    async def test_is_direct_command_surface_honors_default_on_error(self) -> None:
        page = MagicMock()
        page.locator = MagicMock(side_effect=PlaywrightError("navigated"))
        assert await _mc_direct_command.is_direct_command_surface(page, default=True) is True
        assert await _mc_direct_command.is_direct_command_surface(page, default=False) is False

    @pytest.mark.asyncio
    async def test_install_capture_hooks_guards_double_install(self) -> None:
        page = MagicMock()
        page.evaluate = AsyncMock()
        await migrated_upscale.install_capture_hooks(page, "image")
        js = page.evaluate.await_args.args[0]
        assert "if (!window._gflowOrigCreateObjectURL)" in js
        assert "if (!window._gflowOrigAnchorClick)" in js

    @pytest.mark.asyncio
    async def test_handle_ogiz0b_response_ignores_already_done_future(self) -> None:
        loop = asyncio.get_running_loop()
        result: asyncio.Future[list[GeneratedImage]] = loop.create_future()
        body_lost: asyncio.Future[None] = loop.create_future()
        result.set_result([])
        resp = MagicMock()
        resp.status = 500
        await _mc_submit_observe._handle_ogiz0b_response(
            resp, GenerateImageRequest(prompt="test"), result, body_lost
        )
        assert result.done() and result.result() == []

    @pytest.mark.asyncio
    async def test_handle_non_ogiz0b_response_ignores_unrelated_rpc_refusal(self) -> None:
        loop = asyncio.get_running_loop()
        result: asyncio.Future[list[GeneratedImage]] = loop.create_future()
        async_activity = asyncio.Event()
        resp = MagicMock()
        resp.status = 200
        resp.text = AsyncMock(
            return_value=(
                ')]}\'\n[["wrb.fr","otherRpc",null,null,null,'
                '[3,null,[["type.googleapis.com/google.rpc.ErrorInfo",'
                '["OTHER_BACKGROUND_ERROR"]]]],"generic"]]'
            )
        )
        await _mc_submit_observe._handle_non_ogiz0b_response(
            resp, ("otherRpc",), result, async_activity
        )
        assert not result.done()

    @pytest.mark.asyncio
    async def test_refresh_credit_quote_preserves_int_quote(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from gflow_cli.api.transports import _mc_settings_pane

        async def _fake_quote(_page: Any, _cap: int) -> int:
            return 25

        monkeypatch.setattr(_mc_settings_pane, "_read_credit_quote", _fake_quote)
        page = MagicMock()
        page.locator = MagicMock(return_value=MagicMock(count=AsyncMock(return_value=1)))

        with pytest.raises(CreditCapExceededError) as exc_info:
            await migrated_composer._refresh_credit_quote(
                page, cap=20, initial=10, allow_quote_change=False
            )
        assert exc_info.value.quoted == 25


class TestPhase3Upgrades:
    def test_walk_lists_is_lazy_generator(self) -> None:
        from collections.abc import Iterator

        gen = batchexecute._walk_lists([1, [2, [3]]])
        assert isinstance(gen, Iterator)
        assert list(gen) == [[1, [2, [3]]], [2, [3]], [3]]

    @pytest.mark.asyncio
    async def test_export_refusal_listener_skips_unrelated_rpc_body(self) -> None:
        loop = asyncio.get_running_loop()
        failed: asyncio.Future[None] = loop.create_future()
        handler = migrated_video_upscale._export_refusal_listener(failed, "1080p")
        resp = MagicMock()
        resp.url = (
            "https://flow.google.com/_/AiSandboxAngularFrontend/data/batchexecute?rpcids=Zzl0ze"
        )
        resp.text = AsyncMock(side_effect=AssertionError("must not read unrelated body"))
        await handler(resp)
        resp.text.assert_not_awaited()
        assert not failed.done()

    @pytest.mark.asyncio
    async def test_post_json_passes_timeout_only_when_specified(self) -> None:
        client = FlowApiClient(Path("D:/tmp/fake-timeout-profile"))
        calls: list[dict[str, Any]] = []

        async def _fake_post(_url: str, **kwargs: Any) -> Any:
            calls.append(kwargs)
            resp = MagicMock()
            resp.status = 200
            resp.text = AsyncMock(return_value='{"ok": true}')
            return resp

        page = MagicMock()
        page.request.post = _fake_post
        client._page = page
        client._page_queue = None

        await client._post_json("https://labs.google/fx/api/trpc/x", {"a": 1})
        await client._post_json("https://labs.google/fx/api/trpc/x", {"a": 1}, timeout=120_000)

        assert "timeout" not in calls[0]
        assert calls[1]["timeout"] == 120_000

    @pytest.mark.asyncio
    async def test_open_tile_download_menu_sets_explicit_timeouts(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        gotos: list[dict[str, Any]] = []
        reloads: list[dict[str, Any]] = []

        class _Page:
            url = "https://flow.google.com/project/11111111-1111-1111-1111-111111111111"

            async def goto(self, _url: str, **kwargs: Any) -> None:
                gotos.append(kwargs)

            async def reload(self, **kwargs: Any) -> None:
                reloads.append(kwargs)

            async def wait_for_timeout(self, _ms: float) -> None:
                return None

        tile = MagicMock()
        tile.click = AsyncMock()
        waits = iter([None, tile])

        async def _fake_wait(*_args: Any, **_kwargs: Any) -> Any:
            return next(waits)

        monkeypatch.setattr(migrated_upscale, "wait_for_or_none", _fake_wait)
        monkeypatch.setattr(migrated_upscale, "raise_if_known_landing", AsyncMock())
        monkeypatch.setattr(migrated_upscale, "click_download_button", AsyncMock())

        await migrated_upscale.open_tile_download_menu(
            _Page(),  # type: ignore[arg-type]
            project_id="11111111-1111-1111-1111-111111111111",
            media_id="22222222-2222-2222-2222-222222222222",
            tile_selector="img",
            tile_timeout_ms=20_000,
            kind="image",
            prefix="test",
            route="image_upscale",
        )
        assert gotos[0]["timeout"] == 45_000
        assert reloads[0]["timeout"] == 45_000
