"""Tests for M1 (forbid unknown MCP tool parameters with hints) and M10 server shutdown."""

from __future__ import annotations

import asyncio
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from mcp import Client

from gflow_cli.mcp import server as server_mod
from gflow_cli.mcp.server import GflowMCPServer

pytestmark = pytest.mark.asyncio


async def test_submit_image_rejects_reference_images_with_ref_paths_hint(
    mcp_server: Any,
) -> None:
    """M1: misspelled ``reference_images`` must fail fast instead of downgrading i2i -> t2i."""
    with patch("gflow_cli.plus.mcp_plus._pool") as pool_mock:
        async with Client(mcp_server, mode="2026-07-28") as client:
            res = await client.call_tool(
                "gflow_plus_submit_image",
                {"prompt": "cat", "reference_images": ["a.png"]},
            )
    pool_mock.assert_not_called()
    assert res.is_error is True
    assert res.structured_content is not None
    assert res.structured_content["status"] == "error"
    err = res.structured_content["error"]
    assert err["title"] == "Unknown Parameter"
    assert err["type"].endswith("/bad-parameter")
    assert "'reference_images' (did you mean 'ref_paths'?)" in err["detail"]


async def test_submit_video_rejects_common_misspelled_params_with_hints(
    mcp_server: Any,
) -> None:
    with patch("gflow_cli.plus.mcp_plus._pool") as pool_mock:
        async with Client(mcp_server, mode="2026-07-28") as client:
            res = await client.call_tool(
                "gflow_plus_submit_video",
                {
                    "prompt": "ocean waves",
                    "first_frame": "f1.png",
                    "end_frame": "f2.png",
                    "task_type": "i2v",
                    "aspect_ratio": "16:9",
                    "output_name": "clip.mp4",
                },
            )
    pool_mock.assert_not_called()
    assert res.is_error is True
    detail = res.structured_content["error"]["detail"]  # type: ignore[index]
    assert "'first_frame' (did you mean 'start_image'?)" in detail
    assert "'end_frame' (did you mean 'end_image'?)" in detail
    assert "'task_type' (did you mean 'mode'?)" in detail
    assert "'aspect_ratio' (did you mean 'aspect'?)" in detail
    assert "'output_name' (did you mean 'out_file'?)" in detail


async def test_wait_jobs_rejects_timeout_s_with_timeout_seconds_hint(
    mcp_server: Any,
) -> None:
    with patch("gflow_cli.plus.mcp_plus._pool") as pool_mock:
        async with Client(mcp_server, mode="2026-07-28") as client:
            res = await client.call_tool(
                "gflow_plus_wait_jobs",
                {"batch_id": "b1", "timeout_s": 10},
            )
    pool_mock.assert_not_called()
    assert res.is_error is True
    detail = res.structured_content["error"]["detail"]  # type: ignore[index]
    assert "'timeout_s' (did you mean 'timeout_seconds'?)" in detail


async def test_difflib_fallback_suggests_close_declared_param() -> None:
    probe = GflowMCPServer(name="probe")

    @probe.tool(name="demo")
    async def demo(prompt: str, count: int = 1) -> dict[str, Any]:
        return {"status": "ok", "prompt": prompt, "count": count}

    async with Client(probe, mode="2026-07-28") as client:
        bad = await client.call_tool("demo", {"promt": "hi", "completely_bogus": 9})
        good = await client.call_tool("demo", {"prompt": "hi", "count": 2})

    assert bad.is_error is True
    detail = bad.structured_content["error"]["detail"]  # type: ignore[index]
    assert "'promt' (did you mean 'prompt'?)" in detail
    assert "'completely_bogus'" in detail
    assert good.is_error is False
    assert good.structured_content == {"status": "ok", "prompt": "hi", "count": 2}


async def test_shutdown_plus_pool_cancels_tasks_and_closes_warm_browsers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """M10: server shutdown cleanly cancels recovery + pool tasks and closes WarmBrowserPool."""
    closed = AsyncMock(return_value=1)
    fake_pool = type("FakePool", (), {"close_all": closed})()
    shutdown_mgr = AsyncMock(return_value=2)
    monkeypatch.setattr("gflow_cli.plus.pool.browser_pool.get_warm_browser_pool", lambda: fake_pool)
    monkeypatch.setattr("gflow_cli.plus.pool.manager.shutdown_pool_manager_if_active", shutdown_mgr)

    recovery_task = asyncio.create_task(asyncio.sleep(60.0))
    await server_mod._shutdown_plus_pool(recovery_task)  # pyright: ignore[reportPrivateUsage]

    assert recovery_task.cancelled() is True
    shutdown_mgr.assert_awaited_once()
    closed.assert_awaited_once()
