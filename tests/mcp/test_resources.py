# SPDX-License-Identifier: MIT
"""Truth guards for MCP resources (#495).

The agent guide is our own instruction sheet — an agent following it must
never be told to pass a parameter that does not exist on the registered
tools. #495 caught the guide naming ``image_path`` while the real video
parameters are ``initial_frame`` / ``reference_images``.
"""

from __future__ import annotations

import pytest


@pytest.mark.asyncio
async def test_mcp_guide_names_real_video_params(monkeypatch: pytest.MonkeyPatch) -> None:
    from gflow_cli.mcp.resources import mcp_guide

    monkeypatch.delenv("GFLOW_PLUS_HIDE_SYNC_TOOLS", raising=False)
    default_text = await mcp_guide()
    assert "image_path" not in default_text, "#495: image_path is not a real parameter"
    assert "gflow_plus_submit_video" in default_text
    assert "start_image" in default_text
    assert "reference_images" in default_text
    assert "gflow_generate_video" not in default_text

    monkeypatch.setenv("GFLOW_PLUS_HIDE_SYNC_TOOLS", "0")
    legacy_text = await mcp_guide()
    assert "image_path" not in legacy_text
    assert "initial_frame" in legacy_text
    assert "reference_images" in legacy_text
