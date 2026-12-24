"""MCP tool exposing local catalog prompt history (``gflow_show_media``)."""

from __future__ import annotations

import asyncio
from typing import Any

from gflow_cli.mcp import tools as common
from gflow_cli.mcp.server import server
from gflow_cli.services.media_recovery import describe_media


@server.tool(
    name="gflow_show_media",
    description=(
        "Show what the local catalog recorded for one image or video media ID: the original "
        "prompt, the submitted_prompt Flow received, and every prompt-tool step in order "
        "with its outcome (applied, skipped or truncated) and text. Does not contact Flow. "
        "Prompt text is null when GFLOW_CLI_HISTORY_PROMPTS=redacted."
    ),
)
@common._guarded  # pyright: ignore[reportPrivateUsage]
async def gflow_show_media(media_id: str, profile: str | None = None) -> dict[str, Any]:
    """Return the payload of ``gflow data media ID --json``."""
    record = await asyncio.to_thread(
        describe_media, media_id=media_id, profile=profile, route="mcp.show_media"
    )
    return {"status": "ok", **record}
