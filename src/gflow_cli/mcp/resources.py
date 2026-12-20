# SPDX-License-Identifier: MIT
"""MCP resources — static and dynamic documentation endpoints.

Resources provide read-only reference material that AI agents can
consult before making tool calls. This prevents hallucinated CLI
scripting and guides agents toward the proper tool-based interface.
"""

from __future__ import annotations

import re
from pathlib import Path

import structlog

from gflow_cli.mcp.server import server

log = structlog.get_logger()

# ---------------------------------------------------------------------------
# Static resources
# ---------------------------------------------------------------------------

_REPO_ROOT = Path(__file__).resolve().parents[3]  # src/gflow_cli/mcp → repo root


@server.resource(
    uri="gflow://docs/mcp-guide",
    name="MCP Agent Guide",
    description=(
        "Instructions for AI agents on how to use gflow-cli tools. "
        "Read this BEFORE making any tool calls."
    ),
)
async def mcp_guide() -> str:
    """Return the MCP agent guide.

    Truth rule (#495, extended by the wave's post-merge review): the guide may
    only name tools that are actually registered — so under no-spend mode the
    generate-tool sections are replaced by an explanation instead of steering
    agents into unknown-tool protocol errors.
    """
    from gflow_cli.mcp.server import hide_sync_tools_active, no_spend_active
    from gflow_cli.plus.mcp_plus import PLUS_SPEND_TOOLS

    if no_spend_active():
        plus_list = ", ".join(f"`{name}`" for name in PLUS_SPEND_TOOLS)
        return f"""\
# gflow-cli MCP Agent Guide (no-spend mode)

This server runs in NO-SPEND mode: the credit-spending tools ({plus_list},
`gflow_generate_image`, `gflow_generate_video`, `gflow_upscale_video`, `gflow_generate_audio`)
are NOT registered and any call to them fails as an unknown tool. Do not attempt generation
(including provider-billed sound generation) or paid upscaling; tell the
user to restart the server without --no-spend / GFLOW_MCP_NO_SPEND to enable it.

Available tools:

### gflow_plus_health / gflow_plus_pool_status
Inspect cached multi-account health, credits, cooldowns, and active jobs (0 credits).

### gflow_plus_job_status / gflow_plus_list_batches / gflow_plus_progress / gflow_plus_list_media
Inspect pool jobs, discover recent batches, read SQL progress/ETA, and search local catalog media.

### gflow_plus_recover_media / gflow_download_media
Recover an already-generated image or video at 0 credits using the warm browser pool.

### gflow_auth_status
Credit-free, non-interactive Flow session probe.

### gflow_list_projects
Browse the local project catalog.

### gflow_list_tools
List available gflow prompt tools (name, title, description, category).

### gflow_list_models
List the models `model` accepts, with aliases, reference caps, durations and `retires_on`
(the date Flow retires a video model, or null). Prefer a model whose `retires_on` is null.

### gflow_upscale_image
Use `2k` within the image quota. No-spend mode refuses `4k` and `8k` before opening a browser.

## Important Rules
1. **Use tools, not shell commands.** Do NOT run `gflow ...` via the terminal.
2. **Generation is disabled here by operator choice.** Do not work around it.
"""

    sync_section = ""
    if not hide_sync_tools_active():
        sync_section = """
### Legacy single-account blocking tools (`GFLOW_PLUS_HIDE_SYNC_TOOLS=0`)
- `gflow_generate_image`: single-account blocking image generation (`reference_images`, `out_file`).
- `gflow_generate_video`: single-account blocking video generation
  (`initial_frame`, `reference_images`, `out_file`).
- Prefer the non-blocking `gflow_plus_*` pool tools above to avoid 50s MCP client timeouts.
"""
    return f"""\
# gflow-cli MCP Agent Guide

Use the non-blocking **`gflow_plus_*`** multi-account pool tools for all media generation,
upscaling, and video extension — every submit returns in milliseconds with a `job_id` or
`batch_id` and executes in per-profile background lanes (never hitting 50s MCP timeouts).

## Primary Pool Tools (`gflow_plus_*`)

### gflow_plus_submit_image
Submit an image generation job (t2i or i2i) into the multi-account pool.
- **Models:** `nano3` (Nano Banana 3, default, up to 14 refs, native `1k`/`2k` resolution),
  `nano2` (Nano Banana 2.1, up to 10 refs), `nano2-lite`, `nano-pro` (retiring 2026-12-22)
- **Aspects:** `1:1`, `9:16`, `16:9`, `4:3`, `3:4`; on flow.google.com also `2:3`, `3:2`, `4:5`,
  `5:4`, `21:9`, `1:4`, `4:1`, `1:8`, `8:1` (`nano3` or `nano2` only)
- **Key params:** `ref_paths` (local image paths for i2i), `resolution` (`1k`/`2k`, `nano3` only),
  `thinking_level` (`low`/`medium`/`high`), `out_file`, `fail_if_unhealthy`

### gflow_plus_submit_video
Submit a video generation job (`t2v`, `i2v`, or `r2v`) into the multi-account pool.
- **Modes:** `t2v` (text-to-video), `i2v` (requires `start_image`, optional `end_image`),
  `r2v` (requires `reference_images`, `reference_videos`, or `reference_entities`)
- **Aspects:** `9:16` (portrait), `16:9` (landscape)
- **Key params:** `model` (default `omni-1.2-flash`), `duration`, `resolution` (`360p`/`720p`),
  `strip_audio` (remux `reference_videos` without audio), `out_file`, `max_credits`

### gflow_plus_submit_batch
Submit a list, JSON `manifest_path`, or `job:<label>` dependency DAG of image/video/upscale/extend
items. Pass `dry_run=true` to validate items, DAG edges, `skip_if_exists` count, and pool health
without queueing.

### gflow_plus_wait_jobs / gflow_plus_job_status / gflow_plus_cancel_job / gflow_plus_retry_job
- `gflow_plus_wait_jobs`: bounded wait (<= 35s, default 25s, `include_jobs='active'` token-lean).
- `gflow_plus_job_status`: non-blocking lookup by `job_id`, `job_ids`, `batch_id`, or recent list.
- `gflow_plus_cancel_job`: atomically cancel a queued `job_id`, `job_ids`, or entire `batch_id`.
- `gflow_plus_retry_job`: safely re-submit failed/cancelled jobs (`job_id`, `job_ids`, `batch_id`,
  or `label` LIKE pattern); skips `may_have_spent` / already-superseded jobs by default.

### gflow_plus_health / gflow_plus_pool_status / gflow_plus_profile_control
- `gflow_plus_health`: instant cached check (`refresh=false` default; pass `refresh='stale'` or
  `refresh=true` to probe Flow, `compact=true` for lean output).
- `gflow_plus_profile_control`: `clear_cooldown`, `refresh`, `renew`, `prune`, `exclude`,
  `include`, `set-active`, `set_proxy`, `clear_proxy`, `set_sticky_project`, `clear_sticky_project`,
  `close_browser`.

### gflow_plus_list_batches / gflow_plus_progress / gflow_plus_list_media / gflow_plus_recover_media
- Discover batches, read indexed SQL progress (`since_hours`), search cross-account media, and
  recover already-generated assets at 0 credits via the warm browser pool.
{sync_section}
## Shared Inspection Tools

### gflow_auth_status
Credit-free, non-interactive Flow session probe — call it before generating to fail fast on expired
auth. Login itself is CLI-only.

### gflow_list_projects / gflow_list_tools / gflow_list_models
Browse projects, list prompt tools, and inspect the model catalog (`compact=true` supported).

## Important Rules
1. **Use tools, not shell commands.** Do NOT run `gflow image t2i ...` via the terminal.
2. **Use `gflow_plus_*` async submit + `gflow_plus_wait_jobs`.** Never guess parameter names —
   unknown parameters are rejected with suggestions.
3. **Check auth / health first.** If a tool reports an auth error, advise the user to run
   `gflow auth login --browser chrome`.
4. **Credits cost money.** Always confirm with the user before generating, especially video
   (20 credits each).
"""


# #501: KNOWN_ISSUES.md is ~70 KB and grows every release — an unbounded
# read_text() injected all of it into the agent's context on every fetch.
# The default read is a small index; one templated fetch serves a section.

_SECTION_CAP_BYTES = 16 * 1024


def _slugify(title: str) -> str:
    return re.sub(r"-{2,}", "-", re.sub(r"[^a-z0-9]+", "-", title.lower())).strip("-")


def _iter_issue_sections(text: str) -> list[tuple[str, str, str]]:
    """Return (slug, title, body) for every ``### `` heading in the doc."""
    sections: list[tuple[str, str, str]] = []
    parts = re.split(r"^### (.+)$", text, flags=re.MULTILINE)
    # parts = [preamble, title1, body1, title2, body2, ...]
    for i in range(1, len(parts) - 1, 2):
        title = parts[i].strip()
        sections.append((_slugify(title), title, parts[i + 1]))
    return sections


def _build_known_issues_index(text: str) -> str:
    lines = [
        "# Known issues — index",
        "",
        "Full text of one issue: read `gflow://docs/known-issues/<slug>`.",
        "",
    ]
    for slug, title, body in _iter_issue_sections(text):
        status = ""
        # Match both '**Status:** Open' and the Conventions legend's
        # '**Status: Open**' colon-inside style (post-merge review).
        match = re.search(r"\*\*Status:\s*(.+)", body)
        if match:
            status = " — " + re.sub(r"[*\[\]]", "", match.group(1)).split("(")[0].strip()[:80]
        lines.append(f"- `{slug}` — {title}{status}")
    return "\n".join(lines)


def _extract_known_issue_section(text: str, slug: str) -> str | None:
    for section_slug, title, body in _iter_issue_sections(text):
        if section_slug == slug:
            return f"### {title}\n{body.rstrip()}\n"
    return None


def _cap_section(text: str) -> str:
    encoded = text.encode("utf-8")
    if len(encoded) <= _SECTION_CAP_BYTES:
        return text
    return (
        encoded[:_SECTION_CAP_BYTES].decode("utf-8", errors="ignore")
        + "\n\n[truncated at 16 KB — read KNOWN_ISSUES.md in the repo for the rest]"
    )


def _known_issues_text() -> str | None:
    path = _REPO_ROOT / "KNOWN_ISSUES.md"
    return path.read_text(encoding="utf-8") if path.exists() else None


@server.resource(
    uri="gflow://docs/known-issues",
    name="Known Issues",
    description=(
        "Index of current known issues (titles + status). Read "
        "gflow://docs/known-issues/{slug} for one issue's full text."
    ),
)
async def known_issues() -> str:
    """Return a bounded index of KNOWN_ISSUES.md (#501)."""
    text = _known_issues_text()
    if text is None:
        return "KNOWN_ISSUES.md not found."
    return _build_known_issues_index(text)


@server.resource(
    uri="gflow://docs/known-issues/{slug}",
    name="Known Issue Section",
    description="Full text of a single known issue, by slug from the index.",
)
async def known_issues_section(slug: str) -> str:
    """Return one issue's full text, capped at 16 KB (#501)."""
    text = _known_issues_text()
    if text is None:
        return "KNOWN_ISSUES.md not found."
    section = _extract_known_issue_section(text, slug)
    if section is None:
        # Cap the echoed slug: reflecting arbitrary client input back as
        # trusted resource content would reopen the unbounded-injection path
        # this resource exists to close (post-merge review of #501).
        return (
            f"Unknown section slug {slug[:100]!r}. Read gflow://docs/known-issues "
            "for the index of valid slugs."
        )
    return _cap_section(section)


@server.resource(
    uri="capabilities://self",
    name="Capabilities",
    description=(
        "What gflow can drive, as yes/no/partial/unknown per capability, with notes for "
        "partial. Same document as `gflow capabilities --json`, except on a no-spend "
        "server, where generation is no. Makes no call to Flow."
    ),
    mime_type="application/json",
)
async def capabilities_self() -> str:
    """The MCP twin of ``gflow capabilities --json`` (#1197)."""
    from gflow_cli import json_output
    from gflow_cli.cli_capabilities import current_capabilities
    from gflow_cli.mcp.server import no_spend_active

    return json_output.dumps(current_capabilities(no_spend=no_spend_active()))


@server.resource(
    uri="gflow://db/schema",
    name="Database Schema",
    description="SQLite database schema for gflow.db — operations catalog.",
)
async def db_schema() -> str:
    """Return the initial migration SQL as a schema reference."""
    migration_path = _REPO_ROOT / "src" / "gflow_cli" / "data" / "migrations" / "0001_initial.sql"
    if migration_path.exists():
        return migration_path.read_text(encoding="utf-8")
    return "Migration file not found."
