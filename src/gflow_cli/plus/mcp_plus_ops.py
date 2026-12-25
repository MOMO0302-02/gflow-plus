"""Extended operational, workflow, and cross-account media MCP tools for gflow-plus.

Kept in a dedicated module alongside ``mcp_plus.py`` so each file stays concise.
All generation/edit submissions return immediately with a ``job_id`` and execute
in the background per-profile warm browser pool.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Annotated, Any, Literal

from pydantic import Field

from gflow_cli.config import get_settings
from gflow_cli.mcp.server import server
from gflow_cli.plus import mcp_plus as core
from gflow_cli.plus.config import get_plus_settings
from gflow_cli.plus.media_query import query_cross_account_media as query_cross_account_media
from gflow_cli.plus.pool import flow_adapter
from gflow_cli.plus.pool.media_recovery import recover_pool_media
from gflow_cli.plus.pool.models import build_extend_payload, build_upscale_payload
from gflow_cli.plus.pool.progress import build_progress_report
from gflow_cli.plus.pool.scheduler import ProfileControlError, dispatch_profile_control

_MediaKind = Annotated[
    Literal["image", "video"],
    Field(description="Whether media_id is an image or a video."),
]
_UpscaleScale = Annotated[
    str | None,
    Field(
        description=(
            "Target scale: '2k', '4k', or '8k' for images (default '2k'; 4k/8k are Ultra-only "
            "and may spend credits); '1080p', '720p', '270p' (GIF, free) or '4k' (Ultra, billed) "
            "for videos."
        )
    ),
]
_ControlAction = Annotated[
    Literal[
        "clear_cooldown",
        "renew",
        "refresh",
        "prune",
        "exclude",
        "include",
        "set-active",
        "set_active",
        "close_browser",
        "set_proxy",
        "clear_proxy",
        "set_sticky_project",
        "clear_sticky_project",
    ],
    Field(
        description=(
            "clear_cooldown: clear cooldown and AIMD backoff on one or all ('*') profiles; "
            "renew: headlessly renew a profile's Flow session and refresh credits; "
            "refresh: refresh one profile's credit balance without session renewal; "
            "prune: remove stale plus_state.db rows for deleted profiles; "
            "exclude/include: disable or re-enable a profile in automatic scheduling; "
            "set-active / set_active: atomically enable the listed profiles and disable all "
            "others in one transaction (pass profiles=['a','b'] or 'a,b'); "
            "close_browser: close idle warm Chrome window(s) immediately (supports '*'); "
            "set_proxy: bind a per-profile proxy URL (scheme://host:port, no credentials) "
            "and evict its warm browser so the new egress IP takes effect immediately; "
            "clear_proxy: remove persisted per-profile proxy binding for one or all ('*') "
            "profiles; "
            "set_sticky_project: pin a sticky Flow project_id for one profile (pass project_id); "
            "clear_sticky_project: clear cached sticky Flow project for one or all ('*') profiles "
            "so the next submit starts a fresh project."
        )
    ),
]


@server.tool(
    name="gflow_plus_submit_upscale",
    description=(
        "Submit a non-blocking image or video upscale job into the multi-account pool and "
        "return immediately with a job_id (avoids 50s MCP timeouts). Automatically routes to "
        "the account that owns media_id via the local catalog and reuses its warm browser. "
        "Image upscale 2k and video 1080p/720p/270p are free; image 4k/8k and video 4k are "
        "Ultra-only and may spend credits. "
        "out_file and out_dir, if given, must resolve inside the configured output directory "
        "(GFLOW_CLI_OUTPUT_DIR)."
    ),
)
@flow_adapter.mcp_guarded
async def gflow_plus_submit_upscale(
    media_id: Annotated[
        str, Field(description="Flow media UUID of the image or video to upscale.")
    ],
    *,
    media_kind: _MediaKind = "image",
    scale: _UpscaleScale = None,
    project_id: str | None = None,
    out_file: core.OutFile = None,
    out_dir: core.OutDir = None,
    profile: core.Profile = None,
    label: core.Label = None,
    skip_if_exists: core.SkipIfExists = True,
) -> dict[str, Any]:
    """Enqueue an image or video upscale job in the owning profile's background lane."""
    task_type = "upscale_image" if media_kind == "image" else "upscale_video"
    return await core.submit_mcp_job(
        {
            "media_id": media_id,
            "scale": scale,
            "project_id": project_id,
            "output_file": out_file,
            "out_dir": out_dir,
        },
        kind="upscale",
        task_type=task_type,
        build_payload=lambda item: build_upscale_payload(item, task_type),
        error_title="Invalid Upscale",
        label=label,
        profile=profile,
        skip_if_exists=skip_if_exists,
        local_only=(media_kind == "video"),
        brief=True,
    )


@server.tool(
    name="gflow_plus_submit_extend",
    description=(
        "Submit a non-blocking single-segment video extend job on flow.google.com and return "
        "immediately with a job_id (avoids 50s MCP timeouts). Automatically routes to the "
        "profile owning media_id, spends Veo credits, and never auto-retries across accounts. "
        "out_file and out_dir, if given, must resolve inside the configured output directory "
        "(GFLOW_CLI_OUTPUT_DIR)."
    ),
)
@flow_adapter.mcp_guarded
async def gflow_plus_submit_extend(
    media_id: Annotated[str, Field(description="Flow media UUID of the source video clip.")],
    prompt: Annotated[
        str, Field(description="Continuation prompt describing the extended segment.")
    ],
    *,
    aspect: Annotated[str | None, Field(description="Optional aspect ratio: 9:16 or 16:9.")] = None,
    project_id: str | None = None,
    max_credits: Annotated[
        int | None,
        Field(ge=0, description="Refuse submit when Flow quotes more credits than this."),
    ] = None,
    out_file: core.OutFile = None,
    out_dir: core.OutDir = None,
    profile: core.Profile = None,
    label: core.Label = None,
    skip_if_exists: core.SkipIfExists = True,
) -> dict[str, Any]:
    """Enqueue a single-segment video extend job in the owning profile's background lane."""
    return await core.submit_mcp_job(
        {
            "media_id": media_id,
            "prompt": prompt,
            "aspect": aspect,
            "project_id": project_id,
            "max_credits": max_credits,
            "output_file": out_file,
            "out_dir": out_dir,
        },
        kind="extend",
        task_type="extend_video",
        build_payload=build_extend_payload,
        error_title="Invalid Extend",
        label=label,
        profile=profile,
        skip_if_exists=skip_if_exists,
        local_only=True,
        brief=True,
    )


@server.tool(
    name="gflow_plus_retry_job",
    description=(
        "Re-submit one failed/cancelled job_id, a list of job_ids, a batch_id, or jobs matching "
        "a SQL LIKE label pattern. Safety guard: refuses jobs with may_have_spent=true or "
        "status='indeterminate' unless force_spent=true is explicitly passed, and skips "
        "already-superseded jobs to prevent double-billing."
    ),
)
@flow_adapter.mcp_guarded
async def gflow_plus_retry_job(
    *,
    job_id: str | None = None,
    job_ids: core.JobIds = None,
    batch_id: str | None = None,
    label: Annotated[
        str | None,
        Field(description="Retry failed/cancelled jobs whose label matches this SQL LIKE pattern."),
    ] = None,
    force_spent: Annotated[
        bool,
        Field(
            description=(
                "Set true only after verifying on Flow that an indeterminate job was not billed."
            )
        ),
    ] = False,
    profile: core.Profile = None,
    skip_if_exists: core.SkipIfExists = True,
) -> dict[str, Any]:
    """Retry failed or cancelled pool jobs safely."""
    return await core.active_pool().retry_jobs(
        job_id=job_id,
        job_ids=job_ids,
        batch_id=batch_id,
        label=label,
        force_spent=force_spent,
        preferred_profile=profile,
        skip_if_exists=skip_if_exists,
    )


@server.tool(
    name="gflow_plus_profile_control",
    description=(
        "Manage multi-account pool lanes without restarting MCP (zero credits): clear "
        "cooldowns, refresh or renew a profile's session, prune deleted profiles, "
        "exclude/include an account, atomically switch the active set (set-active), "
        "bind/clear per-profile proxies (set_proxy/clear_proxy), set/clear sticky Flow "
        "projects (set_sticky_project/clear_sticky_project), or close idle warm Chrome windows."
    ),
)
@flow_adapter.mcp_guarded
async def gflow_plus_profile_control(
    action: _ControlAction,
    *,
    profile: Annotated[
        str | None,
        Field(
            description=(
                "Target profile name; omit or pass '*' for clear_cooldown/close_browser/"
                "clear_proxy/clear_sticky_project on all."
            )
        ),
    ] = None,
    profiles: Annotated[
        list[str] | str | None,
        Field(
            description=(
                "Active profile names for action='set-active' / 'set_active' "
                "(list of names or comma-separated string)."
            )
        ),
    ] = None,
    proxy: Annotated[
        str | None,
        Field(
            description=(
                "Proxy URL for action='set_proxy': 'http://host:port', 'https://host:port' "
                "or 'socks5://host:port' (without credentials)."
            )
        ),
    ] = None,
    project_id: Annotated[
        str | None,
        Field(description="Flow project_id for action='set_sticky_project'."),
    ] = None,
) -> dict[str, Any]:
    """Perform a runtime maintenance action on one or all pool profiles."""
    scheduler = core.active_pool().scheduler
    try:
        return await dispatch_profile_control(
            scheduler,
            action,
            profile=profile,
            profiles=profiles,
            proxy=proxy,
            project_id=project_id,
        )
    except ProfileControlError as exc:
        return flow_adapter.mcp_bad_param(exc.title, str(exc))
    except ValueError as exc:
        return flow_adapter.mcp_bad_param("Invalid Profile", str(exc))


@server.tool(
    name="gflow_plus_sync_accounts",
    description=(
        "Synchronize logged-in Flow profiles after upgrading or switching GFLOW_CLI_HOME "
        "(zero credits). Automatically discovers authenticated profiles in the OS default "
        "home (or explicit from_homes), copies missing profiles without transient browser "
        "lock files, preserves default_profile, prunes orphaned plus_state.db rows, and "
        "optionally refreshes balances/session health."
    ),
)
@flow_adapter.mcp_guarded
async def gflow_plus_sync_accounts(
    *,
    from_homes: Annotated[
        list[str] | None,
        Field(
            description=(
                "Optional legacy/backup GFLOW_CLI_HOME paths to scan. Omit to auto-scan "
                "the OS default home when it differs from the active GFLOW_CLI_HOME."
            )
        ),
    ] = None,
    overwrite_newer: Annotated[
        bool,
        Field(
            description=(
                "When true, overwrite an existing target profile if the source Cookies file "
                "is strictly newer (skipped if the target profile is busy or leased)."
            )
        ),
    ] = False,
    prune_state: Annotated[
        bool,
        Field(description="Remove plus_state.db rows for profiles deleted from disk."),
    ] = True,
    refresh: Annotated[
        bool,
        Field(description="Refresh all synced accounts' credit balances after syncing."),
    ] = True,
    renew: Annotated[
        bool,
        Field(description="Headlessly renew expired sessions during refresh."),
    ] = False,
    dry_run: Annotated[
        bool,
        Field(description="Preview sync actions without modifying files, DB, or network."),
    ] = False,
) -> dict[str, Any]:
    """Sync logged-in profiles across home directories and reconcile pool state."""
    scheduler = core.active_pool().scheduler
    try:
        return await scheduler.sync_accounts(
            from_homes=from_homes,
            overwrite_newer=overwrite_newer,
            prune_state=prune_state,
            refresh=refresh,
            renew=renew,
            dry_run=dry_run,
        )
    except ValueError as exc:
        return flow_adapter.mcp_bad_param("Invalid Sync Source", str(exc))


@server.tool(
    name="gflow_plus_list_media",
    description=(
        "Search or list recently generated images and videos across ALL accounts in the local "
        "gflow.db catalog (zero credits, no browser). Returns media_id, owning profile, "
        "project_id, local_path, file_exists, model, aspect, duration, and prompt snippet so "
        "you can directly feed results into upscale, extend, assemble, or trash."
    ),
)
@flow_adapter.mcp_guarded
async def gflow_plus_list_media(
    *,
    kind: Annotated[
        Literal["all", "image", "video"], Field(description="Filter by media type.")
    ] = "all",
    profile: Annotated[
        str | None, Field(description="Filter to one profile; omit for all accounts.")
    ] = None,
    project_id: Annotated[
        str | None, Field(description="Filter to one Flow project_id; omit for all projects.")
    ] = None,
    query: Annotated[
        str | None,
        Field(
            description="Case-insensitive substring match against prompt, media_id, model, or path."
        ),
    ] = None,
    limit: Annotated[int, Field(ge=1, le=200, description="Max items to return.")] = 20,
    offset: Annotated[int, Field(ge=0, description="Pagination offset.")] = 0,
) -> dict[str, Any]:
    """List or search local catalogued assets across all saved Flow accounts."""
    return await asyncio.to_thread(
        query_cross_account_media,
        kind=kind,
        profile=profile,
        project_id=project_id,
        query=query,
        limit=limit,
        offset=offset,
    )


@server.tool(
    name="gflow_plus_list_batches",
    description=(
        "Discover recent batch_id values in plus_state.db with per-status job counts and "
        "created_at/updated_at timestamps via indexed SQL GROUP BY (zero credits, no browser)."
    ),
)
@flow_adapter.mcp_guarded
async def gflow_plus_list_batches(
    *,
    limit: Annotated[int, Field(ge=1, le=200, description="Max batches to return.")] = 20,
    status: Annotated[
        str | None,
        Field(
            description=(
                "Optional filter: 'active', 'done', or a job status ('queued', 'running', "
                "'succeeded', 'failed', 'indeterminate', 'cancelled')."
            )
        ),
    ] = None,
) -> dict[str, Any]:
    """List recent batch summaries from ``plus_state.db``."""
    manager = core.active_pool()
    try:
        batches = await asyncio.to_thread(manager.store.list_batches, limit=limit, status=status)
    except ValueError as exc:
        return flow_adapter.mcp_bad_param("Invalid Batch Filter", str(exc))
    return {"status": "ok", "count": len(batches), "batches": batches}


@server.tool(
    name="gflow_plus_recover_media",
    description=(
        "Recover an already-generated image or video at 0 credits using the profile's warm "
        "browser pool (zero ProfileLockedError). Pass job_id (auto-resolves media_id, profile, "
        "project_id, and updates plus_jobs to succeeded on recovery) or media_id (+ optional "
        "profile). out_file and out_dir, if given, must resolve inside the configured output "
        "directory (GFLOW_CLI_OUTPUT_DIR or GFLOW_CLI_ALLOWED_OUTPUT_DIRS)."
    ),
)
@flow_adapter.mcp_guarded
async def gflow_plus_recover_media(
    *,
    job_id: str | None = None,
    media_id: str | None = None,
    profile: core.Profile = None,
    out_file: core.OutFile = None,
    out_dir: core.OutDir = None,
) -> dict[str, Any]:
    """Recover an already-generated pool job or Flow media asset at 0 credits."""
    outputs: dict[str, Any] = {"output_file": out_file, "out_dir": out_dir}
    if (refused := core.confine_outputs(outputs)) is not None:
        return refused
    return await recover_pool_media(
        core.active_pool(),
        job_id=job_id,
        media_id=media_id,
        profile=profile,
        out_file=Path(outputs["output_file"]) if outputs["output_file"] else None,
        out_dir=Path(outputs["out_dir"]) if outputs["out_dir"] else None,
    )


@server.tool(
    name="gflow_plus_progress",
    description=(
        "Fast read-only SQL progress report across plus_state.db (no 500-row cap, works on "
        "10k+ row DBs without opening browsers or taking write locks): exact status counts, "
        "top failure reasons, per-profile 15m/60m throughput and median duration, overall ETA, "
        "and currently running jobs with elapsed time and worker phase."
    ),
)
@flow_adapter.mcp_guarded
async def gflow_plus_progress(
    *,
    batch_id: Annotated[
        str | None,
        Field(description="Filter progress to one batch_id (mutually exclusive with label)."),
    ] = None,
    label: Annotated[
        str | None,
        Field(
            description=(
                "Filter progress by SQL LIKE pattern on job label, e.g. 'scene_%' "
                "(mutually exclusive with batch_id)."
            )
        ),
    ] = None,
    since_hours: Annotated[
        float | None,
        Field(
            gt=0,
            description=(
                "Optional rolling window in hours "
                "(filters jobs with created_at >= now - since_hours)."
            ),
        ),
    ] = None,
) -> dict[str, Any]:
    """Return indexed read-only progress metrics for all jobs, one batch, or a label pattern."""
    settings = get_settings()
    worker_db = settings.db_path or (settings.home / "gflow.db")
    try:
        return await asyncio.to_thread(
            build_progress_report,
            get_plus_settings().resolved_state_db_path(),
            batch_id=batch_id,
            label=label,
            since_hours=since_hours,
            worker_db_path=worker_db,
        )
    except ValueError as exc:
        return flow_adapter.mcp_bad_param("Invalid Progress Filter", str(exc))
