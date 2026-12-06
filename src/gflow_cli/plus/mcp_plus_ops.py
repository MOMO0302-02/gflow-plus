"""Extended operational, workflow, and cross-account media MCP tools for gflow-plus.

Kept in a dedicated module alongside ``mcp_plus.py`` so each file stays concise.
All generation/edit submissions return immediately with a ``job_id`` and execute
in the background per-profile warm browser pool.
"""

from __future__ import annotations

from pathlib import Path
from typing import Annotated, Any, Literal

from pydantic import Field

from gflow_cli.config import get_settings
from gflow_cli.data import queries as data_queries
from gflow_cli.errors import QueueSchemaError
from gflow_cli.mcp import tools as common
from gflow_cli.mcp.server import server
from gflow_cli.plus import mcp_plus as core
from gflow_cli.plus.config import get_plus_settings
from gflow_cli.plus.pool.progress import build_progress_report
from gflow_cli.plus.pool.scheduler import AccountPoolScheduler

_MediaKind = Annotated[
    Literal["image", "video"],
    Field(description="Whether media_id is an image or a video."),
]
_UpscaleScale = Annotated[
    str | None,
    Field(
        description=(
            "Target scale: '2k' or '4k' for images (default '2k', free); "
            "'1080p', '720p', '270p' (GIF, free) or '4k' (Ultra, billed) for videos."
        )
    ),
]
_ControlAction = Annotated[
    Literal[
        "clear_cooldown",
        "renew",
        "exclude",
        "include",
        "set-active",
        "set_active",
        "close_browser",
        "set_proxy",
        "clear_proxy",
        "clear_sticky_project",
    ],
    Field(
        description=(
            "clear_cooldown: clear cooldown and AIMD backoff on one or all profiles; "
            "renew: headlessly renew a profile's Flow session and refresh credits; "
            "exclude/include: disable or re-enable a profile in automatic scheduling; "
            "set-active / set_active: atomically enable the listed profiles and disable all "
            "others in one transaction (pass profiles=['a','b'] or 'a,b'); "
            "close_browser: close idle warm Chrome window(s) immediately (one still running "
            "a job closes when that job finishes); "
            "set_proxy: bind a per-profile proxy URL (scheme://host:port, no credentials) "
            "and evict its warm browser so the new egress IP takes effect immediately; "
            "clear_proxy: remove persisted per-profile proxy binding for one or all profiles; "
            "clear_sticky_project: clear cached sticky Flow project for one or all profiles "
            "so the next submit starts a fresh project."
        )
    ),
]


def query_cross_account_media(
    *,
    kind: Literal["all", "image", "video"] = "all",
    profile: str | None = None,
    query: str | None = None,
    limit: int = 20,
    offset: int = 0,
) -> dict[str, Any]:
    """Query the local ``gflow.db`` media catalog across all accounts or one profile."""
    settings = get_settings()
    db_path = settings.db_path or (settings.home / "gflow.db")
    if not db_path.is_file():
        return {"status": "ok", "count": 0, "items": []}

    capped_limit = max(1, min(limit, 200))
    safe_offset = max(0, offset)
    fetch_n = max(capped_limit + safe_offset, 200) if query else (capped_limit + safe_offset)
    needle = query.strip().lower() if query and query.strip() else None

    entries: list[tuple[str, dict[str, Any]]] = []
    if kind in ("all", "image"):
        for img in data_queries.list_images(
            db_path=db_path, profile=profile, limit=fetch_n, offset=0
        ):
            rec = _format_media_row(
                kind="image",
                media_id=img.media_id,
                profile=img.profile,
                project_id=img.project_id,
                model=img.model,
                aspect=img.aspect,
                duration=None,
                prompt=img.prompt,
                local_path=img.local_path,
                created_at=img.created_at.isoformat(),
            )
            if _matches_query(rec, img.prompt, needle):
                entries.append((rec["created_at"], rec))

    if kind in ("all", "video"):
        for vid in data_queries.list_videos(
            db_path=db_path, profile=profile, limit=fetch_n, offset=0
        ):
            rec = _format_media_row(
                kind="video",
                media_id=vid.media_id,
                profile=vid.profile,
                project_id=vid.project_id,
                model=vid.model,
                aspect=vid.aspect,
                duration=vid.duration,
                prompt=vid.prompt,
                local_path=vid.local_path,
                created_at=vid.created_at.isoformat(),
            )
            if _matches_query(rec, vid.prompt, needle):
                entries.append((rec["created_at"], rec))

    entries.sort(key=lambda pair: pair[0], reverse=True)
    page = [rec for _, rec in entries[safe_offset : safe_offset + capped_limit]]
    return {"status": "ok", "count": len(page), "total_matched": len(entries), "items": page}


def _format_media_row(
    *,
    kind: str,
    media_id: str,
    profile: str,
    project_id: str | None,
    model: str | None,
    aspect: str | None,
    duration: float | None,
    prompt: str | None,
    local_path: str | None,
    created_at: str,
) -> dict[str, Any]:
    short_prompt = None
    if prompt:
        short_prompt = prompt if len(prompt) <= 160 else f"{prompt[:157]}..."
    rec: dict[str, Any] = {
        "media_id": media_id,
        "kind": kind,
        "profile": profile,
        "project_id": project_id,
        "model": model,
        "aspect": aspect,
        "prompt": short_prompt,
        "local_path": local_path,
        "file_exists": bool(local_path and Path(local_path).is_file()),
        "created_at": created_at,
    }
    if duration is not None:
        rec["duration"] = duration
    return rec


def _matches_query(rec: dict[str, Any], full_prompt: str | None, needle: str | None) -> bool:
    if needle is None:
        return True
    haystack = " ".join(
        str(part)
        for part in (
            rec.get("media_id"),
            rec.get("profile"),
            rec.get("model"),
            rec.get("local_path"),
            full_prompt,
        )
        if part
    ).lower()
    return needle in haystack


async def _set_pool_profile_proxy(
    scheduler: AccountPoolScheduler, profile: str, proxy: str | None
) -> dict[str, Any]:
    if not proxy or not proxy.strip():
        return common._bad_param(  # pyright: ignore[reportPrivateUsage]
            "Proxy Required",
            "action='set_proxy' requires a proxy URL (scheme://host:port).",
        )
    try:
        normalized = await scheduler.set_proxy(profile, proxy)
    except ValueError as exc:
        return common._bad_param("Invalid Proxy", str(exc))  # pyright: ignore[reportPrivateUsage]
    return {
        "status": "ok",
        "action": "set_proxy",
        "profile": profile,
        "proxy": normalized,
        "egress_group": normalized,
    }


@server.tool(
    name="gflow_plus_submit_upscale",
    description=(
        "Submit a non-blocking image or video upscale job into the multi-account pool and "
        "return immediately with a job_id (avoids 50s MCP timeouts). Automatically routes to "
        "the account that owns media_id via the local catalog and reuses its warm browser. "
        "Image upscale (2k/4k) and video 1080p/720p/270p are free; video 4k spends Ultra credits. "
        "out_file and out_dir, if given, must resolve inside the configured output directory "
        "(GFLOW_CLI_OUTPUT_DIR)."
    ),
)
@common._guarded  # pyright: ignore[reportPrivateUsage]
async def gflow_plus_submit_upscale(
    media_id: Annotated[
        str, Field(description="Flow media UUID of the image or video to upscale.")
    ],
    *,
    media_kind: _MediaKind = "image",
    scale: _UpscaleScale = None,
    project_id: str | None = None,
    out_file: core._OutFile = None,  # pyright: ignore[reportPrivateUsage]
    out_dir: core._OutDir = None,  # pyright: ignore[reportPrivateUsage]
    profile: core._Profile = None,  # pyright: ignore[reportPrivateUsage]
    label: core._Label = None,  # pyright: ignore[reportPrivateUsage]
    skip_if_exists: core._SkipIfExists = True,  # pyright: ignore[reportPrivateUsage]
) -> dict[str, Any]:
    """Enqueue an image or video upscale job in the owning profile's background lane."""
    outputs: dict[str, Any] = {"output_file": out_file, "out_dir": out_dir}
    if (refused := core._confine_outputs(outputs)) is not None:  # pyright: ignore[reportPrivateUsage]
        return refused

    task_type = "upscale_image" if media_kind == "image" else "upscale_video"
    resolved_scale = (scale or ("2k" if media_kind == "image" else "1080p")).strip().lower()
    payload: dict[str, Any] = {"media_id": media_id, "scale": resolved_scale}
    if project_id:
        payload["project_id"] = project_id
    if outputs["output_file"]:
        payload["output_file"] = outputs["output_file"]
    if outputs["out_dir"]:
        payload["out_dir"] = outputs["out_dir"]

    try:
        job = await core._pool().submit_job(  # pyright: ignore[reportPrivateUsage]
            kind="upscale",
            task_type=task_type,
            payload=payload,
            label=label,
            preferred_profile=profile,
            skip_if_exists=skip_if_exists,
        )
    except QueueSchemaError as exc:
        return common._bad_param("Invalid Upscale", exc.detail or str(exc))  # pyright: ignore[reportPrivateUsage]
    return {"status": "ok", "job": job.to_brief_dict()}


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
@common._guarded  # pyright: ignore[reportPrivateUsage]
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
    out_file: core._OutFile = None,  # pyright: ignore[reportPrivateUsage]
    out_dir: core._OutDir = None,  # pyright: ignore[reportPrivateUsage]
    profile: core._Profile = None,  # pyright: ignore[reportPrivateUsage]
    label: core._Label = None,  # pyright: ignore[reportPrivateUsage]
    skip_if_exists: core._SkipIfExists = True,  # pyright: ignore[reportPrivateUsage]
) -> dict[str, Any]:
    """Enqueue a single-segment video extend job in the owning profile's background lane."""
    outputs: dict[str, Any] = {"output_file": out_file, "out_dir": out_dir}
    if (refused := core._confine_outputs(outputs)) is not None:  # pyright: ignore[reportPrivateUsage]
        return refused

    payload: dict[str, Any] = {"media_id": media_id, "prompt": prompt}
    for key, val in (
        ("aspect", aspect),
        ("project_id", project_id),
        ("max_credits", max_credits),
        ("output_file", outputs["output_file"]),
        ("out_dir", outputs["out_dir"]),
    ):
        if val is not None:
            payload[key] = val

    try:
        job = await core._pool().submit_job(  # pyright: ignore[reportPrivateUsage]
            kind="extend",
            task_type="extend_video",
            payload=payload,
            label=label,
            preferred_profile=profile,
            skip_if_exists=skip_if_exists,
        )
    except QueueSchemaError as exc:
        return common._bad_param("Invalid Extend", exc.detail or str(exc))  # pyright: ignore[reportPrivateUsage]
    return {"status": "ok", "job": job.to_brief_dict()}


@server.tool(
    name="gflow_plus_retry_job",
    description=(
        "Re-submit one failed/cancelled pool job or every failed/cancelled job in a batch. "
        "Safety guard: refuses jobs with may_have_spent=true or status='indeterminate' unless "
        "force_spent=true is explicitly passed, preventing accidental double-billing."
    ),
)
@common._guarded  # pyright: ignore[reportPrivateUsage]
async def gflow_plus_retry_job(
    *,
    job_id: str | None = None,
    batch_id: str | None = None,
    force_spent: Annotated[
        bool,
        Field(
            description=(
                "Set true only after verifying on Flow that an indeterminate job was not billed."
            )
        ),
    ] = False,
    profile: core._Profile = None,  # pyright: ignore[reportPrivateUsage]
) -> dict[str, Any]:
    """Retry failed or cancelled pool jobs safely."""
    return await core._pool().retry_jobs(  # pyright: ignore[reportPrivateUsage]
        job_id=job_id,
        batch_id=batch_id,
        force_spent=force_spent,
        preferred_profile=profile,
    )


async def _set_active_pool_profiles(
    scheduler: AccountPoolScheduler, action: str, profiles: list[str] | str | None
) -> dict[str, Any]:
    if isinstance(profiles, str):
        parsed = [part.strip() for part in profiles.split(",") if part.strip()]
    elif isinstance(profiles, list):
        parsed = [str(part).strip() for part in profiles if str(part).strip()]
    else:
        parsed = []
    if not parsed:
        return common._bad_param(  # pyright: ignore[reportPrivateUsage]
            "Profiles Required",
            f"action={action!r} requires a non-empty profiles list or comma-separated string.",
        )
    try:
        res = await scheduler.set_active_profiles(parsed)
    except ValueError as exc:
        return common._bad_param("Invalid Profiles", str(exc))  # pyright: ignore[reportPrivateUsage]
    return {"status": "ok", "action": action, **res}


@server.tool(
    name="gflow_plus_profile_control",
    description=(
        "Manage multi-account pool lanes without restarting MCP (zero credits): clear "
        "cooldowns, headlessly renew a profile's Flow session, temporarily exclude/include "
        "an account, atomically switch the active set (set-active / set_active), bind/clear "
        "per-profile residential proxies (set_proxy/clear_proxy), or close idle warm Chrome "
        "windows."
    ),
)
@common._guarded  # pyright: ignore[reportPrivateUsage]
async def gflow_plus_profile_control(
    action: _ControlAction,
    *,
    profile: Annotated[
        str | None,
        Field(
            description=(
                "Target profile name; omit or pass '*' for clear_cooldown/close_browser/"
                "clear_proxy on all."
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
) -> dict[str, Any]:
    """Perform a runtime maintenance action on one or all pool profiles."""
    scheduler = core._pool().scheduler  # pyright: ignore[reportPrivateUsage]
    if action in ("set-active", "set_active"):
        return await _set_active_pool_profiles(scheduler, action, profiles)
    if action == "clear_cooldown":
        cleared = scheduler.clear_cooldown(profile)
        return {"status": "ok", "action": action, "profile": profile or "*", "cleared": cleared}
    if action == "close_browser":
        closed = await scheduler.close_warm_browsers(profile)
        return {"status": "ok", "action": action, "profile": profile or "*", "closed": closed}
    if action == "clear_proxy":
        cleared = await scheduler.clear_proxy(profile)
        return {"status": "ok", "action": action, "profile": profile or "*", "cleared": cleared}
    if action == "clear_sticky_project":
        cleared = scheduler.clear_sticky_project(profile)
        return {"status": "ok", "action": action, "profile": profile or "*", "cleared": cleared}
    if not profile or profile == "*":
        return common._bad_param(  # pyright: ignore[reportPrivateUsage]
            "Profile Required",
            f"action={action!r} requires a specific profile name.",
        )
    if action == "set_proxy":
        return await _set_pool_profile_proxy(scheduler, profile, proxy)
    if action in ("include", "exclude"):
        disabled = action == "exclude"
        scheduler.set_disabled(profile, disabled=disabled)
        if disabled:
            await scheduler.close_warm_browsers(profile)
        return {"status": "ok", "action": action, "profile": profile, "disabled": disabled}
    info = await scheduler.renew_profile(profile)
    return {"status": "ok", "action": action, "profile": profile, "account": info}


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
@common._guarded  # pyright: ignore[reportPrivateUsage]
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
    scheduler = core._pool().scheduler  # pyright: ignore[reportPrivateUsage]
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
        return common._bad_param("Invalid Sync Source", str(exc))  # pyright: ignore[reportPrivateUsage]


@server.tool(
    name="gflow_plus_list_media",
    description=(
        "Search or list recently generated images and videos across ALL accounts in the local "
        "gflow.db catalog (zero credits, no browser). Returns media_id, owning profile, "
        "project_id, local_path, file_exists, model, aspect, duration, and prompt snippet so "
        "you can directly feed results into upscale, extend, assemble, or trash."
    ),
)
@common._guarded  # pyright: ignore[reportPrivateUsage]
async def gflow_plus_list_media(
    *,
    kind: Annotated[
        Literal["all", "image", "video"], Field(description="Filter by media type.")
    ] = "all",
    profile: Annotated[
        str | None, Field(description="Filter to one profile; omit for all accounts.")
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
    return query_cross_account_media(
        kind=kind,
        profile=profile,
        query=query,
        limit=limit,
        offset=offset,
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
@common._guarded  # pyright: ignore[reportPrivateUsage]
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
) -> dict[str, Any]:
    """Return indexed read-only progress metrics for all jobs, one batch, or a label pattern."""
    settings = get_settings()
    worker_db = settings.db_path or (settings.home / "gflow.db")
    try:
        return build_progress_report(
            get_plus_settings().resolved_state_db_path(),
            batch_id=batch_id,
            label=label,
            worker_db_path=worker_db,
        )
    except ValueError as exc:
        return common._bad_param("Invalid Progress Filter", str(exc))  # pyright: ignore[reportPrivateUsage]
