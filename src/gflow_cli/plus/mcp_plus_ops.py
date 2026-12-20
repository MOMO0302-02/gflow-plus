"""Extended operational, workflow, and cross-account media MCP tools for gflow-plus.

Kept in a dedicated module alongside ``mcp_plus.py`` so each file stays concise.
All generation/edit submissions return immediately with a ``job_id`` and execute
in the background per-profile warm browser pool.
"""

from __future__ import annotations

import asyncio
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Annotated, Any, Literal

from pydantic import Field

from gflow_cli._cli_helpers import _FLOW_ID_RE  # pyright: ignore[reportPrivateUsage]
from gflow_cli.config import get_settings
from gflow_cli.data.store import DataStore
from gflow_cli.errors import QueueSchemaError
from gflow_cli.mcp import tools as common
from gflow_cli.mcp.server import server
from gflow_cli.plus import mcp_plus as core
from gflow_cli.plus.config import get_plus_settings
from gflow_cli.plus.pool.media_recovery import recover_pool_media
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


_CROSS_ACCOUNT_MEDIA_SQL = """
    SELECT
        a.flow_media_id    AS media_id,
        a.kind             AS kind,
        a.profile_name     AS profile,
        a.flow_project_id  AS project_id,
        op.prompt          AS prompt,
        a.aspect_ratio     AS aspect,
        a.model            AS model,
        a.duration_seconds AS duration,
        a.created_at       AS created_at,
        lfa.latest_path    AS local_path,
        COUNT(*) OVER()    AS total_matched
    FROM assets a
    LEFT JOIN (
        SELECT oa2.asset_id, MAX(o2.prompt) AS prompt
          FROM operation_assets oa2
          JOIN operations o2 ON o2.id = oa2.operation_id
         WHERE oa2.role = 'output'
         GROUP BY oa2.asset_id
    ) op ON op.asset_id = a.id
    LEFT JOIN (
        SELECT
            asset_id,
            (
                SELECT lf2.path
                FROM local_files lf2
                WHERE lf2.asset_id = lf.asset_id
                  AND lf2.superseded_at IS NULL
                ORDER BY lf2.created_at DESC, lf2.id DESC
                LIMIT 1
            ) AS latest_path
        FROM local_files lf
        WHERE lf.superseded_at IS NULL
        GROUP BY lf.asset_id
    ) lfa ON lfa.asset_id = a.id
    WHERE a.kind IN ('image', 'video')
      AND (:kind IS NULL OR a.kind = :kind)
      AND (:profile IS NULL OR a.profile_name = :profile)
      AND (:project_id IS NULL OR a.flow_project_id = :project_id)
      AND (
          :pattern IS NULL
          OR LOWER(
              COALESCE(a.flow_media_id, '') || ' ' ||
              COALESCE(a.profile_name, '') || ' ' ||
              COALESCE(a.model, '') || ' ' ||
              COALESCE(lfa.latest_path, '') || ' ' ||
              COALESCE(op.prompt, '')
          ) LIKE :pattern ESCAPE '\\'
      )
    ORDER BY a.created_at DESC
    LIMIT :limit OFFSET :offset
"""


def _like_pattern(query: str | None) -> str | None:
    if not query or not query.strip():
        return None
    escaped = query.strip().lower().replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"%{escaped}%"


def query_cross_account_media(
    *,
    kind: Literal["all", "image", "video"] = "all",
    profile: str | None = None,
    project_id: str | None = None,
    query: str | None = None,
    limit: int = 20,
    offset: int = 0,
) -> dict[str, Any]:
    """Query the local ``gflow.db`` media catalog in SQL across all accounts or one profile."""
    settings = get_settings()
    db_path = settings.db_path or (settings.home / "gflow.db")
    if not db_path.is_file():
        return {"status": "ok", "count": 0, "total_matched": 0, "items": []}

    capped_limit = max(1, min(limit, 200))
    safe_offset = max(0, offset)
    params: dict[str, Any] = {
        "kind": None if kind == "all" else kind,
        "profile": profile,
        "project_id": project_id,
        "pattern": _like_pattern(query),
        "limit": capped_limit,
        "offset": safe_offset,
    }
    try:
        with DataStore.open_readonly(db_path) as store:
            rows = store.conn.execute(_CROSS_ACCOUNT_MEDIA_SQL, params).fetchall()
    except sqlite3.OperationalError:
        return {"status": "ok", "count": 0, "total_matched": 0, "items": []}

    total_matched = int(rows[0]["total_matched"]) if rows else 0
    items = [
        _format_media_row(
            kind=str(r["kind"]),
            media_id=str(r["media_id"]),
            profile=str(r["profile"]),
            project_id=str(r["project_id"]) if r["project_id"] is not None else None,
            model=str(r["model"]) if r["model"] is not None else None,
            aspect=str(r["aspect"]) if r["aspect"] is not None else None,
            duration=float(r["duration"]) if r["duration"] is not None else None,
            prompt=str(r["prompt"]) if r["prompt"] is not None else None,
            local_path=str(r["local_path"]) if r["local_path"] is not None else None,
            created_at=datetime.fromisoformat(str(r["created_at"])).isoformat(),
        )
        for r in rows
    ]
    return {"status": "ok", "count": len(items), "total_matched": total_matched, "items": items}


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
        "Image upscale 2k and video 1080p/720p/270p are free; image 4k/8k and video 4k are "
        "Ultra-only and may spend credits. "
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
    outputs: dict[str, Any] = {
        "output_file": out_file,
        "out_dir": out_dir,
        "project_id": project_id,
    }
    if (refused := core._confine_outputs(outputs, local_only=(media_kind == "video"))) is not None:  # pyright: ignore[reportPrivateUsage]
        return refused

    task_type = "upscale_image" if media_kind == "image" else "upscale_video"
    resolved_scale = (scale or ("2k" if media_kind == "image" else "1080p")).strip().lower()
    payload: dict[str, Any] = {"media_id": media_id, "scale": resolved_scale}
    if outputs["project_id"]:
        payload["project_id"] = outputs["project_id"]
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
    outputs: dict[str, Any] = {
        "output_file": out_file,
        "out_dir": out_dir,
        "project_id": project_id,
    }
    if (refused := core._confine_outputs(outputs, local_only=True)) is not None:  # pyright: ignore[reportPrivateUsage]
        return refused

    payload: dict[str, Any] = {"media_id": media_id, "prompt": prompt}
    for key, val in (
        ("aspect", aspect),
        ("project_id", outputs["project_id"]),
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
        "Re-submit one failed/cancelled job_id, a list of job_ids, a batch_id, or jobs matching "
        "a SQL LIKE label pattern. Safety guard: refuses jobs with may_have_spent=true or "
        "status='indeterminate' unless force_spent=true is explicitly passed, and skips "
        "already-superseded jobs to prevent double-billing."
    ),
)
@common._guarded  # pyright: ignore[reportPrivateUsage]
async def gflow_plus_retry_job(
    *,
    job_id: str | None = None,
    job_ids: core._JobIds = None,  # pyright: ignore[reportPrivateUsage]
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
    profile: core._Profile = None,  # pyright: ignore[reportPrivateUsage]
    skip_if_exists: core._SkipIfExists = True,  # pyright: ignore[reportPrivateUsage]
) -> dict[str, Any]:
    """Retry failed or cancelled pool jobs safely."""
    return await core._pool().retry_jobs(  # pyright: ignore[reportPrivateUsage]
        job_id=job_id,
        job_ids=job_ids,
        batch_id=batch_id,
        label=label,
        force_spent=force_spent,
        preferred_profile=profile,
        skip_if_exists=skip_if_exists,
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


async def _dispatch_single_profile_action(
    scheduler: AccountPoolScheduler,
    action: str,
    *,
    profile: str,
    proxy: str | None,
    project_id: str | None,
) -> dict[str, Any]:
    if action == "set_proxy":
        return await _set_pool_profile_proxy(scheduler, profile, proxy)
    if action == "set_sticky_project":
        if not project_id or not project_id.strip():
            return common._bad_param(  # pyright: ignore[reportPrivateUsage]
                "Project ID Required",
                "action='set_sticky_project' requires a Flow project_id.",
            )
        pid = project_id.strip()
        if not _FLOW_ID_RE.fullmatch(pid):
            return common._bad_param(  # pyright: ignore[reportPrivateUsage]
                "Invalid Project ID",
                f"project_id {pid!r} must be 1-128 letters, digits, or hyphens.",
            )
        scheduler.set_sticky_project(profile, pid)
        return {"status": "ok", "action": action, "profile": profile, "project_id": pid}
    if action in ("include", "exclude"):
        disabled = action == "exclude"
        scheduler.set_disabled(profile, disabled=disabled)
        if disabled:
            await scheduler.close_warm_browsers(profile)
        return {"status": "ok", "action": action, "profile": profile, "disabled": disabled}
    if action == "refresh":
        info = await scheduler.refresh_profile(profile)
        return {"status": "ok", "action": action, "profile": profile, "account": info}
    info = await scheduler.renew_profile(profile)
    return {"status": "ok", "action": action, "profile": profile, "account": info}


async def _dispatch_mcp_profile_action(
    scheduler: AccountPoolScheduler,
    action: str,
    *,
    profile: str | None,
    profiles: list[str] | str | None,
    proxy: str | None,
    project_id: str | None,
) -> dict[str, Any]:
    if action in ("set-active", "set_active"):
        return await _set_active_pool_profiles(scheduler, action, profiles)
    if action == "prune":
        pruned = scheduler.prune_stale_accounts()
        return {"status": "ok", "action": action, "pruned": pruned, "pruned_count": len(pruned)}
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
    return await _dispatch_single_profile_action(
        scheduler, action, profile=profile, proxy=proxy, project_id=project_id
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
@common._guarded  # pyright: ignore[reportPrivateUsage]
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
    scheduler = core._pool().scheduler  # pyright: ignore[reportPrivateUsage]
    try:
        return await _dispatch_mcp_profile_action(
            scheduler,
            action,
            profile=profile,
            profiles=profiles,
            proxy=proxy,
            project_id=project_id,
        )
    except ValueError as exc:
        return common._bad_param("Invalid Profile", str(exc))  # pyright: ignore[reportPrivateUsage]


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
@common._guarded  # pyright: ignore[reportPrivateUsage]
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
    manager = core._pool()  # pyright: ignore[reportPrivateUsage]
    try:
        batches = await asyncio.to_thread(manager.store.list_batches, limit=limit, status=status)
    except ValueError as exc:
        return common._bad_param("Invalid Batch Filter", str(exc))  # pyright: ignore[reportPrivateUsage]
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
@common._guarded  # pyright: ignore[reportPrivateUsage]
async def gflow_plus_recover_media(
    *,
    job_id: str | None = None,
    media_id: str | None = None,
    profile: core._Profile = None,  # pyright: ignore[reportPrivateUsage]
    out_file: core._OutFile = None,  # pyright: ignore[reportPrivateUsage]
    out_dir: core._OutDir = None,  # pyright: ignore[reportPrivateUsage]
) -> dict[str, Any]:
    """Recover an already-generated pool job or Flow media asset at 0 credits."""
    outputs: dict[str, Any] = {"output_file": out_file, "out_dir": out_dir}
    if (refused := core._confine_outputs(outputs)) is not None:  # pyright: ignore[reportPrivateUsage]
        return refused
    manager = core._pool()  # pyright: ignore[reportPrivateUsage]
    return await recover_pool_media(
        manager,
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
        return common._bad_param("Invalid Progress Filter", str(exc))  # pyright: ignore[reportPrivateUsage]
