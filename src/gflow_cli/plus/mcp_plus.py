"""MCP tools for gflow-cli Plus multi-account pool and non-blocking batches.

Every generation tool here returns in milliseconds with a ``job_id`` or
``batch_id`` and executes in background per-profile lanes (1 lane per account,
staggered Chrome launch, Windows taskbar stealth, automatic non-charged
failover). Agents poll with ``gflow_plus_job_status`` or
``gflow_plus_wait_jobs`` (hard-capped at 35s), completely avoiding 50s MCP
client timeouts.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Annotated, Any, Literal, cast

from pydantic import Field

from gflow_cli._cli_helpers import _FLOW_ID_RE  # pyright: ignore[reportPrivateUsage]
from gflow_cli.errors import QueueSchemaError
from gflow_cli.mcp import tools as common
from gflow_cli.mcp.out_file import network_input_is_refused
from gflow_cli.mcp.server import server
from gflow_cli.plus.batch_runner import load_manifest_items
from gflow_cli.plus.pool._errors import (
    NOT_FOUND_TYPE,
    POOL_UNHEALTHY_TYPE,
    build_pool_warning,
    problem_envelope,
)
from gflow_cli.plus.pool.manager import IncludeJobsMode, PoolJobManager, get_pool_manager
from gflow_cli.plus.pool.models import JobStatus
from gflow_cli.plus.win_stealth import hide_offscreen_chrome_windows

PLUS_SPEND_TOOLS: tuple[str, ...] = (
    "gflow_plus_submit_image",
    "gflow_plus_submit_video",
    "gflow_plus_submit_batch",
    "gflow_plus_submit_upscale",
    "gflow_plus_submit_extend",
    "gflow_plus_retry_job",
)

_ImageAspect = Annotated[
    str,
    Field(
        description=(
            "Aspect ratio: 9:16 (portrait), 16:9, 1:1, 4:3 or 3:4; also 2:3, 3:2, 4:5, 5:4, "
            "21:9, 1:4, 4:1, 1:8 or 8:1 with model nano3 or nano2."
        )
    ),
]
_VideoAspect = Annotated[str, Field(description="Aspect ratio: 9:16 (portrait) or 16:9.")]
_ImageModel = Annotated[
    str,
    Field(
        description=(
            "Image model alias: nano3 (Nano Banana 3, default, up to 14 refs, 1k/2k), "
            "nano2 (Nano Banana 2.1), or nano2-lite (nano-pro retired by Flow 2026-12-22; "
            "gflow models)."
        )
    ),
]
_ImageResolution = Annotated[
    str | None,
    Field(description="Native image resolution for Nano Banana 3: '1k' or '2k' (default 1k)."),
]
_ThinkingLevel = Annotated[
    str | None,
    Field(description="Image thinking level: 'low', 'medium', or 'high' (default model setting)."),
]
_VideoResolution = Annotated[
    str | None,
    Field(
        description=("Video resolution for Omni models: '360p' or '720p' (default Flow setting).")
    ),
]
_VideoModel = Annotated[
    str,
    Field(
        description=(
            "Video model alias: omni-1.2-flash (up to 15s) or veo-lite (up to 8s); "
            "omni-flash, veo-fast and veo-quality were retired by Flow (gflow models lists them)."
        )
    ),
]
_EntityIds = Annotated[
    list[str] | None,
    Field(
        description=(
            "Saved character entity ids to attach. On flow.google.com each id needs its "
            "display name at the same position in reference_entity_names; "
            "gflow_character_list returns both."
        )
    ),
]
_EntityNames = Annotated[
    list[str] | None,
    Field(description="Display name of each reference_entities id, same order."),
]
_OutFile = Annotated[
    str | None,
    Field(
        description=(
            "File to save the result to, inside the configured output directory (absolute, "
            "or relative to it). With skip_if_exists, a non-empty file already there is kept "
            "and the job is skipped without spending credits."
        )
    ),
]
_OutDir = Annotated[
    str | None, Field(description="Folder to save results in when out_file is not given.")
]
_Profile = Annotated[
    str | None,
    Field(
        description=(
            "Prefer this saved profile. Media edits are pinned to the owning profile. "
            "Omit to let the pool select an eligible lane and apply shared egress pacing."
        )
    ),
]
_Label = Annotated[str | None, Field(description="Your own name for the job, shown in status.")]
_SkipIfExists = Annotated[
    bool, Field(description="Skip when out_file already exists and is non-empty.")
]
_JobIds = Annotated[list[str] | None, Field(description="job_id values from the submit tools.")]
_BatchId = Annotated[str | None, Field(description="batch_id from gflow_plus_submit_batch.")]
_FailIfUnhealthy = Annotated[
    bool,
    Field(
        description=(
            "When true, fail fast with a 503 error instead of queueing when healthy_profiles == 0."
        )
    ),
]


def _pool() -> PoolJobManager:
    """The pool, adopting orphaned jobs once on first access (periodic loop handles the rest)."""
    manager = get_pool_manager()
    if not manager._startup_recovered:  # pyright: ignore[reportPrivateUsage]
        manager.recover_orphans()
        manager._startup_recovered = True  # pyright: ignore[reportPrivateUsage]
    return manager


def _check_pool_health_gate(
    manager: PoolJobManager, *, fail_if_unhealthy: bool
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """Return ``(refusal_envelope, pool_warning)`` for submit tools."""
    warning = build_pool_warning(manager.scheduler)
    if warning is None:
        return None, None
    if fail_if_unhealthy:
        reasons = ", ".join(warning["reasons"])
        return (
            problem_envelope(
                "Pool Unhealthy",
                f"No healthy profiles available ({reasons}). {warning['hint']}",
                status=503,
                problem_type=POOL_UNHEALTHY_TYPE,
                next_action="wait",
                extra={"pool_warning": warning},
            ),
            warning,
        )
    return None, warning


def _validate_project_id_fields(item: dict[str, Any]) -> dict[str, Any] | None:
    for proj_key in ("project_id", "project"):
        raw_proj = item.get(proj_key)
        if raw_proj is None:
            continue
        proj_str = str(raw_proj).strip()
        if not proj_str:
            continue
        if not _FLOW_ID_RE.fullmatch(proj_str):
            return common._bad_param(  # pyright: ignore[reportPrivateUsage]
                "Invalid Project ID",
                f"{proj_key} {proj_str!r} must be 1-128 letters, digits, or hyphens.",
            )
        item[proj_key] = proj_str
    return None


def _is_video_batch_item(item: dict[str, Any]) -> bool:
    raw_kind = str(item.get("kind") or "").strip().lower()
    raw_mode = str(item.get("mode") or item.get("task_type") or "").strip().lower()
    if raw_kind in ("image", "upscale_image") or raw_mode in ("t2i", "i2i", "upscale_image"):
        return False
    if raw_kind == "upscale":
        media_kind = str(item.get("media_kind") or "").strip().lower()
        if media_kind == "video":
            return True
        if media_kind == "image":
            return False
        scale = str(item.get("scale") or "").strip().lower()
        return scale in ("1080p", "720p", "270p")
    return True


def _reject_network_inputs(item: dict[str, Any]) -> dict[str, Any] | None:
    """Refuse UNC/device/NT-namespace input file paths outside allowed output roots (#2118)."""
    from gflow_cli.api.video import is_media_uuid
    from gflow_cli.config import get_settings, resolve_allowed_output_dirs
    from gflow_cli.plus.pool.workflows import is_job_ref

    roots = resolve_allowed_output_dirs(get_settings())
    for key in ("start_image", "end_image", "ref_paths", "reference_images", "reference_videos"):
        val: object = item.get(key)
        paths: list[object] = (
            [val]
            if isinstance(val, str)
            else (list(cast("list[object]", val)) if isinstance(val, list) else [])
        )
        for raw in paths:
            if not isinstance(raw, str) or is_media_uuid(raw) or is_job_ref(raw):
                continue
            if all(network_input_is_refused(raw, r) for r in roots):
                return problem_envelope(
                    "Invalid Input Path",
                    f"{key} '{raw}' is a network path; use a local file.",
                )
    return None


def _confine_outputs(item: dict[str, Any], *, local_only: bool = False) -> dict[str, Any] | None:
    """Confine an item's write paths to the output directory and validate ``project_id``."""
    if (bad_proj := _validate_project_id_fields(item)) is not None:
        return bad_proj
    if (bad_in := _reject_network_inputs(item)) is not None:
        return bad_in
    for key in ("out_file", "output_file"):
        if item.get(key):
            resolved = common._resolve_out_file(str(item[key]), local_only=local_only)  # pyright: ignore[reportPrivateUsage]
            if isinstance(resolved, dict):
                return resolved
            item[key] = resolved
    if item.get("out_dir"):
        try:
            confined = common._confine_to_output_dir(str(item["out_dir"]))  # pyright: ignore[reportPrivateUsage]
        except ValueError as exc:
            return common._bad_param("Invalid Output", str(exc))  # pyright: ignore[reportPrivateUsage]
        if confined.is_file():
            return common._bad_param(  # pyright: ignore[reportPrivateUsage]
                "Invalid Output",
                f"out_dir '{item['out_dir']}' is an existing file, not a directory.",
            )
        item["out_dir"] = str(confined)
    return None


@server.tool(
    name="gflow_plus_health",
    description=(
        "Check health, credit balances, cooldowns, and recommended image/video lanes "
        "across all saved Flow profiles. Zero credits spent. Defaults to refresh=false "
        "(cached, instant, never evicts warm browsers); pass refresh='stale' to refresh "
        "only expired caches or refresh=true to force-refresh all idle profiles."
    ),
)
@common._guarded  # pyright: ignore[reportPrivateUsage]
async def gflow_plus_health(
    *,
    refresh: Annotated[
        bool | Literal["stale"],
        Field(
            description=(
                "false (default): read cached state without launching browsers; "
                "'stale': refresh only profiles past credit_cache_ttl_s; "
                "true: force-refresh all idle profiles."
            )
        ),
    ] = False,
    renew: bool = False,
    compact: Annotated[
        bool, Field(description="Omit static config knobs and verbose profile fields.")
    ] = False,
) -> dict[str, Any]:
    """Inspect all profiles in the multi-account pool."""
    manager = _pool()
    if refresh is True:
        await manager.scheduler.refresh_credits(force=True, renew=renew)
    elif refresh == "stale":
        await manager.scheduler.refresh_credits(force=False, renew=renew)
    return manager.scheduler.health_report(compact=compact)


@server.tool(
    name="gflow_plus_pool_status",
    description=(
        "Read cached multi-account lane status, active job counts, and recommended "
        "profiles without opening a browser or hitting the network."
    ),
)
@common._guarded  # pyright: ignore[reportPrivateUsage]
async def gflow_plus_pool_status(
    *,
    compact: Annotated[
        bool, Field(description="Omit static config knobs and scheduling hints.")
    ] = False,
) -> dict[str, Any]:
    """Return instant cached pool status."""
    manager = _pool()
    report = manager.scheduler.health_report(compact=compact)
    return {
        **report,
        "recent_jobs_count": manager.store.count_recent_jobs(limit=20),
        "active_jobs": manager.active_job_count(),
    }


@server.tool(
    name="gflow_plus_submit_image",
    description=(
        "Submit an image generation job (t2i or i2i) into the multi-account pool and "
        "return immediately with a job_id (never hits 50s MCP timeouts). Automatically "
        "picks an idle healthy profile, staggers Chrome launch, hides taskbar icons on "
        "Windows, and fails over to another account on non-charged errors. out_file and "
        "out_dir, if given, must resolve inside the configured output directory "
        "(GFLOW_CLI_OUTPUT_DIR); relative paths are taken from it."
    ),
)
@common._guarded  # pyright: ignore[reportPrivateUsage]
async def gflow_plus_submit_image(
    prompt: str,
    *,
    aspect: _ImageAspect = "9:16",
    model: _ImageModel = "nano3",
    count: int = 1,
    resolution: _ImageResolution = None,
    thinking_level: _ThinkingLevel = None,
    ref_paths: Annotated[
        list[str] | None,
        Field(description="Local reference image paths; given, the job is image-to-image."),
    ] = None,
    reference_entities: _EntityIds = None,
    reference_entity_names: _EntityNames = None,
    out_file: _OutFile = None,
    out_dir: _OutDir = None,
    project_id: str | None = None,
    project_name: str | None = None,
    profile: _Profile = None,
    label: _Label = None,
    skip_if_exists: _SkipIfExists = True,
    fail_if_unhealthy: _FailIfUnhealthy = False,
) -> dict[str, Any]:
    """Enqueue one image generation job into the multi-account pool."""
    outputs: dict[str, Any] = {
        "output_file": out_file,
        "out_dir": out_dir,
        "project_id": project_id,
        "ref_paths": ref_paths,
    }
    if (refused := _confine_outputs(outputs)) is not None:
        return refused
    manager = _pool()
    health_refusal, warning = _check_pool_health_gate(manager, fail_if_unhealthy=fail_if_unhealthy)
    if health_refusal is not None:
        return health_refusal
    payload: dict[str, Any] = {
        "prompt": prompt,
        "aspect": aspect,
        "model": model,
        "count": count,
    }
    for key, val in (
        ("resolution", resolution),
        ("thinking_level", thinking_level),
        ("ref_paths", ref_paths or None),
        ("reference_entities", reference_entities or None),
        ("reference_entity_names", reference_entity_names or None),
        ("output_file", outputs["output_file"] or None),
        ("out_dir", outputs["out_dir"] or None),
        ("project_id", outputs["project_id"] or None),
        ("project_name", project_name or None),
    ):
        if val is not None:
            payload[key] = val

    task_type = "i2i" if ref_paths else "t2i"
    try:
        job = await manager.submit_job(
            kind="image",
            task_type=task_type,
            payload=payload,
            label=label,
            preferred_profile=profile,
            skip_if_exists=skip_if_exists,
        )
    except QueueSchemaError as exc:
        return common._bad_param("Invalid Image Request", exc.detail or str(exc))  # pyright: ignore[reportPrivateUsage]
    resp: dict[str, Any] = {"status": "ok", "job": job.to_public_dict()}
    if warning is not None:
        resp["pool_warning"] = warning
    return resp


@server.tool(
    name="gflow_plus_submit_video",
    description=(
        "Submit a video generation job (t2v, i2v, or r2v) into the multi-account pool and "
        "return immediately with a job_id (never hits 50s MCP timeouts). Defaults to 9:16 "
        "and omni-1.2-flash, picks the highest-credit idle profile, and fails over only "
        "when guaranteed uncharged. out_file and out_dir, if given, must resolve inside "
        "the configured output directory (GFLOW_CLI_OUTPUT_DIR); relative paths are "
        "taken from it."
    ),
)
@common._guarded  # pyright: ignore[reportPrivateUsage]
async def gflow_plus_submit_video(
    prompt: str,
    *,
    mode: Annotated[
        Literal["t2v", "i2v", "r2v"] | None,
        Field(
            description=(
                "t2v text only, i2v from start_image, r2v from reference images or "
                "characters; omitted, it follows from the inputs."
            )
        ),
    ] = None,
    aspect: _VideoAspect = "9:16",
    model: _VideoModel = "omni-1.2-flash",
    duration: Annotated[
        int | None, Field(description="Seconds; the model's default when omitted.")
    ] = None,
    resolution: _VideoResolution = None,
    count: int = 1,
    max_credits: Annotated[
        int | None,
        Field(ge=0, description="Refuse to submit when Flow quotes more credits than this."),
    ] = None,
    start_image: Annotated[str | None, Field(description="Local first-frame image (i2v).")] = None,
    end_image: Annotated[str | None, Field(description="Local last-frame image (i2v).")] = None,
    reference_images: Annotated[
        list[str] | None, Field(description="Local reference image paths (r2v).")
    ] = None,
    reference_videos: Annotated[
        list[str] | None,
        Field(
            description=(
                "Reference video (r2v, at most 1): local .mp4/.mov/.m4v/.3gp/.avi path or "
                "existing Flow video media_id UUID (reused without re-uploading when in the "
                "owning project). Cannot be combined with start_image/end_image or duration "
                "(Flow fixes output length to the reference video)."
            )
        ),
    ] = None,
    reference_entities: _EntityIds = None,
    reference_entity_names: _EntityNames = None,
    strip_audio: Annotated[
        bool,
        Field(
            description=(
                "Remux reference_videos without audio tracks into a temp file before upload "
                "(valid only when reference_videos is supplied; source file is untouched)."
            )
        ),
    ] = False,
    out_file: _OutFile = None,
    out_dir: _OutDir = None,
    project_id: str | None = None,
    project_name: str | None = None,
    profile: _Profile = None,
    label: _Label = None,
    skip_if_exists: _SkipIfExists = True,
    fail_if_unhealthy: _FailIfUnhealthy = False,
) -> dict[str, Any]:
    """Enqueue one video generation job into the multi-account pool."""
    outputs: dict[str, Any] = {
        "output_file": out_file,
        "out_dir": out_dir,
        "project_id": project_id,
        "start_image": start_image,
        "end_image": end_image,
        "reference_images": reference_images,
        "reference_videos": reference_videos,
    }
    if (refused := _confine_outputs(outputs, local_only=True)) is not None:
        return refused
    manager = _pool()
    health_refusal, warning = _check_pool_health_gate(manager, fail_if_unhealthy=fail_if_unhealthy)
    if health_refusal is not None:
        return health_refusal
    resolved_mode: str = mode or (
        "i2v"
        if (start_image or end_image)
        else ("r2v" if (reference_images or reference_videos or reference_entities) else "t2v")
    )
    payload: dict[str, Any] = {
        "prompt": prompt,
        "mode": resolved_mode,
        "aspect": aspect,
        "model": model,
        "count": count,
    }
    for key, val in (
        ("duration", duration),
        ("resolution", resolution),
        ("max_credits", max_credits),
        ("start_image", start_image),
        ("end_image", end_image),
        ("reference_images", reference_images),
        ("reference_videos", reference_videos),
        ("reference_entities", reference_entities),
        ("reference_entity_names", reference_entity_names),
        ("strip_audio", True if strip_audio else None),
        ("output_file", outputs["output_file"]),
        ("out_dir", outputs["out_dir"]),
        ("project_id", outputs["project_id"]),
        ("project_name", project_name),
    ):
        if val is not None:
            payload[key] = val

    try:
        job = await manager.submit_job(
            kind="video",
            task_type=resolved_mode,
            payload=payload,
            label=label,
            preferred_profile=profile,
            skip_if_exists=skip_if_exists,
        )
    except QueueSchemaError as exc:
        return common._bad_param("Invalid Video Request", exc.detail or str(exc))  # pyright: ignore[reportPrivateUsage]
    resp: dict[str, Any] = {"status": "ok", "job": job.to_public_dict()}
    if warning is not None:
        resp["pool_warning"] = warning
    return resp


def _resolve_batch_source_items(
    items: list[dict[str, Any]] | None,
    manifest_path: str | None,
) -> tuple[list[dict[str, Any]] | None, dict[str, Any] | None]:
    if items is not None and manifest_path is not None:
        return None, common._bad_param(  # pyright: ignore[reportPrivateUsage]
            "Ambiguous Batch Input", "Provide either items or manifest_path, not both."
        )
    if items is None and manifest_path is None:
        return None, common._bad_param(  # pyright: ignore[reportPrivateUsage]
            "Batch Input Required", "Provide either items or manifest_path."
        )
    if manifest_path is not None:
        from gflow_cli.config import get_settings, resolve_allowed_output_dirs

        roots = resolve_allowed_output_dirs(get_settings())
        if all(network_input_is_refused(manifest_path, r) for r in roots):
            return None, common._bad_param(  # pyright: ignore[reportPrivateUsage]
                "Invalid Manifest Path",
                f"manifest_path '{manifest_path}' is a network path; use a local file.",
            )
        try:
            loaded = load_manifest_items(Path(manifest_path))
        except (OSError, ValueError, json.JSONDecodeError) as exc:
            return None, common._bad_param("Invalid Manifest", str(exc))  # pyright: ignore[reportPrivateUsage]
        return [dict(item) for item in loaded], None
    return [dict(item) for item in (items or [])], None


@server.tool(
    name="gflow_plus_submit_batch",
    description=(
        "Submit a list, JSON manifest file, or dependency DAG of image/video/upscale/extend "
        "items across all available account lanes (shared egress pacing, warm browser reuse, "
        "skips already-built output files). Items can chain from earlier items via "
        "'job:<label>' in start_image, end_image, ref_paths, reference_images, reference_videos, "
        "or media_id and explicit depends_on. Pass dry_run=true to validate every item, DAG, "
        "skip_if_exists count, and pool health without queueing. Returns batch_id immediately; "
        "poll with gflow_plus_wait_jobs."
    ),
)
@common._guarded  # pyright: ignore[reportPrivateUsage]
async def gflow_plus_submit_batch(
    items: Annotated[
        list[dict[str, Any]] | None,
        Field(
            description=(
                'Items to run (mutually exclusive with manifest_path). Each is {"kind": "image"|'
                '"video"|"upscale_image"|"upscale_video"|"upscale"|"extend_video", ...}. Image '
                'items default to model="nano3" and accept resolution ("1k"|"2k") and '
                'thinking_level ("low"|"medium"|"high"). Reference earlier items via '
                '"job:<label>".'
            )
        ),
    ] = None,
    *,
    manifest_path: Annotated[
        str | None,
        Field(
            description=(
                "Path to a local JSON batch manifest file (JSON list or {'items': [...]}); "
                "mutually exclusive with items."
            )
        ),
    ] = None,
    batch_id: Annotated[str | None, Field(description="Your own id for the batch.")] = None,
    skip_if_exists: _SkipIfExists = True,
    dry_run: Annotated[
        bool,
        Field(
            description=(
                "Validate every item, DAG edges, output paths, skip_if_exists count, and pool "
                "health WITHOUT writing to SQLite or starting jobs."
            )
        ),
    ] = False,
    fail_if_unhealthy: _FailIfUnhealthy = False,
) -> dict[str, Any]:
    """Submit (or dry-run validate) a batch or dependency DAG into the multi-account pool."""
    confined_items, src_err = _resolve_batch_source_items(items, manifest_path)
    if src_err is not None or confined_items is None:
        return src_err or common._bad_param("Batch Input Required", "No items provided.")  # pyright: ignore[reportPrivateUsage]
    for index, item in enumerate(confined_items, start=1):
        if (refused := _confine_outputs(item, local_only=_is_video_batch_item(item))) is not None:
            refused["error"]["detail"] = f"items[{index}]: {refused['error']['detail']}"
            return refused
    manager = _pool()
    health_refusal, warning = _check_pool_health_gate(
        manager, fail_if_unhealthy=fail_if_unhealthy and not dry_run
    )
    if health_refusal is not None:
        return health_refusal
    try:
        result = await manager.submit_batch(
            confined_items,
            batch_id=batch_id,
            skip_if_exists=skip_if_exists,
            dry_run=dry_run,
        )
    except (ValueError, QueueSchemaError) as exc:
        detail = exc.detail if isinstance(exc, QueueSchemaError) and exc.detail else str(exc)
        return common._bad_param("Invalid Batch Workflow", detail)  # pyright: ignore[reportPrivateUsage]
    resp: dict[str, Any] = {"status": "ok", **result}
    if dry_run:
        health = manager.scheduler.health_report(compact=True)
        resp["pool_health"] = {
            "status": health["status"],
            "healthy_profiles": health["healthy_profiles"],
            "total_profiles": health["total_profiles"],
            "total_credits": health["total_credits"],
        }
    if warning is not None:
        resp["pool_warning"] = warning
    return resp


@server.tool(
    name="gflow_plus_job_status",
    description=(
        "Inspect one job_id, a list of job_ids, one batch_id, or recent pool jobs with delivery "
        "ledger (local output_paths, profile, model, aspect, duration, media_id). "
        "List/batch queries return compact records by default; pass verbose=true for full "
        "attempt histories."
    ),
)
@common._guarded  # pyright: ignore[reportPrivateUsage]
async def gflow_plus_job_status(
    *,
    job_id: str | None = None,
    job_ids: _JobIds = None,
    batch_id: str | None = None,
    job_status: JobStatus | None = None,
    limit: int | None = None,
    verbose: Annotated[
        bool,
        Field(description="Include full attempt logs and timestamps on batch/list queries."),
    ] = False,
) -> dict[str, Any]:
    """Query status of one job, explicit job_ids, a whole batch, or recent jobs."""
    if job_id and job_ids:
        return common._bad_param(  # pyright: ignore[reportPrivateUsage]
            "Ambiguous Job Filter", "Provide either job_id or job_ids, not both."
        )
    manager = _pool()
    if job_id:
        job = manager.get_job(job_id)
        if job is None:
            return problem_envelope(
                "Unknown Job",
                f"Unknown job_id: {job_id}",
                status=404,
                problem_type=NOT_FOUND_TYPE,
            )
        return {"status": "ok", "job": job.to_public_dict()}
    if job_ids is not None:
        unique_ids = list(dict.fromkeys(job_ids))
        found_jobs = manager.store.get_jobs(unique_ids)
        found_set = {j.job_id for j in found_jobs}
        missing = [jid for jid in unique_ids if jid not in found_set]
        if job_status is not None:
            found_jobs = [j for j in found_jobs if j.status == job_status]
        serialized = [j.to_public_dict() if verbose else j.to_brief_dict() for j in found_jobs]
        resp: dict[str, Any] = {"status": "ok", "count": len(found_jobs), "jobs": serialized}
        if missing:
            resp["missing_job_ids"] = missing
        return resp
    if batch_id:
        batch_limit = 500 if limit is None else max(1, min(limit, 500))
        summary = manager.batch_summary(
            batch_id, status=job_status, limit=batch_limit, verbose=verbose
        )
        return {"status": "ok", **summary}
    list_limit = 20 if limit is None else max(1, min(limit, 500))
    jobs = manager.list_jobs(status=job_status, limit=list_limit)
    serialized = [j.to_public_dict() if verbose else j.to_brief_dict() for j in jobs]
    return {"status": "ok", "count": len(jobs), "jobs": serialized}


@server.tool(
    name="gflow_plus_wait_jobs",
    description=(
        "Wait safely for one or more pool jobs (or a batch_id) to finish. Timeout is "
        "hard-capped at 35 seconds (default 25s) so MCP tool calls never time out at 50s; "
        "call again if done is false. include_jobs defaults to 'active' (token-lean: "
        "active/failed/recently-completed summaries capped at 50 for large batches; full "
        "brief list for small sets <= 20)."
    ),
)
@common._guarded  # pyright: ignore[reportPrivateUsage]
async def gflow_plus_wait_jobs(
    *,
    job_ids: _JobIds = None,
    batch_id: _BatchId = None,
    timeout_seconds: Annotated[
        float, Field(description="Seconds to wait, at most 35; call again while done is false.")
    ] = 25.0,
    include_jobs: Annotated[
        IncludeJobsMode | bool,
        Field(
            description=(
                "Which brief job summaries to include: 'active' (default, token-lean), "
                "'failed', 'all' (up to 500), or 'none' (counts only); booleans true/false "
                "coerce to 'all'/'none'."
            )
        ),
    ] = "active",
) -> dict[str, Any]:
    """Bounded-wait helper for background pool jobs."""
    manager = _pool()
    resolved_include: IncludeJobsMode = (
        ("all" if include_jobs else "none") if isinstance(include_jobs, bool) else include_jobs
    )
    result = await manager.wait_jobs(
        job_ids=job_ids or (),
        batch_id=batch_id,
        timeout_s=timeout_seconds,
        include_jobs=resolved_include,
    )
    if result.get("status") == "error":
        return result
    resp: dict[str, Any] = {"status": "ok", **result}
    if not resp.get("done") and (warning := build_pool_warning(manager.scheduler)) is not None:
        resp["pool_warning"] = warning
    return resp


@server.tool(
    name="gflow_plus_cancel_job",
    description=(
        "Cancel one queued job_id, a list of job_ids, or all queued jobs in a batch_id "
        "atomically before they start running."
    ),
)
@common._guarded  # pyright: ignore[reportPrivateUsage]
async def gflow_plus_cancel_job(
    job_id: str | None = None,
    *,
    job_ids: _JobIds = None,
    batch_id: _BatchId = None,
) -> dict[str, Any]:
    """Cancel one or more queued jobs in the multi-account pool."""
    return _pool().cancel_jobs(job_id=job_id, job_ids=job_ids, batch_id=batch_id)


@server.tool(
    name="gflow_plus_hide_taskbar",
    description="Hide Windows taskbar entries for off-screen gflow Chrome windows immediately.",
)
@common._guarded  # pyright: ignore[reportPrivateUsage]
async def gflow_plus_hide_taskbar() -> dict[str, Any]:
    """Trigger an immediate Windows taskbar stealth sweep."""
    return {"status": "ok", "hidden_windows": hide_offscreen_chrome_windows()}
