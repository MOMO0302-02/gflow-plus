"""Pool-aware orphan handle recovery and warm-browser media download.

Solves two production hazards:
1. When an MCP process crashes mid-video (``owner-exited``), ``gflow.db``'s
   ``generation_queue`` may already hold the assigned ``flow_media_id`` and
   ``project_id``. Preserving them on the ``PoolJob`` lets the paid clip be
   downloaded later at 0 credits.
2. Calling ``gflow_download_media`` (or ``gflow_plus_recover_media``) in the same
   process as an active ``WarmBrowserPool`` used to open a second ``FlowApiClient``
   and crash with ``ProfileLockedError``. Checking out the warm browser under the
   profile's lane lock eliminates same-process lock contention.
"""

from __future__ import annotations

import contextlib
import shutil
import sqlite3
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal, cast

import structlog

from gflow_cli.config import get_settings
from gflow_cli.data.models import AssetKind, AssetLookup
from gflow_cli.errors import (
    ConfigurationError,
    DataStoreError,
    ProfileLockedError,
    WireFormatError,
)
from gflow_cli.paths import correct_image_extension, validate_job_id
from gflow_cli.plus.pool import flow_adapter
from gflow_cli.plus.pool._errors import NOT_FOUND_TYPE, problem_envelope
from gflow_cli.plus.pool.models import PoolJob, parse_iso_utc, parse_json_dict
from gflow_cli.plus.pool.state_store import open_readonly_sqlite
from gflow_cli.plus.win_stealth import taskbar_stealth_guard
from gflow_cli.services import media_recovery as base_recovery

if TYPE_CHECKING:
    from gflow_cli.plus.pool.manager import PoolJobManager
    from gflow_cli.plus.pool.scheduler import AccountPoolScheduler

log = structlog.get_logger(__name__)

_ROUTE = "data.download"
_AMBIGUOUS: Final[Literal["ambiguous"]] = "ambiguous"


def _first_nonempty_str(raw: object) -> str | None:
    if isinstance(raw, str) and raw.strip():
        return raw.strip()
    if isinstance(raw, list):
        for item in cast("list[object]", raw):
            if isinstance(item, str) and item.strip():
                return item.strip()
    return None


def _extract_handles_from_row(row: sqlite3.Row) -> tuple[str | None, str | None]:
    cp = parse_json_dict(row["checkpoint_json"])
    pl = parse_json_dict(row["payload_json"])
    media_id = _first_nonempty_str(row["flow_media_id"]) or _first_nonempty_str(cp.get("media_ids"))
    project_id = _first_nonempty_str(cp.get("project_id")) or _first_nonempty_str(
        pl.get("project_id")
    )
    return media_id, project_id


def _row_within_job_window(row: sqlite3.Row, job: PoolJob) -> bool:
    job_start = parse_iso_utc(job.created_at)
    job_end = parse_iso_utc(job.updated_at) or job_start
    row_ts = parse_iso_utc(row["created_at"]) or parse_iso_utc(row["updated_at"])
    if job_start is None or job_end is None or row_ts is None:
        return True
    return (job_start - timedelta(seconds=60)) <= row_ts <= (job_end + timedelta(seconds=1800))


def _unique_handles(
    rows: list[sqlite3.Row],
) -> tuple[str | None, str | None] | Literal["ambiguous"] | None:
    handles = [
        (mid, pid) for row in rows for mid, pid in (_extract_handles_from_row(row),) if mid or pid
    ]
    if not handles:
        return None
    distinct = set(handles)
    return handles[0] if len(distinct) == 1 else _AMBIGUOUS


def _resolve_unique_match(
    matches: list[sqlite3.Row], job: PoolJob, *, reason: str
) -> tuple[bool, tuple[str | None, str | None]]:
    resolved = _unique_handles(matches)
    if resolved == _AMBIGUOUS:
        log.warning(
            "plus.media_recovery.ambiguous_orphan_match",
            job_id=job.job_id,
            reason=reason,
            candidates=len(matches),
        )
        return True, (None, None)
    return (True, resolved) if resolved is not None else (False, (None, None))


def _match_orphan_rows(rows: list[sqlite3.Row], job: PoolJob) -> tuple[str | None, str | None]:
    if job_out := job.payload.get("output_file"):
        out_matches = [
            row
            for row in rows
            if parse_json_dict(row["payload_json"]).get("output_file") == job_out
        ]
        done, handles = _resolve_unique_match(
            out_matches, job, reason="multiple_output_file_matches"
        )
        if done:
            return handles
    if not (job_prompt := job.payload.get("prompt")):
        return None, None
    prompt_matches = [
        row
        for row in rows
        if parse_json_dict(row["payload_json"]).get("prompt") == job_prompt
        and _row_within_job_window(row, job)
    ]
    _, handles = _resolve_unique_match(prompt_matches, job, reason="multiple_prompt_matches")
    return handles


def _escape_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _select_exact_task_row(con: sqlite3.Connection, job: PoolJob) -> sqlite3.Row | None:
    prefix = f"plus-{job.job_id}-"
    like_pattern = f"plus-{_escape_like(job.job_id)}-%"
    sql = (
        "SELECT task_id, flow_media_id, checkpoint_json, payload_json FROM generation_queue "
        "WHERE task_id LIKE ? ESCAPE '\\'"
    )
    params: tuple[Any, ...] = (like_pattern,)
    if job.assigned_profile:
        sql += " AND profile_name = ?"
        params = (like_pattern, job.assigned_profile)
    rows = con.execute(sql + " ORDER BY updated_at DESC LIMIT 10", params).fetchall()
    for row in rows:
        tid = str(row["task_id"] or "")
        if tid.startswith(prefix) and "-" not in tid[len(prefix) :]:
            return row
    return None


def lookup_orphan_queue_handles(
    job: PoolJob,
    *,
    db_path: Path | None = None,
) -> tuple[str | None, str | None]:
    """Read-only lookup of ``(media_id, project_id)`` from ``gflow.db`` ``generation_queue``.

    Refuses ambiguous duplicate-prompt matches so an unrelated paid clip is never claimed.
    """
    settings = get_settings()
    resolved_db = db_path or settings.db_path or (settings.home / "gflow.db")
    if not resolved_db.is_file():
        return None, None
    try:
        with contextlib.closing(open_readonly_sqlite(resolved_db, timeout=2.0)) as con:
            con.row_factory = sqlite3.Row
            if (exact := _select_exact_task_row(con, job)) is not None:
                return _extract_handles_from_row(exact)
            if not job.assigned_profile:
                return None, None
            rows = con.execute(
                "SELECT flow_media_id, checkpoint_json, payload_json, created_at, updated_at "
                "FROM generation_queue WHERE profile_name = ? AND task_type = ? "
                "AND status IN ('processing', 'indeterminate', 'completed', 'failed') "
                "ORDER BY updated_at DESC LIMIT 25",
                (job.assigned_profile, job.task_type),
            ).fetchall()
    except sqlite3.Error:
        return None, None
    return _match_orphan_rows(rows, job)


def _resolve_target_for_download(
    *,
    media_id: str,
    profile: str | None,
    project_id: str | None,
    require_catalog: bool,
) -> tuple[AssetLookup | None, str, str]:
    asset: AssetLookup | None = None
    try:
        asset = base_recovery.resolve_asset(media_id, profile=profile, route=_ROUTE)
    except DataStoreError:
        if require_catalog:
            raise
    if asset is not None:
        if asset.kind is not AssetKind.VIDEO:
            raise ConfigurationError(
                detail=(
                    f"Media {media_id!r} is {asset.kind.value}, and `gflow data download` "
                    "recovers video only. The signed URL it needs comes from the record "
                    "Flow emits when a clip's own route loads, and an image's route does "
                    "not carry one. Tracking the image path in issue #877."
                ),
                remediation_hint=(
                    "Nothing to retry — this is a capability gap, not a fault. Open the "
                    "image in Flow and save it from there, or pass a video media id. "
                    "`gflow data list images` shows which rows are images."
                ),
                route=_ROUTE,
            )
        resolved_profile = asset.profile_name
        resolved_project = asset.flow_project_id or project_id or ""
    else:
        resolved_profile = (profile or "").strip()
        resolved_project = (project_id or "").strip()
        if not resolved_profile:
            raise DataStoreError(
                detail=(
                    f"No local media record found for {media_id!r}, and no profile was given. "
                    "Pass profile and project_id (or job_id)."
                ),
                route=_ROUTE,
            )
    if not resolved_project:
        raise DataStoreError(
            detail=(
                f"Media {media_id!r} has no project id in the catalog, so its clip route "
                "cannot be built. Re-run `gflow data sync` for the owning project."
            ),
            route=_ROUTE,
        )
    return asset, resolved_profile, resolved_project


@contextlib.asynccontextmanager
async def _recovery_page(
    scheduler: AccountPoolScheduler, profile: str, client: Any
) -> AsyncGenerator[Any]:
    """Use a dedicated tab when another pipelined job is rendering on ``profile``."""
    in_flight = scheduler.inflight_videos(profile) > 0 or scheduler.inflight_images(profile) > 0
    if not in_flight:
        yield client.page
        return
    ctx = getattr(client, "_context", None)
    new_page = getattr(ctx, "new_page", None)
    if not callable(new_page):
        raise ProfileLockedError(
            detail=f"profile {profile!r} has in-flight renders and cannot share its active page"
        )
    page: Any = await cast("Any", new_page)()
    try:
        yield page
    finally:
        with contextlib.suppress(Exception):
            await page.close()


@contextlib.asynccontextmanager
async def _checkout_recovery_page(
    scheduler: AccountPoolScheduler, profile: str, target_dir: Path
) -> AsyncGenerator[Any]:
    """Acquire ``profile``'s lane lock, warm browser, stealth guard, and a safe recovery tab."""
    effective = flow_adapter.settings_with_proxy(
        scheduler.resolve_profile_proxy(profile), base=get_settings()
    )
    profile_dir = flow_adapter.make_provider_dir(profile)
    async with scheduler.lane_lock(profile):
        scheduler.mark_busy(profile, True)
        try:
            async with (
                taskbar_stealth_guard(),
                scheduler.browser_pool.checkout(
                    profile,
                    profile_dir=profile_dir,
                    headless=effective.headless,
                    transport=effective.transport,
                    out_dir=target_dir,
                    settings=effective,
                ) as client,
                _recovery_page(scheduler, profile, client) as page,
            ):
                yield page
        finally:
            scheduler.mark_busy(profile, False)


async def download_media_via_pool(
    *,
    media_id: str,
    profile: str | None = None,
    project_id: str | None = None,
    out_dir: Path | None = None,
    out_file: Path | None = None,
    require_catalog: bool = True,
    scheduler: AccountPoolScheduler | None = None,
) -> base_recovery.DownloadedMedia:
    """Recover a video by ``media_id`` using the profile's lane lock and ``WarmBrowserPool``."""
    from gflow_cli.plus.pool.manager import get_pool_manager

    asset, resolved_profile, resolved_project = _resolve_target_for_download(
        media_id=media_id,
        profile=profile,
        project_id=project_id,
        require_catalog=require_catalog,
    )
    active_scheduler = scheduler or get_pool_manager().scheduler
    target_dir = out_file.parent if out_file is not None else (out_dir or get_settings().output_dir)

    async with _checkout_recovery_page(active_scheduler, resolved_profile, target_dir) as page:
        clip = await flow_adapter.recover_video_clip(
            page,
            project_id=resolved_project,
            media_id=media_id,
            out_dir=target_dir,
        )

    final_path = clip.path
    if out_file is not None and out_file.resolve() != clip.path.resolve():
        out_file.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(clip.path), str(out_file))
        final_path = out_file

    if asset is not None:
        base_recovery.record_local_file(asset, final_path, clip.bytes)
    log.info(
        "plus.media_recovery.downloaded",
        media_id=media_id,
        profile=resolved_profile,
        path=str(final_path),
        bytes=clip.bytes,
    )
    return base_recovery.DownloadedMedia(
        media_id=media_id,
        workflow_id=clip.workflow_id,
        profile_name=resolved_profile,
        project_id=resolved_project,
        path=final_path,
        bytes=clip.bytes,
    )


@dataclass(frozen=True)
class _RecoveryTarget:
    job: PoolJob | None
    media_id: str
    profile: str
    project_id: str | None
    kind: str
    asset: AssetLookup | None
    out_file: Path | None
    out_dir: Path | None


def _resolve_job_recovery_target(
    manager: PoolJobManager,
    *,
    job_id: str,
    media_id: str | None,
    profile: str | None,
    out_file: Path | None,
    out_dir: Path | None,
) -> _RecoveryTarget | dict[str, Any]:
    job = manager.get_job(job_id)
    if job is None:
        return problem_envelope(
            "Unknown Job", f"Unknown job_id: {job_id}", status=404, problem_type=NOT_FOUND_TYPE
        )
    if job.status == "running":
        return problem_envelope(
            "Job Still Running",
            f"Job {job_id!r} is currently running; wait for it to finish before recovering media.",
            status=409,
        )
    res_map = job.result or {}
    err_map = job.error or {}
    mid = (
        media_id
        or _first_nonempty_str(res_map.get("media_id"))
        or _first_nonempty_str(err_map.get("media_id"))
    )
    proj = (
        _first_nonempty_str(res_map.get("project_id"))
        or _first_nonempty_str(err_map.get("project_id"))
        or _first_nonempty_str(job.payload.get("project_id"))
    )
    if not mid or not proj:
        q_mid, q_proj = lookup_orphan_queue_handles(job)
        mid = mid or q_mid
        proj = proj or q_proj
    if not mid:
        return problem_envelope(
            "Media ID Unavailable",
            f"Job {job_id!r} has no recorded media_id to recover.",
        )
    prof = (
        profile
        or job.assigned_profile
        or _first_nonempty_str(res_map.get("profile"))
        or job.preferred_profile
    )
    asset = _try_resolve_asset(mid, profile=prof)
    if asset is not None:
        prof = asset.profile_name or prof
        proj = asset.flow_project_id or proj
    if not prof:
        return problem_envelope(
            "Profile Required",
            f"Could not determine owning profile for job {job_id!r}; pass profile explicitly.",
        )
    default_file = Path(str(job.payload["output_file"])) if job.payload.get("output_file") else None
    default_dir = Path(str(job.payload["out_dir"])) if job.payload.get("out_dir") else None
    return _RecoveryTarget(
        job=job,
        media_id=mid,
        profile=prof,
        project_id=proj,
        kind="image" if job.kind == "image" else "video",
        asset=asset,
        out_file=out_file or default_file,
        out_dir=out_dir or default_dir,
    )


def _try_resolve_asset(media_id: str, *, profile: str | None) -> AssetLookup | None:
    try:
        return base_recovery.resolve_asset(media_id, profile=profile, route="plus.recover_media")
    except DataStoreError:
        return None


def _resolve_direct_recovery_target(
    *,
    media_id: str,
    profile: str | None,
    out_file: Path | None,
    out_dir: Path | None,
) -> _RecoveryTarget | dict[str, Any]:
    asset = _try_resolve_asset(media_id, profile=profile)
    if asset is None and not profile:
        return problem_envelope(
            "Media Not Found",
            f"No local media record found for {media_id!r}. Pass profile or job_id.",
            status=404,
            problem_type=NOT_FOUND_TYPE,
        )
    return _RecoveryTarget(
        job=None,
        media_id=media_id,
        profile=asset.profile_name if asset is not None else str(profile),
        project_id=asset.flow_project_id if asset is not None else None,
        kind=asset.kind.value if asset is not None else "video",
        asset=asset,
        out_file=out_file,
        out_dir=out_dir,
    )


def _existing_local_copy(target: _RecoveryTarget) -> Path | None:
    from gflow_cli.plus.pool.executor import lookup_media_local_path

    if target.job is not None:
        raw_paths = (target.job.result or {}).get("output_paths")
        if isinstance(raw_paths, list):
            for entry in cast("list[object]", raw_paths):
                cand = Path(str(entry))
                if cand.is_file() and cand.stat().st_size > 0:
                    return cand
    return lookup_media_local_path(target.media_id)


async def _recover_image_via_pool(
    target: _RecoveryTarget, *, scheduler: AccountPoolScheduler
) -> tuple[Path, int]:
    from gflow_cli.api.transports._common import get_signed_media

    if not target.project_id:
        raise DataStoreError(
            detail=(
                f"Image {target.media_id!r} has no project_id recorded; cannot open project grid."
            ),
            route="plus.recover_media",
        )
    validate_job_id(target.media_id)
    target_dir = (
        target.out_file.parent
        if target.out_file is not None
        else (target.out_dir or get_settings().output_dir)
    )
    async with _checkout_recovery_page(scheduler, target.profile, target_dir) as page:
        await page.goto(
            f"https://flow.google.com/project/{target.project_id}",
            wait_until="domcontentloaded",
            timeout=90_000,
        )
        grid = (await flow_adapter.read_grid_images(page)) or {}
        raw_src = grid.get(target.media_id)
        if not raw_src:
            raise WireFormatError(
                detail=(
                    f"Image {target.media_id!r} was not found on project "
                    f"{target.project_id!r}'s grid."
                ),
                route="plus.recover_media",
            )
        url = flow_adapter.full_size_image_src(raw_src)
        if not flow_adapter.is_allowed_download_host(url):
            raise WireFormatError(
                detail="Refusing to download image from non-Google host.",
                route="plus.recover_media",
            )
        resp = await get_signed_media(
            page,
            url,
            media_id=target.media_id,
            route="flow-content.google",
            max_redirects=0,
            remediation="Re-run gflow_plus_recover_media once; no credits are spent.",
        )
        body = await resp.body()

    raw_dest = target.out_file or (target_dir / f"{target.media_id}.png")
    raw_dest.parent.mkdir(parents=True, exist_ok=True)
    raw_dest.write_bytes(body)
    return correct_image_extension(raw_dest), len(body)


def _finalize_recovered_job(
    manager: PoolJobManager, target: _RecoveryTarget, final_path: Path
) -> bool:
    if target.job is None:
        return True
    return manager.store.mark_job_recovered_atomic(
        target.job.job_id,
        profile=target.profile,
        media_id=target.media_id,
        project_id=target.project_id,
        final_path=str(final_path),
    )


async def recover_pool_media(
    manager: PoolJobManager,
    *,
    job_id: str | None = None,
    media_id: str | None = None,
    profile: str | None = None,
    out_file: Path | None = None,
    out_dir: Path | None = None,
) -> dict[str, Any]:
    """Recover an already-generated image or video at 0 credits using ``WarmBrowserPool``."""
    if not job_id and not media_id:
        return problem_envelope(
            "Recovery Target Required",
            "Provide job_id or media_id to recover.",
        )
    resolved = (
        _resolve_job_recovery_target(
            manager,
            job_id=job_id,
            media_id=media_id,
            profile=profile,
            out_file=out_file,
            out_dir=out_dir,
        )
        if job_id
        else _resolve_direct_recovery_target(
            media_id=str(media_id),
            profile=profile,
            out_file=out_file,
            out_dir=out_dir,
        )
    )
    if isinstance(resolved, dict):
        return resolved

    existing = _existing_local_copy(resolved)
    if existing is not None:
        final_path = existing
        if resolved.out_file is not None and resolved.out_file.resolve() != existing.resolve():
            resolved.out_file.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(existing, resolved.out_file)
            final_path = resolved.out_file
        size = final_path.stat().st_size
    elif resolved.kind == "image":
        final_path, size = await _recover_image_via_pool(resolved, scheduler=manager.scheduler)
    else:
        dl = await download_media_via_pool(
            media_id=resolved.media_id,
            profile=resolved.profile,
            project_id=resolved.project_id,
            out_dir=resolved.out_dir,
            out_file=resolved.out_file,
            require_catalog=False,
            scheduler=manager.scheduler,
        )
        final_path, size = dl.path, dl.bytes

    if not _finalize_recovered_job(manager, resolved, final_path):
        return problem_envelope(
            "Job Still Running",
            f"Job {job_id!r} started running during recovery; local file saved at {final_path}.",
            status=409,
        )
    return {
        "status": "ok",
        "job_id": job_id,
        "media_id": resolved.media_id,
        "profile": resolved.profile,
        "project_id": resolved.project_id,
        "kind": resolved.kind,
        "path": str(final_path),
        "local_paths": [str(final_path)],
        "bytes": size,
    }
