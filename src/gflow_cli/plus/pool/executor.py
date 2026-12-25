"""Execution bridge that runs one pool payload via upstream FlowWorker or FlowApiClient.

Reusing ``worker.codec`` and ``worker.daemon.FlowWorker`` guarantees that every
generated image/video is validated identically, recorded into ``gflow.db`` for
``gflow data download`` recovery, and honours ``--max-credits`` and checkpoints.
All execution lanes share ``WarmBrowserPool`` so consecutive jobs on one profile
reuse its live Chrome window instead of paying a cold start every time.
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import struct
import tempfile
import uuid
from collections.abc import Callable, Sequence
from contextlib import AsyncExitStack
from datetime import date
from pathlib import Path
from typing import Any, cast

import structlog
from playwright.async_api import TimeoutError as PlaywrightTimeoutError

from gflow_cli.api.image import ImageResolution, ThinkingLevel
from gflow_cli.api.image import Model as ImageModel
from gflow_cli.api.image_upscale import TargetResolution
from gflow_cli.api.transports.migrated_video_upscale import VALID_VIDEO_SCALES
from gflow_cli.api.video import MAX_REFERENCE_VIDEOS, is_media_uuid
from gflow_cli.cli_image import lookup_project_in_catalog
from gflow_cli.config import Settings, get_settings
from gflow_cli.data.repository import DataRepository
from gflow_cli.errors import GFlowError, QueueSchemaError, TransportTimeoutError, exit_code_for
from gflow_cli.plus.config import get_plus_settings
from gflow_cli.plus.pool.browser_pool import get_warm_browser_pool
from gflow_cli.plus.pool.models import ChargedState, ExecutionOutcome
from gflow_cli.plus.pool.state_store import open_readonly_sqlite
from gflow_cli.plus.pool.workflows import is_job_ref, payload_has_job_refs
from gflow_cli.plus.win_stealth import taskbar_stealth_guard
from gflow_cli.worker import codec
from gflow_cli.worker.daemon import FlowWorker
from gflow_cli.worker.queue import QueueTask

_IMAGE_SUFFIXES = (".png", ".jpg", ".jpeg", ".webp")
_PLAYWRIGHT_TIMEOUT_CLASS = (
    f"{PlaywrightTimeoutError.__module__}.{PlaywrightTimeoutError.__qualname__}"
)
log = structlog.get_logger(__name__)

PRESUBMIT_STALL = "presubmit-stall"
MEDIA_EDIT_TASK_TYPES: frozenset[str] = frozenset(
    {"upscale_image", "upscale_video", "extend_video"}
)


def mp4_duration_s(path: Path) -> float | None:
    """Seconds from an MP4's ``moov/mvhd`` header, or None when the file has none.

    gflow cannot know a clip's length when none was requested (Flow keeps the last
    one picked), and PyAV is only an optional extra, so the ledger reads the file.
    """
    with path.open("rb") as f:
        while len(header := f.read(8)) == 8:
            size, kind = struct.unpack(">I4s", header)
            if size == 1:
                size = struct.unpack(">Q", f.read(8))[0] - 8
            if size == 0:
                body_len = None
            elif size < 8:
                return None
            else:
                body_len = size - 8
            if kind == b"moov":
                return _mvhd_seconds(f.read() if body_len is None else f.read(body_len))
            if body_len is None:
                return None
            f.seek(body_len, os.SEEK_CUR)
    return None


def _mvhd_seconds(moov: bytes) -> float | None:
    at = moov.find(b"mvhd")
    if at < 4:
        return None
    fields = at + 8  # past the box type, version and flags
    if moov[at + 4] == 1:
        timescale, duration = struct.unpack_from(">IQ", moov, fields + 16)
    else:
        timescale, duration = struct.unpack_from(">II", moov, fields + 8)
    return round(duration / timescale, 2) if timescale else None


def ledger_duration(output_paths: Sequence[str], requested: object) -> float | None:
    """The delivered clip's real length, else the length that was asked for."""
    for raw in output_paths:
        path = Path(raw)
        if path.suffix.lower() == ".mp4" and path.is_file():
            seconds = mp4_duration_s(path)
            if seconds is not None:
                return seconds
    return float(requested) if isinstance(requested, int) else None


def check_existing_output(payload: dict[str, Any]) -> Path | None:
    """Return existing non-empty ``output_file`` when resumable skip applies.

    An image may sit under another image suffix: gflow renames a ``.png`` target
    to ``.jpg`` when Flow serves JPEG bytes (``paths.correct_image_extension``).
    """
    raw = payload.get("output_file")
    if not isinstance(raw, str) or not raw.strip():
        return None
    target = Path(raw)
    candidates = [target]
    if target.suffix.lower() in _IMAGE_SUFFIXES:
        candidates += [target.with_suffix(s) for s in _IMAGE_SUFFIXES]
    for candidate in candidates:
        if candidate.is_file() and candidate.stat().st_size > 0:
            return candidate
    return None


def lookup_media_owner(
    media_id: str,
    *,
    db_path: Path | None = None,
) -> tuple[str | None, str | None]:
    """Resolve ``(profile_name, flow_project_id)`` for a catalogued Flow ``media_id``."""
    settings = get_settings()
    resolved_db = db_path or settings.db_path or (settings.home / "gflow.db")
    if not resolved_db.is_file():
        return None, None
    con = open_readonly_sqlite(resolved_db)
    try:
        row = con.execute(
            """
            SELECT profile_name, flow_project_id
            FROM assets
            WHERE flow_media_id = ?
            ORDER BY created_at DESC
            LIMIT 1
            """,
            (media_id,),
        ).fetchone()
    except sqlite3.OperationalError:
        return None, None
    finally:
        con.close()
    if row is None:
        return None, None
    profile_name = str(row[0]) if row[0] else None
    project_id = str(row[1]) if row[1] else None
    return profile_name, project_id


def _query_media_local_paths(
    con: sqlite3.Connection,
    media_id: str,
    *,
    exclude_superseded: bool = False,
) -> list[str]:
    """2-step lookup on ``gflow.db`` avoiding the full ``local_files`` join scan."""
    asset_rows = con.execute(
        "SELECT id FROM assets WHERE flow_media_id = ?",
        (media_id,),
    ).fetchall()
    asset_ids = [row[0] for row in asset_rows if row and row[0] is not None]
    if not asset_ids:
        return []
    marks = ",".join("?" * len(asset_ids))
    superseded_clause = " AND superseded_at IS NULL" if exclude_superseded else ""
    rows = con.execute(
        f"SELECT path FROM local_files WHERE asset_id IN ({marks}){superseded_clause} "  # noqa: S608
        "ORDER BY id DESC",
        tuple(asset_ids),
    ).fetchall()
    return [str(row[0]) for row in rows if row and row[0]]


def lookup_media_local_path(
    media_id: str,
    *,
    db_path: Path | None = None,
) -> Path | None:
    """Resolve an existing on-disk local path for a catalogued Flow ``media_id``."""
    settings = get_settings()
    resolved_db = db_path or settings.db_path or (settings.home / "gflow.db")
    if not resolved_db.is_file():
        return None
    con: sqlite3.Connection | None = None
    try:
        con = open_readonly_sqlite(resolved_db)
        paths = _query_media_local_paths(con, media_id)
    except sqlite3.Error:
        return None
    finally:
        if con is not None:
            con.close()
    for raw in paths:
        if (candidate := Path(raw)).is_file() and candidate.stat().st_size > 0:
            return candidate
    return None


def _validate_media_id(raw: object, *, allow_job_refs: bool) -> str:
    media_id = str(raw or "").strip()
    if allow_job_refs and is_job_ref(media_id):
        return media_id
    if not is_media_uuid(media_id):
        raise QueueSchemaError(f"media_id {media_id!r} must be a valid UUID")
    return media_id


def _validate_media_edit_payload(
    task_type: str,
    payload: dict[str, Any],
    *,
    allow_job_refs: bool,
) -> dict[str, Any]:
    out = dict(payload)
    out["media_id"] = _validate_media_id(out.get("media_id"), allow_job_refs=allow_job_refs)
    if task_type == "upscale_image":
        scale = str(out.get("scale") or "2k").strip().lower()
        try:
            TargetResolution.from_cli(scale)
        except ValueError as exc:
            raise QueueSchemaError(str(exc)) from exc
        out["scale"] = scale
        return out
    if task_type == "upscale_video":
        scale = str(out.get("scale") or "1080p").strip().lower()
        if scale not in VALID_VIDEO_SCALES:
            raise QueueSchemaError(f"scale must be one of {VALID_VIDEO_SCALES}, got {scale!r}")
        out["scale"] = scale
        return out
    prompt = str(out.get("prompt") or "").strip()
    if not prompt:
        raise QueueSchemaError("extend_video requires a non-empty prompt")
    out["prompt"] = prompt
    max_credits = out.get("max_credits")
    if max_credits is not None and (not isinstance(max_credits, int) or max_credits < 0):
        raise QueueSchemaError("max_credits must be a non-negative integer")
    return out


def _require_local_image(path: Path, label: str) -> None:
    if not path.is_file():
        raise QueueSchemaError(f"{label} file not found: {path}")
    if path.stat().st_size == 0:
        raise QueueSchemaError(f"{label} file is empty: {path}")


def _validate_local_media_paths(payload: dict[str, Any], *, allow_job_refs: bool) -> None:
    """Reject missing or empty local image paths BEFORE launching Chrome or consuming WAF budget."""
    for field_name in ("start_image", "end_image"):
        raw = payload.get(field_name)
        if not raw:
            continue
        if allow_job_refs and is_job_ref(raw):
            continue
        _require_local_image(Path(str(raw)), field_name)

    for field_name in ("ref_paths", "reference_images"):
        raw_list = payload.get(field_name)
        if not raw_list:
            continue
        if not isinstance(raw_list, (list, tuple)):
            raise QueueSchemaError(f"{field_name} must be a list of file paths")
        entries = cast("Sequence[object]", raw_list)
        for idx, entry in enumerate(entries):
            if allow_job_refs and is_job_ref(entry):
                continue
            _require_local_image(Path(str(entry)), f"{field_name}[{idx}]")


def _validate_strip_audio(
    payload: dict[str, Any], *, has_videos: bool, allow_job_refs: bool
) -> None:
    raw_strip = payload.get("strip_audio")
    if raw_strip is None or raw_strip is False:
        return
    if not isinstance(raw_strip, bool):
        raise QueueSchemaError("strip_audio must be a boolean")
    if not has_videos:
        raise QueueSchemaError("strip_audio=true is only valid when reference_videos is provided")
    raw_list = payload.get("reference_videos")
    if not isinstance(raw_list, (list, tuple)) or not raw_list:
        raise QueueSchemaError(
            "strip_audio=true requires a local file in reference_videos (or a job:<label> ref)"
        )
    for idx, entry in enumerate(cast("Sequence[object]", raw_list)):
        text = str(entry).strip()
        if allow_job_refs and is_job_ref(text):
            continue
        if is_media_uuid(text) and lookup_media_local_path(text) is None:
            raise QueueSchemaError(
                f"reference_videos[{idx}] is a remote media UUID with no local file; "
                "strip_audio requires a local video file"
            )


def _validate_reference_videos(payload: dict[str, Any], *, allow_job_refs: bool) -> None:
    """Reject invalid reference_videos shape, duration conflict, or missing local files."""
    raw_list = payload.get("reference_videos")
    raw_ids = payload.get("reference_video_ids")
    has_videos = bool(raw_list or raw_ids)
    _validate_strip_audio(payload, has_videos=has_videos, allow_job_refs=allow_job_refs)
    if has_videos and payload.get("duration") is not None:
        raise QueueSchemaError(
            "duration cannot be set when reference_videos is provided "
            "(Flow fixes output duration to the reference video)"
        )
    if not raw_list:
        return
    if not isinstance(raw_list, (list, tuple)):
        raise QueueSchemaError("reference_videos must be a list of file paths or media UUIDs")
    entries = cast("Sequence[object]", raw_list)
    if len(entries) > MAX_REFERENCE_VIDEOS:
        raise QueueSchemaError(f"reference_videos accepts at most {MAX_REFERENCE_VIDEOS} video")
    for idx, entry in enumerate(entries):
        text = str(entry).strip()
        if (allow_job_refs and is_job_ref(text)) or is_media_uuid(text):
            continue
        _require_local_image(Path(text), f"reference_videos[{idx}]")


def _validate_image_pre_submit_options(payload: dict[str, Any]) -> None:
    """Validate image model/resolution/thinking_level even when DAG job refs defer codec decode."""
    raw_model = payload.get("model")
    raw_res = payload.get("resolution")
    raw_think = payload.get("thinking_level")
    try:
        model = ImageModel.from_cli(str(raw_model)) if raw_model else ImageModel.BELUGA_THINKING_MED
        res = ImageResolution.from_cli(str(raw_res)) if raw_res is not None else None
        if raw_think is not None:
            ThinkingLevel.from_cli(str(raw_think))
    except ValueError as exc:
        raise QueueSchemaError(str(exc)) from exc
    if model is ImageModel.IMAGEN_3_5 and get_settings().flow_host != "labs.google":
        raise QueueSchemaError(
            "Model 'imagen4' (IMAGEN_3_5) is no longer available on flow.google.com; "
            "use 'nano3' (default), 'nano2', or 'nano2-lite'."
        )
    if res is not None and model is not ImageModel.BELUGA_THINKING_MED:
        raise QueueSchemaError(
            f"native {res.value} image resolution is only supported by Nano Banana 3 "
            f"(model='nano3'), not {model.value}"
        )


def _with_placeholder_job_refs(payload: dict[str, Any]) -> dict[str, Any]:
    """Replace ``job:<token>`` placeholders with synthetic paths for full codec validation."""
    out = dict(payload)
    for key in ("start_image", "end_image"):
        if is_job_ref(out.get(key)):
            out[key] = "_job_ref_placeholder.png"
    for key in ("ref_paths", "reference_images"):
        raw = out.get(key)
        if isinstance(raw, list):
            out[key] = [
                "_job_ref_placeholder.png" if is_job_ref(entry) else entry
                for entry in cast("list[object]", raw)
            ]
    raw_vids = out.get("reference_videos")
    if isinstance(raw_vids, list):
        out["reference_videos"] = [
            "_job_ref_placeholder.mp4" if is_job_ref(entry) else entry
            for entry in cast("list[object]", raw_vids)
        ]
    return out


def _validate_pre_submit_semantics(
    task_type: str,
    payload: dict[str, Any],
    *,
    allow_job_refs: bool,
) -> None:
    """Catch common argument mistakes upfront before any browser launch."""
    entities = payload.get("reference_entities")
    entity_names = payload.get("reference_entity_names")
    if entities and entity_names and len(entities) != len(entity_names):
        raise QueueSchemaError(
            "reference_entities and reference_entity_names must have the same length "
            f"({len(entities)} vs {len(entity_names)})"
        )
    if task_type in ("t2i", "i2i"):
        _validate_image_pre_submit_options(payload)

    if task_type in ("t2v", "i2v", "r2v"):
        has_start = bool(
            payload.get("start_image")
            or payload.get("start_image_ref")
            or payload.get("start_image_ref_name")
        )
        has_end = bool(
            payload.get("end_image")
            or payload.get("end_image_ref")
            or payload.get("end_image_ref_name")
        )
        if has_end and not has_start:
            raise QueueSchemaError("end_image requires start_image (first-last frame i2v)")
        if task_type == "i2v" and not has_start:
            raise QueueSchemaError("i2v video mode requires start_image")
        if task_type == "r2v" and not (
            payload.get("reference_images")
            or payload.get("reference_videos")
            or payload.get("reference_video_ids")
            or payload.get("ref_names")
            or payload.get("reference_entities")
        ):
            raise QueueSchemaError(
                "r2v video mode requires reference_images, reference_videos, or reference_entities"
            )

    _validate_local_media_paths(payload, allow_job_refs=allow_job_refs)
    _validate_reference_videos(payload, allow_job_refs=allow_job_refs)


def validate_payload(
    task_type: str,
    payload: dict[str, Any],
    *,
    allow_job_refs: bool = False,
) -> dict[str, Any]:
    """Validate and normalize a generation, upscale, or extend payload."""
    if task_type in MEDIA_EDIT_TASK_TYPES:
        return _validate_media_edit_payload(task_type, payload, allow_job_refs=allow_job_refs)
    _validate_pre_submit_semantics(task_type, payload, allow_job_refs=allow_job_refs)
    if allow_job_refs and payload_has_job_refs(payload):
        codec.decode_payload(task_type, _with_placeholder_job_refs(payload))
        return dict(payload)
    decoded = codec.decode_payload(task_type, payload)
    return codec.encode_payload(task_type, decoded)


def _settings_with_proxy(proxy: str | None) -> Settings:
    settings = get_settings()
    if proxy and proxy != settings.browser_proxy:
        return settings.model_copy(update={"browser_proxy": proxy})
    return settings


async def _prepare_stripped_reference_videos(
    encoded: dict[str, Any], stack: AsyncExitStack
) -> dict[str, Any]:
    """Remux local ``reference_videos`` without audio into a disposable temp dir when requested."""
    if not encoded.get("strip_audio"):
        return encoded
    raw_vids = encoded.get("reference_videos")
    if not isinstance(raw_vids, list) or not raw_vids:
        return encoded
    from gflow_cli.services.video_audio import strip_video_audio

    temp_dir = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="gflow-strip-")))
    rewritten: list[object] = []
    for idx, entry in enumerate(cast("list[object]", raw_vids)):
        text = str(entry).strip()
        src = lookup_media_local_path(text) if is_media_uuid(text) else Path(text)
        if src is None:
            rewritten.append(entry)
            continue
        dest = temp_dir / f"ref_{idx}{src.suffix or '.mp4'}"
        await asyncio.to_thread(strip_video_audio, src, dest)
        rewritten.append(str(dest))
    updated = dict(encoded)
    updated["reference_videos"] = rewritten
    updated.pop("strip_audio", None)
    return updated


async def execute_via_worker(
    profile: str,
    task_type: str,
    payload: dict[str, Any],
    *,
    proxy: str | None = None,
    on_submit_done: Callable[[], None] | None = None,
    task_id: str | None = None,
) -> ExecutionOutcome:
    """Execute one generation, upscale, or extend payload on ``profile``."""
    try:
        encoded = validate_payload(task_type, payload)
    except QueueSchemaError as exc:
        return ExecutionOutcome(
            status="failed",
            profile=profile,
            error_type=exc.problem_type,
            error_detail=exc.detail or str(exc),
            charged="no",
            exit_code=30,
        )

    if task_type in MEDIA_EDIT_TASK_TYPES:
        return await _execute_media_edit(profile, task_type, encoded, proxy=proxy)

    settings = _settings_with_proxy(proxy)
    db_path = settings.resolved_db_path()
    resolved_task_id = task_id or f"plus-{uuid.uuid4().hex[:12]}"
    claimant = f"plus:{profile}:{os.getpid()}"
    browser_pool = get_warm_browser_pool()

    def _open_client(
        *,
        profile_dir: Path,
        headless: bool,
        transport: str | None,
        out_dir: Path,
        settings: Any = None,
    ) -> Any:
        return _checkout_worker_client(
            browser_pool,
            profile,
            proxy=proxy,
            profile_dir=profile_dir,
            headless=headless,
            transport=transport,
            out_dir=out_dir,
            settings=settings,
        )

    worker = FlowWorker(
        profile_name=profile,
        db_path=str(db_path),
        client_opener=_open_client,
        on_submit_done=on_submit_done,
    )
    claimed: QueueTask | None = None
    try:
        async with AsyncExitStack() as temp_stack:
            exec_encoded = await _prepare_stripped_reference_videos(encoded, temp_stack)
            # A logged-in Chrome profile may be visible to the pool before its first catalog write.
            DataRepository(worker.db).upsert_profile(profile, settings.profile_subdir(profile))
            worker.repo.enqueue_task(
                task_id=resolved_task_id,
                profile_name=profile,
                task_type=task_type,
                payload=exec_encoded,
            )
            claimed = worker.repo.claim_task(resolved_task_id, claimant)
            if claimed is None:
                return ExecutionOutcome(
                    status="failed",
                    profile=profile,
                    error_type="claim-failed",
                    error_detail=f"Failed to claim queued task {resolved_task_id}",
                    charged="no",
                )
            async with taskbar_stealth_guard():
                stalled = await run_with_presubmit_watchdog(
                    worker, claimed, limit_s=get_plus_settings().presubmit_watchdog_s
                )
            final = worker.repo.get_task(resolved_task_id)
            if stalled and _still_presubmit(worker.repo.read_checkpoint(resolved_task_id)):
                # The stalled job's own browser may be wedged: retire it (it closes now, or
                # when another job still rendering in it finishes) so the retry starts clean.
                await browser_pool.evict(profile)
                return _presubmit_stall_outcome(profile)
    except GFlowError as exc:
        charged: ChargedState = exc.charged if claimed is not None else "no"
        return ExecutionOutcome(
            status="failed",
            profile=profile,
            error_type=exc.problem_type,
            error_detail=exc.detail or str(exc),
            charged=charged,
        )
    except Exception as exc:  # noqa: BLE001 — fail closed on unexpected post-submit errors
        return _unexpected_worker_outcome(profile, claimed, worker, resolved_task_id, exc)
    finally:
        worker.close()

    if final is None:
        return ExecutionOutcome(
            status="failed",
            profile=profile,
            error_type="task-missing",
            error_detail=f"Task {resolved_task_id} vanished after execution",
            charged="maybe",
        )
    return _outcome_from_task(final, profile=profile, db_path=db_path)


def _checkout_worker_client(
    browser_pool: Any,
    profile: str,
    *,
    proxy: str | None,
    profile_dir: Path,
    headless: bool,
    transport: str | None,
    out_dir: Path,
    settings: Any = None,
) -> Any:
    effective = settings
    if proxy:
        base = settings if settings is not None else get_settings()
        if getattr(base, "browser_proxy", None) != proxy:
            effective = base.model_copy(update={"browser_proxy": proxy})
    return browser_pool.checkout(
        profile,
        profile_dir=profile_dir,
        headless=headless,
        transport=transport,
        out_dir=out_dir,
        settings=effective,
    )


def _unexpected_worker_outcome(
    profile: str,
    claimed: QueueTask | None,
    worker: FlowWorker,
    resolved_task_id: str,
    exc: Exception,
) -> ExecutionOutcome:
    post_submit = False
    if claimed is not None:
        try:
            post_submit = not _still_presubmit(worker.repo.read_checkpoint(resolved_task_id))
        except Exception:  # noqa: BLE001 — unreadable checkpoint must assume possible spend
            post_submit = True
    return ExecutionOutcome(
        status="indeterminate" if post_submit else "failed",
        profile=profile,
        error_type=type(exc).__name__,
        error_detail=str(exc),
        charged="maybe" if post_submit else "no",
    )


async def _run_edit_on_client(
    client: Any,
    *,
    profile: str,
    task_type: str,
    media_id: str,
    project_id: str,
    payload: dict[str, Any],
    out_path: Path,
    mark_billed: Any,
) -> ExecutionOutcome:
    if task_type == "upscale_image":
        scale = str(payload["scale"])
        target = await client.upsample_image(
            media_id=media_id,
            project_id=project_id,
            target_resolution=TargetResolution.from_cli(scale),
            out_path=out_path,
        )
        return ExecutionOutcome(
            status="succeeded",
            profile=profile,
            media_id=media_id,
            output_paths=(str(target),),
            model=f"upscale:{scale}",
            charged="no",
        )
    if task_type == "upscale_video":
        scale = str(payload["scale"])
        if scale == "4k":
            mark_billed()
        target = await client.upsample_video(
            media_id=media_id,
            project_id=project_id,
            scale=scale,
            out_path=out_path,
        )
        return ExecutionOutcome(
            status="succeeded",
            profile=profile,
            media_id=media_id,
            output_paths=(str(target),),
            model=f"upscale:{scale}",
            duration=ledger_duration((str(target),), None),
            charged="no",
        )

    def _on_extend_started(_started: Any) -> None:
        mark_billed()

    outcome, target = await client.extend_video_migrated(
        media_id=media_id,
        project_id=project_id,
        prompt=str(payload["prompt"]),
        aspect=str(payload["aspect"]) if payload.get("aspect") else None,
        out_path=out_path,
        on_started=_on_extend_started,
        max_credits=payload.get("max_credits"),
    )
    if target is None:
        billed = mark_billed(check_only=True)
        return ExecutionOutcome(
            status="indeterminate" if billed else "failed",
            profile=profile,
            media_id=getattr(outcome, "media_id", None) or media_id,
            error_type="extend-incomplete",
            error_detail="Flow extend finished without returning a video file.",
            charged="maybe" if billed else "no",
        )
    new_media_id = getattr(outcome, "media_id", None) or media_id
    paths = (str(target),)
    return ExecutionOutcome(
        status="succeeded",
        profile=profile,
        media_id=str(new_media_id),
        output_paths=paths,
        model="video-extend",
        aspect=str(payload["aspect"]) if payload.get("aspect") else None,
        duration=ledger_duration(paths, None),
        charged="no",
    )


async def _execute_media_edit(
    profile: str,
    task_type: str,
    payload: dict[str, Any],
    *,
    proxy: str | None = None,
) -> ExecutionOutcome:
    """Execute ``upscale_image``, ``upscale_video``, or ``extend_video`` via WarmBrowserPool."""
    settings = _settings_with_proxy(proxy)
    media_id = str(payload["media_id"])
    project_id = str(payload.get("project_id") or "").strip() or lookup_project_in_catalog(
        media_id, profile
    )
    if not project_id:
        _, catalog_proj = lookup_media_owner(media_id)
        project_id = catalog_proj
    if not project_id:
        return ExecutionOutcome(
            status="failed",
            profile=profile,
            media_id=media_id,
            error_type="project-required",
            error_detail=(
                f"Could not resolve owning project for media {media_id!r} on profile {profile!r}. "
                "Pass project_id explicitly."
            ),
            charged="no",
        )

    output_root = Path(str(payload["out_dir"])) if payload.get("out_dir") else settings.output_dir
    out_path = _resolve_edit_output_path(task_type, payload, output_root, media_id)
    out_path.parent.mkdir(parents=True, exist_ok=True)

    browser_pool = get_warm_browser_pool()
    profile_dir = settings.profile_subdir(profile)
    started_billed = False

    def _mark_billed(*, check_only: bool = False) -> bool:
        nonlocal started_billed
        if not check_only:
            started_billed = True
        return started_billed

    try:
        async with (
            taskbar_stealth_guard(),
            browser_pool.checkout(
                profile,
                profile_dir=profile_dir,
                headless=settings.headless,
                transport=settings.transport,
                out_dir=output_root,
                settings=settings,
            ) as client,
        ):
            return await _run_edit_on_client(
                client,
                profile=profile,
                task_type=task_type,
                media_id=media_id,
                project_id=project_id,
                payload=payload,
                out_path=out_path,
                mark_billed=_mark_billed,
            )
    except GFlowError as exc:
        charged: ChargedState = (
            exc.charged if exc.charged != "no" else ("maybe" if started_billed else "no")
        )
        return ExecutionOutcome(
            status="indeterminate" if charged != "no" else "failed",
            profile=profile,
            media_id=media_id,
            error_type=exc.problem_type,
            error_detail=exc.detail or str(exc),
            charged=charged,
        )
    except Exception as exc:  # noqa: BLE001 — fail closed if edit raised after billing started
        return ExecutionOutcome(
            status="indeterminate" if started_billed else "failed",
            profile=profile,
            media_id=media_id,
            error_type=type(exc).__name__,
            error_detail=str(exc),
            charged="maybe" if started_billed else "no",
        )


def _resolve_edit_output_path(
    task_type: str,
    payload: dict[str, Any],
    output_root: Path,
    media_id: str,
) -> Path:
    explicit = payload.get("output_file")
    if isinstance(explicit, str) and explicit.strip():
        return Path(explicit)
    today = date.today().isoformat()
    if task_type == "upscale_image":
        scale = str(payload["scale"])
        return output_root / "images" / today / f"{media_id}_{scale}.png"
    if task_type == "upscale_video":
        scale = str(payload["scale"])
        ext = "gif" if scale == "270p" else "mp4"
        return output_root / "videos" / today / f"{media_id}_{scale}.{ext}"
    return output_root / "videos" / today / f"{media_id}_extended.mp4"


def _outcome_from_task(task: QueueTask, *, profile: str, db_path: Path) -> ExecutionOutcome:
    payload = task.payload
    model = str(payload.get("model") or "") or None
    aspect = str(payload.get("aspect") or "") or None
    raw_duration = payload.get("duration")
    duration = float(raw_duration) if isinstance(raw_duration, int) else None

    if task.status == "completed":
        paths = _resolve_output_paths(task, db_path=db_path)
        meta = _resolve_catalog_metadata(task.flow_media_id, db_path=db_path)
        project_id = meta.get("project_id") or (
            str(payload["project_id"]) if payload.get("project_id") else None
        )
        return ExecutionOutcome(
            status="succeeded",
            profile=profile,
            media_id=task.flow_media_id,
            project_id=project_id,
            display_name=meta.get("display_name"),
            quoted_credits=meta.get("quoted_credits"),
            output_paths=paths,
            model=model,
            aspect=aspect,
            duration=ledger_duration(paths, raw_duration),
            charged="no",
        )

    err = task.error or {}
    raw_charged = str(err.get("charged") or "no")
    err_type = str(err.get("type") or err.get("title") or "")
    err_detail = str(err.get("detail") or err.get("title") or "generation failed")
    status = "indeterminate" if task.status == "indeterminate" else "failed"
    is_pre_submit_timeout = False
    if err_type == "https://gflow-cli.dev/errors/unknown" and isinstance(err.get("class"), str):
        exc_class = err["class"]
        checkpoint = task.checkpoint or {}
        err_detail = _describe_unknown_error(err, checkpoint)
        is_pre_submit_timeout = (
            status == "failed"
            and not task.flow_media_id
            and checkpoint.get("phase") == "claimed"
            and checkpoint.get("may_have_spent") is False
            and exc_class == _PLAYWRIGHT_TIMEOUT_CLASS
        )
        if is_pre_submit_timeout:
            err_type = TransportTimeoutError.problem_type
    # Images cost 0 credits, and explicit wire-level WAF submit refusals without a
    # media_id were rejected by Flow before billing — do not block retry_job with a
    # false may_have_spent flag. (Same-egress WAF cooldown still shields siblings.)
    is_free_image = task.task_type in ("t2i", "i2i") and status == "failed"
    is_explicit_waf_refusal = (
        status == "failed"
        and not task.flow_media_id
        and "flow refused the submit: public_error_unusual_activity" in err_detail.lower()
    )
    if is_free_image or is_explicit_waf_refusal or is_pre_submit_timeout:
        charged: ChargedState = "no"
    else:
        charged = "yes" if raw_charged == "yes" else "maybe" if raw_charged == "maybe" else "no"
    raw_exit = (
        exit_code_for(TransportTimeoutError()) if is_pre_submit_timeout else err.get("exit_code")
    )
    return ExecutionOutcome(
        status=status,
        profile=profile,
        media_id=task.flow_media_id,
        project_id=str(payload["project_id"]) if payload.get("project_id") else None,
        model=model,
        aspect=aspect,
        duration=duration,
        error_type=err_type or status,
        error_detail=err_detail,
        charged=charged,
        exit_code=int(raw_exit) if isinstance(raw_exit, int) else None,
    )


def _still_presubmit(checkpoint: dict[str, Any] | None) -> bool:
    # No checkpoint yet means the worker has not even started; the submit gate writes
    # ``submit_attempted`` (or raises) before anything is sent, so None is never past it.
    return checkpoint is None or checkpoint.get("phase") == "claimed"


async def run_with_presubmit_watchdog(worker: Any, claimed: QueueTask, *, limit_s: float) -> bool:
    """Run ``claimed``; stop it if it is still before its submit after ``limit_s`` seconds.

    Returns True when the watchdog stopped it. The worker's cancellation handler then marks
    the task from its checkpoint: still ``claimed`` means nothing reached Flow (failed,
    charged no); a submit that slipped in first leaves it indeterminate, never retried.
    Once past the submit, the job runs on under its own timeouts.
    """
    run = asyncio.ensure_future(worker.run_task(claimed))
    try:
        if limit_s > 0:
            await asyncio.wait({run}, timeout=limit_s)
            if not run.done() and _still_presubmit(worker.repo.read_checkpoint(claimed.task_id)):
                log.warning("plus.pool.presubmit_stall", task_id=claimed.task_id, limit_s=limit_s)
                run.cancel()
                await asyncio.gather(run, return_exceptions=True)
                return True
        await run
        return False
    finally:
        if not run.done():  # this coroutine itself was cancelled
            run.cancel()
            await asyncio.gather(run, return_exceptions=True)


def _presubmit_stall_outcome(profile: str) -> ExecutionOutcome:
    return ExecutionOutcome(
        status="failed",
        profile=profile,
        error_type=PRESUBMIT_STALL,
        error_detail=(
            "The job was still before its submit (browser start, project or uploads) when "
            "the pre-submit watchdog stopped it; nothing was sent to Flow."
        ),
        charged="no",
    )


def _describe_unknown_error(err: dict[str, Any], checkpoint: dict[str, Any] | None) -> str:
    """``<class> in <function> (phase=...): <call> waiting for <locator> [sha256:...]``.

    The worker stores only a hash of an unexpected exception's message; its structured
    summary and the checkpoint phase say where it failed without the redacted text.
    """
    raw_summary = err.get("summary")
    summary = cast("dict[str, Any]", raw_summary) if isinstance(raw_summary, dict) else {}
    text = str(err["class"])
    if summary.get("function"):
        text += f" in {summary['function']}"
    phase = (checkpoint or {}).get("phase")
    if phase:
        text += f" (phase={phase})"
    where = " ".join(
        part
        for part in (
            str(summary.get("call") or ""),
            f"waiting for {summary['locator']}" if summary.get("locator") else "",
        )
        if part
    )
    detail = str(err.get("detail") or err.get("title") or "")
    return f"{text}: {where} [{detail}]" if where else f"{text}: {detail}"


def _extract_asset_meta(row: Any) -> dict[str, Any]:
    meta: dict[str, Any] = {}
    if row[0]:
        meta["project_id"] = str(row[0])
    raw_meta = row[1]
    if not isinstance(raw_meta, str) or not raw_meta.strip():
        return meta
    try:
        parsed = json.loads(raw_meta)
    except ValueError:
        return meta
    if not isinstance(parsed, dict):
        return meta
    parsed_dict = cast("dict[str, Any]", parsed)
    dname = parsed_dict.get("display_name")
    if isinstance(dname, str) and dname.strip():
        meta["display_name"] = dname.strip()
    qc = parsed_dict.get("quoted_credits")
    if isinstance(qc, int) and not isinstance(qc, bool) and qc >= 0:
        meta["quoted_credits"] = qc
    return meta


def _resolve_catalog_metadata(media_id: str | None, *, db_path: Path) -> dict[str, Any]:
    """Read ``flow_project_id``, ``display_name``, and ``quoted_credits`` from ``gflow.db``."""
    if not media_id or not db_path.exists():
        return {}
    con: sqlite3.Connection | None = None
    try:
        con = open_readonly_sqlite(db_path)
        row = con.execute(
            """
            SELECT flow_project_id, metadata_json
            FROM assets
            WHERE flow_media_id = ?
            ORDER BY created_at DESC
            LIMIT 1
            """,
            (media_id,),
        ).fetchone()
    except sqlite3.Error:
        return {}
    finally:
        if con is not None:
            con.close()
    return _extract_asset_meta(row) if row is not None else {}


def _resolve_output_paths(task: QueueTask, *, db_path: Path) -> tuple[str, ...]:
    existing = check_existing_output(task.payload)
    if existing is not None:
        return (str(existing),)
    if not task.flow_media_id or not db_path.exists():
        return ()
    try:
        con = open_readonly_sqlite(db_path)
    except sqlite3.Error:
        return ()
    try:
        paths = _query_media_local_paths(con, task.flow_media_id, exclude_superseded=True)
    except sqlite3.Error:
        return ()
    finally:
        con.close()
    return tuple(paths)
