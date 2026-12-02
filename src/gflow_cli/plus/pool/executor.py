"""Execution bridge that runs one pool payload via upstream FlowWorker or FlowApiClient.

Reusing ``worker.codec`` and ``worker.daemon.FlowWorker`` guarantees that every
generated image/video is validated identically, recorded into ``gflow.db`` for
``gflow data download`` recovery, and honours ``--max-credits`` and checkpoints.
All execution lanes share ``WarmBrowserPool`` so consecutive jobs on one profile
reuse its live Chrome window instead of paying a cold start every time.
"""

from __future__ import annotations

import json
import os
import sqlite3
import struct
import uuid
from collections.abc import Callable, Sequence
from datetime import date
from pathlib import Path
from typing import Any, cast

from playwright.async_api import TimeoutError as PlaywrightTimeoutError

from gflow_cli.api.image_upscale import TargetResolution
from gflow_cli.api.transports.migrated_video_upscale import VALID_VIDEO_SCALES
from gflow_cli.api.video import MAX_REFERENCE_VIDEOS, is_media_uuid
from gflow_cli.cli_image import lookup_project_in_catalog
from gflow_cli.config import Settings, get_settings
from gflow_cli.data.repository import DataRepository
from gflow_cli.errors import GFlowError, QueueSchemaError, TransportTimeoutError, exit_code_for
from gflow_cli.plus.pool.browser_pool import get_warm_browser_pool
from gflow_cli.plus.pool.models import ChargedState, ExecutionOutcome
from gflow_cli.plus.pool.workflows import is_job_ref, payload_has_job_refs
from gflow_cli.plus.win_stealth import taskbar_stealth_guard
from gflow_cli.worker import codec
from gflow_cli.worker.daemon import FlowWorker
from gflow_cli.worker.queue import QueueTask

_IMAGE_SUFFIXES = (".png", ".jpg", ".jpeg", ".webp")
_PLAYWRIGHT_TIMEOUT_CLASS = (
    f"{PlaywrightTimeoutError.__module__}.{PlaywrightTimeoutError.__qualname__}"
)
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
    con = sqlite3.connect(f"file:{resolved_db.as_posix()}?mode=ro", uri=True)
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
    con = sqlite3.connect(f"file:{resolved_db.as_posix()}?mode=ro", uri=True)
    try:
        rows = con.execute(
            """
            SELECT lf.path
            FROM local_files lf
            JOIN assets a ON a.id = lf.asset_id
            WHERE a.flow_media_id = ?
            ORDER BY lf.id DESC
            """,
            (media_id,),
        ).fetchall()
    except sqlite3.OperationalError:
        return None
    finally:
        con.close()
    for row in rows:
        raw = str(row[0]) if row and row[0] else ""
        if raw and (candidate := Path(raw)).is_file() and candidate.stat().st_size > 0:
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


def _validate_reference_videos(payload: dict[str, Any], *, allow_job_refs: bool) -> None:
    """Reject invalid reference_videos shape, duration conflict, or missing local files."""
    raw_list = payload.get("reference_videos")
    raw_ids = payload.get("reference_video_ids")
    has_videos = bool(raw_list or raw_ids)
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
        prompt = str(payload.get("prompt") or "").strip()
        if not prompt:
            raise QueueSchemaError(f"{task_type} requires a non-empty prompt")
        return dict(payload)
    decoded = codec.decode_payload(task_type, payload)
    return codec.encode_payload(task_type, decoded)


def _settings_with_proxy(proxy: str | None) -> Settings:
    settings = get_settings()
    if proxy and proxy != settings.browser_proxy:
        return settings.model_copy(update={"browser_proxy": proxy})
    return settings


async def execute_via_worker(
    profile: str,
    task_type: str,
    payload: dict[str, Any],
    *,
    proxy: str | None = None,
    on_submit_done: Callable[[], None] | None = None,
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
    task_id = f"plus-{uuid.uuid4().hex[:12]}"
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

    worker = FlowWorker(
        profile_name=profile,
        db_path=str(db_path),
        client_opener=_open_client,
        on_submit_done=on_submit_done,
    )
    claimed: QueueTask | None = None
    try:
        # A logged-in Chrome profile may be visible to the pool before its first catalog write.
        DataRepository(worker.db).upsert_profile(profile, settings.profile_subdir(profile))
        worker.repo.enqueue_task(
            task_id=task_id,
            profile_name=profile,
            task_type=task_type,
            payload=encoded,
        )
        claimed = worker.repo.claim_task(task_id, claimant)
        if claimed is None:
            return ExecutionOutcome(
                status="failed",
                profile=profile,
                error_type="claim-failed",
                error_detail=f"Failed to claim queued task {task_id}",
                charged="no",
            )
        async with taskbar_stealth_guard():
            await worker.run_task(claimed)
        final = worker.repo.get_task(task_id)
    except GFlowError as exc:
        charged: ChargedState = exc.charged if claimed is not None else "no"
        return ExecutionOutcome(
            status="failed",
            profile=profile,
            error_type=exc.problem_type,
            error_detail=exc.detail or str(exc),
            charged=charged,
        )
    finally:
        worker.close()

    if final is None:
        return ExecutionOutcome(
            status="failed",
            profile=profile,
            error_type="task-missing",
            error_detail=f"Task {task_id} vanished after execution",
            charged="maybe",
        )
    return _outcome_from_task(final, profile=profile, db_path=db_path)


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
        err_detail = f"{exc_class}: {err_detail}"
        checkpoint = task.checkpoint or {}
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


def _resolve_catalog_metadata(media_id: str | None, *, db_path: Path) -> dict[str, Any]:
    """Read ``flow_project_id``, ``display_name``, and ``quoted_credits`` from ``gflow.db``."""
    if not media_id or not db_path.exists():
        return {}
    con = sqlite3.connect(f"file:{db_path.as_posix()}?mode=ro", uri=True)
    meta: dict[str, Any] = {}
    try:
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
        if row is not None:
            if row[0]:
                meta["project_id"] = str(row[0])
            raw_meta = row[1]
            if isinstance(raw_meta, str) and raw_meta.strip():
                try:
                    parsed = json.loads(raw_meta)
                except ValueError:
                    parsed = None
                if isinstance(parsed, dict):
                    parsed_dict = cast("dict[str, Any]", parsed)
                    dname = parsed_dict.get("display_name")
                    if isinstance(dname, str) and dname.strip():
                        meta["display_name"] = dname.strip()
                    qc = parsed_dict.get("quoted_credits")
                    if isinstance(qc, int) and not isinstance(qc, bool) and qc >= 0:
                        meta["quoted_credits"] = qc
    except sqlite3.OperationalError:
        return meta
    finally:
        con.close()
    return meta


def _resolve_output_paths(task: QueueTask, *, db_path: Path) -> tuple[str, ...]:
    existing = check_existing_output(task.payload)
    if existing is not None:
        return (str(existing),)
    if not task.flow_media_id or not db_path.exists():
        return ()
    con = sqlite3.connect(f"file:{db_path.as_posix()}?mode=ro", uri=True)
    try:
        rows = con.execute(
            """
            SELECT lf.path
            FROM local_files lf
            JOIN assets a ON a.id = lf.asset_id
            WHERE a.flow_media_id = ? AND lf.superseded_at IS NULL
            ORDER BY lf.id DESC
            """,
            (task.flow_media_id,),
        ).fetchall()
    finally:
        con.close()
    return tuple(str(r[0]) for r in rows if r[0])
