"""Reference video validation and catalog resolution helpers for MCP tools."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from gflow_cli.api.video import (
    I2V_DEFAULT_MODEL,
    MAX_REFERENCE_VIDEOS,
    VIDEO_DURATION_CHOICES,
    VideoModel,
    is_media_uuid,
    validate_duration_for_model,
)
from gflow_cli.data.repository import DataRepository, verified_local_path


def validate_mcp_video_duration(
    *,
    duration: int | None,
    model: str | None,
    mode: str,
    initial_frame: str | None,
    end_frame: str | None,
    reference_videos: list[str] | None,
    bad_param: Any,
) -> dict[str, Any] | None:
    """Validate MCP video ``duration`` up front (including conflict with ``reference_videos``)."""
    if duration is None:
        return None
    if reference_videos:
        return bad_param(
            "Unsupported duration with reference_videos",
            "duration cannot be specified when reference_videos is provided: "
            "Flow fixes output clip length to match the reference video.",
        )
    if duration not in VIDEO_DURATION_CHOICES:
        return bad_param(
            "Unsupported duration",
            f"duration must be one of {list(VIDEO_DURATION_CHOICES)} seconds; got {duration}",
        )
    effective = VideoModel.from_cli(model) if model is not None else None
    if effective is None and mode == "i2v" and (initial_frame or end_frame):
        effective = I2V_DEFAULT_MODEL
    try:
        validate_duration_for_model(
            effective, duration, end_frame=mode == "i2v" and bool(end_frame)
        )
    except ValueError as exc:
        return bad_param("Unsupported duration for model", str(exc))
    return None


def validate_cli_r2v_inputs(
    refs: tuple[str, ...],
    reference_videos: tuple[str, ...],
    reference_entities: tuple[str, ...],
    duration: str | None,
) -> str | None:
    """Return a CLI usage error message for invalid ``video r2v`` ref inputs, else ``None``."""
    if not refs and not reference_videos and not reference_entities:
        return "video r2v requires at least one --ref, --ref-video, or --reference-entity."
    if len(reference_videos) > MAX_REFERENCE_VIDEOS:
        return (
            f"At most {MAX_REFERENCE_VIDEOS} --ref-video is allowed; got {len(reference_videos)}."
        )
    for vid in reference_videos:
        if not is_media_uuid(vid) and not Path(vid).is_file():
            return f"--ref-video {vid!r} is neither a valid UUID nor an existing file."
    if reference_videos and duration is not None:
        return (
            "--duration cannot be combined with --ref-video: "
            "Flow fixes output length to the reference video."
        )
    return None


def resolve_video_ref_ids(
    data_repo: DataRepository,
    profile: str,
    payload: dict[str, Any],
) -> None:
    """Keep in-project video UUIDs for zero-upload reuse; fall back to local path cross-project."""
    if "reference_video_ids" not in payload:
        return
    kept_ids: list[str] = []
    local_paths = list(payload.get("reference_videos", []))
    target_project = payload.get("project_id")
    for vid in payload.get("reference_video_ids", []):
        asset = data_repo.get_asset_by_any_id(profile, vid)
        if asset is None:
            kept_ids.append(vid)
            continue
        if not target_project and asset.flow_project_id:
            payload["project_id"] = asset.flow_project_id
            target_project = asset.flow_project_id
            kept_ids.append(vid)
            continue
        if target_project and asset.flow_project_id == target_project:
            kept_ids.append(vid)
            continue
        fallback = next(
            (str(p) for lf in asset.local_files if (p := verified_local_path(lf)) is not None),
            None,
        )
        if fallback is not None:
            local_paths.append(fallback)
        else:
            kept_ids.append(vid)
    if kept_ids:
        payload["reference_video_ids"] = kept_ids
    else:
        payload.pop("reference_video_ids", None)
    if local_paths:
        payload["reference_videos"] = local_paths


def resolve_video_references(
    reference_videos: list[str] | None,
    *,
    duration: int | None,
    bad_param: Any,
) -> tuple[dict[str, list[str]] | None, dict[str, Any] | None]:
    """Validate & split ``reference_videos`` into Flow UUIDs vs existing local file paths."""
    if not reference_videos:
        return {}, None
    if duration is not None:
        return None, bad_param(
            "Unsupported duration with reference_videos",
            "duration cannot be specified when reference_videos is provided: "
            "Flow fixes output clip length to match the reference video.",
        )
    if len(reference_videos) > MAX_REFERENCE_VIDEOS:
        return None, bad_param(
            "Too Many Reference Videos",
            f"At most {MAX_REFERENCE_VIDEOS} reference video is supported; "
            f"got {len(reference_videos)}.",
        )
    video_ids: list[str] = []
    video_paths: list[str] = []
    for ref in reference_videos:
        if is_media_uuid(ref):
            video_ids.append(ref)
            continue
        path = Path(ref).resolve()
        if not path.is_file():
            return None, bad_param(
                "Invalid Reference Video",
                f"Reference video path '{ref}' does not exist or is not a file.",
            )
        video_paths.append(str(path))
    out: dict[str, list[str]] = {}
    if video_paths:
        out["reference_videos"] = video_paths
    if video_ids:
        out["reference_video_ids"] = video_ids
    return out, None
