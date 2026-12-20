"""Retry partitioning and cross-profile Flow ID stripping helpers."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any, cast

from gflow_cli.api.video import is_media_uuid
from gflow_cli.plus.pool.executor import lookup_media_local_path, lookup_media_owner
from gflow_cli.plus.pool.models import JobKind, PoolJob
from gflow_cli.plus.pool.workflows import rewrite_payload_refs

_FRAME_REF_SUFFIXES = ("", "_name", "_display_name", "_local_path", "_local_sha256")


def partition_retry_targets(
    targets: Sequence[PoolJob], *, force_spent: bool
) -> tuple[list[PoolJob], list[dict[str, Any]]]:
    """Split candidate retry targets into safe retryables and explained skips."""
    retryable: list[PoolJob] = []
    skipped: list[dict[str, Any]] = []
    for orig in targets:
        if orig.status not in ("failed", "cancelled", "indeterminate"):
            skipped.append(
                {"job_id": orig.job_id, "reason": f"status is {orig.status}, not retryable"}
            )
            continue
        if orig.superseded_by:
            skipped.append(
                {
                    "job_id": orig.job_id,
                    "reason": (
                        f"already retried as {orig.superseded_by}; "
                        "retry the replacement job if it failed"
                    ),
                }
            )
            continue
        if (orig.may_have_spent or orig.status == "indeterminate") and not force_spent:
            skipped.append(
                {
                    "job_id": orig.job_id,
                    "reason": (
                        "may_have_spent is true; check Flow / gflow_plus_list_media first, "
                        "or pass force_spent=True to confirm re-submission"
                    ),
                }
            )
            continue
        retryable.append(orig)
    return retryable, skipped


def _strip_frame_slot_refs(payload: dict[str, Any]) -> bool:
    stripped = False
    for slot in ("start_image", "end_image"):
        ref_key = f"{slot}_ref"
        ref_id = payload.get(ref_key)
        ref_name = payload.get(f"{ref_key}_name")
        if not ref_id and not ref_name:
            continue
        local_val = payload.get(f"{ref_key}_local_path")
        if not local_val and isinstance(ref_id, str) and is_media_uuid(ref_id):
            found = lookup_media_local_path(ref_id)
            local_val = str(found) if found is not None else None
        if local_val and not payload.get(slot):
            payload[slot] = str(local_val)
        for suffix in _FRAME_REF_SUFFIXES:
            payload.pop(f"{ref_key}{suffix}", None)
        stripped = True
    return stripped


def _strip_image_refs(payload: dict[str, Any]) -> bool:
    raw_refs = payload.get("refs")
    raw_ref_media_ids = payload.get("ref_media_ids")
    if not raw_refs and not raw_ref_media_ids:
        return False
    meta_raw = payload.get("ref_meta")
    meta_map: dict[str, dict[str, Any]] = (
        cast("dict[str, dict[str, Any]]", meta_raw) if isinstance(meta_raw, dict) else {}
    )
    ref_ids = [str(mid) for mid in cast("list[object]", raw_refs or raw_ref_media_ids or [])]
    fallback_paths: list[str] = []
    for mid in ref_ids:
        local = meta_map.get(mid, {}).get("local_path")
        if not local and is_media_uuid(mid):
            found = lookup_media_local_path(mid)
            local = str(found) if found is not None else None
        if local:
            fallback_paths.append(str(local))
    if fallback_paths:
        existing = [str(p) for p in cast("list[object]", payload.get("ref_paths") or [])]
        payload["ref_paths"] = list(dict.fromkeys([*existing, *fallback_paths]))
    if len(fallback_paths) < len(ref_ids):
        missing = [
            mid
            for mid in ref_ids
            if not (
                meta_map.get(mid, {}).get("local_path")
                or (is_media_uuid(mid) and lookup_media_local_path(mid))
            )
        ]
        msg = (
            "Cannot strip cross-profile image reference(s) without local file fallback: "
            + ", ".join(missing)
        )
        raise ValueError(msg)
    payload.pop("refs", None)
    payload.pop("ref_meta", None)
    payload.pop("ref_media_ids", None)
    return True


def _replace_cross_profile_video_list(
    raw_vids: list[object], *, target_profile: str | None
) -> tuple[list[object], bool]:
    updated: list[object] = []
    stripped = False
    for entry in raw_vids:
        text = str(entry)
        if is_media_uuid(text):
            owner, _ = lookup_media_owner(text)
            if target_profile is None or (owner and owner != target_profile):
                local = lookup_media_local_path(text)
                updated.append(str(local) if local is not None else entry)
                stripped = True
                continue
        updated.append(entry)
    return updated, stripped


def _strip_cross_profile_video_ids(
    raw_vid_ids: list[object], *, target_profile: str | None
) -> tuple[list[str], list[str], bool]:
    restored: list[str] = []
    kept: list[str] = []
    stripped = False
    for entry in raw_vid_ids:
        text = str(entry)
        owner, _ = lookup_media_owner(text)
        if target_profile is None or (owner and owner != target_profile):
            local = lookup_media_local_path(text)
            if local is not None:
                restored.append(str(local))
            stripped = True
        else:
            kept.append(text)
    return restored, kept, stripped


def _strip_video_ref_ids(payload: dict[str, Any], *, target_profile: str | None) -> bool:
    stripped = False
    raw_vids = payload.get("reference_videos")
    if isinstance(raw_vids, list):
        payload["reference_videos"], stripped = _replace_cross_profile_video_list(
            cast("list[object]", raw_vids), target_profile=target_profile
        )
    raw_vid_ids = payload.get("reference_video_ids")
    if isinstance(raw_vid_ids, list) and raw_vid_ids:
        restored, kept, ids_stripped = _strip_cross_profile_video_ids(
            cast("list[object]", raw_vid_ids), target_profile=target_profile
        )
        stripped = stripped or ids_stripped
        if restored:
            existing = list(cast("list[object]", payload.get("reference_videos") or []))
            payload["reference_videos"] = [*existing, *restored]
        if kept:
            payload["reference_video_ids"] = kept
        else:
            payload.pop("reference_video_ids", None)
    return stripped


def strip_cross_profile_refs(
    payload: dict[str, Any],
    *,
    kind: JobKind,
    target_profile: str | None = None,
    strip_project_id: bool = False,
) -> dict[str, Any]:
    """Strip Flow-account-scoped IDs while preserving local file fallbacks."""
    out = dict(payload)
    if kind in ("upscale", "extend"):
        return out
    stripped = _strip_frame_slot_refs(out)
    if kind == "image":
        stripped = _strip_image_refs(out) or stripped
    if kind == "video":
        stripped = _strip_video_ref_ids(out, target_profile=target_profile) or stripped
    if stripped or strip_project_id:
        out.pop("project_id", None)
    return out


def _origin_profile(orig: PoolJob) -> str | None:
    if orig.assigned_profile and orig.assigned_profile != "cached":
        return orig.assigned_profile
    if orig.preferred_profile:
        return orig.preferred_profile
    for attempt in reversed(orig.attempts):
        prof = attempt.get("profile")
        if isinstance(prof, str) and prof.strip():
            return prof.strip()
    for key in ("start_image_ref", "end_image_ref"):
        ref_id = orig.payload.get(key)
        if isinstance(ref_id, str) and is_media_uuid(ref_id):
            owner, _ = lookup_media_owner(ref_id)
            if owner:
                return owner
    return None


def build_retry_payload(
    orig: PoolJob,
    *,
    remap: Callable[[str], str],
    preferred_profile: str | None,
) -> dict[str, Any]:
    """Clone ``orig.payload`` for retry, stripping cross-profile IDs when switching accounts."""
    cloned = rewrite_payload_refs(orig.payload, remap)
    origin = _origin_profile(orig)
    switching = bool(origin and (preferred_profile is None or preferred_profile != origin))
    if switching:
        return strip_cross_profile_refs(
            cloned,
            kind=orig.kind,
            target_profile=preferred_profile,
            strip_project_id=True,
        )
    return cloned
