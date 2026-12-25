"""Batch item parsing, DAG preparation, and dependency chaining for gflow-plus workflows.

Allows a single ``gflow_plus_submit_batch`` call to declare multi-step pipelines
such as ``image -> upscale_image``, ``image -> i2v video``, or ``video -> extend``
using ``job:<label>`` references in path or ``media_id`` fields, plus explicit
``depends_on`` edges.
"""

from __future__ import annotations

import hashlib
import uuid
from collections.abc import Callable, Sequence
from enum import IntEnum
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from gflow_cli.api.video import is_media_uuid
from gflow_cli.plus.pool.models import (
    EXTEND_JOB_SPEC,
    IMAGE_JOB_SPEC,
    UPSCALE_JOB_SPEC,
    VIDEO_JOB_SPEC,
    JobKind,
    PoolJob,
    build_extend_payload,
    build_image_payload,
    build_upscale_payload,
    build_video_payload,
    classify_item_kind,
    infer_upscale_task_type,
    infer_video_mode,
)

if TYPE_CHECKING:
    from gflow_cli.plus.pool.state_store import PlusStateStore

JOB_REF_PREFIX = "job:"
_PATH_REF_FIELDS = ("start_image", "end_image")
_LIST_REF_FIELDS = ("ref_paths", "reference_images", "reference_videos")


class _VisitState(IntEnum):
    UNVISITED = 0
    VISITING = 1
    VISITED = 2


def is_job_ref(value: object) -> bool:
    """True when ``value`` is a ``job:<token>`` workflow placeholder."""
    return isinstance(value, str) and value.startswith(JOB_REF_PREFIX) and len(value) > 4


def ref_token(value: str) -> str:
    return value[len(JOB_REF_PREFIX) :].strip()


def payload_has_job_refs(payload: dict[str, Any]) -> bool:
    """True if any path or ``media_id`` field carries a ``job:<token>`` reference."""
    return bool(_iter_payload_refs(payload))


def _iter_payload_refs(payload: dict[str, Any]) -> list[str]:
    refs: list[str] = []
    for key in (*_PATH_REF_FIELDS, "media_id"):
        val = payload.get(key)
        if is_job_ref(val):
            refs.append(ref_token(str(val)))
    for key in _LIST_REF_FIELDS:
        raw = payload.get(key)
        if isinstance(raw, list):
            refs.extend(ref_token(str(e)) for e in cast("list[object]", raw) if is_job_ref(e))
    return refs


def extract_ref_tokens(
    payload: dict[str, Any],
    explicit_deps: Sequence[str] = (),
) -> list[str]:
    """Collect deduplicated upstream reference tokens from payload fields and ``depends_on``."""
    raw_tokens = [
        ref_token(dep) if is_job_ref(dep) else str(dep).strip() for dep in explicit_deps
    ] + _iter_payload_refs(payload)
    return list(dict.fromkeys(tok for tok in raw_tokens if tok))


def rewrite_payload_refs(
    payload: dict[str, Any],
    resolve_token: Callable[[str], str],
) -> dict[str, Any]:
    """Rewrite ``job:<label|index>`` tokens inside ``payload`` to canonical ``job:<job_id>``."""
    out = dict(payload)
    for key in (*_PATH_REF_FIELDS, "media_id"):
        val = out.get(key)
        if is_job_ref(val):
            out[key] = f"{JOB_REF_PREFIX}{resolve_token(ref_token(str(val)))}"
    for key in _LIST_REF_FIELDS:
        raw = out.get(key)
        if isinstance(raw, list):
            out[key] = [
                f"{JOB_REF_PREFIX}{resolve_token(ref_token(str(entry)))}"
                if is_job_ref(entry)
                else entry
                for entry in cast("list[object]", raw)
            ]
    return out


def validate_no_cycles(edges: dict[str, list[str]]) -> None:
    """Raise ``ValueError`` if ``edges`` (job_id -> upstream job_ids) contains a cycle."""
    state: dict[str, _VisitState] = {}

    def _visit(node: str) -> None:
        mark = state.get(node, _VisitState.UNVISITED)
        if mark is _VisitState.VISITING:
            raise ValueError(f"Cyclic dependency detected involving job {node!r}")
        if mark is _VisitState.VISITED:
            return
        state[node] = _VisitState.VISITING
        for dep in edges.get(node, ()):
            if dep in edges:
                _visit(dep)
        state[node] = _VisitState.VISITED

    for node in edges:
        _visit(node)


def _lookup_dep(dep_jobs: dict[str, PoolJob], raw: str, field_name: str) -> PoolJob:
    dep_id = ref_token(raw)
    upstream = dep_jobs.get(dep_id)
    if upstream is None:
        raise ValueError(f"{field_name}: upstream job {dep_id!r} not found")
    return upstream


def _first_output_path(upstream: PoolJob, field_name: str) -> str:
    raw_paths = (upstream.result or {}).get("output_paths")
    paths: list[object] = cast("list[object]", raw_paths) if isinstance(raw_paths, list) else []
    if not paths:
        raise ValueError(
            f"{field_name}: upstream job {upstream.job_id!r} produced no local output path"
        )
    return str(paths[0])


def _apply_media_id_ref(payload: dict[str, Any], dep_jobs: dict[str, PoolJob]) -> str | None:
    raw_media = payload.get("media_id")
    if not is_job_ref(raw_media):
        return None
    upstream = _lookup_dep(dep_jobs, str(raw_media), "media_id")
    media_id = (upstream.result or {}).get("media_id")
    if not media_id:
        raise ValueError(f"media_id: upstream job {upstream.job_id!r} produced no Flow media_id")
    payload["media_id"] = str(media_id)
    upstream_proj = (upstream.result or {}).get("project_id") or upstream.payload.get("project_id")
    if upstream_proj and not payload.get("project_id"):
        payload["project_id"] = str(upstream_proj)
    if upstream.assigned_profile and upstream.assigned_profile != "cached":
        return upstream.assigned_profile
    return None


def _sha256_file(path_str: str) -> str | None:
    path = Path(path_str)
    if not path.is_file():
        return None
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        return None


def _upstream_in_project_asset(
    upstream: PoolJob,
    field_name: str,
) -> tuple[str, str, str, str, str, str] | None:
    """Return ``(media_id, display_name, project_id, local_path, sha256, profile)`` when an
    upstream job produced a catalogued in-project asset reusable without re-uploading."""
    result = upstream.result or {}
    media_id = result.get("media_id")
    display_name = result.get("display_name")
    project_id = result.get("project_id") or upstream.payload.get("project_id")
    profile = upstream.assigned_profile
    if (
        not isinstance(media_id, str)
        or not is_media_uuid(media_id)
        or not isinstance(display_name, str)
        or not display_name.strip()
        or not isinstance(project_id, str)
        or not project_id.strip()
        or not profile
        or profile == "cached"
    ):
        return None
    local_path = _first_output_path(upstream, field_name)
    sha = _sha256_file(local_path)
    if sha is None:
        return None
    return media_id, display_name.strip(), project_id.strip(), local_path, sha, profile


def _materialize_frame_refs(
    payload: dict[str, Any], job: PoolJob, dep_jobs: dict[str, PoolJob]
) -> str | None:
    inferred_profile: str | None = None
    explicit_project = payload.get("project_id")
    for key in _PATH_REF_FIELDS:
        val = payload.get(key)
        if not is_job_ref(val):
            continue
        upstream = _lookup_dep(dep_jobs, str(val), key)
        reusable = _upstream_in_project_asset(upstream, key) if job.kind == "video" else None
        if reusable is not None:
            media_id, display_name, proj_id, local_path, sha, up_profile = reusable
            same_project = not explicit_project or str(explicit_project) == proj_id
            same_profile = (not job.preferred_profile or job.preferred_profile == up_profile) and (
                not inferred_profile or inferred_profile == up_profile
            )
            if same_project and same_profile:
                ref_prefix = "start_image_ref" if key == "start_image" else "end_image_ref"
                payload.pop(key, None)
                payload[ref_prefix] = media_id
                payload[f"{ref_prefix}_display_name"] = display_name
                payload[f"{ref_prefix}_local_path"] = local_path
                payload[f"{ref_prefix}_local_sha256"] = sha
                if not payload.get("project_id"):
                    payload["project_id"] = proj_id
                    explicit_project = proj_id
                inferred_profile = up_profile
                continue
        payload[key] = _first_output_path(upstream, key)
    return inferred_profile


def _resolve_video_ref_entry(
    raw: object,
    dep_jobs: dict[str, PoolJob],
    payload: dict[str, Any],
    preferred_profile: str | None,
) -> tuple[object, str | None]:
    """Resolve one ``reference_videos`` entry; prefer in-project ``media_id`` reuse over upload."""
    if not is_job_ref(raw):
        return raw, None
    upstream = _lookup_dep(dep_jobs, str(raw), "reference_videos")
    media_id = (upstream.result or {}).get("media_id")
    upstream_proj = (upstream.result or {}).get("project_id") or upstream.payload.get("project_id")
    upstream_prof = upstream.assigned_profile
    same_profile = not preferred_profile or preferred_profile == upstream_prof
    same_project = not payload.get("project_id") or payload.get("project_id") == upstream_proj
    if (
        isinstance(media_id, str)
        and is_media_uuid(media_id)
        and upstream_proj
        and upstream_prof
        and upstream_prof != "cached"
        and same_profile
        and same_project
    ):
        if not payload.get("project_id"):
            payload["project_id"] = str(upstream_proj)
        return media_id, upstream_prof
    return _first_output_path(upstream, "reference_videos"), None


def _materialize_video_ref_list(
    entries: list[object],
    dep_jobs: dict[str, PoolJob],
    payload: dict[str, Any],
    preferred_profile: str | None,
) -> tuple[list[object], str | None]:
    resolved_videos: list[object] = []
    inferred: str | None = None
    for entry in entries:
        resolved_val, prof = _resolve_video_ref_entry(entry, dep_jobs, payload, preferred_profile)
        resolved_videos.append(resolved_val)
        if prof and inferred is None:
            inferred = prof
    return resolved_videos, inferred


def _try_reuse_in_project_image_refs(
    entries: list[object],
    dep_jobs: dict[str, PoolJob],
    payload: dict[str, Any],
    *,
    key: str,
    explicit_project: object,
    inferred_profile: str | None,
    preferred_profile: str | None = None,
) -> tuple[bool, str | None]:
    """Bind all-upstream ``ref_paths`` in-place when they share one project & profile."""
    if not entries or not all(is_job_ref(e) for e in entries):
        return False, None
    assets = [_upstream_in_project_asset(_lookup_dep(dep_jobs, str(e), key), key) for e in entries]
    if not all(a is not None for a in assets):
        return False, None
    typed_assets = [a for a in assets if a is not None]
    projs = {a[2] for a in typed_assets}
    profs = {a[5] for a in typed_assets}
    if (
        len(projs) != 1
        or len(profs) != 1
        or (explicit_project and str(explicit_project) not in projs)
        or (inferred_profile and inferred_profile not in profs)
        or (preferred_profile and preferred_profile not in profs)
    ):
        return False, None
    proj_id = next(iter(projs))
    up_profile = next(iter(profs))
    existing_refs = list(payload.get("refs") or [])
    ref_meta: dict[str, dict[str, str]] = dict(payload.get("ref_meta") or {})
    for media_id, display_name, pid, local_path, sha, _prof in typed_assets:
        existing_refs.append(media_id)
        ref_meta[media_id] = {
            "display_name": display_name,
            "local_path": local_path,
            "local_sha256": sha,
            "flow_project_id": pid,
        }
    payload["refs"] = existing_refs
    payload["ref_meta"] = ref_meta
    payload.pop(key, None)
    if not payload.get("project_id"):
        payload["project_id"] = proj_id
    return True, up_profile


def materialize_payload(
    job: PoolJob,
    dep_jobs: dict[str, PoolJob],
) -> tuple[dict[str, Any], str | None]:
    """Substitute ``job:<job_id>`` placeholders using succeeded upstream jobs."""
    payload = dict(job.payload)
    inferred_profile = _materialize_frame_refs(payload, job, dep_jobs)

    for key in _LIST_REF_FIELDS:
        raw = payload.get(key)
        if not isinstance(raw, list):
            continue
        entries = cast("list[object]", raw)
        if key == "reference_videos":
            resolved_vids, vid_prof = _materialize_video_ref_list(
                entries, dep_jobs, payload, job.preferred_profile
            )
            payload[key] = resolved_vids
            inferred_profile = inferred_profile or vid_prof
            continue
        if job.kind == "image" and key == "ref_paths":
            reused, img_prof = _try_reuse_in_project_image_refs(
                entries,
                dep_jobs,
                payload,
                key=key,
                explicit_project=payload.get("project_id"),
                inferred_profile=inferred_profile,
                preferred_profile=job.preferred_profile,
            )
            if reused:
                inferred_profile = img_prof
                continue
        payload[key] = [
            _first_output_path(_lookup_dep(dep_jobs, str(e), key), key) if is_job_ref(e) else e
            for e in entries
        ]

    media_inferred = _apply_media_id_ref(payload, dep_jobs)
    return payload, inferred_profile or media_inferred


def _extract_image_payload(item: dict[str, Any]) -> dict[str, Any]:
    return build_image_payload(item)


def parse_batch_item(
    item: dict[str, Any],
    *,
    upstream_kind: JobKind | None = None,
) -> tuple[JobKind, str, dict[str, Any]]:
    """Parse one batch item dict into ``(kind, task_type, payload)``."""
    raw_kind = str(item.get("kind") or "").strip().lower()
    raw_mode = str(item.get("mode") or item.get("task_type") or "").strip().lower()

    if raw_kind in ("upscale_image", "upscale_video", "upscale") or raw_mode in (
        "upscale_image",
        "upscale_video",
    ):
        UPSCALE_JOB_SPEC.reject_unknown_keys(item)
        task_type = infer_upscale_task_type(item, upstream_kind=upstream_kind)
        return "upscale", task_type, build_upscale_payload(item, task_type)

    if raw_kind in ("extend", "extend_video") or raw_mode in ("extend", "extend_video"):
        EXTEND_JOB_SPEC.reject_unknown_keys(item)
        return "extend", "extend_video", build_extend_payload(item)

    if raw_kind == "image" or raw_mode in ("t2i", "i2i"):
        IMAGE_JOB_SPEC.reject_unknown_keys(item)
        has_refs = bool(item.get("ref_paths") or item.get("refs") or item.get("reference_images"))
        task_type = raw_mode if raw_mode in ("t2i", "i2i") else ("i2i" if has_refs else "t2i")
        return "image", task_type, _extract_image_payload(item)

    if raw_kind and raw_kind != "video":
        raise ValueError(
            f"Unknown batch item kind {raw_kind!r}; expected one of "
            "'image', 'video', 'upscale_image', 'upscale_video', 'upscale', 'extend_video'"
        )
    VIDEO_JOB_SPEC.reject_unknown_keys(item)
    mode = raw_mode if raw_mode in ("t2v", "i2v", "r2v") else infer_video_mode(item)
    return "video", mode, build_video_payload(item, mode=mode)


def _resolve_upstream_kind(
    raw_media: object,
    *,
    resolve_token: Callable[[str], str],
    kind_by_id: dict[str, JobKind],
    store: PlusStateStore,
) -> JobKind | None:
    if not is_job_ref(raw_media):
        return None
    ref_id = resolve_token(ref_token(str(raw_media)))
    if ref_id in kind_by_id:
        return kind_by_id[ref_id]
    existing = store.get_job(ref_id)
    return existing.kind if existing is not None else None


def prepare_batch_items(
    items: Sequence[dict[str, Any]],
    *,
    store: PlusStateStore,
    skip_if_exists: bool,
) -> list[dict[str, Any]]:
    """Pre-allocate IDs, reject duplicate labels, resolve ``job:<ref>`` links, and check cycles."""
    allocated_ids = [f"job-{uuid.uuid4().hex[:10]}" for _ in items]
    labels = [str(item.get("label") or f"item-{idx:02d}") for idx, item in enumerate(items, 1)]
    label_to_id: dict[str, str] = {}
    index_to_id: dict[str, str] = {}
    kind_by_id: dict[str, JobKind] = {}
    for idx, (jid, lbl, item) in enumerate(zip(allocated_ids, labels, items, strict=True), start=1):
        if lbl in label_to_id:
            raise ValueError(f"Duplicate batch item label: {lbl!r}")
        label_to_id[lbl] = jid
        index_to_id[str(idx)] = jid
        kind_by_id[jid] = classify_item_kind(item)

    def _resolve_token(tok: str) -> str:
        if tok in label_to_id:
            return label_to_id[tok]
        if tok in index_to_id:
            return index_to_id[tok]
        if store.get_job(tok) is not None:
            return tok
        raise ValueError(f"Unknown upstream job reference: {tok!r}")

    prepared: list[dict[str, Any]] = []
    edges: dict[str, list[str]] = {}
    for idx, item in enumerate(items):
        jid = allocated_ids[idx]
        upstream_kind = _resolve_upstream_kind(
            item.get("media_id"),
            resolve_token=_resolve_token,
            kind_by_id=kind_by_id,
            store=store,
        )
        kind, task_type, payload = parse_batch_item(item, upstream_kind=upstream_kind)
        kind_by_id[jid] = kind
        raw_deps = item.get("depends_on")
        explicit: list[str] = (
            [str(d) for d in cast("list[object]", raw_deps)]
            if isinstance(raw_deps, list)
            else ([str(raw_deps)] if raw_deps else [])
        )
        dep_ids = [_resolve_token(tok) for tok in extract_ref_tokens(payload, explicit)]
        edges[jid] = dep_ids
        prepared.append(
            {
                "job_id": jid,
                "label": labels[idx],
                "kind": kind,
                "task_type": task_type,
                "payload": rewrite_payload_refs(payload, _resolve_token),
                "profile": item.get("profile"),
                "depends_on": dep_ids,
                "skip_if_exists": bool(item.get("skip_if_exists", skip_if_exists)),
            }
        )
    validate_no_cycles(edges)
    return prepared
