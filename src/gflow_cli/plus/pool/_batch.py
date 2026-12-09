"""Batch item DAG preparation, label uniqueness checks, and upstream kind inference."""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from typing import Any, cast

from gflow_cli.plus.pool.models import JobKind
from gflow_cli.plus.pool.state_store import PlusStateStore
from gflow_cli.plus.pool.workflows import (
    extract_ref_tokens,
    is_job_ref,
    parse_batch_item,
    ref_token,
    rewrite_payload_refs,
    validate_no_cycles,
)


def _preliminary_kind(item: dict[str, Any]) -> JobKind:
    """Classify an item's ``JobKind`` before resolving upstream ``job:<label>`` references."""
    raw_kind = str(item.get("kind") or "").strip().lower()
    raw_mode = str(item.get("mode") or item.get("task_type") or "").strip().lower()
    if raw_kind in ("upscale_image", "upscale_video", "upscale") or raw_mode in (
        "upscale_image",
        "upscale_video",
    ):
        return "upscale"
    if raw_kind in ("extend", "extend_video") or raw_mode in ("extend", "extend_video"):
        return "extend"
    if raw_kind == "image" or raw_mode in ("t2i", "i2i"):
        return "image"
    return "video"


def _resolve_upstream_kind(
    raw_media: object,
    *,
    resolve_token: Any,
    kind_by_id: dict[str, JobKind],
    store: PlusStateStore,
) -> JobKind | None:
    if not is_job_ref(raw_media):
        return None
    ref_id = str(resolve_token(ref_token(str(raw_media))))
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
    allocated_ids: list[str] = [f"job-{uuid.uuid4().hex[:10]}" for _ in items]
    labels: list[str] = [
        str(item.get("label") or f"item-{idx:02d}") for idx, item in enumerate(items, start=1)
    ]
    label_to_id: dict[str, str] = {}
    index_to_id: dict[str, str] = {}
    kind_by_id: dict[str, JobKind] = {}
    for idx, (jid, lbl, item) in enumerate(zip(allocated_ids, labels, items, strict=True), start=1):
        if lbl in label_to_id:
            raise ValueError(f"Duplicate batch item label: {lbl!r}")
        label_to_id[lbl] = jid
        index_to_id[str(idx)] = jid
        kind_by_id[jid] = _preliminary_kind(item)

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
