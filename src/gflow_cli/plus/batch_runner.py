"""Multi-manifest batch runner with periodic progress reporting and safe retry passes."""

from __future__ import annotations

import asyncio
import json
from collections import deque
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, cast

from gflow_cli.plus.pool.manager import PoolJobManager
from gflow_cli.plus.pool.models import PoolJob

_ROLLING_WINDOW_S = 600.0
_SQLITE_CHUNK = 400
_ALL_STATUSES: tuple[str, ...] = (
    "queued",
    "running",
    "succeeded",
    "failed",
    "indeterminate",
    "cancelled",
)


def load_manifest_items(manifest: Path) -> list[dict[str, Any]]:
    """Parse a JSON batch manifest (either a list or an object with ``items``)."""
    raw = json.loads(manifest.read_text(encoding="utf-8"))
    if isinstance(raw, dict):
        mapping = cast("dict[str, object]", raw)
        if "items" in mapping and isinstance(mapping["items"], list):
            return cast("list[dict[str, Any]]", mapping["items"])
    if isinstance(raw, list):
        return cast("list[dict[str, Any]]", raw)
    msg = f"Manifest {manifest} must be a JSON list or an object containing 'items'."
    raise ValueError(msg)


def format_duration_short(seconds: float) -> str:
    """Human-readable compact ETA such as ``45s``, ``3m12s``, or ``1h05m``."""
    total = max(0, round(seconds))
    if total < 60:
        return f"{total}s"
    minutes, rem_s = divmod(total, 60)
    if minutes < 60:
        return f"{minutes}m{rem_s:02d}s"
    hours, rem_m = divmod(minutes, 60)
    return f"{hours}h{rem_m:02d}m"


class _ProgressTracker:
    """Tracks newly completed jobs over a 10-minute rolling window and formats progress lines."""

    def __init__(
        self,
        *,
        started_at: float,
        unit: str,
        seen_succeeded: set[str],
    ) -> None:
        self._started_at = started_at
        self._unit = unit
        self._seen_succeeded = seen_succeeded
        self._completions: deque[float] = deque()

    def record_snapshot(self, jobs: Sequence[PoolJob], now: float) -> dict[str, int]:
        counts = dict.fromkeys(_ALL_STATUSES, 0)
        for job in jobs:
            counts[job.status] = counts.get(job.status, 0) + 1
            if (
                job.status == "succeeded"
                and job.job_id not in self._seen_succeeded
                and not (job.result or {}).get("skipped_existing")
            ):
                self._seen_succeeded.add(job.job_id)
                self._completions.append(now)
        cutoff = now - _ROLLING_WINDOW_S
        while self._completions and self._completions[0] < cutoff:
            self._completions.popleft()
        return counts

    def format_line(self, counts: dict[str, int], now: float, *, prefix: str = "") -> str:
        window_s = min(_ROLLING_WINDOW_S, max(1.0, now - self._started_at))
        rate_per_min = (len(self._completions) / window_s) * 60.0
        remaining = counts["queued"] + counts["running"]
        if remaining == 0:
            eta = "0s"
        elif rate_per_min > 0:
            eta = format_duration_short((remaining / rate_per_min) * 60.0)
        else:
            eta = "--"
        total = sum(counts.values())
        tag = f"[{prefix}] " if prefix else ""
        return (
            f"{tag}done={counts['succeeded']}/{total} failed={counts['failed']} "
            f"indeterminate={counts['indeterminate']} queued={counts['queued']} "
            f"running={counts['running']} | {rate_per_min:.2f} {self._unit}/min (10m) | ETA {eta}"
        )


def _fetch_jobs_chunked(manager: PoolJobManager, job_ids: Sequence[str]) -> list[PoolJob]:
    out: list[PoolJob] = []
    for idx in range(0, len(job_ids), _SQLITE_CHUNK):
        out.extend(manager.store.get_jobs(job_ids[idx : idx + _SQLITE_CHUNK]))
    return out


def _is_free_final_failure(job: PoolJob) -> bool:
    if job.status != "failed" or job.may_have_spent:
        return False
    err = job.error or {}
    return str(err.get("charged", "no")) == "no"


async def _wait_with_progress(
    manager: PoolJobManager,
    *,
    slot_job_ids: Sequence[str],
    active_job_ids: Sequence[str],
    tracker: _ProgressTracker,
    progress_interval: float,
    emit_progress: Callable[[str], None],
    prefix: str,
) -> list[PoolJob]:
    """Wait until ``active_job_ids`` finish, emitting periodic progress over ``slot_job_ids``."""
    loop = asyncio.get_running_loop()
    last_emit = loop.time()
    step = 25.0 if progress_interval <= 0 else max(0.05, min(progress_interval, 5.0))
    while True:
        state = await manager.wait_jobs(job_ids=active_job_ids, timeout_s=step)
        now = loop.time()
        jobs = _fetch_jobs_chunked(manager, slot_job_ids)
        counts = tracker.record_snapshot(jobs, now)
        if progress_interval > 0 and (state["done"] or (now - last_emit) >= progress_interval):
            emit_progress(tracker.format_line(counts, now, prefix=prefix))
            last_emit = now
        if state["done"]:
            return jobs


def _summarize_slots(
    batch_id: str, jobs: Sequence[PoolJob], retries_performed: int
) -> dict[str, Any]:
    counts = dict.fromkeys(_ALL_STATUSES, 0)
    for job in jobs:
        counts[job.status] = counts.get(job.status, 0) + 1
    return {
        "batch_id": batch_id,
        "done": (counts["queued"] + counts["running"]) == 0,
        "total": sum(counts.values()),
        "counts": counts,
        "retries_performed": retries_performed,
        "jobs": [j.to_public_dict() for j in jobs[:500]],
    }


async def _run_one_manifest(
    manager: PoolJobManager,
    *,
    manifest_name: str,
    items: Sequence[dict[str, Any]],
    skip_if_exists: bool,
    retries: int,
    progress_interval: float,
    emit_progress: Callable[[str], None],
    show_prefix: bool,
) -> dict[str, Any]:
    submitted = await manager.submit_batch(items, skip_if_exists=skip_if_exists)
    batch_id = str(submitted["batch_id"])
    submitted_jobs = cast("list[dict[str, Any]]", submitted["jobs"])
    slot_ids = [str(entry["job_id"]) for entry in submitted_jobs]
    pre_done = {str(entry["job_id"]) for entry in submitted_jobs if entry["status"] == "succeeded"}
    unit = "img" if all(entry.get("kind") == "image" for entry in submitted_jobs) else "job"
    tracker = _ProgressTracker(
        started_at=asyncio.get_running_loop().time(),
        unit=unit,
        seen_succeeded=pre_done,
    )
    prefix = manifest_name if show_prefix else ""
    jobs = await _wait_with_progress(
        manager,
        slot_job_ids=slot_ids,
        active_job_ids=slot_ids,
        tracker=tracker,
        progress_interval=progress_interval,
        emit_progress=emit_progress,
        prefix=prefix,
    )

    retries_performed = 0
    for _pass_idx in range(retries):
        retry_targets = [j.job_id for j in jobs if _is_free_final_failure(j)]
        if not retry_targets:
            break
        retried = await manager.retry_jobs(
            job_ids=retry_targets,
            force_spent=False,
            skip_if_exists=skip_if_exists,
        )
        entries = cast("list[dict[str, Any]]", retried.get("retried", []))
        if not entries:
            break
        retries_performed += 1
        mapping = {
            str(entry["original_job_id"]): str(entry["new_job"]["job_id"]) for entry in entries
        }
        slot_ids = [mapping.get(jid, jid) for jid in slot_ids]
        new_ids = list(mapping.values())
        jobs = await _wait_with_progress(
            manager,
            slot_job_ids=slot_ids,
            active_job_ids=new_ids,
            tracker=tracker,
            progress_interval=progress_interval,
            emit_progress=emit_progress,
            prefix=prefix,
        )

    summary = _summarize_slots(batch_id, jobs, retries_performed)
    summary["manifest"] = manifest_name
    return summary


async def run_manifests(
    manager: PoolJobManager,
    manifests: Sequence[tuple[Path, list[dict[str, Any]]]],
    *,
    skip_if_exists: bool = True,
    retries: int = 0,
    progress_interval: float = 30.0,
    emit_progress: Callable[[str], None],
) -> dict[str, Any]:
    """Run one or more parsed manifests sequentially in one process and aggregate summaries."""
    multi = len(manifests) > 1
    results: list[dict[str, Any]] = []
    for manifest_path, items in manifests:
        one = await _run_one_manifest(
            manager,
            manifest_name=manifest_path.name,
            items=items,
            skip_if_exists=skip_if_exists,
            retries=retries,
            progress_interval=progress_interval,
            emit_progress=emit_progress,
            show_prefix=multi,
        )
        results.append(one)

    if len(results) == 1:
        single = dict(results[0])
        single["batches"] = [
            {
                "manifest": single["manifest"],
                "batch_id": single["batch_id"],
                "done": single["done"],
                "total": single["total"],
                "counts": single["counts"],
                "retries_performed": single["retries_performed"],
            }
        ]
        return single

    agg_counts = dict.fromkeys(_ALL_STATUSES, 0)
    combined_jobs: list[dict[str, Any]] = []
    batches_meta: list[dict[str, Any]] = []
    total_retries = 0
    for res in results:
        for st, val in cast("dict[str, int]", res["counts"]).items():
            agg_counts[st] = agg_counts.get(st, 0) + val
        total_retries += int(res["retries_performed"])
        batches_meta.append(
            {
                "manifest": res["manifest"],
                "batch_id": res["batch_id"],
                "done": res["done"],
                "total": res["total"],
                "counts": res["counts"],
                "retries_performed": res["retries_performed"],
            }
        )
        if len(combined_jobs) < 500:
            remaining_room = 500 - len(combined_jobs)
            combined_jobs.extend(cast("list[dict[str, Any]]", res["jobs"])[:remaining_room])

    return {
        "batch_id": results[-1]["batch_id"],
        "batch_ids": [r["batch_id"] for r in results],
        "done": all(bool(r["done"]) for r in results),
        "total": sum(agg_counts.values()),
        "counts": agg_counts,
        "retries_performed": total_retries,
        "batches": batches_meta,
        "jobs": combined_jobs,
    }
