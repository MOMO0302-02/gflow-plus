"""Bounded polling helpers for ``PoolJobManager.wait_jobs``."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from typing import Any, Literal

from gflow_cli.plus.pool._errors import NOT_FOUND_TYPE, problem_envelope
from gflow_cli.plus.pool.models import JobStatus, PoolJob
from gflow_cli.plus.pool.state_store import PlusStateStore, utc_now_iso

IncludeJobsMode = Literal["active", "failed", "all", "none"]

_TERMINAL_STATUSES: frozenset[JobStatus] = frozenset(
    {"succeeded", "failed", "indeterminate", "cancelled"}
)
_MAX_SAFE_WAIT_S = 35.0
_MAX_WAIT_ACTIVE_JOBS = 50
_SMALL_WAIT_THRESHOLD = 20
_JOB_POLL_S = 0.5


def count_statuses(jobs: Sequence[PoolJob]) -> dict[str, int]:
    counts: dict[str, int] = dict.fromkeys(
        ("queued", "running", "succeeded", "failed", "indeterminate", "cancelled"), 0
    )
    for job in jobs:
        counts[job.status] += 1
    return counts


def select_wait_jobs(
    jobs: Sequence[PoolJob],
    *,
    total: int,
    include_jobs: IncludeJobsMode,
    wait_started: str,
    small_set: bool,
) -> tuple[list[PoolJob], bool]:
    """Filter and bound ``wait_jobs`` summaries according to ``include_jobs``."""
    if include_jobs == "none":
        return [], total > 0
    if include_jobs == "all":
        return list(jobs), total > len(jobs)
    if include_jobs == "failed":
        failed = [j for j in jobs if j.status in ("failed", "indeterminate")]
        capped = failed[:_MAX_WAIT_ACTIVE_JOBS]
        return capped, len(failed) > len(capped)
    if small_set:
        return list(jobs), total > len(jobs)
    focused = [
        j
        for j in jobs
        if j.status not in _TERMINAL_STATUSES
        or j.status in ("failed", "indeterminate")
        or j.updated_at >= wait_started
    ]
    capped = focused[:_MAX_WAIT_ACTIVE_JOBS]
    return capped, total > len(capped)


async def _wait_batch(
    store: PlusStateStore,
    batch_id: str,
    cap: float,
    *,
    include_jobs: IncludeJobsMode,
    wait_started: str,
) -> dict[str, Any]:
    """Wait on a whole batch by status counts, so batches past 500 jobs are not cut off."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + cap
    while True:
        counts = store.count_job_statuses(batch_id)
        total = sum(counts.values())
        if total == 0:
            return problem_envelope(
                "Batch Not Found",
                f"No jobs found for batch_id {batch_id!r}.",
                status=404,
                problem_type=NOT_FOUND_TYPE,
            )
        left = deadline - loop.time()
        if counts["queued"] + counts["running"] == 0 or left <= 0:
            break
        await asyncio.sleep(min(_JOB_POLL_S, left))
    remaining = [j.job_id for j in store.list_unfinished_jobs(batch_id)]
    jobs = [] if include_jobs == "none" else store.list_jobs(batch_id=batch_id, limit=500)
    selected, truncated = select_wait_jobs(
        jobs,
        total=total,
        include_jobs=include_jobs,
        wait_started=wait_started,
        small_set=total <= _SMALL_WAIT_THRESHOLD,
    )
    return {
        "done": len(remaining) == 0,
        "timed_out": len(remaining) > 0,
        "waited_cap_s": cap,
        "counts": counts,
        "remaining_job_ids": remaining,
        "jobs": [j.to_brief_dict() for j in selected],
        "truncated": truncated,
    }


async def wait_for_jobs(
    store: PlusStateStore,
    *,
    job_ids: Sequence[str],
    batch_id: str | None,
    timeout_s: float,
    include_jobs: IncludeJobsMode,
) -> dict[str, Any]:
    """Wait up to ``min(timeout_s, 35s)`` for ``job_ids`` or ``batch_id`` to finish."""
    targets = list(dict.fromkeys(job_ids))
    if not targets and not batch_id:
        return problem_envelope(
            "Invalid Wait Target", "Provide either job_ids or batch_id to wait on."
        )
    if targets and batch_id:
        return problem_envelope(
            "Ambiguous Wait Target", "Provide either job_ids or batch_id, not both."
        )
    cap = max(0.05, min(float(timeout_s), _MAX_SAFE_WAIT_S))
    wait_started = utc_now_iso()
    if batch_id:
        return await _wait_batch(
            store, batch_id, cap, include_jobs=include_jobs, wait_started=wait_started
        )

    loop = asyncio.get_running_loop()
    deadline = loop.time() + cap
    while True:
        jobs = store.get_jobs(targets)
        found_ids = {j.job_id for j in jobs}
        missing = [jid for jid in targets if jid not in found_ids]
        if not jobs:
            return problem_envelope(
                "Jobs Not Found",
                f"Unknown job_id(s): {', '.join(missing[:10])}",
                status=404,
                problem_type=NOT_FOUND_TYPE,
                extra={"missing_job_ids": missing},
            )
        remaining = [j.job_id for j in jobs if j.status not in _TERMINAL_STATUSES]
        left = deadline - loop.time()
        if not remaining or left <= 0:
            break
        await asyncio.sleep(min(_JOB_POLL_S, left))
    selected, truncated = select_wait_jobs(
        jobs,
        total=len(jobs),
        include_jobs=include_jobs,
        wait_started=wait_started,
        small_set=len(targets) <= _SMALL_WAIT_THRESHOLD,
    )
    result: dict[str, Any] = {
        "done": len(remaining) == 0,
        "timed_out": len(remaining) > 0,
        "waited_cap_s": cap,
        "counts": count_statuses(jobs),
        "remaining_job_ids": remaining,
        "jobs": [j.to_brief_dict() for j in selected],
        "truncated": truncated,
    }
    if missing:
        result["missing_job_ids"] = missing
    return result
