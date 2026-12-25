"""Non-blocking multi-account job manager — eliminates 50s MCP sync timeouts.

Jobs are persisted immediately and executed in background asyncio tasks across
all healthy accounts (1 lane per profile, staggered cold starts, automatic
failover on non-charged errors). Callers poll status or call ``wait_jobs`` with
a bounded timeout (<= 35s).
"""

from __future__ import annotations

import asyncio
import inspect
import math
import time
import uuid
from collections.abc import Awaitable, Callable, Sequence
from pathlib import Path
from typing import Any, cast

import structlog

from gflow_cli.api.video import is_media_uuid
from gflow_cli.plus.config import PlusSettings, get_plus_settings
from gflow_cli.plus.pool._batch import prepare_batch_items
from gflow_cli.plus.pool._errors import NOT_FOUND_TYPE, problem_envelope
from gflow_cli.plus.pool._health_metrics import (
    AUTH_BLOCK_REASONS,
    CAPABILITY_UPLOAD,
    required_capabilities_for_job,
)
from gflow_cli.plus.pool._lane_wait import (
    LaneWaitQueue,
    WaiterRequirements,
    probe_scheduler_availability,
)
from gflow_cli.plus.pool._retry import (
    build_retry_payload,
    partition_retry_targets,
    strip_cross_profile_refs,
)
from gflow_cli.plus.pool._wait import IncludeJobsMode, wait_for_jobs
from gflow_cli.plus.pool.executor import (
    check_existing_output,
    execute_via_worker,
    ledger_duration,
    lookup_media_local_path,
    lookup_media_owner,
    validate_payload,
)
from gflow_cli.plus.pool.media_recovery import lookup_orphan_queue_handles
from gflow_cli.plus.pool.models import (
    AccountHealth,
    AttemptRecord,
    ExecutionOutcome,
    JobKind,
    JobStatus,
    PoolJob,
)
from gflow_cli.plus.pool.owner import OwnerRegistry
from gflow_cli.plus.pool.scheduler import (
    AccountPoolScheduler,
    has_http_status,
    has_schedulable_profile,
    is_profile_locked,
)
from gflow_cli.plus.pool.state_store import PlusStateStore, utc_now_iso
from gflow_cli.plus.pool.workflows import is_job_ref, materialize_payload

log = structlog.get_logger(__name__)

JobExecutor = Callable[[str, str, dict[str, Any]], Awaitable[ExecutionOutcome]]

_TERMINAL_STATUSES: frozenset[JobStatus] = frozenset(
    {"succeeded", "failed", "indeterminate", "cancelled"}
)
_LANE_POLL_S = 0.5
_JOB_POLL_S = 0.5
_CANCEL_CHECK_S = 30.0
# A profile held by another process's browser is retried, not failed over, for this long.
_PROFILE_LOCK_RETRY_S = 5.0
_PROFILE_LOCK_MAX_WAIT_S = 120.0


class PoolJobManager:
    """Async multi-lane job dispatcher backed by ``AccountPoolScheduler``."""

    def __init__(
        self,
        *,
        scheduler: AccountPoolScheduler | None = None,
        executor: JobExecutor | None = None,
        settings: PlusSettings | None = None,
        store: PlusStateStore | None = None,
    ) -> None:
        self._settings = settings or (scheduler.settings if scheduler else get_plus_settings())
        default_store = (
            scheduler.store
            if scheduler
            else PlusStateStore(self._settings.resolved_state_db_path())
        )
        self._store = store or default_store
        self._scheduler = scheduler or AccountPoolScheduler(
            store=self._store,
            settings=self._settings,
        )
        self._executor = executor or execute_via_worker
        self._executor_accepts_submit_hook = _accepts_kwarg(self._executor, "on_submit_done")
        self._owners = OwnerRegistry(self._store.db_path.parent / "plus_owners")
        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._batch_projects: dict[tuple[str, str], str] = {}
        self._startup_recovered = False
        self._lane_queue = LaneWaitQueue(
            poll_interval_fn=lambda: _LANE_POLL_S,
            probe_fn=lambda reqs: probe_scheduler_availability(self._scheduler, reqs),
        )
        self._scheduler.add_state_listener(
            lambda all_waiters: self._lane_queue.notify(all_waiters=all_waiters)
        )

    @property
    def scheduler(self) -> AccountPoolScheduler:
        return self._scheduler

    @property
    def store(self) -> PlusStateStore:
        return self._store

    async def submit_job(
        self,
        *,
        kind: JobKind,
        task_type: str,
        payload: dict[str, Any],
        batch_id: str | None = None,
        label: str | None = None,
        preferred_profile: str | None = None,
        depends_on: Sequence[str] = (),
        skip_if_exists: bool = True,
        start_background: bool = True,
        job_id: str | None = None,
    ) -> PoolJob:
        """Validate, persist, and immediately launch one background generation job."""
        job = self._build_job(
            kind=kind,
            task_type=task_type,
            payload=payload,
            batch_id=batch_id,
            label=label,
            preferred_profile=preferred_profile,
            depends_on=depends_on,
            skip_if_exists=skip_if_exists,
            job_id=job_id,
        )
        self._store.create_job(job)
        if start_background:
            self._start_queued([job])
        return job

    def _build_job(
        self,
        *,
        kind: JobKind,
        task_type: str,
        payload: dict[str, Any],
        batch_id: str | None,
        label: str | None,
        preferred_profile: str | None,
        depends_on: Sequence[str],
        skip_if_exists: bool,
        job_id: str | None,
    ) -> PoolJob:
        """Validate one job and resolve its routing without persisting anything."""
        deps = list(dict.fromkeys(depends_on))
        normalized = validate_payload(task_type, payload, allow_job_refs=bool(deps))
        resolved_profile = preferred_profile
        if kind in ("upscale", "extend") and not resolved_profile:
            raw_mid = str(normalized.get("media_id") or "")
            if raw_mid and not is_job_ref(raw_mid):
                owner_profile, owner_project = lookup_media_owner(raw_mid)
                if owner_profile:
                    resolved_profile = owner_profile
                if owner_project and not normalized.get("project_id"):
                    normalized["project_id"] = owner_project
        elif kind == "video":
            resolved_profile = _route_video_ref_owner(normalized, resolved_profile)

        resolved_job_id = job_id or f"job-{uuid.uuid4().hex[:10]}"

        existing = check_existing_output(normalized) if (skip_if_exists and not deps) else None
        return PoolJob(
            job_id=resolved_job_id,
            batch_id=batch_id,
            label=label,
            kind=kind,
            task_type=task_type,
            status="succeeded" if existing is not None else "queued",
            preferred_profile=resolved_profile,
            assigned_profile=(resolved_profile or "cached") if existing is not None else None,
            payload=normalized,
            result=(
                _skipped_ledger(normalized, resolved_profile or "cached", existing)
                if existing is not None
                else None
            ),
            depends_on=deps,
            owner=self._owners.owner_id,
            skip_if_exists=skip_if_exists,
        )

    def _persist_and_start(self, jobs: Sequence[PoolJob]) -> None:
        """Persist jobs that were all validated first, so a bad item leaves nothing queued."""
        self._store.create_jobs(jobs)
        self._start_queued(jobs)

    def _start(self, job_id: str) -> None:
        task = asyncio.create_task(self._run_job(job_id), name=f"gflow-plus-{job_id}")
        self._tasks[job_id] = task
        task.add_done_callback(lambda t, jid=job_id: self._finished(jid, t))

    def _start_queued(self, jobs: Sequence[PoolJob]) -> None:
        for job in jobs:
            if job.status == "queued":
                self._start(job.job_id)

    def _finished(self, job_id: str, task: asyncio.Task[None]) -> None:
        """Close out a job whose runner crashed or was cancelled, so no poller waits forever."""
        self._tasks.pop(job_id, None)
        if task.cancelled():
            _persist_cancelled_job(self._store, job_id)
            return
        if (exc := task.exception()) is None:
            return
        log.error("plus.pool.job_crashed", job_id=job_id, exc_info=exc)
        job = self._store.get_job(job_id)
        if job is None or job.status in _TERMINAL_STATUSES:
            return
        spent = job.status == "running" and _is_potentially_billed_job(job)
        job.status = "indeterminate" if spent else "failed"
        job.may_have_spent = spent
        job.error = {
            "type": type(exc).__name__,
            "detail": str(exc),
            "charged": "maybe" if spent else "no",
        }
        self._store.save_job(job)

    def recover_orphans(self) -> dict[str, list[str]]:
        """Take over unfinished jobs whose owning process has exited.

        A queued job never reached Flow, so it is started here. A running image is
        free and started again unless its output already exists. A running video
        may have been submitted and charged, so it is never re-run: it is marked
        indeterminate for a person to check Flow before spending again.
        """
        restarted: list[str] = []
        abandoned: list[str] = []
        for job in self._store.list_unfinished_jobs():
            if self._owners.is_alive(job.owner):
                continue
            # Only the process whose conditional UPDATE wins may touch the job: two
            # processes recovering at once would otherwise both submit (and charge) it.
            if not self._store.claim_orphan(job.job_id, job.owner, self._owners.owner_id):
                continue
            self._owners.forget(job.owner)
            job.owner = self._owners.owner_id
            if job.status == "running" and _is_potentially_billed_job(job):
                _mark_orphan_video_indeterminate(job)
                self._store.save_job(job)
                abandoned.append(job.job_id)
                continue
            existing = check_existing_output(job.payload)
            if existing is not None:
                job.status = "succeeded"
                job.result = _skipped_ledger(
                    job.payload, job.assigned_profile or "cached", existing
                )
                self._store.save_job(job)
                continue
            job.status = "queued"
            self._store.save_job(job)
            self._start(job.job_id)
            restarted.append(job.job_id)
        if restarted or abandoned:
            log.info("plus.pool.recovered", restarted=restarted, abandoned=abandoned)
        return {"restarted": restarted, "abandoned": abandoned}

    async def submit_batch(
        self,
        items: Sequence[dict[str, Any]],
        *,
        batch_id: str | None = None,
        skip_if_exists: bool = True,
        dry_run: bool = False,
        require_healthy: bool = False,
    ) -> dict[str, Any]:
        """Submit (or dry-run validate) a batch or dependency DAG across all healthy lanes."""
        if not items:
            msg = "Batch items must not be empty"
            raise ValueError(msg)
        resolved_batch = batch_id or f"batch-{uuid.uuid4().hex[:8]}"
        prepared = prepare_batch_items(items, store=self._store, skip_if_exists=skip_if_exists)
        jobs = [
            self._build_job(
                job_id=entry["job_id"],
                kind=entry["kind"],
                task_type=entry["task_type"],
                payload=entry["payload"],
                batch_id=resolved_batch,
                label=entry["label"],
                preferred_profile=entry["profile"],
                depends_on=entry["depends_on"],
                skip_if_exists=entry["skip_if_exists"],
            )
            for entry in prepared
        ]
        skipped_existing = sum(1 for j in jobs if j.status == "succeeded")
        queued_count = sum(1 for j in jobs if j.status == "queued")
        preflight = _build_batch_preflight(self._scheduler, jobs, self._settings)
        if (
            require_healthy
            and not dry_run
            and queued_count > 0
            and not preflight["healthy_profiles"]
        ):
            return problem_envelope(
                "No Healthy Profiles Available",
                f"Batch rejected: no healthy profile. blocked={preflight['blocked_profiles']}",
                status=503,
            )
        if dry_run:
            return {
                "dry_run": True,
                "batch_id": resolved_batch,
                "total": len(jobs),
                "skipped_existing": skipped_existing,
                "would_queue": queued_count,
                "preflight": preflight,
                "jobs": [j.to_brief_dict() for j in jobs],
            }
        self._persist_and_start(jobs)
        return {
            "batch_id": resolved_batch,
            "total": len(jobs),
            "skipped_existing": skipped_existing,
            "queued": queued_count,
            "preflight": preflight,
            "jobs": [j.to_public_dict() for j in jobs],
        }

    def get_job(self, job_id: str) -> PoolJob | None:
        return self._store.get_job(job_id)

    def list_jobs(
        self,
        *,
        batch_id: str | None = None,
        status: JobStatus | None = None,
        limit: int = 50,
    ) -> list[PoolJob]:
        return self._store.list_jobs(batch_id=batch_id, status=status, limit=limit)

    def batch_summary(
        self,
        batch_id: str,
        *,
        status: JobStatus | None = None,
        limit: int = 500,
        verbose: bool = True,
    ) -> dict[str, Any]:
        """Counts cover the whole batch; ``jobs`` honours optional ``status`` and ``limit``."""
        counts = self._store.count_job_statuses(batch_id)
        jobs = self._store.list_jobs(batch_id=batch_id, status=status, limit=limit)
        serialized = [j.to_public_dict() if verbose else j.to_brief_dict() for j in jobs]
        return {
            "batch_id": batch_id,
            "done": (counts["queued"] + counts["running"]) == 0,
            "total": sum(counts.values()),
            "counts": counts,
            "jobs": serialized,
        }

    def active_job_count(self) -> int:
        """Queued plus running jobs across every batch and process."""
        counts = self._store.count_job_statuses()
        return counts["queued"] + counts["running"]

    async def wait_jobs(
        self,
        *,
        job_ids: Sequence[str] = (),
        batch_id: str | None = None,
        timeout_s: float | None = None,
        include_jobs: IncludeJobsMode = "active",
    ) -> dict[str, Any]:
        """Wait up to ``min(timeout_s, 35s)`` for jobs to finish, never exceeding MCP timeouts."""
        resolved_timeout = (
            timeout_s if timeout_s is not None else self._settings.default_wait_timeout_s
        )
        return await wait_for_jobs(
            self._store,
            job_ids=job_ids,
            batch_id=batch_id,
            timeout_s=resolved_timeout,
            include_jobs=include_jobs,
        )

    def cancel_jobs(
        self,
        *,
        job_id: str | None = None,
        job_ids: Sequence[str] | None = None,
        batch_id: str | None = None,
    ) -> dict[str, Any]:
        """Cancel one job, a list of job_ids, or all queued jobs in a batch atomically."""
        provided = sum(bool(x) for x in (job_id, job_ids, batch_id))
        if provided == 0:
            return problem_envelope(
                "Cancel Target Required", "Provide job_id, job_ids, or batch_id to cancel."
            )
        if provided > 1:
            return problem_envelope(
                "Ambiguous Cancel Target", "Provide only one of job_id, job_ids, or batch_id."
            )
        if job_id:
            return self.cancel_job(job_id)
        return _cancel_many_jobs(self._store, self._tasks, job_ids=job_ids, batch_id=batch_id)

    def cancel_job(self, job_id: str) -> dict[str, Any]:
        job = self._store.get_job(job_id)
        if job is None:
            return problem_envelope(
                "Unknown Job",
                f"Unknown job_id: {job_id}",
                status=404,
                problem_type=NOT_FOUND_TYPE,
            )
        if job.status in _TERMINAL_STATUSES:
            return {"status": "ok", "job_id": job_id, "job_status": job.status, "changed": False}
        if job.status == "queued":
            # The owning process, this one or another, reads this before it runs the job.
            # A conditional UPDATE, so a job another process just started is not overwritten.
            if self._store.cancel_queued_job(job_id):
                task = self._tasks.get(job_id)
                if task and not task.done():
                    task.cancel()
                return {
                    "status": "ok",
                    "job_id": job_id,
                    "job_status": "cancelled",
                    "changed": True,
                }
            job.status = self._store.get_job_status(job_id) or job.status
            if job.status in _TERMINAL_STATUSES:
                return {
                    "status": "ok",
                    "job_id": job_id,
                    "job_status": job.status,
                    "changed": False,
                }
        return {
            "status": "ok",
            "job_id": job_id,
            "job_status": job.status,
            "changed": False,
            "note": "Job is already running; local cancel cannot stop Flow once submitted.",
        }

    async def retry_jobs(
        self,
        *,
        job_id: str | None = None,
        job_ids: Sequence[str] | None = None,
        batch_id: str | None = None,
        label: str | None = None,
        force_spent: bool = False,
        preferred_profile: str | None = None,
        skip_if_exists: bool = True,
    ) -> dict[str, Any]:
        """Re-submit one failed/cancelled job, explicit ``job_ids``, a batch, or a label pattern.

        Hard credit-safety invariant: jobs with ``may_have_spent=True`` or status
        ``indeterminate`` are skipped unless ``force_spent=True`` is explicitly set,
        and already-superseded jobs are never re-queued on repeated batch retries.
        """
        targets, err = self._resolve_retry_targets(
            job_id=job_id, job_ids=job_ids, batch_id=batch_id, label=label
        )
        if err is not None:
            return err

        retryable, skipped = partition_retry_targets(targets, force_spent=force_spent)
        replacements = {orig.job_id: f"job-{uuid.uuid4().hex[:10]}" for orig in retryable}

        def remap(jid: str) -> str:
            return replacements.get(jid, jid)

        retried: list[dict[str, Any]] = []
        new_jobs = [
            self._build_job(
                job_id=replacements[orig.job_id],
                kind=orig.kind,
                task_type=orig.task_type,
                payload=build_retry_payload(
                    orig,
                    remap=remap,
                    preferred_profile=preferred_profile or orig.preferred_profile,
                ),
                batch_id=orig.batch_id,
                label=orig.label,
                preferred_profile=preferred_profile or orig.preferred_profile,
                depends_on=[remap(dep_id) for dep_id in orig.depends_on],
                skip_if_exists=skip_if_exists,
            )
            for orig in retryable
        ]
        claimed_jobs = self._store.create_retry_jobs_atomic(new_jobs, replacements)
        claimed_ids = {j.job_id for j in claimed_jobs}
        self._start_queued(claimed_jobs)
        for orig, new_job in zip(retryable, new_jobs, strict=True):
            if new_job.job_id in claimed_ids:
                retried.append({"original_job_id": orig.job_id, "new_job": new_job.to_brief_dict()})
            else:
                skipped.append(
                    {
                        "job_id": orig.job_id,
                        "reason": "already retried by another concurrent request",
                    }
                )
        return {
            "status": "ok",
            "retried_count": len(retried),
            "skipped_count": len(skipped),
            "retried": retried,
            "skipped": skipped,
        }

    def _resolve_retry_targets(
        self,
        *,
        job_id: str | None,
        job_ids: Sequence[str] | None,
        batch_id: str | None,
        label: str | None = None,
    ) -> tuple[list[PoolJob], dict[str, Any] | None]:
        if job_id:
            found = self._store.get_job(job_id)
            if found is None:
                return [], problem_envelope(
                    "Unknown Job",
                    f"Unknown job_id: {job_id}",
                    status=404,
                    problem_type=NOT_FOUND_TYPE,
                )
            return [found], None
        if job_ids is not None:
            return self._store.get_jobs(list(job_ids)), None
        if label:
            return [
                j
                for j in self._store.list_jobs_by_label(label, batch_id=batch_id)
                if j.status in ("failed", "cancelled", "indeterminate") and not j.superseded_by
            ], None
        if batch_id:
            return [
                j
                for j in self._store.list_jobs(batch_id=batch_id, limit=None)
                if j.status in ("failed", "cancelled", "indeterminate") and not j.superseded_by
            ], None
        return [], problem_envelope(
            "Retry Target Required", "Provide job_id, job_ids, batch_id, or label to retry."
        )

    def _is_cancelled(self, job_id: str) -> bool:
        return self._store.get_job_status(job_id) == "cancelled"

    async def _wait_dependencies(self, job: PoolJob) -> dict[str, PoolJob] | None:
        """Wait for all upstream dependencies; fail this job immediately if any fails."""
        while True:
            if self._is_cancelled(job.job_id):
                return None
            deps = {d.job_id: d for d in self._store.get_jobs(job.depends_on)}
            missing = [dep_id for dep_id in job.depends_on if dep_id not in deps]
            if missing:
                self._fail_dependency(job, f"Upstream job(s) missing: {missing}")
                return None
            broken = [
                f"{d.label or d.job_id} ({d.status})"
                for d in deps.values()
                if d.status in ("failed", "cancelled", "indeterminate")
            ]
            if broken:
                self._fail_dependency(
                    job, f"Upstream dependency did not succeed: {', '.join(broken)}"
                )
                return None
            if all(d.status == "succeeded" for d in deps.values()):
                return deps
            await asyncio.sleep(_JOB_POLL_S)

    def _fail_dependency(self, job: PoolJob, detail: str) -> None:
        job.status = "failed"
        job.error = {"type": "dependency-failed", "detail": detail, "charged": "no"}
        self._store.save_job(job)

    async def _resolve_dependencies_for_run(self, job: PoolJob) -> bool:
        """Wait for dependencies, materialize placeholders, and handle skip-if-exists.

        Returns True when the job is ready to execute on a lane, False when finished/failed.
        """
        deps = await self._wait_dependencies(job)
        if deps is None:
            return False
        try:
            resolved_payload, inferred_profile = materialize_payload(job, deps)
            job.payload = validate_payload(job.task_type, resolved_payload)
            if inferred_profile and not job.preferred_profile:
                job.preferred_profile = inferred_profile
        except Exception as exc:  # noqa: BLE001 — surface resolution errors cleanly
            self._fail_dependency(job, str(exc))
            return False
        existing = check_existing_output(job.payload) if job.skip_if_exists else None
        if existing is not None:
            profile = job.preferred_profile or "cached"
            job.status = "succeeded"
            job.assigned_profile = profile
            job.result = _skipped_ledger(job.payload, profile, existing)
            self._store.save_job(job)
            return False
        self._store.save_job(job)
        return True

    async def _run_job(self, job_id: str) -> None:
        job = self._store.get_job(job_id)
        if job is None or job.status in _TERMINAL_STATUSES:
            return
        if job.depends_on and not await self._resolve_dependencies_for_run(job):
            return

        tried = _initial_tried_profiles(job)
        pinned = job.kind in ("upscale", "extend")
        max_attempts = 1 if pinned else self._settings.max_failover_attempts
        req_credits = _required_credits(job)
        req_caps = required_capabilities_for_job(job.task_type, job.payload)
        reserve = (
            (req_credits or self._settings.min_video_credits)
            if job.kind in ("video", "extend")
            else (req_credits or 0)
        )
        lock_wait_left = _PROFILE_LOCK_MAX_WAIT_S
        if job.kind in ("video", "extend"):
            await self._scheduler.refresh_credits()

        while len(tried) < max_attempts:
            acquired = await self._acquire_profile(
                job_id,
                job.kind,
                preferred=job.preferred_profile if not tried else None,
                exclude=frozenset(tried),
                required_credits=req_credits,
                required_capabilities=req_caps,
                reserve_credits=reserve,
                pin_preferred=pinned and bool(job.preferred_profile),
            )
            if acquired is None:
                self._fail_no_profile(job, tried)
                return
            profile, egress = acquired
            outcome = await self._execute_on_lane(job, profile, egress, reserved_credits=reserve)
            if outcome is None:
                if self._should_stop_on_empty_outcome(job_id):
                    return
                continue
            done, lock_wait_left = await self._process_lane_outcome(
                job,
                profile,
                outcome,
                tried=tried,
                pinned=pinned,
                lock_wait_left=lock_wait_left,
                capabilities=req_caps,
            )
            if done:
                return

        job.status = "failed"
        job.error = {
            "type": "failover-exhausted",
            "detail": f"All {max_attempts} failover attempts failed (tried={sorted(tried)})",
            "charged": "no",
        }
        self._store.save_job(job)

    async def _process_lane_outcome(
        self,
        job: PoolJob,
        profile: str,
        outcome: ExecutionOutcome,
        *,
        tried: set[str],
        pinned: bool,
        lock_wait_left: float,
        capabilities: frozenset[str] = frozenset(),
    ) -> tuple[bool, float]:
        if lock_wait_left > 0 and is_profile_locked(outcome):
            # Another process's warm browser holds this profile: wait it out, no failover spent.
            return False, await self._wait_out_profile_lock(job, profile, lock_wait_left)
        tried.add(profile)
        decision = self._scheduler.record_attempt(
            profile, outcome, kind=job.kind, capabilities=capabilities
        )
        self._update_batch_project(job, outcome)
        if self._finish_attempt(
            job, outcome, can_retry=decision.retry_other_profile and not pinned
        ):
            return True, lock_wait_left
        max_attempts = 1 if pinned else self._settings.max_failover_attempts
        if len(tried) < max_attempts:
            job.status = "queued"
            job.assigned_profile = None
            self._store.save_job(job)
        return False, lock_wait_left

    def _should_stop_on_empty_outcome(self, job_id: str) -> bool:
        cur_status = self._store.get_job_status(job_id)
        return cur_status in _TERMINAL_STATUSES or cur_status == "running"

    def _fail_no_profile(self, job: PoolJob, tried: set[str]) -> None:
        if self._is_cancelled(job.job_id):
            return
        job.status = "failed"
        job.error = {
            "type": "no-healthy-profile",
            "detail": (
                "No healthy profile with sufficient credits is available "
                f"(tried={sorted(tried)}, preferred={job.preferred_profile})"
            ),
            "charged": "no",
        }
        self._store.save_job(job)

    async def _wait_out_profile_lock(self, job: PoolJob, profile: str, left: float) -> float:
        """Requeue ``job`` after a short pause; return the lock-wait budget still left."""
        pause = min(_PROFILE_LOCK_RETRY_S, left)
        log.info("plus.pool.profile_locked_wait", job_id=job.job_id, profile=profile, wait_s=pause)
        job.status = "queued"
        job.assigned_profile = None
        self._store.save_job(job)
        await asyncio.sleep(pause)
        return left - pause

    def _finish_attempt(self, job: PoolJob, outcome: ExecutionOutcome, *, can_retry: bool) -> bool:
        if outcome.status == "succeeded":
            job.status = "succeeded"
            job.assigned_profile = outcome.profile
            job.result = outcome.ledger_dict()
            job.error = None
        elif can_retry and outcome.charged == "no":
            return False
        else:
            job.status = "indeterminate" if outcome.status == "indeterminate" else "failed"
            job.assigned_profile = outcome.profile
            job.may_have_spent = outcome.charged != "no"
            job.error = {
                "type": outcome.error_type,
                "detail": outcome.error_detail,
                "charged": outcome.charged,
                "media_id": outcome.media_id,
                "exit_code": outcome.exit_code,
            }
        self._store.save_job(job)
        return True

    def _update_batch_project(self, job: PoolJob, outcome: ExecutionOutcome) -> None:
        if not job.batch_id or not self._settings.sticky_project:
            return
        key = (job.batch_id, outcome.profile)
        if outcome.status == "succeeded":
            if outcome.project_id:
                self._batch_projects[key] = outcome.project_id
            return

        err_text = (outcome.error_detail or outcome.error_type or "").lower()
        if has_http_status(err_text, 404) or any(
            token in err_text for token in ("project not found", "no project found")
        ):
            self._batch_projects.pop(key, None)

    async def _wait_for_lane_turn(
        self,
        job_id: str,
        *,
        requirements: WaiterRequirements,
        unfiltered: bool,
        seen_epoch: int,
        hold_deadline: float = math.inf,
    ) -> int | None:
        """Sleep until woken by a lane/state signal; periodic wakeups only check cancellation.

        While holding for a profile (finite ``hold_deadline``), the wait also ends when the hold
        runs out, so the caller re-scans the accounts once more and gives up.
        """
        while not self._is_cancelled(job_id):
            check_s = min(_CANCEL_CHECK_S, hold_deadline - time.monotonic())
            if check_s <= 0:
                return seen_epoch
            woken, epoch = await self._lane_queue.wait(
                requirements=requirements,
                unfiltered=unfiltered,
                seen_epoch=seen_epoch,
                cancel_check_s=check_s,
            )
            if woken:
                return epoch
        return None

    async def _wait_for_fifo_turn(
        self, job_id: str, requirements: WaiterRequirements, *, unfiltered: bool
    ) -> int | None:
        """Let an unfiltered job queue behind earlier ones of its kind; None when cancelled."""
        if not (unfiltered and self._lane_queue.has_unfiltered_waiter(requirements.kind)):
            return 0
        return await self._wait_for_lane_turn(
            job_id, requirements=requirements, unfiltered=True, seen_epoch=0
        )

    def _hold_deadline(
        self,
        remaining: float | None,
        accounts: Sequence[AccountHealth],
        current: float,
        *,
        preferred: str | None,
        exclude: frozenset[str],
        pin_preferred: bool,
    ) -> float | None:
        """How long to keep waiting for a lane: ``inf`` while some lane is only cooling down,
        the hold deadline while every candidate is disabled or logged out, None to give up."""
        if remaining is not None:
            return math.inf
        recoverable = any(
            a.profile not in exclude
            and (not pin_preferred or a.profile == preferred)
            and (a.disabled or not a.cookies_present or a.cooldown_reason in AUTH_BLOCK_REASONS)
            for a in accounts
        )
        if not recoverable:
            return None
        now = time.monotonic()
        deadline = current if current != math.inf else now + self._settings.no_profile_hold_s
        if now >= deadline:
            return None
        if current == math.inf:
            log.info("plus.pool.holding_for_profile", hold_s=self._settings.no_profile_hold_s)
        return deadline

    async def _acquire_profile(
        self,
        job_id: str,
        kind: JobKind,
        *,
        preferred: str | None,
        exclude: frozenset[str],
        required_credits: int | None,
        required_capabilities: frozenset[str] = frozenset(),
        reserve_credits: int = 0,
        pin_preferred: bool = False,
    ) -> tuple[str, str] | None:
        """Pick an idle lane via event-driven FIFO waiting (O(1) monitor, zero busy-polling).

        When every candidate profile is disabled, logged out or in an auth cooldown, the job
        holds for up to ``no_profile_hold_s`` for one to come back instead of failing at once.
        """
        requirements = WaiterRequirements(
            kind=kind,
            preferred=preferred,
            exclude=exclude,
            required_credits=required_credits,
            required_capabilities=required_capabilities,
            pin_preferred=pin_preferred,
        )
        unfiltered = (
            preferred is None
            and not exclude
            and not pin_preferred
            and required_credits is None
            and not required_capabilities
        )
        next_epoch = await self._wait_for_fifo_turn(job_id, requirements, unfiltered=unfiltered)
        if next_epoch is None:
            return None
        seen_epoch = next_epoch
        hold_deadline = math.inf
        while not self._is_cancelled(job_id):
            accounts = self._scheduler.snapshot_health()
            picked = self._scheduler.pick_profile(
                kind,
                preferred=preferred,
                exclude=exclude,
                required_credits=required_credits,
                required_capabilities=required_capabilities,
                allow_busy=False,
                pin_preferred=pin_preferred,
                accounts=accounts,
            )
            if picked is not None:
                egress = self._scheduler.reserve_lane(
                    picked, kind=kind, reserve_credits=reserve_credits
                )
                self._lane_queue.notify(
                    all_waiters=False,
                    match=lambda req, accs=accounts: _match_waiter(self._scheduler, accs, req),
                )
                return picked, egress
            remaining = self._scheduler.lane_cooldown_wait(
                kind,
                preferred=preferred,
                exclude=exclude,
                required_credits=required_credits,
                required_capabilities=required_capabilities,
                pin_preferred=pin_preferred,
                accounts=accounts,
            )
            hold = self._hold_deadline(
                remaining,
                accounts,
                hold_deadline,
                preferred=preferred,
                exclude=exclude,
                pin_preferred=pin_preferred,
            )
            if hold is None:
                return None
            hold_deadline = hold
            if seen_epoch > 0:
                # Pass the baton only to a waiter that can actually use a currently free lane.
                self._lane_queue.wake_next(
                    seen_epoch,
                    match=lambda req, accs=accounts: _match_waiter(self._scheduler, accs, req),
                )
            next_epoch = await self._wait_for_lane_turn(
                job_id,
                requirements=requirements,
                # A holding job is not in line for a lane: jobs behind it must not queue on it.
                unfiltered=unfiltered and hold_deadline == math.inf,
                seen_epoch=seen_epoch,
                hold_deadline=hold_deadline,
            )
            if next_epoch is None:
                return None
            seen_epoch = next_epoch
        return None

    def _prepare_execution_payload(self, job: PoolJob, profile: str) -> dict[str, Any]:
        """Adapt payload for ``profile``: strip cross-account refs on failover and
        inject sticky ``project_id`` when none was explicitly requested."""
        exec_payload = dict(job.payload)
        if job.preferred_profile and profile != job.preferred_profile:
            exec_payload = strip_cross_profile_refs(
                exec_payload,
                kind=job.kind,
                target_profile=profile,
                strip_project_id=True,
            )

        if (
            self._settings.sticky_project
            and job.kind in ("image", "video")
            and not exec_payload.get("project_id")
            and not exec_payload.get("project_name")
        ):
            sticky_pid = (
                self._batch_projects.get((job.batch_id, profile)) if job.batch_id else None
            ) or self._scheduler.get_sticky_project(profile)
            if sticky_pid:
                exec_payload["project_id"] = sticky_pid
                exec_payload["_sticky_project_injected"] = True
        return exec_payload

    async def _wait_to_start(self, job: PoolJob, profile: str, egress: str) -> bool:
        if profile not in self._scheduler.browser_pool.warm_profiles():
            await self._scheduler.wait_stagger()
        await self._scheduler.wait_egress_pacing(egress, profile, kind=job.kind)
        await self._scheduler.wait_lane_jitter(profile)
        return not self._is_cancelled(job.job_id) and any(
            account.profile == profile and account.healthy
            for account in self._scheduler.snapshot_health()
        )

    async def _execute_on_lane(
        self,
        job: PoolJob,
        profile: str,
        egress: str,
        *,
        reserved_credits: int = 0,
    ) -> ExecutionOutcome | None:
        lock: asyncio.Lock | None = None
        lock_held = False
        submit_released = False

        def _release_submit_gate() -> None:
            nonlocal lock_held, submit_released
            if lock_held and lock is not None:
                lock_held = False
                lock.release()
            if not submit_released:
                submit_released = True
                self._scheduler.release_submit_gate(profile, egress)

        try:
            lock = self._scheduler.lane_lock(profile)
            proxy = self._scheduler.resolve_profile_proxy(profile)
            use_pipeline = job.kind in {"video", "image"} and (
                self._settings.max_inflight_videos_per_profile > 1
                or self._settings.max_inflight_images_per_profile > 1
            )
            await lock.acquire()
            lock_held = True
            started_at = utc_now_iso()
            execution_started = False
            try:
                if not await self._wait_to_start(job, profile, egress):
                    return None
                exec_payload = self._prepare_execution_payload(job, profile)
                if not self._store.claim_queued_to_running(job.job_id, profile):
                    return None
                job.status = "running"
                job.assigned_profile = profile
                started_at = utc_now_iso()
                execution_started = True
                submit_hook = _release_submit_gate if use_pipeline else None
                outcome = await _invoke_lane_executor(
                    self._executor,
                    self._executor_accepts_submit_hook,
                    job,
                    profile,
                    exec_payload,
                    proxy=proxy,
                    submit_hook=submit_hook,
                )
            except asyncio.CancelledError:
                if execution_started:
                    _persist_cancelled_job(self._store, job.job_id)
                raise
            except Exception as exc:  # noqa: BLE001 — capture unexpected lane errors safely
                log.warning("plus.pool.lane_exception", profile=profile, exc_info=exc)
                outcome = _lane_exception_outcome(
                    job, profile, exc, execution_started=execution_started
                )
            finally:
                _release_submit_gate()
                if execution_started:
                    self._scheduler.note_egress_finished(egress, profile)

            attempt = AttemptRecord(
                profile=profile,
                status=outcome.status,
                error_type=outcome.error_type,
                error_detail=outcome.error_detail,
                charged=outcome.charged,
                started_at=started_at,
                finished_at=utc_now_iso(),
            )
            job.attempts.append(attempt.to_dict())
            return outcome
        finally:
            _release_submit_gate()
            self._scheduler.release_lane(
                profile,
                egress,
                kind=job.kind,
                submit_already_released=True,
                reserved_credits=reserved_credits,
            )


def _match_waiter(
    scheduler: AccountPoolScheduler,
    accounts: Sequence[AccountHealth],
    req: WaiterRequirements,
) -> bool:
    return has_schedulable_profile(
        scheduler,
        accounts,
        kind=req.kind,
        preferred=req.preferred,
        exclude=req.exclude,
        required_credits=req.required_credits,
        required_capabilities=req.required_capabilities,
        pin_preferred=req.pin_preferred,
    )


async def _invoke_lane_executor(
    executor: JobExecutor,
    accepts_submit_hook: bool,
    job: PoolJob,
    profile: str,
    exec_payload: dict[str, Any],
    *,
    proxy: str | None,
    submit_hook: Callable[[], None] | None,
) -> ExecutionOutcome:
    if executor is execute_via_worker:
        return await execute_via_worker(
            profile,
            job.task_type,
            exec_payload,
            proxy=proxy,
            on_submit_done=submit_hook,
            task_id=f"plus-{job.job_id}-{uuid.uuid4().hex[:6]}",
        )
    if submit_hook is not None and accepts_submit_hook:
        return await cast("Any", executor)(
            profile,
            job.task_type,
            exec_payload,
            on_submit_done=submit_hook,
        )
    return await executor(profile, job.task_type, exec_payload)


def _lane_exception_outcome(
    job: PoolJob, profile: str, exc: Exception, *, execution_started: bool
) -> ExecutionOutcome:
    may_have_billed = execution_started and _is_potentially_billed_job(job)
    return ExecutionOutcome(
        status="indeterminate" if may_have_billed else "failed",
        profile=profile,
        error_type=type(exc).__name__,
        error_detail=str(exc),
        charged="maybe" if may_have_billed else "no",
    )


def _persist_cancelled_job(store: PlusStateStore, job_id: str) -> None:
    """Fail-closed on cancelled running billed jobs; keep queued/free jobs recoverable."""
    job = store.get_job(job_id)
    if job is None or job.status != "running" or not _is_potentially_billed_job(job):
        return
    job.status = "indeterminate"
    job.may_have_spent = True
    job.error = {
        "type": "task-cancelled",
        "detail": (
            f"Running {job.kind} job was cancelled before completion; "
            "Flow may have charged credits."
        ),
        "charged": "maybe",
    }
    store.save_job(job)


def _build_batch_preflight(
    scheduler: AccountPoolScheduler,
    jobs: Sequence[PoolJob],
    settings: PlusSettings,
) -> dict[str, Any]:
    """Summarize account health, capability availability, and estimated budget for a batch."""
    now = scheduler.now()
    accounts = scheduler.snapshot_health()
    queued = [j for j in jobs if j.status == "queued"]
    healthy = [a for a in accounts if a.healthy]
    eligible = [a for a in accounts if a.cookies_present and not a.disabled]
    blocked: dict[str, str] = {}
    for a in accounts:
        if a.disabled:
            blocked[a.profile] = "manually_disabled"
        elif not a.cookies_present:
            blocked[a.profile] = "no_cookies"
        elif a.cooldown_until is not None and a.cooldown_until > now:
            blocked[a.profile] = a.cooldown_reason or "cooldown"
        elif a.egress_cooldown_until is not None and a.egress_cooldown_until > now:
            blocked[a.profile] = a.egress_cooldown_reason or "egress_cooldown"
    needs_upload = any(
        CAPABILITY_UPLOAD in required_capabilities_for_job(j.task_type, j.payload) for j in queued
    )
    usable_vals = [
        max(0, a.credits - a.reserved_credits)
        for a in healthy
        if a.credits is not None and not a.credits_stale
    ]
    usable_credits: int | None = sum(usable_vals) if usable_vals else None
    est_video_credits = sum(
        (_required_credits(j) or settings.min_video_credits)
        for j in queued
        if j.kind in ("video", "extend")
    )
    warnings: list[str] = []
    if queued and not healthy:
        warnings.append("No healthy profiles are currently available; jobs will wait or fail.")
    if needs_upload and healthy:
        upload_ready = [
            a
            for a in healthy
            if not any(
                cap == CAPABILITY_UPLOAD and until > now
                for cap, until, _r in a.capability_cooldowns
            )
        ]
        if not upload_ready:
            warnings.append("All healthy profiles are in an upload capability cooldown.")
    if est_video_credits > 0 and usable_credits is not None and usable_credits < est_video_credits:
        warnings.append(
            f"Estimated video credits ({est_video_credits}) exceed fresh usable balance "
            f"({usable_credits})."
        )
    return {
        "healthy_profiles": [a.profile for a in healthy],
        "eligible_profiles": [a.profile for a in eligible],
        "blocked_profiles": blocked,
        "usable_credits": usable_credits,
        "estimated_video_credits": est_video_credits,
        "needs_upload": needs_upload,
        "warnings": warnings,
    }


def _is_potentially_billed_job(job: PoolJob) -> bool:
    """True for running jobs that may have spent credits if their owner crashed mid-flight."""
    if job.kind in ("video", "extend"):
        return True
    if job.kind == "upscale":
        if job.task_type == "upscale_image":
            scale = (
                str(
                    job.payload.get("resolution")
                    or job.payload.get("target_resolution")
                    or job.payload.get("scale")
                    or ""
                )
                .strip()
                .lower()
            )
            return scale != "2k"
        return True
    return False


def _mark_orphan_video_indeterminate(job: PoolJob) -> None:
    """Mark an orphaned running billed job indeterminate while preserving any Flow handles."""
    media_id, project_id = lookup_orphan_queue_handles(job)
    job.status = "indeterminate"
    job.may_have_spent = True
    detail = (
        f"The gflow process running this {job.kind} exited before it finished. "
        "Flow may have generated and charged it: check gflow data or Flow "
        "before submitting it again."
    )
    if media_id:
        detail += (
            f" Preserved media_id={media_id}; recover it at 0 credits with "
            "gflow_download_media or gflow_plus_recover_media."
        )
    err: dict[str, Any] = {
        "type": "owner-exited",
        "detail": detail,
        "charged": "maybe",
    }
    if media_id:
        err["media_id"] = media_id
    if project_id:
        err["project_id"] = project_id
    job.error = err
    if media_id or project_id:
        preserved: dict[str, Any] = {
            "profile": job.assigned_profile,
            "media_id": media_id,
            "output_paths": [],
        }
        if project_id:
            preserved["project_id"] = project_id
        job.result = preserved


def _accepts_kwarg(fn: Any, kwarg: str) -> bool:
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return False
    for param in sig.parameters.values():
        if param.kind == inspect.Parameter.VAR_KEYWORD or param.name == kwarg:
            return True
    return False


def _initial_tried_profiles(job: PoolJob) -> set[str]:
    return {
        str(attempt["profile"])
        for attempt in job.attempts
        if attempt["status"] == "failed"
        and attempt["charged"] == "no"
        and not _is_lock_attempt(attempt)
    }


def _is_lock_attempt(attempt: dict[str, Any]) -> bool:
    return is_profile_locked(
        ExecutionOutcome(
            status="failed",
            profile=str(attempt.get("profile") or ""),
            error_type=attempt.get("error_type"),
            error_detail=attempt.get("error_detail"),
            charged="no",
        )
    )


def _cancel_many_jobs(
    store: PlusStateStore,
    tasks: dict[str, asyncio.Task[None]],
    *,
    job_ids: Sequence[str] | None,
    batch_id: str | None,
) -> dict[str, Any]:
    unique_ids = list(dict.fromkeys(job_ids)) if job_ids else None
    cancelled_ids, counts = store.cancel_queued_jobs(job_ids=unique_ids, batch_id=batch_id)
    total_found = sum(counts.values())
    if total_found == 0:
        detail = (
            f"No jobs found for batch_id {batch_id!r}."
            if batch_id
            else f"Unknown job_id(s): {', '.join((unique_ids or [])[:10])}"
        )
        return problem_envelope(
            "Cancel Target Not Found", detail, status=404, problem_type=NOT_FOUND_TYPE
        )
    for jid in cancelled_ids:
        task = tasks.get(jid)
        if task and not task.done():
            task.cancel()
    cancelled_count = len(cancelled_ids)
    result: dict[str, Any] = {
        "status": "ok",
        "cancelled_count": cancelled_count,
        "already_terminal_or_running_count": total_found - cancelled_count,
        "counts": counts,
        "cancelled_job_ids": cancelled_ids,
    }
    if batch_id:
        result["batch_id"] = batch_id
    if unique_ids is not None and total_found < len(unique_ids):
        found = {j.job_id for j in store.get_jobs(unique_ids)}
        result["missing_job_ids"] = [jid for jid in unique_ids if jid not in found]
    return result


def _skipped_ledger(payload: dict[str, Any], profile: str, existing: Path) -> dict[str, Any]:
    return ExecutionOutcome(
        status="succeeded",
        profile=profile,
        output_paths=(str(existing),),
        model=str(payload.get("model") or "") or None,
        aspect=str(payload.get("aspect") or "") or None,
        duration=ledger_duration((str(existing),), payload.get("duration")),
        skipped_existing=True,
    ).ledger_dict()


def _route_video_ref_owner(
    payload: dict[str, Any],
    preferred_profile: str | None,
) -> str | None:
    """Route an existing video UUID reference to its owning profile/project, or local fallback."""
    raw_vids = payload.get("reference_videos")
    if not isinstance(raw_vids, list):
        return preferred_profile
    resolved_profile = preferred_profile
    updated: list[object] = []
    for entry in cast("list[object]", raw_vids):
        val = str(entry)
        if not is_media_uuid(val):
            updated.append(entry)
            continue
        owner_profile, owner_project = lookup_media_owner(val)
        same_profile = (
            not resolved_profile or not owner_profile or resolved_profile == owner_profile
        )
        same_project = (
            not payload.get("project_id")
            or not owner_project
            or payload.get("project_id") == owner_project
        )
        if same_profile and same_project:
            if owner_profile and not resolved_profile:
                resolved_profile = owner_profile
            if owner_project and not payload.get("project_id"):
                payload["project_id"] = owner_project
            updated.append(val)
        else:
            local_fallback = lookup_media_local_path(val)
            updated.append(str(local_fallback) if local_fallback is not None else val)
    payload["reference_videos"] = updated
    return resolved_profile


def _required_credits(job: PoolJob) -> int | None:
    if job.kind not in ("video", "extend"):
        return None
    raw = job.payload.get("max_credits")
    return int(raw) if isinstance(raw, int) else None


_default_manager: PoolJobManager | None = None


def get_pool_manager() -> PoolJobManager:
    global _default_manager
    if _default_manager is None:
        _default_manager = PoolJobManager()
    return _default_manager


def reset_pool_manager() -> None:
    global _default_manager
    _default_manager = None


async def shutdown_pool_manager_if_active(*, timeout_s: float = 10.0) -> int:
    """Cancel and drain background pool tasks if the singleton manager was initialized."""
    if _default_manager is None:
        return 0
    tasks = [t for t in list(_default_manager._tasks.values()) if not t.done()]  # pyright: ignore[reportPrivateUsage]
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.wait(tasks, timeout=timeout_s)
    return len(tasks)
