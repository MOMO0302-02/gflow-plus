"""CLI commands for gflow-cli Plus (``gflow plus ...``)."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar, cast

import click

if TYPE_CHECKING:
    from rich.console import Console

    from gflow_cli.plus.config import PlusSettings
    from gflow_cli.plus.pool.manager import PoolJobManager
    from gflow_cli.plus.pool.models import JobKind, JobStatus
    from gflow_cli.plus.pool.scheduler import AccountPoolScheduler

_CommandT = TypeVar("_CommandT", bound=click.Command)
_SPENDS_CREDITS_ATTR = "gflow_spends_credits"
_ALL_STATUSES: tuple[str, ...] = (
    "queued",
    "running",
    "succeeded",
    "failed",
    "indeterminate",
    "cancelled",
)
_BATCH_SUMMARY_HEAD = (
    "SELECT batch_id, MIN(created_at) AS created_at, MAX(updated_at) AS updated_at, "
    "COUNT(*) AS total, "
    "SUM(CASE WHEN status = 'queued' THEN 1 ELSE 0 END) AS queued, "
    "SUM(CASE WHEN status = 'running' THEN 1 ELSE 0 END) AS running, "
    "SUM(CASE WHEN status = 'succeeded' THEN 1 ELSE 0 END) AS succeeded, "
    "SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed, "
    "SUM(CASE WHEN status = 'indeterminate' THEN 1 ELSE 0 END) AS indeterminate, "
    "SUM(CASE WHEN status = 'cancelled' THEN 1 ELSE 0 END) AS cancelled "
    "FROM plus_jobs WHERE batch_id IS NOT NULL GROUP BY batch_id "
)
_BATCH_SUMMARY_TAIL = "ORDER BY MAX(updated_at) DESC LIMIT ?"
_VALID_KINDS: frozenset[str] = frozenset({"image", "video", "upscale", "extend"})


def _spends_credits(value: bool) -> Callable[[_CommandT], _CommandT]:
    def mark(cmd: _CommandT) -> _CommandT:
        setattr(cmd, _SPENDS_CREDITS_ATTR, value)
        return cmd

    return mark


def _get_console() -> Console:
    cached = globals().get("console")
    if cached is not None:
        return cast("Console", cached)
    from rich.console import Console as RichConsole

    inst = RichConsole()
    globals()["console"] = inst
    return inst


def __getattr__(name: str) -> Any:
    if name == "console":
        return _get_console()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def _dumps_json(payload: dict[str, Any]) -> str:
    return json.dumps(payload, indent=2)


def get_pool_manager() -> PoolJobManager:
    """Lazily resolve the process-wide ``PoolJobManager`` (monkeypatchable in tests)."""
    from gflow_cli.plus.pool.manager import get_pool_manager as _get_pool_manager

    return _get_pool_manager()


_DEFAULT_GET_POOL_MANAGER = get_pool_manager


def _has_custom_pool_manager() -> bool:
    return get_pool_manager is not _DEFAULT_GET_POOL_MANAGER


def _get_plus_settings() -> PlusSettings:
    from gflow_cli.plus.config import get_plus_settings

    return get_plus_settings()


def _validate_batch_status_filter(status: str | None, limit: int) -> tuple[str, tuple[Any, ...]]:
    if not status or not status.strip():
        return _BATCH_SUMMARY_HEAD + _BATCH_SUMMARY_TAIL, (limit,)
    norm = status.strip().lower()
    if norm == "active":
        having = "HAVING SUM(CASE WHEN status IN ('queued', 'running') THEN 1 ELSE 0 END) > 0 "
        return _BATCH_SUMMARY_HEAD + having + _BATCH_SUMMARY_TAIL, (limit,)
    if norm == "done":
        having = "HAVING SUM(CASE WHEN status IN ('queued', 'running') THEN 1 ELSE 0 END) = 0 "
        return _BATCH_SUMMARY_HEAD + having + _BATCH_SUMMARY_TAIL, (limit,)
    if norm in _ALL_STATUSES:
        having = "HAVING SUM(CASE WHEN status = ? THEN 1 ELSE 0 END) > 0 "
        return _BATCH_SUMMARY_HEAD + having + _BATCH_SUMMARY_TAIL, (norm, limit)
    valid = ", ".join((*_ALL_STATUSES, "active", "done"))
    msg = f"Invalid batch status filter {status!r}; choose from {valid}"
    raise ValueError(msg)


def _parse_json_or_none(raw: object) -> Any:
    if not raw or not isinstance(raw, str):
        return None
    try:
        return json.loads(raw)
    except ValueError:
        return None


def _row_to_public_job_dict(row: sqlite3.Row) -> dict[str, Any]:
    raw_kind = str(row["kind"])
    kind = raw_kind if raw_kind in _VALID_KINDS else "video"
    keys = row.keys()
    attempts = _parse_json_or_none(row["attempts_json"])
    depends_on = _parse_json_or_none(row["depends_on_json"]) if "depends_on_json" in keys else None
    superseded_by = row["superseded_by"] if "superseded_by" in keys else None
    data: dict[str, Any] = {
        "job_id": str(row["job_id"]),
        "batch_id": row["batch_id"],
        "label": row["label"],
        "kind": kind,
        "task_type": str(row["task_type"]),
        "status": str(row["status"]),
        "profile": row["assigned_profile"],
        "result": _parse_json_or_none(row["result_json"]),
        "error": _parse_json_or_none(row["error_json"]),
        "may_have_spent": bool(row["may_have_spent"]),
        "attempts": attempts if isinstance(attempts, list) else [],
        "created_at": str(row["created_at"]),
        "updated_at": str(row["updated_at"]),
    }
    if isinstance(depends_on, list) and depends_on:
        data["depends_on"] = list(cast("list[Any]", depends_on))
    if superseded_by:
        data["superseded_by"] = str(superseded_by)
    return data


class _ReadOnlyStateStore:
    """Strictly read-only SQLite view of ``plus_state.db`` for CLI inspection commands.

    Never creates ``plus_state.db``, never switches WAL mode, and never instantiates
    ``OwnerRegistry`` or touches ``plus_owners/``.
    """

    def __init__(self, db_path: Path) -> None:
        self._db_path = db_path

    @property
    def db_path(self) -> Path:
        return self._db_path

    def _open_ro(self) -> sqlite3.Connection:
        con = sqlite3.connect(f"{self._db_path.resolve().as_uri()}?mode=ro", uri=True, timeout=5.0)
        try:
            con.row_factory = sqlite3.Row
            con.execute("PRAGMA query_only = ON")
        except sqlite3.Error:
            con.close()
            raise
        return con

    def _fetchall(self, sql: str, params: tuple[Any, ...] = ()) -> list[sqlite3.Row]:
        if not self._db_path.is_file():
            return []
        try:
            con = self._open_ro()
            try:
                return con.execute(sql, params).fetchall()
            finally:
                con.close()
        except sqlite3.OperationalError:
            return []

    def get_account_state(self, profile: str) -> dict[str, Any]:
        rows = self._fetchall("SELECT * FROM plus_account_state WHERE profile = ?", (profile,))
        return dict(rows[0]) if rows else {}

    def list_account_states(self) -> dict[str, dict[str, Any]]:
        rows = self._fetchall("SELECT * FROM plus_account_state")
        return {str(r["profile"]): dict(r) for r in rows}

    def get_egress_state(self, egress_key: str) -> dict[str, Any]:
        rows = self._fetchall("SELECT * FROM plus_egress_state WHERE egress_key = ?", (egress_key,))
        return dict(rows[0]) if rows else {}

    def list_egress_states(self) -> dict[str, dict[str, Any]]:
        rows = self._fetchall("SELECT * FROM plus_egress_state")
        return {str(r["egress_key"]): dict(r) for r in rows}

    def count_recent_jobs(self, *, limit: int = 20) -> int:
        capped = max(1, min(limit, 500))
        rows = self._fetchall(
            "SELECT COUNT(*) AS n FROM (SELECT 1 FROM plus_jobs LIMIT ?)", (capped,)
        )
        return int(rows[0]["n"]) if rows else 0

    def list_batches(self, *, limit: int = 20, status: str | None = None) -> list[dict[str, Any]]:
        capped = max(1, min(limit, 200))
        sql, params = _validate_batch_status_filter(status, capped)
        rows = self._fetchall(sql, params)
        out: list[dict[str, Any]] = []
        for row in rows:
            counts = {st: int(row[st] or 0) for st in _ALL_STATUSES}
            out.append(
                {
                    "batch_id": str(row["batch_id"]),
                    "created_at": str(row["created_at"]),
                    "updated_at": str(row["updated_at"]),
                    "done": (counts["queued"] + counts["running"]) == 0,
                    "total": int(row["total"] or 0),
                    "counts": counts,
                }
            )
        return out

    def list_jobs_public(
        self,
        *,
        batch_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        capped = max(1, min(limit, 500))
        if batch_id is not None and status is not None:
            sql = (
                "SELECT * FROM plus_jobs WHERE batch_id = ? AND status = ? "
                "ORDER BY created_at DESC LIMIT ?"
            )
            params: tuple[Any, ...] = (batch_id, status, capped)
        elif batch_id is not None:
            sql = "SELECT * FROM plus_jobs WHERE batch_id = ? ORDER BY created_at DESC LIMIT ?"
            params = (batch_id, capped)
        elif status is not None:
            sql = "SELECT * FROM plus_jobs WHERE status = ? ORDER BY created_at DESC LIMIT ?"
            params = (status, capped)
        else:
            sql = "SELECT * FROM plus_jobs ORDER BY created_at DESC LIMIT ?"
            params = (capped,)
        return [_row_to_public_job_dict(row) for row in self._fetchall(sql, params)]


def _make_readonly_scheduler(
    ro_store: _ReadOnlyStateStore,
    settings: PlusSettings,
) -> AccountPoolScheduler:
    from gflow_cli.plus.pool.browser_pool import WarmBrowserPool
    from gflow_cli.plus.pool.scheduler import AccountPoolScheduler

    return AccountPoolScheduler(
        store=cast("Any", ro_store),
        settings=settings,
        browser_pool=WarmBrowserPool(settings=settings),
    )


def _make_rw_scheduler() -> AccountPoolScheduler:
    if _has_custom_pool_manager():
        return get_pool_manager().scheduler
    from gflow_cli.plus.pool.scheduler import AccountPoolScheduler

    return AccountPoolScheduler()


@click.group(name="plus")
def plus() -> None:
    """Multi-account scheduling, non-blocking batches, and Windows stealth tools."""


@_spends_credits(False)
@plus.command("health")
@click.option(
    "--refresh/--no-refresh",
    default=True,
    show_default=True,
    help="Refresh balances via wire read before reporting.",
)
@click.option(
    "--renew",
    is_flag=True,
    default=False,
    help="Headlessly renew expired sessions before checking credits.",
)
@click.option("--json", "as_json", is_flag=True, default=False, help="Output JSON.")
def plus_health(refresh: bool, renew: bool, as_json: bool) -> None:
    """Inspect all saved accounts' health, credits, cooldowns, and recommended lanes."""
    if refresh:
        import asyncio

        scheduler = _make_rw_scheduler()
        report = asyncio.run(scheduler.refresh_credits(force=True, renew=renew))
    elif _has_custom_pool_manager():
        report = get_pool_manager().scheduler.health_report()
    else:
        settings = _get_plus_settings()
        ro_store = _ReadOnlyStateStore(settings.resolved_state_db_path())
        report = _make_readonly_scheduler(ro_store, settings).health_report()

    if as_json:
        click.echo(_dumps_json(report))
        return

    from rich.table import Table

    con = _get_console()
    table = Table(title="gflow plus — Account Pool Health")
    table.add_column("Profile", style="cyan")
    table.add_column("Healthy")
    table.add_column("Credits", justify="right")
    table.add_column("Egress")
    table.add_column("Busy")
    table.add_column("Cooldown")
    table.add_column("Last Error")
    for item in report["profiles"]:
        cd = f"{item['cooldown_remaining_s']}s" if item["cooldown_remaining_s"] > 0 else "-"
        table.add_row(
            str(item["profile"]),
            "[green]yes[/green]" if item["healthy"] else "[red]no[/red]",
            str(item["credits"]) if item["credits"] is not None else "?",
            str(item.get("egress_group") or "direct"),
            "yes" if item["busy"] else "no",
            cd,
            str(item["last_error"] or "-"),
        )
    con.print(table)
    con.print(
        f"Total credits: [bold]{report['total_credits']}[/bold] | "
        f"Recommended image: [cyan]{report['recommended_image_profile']}[/cyan] | "
        f"Recommended video: [cyan]{report['recommended_video_profile']}[/cyan]"
    )


async def _set_pool_profile_proxy(
    scheduler: AccountPoolScheduler, profile: str, proxy: str | None
) -> dict[str, Any]:
    if not proxy or not proxy.strip():
        raise click.BadParameter("action='set_proxy' requires --proxy <scheme://host:port>")
    try:
        normalized = await scheduler.set_proxy(profile, proxy)
    except ValueError as exc:
        raise click.BadParameter(str(exc), param_hint="'--proxy'") from exc
    return {
        "status": "ok",
        "action": "set_proxy",
        "profile": profile,
        "proxy": normalized,
        "egress_group": normalized,
    }


@plus.group("pool")
def pool_group() -> None:
    """Inspect multi-account pool lanes and async background jobs."""


@_spends_credits(False)
@pool_group.command("status")
@click.option("--json", "as_json", is_flag=True, default=False, help="Output JSON.")
def pool_status(as_json: bool) -> None:
    """Show cached lane health and recent job summary (no browser/network call)."""
    if _has_custom_pool_manager():
        manager = get_pool_manager()
        report = manager.scheduler.health_report()
        recent_jobs_count = manager.store.count_recent_jobs(limit=20)
        active_jobs = manager.active_job_count()
    else:
        settings = _get_plus_settings()
        ro_store = _ReadOnlyStateStore(settings.resolved_state_db_path())
        report = _make_readonly_scheduler(ro_store, settings).health_report()
        recent_jobs_count = ro_store.count_recent_jobs(limit=20)
        active_jobs = 0

    payload: dict[str, Any] = {
        **report,
        "recent_jobs_count": recent_jobs_count,
        "active_jobs": active_jobs,
    }
    if as_json:
        click.echo(_dumps_json(payload))
        return
    _render_pool_status(payload)


def _render_pool_status(payload: dict[str, Any]) -> None:
    con = _get_console()
    con.print(
        f"Healthy lanes: {payload['healthy_profiles']}/{payload['total_profiles']} | "
        f"Active jobs: {payload['active_jobs']} | "
        f"Total credits (cached): {payload['total_credits']}"
    )
    for eg in cast("list[dict[str, Any]]", payload.get("egress_groups", [])):
        cap_str = str(eg["current_cap"]) if eg.get("current_cap") is not None else "uncapped"
        rem = eg.get("cooldown_remaining_s", 0)
        cd = f" | cooldown={rem}s" if rem else ""
        if eg.get("gear") is not None:
            tag = eg.get("gear_cli_tag") or f"G{eg['gear']}"
            img_gap = eg.get("image_gap_s", 0.0)
            img_sw = eg.get("image_switch_gap_s", 0.0)
            vid_gap = eg.get("video_gap_s", 0.0)
            vid_sw = eg.get("video_switch_gap_s", 0.0)
            up = eg.get("next_upshift_in")
            up_str = f"upshift_in={up}" if up is not None else "top_gear"
            waf5m = eg.get("recent_wafs_5m", 0)
            con.print(
                f"  Egress [cyan]{eg['egress_group']}[/cyan]: "
                f"gear={tag} cap={cap_str} | img={img_gap}s/{img_sw}s "
                f"vid={vid_gap}s/{vid_sw}s | {up_str} | waf5m={waf5m} | "
                f"active={eg.get('active', 0)} | inflight={eg.get('inflight', 0)}{cd}"
            )
        else:
            mult = eg.get("backoff_multiplier", 1.0)
            con.print(
                f"  Egress [cyan]{eg['egress_group']}[/cyan]: "
                f"cap={cap_str} | backoff={mult}x | "
                f"active={eg.get('active', 0)} | inflight={eg.get('inflight', 0)}{cd}"
            )


def _render_progress_tables(report: dict[str, Any]) -> None:
    from rich.table import Table

    con = _get_console()
    counts = cast("dict[str, int]", report["counts"])
    con.print(
        f"Progress: done={counts['succeeded']}/{report['total']} "
        f"running={counts['running']} queued={counts['queued']} "
        f"failed={counts['failed']} indeterminate={counts['indeterminate']} "
        f"cancelled={counts['cancelled']} | "
        f"rate={report['recent_rate_per_min']}/min | ETA {report['eta_human']}"
    )
    profiles = cast("list[dict[str, Any]]", report["profiles"])
    if profiles:
        ptable = Table(title="Per-Profile Throughput")
        ptable.add_column("Profile", style="cyan")
        ptable.add_column("15m", justify="right")
        ptable.add_column("60m", justify="right")
        ptable.add_column("Median (s)", justify="right")
        for row in profiles:
            med = f"{row['median_duration_s']}s" if row["median_duration_s"] is not None else "-"
            ptable.add_row(
                str(row["profile"]), str(row["succeeded_15m"]), str(row["succeeded_60m"]), med
            )
        con.print(ptable)
    failures = cast("list[dict[str, Any]]", report["top_failures"])
    if failures:
        ftable = Table(title="Top Failure Reasons")
        ftable.add_column("Error Type", style="red")
        ftable.add_column("Count", justify="right")
        for row in failures:
            ftable.add_row(str(row["error_type"]), str(row["count"]))
        con.print(ftable)
    running = cast("list[dict[str, Any]]", report["running_jobs"])
    if running:
        rtable = Table(title="Running Jobs")
        rtable.add_column("Label", style="cyan")
        rtable.add_column("Profile")
        rtable.add_column("Phase")
        rtable.add_column("Elapsed", justify="right")
        for row in running:
            el = f"{row['elapsed_s']}s" if row["elapsed_s"] is not None else "-"
            rtable.add_row(
                str(row["label"] or row["job_id"]),
                str(row["profile"] or "-"),
                str(row["phase"] or "-"),
                el,
            )
        con.print(rtable)


@_spends_credits(False)
@pool_group.command("progress")
@click.option("--batch", "--batch-id", "batch_id", default=None, help="Filter by batch_id.")
@click.option(
    "--label",
    default=None,
    help="Filter by SQL LIKE pattern on job label (e.g. 'scene_%').",
)
@click.option(
    "--since-hours",
    default=None,
    type=float,
    help="Filter to jobs created within the last N hours.",
)
@click.option("--json", "as_json", is_flag=True, default=False, help="Output JSON.")
def pool_progress(
    batch_id: str | None,
    label: str | None,
    since_hours: float | None,
    as_json: bool,
) -> None:
    """Show SQL status counts, throughput, top failures, ETA, and running jobs (read-only)."""
    from gflow_cli.config import get_settings
    from gflow_cli.plus.pool.progress import build_progress_report

    settings = get_settings()
    worker_db = settings.db_path or (settings.home / "gflow.db")
    try:
        report = build_progress_report(
            _get_plus_settings().resolved_state_db_path(),
            batch_id=batch_id,
            label=label,
            since_hours=since_hours,
            worker_db_path=worker_db,
        )
    except ValueError as exc:
        raise click.BadParameter(str(exc)) from exc
    if as_json:
        click.echo(_dumps_json(report))
        return
    _render_progress_tables(report)


@_spends_credits(False)
@pool_group.command("batches")
@click.option("--limit", default=20, show_default=True, type=int, help="Max batches to return.")
@click.option(
    "--status",
    default=None,
    help="Optional filter: active, done, or a job status (failed, running, ...).",
)
@click.option("--json", "as_json", is_flag=True, default=False, help="Output JSON.")
def pool_batches(limit: int, status: str | None, as_json: bool) -> None:
    """List recent batch_id values and per-status counts from plus_state.db."""
    try:
        if _has_custom_pool_manager():
            batches = get_pool_manager().store.list_batches(limit=limit, status=status)
        else:
            ro_store = _ReadOnlyStateStore(_get_plus_settings().resolved_state_db_path())
            batches = ro_store.list_batches(limit=limit, status=status)
    except ValueError as exc:
        raise click.BadParameter(str(exc), param_hint="'--status'") from exc
    if as_json:
        click.echo(_dumps_json({"status": "ok", "count": len(batches), "batches": batches}))
        return
    from rich.table import Table

    table = Table(title="gflow plus — Pool Batches")
    table.add_column("Batch ID", style="cyan")
    table.add_column("Total", justify="right")
    table.add_column("OK", justify="right")
    table.add_column("Fail", justify="right")
    table.add_column("Active", justify="right")
    table.add_column("Updated")
    for b in batches:
        c = cast("dict[str, int]", b["counts"])
        table.add_row(
            str(b["batch_id"]),
            str(b["total"]),
            str(c["succeeded"]),
            str(c["failed"] + c["indeterminate"]),
            str(c["queued"] + c["running"]),
            str(b["updated_at"]),
        )
    _get_console().print(table)


@_spends_credits(False)
@pool_group.command("pick")
@click.option(
    "--kind",
    type=click.Choice(["image", "video"]),
    default="video",
    show_default=True,
    help="Task kind to pick the best lane for.",
)
@click.option("--json", "as_json", is_flag=True, default=False, help="Output JSON.")
def pool_pick(kind: JobKind, as_json: bool) -> None:
    """Select the currently recommended profile for an image or video job."""
    if _has_custom_pool_manager():
        picked = get_pool_manager().scheduler.pick_profile(kind)
    else:
        settings = _get_plus_settings()
        ro_store = _ReadOnlyStateStore(settings.resolved_state_db_path())
        picked = _make_readonly_scheduler(ro_store, settings).pick_profile(kind)
    data = {"kind": kind, "profile": picked}
    if as_json:
        click.echo(_dumps_json(data))
        return
    _get_console().print(picked or "[red]No healthy profile available[/red]")


@_spends_credits(False)
@pool_group.command("jobs")
@click.option("--batch-id", default=None, help="Filter by batch_id.")
@click.option(
    "--status",
    "job_status",
    type=click.Choice(["queued", "running", "succeeded", "failed", "indeterminate", "cancelled"]),
    default=None,
    help="Filter by job status.",
)
@click.option("--limit", default=20, show_default=True, type=int, help="Max rows to return.")
@click.option("--json", "as_json", is_flag=True, default=False, help="Output JSON.")
def pool_jobs(
    batch_id: str | None,
    job_status: JobStatus | None,
    limit: int,
    as_json: bool,
) -> None:
    """List async pool jobs and their delivery ledger."""
    if _has_custom_pool_manager():
        jobs = get_pool_manager().list_jobs(batch_id=batch_id, status=job_status, limit=limit)
        rows = [j.to_public_dict() for j in jobs]
    else:
        ro_store = _ReadOnlyStateStore(_get_plus_settings().resolved_state_db_path())
        rows = ro_store.list_jobs_public(batch_id=batch_id, status=job_status, limit=limit)
    if as_json:
        click.echo(_dumps_json({"jobs": rows, "count": len(rows)}))
        return
    from rich.table import Table

    table = Table(title="gflow plus — Pool Jobs")
    table.add_column("Job ID", style="cyan")
    table.add_column("Label")
    table.add_column("Type")
    table.add_column("Profile")
    table.add_column("Status")
    table.add_column("Output / Error")
    for row in rows:
        res: dict[str, Any] = cast("dict[str, Any]", row["result"]) if row["result"] else {}
        err: dict[str, Any] = cast("dict[str, Any]", row["error"]) if row["error"] else {}
        paths = cast("list[str]", res.get("output_paths", []))
        detail = ", ".join(paths) or str(err.get("detail") or "-")
        table.add_row(
            str(row["job_id"]),
            str(row["label"] or "-"),
            str(row["task_type"]),
            str(row["profile"] or "-"),
            str(row["status"]),
            detail[:80],
        )
    _get_console().print(table)


def _load_manifest_items(manifest: Path) -> list[dict[str, Any]]:
    from gflow_cli.plus.batch_runner import load_manifest_items

    try:
        return load_manifest_items(manifest)
    except ValueError as exc:
        raise click.BadParameter(str(exc)) from exc


async def _wait_until_done(
    manager: PoolJobManager, *, job_ids: list[str] | None = None, batch_id: str | None = None
) -> None:
    """Keep this process (and so its job tasks) alive until every job has finished.

    ``asyncio.run`` cancels the remaining tasks when its coroutine returns, so a command
    that returned right after submitting would leave its jobs queued under a dead owner.
    """
    while True:
        state = await manager.wait_jobs(job_ids=job_ids or (), batch_id=batch_id, timeout_s=25.0)
        if state["done"]:
            return


def _run_recovering(work: Callable[[], Awaitable[dict[str, Any]]]) -> dict[str, Any]:
    """Run ``work`` after adopting jobs a dead gflow process left unfinished.

    The adopted jobs are waited for too: exiting while they ran would leave them under a
    dead owner again, and a video cut off mid-render would end up indeterminate.
    """
    import asyncio

    async def _main() -> dict[str, Any]:
        manager = get_pool_manager()
        adopted = list(manager.recover_orphans()["restarted"])
        result = await work()
        if adopted:
            await _wait_until_done(manager, job_ids=adopted)
        return result

    return asyncio.run(_main())


@_spends_credits(True)
@plus.command("run-batch")
@click.argument(
    "manifests",
    nargs=-1,
    required=True,
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
)
@click.option(
    "--skip-if-exists/--no-skip-if-exists",
    default=True,
    show_default=True,
    help="Skip items whose output_file already exists and is non-empty.",
)
@click.option(
    "--progress-interval",
    default=30.0,
    show_default=True,
    type=click.FloatRange(min=0.0),
    help="Seconds between progress updates (0 disables; printed to stderr in --json mode).",
)
@click.option(
    "--retries",
    default=0,
    show_default=True,
    type=click.IntRange(min=0),
    help="Extra per-item retry passes for charged='no' final failures (respects skip-if-exists).",
)
@click.option("--json", "as_json", is_flag=True, default=False, help="Output JSON.")
def plus_run_batch(
    manifests: tuple[Path, ...],
    skip_if_exists: bool,
    progress_interval: float,
    retries: int,
    as_json: bool,
) -> None:
    """Run one or more JSON batch manifests across all healthy profiles in one process."""
    from gflow_cli.plus.batch_runner import run_manifests

    parsed = [(manifest, _load_manifest_items(manifest)) for manifest in manifests]

    def _emit_progress(line: str) -> None:
        click.echo(line, err=as_json)

    async def _run() -> dict[str, Any]:
        manager = get_pool_manager()
        return await run_manifests(
            manager,
            parsed,
            skip_if_exists=skip_if_exists,
            retries=retries,
            progress_interval=progress_interval,
            emit_progress=_emit_progress,
        )

    summary = _run_recovering(_run)
    if as_json:
        click.echo(_dumps_json(summary))
        return
    counts = summary["counts"]
    _get_console().print(
        f"Batch [cyan]{summary['batch_id']}[/cyan] done: "
        f"succeeded={counts['succeeded']} failed={counts['failed']} "
        f"indeterminate={counts['indeterminate']}"
    )


@_spends_credits(True)
@pool_group.command("retry")
@click.option("--job-id", default=None, help="Retry one failed/cancelled job_id.")
@click.option("--batch-id", default=None, help="Retry all failed/cancelled jobs in a batch_id.")
@click.option("--label", default=None, help="Retry failed/cancelled jobs matching SQL LIKE label.")
@click.option(
    "--force-spent",
    is_flag=True,
    default=False,
    help="Allow retrying indeterminate/may_have_spent jobs after manual Flow verification.",
)
@click.option("--profile", default=None, help="Override target profile for retried jobs.")
@click.option(
    "--skip-if-exists/--no-skip-if-exists",
    default=True,
    show_default=True,
    help="Skip jobs whose output_file already exists and is non-empty.",
)
@click.option("--json", "as_json", is_flag=True, default=False, help="Output JSON.")
def pool_retry(
    job_id: str | None,
    batch_id: str | None,
    label: str | None,
    force_spent: bool,
    profile: str | None,
    skip_if_exists: bool,
    as_json: bool,
) -> None:
    """Re-submit failed or cancelled pool jobs safely and wait for them to finish."""

    async def _run() -> dict[str, Any]:
        manager = get_pool_manager()
        result = await manager.retry_jobs(
            job_id=job_id,
            batch_id=batch_id,
            label=label,
            force_spent=force_spent,
            preferred_profile=profile,
            skip_if_exists=skip_if_exists,
        )
        retried = cast("list[dict[str, Any]]", result.get("retried", []))
        new_ids = [str(entry["new_job"]["job_id"]) for entry in retried]
        if new_ids:
            await _wait_until_done(manager, job_ids=new_ids)
            final = {j.job_id: j.to_brief_dict() for j in manager.store.get_jobs(new_ids)}
            for entry in retried:
                entry["new_job"] = final.get(str(entry["new_job"]["job_id"]), entry["new_job"])
        return result

    result = _run_recovering(_run)
    if as_json:
        click.echo(_dumps_json(result))
        return
    con = _get_console()
    if result.get("status") != "ok":
        err = result.get("error")
        msg = cast("dict[str, Any]", err).get("detail") if isinstance(err, dict) else err
        con.print(f"[red]{msg}[/red]")
        return
    con.print(f"Retried: {result['retried_count']} | Skipped: {result['skipped_count']}")
    for entry in cast("list[dict[str, Any]]", result["retried"]):
        con.print(
            f"  {entry['original_job_id']} -> {entry['new_job']['job_id']}: "
            f"{entry['new_job']['status']}"
        )


def _parse_profiles_csv(raw: str | None) -> list[str]:
    if not raw or not raw.strip():
        raise click.BadParameter("action='set-active' requires --profiles a,b,c")
    names = [part.strip() for part in raw.split(",") if part.strip()]
    if not names:
        raise click.BadParameter("action='set-active' requires at least one profile name")
    return names


async def _dispatch_profile_control(
    scheduler: AccountPoolScheduler,
    action: str,
    profile: str | None,
    proxy: str | None,
    profiles: str | None,
    project_id: str | None = None,
) -> dict[str, Any]:
    if action in ("set-active", "set_active"):
        try:
            res = await scheduler.set_active_profiles(_parse_profiles_csv(profiles))
        except ValueError as exc:
            raise click.BadParameter(str(exc), param_hint="'--profiles'") from exc
        return {"status": "ok", "action": action, **res}
    if action == "prune":
        pruned = scheduler.prune_stale_accounts()
        return {"status": "ok", "action": action, "pruned": pruned, "pruned_count": len(pruned)}
    try:
        bulk = await _dispatch_bulk_profile_control(scheduler, action, profile)
        if bulk is not None:
            return bulk
        if not profile or profile == "*":
            raise click.BadParameter(f"action={action!r} requires --profile <name>")
        return await _dispatch_single_cli_profile_control(
            scheduler, action, profile, proxy, project_id
        )
    except ValueError as exc:
        raise click.BadParameter(str(exc), param_hint="'--profile'") from exc


async def _dispatch_single_cli_profile_control(
    scheduler: AccountPoolScheduler,
    action: str,
    profile: str,
    proxy: str | None,
    project_id: str | None,
) -> dict[str, Any]:
    if action == "set_proxy":
        return await _set_pool_profile_proxy(scheduler, profile, proxy)
    if action == "set_sticky_project":
        if not project_id or not project_id.strip():
            raise click.BadParameter("action='set_sticky_project' requires --project-id <id>")
        scheduler.set_sticky_project(profile, project_id.strip())
        return {
            "status": "ok",
            "action": action,
            "profile": profile,
            "project_id": project_id.strip(),
        }
    if action in ("include", "exclude"):
        disabled = action == "exclude"
        scheduler.set_disabled(profile, disabled=disabled)
        if disabled:
            await scheduler.close_warm_browsers(profile)
        return {"status": "ok", "action": action, "profile": profile, "disabled": disabled}
    if action == "refresh":
        return {
            "status": "ok",
            "action": action,
            "account": await scheduler.refresh_profile(profile),
        }
    return {"status": "ok", "action": action, "account": await scheduler.renew_profile(profile)}


async def _dispatch_bulk_profile_control(
    scheduler: AccountPoolScheduler, action: str, profile: str | None
) -> dict[str, Any] | None:
    if action == "clear_cooldown":
        return {"status": "ok", "action": action, "cleared": scheduler.clear_cooldown(profile)}
    if action == "close_browser":
        return {
            "status": "ok",
            "action": action,
            "closed": await scheduler.close_warm_browsers(profile),
        }
    if action == "clear_proxy":
        return {"status": "ok", "action": action, "cleared": await scheduler.clear_proxy(profile)}
    if action == "clear_sticky_project":
        return {
            "status": "ok",
            "action": action,
            "cleared": scheduler.clear_sticky_project(profile),
        }
    return None


@_spends_credits(False)
@pool_group.command("profile-control")
@click.argument(
    "action",
    type=click.Choice(
        [
            "clear_cooldown",
            "renew",
            "refresh",
            "prune",
            "exclude",
            "include",
            "set-active",
            "set_active",
            "close_browser",
            "set_proxy",
            "clear_proxy",
            "set_sticky_project",
            "clear_sticky_project",
        ]
    ),
)
@click.option("--profile", default=None, help="Target profile name (or '*' for all).")
@click.option(
    "--profiles",
    default=None,
    help="Comma-separated active profile names for set-active (enables these, disables the rest).",
)
@click.option(
    "--proxy",
    default=None,
    help="Proxy URL for set_proxy (http://host:port, https://host:port, or socks5://host:port).",
)
@click.option(
    "--project-id",
    default=None,
    help="Flow project_id for set_sticky_project.",
)
@click.option("--json", "as_json", is_flag=True, default=False, help="Output JSON.")
def pool_profile_control(
    action: str,
    profile: str | None,
    profiles: str | None,
    proxy: str | None,
    project_id: str | None,
    as_json: bool,
) -> None:
    """Clear cooldowns, renew/refresh sessions, prune, toggle profiles, bind proxies/projects."""
    import asyncio

    async def _run() -> dict[str, Any]:
        return await _dispatch_profile_control(
            _make_rw_scheduler(), action, profile, proxy, profiles, project_id
        )

    result = asyncio.run(_run())
    output = _dumps_json(result)
    if as_json:
        click.echo(output)
    else:
        _get_console().print(output)


@_spends_credits(False)
@plus.command("media")
@click.option(
    "--kind",
    type=click.Choice(["all", "image", "video"]),
    default="all",
    show_default=True,
    help="Filter by media type.",
)
@click.option("--profile", default=None, help="Filter by profile name (default: all accounts).")
@click.option("--project-id", default=None, help="Filter by Flow project_id.")
@click.option("--query", default=None, help="Substring search on prompt, media_id, model, or path.")
@click.option("--limit", default=20, show_default=True, type=int, help="Max rows to return.")
@click.option("--offset", default=0, show_default=True, type=int, help="Pagination offset.")
@click.option("--json", "as_json", is_flag=True, default=False, help="Output JSON.")
def plus_media(
    kind: str,
    profile: str | None,
    project_id: str | None,
    query: str | None,
    limit: int,
    offset: int,
    as_json: bool,
) -> None:
    """List or search local catalogued assets across all saved Flow accounts."""
    from gflow_cli.plus.media_query import query_cross_account_media

    typed_kind = cast("Any", kind)
    result = query_cross_account_media(
        kind=typed_kind,
        profile=profile,
        project_id=project_id,
        query=query,
        limit=limit,
        offset=offset,
    )
    if as_json:
        click.echo(_dumps_json(result))
        return
    from rich.table import Table

    table = Table(title="gflow plus — Cross-Account Media")
    table.add_column("Kind")
    table.add_column("Profile", style="cyan")
    table.add_column("Media ID")
    table.add_column("Model")
    table.add_column("Local Path")
    for item in result["items"]:
        table.add_row(
            str(item["kind"]),
            str(item["profile"]),
            str(item["media_id"]),
            str(item["model"] or "-"),
            str(item["local_path"] or "-"),
        )
    _get_console().print(table)


@_spends_credits(True)
@plus.command("upscale")
@click.argument("media_id")
@click.option(
    "--media-kind",
    type=click.Choice(["image", "video"]),
    default="image",
    show_default=True,
    help="Whether media_id is an image or a video.",
)
@click.option("--scale", default=None, help="Target scale (2k/4k image; 1080p/720p/270p/4k video).")
@click.option(
    "--project-id", default=None, help="Owning Flow project UUID (auto-resolved if omitted)."
)
@click.option("--out-file", default=None, help="Output file path.")
@click.option("--out-dir", default=None, help="Output directory.")
@click.option(
    "--profile", default=None, help="Owning profile (auto-resolved from catalog if omitted)."
)
@click.option("--label", default=None, help="Optional job label.")
@click.option(
    "--skip-if-exists/--no-skip-if-exists",
    default=True,
    show_default=True,
    help="Skip when out_file already exists.",
)
@click.option("--json", "as_json", is_flag=True, default=False, help="Output JSON.")
def plus_upscale(
    media_id: str,
    media_kind: str,
    scale: str | None,
    project_id: str | None,
    out_file: str | None,
    out_dir: str | None,
    profile: str | None,
    label: str | None,
    skip_if_exists: bool,
    as_json: bool,
) -> None:
    """Run an image or video upscale through the owning profile's warm pool lane."""
    task_type = "upscale_image" if media_kind == "image" else "upscale_video"
    resolved_scale = (scale or ("2k" if media_kind == "image" else "1080p")).strip().lower()
    payload: dict[str, Any] = {"media_id": media_id, "scale": resolved_scale}
    for key, val in (("project_id", project_id), ("output_file", out_file), ("out_dir", out_dir)):
        if val is not None:
            payload[key] = val

    async def _run() -> dict[str, Any]:
        manager = get_pool_manager()
        job = await manager.submit_job(
            kind="upscale",
            task_type=task_type,
            payload=payload,
            label=label,
            preferred_profile=profile,
            skip_if_exists=skip_if_exists,
        )
        await _wait_until_done(manager, job_ids=[job.job_id])
        final = manager.get_job(job.job_id)
        return final.to_public_dict() if final is not None else job.to_public_dict()

    done = _run_recovering(_run)
    if as_json:
        click.echo(_dumps_json(done))
        return
    _get_console().print(f"Upscale {done['job_id']}: {done['status']}")


@_spends_credits(True)
@plus.command("extend")
@click.argument("media_id")
@click.argument("prompt")
@click.option("--aspect", default=None, help="Aspect ratio (9:16 or 16:9).")
@click.option(
    "--project-id", default=None, help="Owning Flow project UUID (auto-resolved if omitted)."
)
@click.option("--max-credits", default=None, type=int, help="Max credits cap.")
@click.option("--out-file", default=None, help="Output file path.")
@click.option("--out-dir", default=None, help="Output directory.")
@click.option(
    "--profile", default=None, help="Owning profile (auto-resolved from catalog if omitted)."
)
@click.option("--label", default=None, help="Optional job label.")
@click.option(
    "--skip-if-exists/--no-skip-if-exists",
    default=True,
    show_default=True,
    help="Skip when out_file already exists.",
)
@click.option("--json", "as_json", is_flag=True, default=False, help="Output JSON.")
def plus_extend(
    media_id: str,
    prompt: str,
    aspect: str | None,
    project_id: str | None,
    max_credits: int | None,
    out_file: str | None,
    out_dir: str | None,
    profile: str | None,
    label: str | None,
    skip_if_exists: bool,
    as_json: bool,
) -> None:
    """Run a single-segment video extend through the owning profile's warm pool lane."""
    payload: dict[str, Any] = {"media_id": media_id, "prompt": prompt}
    for key, val in (
        ("aspect", aspect),
        ("project_id", project_id),
        ("max_credits", max_credits),
        ("output_file", out_file),
        ("out_dir", out_dir),
    ):
        if val is not None:
            payload[key] = val

    async def _run() -> dict[str, Any]:
        manager = get_pool_manager()
        job = await manager.submit_job(
            kind="extend",
            task_type="extend_video",
            payload=payload,
            label=label,
            preferred_profile=profile,
            skip_if_exists=skip_if_exists,
        )
        await _wait_until_done(manager, job_ids=[job.job_id])
        final = manager.get_job(job.job_id)
        return final.to_public_dict() if final is not None else job.to_public_dict()

    done = _run_recovering(_run)
    if as_json:
        click.echo(_dumps_json(done))
        return
    _get_console().print(f"Extend {done['job_id']}: {done['status']}")


@_spends_credits(False)
@plus.command("sync")
@click.option(
    "--from-home",
    "from_homes",
    multiple=True,
    type=click.Path(file_okay=False, path_type=Path),
    help=(
        "Legacy or backup GFLOW_CLI_HOME directory to import logged-in profiles from "
        "(repeatable; defaults to scanning the OS default home when distinct)."
    ),
)
@click.option(
    "--overwrite-newer",
    is_flag=True,
    default=False,
    help="Replace an existing profile when the source Cookies file is strictly newer.",
)
@click.option(
    "--prune-state/--no-prune-state",
    default=True,
    show_default=True,
    help="Remove stale plus_state.db rows whose profile directory no longer exists on disk.",
)
@click.option(
    "--refresh/--no-refresh",
    default=True,
    show_default=True,
    help="Refresh all accounts' balances and session health after syncing (zero credits).",
)
@click.option(
    "--renew",
    is_flag=True,
    default=False,
    help="Headlessly renew expired sessions before refreshing credits.",
)
@click.option(
    "--dry-run",
    is_flag=True,
    default=False,
    help="Preview discovered accounts and state cleanup without writing to disk or network.",
)
@click.option("--json", "as_json", is_flag=True, default=False, help="Output JSON.")
def plus_sync(
    from_homes: tuple[Path, ...],
    overwrite_newer: bool,
    prune_state: bool,
    refresh: bool,
    renew: bool,
    dry_run: bool,
    as_json: bool,
) -> None:
    """Sync logged-in accounts after upgrading and align plus_state.db with disk."""
    import asyncio

    scheduler = _make_rw_scheduler()
    try:
        result = asyncio.run(
            scheduler.sync_accounts(
                from_homes=list(from_homes) or None,
                overwrite_newer=overwrite_newer,
                prune_state=prune_state,
                refresh=refresh,
                renew=renew,
                dry_run=dry_run,
            )
        )
    except ValueError as exc:
        raise click.BadParameter(str(exc), param_hint="'--from-home'") from exc

    if as_json:
        click.echo(_dumps_json(result))
        return

    con = _get_console()
    verb = "Account sync preview (dry-run)" if dry_run else "Account sync complete"
    con.print(
        f"{verb}: imported={len(result['imported'])} updated={len(result['updated'])} "
        f"skipped={len(result['skipped'])} pruned={len(result['pruned_state_profiles'])}"
    )
    if result["default_profile_synced"]:
        con.print(f"Default profile synced: [cyan]{result['default_profile_synced']}[/cyan]")
    health = result["health"]
    con.print(
        f"Healthy lanes: {health['healthy_profiles']}/{health['total_profiles']} | "
        f"Total credits: [bold]{health['total_credits']}[/bold]"
    )


@_spends_credits(False)
@plus.command("hide-taskbar")
@click.option("--json", "as_json", is_flag=True, default=False, help="Output JSON.")
def plus_hide_taskbar(as_json: bool) -> None:
    """Hide Windows taskbar entries for off-screen gflow Chrome windows."""
    from gflow_cli.plus.win_stealth import hide_offscreen_chrome_windows

    count = hide_offscreen_chrome_windows()
    if as_json:
        click.echo(_dumps_json({"hidden_windows": count}))
        return
    _get_console().print(f"Hidden off-screen Chrome taskbar windows: {count}")
