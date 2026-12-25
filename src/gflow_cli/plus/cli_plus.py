"""CLI commands for gflow-cli Plus (``gflow plus ...``)."""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar, cast

import click

if TYPE_CHECKING:
    from rich.console import Console

    from gflow_cli.plus.config import PlusSettings
    from gflow_cli.plus.pool.manager import PoolJobManager
    from gflow_cli.plus.pool.models import JobKind, JobStatus
    from gflow_cli.plus.pool.scheduler import AccountPoolScheduler
    from gflow_cli.plus.pool.state_store import ReadOnlyStateStore

_CommandT = TypeVar("_CommandT", bound=click.Command)
_SPENDS_CREDITS_ATTR = "gflow_spends_credits"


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


def _emit_json(payload: dict[str, Any], as_json: bool) -> bool:
    if as_json:
        click.echo(json.dumps(payload, indent=2))
    return as_json


def _common_job_options(fn: Callable[..., Any]) -> Callable[..., Any]:
    for dec in reversed(
        (
            click.option(
                "--project-id",
                default=None,
                help="Owning Flow project UUID (auto-resolved if omitted).",
            ),
            click.option("--out-file", default=None, help="Output file path."),
            click.option("--out-dir", default=None, help="Output directory."),
            click.option(
                "--profile",
                default=None,
                help="Owning profile (auto-resolved from catalog if omitted).",
            ),
            click.option("--label", default=None, help="Optional job label."),
            click.option(
                "--skip-if-exists/--no-skip-if-exists",
                default=True,
                show_default=True,
                help="Skip when out_file already exists.",
            ),
            click.option("--json", "as_json", is_flag=True, default=False, help="Output JSON."),
        )
    ):
        fn = dec(fn)
    return fn


def _render_table(
    title: str,
    columns: Sequence[str],
    rows: Sequence[Sequence[str]],
) -> None:
    """Render a Rich table from compact column specs (``'Name'``, ``'Name:cyan'``, ``'Name:>'``)."""
    from rich.table import Table

    table = Table(title=title)
    for spec in columns:
        name, _, fmt = spec.partition(":")
        if fmt == ">":
            table.add_column(name, justify="right")
        elif fmt:
            table.add_column(name, style=fmt)
        else:
            table.add_column(name)
    for row in rows:
        table.add_row(*row)
    _get_console().print(table)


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


def _make_readonly_store(settings: PlusSettings | None = None) -> ReadOnlyStateStore:
    from gflow_cli.plus.pool.state_store import ReadOnlyStateStore

    cfg = settings if settings is not None else _get_plus_settings()
    return ReadOnlyStateStore(cfg.resolved_state_db_path())


def _make_readonly_scheduler(
    ro_store: ReadOnlyStateStore, settings: PlusSettings
) -> AccountPoolScheduler:
    from gflow_cli.plus.pool.browser_pool import WarmBrowserPool
    from gflow_cli.plus.pool.scheduler import AccountPoolScheduler

    return AccountPoolScheduler(
        store=cast("Any", ro_store),
        settings=settings,
        browser_pool=WarmBrowserPool(settings=settings),
    )


def _get_ro_scheduler() -> tuple[AccountPoolScheduler, Any]:
    if _has_custom_pool_manager():
        manager = get_pool_manager()
        return manager.scheduler, manager.store
    settings = _get_plus_settings()
    ro_store = _make_readonly_store(settings)
    return _make_readonly_scheduler(ro_store, settings), ro_store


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

        report = asyncio.run(_make_rw_scheduler().refresh_credits(force=True, renew=renew))
    else:
        report = _get_ro_scheduler()[0].health_report()
    if _emit_json(report, as_json):
        return

    rows = [
        (
            str(item["profile"]),
            "[green]yes[/green]" if item["healthy"] else "[red]no[/red]",
            str(item["credits"]) if item["credits"] is not None else "?",
            str(item.get("egress_group") or "direct"),
            "yes" if item["busy"] else "no",
            f"{item['cooldown_remaining_s']}s" if item["cooldown_remaining_s"] > 0 else "-",
            str(item["last_error"] or "-"),
        )
        for item in report["profiles"]
    ]
    _render_table(
        "gflow plus — Account Pool Health",
        ("Profile:cyan", "Healthy", "Credits:>", "Egress", "Busy", "Cooldown", "Last Error"),
        rows,
    )
    _get_console().print(
        f"Total credits: [bold]{report['total_credits']}[/bold] | "
        f"Recommended image: [cyan]{report['recommended_image_profile']}[/cyan] | "
        f"Recommended video: [cyan]{report['recommended_video_profile']}[/cyan]"
    )


@plus.group("pool")
def pool_group() -> None:
    """Inspect multi-account pool lanes and async background jobs."""


@_spends_credits(False)
@pool_group.command("status")
@click.option("--json", "as_json", is_flag=True, default=False, help="Output JSON.")
def pool_status(as_json: bool) -> None:
    """Show cached lane health and recent job summary (no browser/network call)."""
    scheduler, store = _get_ro_scheduler()
    payload: dict[str, Any] = {
        **scheduler.health_report(),
        "recent_jobs_count": store.count_recent_jobs(limit=20),
        "active_jobs": get_pool_manager().active_job_count() if _has_custom_pool_manager() else 0,
    }
    if not _emit_json(payload, as_json):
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
            up = eg.get("next_upshift_in")
            up_str = f"upshift_in={up}" if up is not None else "top_gear"
            con.print(
                f"  Egress [cyan]{eg['egress_group']}[/cyan]: "
                f"gear={tag} cap={cap_str} | img={eg.get('image_gap_s', 0.0)}s/"
                f"{eg.get('image_switch_gap_s', 0.0)}s vid={eg.get('video_gap_s', 0.0)}s/"
                f"{eg.get('video_switch_gap_s', 0.0)}s | {up_str} | "
                f"waf5m={eg.get('recent_wafs_5m', 0)} | "
                f"active={eg.get('active', 0)} | inflight={eg.get('inflight', 0)}{cd}"
            )
        else:
            con.print(
                f"  Egress [cyan]{eg['egress_group']}[/cyan]: "
                f"cap={cap_str} | backoff={eg.get('backoff_multiplier', 1.0)}x | "
                f"active={eg.get('active', 0)} | inflight={eg.get('inflight', 0)}{cd}"
            )


def _render_progress_tables(report: dict[str, Any]) -> None:
    counts = cast("dict[str, int]", report["counts"])
    _get_console().print(
        f"Progress: done={counts['succeeded']}/{report['total']} "
        f"running={counts['running']} queued={counts['queued']} "
        f"failed={counts['failed']} indeterminate={counts['indeterminate']} "
        f"cancelled={counts['cancelled']} | "
        f"rate={report['recent_rate_per_min']}/min | ETA {report['eta_human']}"
    )
    if profiles := cast("list[dict[str, Any]]", report["profiles"]):
        _render_table(
            "Per-Profile Throughput",
            ("Profile:cyan", "15m:>", "60m:>", "Median (s):>"),
            [
                (
                    str(r["profile"]),
                    str(r["succeeded_15m"]),
                    str(r["succeeded_60m"]),
                    f"{r['median_duration_s']}s" if r["median_duration_s"] is not None else "-",
                )
                for r in profiles
            ],
        )
    if failures := cast("list[dict[str, Any]]", report["top_failures"]):
        _render_table(
            "Top Failure Reasons",
            ("Error Type:red", "Count:>"),
            [(str(r["error_type"]), str(r["count"])) for r in failures],
        )
    if running := cast("list[dict[str, Any]]", report["running_jobs"]):
        _render_table(
            "Running Jobs",
            ("Label:cyan", "Profile", "Phase", "Elapsed:>"),
            [
                (
                    str(r["label"] or r["job_id"]),
                    str(r["profile"] or "-"),
                    str(r["phase"] or "-"),
                    f"{r['elapsed_s']}s" if r["elapsed_s"] is not None else "-",
                )
                for r in running
            ],
        )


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
    try:
        report = build_progress_report(
            _get_plus_settings().resolved_state_db_path(),
            batch_id=batch_id,
            label=label,
            since_hours=since_hours,
            worker_db_path=settings.db_path or (settings.home / "gflow.db"),
        )
    except ValueError as exc:
        raise click.BadParameter(str(exc)) from exc
    if not _emit_json(report, as_json):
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
        store = get_pool_manager().store if _has_custom_pool_manager() else _make_readonly_store()
        batches = store.list_batches(limit=limit, status=status)
    except ValueError as exc:
        raise click.BadParameter(str(exc), param_hint="'--status'") from exc
    if _emit_json({"status": "ok", "count": len(batches), "batches": batches}, as_json):
        return
    rows = [
        (
            str(b["batch_id"]),
            str(b["total"]),
            str((c := cast("dict[str, int]", b["counts"]))["succeeded"]),
            str(c["failed"] + c["indeterminate"]),
            str(c["queued"] + c["running"]),
            str(b["updated_at"]),
        )
        for b in batches
    ]
    _render_table(
        "gflow plus — Pool Batches",
        ("Batch ID:cyan", "Total:>", "OK:>", "Fail:>", "Active:>", "Updated"),
        rows,
    )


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
    picked = _get_ro_scheduler()[0].pick_profile(kind)
    if _emit_json({"kind": kind, "profile": picked}, as_json):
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
        rows = _make_readonly_store().list_jobs_public(
            batch_id=batch_id, status=job_status, limit=limit
        )
    if _emit_json({"jobs": rows, "count": len(rows)}, as_json):
        return
    table_rows: list[tuple[str, ...]] = []
    for row in rows:
        res: dict[str, Any] = cast("dict[str, Any]", row["result"]) if row["result"] else {}
        err: dict[str, Any] = cast("dict[str, Any]", row["error"]) if row["error"] else {}
        detail = ", ".join(cast("list[str]", res.get("output_paths", []))) or str(
            err.get("detail") or "-"
        )
        table_rows.append(
            (
                str(row["job_id"]),
                str(row["label"] or "-"),
                str(row["task_type"]),
                str(row["profile"] or "-"),
                str(row["status"]),
                detail[:80],
            )
        )
    _render_table(
        "gflow plus — Pool Jobs",
        ("Job ID:cyan", "Label", "Type", "Profile", "Status", "Output / Error"),
        table_rows,
    )


def _load_manifest_items(manifest: Path) -> list[dict[str, Any]]:
    from gflow_cli.plus.batch_runner import load_manifest_items

    try:
        return load_manifest_items(manifest)
    except ValueError as exc:
        raise click.BadParameter(str(exc)) from exc


async def _wait_until_done(
    manager: PoolJobManager, *, job_ids: list[str] | None = None, batch_id: str | None = None
) -> None:
    """Keep this process alive until every job has finished."""
    while True:
        state = await manager.wait_jobs(job_ids=job_ids or (), batch_id=batch_id, timeout_s=25.0)
        if state["done"]:
            return


def _run_recovering(work: Callable[[], Awaitable[dict[str, Any]]]) -> dict[str, Any]:
    """Run ``work`` after adopting jobs a dead gflow process left unfinished."""
    import asyncio

    async def _main() -> dict[str, Any]:
        manager = get_pool_manager()
        adopted = list(manager.recover_orphans()["restarted"])
        result = await work()
        if adopted:
            await _wait_until_done(manager, job_ids=adopted)
        return result

    return asyncio.run(_main())


def _submit_and_wait_single(
    *,
    kind: JobKind,
    task_type: str,
    payload: dict[str, Any],
    label: str | None,
    profile: str | None,
    skip_if_exists: bool,
) -> dict[str, Any]:
    async def _run() -> dict[str, Any]:
        manager = get_pool_manager()
        job = await manager.submit_job(
            kind=kind,
            task_type=task_type,
            payload=payload,
            label=label,
            preferred_profile=profile,
            skip_if_exists=skip_if_exists,
        )
        await _wait_until_done(manager, job_ids=[job.job_id])
        final = manager.get_job(job.job_id)
        return final.to_public_dict() if final is not None else job.to_public_dict()

    return _run_recovering(_run)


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

    async def _run() -> dict[str, Any]:
        return await run_manifests(
            get_pool_manager(),
            parsed,
            skip_if_exists=skip_if_exists,
            retries=retries,
            progress_interval=progress_interval,
            emit_progress=lambda line: click.echo(line, err=as_json),
        )

    summary = _run_recovering(_run)
    if _emit_json(summary, as_json):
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
    if _emit_json(result, as_json):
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
@click.option("--project-id", default=None, help="Flow project_id for set_sticky_project.")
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

    from gflow_cli.plus.pool.scheduler import ProfileControlError, dispatch_profile_control

    try:
        result = asyncio.run(
            dispatch_profile_control(
                _make_rw_scheduler(),
                action,
                profile=profile,
                profiles=profiles,
                proxy=proxy,
                project_id=project_id,
            )
        )
    except ProfileControlError as exc:
        raise click.BadParameter(str(exc), param_hint=exc.param_hint) from exc
    except ValueError as exc:
        raise click.BadParameter(str(exc), param_hint="'--profile'") from exc
    output = json.dumps(result, indent=2)
    click.echo(output) if as_json else _get_console().print(output)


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

    result = query_cross_account_media(
        kind=cast("Any", kind),
        profile=profile,
        project_id=project_id,
        query=query,
        limit=limit,
        offset=offset,
    )
    if _emit_json(result, as_json):
        return
    _render_table(
        "gflow plus — Cross-Account Media",
        ("Kind", "Profile:cyan", "Media ID", "Model", "Local Path"),
        [
            (
                str(item["kind"]),
                str(item["profile"]),
                str(item["media_id"]),
                str(item["model"] or "-"),
                str(item["local_path"] or "-"),
            )
            for item in result["items"]
        ],
    )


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
@_common_job_options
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
    from gflow_cli.plus.pool.models import build_upscale_payload

    task_type = "upscale_image" if media_kind == "image" else "upscale_video"
    payload = build_upscale_payload(
        {
            "media_id": media_id,
            "scale": scale,
            "project_id": project_id,
            "output_file": out_file,
            "out_dir": out_dir,
        },
        task_type,
    )
    done = _submit_and_wait_single(
        kind="upscale",
        task_type=task_type,
        payload=payload,
        label=label,
        profile=profile,
        skip_if_exists=skip_if_exists,
    )
    if not _emit_json(done, as_json):
        _get_console().print(f"Upscale {done['job_id']}: {done['status']}")


@_spends_credits(True)
@plus.command("extend")
@click.argument("media_id")
@click.argument("prompt")
@click.option("--aspect", default=None, help="Aspect ratio (9:16 or 16:9).")
@click.option("--max-credits", default=None, type=int, help="Max credits cap.")
@_common_job_options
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
    from gflow_cli.plus.pool.models import build_extend_payload

    payload = build_extend_payload(
        {
            "media_id": media_id,
            "prompt": prompt,
            "aspect": aspect,
            "project_id": project_id,
            "max_credits": max_credits,
            "output_file": out_file,
            "out_dir": out_dir,
        }
    )
    done = _submit_and_wait_single(
        kind="extend",
        task_type="extend_video",
        payload=payload,
        label=label,
        profile=profile,
        skip_if_exists=skip_if_exists,
    )
    if not _emit_json(done, as_json):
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

    try:
        result = asyncio.run(
            _make_rw_scheduler().sync_accounts(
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

    if _emit_json(result, as_json):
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
    if not _emit_json({"hidden_windows": count}, as_json):
        _get_console().print(f"Hidden off-screen Chrome taskbar windows: {count}")
