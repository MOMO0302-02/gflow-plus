"""Background orphan recovery for long-lived gflow processes (the MCP server).

``PoolJobManager.recover_orphans`` claims each orphan atomically, so running it here,
in a CLI process and in another server at the same time never runs a job twice.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable

import structlog

from gflow_cli.plus.config import get_plus_settings
from gflow_cli.plus.pool.manager import PoolJobManager, get_pool_manager

log = structlog.get_logger(__name__)


async def run_recovery_loop(
    get_manager: Callable[[], PoolJobManager] = get_pool_manager,
    *,
    interval_s: float | None = None,
) -> None:
    """Recover orphans now, then every ``interval_s`` seconds (0: only now)."""
    interval = get_plus_settings().recovery_interval_s if interval_s is None else interval_s
    while True:
        try:
            get_manager().recover_orphans()
        except Exception as exc:  # noqa: BLE001 — a failed pass must not end the server
            log.warning("plus.pool.recovery_failed", error=type(exc).__name__, exc_info=exc)
        if interval <= 0:
            return
        await asyncio.sleep(interval)


def start_recovery_loop() -> asyncio.Task[None]:
    """Start the recovery loop on the running event loop and return its task."""
    return asyncio.get_running_loop().create_task(
        run_recovery_loop(), name="gflow-plus-orphan-recovery"
    )
