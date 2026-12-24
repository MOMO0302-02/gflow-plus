"""Event-driven FIFO lane wait queue with one shared O(1) monitor.

Replaces per-job ``while ...: await asyncio.sleep(0.5)`` busy-polling in
``PoolJobManager._acquire_profile``. When hundreds of jobs are queued behind a
busy lane, keeping only ONE shared monitor task keeps asyncio event-loop CPU
near 0% instead of saturating the single thread and starving Playwright RPCs.
"""

from __future__ import annotations

import asyncio
import contextlib
import random
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from gflow_cli.plus.pool._health_metrics import AUTH_BLOCK_REASONS
from gflow_cli.plus.pool.models import JobKind


@dataclass
class _WaitEntry:
    kind: JobKind
    unfiltered: bool
    fut: asyncio.Future[int]
    seen_epoch: int = 0


class LaneWaitQueue:
    """Coordinate queued jobs waiting for a free account lane without busy-polling."""

    def __init__(
        self,
        *,
        poll_interval_fn: Callable[[], float],
        probe_fn: Callable[[set[JobKind]], tuple[bool, bool, frozenset[str]]],
    ) -> None:
        self._poll_interval_fn = poll_interval_fn
        self._probe_fn = probe_fn
        self._waiters: deque[_WaitEntry] = deque()
        self._monitor: asyncio.Task[None] | None = None
        self._epoch: int = 0
        self._last_disabled: frozenset[str] | None = None
        self._last_any_eligible: bool | None = None

    def has_unfiltered_waiter(self, kind: JobKind) -> bool:
        """True if an unfiltered job of ``kind`` is already waiting in FIFO order."""
        return any(w.kind == kind and w.unfiltered and not w.fut.done() for w in self._waiters)

    def notify(self, *, all_waiters: bool = False) -> None:
        """Wake waiting jobs synchronously from any state-change callback."""
        self._epoch += 1
        if all_waiters:
            for entry in list(self._waiters):
                if not entry.fut.done():
                    entry.fut.set_result(0)
            return
        self.wake_next(self._epoch)

    def wake_next(self, epoch: int) -> bool:
        """Wake the first waiter that has not yet inspected ``epoch``."""
        for entry in list(self._waiters):
            if not entry.fut.done() and entry.seen_epoch < epoch:
                entry.fut.set_result(epoch)
                return True
        return False

    async def wait(
        self,
        *,
        kind: JobKind,
        unfiltered: bool,
        seen_epoch: int,
        cancel_check_s: float = 30.0,
    ) -> tuple[bool, int]:
        """Suspend until woken by a lane/state signal or the periodic cancel check.

        Returns ``(woken_by_signal, epoch)``. When ``woken_by_signal`` is ``False``,
        only the slow cancel-check timer fired and the caller need not re-scan accounts.
        """
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[int] = loop.create_future()
        entry = _WaitEntry(kind=kind, unfiltered=unfiltered, fut=fut, seen_epoch=seen_epoch)
        self._waiters.append(entry)
        self._ensure_monitor()
        timeout_s = max(
            self._poll_interval_fn(),
            cancel_check_s * random.uniform(0.85, 1.15),  # noqa: S311 - jitter prevents sync wakes
        )
        try:
            epoch = await asyncio.wait_for(fut, timeout=timeout_s)
            return True, epoch
        except TimeoutError:
            return False, seen_epoch
        finally:
            if not fut.done():
                fut.cancel()
            with contextlib.suppress(ValueError):
                self._waiters.remove(entry)
            if not self._waiters:
                self.close()

    def _ensure_monitor(self) -> None:
        if self._monitor is not None and not self._monitor.done():
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        self._monitor = loop.create_task(self._monitor_loop(), name="gflow-plus-lane-monitor")

    async def _monitor_loop(self) -> None:
        try:
            while self._waiters:
                interval = max(0.001, float(self._poll_interval_fn()))
                await asyncio.sleep(interval)
                if not self._waiters:
                    break
                kinds: set[JobKind] = {w.kind for w in self._waiters if not w.fut.done()}
                if not kinds:
                    continue
                has_free, any_eligible, disabled_set = self._probe_fn(kinds)
                # Wake everyone only when eligibility changes, not on every tick while no
                # profile is usable: jobs holding for a profile would otherwise busy-poll.
                disabled_changed = (
                    self._last_disabled is not None and disabled_set != self._last_disabled
                )
                eligibility_changed = (
                    self._last_any_eligible is not None and any_eligible != self._last_any_eligible
                )
                self._last_disabled = disabled_set
                self._last_any_eligible = any_eligible
                if eligibility_changed or disabled_changed:
                    self.notify(all_waiters=True)
                elif has_free:
                    self.notify(all_waiters=False)
        except asyncio.CancelledError:
            return
        finally:
            # The eligibility baseline survives a restart, so a change made while no job was
            # waiting (e.g. between two waits of a job holding for a profile) is still seen.
            self._monitor = None

    def close(self) -> None:
        """Stop the shared monitor task if running."""
        if self._monitor is not None and not self._monitor.done():
            self._monitor.cancel()
        self._monitor = None


def probe_scheduler_availability(
    scheduler: Any, kinds: set[JobKind]
) -> tuple[bool, bool, frozenset[str]]:
    """Single-snapshot probe used by ``LaneWaitQueue``'s shared monitor."""
    accounts = scheduler.snapshot_health()
    now = scheduler._clock()  # noqa: SLF001 - package-internal fast probe
    disabled_set = frozenset(a.profile for a in accounts if a.disabled or not a.cookies_present)
    any_eligible = any(
        not a.disabled
        and a.cookies_present
        and not (a.cooldown_reason in AUTH_BLOCK_REASONS and (a.cooldown_until or 0.0) > now)
        for a in accounts
    )
    has_free = any(
        a.healthy
        and any(
            scheduler.can_schedule_profile_now(
                a.profile, a.egress_group, k, cap=a.egress_current_cap
            )
            for k in kinds
        )
        for a in accounts
    )
    return has_free, any_eligible, disabled_set
