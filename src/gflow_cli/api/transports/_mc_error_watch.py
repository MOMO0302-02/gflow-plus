"""Agent composer error-row watch (#2168), kept outside ``_mc_submit_observe.py``.

On the agent-centric layout Flow can answer a submit with an error row in the composer
card and send no further reply. Watching for a *new* visible error icon ends single-result
image waits early with the same timeout outcome (exit 9, charged ``maybe``, reconcile)
instead of sitting out the full 180 s reply budget.
"""

from __future__ import annotations

import asyncio
import contextlib
from typing import TYPE_CHECKING

import structlog

from gflow_cli.api.transports._mc_common import _outcome_unknown  # pyright: ignore[reportPrivateUsage]
from gflow_cli.errors import TransportTimeoutError

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable

    from playwright.async_api import Page

log = structlog.get_logger(__name__)

#: Structural selector for Flow's agent composer error icon (locale-independent).
AGENT_COMPOSER_ERROR = "flow-creative-agent-prompt-box flow-agent-response-header .error-icon"
#: How often the reply wait polls for :data:`AGENT_COMPOSER_ERROR`.
AGENT_COMPOSER_ERROR_POLL_S = 1.0

# Flow's composer card holds one response header (the latest run's). An icon already
# visible before the click belongs to the previous run: watch DOM mutations and node
# identity from arm time so a <1 s clear-and-reappear cycle or node replacement fires
# on the next poll instead of being missed between 1 Hz checks.
_COMPOSER_ERROR_ARM_JS = """sel => {
  const prev = window.__gflowComposerErrorWatch;
  if (prev && prev.observer) {
    try { prev.observer.disconnect(); } catch (_) {}
  }
  const visible = () => [...document.querySelectorAll(sel)].filter(e => e.checkVisibility());
  const initial = visible();
  const state = {
    baseline: new Set(initial),
    armed: initial.length === 0,
    triggered: false,
    observer: null,
    check: null,
  };
  const sync = () => {
    if (state.triggered) {
      return true;
    }
    const cur = visible();
    if (cur.length === 0) {
      state.armed = true;
      state.baseline.clear();
      window.__gflowComposerErrorArmed = true;
      return false;
    }
    if (state.armed || cur.some(e => !state.baseline.has(e))) {
      state.triggered = true;
      if (state.observer) {
        try { state.observer.disconnect(); } catch (_) {}
        state.observer = null;
      }
      return true;
    }
    return false;
  };
  state.check = sync;
  const root = document.documentElement || document.body;
  if (typeof MutationObserver === "function" && root) {
    const observer = new MutationObserver(() => {
      sync();
    });
    observer.observe(root, { childList: true, subtree: true, attributes: true });
    state.observer = observer;
  }
  window.__gflowComposerErrorWatch = state;
  window.__gflowComposerErrorArmed = state.armed;
}"""

_NEW_COMPOSER_ERROR_JS = """sel => {
  const state = window.__gflowComposerErrorWatch;
  if (state && typeof state.check === "function") {
    return state.check();
  }
  const shown = [...document.querySelectorAll(sel)].some(e => e.checkVisibility());
  if (window.__gflowComposerErrorArmed !== true) {
    window.__gflowComposerErrorArmed = !shown;
    return false;
  }
  return shown;
}"""

_COMPOSER_ERROR_DISARM_JS = """() => {
  const state = window.__gflowComposerErrorWatch;
  if (state && state.observer) {
    try { state.observer.disconnect(); } catch (_) {}
    state.observer = null;
  }
  delete window.__gflowComposerErrorWatch;
  delete window.__gflowComposerErrorArmed;
}"""


def composer_error() -> TransportTimeoutError:
    """Build the fast-fail timeout error for a new agent composer error row (#2168)."""
    unknown = _outcome_unknown(
        "migrated host: Flow's composer showed an error before gflow saw a usable reply "
        "for this run"
    )
    unknown.next_action = "reconcile"
    return unknown


async def _poll_composer_error(
    page: Page,
    ended: asyncio.Future[TransportTimeoutError],
    lost: Callable[[], bool],
) -> None:
    try:
        while not ended.done():
            await asyncio.sleep(AGENT_COMPOSER_ERROR_POLL_S)
            if await page.evaluate(_NEW_COMPOSER_ERROR_JS, AGENT_COMPOSER_ERROR):
                if not ended.done() and not lost():
                    log.warning("migrated.composer_error_row")
                    ended.set_result(composer_error())
                return
    except Exception as exc:  # noqa: BLE001 - the reply wait still bounds the run
        log.debug("migrated.composer_error_watch_failed", error=type(exc).__name__)


@contextlib.asynccontextmanager
async def watch_composer_error(
    page: Page,
    *,
    watch: bool = True,
    lost: Callable[[], bool] = lambda: False,
) -> AsyncGenerator[asyncio.Future[TransportTimeoutError]]:
    """Yield a future resolved with :func:`composer_error` if this run shows an error row.

    - ``watch=False`` (e.g. multi-image runs) leaves the future unresolved.
    - Once ``lost()`` is True (an unreadable submit reply arrived), the row is ignored so
      recovery can still rescue a possibly-billed run.
    - If ``page.evaluate`` fails during arming or polling, the watch degrades silently and
      the 180 s reply wait continues unchanged.
    """
    ended: asyncio.Future[TransportTimeoutError] = asyncio.get_running_loop().create_future()
    if watch:
        try:
            await page.evaluate(_COMPOSER_ERROR_ARM_JS, AGENT_COMPOSER_ERROR)
        except Exception as exc:  # noqa: BLE001 - without a baseline read, stay unwatched
            log.debug("migrated.composer_error_watch_failed", error=type(exc).__name__)
            watch = False
    if not watch:
        yield ended
        return
    poll = asyncio.get_running_loop().create_task(_poll_composer_error(page, ended, lost))
    try:
        yield ended
    finally:
        poll.cancel()
        await asyncio.wait({poll})
        with contextlib.suppress(Exception):
            await asyncio.wait_for(page.evaluate(_COMPOSER_ERROR_DISARM_JS), timeout=1.0)
