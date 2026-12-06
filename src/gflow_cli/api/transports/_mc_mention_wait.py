"""Condition waits for an ``@`` mention, each capped at the fixed sleep it replaced.

A mention used to sleep 1.8 s after ``@``, 2.2 s after the query and 2.5 s after Enter,
about 6.5 s per reference whether Flow was fast or not. Each sleep is now a poll for the
thing it was waiting for, with the old sleep as its cap: a condition that never shows
(a renamed popover, a search answered from a cache) waits exactly as long as before and
then reads the page the same way, so it can be slower than nothing and never sooner wrong.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any

import structlog

from gflow_cli.api.transports._mc_common import (
    MENTION_COMMIT_MS,
    MENTION_PICKER_OPEN_MS,
    MENTION_POLL_MS,
    MENTION_SEARCH_MS,
    MENTION_SETTLE_MS,
    PICKER,
    PICKER_OPTION,
)

if TYPE_CHECKING:
    from playwright.async_api import Page

log = structlog.get_logger(__name__)

#: Polls the option list must hold still for, once the search has answered, before it is read.
SEARCH_STABLE_POLLS = 2

#: Keep the start time of every completed ``UpteDb`` request, the picker's server-side
#: search (docs/FLOW_WIRE_RPCS.md). A PerformanceObserver still sees entries once the
#: page's resource-timing buffer is full; one observer per page load, its record reset here.
_SEARCH_WATCH_JS = (
    "() => { const w = window; w.__gflowSearch = {mark: Infinity, starts: []};"
    " if (!w.__gflowSearchObs) { w.__gflowSearchObs = new PerformanceObserver((l) => {"
    " for (const e of l.getEntries()) { if (/[?&]rpcids=UpteDb/.test(e.name))"
    " w.__gflowSearch.starts.push(e.startTime); } });"
    " w.__gflowSearchObs.observe({type: 'resource'}); } }"
)
#: The query is fully typed now. Flow debounces the search, so the request for the whole
#: query starts after this mark, and one for a prefix of it started before.
_SEARCH_MARK_JS = (
    "() => { if (window.__gflowSearch) window.__gflowSearch.mark = performance.now(); }"
)
_SEARCH_ANSWERED_JS = (
    "() => { const s = window.__gflowSearch; return !!s && s.starts.some((t) => t >= s.mark); }"
)
#: Is the picker (its popover, or any option in it) rendered?
_PICKER_OPEN_JS = (
    "(sels) => sels.some((s) => { const e = document.querySelector(s);"
    " return !!e && e.getClientRects().length > 0; })"
)
#: The option list as one string, to see it hold still. Text and thumbnail per option.
_OPTIONS_SIG_JS = (
    "(sels) => [...document.querySelectorAll(sels[0])].map((o) => {"
    " const i = o.querySelector('img');"
    " return (o.textContent || '') + '|' + ((i && i.getAttribute('src')) || ''); }).join('\\n')"
)


async def _poll(
    page: Page, ready: Callable[[], Awaitable[bool]], *, budget_ms: int, what: str
) -> bool:
    """Wait until ``ready``, at most ``budget_ms``, then settle within what is left of it."""
    waited = 0
    while not await ready():
        if waited >= budget_ms:
            log.info("migrated.mention_wait_expired", what=what, waited_ms=waited)
            return False
        await page.wait_for_timeout(MENTION_POLL_MS)
        waited += MENTION_POLL_MS
    settle = min(MENTION_SETTLE_MS, budget_ms - waited)
    if settle > 0:
        await page.wait_for_timeout(settle)
    log.debug("migrated.mention_wait_met", what=what, waited_ms=waited)
    return True


async def _await_search_settled(page: Page) -> bool:
    """The search for the whole query has answered and the options hold still, or the cap."""
    waited = 0
    stable = 0
    last: Any = None
    while waited < MENTION_SEARCH_MS:
        if await page.evaluate(_SEARCH_ANSWERED_JS):
            sig = await page.evaluate(_OPTIONS_SIG_JS, [PICKER_OPTION])
            stable = stable + 1 if sig == last else 0
            if stable >= SEARCH_STABLE_POLLS:
                log.debug("migrated.mention_wait_met", what="search", waited_ms=waited)
                return True
            last = sig
        await page.wait_for_timeout(MENTION_POLL_MS)
        waited += MENTION_POLL_MS
    log.info("migrated.mention_wait_expired", what="search", waited_ms=waited)
    return False


async def type_mention_query(page: Page, query: str, *, delay: int) -> None:
    """Type ``@`` and then *query*, waiting for the picker and then for its search.

    Real keystrokes on both (see ``_mention_by_name`` for why never ``insert_text``).
    """

    async def picker_open() -> bool:
        return bool(await page.evaluate(_PICKER_OPEN_JS, [PICKER, PICKER_OPTION]))

    await page.evaluate(_SEARCH_WATCH_JS)
    await page.keyboard.type("@", delay=100)
    await _poll(page, picker_open, budget_ms=MENTION_PICKER_OPEN_MS, what="picker")
    await page.keyboard.type(query, delay=delay)
    await page.evaluate(_SEARCH_MARK_JS)
    await _await_search_settled(page)


async def await_chips(
    page: Page,
    read_chips: Callable[[Page], Awaitable[list[dict[str, str]]]],
    expect: int,
) -> None:
    """After Enter: wait until the prompt holds ``expect`` chips, at most the old sleep."""

    async def landed() -> bool:
        return len(await read_chips(page)) >= expect

    await _poll(page, landed, budget_ms=MENTION_COMMIT_MS, what="chip")
