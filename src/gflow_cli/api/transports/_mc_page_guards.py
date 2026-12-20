"""Page-life guards for Flow's late overlays: promo, changelog, and home tour."""

# pyright: reportPrivateUsage=false
from __future__ import annotations

import contextlib
import inspect
import unicodedata
import weakref
from typing import TYPE_CHECKING, Any, cast

import structlog

from gflow_cli.errors import UiSelectorDriftError

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from playwright.async_api import Page

log = structlog.get_logger(__name__)

#: Read a ProseMirror prompt box's own text without touching attached mention/media chips.
#: Queries live DOM so ancestor-scoped chip selectors stay intact and preserves block/`<br>`
#: newlines (#1939/#1958).
PROMPT_TEXT_JS = r"""([sel, chips]) => {
  const box = document.querySelector(sel);
  if (!box) return { found: false, text: null };
  const skip = chips ? new Set(box.querySelectorAll(chips)) : null;
  const blocks = new Set([
    "P", "DIV", "LI", "BLOCKQUOTE", "PRE", "H1", "H2", "H3", "H4", "H5", "H6",
  ]);
  const lines = [];
  let cur = "";
  const flush = () => { if (cur !== "") { lines.push(cur); cur = ""; } };
  const walk = (node) => {
    if (skip && skip.has(node)) return;
    if (node.nodeType === 3) { cur += node.nodeValue || ""; return; }
    if (node.nodeType !== 1) return;
    if (node.tagName === "BR") { lines.push(cur); cur = ""; return; }
    const isBlock = blocks.has(node.tagName);
    if (isBlock) flush();
    for (const child of node.childNodes) walk(child);
    if (isBlock) flush();
  };
  for (const child of box.childNodes) walk(child);
  flush();
  return { found: true, text: lines.join("\n") };
}"""

#: The close control of Flow's bonus-credit promo, which renders over the projects page
#: after it settles (#1557). Never its claim or no-thanks buttons: either answers for
#: the account.
PROMO_DIALOG_CLOSE = "flow-g1-promo-dialog button.close-button"
#: Primary dismiss action on Flow's "What's new" / "A more powerful Flow" changelog modal
#: (``mat-dialog-container#changelog-dialog``), which renders two buttons and no close
#: icon (#1933). The secondary link opens changelogs and leaves the project, so the
#: structural anchor is CDK's initial-focus button, never text or position.
CHANGELOG_DISMISS = "#changelog-dialog button[cdkfocusinitial]"
#: Structural fallback for changelog dialogs built with a changelog link and a dismiss button.
CHANGELOG_LINK_DISMISS = "[role='dialog']:has(a[href*='changelog']) button"
#: The Skip button of flow.google.com's home walkthrough card (2026-12-16): transparent
#: style button rather than tonal Next (``flow-button-secondary``), never matched by text.
HOME_WALKTHROUGH_SKIP = (
    "flow-home-walkthrough-card .walkthrough-actions button.flow-button-transparent"
)
#: LocalStorage key Flow sets when the home walkthrough is completed/skipped.
HOME_WALKTHROUGH_SEEN_KEY = "flow-home-walkthrough-seen"
_MARK_WALKTHROUGH_SEEN_JS = (
    "if (location.hostname === 'flow.google.com') "
    f"localStorage.setItem('{HOME_WALKTHROUGH_SEEN_KEY}', 'true');"
)

#: Guarded selectors recorded per page so repeated editor checks register once (#1641).
_PROMO_GUARDED: weakref.WeakKeyDictionary[Any, set[str]] = weakref.WeakKeyDictionary()
#: Pages carrying the home-walkthrough init script.
_WALKTHROUGH_MARKED: weakref.WeakSet[Any] = weakref.WeakSet()


async def _click_overlay(
    target: Any,
    *,
    ok_event: str,
    fail_event: str,
    issue_ref: str,
) -> bool:
    try:
        await target.click(timeout=3000)
        log.info(ok_event, issue_ref=issue_ref)
    except Exception as e:  # noqa: BLE001 - best-effort; blocked click reports the occluder
        log.warning(fail_event, error=str(e)[:200], issue_ref=issue_ref)
        return False
    return True


async def _close_promo(close: Any) -> bool:
    return await _click_overlay(
        close,
        ok_event="migrated.promo_dismissed",
        fail_event="migrated.promo_not_dismissed",
        issue_ref="#1557",
    )


async def _dismiss_changelog(dismiss: Any) -> bool:
    return await _click_overlay(
        dismiss,
        ok_event="migrated.changelog_dismissed",
        fail_event="migrated.changelog_not_dismissed",
        issue_ref="#1933",
    )


async def _skip_walkthrough(skip: Any) -> bool:
    return await _click_overlay(
        skip,
        ok_event="migrated.walkthrough_skipped",
        fail_event="migrated.walkthrough_not_skipped",
        issue_ref="home-walkthrough",
    )


async def guard_promo(page: Page) -> None:
    """Install one-time Playwright locator handlers for late promo/changelog/tour dialogs."""
    if not callable(getattr(page, "add_locator_handler", None)) or not callable(
        getattr(page, "locator", None)
    ):
        return
    try:
        installed = _PROMO_GUARDED.setdefault(page, set())
    except TypeError:
        installed: set[str] = set()

    for selector, handler in (
        (PROMO_DIALOG_CLOSE, _close_promo),
        (CHANGELOG_DISMISS, _dismiss_changelog),
        (HOME_WALKTHROUGH_SKIP, _skip_walkthrough),
        (CHANGELOG_LINK_DISMISS, _dismiss_changelog),
    ):
        if selector in installed:
            continue
        try:
            await page.add_locator_handler(
                page.locator(selector).first,
                handler,
                no_wait_after=True,
            )
        except Exception as e:  # noqa: BLE001 - best-effort; never fail the run here
            log.warning("migrated.promo_guard_failed", error=str(e)[:200], issue_ref="#1641")
            continue
        installed.add(selector)


async def mark_home_walkthrough_seen(page: Page) -> None:
    """Record ``flow-home-walkthrough-seen`` before loading ``flow.google.com``."""
    if not callable(getattr(page, "add_init_script", None)):
        return
    try:
        if page in _WALKTHROUGH_MARKED:
            return
    except TypeError:
        pass
    try:
        await page.add_init_script(_MARK_WALKTHROUGH_SEEN_JS)
    except Exception as e:  # noqa: BLE001 - best-effort; Skip guard still handles it
        log.warning("migrated.walkthrough_mark_failed", error=str(e)[:200])
        return
    with contextlib.suppress(TypeError):
        _WALKTHROUGH_MARKED.add(page)


async def dismiss_late_overlays(page: Page) -> bool:
    """Dismiss any visible changelog, promo, or walkthrough overlay now; return True if any."""
    if not callable(getattr(page, "locator", None)):
        return False
    dismissed = False
    for selector, dismiss in (
        (CHANGELOG_DISMISS, _dismiss_changelog),
        (PROMO_DIALOG_CLOSE, _close_promo),
        (HOME_WALKTHROUGH_SKIP, _skip_walkthrough),
        (CHANGELOG_LINK_DISMISS, _dismiss_changelog),
    ):
        try:
            loc = page.locator(selector).first
            count_fn = getattr(loc, "count", None)
            if inspect.iscoroutinefunction(count_fn) and not await count_fn():
                continue
            vis_fn = getattr(loc, "is_visible", None)
            if not (inspect.iscoroutinefunction(vis_fn) and await vis_fn()):
                continue
            if await dismiss(loc):
                wait_fn = getattr(loc, "wait_for", None)
                if inspect.iscoroutinefunction(wait_fn):
                    with contextlib.suppress(Exception):
                        await wait_fn(state="hidden", timeout=1500)
                dismissed = True
        except Exception as e:  # noqa: BLE001 - best-effort; click/gate still verifies state
            log.warning("migrated.overlay_dismiss_failed", selector=selector, error=str(e)[:200])
    return dismissed


async def _read_prompt_state(
    page: Page, selector: str, *, chip_selectors: str = ""
) -> tuple[str, str | None]:
    """Return ``("ok", text)``, ``("missing", None)``, or ``("unavailable", None)``."""
    evaluate: Any = getattr(page, "evaluate", None)
    if not callable(evaluate):
        return "unavailable", None
    try:
        raw: Any = await cast("Any", evaluate)(PROMPT_TEXT_JS, [selector, chip_selectors])
    except TypeError:
        return "unavailable", None
    if isinstance(raw, dict) and "found" in raw:
        data = cast("dict[str, Any]", raw)
        if data["found"] is False:
            return "missing", None
        text: Any = data.get("text")
        if data["found"] is True and isinstance(text, str):
            return "ok", text
    return "unavailable", None


async def read_prompt_text(page: Page, selector: str, *, chip_selectors: str = "") -> str | None:
    """Return raw text held by *selector* (chips excluded), or ``None`` when unreadable."""
    state, text = await _read_prompt_state(page, selector, chip_selectors=chip_selectors)
    return text if state == "ok" else None


def normalize_prompt(text: str | None) -> str:
    """Collapse whitespace and drop invisible format characters (zero-width spaces, joiners)."""
    visible = "".join(c for c in (text or "") if unicodedata.category(c) != "Cf")
    return " ".join(visible.split())


def _prompt_drift(selector: str, state: str, held: str | None) -> UiSelectorDriftError:
    where = (
        "was not found in DOM" if state == "missing" else f"holds {normalize_prompt(held)[:80]!r}"
    )
    return UiSelectorDriftError(
        detail=(
            f"migrated host: prompt box ({selector}) {where} instead of "
            "the requested prompt (host=migrated)"
        ),
    )


async def insert_prompt_text(
    page: Page,
    prompt: str,
    *,
    selector: str,
    chip_selectors: str = "",
    caret_to_end_js: str | None = None,
    refocus: Callable[[], Awaitable[None]] | None = None,
    replace: bool = False,
) -> None:
    """Insert *prompt* and retype it once if a late overlay stole keyboard focus (#1939/#1958)."""
    before = await read_prompt_text(page, selector, chip_selectors=chip_selectors)
    expected = normalize_prompt(prompt if replace else f"{before or ''}{prompt}")
    await page.keyboard.insert_text(prompt)
    state, after = await _read_prompt_state(page, selector, chip_selectors=chip_selectors)
    if state == "unavailable" or (state == "ok" and normalize_prompt(after) == expected):
        return
    if state == "missing" or (not replace and normalize_prompt(after) != normalize_prompt(before)):
        raise _prompt_drift(selector, state, after)

    dismissed = await dismiss_late_overlays(page)
    if refocus is not None:
        await refocus()
    else:
        await page.locator(selector).first.click(timeout=5000)
    if replace:
        await page.keyboard.press("ControlOrMeta+a")
        await page.keyboard.press("Backspace")
    if caret_to_end_js is not None:
        await page.evaluate(caret_to_end_js, selector)
    await page.keyboard.insert_text(prompt)

    state, after = await _read_prompt_state(page, selector, chip_selectors=chip_selectors)
    if state == "unavailable" or (state == "ok" and normalize_prompt(after) == expected):
        log.info(
            "migrated.prompt_typing_recovered",
            selector=selector,
            overlay_dismissed=dismissed,
            issue_ref="#1939",
        )
        return
    raise _prompt_drift(selector, state, after)
