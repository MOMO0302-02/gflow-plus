"""Real-DOM tests for agent composer error-row watch (#2168 / CE-13)."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

import pytest
import pytest_asyncio

from gflow_cli.api.transports import _mc_error_watch
from gflow_cli.api.transports._mc_error_watch import watch_composer_error
from gflow_cli.errors import TransportTimeoutError

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from playwright.async_api import Browser, Page

_COMPOSER_WITH_ERROR = """
<!doctype html>
<html>
  <body>
    <flow-creative-agent-prompt-box>
      <div id="status">idle</div>
      <flow-agent-response-header>
        <span class="error-icon">error</span>
      </flow-agent-response-header>
    </flow-creative-agent-prompt-box>
  </body>
</html>
"""

_COMPOSER_CLEAN = """
<!doctype html>
<html>
  <body>
    <flow-creative-agent-prompt-box>
      <div id="status">idle</div>
      <flow-agent-response-header></flow-agent-response-header>
    </flow-creative-agent-prompt-box>
  </body>
</html>
"""


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def _browser() -> AsyncIterator[Browser]:
    """Use bundled headless Chromium, falling back to installed Chrome when cache is absent."""
    playwright_api = pytest.importorskip("playwright.async_api")
    try:
        async with playwright_api.async_playwright() as pw:
            try:
                browser = await pw.chromium.launch(headless=True)
            except Exception:
                try:
                    browser = await pw.chromium.launch(channel="chrome", headless=True)
                except Exception as exc:  # pragma: no cover — environment-dependent
                    pytest.skip(f"chromium unavailable: {type(exc).__name__}: {exc}")
            try:
                yield browser
            finally:
                await browser.close()
    except NotImplementedError as exc:  # pragma: no cover — no subprocess loop
        pytest.skip(f"playwright cannot start here: {exc}")


async def test_error_watch_catches_sub_poll_hide_and_reappear_on_same_node(
    page: Page, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CE-13: a <1 poll-interval hide+show cycle on a pre-existing .error-icon must fire."""
    monkeypatch.setattr(_mc_error_watch, "AGENT_COMPOSER_ERROR_POLL_S", 0.35)
    await page.set_content(_COMPOSER_WITH_ERROR)

    async with watch_composer_error(page, watch=True) as err_fut:
        await asyncio.sleep(0.05)
        await page.evaluate(
            """() => {
              const icon = document.querySelector('.error-icon');
              icon.style.display = 'none';
            }"""
        )
        await asyncio.sleep(0.05)
        await page.evaluate(
            """() => {
              const icon = document.querySelector('.error-icon');
              icon.style.display = '';
            }"""
        )
        result = await asyncio.wait_for(err_fut, timeout=1.5)

    assert isinstance(result, TransportTimeoutError)
    assert result.next_action == "reconcile"


async def test_error_watch_catches_sub_poll_remove_and_reinsert(
    page: Page, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CE-13: removing and re-inserting the header/error-icon before the first poll fires."""
    monkeypatch.setattr(_mc_error_watch, "AGENT_COMPOSER_ERROR_POLL_S", 0.35)
    await page.set_content(_COMPOSER_WITH_ERROR)

    async with watch_composer_error(page, watch=True) as err_fut:
        await asyncio.sleep(0.05)
        await page.evaluate(
            """() => {
              document.querySelector('flow-agent-response-header').remove();
            }"""
        )
        await asyncio.sleep(0.05)
        await page.evaluate(
            """() => {
              const box = document.querySelector('flow-creative-agent-prompt-box');
              const hdr = document.createElement('flow-agent-response-header');
              const icon = document.createElement('span');
              icon.className = 'error-icon';
              icon.textContent = 'error';
              hdr.appendChild(icon);
              box.appendChild(hdr);
            }"""
        )
        result = await asyncio.wait_for(err_fut, timeout=1.5)

    assert isinstance(result, TransportTimeoutError)
    assert result.next_action == "reconcile"


async def test_error_watch_catches_same_tick_node_replacement(
    page: Page, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CE-13: atomic DOM replacement (never 0 visible icons) triggers via node identity."""
    monkeypatch.setattr(_mc_error_watch, "AGENT_COMPOSER_ERROR_POLL_S", 0.15)
    await page.set_content(_COMPOSER_WITH_ERROR)

    async with watch_composer_error(page, watch=True) as err_fut:
        await page.evaluate(
            """() => {
              const oldIcon = document.querySelector('.error-icon');
              const nextIcon = document.createElement('span');
              nextIcon.className = 'error-icon';
              nextIcon.textContent = 'error';
              oldIcon.replaceWith(nextIcon);
            }"""
        )
        result = await asyncio.wait_for(err_fut, timeout=1.5)

    assert isinstance(result, TransportTimeoutError)
    assert result.next_action == "reconcile"


async def test_error_watch_ignores_untouched_previous_error_across_unrelated_mutations(
    page: Page, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Unrelated DOM mutations while the pre-click error icon stays visible must not fire."""
    monkeypatch.setattr(_mc_error_watch, "AGENT_COMPOSER_ERROR_POLL_S", 0.05)
    await page.set_content(_COMPOSER_WITH_ERROR)

    async with watch_composer_error(page, watch=True) as err_fut:
        for step in range(3):
            await page.evaluate(
                """n => {
                  const status = document.querySelector('#status');
                  status.setAttribute('data-step', String(n));
                  status.textContent = 'working ' + n;
                }""",
                step,
            )
            await asyncio.sleep(0.06)
        assert not err_fut.done()


async def test_error_watch_disarms_observer_and_supports_sequential_runs(
    page: Page, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Exiting the context disconnects the MutationObserver and clears window state."""
    monkeypatch.setattr(_mc_error_watch, "AGENT_COMPOSER_ERROR_POLL_S", 0.05)
    await page.set_content(_COMPOSER_CLEAN)

    async with watch_composer_error(page, watch=True) as err_fut:
        await asyncio.sleep(0.08)
        assert not err_fut.done()

    leaked = await page.evaluate(
        "() => [window.__gflowComposerErrorWatch, window.__gflowComposerErrorArmed]"
    )
    assert leaked == [None, None]

    async with watch_composer_error(page, watch=True) as err_fut:
        await page.evaluate(
            """() => {
              const hdr = document.querySelector('flow-agent-response-header');
              const icon = document.createElement('span');
              icon.className = 'error-icon';
              icon.textContent = 'error';
              hdr.appendChild(icon);
            }"""
        )
        result = await asyncio.wait_for(err_fut, timeout=1.5)

    assert isinstance(result, TransportTimeoutError)
    leaked_after = await page.evaluate(
        "() => [window.__gflowComposerErrorWatch, window.__gflowComposerErrorArmed]"
    )
    assert leaked_after == [None, None]


async def test_error_watch_fallback_survives_cleared_window_state(
    page: Page, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If window state is wiped mid-wait (e.g. full navigation), polling degrades cleanly."""
    monkeypatch.setattr(_mc_error_watch, "AGENT_COMPOSER_ERROR_POLL_S", 0.05)
    await page.set_content(_COMPOSER_CLEAN)

    async with watch_composer_error(page, watch=True) as err_fut:
        await page.evaluate(
            """() => {
              const w = window.__gflowComposerErrorWatch;
              if (w && w.observer) w.observer.disconnect();
              delete window.__gflowComposerErrorWatch;
              delete window.__gflowComposerErrorArmed;
            }"""
        )
        await asyncio.sleep(0.08)
        assert not err_fut.done()
        await page.evaluate(
            """() => {
              const hdr = document.querySelector('flow-agent-response-header');
              const icon = document.createElement('span');
              icon.className = 'error-icon';
              icon.textContent = 'error';
              hdr.appendChild(icon);
            }"""
        )
        result = await asyncio.wait_for(err_fut, timeout=1.5)

    assert isinstance(result, TransportTimeoutError)
