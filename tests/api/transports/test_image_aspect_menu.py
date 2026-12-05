"""2026-12-04/05 Flow rollout: the image settings pane grew an aspect-ratio MENU whose
``arrow_drop_down`` trigger renders before the model picker.

Taking "the first arrow_drop_down button" opened the aspect menu, the wait for the model
menu's ``[role='menuitem']`` timed out, and the raw Playwright timeout left every pooled
image job ``indeterminate`` although nothing was submitted
(``scripts/dev/spike_image_model_menu.py`` measured both pickers and both menus).
"""

from __future__ import annotations

from itertools import count
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from playwright.async_api import TimeoutError as PlaywrightTimeoutError

from gflow_cli.api.image import Aspect as ImageAspect
from gflow_cli.api.image import Model as ImageModel
from gflow_cli.api.transports import _mc_common, _mc_settings_pane
from gflow_cli.api.transports.migrated_composer import MigratedComposer
from gflow_cli.errors import UiSelectorDriftError

_MENU = ["8:1 宽横幅", "16:9 宽屏", "9:16 故事", "3:4 纵向", "1:1 头像"]


def _aspect_page(trigger_texts: list[str], *, present: bool = True) -> tuple[Any, Any, Any, Any]:
    trigger = MagicMock()
    reads = iter(trigger_texts)
    last: list[str] = []

    async def text_content() -> str:
        # Each read advances; once the script is exhausted Flow keeps showing the last.
        last[:] = [next(reads, last[0] if last else "")]
        return last[0]

    trigger.text_content = text_content
    trigger.click = AsyncMock()
    trigger_loc = MagicMock()
    trigger_loc.count = AsyncMock(return_value=1 if present else 0)
    trigger_loc.first = trigger
    pane = MagicMock()
    pane.locator.return_value = trigger_loc

    items = MagicMock()
    items.first.wait_for = AsyncMock()
    items.all_text_contents = AsyncMock(return_value=_MENU)
    entry = MagicMock()
    entry.click = AsyncMock()
    items.nth.return_value = entry
    page = MagicMock()
    page.locator.return_value = items
    page.keyboard.press = AsyncMock()
    return page, pane, trigger, items


@pytest.mark.asyncio
async def test_the_model_picker_skips_the_aspect_menu_trigger() -> None:
    button = MagicMock()
    button.wait_for = AsyncMock()
    pane = MagicMock()
    pane.locator.return_value.filter.return_value.first = button
    assert await _mc_common._visible_model_picker(MagicMock(), pane, what="x") is button  # noqa: SLF001
    pane.locator.assert_called_once_with("button:not(.aspect-ratio-menu-trigger)")


@pytest.mark.asyncio
async def test_an_image_model_menu_that_never_opens_reports_nothing_charged() -> None:
    button = MagicMock()
    button.wait_for = AsyncMock()
    button.text_content = AsyncMock(return_value="🍌 Nano Banana Pro arrow_drop_down")
    button.click = AsyncMock()
    pane = MagicMock()
    pane.locator.return_value.filter.return_value.first = button
    page = MagicMock()
    page.locator.return_value.first.wait_for = AsyncMock(
        side_effect=PlaywrightTimeoutError("5000ms")
    )
    with pytest.raises(UiSelectorDriftError, match="image model menu") as ei:
        await MigratedComposer()._select_image_model(page, pane, ImageModel.NARWHAL)  # noqa: SLF001
    assert ei.value.charged == "no"


@pytest.mark.asyncio
async def test_the_aspect_menu_picks_the_entry_by_its_ratio_and_reads_it_back() -> None:
    page, pane, trigger, items = _aspect_page(["16:9arrow_drop_down", "9:16arrow_drop_down"])
    await MigratedComposer()._select_image_aspect(page, pane, ImageAspect.PORTRAIT)  # noqa: SLF001
    trigger.click.assert_awaited_once()
    items.nth.assert_called_once_with(_MENU.index("9:16 故事"))


@pytest.mark.asyncio
async def test_an_already_bound_aspect_never_opens_the_menu() -> None:
    page, pane, trigger, _ = _aspect_page(["1:1arrow_drop_down"])
    await MigratedComposer()._select_image_aspect(page, pane, ImageAspect.SQUARE)  # noqa: SLF001
    trigger.click.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_legacy_pane_still_binds_the_aspect_radio() -> None:
    page, pane, _, _ = _aspect_page([], present=False)
    composer = MigratedComposer()
    composer._select = AsyncMock()  # type: ignore[method-assign]  # noqa: SLF001
    await composer._select_image_aspect(page, pane, ImageAspect.PORTRAIT)  # noqa: SLF001
    composer._select.assert_awaited_once_with(page, pane, axis="aspect", lig="crop_9_16")  # noqa: SLF001


@pytest.mark.asyncio
async def test_an_aspect_that_never_reads_back_is_refused_uncharged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ticks = count(step=1.0)
    monkeypatch.setattr(_mc_settings_pane, "time", SimpleNamespace(monotonic=lambda: next(ticks)))
    monkeypatch.setattr(_mc_settings_pane, "asyncio", SimpleNamespace(sleep=AsyncMock()))
    page, pane, _, _ = _aspect_page(["16:9arrow_drop_down"] * 20)
    with pytest.raises(UiSelectorDriftError, match="reads '16:9'") as ei:
        await MigratedComposer()._select_image_aspect(page, pane, ImageAspect.PORTRAIT)  # noqa: SLF001
    assert ei.value.charged == "no"
