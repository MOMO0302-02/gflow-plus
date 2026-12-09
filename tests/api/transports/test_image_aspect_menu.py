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


# --- the 14 ratios of the 2026-12 menu ---------------------------------------------------

#: ``ogiZ0b`` ``entry[4]`` per ratio, route-aborted from Flow's own submit on 2026-12-05
#: (scripts/dev/spike_image_aspect_wire.py); every capture carried model ``BELUGA``.
_MEASURED_WIRE = {
    "1:1": 1, "9:16": 2, "16:9": 3, "3:4": 4, "4:3": 5, "2:3": 6, "3:2": 7,
    "4:5": 8, "5:4": 9, "21:9": 10, "1:4": 11, "4:1": 12, "1:8": 13, "8:1": 14,
}  # fmt: skip
_CLASSIC = {"1:1", "9:16", "16:9", "3:4", "4:3"}


def test_every_menu_ratio_is_accepted_and_maps_to_its_measured_wire_int() -> None:
    from gflow_cli.api.image import aspect_choices
    from gflow_cli.api.transports.frame_builder import _ASPECT_WIRE  # noqa: PLC2701

    assert set(aspect_choices()) == set(_MEASURED_WIRE)
    for ratio, wire in _MEASURED_WIRE.items():
        aspect = ImageAspect.from_cli(ratio)
        assert _ASPECT_WIRE[aspect] == wire, ratio
        assert _mc_common.IMAGE_ASPECT_MENU_RATIO[aspect] == ratio


def test_menu_only_ratios_are_exactly_the_nine_new_ones() -> None:
    from gflow_cli.api.image import MENU_ONLY_ASPECTS

    assert {r for r in _MEASURED_WIRE if ImageAspect.from_cli(r) in MENU_ONLY_ASPECTS} == (
        set(_MEASURED_WIRE) - _CLASSIC
    )


@pytest.mark.parametrize("model", [ImageModel.GEM_PIX_2, ImageModel.HARBOR_SEAL])
def test_a_menu_only_ratio_with_another_model_is_refused_up_front(model: ImageModel) -> None:
    from gflow_cli.api.image import GenerateImageRequest

    with pytest.raises(
        ValueError, match=r"21:9 aspect ratio runs on Nano Banana 3 or Nano Banana 2\.1 only"
    ):
        GenerateImageRequest(prompt="x", aspect=ImageAspect.from_cli("21:9"), model=model)
    GenerateImageRequest(
        prompt="x", aspect=ImageAspect.from_cli("21:9"), model=ImageModel.BELUGA_THINKING_MED
    )
    GenerateImageRequest(prompt="x", aspect=ImageAspect.from_cli("21:9"), model=ImageModel.NARWHAL)


def _settings_composer() -> tuple[MigratedComposer, list[str]]:
    calls: list[str] = []
    composer = MigratedComposer()

    async def record(name: str, *_: Any, **kw: Any) -> None:
        calls.append(f"{name}:{kw.get('axis', '')}")

    composer._open_pane = AsyncMock(return_value=MagicMock())  # type: ignore[method-assign]  # noqa: SLF001
    composer._close_pane = AsyncMock()  # type: ignore[method-assign]  # noqa: SLF001
    composer._select = lambda *a, **kw: record("select", *a, **kw)  # type: ignore[method-assign]  # noqa: SLF001
    composer._select_image_aspect = lambda *a, **kw: record("aspect", *a, **kw)  # type: ignore[method-assign]  # noqa: SLF001
    composer._select_image_model = lambda *a, **kw: record("model", *a, **kw)  # type: ignore[method-assign]  # noqa: SLF001
    return composer, calls


@pytest.mark.asyncio
async def test_the_aspect_is_bound_before_the_model() -> None:
    from gflow_cli.api.image import GenerateImageRequest

    composer, calls = _settings_composer()
    await composer.apply_image_settings(MagicMock(), GenerateImageRequest(prompt="x"))
    assert calls == ["select:mode", "aspect:", "model:", "select:count"]


@pytest.mark.asyncio
async def test_a_menu_only_ratio_never_touches_the_hidden_model_picker() -> None:
    from gflow_cli.api.image import GenerateImageRequest

    composer, calls = _settings_composer()
    composer._model_picker_visible = AsyncMock(return_value=False)  # type: ignore[method-assign]  # noqa: SLF001
    request = GenerateImageRequest(prompt="x", aspect=ImageAspect.from_cli("8:1"))
    await composer.apply_image_settings(MagicMock(), request)
    assert calls == ["select:mode", "aspect:", "select:count"]


@pytest.mark.asyncio
@pytest.mark.parametrize("model", [ImageModel.BELUGA_THINKING_MED, ImageModel.NARWHAL])
async def test_a_menu_only_ratio_selects_model_when_picker_is_visible(model: ImageModel) -> None:
    """2026-12-09 live Flow keeps the model picker visible on 21:9 for NB3 and NB2.1."""
    from gflow_cli.api.image import GenerateImageRequest

    composer, calls = _settings_composer()
    composer._model_picker_visible = AsyncMock(return_value=True)  # type: ignore[method-assign]  # noqa: SLF001
    request = GenerateImageRequest(prompt="x", aspect=ImageAspect.from_cli("21:9"), model=model)
    await composer.apply_image_settings(MagicMock(), request)
    assert calls == ["select:mode", "aspect:", "model:", "select:count"]


@pytest.mark.asyncio
async def test_a_menu_only_ratio_on_a_legacy_pane_is_refused() -> None:
    from gflow_cli.errors import ConfigurationError

    page, pane, _, _ = _aspect_page([], present=False)
    with pytest.raises(ConfigurationError, match="five-ratio image pane"):
        await MigratedComposer()._select_image_aspect(  # noqa: SLF001
            page, pane, ImageAspect.from_cli("4:5")
        )


def test_routes_that_never_offered_the_menu_refuse_its_ratios() -> None:
    from gflow_cli.api.image import GenerateImageRequest, _build_batch_generate_images_body  # noqa: PLC2701
    from gflow_cli.api.transports.agent_only_composer import unported_image
    from gflow_cli.errors import ConfigurationError

    request = GenerateImageRequest(prompt="x", aspect=ImageAspect.from_cli("3:2"))
    assert unported_image(request) == f"the {request.aspect.value} aspect ratio"
    with pytest.raises(ConfigurationError, match="3:2 aspect ratio exists only"):
        _build_batch_generate_images_body(
            request, project_id="p", batch_id="b", seed=1, session_id="s"
        )
