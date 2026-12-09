"""Comprehensive tests for Nano Banana 3 (BELUGA_THINKING_MED) and native 1K/2K resolution."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch
from urllib.parse import parse_qs

import httpx
import pytest
from click.testing import CliRunner
from playwright.async_api import Page

from gflow_cli.api import flow_wire
from gflow_cli.api.image import (
    MAX_IMAGE_REFERENCES,
    MENU_ONLY_ASPECTS,
    Aspect,
    GenerateImageRequest,
    ImageRef,
    ImageResolution,
    Model,
    ThinkingLevel,
    _build_batch_generate_images_body,
    reference_cap_for,
)
from gflow_cli.api.transports._mc_settings_pane import SettingsPaneMixin
from gflow_cli.api.transports._ui_image import _resolve_labs_ui_mode
from gflow_cli.api.transports.agent_only_composer import unported_image
from gflow_cli.api.transports.direct_http import DirectHttpTransport, direct_can_serve
from gflow_cli.api.transports.frame_builder import build_ogiz0b_body
from gflow_cli.errors import ConfigurationError, QueueSchemaError, UiSelectorDriftError
from gflow_cli.image_batch import parse_json_manifest
from gflow_cli.plus.pool.executor import validate_payload
from gflow_cli.plus.pool.workflows import _extract_image_payload  # pyright: ignore[reportPrivateUsage]
from gflow_cli.worker.codec import build_image_request, decode_payload, encode_payload
from tests.api.transports.test_migrated_images import image_payload

_FOUR_GROUP_PANE_HTML = """<!doctype html><html><body>
<div class="cdk-overlay-pane">
  <flow-prompt-box-settings>
    <div class="settings-content">
      <mat-button-toggle-group role="radiogroup">
        <mat-button-toggle>
          <button role="radio" aria-checked="true"><mat-icon>image</mat-icon>图片</button>
        </mat-button-toggle>
        <mat-button-toggle>
          <button role="radio" aria-checked="false"><mat-icon>videocam</mat-icon>视频</button>
        </mat-button-toggle>
      </mat-button-toggle-group>
      <button class="aspect-ratio-menu-trigger" aria-haspopup="menu">
        21:9<mat-icon>arrow_drop_down</mat-icon>
      </button>
      __MODEL_PICKER__
      __RES_GROUP__
      __THINK_GROUP__
      <mat-button-toggle-group role="radiogroup">
        <mat-button-toggle><button role="radio" aria-checked="true">x1</button></mat-button-toggle>
        <mat-button-toggle><button role="radio" aria-checked="false">x2</button></mat-button-toggle>
        <mat-button-toggle><button role="radio" aria-checked="false">x3</button></mat-button-toggle>
        <mat-button-toggle><button role="radio" aria-checked="false">x4</button></mat-button-toggle>
      </mat-button-toggle-group>
    </div>
  </flow-prompt-box-settings>
</div>
<div class="cdk-overlay-pane model-menu" style="display:none">
  <button role="menuitem">🍌 Nano Banana 3</button>
  <button role="menuitem">🍌 Nano Banana 2.1</button>
  <button role="menuitem">🍌 Nano Banana 2 Lite</button>
  <button role="menuitem">🍌 Nano Banana Pro 将于 12月22日停用</button>
</div>
<script>
document.querySelectorAll('mat-button-toggle-group').forEach(g => {
  const btns = [...g.querySelectorAll('button[role="radio"]')];
  btns.forEach(b => b.addEventListener('click', () => {
    btns.forEach(o => o.setAttribute('aria-checked', String(o === b)));
  }));
});
const picker = document.getElementById('model-picker');
const menu = document.querySelector('.model-menu');
if (picker && menu) {
  picker.addEventListener('click', () => { menu.style.display = 'block'; });
  menu.querySelectorAll('[role="menuitem"]').forEach(item => {
    item.addEventListener('click', () => {
      picker.innerHTML = item.textContent + '<mat-icon>arrow_drop_down</mat-icon>';
      menu.style.display = 'none';
    });
  });
}
</script>
</body></html>"""


def _group_html(labels: list[str], checked: int = 0) -> str:
    items = "".join(
        f'<mat-button-toggle><button role="radio" aria-checked="{str(i == checked).lower()}">'
        f"{lbl}</button></mat-button-toggle>"
        for i, lbl in enumerate(labels)
    )
    return f'<mat-button-toggle-group role="radiogroup">{items}</mat-button-toggle-group>'


def _build_pane_html(
    *,
    current_model: str = "🍌 Nano Banana 2.1",
    picker_visible: bool = True,
    res_group: str | None = None,
    think_group: str | None = None,
) -> str:
    style = "" if picker_visible else ' style="display:none"'
    picker = (
        f'<button id="model-picker" aria-haspopup="menu"{style}>'
        f"{current_model}<mat-icon>arrow_drop_down</mat-icon></button>"
    )
    res_html = _group_html(["1K", "2K"], checked=0) if res_group is None else res_group
    think_html = (
        _group_html(["Low", "Medium", "High"], checked=1) if think_group is None else think_group
    )
    return (
        _FOUR_GROUP_PANE_HTML.replace("__MODEL_PICKER__", picker)
        .replace("__RES_GROUP__", res_html)
        .replace("__THINK_GROUP__", think_html)
    )


def _decode_ogiz0b(body: str) -> list[Any]:
    form = parse_qs(body)
    outer = json.loads(form["f.req"][0])
    rpcid, inner_json, _, _ = outer[0][0]
    assert rpcid == "ogiZ0b"
    return json.loads(inner_json)


# --- Domain & Validation ---------------------------------------------------


@pytest.mark.parametrize(
    "alias",
    [
        "beluga_thinking_med",
        "beluga-thinking-med",
        "BELUGA_THINKING_MED",
        "nano3",
        "nb3",
        "nano-3",
        "nano_3",
        "nano-banana-3",
        "nano_banana_3",
        "nanobanana3",
        "paper_volcano",
        "paper-volcano",
        "  NANO3  ",
    ],
)
def test_nb3_aliases_resolve_to_beluga_thinking_med(alias: str) -> None:
    assert Model.from_cli(alias) is Model.BELUGA_THINKING_MED


def test_nb2_aliases_still_resolve_to_narwhal() -> None:
    for alias in ("nano2", "nb2", "nb2.1", "nano2.1"):
        assert Model.from_cli(alias) is Model.NARWHAL


def test_nb3_is_default_with_14_ref_cap_and_all_aspects() -> None:
    assert Model.from_cli(None) is Model.BELUGA_THINKING_MED
    assert MAX_IMAGE_REFERENCES == 14
    assert reference_cap_for(Model.BELUGA_THINKING_MED) == 14
    assert reference_cap_for(Model.NARWHAL) == 10

    req_default = GenerateImageRequest(prompt="a fox")
    assert req_default.model is Model.BELUGA_THINKING_MED
    assert req_default.resolution is None

    refs_14 = tuple(ImageRef(f"ref-{i}") for i in range(14))
    assert len(GenerateImageRequest(prompt="ok", refs=refs_14).refs) == 14
    with pytest.raises(ValueError, match="at most 14"):
        GenerateImageRequest(prompt="too many", refs=refs_14 + (ImageRef("ref-14"),))

    for aspect in MENU_ONLY_ASPECTS:
        GenerateImageRequest(prompt="ok", aspect=aspect, model=Model.BELUGA_THINKING_MED)
        GenerateImageRequest(prompt="ok", aspect=aspect, model=Model.NARWHAL)
        for refused in (Model.GEM_PIX_2, Model.HARBOR_SEAL, Model.IMAGEN_3_5):
            with pytest.raises(ValueError, match="nano3 or --model nano2"):
                GenerateImageRequest(prompt="no", aspect=aspect, model=refused)


def test_image_resolution_parsing_wire_values_and_guards() -> None:
    assert ImageResolution.from_cli(None) is None
    assert ImageResolution.from_cli("1k") is ImageResolution.RES_1K
    assert ImageResolution.from_cli(" 2K ") is ImageResolution.RES_2K
    assert ImageResolution.RES_1K.wire_value() == 1
    assert ImageResolution.RES_2K.wire_value() == 2
    assert ThinkingLevel.LOW.wire_value() == 2
    assert ThinkingLevel.MEDIUM.wire_value() == 3
    assert ThinkingLevel.HIGH.wire_value() == 4

    with pytest.raises(ValueError, match="Unknown image resolution"):
        ImageResolution.from_cli("4k")

    req_2k = GenerateImageRequest(
        prompt="a fox", model=Model.BELUGA_THINKING_MED, resolution=ImageResolution.RES_2K
    )
    assert req_2k.resolution is ImageResolution.RES_2K

    with pytest.raises(ValueError, match="Nano Banana 3"):
        GenerateImageRequest(prompt="a fox", model=Model.NARWHAL, resolution=ImageResolution.RES_2K)

    with pytest.raises(ConfigurationError, match="labs batchGenerateImages") as labs_exc:
        _build_batch_generate_images_body(
            req_2k, project_id="p", batch_id="b", seed=1, session_id="s"
        )
    assert labs_exc.value.charged == "no"

    with pytest.raises(ConfigurationError, match="only supported on migrated") as ui_exc:
        _resolve_labs_ui_mode(req_2k)
    assert ui_exc.value.charged == "no"

    assert unported_image(req_2k) == "an explicit resolution"


# --- Settings Pane (Playwright DOM) ---------------------------------------


@pytest.mark.asyncio
async def test_settings_pane_selects_nb3_2k_and_thinking_with_four_radiogroups(page: Page) -> None:
    await page.set_content(_build_pane_html(current_model="🍌 Nano Banana 2.1"))
    pane = page.locator(".cdk-overlay-pane").first
    mixin = SettingsPaneMixin()

    # Select NB3 in model menu.
    await mixin._select_image_model(page, pane, Model.BELUGA_THINKING_MED)  # pyright: ignore[reportPrivateUsage]
    assert "Nano Banana 3" in (await page.locator("#model-picker").inner_text())

    # Select 2K resolution and read back aria-checked.
    await mixin._select_image_resolution(page, pane, ImageResolution.RES_2K)  # pyright: ignore[reportPrivateUsage]
    res_radios = pane.locator('[role="radiogroup"]').nth(1).locator('button[role="radio"]')
    assert await res_radios.nth(1).get_attribute("aria-checked") == "true"
    assert await res_radios.nth(0).get_attribute("aria-checked") == "false"

    # Re-selecting 2K short-circuits cleanly.
    await mixin._select_image_resolution(page, pane, ImageResolution.RES_2K)  # pyright: ignore[reportPrivateUsage]
    assert await res_radios.nth(1).get_attribute("aria-checked") == "true"

    # Thinking-level group ignores "1K2K" and "x1..x4" (zero ambiguity with 4 radiogroups).
    await mixin._select_image_thinking_level(page, pane, ThinkingLevel.HIGH)  # pyright: ignore[reportPrivateUsage]
    think_radios = pane.locator('[role="radiogroup"]').nth(2).locator('button[role="radio"]')
    assert await think_radios.nth(2).get_attribute("aria-checked") == "true"
    # Verify 1K/2K toggle was NOT touched by thinking level selection.
    assert await res_radios.nth(1).get_attribute("aria-checked") == "true"


@pytest.mark.asyncio
async def test_settings_pane_resolution_missing_and_ambiguous(page: Page) -> None:
    mixin = SettingsPaneMixin()
    await page.set_content(_build_pane_html(res_group=""))
    pane = page.locator(".cdk-overlay-pane").first
    with pytest.raises(ConfigurationError, match="no 1K/2K image resolution control") as exc:
        await mixin._select_image_resolution(page, pane, ImageResolution.RES_2K)  # pyright: ignore[reportPrivateUsage]
    assert exc.value.charged == "no"

    dup = _group_html(["1K", "2K"], checked=0) * 2
    await page.set_content(_build_pane_html(res_group=dup))
    pane = page.locator(".cdk-overlay-pane").first
    with pytest.raises(UiSelectorDriftError, match="ambiguous 1K/2K") as drift:
        await mixin._select_image_resolution(page, pane, ImageResolution.RES_2K)  # pyright: ignore[reportPrivateUsage]
    assert drift.value.charged == "no"


@pytest.mark.asyncio
async def test_settings_pane_awaits_delayed_nb3_model_switch_and_1k_2k_render(
    page: Page,
) -> None:
    """M4 regression: switching Nano Banana Pro (2 radiogroups) -> Nano Banana 3 (4 radiogroups)
    asynchronously must wait for menu dismissal / model bind AND poll for 1K/2K radiogroup."""
    delayed_html = """<!doctype html><html><body>
<div class="cdk-overlay-pane">
  <flow-prompt-box-settings>
    <div class="settings-content">
      <mat-button-toggle-group role="radiogroup">
        <mat-button-toggle>
          <button role="radio" aria-checked="true"><mat-icon>image</mat-icon>图片</button>
        </mat-button-toggle>
        <mat-button-toggle>
          <button role="radio" aria-checked="false"><mat-icon>videocam</mat-icon>视频</button>
        </mat-button-toggle>
      </mat-button-toggle-group>
      <button class="aspect-ratio-menu-trigger" aria-haspopup="menu">
        16:9<mat-icon>arrow_drop_down</mat-icon>
      </button>
      <button id="model-picker" aria-haspopup="menu">
        🍌 Nano Banana Pro<mat-icon>arrow_drop_down</mat-icon>
      </button>
      <div id="dynamic-slot"></div>
      <mat-button-toggle-group role="radiogroup">
        <mat-button-toggle><button role="radio" aria-checked="true">x1</button></mat-button-toggle>
        <mat-button-toggle><button role="radio" aria-checked="false">x2</button></mat-button-toggle>
      </mat-button-toggle-group>
    </div>
  </flow-prompt-box-settings>
</div>
<div class="cdk-overlay-pane model-menu" style="display:none">
  <button role="menuitem">🍌 Nano Banana 3</button>
  <button role="menuitem">🍌 Nano Banana Pro</button>
</div>
<script>
const picker = document.getElementById('model-picker');
const menu = document.querySelector('.model-menu');
const slot = document.getElementById('dynamic-slot');
picker.addEventListener('click', () => { menu.style.display = 'block'; });
menu.querySelectorAll('[role="menuitem"]').forEach(item => {
  item.addEventListener('click', () => {
    const label = item.textContent;
    setTimeout(() => {
      menu.style.display = 'none';
      picker.innerHTML = label + '<mat-icon>arrow_drop_down</mat-icon>';
    }, 150);
    if (label.includes('Nano Banana 3')) {
      setTimeout(() => {
        slot.innerHTML = `
          <mat-button-toggle-group role="radiogroup" id="res-group">
            <mat-button-toggle>
              <button role="radio" aria-checked="true">1K</button>
            </mat-button-toggle>
            <mat-button-toggle>
              <button role="radio" aria-checked="false">2K</button>
            </mat-button-toggle>
          </mat-button-toggle-group>
          <mat-button-toggle-group role="radiogroup">
            <mat-button-toggle>
              <button role="radio" aria-checked="true">Low</button>
            </mat-button-toggle>
            <mat-button-toggle>
              <button role="radio" aria-checked="false">High</button>
            </mat-button-toggle>
          </mat-button-toggle-group>`;
        slot.querySelectorAll('mat-button-toggle-group').forEach(g => {
          const btns = [...g.querySelectorAll('button[role="radio"]')];
          btns.forEach(b => b.addEventListener('click', () => {
            btns.forEach(o => o.setAttribute('aria-checked', String(o === b)));
          }));
        });
      }, 450);
    }
  });
});
</script>
</body></html>"""
    await page.set_content(delayed_html)
    pane = page.locator(".cdk-overlay-pane").first
    mixin = SettingsPaneMixin()

    # Starts with only 2 radiogroups; selecting NB3 waits for menu hide & picker update,
    # then _select_image_resolution polls until the delayed 1K/2K radiogroup mounts.
    await mixin._select_image_model(page, pane, Model.BELUGA_THINKING_MED)  # pyright: ignore[reportPrivateUsage]
    assert "Nano Banana 3" in (await page.locator("#model-picker").inner_text())
    assert not await page.locator(".model-menu").is_visible()

    await mixin._select_image_resolution(page, pane, ImageResolution.RES_2K)  # pyright: ignore[reportPrivateUsage]
    res_radios = page.locator("#res-group button[role='radio']")
    assert await res_radios.nth(1).get_attribute("aria-checked") == "true"
    assert await res_radios.nth(0).get_attribute("aria-checked") == "false"


@pytest.mark.asyncio
async def test_settings_pane_21_9_picker_visibility_check(page: Page) -> None:
    mixin = SettingsPaneMixin()

    # Live 2026-12-09 DOM: picker visible on 21:9 -> _model_picker_visible is True.
    await page.set_content(_build_pane_html(picker_visible=True))
    pane = page.locator(".cdk-overlay-pane").first
    assert await mixin._model_picker_visible(page, pane) is True  # pyright: ignore[reportPrivateUsage]

    # Legacy DOM: picker hidden on 21:9 -> _model_picker_visible is False.
    await page.set_content(_build_pane_html(picker_visible=False))
    pane = page.locator(".cdk-overlay-pane").first
    assert await mixin._model_picker_visible(page, pane) is False  # pyright: ignore[reportPrivateUsage]


# --- Direct HTTP & Frame Builder ------------------------------------------


def test_frame_builder_nb3_18_slot_and_legacy_12_slot() -> None:
    # Legacy BELUGA (no thinking, no resolution, no request ids) -> exact 12-slot entry.
    legacy_body = build_ogiz0b_body(
        prompt="a fox",
        model="BELUGA",
        project_id="proj-1",
        recaptcha_token="tok-1",
        at_token="at-1",
        batch_id="BATCH-1",
        entry_seeds=(42,),
        aspect=Aspect.LANDSCAPE,
    )
    legacy_entry = _decode_ogiz0b(legacy_body)[1][0]
    assert len(legacy_entry) == 12
    assert legacy_entry[5] == "BELUGA"

    # BELUGA with explicit thinking level -> 15-slot entry (no entry[17]).
    beluga_think_body = build_ogiz0b_body(
        prompt="a fox",
        model="BELUGA",
        project_id="proj-1",
        recaptcha_token="tok-1",
        at_token="at-1",
        batch_id="BATCH-1",
        entry_seeds=(42,),
        thinking_level=ThinkingLevel.HIGH,
        entry_request_ids=(("REQ-1", "REQ-2"),),
    )
    beluga_think_entry = _decode_ogiz0b(beluga_think_body)[1][0]
    assert len(beluga_think_entry) == 15
    assert beluga_think_entry[12:15] == ["REQ-1", "REQ-2", 4]

    # NB3 with defaults (thinking=None -> 3, resolution=None -> 1) -> 18-slot entry.
    nb3_default_body = build_ogiz0b_body(
        prompt="a fox",
        model="BELUGA_THINKING_MED",
        project_id="proj-1",
        recaptcha_token="tok-1",
        at_token="at-1",
        batch_id="BATCH-1",
        entry_seeds=(42,),
        aspect=Aspect.LANDSCAPE_TWENTY_ONE_NINE,
        entry_request_ids=(("UUID-A", "UUID-B"),),
    )
    nb3_default_entry = _decode_ogiz0b(nb3_default_body)[1][0]
    assert len(nb3_default_entry) == 18
    assert nb3_default_entry[4] == 10
    assert nb3_default_entry[5] == "BELUGA_THINKING_MED"
    assert nb3_default_entry[12:] == ["UUID-A", "UUID-B", 3, None, None, 1]

    # NB3 with explicit thinking=low (2) and resolution=2k (2) -> 18-slot entry.
    nb3_2k_body = build_ogiz0b_body(
        prompt="a fox",
        model="BELUGA_THINKING_MED",
        project_id="proj-1",
        recaptcha_token="tok-1",
        at_token="at-1",
        batch_id="BATCH-1",
        entry_seeds=(11, 22),
        thinking_level=ThinkingLevel.LOW,
        resolution=ImageResolution.RES_2K,
        entry_request_ids=(("A1", "A2"), ("B1", "B2")),
    )
    nb3_entries = _decode_ogiz0b(nb3_2k_body)[1]
    assert len(nb3_entries) == 2
    assert nb3_entries[0][12:] == ["A1", "A2", 2, None, None, 2]
    assert nb3_entries[1][12:] == ["B1", "B2", 2, None, None, 2]

    with pytest.raises(ValueError, match="entry_request_ids"):
        build_ogiz0b_body(
            prompt="a fox",
            model="BELUGA_THINKING_MED",
            project_id="proj-1",
            recaptcha_token="tok-1",
            at_token="at-1",
            batch_id="BATCH-1",
            entry_seeds=(11, 22),
            entry_request_ids=(("ONLY-ONE", "PAIR"),),
        )


@pytest.mark.asyncio
async def test_direct_http_wires_nb3_thinking_resolution_and_request_ids(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    flow_wire.reset_state()
    monkeypatch.setattr(flow_wire, "getproxies", dict)
    monkeypatch.setattr(
        "gflow_cli.api.recaptcha.TokenMinter.mint", AsyncMock(return_value="mock_token")
    )

    captured_posts: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(
                200, text='<html>"SNlM0e":"at-x","FdrFJe":"sid","cfb2h":"boq_x"</html>'
            )
        captured_posts.append(request.content.decode("utf-8"))
        frame = json.dumps(
            [["wrb.fr", "ogiZ0b", json.dumps(image_payload()), None, None, None, "generic"]]
        )
        return httpx.Response(200, text=f")]}}'\n{frame}")

    page = MagicMock()
    page.url = "https://flow.google.com/project/proj-nb3"
    page.goto = AsyncMock()
    page.context = MagicMock()
    page.context.cookies = AsyncMock(
        return_value=[{"name": "SID", "value": "sid", "domain": ".google.com", "path": "/"}]
    )

    transport = DirectHttpTransport(http_transport=httpx.MockTransport(handler))
    transport._setup_done = True  # pyright: ignore[reportPrivateUsage]
    transport._profile_dir = tmp_path  # pyright: ignore[reportPrivateUsage]
    transport._page = page  # pyright: ignore[reportPrivateUsage]
    transport.park_deferred_page = AsyncMock()  # type: ignore[method-assign]

    req = GenerateImageRequest(
        prompt="a glowing paper volcano",
        aspect=Aspect.LANDSCAPE_TWENTY_ONE_NINE,
        model=Model.BELUGA_THINKING_MED,
        thinking_level=ThinkingLevel.HIGH,
        resolution=ImageResolution.RES_2K,
    )
    assert direct_can_serve(req) is True
    images = await transport.generate_images(project_id="proj-nb3", request=req)
    assert len(images) == 1
    assert images[0].transport == "direct_http"

    entry = _decode_ogiz0b(captured_posts[0])[1][0]
    assert len(entry) == 18
    assert entry[4] == 10
    assert entry[5] == "BELUGA_THINKING_MED"
    assert isinstance(entry[12], str) and entry[12] == entry[12].upper()
    assert isinstance(entry[13], str) and entry[13] == entry[13].upper()
    assert entry[14] == 4
    assert entry[17] == 2


# --- CLI, Manifest, Codec, MCP, Plus Pool Round-Trip ----------------------


def test_cli_and_manifest_nb3_and_resolution_validation(tmp_path: Path) -> None:
    from gflow_cli.cli import main

    runner = CliRunner()
    for cmd in (
        ["image", "t2i", "--help"],
        ["image", "i2i", "--help"],
        ["image", "generate", "--help"],
    ):
        res = runner.invoke(main, cmd)
        assert res.exit_code == 0, res.output
        assert "--resolution" in res.output
        assert "nano3" in res.output

    bad_t2i = runner.invoke(
        main, ["image", "t2i", "a fox", "--model", "nano2", "--resolution", "2k"]
    )
    assert bad_t2i.exit_code == 2
    assert "Nano Banana 3" in bad_t2i.output

    ref_img = tmp_path / "ref.png"
    ref_img.write_bytes(b"\x89PNG\r\n\x1a\n")
    bad_i2i = runner.invoke(
        main,
        ["image", "i2i", "a fox", "--ref", str(ref_img), "--model", "nano2", "--resolution", "2k"],
    )
    assert bad_i2i.exit_code == 2
    assert "Nano Banana 3" in bad_i2i.output

    items = parse_json_manifest([{"text": "a fox", "resolution": "2K"}])
    assert items[0].model == "nano3"
    assert items[0].resolution == "2k"
    with pytest.raises(ConfigurationError, match="Nano Banana 3"):
        parse_json_manifest([{"text": "a fox", "model": "nano2", "resolution": "2k"}])


def test_worker_codec_round_trip_for_nb3_resolution_and_thinking() -> None:
    decoded = decode_payload(
        "t2i",
        {"prompt": "a lantern", "model": "nano3", "resolution": "2K", "thinking_level": "HIGH"},
    )
    req = decoded.request
    assert isinstance(req, GenerateImageRequest)
    assert req.model is Model.BELUGA_THINKING_MED
    assert req.resolution is ImageResolution.RES_2K
    assert req.thinking_level is ThinkingLevel.HIGH

    encoded = encode_payload("t2i", decoded)
    assert encoded["resolution"] == "2K"
    assert encoded["thinking_level"] == "HIGH"

    default_req = build_image_request({"prompt": "a lantern"})
    assert default_req.model is Model.BELUGA_THINKING_MED
    assert default_req.resolution is None

    with pytest.raises(QueueSchemaError, match="Nano Banana 3"):
        decode_payload("t2i", {"prompt": "a lantern", "model": "nano2", "resolution": "2k"})


@pytest.mark.asyncio
async def test_mcp_and_plus_pool_round_trip_nb3_resolution_and_thinking() -> None:
    from gflow_cli.mcp import tools as mcp_tools
    from gflow_cli.plus import mcp_plus

    # Standard MCP gflow_generate_image validation & forwarding.
    bad_res = await mcp_tools.gflow_generate_image(prompt="lantern", resolution="4k")
    assert bad_res["status"] == "error"
    assert bad_res["error"]["title"] == "Invalid resolution"

    bad_combo = await mcp_tools.gflow_generate_image(
        prompt="lantern", model="nano2", resolution="2k"
    )
    assert bad_combo["status"] == "error"
    assert bad_combo["error"]["title"] == "Invalid resolution"

    captured: dict[str, Any] = {}

    async def fake_run(**kwargs: Any) -> dict[str, Any]:
        captured["payload"] = dict(kwargs["payload"])
        return {"status": "completed", "files": []}

    with (
        patch.object(mcp_tools._rate_limiter, "acquire", AsyncMock(return_value=True)),
        patch.object(mcp_tools, "_resolve_and_validate_profile", return_value="default"),
        patch.object(mcp_tools, "default_project", return_value=None),
        patch.object(mcp_tools, "_run_generation_task", side_effect=fake_run),
    ):
        ok = await mcp_tools.gflow_generate_image(
            prompt="lantern", resolution="2K", thinking_level="high"
        )
    assert ok["status"] == "completed"
    assert captured["payload"]["model"] == "nano3"
    assert captured["payload"]["resolution"] == "2k"
    assert captured["payload"]["thinking_level"] == "high"

    # Plus pool MCP gflow_plus_submit_image forwarding & defaults.
    fake_job = MagicMock()
    fake_job.to_public_dict.return_value = {"job_id": "j-1"}
    fake_pool = MagicMock()
    fake_pool.submit_job = AsyncMock(return_value=fake_job)
    with patch.object(mcp_plus, "_pool", return_value=fake_pool):
        res = await mcp_plus.gflow_plus_submit_image(
            "lantern", resolution="2k", thinking_level="high"
        )
    assert res["status"] == "ok"
    sent_payload = fake_pool.submit_job.await_args.kwargs["payload"]
    assert sent_payload["model"] == "nano3"
    assert sent_payload["resolution"] == "2k"
    assert sent_payload["thinking_level"] == "high"

    # Plus batch workflow extraction + executor pre-submit validation (incl. DAG job refs).
    batch_payload = _extract_image_payload(
        {"kind": "image", "prompt": "lantern", "resolution": "2k", "thinking_level": "high"}
    )
    assert batch_payload["model"] == "nano3"
    assert batch_payload["resolution"] == "2k"
    assert batch_payload["thinking_level"] == "high"
    validated = validate_payload("t2i", batch_payload)
    assert validated["resolution"] == "2k"

    with pytest.raises(QueueSchemaError, match="Nano Banana 3"):
        validate_payload(
            "i2i",
            {
                "prompt": "lantern",
                "model": "nano2",
                "resolution": "2k",
                "ref_paths": ["job:kf1"],
            },
            allow_job_refs=True,
        )
