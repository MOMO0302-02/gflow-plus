"""Read the migrated host's IMAGE model picker: button text, and what opens on click.

Zero credits: navigates, opens the settings pane, selects Image mode, clicks the model
picker, dumps every visible overlay's interactive nodes, presses Escape. Nothing is
typed into the composer and nothing is submitted.

Exists for the 2026-12-05 incident: ``_select_image_model`` timed out waiting for
``[role='menuitem']`` after clicking the image model picker on every account.

    uv run python scripts/dev/spike_image_model_menu.py <profile> <project-id>
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from gflow_cli.api.transports.migrated_composer import MigratedComposer, _ligature  # noqa: E402

from _spike_common import build_client, default_out_path, resolve_profile_dir  # noqa: E402, isort: skip

_PICKERS_JS = """
(pane) => [...pane.querySelectorAll('button')]
  .filter(b => [...b.querySelectorAll('mat-icon')]
    .some(i => i.textContent.trim() === 'arrow_drop_down'))
  .map(b => ({
    text: (b.textContent || '').trim().replace(/\\s+/g, ' '),
    cls: (b.className || '').toString().slice(0, 120),
    attrs: [...b.attributes].map(a => a.name).filter(n => !n.startsWith('_ng')),
    ancestors: (() => { const out = []; let e = b.parentElement;
      while (e && out.length < 4) { out.push(e.tagName.toLowerCase()); e = e.parentElement; }
      return out; })(),
  }))
"""

_MENU_JS = """
() => [...document.querySelectorAll('.cdk-overlay-pane [role=menu]')]
  .filter(m => m.getBoundingClientRect().width > 0)
  .map(m => [...m.querySelectorAll('[role]')].map(e => ({
    role: e.getAttribute('role'), checked: e.getAttribute('aria-checked'),
    tag: e.tagName.toLowerCase(),
    text: (e.textContent || '').trim().replace(/\\s+/g, ' ').slice(0, 80) })))
"""


async def _probe_mode(page: Any, project_id: str, mode_lig: str) -> dict[str, Any]:
    composer = MigratedComposer()
    await page.goto("about:blank", wait_until="commit", timeout=10_000)
    await composer.ensure_editor(page, project_id)
    pane = await composer._open_pane(page)  # noqa: SLF001 - dev instrument
    report: dict[str, Any] = {"mode": mode_lig}
    try:
        await composer._select(page, pane, axis="mode", lig=mode_lig)  # noqa: SLF001
        report["mode_select"] = "selected"
    except Exception as exc:  # noqa: BLE001 - observation only
        report["mode_select"] = f"{type(exc).__name__}: {str(exc)[:200]}"
    await page.wait_for_timeout(800)
    handle = await pane.element_handle()
    report["pickers"] = await page.evaluate(_PICKERS_JS, handle)
    report["radiogroups"] = await pane.locator("[role='radiogroup']").all_text_contents()
    buttons = pane.locator("button").filter(has=_ligature(page, "arrow_drop_down"))
    menus: list[Any] = []
    for idx in range(await buttons.count()):
        try:
            await buttons.nth(idx).click(timeout=4000)
            await page.wait_for_timeout(1500)
            menus.append({"picker": idx, "menu": await page.evaluate(_MENU_JS)})
        except Exception as exc:  # noqa: BLE001
            menus.append({"picker": idx, "error": f"{type(exc).__name__}: {str(exc)[:160]}"})
        await page.keyboard.press("Escape")
        await page.wait_for_timeout(600)
    report["menus"] = menus
    await composer._close_pane(page, strict=False)  # noqa: SLF001
    return report


async def _probe(page: Any, project_id: str) -> dict[str, Any]:
    return {
        "url": page.url,
        "image": await _probe_mode(page, project_id, "image"),
        "video": await _probe_mode(page, project_id, "videocam"),
    }


async def _apply(page: Any, project_id: str, model: str, aspect: str) -> dict[str, Any]:
    """Run the REAL ``apply_image_settings`` and read both pickers back; never submits."""
    from gflow_cli.api.image import Aspect, GenerateImageRequest, Model

    composer = MigratedComposer()
    await page.goto("about:blank", wait_until="commit", timeout=10_000)
    await composer.ensure_editor(page, project_id)
    request = GenerateImageRequest(
        prompt="probe", model=Model.from_cli(model), aspect=Aspect.from_cli(aspect)
    )
    row: dict[str, Any] = {"requested": f"{model} {aspect}"}
    try:
        await composer.apply_image_settings(page, request)
        row["settings"] = "applied"
    except Exception as exc:  # noqa: BLE001 - the failure IS the result
        row["settings"] = f"{type(exc).__name__}: {str(exc)[:300]}"
        return row
    pane = await composer._open_pane(page)  # noqa: SLF001
    row["pickers_after"] = [
        p["text"] for p in await page.evaluate(_PICKERS_JS, await pane.element_handle())
    ]
    await composer._close_pane(page, strict=False)  # noqa: SLF001
    row["note"] = "STOPPED BEFORE SUBMIT - no credits spent"
    return row


async def _main(profile: str, project_id: str, applies: list[str]) -> int:
    async with build_client(resolve_profile_dir(profile)) as client:
        page = client._page  # noqa: SLF001 - dev instrument
        assert page is not None
        report = await _probe(page, project_id)
        report["apply_runs"] = [
            await _apply(page, project_id, *spec.split(",", 1)) for spec in applies
        ]
    out = default_out_path("spike_image_model_menu", ".json")
    out.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(report, indent=2, ensure_ascii=False))
    print(f"[spike] wrote {out}", file=sys.stderr)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("profile")
    parser.add_argument("project_id")
    parser.add_argument(
        "--apply",
        action="append",
        default=[],
        metavar="MODEL,ASPECT",
        help="run the real apply_image_settings (e.g. nano2,1:1), stop before submit ($0)",
    )
    args = parser.parse_args()
    return asyncio.run(_main(args.profile, args.project_id, args.apply))


if __name__ == "__main__":
    raise SystemExit(main())
