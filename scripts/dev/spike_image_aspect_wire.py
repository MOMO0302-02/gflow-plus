"""$0 capture: which ``ogiZ0b`` aspect enum does each 2026-12 image aspect-menu entry send?

Drives the shipped ``run_images`` once per ratio on one page, with the image aspect menu
pointed at that ratio, and route-aborts the billed submit before it leaves the browser
(``spike_1228_route_abort_drift.Guard`` + its ``continue_`` wrap; any response to a billed
request is a LEAK and stops the run). Keeps only the UPPER_ENUM literals of the body.

    uv run python scripts/dev/spike_image_aspect_wire.py <profile> <project-id> [ratio ...]
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import spike_1228_route_abort_drift as harness  # noqa: E402

ALL_RATIOS = (
    "9:16", "8:1", "4:1", "21:9", "16:9", "3:2", "4:3", "5:4",
    "1:8", "1:4", "2:3", "3:4", "4:5", "1:1",
)  # fmt: skip


class AspectGuard(harness.Guard):
    """The harness guard, plus ``entry[4]`` (the aspect int) of every ogiZ0b entry."""

    def __init__(self) -> None:
        super().__init__()
        self.aspect_ints: list[Any] = []
        self.model_keys: list[Any] = []

    async def on_route(self, route: Any, request: Any) -> None:
        kind, body = self.check(request)
        if kind == "billed" and body:
            for frame in harness.frames(body):
                if str(frame[0]) == "ogiZ0b" and len(frame) > 1:
                    with contextlib.suppress(ValueError, TypeError, IndexError):
                        inner = json.loads(str(frame[1]))
                        self.aspect_ints += [entry[4] for entry in inner[1]]
                        self.model_keys += [entry[5] for entry in inner[1]]
        await super().on_route(route, request)


def _enums(node: Any) -> list[str]:
    if isinstance(node, str):
        return [node[2:]] if node.startswith("E:") else []
    if isinstance(node, list):
        return [e for x in node for e in _enums(x)]
    if isinstance(node, dict):
        return [e for v in node.values() for e in _enums(v)]
    return []


async def _one(page: Any, project_id: str, ratio: str, guard: Any) -> dict[str, Any]:
    from gflow_cli.api.image import Aspect, GenerateImageRequest
    from gflow_cli.api.transports import _mc_settings_pane as pane_mod
    from gflow_cli.api.transports import migrated_composer as mc

    guard.captured.clear()
    guard.aspect_ints.clear()
    guard.model_keys.clear()
    guard.got.clear()
    pane_mod.IMAGE_ASPECT_MENU_RATIO = {Aspect.PORTRAIT: ratio}  # point PORTRAIT at ratio
    picker_seen: list[str] = []
    real_select_model = pane_mod.SettingsPaneMixin._select_image_model

    async def apply(self: Any, page_: Any, request_: Any) -> None:
        # Aspect FIRST (it can lock the model), then the model if a picker is still shown.
        pane = await self._open_pane(page_)
        try:
            await self._select(page_, pane, axis="mode", lig="image")
            await self._select_image_aspect(page_, pane, request_.aspect)
            await page_.wait_for_timeout(800)
            try:
                await real_select_model(self, page_, pane, request_.model)
                picker_seen.append("shown")
            except Exception as exc:  # noqa: BLE001 - the shape IS the result
                picker_seen.append(f"{type(exc).__name__}: {str(exc)[:80]}")
            await self._select(page_, pane, axis="count", text=f"x{request_.count}")
        finally:
            await self._close_pane(page_, strict=False)

    pane_mod.SettingsPaneMixin.apply_image_settings = apply  # type: ignore[method-assign]
    request = GenerateImageRequest(prompt="a red apple on a wooden table", aspect=Aspect.PORTRAIT)
    task = asyncio.create_task(mc.run_images(page, request, project_id=project_id))
    waiter = asyncio.create_task(guard.got.wait())
    done, _ = await asyncio.wait({task, waiter}, timeout=150, return_when="FIRST_COMPLETED")
    outcome = "captured" if waiter in done else "UNMEASURED"
    if task.done() and task.exception() is not None:
        exc = task.exception()
        outcome += f" / driver: {type(exc).__name__}: {str(exc).splitlines()[0][:200]}"
    for t in (task, waiter):
        t.cancel()
        with contextlib.suppress(BaseException):
            await t
    enums = sorted({e for c in guard.captured for e in _enums(c["inner"])})
    return {
        "ratio": ratio,
        "outcome": outcome,
        "rpcs": [c["rpc"] for c in guard.captured],
        "aspect_entry4": list(guard.aspect_ints),
        "model_entry5": list(guard.model_keys),
        "model_picker": picker_seen,
        "aspect_enums": [e for e in enums if "ASPECT" in e],
        "all_enums": enums,
        "leaks": list(guard.leaks),
    }


async def _main(profile: str, project_id: str, ratios: list[str]) -> int:
    from gflow_cli.api.transports.ui_automation import UiAutomationTransport
    from gflow_cli.config import get_settings

    harness.wrap_continue()
    guard = AspectGuard()
    transport = UiAutomationTransport()
    rows: list[dict[str, Any]] = []
    try:
        await transport.setup(get_settings().profile_subdir(profile))
        page = transport._page  # noqa: SLF001 - dev instrument
        assert page is not None
        await page.context.route("**/batchexecute**", guard.on_route)
        page.context.on("response", guard.on_response)
        for ratio in ratios:
            row = await _one(page, project_id, ratio, guard)
            rows.append(row)
            print(json.dumps(row, ensure_ascii=False), flush=True)
            if row["leaks"]:
                print("LEAK: a billed request got a response. STOP.", flush=True)
                return 3
    finally:
        await transport.teardown()
    out = harness.OUT.parent / "spike_image_aspect_wire.json"
    out.write_text(json.dumps(rows, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"wrote {out}", file=sys.stderr)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("profile")
    ap.add_argument("project_id")
    ap.add_argument("ratios", nargs="*", default=list(ALL_RATIOS))
    a = ap.parse_args()
    return asyncio.run(_main(a.profile, a.project_id, a.ratios))


if __name__ == "__main__":
    raise SystemExit(main())
