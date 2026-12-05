"""$0 live check of the shipped 14-ratio path: real ``run_images``, submit route-aborted.

Each case runs the production ``run_images`` (no monkeypatching of settings), so it proves
the aspect-first order, the hidden-picker skip for menu-only ratios, and that a classic
ratio after a menu-only one brings the model picker back. Reads ``entry[4]``/``entry[5]``.

    uv run python scripts/dev/spike_image_aspect_cases.py <profile> <project-id>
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
from spike_image_aspect_wire import AspectGuard  # noqa: E402

CASES = (("nano2", "21:9"), ("nano-pro", "9:16"), ("nano2", "8:1"), ("nano2", "4:3"))


async def _case(page: Any, project_id: str, model: str, ratio: str, guard: Any) -> dict[str, Any]:
    from gflow_cli.api.image import Aspect, GenerateImageRequest, Model
    from gflow_cli.api.transports import migrated_composer as mc

    guard.captured.clear()
    guard.aspect_ints.clear()
    guard.model_keys.clear()
    guard.got.clear()
    request = GenerateImageRequest(
        prompt="a red apple on a wooden table",
        aspect=Aspect.from_cli(ratio),
        model=Model.from_cli(model),
    )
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
    return {
        "requested": f"{model} {ratio}",
        "outcome": outcome,
        "aspect_entry4": list(guard.aspect_ints),
        "model_entry5": list(guard.model_keys),
        "leaks": list(guard.leaks),
    }


async def _main(profile: str, project_id: str) -> int:
    from gflow_cli.api.transports.ui_automation import UiAutomationTransport
    from gflow_cli.config import get_settings

    harness.wrap_continue()
    guard = AspectGuard()
    transport = UiAutomationTransport()
    try:
        await transport.setup(get_settings().profile_subdir(profile))
        page = transport._page  # noqa: SLF001 - dev instrument
        assert page is not None
        await page.context.route("**/batchexecute**", guard.on_route)
        page.context.on("response", guard.on_response)
        for model, ratio in CASES:
            row = await _case(page, project_id, model, ratio, guard)
            print(json.dumps(row, ensure_ascii=False), flush=True)
            if row["leaks"]:
                print("LEAK: a billed request got a response. STOP.", flush=True)
                return 3
    finally:
        await transport.teardown()
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("profile")
    ap.add_argument("project_id")
    a = ap.parse_args()
    return asyncio.run(_main(a.profile, a.project_id))


if __name__ == "__main__":
    raise SystemExit(main())
