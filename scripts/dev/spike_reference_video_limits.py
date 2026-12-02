"""$0 micro-spike (phase 3): check (1) max video refs (1 vs 2), (2) settings pane when a
video ref is attached, (3) how an existing video's media_id maps to grid DOM / Zzl0ze / @ picker.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import time
from pathlib import Path
from typing import Any

_ROOT = Path(__file__).resolve().parents[2]
_SRC = _ROOT / "src"
if _SRC.exists() and str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from gflow_cli.api.transports import migrated_composer as mc  # noqa: E402
from gflow_cli.api.transports._mc_common import COMPOSER, LISTING_RPC, url_rpcid  # noqa: E402
from gflow_cli.api.transports.ui_automation import UiAutomationTransport  # noqa: E402
from spike_reference_video_wire import BillingGuard, dump_picker_options  # noqa: E402

OUT_DIR = Path(__file__).parent / "_spike_out" / "ref_video_p3"


async def run_phase3(args: argparse.Namespace) -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    profile_dir = Path(os.environ["GFLOW_CLI_HOME"]) / f"profile_{args.profile}"
    report: dict[str, Any] = {"profile": args.profile, "temp_project": args.temp_project}
    guard = BillingGuard()
    zzl0ze_preview: list[str] = []

    async def on_resp(resp: Any) -> None:
        url = str(resp.url)
        if "batchexecute" in url and url_rpcid(url) == LISTING_RPC:
            try:
                t = await resp.text()
                zzl0ze_preview.append(t[:3000])
            except Exception:  # noqa: BLE001
                pass

    transport = UiAutomationTransport()
    await transport.setup(profile_dir)
    try:
        page = transport._page  # noqa: SLF001
        assert page is not None
        await page.context.route("**/batchexecute**", guard.on_batchexecute_route)
        page.on("response", lambda r: asyncio.create_task(on_resp(r)))

        composer = mc.MigratedComposer()
        await composer.ensure_editor_for(page, args.temp_project, needs_classic=True)
        await page.wait_for_timeout(2500)

        # 1. Inspect ALL grid tiles (especially video tiles) for media_id / token / attributes
        report["grid_video_dom"] = await page.evaluate(
            """() => {
                const out = [];
                for (const el of document.querySelectorAll('video, [data-media-id], flow-media-card, [class*="tile"], [class*="card"]')) {
                    const mid = el.getAttribute('data-media-id') || '';
                    const vid = el.tagName === 'VIDEO' ? el : el.querySelector('video');
                    const img = el.tagName === 'IMG' ? el : el.querySelector('img');
                    if (!mid && !vid) continue;
                    const src = img?.getAttribute('src') || vid?.getAttribute('poster') || vid?.getAttribute('src') || '';
                    const m = src.match(/\\/asb\\/([^/?#]+)/);
                    out.push({
                        tag: el.tagName.toLowerCase(),
                        media_id: mid,
                        classes: (el.className || '').toString().slice(0, 80),
                        has_video: !!vid,
                        has_img: !!img,
                        video_poster_has_asb: !!(vid?.getAttribute('poster') || '').includes('/asb/'),
                        asb_token_prefix: m ? m[1].slice(0, 14) : '',
                        text: (el.innerText || '').trim().replace(/\\s+/g, ' ').slice(0, 100),
                        ancestor_media_id: el.closest('[data-media-id]')?.getAttribute('data-media-id') || '',
                    });
                    if (out.length >= 20) break;
                }
                return out;
            }"""
        )

        # 2. Check @ picker options (should have 2 finished videos + 1 image now)
        await page.locator(COMPOSER).first.click()
        await page.keyboard.type("@", delay=120)
        await page.wait_for_timeout(2500)
        opts = await dump_picker_options(page)
        report["at_options"] = opts
        vids = [o for o in opts if ("视频" in o["full_text"] or "Video" in o["full_text"]) and o["has_img"]]
        await page.keyboard.press("Escape")
        await page.wait_for_timeout(500)

        async def pick_by_title(title: str) -> None:
            q = title[:24].strip()
            await page.locator(COMPOSER).first.click()
            await page.keyboard.press("End")
            await page.keyboard.type(f"@{q}", delay=80)
            await page.wait_for_timeout(2200)
            await page.keyboard.press("Enter")
            await page.wait_for_timeout(1800)

        # 3. Attach 1st video, inspect settings pane!
        if vids:
            await pick_by_title(vids[0]["title"])
            report["chips_after_1_vid"] = await page.evaluate(
                """() => Array.from(document.querySelectorAll('flow-prompt-box button.chip-container')).map(b => ({
                    icons: Array.from(b.querySelectorAll('mat-icon')).map(i => i.textContent?.trim() || ''),
                    aria_label: b.getAttribute('aria-label') || '',
                    img_src_prefix: (b.querySelector('img')?.getAttribute('src') || '').match(/\\/asb\\/([^/?#]+)/)?.[1]?.slice(0, 14) || '',
                }))"""
            )
            # Open settings pane while video is attached
            await composer._open_pane(page)  # noqa: SLF001
            await page.wait_for_timeout(1000)
            report["settings_with_video"] = await page.evaluate(
                """() => Array.from(document.querySelectorAll('.cdk-overlay-pane')).map(p => ({
                    text: (p.innerText || '').trim().slice(0, 500),
                    sliders: p.querySelectorAll('mat-slider, input[type="range"]').length,
                    radios: Array.from(p.querySelectorAll('[role="radio"]')).map(r => ({
                        text: (r.innerText || '').trim().slice(0, 40),
                        checked: r.getAttribute('aria-checked'),
                        disabled: r.getAttribute('aria-disabled') || String(r.disabled || false),
                    })),
                }))"""
            )
            await page.screenshot(path=str(OUT_DIR / "settings_with_video.png"))
            await composer._close_pane(page, strict=False)  # noqa: SLF001

        # 4. Try attaching a 2nd video!
        if len(vids) >= 2:
            await page.keyboard.type(" ", delay=50)
            await page.keyboard.type(f"@{vids[1]['title'][:24]}", delay=80)
            await page.wait_for_timeout(2200)
            report["at_options_for_2nd_vid"] = await dump_picker_options(page)
            await page.keyboard.press("Enter")
            await page.wait_for_timeout(2000)
            report["chips_after_2_vids"] = await page.evaluate(
                """() => Array.from(document.querySelectorAll('flow-prompt-box button.chip-container')).map(b => ({
                    icons: Array.from(b.querySelectorAll('mat-icon')).map(i => i.textContent?.trim() || ''),
                    aria_label: b.getAttribute('aria-label') || '',
                    img_src_prefix: (b.querySelector('img')?.getAttribute('src') || '').match(/\\/asb\\/([^/?#]+)/)?.[1]?.slice(0, 14) || '',
                }))"""
            )
            report["snacks_after_2_vids"] = await page.evaluate(
                """() => Array.from(document.querySelectorAll('mat-snack-bar-container, [role="alert"], simple-snack-bar')).map(e => (e.innerText || '').trim()).filter(Boolean)"""
            )
            await page.screenshot(path=str(OUT_DIR / "after_2nd_video.png"))

        # Check Zzl0ze structure (redacted URLs)
        import re

        report["zzl0ze_count"] = len(zzl0ze_preview)
        if zzl0ze_preview:
            report["zzl0ze_sample"] = re.sub(r"https?://\S+", "<URL>", zzl0ze_preview[-1][:2000])
        report["leaks"] = guard.leaks
    finally:
        await transport.teardown()
        out_path = OUT_DIR / f"report_{time.strftime('%Y%m%d_%H%M%S')}.json"
        out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"[p3] DONE. leaks={len(guard.leaks)} report={out_path}", flush=True)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--profile", required=True)
    ap.add_argument("--temp-project", required=True)
    args = ap.parse_args()
    asyncio.run(run_phase3(args))


if __name__ == "__main__":
    main()
