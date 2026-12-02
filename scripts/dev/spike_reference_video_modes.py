"""$0 spike (phase 2): capture 100%-complete MP4 upload response, prompt-box DOM & screenshots
for (1) single video, (2) image + video mixed, (3) prompt-box '+' menu / settings radios.

Every billed or unknown submit POST is aborted fail-closed before leaving Chrome ($0).
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
import re
import sys
import time
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

_ROOT = Path(__file__).resolve().parents[2]
_SRC = _ROOT / "src"
if _SRC.exists() and str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from gflow_cli.api.transports import migrated_composer as mc  # noqa: E402
from gflow_cli.api.transports._mc_common import (  # noqa: E402
    COMPOSER,
    MENTION_CHIP,
    OVERLAY,
    PICKER_OPTION,
    TOOLBAR_ADD,
    UPLOAD_MENU_ITEM,
)
from gflow_cli.api.transports.ui_automation import UiAutomationTransport  # noqa: E402
from gflow_cli.api.video import Aspect, GenerateVideoRequest, Mode, VideoModel  # noqa: E402
from spike_reference_video_wire import (  # noqa: E402
    BillingGuard,
    click_submit_aborted,
    dump_chips,
    dump_composer_warnings,
    dump_picker_options,
)

OUT_DIR = Path(__file__).parent / "_spike_out" / "ref_video_p2"


async def dump_prompt_box_dom(page: Any) -> dict[str, Any]:
    return await page.evaluate(
        """() => {
            const box = document.querySelector('flow-prompt-box');
            if (!box) return { missing: true };
            const chips = Array.from(box.querySelectorAll('button.chip-container, [data-reference-type], flow-slot-chip-button, .mention-chip, span[contenteditable="false"]')).map(el => ({
                tag: el.tagName.toLowerCase(),
                classes: (el.className || '').toString().slice(0, 100),
                text: (el.innerText || '').trim().replace(/\\s+/g, ' ').slice(0, 100),
                attrs: Object.fromEntries(Array.from(el.attributes).map(a => [a.name, a.value.slice(0, 80)])),
                icons: Array.from(el.querySelectorAll('mat-icon')).map(i => i.textContent?.trim() || ''),
            }));
            const overlays = Array.from(document.querySelectorAll('.cdk-overlay-pane')).filter(p => p.childElementCount > 0).map(p => ({
                text: (p.innerText || '').trim().slice(0, 200),
                tags: Array.from(p.querySelectorAll('*')).map(e => e.tagName.toLowerCase()).filter(t => t.includes('-')).slice(0, 15),
            }));
            return {
                composer_html: (box.querySelector('[contenteditable="true"]')?.innerHTML || '').slice(0, 600),
                chips,
                overlays,
            };
        }"""
    )


async def run_phase2(args: argparse.Namespace) -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    profile_dir = Path(os.environ["GFLOW_CLI_HOME"]) / f"profile_{args.profile}"
    mp4_path = Path(args.mp4)
    report: dict[str, Any] = {"profile": args.profile, "temp_project": args.temp_project}
    guard = BillingGuard()

    upload_events: list[dict[str, Any]] = []
    upload_done = asyncio.Event()

    async def on_upload_resp(resp: Any) -> None:
        url = str(resp.url)
        if "/upload/v1/flow/upload/video/" not in url:
            return
        headers = {
            k: v
            for k, v in resp.headers.items()
            if k.lower()
            in (
                "x-goog-upload-status",
                "x-goog-upload-url",
                "x-goog-upload-control-url",
                "content-type",
                "x-guploader-uploadid",
            )
        }
        body_text = ""
        with contextlib.suppress(Exception):
            body_text = await resp.text()
        redacted_body = re.sub(r"https?://\S+", "<URL>", body_text[:1500])
        ev = {
            "status": resp.status,
            "query_keys": sorted(parse_qs(urlsplit(url).query)),
            "headers": {k: (v[:40] + "..." if "http" in v else v) for k, v in headers.items()},
            "body_len": len(body_text),
            "body_preview": redacted_body,
        }
        upload_events.append(ev)
        print(
            f"[p2] upload resp status={resp.status} q={ev['query_keys']} "
            f"x-status={headers.get('x-goog-upload-status')} len={len(body_text)}",
            flush=True,
        )
        if headers.get("x-goog-upload-status") == "final" or (
            "upload_id" in ev["query_keys"] and resp.status == 200 and len(body_text) > 0
        ):
            upload_done.set()

    transport = UiAutomationTransport()
    await transport.setup(profile_dir)
    try:
        page = transport._page  # noqa: SLF001
        assert page is not None
        await page.context.route("**/batchexecute**", guard.on_batchexecute_route)
        page.on("request", guard.on_request)
        page.on("response", lambda r: asyncio.create_task(guard.on_response(r)))
        page.on("response", lambda r: asyncio.create_task(on_upload_resp(r)))

        composer = mc.MigratedComposer()
        await composer.ensure_editor_for(page, args.temp_project, needs_classic=True)
        await page.wait_for_timeout(2000)

        # 1. Inspect settings pane completely for Omni 1.2 Flash
        req_omni = GenerateVideoRequest(
            prompt="test",
            mode=Mode.R2V,
            aspect=Aspect.PORTRAIT,
            model=VideoModel.OMNI_1_2_FLASH,
            reference_images=(Path("dummy.png"),),
        )
        await composer.apply_video_settings(page, req_omni)
        await composer._open_pane(page)  # noqa: SLF001
        await page.wait_for_timeout(800)
        report["settings_pane_text"] = await page.evaluate(
            """() => Array.from(document.querySelectorAll('.cdk-overlay-pane')).map(p => ({
                text: (p.innerText || '').trim().slice(0, 500),
                radios: Array.from(p.querySelectorAll('[role="radio"]')).map(r => ({
                    text: (r.innerText || '').trim().slice(0, 60),
                    checked: r.getAttribute('aria-checked'),
                    icons: Array.from(r.querySelectorAll('mat-icon')).map(i => i.textContent?.trim() || ''),
                })),
            }))"""
        )
        await page.screenshot(path=str(OUT_DIR / "01_settings_pane.png"))
        await composer._close_pane(page, strict=False)  # noqa: SLF001

        # 2. Check existing @ options in temp project (from previous spike!)
        await composer.clear_composer(page)
        await page.locator(COMPOSER).first.click()
        await page.keyboard.type("@", delay=120)
        await page.wait_for_timeout(2500)
        opts_existing = await dump_picker_options(page)
        report["existing_at_options"] = opts_existing
        print(f"[p2] existing @ options: {len(opts_existing)}", flush=True)
        await page.keyboard.press("Escape")
        await page.wait_for_timeout(600)

        # 3. Upload a fresh MP4 and wait until upload_done (final response!)
        print("[p2] uploading fresh MP4 and waiting for final response...", flush=True)
        add_btn = page.locator(TOOLBAR_ADD).first
        await add_btn.click(timeout=5000)
        upload_item = page.locator(UPLOAD_MENU_ITEM).first
        await upload_item.wait_for(state="visible", timeout=5000)
        async with page.expect_file_chooser(timeout=10_000) as fc_info:
            await upload_item.click(timeout=4000)
        chooser = await fc_info.value
        mp4_stem = f"p2_ref_{int(time.time())}"
        await chooser.set_files(
            {
                "name": f"{mp4_stem}.mp4",
                "mimeType": "video/mp4",
                "buffer": mp4_path.read_bytes(),
            }
        )
        # If consent dialog pops up again (last time we clicked "我同意" not "不再显示"), click it
        await page.wait_for_timeout(2000)
        consent = page.locator("flow-upload-consent-dialog button")
        if await consent.count() >= 3:
            print("[p2] consent dialog appeared, clicking '我同意' (index 2)", flush=True)
            await consent.nth(2).click(timeout=5000)

        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(upload_done.wait(), timeout=60.0)
        await page.wait_for_timeout(5000)
        report["upload_events"] = upload_events
        report["upload_stem"] = mp4_stem

        # Extract any UUIDs from upload response body
        for ev in upload_events:
            for u in re.findall(
                r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}",
                ev.get("body_preview", ""),
                re.I,
            ):
                if u != args.temp_project and u not in guard.watched_ids:
                    guard.watched_ids[u] = f"MP4_UUID_{len(guard.watched_ids)}"

        # Check grid & @ options after MP4 fully uploaded
        await page.locator(COMPOSER).first.click()
        await page.keyboard.type("@", delay=120)
        await page.wait_for_timeout(2500)
        opts_after = await dump_picker_options(page)
        report["after_upload_at_options"] = opts_after
        await page.screenshot(path=str(OUT_DIR / "02_at_picker_after_upload.png"))
        await page.keyboard.press("Escape")
        await page.wait_for_timeout(600)

        # Find indices of an image option and a finished video option
        img_opt = next((o for o in opts_after if "图片" in o["full_text"] or "Image" in o["full_text"]), None)
        vid_opts = [
            o
            for o in opts_after
            if ("视频" in o["full_text"] or "Video" in o["full_text"]) and "正在上传" not in o["full_text"]
        ]
        report["picked_candidates"] = {"img": img_opt, "vids": vid_opts[:2]}
        print(f"[p2] candidates: img={bool(img_opt)} finished_vids={len(vid_opts)}", flush=True)

        async def mention_title(title: str) -> None:
            query = title[:28].rstrip("…").strip()
            await page.locator(COMPOSER).first.click()
            await page.keyboard.press("End")
            await page.keyboard.type(f"@{query}", delay=80)
            await page.wait_for_timeout(2500)
            await page.keyboard.press("Enter")
            await page.wait_for_timeout(2000)

        # --- Case 1: Image FIRST, then Video (mixed!) ---
        if img_opt and vid_opts:
            print("[p2] Case 1: Image + Video mixed...", flush=True)
            await composer.clear_composer(page)
            await mention_title(img_opt["title"])
            await page.keyboard.type(" ", delay=50)
            await mention_title(vid_opts[0]["title"])
            await page.keyboard.type(" cinematic tracking shot", delay=50)
            await page.wait_for_timeout(1200)
            report["case1_img_then_vid_dom"] = await dump_prompt_box_dom(page)
            report["case1_img_then_vid_chips"] = await dump_chips(page)
            report["case1_img_then_vid_warnings"] = await dump_composer_warnings(page)
            await page.screenshot(path=str(OUT_DIR / "03_case1_img_then_vid.png"))
            report["case1_img_then_vid_submit"] = await click_submit_aborted(page, guard)
            print(f"[p2] Case 1 submit captured: {len(report['case1_img_then_vid_submit'])}", flush=True)

        # --- Case 2: Prompt-box '+' button (instead of @) ---
        print("[p2] Case 2: Prompt-box '+' button menu...", flush=True)
        await composer.clear_composer(page)
        await page.wait_for_timeout(500)
        box_add = page.locator("flow-prompt-box button:has(mat-icon:text-is('add'))").first
        if await box_add.count():
            await box_add.click(timeout=5000)
            await page.wait_for_timeout(1500)
            report["case2_box_add_overlay"] = await page.evaluate(
                """() => Array.from(document.querySelectorAll('.cdk-overlay-pane')).filter(p => p.childElementCount > 0).map(p => ({
                    text: (p.innerText || '').trim().slice(0, 400),
                    tags: Array.from(p.querySelectorAll('*')).map(e => e.tagName.toLowerCase()).filter(t => t.includes('-')).slice(0, 20),
                    options_count: p.querySelectorAll('[role="option"], [role="menuitem"], button').length,
                }))"""
            )
            await page.screenshot(path=str(OUT_DIR / "04_case2_box_add_menu.png"))
            # Click first video item in box_add if present
            await page.keyboard.press("Escape")
            await page.wait_for_timeout(500)

        # --- Case 3: Video ONLY via @ (check prompt-box DOM & submit) ---
        if vid_opts:
            print("[p2] Case 3: Video ONLY via @...", flush=True)
            await composer.clear_composer(page)
            await mention_title(vid_opts[0]["title"])
            await page.keyboard.type(" camera orbits smoothly around subject", delay=50)
            await page.wait_for_timeout(1200)
            report["case3_vid_only_dom"] = await dump_prompt_box_dom(page)
            report["case3_vid_only_warnings"] = await dump_composer_warnings(page)
            await page.screenshot(path=str(OUT_DIR / "05_case3_vid_only.png"))
            report["case3_vid_only_submit"] = await click_submit_aborted(page, guard)
            print(f"[p2] Case 3 submit captured: {len(report['case3_vid_only_submit'])}", flush=True)

        # --- Case 4: Two Videos via @ (if >= 2 finished videos) ---
        if len(vid_opts) >= 2:
            print("[p2] Case 4: Two Videos via @...", flush=True)
            await composer.clear_composer(page)
            await mention_title(vid_opts[0]["title"])
            await page.keyboard.type(" ", delay=50)
            await mention_title(vid_opts[1]["title"])
            await page.keyboard.type(" blend motion and style", delay=50)
            await page.wait_for_timeout(1200)
            report["case4_two_vids_dom"] = await dump_prompt_box_dom(page)
            report["case4_two_vids_warnings"] = await dump_composer_warnings(page)
            await page.screenshot(path=str(OUT_DIR / "06_case4_two_vids.png"))
            report["case4_two_vids_submit"] = await click_submit_aborted(page, guard)
            print(f"[p2] Case 4 submit captured: {len(report['case4_two_vids_submit'])}", flush=True)

        report["leaks"] = guard.leaks
    except Exception as exc:  # noqa: BLE001
        report["exception"] = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        await transport.teardown()
        out_path = OUT_DIR / f"report_{time.strftime('%Y%m%d_%H%M%S')}.json"
        out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"[p2] DONE. leaks={len(guard.leaks)} report={out_path}", flush=True)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--profile", required=True)
    ap.add_argument("--temp-project", required=True)
    ap.add_argument("--mp4", required=True)
    args = ap.parse_args()
    asyncio.run(run_phase2(args))


if __name__ == "__main__":
    main()
