"""$0 spike: measure how flow.google.com handles reference videos (upload, @ picker, chips, submit wire).

What this probes (all at $0 — every submit POST is aborted before leaving Chrome):

Phase A (existing project, read-only):
  1. Grid DOM for existing generated videos (tags, data-media-id, thumbnail token).
  2. `@` picker options under Omni 1.2 Flash — whether existing videos appear, their DOM
     structure, title, and thumbnail token.
  3. Attaching an existing video via `@` — resulting mention chip DOM/attributes.
  4. Clicking submit with a fail-closed route-abort guard — capture RPC id(s), model key,
     and request skeleton (redacted) without spending credits.
  5. Model compatibility check: switch to Veo 3.1 Lite / Omni Flash while a video chip is
     attached and record any warning/disabled state or error message in the DOM.

Phase B (fresh temporary project, local MP4 upload + mixed image+video):
  6. Toolbar `+` menu items and file input `accept` attribute.
  7. Uploading a local `.mp4` — capture ALL upload network requests (RPC ids, non-batchexecute
     upload URLs, response shape), any dialogs/modals (trimmer/rights/toast), and resulting
     grid / `@` picker entries.
  8. Attaching BOTH an uploaded `.mp4` and a tiny `.png` via `@` under Omni 1.2 Flash, then
     aborting submit to capture the mixed image+video request skeleton.

Cost: $0. Navigation, reading DOM, uploading a small local file, and reCAPTCHA mint are free.
A fail-closed `context.route` aborts every known billed RPC AND every non-allowlisted
batchexecute POST once submit interception is armed, plus a response tripwire fails loudly
if any billed RPC ever reaches the network.

PRE-REGISTERED READING:
  * If Flow accepts `.mp4` upload + `@` mention + emits a captured submit RPC carrying the
    video media_id: reference video is supported on flow.google.com; record exact RPC/DOM.
  * If upload opens a trimmer/confirm modal: record its structural selectors before designing.
  * If Flow rejects `.mp4` (disabled accept, upload error, or chip warning on specific models):
    record the exact observed gate and model support matrix.
  * If submit capture records nothing: report UNMEASURED for submit wire; do not guess.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import gzip
import json
import os
import re
import sys
import tempfile
import time
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote_plus, urlsplit

_ROOT = Path(__file__).resolve().parents[2]
_SRC = _ROOT / "src"
if _SRC.exists() and str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from PIL import Image  # noqa: E402

from gflow_cli.api.transports import migrated_composer as mc  # noqa: E402
from gflow_cli.api.transports._mc_common import (  # noqa: E402
    COMPOSER,
    DIALOG,
    MENTION_CHIP,
    MENU_ITEM,
    OVERLAY,
    PICKER,
    PICKER_OPTION,
    TOOLBAR_ADD,
    UPLOAD_MENU_ITEM,
)
from gflow_cli.api.transports.ui_automation import UiAutomationTransport  # noqa: E402
from gflow_cli.api.video import Aspect, GenerateVideoRequest, Mode, VideoModel  # noqa: E402

OUT_DIR = Path(__file__).parent / "_spike_out" / "ref_video"

KNOWN_BILLED = frozenset(
    {"YhhmEf", "eb1hJf", "MZZa6b", "nprQif", "ogiZ0b", "fZytfe", "SPrCad", "p0UkFb"}
)
READONLY_ALLOWLIST = frozenset(
    {
        "jwpduf",
        "as29s",
        "Zzl0ze",
        "UpteDb",
        "ngNC2",
        "nzlxg",
        "HTrJv",
        "tRARke",
        "yBhWQ",
        "ve2Lsc",
        "NfrxTb",
        "DTaVef",
        "o30O0e",
        "DA4VGb",
        "Kcr7Ub",
        "WuwhI",
    }
)
UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.I)
KEY_RE = re.compile(r"^[a-z][a-z0-9]*(?:_[a-z0-9]+)+$")
ENUM_RE = re.compile(r"^[A-Z][A-Z0-9]*(?:_[A-Z0-9]+)+$")


def decode_body(raw: bytes | None) -> str | None:
    if not raw:
        return ""
    if raw[:2] == b"\x1f\x8b":
        try:
            raw = gzip.decompress(raw)
        except OSError:
            return None
    try:
        return unquote_plus(raw.decode("utf-8"))
    except UnicodeDecodeError:
        return None


def extract_frames(body: str) -> list[Any]:
    idx = body.find("f.req=")
    if idx < 0:
        return []
    try:
        outer, _ = json.JSONDecoder().raw_decode(body, idx + len("f.req="))
    except ValueError:
        return []
    got = outer[0] if isinstance(outer, list) and outer and isinstance(outer[0], list) else []
    return [f for f in got if isinstance(f, list) and f]


def extract_rpc_ids(url: str, body: str) -> tuple[list[str], list[str]]:
    q = parse_qs(urlsplit(url).query).get("rpcids", [])
    in_url = [r for v in q for r in v.split(",") if r]
    in_body = [str(f[0]) for f in extract_frames(body)]
    return in_url, in_body


def skeleton(node: Any, watched_ids: dict[str, str]) -> Any:
    """Redacted structure preserving exact position of watched media_ids, model keys & enums."""
    if node is None:
        return "N"
    if isinstance(node, bool):
        return "B"
    if isinstance(node, int):
        return f"I:{node}" if -10 <= node <= 100 else "I"
    if isinstance(node, float):
        return "F"
    if isinstance(node, list):
        return [skeleton(x, watched_ids) for x in node]
    if isinstance(node, dict):
        return {k: skeleton(v, watched_ids) for k, v in sorted(node.items())}
    s = str(node)
    if s in watched_ids:
        return f"WATCHED:{watched_ids[s]}"
    if s[:1] in "[{":
        with contextlib.suppress(ValueError):
            return {"json": skeleton(json.loads(s), watched_ids)}
    if UUID_RE.match(s):
        return "U"
    if KEY_RE.match(s):
        return f"K:{s}"
    if ENUM_RE.match(s):
        return f"E:{s}"
    if len(s) > 80:
        return f"S(len={len(s)})"
    return "S"


class BillingGuard:
    """Fail-closed billing guard for zero-credit spikes."""

    def __init__(self) -> None:
        self.arm_submit_block = False
        self.watched_ids: dict[str, str] = {}
        self.aborted_submits: list[dict[str, Any]] = []
        self.all_rpc_events: list[dict[str, Any]] = []
        self.other_uploads: list[dict[str, Any]] = []
        self.leaks: list[str] = []
        self.submit_event = asyncio.Event()

    async def on_batchexecute_route(self, route: Any, request: Any) -> None:
        url = str(request.url)
        try:
            raw = request.post_data_buffer
        except Exception:  # noqa: BLE001
            raw = None
        body = decode_body(raw)
        in_url, in_body = extract_rpc_ids(url, body or "")
        all_ids = list(dict.fromkeys(in_url + in_body))

        is_known_billed = bool(set(all_ids) & KNOWN_BILLED) or any(
            b in url or (body and b in body) for b in KNOWN_BILLED
        )
        is_unknown_on_submit = self.arm_submit_block and (
            body is None or not all_ids or any(r not in READONLY_ALLOWLIST for r in all_ids)
        )

        if is_known_billed or is_unknown_on_submit:
            parsed_frames: list[dict[str, Any]] = []
            for f in extract_frames(body or ""):
                rpc = str(f[0])
                inner = None
                if len(f) > 1:
                    with contextlib.suppress(ValueError, TypeError):
                        inner = json.loads(str(f[1]))
                parsed_frames.append(
                    {
                        "rpc": rpc,
                        "in_url": rpc in in_url,
                        "in_body": rpc in in_body,
                        "skeleton": skeleton(inner, self.watched_ids),
                    }
                )
            self.aborted_submits.append(
                {
                    "reason": "known_billed" if is_known_billed else "armed_submit_block",
                    "in_url": in_url,
                    "in_body": in_body,
                    "frames": parsed_frames,
                }
            )
            self.submit_event.set()
            await route.abort()
            return

        self.all_rpc_events.append({"dir": "req", "in_url": in_url, "in_body": in_body})
        await route.fallback()

    def on_request(self, request: Any) -> None:
        url = str(request.url)
        method = str(request.method)
        if method in ("POST", "PUT") and "batchexecute" not in url and "recaptcha" not in url:
            if any(
                k in url.lower()
                for k in ("upload", "media", "video", "aisandbox", "flow.google", "googleapis")
            ):
                ctype = request.headers.get("content-type", "")
                clen = request.headers.get("content-length", "")
                self.other_uploads.append(
                    {
                        "dir": "req",
                        "method": method,
                        "host": urlsplit(url).hostname,
                        "path": urlsplit(url).path[:140],
                        "query_keys": sorted(parse_qs(urlsplit(url).query)),
                        "content_type": ctype[:80],
                        "content_length": clen,
                    }
                )

    async def on_response(self, response: Any) -> None:
        url = str(response.url)
        status = response.status
        if "batchexecute" in url:
            try:
                raw = response.request.post_data_buffer
            except Exception:  # noqa: BLE001
                raw = None
            body = decode_body(raw)
            in_url, in_body = extract_rpc_ids(url, body or "")
            ids = list(dict.fromkeys(in_url + in_body))
            if set(ids) & KNOWN_BILLED:
                self.leaks.append(",".join(ids))
            # Capture non-readonly responses during upload/creation (redacted)
            interesting = [i for i in ids if i not in READONLY_ALLOWLIST]
            if interesting:
                text = ""
                with contextlib.suppress(Exception):
                    text = await response.text()
                uuids = list(dict.fromkeys(re.findall(UUID_RE.pattern.strip("^$"), text)))[:10]
                self.all_rpc_events.append(
                    {
                        "dir": "resp",
                        "ids": ids,
                        "status": status,
                        "len": len(text),
                        "uuids_found": uuids,
                        "preview": re.sub(r"https?://\S+", "<URL>", text[:400]),
                    }
                )
        elif response.request.method in ("POST", "PUT") and any(
            k in url.lower()
            for k in ("upload", "media", "video", "aisandbox", "flow.google", "googleapis")
        ):
            if "recaptcha" not in url:
                preview = ""
                with contextlib.suppress(Exception):
                    t = await response.text()
                    preview = re.sub(r"https?://\S+", "<URL>", t[:300])
                self.other_uploads.append(
                    {
                        "dir": "resp",
                        "status": status,
                        "host": urlsplit(url).hostname,
                        "path": urlsplit(url).path[:140],
                        "preview": preview,
                    }
                )


async def dump_grid_videos(page: Any) -> list[dict[str, Any]]:
    return await page.evaluate(
        """() => {
            const out = [];
            const nodes = document.querySelectorAll('[data-media-id], video, img[data-media-id]');
            const seen = new Set();
            for (const el of nodes) {
                const mid = el.getAttribute('data-media-id') || el.closest('[data-media-id]')?.getAttribute('data-media-id') || '';
                const key = el.tagName + '|' + mid + '|' + (el.className || '').toString().slice(0, 40);
                if (seen.has(key)) continue;
                seen.add(key);
                const src = el.getAttribute('src') || el.getAttribute('poster') || '';
                const m = src.match(/\\/asb\\/([^/?#]+)/);
                out.push({
                    tag: el.tagName.toLowerCase(),
                    media_id: mid,
                    alt: (el.getAttribute('alt') || '').slice(0, 60),
                    has_video_descendant: !!el.querySelector?.('video'),
                    asb_token_len: m ? m[1].length : 0,
                    asb_token_prefix: m ? m[1].slice(0, 12) : '',
                    classes: (el.className || '').toString().slice(0, 80),
                });
                if (out.length >= 25) break;
            }
            return out;
        }"""
    )


async def dump_picker_options(page: Any) -> list[dict[str, Any]]:
    return await page.evaluate(
        """(sel) => {
            const out = [];
            for (const opt of document.querySelectorAll(sel)) {
                const title = opt.querySelector('.asset-title')?.textContent?.trim() || '';
                const img = opt.querySelector('img');
                const vid = opt.querySelector('video');
                const icons = Array.from(opt.querySelectorAll('mat-icon')).map(i => i.textContent?.trim() || '');
                const src = img?.getAttribute('src') || vid?.getAttribute('src') || vid?.getAttribute('poster') || '';
                const m = src.match(/\\/asb\\/([^/?#]+)/);
                out.push({
                    title: title.slice(0, 80),
                    full_text: (opt.innerText || '').trim().replace(/\\s+/g, ' | ').slice(0, 120),
                    has_img: !!img,
                    has_video: !!vid,
                    img_alt: (img?.getAttribute('alt') || '').slice(0, 60),
                    asb_token_prefix: m ? m[1].slice(0, 12) : '',
                    icons,
                    attrs: Array.from(opt.attributes).map(a => `${a.name}=${a.value.slice(0, 40)}`),
                });
                if (out.length >= 20) break;
            }
            return out;
        }""",
        PICKER_OPTION,
    )


async def dump_chips(page: Any) -> list[dict[str, Any]]:
    return await page.evaluate(
        """(sel) => {
            const out = [];
            for (const el of document.querySelectorAll(sel)) {
                const attrs = {};
                for (const a of el.attributes) attrs[a.name] = a.value.slice(0, 80);
                out.push({
                    tag: el.tagName.toLowerCase(),
                    text: (el.textContent || '').trim().slice(0, 80),
                    attrs,
                    icons: Array.from(el.querySelectorAll('mat-icon')).map(i => i.textContent?.trim() || ''),
                    has_img: !!el.querySelector('img'),
                    has_video: !!el.querySelector('video'),
                });
            }
            return out;
        }""",
        MENTION_CHIP,
    )


async def dump_composer_warnings(page: Any) -> dict[str, Any]:
    return await page.evaluate(
        """() => {
            const box = document.querySelector('flow-prompt-box');
            const submit = box?.querySelector("button:has(mat-icon)") || null;
            const buttons = Array.from(box?.querySelectorAll('button') || []).map(b => ({
                disabled: b.disabled,
                aria_disabled: b.getAttribute('aria-disabled'),
                icons: Array.from(b.querySelectorAll('mat-icon')).map(i => i.textContent?.trim() || ''),
                classes: (b.className || '').toString().slice(0, 80),
                text: (b.innerText || '').trim().slice(0, 60),
            }));
            const snacks = Array.from(document.querySelectorAll('mat-snack-bar-container, [role="alert"], .error, .warning')).map(
                e => (e.innerText || '').trim().slice(0, 120)
            ).filter(Boolean);
            return { buttons, snacks };
        }"""
    )


async def click_submit_aborted(page: Any, guard: BillingGuard) -> list[dict[str, Any]]:
    guard.aborted_submits.clear()
    guard.submit_event.clear()
    guard.arm_submit_block = True
    try:
        submit_btn = page.locator(
            "flow-prompt-box button:has(mat-icon:text-is('arrow_forward'))"
        ).last
        visible = await submit_btn.is_visible()
        disabled = await submit_btn.is_disabled() if visible else True
        print(f"[spike] submit button visible={visible} disabled={disabled}", flush=True)
        if not visible or disabled:
            return [{"skipped": True, "visible": visible, "disabled": disabled}]
        await submit_btn.click(timeout=5000)
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(guard.submit_event.wait(), timeout=15.0)
        await page.wait_for_timeout(1500)
        return list(guard.aborted_submits)
    finally:
        guard.arm_submit_block = False


async def run_spike(args: argparse.Namespace) -> dict[str, Any]:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    profile_dir = Path(os.environ["GFLOW_CLI_HOME"]) / f"profile_{args.profile}"
    mp4_path = Path(args.mp4)
    assert profile_dir.exists(), f"missing profile dir {profile_dir}"
    assert mp4_path.exists(), f"missing mp4 {mp4_path}"

    report: dict[str, Any] = {
        "profile": args.profile,
        "existing_project": args.project,
        "existing_video_media_id": args.video_media_id,
        "mp4_size_bytes": mp4_path.stat().st_size,
    }
    guard = BillingGuard()
    if args.video_media_id:
        guard.watched_ids[args.video_media_id] = "EXISTING_VIDEO_ID"

    transport = UiAutomationTransport()
    await transport.setup(profile_dir)
    try:
        page = transport._page  # noqa: SLF001
        assert page is not None
        context = page.context
        await context.route("**/batchexecute**", guard.on_batchexecute_route)
        page.on("request", guard.on_request)
        page.on("response", lambda r: asyncio.create_task(guard.on_response(r)))

        composer = mc.MigratedComposer()

        # --- Phase A: existing project with video ---
        print("[spike] Phase A: opening existing project...", flush=True)
        surface = await composer.ensure_editor_for(page, args.project, needs_classic=True)
        report["phase_a_surface"] = surface
        await page.wait_for_timeout(2000)
        report["phase_a_grid_nodes"] = await dump_grid_videos(page)

        req_omni = GenerateVideoRequest(
            prompt="camera orbits smoothly around the subject",
            mode=Mode.R2V,
            aspect=Aspect.PORTRAIT,
            model=VideoModel.OMNI_1_2_FLASH,
            reference_images=(Path("dummy.png"),),
        )
        await composer.apply_video_settings(page, req_omni)
        await composer.clear_composer(page)
        await page.locator(COMPOSER).first.click()
        await page.keyboard.type("@", delay=120)
        await page.wait_for_timeout(2500)
        opts_at = await dump_picker_options(page)
        report["phase_a_at_options"] = opts_at
        print(f"[spike] Phase A: @ offered {len(opts_at)} options", flush=True)

        # Try picking first video-like option (or first option if any)
        vid_idx = next(
            (
                i
                for i, o in enumerate(opts_at)
                if o["has_video"]
                or any(ic in ("videocam", "movie", "play_arrow", "smart_display") for ic in o["icons"])
                or "video" in o["full_text"].lower()
                or "视频" in o["full_text"]
            ),
            None,
        )
        report["phase_a_video_option_index"] = vid_idx
        if vid_idx is not None:
            for _ in range(vid_idx):
                await page.keyboard.press("ArrowDown")
                await page.wait_for_timeout(150)
            await page.keyboard.press("Enter")
            await page.wait_for_timeout(2500)
            report["phase_a_chips_after_video_pick"] = await dump_chips(page)
            await page.keyboard.type(" camera orbits smoothly", delay=50)
            await page.wait_for_timeout(800)
            report["phase_a_warnings_omni12"] = await dump_composer_warnings(page)
            report["phase_a_submit_omni12"] = await click_submit_aborted(page, guard)
            print(
                f"[spike] Phase A submit (omni-1.2-flash): {len(report['phase_a_submit_omni12'])} captured",
                flush=True,
            )

            # Check Veo 3.1 Lite & Omni Flash compatibility with same chip attached
            for label, vmodel in (
                ("veo_3_1_lite", VideoModel.VEO_3_1_LITE),
                ("omni_flash", VideoModel.OMNI_FLASH),
            ):
                try:
                    req_m = GenerateVideoRequest(
                        prompt="test",
                        mode=Mode.R2V,
                        aspect=Aspect.PORTRAIT,
                        model=vmodel,
                        reference_images=(Path("dummy.png"),),
                    )
                    await composer.apply_video_settings(page, req_m)
                    await page.wait_for_timeout(1200)
                    report[f"phase_a_warnings_{label}"] = await dump_composer_warnings(page)
                    report[f"phase_a_chips_{label}"] = await dump_chips(page)
                except Exception as exc:  # noqa: BLE001
                    report[f"phase_a_warnings_{label}_error"] = f"{type(exc).__name__}: {exc}"
        else:
            await page.keyboard.press("Escape")

        # --- Phase B: reuse or create temp project + local MP4 upload ---
        if args.temp_project:
            temp_pid = args.temp_project
            print(f"[spike] Phase B: reusing temp project {temp_pid}...", flush=True)
        else:
            print("[spike] Phase B: creating temp project for MP4 upload...", flush=True)
            proj = await mc.create_project(page, "spike-ref-video-probe")
            temp_pid = proj.project_id
        report["phase_b_temp_project_id"] = temp_pid
        surface_b = await composer.ensure_editor_for(page, temp_pid, needs_classic=True)
        report["phase_b_surface"] = surface_b
        await composer.apply_video_settings(page, req_omni)

        # Inspect toolbar + menu
        add_btn = page.locator(TOOLBAR_ADD).first
        await add_btn.click(timeout=5000)
        await page.wait_for_timeout(1000)
        menu_items = await page.evaluate(
            """(sel) => Array.from(document.querySelectorAll(sel)).map(el => ({
                text: (el.innerText || '').trim().slice(0, 80),
                icons: Array.from(el.querySelectorAll('mat-icon')).map(i => i.textContent?.trim() || ''),
                role: el.getAttribute('role'),
            }))""",
            f"{OVERLAY} {MENU_ITEM}",
        )
        report["phase_b_toolbar_menu"] = menu_items

        # Check file input accept & upload MP4
        guard.all_rpc_events.clear()
        guard.other_uploads.clear()
        upload_item = page.locator(UPLOAD_MENU_ITEM).first
        async with page.expect_file_chooser(timeout=10_000) as fc_info:
            await upload_item.click(timeout=4000)
        chooser = await fc_info.value
        input_accept = await chooser.element.get_attribute("accept")
        input_multiple = await chooser.element.get_attribute("multiple")
        report["phase_b_file_input"] = {"accept": input_accept, "multiple": input_multiple}
        print(f"[spike] Phase B file input accept={input_accept!r}", flush=True)

        unique_mp4_name = f"spike_ref_{int(time.time())}.mp4"
        await chooser.set_files(
            {
                "name": unique_mp4_name,
                "mimeType": "video/mp4",
                "buffer": mp4_path.read_bytes(),
            }
        )
        # Wait and inspect any overlay / dialog that appears after choosing MP4
        overlay_snapshots: list[dict[str, Any]] = []
        for sec in range(15):
            await page.wait_for_timeout(1000)
            ov_info = await page.evaluate(
                """() => {
                    const panes = Array.from(document.querySelectorAll('.cdk-overlay-pane')).filter(p => p.offsetParent !== null || p.childElementCount > 0);
                    return panes.map(p => ({
                        child_tags: Array.from(p.children).map(c => c.tagName.toLowerCase()),
                        deep_custom_tags: Array.from(p.querySelectorAll('*')).map(e => e.tagName.toLowerCase()).filter(t => t.includes('-')).slice(0, 20),
                        text: (p.innerText || '').trim().slice(0, 300),
                        buttons: Array.from(p.querySelectorAll('button')).map(b => ({
                            text: (b.innerText || '').trim().slice(0, 80),
                            disabled: b.disabled,
                            icons: Array.from(b.querySelectorAll('mat-icon')).map(i => i.textContent?.trim() || ''),
                            classes: (b.className || '').toString().slice(0, 80),
                            aria_label: b.getAttribute('aria-label') || '',
                        })),
                    }));
                }"""
            )
            if ov_info:
                overlay_snapshots.append({"sec": sec, "panes": ov_info})
                if sec == 3:
                    await page.screenshot(path=str(OUT_DIR / "mp4_overlay.png"))
                # Once overlay is steady for a couple seconds, stop polling
                if sec >= 5:
                    break
        report["phase_b_overlay_snapshots"] = overlay_snapshots
        report["phase_b_upload_rpcs_before_confirm"] = list(guard.all_rpc_events)
        report["phase_b_other_uploads_before_confirm"] = list(guard.other_uploads)
        print(f"[spike] Phase B overlay snapshots={len(overlay_snapshots)}", flush=True)

        # If an overlay pane has a confirm/upload/primary button (non-close), try clicking it
        if overlay_snapshots:
            last_panes = overlay_snapshots[-1]["panes"]
            report["phase_b_last_overlay_panes"] = last_panes
            clicked_confirm = False
            for pane in last_panes:
                btns = pane.get("buttons", [])
                # Prefer a non-disabled button without 'close' icon and not the cancel button
                candidate_idx = None
                for idx, b in enumerate(btns):
                    if b["disabled"]:
                        continue
                    if "close" in b["icons"] or "arrow_back" in b["icons"]:
                        continue
                    # Pick the last non-close primary-looking button (often confirm/upload/trim)
                    candidate_idx = idx
                if candidate_idx is not None:
                    report["phase_b_clicked_overlay_btn"] = btns[candidate_idx]
                    await page.locator(".cdk-overlay-pane button").nth(candidate_idx).click(timeout=5000)
                    clicked_confirm = True
                    break
            if clicked_confirm:
                for sec in range(25):
                    await page.wait_for_timeout(1000)
                    ov_cnt = await page.locator(".cdk-overlay-backdrop-showing").count()
                    if ov_cnt == 0 and sec >= 3:
                        break
                    if any(e.get("dir") == "resp" for e in guard.all_rpc_events) and sec >= 6:
                        break
                await page.screenshot(path=str(OUT_DIR / "mp4_after_confirm.png"))

        report["phase_b_upload_rpcs"] = list(guard.all_rpc_events)
        report["phase_b_other_upload_reqs"] = list(guard.other_uploads)
        report["phase_b_grid_after_mp4"] = await dump_grid_videos(page)

        for ev in guard.all_rpc_events:
            for u in ev.get("uuids_found", []):
                if u != temp_pid and u not in guard.watched_ids:
                    guard.watched_ids[u] = f"UPLOADED_MP4_UUID_{len(guard.watched_ids)}"

        # Also upload a tiny PNG if no overlay is blocking
        if await page.locator(".cdk-overlay-backdrop-showing").count() == 0:
            with tempfile.TemporaryDirectory() as td:
                png_path = Path(td) / "tiny_ref.png"
                Image.new("RGB", (512, 512), (40, 120, 200)).save(png_path)
                img_id, img_name = await composer._upload_via_toolbar(page, temp_pid, png_path)
                guard.watched_ids[img_id] = "UPLOADED_IMAGE_ID"
                report["phase_b_uploaded_image"] = {"media_id": img_id, "display_name": img_name}

            await composer.clear_composer(page)
            await page.locator(COMPOSER).first.click()
            await page.keyboard.type("@", delay=120)
            await page.wait_for_timeout(2500)
            opts_b = await dump_picker_options(page)
            report["phase_b_at_options"] = opts_b
            print(f"[spike] Phase B @ options: {len(opts_b)}", flush=True)

            if len(opts_b) >= 2:
                await page.keyboard.press("Enter")
                await page.wait_for_timeout(2000)
                await page.keyboard.type(" @", delay=120)
                await page.wait_for_timeout(2500)
                await page.keyboard.press("ArrowDown")
                await page.wait_for_timeout(200)
                await page.keyboard.press("Enter")
                await page.wait_for_timeout(2000)
                report["phase_b_mixed_chips"] = await dump_chips(page)
                await page.keyboard.type(" cinematic tracking shot", delay=50)
                await page.wait_for_timeout(800)
                report["phase_b_mixed_warnings"] = await dump_composer_warnings(page)
                report["phase_b_mixed_submit"] = await click_submit_aborted(page, guard)
            elif len(opts_b) == 1:
                await page.keyboard.press("Enter")
                await page.wait_for_timeout(2000)
                report["phase_b_single_chips"] = await dump_chips(page)
                await page.keyboard.type(" cinematic tracking shot", delay=50)
                await page.wait_for_timeout(800)
                report["phase_b_single_submit"] = await click_submit_aborted(page, guard)

        report["leaks"] = guard.leaks
    except Exception as exc:  # noqa: BLE001
        report["exception"] = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        await transport.teardown()
        out_path = OUT_DIR / f"report_{time.strftime('%Y%m%d_%H%M%S')}.json"
        out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"[spike] DONE. leaks={len(guard.leaks)} report={out_path}", flush=True)
    return report


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--profile", required=True)
    parser.add_argument("--project", required=True)
    parser.add_argument("--video-media-id", default="")
    parser.add_argument("--mp4", required=True)
    parser.add_argument("--temp-project", default="")
    args = parser.parse_args()
    asyncio.run(run_spike(args))


if __name__ == "__main__":
    main()
