"""Reference video upload, transcode wait, existing-video lookup, and submit guard.

Measured live on flow.google.com (2026-12-02, $0 spikes):
- Local video uploads go through ``POST /upload/v1/flow/upload/video/<project_id>``
  (Google Resumable Upload; final 200 response carries ``x-goog-upload-status: final``
  and JSON with ``mediaId`` and ``workflow.metadata.displayName`` without extension).
- First video upload on an account opens ``<flow-upload-consent-dialog>`` with three
  actions (Cancel / Agree & don't show again / Agree).
- After upload finishes, Flow transcodes the video asynchronously; the ``@`` picker lists
  it without an ``<img>`` thumbnail while processing and renders an ``<img>`` once ready.
- Selecting a video from ``@`` mounts a ``button.chip-container`` carrying a ``videocam``
  ``<mat-icon>`` in the prompt box's media bar (not a text ``.mention-chip``), and a second
  video adds an ``error`` icon and disables submit.
- Submitting with any attached reference video (solo or mixed with reference images) sends
  batchexecute RPC ``jIps6`` with model key ``macaron_cookie_edit``.
"""

# pyright: reportPrivateUsage=false
from __future__ import annotations

import asyncio
import contextlib
import json
import re
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import structlog

from gflow_cli.api.transports._mc_common import (
    ARROW_SETTLE_MS,
    ARROW_STEP_MS,
    FRAME_PICKER_OPEN_S,
    LISTING_READ_BUDGET_S,
    MENU_ITEM,
    PICKER,
    PICKER_OPTION,
    TOOLBAR_ADD,
    UPLOAD_MENU_ITEM,
    UUID_RE,
    VIDEO_REF_SUBMIT_RPC,
    _unique_display_name,
)
from gflow_cli.api.transports._mc_mention_wait import (
    _PICKER_OPEN_JS,
    _SEARCH_MARK_JS,
    _SEARCH_WATCH_JS,
    _await_search_settled,
    _poll,
)
from gflow_cli.api.transports.batchexecute import asb_token, find_record
from gflow_cli.errors import (
    MediaUploadRejectedError,
    ReferenceNotFoundError,
    UiSelectorDriftError,
)

if TYPE_CHECKING:
    from playwright.async_api import Page

log = structlog.get_logger(__name__)

#: Resumable upload path prefix for local video uploads on flow.google.com.
VIDEO_UPLOAD_PATH = "/upload/v1/flow/upload/video/"

#: One-time video rights confirmation dialog and its action buttons (locale-invariant structure).
UPLOAD_CONSENT_DIALOG = "flow-upload-consent-dialog"
UPLOAD_CONSENT_BUTTONS = "flow-upload-consent-dialog mat-dialog-actions button"

#: Prompt-box top media-bar chips (reference video chips carry a ``videocam`` mat-icon).
ANY_MEDIA_CHIP = "flow-prompt-box button.chip-container"
VIDEO_CHIP = "flow-prompt-box button.chip-container:has(mat-icon:text-is('videocam'))"
VIDEO_CHIP_ERROR = (
    "flow-prompt-box button.chip-container"
    ":has(mat-icon:text-is('videocam')):has(mat-icon:text-is('error'))"
)
COMPOSER_CLEAR_BUTTON = "flow-prompt-box button:has(mat-icon:text-is('close'))"

#: Upload and server-side transcode readiness budgets.
VIDEO_UPLOAD_TIMEOUT_S = 180.0
VIDEO_TRANSCODE_READY_S = 90.0
VIDEO_READY_POLL_PAUSE_S = 3.0

_VIDEO_MIME_BY_SUFFIX: dict[str, str] = {
    ".mp4": "video/mp4",
    ".m4v": "video/x-m4v",
    ".mov": "video/quicktime",
    ".3gp": "video/3gpp",
    ".avi": "video/x-msvideo",
}

_PICKER_VIDEO_OPTIONS_JS = """(sel) => {
    return Array.from(document.querySelectorAll(sel)).map(opt => {
        const title = (opt.querySelector('.asset-title')?.textContent || '').trim();
        const img = opt.querySelector('img');
        const src = img?.getAttribute('src') || '';
        const m = src.match(/\\/asb\\/([^/?#=]+)/);
        return {
            title,
            has_img: !!img,
            token: m ? m[1] : '',
        };
    });
}"""

_VIDEO_CHIPS_COUNT_JS = """() => {
    let total = 0;
    let errored = 0;
    for (const chip of document.querySelectorAll('flow-prompt-box button.chip-container')) {
        const icons = Array.from(chip.querySelectorAll('mat-icon')).map(
            i => (i.textContent || '').trim()
        );
        if (icons.includes('videocam')) {
            total += 1;
            if (icons.includes('error')) errored += 1;
        }
    }
    return [total, errored];
}"""

_UUID_FULL_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.I)


def parse_video_upload_response(body_text: str, *, fallback_stem: str = "") -> tuple[str, str]:
    """Extract ``(media_id, display_name)`` from Flow's resumable video upload JSON reply."""
    try:
        parsed: Any = json.loads(body_text)
    except ValueError as exc:
        raise MediaUploadRejectedError(
            detail=f"migrated host: video upload reply was not valid JSON: {body_text[:160]}",
            route=VIDEO_UPLOAD_PATH,
        ) from exc
    if not isinstance(parsed, dict):
        raise MediaUploadRejectedError(
            detail="migrated host: video upload reply JSON was not an object",
            route=VIDEO_UPLOAD_PATH,
        )
    data = cast("dict[str, Any]", parsed)
    media_obj = data.get("media")
    media_id = data.get("mediaId") or (
        cast("dict[str, Any]", media_obj).get("name") if isinstance(media_obj, dict) else None
    )
    if not isinstance(media_id, str) or not _UUID_FULL_RE.match(media_id):
        raise MediaUploadRejectedError(
            detail=f"migrated host: video upload reply carried no valid mediaId: {body_text[:160]}",
            route=VIDEO_UPLOAD_PATH,
        )
    workflow = data.get("workflow")
    meta = cast("dict[str, Any]", workflow).get("metadata") if isinstance(workflow, dict) else None
    raw_name = cast("dict[str, Any]", meta).get("displayName") if isinstance(meta, dict) else None
    display_name = (
        raw_name.strip() if isinstance(raw_name, str) and raw_name.strip() else fallback_stem
    )
    return media_id, display_name


def _as_list(node: object) -> list[Any] | None:
    return cast("list[Any]", node) if isinstance(node, list) else None


def _find_workflow_display_name(node: object, media_id: str) -> str | None:
    """Locate ``displayName`` for ``media_id`` inside a ``Zzl0ze`` project listing payload."""
    items = _as_list(node)
    if items is None:
        return None
    # Observed shape (2026-12-02 spike):
    # [workflow_id, null, null, [display_name, [ts...], null, null, primary_media_id, ...], proj_id]
    if len(items) >= 5 and isinstance(items[0], str) and isinstance(items[4], str):
        if items[4].lower() == media_id.lower() and items[0].strip():
            return items[0].strip()
    for child in items:
        found = _find_workflow_display_name(child, media_id)
        if found is not None:
            return found
    return None


def _extract_record_asb_token(record: list[Any] | None) -> str:
    """Extract the ``/asb/<token>`` thumbnail token from a ``Zzl0ze`` generation record."""
    if record is None:
        return ""
    details = _as_list(record[5]) if len(record) > 5 else None
    if details is not None and len(details) > 10 and isinstance(details[10], str):
        tok = asb_token(details[10])
        if tok:
            return tok
    return ""


def extract_video_ref_from_listing(listing_payload: Any, media_id: str) -> tuple[str, str] | None:
    """Resolve ``(display_name, asb_token)`` for ``media_id`` from a ``Zzl0ze`` listing."""
    if listing_payload is None:
        return None
    display_name = _find_workflow_display_name(listing_payload, media_id)
    record = find_record(listing_payload, want=(2, media_id))
    token = _extract_record_asb_token(record)
    if not display_name and not token:
        return None
    return display_name or "", token


def video_ref_body_problem(
    body: str,
    rpcid: str,
    video_ids: tuple[str, ...],
    other_ref_ids: tuple[str, ...] = (),
) -> str | None:
    """Verify a reference-video submit carries every video & companion reference id."""
    if not body:
        return (
            f"migrated host: the {rpcid} submit body could not be read, so the "
            "reference video could not be confirmed before Flow acted on it"
        )
    if rpcid != VIDEO_REF_SUBMIT_RPC and "_edit" not in body and "_r2v_" not in body:
        return (
            f"migrated host: expected reference-video submit ({VIDEO_REF_SUBMIT_RPC}) "
            f"but got {rpcid} without a reference-video/edit model key — refusing before submit"
        )
    expected = (*video_ids, *other_ref_ids)
    missing = [mid for mid in expected if mid not in body]
    if missing:
        known = {m.lower() for m in expected}
        other = [u for u in UUID_RE.findall(body) if u.lower() not in known]
        return (
            f"migrated host: the {rpcid} submit body is missing {len(missing)} of "
            f"{len(expected)} reference(s) ({', '.join(missing[:3])}; ids in body: "
            f"{', '.join(other[:4]) or 'none'}) — refusing before submit"
        )
    return None


def _match_picker_video_option(
    options: list[dict[str, Any]],
    *,
    name: str,
    token: str = "",
) -> tuple[int | None, bool]:
    """Return ``(index, is_ready)`` for the target video option in the ``@`` picker."""
    if token:
        for idx, opt in enumerate(options):
            if str(opt.get("token", "")) == token:
                return idx, bool(opt.get("has_img"))
    target = name.rstrip("…").strip().casefold()
    if not target:
        return None, False
    for idx, opt in enumerate(options):
        title = str(opt.get("title", "")).rstrip("…").strip().casefold()
        if title == target or (len(target) >= 8 and title.startswith(target)):
            return idx, bool(opt.get("has_img"))
    return None, False


async def count_video_chips(page: Page) -> tuple[int, int]:
    """Return ``(total_video_chips, errored_video_chips)`` in the prompt box."""
    raw: Any = await page.evaluate(_VIDEO_CHIPS_COUNT_JS)
    if isinstance(raw, list):
        items = cast("list[Any]", raw)
        if len(items) == 2:
            return int(items[0]), int(items[1])
    return 0, 0


async def clear_attached_chips(page: Page) -> None:
    """Remove leftover media-bar chips (e.g. from a previous warm-browser job)."""
    if not await page.locator(ANY_MEDIA_CHIP).count():
        return
    clear_btn = page.locator(COMPOSER_CLEAR_BUTTON).first
    if await clear_btn.count() and await clear_btn.is_visible():
        with contextlib.suppress(Exception):
            await clear_btn.click(timeout=3000)
            await page.wait_for_timeout(500)
    # Fallback: dismiss any remaining individual chip-container buttons directly.
    for _ in range(10):
        chips = page.locator(ANY_MEDIA_CHIP)
        if not await chips.count():
            break
        with contextlib.suppress(Exception):
            await chips.first.click(timeout=2000)
            await page.wait_for_timeout(300)


async def _auto_accept_video_consent(page: Page, stop: asyncio.Event) -> None:
    """Automatically accept Flow's one-time video rights dialog ('Agree, don't show again')."""
    while not stop.is_set():
        buttons = page.locator(UPLOAD_CONSENT_BUTTONS)
        count = 0
        with contextlib.suppress(Exception):
            count = await buttons.count()
        if count >= 2:
            # Structural order observed on flow.google.com (2026-12-02):
            # [0]=Cancel, [1]=Agree & don't show again, [2]=Agree.
            target_idx = 1
            with contextlib.suppress(Exception):
                await buttons.nth(target_idx).click(timeout=4000)
                log.info("migrated.video_upload_consent_accepted", button_count=count)
                return
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), timeout=0.5)


async def _open_toolbar_file_chooser(page: Page) -> Any:
    """Click toolbar ``+`` → ``upload`` and return Playwright's FileChooser."""
    add = page.locator(TOOLBAR_ADD).first
    if not await add.count():
        raise UiSelectorDriftError(
            detail="migrated host: toolbar add button missing for video upload (host=migrated)"
        )
    await add.click(timeout=5000)
    item = page.locator(UPLOAD_MENU_ITEM).first
    try:
        await item.wait_for(state="visible", timeout=int(FRAME_PICKER_OPEN_S * 1000))
    except Exception as exc:
        raise UiSelectorDriftError(
            detail=f"migrated host: toolbar upload entry ({MENU_ITEM}) missing (host=migrated)"
        ) from exc
    try:
        async with page.expect_file_chooser(timeout=int(FRAME_PICKER_OPEN_S * 1000)) as fc_info:
            await item.click(timeout=4000)
        return await fc_info.value
    except Exception as exc:
        raise UiSelectorDriftError(
            detail="migrated host: upload entry opened no file chooser for video upload"
        ) from exc


def _make_video_upload_listener(reply: asyncio.Future[tuple[int, str]]) -> Any:
    """Build a Playwright response listener resolving on the final resumable upload reply."""

    async def on_response(response: Any) -> None:
        url = str(getattr(response, "url", ""))
        if VIDEO_UPLOAD_PATH not in url or reply.done():
            return
        status = int(getattr(response, "status", 0) or 0)
        raw_headers = cast("dict[str, str]", getattr(response, "headers", None) or {})
        headers: dict[str, str] = {str(k).lower(): str(v) for k, v in raw_headers.items()}
        is_final = headers.get("x-goog-upload-status", "") == "final" or (
            "upload_id=" in url and status == 200
        )
        if status < 400 and not is_final:
            return
        text = ""
        with contextlib.suppress(Exception):
            text = await response.text()
        if (status >= 400 or text.strip()) and not reply.done():
            reply.set_result((status, text))

    return on_response


async def upload_video_via_toolbar(
    page: Page,
    project_id: str,
    video_path: Path,
    *,
    timeout_s: float = VIDEO_UPLOAD_TIMEOUT_S,
) -> tuple[str, str]:
    """Upload a local reference video via Flow's toolbar and return ``(media_id, display_name)``."""
    from gflow_cli.api.client import validate_video_file  # noqa: PLC0415 - cycle

    await validate_video_file(video_path)
    upload_name = _unique_display_name(video_path)
    mime = _VIDEO_MIME_BY_SUFFIX.get(video_path.suffix.lower(), "video/mp4")
    reply: asyncio.Future[tuple[int, str]] = asyncio.get_running_loop().create_future()
    on_response = _make_video_upload_listener(reply)
    page.on("response", on_response)
    consent_stop = asyncio.Event()
    consent_task: asyncio.Task[None] | None = None
    try:
        chooser = await _open_toolbar_file_chooser(page)
        consent_task = asyncio.create_task(_auto_accept_video_consent(page, consent_stop))
        await chooser.set_files(
            {
                "name": upload_name,
                "mimeType": mime,
                "buffer": await asyncio.to_thread(video_path.read_bytes),
            }
        )
        try:
            status, body_text = await asyncio.wait_for(reply, timeout=timeout_s)
        except TimeoutError as exc:
            raise MediaUploadRejectedError(
                detail=(
                    f"migrated host: video upload did not complete within {timeout_s:.0f}s "
                    f"for {video_path.name}"
                ),
                route=VIDEO_UPLOAD_PATH,
            ) from exc
    finally:
        consent_stop.set()
        if consent_task is not None:
            consent_task.cancel()
            with contextlib.suppress(BaseException):
                await consent_task
        page.remove_listener("response", on_response)

    if status != 200:
        raise MediaUploadRejectedError(
            detail=f"migrated host: video upload returned HTTP {status}: {body_text[:200]}",
            route=VIDEO_UPLOAD_PATH,
        )
    media_id, display_name = parse_video_upload_response(
        body_text, fallback_stem=Path(upload_name).stem
    )
    log.info(
        "migrated.video_ref_uploaded",
        project_id=project_id,
        media_id=media_id,
        display_name=display_name,
    )
    return media_id, display_name


async def _open_and_query_video_picker(page: Page, composer: Any, query: str) -> None:
    """Open the ``@`` picker and type *query* using condition waits instead of fixed sleeps."""

    async def _picker_open() -> bool:
        return bool(await page.evaluate(_PICKER_OPEN_JS, [PICKER, PICKER_OPTION]))

    await composer._caret_to_end(page)
    await page.evaluate(_SEARCH_WATCH_JS)
    await page.keyboard.type("@", delay=120)
    await _poll(page, _picker_open, budget_ms=2000, what="video_picker")
    if query:
        await page.keyboard.type(query, delay=90)
        await page.evaluate(_SEARCH_MARK_JS)
        await _await_search_settled(page)


async def _await_video_chip(page: Page, expect_video_chips: int) -> None:
    """Wait until the video chip lands (or errors) after pressing Enter."""

    async def _landed() -> bool:
        total, errored = await count_video_chips(page)
        return total >= expect_video_chips or errored > 0

    await _poll(page, _landed, budget_ms=2000, what="video_chip")


async def mention_video_option(
    page: Page,
    composer: Any,
    *,
    name: str,
    token: str = "",
    expect_video_chips: int,
    ready_timeout_s: float = VIDEO_TRANSCODE_READY_S,
) -> None:
    """Attach a video via ``@`` picker, waiting until Flow finishes transcoding its thumbnail."""
    query = name.rstrip("…").strip()[:36]
    deadline = time.monotonic() + ready_timeout_s
    last_titles: list[str] = []
    saw_pending = False

    while True:
        await _open_and_query_video_picker(page, composer, query)
        raw_opts: Any = await page.evaluate(_PICKER_VIDEO_OPTIONS_JS, PICKER_OPTION)
        options: list[dict[str, Any]] = (
            cast("list[dict[str, Any]]", raw_opts) if isinstance(raw_opts, list) else []
        )
        last_titles = [str(o.get("title", "")) for o in options]
        idx, is_ready = _match_picker_video_option(options, name=name, token=token)
        if idx is not None and is_ready:
            for _ in range(idx):
                await page.keyboard.press("ArrowDown")
                await page.wait_for_timeout(ARROW_STEP_MS)
            if idx:
                await page.wait_for_timeout(ARROW_SETTLE_MS)
            await page.keyboard.press("Enter")
            await _await_video_chip(page, expect_video_chips)
            total, errored = await count_video_chips(page)
            if errored > 0:
                raise ReferenceNotFoundError(
                    detail=(
                        f"migrated host: Flow marked attached reference video {name!r} with an "
                        "error chip — refusing to submit"
                    )
                )
            if total == expect_video_chips:
                await page.keyboard.type(" ", delay=80)
                return
            log.info(
                "migrated.video_mention_not_committed",
                name=name,
                video_chips=total,
                expected=expect_video_chips,
            )
        else:
            if idx is not None and not is_ready:
                saw_pending = True
                log.info("migrated.video_ref_transcoding", name=name)
            await page.keyboard.press("Escape")
            await page.wait_for_timeout(500)
        if time.monotonic() >= deadline:
            break
        await page.wait_for_timeout(int(VIDEO_READY_POLL_PAUSE_S * 1000))

    state_note = (
        "video is still transcoding on Flow (no thumbnail ready yet)"
        if saw_pending
        else f"picker offered: {', '.join(last_titles[:6]) or '<nothing>'}"
    )
    raise ReferenceNotFoundError(
        detail=(
            f"migrated host: reference video {name!r} did not attach within "
            f"{ready_timeout_s:.0f}s ({state_note})"
        )
    )


async def attach_existing_video_refs(
    page: Page,
    composer: Any,
    project_id: str,
    media_ids: tuple[str, ...],
    *,
    base_video_chips: int = 0,
) -> tuple[str, ...]:
    """Attach existing project videos by ``media_id`` using ``Zzl0ze`` without re-uploading."""
    from gflow_cli.api.transports._mc_submit_observe import read_project_listing  # noqa: PLC0415

    if not media_ids:
        return ()
    listing = await read_project_listing(page, project_id, budget_s=LISTING_READ_BUDGET_S)
    attached: list[str] = []
    for offset, mid in enumerate(media_ids, start=1):
        resolved = extract_video_ref_from_listing(listing, mid)
        if resolved is None:
            raise ReferenceNotFoundError(
                detail=(
                    f"migrated host: reference video {mid} was not found in project "
                    f"{project_id} — pass a local video path or run in the owning project"
                )
            )
        display_name, token = resolved
        await mention_video_option(
            page,
            composer,
            name=display_name,
            token=token,
            expect_video_chips=base_video_chips + offset,
        )
        attached.append(mid)
    log.info("migrated.existing_video_refs_attached", count=len(attached), media_ids=attached)
    return tuple(attached)
