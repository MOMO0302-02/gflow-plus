"""Prompt sending, generation submission, response polling and observation.

A part of `MigratedComposer`, moved byte-identical from
`migrated_composer.py` (#1249 wave 2).
"""

# pyright: reportPrivateUsage=false
from __future__ import annotations

import asyncio
import contextlib
import time
from dataclasses import replace
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import urlsplit

import structlog
from playwright.async_api import Error as PlaywrightError

from gflow_cli.api.dto import GeneratedImage
from gflow_cli.api.transports._mc_common import (
    _CARET_TO_END_JS,
    ABORTED_BEFORE_SEND,
    ASYNC_IMAGE_GRID_GRACE_S,
    ASYNC_IMAGE_GRID_POLL_S,
    BATCHEXECUTE_GLOB,
    COMPOSER,
    COMPOSER_CHIP_SELECTORS,
    DIRECT_COMMAND_SUBMIT_RPC,
    IMAGE_RECOVERY_SETTLE_S,
    IMAGE_REPLY_BUDGET_S,
    IMAGE_STATUS_RPC,
    IMAGE_STATUS_SUBMIT_RPC,
    IMAGE_SUBMIT_RPC,
    LISTING_READ_BUDGET_S,
    LISTING_RPC,
    MIGRATED_PROJECT_URL,
    MODEL_KEY,
    RESULT_URL_GRACE_S,
    STATUS_RPCS,
    SUBMIT_BUTTON,
    SUBMIT_ENABLE_BUDGET_S,
    SUBMIT_ENABLE_POLL_S,
    SUBMIT_REPLY_BUDGET_S,
    SUBMIT_RPCS,
    UPLOAD_RPC,
    VISIBLE_OVERLAY,
    _ClipByPrompt,
    _grid_images,
    _guard_image_submit,
    _image_body_problem,
    _image_body_references,
    _images_from_grid_tiles,
    _ligature,
    _outcome_unknown,
    _raise_if_out_of_credits,
    _recover_images,
    _submit_body_problem,
    body_rpcid,
    body_without_prompt,
    request_body,
    url_rpcids,
)
from gflow_cli.api.transports._mc_error_watch import watch_composer_error
from gflow_cli.api.transports._mc_mention import MentionMixin
from gflow_cli.api.transports._mc_page_guards import insert_prompt_text
from gflow_cli.api.transports._mc_refusal import _submit_refusal
from gflow_cli.api.transports.batchexecute import (
    GenerationRecord,
    RpcError,
    generation_record,
    generation_records_carrying,
    image_records,
    parse_frames,
    rpc_errors,
)
from gflow_cli.api.video import VideoStarted
from gflow_cli.errors import (
    FlowApiError,
    GFlowError,
    TransportTimeoutError,
    UiSelectorDriftError,
    WafRejectionError,
    WireFormatError,
    nothing_submitted,
)

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Collection

    from playwright.async_api import Locator, Page

    from gflow_cli.api.image import GenerateImageRequest
    from gflow_cli.api.video import VideoStartedCallback

log = structlog.get_logger(__name__)

VIDEO_POLL_SILENCE_CHECK_S = 180.0


async def _aborted_by_check(
    route: Any,
    request_check: Callable[[str, str], GFlowError | None] | None,
    rpcid: str | None,
    body: str,
    route_error: asyncio.Future[GFlowError],
) -> bool:
    """Abort a request ``request_check`` refuses, in the browser, and record it unsent.

    The guard judges here, before the request leaves (#1320): the request listener only
    records the same verdict as a backstop, because ending the wait from that event
    would unroute this guard before it runs."""
    verdict = request_check(rpcid, body) if request_check and rpcid else None
    if verdict is None:
        return False
    await route.abort()
    log.warning("migrated.request_refused_before_send", rpc=rpcid)
    if not route_error.done():
        verdict.charged, verdict.next_action, verdict.retryable = "no", "retry", True
        route_error.set_result(verdict)
    return True


def _request_rpcids(url: str, body: str) -> tuple[str, ...]:
    """All rpcids on a batchexecute URL, falling back to the body's first frame."""
    return url_rpcids(url) or ((bid,) if (bid := body_rpcid(body)) else ())


def _check_submit_guard(
    rpcids: tuple[str, ...],
    body: str,
    *,
    submit_rpcs: tuple[str, ...],
    expect_media_id: str | None,
    expect_end_media_id: str | None,
    expect_reference_ids: tuple[str, ...],
    expect_video_ref_ids: tuple[str, ...],
    expect_prompt: str | None,
) -> tuple[str | None, str | None]:
    """Return ``(first_bad_rpcid, problem)`` for the first failing submit frame."""
    for rid in rpcids:
        if rid in submit_rpcs:
            problem = _submit_body_problem(
                rid,
                body,
                expect_media_id=expect_media_id,
                expect_end_media_id=expect_end_media_id,
                expect_reference_ids=expect_reference_ids,
                expect_video_ref_ids=expect_video_ref_ids,
                prompt=expect_prompt,
            )
            if problem is not None:
                return rid, problem
    return (rpcids[-1] if rpcids else None), None


def _aborted_before_send(problem: str, rpcid: str) -> WireFormatError:
    """A submit the route guard aborted in the browser: Flow received and billed nothing."""
    refused = WireFormatError(
        detail=problem, route=f"batchexecute:{rpcid}", remediation_hint=ABORTED_BEFORE_SEND
    )
    refused.charged, refused.next_action, refused.retryable = "no", "retry", True  # #1320
    return refused


def _image_request_listener(
    route_error: asyncio.Future[WireFormatError],
    *,
    guarded: bool,
    problem_of: Callable[[Any], str | None],
    on_dispatched: Callable[[], None] | None = None,
    ogiz0b_seen: list[bool] | None = None,
) -> tuple[Callable[[Any], None], list[WireFormatError]]:
    """The image submit's request listener, and the problems it saw on a guarded run.

    A guarded run's verdict belongs to the route guard, which the request event precedes:
    setting ``route_error`` here would end the wait and unroute the guard before it
    aborts, letting the submit out (#1320). So on a guarded run the listener only records
    the problem, the backstop for a submit no guard saw, raised once the run settles."""
    unguarded: list[WireFormatError] = []

    def on_request(raw_request: Any) -> None:
        url = str(getattr(raw_request, "url", ""))
        if IMAGE_SUBMIT_RPC not in url_rpcids(url) or route_error.done():
            return
        if ogiz0b_seen is not None:
            ogiz0b_seen[0] = True
        problem = problem_of(raw_request)
        if problem is None:
            if not guarded and on_dispatched is not None:
                on_dispatched()
            return
        sent = WireFormatError(detail=problem, route=f"batchexecute:{IMAGE_SUBMIT_RPC}")
        if guarded:
            unguarded.append(sent)
        else:
            route_error.set_result(sent)

    return on_request, unguarded


def _ogiz0b_rpc_error(err: RpcError) -> FlowApiError:
    """Turn an unclassified ``ogiZ0b`` error envelope into a ``FlowApiError`` naming code/reason."""
    route = f"batchexecute:{IMAGE_SUBMIT_RPC}"
    reasons_str = ", ".join(err.reasons)
    is_internal = err.code == 13 or any(r.upper() == "INTERNAL" for r in err.reasons)
    log.warning(
        "migrated.image_submit_rpc_error",
        rpcid=err.rpcid,
        code=err.code,
        reasons=list(err.reasons),
    )
    if is_internal:
        suffix = f": {reasons_str}" if reasons_str else ": INTERNAL"
        return FlowApiError(
            f"Flow image submit failed with transient server error (gRPC {err.code}{suffix})",
            code=err.code,
            route=route,
            charged="maybe",
            next_action="reconcile",
            remediation_hint=(
                "Flow returned a transient server INTERNAL error (gRPC 13), not a "
                "content policy rejection. Check the project in Flow before running it again."
            ),
        )
    detail = (
        f"Flow refused image submit: {reasons_str} (gRPC {err.code})"
        if reasons_str
        else f"Flow refused image submit (gRPC {err.code})"
    )
    return FlowApiError(
        detail,
        code=err.code,
        route=route,
    )


def ogiz0b_reply_images(text: str, request: GenerateImageRequest) -> list[GeneratedImage]:
    """Extract GeneratedImage DTOs from an ogiZ0b batchexecute response.

    Raises refusal exception (ContentPolicyError, WafRejectionError, ModelQuotaReachedError,
    ModelAccessDeniedError) if Flow refused the submit, FlowApiError if Flow returned another
    gRPC error envelope for ``ogiZ0b``, or WireFormatError if no ogiZ0b frame or records were
    returned.
    """
    from gflow_cli.api._flow_characters import (  # noqa: PLC0415 - cycle
        _full_size_media_url,  # pyright: ignore[reportPrivateUsage]
    )

    refusal = _submit_refusal(text, (IMAGE_SUBMIT_RPC,))
    if refusal is not None:
        raise refusal
    parsed = parse_frames(text)
    records = [
        record
        for rpcid, payload in parsed
        if rpcid == IMAGE_SUBMIT_RPC
        for record in image_records(rpcid, payload)
    ]
    if not records:
        rpc_err = next((err for err in rpc_errors(text) if err.rpcid == IMAGE_SUBMIT_RPC), None)
        if rpc_err is not None:
            raise _ogiz0b_rpc_error(rpc_err)
        log.warning(
            "migrated.image_submit_unparsed_reply",
            rpcid=IMAGE_SUBMIT_RPC,
            text_len=len(text),
            parsed_count=len(parsed),
            parsed_rpcids=[p[0] for p in parsed],
        )
        raise WireFormatError(
            detail="migrated image submit returned no ogiZ0b frame",
            route=f"batchexecute:{IMAGE_SUBMIT_RPC}",
        )
    return [
        GeneratedImage(
            media_name=record.media_id,
            workflow_id=record.workflow_id,
            seed=record.seed,
            prompt=record.prompt,
            # #789: the ogiZ0b reply carries no model field. Echoing
            # the request back would report an attribution this host
            # never confirmed — and with a hidden model picker (#788)
            # the selected model can differ from the requested one,
            # making the echo actively wrong on the single field a
            # user would check to find out.
            model_name_type=None,
            aspect_ratio=request.aspect.value,
            # #2086/#2104: details[13] is a bare /asb/ token (512 px preview); request =s0.
            fife_url=_full_size_media_url(record.image_url),
            dimensions=record.dimensions,
            display_name=record.display_name,
        )
        for record in records
    ]


async def _remove_submit_route(page: Page, guard: Callable[..., Awaitable[None]]) -> None:
    try:
        await page.unroute(BATCHEXECUTE_GLOB, guard)
    except Exception as exc:  # noqa: BLE001 - must not mask the real outcome
        log.debug("migrated.submit_unroute_failed", error=type(exc).__name__)


class SubmitObserveMixin(MentionMixin):
    """Prompt sending, generation submission, response polling and observation."""

    # --- prompt + submit --------------------------------------------------------

    async def send_prompt(self, page: Page, prompt: str, *, append: bool = False) -> None:
        """Type the prompt. ``append=True`` keeps what is already in the composer — the
        mention chips an r2v run just attached — and leaves the caret where the last one
        put it, rather than clicking and moving it."""
        composer = page.locator(COMPOSER).first
        if not await composer.count():
            raise UiSelectorDriftError(
                detail=f"migrated host: composer ({COMPOSER}) not found (host=migrated)",
            )
        if not append:
            # _close_pane's docstring names THIS click as the one that surfaced a
            # stuck settings pane as a bare 5 s TimeoutError naming only the composer.
            await self._click(page, composer, named=COMPOSER, timeout=5000)
        # insert_text dispatches input events without key presses: a newline in the
        # prompt lands as text instead of an Enter that might submit early.
        await insert_prompt_text(
            page,
            prompt,
            selector=COMPOSER,
            chip_selectors=COMPOSER_CHIP_SELECTORS,
            caret_to_end_js=_CARET_TO_END_JS,
            refocus=lambda: self._click(page, composer, named=COMPOSER, timeout=5000),
        )
        log.info("migrated.prompt_typed", chars=len(prompt))

    async def submit_and_observe(
        self,
        page: Page,
        *,
        poll_timeout_s: float,
        on_started: VideoStartedCallback | None,
        project_id: str | None,
        expect_media_id: str | None = None,
        expect_end_media_id: str | None = None,
        expect_reference_ids: tuple[str, ...] = (),
        expect_video_ref_ids: tuple[str, ...] = (),
        submit_rpcs: tuple[str, ...] = SUBMIT_RPCS,
        submit_selector: str | None = None,
        request_check: Callable[[str, str], GFlowError | None] | None = None,
        adopt_ids: tuple[str, ...] = (),
        adopt_prompt: str | None = None,
        expect_prompt: str | None = None,
        before_click: Callable[[], None] | None = None,
        on_submit_done: Callable[[], None] | None = None,
        route_error: asyncio.Future[GFlowError] | None = None,
    ) -> GenerationRecord:
        """Click submit, then read the page's own submit / ``jwpduf`` / ``as29s``
        replies until the record is terminal. Fires ``on_started`` as soon as the
        submit reply names the media id — before the poll, as the labs path does.

        ``submit_rpcs``, ``submit_selector`` and ``request_check`` let another surface
        reuse this observer (extend: ``fZytfe``, the editor's own submit button, and a
        verdict on every outgoing ``batchexecute`` request that fails the run at once).

        ``expect_media_id`` (i2v) and ``expect_reference_ids`` (r2v) inspect the
        submit *request* the app sends: its body must carry those ids and the
        matching model key, else the run is a :class:`WireFormatError` — the
        generation the user asked for is not the one Flow is billing. A bound end
        frame (``expect_end_media_id``) switches the submit to the interpolation
        rpc (``nprQif``), whose name travels in the ``f.req`` body rather than the
        URL; that body must carry the interpolation key and both frame ids.

        ``adopt_ids`` are media ids this run uploaded. When Chrome loses the submit reply
        body (#1112), the status poll whose record carries one of them is adopted as the
        submit; each upload is a run-unique copy (18 of 18 distinct reference ids in the
        2026-10-27 spike), so an older clip does not carry it.

        ``adopt_prompt`` does the same job when nothing was uploaded (t2v, one clip, #1141):
        see :class:`_ClipByPrompt`. A caller that passes neither keeps the immediate exit 9."""
        loop = asyncio.get_running_loop()
        submitted: asyncio.Future[GenerationRecord] = loop.create_future()
        if route_error is None:
            route_error = loop.create_future()
        unguarded_verdicts: list[GFlowError] = []
        # Body problems the observer saw; raised only if the route guard did not stop them.
        observed: list[GFlowError] = []
        # (request, rpcid) of each submit sent, to place a reply that names no rpcid.
        submit_requests: list[tuple[Any, str]] = []
        submit_key: dict[str, str] = {}
        clicked_at = 0.0
        by_prompt: _ClipByPrompt | None = None
        # Set when a candidate finishes: the listing does not name a clip still generating
        # (measured 2026-11-05, answered in 3 s without it, twice).
        candidate_seen: asyncio.Future[None] = loop.create_future()

        def on_request(request: Any) -> None:
            url = str(getattr(request, "url", ""))
            if "batchexecute" not in url or route_error.done():
                return
            # The URL `rpcids` param is the normal carrier and is tried first. The
            # body fallback exists because the interpolation submit has been reported
            # without that param; on the account measured 2026-09-17 it DID carry it
            # (`nprQif` in the URL, key `omni_flash_i2v_8s_first_last`), so treat the
            # body as a second carrier rather than the rule — cohorts differ here.
            body = request_body(request)
            rpcids = _request_rpcids(url, body)
            seen_submit_rpcs.update(rpcids)
            for rpcid in rpcids:
                verdict = request_check(rpcid, body) if request_check is not None else None
                if verdict is not None:
                    # The guard aborts first; ending the wait here would unroute it (#1320).
                    unguarded_verdicts.append(verdict)
                    return
                if rpcid not in submit_rpcs:
                    continue
                submit_requests.append((request, rpcid))
                # The prompt comes first in the body, and a prompt can read like a key.
                if key := MODEL_KEY.search(body_without_prompt(body, adopt_prompt)):
                    submit_key["key"] = key.group(0)
                with contextlib.suppress(Exception):
                    problem = _submit_body_problem(
                        rpcid,
                        body,
                        expect_media_id=expect_media_id,
                        expect_end_media_id=expect_end_media_id,
                        expect_reference_ids=expect_reference_ids,
                        expect_video_ref_ids=expect_video_ref_ids,
                        prompt=expect_prompt,
                    )
                    if problem is not None:
                        observed.append(
                            WireFormatError(detail=problem, route=f"batchexecute:{rpcid}")
                        )
                return
            # An unwatched rpcid is RECORDED (`seen_submit_rpcs`, above) but never
            # adopted as our submit. Adopting by body content was tried and removed:
            # the predicate available here (`_i2v_body_problem`) requires `_i2v_` in
            # the key, which `veo_3_1_interpolation_lite` does not contain — so it
            # could never fire for the veo start+end case it was written for — while
            # for the omni `*_i2v_*_first_last` key it matched broadly enough that any
            # future rpc echoing composer state would be adopted, and a parse failure
            # on an adopted id calls `submitted.set_exception` (fatal) rather than
            # `continue`. That trades a named timeout for a hard failure on an
            # already-billed run. Both submit rpcids we have measured — `eb1hJf`
            # (start only) and `nprQif` (start+end, 2026-09-17) — are in SUBMIT_RPCS,
            # so nothing needs adopting; a third one should be measured and added by
            # name, not guessed at from a body.

        # ``terminal``: failed, or done WITH the signed URL. ``done_no_url``: the
        # first status-3 record that has no URL yet (a poll beats the result RPC).
        terminal: asyncio.Future[GenerationRecord] = loop.create_future()
        done_no_url: asyncio.Future[GenerationRecord] = loop.create_future()
        workflow: dict[str, str] = {}
        # The submit rpc whose reply body was lost, while a status poll may still name it.
        lost: dict[str, str] = {}

        def _settle(rec: GenerationRecord) -> None:
            if rec.is_failed or (rec.is_done and rec.video_url):
                if not terminal.done():
                    terminal.set_result(rec)
            elif rec.is_done and not done_no_url.done():
                done_no_url.set_result(rec)

        def _adopt(rid: str, payload: Any) -> None:
            carrying = generation_records_carrying(rid, payload, adopt_ids)
            matches = {r.workflow_id: r for r in carrying}
            if len(matches) > 1:
                ids = ", ".join(sorted(r.media_id for r in matches.values()))
                log.warning("migrated.video_recovery_ambiguous", rpc=rid, media_ids=ids)
                submitted.set_exception(
                    _outcome_unknown(
                        f"migrated host: the {lost['rpc']} submit reply body was lost and "
                        f"{len(matches)} clips carry this run's upload ({ids})"
                    )
                )
            elif matches:
                (rec,) = matches.values()
                _accept(rid, rec)

        def _accept(rid: str, rec: GenerationRecord) -> None:
            workflow["id"] = rec.workflow_id
            log.info(
                "migrated.video_adopted_from_listing"
                if rid == LISTING_RPC
                else "migrated.video_adopted_from_status",
                rpc=rid,
                workflow_id=rec.workflow_id,
                media_id=rec.media_id,
                status=rec.status,
            )
            submitted.set_result(rec)
            _settle(rec)

        def _note_poll(rid: str, payload: Any) -> None:
            assert by_prompt is not None  # noqa: S101 - set in the same branch as `lost`
            refusal = by_prompt.note_poll(rid, payload)
            if refusal is not None:
                submitted.set_exception(refusal)
            elif not candidate_seen.done() and any(
                not rec.is_running for rec in by_prompt.candidates.values()
            ):
                candidate_seen.set_result(None)

        def _decide_by_prompt(listing: Any | None) -> None:
            assert by_prompt is not None  # noqa: S101 - set in the same branch as `lost`
            try:
                _accept(LISTING_RPC, by_prompt.decide(listing))
            except TransportTimeoutError as refusal:
                submitted.set_exception(refusal)

        # Every batchexecute rpcid seen while waiting for the submit reply. A
        # start+end submit may answer on an rpcid this observer does not watch;
        # recording the set turns an unknown-reply timeout from a mystery into a
        # named fact (issue #639).
        seen_submit_rpcs: set[str] = set()

        async def on_response(response: Any) -> None:
            url = str(getattr(response, "url", ""))
            rpcids = url_rpcids(url) if "batchexecute" in url else ()
            if rpcids:
                seen_submit_rpcs.update(rpcids)
            if "batchexecute" not in url:
                return
            # `rpcids == ()` falls through on purpose: the interpolation reply is a
            # bare `batchexecute` with no `rpcids` param, and `parse_frames` recovers
            # its id from the frame itself (measured 2026-09-17).
            if rpcids and not any(r in submit_rpcs or r in STATUS_RPCS for r in rpcids):
                return
            try:
                text = await response.text()
            except Exception:  # noqa: BLE001 - an aborted/streamed body is not our frame
                # #1009/#1010: Chrome can drop a reply body. On the submit reply that
                # loses the workflow id, so no status reply can settle the run either.
                # nprQif answers on a bare URL: tie it to the submit by its request.
                sent = getattr(response, "request", None)
                sub = next((r for r in rpcids if r in submit_rpcs), None) or next(
                    (r for q, r in submit_requests if q is sent), None
                )
                if sub is None or submitted.done():
                    return
                if adopt_prompt is not None and project_id and "key" in submit_key:
                    nonlocal by_prompt
                    by_prompt = _ClipByPrompt(
                        project_id, adopt_prompt, submit_key["key"], clicked_at
                    )
                if adopt_ids or by_prompt is not None:
                    lost["rpc"] = sub
                    log.warning(
                        "migrated.video_submit_reply_lost",
                        rpc=sub,
                        note="submit reply lost; following the clip in the project, no re-submit",
                    )
                else:
                    submitted.set_exception(
                        _outcome_unknown(
                            f"migrated host: the {sub} submit reply arrived but its "
                            "body was unreadable"
                        )
                    )
                return
            refusal = _submit_refusal(text, submit_rpcs)
            # An envelope arriving after an accepted submit is ignored: that run's outcome
            # is already decided, and it now belongs to the terminal wait.
            if refusal is not None and not submitted.done():
                submitted.set_exception(refusal)
                return
            for rid, payload in parse_frames(text):
                # Record the id the FRAME names, not just the URL's. The interpolation
                # reply arrives on a bare `batchexecute` with no `rpcids` param, so a
                # URL-only diagnostic reports "rpcs seen: none" for the very reply shape
                # whose absence it is trying to explain (#639).
                seen_submit_rpcs.add(rid)
                if rid in submit_rpcs and not submitted.done():
                    try:
                        rec = generation_record(rid, payload)
                    except WireFormatError as exc:
                        submitted.set_exception(exc)
                        return
                    workflow["id"] = rec.workflow_id
                    log.info(
                        "migrated.submit_observed",
                        rpc=rid,
                        workflow_id=rec.workflow_id,
                        media_id=rec.media_id,
                        status=rec.status,
                    )
                    submitted.set_result(rec)
                    _settle(rec)
                elif rid in STATUS_RPCS and lost and not workflow and not submitted.done():
                    if by_prompt is not None:
                        _note_poll(rid, payload)
                    else:
                        _adopt(rid, payload)
                elif rid in STATUS_RPCS and workflow:
                    try:
                        rec = generation_record(rid, payload, workflow_id=workflow["id"])
                    except WireFormatError:
                        continue
                    log.info("migrated.status", rpc=rid, status=rec.status, bytes=rec.size_bytes)
                    _settle(rec)

        page.on("response", on_response)

        async def guard(route: Any, request: Any) -> None:
            """Abort a wrong submit BEFORE it leaves the browser (#1178): the observer
            above only sees a request already on its way to Flow, which bills it."""
            rpcid: str | None = None
            try:
                body = request_body(request)
                rpcids = _request_rpcids(str(getattr(request, "url", "")), body)
                for rid in rpcids:
                    rpcid = rid
                    if await _aborted_by_check(route, request_check, rid, body, route_error):
                        return
                rpcid, problem = _check_submit_guard(
                    rpcids,
                    body,
                    submit_rpcs=submit_rpcs,
                    expect_media_id=expect_media_id,
                    expect_end_media_id=expect_end_media_id,
                    expect_reference_ids=expect_reference_ids,
                    expect_video_ref_ids=expect_video_ref_ids,
                    expect_prompt=expect_prompt,
                )
            except Exception as exc:  # noqa: BLE001 - an unsettled route hangs the page
                problem = (
                    f"migrated host: the {rpcid} submit could not be checked ({type(exc).__name__})"
                    if rpcid is not None and rpcid in submit_rpcs
                    else None
                )
            if problem is None:
                # fallback, not continue_: an outer guard (extend) must still see it.
                await route.fallback()
                return
            await route.abort()
            log.warning("migrated.submit_refused_before_send", rpc=rpcid)
            if not route_error.done():
                route_error.set_result(_aborted_before_send(problem, str(rpcid)))

        # Both are ALWAYS armed, t2v included: a stale End chip makes the app submit
        # `nprQif` on a run that asked for no end frame. The route guard is where refusing
        # is free (the request never leaves); the observer is the backstop for a request
        # the route never saw, whose verdict lands once the run settles or times out.
        # Gating on `expect_media_id` once left `_r2v_body_problem` unreached live.
        page.on("request", on_request)
        try:
            await page.route(BATCHEXECUTE_GLOB, guard)
            submit = (
                page.locator(submit_selector).first
                if submit_selector
                else page.locator("button").filter(has=_ligature(page, "arrow_forward")).first
            )
            submit_named = submit_selector or "arrow_forward"
            await self._await_submit_enabled(
                page,
                submit,
                missing=(
                    f"migrated host: the submit button ({submit_named}) is missing "
                    "after the prompt was typed (host=migrated)"
                ),
                disabled=(
                    f"migrated host: the submit button ({submit_named}) stayed disabled for "
                    f"{SUBMIT_ENABLE_BUDGET_S:.0f}s after the prompt was typed (host=migrated)"
                ),
            )
            deadline = time.monotonic() + poll_timeout_s
            clicked_at = time.time()
            if route_error.done():
                raise route_error.result()
            # The credit-spending click: a bare timeout here leaves "did it submit?"
            # unanswerable, which is the worst place in this driver to lose attribution.
            await self._click_submit(page, submit, before_click=before_click)
            log.info("migrated.submit_clicked")
            budget = min(SUBMIT_REPLY_BUDGET_S, poll_timeout_s)
            await asyncio.wait(
                {submitted, route_error, candidate_seen},
                timeout=budget,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if by_prompt is not None and by_prompt.candidates and not submitted.done():
                await asyncio.wait(
                    {submitted, route_error, candidate_seen},
                    timeout=max(0.0, deadline - time.monotonic()),
                    return_when=asyncio.FIRST_COMPLETED,
                )
            if lost and not submitted.done() and not route_error.done() and project_id:
                # No poll named it (their bodies can be lost too): the project listing,
                # read in a tab opened only now, after the upload's file chooser is done.
                listing = await self._read_listing(
                    page,
                    project_id,
                    budget_s=max(0.0, min(LISTING_READ_BUDGET_S, deadline - time.monotonic())),
                )
                if by_prompt is not None and not submitted.done():
                    _decide_by_prompt(listing)
                elif listing is not None and not submitted.done():
                    _adopt(LISTING_RPC, listing)
            if lost and not submitted.done() and not route_error.done():
                # The clip is being made; a status poll may still name it before the deadline.
                await asyncio.wait(
                    {submitted, route_error},
                    timeout=max(0.0, deadline - time.monotonic()),
                    return_when=asyncio.FIRST_COMPLETED,
                )
            if route_error.done():
                # The request is inspected before its reply lands, so a wrong body is
                # named as such and not as whatever the reply then says.
                raise route_error.result()
            if unguarded_verdicts:  # it left the browser unguarded: Flow may have billed it
                raise unguarded_verdicts[0]
            if observed:
                raise observed[0]  # the route did not stop it: sent, and Flow bills it
            if not submitted.done() and lost:
                where = MIGRATED_PROJECT_URL.format(project_id=project_id) if project_id else "Flow"
                raise _outcome_unknown(
                    f"migrated host: the {lost['rpc']} submit reply arrived but its body was "
                    f"unreadable, and no status reply named a clip carrying this run's upload "
                    f"within {poll_timeout_s:.0f}s; it may still finish in {where}"
                )
            if not submitted.done():
                seen = ", ".join(sorted(seen_submit_rpcs)) or "none"
                raise _outcome_unknown(
                    f"migrated host: no {'/'.join(submit_rpcs)} reply within "
                    f"{budget:.0f}s of clicking submit (rpcs seen: {seen})"
                )
            first = submitted.result()
            started = VideoStarted(
                media_id=first.media_id,
                project_id=project_id or first.project_id,
                flow_operation_id=first.workflow_id,
                workflow_id=first.workflow_id,
            )
            if on_started is not None:
                maybe = on_started(started)
                if asyncio.iscoroutine(maybe):
                    await maybe
            # The submit is confirmed by Flow: remove request-side route guards before
            # releasing the submit gate so sibling tabs can submit cleanly while this
            # tab quietly observes `jwpduf`/`as29s` until completion.
            if on_submit_done is not None:
                page.remove_listener("request", on_request)
                await _remove_submit_route(page, guard)
                on_submit_done()
            resolved_pid = project_id or first.project_id
            on_silence = (
                (
                    lambda: self._recover_terminal_from_listing(
                        page,
                        project_id=resolved_pid,
                        workflow_id=first.workflow_id,
                        media_id=first.media_id,
                    )
                )
                if resolved_pid
                else None
            )
            final = await self._await_terminal(
                terminal,
                done_no_url,
                deadline=deadline,
                workflow_id=first.workflow_id,
                on_silence=on_silence,
            )
            log.info(
                "migrated.result",
                status=final.status,
                done=final.is_done,
                url_host=urlsplit(final.video_url).hostname if final.video_url else None,
                bytes=final.size_bytes,
            )
            return final
        finally:
            # A submit reply that failed to parse sets an exception on `submitted`;
            # when the body assertion raised first, nobody read it, and asyncio would
            # log "Future exception was never retrieved" at GC. Consume it.
            if submitted.done() and not submitted.cancelled():
                submitted.exception()
            page.remove_listener("response", on_response)
            page.remove_listener("request", on_request)
            await _remove_submit_route(page, guard)

    async def _click_submit(
        self,
        page: Page,
        submit: Locator,
        *,
        before_click: Callable[[], None] | None,
    ) -> None:
        """Invoke *before_click* (stray-submit guard) then click the Generate button."""
        if before_click is not None:
            before_click()
        await self._click(page, submit, named=SUBMIT_BUTTON, timeout=5000)

    async def _read_listing(self, page: Page, project_id: str, *, budget_s: float) -> Any | None:
        """The project's ``Zzl0ze`` payload; see :func:`read_project_listing`."""
        return await read_project_listing(page, project_id, budget_s=budget_s)

    async def _verify_submit_target(self, page: Page, submit: Locator) -> None:
        """Prove the submit button is visible and receives pointer events."""
        try:
            if not await submit.is_visible():
                raise RuntimeError("image submit button is not visible")
            # The JS hit-test reads viewport coordinates; a below-the-fold submit
            # would fail it even though Playwright's click auto-scrolls. Bring the
            # button into the viewport the gate is about to measure.
            await submit.scroll_into_view_if_needed()
            box = await submit.bounding_box()
            if not isinstance(box, dict) or not all(
                isinstance(box.get(key), (int, float)) for key in ("x", "y", "width", "height")
            ):
                raise RuntimeError("image submit button has no usable bounding box")
            state: Any = await page.evaluate(
                """
                ({x, y}) => {
                    // #778's closed vocabulary: tag + framework class tokens. Never the
                    // id or the raw class list, which carry account identifiers (#890).
                    const describe = (element) => {
                        if (!element) return null;
                        const cls = [...element.classList]
                            .filter((c) => /^(cdk|mat|mdc|flow|glue)-/.test(c))
                            .slice(0, 3);
                        return element.tagName.toLowerCase() +
                            (cls.length ? '.' + cls.join('.') : '');
                    };
                    const submit = [...document.querySelectorAll('button')].find((button) =>
                        [...button.querySelectorAll('mat-icon')].some((icon) =>
                            (icon.textContent || '').trim() === 'arrow_forward'));
                    const top = document.elementFromPoint(x, y);
                    const topButton = top?.closest?.('button');
                    const target = Boolean(
                        submit &&
                        (top === submit || submit.contains(top) || topButton === submit)
                    );
                    return {
                        target,
                        top: describe(top),
                    };
                }
                """,
                {
                    "x": float(box["x"]) + float(box["width"]) / 2,
                    "y": float(box["y"]) + float(box["height"]) / 2,
                },
            )
        except UiSelectorDriftError:
            raise
        except Exception as error:
            detail = await self._ui_failure_detail(
                page,
                phase="pre_submit_button_gate",
                selector="button -> arrow_forward",
                detail=(
                    "migrated host: image submit button failed the visibility or pointer "
                    "target check (host=migrated)"
                ),
                error=error,
            )
            raise UiSelectorDriftError(detail=detail) from error
        state_dict: dict[str, Any] = cast(dict[str, Any], state) if isinstance(state, dict) else {}
        if not state_dict.get("target"):
            blocker = state_dict.get("top")
            detail = await self._ui_failure_detail(
                page,
                phase="pre_submit_button_gate",
                selector="button -> arrow_forward",
                detail=(
                    "migrated host: an unexpected element receives pointer events at the "
                    f"image submit target (blocker={blocker}) (host=migrated)"
                ),
                error="submit target is covered",
            )
            raise UiSelectorDriftError(detail=detail)

    async def _await_submit_enabled(
        self, page: Page, submit: Locator, *, disabled: str, missing: str | None = None
    ) -> None:
        """Wait for the submit button to be clickable; nothing has been sent yet (#1320).

        A credit shortfall and a moved frontend look identical here (the button is gone
        or never enables), so each give-up asks which one BEFORE naming a culprit:
        reporting a short balance as selector drift sends the user to file a frontend bug
        that no code change can fix."""
        with nothing_submitted():
            if missing is not None and not await submit.count():
                await _raise_if_out_of_credits(page)
                raise UiSelectorDriftError(detail=missing)
            enable_deadline = time.monotonic() + SUBMIT_ENABLE_BUDGET_S
            while not await submit.is_enabled():
                if time.monotonic() >= enable_deadline:
                    await _raise_if_out_of_credits(page)
                    raise UiSelectorDriftError(detail=disabled)
                await asyncio.sleep(SUBMIT_ENABLE_POLL_S)

    async def _pre_submit_gate(self, page: Page) -> Any:
        """Prove the composer is clear and submit is present and hit-testable.

        Runs before any network observer arms. Enablement is waited on

        downstream by the submit path itself (with the out-of-credits
        interrogation); this gate refuses missing/covered targets first.
        """
        with nothing_submitted():  # #1320: a gate before any request leaves
            await self._dismiss_cookie_bar(page)
            blockers = self._blocking_overlays(page)
            remaining = await blockers.count()
            if remaining:
                detail = await self._ui_failure_detail(
                    page,
                    phase="pre_submit_overlay_gate",
                    selector=VISIBLE_OVERLAY,
                    detail=(
                        f"migrated host: {remaining} blocking overlay(s) remain before image "
                        "Generate (host=migrated)"
                    ),
                    error=f"{remaining} blocking overlay(s)",
                )
                raise UiSelectorDriftError(detail=detail)
            submit = page.locator("button").filter(has=_ligature(page, "arrow_forward")).first
            if not await submit.count():
                await _raise_if_out_of_credits(page)
                detail = await self._ui_failure_detail(
                    page,
                    phase="pre_submit_button_gate",
                    selector="button -> arrow_forward",
                    detail="migrated host: image submit button is missing (host=migrated)",
                    error="submit button missing",
                )
                raise UiSelectorDriftError(detail=detail)
            await self._verify_submit_target(page, submit)
            return submit

    async def submit_images_and_observe(
        self,
        page: Page,
        request: GenerateImageRequest,
        *,
        reference_ids: tuple[str, ...] = (),
        entity_ids: tuple[str, ...] = (),
        before_click: Callable[[], None] | None = None,
        on_submit_done: Callable[[], None] | None = None,
        exclude_media_ids: Collection[str] = (),
    ) -> list[GeneratedImage]:
        """Submit Image mode and decode the completed ``ogiZ0b`` reply.

        ``reference_ids`` (media) and ``entity_ids`` (characters) are the EXACT reference
        set the submit may carry: missing or extra ids abort it before Flow acts (#723).
        """
        # Complete all UI gates before registering network observers or clicking
        # Generate. A deterministic DOM failure therefore cannot spend a request or
        # enter the transport retry loop.
        submit = await self._pre_submit_gate(page)
        loop = asyncio.get_running_loop()
        result: asyncio.Future[list[GeneratedImage]] = loop.create_future()
        route_error: asyncio.Future[WireFormatError] = loop.create_future()
        body_lost: asyncio.Future[None] = loop.create_future()
        grid = await _grid_images(page)
        # References and characters already exist; a late-listed upload is not output.
        baseline = (
            None if grid is None else {*grid, *reference_ids, *entity_ids, *exclude_media_ids}
        )
        notify_submit_done = _once_callback(on_submit_done)
        guarded = bool(reference_ids or entity_ids)
        ogiz0b_seen = [False]
        on_request, unguarded_problem = _image_request_listener(
            route_error,
            guarded=guarded,
            problem_of=lambda raw: _image_body_problem(
                request_body(raw), reference_ids, request.model, entity_ids
            ),
            on_dispatched=notify_submit_done,
            ogiz0b_seen=ogiz0b_seen,
        )
        async_activity = asyncio.Event()
        on_response = _make_image_response_handler(
            request=request,
            result=result,
            body_lost=body_lost,
            ogiz0b_seen=ogiz0b_seen,
            async_activity=async_activity,
        )
        guard = _make_image_submit_guard(
            request=request,
            reference_ids=reference_ids,
            entity_ids=entity_ids,
            route_error=route_error,
            on_dispatched=notify_submit_done,
        )

        page.on("request", on_request)
        page.on("response", on_response)
        grid_task: asyncio.Task[None] | None = None
        try:
            if guarded:
                await page.route(_is_image_submit, guard)
            await self._await_submit_enabled(
                page, submit, disabled="migrated host: image submit stayed disabled (host=migrated)"
            )
            async with watch_composer_error(
                page, watch=request.count == 1, lost=body_lost.done
            ) as composer_err:
                await self._click_submit(page, submit, before_click=before_click)
                if baseline is not None:
                    grid_task = asyncio.create_task(
                        _watch_async_image_grid(
                            page=page,
                            request=request,
                            baseline=baseline,
                            exclude_media_ids=exclude_media_ids,
                            result=result,
                            route_error=route_error,
                            body_lost=body_lost,
                            ogiz0b_seen=ogiz0b_seen,
                            async_activity=async_activity,
                        )
                    )
                done, _ = await asyncio.wait(
                    {result, route_error, body_lost, composer_err},
                    timeout=IMAGE_REPLY_BUDGET_S,
                    return_when=asyncio.FIRST_COMPLETED,
                )
            return await _resolve_image_observe_outcome(
                page=page,
                request=request,
                done=done,
                result=result,
                route_error=route_error,
                body_lost=body_lost,
                composer_err=composer_err,
                unguarded_problem=unguarded_problem,
                baseline=baseline,
                exclude_media_ids=exclude_media_ids,
            )
        finally:
            await _cleanup_image_observe(
                page=page,
                grid_task=grid_task,
                result=result,
                on_request=on_request,
                on_response=on_response,
                guarded=guarded,
                guard=guard,
            )

    async def _recover_terminal_from_listing(
        self,
        page: Page,
        *,
        project_id: str,
        workflow_id: str,
        media_id: str,
    ) -> GenerationRecord | None:
        """Read ``Zzl0ze`` in a companion tab to rescue a stalled background poll."""
        payload = await self._read_listing(
            page, project_id, budget_s=min(LISTING_READ_BUDGET_S, 20.0)
        )
        if payload is None:
            return None
        for key in ({"workflow_id": workflow_id}, {"media_id": media_id}):
            try:
                rec = generation_record(LISTING_RPC, payload, **key)
            except WireFormatError:
                continue
            if rec.is_done or rec.is_failed:
                # #948: Zzl0ze carries an unsigned lh3 URL that 302s; clear it so
                # composer.download() resolves a fresh signed as29s URL via read_clip.
                if rec.is_done and rec.video_url and "Signature=" not in rec.video_url:
                    rec = replace(rec, video_url=None)
                log.info(
                    "migrated.terminal_recovered_from_listing",
                    project_id=project_id,
                    workflow_id=workflow_id,
                    media_id=rec.media_id,
                    status=rec.status,
                )
                return rec
        return None

    @staticmethod
    async def _await_terminal(
        terminal: asyncio.Future[GenerationRecord],
        done_no_url: asyncio.Future[GenerationRecord],
        *,
        deadline: float,
        workflow_id: str,
        on_silence: Callable[[], Awaitable[GenerationRecord | None]] | None = None,
        silence_s: float = VIDEO_POLL_SILENCE_CHECK_S,
        route_error: asyncio.Future[GFlowError] | None = None,
    ) -> GenerationRecord:
        """Wait for a terminal record; consults ``on_silence`` on background poll stalls
        or timeout, and gives a done-without-URL record a short grace window."""
        remaining = max(deadline - time.monotonic(), 0.01)
        done: set[asyncio.Future[GenerationRecord]] = set()
        if on_silence is not None and silence_s > 0 and remaining > silence_s:
            done, _ = await asyncio.wait(
                {terminal, done_no_url}, timeout=silence_s, return_when=asyncio.FIRST_COMPLETED
            )
            if not done:
                if (recovered := await on_silence()) is not None:
                    return recovered
                remaining = max(deadline - time.monotonic(), 0.01)
        if not done:
            done, _ = await asyncio.wait(
                {terminal, done_no_url}, timeout=remaining, return_when=asyncio.FIRST_COMPLETED
            )
        if terminal.done():
            return terminal.result()
        if not done:
            if on_silence is not None and (recovered := await on_silence()) is not None:
                return recovered
            raise _outcome_unknown(
                f"migrated host: generation {workflow_id} was not terminal within the poll timeout"
            )
        grace = min(RESULT_URL_GRACE_S, max(deadline - time.monotonic(), 0.01))
        try:
            return await asyncio.wait_for(terminal, timeout=grace)
        except TimeoutError:
            log.info("migrated.result_url_not_observed", grace_s=grace)
            return done_no_url.result()


_ASYNC_ACTIVITY_RPCS = frozenset((*STATUS_RPCS, IMAGE_STATUS_SUBMIT_RPC, DIRECT_COMMAND_SUBMIT_RPC))
_IGNORED_IMAGE_REFUSAL_RPCS = frozenset((LISTING_RPC, UPLOAD_RPC))
_IMAGE_REFUSAL_RPCS = frozenset(
    (IMAGE_STATUS_SUBMIT_RPC, IMAGE_STATUS_RPC, DIRECT_COMMAND_SUBMIT_RPC)
)


def _is_image_submit(url: str) -> bool:
    return IMAGE_SUBMIT_RPC in url_rpcids(url)


def _once_callback(fn: Callable[[], None] | None) -> Callable[[], None]:
    called = False

    def _call() -> None:
        nonlocal called
        if not called and fn is not None:
            called = True
            fn()

    return _call


async def _handle_ogiz0b_response(
    response: Any,
    request: GenerateImageRequest,
    result: asyncio.Future[list[GeneratedImage]],
    body_lost: asyncio.Future[None],
) -> None:
    status = int(getattr(response, "status", 0) or 0)
    if status != 200:
        if not result.done():
            result.set_exception(
                WireFormatError(
                    detail=f"migrated image submit answered HTTP {status}",
                    status=status,
                    route=f"batchexecute:{IMAGE_SUBMIT_RPC}",
                )
            )
        return
    try:
        text = await response.text()
    except Exception:  # noqa: BLE001 - a raw Playwright error here was retried (#1010)
        if not body_lost.done():
            body_lost.set_result(None)
        return
    try:
        images = ogiz0b_reply_images(text, request)
    except Exception as exc:  # noqa: BLE001 - delivered through the waiting future
        if not result.done():
            result.set_exception(exc)
        return
    if not result.done():
        result.set_result(images)


async def _handle_non_ogiz0b_response(
    response: Any,
    rpcids: tuple[str, ...],
    result: asyncio.Future[list[GeneratedImage]],
    async_activity: asyncio.Event,
) -> None:
    if int(getattr(response, "status", 0) or 0) != 200:
        return
    if not _ASYNC_ACTIVITY_RPCS.isdisjoint(rpcids):
        async_activity.set()
    if rpcids and set(rpcids).issubset(_IGNORED_IMAGE_REFUSAL_RPCS):
        return
    try:
        text = await response.text()
    except Exception:  # noqa: BLE001 - ignore transient non-ogiZ0b read errors
        return
    parsed = parse_frames(text)
    if any(rid in _ASYNC_ACTIVITY_RPCS for rid, _ in parsed):
        async_activity.set()
    err_rpcs = (
        err.rpcid for err in rpc_errors(text) if err.rpcid not in _IGNORED_IMAGE_REFUSAL_RPCS
    )
    candidate_rpcs = tuple(
        dict.fromkeys(
            [
                *(rid for rid, _ in parsed if rid not in _IGNORED_IMAGE_REFUSAL_RPCS),
                *err_rpcs,
            ]
        )
    )
    if candidate_rpcs:
        refusal = _submit_refusal(text, candidate_rpcs, generation_record_exempts=False)
        if refusal is not None and not result.done():
            # Allow explicit WAF rejections on unknown/new submit RPCs (e.g. Flow rollout),
            # while ignoring non-WAF refusals from unrelated background RPCs.
            if isinstance(refusal, WafRejectionError) or not _IMAGE_REFUSAL_RPCS.isdisjoint(
                candidate_rpcs
            ):
                result.set_exception(refusal)


def _make_image_response_handler(
    *,
    request: GenerateImageRequest,
    result: asyncio.Future[list[GeneratedImage]],
    body_lost: asyncio.Future[None],
    ogiz0b_seen: list[bool],
    async_activity: asyncio.Event,
) -> Callable[[Any], Awaitable[None]]:
    async def on_response(response: Any) -> None:
        if result.done() or body_lost.done():
            return
        url = str(getattr(response, "url", ""))
        rpcids = url_rpcids(url)
        if IMAGE_SUBMIT_RPC in rpcids:
            ogiz0b_seen[0] = True
            await _handle_ogiz0b_response(response, request, result, body_lost)
            return
        if "batchexecute" in url:
            await _handle_non_ogiz0b_response(response, rpcids, result, async_activity)

    return on_response


async def _fresh_grid_tiles(
    page: Page, baseline: set[str], exclude_media_ids: Collection[str]
) -> dict[str, str]:
    effective = {*baseline, *exclude_media_ids}
    grid_now = await _grid_images(page)
    return {u: src for u, src in grid_now.items() if u not in effective} if grid_now else {}


async def _watch_async_image_grid(
    *,
    page: Page,
    request: GenerateImageRequest,
    baseline: set[str],
    exclude_media_ids: Collection[str],
    result: asyncio.Future[list[GeneratedImage]],
    route_error: asyncio.Future[WireFormatError],
    body_lost: asyncio.Future[None],
    ogiz0b_seen: list[bool],
    async_activity: asyncio.Event,
) -> None:
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(async_activity.wait(), timeout=ASYNC_IMAGE_GRID_GRACE_S)
    while not (result.done() or route_error.done() or body_lost.done() or ogiz0b_seen[0]):
        fresh = await _fresh_grid_tiles(page, baseline, exclude_media_ids)
        if len(fresh) == request.count and all(fresh.values()):
            await asyncio.sleep(IMAGE_RECOVERY_SETTLE_S)
            if result.done() or ogiz0b_seen[0]:
                return
            fresh = await _fresh_grid_tiles(page, baseline, exclude_media_ids)
            if len(fresh) == request.count and all(fresh.values()) and not result.done():
                images = await _images_from_grid_tiles(page, request, fresh)
                log.info("migrated.image_observed_from_grid", count=len(images))
                if not result.done():
                    result.set_result(images)
                return
        await asyncio.sleep(ASYNC_IMAGE_GRID_POLL_S)


def _make_image_submit_guard(
    *,
    request: GenerateImageRequest,
    reference_ids: tuple[str, ...],
    entity_ids: tuple[str, ...],
    route_error: asyncio.Future[WireFormatError],
    on_dispatched: Callable[[], None],
) -> Callable[[Any, Any], Awaitable[None]]:
    async def guard(route: Any, raw_request: Any) -> None:
        try:
            problem = await _guard_image_submit(
                route, raw_request, reference_ids, request.model, entity_ids
            )
        except Exception as exc:  # noqa: BLE001 - an unsettled route hangs the page
            with contextlib.suppress(Exception):
                await route.abort()
            problem = f"migrated host: image submit could not be checked ({type(exc).__name__})"
        found = _image_body_references(request_body(raw_request))
        log.info(
            "migrated.image_submit_guarded",
            outcome="aborted" if problem else "passed",
            references=len(reference_ids),
            characters=len(entity_ids),
            body_media=None if found is None else len(found[0]),
            body_characters=None if found is None else len(found[1]),
        )
        if problem is None:
            on_dispatched()
            return
        if not route_error.done():
            route_error.set_result(_aborted_before_send(problem, IMAGE_SUBMIT_RPC))

    return guard


async def _resolve_image_observe_outcome(
    *,
    page: Page,
    request: GenerateImageRequest,
    done: set[asyncio.Future[Any]],
    result: asyncio.Future[list[GeneratedImage]],
    route_error: asyncio.Future[WireFormatError],
    body_lost: asyncio.Future[None],
    composer_err: asyncio.Future[TransportTimeoutError] | None = None,
    unguarded_problem: list[WireFormatError],
    baseline: set[str] | None,
    exclude_media_ids: Collection[str],
) -> list[GeneratedImage]:
    del done
    if route_error.done():
        raise route_error.result()
    if unguarded_problem:  # it left the browser: Flow may have billed it
        raise unguarded_problem[0]
    if body_lost.done():
        effective_baseline = None if baseline is None else {*baseline, *exclude_media_ids}
        return await _recover_images(page, request, effective_baseline)
    if not result.done():
        if composer_err is not None and composer_err.done():
            raise composer_err.result()
        raise _outcome_unknown(
            f"migrated host: no {IMAGE_SUBMIT_RPC} image result within "
            f"{IMAGE_REPLY_BUDGET_S:.0f}s of clicking submit"
        )
    return result.result()


async def _cleanup_image_observe(
    *,
    page: Page,
    grid_task: asyncio.Task[None] | None,
    result: asyncio.Future[list[GeneratedImage]],
    on_request: Callable[[Any], None],
    on_response: Callable[[Any], Awaitable[None]],
    guarded: bool,
    guard: Callable[[Any, Any], Awaitable[None]],
) -> None:
    if grid_task is not None:
        if not grid_task.done():
            grid_task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await grid_task
    if result.done() and not result.cancelled():
        result.exception()
    page.remove_listener("request", on_request)
    page.remove_listener("response", on_response)
    if guarded:
        try:
            await page.unroute(_is_image_submit, guard)
        except Exception as exc:  # noqa: BLE001 - must not mask the real outcome
            log.debug("migrated.image_submit_unroute_failed", error=type(exc).__name__)


async def read_project_listing(page: Page, project_id: str, *, budget_s: float) -> Any | None:
    """The project's ``Zzl0ze`` payload, read in a second tab; ``None`` if none came.

    Module-level since #1354: the agent-only composer reads it too.

    A second tab, because the generating page must not navigate mid-generation, and
    its own first-load listing was not observed to answer (spike 2026-10-27)."""
    got: asyncio.Future[Any] = asyncio.get_running_loop().create_future()

    async def on_response(response: Any) -> None:
        if got.done() or LISTING_RPC not in str(getattr(response, "url", "")):
            return
        try:
            text = await response.text()
        except Exception:  # noqa: BLE001 - a lost body leaves the fallback empty
            return
        for rid, payload in parse_frames(text):
            if rid == LISTING_RPC and not got.done():
                got.set_result(payload)

    end = time.monotonic() + budget_s
    tab: Page | None = None
    try:
        tab = await page.context.new_page()
        tab.on("response", on_response)
        await tab.goto(
            MIGRATED_PROJECT_URL.format(project_id=project_id),
            wait_until="domcontentloaded",
            timeout=budget_s * 1000,
        )
        return await asyncio.wait_for(got, max(0.0, end - time.monotonic()))
    # Playwright's TimeoutError is not the builtin one. Any failure here leaves the
    # caller's exit 9, which names the project; this runs after Flow has billed.
    except (TimeoutError, PlaywrightError) as exc:
        log.warning(
            "migrated.video_listing_unanswered", budget_s=budget_s, error=type(exc).__name__
        )
        return None
    finally:
        if tab is not None:
            with contextlib.suppress(PlaywrightError):
                await tab.close()
