"""The ``ogiZ0b`` (image generation) batchexecute body, built from domain values.

A pure function: no I/O, no clock, no randomness. The caller supplies the per-request
values (``batch_id``, ``entry_seeds``) so the output is deterministic under test.

Wire shape (proven 2026-11-22, docs/superpowers/spikes/2026-11-22-direct-image-gate0.md):

    ctx   = [null, 22, null, null, null, project_id, null, null, null, null, [token, 1]]
    entry = [null, null, null, seed, aspect, model, null, copy(ctx), [[[prompt]]],
             null, null, null]
    inner = [null, [entry, ...], 1, ctx, [batch_id]]   # one entry per image, one POST
    body  = urlencode({"f.req": [[["ogiZ0b", json(inner), null, "generic"]]], "at": at})
"""

from __future__ import annotations

import base64
import json
from urllib.parse import urlencode

from gflow_cli.api.image import Aspect, ImageResolution, ThinkingLevel

# entry[4], as Flow's own submit sends it (route-aborted captures, 2026-11-22). 9:16 and
# 16:9 are also proven by direct POSTs (768x1376, 1376x768); the other three by capture.
_ASPECT_WIRE: dict[Aspect, int] = {
    Aspect.SQUARE: 1,
    Aspect.PORTRAIT: 2,
    Aspect.LANDSCAPE: 3,
    Aspect.PORTRAIT_THREE_FOUR: 4,
    Aspect.LANDSCAPE_FOUR_THREE: 5,
    # The 2026-12 aspect menu's other nine: every one captured route-aborted from Flow's
    # own submit (scripts/dev/spike_image_aspect_wire.py, 2026-12-05; 1-5 re-confirmed).
    Aspect.PORTRAIT_TWO_THREE: 6,
    Aspect.LANDSCAPE_THREE_TWO: 7,
    Aspect.PORTRAIT_FOUR_FIVE: 8,
    Aspect.LANDSCAPE_FIVE_FOUR: 9,
    Aspect.LANDSCAPE_TWENTY_ONE_NINE: 10,
    Aspect.PORTRAIT_ONE_FOUR: 11,
    Aspect.LANDSCAPE_FOUR_ONE: 12,
    Aspect.PORTRAIT_ONE_EIGHT: 13,
    Aspect.LANDSCAPE_EIGHT_ONE: 14,
}


def build_ogiz0b_body(
    *,
    prompt: str,
    model: str,
    project_id: str,
    recaptcha_token: str,
    at_token: str,
    batch_id: str,
    entry_seeds: tuple[int, ...],
    aspect: Aspect = Aspect.PORTRAIT,
    references: tuple[tuple[str, str], ...] = (),
    characters: tuple[tuple[str, str], ...] = (),
    thinking_level: ThinkingLevel | None = None,
    resolution: ImageResolution | None = None,
    entry_request_ids: tuple[tuple[str, str], ...] = (),
) -> str:
    """Return the form-encoded ``f.req`` + ``at`` body for one ``ogiZ0b`` POST.

    One entry per image: ``len(entry_seeds)`` is the image count (two entries returned two
    images in one POST, measured 2026-11-22). ``references`` are in-project images as
    ``(media_id, display_name)``: Flow's own I2I submit carries each at ``entry[2]`` and
    as a chip ahead of the prompt text, which then starts with two spaces (captured
    2026-11-22 with one reference). ``characters`` are ``(entity_id, name)``: each at
    ``entry[10]`` and as a character chip, the text then starting with one space (captured
    2026-11-23 with one character). The two are never combined: that shape is unmeasured.

    When ``thinking_level``, ``resolution``, or ``entry_request_ids`` is supplied (e.g.
    Nano Banana 3 ``BELUGA_THINKING_MED``), each entry extends beyond the legacy 12-slot
    shape with ``[req_uuid_1, req_uuid_2, thinking_int]`` (15 slots) or
    ``[req_uuid_1, req_uuid_2, thinking_int, null, null, res_int]`` (18 slots, measured
    2026-12-09). When all three are omitted, the 12-slot entry is preserved verbatim.
    """
    if not entry_seeds:
        msg = "entry_seeds must name at least one image"
        raise ValueError(msg)
    if entry_request_ids and len(entry_request_ids) != len(entry_seeds):
        msg = "entry_request_ids must match entry_seeds length"
        raise ValueError(msg)
    ctx: list[object] = [None, 22, None, None, None, project_id, None, None, None, None]
    ctx.append([recaptcha_token, 1])
    if references and characters:
        msg = "references and characters together are not a measured ogiZ0b shape"
        raise ValueError(msg)
    media = [[media_id, None, None, None, 1] for media_id, _ in references] or None
    entities = [[entity_id] for entity_id, _ in characters] or None
    document = _prompt_document(prompt, references, characters)
    extended = thinking_level is not None or resolution is not None or bool(entry_request_ids)
    entries = [
        _build_ogiz0b_entry(
            media=media,
            seed=seed,
            aspect_wire=_ASPECT_WIRE[aspect],
            model=model,
            ctx=ctx,
            document=document,
            entities=entities,
            extended=extended,
            req_ids=entry_request_ids[idx] if entry_request_ids else (None, None),
            thinking_level=thinking_level,
            resolution=resolution,
        )
        for idx, seed in enumerate(entry_seeds)
    ]
    inner = [None, entries, 1, ctx, [batch_id]]
    f_req = json.dumps([[["ogiZ0b", json.dumps(inner, separators=(",", ":")), None, "generic"]]])
    return urlencode({"f.req": f_req, "at": at_token})


def _build_ogiz0b_entry(
    *,
    media: list[list[str | int | None]] | None,
    seed: int,
    aspect_wire: int,
    model: str,
    ctx: list[object],
    document: list[object],
    entities: list[list[str]] | None,
    extended: bool,
    req_ids: tuple[str | None, str | None],
    thinking_level: ThinkingLevel | None,
    resolution: ImageResolution | None,
) -> list[object]:
    """Assemble one ``ogiZ0b`` entry (12-slot legacy or 15/18-slot extended)."""
    entry: list[object] = [
        None,
        None,
        media,
        seed,
        aspect_wire,
        model,
        None,
        ctx.copy(),
        document,
        None,
        entities,
        None,
    ]
    if not extended:
        return entry
    is_nb3 = model == "BELUGA_THINKING_MED"
    thinking_wire: int | None = (
        thinking_level.wire_value()
        if thinking_level is not None
        else (ThinkingLevel.MEDIUM.wire_value() if is_nb3 else None)
    )
    res_wire: int | None = (
        resolution.wire_value()
        if resolution is not None
        else (ImageResolution.RES_1K.wire_value() if is_nb3 else None)
    )
    entry.extend([req_ids[0], req_ids[1], thinking_wire])
    if res_wire is not None:
        entry.extend([None, None, res_wire])
    return entry


def build_maseq_body(
    *,
    project_id: str,
    recaptcha_token: str,
    at_token: str,
    image_bytes: bytes,
    mime: str,
    display_name: str,
    request_ids: tuple[str, str],
) -> str:
    """Return the form-encoded body for one ``maseQ`` (image upload) POST.

    The frame Flow's own upload sends (captured 2026-11-23; a direct POST of it returned the
    new media id): the project context with the token, the bytes inline as base64, the MIME
    type, ``1``, four nulls, the display name, a null and two client-generated ids.
    """
    ctx: list[object] = [None, 22, None, None, None, project_id, None, None, None, None]
    ctx.append([recaptcha_token, 1])
    data = base64.b64encode(image_bytes).decode("ascii")
    frame = [ctx, data, mime, 1, None, None, None, None, display_name, None, *request_ids]
    f_req = json.dumps([[["maseQ", json.dumps(frame, separators=(",", ":")), None, "generic"]]])
    return urlencode({"f.req": f_req, "at": at_token})


def _prompt_document(
    prompt: str,
    references: tuple[tuple[str, str], ...],
    characters: tuple[tuple[str, str], ...],
) -> list[object]:
    """``entry[8]``: the prompt as Flow's composer serialises it, chips first."""
    if references:
        return [[[None, [[media_id, name] for media_id, name in references]], [f"  {prompt}"]]]
    if characters:
        chips = [[None, None, [entity_id, name]] for entity_id, name in characters]
        return [[[None, *chips], [f" {prompt}"]]]
    return [[[prompt]]]
