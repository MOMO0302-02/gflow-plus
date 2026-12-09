"""Validation helpers for image-generation MCP options."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from gflow_cli.api.image import ImageResolution, Model, ThinkingLevel
from gflow_cli.config import UiMode

if TYPE_CHECKING:
    from collections.abc import Callable

    BadParamFn = Callable[[str, str], dict[str, Any]]


def _validate_image_resolution(
    resolution: str,
    model: str,
    bad_param: BadParamFn,
) -> tuple[str | None, dict[str, Any] | None]:
    try:
        res = ImageResolution.from_cli(resolution)
    except ValueError:
        return None, bad_param(
            "Invalid resolution",
            f"Expected one of {[r.value for r in ImageResolution]}, got {resolution!r}.",
        )
    if res is None:
        return None, None
    try:
        resolved_model = Model.from_cli(model)
    except ValueError:
        return res.value, None
    if resolved_model is not Model.BELUGA_THINKING_MED:
        return None, bad_param(
            "Invalid resolution",
            f"Native {res.value} resolution is only supported by Nano Banana 3 (model='nano3'), "
            f"not {resolved_model.value}.",
        )
    return res.value, None


def validate_image_options(
    ui_mode: str | None,
    thinking_level: str | None,
    resolution: str | None,
    model: str,
    *,
    bad_param: BadParamFn,
) -> tuple[dict[str, str], dict[str, Any] | None]:
    """Validate optional ``ui_mode``, ``thinking_level``, and ``resolution`` for image MCP calls."""
    opts: dict[str, str] = {}
    if ui_mode is not None:
        norm_ui = ui_mode.lower()
        if norm_ui not in {m.value for m in UiMode}:
            return {}, bad_param(
                "Invalid ui_mode", f"Expected one of {[m.value for m in UiMode]}, got {norm_ui!r}."
            )
        opts["ui_mode"] = norm_ui
    if thinking_level is not None:
        try:
            resolved = ThinkingLevel.from_cli(thinking_level)
        except ValueError:
            return {}, bad_param(
                "Invalid thinking_level",
                f"Expected one of {[t.value for t in ThinkingLevel]}, got {thinking_level!r}.",
            )
        if resolved is not None:
            opts["thinking_level"] = resolved.value
    if resolution is not None:
        res_val, res_err = _validate_image_resolution(resolution, model, bad_param)
        if res_err is not None:
            return {}, res_err
        if res_val is not None:
            opts["resolution"] = res_val
    return opts, None
