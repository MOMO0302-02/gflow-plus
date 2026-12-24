# SPDX-License-Identifier: MIT
"""One canonical form, and one key, for a generation request however it was typed (#2241)."""

from __future__ import annotations

import copy
import hashlib
import json
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import click

from gflow_cli import telemetry
from gflow_cli._cli_helpers import BridgeCommand
from gflow_cli.api.image import Model
from gflow_cli.api.video import I2V_DEFAULT_MODEL, VideoModel, is_media_uuid
from gflow_cli.config import UiMode, resolve_ui_mode

SCHEMA_VERSION = 1

OMITTED_PARAMS = frozenset(
    {
        "browser_visibility",
        "continue_on_error",
        "dry_run",
        "jitter",
        "jitter_spec",
        "json_alias",
        "max_credits",
        "no_max_credits",
        "out",
        "out_dir",
        "output_file",
        "output_format",
        "profile",
        "project_id",
        "project_name",
        "transport",
        "ui_mode",
        "yes",
    }
)

REFUSED_PARAMS = frozenset({"tool_specs"})


@dataclass(frozen=True)
class CanonicalRequest:
    """A generation request in canonical form."""

    path: str
    params: dict[str, Any]
    sha256: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "schema": SCHEMA_VERSION,
            "path": self.path,
            "params": self.params,
            "sha256": self.sha256,
        }


def canonicalize_argv(argv: Sequence[str]) -> CanonicalRequest:
    """The canonical form of the generation *argv* asks for (without leading ``gflow``)."""
    path, command, args = _resolve(argv)
    given = _parse(path, command, args)
    params = {k: v for k, v in given.items() if k not in OMITTED_PARAMS}
    _NORMALIZERS[path](params)
    if path.startswith("image ") and _agentic(given):
        params["ui_mode"] = UiMode.AGENTIC.value
    for name in ("initial_frame", "end_frame"):
        if params.get(name) is not None:
            params[name] = _media(params[name])
    if "source" in params:
        params["source"] = _media(params["source"], in_home=True)
    if "refs" in params:
        params["refs"] = [_media(ref, or_id=path == "image i2i") for ref in params["refs"]]
    params = {k: v for k, v in sorted(params.items()) if not _unset(v)}
    params = json.loads(json.dumps(params))
    body = json.dumps({"path": path, "params": params}, sort_keys=True, separators=(",", ":"))
    return CanonicalRequest(path, params, hashlib.sha256(body.encode()).hexdigest())


def _resolve(argv: Sequence[str]) -> tuple[str, click.Command, list[str]]:
    from gflow_cli.cli import main

    _check_groups(main, argv)
    path, command, args = telemetry.resolve_command(main, argv)
    if isinstance(command, BridgeCommand):
        mode, _why = command.route(_parse(path, command, args))
        path, command = f"{path.rsplit(' ', 1)[0]} {mode.name}", mode
    if path not in SUPPORTED:
        named = f"`gflow {path}`" if command is not main else f"{' '.join(argv)!r}"
        msg = f"{named} is not one generation command; a key exists for: {_listed(SUPPORTED)}."
        raise click.UsageError(msg)
    return path, command, args


def _check_groups(root: click.Group, argv: Sequence[str]) -> None:
    group: click.Command | None = root
    name, rest = "gflow", list(argv)
    while isinstance(group, click.Group):
        ctx = click.Context(group, info_name=name, **group.context_settings)
        given, rest, _order = group.make_parser(ctx).parse_args(rest)
        for param in group.get_params(ctx):
            if not param.expose_value and given.get(param.name or ""):
                msg = f"{max(param.opts, key=len)} prints text; it does not generate anything."
                raise click.UsageError(msg, ctx=ctx)
        if not rest:
            return
        name, group = f"{name} {rest[0]}", group.commands.get(rest[0])
        rest = rest[1:]


def _parse(path: str, command: click.Command, args: list[str]) -> dict[str, Any]:
    command = copy.copy(command)
    inert = OMITTED_PARAMS | REFUSED_PARAMS
    command.params = [_inert(p) if p.name in inert else p for p in command.params]
    ctx = click.Context(command, info_name=f"gflow {path}", **command.context_settings)
    ahead = args[: args.index("--")] if "--" in args else args
    if asked := next((a for a in ahead if a in ctx.help_option_names), None):
        msg = f"{asked} prints help; it does not generate anything."
        raise click.UsageError(msg, ctx=ctx)
    with ctx.scope(cleanup=False):
        command.parse_args(ctx, list(args))
    if ctx.params.get("tool_specs"):
        msg = (
            "--tool has no key: an LLM rewrites the prompt when the command runs. Rewrite it first "
            "with `gflow tools run`, then use the new prompt without --tool."
        )
        raise click.UsageError(msg, ctx=ctx)
    return dict(ctx.params)


def _inert(param: click.Parameter) -> click.Parameter:
    param = copy.copy(param)
    param.callback = None
    return param


def _media(value: str | Path, *, or_id: bool = True, in_home: bool = False) -> dict[str, str]:
    text = str(value)
    if or_id and is_media_uuid(text):
        return {"media_id": text.lower()}
    try:
        path = Path(text).expanduser() if in_home else Path(text)
        if path.is_file():
            with path.open("rb") as file:
                return {"sha256": hashlib.file_digest(file, "sha256").hexdigest()}
    except (OSError, ValueError, RuntimeError):
        pass
    msg = f"{text!r} is neither a media id nor a readable file."
    raise click.UsageError(msg)


def _unset(value: object) -> bool:
    return value is None or value is False or value in ((), [], "")


def _listed(paths: frozenset[str]) -> str:
    return ", ".join(sorted(paths))


def _agentic(given: dict[str, Any]) -> bool:
    if str(given.get("provider", "flow")).lower() == "gemini":
        return False
    mode = resolve_ui_mode(given.get("ui_mode"))
    instructions = given.get("instructions")
    if instructions and mode is UiMode.CLASSIC:
        msg = "The classic UI is incompatible with -i (instructions need the agentic UI)."
        raise click.UsageError(msg)
    return bool(instructions) or mode is UiMode.AGENTIC


def _image(params: dict[str, Any]) -> None:
    params["model"] = Model.from_cli(params["model"]).value


def _t2i(params: dict[str, Any]) -> None:
    prompts = params.pop("prompts")
    if (
        params.pop("prompts_file", None) is not None
        or params.pop("read_stdin", False)
        or len(prompts) != 1
    ):
        msg = "A key covers one prompt: give exactly one PROMPT, not a list, a file or stdin."
        raise click.UsageError(msg)
    params["prompt"] = prompts[0]
    _image(params)


def _video(params: dict[str, Any]) -> None:
    model = VideoModel.from_cli(params["model"])
    params["model"] = model.value if model is not None else None
    if params.get("duration") is not None:
        params["duration"] = int(params["duration"])


def _i2v(params: dict[str, Any]) -> None:
    from gflow_cli.cli_video import _resolve_i2v_args  # pyright: ignore[reportPrivateUsage]

    params["initial_frame"], params["prompt"] = _resolve_i2v_args(
        params.pop("image"), params["prompt"], params["initial_frame"]
    )
    deprecated = params.pop("end_image_deprecated", None)
    if params.get("end_frame") is None:
        params["end_frame"] = deprecated
    _video(params)
    params["model"] = params["model"] or I2V_DEFAULT_MODEL.value


def _extend(params: dict[str, Any]) -> None:
    params["scene_id"] = params.pop("resume_from", None) or params["scene_id"]
    if params.get("segments") is None and "prompts" in params:
        params["segments"] = len(params["prompts"])


_NORMALIZERS: dict[str, Callable[[dict[str, Any]], None]] = {
    "image t2i": _t2i,
    "image i2i": _image,
    "video t2v": _video,
    "video i2v": _i2v,
    "video r2v": _video,
    "video extend": _extend,
}

SUPPORTED = frozenset(_NORMALIZERS)
