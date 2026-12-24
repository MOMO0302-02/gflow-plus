"""Schema type and network-path guard for MCP file paths (#1158, #2118, #2150).

MCP clients read ``OutFileParam``'s description, not the docstrings.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from contextvars import ContextVar
from pathlib import Path, PureWindowsPath
from typing import Annotated

from pydantic import Field

from gflow_cli.config import get_settings

__all__ = [
    "OutFileParam",
    "checked_input",
    "checked_refs",
    "confine_inputs_for_http",
    "confine_to_output_dir",
    "is_network_path",
    "network_input_is_refused",
    "server_files",
]

#: Set once, by the HTTP server that is starting; never from a request.
_http_server = False
#: A folder of files this server wrote itself for the current call.
server_files: ContextVar[Path | None] = ContextVar("gflow_mcp_server_files", default=None)


def confine_inputs_for_http() -> None:
    """Confine local inputs for the life of this process: its callers may be remote (#2254)."""
    global _http_server  # noqa: PLW0603
    _http_server = True


def checked_input(value: str) -> tuple[str, str | None]:
    """``(path to open, None)`` for a caller's local input path, or ``("", refusal)`` (#2254)."""
    settings = get_settings()
    listed = settings.mcp_input_roots()
    own = server_files.get()
    roots = (*settings.resolved_allowed_output_dirs(), *listed, *((own,) if own else ()))
    if all(network_input_is_refused(value, root) for root in roots):
        return "", f"'{value}' is a network path; use a local file."
    if not _http_server and not listed:
        return value, None
    try:
        resolved = str(Path(value).expanduser().resolve())
    except (OSError, RuntimeError, ValueError):
        resolved, roots = "", ()
    for root in roots:
        try:
            return str(confine_to_output_dir(resolved, root)), None
        except ValueError:
            continue
    return "", (
        f"'{value}' is outside the directories this server may read: the configured output "
        "directory and those listed in GFLOW_CLI_MCP_INPUT_DIRS."
    )


def checked_refs(refs: Iterable[str]) -> tuple[dict[str, str | None], str | None]:
    """``checked_input`` for instruction refs, where a bare word may be a character name."""
    checked: dict[str, str | None] = {}
    for ref in refs:
        path, refusal = checked_input(ref)
        if refusal and PureWindowsPath(ref).name != ref:
            return {}, refusal
        checked[ref] = None if refusal else path
    return checked, None


_OUT_FILE_DESCRIPTION = (
    "Optional file to write, inside the configured output dir: a relative path "
    "is taken relative to it; an escape or a directory is refused."
)
OutFileParam = Annotated[str | None, Field(description=_OUT_FILE_DESCRIPTION)]


def is_network_path(value: str) -> bool:
    """A UNC, device or NT-namespace (``\\??\\``) path, which resolving can send to SMB."""
    head = value[:4].replace("/", "\\")
    return head.startswith(("\\\\", "\\??\\"))


def network_input_is_refused(value: str, output_dir: Path) -> bool:
    """Whether a network input is outside the configured output directory."""
    return is_network_path(value) and not _network_value_is_inside_output(value, output_dir)


def refuse_network_ref(refs: list[str] | None, roots: Sequence[Path]) -> str | None:
    """Return the first ref that is a disallowed network path outside ``roots``, else None."""
    from gflow_cli.api.video import is_media_uuid

    if not refs:
        return None
    for ref in refs:
        if not is_media_uuid(ref) and all(network_input_is_refused(ref, r) for r in roots):
            return ref
    return None


def refuse_network_card_refs(cards: list[dict[str, object]], roots: Sequence[Path]) -> str | None:
    """Return the first disallowed network ref across instruction card dicts, else None."""
    from typing import cast

    for entry in cards:
        raw_refs = entry.get("ref", [])
        if isinstance(raw_refs, list):
            bad = refuse_network_ref([str(r) for r in cast("list[object]", raw_refs)], roots)
            if bad is not None:
                return bad
    return None


def confine_to_output_dir(value: str, output_dir: Path) -> Path:
    """Resolve *value* inside *output_dir*, rejecting network and escaping paths first."""
    if is_network_path(value) and not _network_value_is_inside_output(value, output_dir):
        raise ValueError(
            f"path {value!r} is a network path; use a local path inside the output directory"
        )
    base = output_dir.resolve()
    candidate = (base / Path(value)).resolve()  # absolute `value` replaces base; checked below
    if not candidate.is_relative_to(base):
        raise ValueError(
            f"path {value!r} is outside the configured output directory; pass a path relative to it"
        )
    return candidate


def _network_value_is_inside_output(value: str, output_dir: Path) -> bool:
    """Compare two network paths lexically; only the configured output dir is ever resolved."""
    candidate = PureWindowsPath(value.replace("/", "\\"))
    if ".." in candidate.parts:
        return False
    return _lexically_inside(candidate, str(output_dir)) or _lexically_inside(
        candidate, str(output_dir.resolve())
    )


def _lexically_inside(candidate: PureWindowsPath, base_text: str) -> bool:
    if not is_network_path(base_text):
        return False
    base_parts = PureWindowsPath(base_text.replace("/", "\\")).parts
    candidate_parts = candidate.parts[: len(base_parts)]
    return [p.casefold() for p in candidate_parts] == [p.casefold() for p in base_parts]
