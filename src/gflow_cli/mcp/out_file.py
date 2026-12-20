"""Schema type and network-path guard for MCP file paths (#1158, #2118, #2150).

MCP clients read ``OutFileParam``'s description, not the docstrings.
"""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path, PureWindowsPath
from typing import Annotated

from pydantic import Field

__all__ = [
    "OutFileParam",
    "confine_to_output_dir",
    "is_network_path",
    "network_input_is_refused",
]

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
