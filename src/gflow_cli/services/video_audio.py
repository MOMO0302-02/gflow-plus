"""Audio-stream removal for r2v reference videos using PyAV (lossless remux)."""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any

from gflow_cli.errors import ConfigurationError


def _open_av() -> Any:
    try:
        import av  # type: ignore[import-untyped]
    except ImportError as exc:
        raise ConfigurationError(
            detail="strip_audio requires PyAV ('av'); install the gflow-plus[chain] extra.",
            remediation_hint=(
                "Install with `uv pip install 'gflow-plus[chain]'` or omit strip_audio."
            ),
        ) from exc
    return av


def _add_video_stream(out_container: Any, template: Any) -> Any:
    if hasattr(out_container, "add_stream_from_template"):
        return out_container.add_stream_from_template(template)
    return out_container.add_stream(template=template)


def strip_video_audio(src: Path, dest: Path) -> Path:
    """Remux ``src`` into ``dest`` keeping only video packets (zero re-encoding, source untouched).

    When ``src`` already has no audio stream, copies ``src`` to ``dest`` directly so callers
    always own a disposable output file and never mutate the source file.
    """
    if not src.is_file():
        msg = f"Reference video file not found: {src}"
        raise FileNotFoundError(msg)
    if src.resolve() == dest.resolve():
        msg = "strip_video_audio destination must differ from source"
        raise ValueError(msg)

    av = _open_av()
    dest.parent.mkdir(parents=True, exist_ok=True)

    with av.open(str(src), mode="r") as inp:
        video_streams = list(inp.streams.video)
        if not video_streams:
            msg = f"Reference video {src.name!r} contains no video stream"
            raise ValueError(msg)
        if not list(inp.streams.audio):
            shutil.copy2(src, dest)
            return dest
        v_in = video_streams[0]
        with av.open(str(dest), mode="w") as out:
            v_out = _add_video_stream(out, v_in)
            for packet in inp.demux(v_in):
                if packet.dts is None:
                    continue
                packet.stream = v_out
                out.mux(packet)
    return dest
