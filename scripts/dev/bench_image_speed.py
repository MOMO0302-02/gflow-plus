r"""Benchmark 1-ref and 2-ref i2i timings (F1 single editor visit + F2 mention waits).

Cost: image quota only (no Veo credits). Runs inside one warm ``FlowApiClient`` session
against one project so cold (first-time local upload) and warm (catalog-reused ref) runs
can be compared side-by-side with per-phase timings captured from structlog events.

Cases (default ``1ref-cold,1ref-warm,2ref-cold,2ref-warm``):
- ``1ref-cold``: 1 brand-new local PNG -> single editor visit upload + mention + generate (F1+F2).
- ``1ref-warm``: same PNG reused from catalog -> zero uploads, mention by token + generate (F2).
- ``2ref-cold``: 2 brand-new local PNGs -> single editor visit batch upload + 2 mentions + generate.
- ``2ref-warm``: same 2 PNGs reused from catalog -> zero uploads, 2 token mentions + generate.

Prints a JSON summary with wall-clock seconds, per-phase milestones, mention-wait totals,
and ``existing_reference_reload`` counts (expected 0 on cold F1 runs). Prints no tokens,
cookies, or signed URLs.

Usage:
    uv run python scripts/dev/bench_image_speed.py --profile <name> [--project <id>]
"""

from __future__ import annotations

import argparse
import asyncio
import json
import struct
import sys
import tempfile
import time
import zlib
from pathlib import Path
from typing import Any

import structlog

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "src"
if SRC.exists() and str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from gflow_cli import auth as auth_mod  # noqa: E402
from gflow_cli.api.client import FlowApiClient  # noqa: E402
from gflow_cli.api.dto import ProjectInfo  # noqa: E402
from gflow_cli.api.image import Aspect, GenerateImageRequest, Model  # noqa: E402
from gflow_cli.config import get_settings  # noqa: E402
from gflow_cli.data.recorder import OperationRecorder  # noqa: E402
from gflow_cli.services.reference_uploads import generate_reusing_uploads  # noqa: E402

DEFAULT_CASES = ("1ref-cold", "1ref-warm", "2ref-cold", "2ref-warm")
DEFAULT_PROMPT = "a minimalist studio photograph combining the reference objects, soft daylight"


def _make_png(path: Path, rgb: tuple[int, int, int], size: int = 64) -> Path:
    """Write a small valid RGB PNG with distinct bytes per color."""

    def _chunk(tag: bytes, data: bytes) -> bytes:
        crc = zlib.crc32(tag + data) & 0xFFFFFFFF
        return struct.pack("!I", len(data)) + tag + data + struct.pack("!I", crc)

    row = b"\x00" + bytes(rgb) * size
    raw = zlib.compress(row * size)
    ihdr = struct.pack("!IIBBBBB", size, size, 8, 2, 0, 0, 0)
    png = b"\x89PNG\r\n\x1a\n" + _chunk(b"IHDR", ihdr) + _chunk(b"IDAT", raw) + _chunk(b"IEND", b"")
    path.write_bytes(png)
    return path


class _PhaseProbe:
    """Capture monotonic timestamps and mention-wait stats from structlog events."""

    _INTERESTING = frozenset(
        {
            "reference_uploads.uploaded_in_editor",
            "reference_uploads.reused",
            "migrated.mention_wait_met",
            "migrated.mention_wait_expired",
            "migrated.references_attached",
            "migrated.existing_references_attached",
            "migrated.existing_reference_reload",
            "migrated.reference_uploaded",
            "migrated.references_uploaded_batch",
        }
    )

    def __init__(self) -> None:
        self.t0 = time.monotonic()
        self.events: list[dict[str, Any]] = []

    def reset(self) -> None:
        self.t0 = time.monotonic()
        self.events = []

    def processor(self, _logger: Any, _method: str, event_dict: dict[str, Any]) -> dict[str, Any]:
        event = str(event_dict.get("event", ""))
        if event in self._INTERESTING:
            rec: dict[str, Any] = {
                "t_s": round(time.monotonic() - self.t0, 3),
                "event": event,
            }
            for key in ("what", "waited_ms", "count", "reload"):
                if key in event_dict:
                    rec[key] = event_dict[key]
            self.events.append(rec)
        return event_dict

    def summarize(self, total_s: float) -> dict[str, Any]:
        mention_ms: dict[str, int] = {}
        mention_expired = 0
        reloads = 0
        attached_at: float | None = None
        uploaded_in_editor = 0
        reused = 0
        for ev in self.events:
            name = ev["event"]
            if name in ("migrated.mention_wait_met", "migrated.mention_wait_expired"):
                what = str(ev.get("what", "unknown"))
                mention_ms[what] = mention_ms.get(what, 0) + int(ev.get("waited_ms", 0))
                if name == "migrated.mention_wait_expired":
                    mention_expired += 1
            elif name == "migrated.existing_reference_reload":
                reloads += 1
            elif name in ("migrated.references_attached", "migrated.existing_references_attached"):
                attached_at = float(ev["t_s"])
            elif name == "reference_uploads.uploaded_in_editor":
                uploaded_in_editor = int(ev.get("count", 0))
            elif name == "reference_uploads.reused":
                reused += 1
        return {
            "total_s": round(total_s, 2),
            "to_refs_attached_s": round(attached_at, 2) if attached_at is not None else None,
            "after_refs_attached_s": (
                round(total_s - attached_at, 2) if attached_at is not None else None
            ),
            "uploaded_in_editor": uploaded_in_editor,
            "reused_refs": reused,
            "existing_ref_reloads": reloads,
            "mention_wait_ms": mention_ms,
            "mention_wait_total_ms": sum(mention_ms.values()),
            "mention_wait_expired": mention_expired,
        }


def _install_probe(probe: _PhaseProbe) -> None:
    cfg = structlog.get_config()
    processors = [probe.processor, *list(cfg.get("processors", ()))]
    structlog.configure(processors=processors)


async def _run_bench(args: argparse.Namespace) -> dict[str, Any]:
    profile_dir = auth_mod.profile_dir(args.profile)
    if not profile_dir.exists():
        msg = (
            f"Profile '{args.profile}' not found. "
            f"Run `gflow auth login --profile {args.profile}`."
        )
        raise SystemExit(msg)

    tmp_dir = Path(tempfile.mkdtemp(prefix="bench_image_speed_"))
    ref_single = (
        Path(args.ref1).resolve() if args.ref1 else _make_png(tmp_dir / "ref1.png", (180, 60, 40))
    )
    ref_pair_a = (
        Path(args.ref1).resolve()
        if args.ref1 and args.ref2
        else _make_png(tmp_dir / "pair_a.png", (40, 140, 200))
    )
    ref_pair_b = (
        Path(args.ref2).resolve()
        if args.ref2
        else _make_png(tmp_dir / "pair_b.png", (50, 170, 90))
    )

    case_refs: dict[str, tuple[Path, ...]] = {
        "1ref-cold": (ref_single,),
        "1ref-warm": (ref_single,),
        "2ref-cold": (ref_pair_a, ref_pair_b),
        "2ref-warm": (ref_pair_a, ref_pair_b),
    }

    probe = _PhaseProbe()
    _install_probe(probe)

    settings = get_settings()
    recorder = OperationRecorder.open(settings)
    model = Model.from_cli(args.model)
    aspect = Aspect.from_cli(args.aspect)

    results: dict[str, Any] = {
        "profile": args.profile,
        "model": model.value,
        "cases": {},
    }
    try:
        t_enter = time.monotonic()
        async with FlowApiClient(
            profile_dir=profile_dir,
            headless=args.headless,
            transport=args.transport,
            out_dir=tmp_dir,
        ) as client:
            results["client_setup_s"] = round(time.monotonic() - t_enter, 2)
            if args.project:
                project = ProjectInfo(project_id=args.project, title="bench-image-speed")
            else:
                t_proj = time.monotonic()
                project = await client.create_project(title="gflow-bench-image-speed")
                results["create_project_s"] = round(time.monotonic() - t_proj, 2)
            results["project_id"] = project.project_id

            for case in args.cases:
                refs = case_refs[case]
                req = GenerateImageRequest(
                    prompt=args.prompt,
                    aspect=aspect,
                    model=model,
                    ref_paths=refs,
                )
                probe.reset()
                t0 = time.monotonic()

                async def _gen(r: GenerateImageRequest) -> Any:
                    return await client.generate_image(project_id=project.project_id, req=r)

                await generate_reusing_uploads(
                    client,
                    req,
                    recorder=recorder,
                    profile_name=args.profile,
                    profile_dir=profile_dir,
                    project=project,
                    generate=_gen,
                    upload_in_editor=True,
                )
                elapsed = time.monotonic() - t0
                results["cases"][case] = probe.summarize(elapsed)
    finally:
        recorder.close()
    return results


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--profile", required=True, help="Logged-in gflow profile name.")
    ap.add_argument("--project", default=None, help="Existing Flow project UUID (else create one).")
    ap.add_argument("--ref1", default=None, help="Optional first local reference image path.")
    ap.add_argument("--ref2", default=None, help="Optional second local reference image path.")
    ap.add_argument("--prompt", default=DEFAULT_PROMPT, help="Prompt text for generation.")
    ap.add_argument("--model", default="nano2", help="Image model alias (default: nano2).")
    ap.add_argument("--aspect", default="1:1", help="Aspect ratio (default: 1:1).")
    ap.add_argument("--transport", default=None, help="Optional transport override.")
    ap.add_argument("--headless", action="store_true", help="Run browser headless.")
    ap.add_argument(
        "--cases",
        nargs="+",
        choices=DEFAULT_CASES,
        default=list(DEFAULT_CASES),
        help="Subset of benchmark cases to run.",
    )
    return ap.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    report = asyncio.run(_run_bench(args))
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
