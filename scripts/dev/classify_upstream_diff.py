#!/usr/bin/env python3
"""Classify upstream ``ffroliva/gflow-cli`` commits against the gflow-plus patch boundary.

Zero-dependency read-only helper. Example:

    python scripts/dev/classify_upstream_diff.py --base HEAD --target upstream/main
"""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
from collections.abc import Sequence

PATCH_BOUNDARY_FILES: frozenset[str] = frozenset(
    {
        "src/gflow_cli/worker/daemon.py",
        "src/gflow_cli/api/transports/_mc_submit_observe.py",
        "src/gflow_cli/api/transports/_mc_error_watch.py",
        "src/gflow_cli/services/credits.py",
        "src/gflow_cli/mcp/server.py",
        "src/gflow_cli/cli.py",
    }
)

UPSTREAM_ONLY_PREFIXES: tuple[str, ...] = (
    "src/gflow_cli/api/transports/api_image_generation.py",
    "src/gflow_cli/services/project_title_sync",
    "src/gflow_cli/cli_update.py",
    "src/gflow_cli/update.py",
)


def classify_paths(paths: Sequence[str]) -> tuple[str, list[str]]:
    """Classify a commit from its changed repo-relative paths.

    Returns ``(bucket, matched_paths)`` where ``bucket`` is one of:
    ``BOUNDARY_CONFLICT``, ``SKIP_UPSTREAM_ONLY``, or ``SAFE_CHERRY_PICK``.
    """
    normalized = [p.replace("\\", "/").lstrip("./") for p in paths if p.strip()]
    boundary_hits = sorted(p for p in normalized if p in PATCH_BOUNDARY_FILES)
    if boundary_hits:
        return "BOUNDARY_CONFLICT", boundary_hits
    upstream_only_hits = sorted(
        p for p in normalized if any(p.startswith(prefix) for prefix in UPSTREAM_ONLY_PREFIXES)
    )
    if upstream_only_hits:
        return "SKIP_UPSTREAM_ONLY", upstream_only_hits
    return "SAFE_CHERRY_PICK", []


def _git_lines(*args: str) -> list[str]:
    git_bin = shutil.which("git") or "git"
    proc = subprocess.run(  # noqa: S603
        [git_bin, *args],
        check=True,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    return [line.strip() for line in proc.stdout.splitlines() if line.strip()]


def classify_range(base: str, target: str) -> list[dict[str, object]]:
    commits = _git_lines("rev-list", "--reverse", f"{base}..{target}")
    results: list[dict[str, object]] = []
    for sha in commits:
        subject = _git_lines("show", "-s", "--format=%s", sha)
        paths = _git_lines("diff-tree", "--no-commit-id", "--name-only", "-r", sha)
        bucket, hits = classify_paths(paths)
        results.append(
            {
                "sha": sha[:10],
                "subject": subject[0] if subject else "",
                "bucket": bucket,
                "hits": hits,
                "files": len(paths),
            }
        )
    return results


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", default="HEAD", help="Local base ref (default: HEAD)")
    parser.add_argument(
        "--target",
        default="upstream/main",
        help="Upstream ref to inspect (default: upstream/main)",
    )
    parser.add_argument("--json", action="store_true", help="Emit JSON output")
    args = parser.parse_args(argv)
    rows = classify_range(args.base, args.target)
    if args.json:
        print(json.dumps(rows, ensure_ascii=False, indent=2))
        return 0
    for row in rows:
        hit_suffix = f" ({', '.join(str(x) for x in row['hits'])})" if row["hits"] else ""  # type: ignore[union-attr]
        print(f"{row['bucket']:<20} {row['sha']}  {row['subject']}{hit_suffix}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
