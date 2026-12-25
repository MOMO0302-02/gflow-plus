#!/usr/bin/env python3
"""Run every local static pre-commit/pre-push gate in exact CI order.

Single entry point mirroring ``.github/workflows/ci.yml``'s ``lint-and-gates`` job so
contributors and agents never drift from CI's static checks. Uses ``sys.executable`` with
``PYTHONUTF8=1`` to avoid Windows ``uv run`` / console-encoding quirks.

Usage:
    python scripts/ci/check_all.py               # all 11 static gates
    python scripts/ci/check_all.py --fail-fast   # stop on first failing gate
    python scripts/ci/check_all.py --with-tests  # also run offline pytest suite
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]


def _static_gates() -> list[tuple[str, list[str]]]:
    py = sys.executable
    return [
        ("check_repo_hygiene", [py, "scripts/ci/check_repo_hygiene.py"]),
        ("check_size", [py, "scripts/ci/check_size.py"]),
        ("check_comments", [py, "scripts/ci/check_comments.py"]),
        ("check_doc_links", [py, "scripts/ci/check_doc_links.py"]),
        ("check_website_docs_pii", [py, "scripts/ci/check_website_docs_pii.py"]),
        ("generate_website_docs", [py, "scripts/ci/generate_website_docs.py", "--check"]),
        ("check_council_memory", [py, "scripts/ci/check_council_memory.py"]),
        ("generate_plugin_skills", [py, "scripts/ci/generate_plugin_skills.py", "--check"]),
        ("ruff check", [py, "-m", "ruff", "check", "src", "tests"]),
        ("ruff format", [py, "-m", "ruff", "format", "--check", "src", "tests"]),
        ("pyright", [py, "-m", "pyright", "--pythonpath", py, "src"]),
    ]


def _pytest_gate() -> tuple[str, list[str]]:
    return (
        "pytest (offline)",
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            "-n",
            "8",
            "--dist",
            "worksteal",
            "-m",
            "not live and not e2e and not smoke",
        ],
    )


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--fail-fast", action="store_true", help="Stop on the first failing gate.")
    ap.add_argument(
        "--with-tests",
        action="store_true",
        help="Also run the offline pytest suite after static gates.",
    )
    args = ap.parse_args(argv)

    gates = _static_gates()
    if args.with_tests:
        gates.append(_pytest_gate())

    env = {**os.environ, "PYTHONUTF8": "1"}
    results: list[tuple[str, bool, float]] = []
    failed = False

    for name, cmd in gates:
        print(f"\n==> {name}")
        t0 = time.perf_counter()
        proc = subprocess.run(cmd, cwd=REPO, env=env, check=False)  # noqa: S603 - fixed local gate commands
        elapsed = time.perf_counter() - t0
        ok = proc.returncode == 0
        results.append((name, ok, elapsed))
        if not ok:
            failed = True
            if args.fail_fast:
                break

    print("\n── check_all summary ────────────────────────────────────────")
    for name, ok, elapsed in results:
        status = "PASS" if ok else "FAIL"
        print(f"  [{status}] {name:26s} ({elapsed:.2f}s)")

    if failed:
        n_bad = sum(1 for _, ok, _ in results if not ok)
        print(f"\nFAILED: {n_bad} gate(s) failed.")
        return 1

    print(f"\nPASSED: all {len(results)} gate(s) clean.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
