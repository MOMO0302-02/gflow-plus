#!/usr/bin/env python3
"""Progressive comment & directive ratchet strictly scoped to ``src/gflow_cli/plus/``.

Upstream-synced files under ``src/gflow_cli/`` are deliberately untouched here: 26 transport
files carry 1,236 comments SHA-256-pinned by golden-master contract tests, and stripping
upstream comments creates cherry-pick merge debt against ``ffroliva/gflow-cli``.

Metrics, for every ``.py`` file under ``src/gflow_cli/plus/`` (all limits are 0):
    dead-noqa:<rel>   unused ``# noqa`` diagnostics from ``ruff --extend-select RUF100``
    prose:<rel>       non-directive ``tokenize.COMMENT`` tokens (standalone & inline prose)
    directive:<rel>   suppression directives (``# pyright: ignore``, ``# type: ignore``,
                      ``# noqa``, ``# NOSONAR``)
    body-str:<rel>    orphan string-literal statements inside function/control-flow bodies
                      (Goodhart guard against rewriting comments as bare string literals)

Existing debt lives in ``scripts/ci/comment_baseline.json`` as a shrink-only RATCHET:
counts may stay at or drop below their recorded cap, never rise, and any new file adding
comments, directives, dead ``# noqa``, or orphan body strings fails immediately.

Usage:
    check_comments.py                    check the tree (local, check_all.py, CI push)
    check_comments.py --base-ref REF     check the tree + reject hand-raised baseline vs REF
    check_comments.py --update-baseline  lower or drop improved entries (refuses on violations)
Exit 0 clean, 1 violation.
"""

from __future__ import annotations

import argparse
import ast
import io
import json
import re
import subprocess
import sys
import tokenize
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SRC = REPO / "src" / "gflow_cli" / "plus"
BASELINE = Path(__file__).with_name("comment_baseline.json")
PYPROJECT = REPO / "pyproject.toml"

_DIRECTIVE_RE = re.compile(
    r"^#\s*(?:noqa\b|pyright:|type:\s*(?:ignore|noqa)\b|NOSONAR\b|"
    r"pragma:\s*no\s*cover\b|fmt:\s*(?:off|on|skip)\b|"
    r"ruff:|pylint:|mypy:|isort:|nosec\b|!|-\*-\s*coding)",
    re.IGNORECASE,
)
_SUPPRESSION_RE = re.compile(
    r"^#\s*(?:noqa\b|pyright:\s*ignore\b|type:\s*ignore\b|NOSONAR\b)",
    re.IGNORECASE,
)


def _is_str_expr(stmt: ast.stmt) -> bool:
    return (
        isinstance(stmt, ast.Expr)
        and isinstance(stmt.value, ast.Constant)
        and isinstance(stmt.value.value, str)
    )


def _count_orphan_body_strings(tree: ast.Module) -> int:
    """Count bare string statements that are NOT module/class/function/attribute docstrings."""
    count = 0

    def walk(stmts: list[ast.stmt], *, allow_first_doc: bool, is_class: bool) -> None:
        nonlocal count
        for idx, stmt in enumerate(stmts):
            if _is_str_expr(stmt):
                if idx == 0 and allow_first_doc:
                    continue
                if is_class and idx > 0 and isinstance(stmts[idx - 1], ast.Assign | ast.AnnAssign):
                    continue
                count += 1
            elif isinstance(stmt, ast.FunctionDef | ast.AsyncFunctionDef):
                walk(stmt.body, allow_first_doc=True, is_class=False)
            elif isinstance(stmt, ast.ClassDef):
                walk(stmt.body, allow_first_doc=True, is_class=True)
            elif isinstance(stmt, ast.If | ast.For | ast.AsyncFor | ast.While):
                walk(stmt.body, allow_first_doc=False, is_class=False)
                walk(stmt.orelse, allow_first_doc=False, is_class=False)
            elif isinstance(stmt, ast.With | ast.AsyncWith):
                walk(stmt.body, allow_first_doc=False, is_class=False)
            elif isinstance(stmt, ast.Try | ast.TryStar):
                walk(stmt.body, allow_first_doc=False, is_class=False)
                for handler in stmt.handlers:
                    walk(handler.body, allow_first_doc=False, is_class=False)
                walk(stmt.orelse, allow_first_doc=False, is_class=False)
                walk(stmt.finalbody, allow_first_doc=False, is_class=False)
            elif isinstance(stmt, ast.Match):
                for case in stmt.cases:
                    walk(case.body, allow_first_doc=False, is_class=False)

    walk(tree.body, allow_first_doc=True, is_class=False)
    return count


def measure_file(path: Path, root: Path = REPO) -> dict[str, int]:
    """Measure ``prose``, ``directive``, and ``body-str`` counts for one Python file."""
    rel = path.relative_to(root).as_posix()
    text = path.read_text(encoding="utf-8", errors="replace")
    prose = 0
    directives = 0
    try:
        for tok in tokenize.generate_tokens(io.StringIO(text).readline):
            if tok.type != tokenize.COMMENT:
                continue
            if _DIRECTIVE_RE.match(tok.string):
                if _SUPPRESSION_RE.match(tok.string):
                    directives += 1
            else:
                prose += 1
    except tokenize.TokenError:
        pass  # syntax/token errors are reported by ruff and pytest

    body_strings = 0
    try:
        tree = ast.parse(text)
    except SyntaxError:
        tree = None
    if tree is not None:
        body_strings = _count_orphan_body_strings(tree)

    return {
        f"prose:{rel}": prose,
        f"directive:{rel}": directives,
        f"body-str:{rel}": body_strings,
    }


def measure_dead_noqa(src: Path | None = None, root: Path | None = None) -> dict[str, int]:
    """Count ``RUF100`` unused-``# noqa`` diagnostics per file under ``src``."""
    src_dir = SRC if src is None else src
    repo_root = REPO if root is None else root
    proc = subprocess.run(  # noqa: S603 - fixed argv, own interpreter, no shell
        [
            sys.executable,
            "-m",
            "ruff",
            "check",
            "--extend-select",
            "RUF100",
            "--config",
            str(PYPROJECT),
            "--output-format",
            "json",
            "--exit-zero",
            "--no-cache",
            str(src_dir),
        ],
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"ruff RUF100 failed ({proc.returncode}): {proc.stderr.strip()}")
    counts: dict[str, int] = {}
    for diag in json.loads(proc.stdout or "[]"):
        if diag.get("code") != "RUF100":
            continue
        rel = Path(diag["filename"]).resolve().relative_to(repo_root.resolve()).as_posix()
        key = f"dead-noqa:{rel}"
        counts[key] = counts.get(key, 0) + 1
    return counts


def measure_all(src: Path | None = None, root: Path | None = None) -> dict[str, int]:
    """Measure every metric for all ``.py`` files under ``src``."""
    src_dir = SRC if src is None else src
    repo_root = REPO if root is None else root
    out: dict[str, int] = {}
    if not src_dir.is_dir():
        return out
    for path in sorted(src_dir.rglob("*.py")):
        if "__pycache__" not in path.parts:
            out.update(measure_file(path, repo_root))
    out.update(measure_dead_noqa(src_dir, repo_root))
    return out


def load_baseline(path: Path | None = None) -> dict[str, int]:
    baseline_path = BASELINE if path is None else path
    return json.loads(baseline_path.read_text(encoding="utf-8")) if baseline_path.is_file() else {}


def violations(current: dict[str, int], baseline: dict[str, int]) -> list[str]:
    """Return ratchet violations (any metric exceeding its baseline cap, or new > 0)."""
    bad: list[str] = []
    for key, value in sorted(current.items()):
        if value <= 0:
            continue
        allowed = baseline.get(key)
        if allowed is None:
            bad.append(f"{key}: {value} > 0 (new; not in comment_baseline.json)")
        elif value > allowed:
            bad.append(f"{key}: grew {allowed} -> {value} (baseline may only shrink)")
    return bad


def tightenable(current: dict[str, int], baseline: dict[str, int]) -> list[tuple[str, int, int]]:
    """Entries where current count dropped strictly below the recorded baseline cap."""
    out: list[tuple[str, int, int]] = []
    for key, old in sorted(baseline.items()):
        now = current.get(key, 0)
        if now < old:
            out.append((key, old, now))
    return out


def ratcheted(current: dict[str, int], baseline: dict[str, int]) -> dict[str, int]:
    """Lower or drop improved entries; never add keys or raise caps."""
    out: dict[str, int] = {}
    for key, old in sorted(baseline.items()):
        now = current.get(key, 0)
        if now > 0:
            out[key] = min(old, now)
    return out


def escalations(head: dict[str, int], base: dict[str, int]) -> list[str]:
    """Entries the committed baseline adds or raises compared with ``base``."""
    bad: list[str] = []
    for key, value in sorted(head.items()):
        if key in base and value > base[key]:
            bad.append(f"{key}: raised {base[key]} -> {value} by hand")
        elif key not in base:
            bad.append(f"{key}: added by hand")
    return bad


def base_baseline(ref: str) -> dict[str, int] | None:
    def git(*args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(  # noqa: S603 - fixed argv, no shell
            ["git", *args],  # noqa: S607
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=False,
            cwd=REPO,
        )

    if git("rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}").returncode != 0:
        raise SystemExit(f"--base-ref {ref!r} is not a commit here (fetch it first)")
    proc = git("show", f"{ref}:{BASELINE.relative_to(REPO).as_posix()}")
    if proc.returncode != 0:
        return None
    return json.loads(proc.stdout)


def update_baseline(
    src: Path | None = None, root: Path | None = None, path: Path | None = None
) -> int:
    src_dir = SRC if src is None else src
    repo_root = REPO if root is None else root
    baseline_path = BASELINE if path is None else path
    current = measure_all(src_dir, repo_root)
    baseline = load_baseline(baseline_path)
    bad = violations(current, baseline)
    if bad:
        print("\n".join(["cannot update the baseline while there are violations:", *bad]))
        return 1
    new_baseline = ratcheted(current, baseline)
    baseline_path.write_text(
        json.dumps(new_baseline, indent=1) + "\n",
        encoding="utf-8",
        newline="\n",
    )
    dropped = len(baseline) - len(new_baseline)
    delta = sum(baseline.values()) - sum(new_baseline.values())
    print(
        f"comment baseline tightened: {baseline_path.name} "
        f"({len(new_baseline)} entries, -{dropped} dropped, -{delta} total count)"
    )
    return 0


ADVICE = (
    "Remove unnecessary prose comments, dead `# noqa` (RUF100), and avoidable suppressions "
    "in src/gflow_cli/plus/ instead of raising comment_baseline.json. "
    "See skills/comment-hygiene/SKILL.md."
)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--update-baseline", action="store_true")
    mode.add_argument("--base-ref", metavar="REF")
    args = ap.parse_args(argv)
    if args.update_baseline:
        return update_baseline()
    current = measure_all()
    baseline = load_baseline()
    bad = violations(current, baseline)
    base = base_baseline(args.base_ref) if args.base_ref else None
    if base is not None:
        bad += escalations(baseline, base)
    if bad:
        print("\n".join(["COMMENT GATE FAILED:", *bad, ADVICE]), file=sys.stderr)
        return 1
    shrank = tightenable(current, baseline)
    if shrank:
        saved = sum(old - now for _, old, now in shrank)
        print(
            f"comment gate passed ({len(shrank)} baseline entry(s) can be tightened by -{saved} "
            "— run: uv run python scripts/ci/check_comments.py --update-baseline)"
        )
    else:
        print(
            f"comment gate passed ({len(baseline)} baselined entries, "
            f"total={sum(v for v in current.values() if v > 0)})."
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
