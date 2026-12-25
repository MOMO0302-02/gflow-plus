"""AST hygiene guard enforcing locale-invariant DOM selectors in transports.

Mechanizes the selector discipline moved out of ``AGENTS.md``: transport modules under
``src/gflow_cli/api/transports/`` must rely on structural anchors (ARIA roles, icon
ligatures, hrefs, DOM hierarchy) rather than localized visible-text selectors
(``:has-text(``, ``.get_by_text(``, or Playwright ``text=`` selectors).

Four legacy ``ui_automation`` modules pre-dating migrated Flow carry an exact shrink-only
cap below; EVERY modern/migrated transport module (``_mc_*.py``, ``migrated_composer.py``,
``agent_only_composer.py``, etc.) and every new file must have 0 text-dependent selectors.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TRANSPORTS_DIR = ROOT / "src" / "gflow_cli" / "api" / "transports"

_TEXT_SELECTOR_RE = re.compile(r":has-text\(|get_by_text\(|^text=")

# Shrink-only legacy caps for pre-migrated labs.google ui_automation modules.
# Never raise these numbers or add new files here.
_LEGACY_TEXT_SELECTOR_CAPS: dict[str, int] = {
    "src/gflow_cli/api/transports/_ui_common.py": 67,
    "src/gflow_cli/api/transports/_ui_session.py": 1,
    "src/gflow_cli/api/transports/_video_common.py": 10,
    "src/gflow_cli/api/transports/_video_settings.py": 1,
}


def _docstring_value_ids(tree: ast.AST) -> set[int]:
    ids: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Module | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef):
            if (
                node.body
                and isinstance(node.body[0], ast.Expr)
                and isinstance(node.body[0].value, ast.Constant)
                and isinstance(node.body[0].value.value, str)
            ):
                ids.add(id(node.body[0].value))
    return ids


def find_text_selector_hits(source: str) -> list[tuple[int, str]]:
    """Return ``(lineno, snippet)`` for non-docstring text-dependent selectors in ``source``."""
    tree = ast.parse(source)
    doc_ids = _docstring_value_ids(tree)
    hits: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and id(node) not in doc_ids
        ):
            if _TEXT_SELECTOR_RE.search(node.value):
                hits.append((node.lineno, node.value[:60]))
        elif isinstance(node, ast.Attribute) and node.attr == "get_by_text":
            hits.append((node.lineno, ".get_by_text"))
    return sorted(hits)


def test_transports_do_not_introduce_text_dependent_selectors() -> None:
    violations: list[str] = []
    for path in sorted(TRANSPORTS_DIR.rglob("*.py")):
        if "__pycache__" in path.parts:
            continue
        rel = path.relative_to(ROOT).as_posix()
        hits = find_text_selector_hits(path.read_text(encoding="utf-8"))
        cap = _LEGACY_TEXT_SELECTOR_CAPS.get(rel, 0)
        if len(hits) > cap:
            sample = ", ".join(f"L{ln}:{txt!r}" for ln, txt in hits[:3])
            violations.append(f"{rel}: {len(hits)} > {cap} ({sample})")
    assert not violations, (
        "Locale-dependent text selectors added in src/gflow_cli/api/transports/ "
        "(use structural anchors / icon ligatures instead):\n" + "\n".join(violations)
    )


def test_detector_flags_has_text_get_by_text_and_text_engine() -> None:
    sample = (
        '"""Docstring mentioning :has-text("ok") is ignored."""\n'
        "def probe(page, label: str) -> None:\n"
        "    page.locator(\"button:has-text('Submit')\")\n"
        '    page.get_by_text("Download")\n'
        '    page.locator("text=Create")\n'
        "    page.locator(f\"[role='tab']:has-text('{label}')\")\n"
    )
    hits = find_text_selector_hits(sample)
    assert len(hits) == 4


def test_detector_allows_structural_selectors() -> None:
    sample = (
        "def probe(page) -> None:\n"
        '    page.locator("flow-creative-agent-prompt-box mat-icon")\n'
        "    page.locator(\"[role='dialog']:has(a[href*='changelog']) button\")\n"
        '    page.locator("img[data-media-id]")\n'
    )
    assert find_text_selector_hits(sample) == []
