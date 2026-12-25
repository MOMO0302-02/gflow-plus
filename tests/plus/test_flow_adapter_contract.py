"""Contract tests protecting the gflow-plus <-> upstream adapter boundary."""

from __future__ import annotations

import importlib.util
from pathlib import Path

from gflow_cli.plus.pool.flow_adapter import UPSTREAM_PATCH_BOUNDARY, verify_upstream_seams

_REPO_ROOT = Path(__file__).resolve().parents[2]


def _load_classifier() -> object:
    script = _REPO_ROOT / "scripts" / "dev" / "classify_upstream_diff.py"
    spec = importlib.util.spec_from_file_location("classify_upstream_diff", script)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_upstream_seams_contract_holds() -> None:
    seams = verify_upstream_seams()
    assert seams
    assert all(seams.values()), f"Broken upstream seam(s): {seams}"


def test_patch_boundary_docs_and_paths_exist() -> None:
    doc = _REPO_ROOT / "docs" / "plus" / "UPSTREAM_PATCH_BOUNDARY.md"
    assert doc.is_file()
    text = doc.read_text(encoding="utf-8")
    assert "src/gflow_cli/mcp/tools.py" in UPSTREAM_PATCH_BOUNDARY
    assert "src/gflow_cli/mcp/resources.py" in UPSTREAM_PATCH_BOUNDARY
    for rel_path in UPSTREAM_PATCH_BOUNDARY:
        assert (_REPO_ROOT / rel_path).is_file(), f"Missing boundary file: {rel_path}"
        assert rel_path in text, f"Undocumented boundary file: {rel_path}"


def test_classify_upstream_diff_buckets() -> None:
    mod = _load_classifier()
    classify_paths = mod.classify_paths
    assert classify_paths(["src/gflow_cli/api/transports/_mc_submit_observe.py"]) == (
        "BOUNDARY_CONFLICT",
        ["src/gflow_cli/api/transports/_mc_submit_observe.py"],
    )
    assert classify_paths(["src/gflow_cli/services/project_title_sync.py"]) == (
        "SKIP_UPSTREAM_ONLY",
        ["src/gflow_cli/services/project_title_sync.py"],
    )
    assert classify_paths(["src/gflow_cli/api/model_catalog.py", "tests/api/test_model.py"]) == (
        "SAFE_CHERRY_PICK",
        [],
    )
