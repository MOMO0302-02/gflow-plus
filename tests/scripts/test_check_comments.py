"""Unit tests for the progressive plus/ comment & directive ratchet gate."""

from __future__ import annotations

from pathlib import Path

import pytest

from scripts.ci import check_comments as cc


def _write(root: Path, rel: str, body: str) -> Path:
    path = root / "src" / "gflow_cli" / "plus" / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    return path


def _scan(root: Path) -> dict[str, int]:
    return cc.measure_all(root / "src" / "gflow_cli" / "plus", root)


def test_clean_file_with_docstrings_and_fmt_directive_passes(tmp_path: Path) -> None:
    _write(
        tmp_path,
        "clean.py",
        '"""Module docstring."""\n'
        "\n"
        "class Item:\n"
        '    """Class docstring."""\n'
        "\n"
        "    value: int\n"
        '    """Attribute docstring."""\n'
        "\n"
        "    def run(self) -> int:\n"
        '        """Method docstring."""\n'
        "        x = 1  # pragma: no cover\n"
        "        return x  # fmt: skip\n",
    )
    assert cc.violations(_scan(tmp_path), {}) == []


def test_new_prose_comment_fails_without_baseline(tmp_path: Path) -> None:
    _write(tmp_path, "noisy.py", "# standalone prose\nx = 1  # inline prose\n")
    bad = cc.violations(_scan(tmp_path), {})
    assert bad == ["prose:src/gflow_cli/plus/noisy.py: 2 > 0 (new; not in comment_baseline.json)"]


def test_new_suppression_directives_fail_without_baseline(tmp_path: Path) -> None:
    _write(
        tmp_path,
        "sup.py",
        "x = 1  # pyright: ignore[reportPrivateUsage]\n"
        "y = 2  # type: ignore[attr-defined]\n"
        "z = 3  # NOSONAR\n",
    )
    bad = cc.violations(_scan(tmp_path), {})
    assert bad == ["directive:src/gflow_cli/plus/sup.py: 3 > 0 (new; not in comment_baseline.json)"]


def test_dead_noqa_is_caught_by_ruff_ruf100(tmp_path: Path) -> None:
    _write(tmp_path, "dead.py", "def f() -> int:\n    return 1  # noqa: BLE001\n")
    current = _scan(tmp_path)
    assert current["dead-noqa:src/gflow_cli/plus/dead.py"] == 1
    assert current["directive:src/gflow_cli/plus/dead.py"] == 1
    bad = cc.violations(current, {})
    assert any(v.startswith("dead-noqa:src/gflow_cli/plus/dead.py: 1 > 0") for v in bad)
    assert any(v.startswith("directive:src/gflow_cli/plus/dead.py: 1 > 0") for v in bad)


def test_orphan_body_string_is_caught_as_goodhart_guard(tmp_path: Path) -> None:
    _write(
        tmp_path,
        "dodge.py",
        "def f(flag: bool) -> int:\n"
        '    """Real docstring."""\n'
        '    "disguised comment inside body"\n'
        "    if flag:\n"
        '        "another disguised comment"\n'
        "    return 1\n",
    )
    bad = cc.violations(_scan(tmp_path), {})
    assert bad == [
        "body-str:src/gflow_cli/plus/dodge.py: 2 > 0 (new; not in comment_baseline.json)"
    ]


def test_baselined_file_may_stay_or_shrink_but_not_grow(tmp_path: Path) -> None:
    _write(tmp_path, "debt.py", "# line 1\n# line 2\nx = 1\n")
    key = "prose:src/gflow_cli/plus/debt.py"
    current = _scan(tmp_path)
    assert cc.violations(current, {key: 2}) == []
    assert cc.violations(current, {key: 3}) == []
    assert cc.tightenable(current, {key: 3}) == [(key, 3, 2)]
    assert cc.violations(current, {key: 1}) == [f"{key}: grew 1 -> 2 (baseline may only shrink)"]


def test_update_baseline_tightens_and_drops_zeroed_entries(tmp_path: Path) -> None:
    p = _write(tmp_path, "debt.py", "# one\nx = 1\n")
    baseline_file = tmp_path / "comment_baseline.json"
    baseline_file.write_text(
        '{\n "prose:src/gflow_cli/plus/debt.py": 3,\n "prose:src/gflow_cli/plus/gone.py": 2\n}\n',
        encoding="utf-8",
    )
    code = cc.update_baseline(tmp_path / "src" / "gflow_cli" / "plus", tmp_path, baseline_file)
    assert code == 0
    assert cc.load_baseline(baseline_file) == {"prose:src/gflow_cli/plus/debt.py": 1}

    p.write_text("x = 1\n", encoding="utf-8")
    code = cc.update_baseline(tmp_path / "src" / "gflow_cli" / "plus", tmp_path, baseline_file)
    assert code == 0
    assert cc.load_baseline(baseline_file) == {}


def test_update_baseline_refuses_while_violations_exist(tmp_path: Path) -> None:
    _write(tmp_path, "bad.py", "# new comment\nx = 1\n")
    baseline_file = tmp_path / "comment_baseline.json"
    baseline_file.write_text("{}\n", encoding="utf-8")
    code = cc.update_baseline(tmp_path / "src" / "gflow_cli" / "plus", tmp_path, baseline_file)
    assert code == 1
    assert baseline_file.read_text(encoding="utf-8") == "{}\n"


def test_base_ref_escalations_reject_hand_edits() -> None:
    base = {"prose:a.py": 2, "directive:b.py": 4}
    assert cc.escalations({"prose:a.py": 2, "directive:b.py": 3}, base) == []
    assert cc.escalations({"prose:a.py": 3, "directive:b.py": 4}, base) == [
        "prose:a.py: raised 2 -> 3 by hand"
    ]
    assert cc.escalations({**base, "prose:c.py": 1}, base) == ["prose:c.py: added by hand"]


def test_unknown_base_ref_exits_loudly() -> None:
    with pytest.raises(SystemExit, match="not a commit"):
        cc.base_baseline("no-such-ref-comment-gate")


def test_committed_baseline_is_well_formed() -> None:
    baseline = cc.load_baseline()
    assert isinstance(baseline, dict)
    valid_prefixes = ("dead-noqa:", "prose:", "directive:", "body-str:")
    for key, value in baseline.items():
        assert key.startswith(valid_prefixes), f"unexpected baseline key prefix: {key}"
        assert isinstance(value, int) and value > 0, f"non-positive baseline cap: {key}={value}"


def test_main_prints_tighten_hint_when_counts_drop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _write(tmp_path, "shrunk.py", "# only one\nx = 1\n")
    baseline_file = tmp_path / "comment_baseline.json"
    baseline_file.write_text('{"prose:src/gflow_cli/plus/shrunk.py": 3}\n', encoding="utf-8")
    monkeypatch.setattr(cc, "REPO", tmp_path)
    monkeypatch.setattr(cc, "SRC", tmp_path / "src" / "gflow_cli" / "plus")
    monkeypatch.setattr(cc, "BASELINE", baseline_file)
    assert cc.main([]) == 0
    out = capsys.readouterr().out
    assert "--update-baseline" in out
    assert "-2" in out
