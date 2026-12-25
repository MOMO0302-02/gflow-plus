"""Regression tests for lazy CLI startup, zero-lock read-only pool commands, and media CTE."""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from gflow_cli.cli import main as cli_main
from gflow_cli.config import reset_settings
from gflow_cli.data.store import DataStore
from gflow_cli.plus import mcp_plus_ops
from gflow_cli.plus.config import reset_plus_settings
from gflow_cli.plus.media_query import query_cross_account_media
from gflow_cli.plus.pool.owner import OwnerRegistry
from gflow_cli.plus.pool.state_store import PlusStateStore

_LEGACY_CROSS_ACCOUNT_MEDIA_SQL = """
    SELECT
        a.flow_media_id    AS media_id,
        a.kind             AS kind,
        a.profile_name     AS profile,
        a.flow_project_id  AS project_id,
        op.prompt          AS prompt,
        a.aspect_ratio     AS aspect,
        a.model            AS model,
        a.duration_seconds AS duration,
        a.created_at       AS created_at,
        lfa.latest_path    AS local_path,
        COUNT(*) OVER()    AS total_matched
    FROM assets a
    LEFT JOIN (
        SELECT oa2.asset_id, MAX(o2.prompt) AS prompt
          FROM operation_assets oa2
          JOIN operations o2 ON o2.id = oa2.operation_id
         WHERE oa2.role = 'output'
         GROUP BY oa2.asset_id
    ) op ON op.asset_id = a.id
    LEFT JOIN (
        SELECT
            asset_id,
            (
                SELECT lf2.path
                FROM local_files lf2
                WHERE lf2.asset_id = lf.asset_id
                  AND lf2.superseded_at IS NULL
                ORDER BY lf2.created_at DESC, lf2.id DESC
                LIMIT 1
            ) AS latest_path
        FROM local_files lf
        WHERE lf.superseded_at IS NULL
        GROUP BY lf.asset_id
    ) lfa ON lfa.asset_id = a.id
    WHERE a.kind IN ('image', 'video')
      AND (:kind IS NULL OR a.kind = :kind)
      AND (:profile IS NULL OR a.profile_name = :profile)
      AND (:project_id IS NULL OR a.flow_project_id = :project_id)
      AND (
          :pattern IS NULL
          OR LOWER(
              COALESCE(a.flow_media_id, '') || ' ' ||
              COALESCE(a.profile_name, '') || ' ' ||
              COALESCE(a.model, '') || ' ' ||
              COALESCE(lfa.latest_path, '') || ' ' ||
              COALESCE(op.prompt, '')
          ) LIKE :pattern ESCAPE '\\'
      )
    ORDER BY a.created_at DESC
    LIMIT :limit OFFSET :offset
"""


def _run_py(code: str, *, env_extra: dict[str, str] | None = None) -> dict[str, Any]:
    env = os.environ.copy()
    env["PYTHONUTF8"] = "1"
    env["GFLOW_CLI_TELEMETRY"] = "0"
    if env_extra:
        env.update(env_extra)
    proc = subprocess.run(
        [sys.executable, "-c", code],
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=30,
        check=True,
    )
    return json.loads(proc.stdout)


def test_gflow_version_subprocess_skips_heavy_imports() -> None:
    """Fresh ``gflow --version`` must not import MCP/HTTP/browser/subcommand modules."""
    code = """
import io, json, sys
from contextlib import redirect_stdout
from gflow_cli.cli import main
buf = io.StringIO()
with redirect_stdout(buf):
    try:
        main(["--version"], prog_name="gflow", standalone_mode=False)
    except SystemExit:
        pass
loaded = sorted(
    m for m in (
        "mcp", "uvicorn", "starlette", "playwright",
        "gflow_cli.cli_video", "gflow_cli.cli_media", "gflow_cli.plus.cli_plus",
        "gflow_cli.plus.mcp_plus_ops",
    )
    if m in sys.modules
)
print(json.dumps({
    "out": buf.getvalue().strip(),
    "loaded": loaded,
    "total_modules": len(sys.modules),
}))
"""
    info = _run_py(code)
    assert "version" in info["out"]
    assert info["loaded"] == [], f"Unexpected eager imports on --version: {info['loaded']}"
    assert info["total_modules"] < 180, f"Too many modules loaded: {info['total_modules']}"


def test_cli_plus_and_media_query_import_skip_mcp_stack() -> None:
    """Importing ``cli_plus`` and ``media_query`` must never load mcp/uvicorn/starlette."""
    code = """
import json, sys
import gflow_cli.plus.cli_plus
import gflow_cli.plus.media_query
loaded = sorted(
    m for m in ("mcp", "uvicorn", "starlette", "playwright", "gflow_cli.plus.mcp_plus_ops")
    if m in sys.modules
)
print(json.dumps({"loaded": loaded}))
"""
    info = _run_py(code)
    assert info["loaded"] == [], f"Heavy modules leaked on cli_plus import: {info['loaded']}"


def test_plus_help_subprocess_skips_mcp_and_playwright() -> None:
    """Invoking ``gflow plus --help`` only loads cli_plus, never MCP or Playwright."""
    code = """
import io, json, sys
from contextlib import redirect_stdout
from gflow_cli.cli import main
buf = io.StringIO()
with redirect_stdout(buf):
    try:
        main(["plus", "--help"], prog_name="gflow", standalone_mode=False)
    except SystemExit:
        pass
loaded = sorted(
    m for m in ("mcp", "uvicorn", "starlette", "playwright", "gflow_cli.cli_video")
    if m in sys.modules
)
print(json.dumps({"loaded": loaded, "has_pool": "pool" in buf.getvalue()}))
"""
    info = _run_py(code)
    assert info["has_pool"] is True
    assert info["loaded"] == [], f"Unexpected modules on `gflow plus --help`: {info['loaded']}"


def test_readonly_pool_commands_create_zero_lock_files_on_fresh_home(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Read-only pool/media commands must create 0 .lock files and never touch plus_owners/."""
    home = tmp_path / "fresh_home"
    home.mkdir()
    monkeypatch.setenv("GFLOW_CLI_HOME", str(home))
    monkeypatch.setenv("GFLOW_CLI_DB_PATH", str(home / "gflow.db"))
    monkeypatch.delenv("GFLOW_PLUS_STATE_DB_PATH", raising=False)
    reset_settings()
    reset_plus_settings()

    runner = CliRunner()
    try:
        for argv in (
            ["plus", "pool", "status", "--json"],
            ["plus", "pool", "batches", "--json"],
            ["plus", "pool", "progress", "--json"],
            ["plus", "pool", "jobs", "--json"],
            ["plus", "pool", "pick", "--json"],
            ["plus", "health", "--no-refresh", "--json"],
            ["plus", "media", "--json"],
        ):
            res = runner.invoke(cli_main, argv, catch_exceptions=False)
            assert res.exit_code == 0, f"{argv} failed: {res.output}"
            parsed = json.loads(res.stdout)
            assert isinstance(parsed, dict)

        owners_dir = home / "plus_owners"
        locks = list(owners_dir.glob("*.lock")) if owners_dir.is_dir() else []
        assert locks == [], f"Read-only commands leaked lock files: {locks}"
        assert not (home / "plus_state.db").exists(), "Read-only commands created plus_state.db"
    finally:
        reset_settings()
        reset_plus_settings()


def test_readonly_pool_commands_leave_existing_db_untouched_and_create_zero_locks(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Read-only pool commands must not modify existing plus_state.db mtime or create locks."""
    home = tmp_path / "existing_home"
    home.mkdir()
    db_path = home / "plus_state.db"
    store = PlusStateStore(db_path)
    close_fn = getattr(store, "close", None)
    if callable(close_fn):
        close_fn()
    mtime_before = db_path.stat().st_mtime_ns

    monkeypatch.setenv("GFLOW_CLI_HOME", str(home))
    monkeypatch.setenv("GFLOW_CLI_DB_PATH", str(home / "gflow.db"))
    monkeypatch.delenv("GFLOW_PLUS_STATE_DB_PATH", raising=False)
    reset_settings()
    reset_plus_settings()

    runner = CliRunner()
    try:
        for argv in (
            ["plus", "pool", "status", "--json"],
            ["plus", "pool", "batches", "--json"],
            ["plus", "pool", "jobs", "--json"],
            ["plus", "pool", "progress", "--json"],
        ):
            res = runner.invoke(cli_main, argv, catch_exceptions=False)
            assert res.exit_code == 0, f"{argv} failed: {res.output}"
            assert isinstance(json.loads(res.stdout), dict)

        assert db_path.stat().st_mtime_ns == mtime_before
        owners_dir = home / "plus_owners"
        locks = list(owners_dir.glob("*.lock")) if owners_dir.is_dir() else []
        assert locks == []
    finally:
        reset_settings()
        reset_plus_settings()


def test_owner_registry_close_unlinks_own_lock_file(tmp_path: Path) -> None:
    """Clean OwnerRegistry shutdown releases and deletes its own .lock file."""
    owners_dir = tmp_path / "plus_owners"
    reg = OwnerRegistry(owners_dir)
    lock_file = owners_dir / f"{reg.owner_id}.lock"
    assert lock_file.is_file()
    reg.close()
    assert not lock_file.exists()


def _seed_synthetic_catalog(db_path: Path, media_dir: Path) -> None:
    store = DataStore.open(db_path)
    store.close()
    f_img1_old = media_dir / "img1_old.png"
    f_img1_new = media_dir / "img1_new.png"
    f_img1_sup = media_dir / "img1_superseded.png"
    f_vid1 = media_dir / "vid1.mp4"
    f_img2 = media_dir / "img2_50%_wild.png"
    for p in (f_img1_old, f_img1_new, f_img1_sup, f_vid1, f_img2):
        p.write_bytes(b"data")

    con = sqlite3.connect(db_path)
    try:
        with con:
            con.executemany(
                "INSERT INTO projects "
                "(id, profile_name, flow_project_id, title, source, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                [
                    ("p1", "acc_a", "proj-1", "P1", "created", "2026-12-01T00:00:00Z"),
                    ("p2", "acc_b", "proj-2", "P2", "created", "2026-12-01T00:01:00Z"),
                ],
            )
            con.executemany(
                "INSERT INTO assets (id, profile_name, flow_project_id, flow_media_id, kind, "
                "status, model, aspect_ratio, duration_seconds, metadata_json, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        "a1",
                        "acc_a",
                        "proj-1",
                        "11111111-1111-1111-1111-111111111111",
                        "image",
                        "ready",
                        "nano-banana-2",
                        "16:9",
                        None,
                        "{}",
                        "2026-12-01T10:00:00Z",
                    ),
                    (
                        "a2",
                        "acc_b",
                        "proj-2",
                        "22222222-2222-2222-2222-222222222222",
                        "video",
                        "ready",
                        "veo-3.1-fast",
                        "9:16",
                        8.0,
                        "{}",
                        "2026-12-01T10:05:00Z",
                    ),
                    (
                        "a3",
                        "acc_a",
                        "proj-1",
                        "33333333-3333-3333-3333-333333333333",
                        "image",
                        "ready",
                        "imagen-4",
                        "1:1",
                        None,
                        "{}",
                        "2026-12-01T10:10:00Z",
                    ),
                    (
                        "a4",
                        "acc_b",
                        "proj-2",
                        "44444444-4444-4444-4444-444444444444",
                        "video",
                        "ready",
                        "veo-3.1-quality",
                        "16:9",
                        5.0,
                        "{}",
                        "2026-12-01T10:15:00Z",
                    ),
                    (
                        "a_audio",
                        "acc_a",
                        "proj-1",
                        "55555555-5555-5555-5555-555555555555",
                        "audio",
                        "ready",
                        "lyria",
                        None,
                        12.0,
                        "{}",
                        "2026-12-01T10:20:00Z",
                    ),
                ],
            )
            con.executemany(
                "INSERT INTO local_files "
                "(id, profile_name, asset_id, path, created_at, superseded_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                [
                    ("lf1", "acc_a", "a1", str(f_img1_old), "2026-12-01T10:00:01Z", None),
                    ("lf2", "acc_a", "a1", str(f_img1_new), "2026-12-01T10:00:05Z", None),
                    (
                        "lf3",
                        "acc_a",
                        "a1",
                        str(f_img1_sup),
                        "2026-12-01T10:00:09Z",
                        "2026-12-01T10:00:10Z",
                    ),
                    ("lf4", "acc_b", "a2", str(f_vid1), "2026-12-01T10:05:01Z", None),
                    ("lf5", "acc_a", "a3", str(f_img2), "2026-12-01T10:10:01Z", None),
                ],
            )
            con.executemany(
                "INSERT INTO operations (id, profile_name, mode, status, prompt, model, "
                "flow_project_id, started_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        "op1",
                        "acc_a",
                        "t2i",
                        "succeeded",
                        "misty mountain sunrise",
                        "nano-banana-2",
                        "proj-1",
                        "2026-12-01T10:00:00Z",
                    ),
                    (
                        "op1_in",
                        "acc_a",
                        "i2v",
                        "succeeded",
                        "input-role prompt should be ignored",
                        "veo-3.1-fast",
                        "proj-1",
                        "2026-12-01T10:01:00Z",
                    ),
                    (
                        "op2",
                        "acc_b",
                        "t2v",
                        "succeeded",
                        "neon cyberpunk alley in rain",
                        "veo-3.1-fast",
                        "proj-2",
                        "2026-12-01T10:05:00Z",
                    ),
                    (
                        "op3",
                        "acc_a",
                        "t2i",
                        "succeeded",
                        "50% discount studio portrait_shot",
                        "imagen-4",
                        "proj-1",
                        "2026-12-01T10:10:00Z",
                    ),
                ],
            )
            con.executemany(
                "INSERT INTO operation_assets (operation_id, asset_id, role, position) "
                "VALUES (?, ?, ?, ?)",
                [
                    ("op1", "a1", "output", 0),
                    ("op1_in", "a1", "input", 0),
                    ("op2", "a2", "output", 0),
                    ("op3", "a3", "output", 0),
                ],
            )
    finally:
        con.close()


def _legacy_expected(
    db_path: Path,
    *,
    kind: str = "all",
    profile: str | None = None,
    project_id: str | None = None,
    query: str | None = None,
    limit: int = 20,
    offset: int = 0,
) -> tuple[int, list[tuple[Any, ...]]]:
    pattern = None
    if query and query.strip():
        escaped = (
            query.strip().lower().replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        )
        pattern = f"%{escaped}%"
    con = sqlite3.connect(f"{db_path.resolve().as_uri()}?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    try:
        rows = con.execute(
            _LEGACY_CROSS_ACCOUNT_MEDIA_SQL,
            {
                "kind": None if kind == "all" else kind,
                "profile": profile,
                "project_id": project_id,
                "pattern": pattern,
                "limit": max(1, min(limit, 200)),
                "offset": max(0, offset),
            },
        ).fetchall()
    finally:
        con.close()
    total = int(rows[0]["total_matched"]) if rows else 0
    tuples = [
        (r["media_id"], r["kind"], r["profile"], r["project_id"], r["prompt"], r["local_path"])
        for r in rows
    ]
    return total, tuples


@pytest.mark.parametrize(
    "kwargs",
    [
        {"kind": "all", "limit": 20, "offset": 0},
        {"kind": "all", "limit": 2, "offset": 0},
        {"kind": "all", "limit": 2, "offset": 2},
        {"kind": "all", "limit": 2, "offset": 10},
        {"kind": "image", "limit": 20, "offset": 0},
        {"kind": "video", "limit": 20, "offset": 0},
        {"kind": "all", "profile": "acc_a", "limit": 20, "offset": 0},
        {"kind": "all", "project_id": "proj-2", "limit": 20, "offset": 0},
        {"kind": "all", "query": "cyberpunk", "limit": 20, "offset": 0},
        {"kind": "all", "query": "50%", "limit": 20, "offset": 0},
        {"kind": "all", "query": "portrait_shot", "limit": 20, "offset": 0},
        {"kind": "video", "query": "veo-3.1", "limit": 1, "offset": 1},
        {"kind": "all", "query": "input-role", "limit": 20, "offset": 0},
    ],
)
def test_page_first_cte_matches_legacy_sql_exactly(
    tmp_path: Path,
    kwargs: dict[str, Any],
) -> None:
    """Optimized page-first CTE & search SQL must match legacy SQL across all filter combos."""
    db_path = tmp_path / "gflow.db"
    media_dir = tmp_path / "media"
    media_dir.mkdir()
    _seed_synthetic_catalog(db_path, media_dir)

    exp_total, exp_rows = _legacy_expected(db_path, **kwargs)
    actual = query_cross_account_media(db_path=db_path, **kwargs)

    assert actual["status"] == "ok"
    assert actual["total_matched"] == exp_total
    assert actual["count"] == len(exp_rows)
    got_rows = [
        (
            item["media_id"],
            item["kind"],
            item["profile"],
            item["project_id"],
            item["prompt"],
            item["local_path"],
        )
        for item in actual["items"]
    ]
    assert got_rows == exp_rows


def test_mcp_plus_ops_reexports_query_cross_account_media() -> None:
    """Existing callers importing ``query_cross_account_media`` from ``mcp_plus_ops`` still work."""
    assert mcp_plus_ops.query_cross_account_media is query_cross_account_media
