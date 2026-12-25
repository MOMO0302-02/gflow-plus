"""Lightweight read-only cross-account media catalog queries against ``gflow.db``.

Kept free of MCP, HTTP server, and browser imports so CLI commands like
``gflow plus media`` stay fast without loading ``mcp``/``uvicorn``/``starlette``.
Never modifies upstream ``gflow.db`` schema.
"""

from __future__ import annotations

import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

_BUSY_TIMEOUT_MS = 5000

_CROSS_ACCOUNT_MEDIA_PAGE_SQL = """
    WITH paged AS (
        SELECT
            a.id,
            a.flow_media_id,
            a.kind,
            a.profile_name,
            a.flow_project_id,
            a.aspect_ratio,
            a.model,
            a.duration_seconds,
            a.created_at
        FROM assets a
        WHERE a.kind IN ('image', 'video')
          AND (:kind IS NULL OR a.kind = :kind)
          AND (:profile IS NULL OR a.profile_name = :profile)
          AND (:project_id IS NULL OR a.flow_project_id = :project_id)
        ORDER BY a.created_at DESC
        LIMIT :limit OFFSET :offset
    )
    SELECT
        p.flow_media_id    AS media_id,
        p.kind             AS kind,
        p.profile_name     AS profile,
        p.flow_project_id  AS project_id,
        (
            SELECT MAX(o2.prompt)
            FROM operation_assets oa2
            JOIN operations o2 ON o2.id = oa2.operation_id
            WHERE oa2.asset_id = p.id
              AND oa2.role = 'output'
        )                  AS prompt,
        p.aspect_ratio     AS aspect,
        p.model            AS model,
        p.duration_seconds AS duration,
        p.created_at       AS created_at,
        (
            SELECT lf2.path
            FROM local_files lf2
            WHERE lf2.asset_id = p.id
              AND lf2.superseded_at IS NULL
            ORDER BY lf2.created_at DESC, lf2.id DESC
            LIMIT 1
        )                  AS local_path,
        (
            SELECT COUNT(*)
            FROM assets a2
            WHERE a2.kind IN ('image', 'video')
              AND (:kind IS NULL OR a2.kind = :kind)
              AND (:profile IS NULL OR a2.profile_name = :profile)
              AND (:project_id IS NULL OR a2.flow_project_id = :project_id)
        )                  AS total_matched
    FROM paged p
"""

_CROSS_ACCOUNT_MEDIA_SEARCH_SQL = """
    WITH candidate AS (
        SELECT
            a.id,
            a.flow_media_id,
            a.kind,
            a.profile_name,
            a.flow_project_id,
            a.aspect_ratio,
            a.model,
            a.duration_seconds,
            a.created_at,
            (
                SELECT MAX(o2.prompt)
                FROM operation_assets oa2
                JOIN operations o2 ON o2.id = oa2.operation_id
                WHERE oa2.asset_id = a.id
                  AND oa2.role = 'output'
            ) AS prompt,
            (
                SELECT lf2.path
                FROM local_files lf2
                WHERE lf2.asset_id = a.id
                  AND lf2.superseded_at IS NULL
                ORDER BY lf2.created_at DESC, lf2.id DESC
                LIMIT 1
            ) AS local_path
        FROM assets a
        WHERE a.kind IN ('image', 'video')
          AND (:kind IS NULL OR a.kind = :kind)
          AND (:profile IS NULL OR a.profile_name = :profile)
          AND (:project_id IS NULL OR a.flow_project_id = :project_id)
    )
    SELECT
        c.flow_media_id    AS media_id,
        c.kind             AS kind,
        c.profile_name     AS profile,
        c.flow_project_id  AS project_id,
        c.prompt           AS prompt,
        c.aspect_ratio     AS aspect,
        c.model            AS model,
        c.duration_seconds AS duration,
        c.created_at       AS created_at,
        c.local_path       AS local_path,
        COUNT(*) OVER()    AS total_matched
    FROM candidate c
    WHERE LOWER(
        COALESCE(c.flow_media_id, '') || ' ' ||
        COALESCE(c.profile_name, '') || ' ' ||
        COALESCE(c.model, '') || ' ' ||
        COALESCE(c.local_path, '') || ' ' ||
        COALESCE(c.prompt, '')
    ) LIKE :pattern ESCAPE '\\'
    ORDER BY c.created_at DESC
    LIMIT :limit OFFSET :offset
"""


def _like_pattern(query: str | None) -> str | None:
    if not query or not query.strip():
        return None
    escaped = query.strip().lower().replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"%{escaped}%"


def _open_readonly_catalog(db_path: Path) -> sqlite3.Connection:
    con = sqlite3.connect(f"{db_path.resolve().as_uri()}?mode=ro", uri=True)
    try:
        con.row_factory = sqlite3.Row
        con.execute("PRAGMA query_only = ON")
        con.execute(f"PRAGMA busy_timeout = {_BUSY_TIMEOUT_MS}")
    except sqlite3.Error:
        con.close()
        raise
    return con


def _resolve_catalog_db_path(db_path: Path | None) -> Path:
    if db_path is not None:
        return db_path
    from gflow_cli.config import get_settings

    settings = get_settings()
    return settings.db_path or (settings.home / "gflow.db")


def query_cross_account_media(
    *,
    kind: Literal["all", "image", "video"] = "all",
    profile: str | None = None,
    project_id: str | None = None,
    query: str | None = None,
    limit: int = 20,
    offset: int = 0,
    db_path: Path | None = None,
) -> dict[str, Any]:
    """Query the local ``gflow.db`` media catalog in SQL across all accounts or one profile."""
    resolved_db = _resolve_catalog_db_path(db_path)
    if not resolved_db.is_file():
        return {"status": "ok", "count": 0, "total_matched": 0, "items": []}

    capped_limit = max(1, min(limit, 200))
    safe_offset = max(0, offset)
    pattern = _like_pattern(query)
    params: dict[str, Any] = {
        "kind": None if kind == "all" else kind,
        "profile": profile,
        "project_id": project_id,
        "pattern": pattern,
        "limit": capped_limit,
        "offset": safe_offset,
    }
    sql = _CROSS_ACCOUNT_MEDIA_PAGE_SQL if pattern is None else _CROSS_ACCOUNT_MEDIA_SEARCH_SQL
    try:
        con = _open_readonly_catalog(resolved_db)
        try:
            rows = con.execute(sql, params).fetchall()
        finally:
            con.close()
    except sqlite3.OperationalError:
        return {"status": "ok", "count": 0, "total_matched": 0, "items": []}

    total_matched = int(rows[0]["total_matched"]) if rows else 0
    items = [
        _format_media_row(
            kind=str(r["kind"]),
            media_id=str(r["media_id"]),
            profile=str(r["profile"]),
            project_id=str(r["project_id"]) if r["project_id"] is not None else None,
            model=str(r["model"]) if r["model"] is not None else None,
            aspect=str(r["aspect"]) if r["aspect"] is not None else None,
            duration=float(r["duration"]) if r["duration"] is not None else None,
            prompt=str(r["prompt"]) if r["prompt"] is not None else None,
            local_path=str(r["local_path"]) if r["local_path"] is not None else None,
            created_at=datetime.fromisoformat(str(r["created_at"])).isoformat(),
        )
        for r in rows
    ]
    return {"status": "ok", "count": len(items), "total_matched": total_matched, "items": items}


def _format_media_row(
    *,
    kind: str,
    media_id: str,
    profile: str,
    project_id: str | None,
    model: str | None,
    aspect: str | None,
    duration: float | None,
    prompt: str | None,
    local_path: str | None,
    created_at: str,
) -> dict[str, Any]:
    short_prompt = None
    if prompt:
        short_prompt = prompt if len(prompt) <= 160 else f"{prompt[:157]}..."
    rec: dict[str, Any] = {
        "media_id": media_id,
        "kind": kind,
        "profile": profile,
        "project_id": project_id,
        "model": model,
        "aspect": aspect,
        "prompt": short_prompt,
        "local_path": local_path,
        "file_exists": bool(local_path and Path(local_path).is_file()),
        "created_at": created_at,
    }
    if duration is not None:
        rec["duration"] = duration
    return rec
