"""Regression and correctness tests for Wave 1b SQLite WAL, indexes, and 2-step lookup."""

from __future__ import annotations

import gc
import sqlite3
import tempfile
import threading
import warnings
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from gflow_cli.plus.config import PlusSettings
from gflow_cli.plus.pool._health_metrics import query_risk_windows
from gflow_cli.plus.pool.executor import _resolve_output_paths, lookup_media_local_path
from gflow_cli.plus.pool.models import PoolJob
from gflow_cli.plus.pool.progress import build_progress_report
from gflow_cli.plus.pool.scheduler import AccountPoolScheduler
from gflow_cli.plus.pool.state_store import _OPEN_HOLDERS, PlusStateStore, open_readonly_sqlite
from gflow_cli.profile_store import ProfileMeta


def _make_job(
    job_id: str,
    *,
    status: str = "queued",
    created_at: str = "",
    updated_at: str = "",
    attempts: list[dict[str, Any]] | None = None,
) -> PoolJob:
    return PoolJob(
        job_id=job_id,
        batch_id="batch-perf",
        kind="image",
        task_type="t2i",
        status=status,  # type: ignore[arg-type]
        payload={"prompt": f"prompt-{job_id}"},
        attempts=attempts or [],
        created_at=created_at,
        updated_at=updated_at,
    )


def test_concurrent_multithreaded_reads_and_writes(tmp_path: Path) -> None:
    """One shared PlusStateStore stays thread-safe under heavy concurrent read/write traffic."""
    db_path = tmp_path / "plus_state.db"
    workers = 6
    per_worker = 15
    start_barrier = threading.Barrier(workers)

    with PlusStateStore(db_path) as store:
        store.upsert_account_state("acc_shared", credits=500)

        def _worker(tid: int) -> list[float]:
            slots: list[float] = []
            start_barrier.wait(timeout=5.0)
            for idx in range(per_worker):
                jid = f"t{tid}-j{idx}"
                job = _make_job(jid)
                store.create_job(job)
                assert store.claim_queued_to_running(jid, "acc_shared") is True
                slot = store.reserve_egress_submit(
                    "direct", earliest=1000.0, gap=5.0, switch_gap=2.0, profile="acc_shared"
                )
                slots.append(slot)
                store.apply_account_success_tx("acc_shared", now=1000.0 + idx, deduct_credits=1)
                job.status = "succeeded"
                job.assigned_profile = "acc_shared"
                store.save_job(job)
                assert store.get_job_status(jid) == "succeeded"
                if idx % 3 == 0:
                    _ = store.list_jobs(limit=10)
                    _ = store.list_account_states()
            return slots

        with ThreadPoolExecutor(max_workers=workers) as pool:
            all_slots = [s for sub in pool.map(_worker, range(workers)) for s in sub]

        total = workers * per_worker
        counts = store.count_job_statuses()
        assert counts["succeeded"] == total
        assert store.get_account_state("acc_shared")["credits"] == 500 - total
        sorted_slots = sorted(all_slots)
        assert len(sorted_slots) == total
        for prev, curr in zip(sorted_slots, sorted_slots[1:], strict=False):
            assert curr - prev >= 5.0


def test_cross_instance_wal_visibility_and_readonly_reader(tmp_path: Path) -> None:
    """Writes on Store A are immediately visible to Store B and ?mode=ro readers."""
    db_path = tmp_path / "plus_state.db"
    now_dt = datetime.now(UTC)
    recent_iso = now_dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")

    with PlusStateStore(db_path) as store_a, PlusStateStore(db_path) as store_b:
        store_a.create_job(_make_job("j-vis", created_at=recent_iso, updated_at=recent_iso))
        store_a.upsert_account_state("acc_a", credits=120)
        store_a.upsert_egress_state("direct", last_profile="acc_a", last_used_at=123.0)

        # Persistent WAL stays active instead of checkpointing and deleting -wal on each write.
        assert Path(f"{db_path}-wal").exists()

        got_b = store_b.get_job("j-vis")
        assert got_b is not None
        assert got_b.status == "queued"
        assert store_b.get_account_state("acc_a")["credits"] == 120
        assert store_b.get_egress_state("direct")["last_profile"] == "acc_a"

        got_b.status = "failed"
        got_b.attempts = [
            {
                "profile": "acc_a",
                "status": "failed",
                "error_type": "waf-rejection",
                "error_detail": "blocked",
                "started_at": recent_iso,
                "finished_at": recent_iso,
            }
        ]
        store_b.save_job(got_b)

        assert store_a.get_job_status("j-vis") == "failed"

        # Independent read-only URI readers observe live WAL writes while stores stay open.
        risk = query_risk_windows(db_path, now_utc=now_dt + timedelta(seconds=1))
        assert risk["window_1h"]["attempts"] == 1
        assert risk["window_1h"]["waf_or_rate_limit"] == 1
        progress = build_progress_report(db_path, now=now_dt + timedelta(seconds=1))
        assert progress["counts"]["failed"] == 1


def test_windows_unlink_after_close_context_manager_and_gc_without_warnings() -> None:
    """Closing, context-exit, and GC immediately release Windows SQLite handles without warnings."""
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", ResourceWarning)

        # 1. Explicit close() (idempotent) -> immediate unlink & TemporaryDirectory teardown
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "explicit.db"
            store = PlusStateStore(db)
            store.create_job(_make_job("j1"))
            store.close()
            store.close()
            db.unlink()
            assert not db.exists()

        # 2. Context manager __enter__/__exit__ -> immediate unlink
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "ctx.db"
            with PlusStateStore(db) as store:
                store.create_job(_make_job("j2"))
            db.unlink()
            assert not db.exists()

        # 3. del store; gc.collect() without calling close() -> finalizer releases handle
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "gc.db"
            store = PlusStateStore(db)
            store.create_job(_make_job("j3"))
            del store
            gc.collect()
            db.unlink()
            assert not db.exists()

        # 4. Lazy reopen after close() still cleans up on GC without warnings or handle leaks
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "reopen.db"
            store = PlusStateStore(db)
            store.create_job(_make_job("j4"))
            store.close()
            assert store.get_job_status("j4") == "queued"
            del store
            gc.collect()
            db.unlink()
            assert not db.exists()

    leaks = [w for w in caught if issubclass(w.category, ResourceWarning)]
    assert not leaks, [str(w.message) for w in leaks]
    # All holders created in this test must have been deregistered from the atexit registry.
    gc.collect()
    assert all(
        h.db_path.name not in {"explicit.db", "ctx.db", "gc.db", "reopen.db"}
        for h in list(_OPEN_HOLDERS)
    )


def test_explain_query_plan_uses_plus_state_indexes_and_migrates_existing_db(
    tmp_path: Path,
) -> None:
    """New plus_state.db indexes are applied on migration and chosen by SQLite query plans."""
    db_path = tmp_path / "legacy_plus_state.db"
    # Seed a legacy DB without the 3 Wave 1b indexes.
    con = sqlite3.connect(db_path)
    con.executescript(
        """
        CREATE TABLE plus_jobs (
            job_id TEXT PRIMARY KEY,
            batch_id TEXT,
            label TEXT,
            kind TEXT NOT NULL,
            task_type TEXT NOT NULL,
            status TEXT NOT NULL,
            preferred_profile TEXT,
            assigned_profile TEXT,
            payload_json TEXT NOT NULL,
            result_json TEXT,
            error_json TEXT,
            may_have_spent INTEGER NOT NULL DEFAULT 0,
            attempts_json TEXT NOT NULL DEFAULT '[]',
            depends_on_json TEXT NOT NULL DEFAULT '[]',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            owner TEXT,
            superseded_by TEXT,
            skip_if_exists INTEGER NOT NULL DEFAULT 1
        );
        """
    )
    con.commit()
    con.close()

    with PlusStateStore(db_path) as store:
        jobs = [
            _make_job(
                f"j-{i:03d}",
                status="failed" if i % 5 == 0 else "succeeded",
                created_at=f"2026-12-24T00:00:{i % 60:02d}.{i:03d}Z",
                updated_at=f"2026-12-24T01:00:{i % 60:02d}.{i:03d}Z",
            )
            for i in range(60)
        ]
        store.create_jobs(jobs)

    ro = open_readonly_sqlite(db_path)
    try:
        idx_names = {
            row[0]
            for row in ro.execute(
                "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'plus_jobs'"
            ).fetchall()
        }
        assert {
            "idx_plus_jobs_created_at",
            "idx_plus_jobs_status_created",
            "idx_plus_jobs_updated_at",
        }.issubset(idx_names)

        # Red-team guardrail: strictly NO denormalized summary columns on plus_jobs.
        cols = {row[1] for row in ro.execute("PRAGMA table_info(plus_jobs)").fetchall()}
        assert cols.isdisjoint(
            {
                "is_skipped",
                "is_recovered",
                "error_type",
                "attempt_count",
                "ok_exec_s",
                "fail_exec_s",
            }
        )

        def _plan(sql: str, params: tuple[Any, ...] = ()) -> str:
            return " | ".join(str(r[3]) for r in ro.execute(f"EXPLAIN QUERY PLAN {sql}", params))

        plan_all = _plan("SELECT * FROM plus_jobs ORDER BY created_at DESC LIMIT ?", (50,))
        assert "idx_plus_jobs_created_at" in plan_all
        assert "TEMP B-TREE" not in plan_all

        plan_status = _plan(
            "SELECT * FROM plus_jobs WHERE status = ? ORDER BY created_at DESC LIMIT ?",
            ("failed", 50),
        )
        assert "idx_plus_jobs_status_created" in plan_status
        assert "TEMP B-TREE" not in plan_status

        plan_risk = _plan(
            "SELECT attempts_json FROM plus_jobs WHERE updated_at >= ?",
            ("2026-12-24T00:30:00.000Z",),
        )
        assert "COVERING INDEX idx_plus_jobs_updated_at" in plan_risk

        plan_progress = _plan(
            "SELECT status, result_json, attempts_json FROM plus_jobs "
            "ORDER BY updated_at DESC LIMIT ?",
            (2000,),
        )
        assert "idx_plus_jobs_updated_at" in plan_progress
        assert "TEMP B-TREE" not in plan_progress
    finally:
        ro.close()


def _create_upstream_gflow_db(db_path: Path) -> None:
    """Create a minimal upstream-schema gflow.db (ZERO schema additions)."""
    con = sqlite3.connect(db_path)
    con.executescript(
        """
        CREATE TABLE profiles (
            name TEXT PRIMARY KEY,
            profile_dir TEXT,
            first_seen_at TEXT NOT NULL,
            last_used_at TEXT
        );
        CREATE TABLE assets (
            id TEXT PRIMARY KEY,
            profile_name TEXT NOT NULL,
            flow_project_id TEXT,
            flow_media_id TEXT NOT NULL,
            kind TEXT NOT NULL,
            status TEXT NOT NULL,
            created_at TEXT NOT NULL,
            UNIQUE(profile_name, flow_media_id)
        );
        CREATE TABLE local_files (
            id TEXT PRIMARY KEY,
            profile_name TEXT NOT NULL,
            asset_id TEXT NOT NULL,
            path TEXT NOT NULL,
            created_at TEXT NOT NULL,
            superseded_at TEXT,
            UNIQUE(asset_id, path)
        );
        CREATE INDEX idx_assets_profile_media ON assets(profile_name, flow_media_id);
        CREATE INDEX idx_local_files_asset ON local_files(profile_name, asset_id);
        """
    )
    con.commit()
    con.close()


def test_lookup_media_local_path_two_step_equivalence_and_index_usage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """2-step lookup matches legacy JOIN semantics across missing/multi/deleted/relative files."""
    db_path = tmp_path / "gflow.db"
    _create_upstream_gflow_db(db_path)

    file_a_old = tmp_path / "a_old.png"
    file_a_new = tmp_path / "a_new.png"
    file_empty = tmp_path / "empty.png"
    file_missing = tmp_path / "deleted.png"
    file_b_top = tmp_path / "b_top.png"
    rel_dir = tmp_path / "rel_root"
    rel_dir.mkdir()
    rel_file = rel_dir / "nested.png"

    file_a_old.write_bytes(b"old")
    file_a_new.write_bytes(b"new")
    file_empty.write_bytes(b"")
    file_b_top.write_bytes(b"top")
    rel_file.write_bytes(b"rel")

    con = sqlite3.connect(db_path)
    con.executemany(
        "INSERT INTO assets (id, profile_name, flow_media_id, kind, status, created_at) "
        "VALUES (?, ?, ?, 'image', 'ready', '2026-12-24T00:00:00Z')",
        [
            ("asset-single", "p1", "mid-single"),
            ("asset-fallback", "p1", "mid-fallback"),
            ("asset-multi-1", "p1", "mid-multi"),
            ("asset-multi-2", "p2", "mid-multi"),
            ("asset-rel", "p1", "mid-rel"),
        ],
    )
    con.executemany(
        "INSERT INTO local_files (id, profile_name, asset_id, path, created_at, superseded_at) "
        "VALUES (?, ?, ?, ?, '2026-12-24T00:00:00Z', ?)",
        [
            ("lf-01", "p1", "asset-single", str(file_a_old), None),
            ("lf-02", "p1", "asset-single", str(file_a_new), None),
            ("lf-10", "p1", "asset-fallback", str(file_a_old), None),
            ("lf-11", "p1", "asset-fallback", str(file_empty), None),
            ("lf-12", "p1", "asset-fallback", str(file_missing), None),
            ("lf-20", "p1", "asset-multi-1", str(file_a_old), "2026-12-24T01:00:00Z"),
            ("lf-25", "p2", "asset-multi-2", str(file_b_top), None),
            ("lf-30", "p1", "asset-rel", "nested.png", None),
        ],
    )
    con.commit()

    # Step 2 must use an existing local_files index (no full-table scan of local_files).
    plan = " | ".join(
        str(r[3])
        for r in con.execute(
            "EXPLAIN QUERY PLAN SELECT path FROM local_files WHERE asset_id IN (?) "
            "ORDER BY id DESC",
            ("asset-single",),
        )
    )
    con.close()
    assert "SEARCH local_files USING INDEX" in plan
    assert "SCAN local_files" not in plan

    assert lookup_media_local_path("mid-missing", db_path=db_path) is None
    assert lookup_media_local_path("mid-single", db_path=tmp_path / "nope.db") is None
    assert lookup_media_local_path("mid-single", db_path=db_path) == file_a_new
    assert lookup_media_local_path("mid-fallback", db_path=db_path) == file_a_old
    assert lookup_media_local_path("mid-multi", db_path=db_path) == file_b_top

    monkeypatch.chdir(rel_dir)
    assert lookup_media_local_path("mid-rel", db_path=db_path) == Path("nested.png")

    # _resolve_output_paths excludes superseded rows and preserves DESC id order.
    task = SimpleNamespace(payload={}, flow_media_id="mid-multi")
    assert _resolve_output_paths(task, db_path=db_path) == (str(file_b_top),)  # type: ignore[arg-type]


def test_scheduler_eliminates_redundant_list_egress_states(tmp_path: Path) -> None:
    """pick_profile and health_report must not re-read plus_egress_state redundantly."""
    db_path = tmp_path / "plus_state.db"
    settings = PlusSettings(
        state_db_path=db_path,
        sticky_profile_per_egress=True,
    )
    profiles = [
        ProfileMeta(
            name=name,
            profile_dir=tmp_path / name,
            cookies_present=True,
            last_used_at=None,
            is_default=(name == "acc_a"),
            google_account=f"{name}@example.com",
        )
        for name in ("acc_a", "acc_b")
    ]

    with PlusStateStore(db_path) as store:
        store.upsert_account_state("acc_a", credits=100, last_used_at=10.0)
        store.upsert_account_state("acc_b", credits=100, last_used_at=20.0)
        store.upsert_egress_state("direct", last_profile="acc_b", last_used_at=20.0)

        scheduler = AccountPoolScheduler(
            store=store,
            settings=settings,
            profile_lister=lambda: profiles,
        )
        orig_list_egress = store.list_egress_states
        egress_calls = 0

        def _counting_egress() -> dict[str, dict[str, Any]]:
            nonlocal egress_calls
            egress_calls += 1
            return orig_list_egress()

        store.list_egress_states = _counting_egress  # type: ignore[method-assign]

        # Cold pick_profile: 1 egress read (from snapshot), honoring DB sticky acc_b.
        assert scheduler.pick_profile("video") == "acc_b"
        assert egress_calls == 1

        # health_report(compact=False): 1 egress read total (not 4), still picking acc_b.
        egress_calls = 0
        full_report = scheduler.health_report(compact=False)
        assert egress_calls == 1
        assert full_report["recommended_video_profile"] == "acc_b"
        assert full_report["recommended_image_profile"] == "acc_b"

        # health_report(compact=True): 1 egress read total (not 4).
        egress_calls = 0
        compact_report = scheduler.health_report(compact=True)
        assert egress_calls == 1
        assert compact_report["recommended_video_profile"] == "acc_b"

        # Once _egress_last_profile is populated in-memory, pick_profile(accounts=...) does 0 reads.
        accounts = scheduler.snapshot_health()
        scheduler._egress_last_profile["direct"] = "acc_b"
        egress_calls = 0
        assert scheduler.pick_profile("video", accounts=accounts) == "acc_b"
        assert egress_calls == 0
