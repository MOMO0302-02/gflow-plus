from __future__ import annotations

import struct
from pathlib import Path

import pytest
from playwright.async_api import TimeoutError as PlaywrightTimeoutError

from gflow_cli.config import Settings
from gflow_cli.errors import TransportTimeoutError, exit_code_for
from gflow_cli.plus.pool import executor
from gflow_cli.plus.pool.executor import mp4_duration_s
from gflow_cli.worker.daemon import FlowWorker
from gflow_cli.worker.queue import QueueTask


def _box(kind: bytes, body: bytes) -> bytes:
    return struct.pack(">I4s", 8 + len(body), kind) + body


def _mvhd(version: int, timescale: int, duration: int) -> bytes:
    if version == 1:
        fields = struct.pack(">QQIQ", 0, 0, timescale, duration)
    else:
        fields = struct.pack(">IIII", 0, 0, timescale, duration)
    return _box(b"mvhd", bytes([version, 0, 0, 0]) + fields + b"\0" * 80)


def test_reads_the_movie_duration_after_the_media_data(tmp_path: Path) -> None:
    # Flow's clips put moov after mdat; the parser must skip mdat, not scan it.
    clip = tmp_path / "clip.mp4"
    clip.write_bytes(
        _box(b"ftyp", b"isom\0\0\0\0")
        + _box(b"mdat", b"\0" * 4096)
        + _box(b"moov", _mvhd(0, 1000, 4033))
    )
    assert mp4_duration_s(clip) == 4.03


def test_reads_a_version_1_header(tmp_path: Path) -> None:
    clip = tmp_path / "clip.mp4"
    clip.write_bytes(_box(b"moov", _mvhd(1, 90000, 15 * 90000)))
    assert mp4_duration_s(clip) == 15.0


def test_a_file_that_is_not_an_mp4_has_no_duration(tmp_path: Path) -> None:
    not_mp4 = tmp_path / "x.mp4"
    not_mp4.write_bytes(b"\x89PNG\r\n\x1a\n" + b"\0" * 64)
    assert mp4_duration_s(not_mp4) is None


@pytest.mark.asyncio
async def test_first_pool_job_registers_a_profile_before_enqueue(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = Settings(home=tmp_path, db_path=tmp_path / "gflow.db")
    profile_dir = settings.profile_subdir("new_account")
    profile_dir.mkdir(parents=True)
    monkeypatch.setattr(executor, "get_settings", lambda: settings)

    async def finish(worker: FlowWorker, task: QueueTask) -> None:
        assert task.status == "processing"
        row = worker.db.conn.execute(
            "SELECT profile_dir FROM profiles WHERE name = ?", (task.profile_name,)
        ).fetchone()
        assert row["profile_dir"] == str(profile_dir)
        worker.repo.update_task_status(task.task_id, "completed")

    monkeypatch.setattr(FlowWorker, "run_task", finish)
    outcome = await executor.execute_via_worker("new_account", "t2i", {"prompt": "test"})

    assert outcome.status == "succeeded", outcome.error_detail


@pytest.mark.parametrize(
    ("phase", "status", "charged", "error_type"),
    [
        ("claimed", "failed", "no", TransportTimeoutError.problem_type),
        ("submit_attempted", "indeterminate", "maybe", "https://gflow-cli.dev/errors/unknown"),
        (None, "failed", "maybe", "https://gflow-cli.dev/errors/unknown"),
    ],
)
def test_browser_timeout_uses_persisted_submit_checkpoint(
    tmp_path: Path, phase: str | None, status: str, charged: str, error_type: str
) -> None:
    exc_class = f"{PlaywrightTimeoutError.__module__}.{PlaywrightTimeoutError.__qualname__}"
    task = QueueTask(
        task_id="video",
        profile_name="acc_a",
        task_type="i2v",
        payload={},
        status=status,
        checkpoint={"phase": phase, "may_have_spent": phase != "claimed"} if phase else None,
        error={
            "type": "https://gflow-cli.dev/errors/unknown",
            "class": exc_class,
            "detail": "sha256:redacted",
            "charged": "maybe",
        },
    )
    outcome = executor._outcome_from_task(task, profile="acc_a", db_path=tmp_path / "gflow.db")

    assert outcome.status == status
    assert outcome.charged == charged
    assert outcome.error_type == error_type
    assert exc_class in (outcome.error_detail or "")
    if error_type == TransportTimeoutError.problem_type:
        assert outcome.exit_code == exit_code_for(TransportTimeoutError())
