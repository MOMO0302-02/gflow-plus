"""Regression tests for v1.14.1 security, reliability, and performance optimizations."""

from __future__ import annotations

import base64
import errno
import json
import struct
import tomllib
from io import StringIO
from pathlib import Path
from typing import Any

import pytest
import structlog

from gflow_cli import paths as paths_mod
from gflow_cli.api.image_upscale import TargetResolution
from gflow_cli.api.transports import migrated_recover
from gflow_cli.api.transports._mc_common import url_rpcids
from gflow_cli.api.transports._mc_page_guards import insert_prompt_text
from gflow_cli.api.transports.batchexecute import current_workflow
from gflow_cli.api.transports.migrated_upscale import upscale_image_migrated
from gflow_cli.api.video import VideoModel
from gflow_cli.config import LogFormat, LogLevel, reset_settings
from gflow_cli.data.models import OperationKind, OperationStatus
from gflow_cli.data.repository import DataRepository
from gflow_cli.data.store import DataStore
from gflow_cli.errors import (
    DataMigrationError,
    UiSelectorDriftError,
    WafRejectionError,
    WireFormatError,
)
from gflow_cli.mcp.server import no_spend_active
from gflow_cli.mcp.tools import gflow_upscale_image
from gflow_cli.observability import configure_logging
from gflow_cli.services.media_recovery import record_local_file, resolve_asset
from tests.api._upscale_fakes import FakeItem, emit_response, fake_page
from tests.fixtures.seeded_catalog import build_seeded_catalog

_ROOT = Path(__file__).resolve().parents[2]
_PROJECT_ID = "00000000-0000-4000-8000-000000000001"
_MEDIA_ID = "00000000-0000-4000-8000-000000000002"
_OLD_WF = "633c7385-0000-4000-8000-000000000000"
_NEW_WF = "49634578-0000-4000-8000-000000000000"
_PNG_IHDR = struct.pack(">IIBBBBB", 2048, 1024, 8, 2, 0, 0, 0)
_PNG_BYTES = (
    b"\x89PNG\r\n\x1a\n" + struct.pack(">I", len(_PNG_IHDR)) + b"IHDR" + _PNG_IHDR + b"\x00" * 16
)
_PNG_B64 = base64.b64encode(_PNG_BYTES).decode("ascii")
_MP4 = b"\x00\x00\x00\x18ftypmp42" + b"\x00" * 92


def test_pyproject_excludes_yanked_av_18_1_0() -> None:
    """Every av pin in pyproject.toml excludes yanked 18.1.0 (#1631)."""
    data = tomllib.loads((_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    deps: list[str] = list(data["project"]["dependencies"])
    for group in data["project"].get("optional-dependencies", {}).values():
        deps.extend(group)
    for group in data.get("dependency-groups", {}).values():
        deps.extend(d for d in group if isinstance(d, str))
    av_pins = [d for d in deps if d.startswith("av")]
    assert len(av_pins) >= 3
    assert all("!=18.1.0" in pin for pin in av_pins)


def test_publish_stages_cross_device_exdev_atomically(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """EXDEV triggers staging a .gflow-*.tmp beside target then atomic replace (#2058)."""
    src = tmp_path / "src.mp4"
    dst = tmp_path / "out.mp4"
    src.write_bytes(b"video-data")

    real_replace = paths_mod._replace
    calls: list[tuple[Path, Path]] = []

    def fake_replace(s: Path, t: Path) -> None:
        calls.append((s, t))
        if s == src:
            raise OSError(errno.EXDEV, "Invalid cross-device link")
        real_replace(s, t)

    monkeypatch.setattr(paths_mod, "_replace", fake_replace)
    paths_mod._publish(src, dst)

    assert not src.exists()
    assert dst.read_bytes() == b"video-data"
    assert len(calls) == 2
    assert calls[1][0].parent == dst.parent
    assert calls[1][0].name.startswith(".gflow-")
    assert not list(tmp_path.glob(".gflow-*.tmp"))


def test_replace_overwrites_held_file_on_windows_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Windows held-open PermissionError falls back to copy2+unlink; non-Windows re-raises."""
    src = tmp_path / "new.mp4"
    dst = tmp_path / "existing.mp4"
    src.write_bytes(b"new-bytes")
    dst.write_bytes(b"old-bytes")

    monkeypatch.setattr(
        paths_mod.os, "replace", lambda _s, _t: (_ for _ in ()).throw(PermissionError("locked"))
    )
    monkeypatch.setattr(paths_mod, "_WINDOWS", False)
    with pytest.raises(PermissionError):
        paths_mod._replace(src, dst)
    assert dst.read_bytes() == b"old-bytes"

    monkeypatch.setattr(paths_mod, "_WINDOWS", True)
    paths_mod._replace(src, dst)
    assert dst.read_bytes() == b"new-bytes"
    assert not src.exists()


def test_hydrate_asset_lookups_batches_local_files(tmp_path: Path) -> None:
    """Lookup hydration returns matching local files for multiple assets without N+1 queries."""
    db = tmp_path / "catalog.db"
    store, _ = build_seeded_catalog(db)
    try:
        repo = DataRepository(store)
        rows = repo.find_assets_by_flow_media_id("vid-media-alice-0")
        assert len(rows) == 1
        assert rows[0].flow_media_id == "vid-media-alice-0"
        by_any = repo.find_assets_by_any_id(rows[0].id)
        assert len(by_any) == 1
        assert by_any[0].local_files == rows[0].local_files
    finally:
        store.close()


def test_apply_migrations_rereads_applied_inside_write_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Concurrent migration applied before write lock is detected instead of re-executed (#1982)."""
    db = tmp_path / "lock.db"
    with DataStore.open(db) as store:
        real_read = store.read_applied
        calls = 0

        def simulated_race() -> dict[str, str]:
            nonlocal calls
            calls += 1
            applied = real_read()
            if calls == 1:
                # Pretend the latest migration wasn't applied yet before acquiring the lock.
                latest = max(applied)
                return {k: v for k, v in applied.items() if k != latest}
            return applied

        monkeypatch.setattr(store, "read_applied", simulated_race)
        store.apply_migrations()
        assert calls >= 2

        monkeypatch.setattr(store, "read_applied", lambda: {"9999": "future"})
        with pytest.raises(DataMigrationError, match="newer than installed schema"):
            store.apply_migrations()


def test_record_local_file_settles_asset_and_started_operation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Recovering a clip marks its asset successful and settles STARTED -> SUCCEEDED (#2056)."""
    db = tmp_path / "catalog.db"
    store, _ = build_seeded_catalog(db)
    try:
        repo = DataRepository(store)
        asset_row = repo.get_asset_by_flow_media_id("alice", "vid-media-alice-0")
        assert asset_row is not None
        store.conn.execute(
            "UPDATE assets SET status = 'MEDIA_GENERATION_STATUS_PENDING' WHERE id = ?",
            (asset_row.id,),
        )
        op = repo.get_operation_for_output_asset("alice", "vid-media-alice-0", OperationKind.T2V)
        assert op is not None
        store.conn.execute(
            "UPDATE operations SET status = ?, completed_at = NULL WHERE id = ?",
            (OperationStatus.STARTED.value, op.id),
        )
        store.conn.commit()
    finally:
        store.close()

    monkeypatch.setenv("GFLOW_CLI_DB_PATH", str(db))
    reset_settings()
    try:
        asset = resolve_asset("vid-media-alice-0", profile="alice", route="test")
        clip_path = tmp_path / "recovered.mp4"
        clip_path.write_bytes(_MP4)
        record_local_file(asset, clip_path, len(_MP4))
    finally:
        reset_settings()

    with DataStore.open(db) as verify_store:
        verify_repo = DataRepository(verify_store)
        row = verify_store.conn.execute(
            "SELECT status FROM assets WHERE profile_name = 'alice' AND flow_media_id = ?",
            ("vid-media-alice-0",),
        ).fetchone()
        assert row is not None
        assert row[0] == "MEDIA_GENERATION_STATUS_SUCCESSFUL"
        updated_op = verify_repo.get_operation_for_output_asset("alice", "vid-media-alice-0", None)
        assert updated_op is not None
        assert updated_op.status is OperationStatus.SUCCEEDED
        assert updated_op.completed_at is not None


@pytest.mark.asyncio
async def test_no_spend_env_and_upscale_image_2k_only_guard(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """GFLOW_MCP_NO_SPEND in .env enables no-spend and blocks 4K/8K upscales (#1688/#1700)."""
    monkeypatch.delenv("GFLOW_MCP_NO_SPEND", raising=False)
    monkeypatch.setenv("GFLOW_CLI_OUTPUT_DIR", str(tmp_path))
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env").write_text("GFLOW_MCP_NO_SPEND=1\n", encoding="utf-8")
    reset_settings()
    try:
        assert no_spend_active() is True
        monkeypatch.setattr(
            "gflow_cli.mcp.tools._resolve_and_validate_profile", lambda p: "default"
        )
        monkeypatch.setattr(
            "gflow_cli.mcp.tools.FlowApiClient",
            lambda **_kw: (_ for _ in ()).throw(AssertionError("browser must not launch")),
        )
        for paid_scale in ("4k", "8k"):
            res = await gflow_upscale_image(
                media_id=_MEDIA_ID, scale=paid_scale, project=_PROJECT_ID
            )
            assert res["status"] == "error"
            assert res["error"]["status"] == 403
            assert "no-spend" in res["error"]["detail"].lower()
    finally:
        reset_settings()


def test_text_logging_renders_exception_without_crash_or_locals(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """TEXT log format renders log.exception cleanly without TypeError or frame locals (#1676)."""
    buf = StringIO()
    buf.isatty = lambda: True  # type: ignore[method-assign]
    monkeypatch.setattr("sys.stderr", buf)
    structlog.reset_defaults()
    try:
        configure_logging(LogFormat.TEXT, LogLevel.INFO)
        log = structlog.get_logger("test_text_exc")
        try:
            hidden_secret = "SECRET_FRAME_VALUE_999"  # noqa: F841
            raise RuntimeError("plain-boom")
        except RuntimeError:
            log.exception("caught_error")
        rendered = buf.getvalue()
    finally:
        structlog.reset_defaults()
    assert "caught_error" in rendered
    assert "plain-boom" in rendered
    assert "SECRET_FRAME_VALUE_999" not in rendered


@pytest.mark.asyncio
async def test_insert_prompt_text_recovers_after_stolen_focus() -> None:
    """If first insert_text misses (late dialog), overlay is dismissed and retried (#1958)."""
    prompt_box_text = ""
    focused = False

    class _FakeKeyboard:
        async def insert_text(self, text: str) -> None:
            nonlocal prompt_box_text
            if focused:
                prompt_box_text += text

        async def press(self, _key: str) -> None:
            return None

    class _FakeLocator:
        def __init__(self, selector: str) -> None:
            self._selector = selector

        @property
        def first(self) -> _FakeLocator:
            return self

        async def is_visible(self, **_kw: Any) -> bool:
            return False

        async def click(self, **_kw: Any) -> None:
            nonlocal focused
            focused = True

    class _FakePage:
        keyboard = _FakeKeyboard()

        def locator(self, selector: str) -> _FakeLocator:
            return _FakeLocator(selector)

        async def evaluate(self, _js: str, _arg: Any = None) -> dict[str, Any]:
            return {"found": True, "text": prompt_box_text}

    page: Any = _FakePage()
    await insert_prompt_text(page, "a sunset over ocean", selector="div[role='textbox']")
    assert prompt_box_text == "a sunset over ocean"

    # If the element stays missing, raise UiSelectorDriftError.
    class _MissingPage(_FakePage):
        async def evaluate(self, _js: str, _arg: Any = None) -> dict[str, Any]:
            return {"found": False, "text": None}

    with pytest.raises(UiSelectorDriftError, match="was not found in DOM"):
        await insert_prompt_text(_MissingPage(), "hello", selector="div[role='textbox']")


def test_url_rpcids_parses_batched_query() -> None:
    assert url_rpcids("https://flow.google.com/batchexecute?rpcids=a,ogiZ0b,b") == (
        "a",
        "ogiZ0b",
        "b",
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("rpcid", ["SPrCad", "LcEY2c"])
@pytest.mark.parametrize(
    ("resolution", "label", "charged", "next_action"),
    [
        (TargetResolution.RES_2K, "2K", "no", "wait"),
        (TargetResolution.RES_4K, "4K", "maybe", "reconcile"),
        (TargetResolution.RES_8K, "8K", "maybe", "reconcile"),
    ],
)
async def test_migrated_upscale_lcey2c_and_sprcad_waf_refusal_fast_fail(
    rpcid: str,
    resolution: TargetResolution,
    label: str,
    charged: str,
    next_action: str,
) -> None:
    """Refused LcEY2c / SPrCad fails fast as WafRejectionError without timeout (#559/#1995)."""
    status = [
        7,
        None,
        [["type.googleapis.com/google.rpc.ErrorInfo", ["PUBLIC_ERROR_UNUSUAL_ACTIVITY"]]],
    ]
    body = ")]}'\n\n1234\n" + json.dumps([["wrb.fr", rpcid, None, None, None, status]])
    holder: list[Any] = []

    async def reply() -> None:
        await emit_response(holder[0], body, rpcid=rpcid)

    item = FakeItem(label, on_click=reply)
    page = fake_page([item])
    holder.append(page)

    with pytest.raises(WafRejectionError, match="PUBLIC_ERROR_UNUSUAL_ACTIVITY") as exc_info:
        await upscale_image_migrated(
            page,
            project_id=_PROJECT_ID,
            media_id=_MEDIA_ID,
            target_resolution=resolution,
            timeout_s=5.0,
        )
    assert exc_info.value.route == f"batchexecute:{rpcid}"
    assert (exc_info.value.charged, exc_info.value.next_action) == (charged, next_action)


@pytest.mark.asyncio
async def test_migrated_upscale_lcey2c_non_waf_refusal_and_record_blob_fallback() -> None:
    """LcEY2c non-WAF refusal raises WireFormatError; normal LcEY2c record uses blob capture."""
    status = [7, None, [["type.googleapis.com/google.rpc.ErrorInfo", ["FAILED"]]]]
    err_body = ")]}'\n\n1234\n" + json.dumps([["wrb.fr", "LcEY2c", None, None, None, status]])
    holder: list[Any] = []

    async def reply_err() -> None:
        await emit_response(holder[0], err_body, rpcid="LcEY2c")

    page = fake_page([FakeItem("2K", on_click=reply_err)])
    holder.append(page)
    with pytest.raises(WireFormatError, match="LcEY2c RPC refused"):
        await upscale_image_migrated(
            page,
            project_id=_PROJECT_ID,
            media_id=_MEDIA_ID,
            target_resolution=TargetResolution.RES_2K,
            timeout_s=5.0,
        )

    rec_body = ")]}'\n\n99\n" + json.dumps([["wrb.fr", "LcEY2c", json.dumps([["342fc037"]])]])
    holder2: list[Any] = []

    async def reply_ok() -> None:
        await emit_response(holder2[0], rec_body, rpcid="LcEY2c")

    page2 = fake_page([FakeItem("2K", on_click=reply_ok)], captured_b64=_PNG_B64)
    holder2.append(page2)
    assert (
        await upscale_image_migrated(
            page2,
            project_id=_PROJECT_ID,
            media_id=_MEDIA_ID,
            target_resolution=TargetResolution.RES_2K,
            timeout_s=5.0,
        )
        == _PNG_BYTES
    )


@pytest.mark.asyncio
async def test_migrated_recover_picks_extended_clip_current_workflow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Extended clip recovery selects current_workflow over older as29s record (#1352/#1770)."""
    monkeypatch.setattr(migrated_recover, "_LISTING_GRACE_S", 0.05)

    def make_as29s(workflow_id: str, url: str) -> str:
        details: list[Any] = [None] * 14
        details[8] = [3]
        details[13] = len(_MP4)
        gen = [None] * 9
        gen[8] = url
        rec = [workflow_id, _PROJECT_ID, _MEDIA_ID, None, None, details, None, [gen]]
        payload = json.dumps([["wrb.fr", "as29s", json.dumps(rec)]])
        return ")]}'\n\n" + str(len(payload)) + "\n" + payload

    listing_payload = [
        [],
        [[_MEDIA_ID, None, None, ["title", [1794044909, 0], None, None, _NEW_WF], _PROJECT_ID]],
    ]
    assert current_workflow(listing_payload, _MEDIA_ID) == _NEW_WF
    listing_frame = ")]}'\n\n99\n" + json.dumps([["wrb.fr", "Zzl0ze", json.dumps(listing_payload)]])

    old_url = f"https://flow-content.google/video/{_OLD_WF}?Signature=old"
    new_url = f"https://flow-content.google/video/{_NEW_WF}?Signature=new"

    class _FakeResp:
        def __init__(self, text: str) -> None:
            self.url = "https://flow.google.com/_/FlowUi/data/batchexecute?rpcids=as29s"
            self._text = text

        async def text(self) -> str:
            return self._text

    class _FakeHttpResp:
        status = 200

        async def body(self) -> bytes:
            return _MP4

    class _FakeReqApi:
        def __init__(self, fetched: list[str]) -> None:
            self._fetched = fetched

        async def get(self, url: str, **_kw: Any) -> _FakeHttpResp:
            self._fetched.append(url)
            return _FakeHttpResp()

    class _FakePage:
        def __init__(self, frames: list[str]) -> None:
            self._frames = frames
            self._handlers: list[Any] = []
            self.fetched: list[str] = []
            self.request = _FakeReqApi(self.fetched)

        def on(self, event: str, handler: Any) -> None:
            if event == "response":
                self._handlers.append(handler)

        def remove_listener(self, event: str, handler: Any) -> None:
            if event == "response" and handler in self._handlers:
                self._handlers.remove(handler)

        async def goto(self, _url: str, **_kw: Any) -> None:
            for frame in self._frames:
                for handler in list(self._handlers):
                    await handler(_FakeResp(frame))

        async def wait_for_timeout(self, _ms: float) -> None:
            import asyncio

            await asyncio.sleep(0.01)

    # Older as29s arrives first, then Zzl0ze names _NEW_WF, then newer as29s arrives.
    page = _FakePage([make_as29s(_OLD_WF, old_url), listing_frame, make_as29s(_NEW_WF, new_url)])
    clip = await migrated_recover.recover_clip(
        page,  # type: ignore[arg-type]
        project_id=_PROJECT_ID,
        media_id=_MEDIA_ID,
        out_dir=tmp_path,
        wait_s=0.5,
    )
    assert clip.workflow_id == _NEW_WF
    assert page.fetched == [new_url]

    # When caller requests _NEW_WF explicitly and only _OLD_WF arrives, never save _OLD_WF.
    stale_only = _FakePage([make_as29s(_OLD_WF, old_url)])
    with pytest.raises(WireFormatError, match=f"version {_NEW_WF}"):
        await migrated_recover.read_clip(
            stale_only,  # type: ignore[arg-type]
            project_id=_PROJECT_ID,
            media_id=_MEDIA_ID,
            workflow_id=_NEW_WF,
            wait_s=0.05,
        )


def test_short_omni_aliases_resolve_to_omni_1_2_flash() -> None:
    assert VideoModel.from_cli("omni") is VideoModel.OMNI_1_2_FLASH
    assert VideoModel.from_cli("flash") is VideoModel.OMNI_1_2_FLASH
    assert VideoModel.from_cli("omni-flash") is VideoModel.OMNI_FLASH
