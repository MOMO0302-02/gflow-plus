"""Regression tests for Phase 2 core audit fixes."""

from __future__ import annotations

import subprocess
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from click.testing import CliRunner

from gflow_cli.auth import real_chrome, verification
from gflow_cli.cli import main as cli_main
from gflow_cli.cli_tools import tools as tools_group
from gflow_cli.config import get_settings, reset_settings
from gflow_cli.data._recording_image import ImageRecordingMixin
from gflow_cli.data.chain_repo import ChainLinkRecorder
from gflow_cli.data.models import (
    AssetKind,
    OperationKind,
    OperationRecord,
    OperationStatus,
)
from gflow_cli.data.redaction import redact_error_detail, redact_metadata
from gflow_cli.data.repository import DataRepository
from gflow_cli.data.store import DataStore
from gflow_cli.errors import ConfigurationError, ProfileLockedError, TransportTimeoutError
from gflow_cli.paths import extend_output_path
from gflow_cli.services import media_trash, mentions
from gflow_cli.services.sound_generators import _audio_fit, flow_music
from gflow_cli.services.sound_generators.elevenlabs import ElevenLabsSoundGenerator
from gflow_cli.services.sound_plan import Sound
from gflow_cli.tools.expander import PromptExpander


def test_mention_id_rejects_trailing_newline() -> None:
    index = mentions.AssetIndex(
        entities=[
            {
                "entityId": "abc123\n",
                "entityInfo": {"displayName": "Hero", "entityType": "CHARACTER"},
            }
        ],
        media_assets=[],
    )
    tokens = mentions.parse_mentions("@Hero")
    with pytest.raises(ConfigurationError, match="Invalid asset ID format"):
        mentions.resolve_mentions(tokens, index, path="image", model="nano2", prompt="@Hero")


def test_mention_redacted_keeps_real_name_for_picker(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(get_settings(), "history_prompts", "redacted")
    index = mentions.AssetIndex(
        entities=[
            {
                "entityId": "entity-1",
                "entityInfo": {"displayName": "Zoro", "entityType": "CHARACTER"},
            }
        ],
        media_assets=[],
    )
    tokens = mentions.parse_mentions("Hello @Zoro")
    res = mentions.resolve_mentions(
        tokens, index, path="image", model="nano2", prompt="Hello @Zoro"
    )
    assert res.mentions[0].name == "Zoro"


@pytest.mark.asyncio
async def test_migrated_host_fallback_propagates_profile_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GFLOW_CLI_HOME", str(tmp_path))
    reset_settings()
    pdir = tmp_path / "profile_demo"
    pdir.mkdir()

    class _LockedLease:
        def __init__(self, _pdir: Path) -> None:
            pass

        async def __aenter__(self) -> _LockedLease:
            raise ProfileLockedError("locked")

        async def __aexit__(self, *args: object) -> None:
            pass

    monkeypatch.setattr(verification, "ProfileLease", _LockedLease)
    with pytest.raises(ProfileLockedError):
        await verification._verify_migrated_host_fallback(pdir, "status")
    reset_settings()


@pytest.mark.asyncio
async def test_migrated_host_fallback_rejects_prefix_spoof_host(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GFLOW_CLI_HOME", str(tmp_path))
    reset_settings()
    pdir = tmp_path / "profile_demo"
    pdir.mkdir()

    fake_resp = MagicMock()
    fake_resp.url = "https://myaccount.google.com.evil.example/signin"
    fake_resp.text = AsyncMock(return_value="dev@example.com")

    fake_ctx = MagicMock()
    fake_ctx.cookies = AsyncMock(
        return_value=[
            {"name": "SAPISID", "domain": ".google.com"},
            {"name": "__Secure-OSID", "domain": ".flow.google.com"},
        ]
    )
    fake_ctx.request.get = AsyncMock(return_value=fake_resp)
    fake_ctx.close = AsyncMock()

    fake_pw = MagicMock()
    fake_pw.chromium.launch_persistent_context = AsyncMock(return_value=fake_ctx)

    class _NoopCM:
        async def __aenter__(self) -> MagicMock:
            return fake_pw

        async def __aexit__(self, *args: object) -> None:
            pass

    monkeypatch.setattr("gflow_cli.auth.strategies.async_playwright", lambda: _NoopCM())
    monkeypatch.setattr("gflow_cli.browser_manager.channel_for_profile", lambda _p: "chrome")
    monkeypatch.setattr(
        "gflow_cli.browser_manager.ensure_profile_engine_compatible", lambda _p, _c: None
    )
    result = await verification._verify_migrated_host_fallback(pdir, "status")
    assert result is None
    reset_settings()


def test_datastore_open_readonly_handles_hash_in_path(tmp_path: Path) -> None:
    weird_dir = tmp_path / "dir#with%chars"
    weird_dir.mkdir()
    db_path = weird_dir / "gflow.db"
    with DataStore.open(db_path):
        pass
    with DataStore.open_readonly(db_path) as ro:
        assert ro.conn.execute("SELECT 1").fetchone()[0] == 1


def test_record_upload_image_reuses_existing_asset_id(tmp_path: Path) -> None:
    db_path = tmp_path / "gflow.db"
    pdir = tmp_path / "profile_default"
    pdir.mkdir()
    img = tmp_path / "ref.png"
    img.write_bytes(b"\x89PNG\r\n\x1a\nfake")

    from gflow_cli.api.dto import AssetInfo, ProjectInfo

    project = ProjectInfo(project_id="proj-1", title="Test")
    asset = AssetInfo(
        name="media-dup-1",
        project_id="proj-1",
        workflow_id="wf-1",
        display_name="ref.png",
        width=10,
        height=10,
    )

    with DataStore.open(db_path) as store:
        repo = DataRepository(store)
        recorder = ImageRecordingMixin(repo, prompt_mode="store")
        recorder.record_upload_image(
            profile_name="default",
            profile_dir=pdir,
            project=project,
            asset=asset,
            image_path=img,
        )
        # Second upload record with identical flow_media_id must not crash with UNIQUE violation
        recorder.record_upload_image(
            profile_name="default",
            profile_dir=pdir,
            project=project,
            asset=asset,
            image_path=img,
        )
        row = repo.get_asset_by_flow_media_id("default", "media-dup-1")
        assert row is not None
        assert row.kind is AssetKind.IMAGE


def test_chain_link_recorder_redacts_prompt_in_redacted_mode(tmp_path: Path) -> None:
    db_path = tmp_path / "gflow.db"
    pdir = tmp_path / "profile_default"
    pdir.mkdir()
    fake_result = SimpleNamespace(
        index=0,
        project_id="proj-1",
        media_id="m-1",
        flow_operation_id="op-1",
        prompt="secret prompt text",
        local_path=tmp_path / "clip.mp4",
        frame_path=None,
    )
    with DataStore.open(db_path) as store:
        repo = DataRepository(store)
        rec = ChainLinkRecorder(
            repo,
            profile_name="default",
            profile_dir=pdir,
            chain_id="chain-1",
            prompt_mode="redacted",
        )
        rec.record_chain_link(fake_result)  # type: ignore[arg-type]
        links = rec.completed_links()
        assert len(links) == 1
        assert links[0].prompt is None


def test_prune_failed_operations_skips_malformed_started_at(tmp_path: Path) -> None:
    from datetime import timedelta

    db_path = tmp_path / "gflow.db"
    with DataStore.open(db_path) as store:
        repo = DataRepository(store)
        repo.upsert_profile("default", tmp_path / "p")
        repo.insert_operation(
            OperationRecord(
                id="bad-ts",
                profile_name="default",
                flow_project_id=None,
                command="image t2i",
                mode=OperationKind.T2I,
                status=OperationStatus.FAILED,
                flow_operation_id=None,
                flow_batch_id=None,
                prompt=None,
                prompt_hash=None,
                prompt_redacted=False,
                model=None,
                aspect_ratio=None,
                error_type="err",
                error_detail="detail",
                started_at="not-a-timestamp",
            )
        )
        assert repo.prune_failed_operations(older_than=timedelta(days=1)) == 0


def test_find_incomplete_character_filters_profile_name(tmp_path: Path) -> None:
    db_path = tmp_path / "gflow.db"
    with DataStore.open(db_path) as store:
        repo = DataRepository(store)
        repo.upsert_profile("alice", tmp_path / "alice")
        repo.upsert_profile("bob", tmp_path / "bob")
        repo.insert_operation(
            OperationRecord(
                id="op-alice",
                profile_name="alice",
                flow_project_id="proj-shared",
                command="character create",
                mode=OperationKind.CHARACTER,
                status=OperationStatus.STARTED,
                flow_operation_id="ent-alice",
                flow_batch_id=None,
                prompt=None,
                prompt_hash=None,
                prompt_redacted=False,
                model=None,
                aspect_ratio=None,
                error_type=None,
                error_detail=None,
            )
        )
        repo.set_operation_metadata("op-alice", {"entity_id": "ent-alice", "name": "Hero"})
        assert repo.find_incomplete_character("proj-shared", "Hero", profile_name="bob") is None
        found = repo.find_incomplete_character("proj-shared", "Hero", profile_name="alice")
        assert found is not None and found["entity_id"] == "ent-alice"


def test_extend_output_path_rejects_traversal(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="Unsafe job_id"):
        extend_output_path(tmp_path, media_id="../evil")


def test_redaction_covers_api_keys_and_tokens() -> None:
    meta = redact_metadata(
        {
            "api_key": "secret-1",
            "x-goog-api-key": "secret-2",
            "access_token": "tok-1",
            "refresh_token": "tok-2",
            "password": "pw",
        }
    )
    assert meta["api_key"] == "<redacted:secret>"
    assert meta["x-goog-api-key"] == "<redacted:secret>"
    assert meta["password"] == "<redacted:secret>"
    assert meta["access_token"] == "<redacted:token>"
    assert meta["refresh_token"] == "<redacted:token>"

    fake_aiza = "AIza" + "A" * 35
    fake_sk = "sk-" + "B" * 24
    scrubbed = redact_error_detail(f"xi-api-key: foo {fake_aiza} {fake_sk}")
    assert "foo" not in scrubbed
    assert fake_aiza not in scrubbed
    assert fake_sk not in scrubbed


def test_audio_fit_ffmpeg_uses_utf8_and_wraps_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, object] = {}

    def fake_run(*args: object, **kwargs: object) -> None:
        captured.update(kwargs)
        raise subprocess.TimeoutExpired(cmd="ffmpeg", timeout=120)

    monkeypatch.setattr(_audio_fit.subprocess, "run", fake_run)
    with pytest.raises(ConfigurationError) as exc_info:
        _audio_fit._fit_with_ffmpeg("ffmpeg", b"raw", 2.0)
    assert exc_info.value.charged == "yes"
    assert captured["encoding"] == "utf-8"
    assert captured["errors"] == "replace"


def test_flow_music_lines_until_raises_timeout_on_deadline() -> None:
    response = MagicMock()
    response.iter_text.return_value = iter(["data: {}\n\n"])
    with pytest.raises(TransportTimeoutError):
        list(flow_music._lines_until(response, deadline=time.monotonic() - 1))


def test_openverse_and_elevenlabs_accept_uppercase_content_type() -> None:
    sound = Sound(id="s1", prompt="rain", seconds=1.0, source="elevenlabs")
    el_transport = httpx.MockTransport(
        lambda req: httpx.Response(
            200,
            headers={"content-type": "Audio/MPEG", "character-cost": "10"},
            content=b"ID3test",
        )
    )
    el = ElevenLabsSoundGenerator(api_key="key", transport=el_transport)
    assert el.generate(sound).audio_bytes == b"ID3test"

    ov_transport = httpx.MockTransport(
        lambda req: httpx.Response(
            200,
            headers={"content-type": "AUDIO/MPEG"},
            content=b"ID3rain",
        )
    )
    with httpx.Client(transport=ov_transport) as client:
        from gflow_cli.services.sound_generators.openverse import _Clip, _download

        data = _download(
            client,
            _Clip(
                url="https://example.com/rain.mp3",
                seconds=1.0,
                licence="CC0",
                attribution="",
                landing_url="https://example.com",
            ),
        )
        assert data == b"ID3rain"


@pytest.mark.asyncio
async def test_media_trash_skips_wire_when_browser_proxy_set(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    direct_called = False

    async def fake_direct(*args: object, **kwargs: object) -> dict[str, object]:
        nonlocal direct_called
        direct_called = True
        return {"archived": True}

    fake_client = MagicMock()
    fake_client.trash_media = AsyncMock(return_value={"archived": True})
    fake_client.__aenter__ = AsyncMock(return_value=fake_client)
    fake_client.__aexit__ = AsyncMock(return_value=None)

    monkeypatch.setattr(media_trash.flow_wire, "direct_trash_media", fake_direct)
    monkeypatch.setattr(media_trash, "FlowApiClient", lambda **kwargs: fake_client)

    res = await media_trash._dispatch_mutation(
        tmp_path,
        "m-1",
        "p-1",
        archived=True,
        action="trash",
        wire_reads=True,
        headless=True,
        browser_proxy="http://127.0.0.1:7897",
    )
    assert res == {"archived": True}
    assert direct_called is False


def test_expander_detects_png_mime_type(tmp_path: Path) -> None:
    img = tmp_path / "shot.png"
    img.write_bytes(b"\x89PNG\r\n\x1a\n123")
    captured_payload: dict[str, object] = {}

    def fake_transport(url: str, payload: dict[str, object], timeout: float) -> dict[str, object]:
        captured_payload.update(payload)
        return {"choices": [{"message": {"content": "rewritten"}}]}

    expander = PromptExpander(api_key="k", transport=fake_transport)
    res = expander.expand_multimodal("prompt", [str(img)])
    assert res.was_expanded is True
    messages = captured_payload["messages"]
    assert isinstance(messages, list)
    url = messages[1]["content"][1]["image_url"]["url"]
    assert url.startswith("data:image/png;base64,")


def test_cli_tools_unknown_tool_returns_config_exit() -> None:
    runner = CliRunner()
    res = runner.invoke(tools_group, ["show", "no-such-tool"])
    assert res.exit_code == 11


def test_cli_tools_run_preserves_brackets(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_result = SimpleNamespace(
        original="a", expanded="[bold]literal[/bold] text", was_expanded=True
    )
    monkeypatch.setattr("gflow_cli.cli_tools.apply_tool", lambda *args, **kwargs: fake_result)
    monkeypatch.setattr(
        "gflow_cli.cli_tools.get_tool",
        lambda name: SimpleNamespace(name=name),
    )
    runner = CliRunner()
    res = runner.invoke(tools_group, ["run", "fake", "a"])
    assert res.exit_code == 0
    assert "[bold]literal[/bold] text" in res.output


def test_cli_serve_forwards_profile(monkeypatch: pytest.MonkeyPatch) -> None:
    import os

    seen: dict[str, str | None] = {}

    def fake_main_http(*, host: str, port: int) -> None:
        seen["profile"] = os.environ.get("GFLOW_CLI_PROFILE")

    monkeypatch.delenv("GFLOW_CLI_PROFILE", raising=False)
    monkeypatch.setattr("gflow_cli.mcp.server.main_http", fake_main_http)
    runner = CliRunner()
    try:
        res = runner.invoke(cli_main, ["serve", "--profile", "worker-a"])
    finally:
        os.environ.pop("GFLOW_CLI_PROFILE", None)
    assert res.exit_code == 0
    assert seen["profile"] == "worker-a"


@pytest.mark.asyncio
async def test_real_chrome_missing_binary_raises_config_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(real_chrome, "find_chrome_executable", lambda: None)
    strategy = real_chrome.RealChromeStrategy()
    with pytest.raises(ConfigurationError, match="Google Chrome not found"):
        await strategy._login_subprocess(tmp_path, headless=False)


def test_resolve_seed_image_excludes_superseded_files(tmp_path: Path) -> None:
    import hashlib

    from gflow_cli.data.models import AssetRecord, LocalFileRecord

    db_path = tmp_path / "gflow.db"
    img = tmp_path / "seed.png"
    img.write_bytes(b"seed-bytes")
    digest = hashlib.sha256(b"seed-bytes").hexdigest()

    with DataStore.open(db_path) as store:
        repo = DataRepository(store)
        repo.upsert_profile("default", tmp_path / "p")
        repo.upsert_asset(
            AssetRecord.minimal_image(
                id="asset-1",
                profile_name="default",
                flow_project_id="proj-1",
                flow_media_id="media-1",
            )
        )
        repo.upsert_local_file(
            LocalFileRecord(
                id="lf-old",
                profile_name="default",
                asset_id="asset-1",
                path=img,
                media_type="image/png",
                bytes=10,
                sha256=digest,
                superseded_at="2026-12-01T00:00:00.000Z",
            )
        )
        assert repo.resolve_seed_image_by_path("default", img) is None
        assert repo.resolve_seed_image_by_file("default", img, digest) is None

        repo.upsert_local_file(
            LocalFileRecord(
                id="lf-new",
                profile_name="default",
                asset_id="asset-1",
                path=img,
                media_type="image/png",
                bytes=10,
                sha256=digest,
                superseded_at=None,
            )
        )
        assert repo.resolve_seed_image_by_path("default", img) is not None
        assert repo.resolve_seed_image_by_file("default", img, digest) is not None


def test_file_sha256_streams_without_read_bytes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import hashlib

    from gflow_cli.data._recorder_core import _file_sha256

    target = tmp_path / "clip.mp4"
    target.write_bytes(b"hello-world")
    expected = hashlib.sha256(b"hello-world").hexdigest()

    def boom(self: Path) -> bytes:
        raise AssertionError("read_bytes should not be called")

    monkeypatch.setattr(Path, "read_bytes", boom)
    assert _file_sha256(target) == expected


def test_inspect_videos_counts_packets_without_decode() -> None:
    from gflow_cli.services.video_assembly import _inspect_videos

    fake_stream = SimpleNamespace(width=64, height=48, average_rate=24, base_rate=24)
    fake_packets = [SimpleNamespace(dts=0), SimpleNamespace(dts=1), SimpleNamespace(dts=None)]

    class _FakeContainer:
        streams = SimpleNamespace(video=[fake_stream])

        def __enter__(self) -> _FakeContainer:
            return self

        def __exit__(self, *args: object) -> None:
            pass

        def demux(self, _stream: object) -> list[SimpleNamespace]:
            return fake_packets

        def decode(self, _stream: object) -> list[object]:
            raise AssertionError("decode should not be called during inspect")

    fake_av = SimpleNamespace(open=lambda _p: _FakeContainer())
    layout = _inspect_videos([Path("a.mp4")], fake_av)
    assert layout.frame_counts == [2]
    assert layout.total_frames == 2
