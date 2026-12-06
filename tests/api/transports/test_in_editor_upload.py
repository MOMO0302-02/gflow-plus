"""Transport tests for F1: single editor visit for upload + image generation."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest

from gflow_cli.api.dto import GeneratedImage
from gflow_cli.api.image import GenerateImageRequest, ImageRef
from gflow_cli.api.transports.direct_http import DirectHttpTransport
from gflow_cli.api.transports.migrated_composer import MigratedComposer
from gflow_cli.api.transports.ui_automation import UiAutomationTransport

pytestmark = pytest.mark.anyio

PROJ = "11111111-1111-1111-1111-111111111111"
_MIGRATED_URL = f"https://flow.google.com/project/{PROJ}"


class _Page:
    def __init__(self, url: str = _MIGRATED_URL) -> None:
        self.url = url
        self.gotos: list[str] = []

    async def goto(self, url: str, **_: Any) -> None:
        self.gotos.append(url)
        self.url = url

    def on(self, *_: Any, **__: Any) -> None:
        return None

    def remove_listener(self, *_: Any, **__: Any) -> None:
        return None


def _make_transport(page: _Page) -> UiAutomationTransport:
    transport = UiAutomationTransport()
    transport._setup_done = True  # noqa: SLF001
    transport._page = page  # type: ignore[assignment]  # noqa: SLF001
    return transport


async def test_ui_transport_single_editor_visit_for_upload_and_generate(tmp_path: Path) -> None:
    """F1: uploading ref_paths inside generate_images uses one editor visit and no reload loop."""
    a = tmp_path / "a.png"
    b = tmp_path / "b.png"
    a.write_bytes(b"\x89PNG\r\n\x1a\n" + b"\x00" * 16)
    b.write_bytes(b"\x89PNG\r\n\x1a\n" + b"\x01" * 16)

    page = _Page()
    transport = _make_transport(page)
    sink = transport.collect_reference_uploads()
    assert sink == []

    fake_img = GeneratedImage(
        media_name="gen-1",
        workflow_id="wf-1",
        fife_url="https://example.invalid/1.png",
        prompt="a cup",
        seed=1,
        model_name_type="GEM_PIX",
        aspect_ratio="IMAGE_ASPECT_RATIO_LANDSCAPE",
        dimensions=(1024, 1024),
    )
    upload_seq = iter(
        [
            ("00000001-0000-4000-8000-000000000000", "cap-a.png"),
            ("00000002-0000-4000-8000-000000000000", "cap-b.png"),
        ]
    )

    ensure_editor = AsyncMock(return_value="classic")
    ref_existing = AsyncMock()
    upload_toolbar = AsyncMock(side_effect=lambda *_args, **_kw: next(upload_seq))
    read_chips = AsyncMock(
        return_value=[
            {"text": "cap-a.png", "entity_id": "", "reference_type": "media"},
            {"text": "cap-b.png", "entity_id": "", "reference_type": "media"},
        ]
    )
    submit_obs = AsyncMock(return_value=[fake_img])

    with (
        patch.object(MigratedComposer, "ensure_editor_for", ensure_editor),
        patch.object(MigratedComposer, "apply_image_settings", AsyncMock()),
        patch.object(MigratedComposer, "reference_existing", ref_existing),
        patch.object(MigratedComposer, "_upload_via_toolbar", upload_toolbar),
        patch.object(MigratedComposer, "clear_composer", AsyncMock()),
        patch.object(MigratedComposer, "_mention_by_name", AsyncMock()),
        patch.object(MigratedComposer, "read_chips", read_chips),
        patch.object(MigratedComposer, "send_prompt", AsyncMock()),
        patch.object(MigratedComposer, "submit_images_and_observe", submit_obs),
    ):
        images = await transport.generate_images(
            project_id=PROJ,
            request=GenerateImageRequest(prompt="a cup", ref_paths=(a, b)),
        )

    assert images == [fake_img]
    assert ensure_editor.await_count == 1
    assert ref_existing.await_count == 0
    assert upload_toolbar.await_count == 2
    assert sink == [
        ImageRef(
            name="00000001-0000-4000-8000-000000000000",
            display_name="cap-a.png",
            in_project=True,
        ),
        ImageRef(
            name="00000002-0000-4000-8000-000000000000",
            display_name="cap-b.png",
            in_project=True,
        ),
    ]
    # Sink is disarmed on consumption and the page parks once (after generation only).
    assert transport._reference_upload_sink is None  # noqa: SLF001
    assert page.gotos == ["about:blank"]


async def test_standalone_upload_reference_and_batch_unchanged(tmp_path: Path) -> None:
    """Standalone upload_reference / upload_references keep parking after upload."""
    a = tmp_path / "a.png"
    b = tmp_path / "b.png"
    a.write_bytes(b"\x89PNG\r\n\x1a\n" + b"\x00" * 16)
    b.write_bytes(b"\x89PNG\r\n\x1a\n" + b"\x01" * 16)

    page = _Page()
    transport = _make_transport(page)
    ensure_editor = AsyncMock(return_value="classic")
    upload = AsyncMock(
        side_effect=[
            ("m-1", "a.png"),
            ("m-2", "a.png"),
            ("m-3", "b.png"),
        ]
    )

    with (
        patch.object(MigratedComposer, "ensure_editor_for", ensure_editor),
        patch.object(MigratedComposer, "upload", upload),
    ):
        single = await transport.upload_reference(project_id=PROJ, path=a)
        page.url = _MIGRATED_URL
        batch = await transport.upload_references(project_id=PROJ, paths=[a, b])

    assert single == ImageRef(name="m-1", display_name="a.png", in_project=True)
    assert batch == [
        ImageRef(name="m-2", display_name="a.png", in_project=True),
        ImageRef(name="m-3", display_name="b.png", in_project=True),
    ]
    assert page.gotos == ["about:blank", "about:blank"]
    assert transport._reference_upload_sink is None  # noqa: SLF001


def test_direct_http_collect_reference_uploads_respects_direct_eligibility(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """DirectHttpTransport returns None when direct upload applies, sink list when falling back."""
    monkeypatch.delenv("HTTP_PROXY", raising=False)
    monkeypatch.delenv("HTTPS_PROXY", raising=False)
    monkeypatch.delenv("ALL_PROXY", raising=False)
    monkeypatch.delenv("http_proxy", raising=False)
    monkeypatch.delenv("https_proxy", raising=False)
    monkeypatch.delenv("all_proxy", raising=False)

    t = DirectHttpTransport()
    t._profile_dir = tmp_path  # noqa: SLF001

    assert t.collect_reference_uploads() is None
    assert t._reference_upload_sink is None  # noqa: SLF001

    t._browser_proxy = "http://127.0.0.1:7897"  # noqa: SLF001
    sink = t.collect_reference_uploads()
    assert sink == []
    assert t._reference_upload_sink is sink  # noqa: SLF001
