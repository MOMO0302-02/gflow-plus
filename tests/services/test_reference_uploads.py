"""#772: a local --ref is uploaded into a project once, then referenced in place.

Each `image i2i` with the same `--ref` uploaded the file again on flow.google.com, so a
122-prompt loop left 122 copies in the project's library. The upload is now recorded,
and a later run in the same project mentions the recorded image instead.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from gflow_cli.api.dto import ProjectInfo
from gflow_cli.api.image import GenerateImageRequest, ImageRef
from gflow_cli.config import get_settings
from gflow_cli.data.recorder import OperationRecorder
from gflow_cli.errors import ReferenceNotFoundError
from gflow_cli.services.reference_uploads import generate_reusing_uploads

_PNG = b"\x89PNG\r\n\x1a\n" + b"\x00" * 64
_PROJECT = ProjectInfo(project_id="11111111-1111-1111-1111-111111111111", title="p")
_OTHER = ProjectInfo(project_id="22222222-2222-2222-2222-222222222222", title="q")


class _Client:
    """Uploads in place like flow.google.com, or declines (None) like labs."""

    def __init__(self, *, in_place: bool = True) -> None:
        self.in_place = in_place
        self.uploads: list[Path] = []

    async def upload_reference_in_place(self, project_id: str, path: Path) -> ImageRef | None:
        if not self.in_place:
            return None
        self.uploads.append(path)
        n = len(self.uploads)
        return ImageRef(
            name=f"0000000{n}-0000-0000-0000-000000000000",
            display_name=f"ref-{n}.png",
            in_project=True,
        )


async def _run(
    client: _Client,
    ref: Path,
    project: ProjectInfo = _PROJECT,
    generate: Any = None,
) -> GenerateImageRequest:
    recorder = OperationRecorder.open(get_settings())
    seen: list[GenerateImageRequest] = []

    async def _generate(req: GenerateImageRequest) -> str:
        seen.append(req)
        return "ok"

    try:
        result, req = await generate_reusing_uploads(
            client,  # type: ignore[arg-type]
            GenerateImageRequest(prompt="a cup", ref_paths=(ref,)),
            recorder=recorder,
            profile_name="p1",
            profile_dir=Path("profile_p1"),
            project=project,
            generate=generate or _generate,
        )
    finally:
        recorder.close()
    assert result == "ok"
    return req


@pytest.fixture
def ref(tmp_path: Path) -> Path:
    path = tmp_path / "character.png"
    path.write_bytes(_PNG)
    return path


async def test_the_second_run_mentions_the_first_upload(ref: Path) -> None:
    client = _Client()
    first = await _run(client, ref)
    second = await _run(client, ref)

    assert len(client.uploads) == 1
    assert first.ref_paths == () and second.ref_paths == ()
    assert second.refs[0].name == first.refs[0].name
    assert second.refs[0].display_name == "ref-1.png"
    assert second.refs[0].in_project
    assert second.refs[0].local_path  # the #393 fallback file, kept for the retry


async def test_another_project_gets_its_own_upload(ref: Path) -> None:
    client = _Client()
    await _run(client, ref)
    other = await _run(client, ref, project=_OTHER)

    assert len(client.uploads) == 2
    assert other.refs[0].name.startswith("00000002")


async def test_changed_bytes_at_the_same_path_upload_again(ref: Path) -> None:
    client = _Client()
    await _run(client, ref)
    ref.write_bytes(_PNG + b"\x01")
    await _run(client, ref)

    assert len(client.uploads) == 2


async def test_labs_keeps_the_path_for_the_editor_dialog(ref: Path) -> None:
    client = _Client(in_place=False)
    req = await _run(client, ref)
    again = await _run(client, ref)

    assert req.ref_paths == (ref,) and req.refs == ()
    assert again.ref_paths == (ref,)


async def test_a_recorded_image_deleted_from_the_project_is_uploaded_again(ref: Path) -> None:
    client = _Client()
    await _run(client, ref)
    attempts: list[GenerateImageRequest] = []

    async def _generate(req: GenerateImageRequest) -> str:
        attempts.append(req)
        if len(attempts) == 1:
            raise ReferenceNotFoundError(
                detail=f"image {req.refs[0].name} is not in this project's grid"
            )
        return "ok"

    final = await _run(client, ref, generate=_generate)

    assert len(attempts) == 2
    assert attempts[0].refs[0].name.startswith("00000001")
    assert attempts[1].refs[0].name.startswith("00000002")
    assert final.refs[0].name.startswith("00000002")
    # The fresh copy is the one the next run reuses.
    nxt = await _run(client, ref)
    assert nxt.refs[0].name.startswith("00000002")
    assert len(client.uploads) == 2


async def test_a_miss_on_a_fresh_upload_is_not_retried(ref: Path) -> None:
    client = _Client()

    async def _generate(req: GenerateImageRequest) -> str:
        raise ReferenceNotFoundError(detail="did not attach")

    with pytest.raises(ReferenceNotFoundError):
        await _run(client, ref, generate=_generate)
    assert len(client.uploads) == 1


async def test_an_unrelated_miss_is_not_retried_with_a_new_upload(ref: Path) -> None:
    client = _Client()
    await _run(client, ref)
    attempts: list[GenerateImageRequest] = []

    async def _generate(req: GenerateImageRequest) -> str:
        attempts.append(req)
        raise ReferenceNotFoundError(detail="character 'Kael' did not attach as an entity")

    with pytest.raises(ReferenceNotFoundError):
        await _run(client, ref, generate=_generate)
    assert len(attempts) == 1
    assert len(client.uploads) == 1


async def test_a_file_the_upload_check_refuses_keeps_its_old_route(tmp_path: Path) -> None:
    class _Refusing(_Client):
        async def upload_reference_in_place(self, project_id: str, path: Path) -> ImageRef | None:
            raise ValueError("not an image")

    text = tmp_path / "notes.png"
    text.write_text("not an image", encoding="utf-8")
    req = await _run(_Refusing(), text)

    assert req.ref_paths == (text,) and req.refs == ()


async def test_batch_upload_uses_transport_upload_references_once(tmp_path: Path) -> None:
    """Multiple missing local refs use transport.upload_references in a single call."""
    batch_calls: list[tuple[str, list[Path]]] = []

    class _BatchTransport:
        async def upload_references(self, *, project_id: str, paths: list[Path]) -> list[ImageRef]:
            batch_calls.append((project_id, list(paths)))
            return [
                ImageRef(
                    name=f"00000000-0000-4000-8000-{i + 1:012d}",
                    display_name=p.name,
                    in_project=True,
                )
                for i, p in enumerate(paths)
            ]

    class _BatchClient(_Client):
        def __init__(self) -> None:
            super().__init__()
            self.transport = _BatchTransport()

    a = tmp_path / "a.png"
    b = tmp_path / "b.png"
    a.write_bytes(_PNG)
    b.write_bytes(_PNG)

    client = _BatchClient()
    recorder = OperationRecorder.open(get_settings())
    try:

        async def _generate(_req: GenerateImageRequest) -> str:
            return "ok"

        result, req = await generate_reusing_uploads(
            client,  # type: ignore[arg-type]
            GenerateImageRequest(prompt="a cup", ref_paths=(a, b)),
            recorder=recorder,
            profile_name="p1",
            profile_dir=Path("profile_p1"),
            project=_PROJECT,
            generate=_generate,
        )
    finally:
        recorder.close()
    assert result == "ok"
    assert len(batch_calls) == 1
    assert batch_calls[0][1] == [a, b]
    assert len(req.refs) == 2
    assert req.ref_paths == ()
    assert client.uploads == []


class _SinkTransport:
    """Fake transport that records in-editor uploads into a sink list."""

    def __init__(self, *, enabled: bool = True) -> None:
        self.enabled = enabled
        self.collect_calls = 0
        self.sink: list[ImageRef] | None = None

    def collect_reference_uploads(self) -> list[ImageRef] | None:
        self.collect_calls += 1
        if not self.enabled:
            return None
        self.sink = []
        return self.sink


async def test_upload_in_editor_skips_pre_upload_and_records_for_reuse(tmp_path: Path) -> None:
    a = tmp_path / "a.png"
    b = tmp_path / "b.png"
    a.write_bytes(_PNG)
    b.write_bytes(_PNG + b"\x02")

    transport = _SinkTransport()

    class _SinkClient(_Client):
        def __init__(self) -> None:
            super().__init__()
            self.transport = transport

    client = _SinkClient()
    seen: list[GenerateImageRequest] = []

    async def _generate(req: GenerateImageRequest) -> str:
        seen.append(req)
        if transport.sink is not None:
            for idx, path in enumerate(req.ref_paths, start=1):
                transport.sink.append(
                    ImageRef(
                        name=f"0000000{idx}-0000-4000-8000-000000000000",
                        display_name=f"uploaded-{path.name}",
                        in_project=True,
                    )
                )
            transport.sink = None
        return "ok"

    recorder = OperationRecorder.open(get_settings())
    try:
        res1, used1 = await generate_reusing_uploads(
            client,  # type: ignore[arg-type]
            GenerateImageRequest(prompt="p", ref_paths=(a, b)),
            recorder=recorder,
            profile_name="p1",
            profile_dir=Path("profile_p1"),
            project=_PROJECT,
            generate=_generate,
            upload_in_editor=True,
        )
        res2, used2 = await generate_reusing_uploads(
            client,  # type: ignore[arg-type]
            GenerateImageRequest(prompt="p2", ref_paths=(a, b)),
            recorder=recorder,
            profile_name="p1",
            profile_dir=Path("profile_p1"),
            project=_PROJECT,
            generate=_generate,
            upload_in_editor=True,
        )
    finally:
        recorder.close()

    assert res1 == "ok" and res2 == "ok"
    assert client.uploads == []
    assert transport.collect_calls == 1
    assert seen[0].ref_paths == (a, b) and seen[0].refs == ()
    assert [r.name for r in used1.refs] == [
        "00000001-0000-4000-8000-000000000000",
        "00000002-0000-4000-8000-000000000000",
    ]
    assert used1.ref_paths == ()
    # Second run reuses both recorded refs from the catalog with zero uploads.
    assert seen[1].ref_paths == ()
    assert [r.name for r in seen[1].refs] == [r.name for r in used1.refs]
    assert [r.display_name for r in used2.refs] == ["uploaded-a.png", "uploaded-b.png"]


async def test_upload_in_editor_records_partial_uploads_when_generation_fails(
    tmp_path: Path,
) -> None:
    a = tmp_path / "a.png"
    b = tmp_path / "b.png"
    a.write_bytes(_PNG)
    b.write_bytes(_PNG + b"\x03")

    transport = _SinkTransport()

    class _SinkClient(_Client):
        def __init__(self) -> None:
            super().__init__()
            self.transport = transport

    client = _SinkClient()

    async def _fail_after_first(_req: GenerateImageRequest) -> str:
        assert transport.sink is not None
        transport.sink.append(
            ImageRef(
                name="00000001-0000-4000-8000-000000000000",
                display_name="uploaded-a.png",
                in_project=True,
            )
        )
        transport.sink = None
        msg = "submit failed"
        raise RuntimeError(msg)

    async def _succeed(_req: GenerateImageRequest) -> str:
        return "ok"

    recorder = OperationRecorder.open(get_settings())
    try:
        with pytest.raises(RuntimeError, match="submit failed"):
            await generate_reusing_uploads(
                client,  # type: ignore[arg-type]
                GenerateImageRequest(prompt="p", ref_paths=(a, b)),
                recorder=recorder,
                profile_name="p1",
                profile_dir=Path("profile_p1"),
                project=_PROJECT,
                generate=_fail_after_first,
                upload_in_editor=True,
            )
        # Retry sees `a` already recorded -> mixed cached+new uses upload-first for `b` only.
        _, used = await generate_reusing_uploads(
            client,  # type: ignore[arg-type]
            GenerateImageRequest(prompt="p", ref_paths=(a, b)),
            recorder=recorder,
            profile_name="p1",
            profile_dir=Path("profile_p1"),
            project=_PROJECT,
            generate=_succeed,
            upload_in_editor=True,
        )
    finally:
        recorder.close()

    assert client.uploads == [b]
    assert transport.collect_calls == 1
    assert used.refs[0].name == "00000001-0000-4000-8000-000000000000"
    assert used.refs[1].display_name == "ref-1.png"
    assert used.ref_paths == ()


async def test_upload_in_editor_labs_empty_sink_preserves_ref_paths(ref: Path) -> None:
    transport = _SinkTransport()

    class _SinkClient(_Client):
        def __init__(self) -> None:
            super().__init__(in_place=False)
            self.transport = transport

    async def _generate(_req: GenerateImageRequest) -> str:
        return "ok"

    recorder = OperationRecorder.open(get_settings())
    try:
        _, used = await generate_reusing_uploads(
            _SinkClient(),  # type: ignore[arg-type]
            GenerateImageRequest(prompt="p", ref_paths=(ref,)),
            recorder=recorder,
            profile_name="p1",
            profile_dir=Path("profile_p1"),
            project=_PROJECT,
            generate=_generate,
            upload_in_editor=True,
        )
    finally:
        recorder.close()

    assert used.refs == ()
    assert used.ref_paths == (ref,)


async def test_upload_in_editor_none_sink_falls_back_to_upload_first(ref: Path) -> None:
    transport = _SinkTransport(enabled=False)

    class _SinkClient(_Client):
        def __init__(self) -> None:
            super().__init__()
            self.transport = transport

    client = _SinkClient()

    async def _generate(_req: GenerateImageRequest) -> str:
        return "ok"

    recorder = OperationRecorder.open(get_settings())
    try:
        _, used = await generate_reusing_uploads(
            client,  # type: ignore[arg-type]
            GenerateImageRequest(prompt="p", ref_paths=(ref,)),
            recorder=recorder,
            profile_name="p1",
            profile_dir=Path("profile_p1"),
            project=_PROJECT,
            generate=_generate,
            upload_in_editor=True,
        )
    finally:
        recorder.close()

    assert transport.collect_calls == 1
    assert client.uploads == [ref]
    assert len(used.refs) == 1
    assert used.ref_paths == ()
