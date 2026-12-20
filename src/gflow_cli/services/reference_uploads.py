"""Upload a local reference into a project once, then mention it in place (#772).

flow.google.com uploaded every local ``--ref`` again on every call, so a loop over one
character image filled the project's library with copies of it. Here an upload is
recorded in the catalog, and a later run in the same project that names the same file
(same path, same bytes) mentions the recorded image instead. Shared by the CLI and the
MCP worker, which build the request the same way.

Where the host has no in-place upload (labs: the transport answers ``None``), a file not
recorded in the project is left for the editor's media dialog, which dedups by file name
itself (#314). A recorded one is referenced in place on either host.
"""

from __future__ import annotations

import dataclasses
import hashlib
import inspect
from collections.abc import Awaitable, Callable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar, cast

import structlog

from gflow_cli.api.client import MAX_IMAGE_BYTES, validate_image_file
from gflow_cli.api.dto import AssetInfo
from gflow_cli.api.image import ImageRef, recorded_in_project
from gflow_cli.errors import DataStoreError, ReferenceNotFoundError

if TYPE_CHECKING:
    from gflow_cli.api.client import FlowApiClient
    from gflow_cli.api.dto import ProjectInfo
    from gflow_cli.api.image import GenerateImageRequest
    from gflow_cli.data.recorder import OperationRecorder

log = structlog.get_logger("reference_uploads")

T = TypeVar("T")


async def generate_reusing_uploads(
    client: FlowApiClient,
    request: GenerateImageRequest,
    *,
    recorder: OperationRecorder,
    profile_name: str,
    profile_dir: Path,
    project: ProjectInfo,
    generate: Callable[[GenerateImageRequest], Awaitable[T]],
    upload_in_editor: bool = False,
) -> tuple[T, GenerateImageRequest]:
    """Run ``generate`` with each local reference uploaded once, and return the request used.

    A recorded image deleted from the project since raises ``ReferenceNotFoundError``
    before anything is submitted; its file is then uploaded again (and recorded, so the
    next run reuses the new copy) and the generation is tried once more.

    ``upload_in_editor``: when no reference is recorded yet and the transport can, the
    generation uploads the files itself in the editor it generates in (one editor visit
    instead of two, see :func:`_generate_uploading`). Only for a ``generate`` that reads
    nothing about the references before it returns: the uploaded ids exist only after.
    """
    if not request.ref_paths:
        return await generate(request), request

    reused, cached_by_index, missing_indices, missing_paths = _partition_recorded(
        recorder, profile_name, project.project_id, request.ref_paths
    )

    # Mixed recorded and new files keep the upload-first path: the migrated composer
    # does not take in-project refs and local files in one request.
    sink = (
        _generation_upload_sink(client)
        if upload_in_editor and not request.refs and not cached_by_index
        else None
    )
    if sink is not None:

        def record(ref: ImageRef, path: Path) -> None:
            _record_uploaded_ref(recorder, profile_name, profile_dir, project, ref, path)

        return await _generate_uploading(request, sink, generate, record)

    async def upload_many(paths_to_upload: Sequence[Path]) -> list[ImageRef | None]:
        return await _upload_many(
            client, recorder, profile_name, profile_dir, project, paths_to_upload
        )

    uploaded_list = await upload_many(missing_paths) if missing_paths else []
    uploaded_by_index = dict(zip(missing_indices, uploaded_list, strict=True))
    refs, paths = _merge_refs_and_paths(request.ref_paths, cached_by_index, uploaded_by_index)
    request = dataclasses.replace(request, refs=(*request.refs, *refs), ref_paths=tuple(paths))
    try:
        return await generate(request), request
    except ReferenceNotFoundError as exc:
        # Only a miss that names an image this run reused; any other (a character, a
        # chip out of order) would fail the same way again after a needless upload.
        if not any(media_id in str(exc.detail) for media_id in reused):
            raise
    return await _retry_stale_uploads(request, reused, upload_many, generate)


def _partition_recorded(
    recorder: OperationRecorder,
    profile_name: str,
    project_id: str,
    ref_paths: Sequence[Path],
) -> tuple[dict[str, Path], dict[int, ImageRef], list[int], list[Path]]:
    reused: dict[str, Path] = {}
    cached_by_index: dict[int, ImageRef] = {}
    missing_indices: list[int] = []
    missing_paths: list[Path] = []
    for idx, path in enumerate(ref_paths):
        ref = _recorded_upload(recorder, profile_name, path, project_id)
        if ref is not None:
            reused[ref.name] = path
            cached_by_index[idx] = ref
        else:
            missing_indices.append(idx)
            missing_paths.append(path)
    return reused, cached_by_index, missing_indices, missing_paths


def _merge_refs_and_paths(
    ref_paths: Sequence[Path],
    cached_by_index: dict[int, ImageRef],
    uploaded_by_index: dict[int, ImageRef | None],
) -> tuple[list[ImageRef], list[Path]]:
    refs: list[ImageRef] = []
    paths: list[Path] = []
    for idx, path in enumerate(ref_paths):
        ref = cached_by_index.get(idx) or uploaded_by_index.get(idx)
        if ref is None:
            paths.append(path)
        else:
            refs.append(ref)
    return refs, paths


async def _retry_stale_uploads(
    request: GenerateImageRequest,
    reused: dict[str, Path],
    upload_many: Callable[[Sequence[Path]], Awaitable[list[ImageRef | None]]],
    generate: Callable[[GenerateImageRequest], Awaitable[T]],
) -> tuple[T, GenerateImageRequest]:
    log.info("reference_uploads.recorded_image_gone", count=len(reused), issue_ref="#772")
    stale_indices = [idx for idx, ref in enumerate(request.refs) if ref.name in reused]
    stale_paths = [reused[request.refs[idx].name] for idx in stale_indices]
    re_uploaded = await upload_many(stale_paths) if stale_paths else []
    re_uploaded_by_index = dict(zip(stale_indices, re_uploaded, strict=True))
    fresh: list[ImageRef] = [
        re_uploaded_by_index.get(idx) or ref for idx, ref in enumerate(request.refs)
    ]
    request = dataclasses.replace(request, refs=tuple(fresh))
    return await generate(request), request


def _generation_upload_sink(client: FlowApiClient) -> list[ImageRef] | None:
    """The list the transport's next generation reports its uploads into, if it can."""
    collect = getattr(getattr(client, "transport", None), "collect_reference_uploads", None)
    if not callable(collect):
        return None
    sink = collect()
    if inspect.iscoroutine(sink):
        sink.close()
        return None
    return cast("list[ImageRef]", sink) if isinstance(sink, list) else None


async def _generate_uploading(
    request: GenerateImageRequest,
    sink: list[ImageRef],
    generate: Callable[[GenerateImageRequest], Awaitable[T]],
    record: Callable[[ImageRef, Path], None],
) -> tuple[T, GenerateImageRequest]:
    """Generate with ``ref_paths`` left on the request; the transport uploads them in place.

    The upload-first path loaded the editor to upload, parked the page, and loaded the
    editor again to generate, then waited for the new tile to show in the grid (a reload
    when it did not). Here the files are uploaded and mentioned by the names the upload
    returned, in one editor visit. Every upload is recorded, even when the run fails
    after it, so a re-run mentions it instead of uploading a copy (#772).
    """
    try:
        result = await generate(request)
    finally:
        # Uploads land in `ref_paths` order; a run that failed midway made fewer.
        for path, ref in zip(request.ref_paths, sink, strict=False):
            record(ref, path)
    log.info("reference_uploads.uploaded_in_editor", count=len(sink))
    used = dataclasses.replace(request, refs=tuple(sink), ref_paths=request.ref_paths[len(sink) :])
    return result, used


def _recorded_upload(
    recorder: OperationRecorder, profile_name: str, path: Path, project_id: str
) -> ImageRef | None:
    """The image this project already holds for this file, or ``None``."""
    try:
        resolved = path.resolve()
        if resolved.stat().st_size > MAX_IMAGE_BYTES:
            return None  # validate_image_file refuses it at upload; do not hash it first
        with resolved.open("rb") as file_handle:
            sha256 = hashlib.file_digest(file_handle, "sha256").hexdigest()
        repo = recorder.repository
        # shortcut: only the newest record of this file is checked; a copy uploaded to
        # this project before a newer one elsewhere is uploaded again. Fine for the
        # one-project loops #772 reports; walk all records if projects get interleaved.
        seed = repo.resolve_seed_image_by_file(profile_name, resolved, sha256)
        if seed is None or not recorded_in_project(seed.flow_project_id, project_id):
            return None
        asset = repo.get_asset_by_flow_media_id(profile_name, seed.flow_media_id)
    except (DataStoreError, OSError) as exc:
        log.debug("reference_uploads.lookup_skipped", error=str(exc)[:120])
        return None
    name = asset.metadata_json.get("display_name") if asset is not None else None
    if not isinstance(name, str) or not name:
        return None  # flow.google.com finds an in-place reference by its caption
    log.info("reference_uploads.reused", media_id=seed.flow_media_id, issue_ref="#772")
    return ImageRef(
        name=seed.flow_media_id,
        display_name=name,
        local_path=str(resolved),
        local_sha256=sha256,
        in_project=True,
    )


def _record_uploaded_ref(
    recorder: OperationRecorder,
    profile_name: str,
    profile_dir: Path,
    project: ProjectInfo,
    ref: ImageRef,
    path: Path,
) -> None:
    asset = AssetInfo(
        name=ref.name,
        project_id=project.project_id,
        workflow_id="",
        display_name=ref.display_name,
        width=0,
        height=0,
    )
    try:
        recorder.record_upload_image(
            profile_name=profile_name,
            profile_dir=profile_dir,
            project=project,
            asset=asset,
            image_path=path,
        )
    except DataStoreError as exc:
        # The upload stands; only the reuse on a later run is lost.
        log.warning("reference_uploads.record_failed", media_id=ref.name, error=str(exc)[:120])


async def _upload_many(
    client: FlowApiClient,
    recorder: OperationRecorder,
    profile_name: str,
    profile_dir: Path,
    project: ProjectInfo,
    paths: Sequence[Path],
) -> list[ImageRef | None]:
    if not paths:
        return []
    transport = getattr(client, "transport", None)
    batch_fn = getattr(transport, "upload_references", None)
    if len(paths) > 1 and callable(batch_fn):
        valid_paths: list[Path] = []
        valid_indices: list[int] = []
        for idx, path in enumerate(paths):
            try:
                await validate_image_file(path)
            except (ValueError, FileNotFoundError):
                continue
            valid_indices.append(idx)
            valid_paths.append(path)
        if len(valid_paths) > 1:
            uploaded = cast(
                "list[ImageRef] | None",
                await cast("Any", batch_fn)(project_id=project.project_id, paths=valid_paths),
            )
            if uploaded is None:
                return [None for _ in paths]
            out: list[ImageRef | None] = [None for _ in paths]
            for idx, path, ref in zip(valid_indices, valid_paths, uploaded, strict=True):
                _record_uploaded_ref(recorder, profile_name, profile_dir, project, ref, path)
                out[idx] = ref
            return out
    return [
        await _upload(client, recorder, profile_name, profile_dir, project, path) for path in paths
    ]


async def _upload(
    client: FlowApiClient,
    recorder: OperationRecorder,
    profile_name: str,
    profile_dir: Path,
    project: ProjectInfo,
    path: Path,
) -> ImageRef | None:
    try:
        ref = await client.upload_reference_in_place(project.project_id, path)
    except (ValueError, FileNotFoundError):
        # A file the upload check refuses keeps the route it had before #772 (the
        # editor dialog on labs, the composer upload on flow.google.com).
        return None
    if ref is None:
        return None
    _record_uploaded_ref(recorder, profile_name, profile_dir, project, ref, path)
    return ref
