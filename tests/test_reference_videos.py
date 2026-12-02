"""Unit tests for reference video support across DTO, transport, codec, pool, MCP & CLI."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from click.testing import CliRunner

from gflow_cli.api._flow_workspace import MAX_VIDEO_BYTES, validate_video_file
from gflow_cli.api.transports._mc_common import (
    SUBMIT_RPCS,
    VIDEO_REF_SUBMIT_RPC,
    _submit_body_problem,
    _unported_form,
)
from gflow_cli.api.transports._mc_video_ref import (
    _match_picker_video_option,
    extract_video_ref_from_listing,
    parse_video_upload_response,
    video_ref_body_problem,
)
from gflow_cli.api.video import GenerateVideoRequest, Mode, VideoModel
from gflow_cli.cli import main as cli_main
from gflow_cli.errors import MediaUploadRejectedError, QueueSchemaError
from gflow_cli.plus.pool.manager import PoolJobManager, _route_video_ref_owner
from gflow_cli.plus.pool.models import PoolJob
from gflow_cli.plus.pool.state_store import PlusStateStore
from gflow_cli.plus.pool.workflows import (
    extract_ref_tokens,
    materialize_payload,
    parse_batch_item,
    payload_has_job_refs,
    rewrite_payload_refs,
)
from gflow_cli.worker import codec

_UID_1 = "3dd1f9b7-710d-490c-8e46-7545dc2061e1"
_UID_2 = "fbc56852-1f98-46f2-b33f-cdc05f24647f"
_PROJ_1 = "a817651d-5076-4787-97a4-c0144cdb4080"
_IMG_1 = "e304e06b-6a26-4772-a134-bc666f78d851"
_WF_1 = "d2b58679-63e4-49c2-b083-f4de3ce6b414"


def _write_fake_mp4(path: Path) -> Path:
    path.write_bytes(b"\x00\x00\x00\x18ftypmp42\x00\x00\x00\x00mp42isom")
    return path


def _write_fake_png(path: Path) -> Path:
    path.write_bytes(b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR")
    return path


# ---------------------------------------------------------------------------
# 1. GenerateVideoRequest invariants
# ---------------------------------------------------------------------------


def test_dto_accepts_local_and_uuid_reference_video_and_mixed_image() -> None:
    req_local = GenerateVideoRequest(
        prompt="camera orbits smoothly",
        mode=Mode.R2V,
        model=VideoModel.OMNI_1_2_FLASH,
        reference_videos=(Path("clip.mp4"),),
    )
    assert req_local.has_video_reference
    assert _unported_form(req_local) is None

    req_mixed = GenerateVideoRequest(
        prompt="keep product from image with motion from video",
        mode=Mode.R2V,
        model=VideoModel.OMNI_1_2_FLASH,
        reference_images=(Path("product.png"),),
        reference_video_ids=(_UID_1,),
    )
    assert req_mixed.has_video_reference
    assert _unported_form(req_mixed) is None


def test_dto_rejects_multiple_reference_videos() -> None:
    with pytest.raises(ValueError, match="at most 1 reference video"):
        GenerateVideoRequest(
            prompt="test",
            mode=Mode.R2V,
            reference_videos=(Path("a.mp4"), Path("b.mp4")),
        )
    with pytest.raises(ValueError, match="at most 1 reference video"):
        GenerateVideoRequest(
            prompt="test",
            mode=Mode.R2V,
            reference_videos=(Path("a.mp4"),),
            reference_video_ids=(_UID_1,),
        )


def test_dto_rejects_duration_with_reference_video() -> None:
    with pytest.raises(ValueError, match="duration cannot be specified with reference_videos"):
        GenerateVideoRequest(
            prompt="test",
            mode=Mode.R2V,
            model=VideoModel.OMNI_1_2_FLASH,
            duration=8,
            reference_videos=(Path("a.mp4"),),
        )


def test_dto_rejects_invalid_uuid_or_wrong_mode_for_reference_video() -> None:
    with pytest.raises(ValueError, match="not a valid media UUID"):
        GenerateVideoRequest(
            prompt="test",
            mode=Mode.R2V,
            reference_video_ids=("not-a-uuid",),
        )
    with pytest.raises(ValueError, match="T2V request must not carry"):
        GenerateVideoRequest(
            prompt="test",
            mode=Mode.T2V,
            reference_videos=(Path("a.mp4"),),
        )
    with pytest.raises(ValueError, match="I2V request must not carry"):
        GenerateVideoRequest(
            prompt="test",
            mode=Mode.I2V,
            start_image=Path("start.png"),
            reference_videos=(Path("a.mp4"),),
        )
    with pytest.raises(ValueError, match="does not support R2V"):
        GenerateVideoRequest(
            prompt="test",
            mode=Mode.R2V,
            model=VideoModel.VEO_3_1_QUALITY,
            reference_videos=(Path("a.mp4"),),
        )


# ---------------------------------------------------------------------------
# 2. validate_video_file
# ---------------------------------------------------------------------------


def test_validate_video_file_accepts_supported_containers(tmp_path: Path) -> None:
    mp4 = _write_fake_mp4(tmp_path / "ok.mp4")
    avi = tmp_path / "ok.avi"
    avi.write_bytes(b"RIFF\x10\x00\x00\x00AVI LIST")
    asyncio.run(validate_video_file(mp4))
    asyncio.run(validate_video_file(avi))


def test_validate_video_file_rejects_invalid_inputs(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        asyncio.run(validate_video_file(tmp_path / "missing.mp4"))

    empty = tmp_path / "empty.mp4"
    empty.write_bytes(b"")
    with pytest.raises(ValueError, match="empty"):
        asyncio.run(validate_video_file(empty))

    png = _write_fake_png(tmp_path / "not_video.png")
    with pytest.raises(ValueError, match="Not a supported video format"):
        asyncio.run(validate_video_file(png))

    big = _write_fake_mp4(tmp_path / "huge.mp4")
    fake_stat = MagicMock(st_size=MAX_VIDEO_BYTES + 1)
    with patch.object(Path, "stat", return_value=fake_stat):
        with pytest.raises(ValueError, match="Video too large"):
            asyncio.run(validate_video_file(big))


# ---------------------------------------------------------------------------
# 3. _mc_video_ref parsers & body guard
# ---------------------------------------------------------------------------


def test_parse_video_upload_response_and_errors() -> None:
    raw = json.dumps(
        {
            "mediaId": _UID_1,
            "workflow": {"name": _WF_1, "metadata": {"displayName": "clip_stem_01"}},
        }
    )
    assert parse_video_upload_response(raw) == (_UID_1, "clip_stem_01")

    raw_no_name = json.dumps({"mediaId": _UID_1})
    assert parse_video_upload_response(raw_no_name, fallback_stem="fallback_clip") == (
        _UID_1,
        "fallback_clip",
    )

    with pytest.raises(MediaUploadRejectedError):
        parse_video_upload_response("not-json")
    with pytest.raises(MediaUploadRejectedError):
        parse_video_upload_response(json.dumps({"mediaId": "bad"}))


def test_extract_video_ref_from_listing() -> None:
    listing = [
        None,
        [
            [_WF_1, None, None, ["p2_ref_1796", [1796190714], None, None, _UID_1], _PROJ_1],
        ],
        [
            [
                _WF_1,
                _PROJ_1,
                _UID_1,
                None,
                None,
                [
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    [3],
                    None,
                    "https://flow.google.com/asb/ANqvLOYL5xRr123456?foo=1",
                ],
            ]
        ],
    ]
    assert extract_video_ref_from_listing(listing, _UID_1) == ("p2_ref_1796", "ANqvLOYL5xRr123456")
    assert extract_video_ref_from_listing(listing, _UID_2) is None


def test_picker_matching_and_submit_body_guard() -> None:
    opts = [
        {"title": "p2_ref_1796", "has_img": False, "token": ""},
        {"title": "spike_ref_01", "has_img": True, "token": "TOK_READY"},
    ]
    assert _match_picker_video_option(opts, name="p2_ref_1796") == (0, False)
    assert _match_picker_video_option(opts, name="spike_ref_01") == (1, True)
    assert _match_picker_video_option(opts, name="other", token="TOK_READY") == (1, True)

    assert VIDEO_REF_SUBMIT_RPC in SUBMIT_RPCS
    good_body = f'f.req=[[["jIps6","[\\"{_UID_1}\\",\\"macaron_cookie_edit\\",\\"{_IMG_1}\\"]"]]]'
    assert video_ref_body_problem(good_body, "jIps6", (_UID_1,), (_IMG_1,)) is None
    assert (
        _submit_body_problem(
            "jIps6",
            good_body,
            expect_media_id=None,
            expect_end_media_id=None,
            expect_reference_ids=(_IMG_1,),
            expect_video_ref_ids=(_UID_1,),
        )
        is None
    )

    missing_vid = f'f.req=[[["jIps6","[\\"macaron_cookie_edit\\",\\"{_IMG_1}\\"]"]]]'
    err_msg = video_ref_body_problem(missing_vid, "jIps6", (_UID_1,), (_IMG_1,)) or ""
    assert "missing 1 of 2" in err_msg

    wrong_rpc = f'f.req=[[["YhhmEf","[\\"{_UID_1}\\",\\"veo_3_1_lite\\"]"]]]'
    assert "expected reference-video submit" in (
        video_ref_body_problem(wrong_rpc, "YhhmEf", (_UID_1,)) or ""
    )


# ---------------------------------------------------------------------------
# 4. Codec + Workflows + Pool Manager
# ---------------------------------------------------------------------------


def test_codec_splits_reference_videos_paths_and_uuids() -> None:
    decoded = codec.decode_payload(
        "r2v",
        {
            "prompt": "follow camera motion",
            "mode": "r2v",
            "aspect": "9:16",
            "model": "omni-1.2-flash",
            "reference_videos": [_UID_1],
        },
    )
    req = decoded.request
    assert isinstance(req, GenerateVideoRequest)
    assert req.reference_video_ids == (_UID_1,)
    assert req.reference_videos == ()

    with pytest.raises(QueueSchemaError, match="duration cannot be specified"):
        codec.decode_payload(
            "r2v",
            {
                "prompt": "follow motion",
                "mode": "r2v",
                "duration": 6,
                "reference_videos": ["clip.mp4"],
            },
        )


def test_batch_dag_job_ref_video_reuses_media_id_and_falls_back_to_local() -> None:
    kind, task_type, payload = parse_batch_item(
        {
            "kind": "video",
            "label": "v2",
            "prompt": "restyle motion",
            "reference_videos": ["job:v1"],
        }
    )
    assert (kind, task_type) == ("video", "r2v")
    assert payload_has_job_refs(payload)
    assert extract_ref_tokens(payload) == ["v1"]
    rewritten = rewrite_payload_refs(payload, lambda tok: "job-up1" if tok == "v1" else tok)
    assert rewritten["reference_videos"] == ["job:job-up1"]

    up_job = PoolJob(
        job_id="job-up1",
        label="v1",
        kind="video",
        task_type="t2v",
        status="succeeded",
        assigned_profile="acct_a",
        payload={"prompt": "base", "project_id": _PROJ_1},
        result={"media_id": _UID_1, "project_id": _PROJ_1, "output_paths": ["/tmp/v1.mp4"]},
    )
    down_job = PoolJob(
        job_id="job-down1",
        label="v2",
        kind="video",
        task_type="r2v",
        status="queued",
        payload=rewritten,
        depends_on=["job-up1"],
    )
    mat_payload, inferred_profile = materialize_payload(down_job, {"job-up1": up_job})
    assert mat_payload["reference_videos"] == [_UID_1]
    assert mat_payload["project_id"] == _PROJ_1
    assert inferred_profile == "acct_a"

    # Cross-profile override falls back to local file path
    down_cross = PoolJob(
        job_id="job-down2",
        label="v2",
        kind="video",
        task_type="r2v",
        status="queued",
        preferred_profile="acct_b",
        payload=rewritten,
        depends_on=["job-up1"],
    )
    cross_payload, cross_prof = materialize_payload(down_cross, {"job-up1": up_job})
    assert cross_payload["reference_videos"] == ["/tmp/v1.mp4"]
    assert cross_prof is None


def test_route_video_ref_owner_routes_or_falls_back(tmp_path: Path) -> None:
    payload: dict[str, Any] = {"reference_videos": [_UID_1]}
    with patch("gflow_cli.plus.pool.manager.lookup_media_owner", return_value=("acct_a", _PROJ_1)):
        prof = _route_video_ref_owner(payload, None)
    assert prof == "acct_a"
    assert payload["project_id"] == _PROJ_1
    assert payload["reference_videos"] == [_UID_1]

    local_mp4 = _write_fake_mp4(tmp_path / "cached.mp4")
    cross_payload: dict[str, Any] = {"reference_videos": [_UID_1]}
    with (
        patch("gflow_cli.plus.pool.manager.lookup_media_owner", return_value=("acct_a", _PROJ_1)),
        patch("gflow_cli.plus.pool.manager.lookup_media_local_path", return_value=local_mp4),
    ):
        prof2 = _route_video_ref_owner(cross_payload, "acct_b")
    assert prof2 == "acct_b"
    assert cross_payload["reference_videos"] == [str(local_mp4)]


# ---------------------------------------------------------------------------
# 5. MCP & CLI edge validation
# ---------------------------------------------------------------------------


def test_mcp_generate_video_rejects_duration_with_reference_videos(tmp_path: Path) -> None:
    from gflow_cli.mcp import tools as mcp_tools

    mp4 = _write_fake_mp4(tmp_path / "ref.mp4")
    res = asyncio.run(
        mcp_tools.gflow_generate_video(
            prompt="test",
            mode="r2v",
            duration=8,
            reference_videos=[str(mp4)],
        )
    )
    assert res["status"] == "error"
    assert "duration" in res["error"]["detail"]


def test_mcp_plus_submit_video_infers_r2v_and_rejects_duration(tmp_path: Path) -> None:
    from gflow_cli.plus import mcp_plus

    store = PlusStateStore(tmp_path / "plus_state.db")
    fake_manager = PoolJobManager(store=store)
    mp4 = _write_fake_mp4(tmp_path / "ref.mp4")

    with patch.object(mcp_plus, "_pool", return_value=fake_manager):
        bad = asyncio.run(
            mcp_plus.gflow_plus_submit_video(
                prompt="test",
                duration=6,
                reference_videos=[str(mp4)],
            )
        )
        assert bad["status"] == "error"
        assert "duration" in bad["error"]["detail"]

        with patch.object(fake_manager, "_start"):
            ok = asyncio.run(
                mcp_plus.gflow_plus_submit_video(
                    prompt="test",
                    reference_videos=[str(mp4)],
                )
            )
        assert ok["status"] == "ok"
        assert ok["job"]["task_type"] == "r2v"


def test_cli_r2v_ref_video_validation(tmp_path: Path) -> None:
    runner = CliRunner()
    mp4 = _write_fake_mp4(tmp_path / "ref.mp4")

    res_empty = runner.invoke(cli_main, ["video", "r2v", "a prompt"])
    assert res_empty.exit_code == 2
    assert "--ref-video" in res_empty.output

    res_dur = runner.invoke(
        cli_main,
        ["video", "r2v", "a prompt", "--ref-video", str(mp4), "--duration", "8"],
    )
    assert res_dur.exit_code == 2
    assert "--duration cannot be combined with --ref-video" in res_dur.output

    res_two = runner.invoke(
        cli_main,
        ["video", "r2v", "a prompt", "--ref-video", str(mp4), "--ref-video", _UID_1],
    )
    assert res_two.exit_code == 2
    assert "At most 1 --ref-video" in res_two.output
