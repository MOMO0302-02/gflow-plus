# SPDX-License-Identifier: MIT
"""Regression tests for upstream v0.107–v0.120 ports in gflow-plus."""

from __future__ import annotations

import json
import struct
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from gflow_cli import winsec
from gflow_cli.api.dto import CreditsInfo, GeneratedImage
from gflow_cli.api.image import Aspect, GenerateImageRequest, saved_images_warnings
from gflow_cli.api.image_upscale import TargetResolution
from gflow_cli.api.transports._mc_common import (
    DIRECT_COMMAND_CHANNEL_FRAGMENT,
    DIRECT_COMMAND_SUBMIT_RPC,
    IMAGE_SUBMIT_RPC,
    SIDENAV_EXPAND,
    SubmitWatch,
    body_without_prompt,
)
from gflow_cli.api.transports._mc_direct_command import ADD_TRIGGER_ANY
from gflow_cli.api.transports._mc_submit_observe import ogiz0b_reply_images
from gflow_cli.api.transports.migrated_upscale import (
    IMAGE_UPSCALE_WRONG_SIZE,
    check_upscaled_image_size,
    upscale_failure_outcome,
)
from gflow_cli.errors import (
    EXIT_CODE_MAP,
    ModelAccessDeniedError,
    ModelQuotaReachedError,
    ProviderCreditsError,
    UiSelectorDriftError,
    WireFormatError,
    exit_code_for,
)
from gflow_cli.mcp.out_file import is_network_path, network_input_is_refused
from gflow_cli.plus.config import PlusSettings
from gflow_cli.plus.pool.models import ExecutionOutcome
from gflow_cli.plus.pool.scheduler import classify_failover
from gflow_cli.services.video_captions import _needs_glyph


def _minimal_png(width: int, height: int, *, pad: int = 0) -> bytes:
    """Build a minimal header-valid PNG with exact IHDR dimensions."""
    ihdr = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    return b"\x89PNG\r\n\x1a\n" + struct.pack(">I", len(ihdr)) + b"IHDR" + ihdr + b"\x00" * pad


def test_new_error_types_and_exit_codes() -> None:
    quota = ModelQuotaReachedError("daily quota hit")
    assert EXIT_CODE_MAP[ModelQuotaReachedError] == 47
    assert exit_code_for(quota) == 47
    assert quota.charged == "no"
    assert quota.next_action == "wait"
    with_model = quota.with_model("nano3")
    assert "nano3" in with_model.remediation_hint

    denied = ModelAccessDeniedError("model unavailable")
    assert denied.charged == "no"
    assert exit_code_for(denied) == 11

    prov = ProviderCreditsError("insufficient provider credits")
    assert prov.problem_type == "https://gflow-cli.dev/errors/provider-credits"


def test_classify_failover_model_quota_and_access_denied() -> None:
    settings = PlusSettings()
    quota_outcome = ExecutionOutcome(
        status="failed",
        profile="p1",
        charged="no",
        error_type=ModelQuotaReachedError.problem_type,
        error_detail="PER_MODEL_DAILY_QUOTA_REACHED",
    )
    decision_q = classify_failover(quota_outcome, settings)
    assert decision_q.retry_other_profile is True
    assert decision_q.cooldown_s == settings.rate_limit_cooldown_s
    assert decision_q.cooldown_reason == "model_quota_reached"

    denied_outcome = ExecutionOutcome(
        status="failed",
        profile="p1",
        charged="no",
        error_type=ModelAccessDeniedError.problem_type,
        error_detail="MODEL_ACCESS_DENIED",
    )
    decision_d = classify_failover(denied_outcome, settings)
    assert decision_d.retry_other_profile is True
    assert decision_d.cooldown_s == 0.0
    assert decision_d.cooldown_reason is None


def test_ogiz0b_reply_images_uses_full_size_media_url() -> None:
    from tests.api.transports.test_migrated_images import URL, image_payload

    payload_text = json.dumps(image_payload()).replace(URL, "https://flow.google.com/asb/abc")
    frame = json.dumps([["wrb.fr", "ogiZ0b", payload_text, None, None, None, "generic"]])
    text = f")]}}'\n{frame}"
    req = GenerateImageRequest(prompt="test", aspect=Aspect.SQUARE)
    images = ogiz0b_reply_images(text, req)
    assert len(images) == 1
    assert images[0].fife_url == "https://flow.google.com/asb/abc=s0"


def test_submit_watch_close_before_click_and_bokto_get() -> None:
    listeners: dict[str, list[Any]] = {}

    class FakePage:
        def on(self, event: str, fn: Any) -> None:
            listeners.setdefault(event, []).append(fn)

        def remove_listener(self, event: str, fn: Any) -> None:
            listeners.get(event, []).remove(fn)

    page = FakePage()

    # Case 1: stray batch submit (non-bOKtO) refuses click.
    watch = SubmitWatch(page)
    watch._listening = True
    page.on("request", watch._on_request)
    watch._on_request(
        SimpleNamespace(
            url=f"https://flow.google.com/batchexecute?rpcids={IMAGE_SUBMIT_RPC}",
            method="POST",
            post_data="",
        )
    )
    with pytest.raises(UiSelectorDriftError) as exc_info:
        watch.close_before_click(direct_command=False)
    assert exc_info.value.charged == "maybe"

    # Case 2: bOKtO GET on classic WebChannel is ignored for direct_command refusal.
    watch2 = SubmitWatch(page)
    watch2._listening = True
    page.on("request", watch2._on_request)
    watch2._on_request(
        SimpleNamespace(
            url=f"https://flow.google.com/{DIRECT_COMMAND_CHANNEL_FRAGMENT}?x=1",
            method="GET",
            post_data="",
        )
    )
    assert watch2.seen() is True
    assert watch2.agent_sent() is False
    watch2.close_before_click(direct_command=True)

    # Case 3: bOKtO over batchexecute marks seen but does not refuse Create click.
    watch3 = SubmitWatch(page)
    watch3._listening = True
    page.on("request", watch3._on_request)
    watch3._on_request(
        SimpleNamespace(
            url=f"https://flow.google.com/batchexecute?rpcids={DIRECT_COMMAND_SUBMIT_RPC}",
            method="POST",
            post_data="",
        )
    )
    assert watch3.seen() is True
    watch3.close_before_click(direct_command=False)


def test_body_without_prompt_and_selectors() -> None:
    assert "hello" not in body_without_prompt('prefix "hello" suffix', "hello")
    assert body_without_prompt("unchanged", None) == "unchanged"
    assert "left_panel_open" in SIDENAV_EXPAND
    assert "," in ADD_TRIGGER_ANY


def test_nzlxg_zero_balance_frame() -> None:
    info = CreditsInfo.from_nzlxg([None, None, 0, 100, "x", None, []])
    assert info.credits == 0
    with pytest.raises(ValueError, match="unexpected nzlxg"):
        CreditsInfo.from_nzlxg([None])


def test_saved_images_warnings_flags_tiny_file(tmp_path: Path) -> None:
    img_path = tmp_path / "tiny.png"
    img_path.write_bytes(_minimal_png(512, 512))
    req = GenerateImageRequest(prompt="test", aspect=Aspect.SQUARE)
    img = GeneratedImage(
        media_name="11111111-1111-4111-8111-111111111111",
        workflow_id="22222222-2222-4222-8222-222222222222",
        seed=1,
        prompt="test",
        model_name_type=None,
        aspect_ratio="IMAGE_ASPECT_RATIO_SQUARE",
        fife_url="https://lh3.googleusercontent.com/x=s0",
        dimensions=(512, 512),
    )
    warnings = saved_images_warnings(req, [img], [img_path])
    assert any(w.get("type") == "tiny_file" for w in warnings)


def test_cjk_caption_glyph_detection() -> None:
    assert _needs_glyph("中") is True
    assert _needs_glyph("A") is True
    assert _needs_glyph("\u200b") is False
    assert _needs_glyph(" ") is False


def test_winsec_harden_files_once_skips_repeat_icacls(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "state.db"
    target.write_bytes(b"sqlite")
    calls = 0

    def fake_apply(path: str, sid: str) -> bool:
        nonlocal calls
        calls += 1
        return True

    monkeypatch.setattr(winsec.sys, "platform", "win32")
    monkeypatch.setattr(winsec, "_current_user_sid", lambda: "S-1-5-21-test")
    monkeypatch.setattr(winsec, "_apply_file_acl", fake_apply)
    winsec._file_acl_cache.clear()
    try:
        assert winsec.harden_files_once([str(target)]) is True
        assert winsec.harden_files_once([str(target)]) is True
        assert calls == 1
    finally:
        winsec._file_acl_cache.clear()


def test_network_path_guards(tmp_path: Path) -> None:
    assert is_network_path(r"\\server\share\a.png") is True
    assert is_network_path(r"\\?\UNC\server\share\a.png") is True
    assert is_network_path(str(tmp_path / "local.png")) is False
    assert network_input_is_refused(r"\\server\share\a.png", tmp_path) is True
    assert network_input_is_refused(str(tmp_path / "local.png"), tmp_path) is False


def test_8k_upscale_enum_and_size_floors() -> None:
    assert TargetResolution.from_cli("8k") is TargetResolution.RES_8K
    assert TargetResolution.RES_8K.label == "8K"
    assert TargetResolution.RES_4K.label == "4K"
    assert TargetResolution.RES_2K.label == "2K"
    with pytest.raises(ValueError, match="8k"):
        TargetResolution.from_cli("1k")

    assert upscale_failure_outcome("2K") == {"charged": "no", "next_action": "retry"}
    assert upscale_failure_outcome("4K")["charged"] == "maybe"
    assert upscale_failure_outcome("8K")["next_action"] == "reconcile"

    check_upscaled_image_size(_minimal_png(2048, 1024), "2K")
    check_upscaled_image_size(_minimal_png(4096, 2048), "4K")
    check_upscaled_image_size(_minimal_png(7680, 4320), "8K")
    with pytest.raises(WireFormatError) as exc_info:
        check_upscaled_image_size(_minimal_png(2048, 1024), "8K")
    assert exc_info.value.route == IMAGE_UPSCALE_WRONG_SIZE
    assert exc_info.value.charged == "maybe"
    assert exc_info.value.retryable is False


@pytest.mark.asyncio
async def test_gflow_generate_audio_dry_run_and_network_refusal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gflow_cli.config import reset_settings
    from gflow_cli.mcp.audio_tools import gflow_generate_audio

    monkeypatch.setenv("GFLOW_CLI_OUTPUT_DIR", str(tmp_path))
    reset_settings()
    try:
        plan = tmp_path / "plan.toml"
        plan.write_text(
            'out = "sfx"\n\n[[sounds]]\nid = "chime"\nprompt = "soft bell"\nseconds = 2\n'
            'source = "openverse"\n',
            encoding="utf-8",
        )
        res = await gflow_generate_audio(str(plan), dry_run=True)
        assert res["dry_run"] is True
        assert res["expected_cost"] == 0

        bad_plan = tmp_path / "bad.toml"
        bad_plan.write_text(
            r'out = "\\\\server\\share\\sfx"'
            '\n\n[[sounds]]\nid = "chime"\nprompt = "soft bell"\nseconds = 2\n'
            'source = "openverse"\n',
            encoding="utf-8",
        )
        bad_res = await gflow_generate_audio(str(bad_plan), dry_run=True)
        assert bad_res["status"] == "error"
    finally:
        reset_settings()
