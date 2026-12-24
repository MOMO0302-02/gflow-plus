"""Focused unit tests for upstream v0.121-v0.122 ports and /about failover cooldown."""

from __future__ import annotations

import warnings
from datetime import date
from pathlib import Path

import pytest

from gflow_cli import config
from gflow_cli.api.model_catalog import check_retirement, listed_keys
from gflow_cli.api.video import VideoModel
from gflow_cli.canonical import canonicalize_argv
from gflow_cli.errors import (
    CONTENT_SAFETY_REASONS,
    IMAGE_OUTPUT_IP_FILTER_REASON,
    ConfigurationError,
    ContentPolicyError,
    FlowAppError,
    content_safety_remediation,
)
from gflow_cli.mcp import out_file, setup
from gflow_cli.plus.config import PlusSettings
from gflow_cli.plus.pool.models import ExecutionOutcome
from gflow_cli.plus.pool.scheduler import classify_failover
from gflow_cli.storage import _write_local
from gflow_cli.tools.runtime import _get_clean_name


def test_about_redirect_fails_over_and_cools_down() -> None:
    settings = PlusSettings()
    outcome = ExecutionOutcome(
        status="failed",
        profile="mmdzxy",
        error_type=FlowAppError.problem_type,
        error_detail=(
            "Flow redirected to its public landing page (https://flow.google.com/about) "
            "instead of https://flow.google.com/."
        ),
        charged="no",
    )
    decision = classify_failover(outcome, settings)
    assert decision.retry_other_profile is True
    assert decision.cooldown_s == settings.auth_error_cooldown_s
    assert decision.cooldown_reason == "auth_required"


def test_about_redirect_charged_maybe_never_fails_over() -> None:
    settings = PlusSettings()
    outcome = ExecutionOutcome(
        status="failed",
        profile="mmdzxy",
        error_type=FlowAppError.problem_type,
        error_detail="Flow redirected to its public landing page (https://flow.google.com/about)",
        charged="maybe",
    )
    decision = classify_failover(outcome, settings)
    assert decision.retry_other_profile is False


def test_ip_filter_classified_as_content_policy_and_does_not_fail_over() -> None:
    assert IMAGE_OUTPUT_IP_FILTER_REASON in CONTENT_SAFETY_REASONS
    hint = content_safety_remediation(IMAGE_OUTPUT_IP_FILTER_REASON)
    assert hint is not None and IMAGE_OUTPUT_IP_FILTER_REASON in hint
    decision = classify_failover(
        ExecutionOutcome(
            status="failed",
            profile="acc_a",
            error_type=ContentPolicyError.problem_type,
            error_detail=f"Flow refused the submit: {IMAGE_OUTPUT_IP_FILTER_REASON}",
            charged="no",
        ),
        PlusSettings(),
    )
    assert decision.retry_other_profile is False
    assert decision.cooldown_s == 0.0


def test_remediation_is_canonical_and_remediation_hint_warns() -> None:
    err = ConfigurationError("bad config", remediation="fix it")
    assert err.remediation == "fix it"
    pd = err.to_problem_details()
    assert pd["remediation"] == "fix it"
    assert pd["remediation_hint"] == "fix it"
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", DeprecationWarning)
        assert err.remediation_hint == "fix it"
    assert any(issubclass(w.category, DeprecationWarning) for w in caught)


def test_write_local_is_atomic(tmp_path: Path) -> None:
    target = tmp_path / "nested" / "out.bin"
    _write_local(target, b"hello")
    assert target.read_bytes() == b"hello"
    _write_local(target, b"world")
    assert target.read_bytes() == b"world"
    assert list(target.parent.glob(".gflow-write-*.tmp")) == []


def test_check_retirement_refuses_retired_video_models() -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        check_retirement(VideoModel.OMNI_FLASH, today=date(2026, 12, 24))
    assert exc_info.value.charged == "no"
    assert "omni-1.2-flash" in exc_info.value.remediation
    assert listed_keys(
        [["veo_3_1_lite", ["label"]], "macaron_cookie"],
        frozenset({"veo_3_1_lite", "macaron_cookie"}),
    ) == frozenset({"macaron_cookie"})


def test_watch_clean_name_is_hashed_and_safe() -> None:
    a = _get_clean_name("NUL.mp4")
    b = _get_clean_name("https://example.com/reel/abc123/")
    assert a != b
    assert "-" in a and not a.upper().startswith("NUL.")
    assert b.endswith("abc123")


def test_env_file_override_loads_explicit_dotenv(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env_file = tmp_path / "custom.env"
    env_file.write_text(
        "GFLOW_CLI_DEFAULT_PORT=9999\nGFLOW_CLI_MCP_INPUT_DIRS=\n", encoding="utf-8"
    )
    prev = config.set_env_file(env_file)
    try:
        assert config.explicit_env_file() == env_file
        assert config.validate_explicit_env_file(env_file).startswith("GFLOW_CLI_DEFAULT_PORT=")
    finally:
        config.set_env_file(prev)


def test_checked_input_confines_when_mcp_input_dirs_set(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    allowed = tmp_path / "allowed"
    allowed.mkdir()
    outside = tmp_path / "outside.png"
    outside.write_bytes(b"png")
    inside = allowed / "ok.png"
    inside.write_bytes(b"png")
    monkeypatch.setenv("GFLOW_CLI_OUTPUT_DIR", str(tmp_path / "out"))
    monkeypatch.setenv("GFLOW_CLI_MCP_INPUT_DIRS", str(allowed))
    config.reset_settings()
    try:
        ok_path, refusal = out_file.checked_input(str(inside))
        assert refusal is None and Path(ok_path) == inside.resolve()
        bad_path, bad_refusal = out_file.checked_input(str(outside))
        assert bad_path == "" and bad_refusal is not None and "outside" in bad_refusal
    finally:
        config.reset_settings()


def test_claude_desktop_store_config_discovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store_dir = tmp_path / "Claude-Data" / "Claude_pzs8sxrjxfjjc"
    store_dir.mkdir(parents=True)
    cfg = store_dir / "claude_desktop_config.json"
    cfg.write_text("{}", encoding="utf-8")
    monkeypatch.setenv("LOCALAPPDATA", str(tmp_path))
    monkeypatch.setattr(setup.sys, "platform", "win32")
    assert setup.config_path_for("claude-desktop") == cfg


def test_request_key_canonicalizes_aliases() -> None:
    a = canonicalize_argv(["image", "t2i", "a blue cat"])
    b = canonicalize_argv(["image", "generate", "a blue cat", "--profile", "other"])
    assert a.sha256 == b.sha256
    assert a.path == "image t2i"
