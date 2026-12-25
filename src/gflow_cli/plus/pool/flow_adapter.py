"""Canonical adapter boundary between ``gflow_cli.plus`` and upstream ``gflow_cli`` seams.

Keeping all private or patch-sensitive upstream hooks in one small module makes
upstream syncs auditable and lets ``tests/plus/test_flow_adapter_contract.py``
fail immediately if an upstream signature or error-wording contract changes.
"""

from __future__ import annotations

import inspect
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar, cast

from gflow_cli.config import Settings, get_settings
from gflow_cli.errors import MediaUploadRejectedError

if TYPE_CHECKING:
    from gflow_cli.worker.daemon import FlowWorker

_FnT = TypeVar("_FnT", bound=Callable[..., Any])

UPSTREAM_PATCH_BOUNDARY: tuple[str, ...] = (
    "src/gflow_cli/worker/daemon.py",
    "src/gflow_cli/api/transports/_mc_submit_observe.py",
    "src/gflow_cli/api/transports/_mc_error_watch.py",
    "src/gflow_cli/services/credits.py",
    "src/gflow_cli/mcp/server.py",
    "src/gflow_cli/mcp/tools.py",
    "src/gflow_cli/mcp/resources.py",
    "src/gflow_cli/cli.py",
)

_UPLOAD_TIMEOUT_PHRASE = "the request left the page and flow did not answer in time"


def settings_with_proxy(proxy: str | None, *, base: Settings | None = None) -> Settings:
    """Return ``Settings`` cloned with ``proxy`` when it differs from ``browser_proxy``."""
    settings = base if base is not None else get_settings()
    if proxy and proxy != settings.browser_proxy:
        return settings.model_copy(update={"browser_proxy": proxy})
    return settings


def is_valid_flow_id(value: str) -> bool:
    """Validate a Flow project or asset identifier via upstream ``_FLOW_ID_RE``."""
    from gflow_cli._cli_helpers import _FLOW_ID_RE  # pyright: ignore[reportPrivateUsage]

    return _FLOW_ID_RE.fullmatch(value) is not None


def is_unanswered_upload_timeout(error_type: str | None, detail_lower: str) -> bool:
    """True when ``MediaUploadRejectedError`` signals an unanswered ``maseQ`` timeout."""
    return (
        error_type == MediaUploadRejectedError.problem_type
        and "no maseq reply" in detail_lower
        and _UPLOAD_TIMEOUT_PHRASE in detail_lower
    )


def make_provider_dir(profile: str) -> Path:
    """Resolve and ensure the Playwright profile directory for ``profile``."""
    from gflow_cli._cli_helpers import (
        _make_provider_dir,  # pyright: ignore[reportPrivateUsage]
    )

    return _make_provider_dir(profile)


async def inspect_profile_credits(
    profile: str,
    *,
    refresh: bool = False,
    proxy: str | None = None,
) -> dict[str, Any]:
    """Read a profile's balance via upstream ``credits_service.inspect_profile``."""
    from gflow_cli.services import credits as credits_service

    return await credits_service.inspect_profile(profile, refresh=refresh, proxy=proxy)


async def recover_video_clip(
    page: Any,
    *,
    project_id: str,
    media_id: str,
    out_dir: Path,
) -> Any:
    """Download an existing Flow video clip by ``media_id`` without spending credits."""
    from gflow_cli.api.transports.migrated_recover import recover_clip

    return await recover_clip(
        page,
        project_id=project_id,
        media_id=media_id,
        out_dir=out_dir,
    )


async def read_grid_images(page: Any) -> dict[str, str] | None:
    """Read ``{media_id: thumbnail_src}`` from the active Flow project grid."""
    from gflow_cli.api.transports._mc_common import (
        _grid_images,  # pyright: ignore[reportPrivateUsage]
    )

    return await _grid_images(page)


def full_size_image_src(raw_src: str) -> str:
    """Upgrade a Flow grid thumbnail URL to its full-size image URL."""
    from gflow_cli.api.transports import agent_only_composer as agent

    return agent._full_size_src(raw_src)  # pyright: ignore[reportPrivateUsage]


def is_allowed_download_host(url: str) -> bool:
    """Return True only for Google-controlled signed media hosts."""
    from gflow_cli.api.transports.ui_automation import (
        _is_allowed_download_host,  # pyright: ignore[reportPrivateUsage]
    )

    return _is_allowed_download_host(url)


def create_flow_worker(
    *,
    profile_name: str,
    db_path: str,
    client_opener: Callable[..., Any],
    on_submit_done: Callable[[], None] | None = None,
) -> FlowWorker:
    """Construct an upstream ``FlowWorker`` wired to the warm browser pool and submit gate."""
    from gflow_cli.worker.daemon import FlowWorker

    return FlowWorker(
        profile_name=profile_name,
        db_path=db_path,
        client_opener=client_opener,
        on_submit_done=on_submit_done,
    )


def mcp_guarded(fn: _FnT) -> _FnT:
    """Wrap an async MCP tool handler with upstream ``mcp.tools._guarded``."""
    from gflow_cli.mcp import tools as mcp_tools

    return cast("_FnT", mcp_tools._guarded(fn))  # pyright: ignore[reportPrivateUsage]


def mcp_bad_param(title: str, detail: str) -> dict[str, Any]:
    """Return an upstream MCP bad-parameter problem envelope."""
    from gflow_cli.mcp import tools as mcp_tools

    return mcp_tools._bad_param(title, detail)  # pyright: ignore[reportPrivateUsage]


def mcp_resolve_out_file(raw: str, *, local_only: bool = False) -> str | dict[str, Any] | None:
    """Resolve and confine ``out_file`` via upstream ``mcp.tools._resolve_out_file``."""
    from gflow_cli.mcp import tools as mcp_tools

    return mcp_tools._resolve_out_file(raw, local_only=local_only)  # pyright: ignore[reportPrivateUsage]


def mcp_confine_to_output_dir(raw: str) -> Path:
    """Resolve and confine ``out_dir`` via upstream ``mcp.tools._confine_to_output_dir``."""
    from gflow_cli.mcp import tools as mcp_tools

    return mcp_tools._confine_to_output_dir(raw)  # pyright: ignore[reportPrivateUsage]


def _has_params(fn: Any, required: tuple[str, ...]) -> bool:
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return False
    params = sig.parameters
    if any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()):
        return True
    return all(name in params for name in required)


def verify_upstream_seams() -> dict[str, bool]:
    """Verify every upstream hook ``gflow-plus`` relies on still exists with expected kwargs."""
    from gflow_cli import _cli_helpers
    from gflow_cli.api.transports._mc_submit_observe import SubmitObserveMixin
    from gflow_cli.api.transports._mc_upload_frame import UPLOAD_RPC, UploadFrameMixin
    from gflow_cli.api.transports.migrated_recover import recover_clip
    from gflow_cli.mcp import tools as mcp_tools
    from gflow_cli.services import credits as credits_service
    from gflow_cli.worker.daemon import FlowWorker

    upload_fn = getattr(UploadFrameMixin, "_upload_via_toolbar", None)
    upload_src = inspect.getsource(upload_fn).lower() if callable(upload_fn) else ""
    return {
        "flow_worker_seams": _has_params(FlowWorker.__init__, ("client_opener", "on_submit_done")),
        "credits_inspect_seams": _has_params(credits_service.inspect_profile, ("refresh", "proxy")),
        "image_submit_hook": _has_params(
            SubmitObserveMixin.submit_images_and_observe, ("on_submit_done",)
        ),
        "recover_clip_callable": callable(recover_clip),
        "flow_id_regex": hasattr(getattr(_cli_helpers, "_FLOW_ID_RE", None), "fullmatch"),
        "upload_timeout_contract": (
            UPLOAD_RPC.lower() == "maseq" and _UPLOAD_TIMEOUT_PHRASE in upload_src
        ),
        "mcp_tool_helpers": all(
            callable(getattr(mcp_tools, name, None))
            for name in ("_guarded", "_bad_param", "_resolve_out_file", "_confine_to_output_dir")
        ),
    }
