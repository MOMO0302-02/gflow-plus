"""Canonical adapter boundary between ``gflow_cli.plus`` and upstream ``gflow_cli`` seams.

Keeping all private or patch-sensitive upstream hooks in one small module makes
upstream syncs auditable and lets ``tests/plus/test_flow_adapter_contract.py``
fail immediately if an upstream signature changes.
"""

from __future__ import annotations

import inspect
from collections.abc import Callable
from pathlib import Path
from typing import Any

from gflow_cli.services import credits as credits_service
from gflow_cli.worker.daemon import FlowWorker

#: Upstream files that carry intentional gflow-plus patches (mirrors
#: ``docs/plus/UPSTREAM_PATCH_BOUNDARY.md``).
UPSTREAM_PATCH_BOUNDARY: tuple[str, ...] = (
    "src/gflow_cli/worker/daemon.py",
    "src/gflow_cli/api/transports/_mc_submit_observe.py",
    "src/gflow_cli/api/transports/_mc_error_watch.py",
    "src/gflow_cli/services/credits.py",
    "src/gflow_cli/mcp/server.py",
    "src/gflow_cli/cli.py",
)


def make_provider_dir(profile: str) -> Path:
    """Resolve and ensure the Playwright profile directory for ``profile``."""
    from gflow_cli._cli_helpers import (  # noqa: PLC0415 - lazy to avoid CLI import cycle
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
    return await credits_service.inspect_profile(profile, refresh=refresh, proxy=proxy)


async def recover_video_clip(
    page: Any,
    *,
    project_id: str,
    media_id: str,
    out_dir: Path,
) -> Any:
    """Download an existing Flow video clip by ``media_id`` without spending credits."""
    from gflow_cli.api.transports.migrated_recover import recover_clip  # noqa: PLC0415

    return await recover_clip(
        page,
        project_id=project_id,
        media_id=media_id,
        out_dir=out_dir,
    )


async def read_grid_images(page: Any) -> dict[str, str] | None:
    """Read ``{media_id: thumbnail_src}`` from the active Flow project grid."""
    from gflow_cli.api.transports._mc_common import (  # noqa: PLC0415
        _grid_images,  # pyright: ignore[reportPrivateUsage]
    )

    return await _grid_images(page)


def full_size_image_src(raw_src: str) -> str:
    """Upgrade a Flow grid thumbnail URL to its full-size image URL."""
    from gflow_cli.api.transports import agent_only_composer as agent  # noqa: PLC0415

    return agent._full_size_src(raw_src)  # pyright: ignore[reportPrivateUsage]


def is_allowed_download_host(url: str) -> bool:
    """Return True only for Google-controlled signed media hosts."""
    from gflow_cli.api.transports.ui_automation import (  # noqa: PLC0415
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
    return FlowWorker(
        profile_name=profile_name,
        db_path=db_path,
        client_opener=client_opener,
        on_submit_done=on_submit_done,
    )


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
    from gflow_cli.api.transports._mc_submit_observe import SubmitObserveMixin  # noqa: PLC0415
    from gflow_cli.api.transports.migrated_recover import recover_clip  # noqa: PLC0415

    return {
        "flow_worker_seams": _has_params(FlowWorker.__init__, ("client_opener", "on_submit_done")),
        "credits_inspect_seams": _has_params(credits_service.inspect_profile, ("refresh", "proxy")),
        "image_submit_hook": _has_params(
            SubmitObserveMixin.submit_images_and_observe, ("on_submit_done",)
        ),
        "recover_clip_callable": callable(recover_clip),
    }
