# gflow-plus Upstream Patch Boundary

This document defines the exact boundary between pure `gflow-plus` code and the
small set of upstream `ffroliva/gflow-cli` files carrying local patches.

## Pure `gflow-plus` Paths

Everything under these paths belongs exclusively to `gflow-plus` and never conflicts
with upstream merges:

- `src/gflow_cli/plus/` (multi-account scheduler, warm browser pool, state store,
  gear controller, batch DAG runner, progress/risk metrics, recovery, `flow_adapter.py`)
- `tests/plus/`
- `docs/plus/`
- `scripts/dev/classify_upstream_diff.py`

## Patched Upstream Boundary Files

Keep local changes inside these files as minimal as possible. Every path below is
mirrored in `gflow_cli.plus.pool.flow_adapter.UPSTREAM_PATCH_BOUNDARY` and
`scripts/dev/classify_upstream_diff.py`:

| File | Why it carries a `gflow-plus` patch |
| --- | --- |
| `src/gflow_cli/worker/daemon.py` | Adds `client_opener` (warm browser reuse) and `on_submit_done` (pipelined submit gate release) seams. |
| `src/gflow_cli/api/transports/_mc_submit_observe.py` | Hooks `on_submit_done` and delegates single-image composer error watching to `_mc_error_watch.py`. |
| `src/gflow_cli/api/transports/_mc_error_watch.py` | Clean helper module porting upstream `#2168` agent composer error-row fast-fail while keeping `_mc_submit_observe.py` within size limits. |
| `src/gflow_cli/services/credits.py` | Adds `proxy` forwarding on `inspect_profile`. |
| `src/gflow_cli/mcp/server.py` | Registers `gflow_plus_*` MCP tools and hides legacy sync tools when `GFLOW_PLUS_HIDE_SYNC_TOOLS=1`. |
| `src/gflow_cli/mcp/tools.py` | Routes `gflow_download_media` through `gflow_cli.plus.pool.media_recovery.download_media_via_pool`. |
| `src/gflow_cli/mcp/resources.py` | Imports `PLUS_SPEND_TOOLS` from `gflow_cli.plus.mcp_plus` to classify spend-capable MCP tools. |
| `src/gflow_cli/cli.py` | Mounts the `gflow plus` subcommand group and removes upstream `gflow update`. |

## Classifying Future Upstream Commits

Before cherry-picking from `ffroliva/gflow-cli`, run:

```powershell
python scripts/dev/classify_upstream_diff.py --base HEAD --target upstream/main
```

Buckets:

- `SAFE_CHERRY_PICK` — does not touch the boundary files or missing upstream-only modules.
- `BOUNDARY_CONFLICT` — touches a patched boundary file; inspect carefully and keep `flow_adapter.verify_upstream_seams()` green.
- `SKIP_UPSTREAM_ONLY` — targets modules absent from `gflow-plus`'s fork baseline (e.g. `api_image_generation.py`, `project_title_sync`, `gflow update`).
