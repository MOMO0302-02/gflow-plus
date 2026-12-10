<p align="center">
  <a href="README.md">简体中文</a> | <strong>English</strong> ·
  <a href="../../README.md">Home (EN)</a> | <a href="../../README.zh-CN.md">项目主页 (中文)</a>
</p>

# gflow-cli Plus (Multi-Account Fork Guide)

Plus is the multi-account async job pool and production scheduling layer built on top of upstream `gflow-cli`. All Plus code lives under `src/gflow_cli/plus/` and tests under `tests/plus/`, touching only minimal registration hooks in upstream files (`cli.py` for `gflow plus`, `mcp/server.py` for `gflow_plus_*`) so upstream merges remain clean.

## Problems Solved

| Challenge | How Plus Solves It |
|---|---|
| MCP tool calls timing out past 50 s | Non-blocking `gflow_plus_submit_*` tools return `job_id` / `batch_id` within 1 s while work runs in the background; `gflow_plus_wait_jobs` polls up to 35 s per call |
| Manually splitting work across accounts | Default **5-gear automatic speed controller (`G1`–`G5`)** coordinates per-egress concurrency, separate image/video submit & switch pacing, automatic upshifting, and continuous-flow WAF braking |
| Per-account lock collisions & focus stealing | Per-profile lane locks coordinate submits; cold Chrome starts stagger by 2.5 s while warm browsers reuse instantly |
| Taskbar flashing on Windows | Off-screen gflow Chrome windows are hidden from the Windows taskbar while staying headed (real Chrome rendering) |
| Duplicate spending on reruns | Existing non-empty `out_file` is skipped automatically (even when Flow saves `.jpg` for a `.png` path) |
| Jobs stuck in `running` after process restart | Startup + periodic orphan recovery resumes queued/unsubmitted work and marks in-flight paid videos as `indeterminate` (never double-submitting) |

## Credit-Safety Rules

- Automatic cross-account failover **only** runs when `charged == "no"` (rate limit, low balance, profile locked, or pre-submit UI/network issues).
- Any failure once submission has started (`charged` is `"maybe"` or `"yes"`) never retries on another account and records `may_have_spent: true`.
- When Flow returns `PUBLIC_ERROR_UNUSUAL_ACTIVITY` or reCAPTCHA refusal: the offending profile cools down for `600s`, and in default `auto` speed mode the egress applies **5-minute sliding-window two-tier braking** (1st WAF: `0s` egress freeze + downshift so sibling accounts keep flowing; 2nd WAF: `45s` pause; 3rd+: `120s` pause + `G1`).
- Balance refreshes skip busy accounts and acquire the profile lane lock to avoid competing for the browser.

## 5-Gear Automatic Speed Controller (`G1`–`G5`, Enabled by Default)

With `GFLOW_PLUS_SPEED_MODE=auto` (default), each egress IP maintains a SQLite-persisted gear state (`plus_egress_state`) shared across CLI and MCP processes, with independent image vs. video intervals and **no `backoff_multiplier` double-penalty**:

| Gear | Name | Egress Cap | Image Gap / Switch | Video Gap / Switch | Jitter | Video Breather (every 7) | Clean Successes to Upshift |
| :---: | --- | :---: | :---: | :---: | :---: | :---: | :---: |
| **G5** | `turbo` | `4` | `2.0s` / `3.5s` | `10.0s` / `12.0s` | `15%` | `15s` | — (top gear) |
| **G4** | `fast` | `4` | `2.5s` / `5.0s` | `12.0s` / `14.0s` | `20%` | `20s` | `10` → G5 |
| **G3** | `cruise` (initial) | `3` | `3.5s` / `7.0s` | `15.0s` / `15.0s` | `25%` | `25s` | `6` → G4 |
| **G2** | `cautious` | `2` | `6.0s` / `10.0s` | `20.0s` / `22.0s` | `35%` | `35s` | `4` → G3 |
| **G1** | `crawl` | `1` | `10.0s` / `15.0s` | `30.0s` / `35.0s` | `40%` | `45s` | `3` → G2 |

- **Continuous-flow shifting rules**:
  - 1st WAF in 5 min (soft brake): offending profile cools `600s`; egress cooldown is **`0s`** so sibling accounts keep flowing; gear drops (`G5 → G3`, others `-1`).
  - 2nd WAF in 5 min (medium brake): egress pauses `45s`, gear caps at `<= G2`.
  - 3rd+ WAF in 5 min (hard brake): egress pauses `120s`, gear drops to `G1`.
  - HTTP `429`: offending profile cools `180s`; egress cooldown `0s`, soft `-1` gear drop, excluded from the 5-min WAF storm window.
  - Idle warmup: low gears (`G1`/`G2`) with no active cooldown warm back up to `G3` after 5 quiet minutes. In-flight completions never clear an active egress pause or upshift during cooldown.
  - Set `GFLOW_PLUS_SPEED_MODE=manual` anytime to revert to legacy static intervals and `backoff_multiplier`.

## MCP Tools (18 Plus Tools)

| Tool | Purpose | Spends Credits |
|---|---|---|
| `gflow_plus_health` | Per-profile health, credits, cooldowns, recommended lanes, and live egress gear telemetry (`gear`, image/video gaps, `next_upshift_in`, `recent_wafs_5m`); defaults to `refresh=false` (cached, zero browser churn), supports `"stale"`, `true`, and `compact=true` | No |
| `gflow_plus_pool_status` | Cached pool health + active job count + per-egress live gear / concurrency cap & cooldown state, offline; supports `compact=true` | No |
| `gflow_plus_progress` | Read-only indexed SQL progress report (no 500-row cap): filter by `batch_id`, `label` `LIKE`, or `since_hours`; returns full status counts, top failures, 15m/60m per-profile throughput, median duration, ETA, and running phases | No |
| `gflow_plus_list_batches` | Lists recent batches with per-status summary counts via indexed SQL `GROUP BY` (`limit`, `status` filter) | No |
| `gflow_plus_submit_image` | Non-blocking image submit (t2i / i2i); defaults to `9:16`, `nano3` (supports `resolution` `1k`/`2k`, `thinking_level`, up to 14 `ref_paths`, `fail_if_unhealthy`) | 0 credits |
| `gflow_plus_submit_video` | Non-blocking video submit (auto t2v / i2v / r2v); defaults to `9:16`, `omni-1.2-flash`; supports `resolution` (`360p`/`720p`), `reference_videos`, `strip_audio`, `max_credits`, `fail_if_unhealthy` | Yes |
| `gflow_plus_submit_upscale` | Non-blocking image (`2k`/`4k`) or video (`1080p`/`720p`/`270p`/`4k`) upscale routed to owning profile | Video 4k: Yes |
| `gflow_plus_submit_extend` | Non-blocking single-segment video extension routed strictly to owning profile | Yes |
| `gflow_plus_submit_batch` | Submit mixed image/video/upscale/extend batches via `items` or `manifest_path`, with `dry_run=true`, `fail_if_unhealthy`, `job:<label>` chaining, and `depends_on` DAGs | Depends |
| `gflow_plus_wait_jobs` | Poll up to 35 s per call; defaults to lean `include_jobs="active"` (`"failed"`/`"all"`/`"none"`), returns status counts, outputs (`output_paths`, `media_id`, MP4 `duration`), and `pool_warning` | No |
| `gflow_plus_job_status` | Inspect one `job_id`, multiple `job_ids`, a `batch_id`, or recent jobs (`verbose=true` includes full attempt log) | No |
| `gflow_plus_cancel_job` | Atomically cancel queued jobs by `job_id`, `job_ids`, or `batch_id` in one SQL transaction | No |
| `gflow_plus_retry_job` | Retry failed/cancelled jobs by `job_id`, `job_ids`, `label`, or `batch_id` (`superseded_by` prevents double-queuing; refuses `may_have_spent=true` / `indeterminate` unless `force_spent=true`) | Yes |
| `gflow_plus_recover_media` | Recover already-generated images or videos at **0 credits** via `WarmBrowserPool` + profile lane lock; updates `plus_jobs` to `succeeded` when `job_id` is supplied | No |
| `gflow_plus_profile_control` | Manage profiles: `clear_cooldown` (also resets egress gear), `refresh`, `renew`, `exclude`, `include`, atomic `set-active`, `set_proxy`/`clear_proxy`, `set_sticky_project`/`clear_sticky_project` (supports `"*"`), `prune`, `close_browser` | No |
| `gflow_plus_sync_accounts` | Sync logged-in profiles from legacy/other homes, preserve default profile, prune stale state, and refresh balances | No |
| `gflow_plus_list_media` | Search local `gflow.db` across all accounts via SQL filtering (`media_id`, owning profile, project ID, local paths) | No |
| `gflow_plus_hide_taskbar` | Immediately hide off-screen gflow Chrome windows from the Windows taskbar | No |

**Output confinement**: MCP `out_file` / `out_dir` paths must resolve inside `GFLOW_CLI_OUTPUT_DIR` or `GFLOW_CLI_ALLOWED_OUTPUT_DIRS` (`;` or `,` separated allowlist). Out-of-bounds paths reject the entire batch up front. CLI `gflow plus run-batch` is unrestricted.

## CLI Commands

```bash
gflow plus health [--no-refresh] [--renew] [--json]
gflow plus pool status [--json]
gflow plus pool progress [--batch ID | --label LIKE_PATTERN] [--since-hours H] [--json]
gflow plus pool batches [--status STATUS] [--limit N] [--json]
gflow plus pool pick --kind video|image [--json]
gflow plus pool jobs [--batch-id ID] [--status STATUS] [--limit N] [--json]
gflow plus pool retry [--job-id ID] [--batch-id ID] [--label LIKE_PATTERN] [--no-skip-if-exists] [--force-spent] [--profile NAME] [--json]
gflow plus pool profile-control clear_cooldown|refresh|renew|exclude|include|set-active|close_browser|set_proxy|clear_proxy|set_sticky_project|clear_sticky_project|prune [--profile NAME] [--profiles a,b,c] [--proxy URL] [--project-id ID] [--json]
gflow plus media [--kind all|image|video] [--profile NAME] [--query TEXT] [--limit N] [--json]
gflow plus upscale MEDIA_ID [--media-kind image|video] [--scale SCALE] [--json]
gflow plus extend MEDIA_ID PROMPT [--aspect 9:16|16:9] [--max-credits N] [--json]
gflow plus run-batch MANIFEST... [--no-skip-if-exists] [--progress-interval S] [--retries N] [--json]
gflow plus sync [--from-home DIR]... [--overwrite-newer] [--no-prune-state] [--no-refresh] [--renew] [--dry-run] [--json]
gflow plus hide-taskbar [--json]
```

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `GFLOW_PLUS_SPEED_MODE` | `auto` | `auto` (default) enables the 5-gear automatic speed controller (`G1`–`G5`); `manual` restores legacy static intervals & `backoff_multiplier` |
| `GFLOW_PLUS_PROFILES` | empty (all) | Comma-separated allowlist of profile names |
| `GFLOW_PLUS_EXCLUDED_PROFILES` | empty | Comma-separated profile names excluded from scheduling |
| `GFLOW_PLUS_MIN_VIDEO_CREDITS` | `20` | Minimum cached Veo credits required for video routing |
| `GFLOW_PLUS_CREDIT_CACHE_TTL_S` | `600` | Credit cache TTL in seconds (videos deduct locally to cut balance checks) |
| `GFLOW_PLUS_STAGGER_SECONDS` | `2.5` | Minimum delay between cold browser launches across profiles |
| `GFLOW_PLUS_RATE_LIMIT_COOLDOWN_S` | `180` | Per-account cooldown after HTTP 429 / credit exhaustion |
| `GFLOW_PLUS_AUTH_ERROR_COOLDOWN_S` | `1800` | Per-account cooldown after auth expiry |
| `GFLOW_PLUS_TRANSIENT_COOLDOWN_S` | `30` | Per-account cooldown after pre-submit UI/network error |
| `GFLOW_PLUS_WAF_COOLDOWN_S` | `600` | Per-account cooldown after `PUBLIC_ERROR_UNUSUAL_ACTIVITY` / reCAPTCHA |
| `GFLOW_PLUS_PROFILE_PROXIES` | empty (shared IP) | Optional `profile=scheme://host:port,...` map (overridden by `profile-control set_proxy`) |
| `GFLOW_PLUS_MAX_CONCURRENT_PER_EGRESS` | `0` | Hard concurrency cap per egress (`0` = eligible profile count, bounded by gear cap in `auto` mode) |
| `GFLOW_PLUS_ADAPTIVE_CONCURRENCY` | `1` | `1` enables dynamic concurrency (gear cap in `auto`, AIMD in `manual`); `0` disables dynamic cap |
| `GFLOW_PLUS_ADAPTIVE_STEP_UP_AFTER` | `8` | `manual` mode only: clean successes before stepping `current_cap` up by 1 |
| `GFLOW_PLUS_EGRESS_MIN_INTERVAL_S` | `15` | `manual` video/switch interval; setting `0` in `auto` mode disables video pacing |
| `GFLOW_PLUS_IMAGE_EGRESS_MIN_INTERVAL_S` | `4` | `manual` image interval; setting `0` in `auto` mode disables image pacing |
| `GFLOW_PLUS_EGRESS_JITTER_RATIO` | `0.4` | `manual` jitter ratio; setting `0` in `auto` mode disables random jitter |
| `GFLOW_PLUS_EGRESS_BREATHER_EVERY` | `7` | Insert a breather every N videos on an egress (`0` disables) |
| `GFLOW_PLUS_EGRESS_BREATHER_S` | `35` | `manual` breather seconds (`auto` uses gear table `15s`–`45s`; `0` disables) |
| `GFLOW_PLUS_EGRESS_WAF_COOLDOWN_S` | `180` | `manual` egress WAF cooldown; acts as ceiling in `auto` mode (`0` disables egress pauses) |
| `GFLOW_PLUS_STICKY_PROFILE_PER_EGRESS` | `1` | Prefer the last-used healthy profile on an egress when a slot is free |
| `GFLOW_PLUS_STICKY_PROJECT` | `1` | Reuse one Flow project per profile/batch for zero-reupload `job:<label>` chaining |
| `GFLOW_PLUS_STICKY_PROJECT_TTL_S` | `3600` | Sticky project TTL in seconds (`0` = same batch only) |
| `GFLOW_PLUS_STICKY_PROJECT_MAX_USES` | `20` | Rotate sticky project after N completed jobs (`0` disables) |
| `GFLOW_PLUS_MAX_INFLIGHT_VIDEOS_PER_PROFILE` | `2` | Pipelined video renders per profile in dedicated tabs (`1` disables video pipelining) |
| `GFLOW_PLUS_MAX_INFLIGHT_IMAGES_PER_PROFILE` | `2` | Pipelined image renders per profile in dedicated tabs (`1`–`4`), decoupled from video slots so images can piggyback during video render waits while submit clicks stay serialized and egress-paced (`upscale`/`extend` remain exclusive; `1` disables image pipelining, setting both image & video to `1` restores strict single-tab serial mode) |
| `GFLOW_PLUS_MAX_FAILOVER_ATTEMPTS` | `3` | Maximum distinct profile attempts for a `charged == "no"` failure |
| `GFLOW_PLUS_RECOVERY_INTERVAL_S` | `60` | Periodic orphan-recovery interval in seconds (`0` = startup & on-demand only) |
| `GFLOW_PLUS_PRESUBMIT_WATCHDOG_S` | `480` | Stall watchdog before submit (`0` disables; never resubmits post-submit jobs) |
| `GFLOW_PLUS_NO_PROFILE_HOLD_S` | `1800` | Wait window when every candidate profile is unavailable before failing (`0` fails immediately) |
| `GFLOW_PLUS_DEFAULT_WAIT_TIMEOUT_S` | `25` | Default `wait_jobs` timeout in seconds (max `35`) |
| `GFLOW_PLUS_WARM_BROWSER_TTL_S` | `600` | Warm Chrome keepalive per profile (`0` disables warm reuse) |
| `GFLOW_PLUS_HIDE_SYNC_TOOLS` | `1` | Hide legacy blocking sync MCP tools (`gflow_generate_*`, `gflow_upscale_*`); set `0` to restore |
| `GFLOW_CLI_ALLOWED_OUTPUT_DIRS` | empty | Extra allowed MCP output roots (`;` or `,` separated, always including `GFLOW_CLI_OUTPUT_DIR`) |
| `GFLOW_PLUS_STATE_DB_PATH` | `<GFLOW_CLI_HOME>/plus_state.db` | Independent SQLite DB for Plus state (never touches `gflow.db`) |
| `GFLOW_PLUS_HIDE_TASKBAR` | `1` | Hide off-screen gflow Chrome windows from Windows taskbar (`0` disables) |

## State Files

- `<GFLOW_CLI_HOME>/plus_state.db`: jobs, account health/cooldowns, sticky projects, and egress gear/pacing state.
- `<GFLOW_CLI_HOME>/plus_owners/*.lock`: OS file locks held by active gflow processes for safe orphan detection.
