<p align="center">
  <strong>简体中文</strong> | <a href="README.en.md">English</a> ·
  <a href="../../README.zh-CN.md">项目主页 (中文)</a> | <a href="../../README.md">Home (EN)</a>
</p>

# gflow-cli Plus（二次开发分支说明）

Plus 是本 fork 在官方 gflow-cli 之上加的多账号能力，代码全部在 `src/gflow_cli/plus/`，
测试在 `tests/plus/`。对官方文件只改了几处接入点（`cli.py` 注册 `gflow plus`，
`mcp/server.py` 注册 `gflow_plus_*` 工具，以及对应的 MCP 对等测试），方便跟进上游。

## 解决什么问题

| 问题 | Plus 的做法 |
|---|---|
| MCP 调用超过 50 秒被客户端掐断 | 提交工具 1 秒内返回 `job_id` / `batch_id`，生成在后台跑；`gflow_plus_wait_jobs` 每次最多等 35 秒 |
| 多个账号要手动分活 | 同一出口默认启用 **5 档自动变速箱（`G1`–`G5`）**：空闲账号按档位并发、图/视提交与换号间隔分离、顺风自动升档、偶发 WAF 软刹车不停摆；调度优先复用粘性账号，忙时并行溢流到其他空闲号 |
| 同账号并发撞锁、窗口抢焦点 | 同一账号内用锁协调提交。浏览器冷启动错开 2.5 秒，复用已打开的浏览器时跳过启动等待 |
| 任务栏不停闪自动化 Chrome 的图标 | Windows 上把屏幕外的 gflow Chrome 窗口从任务栏隐藏（页面照常渲染，不是无头模式） |
| 返工时重复生成、重复扣费 | `out_file` 已存在且非空就跳过（Flow 把 `.png` 改存成 `.jpg` 时也认） |
| 进程重启后任务卡在"运行中" | 新进程自动接手：没开始的、跑到一半的图片重新跑；跑到一半的视频不重跑，标为 `indeterminate`（可能已扣费，需先去 Flow 核对） |

## 扣费安全规则

- 只有**确定没扣费**（`charged == "no"`）的失败才会换账号重试：限流、余额不足、账号被占用、提交前的界面或网络问题。
- 进入提交阶段后的失败（`charged` 为 `maybe` / `yes`）一律停手，不换号重跑，结果里 `may_have_spent: true`。
- Flow 提示“检测到异常活动”（`PUBLIC_ERROR_UNUSUAL_ACTIVITY`）或 reCAPTCHA 拒绝时：出事单号默认冷却 10 分钟（`600s`）；在默认自动挡（`GFLOW_PLUS_SPEED_MODE=auto`）下按 **5 分钟滑动窗口两级刹车**——第 1 次仅降档不停摆（`0s` 出口冻结，其余健康号继续流），第 2 次全出口短停 `45s`，第 3 次及以上停 `120s` 直落 `G1`。已分配但还在等本地提交间隔的任务会重新检查冷却，必要时回到队列。永久排除由 `profile-control exclude` 手动设置。

## 5 档自动变速箱（`G1`–`G5`，默认开启）

默认 `GFLOW_PLUS_SPEED_MODE=auto` 在每个出口 IP 维护一套跨进程持久化于 SQLite 的统一档位表（`plus_egress_state`），图片与视频同档异速，且**不再叠加 `backoff_multiplier` 双重限速**：

| 档位 | 名称 | 同 IP 并发 | 图片提交 / 换号 | 视频提交 / 换号 | 随机抖动 | 视频呼吸停顿（每 7 条） | 升档所需干净成功数 |
| :---: | --- | :---: | :---: | :---: | :---: | :---: | :---: |
| **G5** | `turbo`（极速满血） | `4` | `2.0s` / `3.5s` | `10.0s` / `12.0s` | `15%` | `15s` | —（顶档） |
| **G4** | `fast`（高速主力） | `4` | `2.5s` / `5.0s` | `12.0s` / `14.0s` | `20%` | `20s` | `10` → G5 |
| **G3** | `cruise`（默认起跑） | `3` | `3.5s` / `7.0s` | `15.0s` / `15.0s` | `25%` | `25s` | `6` → G4 |
| **G2** | `cautious`（稳健缓行） | `2` | `6.0s` / `10.0s` | `20.0s` / `22.0s` | `35%` | `35s` | `4` → G3 |
| **G1** | `crawl`（爬行保命） | `1` | `10.0s` / `15.0s` | `30.0s` / `35.0s` | `40%` | `45s` | `3` → G2 |

- **不断流换挡规则**：
  - 5 分钟内第 1 次 WAF：出事号冷却 `600s`，同 IP 其余号 `0s` 停顿继续跑，出口档位降温（`G5 → G3`，其余 `-1`）。
  - 5 分钟内第 2 次 WAF：全出口短停 `45s` 并降至 `<= G2`；第 3 次及以上：停 `120s` 直落 `G1`。
  - HTTP `429`：出事号冷却 `180s`，出口 `0s` 停顿、柔和降 1 档，不计入 5 分钟 WAF 风暴计数。
  - 空闲回暖：低档（`G1`/`G2`）且无活跃冷却时，空闲满 5 分钟自动回暖到 `G3`；在途成功绝不提前清空活跃冷却或在冷却期升档。
  - 设 `GFLOW_PLUS_SPEED_MODE=manual` 可随时切回旧版手动间隔 + `backoff_multiplier` 逻辑。
- 刷新余额时跳过正在出图的账号，读余额期间占住该账号车道，避免和任务抢浏览器。

## MCP 工具

| 工具 | 用途 | 花积分 |
|---|---|---|
| `gflow_plus_health` | 各账号健康、余额、冷却、推荐车道与各出口当前自动挡位（`gear`、图/视间隔、距升档次数、5 分钟 WAF 次数）；默认 `refresh=false` 只读缓存（不驱逐热浏览器），可选 `"stale"` 只刷过期缓存或 `true` 强制刷新，支持 `compact=true` | 否 |
| `gflow_plus_pool_status` | 缓存状态 + 活跃任务数 + 各出口当前自动挡位 / 并发上限与冷却状态，不联网；支持 `compact=true` 精简输出 | 否 |
| `gflow_plus_progress` | 只读 SQL 进度报告（不受 500 条上限限制）：按 `batch_id`、`label` LIKE 模式或 `since_hours` 时间窗口查全量状态计数、Top 失败原因、单号 15/60 分钟吞吐与中位耗时、总 ETA、运行中任务与阶段 | 否 |
| `gflow_plus_list_batches` | 按时间倒序列出最近批次及各状态汇总计数（单条索引 SQL `GROUP BY`，支持 `limit` / `status` 过滤） | 否 |
| `gflow_plus_submit_image` | 提交一张图（有 `ref_paths` 为 i2i，否则 t2i），默认 `9:16`、`nano3`（支持 `resolution` `1k`/`2k`、`thinking_level`、14 张参考图、`fail_if_unhealthy`） | 图片 0 积分 |
| `gflow_plus_submit_video` | 提交一条视频（t2v / i2v / r2v，按输入自动判断），默认 `9:16`、`omni-1.2-flash`；支持 `resolution`（Omni `360p`/`720p`）、`reference_videos`、`strip_audio`、`max_credits`、`fail_if_unhealthy` | 是 |
| `gflow_plus_submit_upscale` | 非阻塞提交图片（2k/4k）或视频（1080p/720p/270p/4k）放大，自动路由到归属账号并复用热浏览器 | 视频 4k 是 |
| `gflow_plus_submit_extend` | 非阻塞提交单段视频续拍，自动路由到归属账号，绝不跨账号重试 | 是 |
| `gflow_plus_submit_batch` | 一次提交多条图片/视频/放大/续拍（支持 `items` 或 `manifest_path` 读盘、`dry_run=true` 预检、`fail_if_unhealthy`、`job:<label>` 批内依赖串联与显式 `depends_on`） | 视内容 |
| `gflow_plus_wait_jobs` | 等任务完成，最多 35 秒一次；默认 `include_jobs="active"` 精简轮询回包（可选 `"failed"`/`"all"`/`"none"`），返回状态计数、每条结果（`output_paths`、`media_id`、账号、MP4 实测 `duration`）与异常池 `pool_warning` | 否 |
| `gflow_plus_job_status` | 单个任务、多个 `job_ids`、整批或最近任务的交付记录（批量/列表默认精简回包，`verbose=true` 返回完整尝试日志） | 否 |
| `gflow_plus_cancel_job` | 原子取消还在排队的单个 `job_id`、多个 `job_ids` 或整批 `batch_id`；已经在跑的停不下来 | 否 |
| `gflow_plus_retry_job` | 重跑单个失败/已取消任务、多个 `job_ids`、按 `label` 过滤或整批失败项（已重试项自动记录 `superseded_by` 防重复双扣，`may_have_spent=true` 或 `indeterminate` 默认拒跑，支持 `skip_if_exists`） | 是 |
| `gflow_plus_recover_media` | 0 积分恢复已生成但未落盘的图片或视频：走账号池热浏览器与车道锁（不撞 `ProfileLockedError`），传 `job_id` 时自动回查并更新 `plus_jobs` 为 `succeeded` | 否 |
| `gflow_plus_profile_control` | 清除冷却与 AIMD 退避、单号刷新余额（`refresh`）、无头续期登录态（`renew`）、临时禁用/恢复账号、原子切换启用账号集合（`set-active` / `set_active`）、绑定/解绑单账号代理（`set_proxy`/`clear_proxy`）、设置/清除粘性项目（`set_sticky_project`、`clear_sticky_project` 支持 `"*"`）、清理未知旧账号（`prune`）、关闭空闲热浏览器 | 否 |
| `gflow_plus_sync_accounts` | 升级或切换 `GFLOW_CLI_HOME` 后同步已登录账号：自动探测系统默认目录或指定备份目录导入缺失账号、延续默认账号、清理 `plus_state.db` 孤儿记录并刷新余额 | 否 |
| `gflow_plus_list_media` | 跨所有账号检索本地 `gflow.db` 里的图片和视频（SQL 层过滤，返回 `media_id`、归属账号、项目 ID 和本地路径） | 否 |
| `gflow_plus_hide_taskbar` | 立即隐藏一次任务栏里的 gflow Chrome | 否 |

推荐给 AI 的用法：`submit_batch` 一次交完 → 反复 `wait_jobs(batch_id=...)` 直到 `done` 为 `true`
→ 按结果里的 `output_paths` 交付。

整批重试时，同次重试的上下游任务会自动重新关联。用返回的新 `job_id` 等待重试结果。

**保存位置限制**：和官方生成工具一样（GHSA-hqfj-4jww-76f2），MCP 传入的 `out_file` / `out_dir`
必须落在 `GFLOW_CLI_OUTPUT_DIR` 或 `GFLOW_CLI_ALLOWED_OUTPUT_DIRS`（用 `;` 或 `,` 分隔的多根目录白名单）
里面，可以写绝对路径，也可以写相对 `GFLOW_CLI_OUTPUT_DIR` 的路径；越界的直接拒绝（批量里有一条越界，
整批都不提交）。命令行 `gflow plus run-batch` 不受此限制。

## 命令行

```bash
gflow plus health [--no-refresh] [--renew] [--json]
gflow plus pool status [--json]
gflow plus pool progress [--batch ID | --label LIKE_PATTERN] [--since-hours H] [--json]
gflow plus pool batches [--status STATUS] [--limit N] [--json]
gflow plus pool pick --kind video|image [--json]
gflow plus pool jobs [--batch-id ID] [--status STATUS] [--limit N] [--json]
gflow plus pool retry [--job-id ID] [--batch-id ID] [--label LIKE_PATTERN] [--no-skip-if-exists] [--force-spent] [--profile NAME] [--json]  # 会花积分
gflow plus pool profile-control clear_cooldown|refresh|renew|exclude|include|set-active|close_browser|set_proxy|clear_proxy|set_sticky_project|clear_sticky_project|prune [--profile NAME] [--profiles a,b,c] [--proxy URL] [--project-id ID] [--json]
gflow plus media [--kind all|image|video] [--profile NAME] [--query TEXT] [--limit N] [--json]
gflow plus upscale MEDIA_ID [--media-kind image|video] [--scale SCALE] [--json]  # 视频 4k 会花积分
gflow plus extend MEDIA_ID PROMPT [--aspect 9:16|16:9] [--max-credits N] [--json]  # 会花积分
gflow plus run-batch MANIFEST... [--no-skip-if-exists] [--progress-interval S] [--retries N] [--json]   # 会花积分
gflow plus sync [--from-home DIR]... [--overwrite-newer] [--no-prune-state] [--no-refresh] [--renew] [--dry-run] [--json]
gflow plus hide-taskbar [--json]
```

`manifest.json` 是一个列表，或 `{"items": [...]}`，每项格式同 `gflow_plus_submit_batch`。

## 设置（环境变量）

| 变量 | 默认 | 说明 |
|---|---|---|
| `GFLOW_PLUS_PROFILES` | 空（全部） | 只调度这些账号，逗号分隔 |
| `GFLOW_PLUS_EXCLUDED_PROFILES` | 空 | 不参与调度的账号 |
| `GFLOW_PLUS_MIN_VIDEO_CREDITS` | `20` | 余额低于此值的账号不接视频 |
| `GFLOW_PLUS_CREDIT_CACHE_TTL_S` | `600` | 余额缓存秒数；视频完成后会在本地预扣估算积分，减少无谓查余额 |
| `GFLOW_PLUS_STAGGER_SECONDS` | `2.5` | 不同账号启动浏览器的最小间隔 |
| `GFLOW_PLUS_RATE_LIMIT_COOLDOWN_S` | `180` | 限流 / 余额不足后的冷却 |
| `GFLOW_PLUS_AUTH_ERROR_COOLDOWN_S` | `1800` | 登录失效后的冷却 |
| `GFLOW_PLUS_TRANSIENT_COOLDOWN_S` | `30` | 提交前界面 / 网络问题后的冷却 |
| `GFLOW_PLUS_WAF_COOLDOWN_S` | `600` | "检测到异常活动"后的单账号冷却 |
| `GFLOW_PLUS_PROFILE_PROXIES` | 空（默认单 IP 共用） | 可选：按账号绑定独立代理（逗号分隔 `profile=scheme://host:port`，不含密码）；也可用 `profile-control set_proxy` 运行时持久化绑定；不配时默认共用本机单 IP |
| `GFLOW_PLUS_MAX_CONCURRENT_PER_EGRESS` | `0` | 同一出口任务的本地并发上限。`0` 表示以上线可用账号数为上限，提交间隔仍生效 |
| `GFLOW_PLUS_SPEED_MODE` | `auto` | 速度控制器模式：`auto`（默认）启用 5 档自动变速箱（`G1`–`G5`，图/视换号间隔分离 + 不断流两级 WAF 刹车）；`manual` 回退旧版固定间隔与 `backoff_multiplier` 逻辑 |
| `GFLOW_PLUS_ADAPTIVE_CONCURRENCY` | `1` | 动态并发开关：`auto` 模式下按当前档位限制并发，`manual` 模式下走旧版 AIMD；设 `0` 恢复静态上限 |
| `GFLOW_PLUS_ADAPTIVE_STEP_UP_AFTER` | `8` | 仅 `manual` 模式：同一出口组无 WAF 连续成功多少次后将自适应并发上限 `current_cap` 加 1 |
| `GFLOW_PLUS_EGRESS_MIN_INTERVAL_S` | `15` | `manual` 模式下的视频提交与跨号切换最小间隔；`auto` 模式下设 `0` 可显式关闭视频节流 |
| `GFLOW_PLUS_IMAGE_EGRESS_MIN_INTERVAL_S` | `4` | `manual` 模式下的图片提交最小间隔；`auto` 模式下设 `0` 可显式关闭图片节流 |
| `GFLOW_PLUS_EGRESS_JITTER_RATIO` | `0.4` | `manual` 模式下的随机抖动比例；`auto` 模式下设 `0` 可关闭随机抖动 |
| `GFLOW_PLUS_EGRESS_BREATHER_EVERY` | `7` | 同一出口组每连续完成 N 条视频插入一次呼吸停顿（`0` 关闭） |
| `GFLOW_PLUS_EGRESS_BREATHER_S` | `35` | `manual` 模式下呼吸停顿基础秒数（`auto` 模式下由档位表 `15s`–`45s` 控制，设 `0` 关闭） |
| `GFLOW_PLUS_EGRESS_WAF_COOLDOWN_S` | `180` | `manual` 模式下触发 WAF 后的出口冷却秒数；`auto` 模式下作为中/硬刹车冷却的上限（设 `0` 彻底禁用出口冷却） |
| `GFLOW_PLUS_STICKY_PROFILE_PER_EGRESS` | `1` | 同一出口优先选择上次使用且有空闲位置的账号 |
| `GFLOW_PLUS_STICKY_PROJECT` | `1` | 未显式指定 `project_id` 时，同批次/同账号自动复用同一个 Flow 项目（免重复建项目与重复上传参考图，`job:<label>` 同项目关键帧 0 二次上传） |
| `GFLOW_PLUS_STICKY_PROJECT_TTL_S` | `3600` | 账号级粘性项目的自动复用有效期秒数（`0` 仅同批复用） |
| `GFLOW_PLUS_STICKY_PROJECT_MAX_USES` | `20` | 单个自动粘性项目完成 N 次任务后自动轮换新项目（避免项目堆积上百资产超出 Flow 首屏 Grid 触发反复重载；`0` 关闭按次轮换） |
| `GFLOW_PLUS_MAX_INFLIGHT_VIDEOS_PER_PROFILE` | `2` | 单账号同时渲染的视频数（独立标签页）。提交步骤串行，收到提交回执后释放提交位置。设为 `1` 关闭视频流水线 |
| `GFLOW_PLUS_MAX_INFLIGHT_IMAGES_PER_PROFILE` | `2` | 单账号同时渲染的图片数（范围 `1`–`4`，独立标签页，与视频槽位解耦——视频渲染期可顺手并行出图；提交点击仍严格串行且受出口节流保护，`upscale`/`extend` 保持独占）。设为 `1` 关闭图片多标签流水线；与视频均设 `1` 可彻底回退单标签串行 |
| `GFLOW_PLUS_MAX_FAILOVER_ATTEMPTS` | `3` | 一个任务最多换几个账号 |
| `GFLOW_PLUS_RECOVERY_INTERVAL_S` | `60` | MCP 服务器启动时立即接管孤儿任务，之后按此间隔周期检查（`0` 只保留启动和按需检查）；`run-batch`/`retry`/`upscale`/`extend` 启动时也会接管并等它们跑完 |
| `GFLOW_PLUS_PRESUBMIT_WATCHDOG_S` | `480` | 提交前阶段（`claimed`，未到 `submit_attempted`）超过此秒数即停止任务、关闭该账号浏览器，记 `presubmit-stall`（charged=no）并按临时错误冷却换号；已提交的任务从不自动重提（`0` 关闭） |
| `GFLOW_PLUS_NO_PROFILE_HOLD_S` | `1800` | 所有候选账号都被停用 / 未登录 / 登录冷却时，排队任务等待账号恢复的最长秒数，超时才报 `no-healthy-profile`（`0` 立即失败） |
| `GFLOW_PLUS_DEFAULT_WAIT_TIMEOUT_S` | `25` | `wait_jobs` 默认等待秒数（上限 35） |
| `GFLOW_PLUS_WARM_BROWSER_TTL_S` | `600` | 单账号空闲热浏览器保活秒数（`0` 关闭复用） |
| `GFLOW_PLUS_HIDE_SYNC_TOOLS` | `1` | 默认隐藏原版 4 个阻塞式生成/放大 MCP 工具，避免 AI 误调超时；设 `0` 恢复显示 |
| `GFLOW_CLI_ALLOWED_OUTPUT_DIRS` | 空 | 可选：额外的 MCP 允许输出根目录白名单（`;` 或 `,` 分隔，始终包含 `GFLOW_CLI_OUTPUT_DIR`） |
| `GFLOW_PLUS_STATE_DB_PATH` | `<GFLOW_CLI_HOME>/plus_state.db` | Plus 自己的状态库，不动官方 `gflow.db` |
| `GFLOW_PLUS_HIDE_TASKBAR` | `1` | `0` 关闭任务栏隐藏 |

## 状态文件

- `<GFLOW_CLI_HOME>/plus_state.db`：任务记录和各账号余额、冷却。
- `<GFLOW_CLI_HOME>/plus_owners/*.lock`：每个运行中的 gflow 进程持有一把内核文件锁，用来判断任务的所属进程是否还活着；进程退出后由下一个进程清理。

## 跟进上游

- `develop` 只跟踪 `upstream/develop`，不放自己的改动；`plus/main` 是 Plus 的开发分支。
- 新能力只加在 `src/gflow_cli/plus/` 和 `tests/plus/`；对官方文件的修复单独提交，便于回推 PR。
