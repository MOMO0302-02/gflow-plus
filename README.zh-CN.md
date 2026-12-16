<p align="center">
  <a href="README.md">English</a> | <strong>简体中文</strong> ·
  <a href="docs/plus/README.md">Plus 中文手册</a> | <a href="docs/plus/README.en.md">Plus Guide (EN)</a>
</p>

# gflow-plus (gflow-cli)：面向 Google Flow 的多账号 MCP 服务器与命令行工具（Veo 3.1 / Omni / Nano Banana 3）

> **gflow-plus 是基于开源 [gflow-cli](https://github.com/ffroliva/gflow-cli) 独立维护并深度增强的生产级分支，用于自动化驱动 [Google Flow](https://labs.google/fx/tools/flow)。** 支持在 Claude Code、Claude Desktop、Cursor、Codex、VS Code、Antigravity 或终端中生成 **Veo 3.1 / Omni 视频**与 **Nano Banana 3（原生 1K/2K、最多 14 张参考图、14 种画幅）图片**，消耗你自己 Google 账号的 Flow 积分，并新增**多账号异步任务池、5 档自动挡速度控制（`G1`–`G5`）、自愈任务队列与 18 个非阻塞 `gflow_plus_*` MCP 工具**。可通过 GitHub 直接安装：`uv tool install "gflow-plus @ git+https://github.com/MOMO0302-02/gflow-plus@v1.13.0"`（MIT 协议，支持 macOS、Windows 和 Linux）。

本项目为独立开源工具，与 Google 无官方关联。运行期间会通过真实 Chrome 窗口驱动你自己的已登录 Flow 会话，请遵守 Google 相关服务条款，详见 [DISCLAIMER](DISCLAIMER.md) 与 [ACCOUNT_SAFETY](docs/ACCOUNT_SAFETY.md)。

## gflow-plus 核心增强（v1.13.1）

全部多账号增强位于 `src/gflow_cli/plus/`，专为高频 AI Agent 调用与大批量生产流水线打造（详阅 [Plus 中文手册](docs/plus/README.md) · [English Plus Guide](docs/plus/README.en.md)）：

- **5 档自动变速箱（`G1`–`G5`，默认 `GFLOW_PLUS_SPEED_MODE=auto`）**：按出口 IP 持久化于 SQLite，跨 CLI 与 MCP 共享节奏——每档内图片与视频拥有独立提交/换号间隔（`G3` 标准巡航：图片 `3.5s/7.0s`、视频 `15s/15s`；`G5` 极速满血：图片 `2.0s/3.5s`、视频 `10s/12s`），顺风连胜自动升档；采用**不断流优先的两级 WAF 软/硬刹车**（5 分钟滑窗内第 1 次 WAF 仅冷却出事单号并降档、**全池 0 秒停顿继续流**，第 2 次短停 `45s`，第 3 次及以上停 `120s` 直落 `G1`），低档空闲满 5 分钟自动回暖至 `G3`。
- **多账号异步任务池与 DAG 批处理**：`gflow_plus_submit_*` / `gflow_plus_submit_batch` 1 秒内返回 `job_id` / `batch_id`（避免 MCP 50 秒超时），支持 `manifest_path` 读盘、`dry_run` 预检、`job:<label>` 同项目关键帧 0 二次上传串联、`skip_if_exists` 断点续跑、温热 Chrome 复用、粘性 Flow 项目，以及单号多标签流水线（视频 2 路 + 图片 2 路独立槽位，视频渲染等待期可顺手并行出图，提交点击仍严格串行）。
- **Nano Banana 3 默认生图 + 原生 1K/2K**：`nano3`（`BELUGA_THINKING_MED`）设为默认图片模型，支持原生 `1k`/`2k`、`thinking_level`、最多 **14 张参考图**与全部 **14 种画幅**（`16:9`、`9:16`、`1:1`、`4:3`、`3:4`、`2:3`、`3:2`、`4:5`、`5:4`、`21:9`、`1:4`、`4:1`、`1:8`、`8:1`）。
- **队列自愈与 0 积分安全兜底**：启动与周期孤儿任务自动接管、提交前卡死看门狗、`superseded_by` 重试防双扣、**0 积分已生成媒体找回**（`gflow_plus_recover_media`）、`r2v` 参考视频自动去音轨（`strip_audio=True`）、未知 MCP 参数严格拦截并给出 `"did you mean?"` 提示、多根目录输出白名单（`GFLOW_CLI_ALLOWED_OUTPUT_DIRS`），以及异步出图网格观测与拒信快速失败、积分上限不误冷健康号、视频静默/超时 `Zzl0ze` 列表捞回、已扣费成片下载自动重试、适配 2026-12-15 新版首页与 `/image`/`/video`/`/animate` 直出编辑器、跨号故障切换项目隔离，以及延迟挂载无 `X` 公告/促销/首页引导弹窗页级自动关闭守卫。

## 项目一览

| 维度 | 说明 |
|---|---|
| **形态** | 单一 Python 包（`gflow-plus`），同时提供命令行（`gflow`、`gflow plus`）与 MCP 服务器（`gflow mcp run`、`gflow serve`） |
| **Agent 能力面** | 27 个上游核心 MCP 工具 + **18 个非阻塞 `gflow_plus_*` 多账号任务池工具**（默认隐藏原版 4 个阻塞生成工具防超时），支持 stdio 与 Streamable HTTP |
| **终端能力面** | 70+ 核心命令 + `gflow plus` 池管理命令，具备规范退出码与 `--json` 输出；`gflow --help --json` 可供 Agent 一次读取整棵命令树 |
| **视频模型** | Veo 3.1 Lite / Fast / Quality；Omni Flash 与 Omni 1.2 Flash（最长 15 秒、最多 7 张参考图、支持 `360p`/`720p` 与 `r2v` 去音轨） |
| **图片模型** | **Nano Banana 3**（默认，原生 `1k`/`2k`、14 参考图、14 画幅）、Nano Banana 2.1、Nano Banana Pro（2026-12-22 退役）、Nano Banana 2 Lite、Imagen 4 |
| **多账号与速度** | SQLite 跨进程状态库、可选单账号独立代理、5 档自动挡（`G1`–`G5`）+ 不断流软硬刹车、`gflow_plus_health` / `gflow_plus_progress` 实时观测 |
| **兼容客户端** | Claude Code、Claude Desktop、Cursor、VS Code、Codex、Antigravity、任意 MCP 客户端、Shell 脚本与 CI |
| **费用** | 软件免费开源（MIT）。视频消耗你自己的 Flow 积分；图片 0 积分（计入每日出图额度） |

## 60 秒快速上手

支持 **macOS**（Apple Silicon / Intel）、**Windows** 与 **Linux**（x86_64 / Xvfb）。

```bash
# 1 · 从 GitHub Release 标签安装（推荐使用 uv；也可 pip install）
uv tool install "gflow-plus @ git+https://github.com/MOMO0302-02/gflow-plus@v1.13.0"
uv tool run --from "gflow-plus @ git+https://github.com/MOMO0302-02/gflow-plus@v1.13.0" playwright install chromium

# 可选扩展：'gflow-plus[tts]'（旁白配音）、'gflow-plus[chain]'（视频拼接/字幕）
# 例如：uv tool install "gflow-plus[chain] @ git+https://github.com/MOMO0302-02/gflow-plus@v1.13.0"

# 2 · 登录账号（一次性，打开真实 Chrome 窗口）
# 如需代理（例如 Clash），先设 GFLOW_CLI_BROWSER_PROXY=http://127.0.0.1:7897
gflow auth login --browser chrome
# 多账号可再登录多个 profile：
gflow auth login --profile account2 --browser chrome

# 检查会话与多账号池健康（0 积分消耗）
gflow auth status
gflow plus pool status
gflow models list

# 3 · 开始生成
gflow image t2i "日出时分东京上空的热气球" --model nano3 --resolution 2k
gflow video t2v "阳光穿过森林空地的缓慢电影感推镜" --aspect 16:9
gflow plus run-batch manifest.json --progress-interval 15
```

## 接入 AI 客户端（MCP）

| 客户端 | 接入方式 |
|---|---|
| **Claude Code** | `/plugin marketplace add MOMO0302-02/gflow-plus` 后执行 `/plugin install gflow@gflow-cli` |
| **Claude Desktop** | `gflow mcp setup` |
| **Cursor** | `gflow mcp setup --target cursor` |
| **VS Code** | `gflow mcp setup --target vscode` |
| **Codex / Antigravity / 任意 MCP 客户端** | 注册 stdio 命令 `gflow mcp run`（或 `uvx --from git+https://github.com/MOMO0302-02/gflow-plus@v1.13.0 gflow mcp run`）；HTTP 模式运行 `gflow serve`（`/mcp`） |

> 安全提示：如需只读/禁止消费积分，可注册 `gflow mcp run --no-spend`（不会注册任何花积分的生成工具）。MCP 写文件默认限制在 `GFLOW_CLI_OUTPUT_DIR` 内，需要多项目输出目录时可配置 `GFLOW_CLI_ALLOWED_OUTPUT_DIRS`（`;` 或 `,` 分隔）。

## 支持的 Google Flow 模型

随时可运行 `gflow models list`（本地离线，不访问 Flow）查看完整模型列表、别名与退役日期：

| 类别 | 模型 | 别名 | 规格 / 参考上限 |
|---|---|---|---|
| 视频 | Omni 1.2 Flash | `omni-1.2` | 最长 15 秒、7 张参考图、`360p`/`720p` |
| 视频 | Veo 3.1 Lite | `veo-lite` | 最长 8 秒、3 张参考图 |
| 视频 | Omni Flash (1.1) / Veo 3.1 Fast / Quality | `omni-flash` / `veo-fast` / `veo-quality` | Flow 已于 2026-12-05 退役，建议改用 `omni-1.2` 或 `veo-lite` |
| 图片 | **Nano Banana 3**（默认） | `nano3` / `nb3` | 最多 **14 张参考图**、原生 `1k`/`2k`、`thinking_level`、全 **14 种画幅** |
| 图片 | Nano Banana 2.1 | `nano2` | 最多 10 张参考图、全 14 种画幅 |
| 图片 | Nano Banana Pro | `nano-pro` | 最多 10 张参考图（预计 2026-12-22 退役） |
| 图片 | Nano Banana 2 Lite | `nano2-lite` | 最多 3 张参考图 |

## 积分与账号安全机制

- **精准扣费标记**：所有错误统一携带 `charged: yes | no | maybe` 与 `next_action`；任务池**只对确定未扣费（`charged == "no"`）的失败自动换号重试**，提交后异常标为 `indeterminate`，绝不盲目双扣，并可通过 `gflow_plus_recover_media` 0 积分找回已落到 Flow 的成片。
- **单 IP 5 档自动挡**：无需手调一堆固定间隔，顺畅自动加速、偶发 WAF 不断流降档、连续 WAF 短停消火，也支持随时为各账号绑定独立代理（`gflow_plus_profile_control(action="set_proxy", ...)`）彻底隔离出口。
- **使用数据说明**：本地记录用量统计，详见 [隐私说明](docs/TELEMETRY.md) 与关闭方式。

## 文档导航

| 主题 | 文档 |
|---|---|
| 🚀 **Plus 多账号与 5 档自动挡** | **[Plus 中文手册](docs/plus/README.md)** · **[Plus Guide (EN)](docs/plus/README.en.md)** |
| 📖 **完整英文主文档** | [README.md](README.md) · [文档总索引](docs/INDEX.md) |
| 🎯 **入门与配置** | [User Guide](docs/USER_GUIDE.md) · [Usage](docs/USAGE.md) · [Configuration](docs/CONFIGURATION.md) · [MCP Guide](docs/MCP.md) |
| 🔐 **认证与账号安全** | [Authentication](docs/AUTHENTICATION.md) · [Account Safety](docs/ACCOUNT_SAFETY.md) · [Known Issues](KNOWN_ISSUES.md) |
| 📦 **版本更新记录** | [CHANGELOG.md](CHANGELOG.md)（v1.10.0 起中英双语）· [Roadmap](ROADMAP.md) |

## 开源协议

[MIT License](LICENSE) © 2026 Flavio Oliva (`ffroliva`)，Plus 增强由 [MOMO0302-02/gflow-plus](https://github.com/MOMO0302-02/gflow-plus) 独立维护。本协议仅覆盖代码本身，不代表对 Google Flow 或模型输出的任何授权，请参见 [DISCLAIMER](DISCLAIMER.md)。
