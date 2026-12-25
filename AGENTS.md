# AGENTS.md — gflow-plus

## 仓库与边界
- 独立分支 `plus/main`（`MOMO0302-02/gflow-plus`，源自 `ffroliva/gflow-cli` v0.106.0，不回并上游，不发 PyPI/MCP Registry）。发行包 `gflow-plus`，Python 包保持 `gflow_cli`。`playwright`/`mcp` 上限须实测才能改。
- 推送、打标签、发 Release、改远程设置或花 Veo 积分（`e2e_video` / `GFLOW_CLI_E2E_RUN_VIDEO=1`）须先获用户确认。

## 本机生产环境（开发期禁动）
- venv `D:\Infra\apps\gflow-cli\.venv-plus` | `GFLOW_CLI_HOME=D:\Infra\apps\gflow-cli\home`（3 账号）| `PLAYWRIGHT_BROWSERS_PATH=D:\Infra\apps\gflow-cli\browsers` | `GFLOW_CLI_OUTPUT_DIR=D:\cnshopper`。
- 开发只用本仓库 `.venv`。严禁 `pip install gflow-cli`（PyPI 是原项目）。重装前须在 magpie 关 `gflow-plus`（Windows 锁 `gflow.exe`）并带 `--no-cache`；详见 [`skills/release/SKILL.md`](skills/release/SKILL.md)。

## 工程判断
- **先取证**：断言 Flow 缺失/损坏前先抓实页（[`skills/spike/SKILL.md`](skills/spike/SKILL.md)）；`ProfileLockedError` 表示账号在用，等待或换号，严禁杀 Chrome。只陈述实测域名，保留 `migrated_route()`。HAR/DOM 仅存 gitignored `scripts/dev/_spike_out/` 或 `har-spike/artifacts/`；贴日志前脱敏。
- **选择器语言无关**：`src/gflow_cli/api/transports/` 用结构锚点（ARIA role、图标字形、href、层级），禁翻译文本（AST 门禁 `tests/scripts/test_selector_hygiene.py`）；仅限跨多语不变标记（`2K`/`1080p`/时长数字），未命中须报错退出。
- **E2E**：E2E is required for every behavior change that touches a Flow surface（`live-verify` never runs `pytest -m e2e`）；仅拿不到的外部条件可跳过并写明。
- **契约与文档**：错误用 RFC 9457 Problem Details，退出码 3–45 by default（含 45 `CreditCapExceededError`，见 `src/gflow_cli/errors.py::EXIT_CODE_MAP`）。CLI/MCP 改动同步核对 `worker/codec.py` 队列键与 docstring。Documentation is a first-class deliverable — 改行为同步文档，勿手改生成副本 `website/docs/` 或 `plugins/gflow/skills/`。

## 门禁
- 静态全检：`uv run python scripts/ci/check_all.py`（覆盖 `check_repo_hygiene`、`check_size`、`check_comments`、`uv run python scripts/ci/check_doc_links.py`、`check_website_docs_pii`、`generate_website_docs --check`、`check_council_memory`、`generate_plugin_skills --check`、`ruff check/format src tests`、`pyright src`；`--with-tests` 加跑离线 pytest）。
- Conventional Commits，无 AI 署名；`ruff format` 仅限 `src tests`。

## 索引
[`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) · [`KNOWN_ISSUES.md`](KNOWN_ISSUES.md) · [`docs/REFERENCE_STRATEGIES.md`](docs/REFERENCE_STRATEGIES.md) · [`docs/INDEX.md`](docs/INDEX.md) · [`docs/plus/UPSTREAM_PATCH_BOUNDARY.md`](docs/plus/UPSTREAM_PATCH_BOUNDARY.md) · [`skills/README.md`](skills/README.md) · [`skills/comment-hygiene/SKILL.md`](skills/comment-hygiene/SKILL.md)（原项目 `develop`/PyPI/SonarCloud 步骤均跳过）。
