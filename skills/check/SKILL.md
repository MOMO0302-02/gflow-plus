---
name: check
version: "2.0"
description: >
  Run all local static gates (scripts/ci/check_all.py), auto-fix ruff if needed, and verify
  unmechanized CLI/MCP semantic parity and tests before committing.
---

# `/gflow:check` — Pre-Commit Quality Gates

## 1. Run all static CI gates
```powershell
$env:PYTHONUTF8 = "1"
.venv\Scripts\python.exe scripts/ci/check_all.py
```
If `ruff check` or `ruff format` fails, fix repo-wide (`src tests` only — never `scripts/`), stage the diff, and re-run `check_all.py`:
```powershell
uv run ruff check --fix src tests
uv run ruff format src tests
```
If `generate_website_docs` or `generate_plugin_skills` reports `DRIFT`, run the generator without `--check` and stage the updated mirror.

## 2. Semantic CLI↔MCP check (when touching a CLI/MCP surface)
`tests/mcp/test_cli_parity.py` enforces leaf and option parity automatically. Manually confirm only what static checks cannot see:
- `src/gflow_cli/mcp/tools.py` queued payload keys match `src/gflow_cli/worker/codec.py` string lookups end to end.
- MCP tool docstrings, `docs/plus/README.md`, `docs/USAGE.md`, `KNOWN_ISSUES.md`, and `skills/gflow-cli/SKILL.md` still tell the truth about changed behavior.

## 3. Tests
```powershell
$env:PYTHONUTF8 = "1"
.venv\Scripts\python.exe -m pytest -q -n 8 --dist worksteal -m "not live and not e2e and not smoke"
```
(Or run `.venv\Scripts\python.exe scripts/ci/check_all.py --with-tests`.)
On Windows, if `--cov=gflow_cli` OOMs locally, run scoped pytest suites without `--cov` and rely on CI `test (3.13)` for the `--fail-under=80` coverage floor. Changes touching a Flow surface still require `tests/e2e/` verification (see [`AGENTS.md`](../../AGENTS.md)).
