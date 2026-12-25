---
name: comment-hygiene
version: "1.0"
description: >
  Triage comments and dead suppressions in src/gflow_cli/plus/, then tighten
  scripts/ci/comment_baseline.json with check_comments.py --update-baseline.
---

# `comment-hygiene`

## Guardrails
- **Scope `src/gflow_cli/plus/` ONLY.** Never bulk-edit upstream `src/gflow_cli/`: 26 transport files have 1,236 SHA-256-pinned comments (`test_*_contract.py`), and editing them breaks cherry-picks.
- **No Goodhart dodging:** never turn `#` comments into orphan body strings (`body-str` fails CI).

## 4-Bucket Triage
1. **Tautology** (banners, code restatements) → delete.
2. **Excuse / Hack** (`reportPrivateUsage`, `type: ignore`, magic ints/sentinels) → fix root cause (public helper, `flow_adapter.py`, enum/sentinel, `sys.platform`), then delete.
3. **Stale / Dead** (`RUF100` unused `# noqa`, old sprint notes) → delete.
4. **Key Design Invariant** (Win32 lock/Explorer, SQLite CAS, billing safety) → keep crisp 1-liner + unit test.

## Workflow
```bash
PYTHONUTF8=1 uv run python scripts/ci/check_comments.py
PYTHONUTF8=1 uv run ruff check --extend-select RUF100 src/gflow_cli/plus
PYTHONUTF8=1 uv run python scripts/ci/check_comments.py --update-baseline
PYTHONUTF8=1 uv run python scripts/ci/check_all.py
```
