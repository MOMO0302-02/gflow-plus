---
name: sonar
version: "1.0"
description: >
  [Deprecated on gflow-plus] Upstream SonarCloud quality gate. Not used in plus/main CI;
  run scripts/ci/check_all.py instead.
---

# `sonar` (Deprecated on `gflow-plus`)

SonarCloud is **not configured** in `gflow-plus` (`.github/workflows/ci.yml` has no SonarCloud job). Use `uv run python scripts/ci/check_all.py` for local static gates (`ruff`, `pyright`, `check_size`, `check_comments`).

Legacy memory index: [[sonarcloud-hotspot-review-workflow]], [[sonarcloud-new-code-gotchas]], [[sonarcloud-pr-issues-scope-s7497]], [[sonarcloud-setup]].
