---
name: pr-council-review
version: "2.4"
description: >
  [Deprecated on gflow-plus] Upstream multi-agent PR review workflow. Use AGENTS.md,
  scripts/ci/check_all.py, and skills/spike/SKILL.md on plus/main instead.
---

# `pr-council-review` (Deprecated on `gflow-plus`)

This upstream multi-agent PR council workflow (CodeRabbit / SonarCloud / `develop` PR ceremony) is retired on `gflow-plus`. For `plus/main` changes, run `uv run python scripts/ci/check_all.py`, verify affected tests, and follow [`AGENTS.md`](../../AGENTS.md).

## Retained invariants

### Material paths (synced with `scripts/ci/check_materiality.py`)
`src/gflow_cli/api/transports/`, `src/gflow_cli/api/client.py`, `src/gflow_cli/api/_flow_`, `src/gflow_cli/api/_sapisidhash.py`, `src/gflow_cli/auth/`, `src/gflow_cli/data/`, `recaptcha`.

### Spike gate
Before asserting live Flow behavior, gather evidence with [`spike`](../spike/SKILL.md). Tag every finding with `evidence: read | ran | spiked`. Only two outcomes are valid: **CONFIRMED** (measured live) or **PLAUSIBLE — unmeasured** (inferred from code).

3. **Consensus rule:** `PLAUSIBLE — unmeasured live-behaviour findings` are never blocking must-fixes without live spike proof.
4. **Deduplicate** overlapping findings before reporting.

## Legacy memory index
`[[agents-md-vs-llms-txt]]`, `[[background-e2e-pytest-pattern]]`, `[[bdd-stubs-mirror-runtime-signatures]]`, `[[content-policy-text-scan-false-positives-on-page-chrome]]`, `[[credit-free-route-abort-verification]]`, `[[data-layer-overview]]`, `[[data-layer-test-pollution-trap]]`, `[[doc-examples-are-untested-fixtures]]`, `[[draft-pr-merge-trap]]`, `[[drive-the-page-dont-replay-the-rpc]]`, `[[e2e-evidence-is-a-contributor-deliverable]]`, `[[exit-code-16-data-store]]`, `[[flow-capabilities-are-cohort-dependent]]`, `[[flow-credits-videos-only]]`, `[[flow-locale-leak-icon-ligatures]]`, `[[flow-recon-must-run-on-denon82-ffroliva-migrated]]`, `[[force-color-breaks-cli-tests]]`, `[[full-test-suite-ooms]]`, `[[git-add-all-sweeps-scratch-files]]`, `[[image-video-mode-switch-symmetry]]`, `[[ligature-carrier-differs-by-host]]`, `[[mcp-is-first-class-across-skill-chain]]`, `[[memory-is-working-dir-keyed]]`, `[[migrated-host-driver-wire-lessons]]`, `[[migrated-refusal-is-a-dom-card-not-a-wire-record]]`, `[[on-started-callback-recorder-safety]]`, `[[playwright-click-no-downstream-event-signature]]`, `[[pr-council-review-stale-tree-reads]]`, `[[pr-hygiene-revert-and-multi-commit]]`, `[[pr-must-verify-on-affected-surface]]`, `[[prose-conflicts-hide-in-disjoint-files]]`, `[[pypi-readme-staleness-fix]]`, `[[pypi-rejected-filename-reusable]]`, `[[readme-hybrid-router-pattern]]`, `[[real-browser-auth-mandatory]]`, `[[release-back-merge-gap-recovery]]`, `[[release-signing]]`, `[[release-spec-plan-memory-consolidation]]`, `[[rest-transports-drop-ui-fields]]`, `[[ruff-format-scope-is-src-tests]]`, `[[stale-test-discovery]]`, `[[structlog-cache-logger-off-for-tests]]`, `[[ui-selector-drift-error-exit-23]]`, `[[verification-ledger-5-layer]]`, `[[video-model-capability-matrix]]`, `[[wheel-build-sanity-gate]]`, `[[windows-dev-quirks]]`, `[[windows-running-launcher-blocks-uv-upgrade]]`.
