# ADR-0001: Seven-Plane SOTA Research Convergence Architecture

- **Status:** Accepted
- **Date:** 2026-11-22
- **Scope:** Core convergence architecture (`P1`–`P7`)

## Context and Problem Statement

By late 2026, monolithic "AI Scientist" scripts and chat-driven multi-agent loops have repeatedly failed on three fronts: high sample inefficiency on expensive evaluators, context-window drift / repeat dead-end exploration, and reward-hacking when search agents share host permissions with evaluators.

## Considered Options

- **Option 1 (Rejected):** Monolithic single-script "AI Scientist" or chat-driven multi-agent loops (`crewai`, `autogen-chat-loop`) sharing host permissions with evaluators — high sample inefficiency, context drift, and reward-hacking.
- **Option 2 (Rejected):** Commercial or overlapping SaaS ML/eval suites (`wandb`, `deepeval`, `mlfinlab`, custom web UIs) — creates tool overlap bloat and proprietary lock-in.
- **Option 3 (Chosen):** Strictly decoupled **7-Plane Convergence Architecture** (`P1`–`P7`) assigning `52/52` disjoint OSI-allowlisted upstream winners in `upstream-map.toml`.

## Decision Outcome

Adopt a strictly decoupled **7-Plane Convergence Architecture** codified in `upstream-map.toml` (`52/52` active disjoint winners):

1. **`P1` Evolutionary Algorithm & Code Discovery (3):** `skydiscover`, `shinka-evolve`, and `autoresearch-ratchet`.
2. **`P2` Reflective Textual-Feedback & Policy Optimization (2):** `dspy` and `gepa`.
3. **`P3` World Model, Literature Grounding & Dual Memory (6):** `paper-qa`, `openscholar`, `xerj`, `zensical`, `codebase-memory-mcp`, and `mcp`.
4. **`P4` Domain-Native Quant & Multi-Topic Discovery (4):** `nautilus_trader`, `hftbacktest`, `polars`, and `duckdb`.
5. **`P5` State-Based Eval Harnesses & Zero-Trust Sandboxes (7):** `inspect-ai`, `harbor`, `pydantic-monty`, `microsandbox`, `openhands`, `promptfoo`, and `skillevaluator`.
6. **`P6` Durable Orchestration, Trial Ledgers & Reactive Portals (11):** `dagster`, `mlflow`, `optuna`, `marimo`, `prometheus`, `prometheus-client`, `grafana`, `opentelemetry-sdk`, `uv`, `orca`, and `pydantic`.
7. **`P7` Falsification, Formal & Supply-Chain Security Oracles (19):** `skfolio`, `ml4t-diagnostic`, `arch`, `statsmodels`, `hypothesis`, `pytest`, `ruff`, `ty`, `ast-grep`, `gitleaks`, `shellcheck`, `doubleml`, `mapie`, `z3`, `crosshair`, `trivy`, `osv-scanner`, `syft`, and `zizmor`.

Each winner is assigned disjointly to one plane; overlapping tools (`wandb`, `mlfinlab`, `crewai`, `deepeval`, `rdagent`, `streamlit`, custom web UIs) are explicitly placed in `rejected_overlaps`.

### Consequences

- **Positive:** Every plane can be upgraded independently without coupling search algorithms to verification oracles.
- **Safeguards:** `scripts/convergence_audit.py` and `sota_convergence.manifest.verify_convergence_manifest` fail closed on duplicate winners or rejected imports.
