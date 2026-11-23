# ADR-0001: Seven-Plane SOTA Research Convergence Architecture

- **Status:** Accepted
- **Date:** 2026-11-22
- **Scope:** Core convergence architecture (`P1`–`P7`)

## Context

By late 2026, monolithic "AI Scientist" scripts and chat-driven multi-agent loops have repeatedly failed on three fronts: high sample inefficiency on expensive evaluators, context-window drift / repeat dead-end exploration, and reward-hacking when search agents share host permissions with evaluators.

## Decision

Adopt a strictly decoupled **7-Plane Convergence Architecture** codified in `upstream-map.toml`:

1. **`P1` Evolutionary Algorithm & Code Discovery:** `skydiscover`, `shinka-evolve`, and `autoresearch-ratchet`.
2. **`P2` Reflective Textual-Feedback & Policy Optimization:** `dspy` and `gepa`.
3. **`P3` World Model, Literature Grounding & Dual Memory:** `paper-qa`, `openscholar`, `xerj`, and `zensical`.
4. **`P4` Domain-Native Quant & Multi-Topic Discovery:** `nautilus_trader`, `hftbacktest`, `polars`, and `duckdb`.
5. **`P5` State-Based Eval Harnesses & Zero-Trust Sandboxes:** `inspect-ai`, `harbor`, `pydantic-monty`, `microsandbox`, and `openhands`.
6. **`P6` Durable Orchestration, Trial Ledgers & Reactive Portals:** `dagster`, `mlflow`, `optuna`, `marimo`, `prometheus`, `grafana`, and `opentelemetry-sdk`.
7. **`P7` Falsification, Formal & Supply-Chain Security Oracles:** `skfolio`, `ml4t-diagnostic`, `arch`, `statsmodels`, `hypothesis`, `pytest`, `ruff`, `ty`, `ast-grep`, `gitleaks`, and `shellcheck`.

Each winner is assigned disjointly to one plane; overlapping tools (`wandb`, `mlfinlab`, `crewai`, `deepeval`, `rdagent`, `streamlit`, custom web UIs) are explicitly placed in `rejected_overlaps`.

## Consequences

- **Positive:** Every plane can be upgraded independently without coupling search algorithms to verification oracles.
- **Safeguards:** `scripts/convergence_audit.py` and `sota_convergence.manifest.verify_convergence_manifest` fail closed on duplicate winners or rejected imports.
