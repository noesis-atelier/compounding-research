# ADR-0005: Multi-Model Orca Lanes, Host Coexistence & Supply-Chain Gates

- **Status:** Accepted
- **Date:** 2026-11-23
- **Extends:** [ADR-0001](ADR-0001-seven-plane-sota-research-convergence-architecture.md), [ADR-0002](ADR-0002-dual-machine-self-hosted-convergence-platforms-and-airgapped-evolution-sandbox.md)

## Context

Scaling autonomous research across multiple model vendors (`claude`, `codex`, `opencode`, `antigravity`), running side-by-side with `tier0-quant` on Mac M5 Max and Linux/Noesis, and hardening CI/sandbox security require deterministic lane DAG validation, port-offset coexistence, and supply-chain verification without exceeding bounded repository complexity.

## Decision

Enforce four coupled governance contracts:

1. **Automated Multi-Model `orca.yaml` Lane & DAG Resolution (`sota_convergence.lanes`):** Enforce Kahn's acyclic lane and stage DAGs, strict author/reviewer separation (`agent != review_agent`, `models.primary != models.reviewer`), `UPSTREAM_SKILLS_LOCK.json` parity, active/conditional zero-overlap checks, `TRACK_REGISTRY` handoff gates, and Compose service/port parity.
2. **Coexisting Mac & Noesis Hosting:** Require `MAC_BROKER_PORTS=0`, `CONVERGENCE_PORT_OFFSET`, shared `XERJ :9200` under `--prefix convergence`, PID-verified host stop/start, parameterized loopback bindings in `docker/compose.convergence.yml`, and offline Pydantic/YAML schema + air-gapped `evolution-sandbox` verification.
3. **Mandatory-Gate Completeness & P1–P7 Runtime Parity:** Require `evaluate_ratchet` to verify every gate in `TRACK_REGISTRY[track].mandatory_gates` (reverting with `missing_mandatory_gates` otherwise), backed by real `Polars`/`DuckDB` pre-wall checks (`<= 2026-10-15`), `DSPy`/`GEPA`/`Optuna`/`MLflow`/`DualMemoryLedger`, and `OpenTelemetry` + `Prometheus` metrics.
4. **Supply-Chain & AST Enforcement:** Gate CI and `scripts/check.sh` with SHA-pinned GitHub Actions, `zizmor --offline .github/workflows/`, `trivy config docker/`, `gitleaks`, `shellcheck`, and `ast-grep` rules banning all `rejected_overlaps`, live broker ports, and `api.alpaca.markets`.

## Consequences

- **Positive:** Guarantees non-colliding dual-host operation, independent multi-model review chains, complete ratchet gate coverage, and verifiable supply-chain security under the strict `<= 1,200` LOC budget.
