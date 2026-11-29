# ADR-0005: Multi-Model Orca Lanes, Host Coexistence & Supply-Chain Gates

- **Status:** Accepted
- **Date:** 2026-11-23
- **Extends:** [ADR-0001](ADR-0001-seven-plane-sota-research-convergence-architecture.md), [ADR-0002](ADR-0002-dual-machine-self-hosted-convergence-platforms-and-airgapped-evolution-sandbox.md)

## Context and Problem Statement

Scaling autonomous research across multiple model vendors (`claude`, `codex`, `opencode`, `antigravity`), running side-by-side with `tier0-quant` on Mac M5 Max and Linux/Noesis, and hardening CI/sandbox security require deterministic lane DAG validation, port-offset coexistence, and supply-chain verification without exceeding bounded repository complexity.

## Considered Options

- **Option 1 (Rejected):** Single-vendor self-reviewing agent loops with non-standard keys stuffed directly into `orca.yaml` — risks author/reviewer collusion and breaks Orca `1.4.280` upstream schema parity.
- **Option 2 (Rejected):** Unpinned GitHub Actions, unparameterized host ports, and manual security spot-checks — causes port collisions with `tier0-quant` and silent supply-chain drift.
- **Option 3 (Chosen):** Minimal upstream-parsed `orca.yaml` paired with validated `convergence-lanes.yaml` DAGs (exact pinned models and locked skills), `CONVERGENCE_PORT_OFFSET` + shared `XERJ :9200` coexistence, and 13-gate `scripts/check.sh` supply-chain enforcement.

## Decision Outcome

Enforce four coupled governance contracts:

1. **Minimal Upstream `orca.yaml` + Dedicated `convergence-lanes.yaml` DAG (`sota_convergence.lanes`):** Keep `orca.yaml` strictly limited to Orca `1.4.280` upstream-parsed lifecycle keys (`setupAgentStartupPolicy`, `scripts.setup`, `scripts.archive`), while enforcing Kahn's acyclic lane and stage DAGs, strict author/reviewer separation (`agent != review_agent`, `models.primary != models.reviewer`), on-disk `UPSTREAM_SKILLS_LOCK.json` + `.agents/skills/*/SKILL.md` SHA-256 parity (`skillevaluator tier1 --no-llm`), active/conditional zero-overlap checks, `TRACK_REGISTRY` handoff gates, and Compose service/port parity in `convergence-lanes.yaml`.
2. **Coexisting Mac & Noesis Hosting:** Require `MAC_BROKER_PORTS=0`, `CONVERGENCE_PORT_OFFSET`, identity-verified shared `XERJ :9200` (`XERJ_EMBED_MODE=neural`, `thenlper/gte-small`) under `--prefix convergence`, PID-verified host stop/start, parameterized loopback bindings in `docker/compose.convergence.yml`, and offline Pydantic/YAML schema + narrowed (`../topics:/workspace/topics:ro`) air-gapped `evolution-sandbox` verification.
3. **Fail-Closed Mandatory-Gate Completeness & P1–P7 Runtime Parity:** Require `evaluate_ratchet`, Dagster assets, and campaign runners to default omitted mandatory gates to `DISCARD_INSUFFICIENT_EVIDENCE` (never fabricating synthetic PASS verdicts), paginate MLflow `search_runs` via `page_token` for honest cumulative trial `N`, and verify real `Polars`/`DuckDB` pre-wall Parquet (`<= 2026-10-15`), `DSPy`/`GEPA`/`Optuna`/`DualMemoryLedger`, and `OpenTelemetry` + `Prometheus` metrics.
4. **Supply-Chain & AST Enforcement:** Gate CI and `scripts/check.sh` (`13` gates) with SHA-pinned GitHub Actions (`harden-runner v2.23.0`), `zizmor --strict-collection --offline .github/workflows/`, `trivy config docker/`, `trivy fs uv.lock`, `syft` CycloneDX SBOM + `osv-scanner` lockfile CVE scanning, `uv run skillevaluator tier1`, `gitleaks dir/git --redact`, `shellcheck`, and `ast-grep` rules banning all `rejected_overlaps`, live broker ports, and `api.alpaca.markets`.

### Consequences

- **Positive:** Guarantees non-colliding dual-host operation, independent multi-model review chains, complete ratchet gate coverage, and verifiable supply-chain security under the strict `<= 1,200` LOC budget.
