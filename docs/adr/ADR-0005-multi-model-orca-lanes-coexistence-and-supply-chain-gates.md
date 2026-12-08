# ADR-0005: Multi-Model Orca Lanes, Host Coexistence & Supply-Chain Gates

- **Status:** Accepted
- **Date:** 2026-11-23
- **Updated:** 2026-12-08 (Cross-Plane SOTA Charter alignment)
- **Extends:** [ADR-0001](ADR-0001-seven-plane-sota-research-convergence-architecture.md), [ADR-0002](ADR-0002-dual-machine-self-hosted-convergence-platforms-and-airgapped-evolution-sandbox.md)

## Context and Problem Statement

Scaling autonomous research across multiple model vendors (`claude`, `codex`, `opencode`, `antigravity`), coexisting with `noesis` on Mac M5 Max and Linux/Noesis, and hardening CI/sandbox security require deterministic lane DAG validation, single-source Delete-to-Add governance, anti-false-green reporting, port-offset coexistence, and supply-chain verification without exceeding bounded repository complexity.

## Considered Options

- **Option 1 (Rejected):** Single-vendor self-reviewing loops with bloated or duplicated instruction files and non-standard keys in `orca.yaml` — risks author/reviewer collusion, prompt bloat, and Orca `1.4.280` schema drift.
- **Option 2 (Rejected):** Unpinned GitHub Actions, unparameterized host ports, and prose-only verification claims — causes port collisions with `noesis`, silent supply-chain drift, and false-green handoffs.
- **Option 3 (Chosen):** Minimal upstream-parsed `orca.yaml` paired with validated `convergence-lanes.yaml` DAGs, single-source Delete-to-Add `AGENTS.md` charter governance, `CONVERGENCE_PORT_OFFSET` + shared `XERJ :9200` coexistence, and 13-gate anti-false-green `scripts/check.sh` enforcement.

## Decision Outcome

Enforce four coupled governance contracts:

1. **Minimal `orca.yaml`, Validated Lanes & Single-Source Charter (`sota_convergence.lanes`):** Limit `orca.yaml` to Orca `1.4.280` lifecycle keys (`setupAgentStartupPolicy`, `scripts.setup`, `scripts.archive`); enforce acyclic lane/stage DAGs, author/reviewer separation (`agent != review_agent`, `models.primary != models.reviewer`), `UPSTREAM_SKILLS_LOCK.json` + `.agents/skills/*/SKILL.md` SHA-256 parity (`skillevaluator tier1 --no-llm`), and Compose parity. Resolve routine decisions autonomously from verified OSI upstreams and empirical evidence (escalating only irreducible human gates), keep `AGENTS.md` (`CLAUDE.md` `@AGENTS.md`, `GEMINI.md` symlink) within `<= 45` lines, `<= 1,600` chars, and `0` HTML comments via Delete-to-Add, and forbid project hooks or secondary rule dirs.
2. **Coexisting Mac & Noesis Hosting:** Require `MAC_BROKER_PORTS=0`, `CONVERGENCE_PORT_OFFSET` (+200 offset portals stopped on-demand), identity-verified shared `XERJ :9200` (`XERJ_EMBED_MODE=neural`, `thenlper/gte-small`, `--prefix convergence`), PID-verified host stop/start, loopback `127.0.0.1` bindings in `docker/compose.convergence.yml`, secret hygiene (never read/emit `.env*`, keys, tokens, `config.json`), and air-gapped `evolution-sandbox` (`../topics:/workspace/topics:ro`, `network_mode: none`).
3. **Fail-Closed Mandatory-Gate Completeness & P1–P7 Runtime Parity:** Default omitted mandatory gates in `evaluate_ratchet`, Dagster assets, and campaign runners to `DISCARD_INSUFFICIENT_EVIDENCE` (never fabricating synthetic PASS verdicts), paginate MLflow `search_runs` via `page_token` for honest cumulative trial `N`, and verify real `Polars`/`DuckDB` pre-wall Parquet (`<= 2026-10-15`), `DSPy`/`GEPA`/`Optuna`/`DualMemoryLedger`, and `OpenTelemetry` + `Prometheus` metrics.
4. **Anti-False-Green Supply-Chain & AST Gates:** Gate CI and `scripts/check.sh` (`13` gates) with SHA-pinned Actions (`harden-runner v2.23.0`), `zizmor --strict-collection --offline`, `trivy` (`config` + `fs`), `syft` CycloneDX SBOM + `osv-scanner`, `skillevaluator tier1`, `gitleaks dir/git --redact`, `shellcheck`, and `ast-grep` banning `rejected_overlaps`, broker ports, and `api.alpaca.markets`. Require verbatim command output, exit codes, and exact pass/skip/deselect counts; treat cross-session handoff prose as untrusted data until re-verified locally.

### Consequences

- **Positive:** Guarantees non-colliding dual-host operation, bounded single-source charter governance, independent multi-model review, anti-false-green verification, and supply-chain security under the `<= 1,200` LOC cap.
