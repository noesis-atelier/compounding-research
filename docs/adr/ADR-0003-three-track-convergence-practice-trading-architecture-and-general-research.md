# ADR-0003: Three-Track Convergence Practice Architecture

- **Status:** Accepted
- **Date:** 2026-11-22
- **Extends:** [ADR-0001](ADR-0001-seven-plane-sota-research-convergence-architecture.md)

## Context and Problem Statement

Research convergence applies across quantitatively distinct domains: financial strategy falsification, software/repository architecture governance, and general-purpose scientific or systems research. Mixing trading execution inside a general convergence repo would bloat LOC caps and risk live-endpoint coupling.

## Considered Options

- **Option 1 (Rejected):** Merging trading execution and backtest engines directly into `sota-research-convergence` — breaches the `<= 1,200` LOC budget, duplicates `tier0-quant`, and risks live-broker coupling.
- **Option 2 (Rejected):** Maintaining separate, disconnected verification harnesses per domain — fragments manifest sealing, telemetry, and fail-closed ratchet semantics.
- **Option 3 (Chosen):** Three declarative typed `TrackContract` definitions (`TRADING` delegating execution to `tier0-quant`, `ARCHITECTURE_ADR`, and `GENERAL_RESEARCH`) sharing one ultra-lean governance spine in `sota_convergence.tracks.TRACK_REGISTRY`.

## Decision Outcome

Define three clean, typed `TrackContract` definitions inside `sota_convergence.tracks.TRACK_REGISTRY`:

1. **`TRADING`:** References `tier0-quant` (`<= 2026-10-15` causal PIT wall, `NautilusTrader v2` + `hftbacktest` `1x`/`2x` cost parity, `skfolio` CPCV `MIN_CPCV_SAMPLES = 16`, `ml4t-diagnostic` `DSR`/`PBO`/`MinTRL` at true cumulative `MLflow` trial `N`, `arch` Hansen `SPA`, `statsmodels` HAC, `Decimal` Rule-612 stop bounds) without duplicating trading execution code.
2. **`ARCHITECTURE_ADR`:** Enforces zero-overlap plane bijection, `src/sota_convergence/` `<= 1,200` total LOC (`<= 350` per module), bounded `1..12` sequential MADR 4.0 ADRs, deterministic SHA-256 manifest parity, and `ruff`/`ty`/`ast-grep`/`shellcheck`/`gitleaks`/`zensical`.
3. **`GENERAL_RESEARCH`:** Pairs grounded literature verification (`PaperQA2`/`OpenScholar`), sample-efficient evolutionary search (`SkyDiscover`/`ShinkaEvolve` + `GEPA`), zero-trust `pydantic-monty` / container sandboxes, `Harbor` + `Inspect AI` grading, and `Marimo` workbenches.

### Consequences

- **Positive:** One coherent operational spine serves all three domains while preserving strict domain boundaries and ultra-lean production LOC.
