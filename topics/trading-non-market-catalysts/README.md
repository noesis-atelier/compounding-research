# Lane T3: Non-Market / Causal Fundamental & Exogenous Catalysts (`trading-non-market-catalysts`)

- **Track:** `TRADING` (delegates execution, EDGAR lake storage & ranker replay strictly to `noesis`)
- **Correlation / Topic Cluster:** `tri-lane-t3-non-market-catalysts`
- **Owner / Orca Lane:** `lane-1-literature-memory` -> `lane-2-evolution-sandbox` -> `lane-3-trading-falsification` -> `lane-4-architecture-adr-gates`
- **Authoritative ADRs:** `docs/adr/ADR-0010-tri-lane-trading-research-technical-market-incentive-and-non-market.md`, `docs/adr/ADR-0006-trading-research-incentives-and-proper-scoring.md`, `docs/adr/ADR-0007-options-design-volatility-surface-and-greeks.md`
- **Pre-Wall Causal Cutoff:** `<= 2026-10-15` (`0 < sec_accepted_ns <= as_of_ns <= 1792108799999999999`)
- **Sandbox Mount:** Readable inside `evolution-sandbox` via `../topics:/workspace/topics:ro` (`network_mode: none`, `read_only: true`)

## 1. Grounded Research Question & Prior Memory Check (`P3`)
- Query `xerj :9200` (`--prefix convergence`) and `artifacts/memory/experimentation.jsonl` for prior `REVERT` fingerprints across SEC restatement leakage, macro revision lookahead, or dilution-trap failures before adding T3 catalyst signals.
- Enforce strict causal provenance across three non-market pillars:
  1. **SEC EDGAR PIT Filings (`edgartools`):** `8-K` material events, `10-K`/`10-Q` fundamental quality/accruals, `Form 4` insider cluster incentives, `13D`/`13F` activist & institutional ownership shifts, and `S-3`/ATM dilution + lockup expiries, strictly gated by `sec_accepted_ns <= as_of_ns <= 2026-10-15`.
  2. **ALFRED Vintage Macro & Policy:** Vintage point-in-time `VIXCLS`, `BAMLH0A0HYM2`, FOMC decisions, and Treasury quarterly refunding announcements.
  3. **Exogenous Timestamped Catalysts:** Regulatory rulings, FDA PDUFA/clinical milestones, patent grants/PTAB events, supply-chain disruptions, and material contract awards with immutable acceptance/publication UTC nanosecond timestamps.

## 2. Mutable Surface vs. Immutable Oracle
- **Mutable Surface (Search Allowed inside `noesis`):**
  - Filing surprise weights, Form 4 cluster decay windows, S-3/ATM dilution penalty thresholds, macro/policy regime tilts, and exogenous catalyst half-lives (`dataclasses.replace(...)` parameters only).
- **Immutable Oracle (Read-Only to Search):**
  - Fail-closed PIT guard (`0 < sec_accepted_ns <= as_of_ns <= 1792108799999999999`) and `ADR-0006` SHA-256 pre-registration envelope.
  - Proper-scoring incremental ablation (`Brier`/`CRPS` on `T1+T2+T3` vs `T1+T2` and `T1`) across calm and ALFRED stress regimes (`VIXCLS >= 30`, `BAMLH0A0HYM2 >= 6`).
  - `scripts/export_conviction_rank.py` strict `Decimal`-string validation emitting `tier0.conviction-universe-rank.v1` into `noesis` `ADR-0035` (`6-gate CPCV/DSR/PBO/SPA/HAC`, immutable `risk.py`, `MAC_BROKER_PORTS=0`).

## 3. Success Threshold & Promotion Criteria
- **Baseline Score:** Strictly superior out-of-sample `Brier` and `CRPS` (`T1+T2+T3 < T1+T2 < T1`) surviving `2x` transaction costs, zero lookahead violations (`sec_accepted_ns <= as_of_ns`), and `-1.50%` session drawdown fuse compliance.
- **Handoff:** Export top-ranked `Decimal`-string signals exclusively via `MAC_BROKER_PORTS=0 uv run --locked --script scripts/export_conviction_rank.py`.
