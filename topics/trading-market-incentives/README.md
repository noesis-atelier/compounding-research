# Lane T2: Market-Incentive & Structural Flows (`trading-market-incentives`)

- **Track:** `TRADING` (delegates execution, options/equity simulation & PIT storage strictly to `noesis`)
- **Correlation / Topic Cluster:** `tri-lane-t2-market-incentives`
- **Owner / Orca Lane:** `lane-1-literature-memory` -> `lane-2-evolution-sandbox` -> `lane-3-trading-falsification` -> `lane-4-architecture-adr-gates`
- **Authoritative ADRs:** `docs/adr/ADR-0010-tri-lane-trading-research-technical-market-incentive-and-non-market.md`, `docs/adr/ADR-0007-options-design-volatility-surface-and-greeks.md`, `docs/adr/ADR-0006-trading-research-incentives-and-proper-scoring.md`
- **Pre-Wall Causal Cutoff:** `<= 2026-10-15` (`FINRA T-1`, `OPRA.PILLAR` `tcbbo`, causal EOD/OpEx calendars)
- **Sandbox Mount:** Readable inside `evolution-sandbox` via `../topics:/workspace/topics:ro` (`network_mode: none`, `read_only: true`)

## 1. Grounded Research Question & Prior Memory Check (`P3`)
- Query `xerj :9200` (`--prefix convergence`) and `artifacts/memory/experimentation.jsonl` for prior `REVERT` fingerprints across crowded short-squeeze factors, dealer-gamma sign errors, or non-PIT rebalance date leaks before testing T2 hypotheses.
- Model seven structural participant-incentive flows:
  1. Short-interest / locate scarcity & borrow-fee squeeze asymmetry (`FINRA T-1` causal lag).
  2. Index rebalance & leveraged-ETF (`2x`/`3x`) mechanical end-of-day hedging flows (`(L^2 - L) * AUM * r_day`).
  3. Dealer 0DTE/OpEx `Gamma`/`Vanna`/`Charm` hedging incentives ([ADR-0007](../../docs/adr/ADR-0007-options-design-volatility-surface-and-greeks.md)).
  4. Corporate buyback blackout windows.
  5. Earnings & sell-side analyst revision incentive drift.
  6. Tax-loss harvesting & institutional window-dressing seasonality.
  7. Forced risk-limit / margin liquidation cascades.

## 2. Mutable Surface vs. Immutable Oracle
- **Mutable Surface (Search Allowed inside `noesis`):**
  - Squeeze asymmetry weights, EOD rebalancing flow scaling, 0DTE/OpEx GEX/Vanna/Charm regime thresholds, blackout/seasonality window parameters (`dataclasses.replace(...)` parameters only).
- **Immutable Oracle (Read-Only to Search):**
  - Pre-registered SHA-256 envelope (`ADR-0006`), `FINRA T-1` causal reporting lag, `<= 2026-10-15` PIT cutoff, and `OPRA.PILLAR` `1x`/`2x` `tcbbo` cost parity.
  - Proper-scoring incremental ablation (`Brier`/`CRPS` on `T1+T2` vs `T1` alone) across calm and ALFRED stress regimes (`VIXCLS >= 30`, `BAMLH0A0HYM2 >= 6`).
  - `noesis` 6-gate spine (`MIN_CPCV_SAMPLES = 16`, cumulative-`N` `DSR`/`PBO`/`MinTRL`, Hansen `SPA`, Newey-West HAC) and immutable `risk.py` (`<= 2.00%` Rule-612 stop, `-1.50%` session drawdown fuse, `MAC_BROKER_PORTS=0`).

## 3. Success Threshold & Promotion Criteria
- **Baseline Score:** Statistically significant `CRPS`/`Brier` improvement of `T1+T2` over `T1` alone after `2x` costs and `FINRA T-1` lag, with zero Rule-612 or `-1.50%` drawdown fuse violations.
- **Handoff:** Validated `Decimal`-string signals feed `scripts/export_conviction_rank.py` (`tier0.conviction-universe-rank.v1`) into `noesis` `ADR-0035`.
