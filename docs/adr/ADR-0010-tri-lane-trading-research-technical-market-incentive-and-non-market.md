# ADR-0010: Tri-Lane Trading Research — Technical/Microstructure, Market-Incentive & Non-Market Catalyst Convergence

- **Status:** Accepted
- **Date:** 2026-11-30
- **Extends:** [ADR-0006](ADR-0006-trading-research-incentives-and-proper-scoring.md), [ADR-0007](ADR-0007-options-design-volatility-surface-and-greeks.md)
- **Scope:** Track A (`TRADING`), `lane-3-trading-falsification`, feeding `noesis` `ADR-0035` (`tier0.conviction-universe-rank.v1` + 6-gate CPCV/DSR/PBO/SPA/HAC + immutable `risk.py`)

## Context and Problem Statement

While [ADR-0006](ADR-0006-trading-research-incentives-and-proper-scoring.md) establishes pre-registered SHA-256 commitments, monotonic cumulative trial `N` accounting, Triple-Barrier/Meta-Labeling separation, and strictly proper `CRPS`/`Brier` scoring gates, and [ADR-0007](ADR-0007-options-design-volatility-surface-and-greeks.md) establishes arbitrage-free `SSVI`/`eSSVI` volatility surfaces, higher-order Greeks (`Vanna`, `Charm`, `Volga`), and `OPRA.PILLAR` `tcbbo` cost parity, Track A still lacks an explicit **signal taxonomy** separating distinct alpha mechanisms prior to export into `noesis` `ADR-0035` (`tier0.conviction-universe-rank.v1`).

Conflating short-horizon price/microstructure dislocations with structural participant hedging flows or causal fundamental/policy catalysts causes three failure modes: (1) correlated feature crowding across redundant technical variations, (2) silent lookahead leakage from non-PIT filings or unaligned bars, and (3) inability to isolate whether incremental out-of-sample probabilistic calibration (`CRPS`/`Brier`) comes from genuinely orthogonal information or calm-regime beta.

`compounding-research` must codify three orthogonal Track-A research lanes while preserving `+0` Python LOC in `src/sota_convergence/` (`1,197 <= 1,200`), keeping `ADRs <= 12` (`10/12`), enforcing the `<= 2026-10-15` PIT cutoff and `MAC_BROKER_PORTS=0`, and never importing or duplicating `noesis` simulation or broker code.

## Considered Options

- **Option 1 (Rejected):** Pool all technical, flow, and fundamental indicators into an undifferentiated single feature store without lane boundaries or ablation gates — masks lookahead leakage, hides correlated signal crowding, and blurs causal attribution.
- **Option 2 (Rejected):** Build custom backtesting, order-book replay, or EDGAR ingestion runtimes inside `src/sota_convergence/` — breaches the `+0` Python LOC ceiling (`1,197 <= 1,200`) and duplicates `noesis` ownership.
- **Option 3 (Chosen):** Partition Track A into three orthogonal, declaratively governed research lanes (**T1 Technical & Microstructure**, **T2 Market-Incentive & Structural Flows**, **T3 Non-Market / Causal Fundamental & Exogenous Catalysts**) gated by [ADR-0006](ADR-0006-trading-research-incentives-and-proper-scoring.md) proper-scoring ablations (`Brier`/`CRPS` across `T1` vs `T1+T2` vs `T1+T2+T3`), [ADR-0007](ADR-0007-options-design-volatility-surface-and-greeks.md) vol-regime gating, and strict `<= 2026-10-15` PIT export via `scripts/export_conviction_rank.py` into `noesis` `ADR-0035`.

## Decision Outcome

Adopt a **Tri-Lane Track-A Trading Research Architecture** extending [ADR-0006](ADR-0006-trading-research-incentives-and-proper-scoring.md) and [ADR-0007](ADR-0007-options-design-volatility-surface-and-greeks.md), with all simulation, storage, and execution strictly delegated to `noesis` (`MAC_BROKER_PORTS=0`, `<= 2026-10-15`):

1. **Lane T1 — Technical & Microstructure (`topics/trading-technical-microstructure/{topic.toml,README.md}`):**
   - **Causal Bar Alignment:** Construct features exclusively on causally closed `t_ns + 60s` bars (`bar_close_ns >= t_ns + 60_000_000_000`, `<= 2026-10-15`); intrabar lookahead is forbidden.
   - **Feature & Pattern Families:** `ml4t-engineer` technical, momentum, extreme-mover, and climax-reversal features; `stumpy` matrix-profile motifs and discords over z-normalized rolling windows; and `ruptures`/`skchange` structural changepoint detection for regime transitions.
   - **Adverse Selection & Volatility Positioning:** Gate micro-alpha survival using `hftbacktest` L1/L2 `RiskAdverseQueueModel` adverse-selection fill modeling (`1x` and `2x` cost parity inside `noesis`) and `OPRA.PILLAR` volatility-surface / dealer positioning signals governed by [ADR-0007](ADR-0007-options-design-volatility-surface-and-greeks.md) (`svi-py==1.2.0`, `QuantLib==1.44`, `pyvolr==0.1.7`, `databento==0.91.0`).

2. **Lane T2 — Market-Incentive & Structural Flows (`topics/trading-market-incentives/{topic.toml,README.md}`):**
   - **Short-Interest & Borrow Asymmetry:** Model locate scarcity, utilization, and borrow-fee squeeze asymmetry using strictly causal `FINRA T-1` settlement and short-interest vintages (`<= 2026-10-15`).
   - **Mechanical & Institutional Rebalancing Flows:** Capture predictable flow pressure from index rebalances, leveraged-ETF (`2x`/`3x`) mechanical end-of-day hedging/re-leveraging (`(L^2 - L) * AUM * r_day`), and dealer 0DTE/OpEx `Gamma`/`Vanna`/`Charm` hedging incentives ([ADR-0007](ADR-0007-options-design-volatility-surface-and-greeks.md)).
   - **Corporate & Mandate Constraints:** Model corporate buyback blackout windows, earnings and analyst-revision incentive shifts, tax-loss selling and institutional window-dressing seasonality, and forced risk-limit liquidation cascades.

3. **Lane T3 — Non-Market / Causal Fundamental & Exogenous Catalysts (`topics/trading-non-market-catalysts/{topic.toml,README.md}`):**
   - **Strictly PIT SEC EDGAR Filings (`edgartools`):** Enforce `0 < sec_accepted_ns <= as_of_ns <= 2026-10-15T23:59:59.999999999Z` across 8-K material events, 10-K/10-Q fundamentals, Form 4 insider buying/selling incentives, Schedule 13D/13F activist ownership changes, and S-3/ATM dilution or lockup expiries.
   - **ALFRED Vintage Macro & Policy:** Ingest strictly pre-wall ALFRED vintage series (`VIXCLS`, `BAMLH0A0HYM2`, FOMC announcement windows, and Treasury refunding schedules) so revisions never leak backward.
   - **Exogenous Timestamped Catalysts:** Require immutable acceptance/publication timestamps on regulatory, FDA, patent, supply-chain, and government/enterprise contract catalysts prior to joining `scripts/export_conviction_rank.py` -> `noesis` `ADR-0035`.

4. **Cross-Lane Orthogonality, Proper-Scoring Ablation & `noesis` `ADR-0035` Handoff:**
   - **Incremental Proper-Scoring Ablation:** Every multi-lane promotion must demonstrate strictly lower out-of-sample `Brier` and `CRPS` ([ADR-0006](ADR-0006-trading-research-incentives-and-proper-scoring.md), `scoringrules==0.12.0`) across the nested hierarchy `T1` -> `T1+T2` -> `T1+T2+T3`, stratified across calm and ALFRED stress regimes (`VIXCLS >= 30`, `BAMLH0A0HYM2 >= 6`).
   - **Volatility-Regime & Drawdown Gating:** Apply [ADR-0007](ADR-0007-options-design-volatility-surface-and-greeks.md) static no-arbitrage surface validation (calendar monotonicity + Durrleman `g(k) >= 0`) and 2nd-order Greek stress checks so strategies remain strictly inside `noesis`'s immutable `risk.py` (`<= 2.00%` Reg-NMS Rule-612 stop cap and `-1.50%` session-latched drawdown fuse).
   - **Fail-Closed `ADR-0035` Conviction Export & 6-Gate Falsification:** Emit strict `Decimal`-string `ConvictionSignalInput` batches through `scripts/export_conviction_rank.py` (`tier0.conviction-universe-rank.v1`, `MAC_BROKER_PORTS=0`) into `noesis`'s 6-gate CPCV (`MIN_CPCV_SAMPLES = 16`), cumulative-`N` `DSR`/`PBO`/`MinTRL`, Hansen `SPA`, Newey-West HAC, and `experimentation.jsonl` anti-crowding ledger.

### Consequences

- **Positive:** Enforces orthogonal alpha discovery across microstructure (`T1`), forced/incentive flows (`T2`), and PIT fundamental/macro catalysts (`T3`), verifiable offline in `notebooks/trading_tri_lane_research.py` (`marimo check --strict`, `MAC_BROKER_PORTS=0`).
- **Safeguards:** Fail-closed PIT guards (`sec_accepted_ns <= as_of_ns <= 2026-10-15`), `ADR-0006` SHA-256 pre-registration envelopes, `ADR-0007` vol-surface/drawdown gating, and proper-scoring ablation (`Brier`/`CRPS`) prevent lookahead and feature crowding while preserving `+0` Python LOC in `src/sota_convergence/` (`1,197 / 1,200`) and `10 / 12` ADRs.
- **Delegation Boundary:** Zero broker ports (`MAC_BROKER_PORTS=0`), zero duplicated `noesis` execution or broker code, and strict `Decimal`-string `tier0.conviction-universe-rank.v1` handoff.
