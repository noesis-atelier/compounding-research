# Arbitrage-Free Options Design, Volatility Surface & Higher-Order Greeks (`options-volatility-design`)

- **Track:** `TRADING` (delegates execution, `NautilusTrader v2` options replay & OPRA storage strictly to `tier0-quant` / `Noesis`)
- **Correlation / Topic Cluster:** `options-vol-surface-greeks`
- **Owner / Orca Lane:** `lane-1-literature-memory` -> `lane-2-evolution-sandbox` -> `lane-3-trading-falsification` -> `lane-4-architecture-adr-gates`
- **Authoritative ADRs:** `docs/adr/ADR-0007-options-design-volatility-surface-and-greeks.md`, `docs/adr/ADR-0006-trading-research-incentives-and-proper-scoring.md`
- **Pre-Wall Causal Cutoff:** `<= 2026-10-15` (`OPRA.PILLAR` consolidated `tcbbo`/`cmbp-1`/`definition` PIT snapshots only)
- **Sandbox Mount:** Readable inside `evolution-sandbox` via `../topics:/workspace/topics:ro` (`network_mode: none`, `read_only: true`)

## 1. Grounded Research Question & Prior Memory Check (`P3`)
- Query `xerj :9200` (`--prefix convergence`) and `artifacts/memory/experimentation.jsonl` for prior `REVERT` fingerprints across vol-surface calibration, multi-leg slippage, or higher-order Greek tail-risk failures before proposing new structures.
- Ground surface parameterization and pricing specifications in Gatheral & Jacquier SSVI/eSSVI static no-arbitrage theory, Dupire Local Vol / Heston / FD American pricing (`QuantLib==1.44`), and strictly proper density scoring (`scoringrules==0.12.0`); zero phantom citations.

## 2. Mutable Surface vs. Immutable Oracle
- **Mutable Surface (Search Allowed inside `tier0-quant`):**
  - Bounded SSVI/eSSVI regularization hyperparameters, strike/expiry selection filters, multi-leg structure selection (`OptionSpread`), and dynamic hedging trigger bands (`dataclasses.replace(...)` parameters only).
- **Immutable Oracle (Read-Only to Search):**
  - `tier0-quant` `NautilusTrader v2` (`OptionContract`, `OptionSpread`, `OptionGreeks`, `GreeksCalculator`) + `Polars`/`DuckDB` `OPRA.PILLAR` (`tcbbo`, `cmbp-1`, `definition` via `databento==0.91.0`, `<= 2026-10-15`).
  - Static no-arbitrage surface validation (`svi-py==1.2.0`): calendar total-variance monotonicity `w(k, T_2) >= w(k, T_1)` and Durrleman butterfly `g(k) >= 0` across all active strikes.
  - Pricing & IV reference engines: `QuantLib==1.44` (`BSD-3-Clause`) for Dupire Local Vol / Heston / FD American early exercise + `pyvolr==0.1.7` (`MIT OR Apache-2.0`) Rust/Rayon BS/IV (`py-vollib-vectorized==0.1.1` explicitly rejected as abandoned; Rough Bergomi `rBergomi` conditional frontier only).
  - 1st+2nd-order Greek risk budgets (`Delta`, `Gamma`, `Vega`, `Theta`, `Vanna`, `Charm`, `Volga`) + 2D spot-vol Margin/CVaR stress grid strictly bounded inside `tier0-quant`'s immutable `-1.50%` session drawdown fuse & `<= 2.00%` Rule-612 stop perimeter.
  - Multi-leg `1x` and `2x` `tcbbo` full-spread crossing slippage, exchange/OCC fees, pin-risk flattening, and American early-assignment controls (`MAC_BROKER_PORTS=0`).

## 3. Success Threshold & Promotion Criteria
- **Baseline Score:** Arbitrage-free calibrated SSVI surface benchmark surviving `2x` `tcbbo` multi-leg costs, `MIN_CPCV_SAMPLES = 16`, cumulative-`N` `DSR`/`PBO`/`MinTRL`, `CRPS` calibration gain, and 2D spot-vol Margin/CVaR stress bounds.
- **Mandatory Gates:** All `TRACK_REGISTRY[ConvergenceTrack.TRADING].mandatory_gates` (`pit_causal_wall_2026_10_15`, `hftbacktest_1x_2x_cost_parity`, `cpcv_min_16_samples`, `dsr_pbo_mintrl_true_trial_n`, `hansen_spa_and_newey_west_hac`, `decimal_rule612_and_drawdown_invariants`, `mac_broker_ports_zero`).
- **Disposition:** Promote declarative methodology/ADR updates into `main` only after passing `bash scripts/check.sh`; Disk-Z Tier-C engine promotion remains owned by `tier0-quant`.
