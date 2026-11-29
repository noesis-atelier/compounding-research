# ADR-0007: Arbitrage-Free Options Design, Volatility Surface & Higher-Order Greeks Convergence

- **Status:** Accepted
- **Date:** 2026-11-28
- **Extends:** [ADR-0003](ADR-0003-three-track-convergence-practice-trading-architecture-and-general-research.md), [ADR-0006](ADR-0006-trading-research-incentives-and-proper-scoring.md)
- **Scope:** Track A (`TRADING`) Options Design, Implied Volatility Surfaces & Higher-Order Greeks (`P4`/`P7`, execution & storage delegated to `tier0-quant` / `Noesis`)

## Context and Problem Statement

`tier0-quant` owns the production 6-gate equity falsification spine and keeps `QuantLib` and `databento-python` cold on Disk-Z `L11–L15` Tier C, yet currently has zero active options/volatility-surface specifications, zero static no-arbitrage surface validation gates, and zero higher-order Greek risk budgets. Naive options research frequently produces phantom alpha via mid-price multi-leg fill assumptions, calendar/butterfly arbitrage in interpolated IV grids, unhedged second-order cross-Greek convexity (`Vanna`, `Charm`, `Volga`), and ignored expiration pin or American early-assignment risk.

To converge options research cleanly without bloating `src/sota_convergence/` (`+0` Python LOC) or duplicating `tier0-quant`'s execution engine, `sota-research-convergence` codifies the authoritative options mathematical architecture and conditional upstream stack here.

## Considered Options

- **Option 1 (Rejected):** Mid-price Black-Scholes valuation using abandoned `py-vollib-vectorized==0.1.1` and unconstrained spline IV interpolation — introduces calendar/butterfly arbitrage, stale Numba/Python 3.10 lock-in, and phantom multi-leg alpha.
- **Option 2 (Rejected):** Duplicating options simulation engines and OPRA datasets inside `sota-research-convergence` — violates `+0` `src/sota_convergence/` LOC and `tier0-quant` ownership boundaries.
- **Option 3 (Chosen):** Arbitrage-free `svi-py==1.2.0` SSVI/eSSVI + `QuantLib==1.44` + `pyvolr==0.1.7` + `databento==0.91.0` (`OPRA.PILLAR` `tcbbo`/`cmbp-1`/`definition`) delegated strictly to `tier0-quant` / `Noesis` with 1st+2nd-order Greek risk budgets and 2D spot-vol Margin/CVaR stress gates.

## Decision Outcome

Adopt a six-part **Arbitrage-Free Options Design & Greeks Convergence Contract** (paired with `topics/options-volatility-design/` and delegated strictly to `tier0-quant` / `Noesis` for simulation, data storage, and paper execution):

1. **Strict Delegation of Execution & OPRA Market Data Storage (`tier0-quant` / `Noesis`):**
   - All options contract modeling, multi-leg execution, and live-parity replay delegate to `tier0-quant`'s `NautilusTrader v2` (`2.0.0rc9`, `LGPL-3.0-or-later`) native primitives: `OptionContract`, `OptionSpread`, `OptionGreeks`, and local `GreeksCalculator`.
   - Columnar historical storage uses `Polars` + `DuckDB` Parquet lakes inside `tier0-quant` fed via conditional upstream **`databento==0.91.0`** (`databento/databento-python`, `Apache-2.0`, released `2026-11-28`) ingesting consolidated `OPRA.PILLAR` schemas (`tcbbo`, `cmbp-1`, `definition` — superseding deprecated `mbp-1`/`tbbo`), strictly bounded by the `<= 2026-10-15` PIT causal wall and `MAC_BROKER_PORTS=0`.

2. **Arbitrage-Free SSVI / eSSVI Volatility Surface Calibration (`svi-py==1.2.0`, `MIT`):**
   - Parameterize total implied variance `w(k, T) = sigma_imp(k, T)^2 * T` over log-moneyness `k = ln(K / F_T)` and maturity `T` using SSVI and extended SSVI (eSSVI) via conditional upstream **`svi-py==1.2.0`** (`marwinsteiner/pysvi`, `MIT`, `Python >= 3.13`, released `2026-11-15`).
   - Enforce two fail-closed static no-arbitrage invariants on every calibrated surface snapshot prior to signal generation or pricing:
     - **Calendar-spread total-variance monotonicity:** `w(k, T_2) >= w(k, T_1)` for all `k` and `T_2 > T_1` (non-negative forward variance).
     - **Durrleman butterfly condition:** `g(k) = (1 - k * w'(k) / (2 * w(k)))^2 - (w'(k)^2 / 4) * (1 / w(k) + 1/4) + w''(k) / 2 >= 0` across the active strike grid (non-negative risk-neutral density).
   - Any timestamp violating calendar monotonicity or `g(k) < 0` fails closed (`DISCARD_INSUFFICIENT_EVIDENCE` / `REVERT`).

3. **Authoritative Pricing, Local/Stochastic Volatility & Fast Vectorized IV Stack:**
   - **`QuantLib==1.44`** (`lballabio/QuantLib`, `BSD-3-Clause`, released `2026-10-13`, Python 3.13 wheels): canonical engine for Dupire Local Volatility (`BlackVarianceSurface`), Heston stochastic volatility calibration, and Finite-Difference (`FdBlackScholesVanillaEngine` with discrete dividend schedules) American equity/ETF option pricing and early-exercise boundary calculation.
   - **`pyvolr==0.1.7`** (`yipjunkai/pyvolr`, `MIT OR Apache-2.0`, released `2026-07-05`, Rust/Rayon wheels for Python `3.10–3.14`): high-throughput vectorized Black-Scholes / Black-76 implied volatility inversion and analytical Greeks over wide OPRA option chains.
   - **Rough Bergomi (`rBergomi`) Conditional Research Frontier:** Maintained strictly as an offline conditional stochastic-volatility benchmark for short-dated ATM skew scaling (`~ T^(H - 1/2)`); promotion requires strictly superior out-of-sample `CRPS` (`scoringrules==0.12.0` per [ADR-0006](ADR-0006-trading-research-incentives-and-proper-scoring.md)) over calibrated SSVI/Heston after `2x` spread costs.
   - **Explicit Upstream Rejection (`py-vollib-vectorized==0.1.1`):** Permanently refused (`marcdemers/py_vollib_vectorized`, last release `2021-02-28`, stale Numba/Python 3.10 constraint, abandoned upstream). Zero imports or dependencies permitted.

4. **First- and Second-Order Greeks Risk Budgets & 2D Spot-Vol Margin/CVaR Stress:**
   - Every options strategy must declare explicit leg- and portfolio-level risk budgets across both **1st-order Greeks** (`Delta`, `Gamma`, `Vega`, `Theta`) and **2nd-order cross-Greeks** (`Vanna`, `Charm`, `Volga`/`Vomma`).
   - Revalue the portfolio across a deterministic **2D spot-volatility stress grid** (joint spot shocks across `[-15%, +15%]` and parallel + skew implied-volatility shocks) to compute stressed **Margin Utilization** and tail **CVaR**, proving worst-grid loss stays strictly contained within `tier0-quant`'s immutable Z3-verified `-1.50%` session-latched drawdown fuse and `<= 2.00%` Reg-NMS Rule-612 risk perimeter.

5. **Multi-Leg Microstructure Slippage (`1x`/`2x` `tcbbo`), Pin Risk & Early-Assignment Controls:**
   - Evaluate every multi-leg structure (`OptionSpread` verticals, calendars, straddles, iron condors) against consolidated `OPRA.PILLAR` `tcbbo` bid/ask quotes under both `1x` and `2x` full-spread crossing plus per-contract exchange/OCC clearing fee tiers; mid-price fill assumptions are strictly prohibited.
   - Enforce deterministic pre-expiry **pin-risk flattening windows**, **American early-assignment checks** (ex-dividend extrinsic value parity & deep-ITM call/put exercise exposure), and **minimum quote-liquidity / max bid-ask spread filters** so illiquid wings cannot contaminate backtest metrics.

6. **Governance & Isolation Boundaries:**
   - All options datasets remain strictly pre-wall (`<= 2026-10-15`), `MAC_BROKER_PORTS=0` holds unconditionally on Mac, and live real-money broker endpoints remain hard-refused; all Disk-Z Tier-C promotion and Noesis paper-farm deployment remain owned by `tier0-quant`.

### Consequences

- **Positive:** Establishes institutional arbitrage-free volatility surface, second-order Greek, and `tcbbo` microstructure standards while preserving `0` duplicated execution code and `1,197 / 1,200` `src/sota_convergence/` LOC.
- **Safeguards:** Calendar monotonicity, Durrleman `g(k) >= 0`, `1x`/`2x` multi-leg `tcbbo` spread stress, 2D spot-vol Margin/CVaR grids, and pin/assignment gates prevent illusory options backtest returns from reaching `tier0-quant` paper deployment.

## Upstream Provenance & Rejection Matrix

| Role | Package / Version | Upstream Slug | License | Status |
| :--- | :--- | :--- | :--- | :--- |
| Execution & native Greeks | `nautilus_trader` (`2.0.0rc9`) | `nautechsystems/nautilus_trader` | `LGPL-3.0-or-later` | Active (`P4`, `tier0-quant`) |
| OPRA `tcbbo`/`cmbp-1`/`definition` | `databento==0.91.0` | `databento/databento-python` | `Apache-2.0` | Frontier Watch (`P4` / `lane-3`) |
| SSVI / eSSVI no-arbitrage surface | `svi-py==1.2.0` | `marwinsteiner/pysvi` | `MIT` | Frontier Watch (`P4` / `lane-3`) |
| Dupire LV / Heston / FD American | `QuantLib==1.44` | `lballabio/QuantLib` | `BSD-3-Clause` | Frontier Watch (`P4` / `lane-3`) |
| Fast Rust/Rayon BS/IV & Greeks | `pyvolr==0.1.7` | `yipjunkai/pyvolr` | `MIT OR Apache-2.0` | Frontier Watch (`P4` / `lane-3`) |
| Abandoned Numba BS wrapper | `py-vollib-vectorized==0.1.1` | `marcdemers/py_vollib_vectorized` | `MIT` (abandoned `2021-02-28`) | **Explicitly Rejected** |
