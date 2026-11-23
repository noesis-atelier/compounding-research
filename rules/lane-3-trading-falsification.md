---
paths:
  - src/sota_convergence/tracks.py
  - docs/tracks/TRADING_CONVERGENCE.md
---

# Lane 3 Rule: Quantitative Pre-Wall & 6-Gate Falsification Bridge

1. Delegate live/backtest trading execution strictly to read-only `tier0-quant` (`NautilusTrader v2` + Rust `hftbacktest`); never duplicate backtest loops or retail data feeds (`yfinance`, `backtrader`, `vectorbt`).
2. Enforce strict causal PIT cutoff `<= 2026-10-15` (`t_ns + 60s`, FINRA `T-1`, SEC `accepted_ns <= as_of_ns`).
3. Clear all 6 falsification gates (`1x`/`2x` costs, `skfolio` `MIN_CPCV_SAMPLES = 16`, `ml4t-diagnostic` DSR/PBO/MinTRL, `arch` Hansen SPA, `statsmodels` HAC, `DoubleML` + `MAPIE`, `Z3` + `CrossHair`) and `MAC_BROKER_PORTS=0`.
