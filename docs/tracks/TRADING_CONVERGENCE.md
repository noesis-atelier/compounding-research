# Track A: Trading & Pre-Wall Statistical Falsification (`TRADING`)

`Track A` enforces strict single-engine quantitative discipline by delegating simulation and paper execution to active public Tier-0 successor `noesis` (`seathatflowsinourveins/noesis`; archived historical baseline `tier0-quant`) rather than duplicating broker adapters or execution loops inside `sota-research-convergence`.

## Contract Summary (`TRACK_REGISTRY[ConvergenceTrack.TRADING]`)

- **Mutable Surface:** Hypothesis definitions, feature sets, and bounded `dataclasses.replace(...)` parameters in `noesis` (archived baseline `tier0-quant`).
- **Immutable Oracle:**
  - Pre-wall PIT Parquet lake (`<= 2026-10-15`, 1-min bars `t_ns + 60s`, FINRA `T-1`, SEC `accepted_ns <= cutoff_ns`).
  - `NautilusTrader v2` + Rust `hftbacktest` (`RiskAdverseQueueModel`) evaluated at both `1x` and `2x` slippage/commission tiers.
  - Independent combined, long-only, and short-only legs evaluated across `skfolio` `CombinatorialPurgedCV` (`MIN_CPCV_SAMPLES = 16`), `ml4t-diagnostic` (`DSR`, `PBO`, `MinTRL` at true cumulative `MLflow 3` trial `N`), `arch` Hansen `SPA`, and `statsmodels` Newey-West HAC.
  - Exact `Decimal` Reg-NMS Rule-612 stop quantization (`<= 2.00%` initial cap) and `-1.50%` session-latched drawdown fuse.
- **Anti-Crowding Memory:** Every rejected strategy fingerprint and correlation cluster is written to `artifacts/memory/experimentation.jsonl` for `XERJ` retrieval so `SkyDiscover`/`ShinkaEvolve` avoids repeating crowded failures.
- **Hard Boundaries:** Portable Mac hosts `0` broker ports (`MAC_BROKER_PORTS=0`). Live real-money broker endpoints remain permanently out of scope here.

## Incentive Alignment, Proper Scoring & Options Design Extensions

- **Trading Research Incentives & Strictly Proper Scoring ([ADR-0006](../adr/ADR-0006-trading-research-incentives-and-proper-scoring.md), `topics/trading-research-incentives/`, `notebooks/trading_research_incentives.py`):**
  - Pre-register hypothesis, evaluator, cost-model, and cutoff SHA-256 hashes in `Dagster` + `MLflow 3` prior to trial launch; immutable oracle boundary forbids search agents from modifying evals, costs, or the `<= 2026-10-15` PIT cutoff.
  - Increment cumulative `MLflow 3` trial `N` on every run (including crashes and reverts) feeding `ml4t-diagnostic` (`DSR`/`PBO`/`MinTRL`) and `skfolio` CPCV; separate primary directional discovery from Triple-Barrier + Meta-Labeling calibration.
  - Gate probabilistic calibration with strictly proper scoring rules (`scoringrules==0.12.0` `Apache-2.0`: `CRPS`, `Brier`, `Log`, `Energy`) and walk-forward regime stress windows (`ruptures`/`skchange` + ALFRED vintage `VIXCLS >= 30` and `BAMLH0A0HYM2 >= 6`).
- **Arbitrage-Free Options Design, Vol Surface & Higher-Order Greeks ([ADR-0007](../adr/ADR-0007-options-design-volatility-surface-and-greeks.md), `topics/options-volatility-design/`, `notebooks/options_volatility_design.py`):**
  - Delegate execution and OPRA storage strictly to `tier0-quant` / `Noesis` (`NautilusTrader v2` `OptionContract`/`OptionSpread`/`OptionGreeks`/`GreeksCalculator` + `Polars`/`DuckDB` `OPRA.PILLAR` `tcbbo`/`cmbp-1`/`definition` via `databento==0.91.0` `Apache-2.0`).
  - Calibrate static no-arbitrage SSVI/eSSVI surfaces (`svi-py==1.2.0` `MIT`: calendar monotonicity + Durrleman `g(k) >= 0`), backed by `QuantLib==1.44` (`BSD-3-Clause`) Dupire Local Vol / Heston / FD American pricing and `pyvolr==0.1.7` (`MIT OR Apache-2.0`) Rust BS/IV (Rough Bergomi conditional frontier only; `py-vollib-vectorized==0.1.1` explicitly rejected).
  - Enforce 1st+2nd-order Greek budgets (`Delta`, `Gamma`, `Vega`, `Theta`, `Vanna`, `Charm`, `Volga`), 2D spot-vol Margin/CVaR stress grids, and multi-leg `1x`/`2x` `tcbbo` slippage plus pin/early-assignment controls inside `tier0-quant`'s immutable `-1.50%` session drawdown fuse and `MAC_BROKER_PORTS=0`.

## Executable Marimo Research Workbooks (`marimo check --strict`)

Both Track A mathematical research workbooks execute fully offline with zero broker ports (`MAC_BROKER_PORTS=0`), are statically checked by Gate 6 of `scripts/check.sh`, and are verified by mathematical invariant tests in `tests/test_trading_options_research.py`:

| Workbook | Authoritative ADR | Topic Spec | Verified Offline Invariants |
| :--- | :--- | :--- | :--- |
| `notebooks/trading_research_incentives.py` | [ADR-0006](../adr/ADR-0006-trading-research-incentives-and-proper-scoring.md) | `topics/trading-research-incentives/topic.toml` | Pre-registered SHA-256 envelope (`<= 2026-10-15`, `MAC_BROKER_PORTS=0`), Bailey-LdP `DSR`/`MinTRL` vs cumulative trial `N` (`hlz_trials_logged = 172`), `Brier` & analytical Gaussian `CRPS` strict propriety, Rule-612 Triple-Barrier + Meta-Labeling separation & ALFRED stress scorecard (`VIXCLS >= 30`, `BAMLH0A0HYM2 >= 6`) |
| `notebooks/options_volatility_design.py` | [ADR-0007](../adr/ADR-0007-options-design-volatility-surface-and-greeks.md) | `topics/options-volatility-design/topic.toml` | Gatheral SSVI/eSSVI total-variance parameterization + fail-closed static no-arbitrage verifier (calendar `dw/dT >= 0`, Durrleman `g(k) >= 0`), analytical 1st+2nd-order BS Greeks (`Delta`/`Gamma`/`Vega`/`Theta`/`Vanna`/`Charm`/`Volga`) vs finite differences, `[-15%, +15%]` spot x `[-10vol, +20vol]` IV Margin/CVaR stress grid, and `1x`/`2x` `tcbbo` slippage budget within `-1.50%` session fuse |
