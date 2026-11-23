# Track A: Trading & Pre-Wall Statistical Falsification (`TRADING`)

`Track A` enforces strict single-engine quantitative discipline by referencing `tier0-quant` directly rather than duplicating broker adapters or execution loops inside `sota-research-convergence`.

## Contract Summary (`TRACK_REGISTRY[ConvergenceTrack.TRADING]`)

- **Mutable Surface:** Hypothesis definitions, feature sets, and bounded `dataclasses.replace(...)` parameters in `tier0-quant`.
- **Immutable Oracle:**
  - Pre-wall PIT Parquet lake (`<= 2026-10-15`, 1-min bars `t_ns + 60s`, FINRA `T-1`, SEC `accepted_ns <= cutoff_ns`).
  - `NautilusTrader v2` + Rust `hftbacktest` (`RiskAdverseQueueModel`) evaluated at both `1x` and `2x` slippage/commission tiers.
  - Independent combined, long-only, and short-only legs evaluated across `skfolio` `CombinatorialPurgedCV` (`MIN_CPCV_SAMPLES = 16`), `ml4t-diagnostic` (`DSR`, `PBO`, `MinTRL` at true cumulative `MLflow 3` trial `N`), `arch` Hansen `SPA`, and `statsmodels` Newey-West HAC.
  - Exact `Decimal` Reg-NMS Rule-612 stop quantization (`<= 2.00%` initial cap) and `-1.50%` session-latched drawdown fuse.
- **Anti-Crowding Memory:** Every rejected strategy fingerprint and correlation cluster is written to `artifacts/memory/experimentation.jsonl` for `XERJ` retrieval so `SkyDiscover`/`ShinkaEvolve` avoids repeating crowded failures.
- **Hard Boundaries:** Portable Mac hosts `0` broker ports (`MAC_BROKER_PORTS=0`). Live real-money broker endpoints remain permanently out of scope here.
