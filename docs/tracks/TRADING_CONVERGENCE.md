# Track A: Trading & Pre-Wall Statistical Falsification (`TRADING`)

`Track A` enforces strict single-engine quantitative discipline by delegating simulation and paper execution to `noesis` (`seathatflowsinourveins/noesis`) rather than duplicating broker adapters or execution loops inside `sota-research-convergence`.

## Contract Summary (`TRACK_REGISTRY[ConvergenceTrack.TRADING]`)

- **Mutable Surface:** Hypothesis definitions, feature sets, and bounded `dataclasses.replace(...)` parameters in `noesis`.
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
  - Delegate execution and OPRA storage strictly to `noesis` (`NautilusTrader v2` `OptionContract`/`OptionSpread`/`OptionGreeks`/`GreeksCalculator` + `Polars`/`DuckDB` `OPRA.PILLAR` `tcbbo`/`cmbp-1`/`definition` via `databento==0.91.0` `Apache-2.0`).
  - Calibrate static no-arbitrage SSVI/eSSVI surfaces (`svi-py==1.2.0` `MIT`: calendar monotonicity + Durrleman `g(k) >= 0`), backed by `QuantLib==1.44` (`BSD-3-Clause`) Dupire Local Vol / Heston / FD American pricing and `pyvolr==0.1.7` (`MIT OR Apache-2.0`) Rust BS/IV (Rough Bergomi conditional frontier only; `py-vollib-vectorized==0.1.1` explicitly rejected).
  - Enforce 1st+2nd-order Greek budgets (`Delta`, `Gamma`, `Vega`, `Theta`, `Vanna`, `Charm`, `Volga`), 2D spot-vol Margin/CVaR stress grids, and multi-leg `1x`/`2x` `tcbbo` slippage plus pin/early-assignment controls inside `noesis`'s immutable `-1.50%` session drawdown fuse and `MAC_BROKER_PORTS=0`.
- **Tri-Lane Trading Research Convergence ([ADR-0010](../adr/ADR-0010-tri-lane-trading-research-technical-market-incentive-and-non-market.md), `topics/trading-technical-microstructure/`, `topics/trading-market-incentives/`, `topics/trading-non-market-catalysts/`, `notebooks/trading_tri_lane_research.py`):**
  - Partition Track-A research into three orthogonal signal lanes: **T1** causal `t_ns + 60s` bars (`ml4t-engineer`, `stumpy` matrix-profile discords, `ruptures`/`skchange` changepoints, `hftbacktest` `RiskAdverseQueueModel`, `OPRA.PILLAR` vol positioning), **T2** structural participant flows (`FINRA T-1` short-interest/borrow squeeze asymmetry, index/leveraged-ETF `2x`/`3x` EOD rebalancing, dealer 0DTE/OpEx `Gamma`/`Vanna`/`Charm` hedging, buyback blackouts, earnings/analyst revisions, tax-loss/window-dressing, liquidation cascades), and **T3** strictly PIT non-market catalysts (`edgartools` SEC `sec_accepted_ns <= as_of_ns <= 2026-10-15`, ALFRED vintage `VIXCLS`/`BAMLH0A0HYM2`/FOMC/Treasury refunding, timestamped regulatory/FDA/patent/supply-chain/contract catalysts).
  - Gate cross-lane fusion with `ADR-0006` SHA-256 pre-registration, `Brier`/`CRPS` ablation (`T1` vs `T1+T2` vs `T1+T2+T3`), and `ADR-0007` vol-regime gating prior to `Decimal`-string export via `scripts/export_conviction_rank.py` -> `noesis` `ADR-0035`.

## Executable Marimo Research Workbooks (`marimo check --strict`)

All three Track A mathematical research workbooks execute fully offline with zero broker ports (`MAC_BROKER_PORTS=0`), are statically checked by Gate 6 of `scripts/check.sh`, and are verified by mathematical invariant tests in `tests/test_trading_options_research.py`:

| Workbook | Authoritative ADR | Topic Spec | Verified Offline Invariants |
| :--- | :--- | :--- | :--- |
| `notebooks/trading_research_incentives.py` | [ADR-0006](../adr/ADR-0006-trading-research-incentives-and-proper-scoring.md) | `topics/trading-research-incentives/topic.toml` | Pre-registered SHA-256 envelope (`<= 2026-10-15`, `MAC_BROKER_PORTS=0`), Bailey-LdP `DSR`/`MinTRL` vs cumulative trial `N` (`hlz_trials_logged = 172`), `Brier` & analytical Gaussian `CRPS` strict propriety, Rule-612 Triple-Barrier + Meta-Labeling separation & ALFRED stress scorecard (`VIXCLS >= 30`, `BAMLH0A0HYM2 >= 6`) |
| `notebooks/options_volatility_design.py` | [ADR-0007](../adr/ADR-0007-options-design-volatility-surface-and-greeks.md) | `topics/options-volatility-design/topic.toml` | Gatheral SSVI/eSSVI total-variance parameterization + fail-closed static no-arbitrage verifier (calendar `dw/dT >= 0`, Durrleman `g(k) >= 0`), analytical 1st+2nd-order BS Greeks (`Delta`/`Gamma`/`Vega`/`Theta`/`Vanna`/`Charm`/`Volga`) vs finite differences, `[-15%, +15%]` spot x `[-10vol, +20vol]` IV Margin/CVaR stress grid, and `1x`/`2x` `tcbbo` slippage budget within `-1.50%` session fuse |
| `notebooks/trading_tri_lane_research.py` | [ADR-0010](../adr/ADR-0010-tri-lane-trading-research-technical-market-incentive-and-non-market.md) | `topics/trading-technical-microstructure/topic.toml`, `topics/trading-market-incentives/topic.toml`, `topics/trading-non-market-catalysts/topic.toml` | Tri-lane T1+T2+T3 scoring with `ADR-0007` vol-regime gating, `ADR-0006` SHA-256 pre-registration envelope, nested `Brier`/`CRPS` ablation (`T1` vs `T1+T2` vs `T1+T2+T3`), fail-closed PIT guard (`sec_accepted_ns <= as_of_ns <= 2026-10-15`, `t_ns + 60s`), and strict `ConvictionSignalInput` Decimal-string export |

## Export SEC-backed research signals

The exporter reads a JSON array of Noesis `ConvictionSignalInput` objects on stdin. Each signal must supply a positive integer SEC acceptance timestamp at or before its as-of timestamp. Both timestamps are UTC nanoseconds. The inclusive wall is `2026-10-15T23:59:59.999999999Z`, and an earlier per-signal cutoff also applies. Use decimal strings for prices and scores when producing JSON with a binary-float client.

For four integer fields, a numeric string, a float such as `5.0`, or a boolean is rejected instead of being coerced:

- `sec_accepted_ns` and `as_of_ns` are required. This repository's exporter declares them as strict positive integers itself.
- `hold_days_estimate` and `unprotected_shares_count` are optional. Their strictness is inherited from the Noesis model at the pinned commit `b7ee85e5` (recorded in `UPSTREAM.md`), so it can change when the pin moves.

The optional per-signal cutoff `prewall_cutoff_date` must be written exactly as `YYYY-MM-DD`. Any other string is rejected, including a date padded with spaces or with other whitespace such as a no-break space. This is deliberately stricter than the pinned Noesis model, which trims such padding and would accept the date.

A signal that carries a Noesis `catalyst_factor` object is rejected: a catalyst factor has no SEC acceptance timestamp, and it can affect the signal's rank and leverage. An explicit `"catalyst_factor": null` is treated as no factor and gives the same output as leaving the key out. [ADR-0010](../adr/ADR-0010-tri-lane-trading-research-technical-market-incentive-and-non-market.md) requires immutable acceptance or publication timestamps on lane T3 catalysts before they join this export; those catalysts enter it only through a signal's own SEC-timestamped fields, and the Noesis factor object is not the channel.

```sh
MAC_BROKER_PORTS=0 uv run --locked --script scripts/export_conviction_rank.py <<'JSON'
[{"symbol":"QQQ","sec_accepted_ns":1792108799999999998,"as_of_ns":1792108799999999999,"entry_price":"100.00","research_conviction_score":"88.01234567890123456789"}]
JSON
```

The command validates the entire batch and writes one `tier0.conviction-universe-rank.v1` object to stdout. Noesis ranks the top 15, defaults generation time to the latest signal, and serializes Decimal fields as strings. Invalid input returns a nonzero exit code with an empty stdout. The export only computes a research artifact. It requires zero broker ports and uses no broker credentials. For disconnected use, provision the locked script environment with `uv sync --locked --script scripts/export_conviction_rank.py`, then add `--offline` to the run command.
