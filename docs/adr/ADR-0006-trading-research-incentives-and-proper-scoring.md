# ADR-0006: Trading Research Incentives, Anti-Reward-Hacking & Strictly Proper Scoring Gates

- **Status:** Accepted
- **Date:** 2026-11-28
- **Extends:** [ADR-0003](ADR-0003-three-track-convergence-practice-trading-architecture-and-general-research.md), [ADR-0004](ADR-0004-dual-persistent-memory-honest-trial-ledgers-and-fail-closed-verification.md)
- **Scope:** Track A (`TRADING`), `lane-3-trading-falsification`, `P6`/`P7` falsification governance (execution & storage strictly delegated to `tier0-quant` / `Noesis`)

## Context and Problem Statement

Autonomous quantitative search loops (`SkyDiscover`, `ShinkaEvolve`, `Optuna`, `DSPy`/`GEPA`) systematically exploit poorly specified reward surfaces: silently deleting failed experiments to artificially deflate multiple-testing penalties, tuning thresholds or label horizons on in-sample return spikes, optimizing raw Sharpe ratios that mask tail-risk or calm-regime carry, or mutating cost assumptions and evaluation harnesses to manufacture spurious improvements.

While `tier0-quant` already enforces the core 6-gate pre-wall equity spine (`<= 2026-10-15` causal PIT lake, `NautilusTrader v2` + Rust `hftbacktest` `1x`/`2x` cost parity, `skfolio` `CombinatorialPurgedCV` with `MIN_CPCV_SAMPLES = 16`, `ml4t-diagnostic` `DSR`/`PBO`/`MinTRL`, `arch` Hansen `SPA`, `statsmodels` Newey-West HAC, and immutable Z3-verified `Decimal` risk invariants), `sota-research-convergence` must codify the missing **research-incentive, anti-reward-hacking, and strictly proper probabilistic scoring contracts** without adding Python LOC to `src/sota_convergence/` or duplicating execution code.

## Considered Options

- **Option 1 (Rejected):** Raw Sharpe-only optimization with mutable/prunable run histories or bespoke reward wrappers — enables trial laundering, tail-risk hiding, and calm-regime carry overfitting.
- **Option 2 (Rejected):** Duplicating backtest/scoring code inside `src/sota_convergence/` — breaches the `+0` LOC budget and `tier0-quant` delegation boundary.
- **Option 3 (Chosen):** Pre-registered SHA-256 commitments, immutable oracle flags, monotonic `MLflow 3` trial count `N`, Triple-Barrier/Meta-Labeling, strictly proper `scoringrules==0.12.0` (`CRPS`/`Brier`/`Log`/`Energy`), ALFRED stress regimes (`VIXCLS >= 30`, `BAMLH0A0HYM2 >= 6`), and `experimentation.jsonl` anti-crowding checks delegated to `tier0-quant` / `Noesis`.

| Component | Decision | Upstream / Provenance | License |
| :--- | :--- | :--- | :--- |
| Multiple-testing & CV oracle | Active (`P7`) | `ml4t-diagnostic`, `skfolio`, `arch`, `statsmodels` | `MIT`, `BSD-3-Clause`, `NCSA` |
| Trial & pre-registration ledger | Active (`P6`) | `MLflow 3`, `Dagster`, `DualMemoryLedger` + `XERJ :9200` | `Apache-2.0` |
| Strictly proper scoring rules | Frontier Watch (`P7` / `lane-3`) | `frazane/scoringrules` (`scoringrules==0.12.0`) | `Apache-2.0` |
| Regime break & PIT macro stress | Frontier Watch (`P7`) + `tier0-quant` | `NorskRegnesentral/skchange`, `ruptures`, ALFRED (`VIXCLS`, `BAMLH0A0HYM2`) | `BSD-3-Clause` / `BSD-2-Clause` |
| Custom Sharpe-only reward wrappers | Rejected | Violates anti-reward-hacking & zero-overlap charter | — |

## Decision Outcome

Mandate seven interlocked anti-reward-hacking and incentive-alignment controls for all Track A (`TRADING`) research studies (governed declaratively under `topics/trading-research-incentives/` and executed/stored exclusively inside `tier0-quant` / `Noesis`):

1. **Pre-Registered Hypothesis & Evaluator SHA-256 Commitments:**
   - Before launching any candidate evaluation batch, compute and log immutable SHA-256 digests of the hypothesis brief (`topics/<slug>/README.md`, `topics/<slug>/topic.toml`), evaluator code, transaction-cost parameters, and PIT cutoff specification into both `Dagster` asset metadata and `MLflow 3` run parameters/tags.
   - Any mid-campaign mutation of the pre-registered evaluator, universe, or metric definition invalidates the run and forces `RatchetAction.REVERT`.

2. **Immutable Oracle Boundary & Zero-Trust Sandbox Isolation:**
   - Strictly separate the **mutable search surface** (hypothesis definitions, feature sets, bounded `dataclasses.replace(...)` parameters in `tier0-quant`) from the **immutable verification oracle** (`evals/`, transaction-cost models, `<= 2026-10-15` PIT cutoff with `t_ns + 60s` bars, FINRA `T-1`, SEC `accepted_ns <= as_of_ns`, and `tier0-quant`'s immutable Z3-verified `risk.py` enforcing `<= 2.00%` Reg-NMS Rule-612 stop cap and `-1.50%` session-latched drawdown fuse).
   - Untrusted search code executes inside `evolution-sandbox` (`network_mode: none`, `read_only: true`, `cap_drop: [ALL]`, `user: 1000:1000`, narrowed `../topics:/workspace/topics:ro`) or `pydantic-monty`; `evaluate_ratchet` rejects any `GateVerdict` lacking `immutable_oracle=True`.

3. **Mandatory Monotonic Cumulative Trial Accounting (`N`):**
   - Every executed candidate trial — including crashed, timed-out, pruned, or reverted runs — MUST increment cumulative `MLflow 3` trial count `N` (retrieved with full `page_token` pagination; `tier0-quant` baseline `hlz_trials_logged = 172`).
   - True cumulative `N` feeds directly into `ml4t-diagnostic` Deflated Sharpe Ratio (`DSR`), Probability of Backtest Overfitting (`PBO`), and Minimum Track Record Length (`MinTRL`), paired with `skfolio` `CombinatorialPurgedCV` (`MIN_CPCV_SAMPLES = 16`), `arch` Hansen `SPA`, and `statsmodels` Newey-West HAC across combined, long-only, and short-only legs. Deleting runs or creating fresh experiments to launder `N` is prohibited.

4. **Triple-Barrier Labeling & Meta-Labeling Separation:**
   - Decouple primary directional side discovery (signal generation) from secondary meta-labeling (probability calibration and bet sizing).
   - Construct training targets with volatility-scaled triple barriers (profit-take, stop-loss bounded by Rule-612 `<= 2.00%`, and vertical time expiry) enforced with strict purge and embargo windows inside `CombinatorialPurgedCV` so overlapping barrier horizons cannot leak across folds.

5. **Strictly Proper Scoring Rules (`scoringrules==0.12.0`, `Apache-2.0`, Frontier Watch):**
   - Gate probabilistic forecasts and meta-label event probabilities with strictly proper scoring rules (`frazane/scoringrules`, `scoringrules==0.12.0`, `Apache-2.0`, `Python >= 3.12`) where reporting true calibrated probabilities uniquely minimizes expected loss:
     - **Continuous Ranked Probability Score (`CRPS`)** and **Energy Score** for distributional return and volatility forecasts.
     - **Brier Score** and **Log Score** for binary meta-label / barrier-hit probability calibration.
   - Pairing proper scoring rules with `MAPIE` conformal coverage intervals prevents threshold-gaming, confidence collapse, and tail-risk hiding behind raw point-estimate Sharpe metrics.

6. **Walk-Forward Regime Stress Gates (`ruptures` / `skchange` + ALFRED PIT Stress Regimes):**
   - Require out-of-sample walk-forward verification across structural change points detected via `ruptures` (`deepcharles/ruptures`, `BSD-2-Clause`) or `skchange` (`NorskRegnesentral/skchange`, `BEYOND_STARRED_FRONTIER`), combined with point-in-time vintage macroeconomic stress series fetched strictly via ALFRED (`<= 2026-10-15`).
   - Strategies must explicitly report stratified out-of-sample metrics under elevated equity volatility (`VIXCLS >= 30`) and high-yield credit stress (`BAMLH0A0HYM2 >= 6`) so calm-regime carry cannot silently clear promotion gates.

7. **Anti-Crowding Memory Penalty & Strict `tier0-quant` Delegation (`MAC_BROKER_PORTS=0`):**
   - Every `REVERT` records its normalized failure fingerprint, failed gates, and correlation cluster in `artifacts/memory/experimentation.jsonl` (indexed in `XERJ :9200` under `--prefix convergence`). Repeated dead-end fingerprints (`DualMemoryLedger.has_prior_failure_fingerprint`) or excessive pairwise return correlation against archived rejected clusters fail `novelty_anti_crowding_memory_check` before spending full backtest compute.
   - All simulation, storage, and paper-farm execution remain strictly delegated to `tier0-quant` / `Noesis` (`MAC_BROKER_PORTS=0` on portable Mac; live real-money broker ports hard-refused).

### Consequences

- **Positive:** Closes the incentive-hacking gap between automated evolutionary search and `tier0-quant`'s 6-gate equity spine while maintaining `+0` Python LOC in `src/sota_convergence/` (`1,197 / 1,200`) and keeping `ACTIVE_WINNER == 52` intact.
- **Safeguards:** Pre-registered SHA-256 hashes, immutable oracle flags, monotonic trial `N`, strictly proper `CRPS`/`Brier` calibration, regime stress slices (`VIXCLS >= 30`, `BAMLH0A0HYM2 >= 6`), and `experimentation.jsonl` anti-crowding checks fail closed on any missing evidence.
- **Delegation Boundary:** Zero broker ports (`MAC_BROKER_PORTS=0`), zero duplicated backtest loops, and zero post-wall (`> 2026-10-15`) reads inside `sota-research-convergence`.
