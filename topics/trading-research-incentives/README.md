# Trading Research Incentives, Anti-Reward-Hacking & Strictly Proper Scoring (`trading-research-incentives`)

- **Track:** `TRADING` (delegates execution & storage strictly to `tier0-quant` / `Noesis`)
- **Correlation / Topic Cluster:** `trading-incentives-proper-scoring`
- **Owner / Orca Lane:** `lane-1-literature-memory` -> `lane-2-evolution-sandbox` -> `lane-3-trading-falsification` -> `lane-4-architecture-adr-gates`
- **Authoritative ADRs:** `docs/adr/ADR-0006-trading-research-incentives-and-proper-scoring.md`, `docs/adr/ADR-0004-dual-persistent-memory-honest-trial-ledgers-and-fail-closed-verification.md`
- **Pre-Wall Causal Cutoff:** `<= 2026-10-15` (`t_ns + 60s` bars, FINRA `T-1`, SEC `accepted_ns <= as_of_ns`)
- **Sandbox Mount:** Readable inside `evolution-sandbox` via `../topics:/workspace/topics:ro` (`network_mode: none`, `read_only: true`)

## 1. Grounded Research Question & Prior Memory Check (`P3`)
- Query `xerj :9200` (`--prefix convergence`) and `artifacts/memory/experimentation.jsonl` for prior `REVERT` fingerprints (`DualMemoryLedger.has_prior_failure_fingerprint`) before proposing any candidate hypothesis or meta-labeling threshold.
- Cite primary literature (`PaperQA2` / `OpenScholar`) on deflated multiple-testing control (`DSR`/`PBO`/`MinTRL`), triple-barrier + meta-labeling separation, and strictly proper scoring rules (`CRPS`, Brier, Log, Energy via `scoringrules==0.12.0`); zero phantom references.

## 2. Mutable Surface vs. Immutable Oracle
- **Mutable Surface (Search Allowed inside `tier0-quant`):**
  - Pre-registered hypothesis specifications, feature definitions, triple-barrier width multipliers (strictly capped by Rule-612 `<= 2.00%` stop limit), and meta-labeling probability calibration models (`dataclasses.replace(...)` parameters only).
- **Immutable Oracle (Read-Only to Search):**
  - Pre-registered SHA-256 hashes of hypothesis, evaluator, cost model, and cutoff logged in `Dagster` + `MLflow 3` before trial launch.
  - Pre-wall PIT Parquet lake (`<= 2026-10-15`) + `NautilusTrader v2` & Rust `hftbacktest` (`RiskAdverseQueueModel`) at `1x` and `2x` cost tiers.
  - Cumulative `MLflow 3` trial counter `N` incremented on every run (including crashes, timeouts, and reverts) feeding `ml4t-diagnostic` (`DSR`/`PBO`/`MinTRL`) and `skfolio` `CombinatorialPurgedCV` (`MIN_CPCV_SAMPLES = 16`, purge + embargo), plus `arch` Hansen `SPA` and `statsmodels` Newey-West HAC across combined, long-only, and short-only legs.
  - Strictly proper scoring gates (`scoringrules==0.12.0` CRPS/Brier/Log/Energy) + `MAPIE` conformal coverage.
  - Walk-forward regime stress gates (`ruptures`/`skchange` change points + ALFRED vintage `VIXCLS >= 30` and `BAMLH0A0HYM2 >= 6`).
  - Immutable `tier0-quant` Z3-verified `risk.py` (`<= 2.00%` Rule-612 stop, `-1.50%` session drawdown fuse) and `MAC_BROKER_PORTS=0`.

## 3. Success Threshold & Promotion Criteria
- **Baseline Score:** Strictly calibrated pre-registered null/naive probability baseline (`CRPS` / negative Brier improvement + positive `DSR` / `SPA` after `2x` costs across calm and stress regimes).
- **Mandatory Gates:** All `TRACK_REGISTRY[ConvergenceTrack.TRADING].mandatory_gates` (`pit_causal_wall_2026_10_15`, `hftbacktest_1x_2x_cost_parity`, `cpcv_min_16_samples`, `dsr_pbo_mintrl_true_trial_n`, `hansen_spa_and_newey_west_hac`, `decimal_rule612_and_drawdown_invariants`, `mac_broker_ports_zero`).
- **Anti-Crowding & Disposition:** Append every `REVERT` fingerprint + correlation cluster to `artifacts/memory/experimentation.jsonl`; promote validated methodology/ADR updates into `main` only after passing `bash scripts/check.sh`.
