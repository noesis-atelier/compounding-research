# Lane T1: Technical & Microstructure Research (`trading-technical-microstructure`)

- **Track:** `TRADING` (delegates execution, `hftbacktest`, and OPRA storage strictly to `noesis`)
- **Correlation / Topic Cluster:** `tri-lane-t1-technical-microstructure`
- **Owner / Orca Lane:** `lane-1-literature-memory` -> `lane-2-evolution-sandbox` -> `lane-3-trading-falsification` -> `lane-4-architecture-adr-gates`
- **Authoritative ADRs:** `docs/adr/ADR-0010-tri-lane-trading-research-technical-market-incentive-and-non-market.md`, `docs/adr/ADR-0007-options-design-volatility-surface-and-greeks.md`, `docs/adr/ADR-0006-trading-research-incentives-and-proper-scoring.md`
- **Pre-Wall Causal Cutoff:** `<= 2026-10-15` (causal `t_ns + 60s` bars; `OPRA.PILLAR` `tcbbo`/`cmbp-1`/`definition`)
- **Sandbox Mount:** Readable inside `evolution-sandbox` via `../topics:/workspace/topics:ro` (`network_mode: none`, `read_only: true`)

## 1. Grounded Research Question & Prior Memory Check (`P3`)
- Query `xerj :9200` (`--prefix convergence`) and `artifacts/memory/experimentation.jsonl` for prior `REVERT` fingerprints across momentum crowding, climax-reversal overfitting, or queue-fill illusions before proposing new T1 features.
- Anchor signal designs on causal `t_ns + 60s` bar closure, `ml4t-engineer` technical/momentum/extreme-mover/climax-reversal transforms, `stumpy` matrix-profile motifs/discords, `ruptures`/`skchange` structural changepoints, `hftbacktest` L1/L2 `RiskAdverseQueueModel` adverse selection, and [ADR-0007](../../docs/adr/ADR-0007-options-design-volatility-surface-and-greeks.md) `OPRA.PILLAR` volatility-surface positioning.

## 2. Mutable Surface vs. Immutable Oracle
- **Mutable Surface (Search Allowed inside `noesis`):**
  - Lookback horizons on closed `t_ns + 60s` bars, `ml4t-engineer` extreme-mover/climax-reversal thresholds, `stumpy` window lengths, changepoint penalty scales, and vol-regime filter weights (`dataclasses.replace(...)` parameters only).
- **Immutable Oracle (Read-Only to Search):**
  - Pre-registered SHA-256 envelope (`ADR-0006`) + strict pre-wall PIT Parquet lake (`<= 2026-10-15`, `bar_close_ns >= t_ns + 60s`).
  - `NautilusTrader v2` + Rust `hftbacktest` (`RiskAdverseQueueModel`) evaluated at `1x` and `2x` slippage/queue-adverse-selection tiers.
  - [ADR-0007](../../docs/adr/ADR-0007-options-design-volatility-surface-and-greeks.md) static no-arbitrage SSVI/eSSVI checks (`calendar_ok`, Durrleman `g(k) >= 0`).
  - `noesis` 6-gate spine (`MIN_CPCV_SAMPLES = 16`, cumulative-`N` `DSR`/`PBO`/`MinTRL`, Hansen `SPA`, Newey-West HAC) and immutable `risk.py` (`<= 2.00%` Rule-612 stop, `-1.50%` session drawdown fuse, `MAC_BROKER_PORTS=0`).

## 3. Success Threshold & Promotion Criteria
- **Baseline Score:** Strictly proper `Brier` and `CRPS` (`scoringrules==0.12.0`) improvement over naive causal bar baselines after `2x` `RiskAdverseQueueModel` adverse-selection costs across both calm and ALFRED stress regimes (`VIXCLS >= 30`, `BAMLH0A0HYM2 >= 6`).
- **Handoff:** Validated `Decimal`-string signals feed `scripts/export_conviction_rank.py` (`tier0.conviction-universe-rank.v1`) into `noesis` `ADR-0035`.
