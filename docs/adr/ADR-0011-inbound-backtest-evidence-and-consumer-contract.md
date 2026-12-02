# ADR-0011: Inbound Backtest Evidence & the Consumer Contract

- **Status:** Proposed
- **Date:** 2026-12-01
- **Scope:** Track A (`TRADING`), lane 3 trading falsification and lane 4 ADR governance
- **Amends by reference:** [ADR-0005](ADR-0005-multi-model-orca-lanes-coexistence-and-supply-chain-gates.md) item 3, [ADR-0006](ADR-0006-trading-research-incentives-and-proper-scoring.md) and the storage clause of [ADR-0010](ADR-0010-tri-lane-trading-research-technical-market-incentive-and-non-market.md).

## Context and Problem Statement

Rule 7 in `AGENTS.md` assigns simulation and execution to `noesis` and permits a pinned conviction-rank export for SEC-backed signals. How can this repository judge a trading study without reading the market data or trusting a producer's `PASS`?

At `8340471`, the Dagster trading asset accepts receipt status strings, probes a trading checkout and can open a receipt-specified Parquet file for its point-in-time (PIT) check (`src/sota_convergence/definitions.py:163-182`). The root campaign runner accepts receipt statuses for every trading gate except the local broker-port probe (`scripts/run_convergence_campaign.py:38-61` and `104-127`). The exporter validates signal rows and calls the ranker without consulting a study verdict (`scripts/export_conviction_rank.py:23-46`).

**Provenance.** Statements attributed to MASTER, FABLE and NOESIS-QUANT-LAB below are trading-side reports dated 2026-12-01. This repository has not independently verified the trading checkout, transport, runs or schema on that side.

## Considered Options

- **Keep the outbound-only contract.** The consumer would lack a documented way to substantiate receipt statuses.
- **Replay the backtest here.** This would duplicate simulation and require access to market rows.
- **Receive pinned aggregate evidence (chosen).** The trading side produces the measurements. This repository can check their identity, consistency and sufficiency against its own pre-registered gates.

## Decision Outcome

1. **Conviction export.** The only artifact from this repository that may influence trading is the SEC-backed `tier0.conviction-universe-rank.v1` export through the pinned ADR-0035 ranker, with the pre-wall cutoff and `MAC_BROKER_PORTS=0` enforced. Its use is paper-only, with manual placement. MASTER reports zero automated transport and zero live consumption. MASTER reports that if someone places the file by hand, it can veto or annotate a paper scanner row and affect its paper leverage ceiling. MASTER did not verify that anyone has placed a file.

2. **Backtest performance manifest.** This is an inert JSON file for one run of a pre-registered study. It identifies the study, data snapshot, split and cells and reports aggregate results per cell at `1x` and `2x` costs. Market rows, including bars, quotes, trades and per-event records, are excluded. The gate reads a local file as data. It never executes the file, follows a path in it to market data, or fetches evidence over the network. A file may be placed locally by commit or copy, or mirrored beforehand over an owner-authorized bridge. MASTER reports that the trading side's ADR-0034 permits an opt-in Tailscale bridge for mirroring.

3. **Digest admission.** The owner compares the producer's independently communicated SHA-256 with the digest of the exact file bytes and pins it in git through review. The consumer re-hashes the local file before using it. A missing or mismatched pin rejects the file. A matching digest establishes byte identity. The provenance check still depends on the producer's communication, and the reported measurements remain producer-attested. Signatures are deferred.

4. **Backtest loop and storage.** A backtest loop iterates over market observations or trades to simulate fills, returns or profit and loss. Comparing reported aggregates with thresholds, or computing a statistic from those aggregates, requires no such loop. Under lane 3 rule 1 all replay, simulation, market-data storage and execution stay in `noesis`. This record narrows the exclusive-storage clauses of ADR-0006 and ADR-0010 to permit this repository to retain admitted aggregate manifests and its own verdicts. ADR-0007 continues to delegate OPRA data storage to `noesis`.

5. **Schema ownership.** The trading side owns and versions its producer schema. This repository owns the consumer contract, including required fields, admission, thresholds and verdicts. Use the existing `BacktestRunManifestV1` names reported by FABLE for run and study identity (`compounding_run_id`, `study_id`, `generated_at_utc`, `git_commit`), pre-registration and inputs (`prereg_sha256`, `dataset_digest`, `catalog_snapshot_sha256`, `risk_kernel_sha256`, `cost_table_sha256`, `split_config`), and cumulative trials (`n_trials_cumulative`). These identify the run underlying the aggregates. MASTER reports that the trading side emits `tier0.unified-sota-backtest-manifest.v1` and plans to freeze v2 later. NOESIS-QUANT-LAB's separate smoke example has flat `LONG` and `SHORT` legs, `synthetic=true` and `promotion_eligible=false`. It is ineligible here.

6. **Threshold ownership.** Under ADR-0006 item 1 this repository pre-registers its gate criteria, units and the corresponding producer criteria before reviewing results. Both sides' requirements apply. Use the higher minimum, lower maximum or smaller significance level and preserve strict inequalities at equality. A manifest may report which thresholds it used but cannot loosen either side's criteria. Missing criteria, incompatible units or unreconciled cumulative trial counts yield `DISCARD_INSUFFICIENT_EVIDENCE`. ADR-0006 item 3 continues to require the cumulative MLflow trial count. Study-specific numerical choices belong in pre-registration.

7. **Only the verifier may submit a trading candidate for KEEP.** The verifier derives gate verdicts from admitted measurements and the local port probe. Both receipt-status routes described above must go through it. A producer status can veto promotion but cannot establish a pass. The verifier derives `candidate_score` and `baseline_score` from the admitted cell aggregates using the pre-registered metric and comparator. If either score cannot be verified, it withholds the candidate. The existing `evaluate_ratchet` still requires immutable passing verdicts and strict score improvement (`src/sota_convergence/ratchet.py:62-86`).

   For trading candidates, this amends the Parquet check in ADR-0005 item 3. The verifier checks producer-attested source and label time bounds against the registered window and inclusive 2026-10-15 wall. For each cell, the manifest must give aggregate counts of eligible observations, observations checked and violations separately for bar-close alignment (`t_ns + 60s <= as_of_ns`), FINRA T-1 lag and SEC filing acceptance (`accepted_ns <= as_of_ns`), to substantiate lane 3's timing rules (`rules/lane-3-trading-falsification.md:10`). Any nonzero violation count yields `FAIL` for `pit_causal_wall_2026_10_15`. Otherwise, missing counts or incomplete coverage yield `DISCARD_INSUFFICIENT_EVIDENCE`. A zero denominator requires the pre-registration to establish that the input is unused.

8. **Six evidence gates and one local gate.** “6 gates” in the lane and trading literature describes the falsification work. For a consumer decision the seven identifiers in `src/sota_convergence/tracks.py:25-33` govern. The verifier needs manifest evidence for each of the first six and a local measurement for the seventh.

   | Evidence | Mandatory gate IDs |
   | --- | --- |
   | Window and costs | `pit_causal_wall_2026_10_15`, `hftbacktest_1x_2x_cost_parity` |
   | Sample size and statistical tests | `cpcv_min_16_samples`, `dsr_pbo_mintrl_true_trial_n`, `hansen_spa_and_newey_west_hac` |
   | Risk invariants | `decimal_rule612_and_drawdown_invariants` |
   | Local broker-port probe | `mac_broker_ports_zero` |

   The consumer contract assigns the DoubleML causal-effect and MAPIE conformal-coverage checks in `rules/lane-3-trading-falsification.md:11` to `hansen_spa_and_newey_west_hac`. A pass requires their admitted aggregates to meet the pre-registered criteria alongside SPA and HAC. A measured breach fails the gate. Missing evidence leaves it unjudged.

9. **Early-entry falsification.** A cell fixes the definition hash, setup kind, direction and trigger timeframe. The claim is that entering at the first causally closed trigger has positive out-of-sample net expectancy at double costs after accounting for cumulative trials, and beats entry on the same events a pre-registered number of bars later. Score every firing, including those that never become movers. A measured failure of either registered criterion falsifies the claim. A missing delayed-entry control or insufficient evidence leaves it unjudged.

10. **Holdout before export.** Before anything derived from a study cell enters the conviction export, require a `KEEP` on its admitted fit-window manifest and a separate admitted holdout result for the same pre-registration and cell. For an early-entry claim, the delayed-entry comparison must be judged and survive. The holdout must be disjoint from fit, remain pre-wall and meet its pre-registered criterion. An absent, unjudged or failed result blocks export. Surviving the holdout permits consideration under rule 7, which still requires a causal SEC-backed signal.

11. **Advisory verdicts.** A per-cell verdict with its evidence digest and applied thresholds may go back to the trading side as a separate audit record. It carries no trading action, ranking, order or size and may not drive a trading decision. MASTER reports that the conviction model rejects additional fields.

### Consequences

The consumer can explain a verdict using a pinned file and registered thresholds without a lake connection. It cannot establish whether the producer measured the market correctly. NOESIS-QUANT-LAB reports that it has run no promotion backtest for this study. Its synthetic example cannot establish a KEEP or qualify a cell for export.

This proposal defines the contract. The runner and Dagster asset still accept receipt statuses, and the exporter still reads signal rows without a verdict. Enforcing the contract in those paths is subsequent work.
