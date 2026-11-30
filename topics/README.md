# Topic Practice Workspaces (`topics/`)

Start any new **General-Purpose Research**, **Architecture / ADR**, or **Trading Falsification** study cleanly from `topics/_template/` without adding Python bloat to `src/sota_convergence/`:

```bash
# 1. Scaffold a new topic folder
make topic TOPIC=my-topic

# 2. Customize topics/my-topic/README.md and topics/my-topic/topic.toml
# 3. Ensure local portals are running (OFFSET=200 coexists with noesis and make check)
make status || make up

# 4. Run a fail-closed campaign logged to MLflow, Optuna & DualMemoryLedger
make campaign TOPIC=my-topic CLUSTER=my-cluster TRACK=GENERAL_RESEARCH \
  HYPOTHESIS="Your grounded hypothesis" CODE="alpha * alpha + 1.0" \
  BASELINE=4.0 TRIALS=5 TAGS="monty,optuna,my-topic"
```

Keep ephemeral databases, inspect logs, and trial outputs inside `.gitignore`'d `artifacts/`, `mlflow.db`, and `optuna.db`; commit only clean topic briefs/configs or validated methodology & ADR upgrades passing `make check`.

## Active Track A (`TRADING`) Topic Packs (`<= 2026-10-15`, `MAC_BROKER_PORTS=0`)

| Topic Workspace | Authoritative ADR | Scope |
| :--- | :--- | :--- |
| `topics/trading-research-incentives/` | `ADR-0006` | Pre-registered SHA-256 commitments, monotonic trial `N`, Triple-Barrier/Meta-Labeling & `scoringrules==0.12.0` proper scoring |
| `topics/options-volatility-design/` | `ADR-0007` | SSVI/eSSVI static no-arbitrage, `QuantLib==1.44`/`pyvolr==0.1.7`, 1st+2nd Greeks & 2D spot-vol `OPRA.PILLAR` `tcbbo` stress |
| `topics/trading-technical-microstructure/` | `ADR-0010` | **Lane T1:** causal `t_ns + 60s` bars, `ml4t-engineer`, `stumpy` discords, `ruptures`/`skchange`, `hftbacktest` `RiskAdverseQueueModel` & vol positioning |
| `topics/trading-market-incentives/` | `ADR-0010` | **Lane T2:** `FINRA T-1` short-squeeze asymmetry, index/leveraged-ETF (`2x`/`3x`) EOD flows, 0DTE/OpEx `Gamma`/`Vanna`/`Charm`, buyback blackouts & liquidation cascades |
| `topics/trading-non-market-catalysts/` | `ADR-0010` | **Lane T3:** strictly PIT SEC EDGAR (`edgartools`), ALFRED vintage macro/policy & timestamped exogenous catalysts -> `scripts/export_conviction_rank.py` |
