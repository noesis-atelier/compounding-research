# Topic Practice Workspaces (`topics/`)

Start any new **General-Purpose Research**, **Architecture / ADR**, or **Trading Falsification** study cleanly from `topics/_template/` without adding Python bloat to `src/sota_convergence/`:

```bash
# 1. Scaffold a new topic folder
make topic TOPIC=my-topic

# 2. Customize topics/my-topic/README.md and topics/my-topic/topic.toml
# 3. Ensure local portals are running (OFFSET=200 coexists with tier0-quant and make check)
make status || make up

# 4. Run a fail-closed campaign logged to MLflow, Optuna & DualMemoryLedger
make campaign TOPIC=my-topic CLUSTER=my-cluster TRACK=GENERAL_RESEARCH \
  HYPOTHESIS="Your grounded hypothesis" CODE="alpha * alpha + 1.0" \
  BASELINE=4.0 TRIALS=5 TAGS="monty,optuna,my-topic"
```

Keep ephemeral databases, inspect logs, and trial outputs inside `.gitignore`'d `artifacts/`, `mlflow.db`, and `optuna.db`; commit only clean topic briefs/configs or validated methodology & ADR upgrades passing `make check`.
