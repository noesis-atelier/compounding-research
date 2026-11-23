Launch or advance a grounded research convergence topic campaign:

1. **Check Prior Memory (`P3`):** Search `xerj` (`prefix: "convergence"`) and inspect `artifacts/memory/ideation.jsonl` + `artifacts/memory/experimentation.jsonl` so we never repeat crowded or disproven fingerprints.
2. **Scaffold Topic Workspace:** Run `make topic TOPIC=<slug>` if `topics/<slug>/` does not exist yet, and fill `topics/<slug>/README.md` and `topics/<slug>/topic.toml` (defining the Mutable Surface, Immutable Oracle, and Success Threshold).
3. **Ensure Coexistence Portals Are Live:** Run `make status` (or `make up` if needed, `OFFSET=200` default, `MAC_BROKER_PORTS=0`).
4. **Execute Fail-Closed Campaign (`P1`–`P7`):** Run `make campaign TOPIC=<slug> CLUSTER=<cluster> TRACK=<GENERAL_RESEARCH|ARCHITECTURE_ADR|TRADING> HYPOTHESIS="..." CODE="..." BASELINE=<float> TRIALS=<n> TAGS="..."`.
5. **Inspect & Seal Findings (`P6`):** Inspect trial runs in `MLflow` (`http://127.0.0.1:5250/`), Pareto/parameter sweeps in `Optuna` (`http://127.0.0.1:8280/`), reactive tables in `Marimo` (`http://127.0.0.1:2918/`), and re-index docs via `make index`. Keep ephemeral runs inside `artifacts/`; commit only reusable methodology or bounded ADR upgrades after `make check`.
