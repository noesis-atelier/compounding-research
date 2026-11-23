# sota-research-convergence

**Dual-Machine Self-Hosted 7-Plane SOTA Research Convergence Framework** spanning three practice tracks:

1. **Trading & Quantitative Falsification (`TRADING`)** — Delegates simulation/execution to `tier0-quant` (`<= 2026-10-15` PIT wall, `NautilusTrader v2` + `hftbacktest`, 6-gate CPCV/DSR/PBO/SPA/HAC falsification, `Decimal` Rule-612 invariants, `MAC_BROKER_PORTS=0`).
2. **Architecture, Repos & Bounded MADR 4.0 ADRs (`ARCHITECTURE_ADR`)** — Disjoint `P1`–`P7` winners (`upstream-map.toml`), delete-to-add LOC ratchet (`<= 1,200` prod LOC, `<= 350` per module), `1..12` bounded ADRs, deterministic SHA-256 manifest, `ruff`, `ty`, `ast-grep`, `shellcheck`, `zensical`, `gitleaks`.
3. **General-Purpose Autonomous Research (`GENERAL_RESEARCH`)** — `PaperQA2` / `OpenScholar` grounding, `XERJ` dual ideation/experimentation memory, `SkyDiscover` / `ShinkaEvolve` + Karpathy fixed-budget ratchet, `DSPy` + `GEPA` Pareto trace reflection, `pydantic-monty` / `--network=none` sandboxes, `Harbor` + `Inspect AI`, `MLflow 3` + `Dagster` + `Optuna` + `Marimo`.

## Quickstart

```bash
uv sync --python 3.13
uv run python scripts/seal_manifest.py --check
bash scripts/check.sh
```

### Self-Hosted Convergence Portals

- **Mac M5 Max (Native Loopback Coexistence with `tier0-quant`, `MAC_BROKER_PORTS=0`):**
  ```bash
  CONVERGENCE_PORT_OFFSET=100 bash scripts/convergence_host.sh start
  CONVERGENCE_PORT_OFFSET=100 bash scripts/convergence_host.sh status
  CONVERGENCE_PORT_OFFSET=100 bash scripts/convergence_host.sh index-xerj
  ```
- **Run a General-Purpose Convergence Campaign:**
  ```bash
  uv run python scripts/run_convergence_campaign.py \
    --topic sota-general-baseline \
    --cluster general-algorithm-search \
    --track GENERAL_RESEARCH \
    --hypothesis "Baseline quadratic objective convergence probe inside Monty sandbox" \
    --code "alpha * alpha + 1.0" \
    --baseline 4.0 \
    --trials 3 \
    --tags "monty,optuna,baseline-probe" \
    --mlflow-uri http://127.0.0.1:5150
  ```
- **Linux / Noesis (Docker Compose + Air-Gapped Evolution Sandbox):**
  ```bash
  docker compose -f docker/compose.convergence.yml up -d
  docker compose -f docker/compose.convergence.yml --profile sandbox run --rm evolution-sandbox
  ```
