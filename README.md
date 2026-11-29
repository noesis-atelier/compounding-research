# sota-research-convergence

**Dual-Machine Self-Hosted 7-Plane SOTA Research Convergence Framework** spanning three practice tracks:

1. **Trading & Quantitative Falsification (`TRADING`)** — Delegates simulation/execution to active public Tier-0 successor `noesis` (`seathatflowsinourveins/noesis`; archived historical baseline `tier0-quant`, `<= 2026-10-15` PIT wall, `NautilusTrader v2` + `hftbacktest`, 6-gate CPCV/DSR/PBO/SPA/HAC falsification, `Decimal` Rule-612 invariants, `MAC_BROKER_PORTS=0`).
2. **Architecture, Repos & Bounded MADR 4.0 ADRs (`ARCHITECTURE_ADR`)** — Disjoint `P1`–`P7` winners (`upstream-map.toml`), delete-to-add LOC ratchet (`<= 1,200` prod LOC, `<= 350` per module), `1..12` bounded ADRs, deterministic SHA-256 manifest, `ruff`, `ty`, `ast-grep`, `shellcheck`, `zensical`, `gitleaks`.
3. **General-Purpose Autonomous Research (`GENERAL_RESEARCH`)** — `PaperQA2` / `OpenScholar` grounding, `XERJ` dual ideation/experimentation memory, `SkyDiscover` / `ShinkaEvolve` + Karpathy fixed-budget ratchet, `DSPy` + `GEPA` Pareto trace reflection, `pydantic-monty` / `--network=none` sandboxes, `Harbor` + `Inspect AI`, `MLflow 3` + `Dagster` + `Optuna` + `Marimo`.

## Quickstart

```bash
uv sync --python 3.13
make check
```

### Seamless Project Harness & `Makefile` Shortcuts

- **Project Harness:** Includes [.mcp.json](.mcp.json) (`codebase-memory` + `xerj`), [CLAUDE.md](CLAUDE.md), `.claude/` rules & slash workflows (`/converge-topic`, `/converge-check`, `/converge-host`), minimal Orca `1.4.280` [orca.yaml](orca.yaml) + [convergence-lanes.yaml](convergence-lanes.yaml), `.agents/skills/` (`4` `skillevaluator`-verified skills), and `topics/` starter templates (`topics/_template/`).
- **Mac M5 Max Coexistence (`OFFSET=200` default, `MAC_BROKER_PORTS=0`):**
  ```bash
  make up        # start all 7 portals (:8210, :5250, :3200, :8280, :7775, :2918, shared xerj :9200)
  make status    # verify HTTP 200 & MAC_BROKER_PORTS=0
  make index     # index repo into XERJ (--prefix convergence)
  ```
- **Start a New Topic & Run a Fail-Closed Campaign:**
  ```bash
  make topic TOPIC=my-topic
  make campaign TOPIC=sota-general-baseline CLUSTER=general-algorithm-search
  ```
- **Provision a Privacy-Isolated General Research Lab (`chmod 700`, `0` Git remotes, private CBM & XERJ):**
  ```bash
  make isolate-workspace SLUG=ai-systems-lab OFFSET=400 \
    TITLE="AI & Agentic Systems Lab" INITIAL_TOPIC=agentic-harness-baseline CLUSTER=ai-agentic-systems
  ```
- **Linux / Noesis (Docker Compose + Air-Gapped Evolution Sandbox):**
  ```bash
  docker compose -f docker/compose.convergence.yml up -d
  docker compose -f docker/compose.convergence.yml --profile sandbox run --rm evolution-sandbox
  ```
