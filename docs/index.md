# SOTA Research Convergence (`7` Planes x `3` Practice Tracks)

A standalone, ultra-lean, self-hosted **research convergence workbench** uniting the late-2026 frontier across three distinct practice domains without duplicating live trading execution or inventing bespoke servers:

1. **[Track A: Trading & Pre-Wall Falsification](tracks/TRADING_CONVERGENCE.md)** — Connects cleanly to `tier0-quant` (`<= 2026-10-15` causal PIT wall, `NautilusTrader v2` + Rust `hftbacktest`, 6-gate CPCV/DSR/PBO/SPA/HAC falsification, `Decimal` Rule-612 risk, `MAC_BROKER_PORTS=0`).
2. **[Track B: Architecture, Repositories & Bounded ADRs](tracks/ARCHITECTURE_ADR_CONVERGENCE.md)** — Zero-overlap single-winner governance (`upstream-map.toml` & [Starred & Beyond SOTA Atlas](STARRED_AND_BEYOND_ATLAS.md)), delete-to-add LOC ratchets, bounded `1..12` MADR 4.0 ADRs, deterministic SHA-256 manifests, and AST/static/secret gates.
3. **[Track C: General-Purpose Autonomous Research](tracks/GENERAL_RESEARCH_CONVERGENCE.md)** — Citation-verified literature grounding (`PaperQA2` / `OpenScholar`), sample-efficient evolutionary coding (`SkyDiscover` / `ShinkaEvolve`), reflective Pareto optimization (`DSPy` + `GEPA`), hardware/Rust sandboxes (`pydantic-monty` / `microsandbox` / Docker `network_mode: none`), multi-trial grading (`Harbor` + `Inspect AI`), and reactive `Marimo` workbenches.

---

## Closed-Loop Convergence Architecture

```mermaid
flowchart TD
    M["P3: World Model, PaperQA2/OpenScholar, XERJ Dual Memory"] --> S["P1/P2: SkyDiscover / ShinkaEvolve + DSPy / GEPA Pareto"]
    S --> B["P5: pydantic-monty / microsandbox / Harbor (network=none)"]
    B --> O["P7: Immutable Track Oracle (6-Gate Quant / AST+Z3 / Multi-Trial Eval)"]
    O --> L["P6: MLflow 3 (True Trial N) + Dagster + Optuna + Marimo"]
    L -->|"FAIL or <= baseline: distill failure fingerprint"| M
    L -->|"PASS + strict gain: Ratchet KEEP / Escalate HITL"| G["Sealed Evidence & Bounded MADR 4.0 ADR"]
```

---

## Self-Hosted Dual-Machine Portals

All hosted convergence portals run strictly on **loopback (`127.0.0.1`)** using unmodified upstream software (`0` custom HTML/JS dashboards). See [Dual-Machine Hosting Topology](HOSTING_TOPOLOGY.md).

| Platform | Purpose | Linux / Noesis Docker | Mac M5 Max Native |
| :--- | :--- | :--- | :--- |
| **Zensical** | Static ADR & convergence portal | `:8010` | `:8010` |
| **MLflow 3** | Cumulative trial `N` ledger & traces | `:5000` | `:5050` |
| **Dagster** | Asset lineage & track pipelines | `:3000` | `:3000` |
| **Optuna Dashboard** | Multi-objective HPO & Pareto fronts | `:8080` | `:8080` |
| **Inspect View** | Deterministic eval logs & probes | `:7575` | `:7575` |
| **Marimo** | Reactive convergence workbench | `:2718` | `:2718` |
| **XERJ** | Rust RAG & dual memory search | `:9200` | `:9200` |
| **Prometheus** | Scrape telemetry gauges (`telemetry-exporter`) | `:9090` | Docker profile |
| **Grafana** | Observability dashboards | `:3001` | Docker profile |
| **Evolution Sandbox** | Air-gapped `shinka` + `skydiscover` + `gepa` + `monty` | `--profile sandbox` (`network=none`) | `pydantic-monty` local |
