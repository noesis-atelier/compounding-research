# Upstream Provenance Ledger (`sota-research-convergence`)

Every hosted platform, discovery optimizer, sandbox runtime, and verification oracle in this repository maps **1-to-1** to an SPDX-verified upstream open-source project (`0` unpinned placeholders, `0` custom dashboard servers, `0` self-invented backtest loops).

---

## 1. Active Single-Winner Matrix (`P1`–`P7`)

| Plane | Winner ID | Upstream Repository | License | Role in Convergence Loop |
| :--- | :--- | :--- | :--- | :--- |
| **P1** | `skydiscover` | `skydiscover-ai/skydiscover` | Apache-2.0 | Adaptive evolutionary algorithm & systems discovery (`AdaEvolve` / `EvoX`) inside sandbox |
| **P1** | `shinka-evolve` | `SakanaAI/ShinkaEvolve` | Apache-2.0 | Sample-efficient evolutionary coding with novelty rejection & bandit LLM routing |
| **P1** | `autoresearch-ratchet` | Karpathy pattern (`eval.py` + Git ratchet) | MIT | Fixed-budget single-surface mutation + keep/revert discipline (`evaluate_ratchet`) |
| **P2** | `dspy` | `stanfordnlp/dspy` | MIT | Declarative cognitive signatures & programmatic module optimization |
| **P2** | `gepa` | `gepa-ai/gepa` | MIT | Genetic-Pareto trace-reflective optimization integrated with `MLflow` |
| **P3** | `paper-qa` | `Future-House/paper-qa` | Apache-2.0 | Citation-verified literature RAG & contradiction detection |
| **P3** | `openscholar` | `AkariAsai/OpenScholar` | Apache-2.0 | Grounded scientific literature synthesis benchmarked on `ScholarQABench` |
| **P3** | `xerj` | `xerj-org/xerj` (`v1.0.0-rc.104`) | Apache-2.0 | Rust search/RAG server (`:9200`) indexing ADRs, contracts & dual memory JSONL |
| **P3** | `zensical` | `zensical/zensical` | MIT | Strict static docs portal (`:8010`) hosting bounded MADR 4.0 ADRs & tracks |
| **P4** | `nautilus_trader` | `nautechsystems/nautilus_trader` | LGPL-3.0-or-later | Single-engine `Sim == Paper == Live` trading parity (delegated to `tier0-quant`) |
| **P4** | `hftbacktest` | `nkaz001/hftbacktest` | MIT | Vectorized Rust L1/L2 queue-modeling replay (delegated to `tier0-quant`) |
| **P4** | `polars` | `pola-rs/polars` | MIT | Zero-copy Arrow columnar ETL & PIT feature tables |
| **P4** | `duckdb` | `duckdb/duckdb` | MIT | Embedded analytical SQL engine for pre-wall Parquet & ledger queries |
| **P5** | `inspect-ai` | `UKGovernmentBEIS/inspect_ai` | MIT | Task-based safety/governance evaluation framework & `Inspect View` (`:7575`) |
| **P5** | `harbor` | `harbor-framework/harbor` | Apache-2.0 | Multi-trial state-based container grading harness & RL/eval rollout engine |
| **P5** | `pydantic-monty` | `pydantic/monty` | MIT | Sub-millisecond Rust-isolated Python sandbox for untrusted code evaluation |
| **P5** | `microsandbox` | `superradcompany/microsandbox` | Apache-2.0 | Hardware-isolated `libkrun` microVM execution target for untrusted agent steps |
| **P5** | `openhands` | `OpenHands/OpenHands` | MIT | Sandboxed long-horizon engineering execution harness |
| **P6** | `dagster` | `dagster-io/dagster` | Apache-2.0 | Software-defined asset orchestration (`:3000`) & lineage graphs |
| **P6** | `mlflow` | `mlflow/mlflow` (`>= 3.18.0`) | Apache-2.0 | Cumulative trial `N` ledger, artifact registry & OTel traces (`:5000` / `:5050`) |
| **P6** | `optuna` | `optuna/optuna` + `optuna-dashboard` | MIT | Multi-objective HPO storage & loopback dashboard (`:8080`) |
| **P6** | `marimo` | `marimo-team/marimo` | Apache-2.0 | Reactive Python research & convergence workbench (`:2718`) |
| **P6** | `prometheus` | `prometheus/prometheus` (`v3.2.1`) | Apache-2.0 | Time-series scraping of governance & ratchet gauges (`:9090`) |
| **P6** | `grafana` | `grafana/grafana` (`v11.5.2`) | AGPL-3.0 | Self-hosted observability dashboards (`:3001`) backed by Prometheus |
| **P6** | `opentelemetry-sdk` | `open-telemetry/opentelemetry-python` | Apache-2.0 | Standard trace & metric instrumentation |
| **P7** | `skfolio` | `skfolio/skfolio` | BSD-3-Clause | `CombinatorialPurgedCV` (`MIN_CPCV_SAMPLES = 16`) |
| **P7** | `ml4t-diagnostic` | `stefan-jansen/ml4t-diagnostic` | MIT | `DSR`, `PBO`, `MinTRL` multiple-testing falsification |
| **P7** | `arch` | `bashtage/arch` | NCSA | Hansen Superior Predictive Ability (`SPA`) bootstrap test |
| **P7** | `statsmodels` | `statsmodels/statsmodels` | BSD-3-Clause | Newey-West HAC autocorrelation-robust inference |
| **P7** | `hypothesis` | `HypothesisWorks/hypothesis` | MPL-2.0 | Property-based fuzzing of fail-closed ratchet & risk invariants |
| **P7** | `pytest` | `pytest-dev/pytest` | MIT | Automated verification & parity test runner |
| **P7** | `ruff` | `astral-sh/ruff` | MIT | Fast Python linting (incl. Bandit `S`) and formatting |
| **P7** | `ty` | `astral-sh/ty` | MIT | Fast Rust-backed static Python type checker |
| **P7** | `ast-grep` | `ast-grep/ast-grep` | MIT | Structural AST enforcement against banned libraries & live broker ports |
| **P7** | `gitleaks` | `gitleaks/gitleaks` | MIT | Git history & working-tree secret scanner |
| **P7** | `shellcheck` | `koalaman/shellcheck` | GPL-3.0 | Static analysis across host & CI shell scripts |

---

## 2. Quarantined & Explicitly Refused Hazards

| Project / Pattern | Reason Refused | Safe Alternative Used |
| :--- | :--- | :--- |
| `microsoft/RD-Agent` | Executes LLM-generated code on host shell without air-gap or DSR/PBO gate | Extract search concepts only; run `SkyDiscover`/`ShinkaEvolve` inside `evolution-sandbox` (`network_mode: none`) + `pydantic-monty` |
| `AI4Finance-Foundation/FinRL` | RL toy gyms fail 2x NBBO costs and lack pre-wall CPCV/DSR falsification | Delegate trading evaluation strictly to `tier0-quant` (`NautilusTrader v2` + `hftbacktest`) |
| `CrewAI` / conversational `AutoGen` | Unbounded token-burning chat loops with weak determinism & state control | Deterministic `Dagster` assets + `Orca` lanes + `Inspect AI` / `Harbor` state grading |
| `wandb` / `clearml` / `neptune` | Cloud/overlapping experiment trackers duplicating self-hosted `MLflow 3` | Self-hosted loopback `MLflow 3` (`:5000` / `:5050`) |
| `streamlit` / `dash` / `gradio` / custom `FastAPI` UI | Hand-written or overlapping web UI servers | Official `Marimo` (`:2718`), `Zensical` (`:8010`), `Grafana` (`:3001`), `Optuna` (`:8080`), `Inspect View` (`:7575`) |
| `yfinance` / `backtrader` / `vectorbt` / `mlfinlab` | Non-PIT retail data, duplicated backtest loops, or unpinned overlaps | `tier0-quant` pre-wall Parquet lake + `NautilusTrader v2` + `skfolio` + `ml4t-diagnostic` |
