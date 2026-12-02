# Upstream Provenance Ledger (`sota-research-convergence`)

Every hosted platform, discovery optimizer, sandbox runtime, and verification oracle in this repository maps **1-to-1** to an SPDX-verified upstream open-source project (`0` unpinned placeholders, `0` custom dashboard servers, `0` self-invented backtest loops). See also the [Starred & Beyond SOTA Atlas](docs/STARRED_AND_BEYOND_ATLAS.md).

---

## 1. Active Single-Winner Matrix (`P1`–`P7`, `52` Winners)

| Plane | Winner ID | Upstream Repository | License | Role in Convergence Loop |
| :--- | :--- | :--- | :--- | :--- |
| **P1** | `skydiscover` | [skydiscover-ai/skydiscover](https://github.com/skydiscover-ai/skydiscover) | Apache-2.0 | Adaptive evolutionary algorithm & systems discovery (`AdaEvolve` / `EvoX`) inside sandbox |
| **P1** | `shinka-evolve` | [SakanaAI/ShinkaEvolve](https://github.com/SakanaAI/ShinkaEvolve) | Apache-2.0 | Sample-efficient evolutionary coding with novelty rejection & bandit LLM routing |
| **P1** | `autoresearch-ratchet` | [karpathy/autoresearch](https://github.com/karpathy/autoresearch) | MIT | Fixed-budget single-surface mutation + keep/revert ratchet discipline (`evaluate_ratchet`) |
| **P2** | `dspy` | [stanfordnlp/dspy](https://github.com/stanfordnlp/dspy) | MIT | Declarative cognitive signatures & programmatic module optimization |
| **P2** | `gepa` | [gepa-ai/gepa](https://github.com/gepa-ai/gepa) | MIT | Genetic-Pareto trace-reflective optimization integrated with `MLflow` |
| **P3** | `paper-qa` | [Future-House/paper-qa](https://github.com/Future-House/paper-qa) | Apache-2.0 | Citation-verified literature RAG & contradiction detection |
| **P3** | `openscholar` | [AkariAsai/OpenScholar](https://github.com/AkariAsai/OpenScholar) | Apache-2.0 | Grounded scientific literature synthesis benchmarked on `ScholarQABench` |
| **P3** | `xerj` | [xerj-org/xerj](https://github.com/xerj-org/xerj) | Apache-2.0 | Rust search/RAG server (`v1.0.0-rc.105`, `:9200`, `XERJ_EMBED_MODE=neural` `thenlper/gte-small`) indexing ADRs, contracts & dual memory JSONL |
| **P3** | `zensical` | [zensical/zensical](https://github.com/zensical/zensical) | MIT | Strict static docs portal (`v0.1.4`, `:8010`) hosting bounded MADR 4.0 ADRs, Atlas & tracks |
| **P3** | `codebase-memory-mcp` | [DeusData/codebase-memory-mcp](https://github.com/DeusData/codebase-memory-mcp) | MIT | Persistent AST/call-graph code intelligence MCP (`v0.12.1`) |
| **P3** | `mcp` | [modelcontextprotocol/python-sdk](https://github.com/modelcontextprotocol/python-sdk) | MIT | Official Model Context Protocol Python SDK (`FastMCP` direct stdio transport) |
| **P4** | `nautilus_trader` | [nautechsystems/nautilus_trader](https://github.com/nautechsystems/nautilus_trader) | LGPL-3.0-or-later | Single-engine `Sim == Paper == Live` trading parity (delegated to active public successor `noesis`) |
| **P4** | `hftbacktest` | [nkaz001/hftbacktest](https://github.com/nkaz001/hftbacktest) | MIT | Vectorized Rust L1/L2 queue-modeling replay (delegated to active public successor `noesis`) |
| **P4** | `polars` | [pola-rs/polars](https://github.com/pola-rs/polars) | MIT | Zero-copy Arrow columnar ETL & PIT feature tables |
| **P4** | `duckdb` | [duckdb/duckdb](https://github.com/duckdb/duckdb) | MIT | Embedded analytical SQL engine for pre-wall Parquet & ledger queries |
| **P5** | `inspect-ai` | [UKGovernmentBEIS/inspect_ai](https://github.com/UKGovernmentBEIS/inspect_ai) | MIT | Task-based safety/governance evaluation framework (`v0.3.292`) & `Inspect View` (`:7575`) |
| **P5** | `harbor` | [harbor-framework/harbor](https://github.com/harbor-framework/harbor) | Apache-2.0 | Multi-trial state-based container grading harness & RL/eval rollout engine (`Terminal-Bench 4.1.0`) |
| **P5** | `pydantic-monty` | [pydantic/monty](https://github.com/pydantic/monty) | MIT | Sub-millisecond Rust-isolated Python sandbox (`v1.7.0`) for untrusted code evaluation |
| **P5** | `microsandbox` | [superradcompany/microsandbox](https://github.com/superradcompany/microsandbox) | Apache-2.0 | Hardware-isolated `libkrun` microVM execution target for untrusted agent steps |
| **P5** | `openhands` | [OpenHands/OpenHands](https://github.com/OpenHands/OpenHands) | MIT | Sandboxed long-horizon engineering execution harness |
| **P5** | `promptfoo` | [promptfoo/promptfoo](https://github.com/promptfoo/promptfoo) | MIT | Declarative YAML policy-matrix & OWASP multi-model red-team CLI (`v0.126.0`) |
| **P5** | `skillevaluator` | [NVIDIA/SkillEvaluator](https://github.com/NVIDIA/SkillEvaluator) | Apache-2.0 | Offline multi-tier agent skill quality, deduplication & security auditor (`v1.2.1`) |
| **P6** | `dagster` | [dagster-io/dagster](https://github.com/dagster-io/dagster) | Apache-2.0 | Software-defined asset orchestration (`:3000`) & lineage graphs |
| **P6** | `mlflow` | [mlflow/mlflow](https://github.com/mlflow/mlflow) | Apache-2.0 | Cumulative trial `N` ledger, artifact registry & OTel traces (`:5000` / `:5050`) |
| **P6** | `optuna` | [optuna/optuna](https://github.com/optuna/optuna) | MIT | Multi-objective HPO storage paired with `optuna-dashboard` (`:8080`) |
| **P6** | `marimo` | [marimo-team/marimo](https://github.com/marimo-team/marimo) | Apache-2.0 | Reactive Python research & convergence workbench (`v0.26.0`, `:2718`) |
| **P6** | `prometheus` | [prometheus/prometheus](https://github.com/prometheus/prometheus) | Apache-2.0 | Time-series scraping of governance & ratchet gauges (`v3.2.1`, `:9090`) |
| **P6** | `prometheus-client` | [prometheus/client_python](https://github.com/prometheus/client_python) | Apache-2.0 | Official Python Prometheus exposition client (`:9464` in `telemetry.py`) |
| **P6** | `grafana` | [grafana/grafana](https://github.com/grafana/grafana) | AGPL-3.0 | Self-hosted observability dashboards (`v11.5.2`, `:3001`) backed by Prometheus |
| **P6** | `opentelemetry-sdk` | [open-telemetry/opentelemetry-python](https://github.com/open-telemetry/opentelemetry-python) | Apache-2.0 | Standard OpenTelemetry trace & metric instrumentation SDK |
| **P6** | `uv` | [astral-sh/uv](https://github.com/astral-sh/uv) | Apache-2.0 OR MIT | Deterministic Python 3.13 resolver (`v0.13.10`), `uv.lock` provenance & `uv audit` |
| **P6** | `orca` | [stablyai/orca](https://github.com/stablyai/orca) | MIT | Multi-model worktree & lane orchestrator (`v1.4.280`, `orca.yaml` + `convergence-lanes.yaml`) |
| **P6** | `pydantic` | [pydantic/pydantic](https://github.com/pydantic/pydantic) | MIT | Frozen Pydantic v2 typed contract schema engine (`contracts.py`) |
| **P7** | `skfolio` | [skfolio/skfolio](https://github.com/skfolio/skfolio) | BSD-3-Clause | `CombinatorialPurgedCV` (`MIN_CPCV_SAMPLES = 16`) |
| **P7** | `ml4t-diagnostic` | [ml4t/diagnostic](https://github.com/ml4t/diagnostic) | MIT | `DSR`, `PBO`, `MinTRL` multiple-testing falsification |
| **P7** | `arch` | [bashtage/arch](https://github.com/bashtage/arch) | NCSA | Hansen Superior Predictive Ability (`SPA`) bootstrap test |
| **P7** | `statsmodels` | [statsmodels/statsmodels](https://github.com/statsmodels/statsmodels) | BSD-3-Clause | Newey-West HAC autocorrelation-robust inference |
| **P7** | `hypothesis` | [HypothesisWorks/hypothesis](https://github.com/HypothesisWorks/hypothesis) | MPL-2.0 | Property-based fuzzing of fail-closed ratchet & risk invariants |
| **P7** | `pytest` | [pytest-dev/pytest](https://github.com/pytest-dev/pytest) | MIT | Automated verification & parity test runner |
| **P7** | `ruff` | [astral-sh/ruff](https://github.com/astral-sh/ruff) | MIT | Fast Python linting (incl. Bandit `S`) and formatting |
| **P7** | `ty` | [astral-sh/ty](https://github.com/astral-sh/ty) | MIT | Fast Rust-backed static Python type checker |
| **P7** | `ast-grep` | [ast-grep/ast-grep](https://github.com/ast-grep/ast-grep) | MIT | Structural AST enforcement against banned libraries & live broker ports |
| **P7** | `gitleaks` | [gitleaks/gitleaks](https://github.com/gitleaks/gitleaks) | MIT | Git history & working-tree secret scanner |
| **P7** | `shellcheck` | [koalaman/shellcheck](https://github.com/koalaman/shellcheck) | GPL-3.0 | Static analysis across host & CI shell scripts |
| **P7** | `doubleml` | [DoubleML/doubleml-for-py](https://github.com/DoubleML/doubleml-for-py) | BSD-3-Clause | Debiased / orthogonal double machine learning causal effect estimation |
| **P7** | `mapie` | [scikit-learn-contrib/MAPIE](https://github.com/scikit-learn-contrib/MAPIE) | BSD-3-Clause | Distribution-free conformal prediction intervals & uncertainty control |
| **P7** | `z3` | [Z3Prover/z3](https://github.com/Z3Prover/z3) | MIT | SMT theorem prover backing formal contract verification |
| **P7** | `crosshair` | [pschanely/CrossHair](https://github.com/pschanely/CrossHair) | MIT | Symbolic execution verifier for Python contracts & numeric bounds |
| **P7** | `trivy` | [aquasecurity/trivy](https://github.com/aquasecurity/trivy) | Apache-2.0 | Lockfile (`uv.lock`), filesystem & IaC (`docker/`) CVE scanner |
| **P7** | `osv-scanner` | [google/osv-scanner](https://github.com/google/osv-scanner) | Apache-2.0 | Google OSV second-opinion lockfile CVE scanner |
| **P7** | `syft` | [anchore/syft](https://github.com/anchore/syft) | Apache-2.0 | CycloneDX SBOM generator over locked dependencies |
| **P7** | `zizmor` | [zizmorcore/zizmor](https://github.com/zizmorcore/zizmor) | MIT | Static security analyzer for `.github/workflows/*.yml` |

---

## 2. Quarantined & Explicitly Refused Hazards

| Project / Pattern | Reason Refused | Safe Alternative Used |
| :--- | :--- | :--- |
| `microsoft/RD-Agent` | Executes LLM-generated code on host shell without air-gap or DSR/PBO gate | Extract search concepts only; run `SkyDiscover`/`ShinkaEvolve` inside `evolution-sandbox` (`network_mode: none`) + `pydantic-monty` |
| `AI4Finance-Foundation/FinRL` / `FinGPT` | RL toy gyms fail 2x NBBO costs and lack pre-wall CPCV/DSR falsification | Delegate trading evaluation strictly to `noesis` (`NautilusTrader v2` + `hftbacktest`) |
| `CrewAI` / conversational `AutoGen` / `deepeval` | Unbounded token-burning chat loops or overlapping eval harnesses | Deterministic `Dagster` assets + `Orca` lanes + `Inspect AI` / `Harbor` / `Promptfoo` |
| `wandb` / `clearml` / `neptune` / `prefect` | Cloud/overlapping experiment trackers or orchestrators duplicating `MLflow 3` & `Dagster` | Self-hosted loopback `MLflow 3` (`:5000` / `:5050`) + `Dagster` (`:3000`) |
| `streamlit` / `dash` / `gradio` / custom `FastAPI` / `Flask` / `Starlette` UI | Hand-written or overlapping web UI servers | Official `Marimo` (`:2718`), `Zensical` (`:8010`), `Grafana` (`:3001`), `Optuna` (`:8080`), `Inspect View` (`:7575`) |
| `yfinance` / `backtrader` / `vectorbt` / `zipline` / `mlfinlab` / `pypfopt` / `riskfolio-lib` | Non-PIT retail data, duplicated backtest loops, or unpinned portfolio overlaps | `noesis` pre-wall Parquet lake + `NautilusTrader v2` + `skfolio` + `ml4t-diagnostic` |
| `poetry` / `pipenv` / `conda` / `pip-tools` | Overlapping Python environment/package managers | Single deterministic `astral-sh/uv` resolver & `uv.lock` |
| `claude-squad` / `Archon` | Overlapping multi-agent worktree managers | Official `stablyai/orca` lane & worktree orchestrator (`orca.yaml` + `convergence-lanes.yaml`) |
| `black` / `isort` / `flake8` / `bandit` / `mypy` / `pyright` | Slow overlapping formatters, linters, and type checkers | `astral-sh/ruff` (incl. Bandit `S` + import sorting) + `astral-sh/ty` + `ast-grep` |
| `treeverse/lakeFS` (`BSL-1.1`) / `Arize-ai/phoenix` (`ELv2`) / `NX-AI/tirex` (custom) | Non-OSI source-available or proprietary licenses incompatible with OSI firewall | Exclude from active runtime imports; use `DuckDB` / `Polars` / `MLflow 3` / `OpenTelemetry` |

---

## 3. SPDX License Firewall & Sandbox Isolation

1. **OSI Permissive & Weak-Copyleft Active Runtime Policy:** All active Python libraries and runtime dependencies must carry OSI-approved permissive or weak-copyleft licenses (`MIT`, `Apache-2.0`, `BSD-3-Clause`, `MPL-2.0`, `NCSA`, `LGPL-3.0-or-later`). Source-available or custom non-OSI licenses (`BSL-1.1`, `ELv2`, `SSPL-1.0`, `Proprietary`) are strictly forbidden in active runtime imports.
2. **Process-Isolated Copyleft Tools:** `grafana` (`AGPL-3.0`) runs strictly as an isolated loopback service container (`127.0.0.1:3001`) and is never imported or linked as a Python library. `shellcheck` (`GPL-3.0`) runs strictly as an external static-analysis CLI on `scripts/*.sh`.
3. **Zero-Trust Sandbox & Broker Isolation:** `evolution-sandbox` enforces `network_mode: none`, `read_only: true`, `cap_drop: [ALL]`, `security_opt: [no-new-privileges:true]`, `user: "1000:1000"`, and narrowed `../topics:/workspace/topics:ro`. Mac host portals strictly enforce `MAC_BROKER_PORTS=0` (`single_active_broker_host: Noesis`).

## Verification runner and Track A wire contract

The repository configures prek 0.5.12 (MIT) in `prek.toml`. Its built-in checks validate TOML, JSON and merge markers. Python lint and formatting use the project's locked Ruff. [prek source at the verified revision](https://github.com/j178/prek/tree/5070d935fbb405eeeb28f95a7e745d2e65120492)

The research exporter uses the Pydantic v2 input model, ranking function and output serializer from Noesis commit `b7ee85e5bdc470a42f95c66f7e530a603361b743`. The exporter's separate uv script lock keeps the Noesis dependency tree outside the general research environment. [Noesis ADR-0035](https://github.com/seathatflowsinourveins/noesis/blob/b7ee85e5bdc470a42f95c66f7e530a603361b743/docs/adr/ADR-0035.md)

**Pin move `a93c4782` to `b7ee85e5` (2026-12-01): not behaviour-neutral.** Run through the locked exporter at both pins, stdout is byte-identical for every input both accept, and `tests/test_conviction_export.py` pins the output shape and risk-kernel hash. Upstream input handling changed in three ways, and the exporter closes two of them. (1) `hold_days_estimate` and `unprotected_shares_count` are now strict integers; the old pin coerced numeric strings, floats and booleans. (2) The new pin trims whitespace around `prewall_cutoff_date` and accepts the date. The exporter refuses any cutoff that is not exactly `YYYY-MM-DD`, as the old pin did; this is deliberately stricter than the pinned upstream. (3) `ConvictionSignalInput` gained an optional `catalyst_factor`. A factor has no SEC acceptance timestamp and changed both rank and leverage when it was let through, so the exporter refuses a factor object and treats an explicit `null` as no factor; the old pin refused the key itself. The trading-side lead's read-only report on Noesis confirms that effect and adds that the factor's own `as_of_ns` is not compared with the signal's. Importing the new pin also reads `TIER0_PREWALL_CUTOFF`: a malformed or post-wall value aborts the import with a traceback, a valid earlier value does not narrow the export, and the old pin ignored the variable. The exporter therefore checks `MAC_BROKER_PORTS` before it imports Noesis. Not verified here, because this repository does not read Noesis source: per the lead's report, the trimming is an untested side effect and the model keeps the untrimmed string, `risk.py` and ADR-0035 are unchanged between the pins, and the import and ranking path make no network, subprocess or file-write call; per the original sync author's analysis, the upstream changes are noesis #170, #179 and #183.

The offline inbound backtest manifest verifier (`scripts/verify_backtest_manifest.py`, `scripts/backtest_manifest_types.py`, `scripts/backtest_manifest_schema.py`, `scripts/backtest_manifest_io.py`, `scripts/backtest_manifest_pit.py`, `scripts/backtest_manifest_gates.py`, `scripts/backtest_manifest_stats.py`, `scripts/backtest_manifest_eval.py`, `scripts/backtest_manifest_pair.py`, `scripts/backtest_manifest_prereg.py`) implements the [ADR-0011](docs/adr/ADR-0011-inbound-backtest-evidence-and-consumer-contract.md) consumer contract with direct imports limited to the Python standard library, already-pinned `pydantic`, and repository `sota_convergence` contracts (note that importing `sota_convergence` eagerly imports already-pinned `PyYAML` and `pydantic_monty` through `src/sota_convergence/__init__.py`; `0` new third-party dependencies are added, `0` network calls, `0` market rows, `MAC_BROKER_PORTS=0`). It verifies raw-byte SHA-256 pins, evaluates all seven mandatory `TRADING` gates with stricter-wins consumer and producer thresholds, distinguishes paired `FIT` + disjoint pre-wall `HOLDOUT` gate admission (`paired_admission_passed`) from `export_eligible` (which stays `false` with `fit_keep_verified=false` in S3 standalone/advisory mode because no recorded FIT `KEEP` attestation exists), and emits deterministic `compounding.backtest-verdict.v1` advisory JSON via parent-bound `dir_fd` atomic no-clobber output without mutating manifests, ledgers, or conviction exports.

The Marimo workbench reads paired S3 verdicts from a trusted local writer through `scripts/backtest_receipt_store.py`. Pinned Pydantic (MIT) schemas validate the wire format. The loader checks the reported FIT and HOLDOUT measurements against their effective thresholds and reconciles cell and pair outcomes. The table includes declined admissions. S3 computes the source digests. The workbench receives the digests and cell roster from the unsigned verdict and does not independently re-hash the source manifests. ADR-0011 defers signatures.

The pinned Track A consumer pre-registration contract (`configs/trading_prereg.v1.json`, schema `tier0.compounding-trading-prereg.v1`, sealed under `SOTA_CONVERGENCE_MANIFEST.json` `inputs_sha256["trading_prereg_v1"]`) fixes the `<= 2026-10-15` pre-wall cutoff, UTC-day-disjoint `FIT` (`2024-01-31..2026-10-01`, `<= 1790899199999999999`) and 10-session `HOLDOUT` (`2026-10-02..2026-10-15`) windows, pinned strategy definition/parameter digests, 6 registered cells (`legs.{ignition,reversal}.{long,short,combined}` with SHORT/COMBINED fail-closed while borrow/locate is unmodeled), 5-bar early-entry control, and ADR-0011 `ConsumerConfig` thresholds (`pbo_max=0.25`, `dsr_min=0.95`, `spa_alpha=0.05`). Passing `--prereg-file configs/trading_prereg.v1.json` to `scripts/verify_backtest_manifest.py` derives `expected_prereg_sha256` from the exact file bytes, authenticates `ConsumerConfig` with a per-process content-bound HMAC, enforces per-cell strategy/direction bindings and stricter-wins overrides, and emits `prereg_enforced: true`. S3 paired verdicts and `scripts/backtest_receipt_store.py` remain strictly advisory (`export_eligible=false`); `evaluate_ratchet` in `src/sota_convergence/ratchet.py` is the single authoritative `TRADING` `KEEP`/`REVERT` gate, requiring explicit `MAC_BROKER_PORTS=0`, fail-closed IPv4+IPv6 loopback broker probes, a per-process content-bound HMAC-authenticated `VerifiedPairedReceipt` minted exclusively by live in-process S3+S4 verification of paired source `(fit_manifest.json, holdout_manifest.json)` manifests against externally reviewed FIT/HOLDOUT SHA-256 pins (`--expected-fit-sha256`/`--expected-holdout-sha256` or `COMPOUNDING_EXPECTED_FIT_SHA256`/`COMPOUNDING_EXPECTED_HOLDOUT_SHA256`) and the sealed `configs/trading_prereg.v1.json` in `scripts/backtest_manifest_prereg.py`, exact sealed `prereg_sha256` parity, and strictly improving finite non-boolean ratchet scores (`candidate_score > baseline_score`).
