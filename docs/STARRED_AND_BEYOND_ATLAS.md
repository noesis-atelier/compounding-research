# Starred & Beyond SOTA Convergence Atlas (`223` Disjoint Repositories)

This Atlas serves as the single authoritative provenance catalog for `sota-research-convergence`. Every repository is partitioned into **6 mutually exclusive classification buckets** across **7 orthogonal architectural planes (`P1`–`P7`)**, reconciling all `52` active winners (`UPSTREAM.md` 1-to-1 bijection), all `16` active `~/Documents/upstream/PINS.md` Track-A shelf repositories (plus `2` purged banned overlaps `quantstats`/`vectorbt`), `48` starred high-conviction watch anchors, `54` late-2026 beyond-starred frontier expansion candidates, `47` retired/banned overlaps, and `12` refused safety or license-firewall hazards (`0` duplicate slugs, `0` unpinned placeholders, `0` custom HTML/JS).

---

## 1. Executive Census

| Bucket | Count | Scope & Governance Rule |
| :--- | :---: | :--- |
| **`ACTIVE_WINNER`** | `52` | Disjoint active single-winners across `P1`–`P7` (`3+2+6+4+7+11+19`), 1-to-1 with `upstream-map.toml` & `UPSTREAM.md` Section 1 |
| **`TRACK_A_PINNED_REF`** | `10` | Remaining Track-A delegated `~/Documents/upstream/PINS.md` & historical shelf repos (`7` active pins sit in `ACTIVE_WINNER`, `9` active pins + `1` purged `quantstats` sit here, `1` purged `vectorbt` sits in `RETIRED_OVERLAP` = `16/16` active + `2` purged) |
| **`EARNED_TRIGGER_WATCH`** | `48` | Starred high-conviction frontier anchors across `P1`–`P7` promoted only when empirical upgrade triggers fire |
| **`BEYOND_STARRED_FRONTIER`** | `54` | Verified non-archived late-2026 beyond-starred frontier expansion candidates in Section 3b (`0` unstarred active winners in Section 3a) |
| **`RETIRED_OVERLAP`** | `47` | Superseded or overlapping tools blocked by `rejected_overlaps` and `ast-grep` rules |
| **`REFUSED_HAZARD`** | `12` | Unsandboxed host-execution, non-PIT, live-bot, or non-OSI (`BSL-1.1`, `ELv2`, custom) license-firewall exclusions |
| **Total Unique Slugs** | **`223`** | **Strictly disjoint (`0` duplicates across all 6 buckets)** |

---

## 2. Seven-Plane Convergence Rationale Matrix (`P1`–`P7`)

| Plane | Active Winners | Starred & Beyond Frontier | Zero-Overlap Rationale & Promotion Trigger |
| :--- | :--- | :--- | :--- |
| **P1** | `skydiscover`, `shinka-evolve`, `autoresearch-ratchet` | `openevolve` | Adaptive evolutionary island search + novelty rejection + single-surface keep/revert ratchet inside `network_mode: none`; promote `openevolve` only for multi-language kernel discovery |
| **P2** | `dspy`, `gepa` | `verifiers` | Declarative signatures + trace-reflective Pareto optimization logged to cumulative `MLflow` trial `N`; avoids manual prompt guessing |
| **P3** | `paper-qa`, `openscholar`, `xerj`, `zensical`, `codebase-memory-mcp`, `mcp` | `context7`, `qdrant-client` | Grounded literature synthesis, `XERJ :9200` dual memory, strict `Zensical :8010` portal, persistent AST code graph (`codebase-memory-mcp`), and official `mcp` stdio SDK (`mkdocs`/`bespoke-rag-store` banned) |
| **P4** | `nautilus_trader`, `hftbacktest`, `polars`, `duckdb` | `iceberg`, `Daft`, `ibis`, `RustQuant`, `aeron`, `simple-binary-encoding`, `LOBS5`, `QuantLib`, `svi-py`, `pyvolr`, `databento-python` | Trading execution parity delegated strictly to `noesis` (`<= 2026-10-15`); columnar ETL/SQL via `polars` + `duckdb` (`rdagent`, `finrl`, `yfinance`, `backtrader`, `vectorbt`, `zipline` banned) |
| **P5** | `inspect-ai`, `harbor`, `pydantic-monty`, `microsandbox`, `openhands`, `promptfoo`, `skillevaluator` | `SWE-bench`, `garak`, `firecracker`, `gvisor`, `libkrun`, `terminal-bench-1`, `cocoon` | Rust-isolated `pydantic-monty`, `libkrun` `microsandbox`, `Harbor` state grading, `Inspect AI :7575`, `Promptfoo` red-team matrix, and `SkillEvaluator` (`deepeval`, `crewai`, `autogen` banned) |
| **P6** | `dagster`, `mlflow`, `optuna`, `marimo`, `prometheus`, `prometheus-client`, `grafana`, `opentelemetry-sdk`, `uv`, `orca`, `pydantic` | `nix`, `pixi`, `python-build-standalone`, `fastmcp`, `pydantic-ai`, `opencode`, `codex-action`, `run-gemini-cli`, `langfuse`, `restate` (`BSL-1.1` watch), `dbos-transact-py`, `tempo`, `pyroscope`, `VictoriaMetrics`, `dagger`, `evidence`, `ag-grid`, `finos-workspace-plugins` | Self-hosted loopback portals (`:3000`, `:5000/:5050`, `:8080`, `:2718`, `:9090`, `:3001`), deterministic `uv`, multi-model `orca`, frozen `pydantic` contracts (`wandb`, `prefect`, `streamlit`, `dash`, `fastapi`, `poetry`, `claude-squad` banned) |
| **P7** | `skfolio`, `ml4t-diagnostic`, `arch`, `statsmodels`, `hypothesis`, `pytest`, `ruff`, `ty`, `ast-grep`, `gitleaks`, `shellcheck`, `doubleml`, `mapie`, `z3`, `crosshair`, `trivy`, `osv-scanner`, `syft`, `zizmor` | `cuopt`, `Ax`, `arviz`, `pytabkit`, `evidently`, `skchange`, `toto`, `shapiq`, `scoringrules`, `semgrep`, `cosign`, `deptry`, `kani`, `opa`, `slsa-verifier` | 6-gate quantitative falsification, causal/conformal (`doubleml`, `mapie`), SMT/symbolic (`z3`, `crosshair`), static/AST hygiene (`ruff`, `ty`, `ast-grep`, `shellcheck`), and supply-chain gates (`trivy`, `osv-scanner`, `syft`, `zizmor`, `gitleaks`) |

---

## 3. Late-2026 Beyond-Starred SOTA Frontier Registry

### 3a. Active Beyond-Starred Winners Integrated in CI

*(None — 100% of all `52` active `P1`–`P7` winners are registered in `ACTIVE_WINNER`.)*

| Upstream Repo | Plane | Role |
| :--- | :--- | :--- |
| *(none)* | — | All `52` active winners reside in `ACTIVE_WINNER` |

### 3b. Verified Late-2026 Frontier Expansion Candidates (`BEYOND_STARRED_FRONTIER`)

| Plane | Beyond-Starred Repo | Capability | Promotion Trigger |
| :--- | :--- | :--- | :--- |
| **P1** | [algorithmicsuperintelligence/openevolve](https://github.com/algorithmicsuperintelligence/openevolve) | Multi-language evolutionary kernel search | Multi-language kernel optimization inside `evolution-sandbox` |
| **P3** | [upstash/context7](https://github.com/upstash/context7) | Version-exact live library documentation MCP | Docs grounding gaps across rapidly moving SDKs |
| **P3** | [qdrant/qdrant-client](https://github.com/qdrant/qdrant-client) | High-dimensional filtered hybrid vector retrieval client (`qdrant-client==1.20.0`, `Apache-2.0`) | Filtered `4096d` HNSW retrieval on Noesis exceeding embedded `XERJ`/`LanceDB` per `ADR-0008` |
| **P4** | [apache/iceberg](https://github.com/apache/iceberg) | ACID time-travel lakehouse table format | Multi-petabyte PIT snapshot governance |
| **P4** | [Eventual-Inc/Daft](https://github.com/Eventual-Inc/Daft) | Distributed Rust-backed multimodal dataframe engine | Multi-node Parquet/Arrow scaling beyond single-host `polars` |
| **P4** | [ibis-project/ibis](https://github.com/ibis-project/ibis) | Portable backend-agnostic dataframe SQL IR | Cross-engine query federation over `duckdb` + `polars` |
| **P4** | [avhz/RustQuant](https://github.com/avhz/RustQuant) | Rust quantitative finance & stochastic pricing primitives | Verified Rust pricing extensions inside `noesis` |
| **P4** | [aeron-io/aeron](https://github.com/aeron-io/aeron) | Deterministic ultra-low-latency IPC/UDP messaging | Sub-millisecond feed-to-engine transport benchmarks |
| **P4** | [aeron-io/simple-binary-encoding](https://github.com/aeron-io/simple-binary-encoding) | Zero-copy SBE wire encoding | Binary market-data codec parity testing |
| **P4** | [peernagy/LOBS5](https://github.com/peernagy/LOBS5) | State-space limit order book generative simulator | Synthetic L2 order-flow stress testing |
| **P4** | [lballabio/QuantLib](https://github.com/lballabio/QuantLib) | C++/Python quantitative pricing engine (`QuantLib==1.44`, `BSD-3-Clause`) | Dupire Local Vol, Heston & FD American options calibration inside `noesis` per `ADR-0007` |
| **P4** | [marwinsteiner/pysvi](https://github.com/marwinsteiner/pysvi) | SSVI/eSSVI arbitrage-free volatility surface calibration (`svi-py==1.2.0`, `MIT`) | Static no-arbitrage surface validation (calendar monotonicity + Durrleman `g(k) >= 0`) per `ADR-0007` |
| **P4** | [yipjunkai/pyvolr](https://github.com/yipjunkai/pyvolr) | Rust/Rayon vectorized Black-Scholes IV & Greeks (`pyvolr==0.1.7`, `MIT OR Apache-2.0`) | High-throughput OPRA chain IV inversion replacing abandoned `py-vollib-vectorized` per `ADR-0007` |
| **P4** | [databento/databento-python](https://github.com/databento/databento-python) | Official Databento Python SDK (`databento==0.91.0`, `Apache-2.0`) | `OPRA.PILLAR` consolidated `tcbbo`/`cmbp-1`/`definition` pre-wall ingestion in `noesis` per `ADR-0007` |
| **P5** | [SWE-bench/SWE-bench](https://github.com/SWE-bench/SWE-bench) | Real-world repository patch resolution benchmark | Automated repo-patch regression grading |
| **P5** | [NVIDIA/garak](https://github.com/NVIDIA/garak) | LLM vulnerability & prompt-injection scanner | Adversarial red-team probing beyond `promptfoo` matrices |
| **P5** | [firecracker-microvm/firecracker](https://github.com/firecracker-microvm/firecracker) | KVM lightweight microVM isolation | Noesis remote multi-tenant untrusted execution bursts |
| **P5** | [gvisor/gvisor](https://github.com/gvisor/gvisor) | User-space OCI container kernel sandbox | Defense-in-depth syscall interposition for CI runners |
| **P5** | [libkrun/libkrun](https://github.com/libkrun/libkrun) | Embeddable dynamic-library VMM backing `microsandbox` | Direct macOS/Linux microVM embedding |
| **P5** | [harbor-framework/terminal-bench-1](https://github.com/harbor-framework/terminal-bench-1) | Terminal-agent container benchmark suite (upgraded upstream to `Terminal-Bench 4.1.0`) | Multi-step CLI harness grading via `harbor` |
| **P5** | [cocoonstack/cocoon](https://github.com/cocoonstack/cocoon) | Confidential VM & TEE execution runtime | Hardware-attested confidential research sandboxes |
| **P6** | [NixOS/nix](https://github.com/NixOS/nix) | Content-addressed reproducible OS/tool derivations | Hermetic multi-host system pinning across Mac/Noesis |
| **P6** | [prefix-dev/pixi](https://github.com/prefix-dev/pixi) | Cross-platform native/Conda+PyPI lock manager | Native C/CUDA binary pinning if wheels prove insufficient |
| **P6** | [astral-sh/python-build-standalone](https://github.com/astral-sh/python-build-standalone) | Relocatable deterministic CPython 3.13 toolchain | Air-gapped container & CI Python reproducibility |
| **P6** | [PrefectHQ/fastmcp](https://github.com/PrefectHQ/fastmcp) | Pythonic MCP server/client framework (`mcp>=2.3.0`) | Complex multi-tool MCP server composition |
| **P6** | [pydantic/pydantic-ai](https://github.com/pydantic/pydantic-ai) | Type-safe Pydantic-validated agent runtime | Structured typed agent tool-calling inside `orca` lanes |
| **P6** | [anomalyco/opencode](https://github.com/anomalyco/opencode) | Open-source terminal coding agent (`review_agent`) | Multi-model independent author/review lane rotation |
| **P6** | [openai/codex-action](https://github.com/openai/codex-action) | Official Codex CI review GitHub Action | Automated PR adversarial critique in GitHub CI |
| **P6** | [google-github-actions/run-gemini-cli](https://github.com/google-github-actions/run-gemini-cli) | Official Gemini CLI GitHub Action | Multi-vendor CI verification parity |
| **P6** | [langfuse/langfuse](https://github.com/langfuse/langfuse) | Open-source LLM observability & prompt tracing | Dedicated trace analytics if `MLflow 3` OTel saturates |
| **P6** | [restatedev/restate](https://github.com/restatedev/restate) | Durable execution journal (`BSL-1.1` watch-only) | Watch-only; excluded from runtime imports by SPDX firewall |
| **P6** | [dbos-inc/dbos-transact-py](https://github.com/dbos-inc/dbos-transact-py) | Lightweight SQLite/Postgres durable workflow transactions | Single-process durable checkpointing without cluster ops |
| **P6** | [grafana/tempo](https://github.com/grafana/tempo) | High-scale OTLP distributed trace backend | Long-retention OpenTelemetry trace storage on Noesis |
| **P6** | [grafana/pyroscope](https://github.com/grafana/pyroscope) | Continuous CPU/memory profiling backend | Hot-path Rust/Python latency profiling |
| **P6** | [VictoriaMetrics/VictoriaMetrics](https://github.com/VictoriaMetrics/VictoriaMetrics) | High-compression Prometheus-compatible TSDB | High-cardinality metric retention exceeding `prometheus` |
| **P6** | [dagger/dagger](https://github.com/dagger/dagger) | Programmable containerized CI/CD pipelines | Portable local-to-CI container pipeline parity |
| **P6** | [evidence-dev/evidence](https://github.com/evidence-dev/evidence) | SQL-driven static markdown BI reports | Static report generation if `Marimo` + `Zensical` need BI |
| **P6** | [ag-grid/ag-grid](https://github.com/ag-grid/ag-grid) | High-performance grid component inside FINOS plugins | Delegated upstream widget usage only |
| **P6** | [openbq-org/finos-workspace-plugins](https://github.com/openbq-org/finos-workspace-plugins) | Reference FINOS Workspace widget plugin examples | Delegated upstream plugin authoring only |
| **P7** | [NVIDIA/cuopt](https://github.com/NVIDIA/cuopt) | GPU-accelerated MILP/routing optimization | GPU combinatorial optimization on Noesis |
| **P7** | [meta/Ax](https://github.com/meta/Ax) | Adaptive Bayesian & multi-objective experiment platform | High-dimensional surrogate HPO complementing `optuna` |
| **P7** | [arviz-devs/arviz](https://github.com/arviz-devs/arviz) | Exploratory Bayesian posterior diagnostics | Posterior convergence diagnostics for probabilistic models |
| **P7** | [dholzmueller/pytabkit](https://github.com/dholzmueller/pytabkit) | Strong tabular ML benchmark baselines | Tabular baseline calibration checks |
| **P7** | [evidentlyai/evidently](https://github.com/evidentlyai/evidently) | Statistical data & prediction drift test suites | Continuous drift auditing over `polars` tables |
| **P7** | [NorskRegnesentral/skchange](https://github.com/NorskRegnesentral/skchange) | Fast numba/scikit-learn change-point detection | Structural regime break detection |
| **P7** | [DataDog/toto](https://github.com/DataDog/toto) | Zero-shot foundation time-series forecasting | Non-trading time-series benchmark baseline |
| **P7** | [mmschlk/shapiq](https://github.com/mmschlk/shapiq) | Exact & approximated Shapley interaction values | Higher-order feature interaction falsification |
| **P7** | [frazane/scoringrules](https://github.com/frazane/scoringrules) | Strictly proper probabilistic scoring rules (`scoringrules==0.12.0`, `Apache-2.0`) | CRPS, Brier, Log & Energy calibration gates for Track A meta-labeling & vol forecasts per `ADR-0006` |
| **P7** | [semgrep/semgrep](https://github.com/semgrep/semgrep) | Cross-file taint & static security analysis | Cross-module dataflow taint checks beyond `ast-grep` |
| **P7** | [sigstore/cosign](https://github.com/sigstore/cosign) | Keyless OCI container & artifact signing | Signed release attestation on Noesis |
| **P7** | [osprey-oss/deptry](https://github.com/osprey-oss/deptry) | Unused/missing/transitive dependency hygiene CLI | Dependency graph hygiene verification |
| **P7** | [model-checking/kani](https://github.com/model-checking/kani) | Bit-precise Rust model checker | Formal verification of Rust sandbox/queue invariants |
| **P7** | [open-policy-agent/opa](https://github.com/open-policy-agent/opa) | Declarative Rego policy-as-code engine | Unified policy enforcement across CI & containers |
| **P7** | [slsa-framework/slsa-verifier](https://github.com/slsa-framework/slsa-verifier) | SLSA provenance attestation verifier | Build provenance enforcement in release pipelines |

---

## 4. SPDX License Firewall & Zero-Overlap Rules

1. **OSI Permissive / Weak-Copyleft Runtime Firewall:** Every active Python runtime import in `sota-research-convergence` must carry an OSI-approved permissive or weak-copyleft license (`MIT`, `Apache-2.0`, `BSD-3-Clause`, `MPL-2.0`, `NCSA`, `LGPL-3.0-or-later`).
2. **Non-OSI Watch-Only Exclusions:** Source-available or proprietary-licensed repositories (`BSL-1.1` `treeverse/lakeFS` and `restatedev/restate`, `ELv2` `Arize-ai/phoenix`, custom `NX-AI/tirex`) are strictly barred from `pyproject.toml` and active runtime imports.
3. **Container / CLI Isolation for Strong Copyleft:** `grafana` (`AGPL-3.0`) executes strictly as an isolated loopback container (`127.0.0.1:3001`), and `shellcheck` (`GPL-3.0`) executes strictly as a standalone CLI linter over `scripts/*.sh`.
4. **Zero-Overlap Direct Dependency Check:** `pyproject.toml` (`dependencies`, `optional-dependencies`, `dependency-groups`) and Python AST imports (`rules/convergence_ast_rules.yml`) must maintain zero intersection with `[planes.P1..P7].rejected_overlaps`.

---

## 5. Complete Mutually Exclusive Bucket Ledger

### Active Converged Winners (`ACTIVE_WINNER`) (`52`)

??? info "Expand 52 Active Converged Winners (1-to-1 with upstream-map.toml & UPSTREAM.md)"

    | Plane | Winner ID | Repository | License |
    | :--- | :--- | :--- | :--- |
    | **P1** | `skydiscover` | [skydiscover-ai/skydiscover](https://github.com/skydiscover-ai/skydiscover) | Apache-2.0 |
    | **P1** | `shinka-evolve` | [SakanaAI/ShinkaEvolve](https://github.com/SakanaAI/ShinkaEvolve) | Apache-2.0 |
    | **P1** | `autoresearch-ratchet` | [karpathy/autoresearch](https://github.com/karpathy/autoresearch) | MIT |
    | **P2** | `dspy` | [stanfordnlp/dspy](https://github.com/stanfordnlp/dspy) | MIT |
    | **P2** | `gepa` | [gepa-ai/gepa](https://github.com/gepa-ai/gepa) | MIT |
    | **P3** | `paper-qa` | [Future-House/paper-qa](https://github.com/Future-House/paper-qa) | Apache-2.0 |
    | **P3** | `openscholar` | [AkariAsai/OpenScholar](https://github.com/AkariAsai/OpenScholar) | Apache-2.0 |
    | **P3** | `xerj` | [xerj-org/xerj](https://github.com/xerj-org/xerj) | Apache-2.0 |
    | **P3** | `zensical` | [zensical/zensical](https://github.com/zensical/zensical) | MIT |
    | **P3** | `codebase-memory-mcp` | [DeusData/codebase-memory-mcp](https://github.com/DeusData/codebase-memory-mcp) | MIT |
    | **P3** | `mcp` | [modelcontextprotocol/python-sdk](https://github.com/modelcontextprotocol/python-sdk) | MIT |
    | **P4** | `nautilus_trader` | [nautechsystems/nautilus_trader](https://github.com/nautechsystems/nautilus_trader) | LGPL-3.0-or-later |
    | **P4** | `hftbacktest` | [nkaz001/hftbacktest](https://github.com/nkaz001/hftbacktest) | MIT |
    | **P4** | `polars` | [pola-rs/polars](https://github.com/pola-rs/polars) | MIT |
    | **P4** | `duckdb` | [duckdb/duckdb](https://github.com/duckdb/duckdb) | MIT |
    | **P5** | `inspect-ai` | [UKGovernmentBEIS/inspect_ai](https://github.com/UKGovernmentBEIS/inspect_ai) | MIT |
    | **P5** | `harbor` | [harbor-framework/harbor](https://github.com/harbor-framework/harbor) | Apache-2.0 |
    | **P5** | `pydantic-monty` | [pydantic/monty](https://github.com/pydantic/monty) | MIT |
    | **P5** | `microsandbox` | [superradcompany/microsandbox](https://github.com/superradcompany/microsandbox) | Apache-2.0 |
    | **P5** | `openhands` | [OpenHands/OpenHands](https://github.com/OpenHands/OpenHands) | MIT |
    | **P5** | `promptfoo` | [promptfoo/promptfoo](https://github.com/promptfoo/promptfoo) | MIT |
    | **P5** | `skillevaluator` | [NVIDIA/SkillEvaluator](https://github.com/NVIDIA/SkillEvaluator) | Apache-2.0 |
    | **P6** | `dagster` | [dagster-io/dagster](https://github.com/dagster-io/dagster) | Apache-2.0 |
    | **P6** | `mlflow` | [mlflow/mlflow](https://github.com/mlflow/mlflow) | Apache-2.0 |
    | **P6** | `optuna` | [optuna/optuna](https://github.com/optuna/optuna) | MIT |
    | **P6** | `marimo` | [marimo-team/marimo](https://github.com/marimo-team/marimo) | Apache-2.0 |
    | **P6** | `prometheus` | [prometheus/prometheus](https://github.com/prometheus/prometheus) | Apache-2.0 |
    | **P6** | `prometheus-client` | [prometheus/client_python](https://github.com/prometheus/client_python) | Apache-2.0 |
    | **P6** | `grafana` | [grafana/grafana](https://github.com/grafana/grafana) | AGPL-3.0 |
    | **P6** | `opentelemetry-sdk` | [open-telemetry/opentelemetry-python](https://github.com/open-telemetry/opentelemetry-python) | Apache-2.0 |
    | **P6** | `uv` | [astral-sh/uv](https://github.com/astral-sh/uv) | Apache-2.0 OR MIT |
    | **P6** | `orca` | [stablyai/orca](https://github.com/stablyai/orca) | MIT |
    | **P6** | `pydantic` | [pydantic/pydantic](https://github.com/pydantic/pydantic) | MIT |
    | **P7** | `skfolio` | [skfolio/skfolio](https://github.com/skfolio/skfolio) | BSD-3-Clause |
    | **P7** | `ml4t-diagnostic` | [ml4t/diagnostic](https://github.com/ml4t/diagnostic) | MIT |
    | **P7** | `arch` | [bashtage/arch](https://github.com/bashtage/arch) | NCSA |
    | **P7** | `statsmodels` | [statsmodels/statsmodels](https://github.com/statsmodels/statsmodels) | BSD-3-Clause |
    | **P7** | `hypothesis` | [HypothesisWorks/hypothesis](https://github.com/HypothesisWorks/hypothesis) | MPL-2.0 |
    | **P7** | `pytest` | [pytest-dev/pytest](https://github.com/pytest-dev/pytest) | MIT |
    | **P7** | `ruff` | [astral-sh/ruff](https://github.com/astral-sh/ruff) | MIT |
    | **P7** | `ty` | [astral-sh/ty](https://github.com/astral-sh/ty) | MIT |
    | **P7** | `ast-grep` | [ast-grep/ast-grep](https://github.com/ast-grep/ast-grep) | MIT |
    | **P7** | `gitleaks` | [gitleaks/gitleaks](https://github.com/gitleaks/gitleaks) | MIT |
    | **P7** | `shellcheck` | [koalaman/shellcheck](https://github.com/koalaman/shellcheck) | GPL-3.0 |
    | **P7** | `doubleml` | [DoubleML/doubleml-for-py](https://github.com/DoubleML/doubleml-for-py) | BSD-3-Clause |
    | **P7** | `mapie` | [scikit-learn-contrib/MAPIE](https://github.com/scikit-learn-contrib/MAPIE) | BSD-3-Clause |
    | **P7** | `z3` | [Z3Prover/z3](https://github.com/Z3Prover/z3) | MIT |
    | **P7** | `crosshair` | [pschanely/CrossHair](https://github.com/pschanely/CrossHair) | MIT |
    | **P7** | `trivy` | [aquasecurity/trivy](https://github.com/aquasecurity/trivy) | Apache-2.0 |
    | **P7** | `osv-scanner` | [google/osv-scanner](https://github.com/google/osv-scanner) | Apache-2.0 |
    | **P7** | `syft` | [anchore/syft](https://github.com/anchore/syft) | Apache-2.0 |
    | **P7** | `zizmor` | [zizmorcore/zizmor](https://github.com/zizmorcore/zizmor) | MIT |

### Track-A Pinned Shelf References (`TRACK_A_PINNED_REF`) (`10`)

Seven of the `16` active shelf pins in `~/Documents/upstream/PINS.md` (`nautilus_trader`, `hftbacktest`, `polars`, `duckdb`, `skfolio`, `ml4t-diagnostic`, `statsmodels`) are active `P4`/`P7` winners in `ACTIVE_WINNER`, while banned overlaps `vectorbt` (in `RETIRED_OVERLAP`) and `quantstats` (below) were purged from `~/Documents/upstream/` per `noesis/upstream-map.toml` (`banned_packages`) and `dot-github` PR `#27`. The `9` remaining active Track-A delegated shelf pins plus `quantstats` (purged from `~/Documents/upstream/`) are cataloged below (`16/16` active + `2` purged = `18` historical shelf entries, preserving all `223` Atlas slugs):

??? info "Expand 10 Track-A Delegated Shelf Pins"

    | Repository | Track-A Role (`noesis`) |
    | :--- | :--- |
    | [alpacahq/alpaca-py](https://github.com/alpacahq/alpaca-py) | Alpaca paper-only REST/WebSocket SDK (`noesis`) |
    | [alpacahq/alpaca-mcp-server](https://github.com/alpacahq/alpaca-mcp-server) | Official Alpaca MCP bridge (paper endpoint only) |
    | [gmatrunich/nautilus-alpaca](https://github.com/gmatrunich/nautilus-alpaca) | `NautilusTrader` Alpaca adapter reference |
    | [dgunning/edgartools](https://github.com/dgunning/edgartools) | SEC EDGAR `accepted_ns <= as_of_ns` PIT filings parser |
    | [ib-api-reloaded/ib_async](https://github.com/ib-api-reloaded/ib_async) | Async IBKR Gateway `:4002` paper interface (`Noesis` only) |
    | [perspective-dev/perspective](https://github.com/perspective-dev/perspective) | Streaming Arrow blotter table inside FINOS Workspace |
    | [tradingview/lightweight-charts](https://github.com/tradingview/lightweight-charts) | Official TradingView canvas charting widget |
    | [ranaroussi/quantstats](https://github.com/ranaroussi/quantstats) | Purged from `~/Documents/upstream/` (banned overlap in `noesis`; historical tear-sheet reference) |
    | [unionai-oss/pandera](https://github.com/unionai-oss/pandera) | Declarative DataFrame schema validation |
    | [gerrymanoim/exchange_calendars](https://github.com/gerrymanoim/exchange_calendars) | Canonical `XNYS` session & holiday calendar |

### Earned-Trigger Watchlist (`EARNED_TRIGGER_WATCH`) (`48`)

??? info "Expand 48 Earned-Trigger Starred Frontier Anchors"

    | Plane | Repository | Promotion Trigger |
    | :--- | :--- | :--- |
    | **P5** | [e2b-dev/E2B](https://github.com/e2b-dev/E2B) | Remote Firecracker burst scaling beyond local `microsandbox` |
    | **P5** | [microsoft/PyRIT](https://github.com/microsoft/PyRIT) | Multi-turn red-team automation beyond `promptfoo` |
    | **P5** | [ethz-spylab/agentdojo](https://github.com/ethz-spylab/agentdojo) | Dynamic prompt-injection agent benchmark suite |
    | **P5** | [UKGovernmentBEIS/inspect_evals](https://github.com/UKGovernmentBEIS/inspect_evals) | Standardized community `inspect-ai` task packs |
    | **P5** | [meridianlabs-ai/inspect_swe](https://github.com/meridianlabs-ai/inspect_swe) | Software engineering agent harnesses inside `inspect-ai` |
    | **P5** | [meridianlabs-ai/inspect_scout](https://github.com/meridianlabs-ai/inspect_scout) | Automated `inspect-ai` transcript anomaly scanning |
    | **P7** | [boxed/mutmut](https://github.com/boxed/mutmut) | Mutation testing on fail-closed ratchet & contract code |
    | **P7** | [pschanely/hypothesis-crosshair](https://github.com/pschanely/hypothesis-crosshair) | Combined `Hypothesis` fuzzing + `CrossHair` symbolic solver |
    | **P7** | [py-why/causal-learn](https://github.com/py-why/causal-learn) | Structural causal graph discovery alongside `DoubleML` |
    | **P7** | [pypa/pip-audit](https://github.com/pypa/pip-audit) | PyPA-native advisory check if needed alongside `trivy`/`osv-scanner` |
    | **P7** | [j178/prek](https://github.com/j178/prek) | Fast Rust pre-commit runner |
    | **P7** | [hadolint/hadolint](https://github.com/hadolint/hadolint) | Dockerfile lint gate in CI |
    | **P7** | [rhysd/actionlint](https://github.com/rhysd/actionlint) | GitHub Actions workflow syntax validation alongside `zizmor` |
    | **P6** | [jdx/mise](https://github.com/jdx/mise) | Polyglot CLI runtime version pinning |
    | **P6** | [PyO3/maturin](https://github.com/PyO3/maturin) | Rust-to-Python wheel builds when custom Rust extensions are needed |
    | **P6** | [temporalio/temporal](https://github.com/temporalio/temporal) | Multi-day durable agent workflow replay |
    | **P6** | [open-telemetry/opentelemetry-collector](https://github.com/open-telemetry/opentelemetry-collector) | Central OTLP collector routing across Noesis & Mac |
    | **P6** | [prometheus/alertmanager](https://github.com/prometheus/alertmanager) | Alert routing for `prometheus :9090` rules |
    | **P6** | [grafana/loki](https://github.com/grafana/loki) | Structured log aggregation inside `grafana :3001` |
    | **P3** | [a2aproject/A2A](https://github.com/a2aproject/A2A) | Cross-vendor Agent-to-Agent protocol interoperability |
    | **P3** | [agentclientprotocol/agent-client-protocol](https://github.com/agentclientprotocol/agent-client-protocol) | Standardized editor/harness agent client protocol |
    | **P3** | [tree-sitter/tree-sitter](https://github.com/tree-sitter/tree-sitter) | Incremental concrete syntax parsing backing `ast-grep` & `codebase-memory-mcp` |
    | **P4** | [vortex-data/vortex](https://github.com/vortex-data/vortex) | Compressed zero-copy Arrow-compatible columnar storage |
    | **P4** | [lancedb/lancedb](https://github.com/lancedb/lancedb) | Embedded multimodal Lance vector/columnar store |
    | **P4** | [apache/arrow-rs](https://github.com/apache/arrow-rs) | Native Rust Arrow/Parquet kernels |
    | **P4** | [eclipse-iceoryx/iceoryx2](https://github.com/eclipse-iceoryx/iceoryx2) | Zero-copy shared-memory IPC in Rust |
    | **P4** | [microsoft/MarS](https://github.com/microsoft/MarS) | Generative market simulation stress testing |
    | **P4** | [PriorLabs/TabPFN](https://github.com/PriorLabs/TabPFN) | Foundation tabular prior for small-sample regime research |
    | **P4** | [soda-inria/tabicl](https://github.com/soda-inria/tabicl) | In-context tabular learning baseline |
    | **P4** | [yandex-research/tabm](https://github.com/yandex-research/tabm) | Parameter-efficient ensemble MLP tabular model |
    | **P4** | [autogluon/tabarena](https://github.com/autogluon/tabarena) | Reproducible tabular model benchmarking |
    | **P4** | [SalesforceAIResearch/gift-eval](https://github.com/SalesforceAIResearch/gift-eval) | General time-series forecasting benchmark |
    | **P4** | [cvxgrp/cvxportfolio](https://github.com/cvxgrp/cvxportfolio) | Convex multi-period portfolio optimization reference |
    | **P4** | [oxfordcontrol/Clarabel.rs](https://github.com/oxfordcontrol/Clarabel.rs) | Rust interior-point conic solver |
    | **P4** | [ERGO-Code/HiGHS](https://github.com/ERGO-Code/HiGHS) | Open-source high-performance LP/MIP solver |
    | **P2** | [meta-pytorch/botorch](https://github.com/meta-pytorch/botorch) | PyTorch Bayesian optimization for multi-objective Pareto fronts |
    | **P5** | [apple/container](https://github.com/apple/container) | Native Apple Silicon OCI Linux container runtime |
    | **P3** | [obra/superpowers](https://github.com/obra/superpowers) | Upstream agent workflow & verification skill pack |
    | **P3** | [ml4t/skills](https://github.com/ml4t/skills) | Upstream ML4T quantitative & memory skill pack |
    | **P3** | [tradermonty/claude-trading-skills](https://github.com/tradermonty/claude-trading-skills) | Upstream trading discipline & backtest-expert skill pack |
    | **P3** | [cloudflare/security-audit-skill](https://github.com/cloudflare/security-audit-skill) | Upstream security audit skill pack |
    | **P6** | [openbq-org/finos-workspace](https://github.com/openbq-org/finos-workspace) | Official FINOS Workspace container workbench (`noesis`) |
    | **P6** | [optuna/optuna-dashboard](https://github.com/optuna/optuna-dashboard) | Companion web UI (`:8080`) paired with `optuna` |
    | **P7** | [aangelopoulos/conformal-time-series](https://github.com/aangelopoulos/conformal-time-series) | Adaptive conformal inference for sequential data |
    | **P5** | [anthropics/sandbox-runtime](https://github.com/anthropics/sandbox-runtime) | Lightweight OS-level sandbox wrapper reference |
    | **P7** | [quint-co/quint](https://github.com/quint-co/quint) | Executable TLA+-backed formal specification language |
    | **P7** | [snyk/agent-scan](https://github.com/snyk/agent-scan) | MCP & agent tool security scanner |
    | **P2** | [PrimeIntellect-ai/prime-agent](https://github.com/PrimeIntellect-ai/prime-agent) | Verifiable agentic RL environment runner |

### Retired & Banned Overlaps (`RETIRED_OVERLAP`) (`47`)

??? info "Expand 47 Retired & Banned Overlap Repositories"

    | Repository | Superseded By (`ACTIVE_WINNER`) |
    | :--- | :--- |
    | [mkdocs/mkdocs](https://github.com/mkdocs/mkdocs) | `zensical` |
    | [squidfunk/mkdocs-material](https://github.com/squidfunk/mkdocs-material) | `zensical` |
    | [colbymchenry/codegraph](https://github.com/colbymchenry/codegraph) | `codebase-memory-mcp` |
    | [abhigyanpatwari/GitNexus](https://github.com/abhigyanpatwari/GitNexus) | `codebase-memory-mcp` |
    | [tirth8205/code-review-graph](https://github.com/tirth8205/code-review-graph) | `codebase-memory-mcp` |
    | [vitali87/code-graph-rag](https://github.com/vitali87/code-graph-rag) | `codebase-memory-mcp` |
    | [jgravelle/jcodemunch-mcp](https://github.com/jgravelle/jcodemunch-mcp) | `codebase-memory-mcp` |
    | [MinishLab/semble](https://github.com/MinishLab/semble) | `xerj` |
    | [thedotmack/claude-mem](https://github.com/thedotmack/claude-mem) | `xerj` + `ml4t-agent-state-memory` |
    | [polakowo/vectorbt](https://github.com/polakowo/vectorbt) | `nautilus_trader` + `hftbacktest` (purged from `~/Documents/upstream/`) |
    | [mementum/backtrader](https://github.com/mementum/backtrader) | `nautilus_trader` |
    | [kernc/backtesting.py](https://github.com/kernc/backtesting.py) | `nautilus_trader` |
    | [quantopian/zipline](https://github.com/quantopian/zipline) | `nautilus_trader` |
    | [ranaroussi/yfinance](https://github.com/ranaroussi/yfinance) | Pre-wall Parquet (`noesis`) |
    | [freqtrade/freqtrade](https://github.com/freqtrade/freqtrade) | `nautilus_trader` |
    | [QuantConnect/Lean](https://github.com/QuantConnect/Lean) | `nautilus_trader` |
    | [edtechre/pybroker](https://github.com/edtechre/pybroker) | `nautilus_trader` |
    | [confident-ai/deepeval](https://github.com/confident-ai/deepeval) | `inspect-ai` + `promptfoo` |
    | [crewAIInc/crewAI](https://github.com/crewAIInc/crewAI) | `dagster` + `orca` |
    | [microsoft/autogen](https://github.com/microsoft/autogen) | `dagster` + `orca` |
    | [wandb/wandb](https://github.com/wandb/wandb) | `mlflow` |
    | [allegroai/clearml](https://github.com/allegroai/clearml) | `mlflow` |
    | [neptune-ai/neptune-client](https://github.com/neptune-ai/neptune-client) | `mlflow` |
    | [PrefectHQ/prefect](https://github.com/PrefectHQ/prefect) | `dagster` |
    | [streamlit/streamlit](https://github.com/streamlit/streamlit) | `marimo` + `zensical` + `grafana` |
    | [plotly/dash](https://github.com/plotly/dash) | `marimo` + `grafana` |
    | [gradio-app/gradio](https://github.com/gradio-app/gradio) | `marimo` + `inspect-ai` |
    | [fastapi/fastapi](https://github.com/fastapi/fastapi) | Loopback upstream portals only |
    | [pallets/flask](https://github.com/pallets/flask) | Loopback upstream portals only |
    | [encode/starlette](https://github.com/encode/starlette) | Loopback upstream portals only |
    | [smtg-ai/claude-squad](https://github.com/smtg-ai/claude-squad) | `orca` |
    | [coleam00/Archon](https://github.com/coleam00/Archon) | `orca` |
    | [musistudio/claude-code-router](https://github.com/musistudio/claude-code-router) | `orca` runtime resilience |
    | [python-poetry/poetry](https://github.com/python-poetry/poetry) | `uv` |
    | [pypa/pipenv](https://github.com/pypa/pipenv) | `uv` |
    | [conda/conda](https://github.com/conda/conda) | `uv` |
    | [jazzband/pip-tools](https://github.com/jazzband/pip-tools) | `uv` |
    | [psf/black](https://github.com/psf/black) | `ruff` |
    | [PyCQA/isort](https://github.com/PyCQA/isort) | `ruff` |
    | [PyCQA/flake8](https://github.com/PyCQA/flake8) | `ruff` |
    | [PyCQA/bandit](https://github.com/PyCQA/bandit) | `ruff` (`S`) |
    | [python/mypy](https://github.com/python/mypy) | `ty` |
    | [microsoft/pyright](https://github.com/microsoft/pyright) | `ty` |
    | [PyPortfolio/PyPortfolioOpt](https://github.com/PyPortfolio/PyPortfolioOpt) | `skfolio` |
    | [dcajasn/Riskfolio-Lib](https://github.com/dcajasn/Riskfolio-Lib) | `skfolio` |
    | [stefan-jansen/alphalens-reloaded](https://github.com/stefan-jansen/alphalens-reloaded) | `ml4t-diagnostic` |
    | [sktime/sktime](https://github.com/sktime/sktime) | `statsmodels` + `skfolio` |

### Refused Hazards (`REFUSED_HAZARD`) (`12`)

??? info "Expand 12 Quarantined Safety & License-Firewall Hazards"

    | Repository | Refusal Reason |
    | :--- | :--- |
    | [microsoft/RD-Agent](https://github.com/microsoft/RD-Agent) | Host-shell LLM code execution without air-gap or DSR/PBO gate |
    | [AI4Finance-Foundation/FinRL](https://github.com/AI4Finance-Foundation/FinRL) | Non-PIT RL toy gym failing 2x NBBO execution parity |
    | [AI4Finance-Foundation/FinGPT](https://github.com/AI4Finance-Foundation/FinGPT) | Unverified retail LLM trading claims without causal PIT discipline |
    | [HKUDS/Vibe-Trading](https://github.com/HKUDS/Vibe-Trading) | Unsandboxed autonomous trading agent pattern |
    | [HKUDS/AI-Trader](https://github.com/HKUDS/AI-Trader) | Unverified live-trading loop bypassing `NautilusTrader` & 6-gate falsification |
    | [NoFxAiOS/nofx](https://github.com/NoFxAiOS/nofx) | Unsandboxed autonomous crypto/trading execution bot |
    | [TraderAlice/OpenAlice](https://github.com/TraderAlice/OpenAlice) | Live autonomous trading daemon violating fail-closed boundaries |
    | [NousResearch/hermes-agent-self-evolution](https://github.com/NousResearch/hermes-agent-self-evolution) | Unconstrained self-modifying host agent lacking ratchet/oracle boundaries |
    | [marketcalls/openalgo](https://github.com/marketcalls/openalgo) | Standalone live broker router conflicting with `noesis` & `MAC_BROKER_PORTS=0` |
    | [treeverse/lakeFS](https://github.com/treeverse/lakeFS) | `BSL-1.1` non-OSI source-available license firewall exclusion |
    | [Arize-ai/phoenix](https://github.com/Arize-ai/phoenix) | `ELv2` non-OSI license firewall exclusion |
    | [NX-AI/tirex](https://github.com/NX-AI/tirex) | Custom non-OSI research license exclusion |
