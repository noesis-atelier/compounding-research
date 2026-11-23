# Seven-Plane SOTA Research Convergence Workflow

The late-2026 SOTA convergence stack strictly separates **mutable search surfaces** from **immutable verification oracles** across seven orthogonal planes (`P1`–`P7`, `52` disjoint winners cataloged in the [Starred & Beyond SOTA Atlas](STARRED_AND_BEYOND_ATLAS.md)):

| Plane | Winner Stack | Responsibility | Fail-Closed Rule |
| :--- | :--- | :--- | :--- |
| **P1** | `skydiscover`, `shinka-evolve`, `autoresearch-ratchet` | Sample-efficient code & algorithm search via adaptive islands, novelty rejection, and fixed-budget Git ratchets | Cannot modify oracle tests, metrics, or risk code |
| **P2** | `dspy`, `gepa` | Textual trace-reflective Pareto optimization over prompts, skills, and workflows | Logged against cumulative `MLflow` trial count `N` |
| **P3** | `paper-qa`, `openscholar`, `xerj`, `zensical`, `codebase-memory-mcp`, `mcp` | Grounded literature synthesis, AST code-graph MCP, official MCP SDK + dual persistent memory (`IDEATION` & `EXPERIMENTATION`) | Zero phantom citations; anti-crowding tag checks |
| **P4** | `nautilus_trader`, `hftbacktest`, `polars`, `duckdb` | Domain-native discovery engines & zero-copy columnar data | Quant execution stays inside `tier0-quant` (`<= 2026-10-15`) |
| **P5** | `inspect-ai`, `harbor`, `pydantic-monty`, `microsandbox`, `openhands`, `promptfoo`, `skillevaluator` | Hardware/Rust sandboxed execution, policy red-teaming, skill auditing & multi-trial container grading | Zero host filesystem, env, or network egress for untrusted code |
| **P6** | `dagster`, `mlflow`, `optuna`, `marimo`, `prometheus`, `prometheus-client`, `grafana`, `opentelemetry-sdk`, `uv`, `orca`, `pydantic` | Asset lineage, honest trial ledger, reactive notebook workbench, multi-model `orca` lanes, deterministic `uv`, typed contracts & observability | Loopback-only (`127.0.0.1`), unmodified upstream UIs |
| **P7** | `skfolio`, `ml4t-diagnostic`, `arch`, `statsmodels`, `hypothesis`, `pytest`, `ruff`, `ty`, `ast-grep`, `gitleaks`, `shellcheck`, `doubleml`, `mapie`, `z3`, `crosshair`, `trivy`, `osv-scanner`, `syft`, `zizmor` | Statistical falsification, causal/conformal inference, SMT/symbolic verification, property fuzzing, structural AST bans & supply-chain security | Any non-`PASS` verdict forces `RatchetAction.REVERT` |

---

## Mandatory Fail-Closed Ratchet Semantics

Implemented in `sota_convergence.ratchet.evaluate_ratchet`:

1. `trial_number >= 1` must increment monotonically alongside `MLflow`.
2. Both `baseline_score` and `candidate_score` must be finite.
3. At least one `GateVerdict` must be present, **every** gate in `TRACK_REGISTRY[track].mandatory_gates` must appear (any missing gate reverts with `missing_mandatory_gates`), and **every** verdict must set `immutable_oracle=True` and `status=GateStatus.PASS`.
4. `candidate_score` must strictly exceed `baseline_score + min_improvement` to return `KEEP` (or `ESCALATE_HITL` when crossing human promotion thresholds).
5. Every `REVERT` appends a `MemoryRecord(kind=MemoryKind.EXPERIMENTATION, ...)` to `artifacts/memory/experimentation.jsonl` for `XERJ` indexing so future search iterations skip known failure fingerprints.

---

## Multi-Model `orca.yaml` Lanes & `P7` Supply-Chain Gates

- **Lane & Stage DAG (`sota_convergence.lanes.load_and_validate_orca`):** Validates acyclic `orca.yaml` dependencies, distinct `agent` vs. `review_agent` / `models.reviewer`, `UPSTREAM_SKILLS_LOCK.json` alignment, zero-overlap frameworks, and Compose service/port parity.
- **Supply-Chain & Static Verification (`scripts/check.sh`):** Chains `ruff` (incl. Bandit `S`), `ty`, `ast-grep` (banning `rejected_overlaps`, live broker ports, and `api.alpaca.markets`), `shellcheck`, `seal_manifest.py --check`, `convergence_audit.py`, `marimo check --strict`, `zensical build --clean --strict`, `pytest`, `gitleaks`, `zizmor --offline .github/workflows/`, and `trivy config docker/`.
