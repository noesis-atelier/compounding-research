Run full fail-closed verification across all `13` repository gates:

1. If `upstream-map.toml`, `UPSTREAM.md`, `docs/STARRED_AND_BEYOND_ATLAS.md`, `orca.yaml`, `convergence-lanes.yaml`, `UPSTREAM_SKILLS_LOCK.json`, `pyproject.toml`, `uv.lock`, `docker/**`, `templates/**`, `scripts/convergence_host.sh`, `src/sota_convergence/*.py`, or `docs/adr/ADR-*.md` changed, re-seal the manifest with `make seal`.
2. Run `make check` (`bash scripts/check.sh`) verifying `ruff`, `ty`, `ast-grep`, `shellcheck`, `seal_manifest.py --check`, `convergence_audit.py`, `marimo check --strict`, `zensical build --clean --strict`, `pytest`, `gitleaks dir/git --redact`, `zizmor --offline`, `trivy config` + `trivy fs uv.lock`, `uv run skillevaluator tier1 --no-llm`, and `syft` + `osv-scanner`.
3. Optionally run `make eval` (`inspect eval evals/convergence_eval.py`) to log fresh deterministic probes into `artifacts/inspect-logs` for `Inspect View`.
4. After edits pass `make check`, refresh `make index` (`XERJ --prefix convergence`) and `codebase-memory` indexing.
