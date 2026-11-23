Run full fail-closed verification across all `11` repository gates:

1. If `upstream-map.toml`, `UPSTREAM.md`, `docs/STARRED_AND_BEYOND_ATLAS.md`, `orca.yaml`, `pyproject.toml`, `docker/compose.convergence.yml`, `scripts/convergence_host.sh`, `src/sota_convergence/*.py`, or `docs/adr/ADR-*.md` changed, re-seal the manifest with `make seal`.
2. Run `make check` (`bash scripts/check.sh`) verifying `ruff`, `ty`, `ast-grep`, `shellcheck`, `seal_manifest.py --check`, `convergence_audit.py`, `marimo check --strict`, `zensical build --clean --strict`, `pytest`, `gitleaks`, `zizmor`, and `trivy config`.
3. Optionally run `make eval` (`inspect eval evals/convergence_eval.py`) to log fresh deterministic probes into `artifacts/inspect-logs` for `Inspect View`.
4. After edits pass `make check`, refresh `make index` (`XERJ --prefix convergence`) and `codebase-memory` indexing.
