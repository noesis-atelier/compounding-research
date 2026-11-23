#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$REPO_ROOT"

echo "=== 1. Ruff lint (incl. Bandit S) & format check ==="
uv run ruff check
uv run ruff format --check

echo "=== 2. Static type check (ty) ==="
uv run ty check

echo "=== 3. Structural AST rules (ast-grep) ==="
uv run ast-grep scan

echo "=== 4. Shell script check (shellcheck) ==="
if command -v shellcheck >/dev/null 2>&1; then
  shellcheck scripts/*.sh
else
  echo "[ERROR] shellcheck binary missing from PATH" >&2
  exit 1
fi

echo "=== 5. Deterministic manifest & convergence audit ==="
uv run python scripts/seal_manifest.py --check
uv run python scripts/convergence_audit.py

echo "=== 6. Marimo workbench static check ==="
uv run marimo check --strict notebooks/convergence_workbench.py

echo "=== 7. Zensical strict documentation portal build ==="
uv run zensical build --clean --strict

echo "=== 8. Pytest suite (incl. Hypothesis, Monty sandbox, Dagster, Prometheus, Inspect eval) ==="
uv run pytest -v

echo "=== 9. Secret hygiene (gitleaks) ==="
if command -v gitleaks >/dev/null 2>&1; then
  gitleaks detect --source . --no-git
  if git rev-parse --verify HEAD >/dev/null 2>&1; then
    gitleaks git .
  fi
else
  echo "[ERROR] gitleaks binary missing from PATH" >&2
  exit 1
fi

echo "=== 10. GitHub Actions security audit (zizmor) ==="
if command -v zizmor >/dev/null 2>&1; then
  zizmor --offline .github/workflows/
else
  echo "[ERROR] zizmor binary missing from PATH" >&2
  exit 1
fi

echo "=== 11. Container & IaC misconfiguration scan (trivy config) ==="
if command -v trivy >/dev/null 2>&1; then
  trivy config --exit-code 1 --severity CRITICAL,HIGH,MEDIUM docker/
else
  echo "[ERROR] trivy binary missing from PATH" >&2
  exit 1
fi

echo "[ALL GATES PASSED]"
