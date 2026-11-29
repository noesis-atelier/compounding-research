#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$REPO_ROOT"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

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

echo "=== 9. Secret hygiene (gitleaks dir + git --redact) ==="
if command -v gitleaks >/dev/null 2>&1; then
  gitleaks dir --redact .
  if git rev-parse --verify HEAD >/dev/null 2>&1; then
    gitleaks git --redact .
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

echo "=== 11. Container IaC & lockfile vulnerability scan (trivy config + trivy fs uv.lock) ==="
if command -v trivy >/dev/null 2>&1; then
  trivy config --exit-code 1 --severity CRITICAL,HIGH,MEDIUM docker/
  trivy fs --scanners vuln --exit-code 1 --severity CRITICAL,HIGH uv.lock
  trivy fs --scanners vuln --ignore-unfixed --exit-code 1 --severity CRITICAL,HIGH,MEDIUM uv.lock
else
  echo "[ERROR] trivy binary missing from PATH" >&2
  exit 1
fi

echo "=== 12. SkillEvaluator Tier-1 gate (.agents/skills/*) ==="
SKILL_COUNT=0
for skill_dir in .agents/skills/*/; do
  [ -d "$skill_dir" ] || continue
  SKILL_COUNT=$((SKILL_COUNT + 1))
  uv run skillevaluator tier1 "$skill_dir" --no-llm --output-dir "$TMP_DIR/skilleval/$(basename "$skill_dir")"
done
if [ "$SKILL_COUNT" -eq 0 ]; then
  echo "[ERROR] No project skills found under .agents/skills/" >&2
  exit 1
fi

echo "=== 13. CycloneDX SBOM & OSV vulnerability gate (syft + osv-scanner) ==="
if ! command -v syft >/dev/null 2>&1; then
  echo "[ERROR] syft binary missing from PATH" >&2
  exit 1
fi
if ! command -v osv-scanner >/dev/null 2>&1; then
  echo "[ERROR] osv-scanner binary missing from PATH" >&2
  exit 1
fi
syft file:uv.lock -o "cyclonedx-json=$TMP_DIR/sbom.cdx.json" >/dev/null
OSV_RC=0
osv-scanner scan source --format json -L "$TMP_DIR/sbom.cdx.json" >"$TMP_DIR/osv.json" || OSV_RC=$?
if [ "$OSV_RC" -gt 1 ]; then
  echo "[ERROR] osv-scanner runtime failure (rc=$OSV_RC)" >&2
  exit "$OSV_RC"
fi
uv run python - "$TMP_DIR/osv.json" <<'PY'
import json, sys

data = json.load(open(sys.argv[1], encoding="utf-8"))
blocking = []
unfixed_med_low = []
seen = set()
for res in data.get("results", []):
    for pkg in res.get("packages", []):
        p = pkg.get("package", {})
        name, ver = p.get("name", "?"), p.get("version", "?")
        groups = pkg.get("groups", [])
        sev_map = {vid: g.get("max_severity", "") for g in groups for vid in g.get("ids", [])}
        for vuln in pkg.get("vulnerabilities", []):
            vid = vuln.get("id", "?")
            key = (name, ver, vid)
            if key in seen:
                continue
            seen.add(key)
            fixed = [
                e["fixed"]
                for a in vuln.get("affected", [])
                for r in a.get("ranges", [])
                for e in r.get("events", [])
                if "fixed" in e
            ]
            raw_sev = sev_map.get(vid, "")
            cvss = float(raw_sev) if raw_sev else 0.0
            line = f"{name}=={ver} {vid} aliases={vuln.get('aliases', [])} cvss={cvss} fixed={fixed or 'NONE_UPSTREAM'}"
            print(f"[OSV] {line}")
            if fixed or cvss >= 7.0:
                blocking.append(line)
            else:
                unfixed_med_low.append(line)
if blocking:
    print(f"[OSV FAIL] {len(blocking)} blocking (fixable or High/Critical) vulnerabilities found", file=sys.stderr)
    raise SystemExit(1)
print(f"[OSV OK] 0 blocking CVEs ({len(unfixed_med_low)} unfixed upstream medium/low advisory entries reported verbatim)")
PY

echo "[ALL 13 GATES PASSED]"
