#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$REPO_ROOT"

TMP_DIR=""
DARWIN_TMP_DIR=""
if command -v getconf >/dev/null 2>&1; then
  DARWIN_TMP_DIR="$(getconf DARWIN_USER_TEMP_DIR 2>/dev/null || true)"
fi
for _tmp_base in "${TMPDIR:-}" "${DARWIN_TMP_DIR:-}" /tmp /var/tmp; do
  [ -n "$_tmp_base" ] || continue
  _tmp_base="${_tmp_base%/}"
  [ -d "$_tmp_base" ] || continue
  if TMP_DIR="$(mktemp -d "${_tmp_base}/sota-check.XXXXXX" 2>/dev/null)"; then
    break
  fi
done
if [ -z "$TMP_DIR" ] || [ ! -d "$TMP_DIR" ]; then
  echo "[ERROR] No writable temporary directory available (checked TMPDIR=${TMPDIR:-<unset>}, DARWIN_USER_TEMP_DIR=${DARWIN_TMP_DIR:-<unset>}, /tmp, /var/tmp)" >&2
  exit 1
fi
trap 'chmod -R u+w "$TMP_DIR" 2>/dev/null || true; rm -rf "$TMP_DIR"' EXIT

export TMPDIR="$TMP_DIR"
export TEMP="$TMP_DIR"
export TMP="$TMP_DIR"
export PYTHONDONTWRITEBYTECODE=1
export RUFF_CACHE_DIR="$TMP_DIR/ruff-cache"
export HYPOTHESIS_STORAGE_DIRECTORY="$TMP_DIR/hypothesis"
export INSPECT_TRACE_FILE="$TMP_DIR/inspect-trace.log"
export SYFT_CHECK_FOR_APP_UPDATE=false
export MLFLOW_DISABLE_TELEMETRY=true
export DAGSTER_DISABLE_TELEMETRY=1
# Trivy shares its version and usage endpoint. Cover scans invoked from pytest too.
export TRIVY_DISABLE_TELEMETRY=true
export TRIVY_SKIP_VERSION_CHECK=true

if [ -x "$REPO_ROOT/.venv/bin/python" ]; then
  export UV_CACHE_DIR="$TMP_DIR/uv-cache"
  UV_RUN=(uv run --no-sync)
else
  UV_RUN=(uv run)
fi

TRIVY_FS_EXTRA_ARGS=()
TRIVY_CFG_EXTRA_ARGS=()
if command -v trivy >/dev/null 2>&1; then
  TRIVY_DEFAULT_CACHE="${TRIVY_CACHE_DIR:-}"
  if [ -z "$TRIVY_DEFAULT_CACHE" ]; then
    if [ "$(uname -s)" = "Darwin" ]; then
      TRIVY_DEFAULT_CACHE="$HOME/Library/Caches/trivy"
    else
      TRIVY_DEFAULT_CACHE="${XDG_CACHE_HOME:-$HOME/.cache}/trivy"
    fi
  fi
  _trivy_cache_writable=0
  if [ -d "$TRIVY_DEFAULT_CACHE" ]; then
    if touch "$TRIVY_DEFAULT_CACHE/.sota-check-write-probe" 2>/dev/null; then
      rm -f "$TRIVY_DEFAULT_CACHE/.sota-check-write-probe" 2>/dev/null || true
      _trivy_cache_writable=1
    fi
  elif mkdir -p "$TRIVY_DEFAULT_CACHE" 2>/dev/null; then
    _trivy_cache_writable=1
  fi
  if [ "$_trivy_cache_writable" -eq 0 ]; then
    TRIVY_STAGE_CACHE="$TMP_DIR/trivy-cache"
    mkdir -p "$TRIVY_STAGE_CACHE"
    if [ -d "$TRIVY_DEFAULT_CACHE/db" ]; then
      cp -c -R "$TRIVY_DEFAULT_CACHE/db" "$TRIVY_STAGE_CACHE/db" 2>/dev/null \
        || cp -R "$TRIVY_DEFAULT_CACHE/db" "$TRIVY_STAGE_CACHE/db"
      TRIVY_FS_EXTRA_ARGS+=(--skip-db-update)
    fi
    if [ -d "$TRIVY_DEFAULT_CACHE/policy" ]; then
      cp -c -R "$TRIVY_DEFAULT_CACHE/policy" "$TRIVY_STAGE_CACHE/policy" 2>/dev/null \
        || cp -R "$TRIVY_DEFAULT_CACHE/policy" "$TRIVY_STAGE_CACHE/policy"
      TRIVY_CFG_EXTRA_ARGS+=(--skip-check-update)
    fi
    chmod -R u+w "$TRIVY_STAGE_CACHE"
    export TRIVY_CACHE_DIR="$TRIVY_STAGE_CACHE"
  fi
fi

echo "=== 1. Ruff lint (incl. Bandit S) & format check ==="
"${UV_RUN[@]}" ruff check
"${UV_RUN[@]}" ruff format --check

echo "=== 2. Static type check (ty) ==="
"${UV_RUN[@]}" ty check

echo "=== 3. Structural AST rules (ast-grep) ==="
"${UV_RUN[@]}" ast-grep scan

echo "=== 4. Shell script check (shellcheck) ==="
if command -v shellcheck >/dev/null 2>&1; then
  shellcheck scripts/*.sh
else
  echo "[ERROR] shellcheck binary missing from PATH" >&2
  exit 1
fi

echo "=== 5. Deterministic manifest & convergence audit ==="
"${UV_RUN[@]}" python scripts/seal_manifest.py --check
"${UV_RUN[@]}" python scripts/convergence_audit.py

echo "=== 6. Marimo research notebooks static check ==="
NB_COUNT=0
for nb_file in notebooks/*.py; do
  [ -f "$nb_file" ] || continue
  NB_COUNT=$((NB_COUNT + 1))
  "${UV_RUN[@]}" env XDG_CONFIG_HOME="$TMP_DIR/xdg-config" XDG_CACHE_HOME="$TMP_DIR/xdg-cache" \
    marimo check --strict "$nb_file"
done
if [ "$NB_COUNT" -eq 0 ]; then
  echo "[ERROR] No Marimo notebooks found under notebooks/" >&2
  exit 1
fi

echo "=== 7. Zensical strict documentation portal build ==="
ZENSICAL_STAGE="$TMP_DIR/zensical-portal"
mkdir -p "$ZENSICAL_STAGE"
cp "$REPO_ROOT/zensical.toml" "$ZENSICAL_STAGE/zensical.toml"
cp -R "$REPO_ROOT/docs" "$ZENSICAL_STAGE/docs"
chmod -R u+w "$ZENSICAL_STAGE"
"${UV_RUN[@]}" zensical build --clean --strict -f "$ZENSICAL_STAGE/zensical.toml"

echo "=== 8. Pytest suite (incl. Hypothesis, Monty sandbox, Dagster, Prometheus, Inspect eval) ==="
PYTEST_LOG="$TMP_DIR/pytest.log"
PYTEST_HOME="$TMP_DIR/pytest-home"
mkdir -p "$PYTEST_HOME"
PYTEST_RC=0
PATH="$HOME/.local/bin:$PATH" "${UV_RUN[@]}" env \
  HOME="$PYTEST_HOME" \
  XDG_CONFIG_HOME="$PYTEST_HOME/.config" \
  XDG_CACHE_HOME="$PYTEST_HOME/.cache" \
  XDG_DATA_HOME="$PYTEST_HOME/.local/share" \
  XDG_STATE_HOME="$PYTEST_HOME/.local/state" \
  MISE_DATA_DIR="${MISE_DATA_DIR:-$HOME/.local/share/mise}" \
  MISE_CONFIG_DIR="${MISE_CONFIG_DIR:-$HOME/.config/mise}" \
  MISE_CACHE_DIR="$TMP_DIR/mise-cache" \
  pytest -v \
  -p no:cacheprovider \
  --basetemp="$TMP_DIR/pytest_tmp" 2>&1 | tee "$PYTEST_LOG" || PYTEST_RC=$?
if [ "$PYTEST_RC" -ne 0 ]; then
  exit "$PYTEST_RC"
fi
PYTEST_SUMMARY="$("${UV_RUN[@]}" python -c '
import re, sys
raw = open(sys.argv[1], encoding="utf-8", errors="replace").read()
clean = re.sub(r"\x1b\[[0-9;]*[A-Za-z]", "", raw)
summary = ""
for line in reversed(clean.splitlines()):
    s = line.strip().strip("=").strip()
    if (
        re.search(r"\b(?:passed|failed|skipped|deselected|xfailed|xpassed|error|errors)\b", s)
        and re.search(r"\bin\s+[0-9.]+s\b", s)
    ):
        summary = s
        break
if not summary:
    sys.exit(1)
def cnt(label):
    m = re.search(r"\b(\d+)\s+" + label + r"\b", summary)
    return int(m.group(1)) if m else 0
p, sk, de = cnt("passed"), cnt("skipped"), cnt("deselected")
if de != 0:
    sys.exit(f"[ERROR] Unexpected deselected pytest tests: {de}")
print(f"passed={p} skipped={sk} deselected={de} ({summary})")
' "$PYTEST_LOG")" || {
  echo "[ERROR] Failed to extract pytest summary counts from $PYTEST_LOG" >&2
  exit 1
}
if [ -z "$PYTEST_SUMMARY" ]; then
  echo "[ERROR] Empty pytest summary extracted from $PYTEST_LOG" >&2
  exit 1
fi

echo "=== 9. Secret hygiene (gitleaks dir + git --redact) ==="
if ! command -v gitleaks >/dev/null 2>&1; then
  echo "[ERROR] gitleaks binary missing from PATH" >&2
  exit 1
fi
gitleaks dir --redact .
if ! command -v git >/dev/null 2>&1; then
  echo "[ERROR] git binary missing from PATH" >&2
  exit 1
fi
if [ "$(git rev-parse --is-inside-work-tree 2>/dev/null || true)" != "true" ]; then
  echo "[ERROR] Not inside a valid git work tree; refusing to skip gitleaks git" >&2
  exit 1
fi
if ! git rev-parse --verify HEAD >/dev/null 2>&1; then
  echo "[ERROR] git HEAD is missing or unreadable; refusing to skip gitleaks git" >&2
  exit 1
fi
EXPECTED_COMMITS="$(git rev-list --count --no-merges HEAD)"
if ! [[ "$EXPECTED_COMMITS" =~ ^[1-9][0-9]*$ ]]; then
  echo "[ERROR] Expected >= 1 git commit for gitleaks git, got '${EXPECTED_COMMITS}'" >&2
  exit 1
fi
GITLEAKS_LOG="$TMP_DIR/gitleaks-git.log"
GITLEAKS_RC=0
gitleaks git --redact . >"$GITLEAKS_LOG" 2>&1 || GITLEAKS_RC=$?
cat "$GITLEAKS_LOG"
if [ "$GITLEAKS_RC" -ne 0 ]; then
  echo "[ERROR] gitleaks git failed (rc=$GITLEAKS_RC)" >&2
  exit "$GITLEAKS_RC"
fi
if grep -Eiq '(^|[^0-9])0 commits? scanned|exit status 128' "$GITLEAKS_LOG"; then
  echo "[ERROR] gitleaks git failed closed: git error or 0 commits scanned" >&2
  exit 1
fi
SCANNED_COMMITS="$(sed -nE 's/.*[^0-9]([0-9]+) commits? scanned.*/\1/p' "$GITLEAKS_LOG" | tail -n 1)"
if ! [[ "$SCANNED_COMMITS" =~ ^[1-9][0-9]*$ ]] || [ "$SCANNED_COMMITS" -lt "$EXPECTED_COMMITS" ]; then
  echo "[ERROR] gitleaks git scanned '${SCANNED_COMMITS:-0}' commits (expected >= ${EXPECTED_COMMITS})" >&2
  exit 1
fi

echo "=== 10. GitHub Actions security audit (zizmor) ==="
if command -v zizmor >/dev/null 2>&1; then
  zizmor --strict-collection --offline .github/workflows/
else
  echo "[ERROR] zizmor binary missing from PATH" >&2
  exit 1
fi

echo "=== 11. Container IaC & lockfile vulnerability scan (trivy config + trivy fs uv.lock) ==="
# Trivy and Syft identify uv lockfiles by basename.
mkdir -p "$TMP_DIR/conviction"
cp scripts/export_conviction_rank.py.lock "$TMP_DIR/conviction/uv.lock"
LOCKFILES=("$REPO_ROOT/uv.lock" "$TMP_DIR/conviction/uv.lock")
if command -v trivy >/dev/null 2>&1; then
  trivy config ${TRIVY_CFG_EXTRA_ARGS[@]+"${TRIVY_CFG_EXTRA_ARGS[@]}"} --exit-code 1 --severity CRITICAL,HIGH,MEDIUM docker/
  for lockfile in "${LOCKFILES[@]}"; do
    trivy fs ${TRIVY_FS_EXTRA_ARGS[@]+"${TRIVY_FS_EXTRA_ARGS[@]}"} --scanners vuln --exit-code 1 --severity CRITICAL,HIGH "$lockfile"
    trivy fs ${TRIVY_FS_EXTRA_ARGS[@]+"${TRIVY_FS_EXTRA_ARGS[@]}"} --scanners vuln --ignore-unfixed --exit-code 1 --severity CRITICAL,HIGH,MEDIUM "$lockfile"
  done
else
  echo "[ERROR] trivy binary missing from PATH" >&2
  exit 1
fi

echo "=== 12. SkillEvaluator Tier-1 gate (.agents/skills/*) ==="
SKILLEVAL_ENV=()
_uv_tools_dir="${UV_TOOL_DIR:-$HOME/.local/share/uv/tools}"
_uv_tools_writable=0
if [ -d "$_uv_tools_dir" ]; then
  if touch "$_uv_tools_dir/.sota-check-write-probe" 2>/dev/null; then
    rm -f "$_uv_tools_dir/.sota-check-write-probe" 2>/dev/null || true
    _uv_tools_writable=1
  fi
elif mkdir -p "$_uv_tools_dir" 2>/dev/null; then
  _uv_tools_writable=1
fi
if [ "$_uv_tools_writable" -eq 0 ]; then
  SKILLEVAL_HOME="$TMP_DIR/skilleval-home"
  mkdir -p \
    "$SKILLEVAL_HOME/.local/share/uv/tools" \
    "$SKILLEVAL_HOME/Library/Caches/uv" \
    "$SKILLEVAL_HOME/.cache/uv"
  if [ -d "$HOME/.local/share/uv/python" ]; then
    ln -s "$HOME/.local/share/uv/python" "$SKILLEVAL_HOME/.local/share/uv/python"
  fi
  if [ -d "$HOME/.local/share/skillevaluator" ]; then
    ln -s "$HOME/.local/share/skillevaluator" "$SKILLEVAL_HOME/.local/share/skillevaluator"
  fi
  SKILLEVAL_ENV=(env HOME="$SKILLEVAL_HOME")
fi
SKILL_COUNT=0
for skill_dir in .agents/skills/*/; do
  [ -d "$skill_dir" ] || continue
  SKILL_COUNT=$((SKILL_COUNT + 1))
  PATH="$HOME/.local/bin:$PATH" "${UV_RUN[@]}" ${SKILLEVAL_ENV[@]+"${SKILLEVAL_ENV[@]}"} \
    skillevaluator tier1 "$skill_dir" --no-llm --output-dir "$TMP_DIR/skilleval/$(basename "$skill_dir")"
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
for lockfile in "${LOCKFILES[@]}"; do
  syft "file:$lockfile" -o "cyclonedx-json=$TMP_DIR/sbom.cdx.json" >/dev/null
  if [ ! -s "$TMP_DIR/sbom.cdx.json" ]; then
    echo "[ERROR] syft produced an empty or missing CycloneDX SBOM" >&2
    exit 1
  fi
  OSV_RC=0
  osv-scanner scan source --format json -L "$TMP_DIR/sbom.cdx.json" >"$TMP_DIR/osv.json" || OSV_RC=$?
  if [ "$OSV_RC" -gt 1 ]; then
    echo "[ERROR] osv-scanner runtime failure (rc=$OSV_RC)" >&2
    exit "$OSV_RC"
  fi
  "${UV_RUN[@]}" python -c '
import json
import math
import re
import sys
import tomllib

# Explicitly documented upstream-unfixed advisories with missing/unknown CVSS score:
# Format: {(pkg_name, pkg_version, vuln_id): "justification"}
DOCUMENTED_UNFIXED_UNKNOWN: dict[tuple[str, str, str], str] = {}


def _pep503(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


if len(sys.argv) == 4:
    print(
        "[SBOM FAIL] Both CycloneDX SBOM JSON and uv.lock paths are required for parity check",
        file=sys.stderr,
    )
    raise SystemExit(1)

if len(sys.argv) >= 5:
    sbom_path, lock_path = sys.argv[3], sys.argv[4]
    try:
        with open(lock_path, "rb") as lock_fh:
            lock_data = tomllib.load(lock_fh)
    except (OSError, tomllib.TOMLDecodeError) as exc:
        print(f"[SBOM FAIL] Malformed or unreadable uv.lock: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc

    lock_entries = lock_data.get("package") if isinstance(lock_data, dict) else None
    if not isinstance(lock_entries, list) or not lock_entries:
        print(
            "[SBOM FAIL] Malformed or empty uv.lock: expected non-empty [[package]] list",
            file=sys.stderr,
        )
        raise SystemExit(1)

    lock_pkgs: set[tuple[str, str]] = set()
    for pkg in lock_entries:
        if (
            not isinstance(pkg, dict)
            or not isinstance(pkg.get("name"), str)
            or not pkg["name"].strip()
            or not isinstance(pkg.get("version"), str)
            or not pkg["version"].strip()
        ):
            print(
                f"[SBOM FAIL] Malformed uv.lock package entry: {pkg!r}",
                file=sys.stderr,
            )
            raise SystemExit(1)
        lock_pkgs.add((_pep503(pkg["name"]), pkg["version"].strip()))

    try:
        with open(sbom_path, encoding="utf-8") as sbom_fh:
            sbom_data = json.load(sbom_fh)
    except (OSError, json.JSONDecodeError) as exc:
        print(f"[SBOM FAIL] Malformed or unreadable CycloneDX SBOM JSON: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc

    components = sbom_data.get("components") if isinstance(sbom_data, dict) else None
    if not isinstance(components, list):
        print(
            "[SBOM FAIL] Malformed CycloneDX SBOM JSON: expected top-level list \"components\"",
            file=sys.stderr,
        )
        raise SystemExit(1)

    sbom_libs: set[tuple[str, str]] = set()
    for comp in components:
        if not isinstance(comp, dict):
            print(f"[SBOM FAIL] Malformed SBOM component entry: {comp!r}", file=sys.stderr)
            raise SystemExit(1)
        if comp.get("type") != "library":
            continue
        cname = comp.get("name")
        cver = comp.get("version")
        if (
            not isinstance(cname, str)
            or not cname.strip()
            or not isinstance(cver, str)
            or not cver.strip()
        ):
            print(
                f"[SBOM FAIL] Malformed SBOM library component (missing name/version): {comp!r}",
                file=sys.stderr,
            )
            raise SystemExit(1)
        sbom_libs.add((_pep503(cname), cver.strip()))

    missing_pkgs = sorted(lock_pkgs - sbom_libs)
    extra_pkgs = sorted(sbom_libs - lock_pkgs)
    if missing_pkgs or extra_pkgs:
        print(
            f"[SBOM FAIL] uv.lock vs Syft CycloneDX SBOM parity mismatch "
            f"(lock={len(lock_pkgs)} sbom_libraries={len(sbom_libs)} "
            f"missing={len(missing_pkgs)} extra={len(extra_pkgs)})",
            file=sys.stderr,
        )
        for name, ver in missing_pkgs[:10]:
            print(f"  - MISSING_IN_SBOM: {name}=={ver}", file=sys.stderr)
        for name, ver in extra_pkgs[:10]:
            print(f"  - EXTRA_IN_SBOM: {name}=={ver}", file=sys.stderr)
        raise SystemExit(1)
    print(
        f"[SBOM OK] uv.lock={len(lock_pkgs)} sbom_libraries={len(sbom_libs)} missing=0 extra=0"
    )

try:
    osv_rc = int(sys.argv[2]) if len(sys.argv) > 2 else 1
except ValueError as exc:
    print(f"[OSV FAIL] Invalid osv-scanner exit code argument: {sys.argv[2]!r}", file=sys.stderr)
    raise SystemExit(1) from exc
if osv_rc not in (0, 1):
    print(f"[OSV FAIL] Unexpected osv-scanner exit code: {osv_rc}", file=sys.stderr)
    raise SystemExit(1)

try:
    with open(sys.argv[1], encoding="utf-8") as fh:
        data = json.load(fh)
except (OSError, json.JSONDecodeError) as exc:
    print(f"[OSV FAIL] Malformed or unreadable OSV JSON report: {exc}", file=sys.stderr)
    raise SystemExit(1) from exc

if not isinstance(data, dict) or not isinstance(data.get("results"), list):
    print(
        "[OSV FAIL] Malformed OSV JSON report: expected top-level object with list \"results\"",
        file=sys.stderr,
    )
    raise SystemExit(1)

results = data["results"]
blocking: list[str] = []
unfixed_med_low: list[str] = []
seen: set[tuple[str, str, str]] = set()
pkg_count = 0
for res in results:
    if not isinstance(res, dict) or not isinstance(res.get("packages"), list):
        print(
            "[OSV FAIL] Malformed OSV result entry: expected object with list \"packages\"",
            file=sys.stderr,
        )
        raise SystemExit(1)
    for pkg in res["packages"]:
        if (
            not isinstance(pkg, dict)
            or not isinstance(pkg.get("package"), dict)
            or not isinstance(pkg.get("vulnerabilities"), list)
        ):
            print(
                "[OSV FAIL] Malformed OSV package entry: expected dict \"package\" and list \"vulnerabilities\"",
                file=sys.stderr,
            )
            raise SystemExit(1)
        pkg_count += 1
        p = pkg["package"]
        name, ver = str(p.get("name", "?")), str(p.get("version", "?"))
        groups = pkg.get("groups", [])
        if not isinstance(groups, list):
            print(
                f"[OSV FAIL] Malformed OSV groups list for {name}=={ver}",
                file=sys.stderr,
            )
            raise SystemExit(1)
        sev_map = {
            vid: g.get("max_severity", "")
            for g in groups
            if isinstance(g, dict)
            for vid in g.get("ids", [])
        }
        for vuln in pkg["vulnerabilities"]:
            if not isinstance(vuln, dict):
                print(
                    f"[OSV FAIL] Malformed OSV vulnerability entry for {name}=={ver}",
                    file=sys.stderr,
                )
                raise SystemExit(1)
            vid = str(vuln.get("id", "?"))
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
            raw_sev = str(sev_map.get(vid, "") or "").strip()
            cvss: float | None = None
            if raw_sev:
                try:
                    parsed = float(raw_sev)
                    if math.isfinite(parsed) and 0.0 <= parsed <= 10.0:
                        cvss = parsed
                except ValueError:
                    cvss = None
            sev_label = f"{cvss:.1f}" if cvss is not None else "UNKNOWN"
            aliases = vuln.get("aliases", [])
            fixed_label = fixed or "NONE_UPSTREAM"
            line = (
                f"{name}=={ver} {vid} aliases={aliases} "
                f"cvss={sev_label} fixed={fixed_label}"
            )
            print(f"[OSV] {line}")
            if fixed:
                blocking.append(f"FIXABLE: {line}")
            elif cvss is None:
                if key in DOCUMENTED_UNFIXED_UNKNOWN:
                    unfixed_med_low.append(f"DOCUMENTED_UNKNOWN: {line}")
                else:
                    blocking.append(f"UNKNOWN_SEVERITY: {line}")
            elif cvss >= 7.0:
                blocking.append(f"HIGH_OR_CRITICAL: {line}")
            else:
                unfixed_med_low.append(line)
if osv_rc == 1 and (not results or pkg_count == 0 or not seen):
    print(
        f"[OSV FAIL] osv-scanner exited 1 with empty/missing vulnerability results "
        f"(results={len(results)}, packages={pkg_count}, vulnerabilities={len(seen)}); "
        "failing closed",
        file=sys.stderr,
    )
    raise SystemExit(1)
if blocking:
    print(
        f"[OSV FAIL] {len(blocking)} blocking (fixable, High/Critical, or UNKNOWN severity) "
        "vulnerabilities found",
        file=sys.stderr,
    )
    for item in blocking:
        print(f"  - {item}", file=sys.stderr)
    raise SystemExit(1)
print(
    f"[OSV OK] 0 blocking CVEs ({len(unfixed_med_low)} unfixed upstream medium/low advisory "
    "entries reported verbatim)"
)
' "$TMP_DIR/osv.json" "$OSV_RC" "$TMP_DIR/sbom.cdx.json" "$lockfile"
done

echo "[ALL 13 GATES PASSED] pytest: ${PYTEST_SUMMARY}"
