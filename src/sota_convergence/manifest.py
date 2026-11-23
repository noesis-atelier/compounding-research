"""Deterministic SHA-256 manifest builder and zero-overlap governance verifier."""

from __future__ import annotations

import hashlib
import json
import re
import tomllib
from pathlib import Path
from typing import Any

import yaml

ADR_FILENAME_RE = re.compile(r"^ADR-(\d{4})-[a-z0-9-]+\.md$")


def count_src_lines(src_dir: Path) -> dict[str, int]:
    """Count lines per module inside src/sota_convergence/."""
    counts: dict[str, int] = {}
    for py_file in sorted(src_dir.glob("*.py")):
        counts[py_file.name] = len(py_file.read_text(encoding="utf-8").splitlines())
    return counts


def discover_adrs(adr_dir: Path) -> list[Path]:
    """Return sorted MADR 4.0 ADR files matching ADR-NNNN-*.md."""
    if not adr_dir.exists():
        return []
    return sorted(p for p in adr_dir.iterdir() if p.is_file() and ADR_FILENAME_RE.match(p.name))


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _parse_compose_services(compose_path: Path) -> dict[str, Any]:
    raw = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
    services = raw.get("services", {})
    summary: dict[str, Any] = {}
    for name, cfg in sorted(services.items()):
        summary[name] = {
            "ports": cfg.get("ports", []),
            "profiles": cfg.get("profiles", []),
            "network_mode": cfg.get("network_mode"),
            "read_only": bool(cfg.get("read_only", False)),
            "cap_drop": cfg.get("cap_drop", []),
            "user": cfg.get("user"),
        }
    return summary


def build_convergence_manifest(repo_root: Path) -> dict[str, Any]:
    """Build deterministic convergence manifest covering planes, ADRs, LOC, and hosts."""
    upstream_map_path = repo_root / "upstream-map.toml"
    upstream_map = tomllib.loads(upstream_map_path.read_text(encoding="utf-8"))
    src_counts = count_src_lines(repo_root / "src" / "sota_convergence")
    adr_paths = discover_adrs(repo_root / "docs" / "adr")
    compose_path = repo_root / "docker" / "compose.convergence.yml"
    mac_host_path = repo_root / "scripts" / "convergence_host.sh"
    orca_path = repo_root / "orca.yaml"
    orca_cfg = yaml.safe_load(orca_path.read_text(encoding="utf-8"))

    planes_raw = upstream_map.get("planes", {})
    planes: dict[str, Any] = {}
    for plane_id in sorted(planes_raw):
        entry = planes_raw[plane_id]
        planes[plane_id] = {
            "name": entry["name"],
            "winners": list(entry.get("winners", [])),
            "rejected_overlaps": list(entry.get("rejected_overlaps", [])),
            "upgrade_triggers": list(entry.get("upgrade_triggers", [])),
        }

    payload: dict[str, Any] = {
        "schema_version": "1.0.0",
        "repo_name": "sota-research-convergence",
        "budget": upstream_map.get("budget", {}),
        "src_loc": {
            "total": sum(src_counts.values()),
            "modules": src_counts,
        },
        "adrs": {
            "count": len(adr_paths),
            "files": [p.name for p in adr_paths],
            "sha256": {p.name: _sha256_file(p) for p in adr_paths},
        },
        "planes": planes,
        "orca_lanes": [lane["id"] for lane in orca_cfg.get("lanes", [])],
        "hosting": {
            "docker_compose_sha256": _sha256_file(compose_path),
            "docker_services": _parse_compose_services(compose_path),
            "mac_host_script_sha256": _sha256_file(mac_host_path),
        },
        "inputs_sha256": {
            "upstream_map_toml": _sha256_file(upstream_map_path),
            "orca_yaml": _sha256_file(orca_path),
            "pyproject_toml": _sha256_file(repo_root / "pyproject.toml"),
        },
    }
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    payload["manifest_sha256"] = hashlib.sha256(canonical).hexdigest()
    return payload


def verify_convergence_manifest(repo_root: Path) -> list[str]:
    """Return a list of structural, LOC, ADR, hosting, or SHA-256 drift violations."""
    violations: list[str] = []
    manifest_path = repo_root / "SOTA_CONVERGENCE_MANIFEST.json"
    if not manifest_path.exists():
        return ["Missing SOTA_CONVERGENCE_MANIFEST.json; run scripts/seal_manifest.py --write"]

    expected = build_convergence_manifest(repo_root)
    recorded = json.loads(manifest_path.read_text(encoding="utf-8"))
    if recorded != expected:
        violations.append("SOTA_CONVERGENCE_MANIFEST.json drifted from current repository state.")

    budget = expected.get("budget", {})
    max_prod_loc = int(budget.get("max_prod_loc", 1200))
    max_module_loc = int(budget.get("max_module_loc", 350))
    max_adrs = int(budget.get("max_adrs", 12))

    if expected["src_loc"]["total"] > max_prod_loc:
        violations.append(
            f"src/sota_convergence total LOC {expected['src_loc']['total']} > {max_prod_loc}"
        )
    for mod_name, lines in expected["src_loc"]["modules"].items():
        if lines > max_module_loc:
            violations.append(f"Module {mod_name} LOC {lines} > {max_module_loc}")

    adr_files = expected["adrs"]["files"]
    if not (1 <= len(adr_files) <= max_adrs):
        violations.append(f"ADR count {len(adr_files)} must stay bounded in 1..{max_adrs}")
    for idx, fname in enumerate(adr_files, start=1):
        match = ADR_FILENAME_RE.match(fname)
        if not match or int(match.group(1)) != idx:
            violations.append(f"ADR numbering out of sequence at {fname} (expected {idx:04d})")

    seen_winners: dict[str, str] = {}
    all_rejected: set[str] = set()
    for plane_id, entry in expected["planes"].items():
        all_rejected.update(entry["rejected_overlaps"])
        for winner in entry["winners"]:
            if winner in seen_winners:
                violations.append(
                    f"Duplicate winner '{winner}' across {seen_winners[winner]} and {plane_id}"
                )
            seen_winners[winner] = plane_id
    overlap = sorted(set(seen_winners) & all_rejected)
    if overlap:
        violations.append(f"Winners overlap rejected_overlaps: {overlap}")

    services = expected["hosting"]["docker_services"]
    for svc_name, svc in services.items():
        for port_spec in svc.get("ports", []):
            if not str(port_spec).startswith("127.0.0.1:"):
                violations.append(f"Service {svc_name} port {port_spec} is not loopback-only")

    sandbox = services.get("evolution-sandbox")
    if not sandbox:
        violations.append("Missing evolution-sandbox service in docker/compose.convergence.yml")
    else:
        if sandbox.get("network_mode") != "none":
            violations.append("evolution-sandbox must enforce network_mode: none")
        if not sandbox.get("read_only"):
            violations.append("evolution-sandbox must enforce read_only: true")
        if "ALL" not in sandbox.get("cap_drop", []):
            violations.append("evolution-sandbox must drop ALL Linux capabilities")

    mac_host_text = (repo_root / "scripts" / "convergence_host.sh").read_text(encoding="utf-8")
    if "MAC_BROKER_PORTS=0" not in mac_host_text:
        violations.append("scripts/convergence_host.sh missing MAC_BROKER_PORTS=0 guard")

    return violations
