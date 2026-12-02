"""Deterministic SHA-256 manifest builder and zero-overlap governance verifier."""

from __future__ import annotations

import hashlib
import json
import re
import tomllib
from pathlib import Path
from typing import Any

import yaml

from sota_convergence.lanes import load_and_validate_orca

ADR_FILENAME_RE = re.compile(r"^ADR-(\d{4})-[a-z0-9-]+\.md$")
_PARAM_PORT_RE = re.compile(r"^127\.0\.0\.1:\$\{CONVERGENCE_[A-Z0-9_]+_PORT:-(\d+)\}:(\d+)$")
_BROKER_PORTS = {4000 + 1, 4000 + 2, 7490 + 6, 7490 + 7, 8790 + 6, 8790 + 8}
_SEALED_INPUTS = (
    ("agents_md", "AGENTS.md"),
    ("claude_md", "CLAUDE.md"),
    ("gemini_md", "GEMINI.md"),
    ("prek_toml", "prek.toml"),
    ("conviction_export", "scripts/export_conviction_rank.py"),
    ("conviction_lock", "scripts/export_conviction_rank.py.lock"),
    ("upstream_map_toml", "upstream-map.toml"),
    ("upstream_md", "UPSTREAM.md"),
    ("atlas_md", "docs/STARRED_AND_BEYOND_ATLAS.md"),
    ("orca_yaml", "orca.yaml"),
    ("convergence_lanes_yaml", "convergence-lanes.yaml"),
    ("upstream_skills_lock_json", "UPSTREAM_SKILLS_LOCK.json"),
    ("pyproject_toml", "pyproject.toml"),
    ("uv_lock", "uv.lock"),
)
_REQ_GOV = (
    "SOTA_CONVERGENCE_MANIFEST.json",
    "docker/compose.convergence.yml",
    "scripts/convergence_host.sh",
    *(rel for _, rel in _SEALED_INPUTS),
)


def count_src_lines(src_dir: Path) -> dict[str, int]:
    """Count lines recursively per Python module inside src/sota_convergence/."""
    return {
        p.relative_to(src_dir).as_posix(): len(p.read_text("utf-8").splitlines())
        for p in sorted(src_dir.rglob("*.py"))
        if "__pycache__" not in p.parts
    }


def discover_adrs(adr_dir: Path) -> list[Path]:
    """Return sorted MADR 4.0 ADR files matching ADR-NNNN-*.md."""
    if not adr_dir.exists():
        return []
    return sorted(p for p in adr_dir.iterdir() if p.is_file() and ADR_FILENAME_RE.match(p.name))


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _sha256_tree(repo_root: Path, paths: list[Path]) -> str:
    h = hashlib.sha256()
    for p in sorted(paths):
        if p.is_file():
            h.update(f"{p.relative_to(repo_root).as_posix()}:{_sha256_file(p)}\n".encode())
    return h.hexdigest()


def _parse_compose_services(compose_path: Path) -> dict[str, Any]:
    raw = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
    services = raw.get("services", {}) if isinstance(raw, dict) else {}
    if not isinstance(services, dict):
        return {}
    return {
        name: {
            "ports": p if isinstance(p := cfg.get("ports"), list) else [],
            "profiles": pr if isinstance(pr := cfg.get("profiles"), list) else [],
            "network_mode": cfg.get("network_mode"),
            "read_only": bool(cfg.get("read_only", False)),
            "cap_drop": cd if isinstance(cd := cfg.get("cap_drop"), list) else [],
            "user": cfg.get("user"),
        }
        for name, cfg in sorted(services.items())
        if isinstance(cfg, dict)
    }


def _check_pyproject_overlaps(pyproject_path: Path, rejected: set[str]) -> list[str]:
    cfg = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
    proj = cfg.get("project", {})
    specs = list(proj.get("dependencies", []))
    for grp in proj.get("optional-dependencies", {}).values():
        specs.extend(grp)
    for grp in cfg.get("dependency-groups", {}).values():
        specs.extend(item for item in grp if isinstance(item, str))
    direct = {
        re.split(r"[<>=!~;\[\s@]", s.strip(), maxsplit=1)[0].lower().replace("_", "-")
        for s in specs
        if s.strip()
    }
    bad = sorted(direct & {r.lower().replace("_", "-") for r in rejected})
    return [f"Direct pyproject.toml dependencies overlap rejected_overlaps: {bad}"] if bad else []


def build_convergence_manifest(repo_root: Path) -> dict[str, Any]:
    """Build deterministic convergence manifest covering planes, ADRs, LOC, and supply chain."""
    src_dir = repo_root / "src" / "sota_convergence"
    upstream_map = tomllib.loads((repo_root / "upstream-map.toml").read_text("utf-8"))
    src_counts, adr_paths = count_src_lines(src_dir), discover_adrs(repo_root / "docs" / "adr")
    compose_p = repo_root / "docker/compose.convergence.yml"
    host_p = repo_root / "scripts/convergence_host.sh"
    raw_doc = yaml.safe_load((repo_root / "convergence-lanes.yaml").read_text("utf-8"))
    lanes_list = (
        rl if isinstance(raw_doc, dict) and isinstance(rl := raw_doc.get("lanes"), list) else []
    )
    planes = {
        pid: {k: list(e.get(k, [])) for k in ("winners", "rejected_overlaps", "upgrade_triggers")}
        | {"name": e["name"]}
        for pid, e in sorted(upstream_map.get("planes", {}).items())
    }
    inputs = {k: _sha256_file(repo_root / rel) for k, rel in _SEALED_INPUTS}
    inputs["dockerfiles_sha256"] = _sha256_tree(
        repo_root, list((repo_root / "docker").glob("Dockerfile*"))
    )
    inputs["templates_sha256"] = _sha256_tree(repo_root, list((repo_root / "templates").rglob("*")))
    inputs["verifier"] = _sha256_tree(repo_root, list(repo_root.glob("scripts/*backtest*.py")))
    src_py = [p for p in src_dir.rglob("*.py") if "__pycache__" not in p.parts]
    inputs["src_sha256"] = _sha256_tree(repo_root, src_py)
    payload: dict[str, Any] = {
        "schema_version": "2.0.0",
        "repo_name": "compounding-research",
        "budget": upstream_map.get("budget", {}),
        "src_loc": {"total": sum(src_counts.values()), "modules": src_counts},
        "adrs": {
            "count": len(adr_paths),
            "files": [p.name for p in adr_paths],
            "sha256": {p.name: _sha256_file(p) for p in adr_paths},
        },
        "planes": planes,
        "orca_lanes": [ln["id"] for ln in lanes_list if isinstance(ln, dict) and "id" in ln],
        "hosting": {
            "docker_compose_sha256": _sha256_file(compose_p),
            "docker_services": _parse_compose_services(compose_p),
            "mac_host_script_sha256": _sha256_file(host_p),
        },
        "inputs_sha256": inputs,
    }
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    payload["manifest_sha256"] = hashlib.sha256(canonical).hexdigest()
    return payload


def verify_convergence_manifest(repo_root: Path) -> list[str]:
    """Return a list of structural, LOC, ADR, hosting, or SHA-256 drift violations."""
    if missing := [rel for rel in _REQ_GOV if not (repo_root / rel).is_file()]:
        return [f"Missing required governance file(s): {missing}"]
    v: list[str] = []
    expected = build_convergence_manifest(repo_root)
    if json.loads((repo_root / "SOTA_CONVERGENCE_MANIFEST.json").read_text("utf-8")) != expected:
        v.append("SOTA_CONVERGENCE_MANIFEST.json drifted from current repository state.")
    b = expected.get("budget", {})
    max_prod, max_mod, max_adrs = (
        int(b.get("max_prod_loc", 1200)),
        int(b.get("max_module_loc", 350)),
        int(b.get("max_adrs", 12)),
    )
    if expected["src_loc"]["total"] > max_prod:
        v.append(f"src/sota_convergence total LOC {expected['src_loc']['total']} > {max_prod}")
    v.extend(
        f"Module {mod} LOC {lines} > {max_mod}"
        for mod, lines in expected["src_loc"]["modules"].items()
        if lines > max_mod
    )
    adrs = expected["adrs"]["files"]
    if not (1 <= len(adrs) <= max_adrs):
        v.append(f"ADR count {len(adrs)} must stay bounded in 1..{max_adrs}")
    for idx, fname in enumerate(adrs, start=1):
        if not (m := ADR_FILENAME_RE.match(fname)) or int(m.group(1)) != idx:
            v.append(f"ADR numbering out of sequence at {fname} (expected {idx:04d})")
    seen_w, all_rej = dict[str, str](), set[str]()
    for pid, entry in expected["planes"].items():
        all_rej.update(entry["rejected_overlaps"])
        for w in entry["winners"]:
            if w in seen_w:
                v.append(f"Duplicate winner '{w}' across {seen_w[w]} and {pid}")
            seen_w[w] = pid
    if ov := sorted(set(seen_w) & all_rej):
        v.append(f"Winners overlap rejected_overlaps: {ov}")
    v.extend(_check_pyproject_overlaps(repo_root / "pyproject.toml", all_rej))
    v.extend(load_and_validate_orca(repo_root)[1])
    services, seen_ports = expected["hosting"]["docker_services"], dict[int, str]()
    for sn, svc in services.items():
        for spec in svc.get("ports", []):
            if not (m := _PARAM_PORT_RE.fullmatch(str(spec))):
                v.append(f"Service {sn} port {spec!r} must use 127.0.0.1 param binding")
                continue
            hp = int(m.group(1))
            if hp in _BROKER_PORTS:
                v.append(f"Service {sn} port {hp} collides with broker port")
            if hp in seen_ports:
                v.append(f"Duplicate Compose host port {hp} on {sn}")
            seen_ports[hp] = sn
    if not (sb := services.get("evolution-sandbox")):
        v.append("Missing evolution-sandbox service in docker/compose.convergence.yml")
    else:
        checks = (
            (sb.get("profiles") == ["sandbox"], "evolution-sandbox requires profiles: [sandbox]"),
            (sb.get("network_mode") == "none", "evolution-sandbox must enforce network_mode: none"),
            (bool(sb.get("read_only")), "evolution-sandbox must enforce read_only: true"),
            ("ALL" in sb.get("cap_drop", []), "evolution-sandbox must drop ALL Linux capabilities"),
            (sb.get("user") == "1000:1000", "evolution-sandbox requires non-root user 1000:1000"),
            (not sb.get("ports"), "evolution-sandbox must not publish host ports"),
        )
        v.extend(msg for ok, msg in checks if not ok)
    if "MAC_BROKER_PORTS=0" not in (repo_root / "scripts/convergence_host.sh").read_text("utf-8"):
        v.append("scripts/convergence_host.sh missing MAC_BROKER_PORTS=0 guard")
    return v
