"""Deterministic SHA-256 manifest builder and zero-overlap governance verifier."""

from __future__ import annotations

import hashlib
import hmac
import json
import re
import tomllib
from pathlib import Path
from typing import Any

import yaml

from sota_convergence.lanes import load_and_validate_orca

ADR_FILENAME_RE = re.compile(r"^ADR-(\d{4})-[a-z0-9-]+\.md$")
_PARAM_PORT_RE = re.compile(r"^127\.0\.0\.1:\$\{CONVERGENCE_[A-Z0-9_]+_PORT:-(\d+)\}:(\d+)$")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_BROKER_PORTS = {4000 + 1, 4000 + 2, 7490 + 6, 7490 + 7, 8790 + 6, 8790 + 8}
_S1 = "agents_md:AGENTS.md claude_md:CLAUDE.md gemini_md:GEMINI.md prek_toml:prek.toml "
_S2 = "conviction_export:scripts/export_conviction_rank.py upstream_map_toml:upstream-map.toml "
_S3 = "conviction_lock:scripts/export_conviction_rank.py.lock upstream_md:UPSTREAM.md "
_S4 = "trading_prereg_v1:configs/trading_prereg.v1.json atlas_md:docs/STARRED_AND_BEYOND_ATLAS.md "
_S5 = "orca_yaml:orca.yaml convergence_lanes_yaml:convergence-lanes.yaml uv_lock:uv.lock "
_S6 = "upstream_skills_lock_json:UPSTREAM_SKILLS_LOCK.json pyproject_toml:pyproject.toml"
_SEALED_INPUTS = tuple(tuple(x.split(":", 1)) for x in (_S1 + _S2 + _S3 + _S4 + _S5 + _S6).split())
_GOV_EXTRA = (
    "SOTA_CONVERGENCE_MANIFEST.json",
    "docker/compose.convergence.yml",
    "scripts/convergence_host.sh",
)
_REQ_GOV = (*_GOV_EXTRA, *(rel for _, rel in _SEALED_INPUTS))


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


def load_sealed_prereg_sha256(repo_root: Path | None = None) -> str | None:
    """Return exact 64-hex SHA-256 of configs/trading_prereg.v1.json matching sealed manifest."""
    root = repo_root or Path(__file__).resolve().parents[2]
    prereg, mp = root / "configs/trading_prereg.v1.json", root / "SOTA_CONVERGENCE_MANIFEST.json"
    if not prereg.is_file() or not mp.is_file():
        return None
    actual = _sha256_file(prereg)
    try:
        doc = json.loads(mp.read_text("utf-8"))
    except (OSError, ValueError):
        return None
    inp = doc.get("inputs_sha256") if isinstance(doc, dict) else None
    s = inp.get("trading_prereg_v1") if isinstance(inp, dict) else None
    ok = isinstance(s, str) and bool(_HEX64_RE.fullmatch(s))
    return actual if ok and hmac.compare_digest(actual, s) else None


def _sha256_tree(repo_root: Path, paths: list[Path]) -> str:
    h = hashlib.sha256()
    for p in sorted(paths):
        if p.is_file():
            h.update(f"{p.relative_to(repo_root).as_posix()}:{_sha256_file(p)}\n".encode())
    return h.hexdigest()


def _parse_compose_services(compose_path: Path) -> dict[str, Any]:
    raw = yaml.safe_load(compose_path.read_text("utf-8"))
    svcs = raw.get("services", {}) if isinstance(raw, dict) else {}
    return {
        n: {
            "ports": p if isinstance(p := c.get("ports"), list) else [],
            "profiles": pr if isinstance(pr := c.get("profiles"), list) else [],
            "network_mode": c.get("network_mode"),
            "read_only": bool(c.get("read_only", False)),
            "cap_drop": cd if isinstance(cd := c.get("cap_drop"), list) else [],
            "user": c.get("user"),
        }
        for n, c in (sorted(svcs.items()) if isinstance(svcs, dict) else ())
        if isinstance(c, dict)
    }


def _check_pyproject_overlaps(pyproject_path: Path, rejected: set[str]) -> list[str]:
    cfg = tomllib.loads(pyproject_path.read_text("utf-8"))
    p, dgs = cfg.get("project", {}), cfg.get("dependency-groups", {})
    if not isinstance(p, dict) or not isinstance(dgs, dict):
        raise TypeError("pyproject.toml [project]/[dependency-groups] must be tables")
    deps, opt = p.get("dependencies", []), p.get("optional-dependencies", {})
    if not isinstance(deps, list) or not isinstance(opt, dict):
        raise TypeError("pyproject.toml dependencies/optional-dependencies malformed")
    if any(not isinstance(g, list) for g in opt.values()):
        raise TypeError("pyproject.toml optional-dependencies groups must be lists")
    specs: list[Any] = [*deps, *(x for g in opt.values() for x in g)]
    if any(not isinstance(s, str) for s in specs):
        raise TypeError("pyproject.toml direct/optional dependencies must be strings")
    for grp in dgs.values():
        if not isinstance(grp, list):
            raise TypeError("pyproject.toml dependency-groups must be lists")
        for x in grp:
            if isinstance(x, str):
                specs.append(x)
                continue
            ok = isinstance(x, dict) and set(x) == {"include-group"}
            if not (ok and isinstance(g := x["include-group"], str) and g.strip()):
                raise ValueError("Invalid pyproject.toml dependency-groups entry")
    direct = {
        re.split(r"[<>=!~;\[\s@]", s.strip(), maxsplit=1)[0].lower().replace("_", "-")
        for s in specs
        if s.strip()
    }
    bad = sorted(direct & {r.lower().replace("_", "-") for r in rejected})
    return [f"Direct pyproject.toml dependencies overlap rejected_overlaps: {bad}"] if bad else []


def build_convergence_manifest(repo_root: Path) -> dict[str, Any]:
    """Build deterministic convergence manifest covering planes, ADRs, LOC, and supply chain."""
    d = repo_root
    src_dir, adrs = d / "src/sota_convergence", discover_adrs(d / "docs/adr")
    up = tomllib.loads((d / "upstream-map.toml").read_text("utf-8"))
    sc_map = count_src_lines(src_dir)
    cp, hp = d / "docker/compose.convergence.yml", d / "scripts/convergence_host.sh"
    raw_doc = yaml.safe_load((d / "convergence-lanes.yaml").read_text("utf-8"))
    lanes = rl if isinstance(raw_doc, dict) and isinstance(rl := raw_doc.get("lanes"), list) else []
    planes = {
        pid: {k: list(e.get(k, [])) for k in ("winners", "rejected_overlaps", "upgrade_triggers")}
        | {"name": e["name"]}
        for pid, e in sorted(up.get("planes", {}).items())
    }
    src_py = [p for p in src_dir.rglob("*.py") if "__pycache__" not in p.parts]
    inputs = {
        **{k: _sha256_file(d / rel) for k, rel in _SEALED_INPUTS},
        "dockerfiles_sha256": _sha256_tree(d, list((d / "docker").glob("Dockerfile*"))),
        "templates_sha256": _sha256_tree(d, list((d / "templates").rglob("*"))),
        "verifier": _sha256_tree(d, list(d.glob("scripts/*backtest*.py"))),
        "src_sha256": _sha256_tree(d, src_py),
    }
    adr_sha = {p.name: _sha256_file(p) for p in adrs}
    host = {"docker_compose_sha256": _sha256_file(cp), "mac_host_script_sha256": _sha256_file(hp)}
    host["docker_services"] = _parse_compose_services(cp)
    payload: dict[str, Any] = {
        "schema_version": "2.0.0",
        "repo_name": "compounding-research",
        "budget": up.get("budget", {}),
        "src_loc": {"total": sum(sc_map.values()), "modules": sc_map},
        "adrs": {"count": len(adrs), "files": [p.name for p in adrs], "sha256": adr_sha},
        "planes": planes,
        "orca_lanes": [ln["id"] for ln in lanes if isinstance(ln, dict) and "id" in ln],
        "hosting": host,
        "inputs_sha256": inputs,
    }
    canon = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    payload["manifest_sha256"] = hashlib.sha256(canon).hexdigest()
    return payload


def verify_convergence_manifest(repo_root: Path) -> list[str]:
    """Return a list of structural, LOC, ADR, hosting, or SHA-256 drift violations."""
    if missing := [rel for rel in _REQ_GOV if not (repo_root / rel).is_file()]:
        return [f"Missing required governance file(s): {missing}"]
    v, exp = [], build_convergence_manifest(repo_root)
    if json.loads((repo_root / "SOTA_CONVERGENCE_MANIFEST.json").read_text("utf-8")) != exp:
        v.append("SOTA_CONVERGENCE_MANIFEST.json drifted from current repository state.")
    b = exp.get("budget", {})
    mp, mm = int(b.get("max_prod_loc", 1200)), int(b.get("max_module_loc", 350))
    ma = int(b.get("max_adrs", 12))
    if exp["src_loc"]["total"] > mp:
        v.append(f"src/sota_convergence total LOC {exp['src_loc']['total']} > {mp}")
    v.extend(f"Module {m} LOC {n} > {mm}" for m, n in exp["src_loc"]["modules"].items() if n > mm)
    adrs = exp["adrs"]["files"]
    if not (1 <= len(adrs) <= ma):
        v.append(f"ADR count {len(adrs)} must stay bounded in 1..{ma}")
    for i, fn in enumerate(adrs, 1):
        if not (m := ADR_FILENAME_RE.match(fn)) or int(m.group(1)) != i:
            v.append(f"ADR numbering out of sequence at {fn} (expected {i:04d})")
    seen_w, all_rej = dict[str, str](), set[str]()
    for pid, e in exp["planes"].items():
        all_rej.update(e["rejected_overlaps"])
        for w in e["winners"]:
            if w in seen_w:
                v.append(f"Duplicate winner '{w}' across {seen_w[w]} and {pid}")
            seen_w[w] = pid
    if ov := sorted(set(seen_w) & all_rej):
        v.append(f"Winners overlap rejected_overlaps: {ov}")
    v.extend(_check_pyproject_overlaps(repo_root / "pyproject.toml", all_rej))
    v.extend(load_and_validate_orca(repo_root)[1])
    svcs, seen_p = exp["hosting"]["docker_services"], dict[int, str]()
    for sn, svc in svcs.items():
        for spec in svc.get("ports", []):
            if not (m := _PARAM_PORT_RE.fullmatch(str(spec))):
                v.append(f"Service {sn} port {spec!r} must use 127.0.0.1 param binding")
                continue
            hp = int(m.group(1))
            if hp in _BROKER_PORTS:
                v.append(f"Service {sn} port {hp} collides with broker port")
            if hp in seen_p:
                v.append(f"Duplicate Compose host port {hp} on {sn}")
            seen_p[hp] = sn
    if not (sb := svcs.get("evolution-sandbox")):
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
