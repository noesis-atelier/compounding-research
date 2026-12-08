"""Fail-closed repository governance audit across planes, ADRs, LOC, tracks, Atlas & lanes."""

from __future__ import annotations

import hashlib
import json
import re
import sys
import tomllib
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from sota_convergence.contracts import ConvergenceTrack
from sota_convergence.manifest import build_convergence_manifest, verify_convergence_manifest
from sota_convergence.tracks import TRACK_REGISTRY

_COMPOSE_PORT_RE = re.compile(r"^127\.0\.0\.1:\$\{(CONVERGENCE_[A-Z0-9_]+_PORT):-(\d+)\}:(\d+)$")
_AUDIT_BROKER_PORTS = {4000 + 1, 4000 + 2, 7490 + 6, 7490 + 7, 8790 + 6, 8790 + 8}
_WRAPPER_BINS = {"sh", "bash", "dash", "zsh", "python", "python3", "env"}
_MLFLOW_FORBIDDEN_FLAGS = (
    "--disable-security-middleware",
    "--uvicorn-opts",
    "--gunicorn-opts",
    "--waitress-opts",
)
_MLFLOW_FORBIDDEN_ENV = {
    "MLFLOW_SERVER_DISABLE_SECURITY_MIDDLEWARE",
    "MLFLOW_SERVER_ALLOWED_HOSTS",
    "MLFLOW_SERVER_CORS_ALLOWED_ORIGINS",
    "MLFLOW_UVICORN_OPTS",
    "MLFLOW_GUNICORN_OPTS",
    "MLFLOW_HOST",
    "MLFLOW_PORT",
}


class ComposeBuildModel(BaseModel):
    model_config = ConfigDict(extra="forbid")
    context: str
    dockerfile: str = "Dockerfile"
    args: dict[str, str | int | float | bool | None] | list[str] | None = None


class ComposeDependsOnModel(BaseModel):
    model_config = ConfigDict(extra="forbid")
    condition: Literal["service_started", "service_healthy", "service_completed_successfully"] = (
        "service_started"
    )
    restart: bool | None = None
    required: bool | None = None


class ComposeServiceModel(BaseModel):
    model_config = ConfigDict(extra="forbid")
    image: str | None = None
    build: ComposeBuildModel | str | None = None
    cpus: float | int | str | None = None
    mem_limit: str | None = None
    pull_policy: str | None = None
    user: str | None = None
    working_dir: str | None = None
    command: list[str] | str | None = None
    entrypoint: list[str] | str | None = None
    ports: list[str] = Field(default_factory=list)
    volumes: list[str] = Field(default_factory=list)
    environment: list[str] | dict[str, str | int | float | bool | None] = Field(
        default_factory=list
    )
    depends_on: list[str] | dict[str, ComposeDependsOnModel] = Field(default_factory=list)
    restart: str | None = None
    logging: dict[str, Any] | None = None
    profiles: list[str] = Field(default_factory=list)
    network_mode: str | None = None
    read_only: bool | None = None
    cap_drop: list[str] = Field(default_factory=list)
    security_opt: list[str] = Field(default_factory=list)
    tmpfs: list[str] = Field(default_factory=list)
    networks: list[str] | dict[str, Any] | None = None
    healthcheck: dict[str, Any] | None = None

    @model_validator(mode="after")
    def _require_image_or_build(self) -> ComposeServiceModel:
        if not self.image and not self.build:
            raise ValueError("Compose service must specify 'image' or 'build'")
        return self


class ComposeFileModel(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str | None = None
    services: dict[str, ComposeServiceModel]
    volumes: dict[str, Any] = Field(default_factory=dict)
    networks: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _require_non_empty_services(self) -> ComposeFileModel:
        if not self.services:
            raise ValueError("Compose file must define at least one service")
        return self


_UPSTREAM_ROW_RE = re.compile(
    r"^\|\s*\*\*(P[1-7])\*\*\s*\|\s*`([a-zA-Z0-9._-]+)`\s*\|\s*"
    r"\[([A-Za-z0-9._-]+/[A-Za-z0-9._-]+)\]\((https://github\.com/\3)\)\s*\|\s*"
    r"([^|]+?)\s*\|\s*(.+?)\s*\|$"
)
_SLUG_LINK_RE = re.compile(r"\[([A-Za-z0-9._-]+/[A-Za-z0-9._-]+)\]\(https://github\.com/\1\)")
_SHA40_RE = re.compile(r"^[0-9a-f]{40}$")
_OSI_RUNTIME_LICENSES = {
    "MIT",
    "Apache-2.0",
    "Apache-2.0 OR MIT",
    "BSD-3-Clause",
    "MPL-2.0",
    "NCSA",
    "LGPL-3.0-or-later",
}
_ISOLATED_COPYLEFT_LICENSES = {"grafana": "AGPL-3.0", "shellcheck": "GPL-3.0"}
_UI_SUFFIXES = {".html", ".js", ".css"}
_BUCKET_SPECS: tuple[tuple[str, str, str], ...] = (
    ("BEYOND_STARRED_FRONTIER", "### 3b.", "## 4."),
    ("ACTIVE_WINNER", "### Active Converged Winners (`ACTIVE_WINNER`)", "### "),
    ("TRACK_A_PINNED_REF", "### Track-A Pinned Shelf References (`TRACK_A_PINNED_REF`)", "### "),
    ("EARNED_TRIGGER_WATCH", "### Earned-Trigger Watchlist (`EARNED_TRIGGER_WATCH`)", "### "),
    ("RETIRED_OVERLAP", "### Retired & Banned Overlaps (`RETIRED_OVERLAP`)", "### "),
    ("REFUSED_HAZARD", "### Refused Hazards (`REFUSED_HAZARD`)", "### "),
)


def _audit_upstream_md(repo_root: Path, upstream_map: dict[str, Any]) -> tuple[list[str], set[str]]:
    errors: list[str] = []
    md_path = repo_root / "UPSTREAM.md"
    if not md_path.is_file():
        return ["Missing UPSTREAM.md"], set()
    text = md_path.read_text(encoding="utf-8")
    sec1 = text.split("## 1.", 1)[-1].split("## 2.", 1)[0] if "## 1." in text else text

    expected_pairs = {
        (plane_id, winner)
        for plane_id, entry in upstream_map.get("planes", {}).items()
        for winner in entry.get("winners", [])
    }
    seen_pairs: set[tuple[str, str]] = set()
    seen_ids: set[str] = set()
    slugs: set[str] = set()

    for line in sec1.splitlines():
        m = _UPSTREAM_ROW_RE.match(line.strip())
        if not m:
            continue
        plane, winner_id, slug, _url, lic, _role = (g.strip() for g in m.groups())
        if winner_id in seen_ids:
            errors.append(f"UPSTREAM.md duplicate winner_id {winner_id!r}")
        if slug.lower() in slugs:
            errors.append(f"UPSTREAM.md duplicate GitHub slug {slug!r}")
        iso_lic = _ISOLATED_COPYLEFT_LICENSES.get(winner_id)
        if lic not in _OSI_RUNTIME_LICENSES and lic != iso_lic:
            errors.append(
                f"UPSTREAM.md disallowed/non-allowlisted SPDX license {lic!r} on {winner_id}"
            )
        seen_ids.add(winner_id)
        seen_pairs.add((plane, winner_id))
        slugs.add(slug.lower())

    if seen_pairs != expected_pairs:
        missing = sorted(expected_pairs - seen_pairs)
        extra = sorted(seen_pairs - expected_pairs)
        errors.append(f"UPSTREAM.md bijection mismatch missing={missing} extra={extra}")
    return errors, slugs


def _audit_files_matrix(
    repo_root: Path, upstream_map: dict[str, Any], winners: set[str]
) -> list[str]:
    errors: list[str] = []
    declared = upstream_map.get("files", {})
    actual: set[str] = set()
    for folder in ("src/sota_convergence", "scripts", "evals", "notebooks"):
        base = repo_root / folder
        if not base.is_dir():
            continue
        for py_file in sorted(base.rglob("*.py")):
            if "__pycache__" in py_file.parts or (
                folder in {"evals", "notebooks"} and py_file.name == "__init__.py"
            ):
                continue
            actual.add(py_file.relative_to(repo_root).as_posix())

    if missing := sorted(actual - set(declared)):
        errors.append(f"Undeclared Python files in upstream-map.toml [files]: {missing}")
    if dead := sorted(set(declared) - actual):
        errors.append(f"Dead [files] entries in upstream-map.toml: {dead}")

    for rel, meta in sorted(declared.items()):
        how = meta.get("how")
        if how not in {"install", "integrate", "build-on"}:
            errors.append(f"[files.{rel}] invalid how={how!r}")
        if (up := meta.get("upstream")) not in winners:
            errors.append(f"[files.{rel}] upstream {up!r} not in active winners")
        for sec in meta.get("secondary_upstreams", []):
            if sec not in winners:
                errors.append(f"[files.{rel}] secondary_upstream {sec!r} not in active winners")
        fpath = repo_root / rel
        if fpath.is_file():
            loc = len(fpath.read_text(encoding="utf-8").splitlines())
            cap = int(meta.get("max_loc", 350 if rel.startswith("src/") else 500))
            if loc > cap:
                errors.append(f"[files.{rel}] LOC {loc} > max_loc {cap}")
    return errors


def _audit_atlas(
    repo_root: Path, upstream_map: dict[str, Any], winner_slugs: set[str]
) -> list[str]:
    errors: list[str] = []
    atlas_path = repo_root / "docs" / "STARRED_AND_BEYOND_ATLAS.md"
    if not atlas_path.is_file():
        return ["Missing docs/STARRED_AND_BEYOND_ATLAS.md"]
    text = atlas_path.read_text(encoding="utf-8")

    bucket_slugs: dict[str, set[str]] = {}
    all_seen: dict[str, str] = {}
    for bucket, start_hdr, end_hdr in _BUCKET_SPECS:
        if bucket not in text or start_hdr not in text:
            errors.append(f"Atlas missing bucket section {bucket!r}")
            continue
        tail = text.split(start_hdr, 1)[1]
        block = tail.split(end_hdr, 1)[0] if end_hdr in tail else tail
        raw_links = _SLUG_LINK_RE.findall(block)
        norm_set: set[str] = set()
        for slug in raw_links:
            norm = slug.lower()
            if norm in norm_set:
                errors.append(f"Atlas duplicate slug {slug!r} inside {bucket}")
            if norm in all_seen:
                errors.append(f"Atlas slug {slug!r} duplicated across {all_seen[norm]} & {bucket}")
            norm_set.add(norm)
            all_seen[norm] = bucket
        bucket_slugs[bucket] = norm_set

    if bucket_slugs.get("ACTIVE_WINNER", set()) != winner_slugs:
        errors.append("Atlas ACTIVE_WINNER slugs do not biject UPSTREAM.md 52 winners")

    rejected = {
        r.lower().replace("-", "").replace("_", "")
        for p in upstream_map.get("planes", {}).values()
        for r in p["rejected_overlaps"]
    }
    for check_bucket in ("ACTIVE_WINNER", "BEYOND_STARRED_FRONTIER"):
        for slug in bucket_slugs.get(check_bucket, set()):
            if slug.split("/", 1)[1].replace("-", "").replace("_", "") in rejected:
                errors.append(f"Atlas {check_bucket} repo {slug} overlaps rejected_overlaps")

    for folder in ("src", "docs", "notebooks", "evals"):
        root = repo_root / folder
        if root.is_dir():
            for item in root.rglob("*"):
                if item.is_file() and item.suffix.lower() in _UI_SUFFIXES:
                    errors.append(f"Forbidden custom UI asset: {item.relative_to(repo_root)}")
                if folder == "docs" and item.is_file() and item.suffix.lower() == ".md":
                    lower_md = item.read_text(encoding="utf-8").lower()
                    if any(tag in lower_md for tag in ("<script", "<style", "<iframe")):
                        errors.append(f"Forbidden raw HTML tag in {item.relative_to(repo_root)}")
    return errors


def _audit_skills_lock(repo_root: Path) -> list[str]:
    lock_path = repo_root / "UPSTREAM_SKILLS_LOCK.json"
    if not lock_path.is_file():
        return ["Missing UPSTREAM_SKILLS_LOCK.json"]
    lock = json.loads(lock_path.read_text(encoding="utf-8"))
    skills = lock.get("skills", [])
    errors: list[str] = []
    if lock.get("skills_count") != len(skills) or not skills:
        errors.append("UPSTREAM_SKILLS_LOCK.json skills_count mismatch or empty")
    expected_sha = hashlib.sha256(json.dumps(skills, sort_keys=True).encode()).hexdigest()
    if lock.get("lock_sha256") != expected_sha:
        errors.append("UPSTREAM_SKILLS_LOCK.json lock_sha256 checksum mismatch")
    for sk in skills:
        sname = str(sk.get("skill", "")).strip()
        lic = str(sk.get("license", "")).strip()
        if lic not in _OSI_RUNTIME_LICENSES:
            errors.append(f"UPSTREAM_SKILLS_LOCK.json bad license {lic!r} on {sname}")
        sha_commit = str(sk.get("commit_sha", "")).strip()
        if not _SHA40_RE.fullmatch(sha_commit):
            errors.append(
                f"UPSTREAM_SKILLS_LOCK.json non-immutable commit_sha {sha_commit!r} on {sname}"
            )
        rel_p = str(sk.get("source_rel_path", "")).strip()
        skill_path = (
            repo_root / rel_p if rel_p else repo_root / ".agents" / "skills" / sname / "SKILL.md"
        )
        if not skill_path.is_file():
            errors.append(
                f"UPSTREAM_SKILLS_LOCK.json missing skill file on disk: {rel_p or skill_path}"
            )
        elif hashlib.sha256(skill_path.read_bytes()).hexdigest() != str(sk.get("skill_sha256", "")):
            errors.append(f"UPSTREAM_SKILLS_LOCK.json skill_sha256 mismatch on disk for {sname}")
    locked_names = {str(s["skill"]) for s in skills}
    if len(locked_names) != len(skills):
        errors.append("UPSTREAM_SKILLS_LOCK.json contains duplicate skill entries")
    sdir = repo_root / ".agents" / "skills"
    disk_skills = {p.name for p in sdir.iterdir() if p.is_dir()} if sdir.is_dir() else set()
    if disk_skills != locked_names:
        errors.append(f".agents/skills mismatch: {sorted(disk_skills)} != {sorted(locked_names)}")
    lanes_doc = yaml.safe_load((repo_root / "convergence-lanes.yaml").read_text("utf-8")) or {}
    raw_lanes = lanes_doc.get("lanes") if isinstance(lanes_doc, dict) else None
    lanes_list = [ln for ln in (raw_lanes or []) if isinstance(ln, dict)]
    used_names = {str(sk) for ln in lanes_list for sk in (ln.get("skills") or [])}
    if orphans := sorted(locked_names - used_names):
        errors.append(f"Orphan skills in UPSTREAM_SKILLS_LOCK.json unused in lanes: {orphans}")
    agents_cfg = lanes_doc.get("agents") if isinstance(lanes_doc, dict) else {}
    pinned = {
        str(a): str(c.get("model", "")).strip()
        for a, c in (agents_cfg.items() if isinstance(agents_cfg, dict) else ())
        if isinstance(c, dict) and str(c.get("model", "")).strip()
    }
    for ln in lanes_list:
        lid, lskills = str(ln.get("id", "?")), [str(sk) for sk in (ln.get("skills") or [])]
        if len(lskills) != len(set(lskills)):
            errors.append(f"{lid}: duplicate skills in convergence-lanes.yaml")
        models = ln.get("models") if isinstance(ln.get("models"), dict) else {}
        sec_ag = str(ln.get("secondary_agent", "")).strip()
        if str(models.get("secondary", "")).split(":", 1)[0].strip() != sec_ag:
            errors.append(f"{lid}: models.secondary agent mismatches secondary_agent {sec_ag!r}")
        for slot in ("primary", "secondary", "reviewer", "fallback"):
            val = models.get(slot)
            for ref in [val] if isinstance(val, str) else (val if isinstance(val, list) else []):
                ag, sep, mid = str(ref).strip().partition(":")
                if not sep or not (exp := pinned.get(ag)) or mid != exp:
                    errors.append(f"{lid}: models.{slot} {ref!r} != pinned {ag}:{exp}")
    return errors


def _cmd_tokens(cmd: list[str] | str | None) -> list[str]:
    if cmd is None:
        return []
    return cmd.split() if isinstance(cmd, str) else [str(part) for part in cmd]


def _split_flag(tokens: list[str], flag: str) -> tuple[list[str], int]:
    vals: list[str] = []
    count = 0
    i, prefix = 0, f"{flag}="
    while i < len(tokens):
        tok = tokens[i]
        if tok == flag:
            count += 1
            if i + 1 < len(tokens):
                vals.append(tokens[i + 1])
                i += 2
                continue
        elif tok.startswith(prefix):
            count += 1
            vals.append(tok[len(prefix) :])
        i += 1
    return [item.strip() for v in vals for item in v.split(",") if item.strip()], count


def _has_wildcard(values: list[str]) -> bool:
    all_ifaces = ".".join(["0"] * 4)
    return any("*" in v or all_ifaces in v for v in values)


def _has_short_port(tokens: list[str]) -> bool:
    return any(
        t == "-p" or t.startswith("-p=") or (len(t) > 2 and t.startswith("-p") and t[2:].isdigit())
        for t in tokens
    )


def _env_keys(env: list[str] | dict[str, Any]) -> set[str]:
    if isinstance(env, dict):
        return {str(k).strip() for k in env}
    return {str(item).split("=", 1)[0].strip() for item in env}


def _has_wrapper(tokens: list[str]) -> bool:
    bad_sep = (";", "&", "|", "`")
    return any(
        Path(t).name in _WRAPPER_BINS or t == "-c" or any(s in t for s in bad_sep) for t in tokens
    )


def _check_web_svc(
    name: str,
    prefix: list[str],
    services: dict[str, ComposeServiceModel],
    port_bindings: dict[str, list[tuple[str, int, int]]],
    errors: list[str],
) -> tuple[ComposeServiceModel, list[str], str, int] | None:
    if (svc := services.get(name)) is None:
        errors.append(f"Missing required {name} service")
        return None
    tokens = _cmd_tokens(svc.command)
    if svc.entrypoint is not None:
        errors.append(f"{name} forbids entrypoint override")
    if tokens[: len(prefix)] != prefix or _has_wrapper(tokens):
        errors.append(f"{name} command must start with {' '.join(prefix)!r} without wrappers")
    pbinds = port_bindings.get(name, [])
    if len(pbinds) != 1:
        errors.append(f"{name} must expose exactly one parameterized loopback port")
        return None
    var_name, host_port, cont_port = pbinds[0]
    port_vals, port_cnt = _split_flag(tokens, "--port")
    if port_cnt != 1 or port_vals != [str(cont_port)] or _has_short_port(tokens):
        errors.append(f"{name} command must set single --port {cont_port}")
    return svc, tokens, f"${{{var_name}:-{host_port}}}", cont_port


def _validate_compose_cross_files(
    repo_root: Path,
    services: dict[str, ComposeServiceModel],
    container_ports: dict[str, set[int]],
    port_bindings: dict[str, list[tuple[str, int, int]]],
) -> list[str]:
    errors: list[str] = []
    if "dagster-webserver" not in services:
        errors.append("Missing required dagster-webserver service")
    if ml := _check_web_svc("mlflow", ["mlflow", "server"], services, port_bindings, errors):
        mlflow, tokens, port_expr, cont_port = ml
        if any(t == f or t.startswith(f"{f}=") for t in tokens for f in _MLFLOW_FORBIDDEN_FLAGS):
            errors.append("mlflow command contains forbidden security/server override flag")
        if bad_ml := sorted(_MLFLOW_FORBIDDEN_ENV & _env_keys(mlflow.environment)):
            errors.append(f"mlflow environment forbids override(s): {bad_ml}")
        allowed_hosts, ah_cnt = _split_flag(tokens, "--allowed-hosts")
        cors_origins, cors_cnt = _split_flag(tokens, "--cors-allowed-origins")
        req_hosts = {f"mlflow:{cont_port}", f"127.0.0.1:{port_expr}", f"localhost:{port_expr}"}
        req_origins = {f"http://127.0.0.1:{port_expr}", f"http://localhost:{port_expr}"}
        if ah_cnt != 1 or _has_wildcard(allowed_hosts) or set(allowed_hosts) != req_hosts:
            errors.append("mlflow --allowed-hosts must match mlflow.ports exactly once")
        if cors_cnt != 1 or _has_wildcard(cors_origins) or set(cors_origins) != req_origins:
            errors.append("mlflow --cors-allowed-origins must match mlflow.ports exactly once")

    if ins := _check_web_svc(
        "inspect-view", ["inspect", "view", "start"], services, port_bindings, errors
    ):
        inspect_svc, tokens, port_expr, cont_port = ins
        if bad_ins := sorted(
            k for k in _env_keys(inspect_svc.environment) if k.startswith("INSPECT_")
        ):
            errors.append(f"inspect-view environment forbids INSPECT_* override(s): {bad_ins}")
        if "--unsafe-allow-unauthenticated" not in tokens:
            errors.append("inspect-view command missing --unsafe-allow-unauthenticated")
        trusted_hosts, _ = _split_flag(tokens, "--trusted-host")
        trusted_origins, _ = _split_flag(tokens, "--trusted-origin")
        if _has_wildcard(trusted_hosts) or set(trusted_hosts) != {f"inspect-view:{cont_port}"}:
            errors.append(f"inspect-view --trusted-host must equal {{inspect-view:{cont_port}}}")
        req_origins = {f"http://127.0.0.1:{port_expr}", f"http://localhost:{port_expr}"}
        if _has_wildcard(trusted_origins) or set(trusted_origins) != req_origins:
            errors.append("inspect-view --trusted-origin mismatches inspect-view.ports URLs")

    if (prom := services.get("prometheus")) is None:
        errors.append("Missing required prometheus service")
    else:
        if prom.entrypoint is not None:
            errors.append("prometheus forbids entrypoint override")
        prom_yml = "/etc/prometheus/prometheus.yml"
        if f"./prometheus.yml:{prom_yml}:ro" not in [str(v) for v in prom.volumes]:
            errors.append("prometheus missing read-only ./prometheus.yml config mount")
        prom_toks = _cmd_tokens(prom.command)
        cfg_vals, cfg_cnt = _split_flag(prom_toks, "--config.file")
        if _has_wrapper(prom_toks) or cfg_cnt != 1 or cfg_vals != [prom_yml]:
            errors.append("prometheus requires clean --config.file=/etc/prometheus/prometheus.yml")

    prom_cfg_path = repo_root / "docker" / "prometheus.yml"
    if not prom_cfg_path.is_file():
        errors.append("Missing docker/prometheus.yml")
    else:
        prom_cfg = yaml.safe_load(prom_cfg_path.read_text(encoding="utf-8")) or {}
        scrapes = prom_cfg.get("scrape_configs") if isinstance(prom_cfg, dict) else None
        if not isinstance(scrapes, list) or not scrapes:
            errors.append("prometheus.yml must define non-empty scrape_configs")
        else:
            scraped_svcs: set[str] = set()
            for scrape in scrapes:
                if not isinstance(scrape, dict):
                    errors.append("prometheus.yml scrape_configs entries must be mappings")
                    continue
                for static in scrape.get("static_configs") or []:
                    if not isinstance(static, dict):
                        continue
                    for target in static.get("targets") or []:
                        t_str = str(target)
                        if ":" not in t_str:
                            errors.append(f"prometheus.yml scrape target {t_str!r} missing port")
                            continue
                        host, port_s = t_str.rsplit(":", 1)
                        svc = "prometheus" if host in {"localhost", "127.0.0.1"} else host
                        cports = container_ports.get(svc, set())
                        if svc not in services or not port_s.isdigit() or int(port_s) not in cports:
                            errors.append(f"prometheus.yml target {t_str!r} mismatches Compose")
                        else:
                            scraped_svcs.add(svc)
            if missing_svcs := sorted({"prometheus", "telemetry-exporter"} - scraped_svcs):
                errors.append(f"prometheus.yml missing scrape targets for {missing_svcs}")

    if (grafana := services.get("grafana")) is None:
        errors.append("Missing required grafana service")
    else:
        if grafana.entrypoint is not None:
            errors.append("grafana forbids entrypoint override")
        gf_vol = "./grafana/provisioning:/etc/grafana/provisioning:ro"
        if gf_vol not in [str(v) for v in grafana.volumes]:
            errors.append("grafana missing read-only ./grafana/provisioning mount")
        if "GF_PATHS_PROVISIONING" in _env_keys(grafana.environment):
            errors.append("grafana forbids GF_PATHS_PROVISIONING override")

    gf_ds_path = repo_root / "docker/grafana/provisioning/datasources/prometheus.yml"
    if not gf_ds_path.is_file():
        errors.append("Missing docker/grafana/provisioning/datasources/prometheus.yml")
    else:
        gf_cfg = yaml.safe_load(gf_ds_path.read_text(encoding="utf-8")) or {}
        prom_cports = container_ports.get("prometheus", set())
        prom_ds_count = 0
        datasources = gf_cfg.get("datasources") if isinstance(gf_cfg, dict) else None
        for ds in datasources or []:
            if isinstance(ds, dict) and ds.get("type") == "prometheus":
                prom_ds_count += 1
                raw_url = str(ds.get("url", ""))
                svc, _, port_s = raw_url.removeprefix("http://").rstrip("/").partition(":")
                if (
                    not raw_url.startswith("http://")
                    or svc != "prometheus"
                    or not port_s.isdigit()
                    or int(port_s) not in prom_cports
                ):
                    errors.append(f"Grafana prometheus url {raw_url!r} mismatches Compose")
        if prom_ds_count == 0:
            errors.append("Grafana provisioning missing type: prometheus datasource")
    return errors


def validate_compose(repo_root: Path) -> list[str]:
    """Offline PyYAML + Pydantic v2 schema, port, bind-mount, and sandbox validation."""
    compose_path = repo_root / "docker" / "compose.convergence.yml"
    if not compose_path.is_file():
        return ["Missing docker/compose.convergence.yml"]
    try:
        raw = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
        compose = ComposeFileModel.model_validate(raw)
    except (yaml.YAMLError, ValidationError) as exc:
        return [f"Compose schema validation failed: {exc}"]

    errors: list[str] = []
    repo_resolved = repo_root.resolve()
    artifacts_resolved = (repo_root / "artifacts").resolve()
    compose_dir = compose_path.parent
    declared_volumes = set(compose.volumes)
    for vol_name, vol_cfg in compose.volumes.items():
        if str(vol_name).startswith("~") or vol_cfg not in (None, {}):
            errors.append(f"Top-level volume {vol_name!r} forbids driver_opts, config, or ~ path")
    for net_name, net_cfg in compose.networks.items():
        if isinstance(net_cfg, dict) and (
            net_cfg.get("external") or net_cfg.get("driver") == "host"
        ):
            errors.append(f"Top-level network {net_name!r} forbids external or host driver")
    seen_ports: dict[int, str] = {}
    seen_vars: dict[str, int] = {}
    container_ports: dict[str, set[int]] = {}
    port_bindings: dict[str, list[tuple[str, int, int]]] = {}
    deps_map: dict[str, list[str]] = {}

    for svc_name, svc in compose.services.items():
        if svc_name != "evolution-sandbox" and svc.network_mode is not None:
            errors.append(f"Service {svc_name} forbids network_mode ({svc.network_mode!r})")
        if svc.networks is not None:
            if svc_name == "evolution-sandbox":
                errors.append("evolution-sandbox forbids networks override")
            elif bad_nets := sorted(set(svc.networks) - set(compose.networks)):
                errors.append(f"Service {svc_name} references undeclared network(s): {bad_nets}")
        if any(
            bad in str(opt).lower()
            for opt in svc.security_opt
            for bad in ("unconfined", "label=disable", "label:disable")
        ):
            errors.append(f"Service {svc_name} forbids unconfined security_opt")
        if svc.build is not None:
            build_ctx = svc.build if isinstance(svc.build, str) else svc.build.context
            dockerfile = "Dockerfile" if isinstance(svc.build, str) else svc.build.dockerfile
            ctx_dir = (compose_dir / build_ctx).resolve()
            df_path = (ctx_dir / dockerfile).resolve()
            if not ctx_dir.is_relative_to(repo_resolved) or not ctx_dir.is_dir():
                errors.append(f"Service {svc_name} build context {build_ctx!r} invalid")
            elif not df_path.is_relative_to(repo_resolved) or not df_path.is_file():
                errors.append(f"Service {svc_name} missing Dockerfile {dockerfile!r}")

        deps = (
            list(svc.depends_on)
            if isinstance(svc.depends_on, list)
            else list(svc.depends_on.keys())
        )
        deps_map[svc_name] = deps
        for dep in deps:
            if dep == svc_name or dep not in compose.services:
                errors.append(f"Service {svc_name} invalid depends_on target {dep!r}")
        if isinstance(svc.depends_on, dict):
            for dep, dep_cfg in svc.depends_on.items():
                if dep_cfg.condition == "service_healthy":
                    target = compose.services.get(dep)
                    if target is not None and (
                        not target.healthcheck or bool(target.healthcheck.get("disable"))
                    ):
                        errors.append(f"Service {svc_name} depends_on {dep!r} missing healthcheck")

        for vol in svc.volumes:
            parts = str(vol).split(":")
            if not 2 <= len(parts) <= 3:
                errors.append(f"Service {svc_name} invalid volume spec {vol!r}")
                continue
            src = parts[0]
            if src.startswith(("~", "/")):
                errors.append(f"Service {svc_name} host path volume {src!r} forbidden")
            elif not src.startswith("."):
                if src not in declared_volumes:
                    errors.append(f"Service {svc_name} references undeclared volume {src!r}")
            else:
                host_path = (compose_dir / src).resolve()
                if not host_path.is_relative_to(repo_resolved):
                    errors.append(f"Service {svc_name} bind mount {src!r} escapes repo root")
                elif not host_path.is_relative_to(artifacts_resolved) and not host_path.exists():
                    errors.append(f"Service {svc_name} bind mount missing on disk: {src!r}")

        cports: set[int] = set()
        pbinds: list[tuple[str, int, int]] = []
        for port_spec in svc.ports:
            match = _COMPOSE_PORT_RE.fullmatch(str(port_spec))
            if not match:
                errors.append(f"Service {svc_name} invalid loopback port {port_spec!r}")
                continue
            var_name, h_s, c_s = match.groups()
            host_port, cont_port = int(h_s), int(c_s)
            if not (1 <= host_port <= 65535 and 1 <= cont_port <= 65535):
                errors.append(f"Service {svc_name} port out of range: {port_spec!r}")
            if host_port in _AUDIT_BROKER_PORTS:
                errors.append(f"Service {svc_name} port {host_port} collides with broker port")
            if host_port in seen_ports:
                errors.append(
                    f"Duplicate host port {host_port} ({seen_ports[host_port]}, {svc_name})"
                )
            if var_name in seen_vars and seen_vars[var_name] != host_port:
                errors.append(f"Env var {var_name} maps to conflicting default ports")
            seen_ports[host_port], seen_vars[var_name] = svc_name, host_port
            cports.add(cont_port)
            pbinds.append((var_name, host_port, cont_port))
        container_ports[svc_name] = cports
        port_bindings[svc_name] = pbinds

    visiting, visited = set(), set()

    def _has_cycle(node: str) -> bool:
        if node in visiting or node in visited:
            return node in visiting
        visiting.add(node)
        if any(nxt in compose.services and _has_cycle(nxt) for nxt in deps_map.get(node, [])):
            return True
        visiting.remove(node)
        visited.add(node)
        return False

    if any(_has_cycle(name) for name in compose.services):
        errors.append("Compose depends_on graph contains a dependency cycle")

    sandbox = compose.services.get("evolution-sandbox")
    if sandbox is None:
        errors.append("Missing evolution-sandbox service")
    else:
        sb_ok = (
            sandbox.profiles == ["sandbox"]
            and sandbox.network_mode == "none"
            and sandbox.read_only is True
        )
        if not sb_ok:
            errors.append("evolution-sandbox requires profiles=[sandbox], network_mode=none, ro")
        if "ALL" not in sandbox.cap_drop or "no-new-privileges:true" not in sandbox.security_opt:
            errors.append("evolution-sandbox must drop ALL caps and set no-new-privileges:true")
        tmp_mount = "/" + "tmp"
        if sandbox.user != "1000:1000" or sandbox.ports or sandbox.tmpfs != [tmp_mount]:
            errors.append("evolution-sandbox must use user 1000:1000, tmpfs, and zero ports")
        if [str(v) for v in sandbox.volumes] != ["../topics:/workspace/topics:ro"]:
            errors.append(
                "evolution-sandbox volumes must equal ['../topics:/workspace/topics:ro'] exactly"
            )

    errors.extend(
        _validate_compose_cross_files(repo_root, compose.services, container_ports, port_bindings)
    )
    return errors


def _audit_adr_and_ast_rules(repo_root: Path) -> list[str]:
    errors: list[str] = []
    adr_dir = repo_root / "docs" / "adr"
    adrs = sorted(p.name for p in adr_dir.glob("ADR-[0-9][0-9][0-9][0-9]-*.md"))
    for rel, label in (
        ("docs/adr/CATALOG.md", "ADR entries"),
        ("zensical.toml", "ADR nav entries"),
    ):
        p = repo_root / rel
        if rel.endswith("CATALOG.md") and not p.is_file():
            errors.append(f"Missing {rel}")
        elif p.is_file() and (miss := [n for n in adrs if n not in p.read_text("utf-8")]):
            errors.append(f"{rel} missing {label}: {miss}")

    req_secs = (
        "## Context and Problem Statement",
        "## Considered Options",
        "## Decision Outcome",
        "### Consequences",
    )
    for name in adrs:
        headings, in_fence = set[str](), False
        for raw_line in (adr_dir / name).read_text(encoding="utf-8").splitlines():
            line = raw_line.rstrip()
            if line.lstrip().startswith(("```", "~~~")):
                in_fence = not in_fence
            elif not in_fence and line.startswith("#"):
                headings.add(line)
        if miss_sec := [s for s in req_secs if s not in headings]:
            errors.append(f"docs/adr/{name} missing MADR 4.0 section(s): {miss_sec}")

    rules_path = repo_root / "rules" / "convergence_ast_rules.yml"
    if not rules_path.is_file():
        errors.append("Missing rules/convergence_ast_rules.yml")
    else:
        rules_text = rules_path.read_text(encoding="utf-8")
        for r in (
            "no-banned-overlap-library-import",
            "no-hardcoded-live-broker-ports",
            "no-live-alpaca-endpoint",
        ):
            if r not in rules_text:
                errors.append(f"rules/convergence_ast_rules.yml missing rule {r!r}")
    return errors


def _audit_runtime_instructions(repo_root: Path) -> list[str]:
    errors: list[str] = []
    a = (".claude/rules", ".claude/hooks", ".claude/CLAUDE.md", ".agents/rules", ".gemini/hooks")
    b = (".codex/hooks.json", ".omp/AGENTS.md", ".omp/mcp.json", ".omp/hooks", ".omp/hooks.json")
    for directory, suffix in ((".", ""), ("templates/isolated_workspace", ".tmpl")):
        root = repo_root / directory
        for rel in (*a, *b, "RULES.md"):
            path = root / (rel + suffix if Path(rel).suffix else rel)
            if path.exists() or path.is_symlink():
                errors.append(f"Forbidden runtime artifact: {path.relative_to(repo_root)}")
        for name, parse in (
            (".claude/settings.json", json.loads),
            (".gemini/settings.json", json.loads),
            (".codex/config.toml", tomllib.loads),
        ):
            path = root / (name + suffix)
            if path.is_file():
                config = parse(path.read_text("utf-8"))
                if "hooks" in config or "hooks" in config.get("features", {}):
                    errors.append(f"Remove project hooks from {path.relative_to(repo_root)}")
        agents = root / ("AGENTS.md" + suffix)
        atxt = agents.read_text("utf-8") if agents.is_file() else None
        if atxt is None or len(atxt.splitlines()) > 45 or len(atxt) > 1600 or "<!--" in atxt:
            errors.append(f"{agents.relative_to(repo_root)} fails <=45L/<=1600C/0-comment budget")
        claude = root / ("CLAUDE.md" + suffix)
        if not claude.is_file() or claude.read_bytes() != b"@AGENTS.md\n":
            errors.append(f"{claude.relative_to(repo_root)} must contain only @AGENTS.md")
        gemini = root / ("GEMINI.md" + suffix)
        if directory == ".":
            ok = gemini.is_symlink() and str(gemini.readlink()) == "AGENTS.md" and gemini.is_file()
            if not ok or gemini.read_bytes() != (root / "AGENTS.md").read_bytes():
                errors.append("GEMINI.md must symlink to AGENTS.md")
        elif not gemini.is_file() or gemini.read_bytes() != b"@AGENTS.md\n":
            errors.append(f"{gemini.relative_to(repo_root)} must contain only @AGENTS.md")
    return errors


def run_audit(repo_root: Path) -> list[str]:
    """Run all fail-closed convergence governance audits and return violation list."""
    violations = verify_convergence_manifest(repo_root) + validate_compose(repo_root)
    upstream_map = tomllib.loads((repo_root / "upstream-map.toml").read_text(encoding="utf-8"))
    winners = {w for e in upstream_map.get("planes", {}).values() for w in e.get("winners", [])}
    md_errors, winner_slugs = _audit_upstream_md(repo_root, upstream_map)
    violations.extend(md_errors)
    violations.extend(_audit_runtime_instructions(repo_root))
    violations.extend(_audit_files_matrix(repo_root, upstream_map, winners))
    violations.extend(_audit_atlas(repo_root, upstream_map, winner_slugs))
    violations.extend(_audit_skills_lock(repo_root))
    violations.extend(_audit_adr_and_ast_rules(repo_root))
    violations.extend(
        f"Missing track contract for {t.value}" for t in ConvergenceTrack if t not in TRACK_REGISTRY
    )
    return violations


def main() -> int:
    repo_root = Path(__file__).resolve().parents[1]
    violations = run_audit(repo_root)
    if violations:
        for item in violations:
            print(f"[AUDIT FAIL] {item}", file=sys.stderr)
        return 1

    manifest = build_convergence_manifest(repo_root)
    print(
        f"[AUDIT PASS] planes={len(manifest['planes'])} adrs={manifest['adrs']['count']} "
        f"src_loc={manifest['src_loc']['total']} tracks={len(TRACK_REGISTRY)} "
        f"sha256={manifest['manifest_sha256'][:16]}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
