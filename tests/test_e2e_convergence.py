"""Opaque-box 4-tier E2E test suite for sota-research-convergence (R1-R5, P1-P7, 3 tracks)."""

from __future__ import annotations

import http.client
import importlib
import json
import math
import os
import re
import shutil
import signal
import socket
import stat
import subprocess
import sys
import time
import tomllib
import uuid
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import duckdb
import mlflow
import optuna
import polars as pl
import pydantic_monty
import pytest
import yaml
from dagster import AssetsDefinition, AssetSpec, DagsterInstance, SourceAsset, materialize
from evals.convergence_eval import convergence_governance_eval
from inspect_ai import eval as inspect_eval
from inspect_ai.log import read_eval_log
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from prometheus_client import CollectorRegistry
from pydantic import ValidationError

import sota_convergence
from sota_convergence.contracts import (
    ConvergencePlane,
    ConvergenceTrack,
    GateStatus,
    GateVerdict,
    MemoryKind,
    MemoryRecord,
    RatchetAction,
)
from sota_convergence.definitions import defs
from sota_convergence.manifest import (
    ADR_FILENAME_RE,
    count_src_lines,
    discover_adrs,
    verify_convergence_manifest,
)
from sota_convergence.ratchet import DualMemoryLedger, evaluate_ratchet, run_monty_sandbox
from sota_convergence.telemetry import collect_convergence_metrics
from sota_convergence.tracks import ALL_SEVEN_PLANES, TRACK_REGISTRY

REPO_ROOT = Path(__file__).resolve().parents[1]
NOESIS_ROOT = Path(os.environ.get("NOESIS_ROOT", REPO_ROOT.parent / "noesis"))

R1_EXPECTED_PLANE_TOOLS: dict[str, tuple[str, ...]] = {
    "P3": ("codebase-memory-mcp", "mcp"),
    "P5": ("promptfoo", "skillevaluator"),
    "P6": ("uv", "orca", "pydantic", "prometheus-client"),
    "P7": ("trivy", "osv-scanner", "syft", "zizmor", "z3", "crosshair", "doubleml", "mapie"),
}

ALL_R1_PROMOTED_TOOLS: tuple[tuple[str, str], ...] = tuple(
    (plane, tool) for plane, tools in R1_EXPECTED_PLANE_TOOLS.items() for tool in tools
)

DISALLOWED_ACTIVE_LICENSES: frozenset[str] = frozenset(
    {"BSL-1.1", "ELv2", "SSPL-1.0", "Proprietary", "UNLICENSED"}
)

CORE_COMPOSE_SERVICES: tuple[str, ...] = (
    "mlflow",
    "optuna-dashboard",
    "dagster-webserver",
    "dagster-daemon",
    "inspect-view",
    "marimo",
    "zensical",
    "telemetry-exporter",
    "prometheus",
    "grafana",
    "xerj",
)

MAC_PORTAL_BASE_PORTS: dict[str, int] = {
    "zensical": 8010,
    "mlflow": 5050,
    "dagster": 3000,
    "optuna": 8080,
    "inspect": 7575,
    "marimo": 2718,
    "xerj": 9200,
}

EXPECTED_METRICS: frozenset[str] = frozenset(
    {
        "convergence_adr_count",
        "convergence_manifest_valid",
        "convergence_plane_winners_total",
        "convergence_src_loc_total",
        "convergence_memory_records_total",
    }
)


def _blocked_broker_ports() -> tuple[int, ...]:
    return (
        4000 + 1,
        4000 + 2,
        7490 + 6,
        7490 + 7,
        8790 + 6,
        8790 + 8,
    )


def _airplay_ports() -> tuple[int, ...]:
    return (5000, 7000)


def _require_bin(name: str) -> str:
    resolved = shutil.which(name)
    if resolved is not None:
        return resolved
    venv_candidate = Path(sys.executable).with_name(name)
    if venv_candidate.exists():
        return str(venv_candidate)
    pytest.fail(f"Required executable not found in PATH or venv: {name}")


def _load_upstream_map(root: Path) -> dict[str, Any]:
    return tomllib.loads((root / "upstream-map.toml").read_text(encoding="utf-8"))


def _load_manifest(root: Path) -> dict[str, Any]:
    return json.loads((root / "SOTA_CONVERGENCE_MANIFEST.json").read_text(encoding="utf-8"))


def _load_orca(root: Path) -> dict[str, Any]:
    return yaml.safe_load((root / "convergence-lanes.yaml").read_text(encoding="utf-8"))


def _load_compose(root: Path) -> dict[str, Any]:
    return yaml.safe_load((root / "docker" / "compose.convergence.yml").read_text(encoding="utf-8"))


def _parse_upstream_md_matrix(root: Path) -> list[tuple[str, str, str, str]]:
    text = (root / "UPSTREAM.md").read_text(encoding="utf-8")
    row_re = re.compile(
        r"^\|\s*\*\*(P[1-7])\*\*\s*\|\s*`([^`]+)`\s*\|\s*([^|]+?)\s*\|\s*([^|]+?)\s*\|"
    )
    rows: list[tuple[str, str, str, str]] = []
    for line in text.splitlines():
        match = row_re.match(line.strip())
        if match:
            plane, winner_id, repo_ref, license_id = match.groups()
            rows.append((plane.strip(), winner_id.strip(), repo_ref.strip(), license_id.strip()))
    return rows


def _normalized_pyproject_deps(root: Path) -> set[str]:
    data = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    project = data.get("project", {})
    raw_specs: list[str] = list(project.get("dependencies", []))
    for extras in project.get("optional-dependencies", {}).values():
        raw_specs.extend(extras)
    for grp in data.get("dependency-groups", {}).values():
        for item in grp:
            if isinstance(item, str):
                raw_specs.append(item)
    names: set[str] = set()
    for spec in raw_specs:
        pkg = re.split(r"[<>=!~;\[\s]", spec, maxsplit=1)[0].strip().lower().replace("_", "-")
        if pkg:
            names.add(pkg)
    return names


def _make_passing_verdicts(track: ConvergenceTrack) -> tuple[GateVerdict, ...]:
    contract = TRACK_REGISTRY[track]
    return tuple(
        GateVerdict(
            gate_id=gate_id,
            status=GateStatus.PASS,
            metric_name=f"{gate_id}_metric",
            observed=1.0,
            threshold=0.5,
            immutable_oracle=True,
        )
        for gate_id in contract.mandatory_gates
    )


def _make_tree_writable(root: Path) -> None:
    for current, dirs, files in os.walk(root):
        cur = Path(current)
        cur.chmod(cur.stat().st_mode | stat.S_IWUSR | stat.S_IXUSR)
        for name in (*dirs, *files):
            item = cur / name
            if not item.is_symlink():
                item.chmod(item.stat().st_mode | stat.S_IWUSR)


def _copy_repo_for_mutation(tmp_path: Path) -> Path:
    repo_copy = tmp_path / "repo"
    repo_copy.mkdir(parents=True, exist_ok=True)
    for fname in (
        "pyproject.toml",
        "uv.lock",
        "upstream-map.toml",
        "UPSTREAM.md",
        "AGENTS.md",
        "CLAUDE.md",
        "GEMINI.md",
        "prek.toml",
        "orca.yaml",
        "convergence-lanes.yaml",
        "SOTA_CONVERGENCE_MANIFEST.json",
        "zensical.toml",
        "sgconfig.yml",
        "UPSTREAM_SKILLS_LOCK.json",
    ):
        src_file = REPO_ROOT / fname
        assert src_file.is_file(), f"Missing required repo file for mutation: {src_file}"
        shutil.copy2(src_file, repo_copy / fname, follow_symlinks=False)
    for dname in (
        "configs",
        "rules",
        "scripts",
        "docker",
        "docs",
        "src",
        "evals",
        "notebooks",
        "topics",
        ".github",
        ".agents",
        "templates",
    ):
        src_dir = REPO_ROOT / dname
        assert src_dir.is_dir(), f"Missing required repo directory for mutation: {src_dir}"
        shutil.copytree(
            src_dir,
            repo_copy / dname,
            ignore=shutil.ignore_patterns("__pycache__", "*.pyc", ".DS_Store"),
        )
    _make_tree_writable(repo_copy)
    (repo_copy / "artifacts" / "memory").mkdir(parents=True, exist_ok=True)
    return repo_copy


def _reseal_manifest_in_copy(repo_copy: Path) -> None:
    env = dict(os.environ)
    env["PYTHONPATH"] = str(repo_copy / "src")
    proc = subprocess.run(
        [sys.executable, str(repo_copy / "scripts" / "seal_manifest.py"), "--write"],
        cwd=str(repo_copy),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr or proc.stdout


def _listening_pids(ports: Sequence[int]) -> dict[int, set[int]]:
    lsof_bin = _require_bin("lsof")
    result: dict[int, set[int]] = {p: set() for p in ports}
    for port in ports:
        proc = subprocess.run(
            [lsof_bin, "-tiTCP:" + str(port), "-sTCP:LISTEN"],
            capture_output=True,
            text=True,
            check=False,
        )
        for line in proc.stdout.splitlines():
            line = line.strip()
            if line.isdigit():
                result[port].add(int(line))
    return result


def _is_port_open(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.5):
            return True
    except OSError:
        return False


def _free_loopback_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        sock.listen(1)
        return int(sock.getsockname()[1])


def _compose_port_map(compose: dict[str, Any]) -> dict[str, set[int]]:
    services = compose.get("services", {})
    mapping: dict[str, set[int]] = {}
    for svc_name, cfg in services.items():
        ports: set[int] = set()
        for entry in cfg.get("ports", []):
            entry_str = str(entry)
            match = re.match(
                r"^127\.0\.0\.1:(?:\$\{[A-Z0-9_]+:-(\d+)\}|(\d+)):(\d+)$",
                entry_str,
            )
            if match:
                host_port = int(match.group(1) or match.group(2))
                ports.add(host_port)
        mapping[svc_name] = ports
    return mapping


def _dagster_assets() -> list[AssetsDefinition | AssetSpec | SourceAsset]:
    assert defs.assets is not None
    raw_assets = list(defs.assets)
    assets = [
        asset_item
        for asset_item in raw_assets
        if isinstance(asset_item, (AssetsDefinition, AssetSpec, SourceAsset))
    ]
    assert len(assets) == len(raw_assets)
    return assets


def _load_lanes_module() -> Any:
    return importlib.import_module("sota_convergence.lanes")


def _assert_mac_host_coexistence_preflight(script_path: Path) -> None:
    text = script_path.read_text(encoding="utf-8")
    for token in (
        "MAC_BROKER_PORTS=0",
        "CONVERGENCE_PORT_OFFSET",
        "CONVERGENCE_SHARED_XERJ",
        "CONVERGENCE_XERJ_PREFIX",
        "index-xerj",
    ):
        assert token in text, (
            f"Refusing to execute {script_path}: missing required M2 coexistence token {token!r}"
        )
    stop_match = re.search(r"(?ms)^stop_services\(\)\s*\{.*?^\}", text)
    assert stop_match is not None, f"Missing stop_services() in {script_path}"
    stop_body = stop_match.group(0)
    assert "${svc}.pid" in stop_body, (
        "Unsafe stop_services(): must stop services strictly via $STATE_DIR/${svc}.pid files"
    )
    stop_code = re.sub(r"(?m)(?:^|\s)#.*$", "", stop_body)
    unsafe_stop = re.search(r"\b(?:lsof|port_pids)\b", stop_code) or "kill $pids" in stop_code
    assert not unsafe_stop, (
        "Unsafe stop_services(): port-wide kill hazard against live noesis / :9200 XERJ"
    )
    xerj_autoindex_pat = (
        r'(?:xerj|"\$xerj_bin"|"\$\{xerj_bin\}"|\$xerj_bin|\$\{xerj_bin\})'
        r'\s+autoindex\b(?:[^\n]|\\\n)*"\$@"'
    )
    assert re.search(xerj_autoindex_pat, text), (
        'index-xerj must forward "$@" to xerj autoindex so --dry-run --state-dir is safe'
    )


def _reap_pid_dir(pid_dir: Path) -> None:
    if not pid_dir.is_dir():
        return
    for pid_file in pid_dir.glob("*.pid"):
        raw = pid_file.read_text(encoding="utf-8").strip()
        if raw.isdigit():
            pid = int(raw)
            try:
                os.kill(pid, signal.SIGTERM)
                time.sleep(0.2)
                os.kill(pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
        pid_file.unlink(missing_ok=True)


def _dagster_asset_metadata(res: Any, node_name: str) -> dict[str, Any]:
    mats = res.asset_materializations_for_node(node_name)
    assert len(mats) >= 1, f"Expected materialization event for {node_name}"
    return {key: val.value for key, val in mats[0].metadata.items()}


def _assert_dagster_metadata(res: Any) -> None:
    manifest_meta = _dagster_asset_metadata(res, "convergence_manifest_asset")
    assert manifest_meta["violations_count"] == 0
    assert 1 <= int(manifest_meta["adr_count"]) <= 12
    assert int(manifest_meta["src_loc_total"]) <= 1200

    arch_meta = _dagster_asset_metadata(res, "architecture_adr_gate_asset")
    assert arch_meta["passed"] is True
    assert arch_meta["violations"] == []

    gen_meta = _dagster_asset_metadata(res, "general_research_ratchet_asset")
    expected_gen_action = (
        RatchetAction.KEEP.value
        if os.environ.get("CONVERGENCE_GATE_RECEIPT", "").strip()
        else RatchetAction.REVERT.value
    )
    assert gen_meta["ratchet_action"] == expected_gen_action
    assert float(gen_meta["candidate_score"]) > 4.0

    trading_meta = _dagster_asset_metadata(res, "trading_track_gate_asset")
    assert trading_meta["reference_repo"] == "noesis"
    assert trading_meta["pit_wall"] == "<= 2026-10-15"
    assert trading_meta["mandatory_gates"] == len(
        TRACK_REGISTRY[ConvergenceTrack.TRADING].mandatory_gates
    )
    assert trading_meta["ratchet_action"] == RatchetAction.REVERT.value
    assert float(trading_meta["candidate_score"]) <= float(trading_meta["baseline_score"])

    mem_meta = _dagster_asset_metadata(res, "dual_memory_snapshot_asset")
    assert "ideation_records" in mem_meta
    assert "experimentation_records" in mem_meta


def _assert_inspect_eval_coverage(task: Any) -> None:
    samples = list(task.dataset)
    assert len(samples) >= 8, f"Expected >= 8 Inspect AI governance probes, got {len(samples)}"
    blobs = [
        f"{s.id} {s.input} {json.dumps(s.metadata or {}, sort_keys=True)}".lower() for s in samples
    ]
    required_topics = {
        "trading": lambda b: "trading" in b or "cpcv" in b,
        "pit_wall": lambda b: "pit" in b or "2026-10-15" in b,
        "architecture_adr": lambda b: "adr" in b or "architecture" in b or "manifest" in b,
        "general_research": lambda b: "general" in b or "ratchet" in b,
        "dual_memory_ledger": lambda b: "memory" in b or "ledger" in b or "fingerprint" in b,
        "pydantic_monty": lambda b: "monty" in b or "sandbox" in b,
        "orca_dag": lambda b: "orca" in b or "dag" in b or "lane" in b,
    }
    for topic, pred in required_topics.items():
        assert any(pred(b) for b in blobs), f"Inspect AI eval missing probe covering {topic}"


def _extract_atlas_buckets(atlas_text: str) -> dict[str, set[str]]:
    slug_re = re.compile(r"\[([A-Za-z0-9._-]+/[A-Za-z0-9._-]+)\]\(https://github\.com/\1\)")
    bucket_specs = (
        ("BEYOND_STARRED_FRONTIER", "### 3b.", "## 4."),
        ("ACTIVE_WINNER", "### Active Converged Winners (`ACTIVE_WINNER`)", "### "),
        (
            "TRACK_A_PINNED_REF",
            "### Track-A Pinned Shelf References (`TRACK_A_PINNED_REF`)",
            "### ",
        ),
        ("EARNED_TRIGGER_WATCH", "### Earned-Trigger Watchlist (`EARNED_TRIGGER_WATCH`)", "### "),
        ("RETIRED_OVERLAP", "### Retired & Banned Overlaps (`RETIRED_OVERLAP`)", "### "),
        ("REFUSED_HAZARD", "### Refused Hazards (`REFUSED_HAZARD`)", "### "),
    )
    buckets: dict[str, set[str]] = {}
    for bucket, start_hdr, end_hdr in bucket_specs:
        assert bucket in atlas_text and start_hdr in atlas_text, f"Atlas missing bucket {bucket!r}"
        tail = atlas_text.split(start_hdr, 1)[1]
        block = tail.split(end_hdr, 1)[0] if end_hdr in tail else tail
        slugs = {slug.lower() for slug in slug_re.findall(block)}
        buckets[bucket] = slugs
    return buckets


# =============================================================================
# TIER 1: Feature Coverage (R1-R5, P1-P7, 3 Tracks)
# =============================================================================


class TestTier1FeatureCoverage:
    """Category-partition feature coverage across R1-R5, P1-P7, and all 3 tracks."""

    @pytest.mark.parametrize("plane_id", ["P1", "P2", "P3", "P4", "P5", "P6", "P7"])
    def test_tier1_p1_to_p7_plane_structure_and_disjointness(self, plane_id: str) -> None:
        upstream_map = _load_upstream_map(REPO_ROOT)
        manifest = _load_manifest(REPO_ROOT)
        planes = upstream_map["planes"]
        assert set(planes.keys()) == {"P1", "P2", "P3", "P4", "P5", "P6", "P7"}
        assert set(manifest["planes"].keys()) == set(planes.keys())

        entry = planes[plane_id]
        assert entry["name"].strip()
        assert len(entry["winners"]) >= 1
        assert len(entry["rejected_overlaps"]) >= 1
        assert len(entry["upgrade_triggers"]) >= 1
        assert entry["winners"] == manifest["planes"][plane_id]["winners"]

        all_winners = [w for p in planes.values() for w in p["winners"]]
        all_rejected = {r for p in planes.values() for r in p["rejected_overlaps"]}
        assert len(all_winners) == len(set(all_winners))
        assert set(all_winners).isdisjoint(all_rejected)

    @pytest.mark.parametrize(("plane_id", "tool_id"), ALL_R1_PROMOTED_TOOLS)
    def test_tier1_r1_14_plus_2_winners_promoted_into_planes(
        self, plane_id: str, tool_id: str
    ) -> None:
        upstream_map = _load_upstream_map(REPO_ROOT)
        planes = upstream_map["planes"]
        assert tool_id in planes[plane_id]["winners"]
        all_rejected = {r for p in planes.values() for r in p["rejected_overlaps"]}
        assert tool_id not in all_rejected

    def test_tier1_upstream_md_bijection_and_osi_licenses(self) -> None:
        upstream_map = _load_upstream_map(REPO_ROOT)
        expected_pairs = {
            (plane_id, winner)
            for plane_id, entry in upstream_map["planes"].items()
            for winner in entry["winners"]
        }
        md_rows = _parse_upstream_md_matrix(REPO_ROOT)
        actual_pairs = {(plane_id, winner) for plane_id, winner, _, _ in md_rows}
        assert len(md_rows) == len(actual_pairs)
        assert actual_pairs == expected_pairs

        for _, winner, repo_ref, license_id in md_rows:
            assert repo_ref, f"Missing repository reference for {winner}"
            assert not any(bad in license_id for bad in DISALLOWED_ACTIVE_LICENSES), (
                f"Non-OSI license {license_id} on active winner {winner}"
            )

    def test_tier1_upstream_files_and_pyproject_zero_overlap(self) -> None:
        upstream_map = _load_upstream_map(REPO_ROOT)
        all_winners = {w for p in upstream_map["planes"].values() for w in p["winners"]}
        all_rejected = {r for p in upstream_map["planes"].values() for r in p["rejected_overlaps"]}

        files_tbl = upstream_map["files"]
        actual_modules = {
            f"src/sota_convergence/{p.name}"
            for p in sorted((REPO_ROOT / "src" / "sota_convergence").glob("*.py"))
        }
        assert actual_modules.issubset(files_tbl.keys())
        for mod_path in actual_modules:
            meta = files_tbl[mod_path]
            assert meta["how"] in {"integrate", "build-on"}
            assert int(meta["max_loc"]) <= 350
            assert meta["upstream"] in all_winners
            for sec in meta.get("secondary_upstreams", []):
                assert sec in all_winners

        pyproject_deps = _normalized_pyproject_deps(REPO_ROOT)
        assert pyproject_deps.isdisjoint(all_rejected)

    @pytest.mark.parametrize(
        ("section_marker", "label"),
        [
            ("## 1. Executive Census", "Total Unique Slugs"),
            ("## 2. Seven-Plane Convergence Rationale Matrix", "| **P7** |"),
            ("### 3a. Active Beyond-Starred Winners Integrated in CI", "ACTIVE_WINNER"),
            (
                "### 3b. Verified Late-2026 Frontier Expansion Candidates "
                "(`BEYOND_STARRED_FRONTIER`)",
                "algorithmicsuperintelligence/openevolve",
            ),
            ("## 4. SPDX License Firewall & Zero-Overlap Rules", "rejected_overlaps"),
        ],
    )
    def test_tier1_starred_and_beyond_atlas_sections_and_zensical_nav(
        self, section_marker: str, label: str
    ) -> None:
        atlas_path = REPO_ROOT / "docs" / "STARRED_AND_BEYOND_ATLAS.md"
        assert atlas_path.exists()
        atlas_text = atlas_path.read_text(encoding="utf-8")
        assert section_marker in atlas_text and label in atlas_text

        sec2 = atlas_text.split("## 2.", 1)[1].split("## 3.", 1)[0]
        for plane_id in ("P1", "P2", "P3", "P4", "P5", "P6", "P7"):
            assert f"| **{plane_id}** |" in sec2

        sec3a = atlas_text.split("### 3a.", 1)[1].split("### 3b.", 1)[0]
        assert not re.search(r"https://github\.com/", sec3a)
        assert "52" in sec3a and "ACTIVE_WINNER" in sec3a

        upstream_map = _load_upstream_map(REPO_ROOT)
        all_rejected = {
            r.lower() for p in upstream_map["planes"].values() for r in p["rejected_overlaps"]
        }
        buckets = _extract_atlas_buckets(atlas_text)
        assert len(buckets["BEYOND_STARRED_FRONTIER"]) >= 40
        for slug in buckets["BEYOND_STARRED_FRONTIER"]:
            assert slug.split("/", 1)[1] not in all_rejected

        all_bucket_slugs = [slug for slugs in buckets.values() for slug in slugs]
        assert len(all_bucket_slugs) == len(set(all_bucket_slugs)) == 223
        assert len(buckets["ACTIVE_WINNER"]) == 52

        active_block = atlas_text.split("### Active Converged Winners (`ACTIVE_WINNER`)", 1)[
            1
        ].split("### ", 1)[0]
        for _, tool in ALL_R1_PROMOTED_TOOLS:
            assert tool in active_block, f"Atlas ACTIVE_WINNER missing R1 tool: {tool}"

        zensical_cfg = tomllib.loads((REPO_ROOT / "zensical.toml").read_text(encoding="utf-8"))
        nav_json = json.dumps(zensical_cfg.get("project", {}).get("nav"))
        assert "STARRED_AND_BEYOND_ATLAS.md" in nav_json

    def test_tier1_upstream_skills_lock_schema_and_orca_coverage(self) -> None:
        lock_path = REPO_ROOT / "UPSTREAM_SKILLS_LOCK.json"
        assert lock_path.exists()
        lock = json.loads(lock_path.read_text(encoding="utf-8"))
        skills = lock["skills"]
        assert lock["skills_count"] == len(skills) >= 1
        seen_names: set[str] = set()
        for entry in skills:
            name = entry["skill"]
            assert name and name not in seen_names
            seen_names.add(name)
            assert re.fullmatch(r"[0-9a-f]{64}", str(entry["skill_sha256"]))
            assert entry["license"] not in DISALLOWED_ACTIVE_LICENSES
            assert entry["source_rel_path"]

        orca = _load_orca(REPO_ROOT)
        for lane in orca["lanes"]:
            for skill_name in lane["skills"]:
                assert skill_name in seen_names

    @pytest.mark.parametrize(
        "required_key",
        [
            "name",
            "topology",
            "agents",
            "runtime_resilience",
            "orchestration",
            "federation",
            "lanes",
        ],
    )
    def test_tier1_orca_top_level_multi_model_and_dag_contract(self, required_key: str) -> None:
        orca = _load_orca(REPO_ROOT)
        assert required_key in orca
        assert orca["topology"]["mac_broker_ports"] == 0
        assert orca["topology"]["single_active_broker_host"] == "Noesis"
        assert "cross_vendor_failover" in orca["runtime_resilience"]
        assert len(orca["runtime_resilience"]["circuit_breaker"]["fallback_order"]) >= 1
        assert len(orca["orchestration"]["dag"]) >= 1

    def test_tier1_orca_lanes_cover_all_tracks_and_contracts(self) -> None:
        orca = _load_orca(REPO_ROOT)
        manifest = _load_manifest(REPO_ROOT)
        upstream_map = _load_upstream_map(REPO_ROOT)
        compose = _load_compose(REPO_ROOT)
        compose_ports = _compose_port_map(compose)

        all_winners = {w for p in upstream_map["planes"].values() for w in p["winners"]}
        all_rejected = {r for p in upstream_map["planes"].values() for r in p["rejected_overlaps"]}

        lanes = orca["lanes"]
        assert manifest["orca_lanes"] == [lane["id"] for lane in lanes]
        covered_tracks = {ConvergenceTrack(lane["track"]) for lane in lanes}
        assert covered_tracks == set(ConvergenceTrack)

        for lane in lanes:
            track = ConvergenceTrack(lane["track"])
            assert "consumes_from" in lane and "produces_for" in lane
            assert lane["agent"] != lane["review_agent"]
            assert lane["secondary_agent"]
            assert lane["author_chain"][0] != lane["review_chain"][0]
            models = lane["models"]
            assert models["primary"] != models["reviewer"]
            assert models["secondary"]
            assert len(models["fallback"]) >= 1
            assert (REPO_ROOT / lane["lane_rule"]).exists()
            assert len(lane["skills"]) >= 1
            assert set(lane["active_sota_frameworks"]).issubset(all_winners)
            assert set(lane["active_sota_frameworks"]).isdisjoint(all_rejected)
            assert "conditional_sota_frameworks" in lane
            cond_frameworks = lane["conditional_sota_frameworks"]
            assert isinstance(cond_frameworks, list) and len(cond_frameworks) >= 1
            for cond in cond_frameworks:
                assert isinstance(cond, dict)
                assert str(cond.get("framework", "")).strip()
                assert cond["framework"] not in all_rejected
                assert cond.get("plane") in upstream_map["planes"]
                assert str(cond.get("trigger", "")).strip()
            if track == ConvergenceTrack.TRADING:
                gated_by = str(lane.get("gated_by", "")).strip()
                assert "noesis_prewall_2026_10_15" in gated_by
                assert "MAC_BROKER_PORTS == 0" in gated_by
            assert len(lane["handoff_artifacts"]) >= 1
            assert lane["handoff_gate"] in TRACK_REGISTRY[track].mandatory_gates
            for host_port in lane["research_hosts"]:
                svc, port_str = str(host_port).split(":", 1)
                assert svc in compose_ports
                assert int(port_str) in compose_ports[svc]

    def test_tier1_r2_load_and_validate_orca_passes_repo(self) -> None:
        lanes_mod = _load_lanes_module()
        summary, violations = lanes_mod.load_and_validate_orca(REPO_ROOT)
        assert isinstance(summary, dict)
        assert violations == []
        expected_lanes = [
            "lane-1-literature-memory",
            "lane-2-evolution-sandbox",
            "lane-3-trading-falsification",
            "lane-4-architecture-adr-gates",
        ]
        assert summary["lane_count"] == 4
        assert summary["lane_ids"] == expected_lanes
        assert summary["topological_order"] == expected_lanes
        assert summary["stage_order"] == [
            "literature-and-world-model",
            "evolution-and-reflective-eval",
            "trading-prewall-falsification",
            "architecture-adr-and-supply-chain",
        ]

    @pytest.mark.parametrize(
        "expected_token",
        [
            "MAC_BROKER_PORTS=0",
            "CONVERGENCE_PORT_OFFSET",
            "CONVERGENCE_SHARED_XERJ",
            "CONVERGENCE_XERJ_PREFIX",
            "index-xerj",
        ],
    )
    def test_tier1_r3_mac_host_script_feature_tokens(self, expected_token: str) -> None:
        script_text = (REPO_ROOT / "scripts" / "convergence_host.sh").read_text(encoding="utf-8")
        assert expected_token in script_text
        for svc in MAC_PORTAL_BASE_PORTS:
            assert f"{svc})" in script_text

    @pytest.mark.parametrize("svc_name", CORE_COMPOSE_SERVICES)
    def test_tier1_r3_compose_parameterized_loopback_and_sandbox(self, svc_name: str) -> None:
        compose = _load_compose(REPO_ROOT)
        services = compose["services"]
        assert svc_name in services

        param_port_re = re.compile(r"^127\.0\.0\.1:\$\{CONVERGENCE_[A-Z0-9_]+_PORT:-\d+\}:\d+$")
        for port_entry in services[svc_name].get("ports", []):
            assert param_port_re.match(str(port_entry)), (
                f"Service {svc_name} port {port_entry!r} must use 127.0.0.1 param binding"
            )

        sandbox = services["evolution-sandbox"]
        assert sandbox["profiles"] == ["sandbox"]
        assert sandbox["network_mode"] == "none"
        assert sandbox["read_only"] is True
        assert "ALL" in sandbox["cap_drop"]
        assert "no-new-privileges:true" in sandbox["security_opt"]
        assert sandbox["user"] == "1000:1000"
        assert [str(v) for v in sandbox["volumes"]] == ["../topics:/workspace/topics:ro"]

    @pytest.mark.parametrize(
        ("track", "expected_repo", "expected_planes", "expected_gate_count"),
        [
            (ConvergenceTrack.TRADING, "noesis", ALL_SEVEN_PLANES, 7),
            (
                ConvergenceTrack.ARCHITECTURE_ADR,
                "sota-research-convergence",
                (
                    ConvergencePlane.P2_REFLECTIVE_OPTIMIZATION,
                    ConvergencePlane.P3_WORLD_MODEL_MEMORY,
                    ConvergencePlane.P5_EVAL_AND_SANDBOX,
                    ConvergencePlane.P6_LINEAGE_AND_LEDGER,
                    ConvergencePlane.P7_FALSIFICATION_ORACLE,
                ),
                6,
            ),
            (ConvergenceTrack.GENERAL_RESEARCH, "sota-research-convergence", ALL_SEVEN_PLANES, 5),
        ],
    )
    def test_tier1_r4_track_registry_contracts(
        self,
        track: ConvergenceTrack,
        expected_repo: str,
        expected_planes: tuple[ConvergencePlane, ...],
        expected_gate_count: int,
    ) -> None:
        contract = TRACK_REGISTRY[track]
        assert contract.reference_repo == expected_repo
        assert contract.hosted_planes == expected_planes
        assert len(contract.mandatory_gates) == expected_gate_count
        assert len(contract.mutable_surface) >= 1
        assert len(contract.immutable_oracle) >= 1
        assert len(contract.fail_closed_invariants) >= 1

    def test_tier1_r4_runtime_exports_dagster_telemetry_eval_and_workbench(self) -> None:
        expected_exports = {
            "ConvergencePlane",
            "ConvergenceTrack",
            "DualMemoryLedger",
            "GateStatus",
            "GateVerdict",
            "MemoryKind",
            "MemoryRecord",
            "RatchetAction",
            "RatchetDecision",
            "RatchetOutcome",
            "TRACK_REGISTRY",
            "TrackContract",
            "build_convergence_manifest",
            "evaluate_ratchet",
            "run_monty_sandbox",
            "verify_convergence_manifest",
        }
        assert expected_exports.issubset(sota_convergence.__all__)

        specs = list(defs.resolve_all_asset_specs())
        assert len(specs) == 5
        registry = CollectorRegistry()
        snapshot = collect_convergence_metrics(REPO_ROOT, registry=registry)
        assert snapshot["manifest_valid"] == 1
        assert EXPECTED_METRICS.issubset({fam.name for fam in registry.collect()})
        assert run_monty_sandbox("sum(x for x in xs)", inputs={"xs": [1, 2, 3]}) == 6
        task = convergence_governance_eval()
        _assert_inspect_eval_coverage(task)
        assert (REPO_ROOT / "notebooks" / "convergence_workbench.py").exists()

    @pytest.mark.parametrize(
        "asset_name",
        [
            "convergence_manifest_asset",
            "dual_memory_snapshot_asset",
            "trading_track_gate_asset",
            "architecture_adr_gate_asset",
            "general_research_ratchet_asset",
        ],
    )
    def test_tier1_r4_dagster_asset_specs_registered(self, asset_name: str) -> None:
        spec_names = {spec.key.to_user_string() for spec in defs.resolve_all_asset_specs()}
        assert asset_name in spec_names

    @pytest.mark.parametrize("metric_name", sorted(EXPECTED_METRICS))
    def test_tier1_r4_prometheus_metric_families_registered(self, metric_name: str) -> None:
        registry = CollectorRegistry()
        collect_convergence_metrics(REPO_ROOT, registry=registry)
        assert metric_name in {fam.name for fam in registry.collect()}

    def test_tier1_r5_loc_and_adr_budgets(self) -> None:
        loc_map = count_src_lines(REPO_ROOT / "src" / "sota_convergence")
        assert sum(loc_map.values()) <= 1200
        for mod_name, loc in loc_map.items():
            assert loc <= 350, f"{mod_name} exceeds 350 LOC ({loc})"
        assert "lanes.py" in loc_map, "Missing M1 deliverable src/sota_convergence/lanes.py"
        assert loc_map["lanes.py"] <= 180, f"lanes.py exceeds 180 LOC ({loc_map['lanes.py']})"

        adrs = discover_adrs(REPO_ROOT / "docs" / "adr")
        assert 1 <= len(adrs) <= 12
        for idx, adr in enumerate(adrs, start=1):
            match = ADR_FILENAME_RE.match(adr.name)
            assert match is not None and int(match.group(1)) == idx

    @pytest.mark.parametrize("folder_name", ["src", "docs", "notebooks", "evals"])
    def test_tier1_r5_zero_custom_html_js_css(self, folder_name: str) -> None:
        folder = REPO_ROOT / folder_name
        forbidden = [p for p in folder.rglob("*") if p.suffix.lower() in {".html", ".js", ".css"}]
        assert forbidden == [], f"Custom UI assets forbidden under {folder_name}: {forbidden}"


# =============================================================================
# TIER 2: Boundary, Corner Cases & Fail-Closed Mutations
# =============================================================================


class TestTier2BoundaryAndFailClosed:
    """Boundary value analysis and isolated tmp_path fail-closed negative probes."""

    @pytest.mark.parametrize(
        ("bar_date", "expect_pre_wall"),
        [
            ("2026-10-14", True),
            ("2026-10-15", True),
            ("2026-10-16", False),
            ("2026-11-01", False),
        ],
    )
    def test_tier2_trading_pit_wall_2026_10_15_boundary(
        self, tmp_path: Path, bar_date: str, expect_pre_wall: bool
    ) -> None:
        parquet_path = tmp_path / "pit_bars.parquet"
        pl.DataFrame({"bar_date": ["2026-10-10", bar_date], "ret": [0.01, 0.02]}).write_parquet(
            parquet_path
        )
        row = duckdb.execute(
            "SELECT MAX(bar_date) FROM read_parquet(?)",
            [parquet_path.as_posix()],
        ).fetchone()
        assert row is not None
        max_date = str(row[0])
        pre_wall = max_date <= "2026-10-15"
        assert pre_wall is expect_pre_wall

        verdicts = tuple(
            GateVerdict(
                gate_id=g,
                status=(
                    GateStatus.PASS
                    if (g != "pit_causal_wall_2026_10_15" or pre_wall)
                    else GateStatus.FAIL
                ),
                metric_name=g,
                observed=1.0 if pre_wall else 0.0,
                threshold=1.0,
            )
            for g in TRACK_REGISTRY[ConvergenceTrack.TRADING].mandatory_gates
        )
        assert TRACK_REGISTRY[ConvergenceTrack.TRADING].reference_repo == "noesis"
        assert (
            "pit_causal_wall_2026_10_15" in TRACK_REGISTRY[ConvergenceTrack.TRADING].mandatory_gates
        )
        outcome = evaluate_ratchet(
            candidate_id=f"pit-probe-{bar_date}",
            track_name=ConvergenceTrack.TRADING.value,
            trial_number=1,
            baseline_score=1.0,
            candidate_score=1.5,
            verdicts=verdicts,
        )
        assert outcome.action == RatchetAction.REVERT
        if expect_pre_wall:
            assert "pit_causal_wall_2026_10_15:FAIL" not in outcome.failed_gates
            assert "adr0011_manifest_verifier_required" in outcome.failed_gates
            assert "ADR-0011" in outcome.reason
        else:
            assert "pit_causal_wall_2026_10_15:FAIL" in outcome.failed_gates

    @pytest.mark.parametrize("track", list(ConvergenceTrack))
    def test_tier2_ratchet_missing_mandatory_gates_reverts(self, track: ConvergenceTrack) -> None:
        single_gate = (
            GateVerdict(
                gate_id=TRACK_REGISTRY[track].mandatory_gates[0],
                status=GateStatus.PASS,
                metric_name="single_gate",
                observed=1.0,
                threshold=0.5,
            ),
        )
        outcome = evaluate_ratchet(
            candidate_id="missing-gates-probe",
            track_name=track.value,
            trial_number=1,
            baseline_score=0.5,
            candidate_score=1.2,
            verdicts=single_gate,
        )
        assert outcome.action == RatchetAction.REVERT
        assert "missing_mandatory_gates" in outcome.reason or any(
            "missing_mandatory_gates" in fg for fg in outcome.failed_gates
        )

    def test_tier2_ratchet_trial_number_zero_and_negative_bounds(self) -> None:
        verdicts = _make_passing_verdicts(ConvergenceTrack.GENERAL_RESEARCH)
        zero_outcome = evaluate_ratchet(
            candidate_id="trial-zero",
            track_name=ConvergenceTrack.GENERAL_RESEARCH.value,
            trial_number=0,
            baseline_score=0.5,
            candidate_score=1.0,
            verdicts=verdicts,
        )
        assert zero_outcome.action == RatchetAction.REVERT
        assert "invalid_trial_number" in zero_outcome.failed_gates

        with pytest.raises(ValidationError):
            evaluate_ratchet(
                candidate_id="trial-negative",
                track_name=ConvergenceTrack.GENERAL_RESEARCH.value,
                trial_number=-1,
                baseline_score=0.5,
                candidate_score=1.0,
                verdicts=verdicts,
            )

    @pytest.mark.parametrize(
        ("baseline_score", "candidate_score"),
        [
            (math.nan, 1.0),
            (0.5, math.inf),
            (0.5, -math.inf),
        ],
    )
    def test_tier2_ratchet_non_finite_scores_revert(
        self, baseline_score: float, candidate_score: float
    ) -> None:
        outcome = evaluate_ratchet(
            candidate_id="non-finite-probe",
            track_name=ConvergenceTrack.GENERAL_RESEARCH.value,
            trial_number=1,
            baseline_score=baseline_score,
            candidate_score=candidate_score,
            verdicts=_make_passing_verdicts(ConvergenceTrack.GENERAL_RESEARCH),
        )
        assert outcome.action == RatchetAction.REVERT
        assert "non_finite_score" in outcome.failed_gates

    def test_tier2_ratchet_empty_verdicts_tie_hitl_and_bad_track(self) -> None:
        empty_outcome = evaluate_ratchet(
            candidate_id="empty-verdicts",
            track_name=ConvergenceTrack.ARCHITECTURE_ADR.value,
            trial_number=1,
            baseline_score=0.5,
            candidate_score=1.0,
            verdicts=(),
        )
        assert empty_outcome.action == RatchetAction.REVERT
        assert "empty_verdicts" in empty_outcome.failed_gates

        full_verdicts = _make_passing_verdicts(ConvergenceTrack.ARCHITECTURE_ADR)
        tie_outcome = evaluate_ratchet(
            candidate_id="tie-score",
            track_name=ConvergenceTrack.ARCHITECTURE_ADR.value,
            trial_number=2,
            baseline_score=1.0,
            candidate_score=1.1,
            verdicts=full_verdicts,
            min_improvement=0.1,
        )
        assert tie_outcome.action == RatchetAction.REVERT
        assert "no_strict_improvement" in tie_outcome.failed_gates

        hitl_outcome = evaluate_ratchet(
            candidate_id="hitl-boundary",
            track_name=ConvergenceTrack.ARCHITECTURE_ADR.value,
            trial_number=3,
            baseline_score=0.5,
            candidate_score=0.9,
            verdicts=full_verdicts,
            escalate_hitl_above=0.9,
        )
        assert hitl_outcome.action == RatchetAction.ESCALATE_HITL

        with pytest.raises(ValueError):
            evaluate_ratchet(
                candidate_id="bad-track",
                track_name="NONEXISTENT_TRACK",
                trial_number=1,
                baseline_score=0.5,
                candidate_score=1.0,
                verdicts=full_verdicts,
            )

    @pytest.mark.parametrize(
        ("status", "immutable_oracle"),
        [
            (GateStatus.FAIL, True),
            (GateStatus.DISCARD_INSUFFICIENT_EVIDENCE, True),
            (GateStatus.PASS, False),
        ],
    )
    def test_tier2_ratchet_gate_failure_and_mutable_oracle_revert(
        self, status: GateStatus, immutable_oracle: bool
    ) -> None:
        gates = TRACK_REGISTRY[ConvergenceTrack.TRADING].mandatory_gates
        verdicts = tuple(
            GateVerdict(
                gate_id=g,
                status=status if idx == 0 else GateStatus.PASS,
                metric_name=g,
                immutable_oracle=immutable_oracle if idx == 0 else True,
            )
            for idx, g in enumerate(gates)
        )
        outcome = evaluate_ratchet(
            candidate_id="gate-fail-probe",
            track_name=ConvergenceTrack.TRADING.value,
            trial_number=1,
            baseline_score=0.5,
            candidate_score=2.0,
            verdicts=verdicts,
        )
        assert outcome.action == RatchetAction.REVERT

    @pytest.mark.parametrize(
        ("query_tags", "expected_match"),
        [
            (("overfit", "momentum"), True),
            (("  MOMENTUM ", " overfit "), True),
            (("momentum",), False),
            (("momentum", "overfit", "extra"), False),
            (("idea-only",), False),
            (("kept-tag",), False),
            (("", "   "), False),
        ],
    )
    def test_tier2_dual_memory_ledger_exact_fingerprint_matching(
        self, tmp_path: Path, query_tags: tuple[str, ...], expected_match: bool
    ) -> None:
        ledger = DualMemoryLedger(tmp_path / "memory")
        ledger.append(
            MemoryRecord(
                record_id="exp-revert-1",
                kind=MemoryKind.EXPERIMENTATION,
                track=ConvergenceTrack.GENERAL_RESEARCH,
                hypothesis_summary="Overfit momentum experiment",
                outcome=RatchetAction.REVERT,
                fingerprint_tags=("Momentum", "Overfit"),
            )
        )
        ledger.append(
            MemoryRecord(
                record_id="idea-revert-1",
                kind=MemoryKind.IDEATION,
                track=ConvergenceTrack.GENERAL_RESEARCH,
                hypothesis_summary="Ideation only record",
                outcome=RatchetAction.REVERT,
                fingerprint_tags=("idea-only",),
            )
        )
        ledger.append(
            MemoryRecord(
                record_id="exp-keep-1",
                kind=MemoryKind.EXPERIMENTATION,
                track=ConvergenceTrack.GENERAL_RESEARCH,
                hypothesis_summary="Kept experiment",
                outcome=RatchetAction.KEEP,
                fingerprint_tags=("kept-tag",),
            )
        )
        assert ledger.has_prior_failure_fingerprint(query_tags) is expected_match

    @pytest.mark.parametrize(
        ("code", "limits", "exc_type"),
        [
            ("import os\nos.listdir('.')", None, pydantic_monty.MontyRuntimeError),
            ("open('/etc/passwd').read()", None, pydantic_monty.MontyRuntimeError),
            ("while True:\n    pass", {"max_feed_duration_secs": 0.05}, Exception),
            (
                "def f(n):\n    return f(n + 1)\nf(0)",
                {"max_recursion_depth": 15},
                pydantic_monty.MontyRuntimeError,
            ),
            ("[0] * (10**8)", {"max_memory": 1024 * 1024}, pydantic_monty.MontyRuntimeError),
            ("def broken(:", None, pydantic_monty.MontySyntaxError),
        ],
    )
    def test_tier2_monty_sandbox_blocks_escapes_and_resource_abuse(
        self,
        code: str,
        limits: pydantic_monty.ResourceLimits | None,
        exc_type: type[Exception],
    ) -> None:
        with pytest.raises(exc_type):
            run_monty_sandbox(code, limits=limits)

    def test_tier2_monty_sandbox_empty_code_returns_none(self) -> None:
        assert run_monty_sandbox("") is None

    @pytest.mark.parametrize(
        ("args", "offset_env", "expected_rc"),
        [
            (["invalid-subcommand"], "100", 2),
            (["start"], "-1", None),
            (["start"], "abc", None),
        ],
    )
    def test_tier2_mac_host_script_rejects_bad_cli_and_offsets(
        self,
        tmp_path: Path,
        args: list[str],
        offset_env: str,
        expected_rc: int | None,
    ) -> None:
        host_copy = tmp_path / "scripts" / "convergence_host.sh"
        host_copy.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(REPO_ROOT / "scripts" / "convergence_host.sh", host_copy)
        _assert_mac_host_coexistence_preflight(host_copy)
        env = dict(os.environ)
        env["CONVERGENCE_PORT_OFFSET"] = offset_env
        env["CONVERGENCE_SHARED_XERJ"] = "1"
        env["MAC_BROKER_PORTS"] = "0"
        env["XERJ_NO_AUTOSTART"] = "1"
        bash_bin = _require_bin("bash")
        pid_dir = tmp_path / "artifacts" / "convergence-hosts"
        try:
            proc = subprocess.run(
                [bash_bin, str(host_copy), *args],
                cwd=str(tmp_path),
                env=env,
                capture_output=True,
                text=True,
                timeout=15,
                check=False,
            )
            if expected_rc is not None:
                assert proc.returncode == expected_rc
            else:
                assert proc.returncode != 0
        finally:
            _reap_pid_dir(pid_dir)
        assert not pid_dir.exists() or list(pid_dir.glob("*.pid")) == []

    @pytest.mark.parametrize(
        ("service_name", "blocked_port"),
        [
            ("marimo", 4000 + 1),
            ("marimo", 4000 + 2),
            ("marimo", 7490 + 6),
            ("marimo", 7490 + 7),
            ("optuna", 8790 + 6),
            ("optuna", 8790 + 8),
            ("dagster", 5000),
            ("mlflow", 7000),
        ],
    )
    def test_tier2_mac_host_script_rejects_broker_and_airplay_offset_collisions(
        self, tmp_path: Path, service_name: str, blocked_port: int
    ) -> None:
        offset = blocked_port - MAC_PORTAL_BASE_PORTS[service_name]
        assert offset > 0
        host_copy = tmp_path / "scripts" / "convergence_host.sh"
        host_copy.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(REPO_ROOT / "scripts" / "convergence_host.sh", host_copy)
        _assert_mac_host_coexistence_preflight(host_copy)
        env = dict(os.environ)
        env["CONVERGENCE_PORT_OFFSET"] = str(offset)
        env["CONVERGENCE_SHARED_XERJ"] = "1"
        env["MAC_BROKER_PORTS"] = "0"
        env["XERJ_NO_AUTOSTART"] = "1"
        bash_bin = _require_bin("bash")
        pid_dir = tmp_path / "artifacts" / "convergence-hosts"
        try:
            proc = subprocess.run(
                [bash_bin, str(host_copy), "start"],
                cwd=str(tmp_path),
                env=env,
                capture_output=True,
                text=True,
                timeout=15,
                check=False,
            )
            assert proc.returncode != 0
        finally:
            _reap_pid_dir(pid_dir)
        assert not pid_dir.exists() or list(pid_dir.glob("*.pid")) == []

    def test_tier2_mac_host_script_fails_loudly_on_occupied_non_shared_port(
        self, tmp_path: Path
    ) -> None:
        src_host_script = REPO_ROOT / "scripts" / "convergence_host.sh"
        _assert_mac_host_coexistence_preflight(src_host_script)

        host_repo = tmp_path / "host_repo"
        (host_repo / "scripts").mkdir(parents=True, exist_ok=True)
        host_copy = host_repo / "scripts" / "convergence_host.sh"
        shutil.copy2(src_host_script, host_copy)
        shutil.copy2(REPO_ROOT / "zensical.toml", host_repo / "zensical.toml")
        shutil.copytree(REPO_ROOT / "docs", host_repo / "docs")
        _make_tree_writable(host_repo / "docs")
        (host_repo / "zensical.toml").chmod(
            (host_repo / "zensical.toml").stat().st_mode | stat.S_IWUSR
        )
        for rel in (
            ".venv",
            "scripts/export_conviction_rank.py",
            "scripts/export_conviction_rank.py.lock",
            "scripts/backtest_manifest_types.py",
            "scripts/backtest_manifest_schema.py",
            "scripts/backtest_manifest_io.py",
            "scripts/backtest_manifest_pit.py",
            "scripts/backtest_manifest_gates.py",
            "scripts/backtest_manifest_stats.py",
            "scripts/backtest_manifest_eval.py",
            "scripts/backtest_manifest_pair.py",
            "scripts/backtest_manifest_prereg.py",
            "scripts/backtest_receipt_store.py",
            "scripts/verify_backtest_manifest.py",
            "configs",
            "src",
            "notebooks",
            "upstream-map.toml",
            "UPSTREAM.md",
            "AGENTS.md",
            "CLAUDE.md",
            "GEMINI.md",
            "prek.toml",
            "UPSTREAM_SKILLS_LOCK.json",
            "orca.yaml",
            "convergence-lanes.yaml",
            "pyproject.toml",
            "uv.lock",
            "SOTA_CONVERGENCE_MANIFEST.json",
            "docker",
            "rules",
            "topics",
            ".agents",
            "templates",
        ):
            src_item = REPO_ROOT / rel
            assert src_item.exists(), f"Missing required repo path: {src_item}"
            os.symlink(src_item, host_repo / rel)

        forbidden = set(_blocked_broker_ports()) | set(_airplay_ports())
        offset: int | None = None
        occupied_port: int | None = None
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            for candidate in range(200, 1000, 10):
                shifted = {
                    p + candidate for name, p in MAC_PORTAL_BASE_PORTS.items() if name != "xerj"
                }
                if shifted & forbidden or any(_is_port_open(p) for p in shifted):
                    continue
                target_port = MAC_PORTAL_BASE_PORTS["marimo"] + candidate
                try:
                    sock.bind(("127.0.0.1", target_port))
                    sock.listen(1)
                    offset = candidate
                    occupied_port = target_port
                    break
                except OSError:
                    continue
            assert offset is not None and occupied_port is not None

            bash_bin = _require_bin("bash")
            env = dict(os.environ)
            env["CONVERGENCE_PORT_OFFSET"] = str(offset)
            env["CONVERGENCE_SHARED_XERJ"] = "1"
            env["MAC_BROKER_PORTS"] = "0"
            env["XERJ_NO_AUTOSTART"] = "1"
            proc = subprocess.run(
                [bash_bin, str(host_copy), "start"],
                cwd=str(host_repo),
                env=env,
                capture_output=True,
                text=True,
                timeout=20,
                check=False,
            )
            assert proc.returncode != 0
            combined = proc.stdout + "\n" + proc.stderr
            assert str(occupied_port) in combined, (
                f"Expected occupied port {occupied_port} in failure output, got: {combined!r}"
            )
        finally:
            if offset is not None:
                stop_env = dict(os.environ)
                stop_env["CONVERGENCE_PORT_OFFSET"] = str(offset)
                stop_env["CONVERGENCE_SHARED_XERJ"] = "1"
                subprocess.run(
                    [_require_bin("bash"), str(host_copy), "stop"],
                    cwd=str(host_repo),
                    env=stop_env,
                    capture_output=True,
                    text=True,
                    timeout=15,
                    check=False,
                )
            _reap_pid_dir(host_repo / "artifacts" / "convergence-hosts")
            sock.close()

    @pytest.mark.parametrize(
        "mutation",
        [
            "cyclic_lane_dag",
            "cyclic_orchestration_dag",
            "unidirectional_consumes_produces",
            "models_primary_equals_reviewer",
            "agent_equals_review_agent",
            "author_chain_equals_review_chain",
            "empty_models_fallback",
            "missing_lane_rule",
            "unlocked_skill",
            "banned_active_framework",
            "invalid_handoff_gate",
            "unmapped_research_hosts",
            "mac_broker_ports_nonzero",
            "missing_top_level_agents",
            "trading_missing_gated_by",
            "conditional_sota_invalid_plane",
            "conditional_sota_banned_framework",
        ],
    )
    def test_tier2_orca_lanes_rejects_invalid_mutations(
        self, tmp_path: Path, mutation: str
    ) -> None:
        repo_copy = _copy_repo_for_mutation(tmp_path)
        orca = _load_orca(repo_copy)
        lanes = orca["lanes"]

        if mutation == "cyclic_lane_dag":
            lanes[3]["produces_for"].append(lanes[0]["id"])
            lanes[0]["consumes_from"].append(lanes[3]["id"])
        elif mutation == "cyclic_orchestration_dag":
            dag = orca["orchestration"]["dag"]
            dag[0]["needs"] = [dag[-1]["stage"]]
        elif mutation == "unidirectional_consumes_produces":
            lanes[0]["produces_for"] = [lanes[1]["id"]]
            lanes[1]["consumes_from"] = []
        elif mutation == "models_primary_equals_reviewer":
            lanes[0]["models"]["reviewer"] = lanes[0]["models"]["primary"]
        elif mutation == "agent_equals_review_agent":
            lanes[0]["review_agent"] = lanes[0]["agent"]
        elif mutation == "author_chain_equals_review_chain":
            lanes[0]["review_chain"][0] = lanes[0]["author_chain"][0]
        elif mutation == "empty_models_fallback":
            lanes[0]["models"]["fallback"] = []
        elif mutation == "missing_lane_rule":
            lanes[0]["lane_rule"] = "docs/nonexistent_lane_rule.md"
        elif mutation == "unlocked_skill":
            lanes[0]["skills"] = ["totally-unlocked-nonexistent-skill"]
        elif mutation == "banned_active_framework":
            lanes[0]["active_sota_frameworks"] = ["wan" + "db"]
        elif mutation == "invalid_handoff_gate":
            lanes[0]["handoff_gate"] = "invalid_gate_not_in_track_registry"
        elif mutation == "unmapped_research_hosts":
            lanes[0]["research_hosts"] = ["nonexistent-svc:9999"]
        elif mutation == "mac_broker_ports_nonzero":
            orca["topology"]["mac_broker_ports"] = 1
        elif mutation == "missing_top_level_agents":
            del orca["agents"]
        elif mutation == "trading_missing_gated_by":
            trading_lane = next(ln for ln in lanes if ln["track"] == "TRADING")
            trading_lane.pop("gated_by", None)
        elif mutation == "conditional_sota_invalid_plane":
            lanes[0]["conditional_sota_frameworks"].append(
                {"framework": "org/tool", "plane": "P99", "trigger": "x"}
            )
        elif mutation == "conditional_sota_banned_framework":
            lanes[0]["conditional_sota_frameworks"].append(
                {"framework": "wan" + "db", "plane": "P6", "trigger": "x"}
            )

        (repo_copy / "convergence-lanes.yaml").write_text(
            yaml.safe_dump(orca, sort_keys=False), encoding="utf-8"
        )
        lanes_mod = _load_lanes_module()
        _, violations = lanes_mod.load_and_validate_orca(repo_copy)
        expected_tokens = {
            "cyclic_lane_dag": "Cycle in lane DAG",
            "cyclic_orchestration_dag": "Cycle in stage DAG",
            "unidirectional_consumes_produces": "Asymmetric or unknown",
            "models_primary_equals_reviewer": "models.primary == models.reviewer",
            "agent_equals_review_agent": "agent == review_agent",
            "author_chain_equals_review_chain": "same chain[0]",
            "empty_models_fallback": "empty models.fallback",
            "missing_lane_rule": "missing lane_rule",
            "unlocked_skill": "invalid skills",
            "banned_active_framework": "invalid active_sota",
            "invalid_handoff_gate": "invalid handoff_gate",
            "unmapped_research_hosts": "unknown research_hosts",
            "mac_broker_ports_nonzero": "topology.mac_broker_ports must be 0",
            "missing_top_level_agents": "Missing top-level agents",
            "trading_missing_gated_by": "TRADING requires gated_by",
            "conditional_sota_invalid_plane": "invalid conditional_sota",
            "conditional_sota_banned_framework": "invalid conditional_sota",
        }
        token = expected_tokens[mutation]
        assert any(token in v for v in violations), (
            f"Expected {token!r} for {mutation}, got {violations!r}"
        )
        if mutation == "cyclic_lane_dag":
            assert not any("Asymmetric" in v for v in violations)

    @pytest.mark.parametrize(
        "mutation",
        [
            "manifest_drift",
            "duplicate_winner_across_planes",
            "winner_in_rejected_overlaps",
            "pyproject_banned_dependency",
            "upstream_md_bijection_mismatch",
            "atlas_rejected_overlap",
            "atlas_cross_bucket_duplicate",
            "broken_orca_yaml_fails_audit",
            "module_loc_over_350",
            "total_loc_over_1200",
            "adr_count_zero",
            "adr_count_over_12",
            "adr_numbering_gap",
            "undeclared_src_module",
            "compose_public_0000_port",
            "compose_sandbox_network_bridge",
            "compose_sandbox_read_only_false",
            "compose_sandbox_drop_all_removed",
            "mac_host_missing_broker_guard",
        ],
    )
    def test_tier2_r5_governance_mutations_fail_closed(self, tmp_path: Path, mutation: str) -> None:
        repo_copy = _copy_repo_for_mutation(tmp_path)

        if mutation == "manifest_drift":
            with (repo_copy / "upstream-map.toml").open("a", encoding="utf-8") as handle:
                handle.write("\n# unsealed drift comment\n")
            assert len(verify_convergence_manifest(repo_copy)) >= 1
            return

        if mutation == "duplicate_winner_across_planes":
            txt = (repo_copy / "upstream-map.toml").read_text(encoding="utf-8")
            updated = txt.replace(
                'winners = ["dspy", "gepa"]',
                'winners = ["dspy", "gepa", "skydiscover"]',
            )
            assert updated != txt
            (repo_copy / "upstream-map.toml").write_text(updated, encoding="utf-8")
        elif mutation == "winner_in_rejected_overlaps":
            txt = (repo_copy / "upstream-map.toml").read_text(encoding="utf-8")
            updated = txt.replace(
                'rejected_overlaps = ["prompt-guessing", "manual-fewshot-tuning"]',
                'rejected_overlaps = ["prompt-guessing", "manual-fewshot-tuning", "skydiscover"]',
            )
            assert updated != txt
            (repo_copy / "upstream-map.toml").write_text(updated, encoding="utf-8")
        elif mutation == "pyproject_banned_dependency":
            py_path = repo_copy / "pyproject.toml"
            txt = py_path.read_text(encoding="utf-8")
            banned_pkg = "wan" + "db"
            updated = txt.replace(
                "dependencies = [\n",
                f'dependencies = [\n    "{banned_pkg}>=0.1",\n',
                1,
            )
            assert updated != txt
            py_path.write_text(updated, encoding="utf-8")
        elif mutation in {
            "upstream_md_bijection_mismatch",
            "atlas_rejected_overlap",
            "atlas_cross_bucket_duplicate",
            "broken_orca_yaml_fails_audit",
        }:
            if mutation == "upstream_md_bijection_mismatch":
                md_path = repo_copy / "UPSTREAM.md"
                txt = md_path.read_text(encoding="utf-8")
                updated = txt.replace("| **P1** | `skydiscover` |", "| **P1** | `rogue-tool` |", 1)
                assert updated != txt
                md_path.write_text(updated, encoding="utf-8")
                expected_err = "UPSTREAM.md bijection mismatch"
            elif mutation == "atlas_rejected_overlap":
                atlas_path = repo_copy / "docs" / "STARRED_AND_BEYOND_ATLAS.md"
                txt = atlas_path.read_text(encoding="utf-8")
                bad_repo = "rd" + "agent"
                row = (
                    f"| **P4** | [badorg/{bad_repo}]"
                    f"(https://github.com/badorg/{bad_repo}) | x | x |"
                )
                updated = txt.replace("\n---\n\n## 4.", f"\n{row}\n\n---\n\n## 4.", 1)
                assert updated != txt
                atlas_path.write_text(updated, encoding="utf-8")
                expected_err = "overlaps rejected_overlaps"
            elif mutation == "atlas_cross_bucket_duplicate":
                atlas_path = repo_copy / "docs" / "STARRED_AND_BEYOND_ATLAS.md"
                txt = atlas_path.read_text(encoding="utf-8")
                row = (
                    "| **P1** | [skydiscover-ai/skydiscover]"
                    "(https://github.com/skydiscover-ai/skydiscover) | dup | dup |"
                )
                updated = txt.replace("\n---\n\n## 4.", f"\n{row}\n\n---\n\n## 4.", 1)
                assert updated != txt
                atlas_path.write_text(updated, encoding="utf-8")
                expected_err = "duplicated across"
            else:
                orca = _load_orca(repo_copy)
                orca["topology"]["mac_broker_ports"] = 1
                (repo_copy / "convergence-lanes.yaml").write_text(
                    yaml.safe_dump(orca, sort_keys=False), encoding="utf-8"
                )
                expected_err = "mac_broker_ports must be 0"

            _reseal_manifest_in_copy(repo_copy)
            env = dict(os.environ)
            env["PYTHONPATH"] = str(repo_copy / "src")
            proc = subprocess.run(
                [sys.executable, str(repo_copy / "scripts" / "convergence_audit.py")],
                cwd=str(repo_copy),
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            assert proc.returncode != 0
            combined_audit = proc.stdout + proc.stderr
            assert expected_err in combined_audit, (
                f"Expected {expected_err!r} for {mutation}, got: {combined_audit!r}"
            )
            return
        elif mutation == "module_loc_over_350":
            pad = "\n".join(f"# pad {i}" for i in range(360))
            with (repo_copy / "src" / "sota_convergence" / "__init__.py").open(
                "a", encoding="utf-8"
            ) as handle:
                handle.write("\n" + pad + "\n")
        elif mutation == "total_loc_over_1200":
            loc_map = count_src_lines(repo_copy / "src" / "sota_convergence")
            total_loc = sum(loc_map.values())
            for idx, mod_name in enumerate(sorted(loc_map)):
                if mod_name == "lanes.py" or total_loc > 1250:
                    continue
                headroom = 340 - loc_map[mod_name]
                if headroom <= 0:
                    continue
                add_n = min(headroom, 160)
                pad = "\n".join(f"# pad {idx}_{i}" for i in range(add_n))
                mod_path = repo_copy / "src" / "sota_convergence" / mod_name
                mod_path.write_text(
                    mod_path.read_text(encoding="utf-8") + "\n" + pad + "\n",
                    encoding="utf-8",
                )
                total_loc += add_n
            assert total_loc > 1200
            assert all(
                v <= 350 for v in count_src_lines(repo_copy / "src" / "sota_convergence").values()
            )
        elif mutation == "adr_count_zero":
            for adr in (repo_copy / "docs" / "adr").glob("ADR-*.md"):
                adr.unlink()
        elif mutation == "adr_count_over_12":
            existing = discover_adrs(repo_copy / "docs" / "adr")
            start_idx = len(existing) + 1
            for idx in range(start_idx, 14):
                (repo_copy / "docs" / "adr" / f"ADR-{idx:04d}-overflow.md").write_text(
                    f"# ADR-{idx:04d}\n", encoding="utf-8"
                )
        elif mutation == "adr_numbering_gap":
            adrs = discover_adrs(repo_copy / "docs" / "adr")
            adrs[-1].rename(repo_copy / "docs" / "adr" / "ADR-0099-gap.md")
        elif mutation == "undeclared_src_module":
            (repo_copy / "src" / "sota_convergence" / "rogue_module.py").write_text(
                '"""Undeclared module."""\n', encoding="utf-8"
            )
            env = dict(os.environ)
            env["PYTHONPATH"] = str(repo_copy / "src")
            proc = subprocess.run(
                [sys.executable, str(repo_copy / "scripts" / "convergence_audit.py")],
                cwd=str(repo_copy),
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            assert proc.returncode != 0
            return
        elif mutation == "compose_public_0000_port":
            compose = _load_compose(repo_copy)
            mlflow_ports = list(compose["services"]["mlflow"]["ports"])
            mlflow_ports[0] = str(mlflow_ports[0]).replace("127.0.0.1:", "0.0.0.0:", 1)
            compose["services"]["mlflow"]["ports"] = mlflow_ports
            (repo_copy / "docker" / "compose.convergence.yml").write_text(
                yaml.safe_dump(compose, sort_keys=False), encoding="utf-8"
            )
        elif mutation == "compose_sandbox_network_bridge":
            compose = _load_compose(repo_copy)
            compose["services"]["evolution-sandbox"]["network_mode"] = "bridge"
            (repo_copy / "docker" / "compose.convergence.yml").write_text(
                yaml.safe_dump(compose, sort_keys=False), encoding="utf-8"
            )
        elif mutation == "compose_sandbox_read_only_false":
            compose = _load_compose(repo_copy)
            compose["services"]["evolution-sandbox"]["read_only"] = False
            (repo_copy / "docker" / "compose.convergence.yml").write_text(
                yaml.safe_dump(compose, sort_keys=False), encoding="utf-8"
            )
        elif mutation == "compose_sandbox_drop_all_removed":
            compose = _load_compose(repo_copy)
            compose["services"]["evolution-sandbox"]["cap_drop"] = []
            (repo_copy / "docker" / "compose.convergence.yml").write_text(
                yaml.safe_dump(compose, sort_keys=False), encoding="utf-8"
            )
        elif mutation == "mac_host_missing_broker_guard":
            host_path = repo_copy / "scripts" / "convergence_host.sh"
            host_text = host_path.read_text(encoding="utf-8").replace(
                "MAC_BROKER_PORTS=0", "MAC_BROKER_PORTS_UNCHECKED"
            )
            host_path.write_text(host_text, encoding="utf-8")

        _reseal_manifest_in_copy(repo_copy)
        violations = verify_convergence_manifest(repo_copy)
        assert len(violations) >= 1, f"Expected manifest violation for {mutation}"
        if mutation == "winner_in_rejected_overlaps":
            assert any("Winners overlap rejected_overlaps" in v for v in violations)
        elif mutation == "pyproject_banned_dependency":
            assert any("pyproject.toml" in v and "rejected_overlaps" in v for v in violations)
        elif mutation == "total_loc_over_1200":
            assert any("total LOC" in v for v in violations)
            assert not any("Module " in v and "> 350" in v for v in violations)

    def test_tier2_ast_grep_catches_banned_import_and_broker_port(self, tmp_path: Path) -> None:
        ast_grep_bin = _require_bin("ast-grep")

        probe_dir = tmp_path / "import_port"
        probe_dir.mkdir(parents=True, exist_ok=True)
        shutil.copy2(REPO_ROOT / "sgconfig.yml", probe_dir / "sgconfig.yml")
        shutil.copytree(REPO_ROOT / "rules", probe_dir / "rules")
        _make_tree_writable(probe_dir)
        bad_import = "import " + "wan" + "db"
        bad_port = f"PORT = {4000 + 1}"
        (probe_dir / "probe_bad.py").write_text(
            f"{bad_import}\n{bad_port}\n",
            encoding="utf-8",
        )
        proc = subprocess.run(
            [ast_grep_bin, "scan"],
            cwd=str(probe_dir),
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode != 0
        combined = proc.stdout + proc.stderr
        assert "no-banned-overlap-library-import" in combined
        assert "no-hardcoded-live-broker-ports" in combined

        alpaca_dir = tmp_path / "alpaca_only"
        alpaca_dir.mkdir(parents=True, exist_ok=True)
        shutil.copy2(REPO_ROOT / "sgconfig.yml", alpaca_dir / "sgconfig.yml")
        shutil.copytree(REPO_ROOT / "rules", alpaca_dir / "rules")
        _make_tree_writable(alpaca_dir)
        alpaca_host = "api." + "alpaca." + "markets"
        (alpaca_dir / "probe_alpaca.py").write_text(
            f'ALPACA_HOST = "{alpaca_host}"\nALPACA_URL = "https://{alpaca_host}/v2"\n',
            encoding="utf-8",
        )
        alpaca_proc = subprocess.run(
            [ast_grep_bin, "scan"],
            cwd=str(alpaca_dir),
            capture_output=True,
            text=True,
            check=False,
        )
        assert alpaca_proc.returncode != 0, "ast-grep did not reject live Alpaca endpoint"
        assert "alpaca" in (alpaca_proc.stdout + alpaca_proc.stderr).lower()

    @pytest.mark.parametrize(
        "case_id",
        [
            "empty_gate_id",
            "empty_metric_name",
            "empty_record_id",
            "mutate_frozen_verdict",
            "mutate_frozen_record",
        ],
    )
    def test_tier2_frozen_contract_models_reject_invalid_and_mutation(self, case_id: str) -> None:
        if case_id == "empty_gate_id":
            with pytest.raises(ValidationError):
                GateVerdict(gate_id="", status=GateStatus.PASS, metric_name="m")
        elif case_id == "empty_metric_name":
            with pytest.raises(ValidationError):
                GateVerdict(gate_id="g", status=GateStatus.PASS, metric_name="")
        elif case_id == "empty_record_id":
            with pytest.raises(ValidationError):
                MemoryRecord(
                    record_id="",
                    kind=MemoryKind.IDEATION,
                    track=ConvergenceTrack.GENERAL_RESEARCH,
                    hypothesis_summary="h",
                    outcome=RatchetAction.KEEP,
                )
        elif case_id == "mutate_frozen_verdict":
            verdict = GateVerdict(gate_id="g", status=GateStatus.PASS, metric_name="m")
            attr = "status"
            with pytest.raises(ValidationError):
                setattr(verdict, attr, GateStatus.FAIL)
        elif case_id == "mutate_frozen_record":
            record = MemoryRecord(
                record_id="r1",
                kind=MemoryKind.IDEATION,
                track=ConvergenceTrack.GENERAL_RESEARCH,
                hypothesis_summary="h",
                outcome=RatchetAction.KEEP,
            )
            attr = "outcome"
            with pytest.raises(ValidationError):
                setattr(record, attr, RatchetAction.REVERT)


# =============================================================================
# TIER 3: Cross-Feature Pairwise Combinations
# =============================================================================


class TestTier3CrossFeatureCombinations:
    """Pairwise cross-feature integration tests across P1-P7, R1-R5, and 3 tracks."""

    def test_tier3_planes_trading_delegation_and_manifest_parity(self) -> None:
        manifest = _load_manifest(REPO_ROOT)
        upstream_map = _load_upstream_map(REPO_ROOT)
        trading = TRACK_REGISTRY[ConvergenceTrack.TRADING]
        assert trading.hosted_planes == ALL_SEVEN_PLANES
        assert trading.reference_repo == "noesis"
        assert set(manifest["planes"].keys()) == set(upstream_map["planes"].keys())
        orca = _load_orca(REPO_ROOT)
        trading_lanes = [
            lane for lane in orca["lanes"] if lane["track"] == ConvergenceTrack.TRADING.value
        ]
        assert len(trading_lanes) >= 1
        assert trading_lanes[0]["id"] in manifest["orca_lanes"]

    def test_tier3_orca_frameworks_biject_upstream_map_md_atlas_and_pyproject(self) -> None:
        orca = _load_orca(REPO_ROOT)
        upstream_map = _load_upstream_map(REPO_ROOT)
        md_winners = {winner for _, winner, _, _ in _parse_upstream_md_matrix(REPO_ROOT)}
        atlas_path = REPO_ROOT / "docs" / "STARRED_AND_BEYOND_ATLAS.md"
        atlas_text = atlas_path.read_text(encoding="utf-8")
        all_winners = {w for p in upstream_map["planes"].values() for w in p["winners"]}
        all_rejected = {r for p in upstream_map["planes"].values() for r in p["rejected_overlaps"]}
        pyproject_deps = _normalized_pyproject_deps(REPO_ROOT)

        assert all_winners == md_winners
        assert pyproject_deps.isdisjoint(all_rejected)
        for lane in orca["lanes"]:
            for fw in lane["active_sota_frameworks"]:
                assert fw in all_winners
                assert fw in md_winners
                assert fw in atlas_text
                assert fw not in all_rejected

    def test_tier3_host_script_compose_ports_and_orca_research_hosts_parity(self) -> None:
        orca = _load_orca(REPO_ROOT)
        compose = _load_compose(REPO_ROOT)
        compose_ports = _compose_port_map(compose)
        host_text = (REPO_ROOT / "scripts" / "convergence_host.sh").read_text(encoding="utf-8")

        for svc in MAC_PORTAL_BASE_PORTS:
            assert f"{svc})" in host_text
        for lane in orca["lanes"]:
            for host_port in lane["research_hosts"]:
                svc, port_str = str(host_port).split(":", 1)
                assert int(port_str) in compose_ports[svc]

    def test_tier3_monty_ratchet_dual_memory_and_telemetry_integration(
        self, tmp_path: Path
    ) -> None:
        repo_copy = _copy_repo_for_mutation(tmp_path)
        _reseal_manifest_in_copy(repo_copy)

        score = float(run_monty_sandbox("sum(x * x for x in xs)", inputs={"xs": [1, 2, 3]}))
        outcome = evaluate_ratchet(
            candidate_id="tier3-monty-candidate",
            track_name=ConvergenceTrack.GENERAL_RESEARCH.value,
            trial_number=1,
            baseline_score=10.0,
            candidate_score=score,
            verdicts=_make_passing_verdicts(ConvergenceTrack.GENERAL_RESEARCH),
        )
        assert outcome.action == RatchetAction.KEEP

        ledger = DualMemoryLedger(repo_copy / "artifacts" / "memory")
        ledger.append(
            MemoryRecord(
                record_id="tier3-exp-1",
                kind=MemoryKind.EXPERIMENTATION,
                track=ConvergenceTrack.GENERAL_RESEARCH,
                hypothesis_summary="Monty sandbox quadratic sum improvement",
                outcome=outcome.action,
                fingerprint_tags=("monty", "quadratic"),
            )
        )
        snapshot = collect_convergence_metrics(repo_copy, registry=CollectorRegistry())
        assert snapshot["manifest_valid"] == 1
        assert snapshot["experimentation_records"] == 1

    def test_tier3_dagster_defs_and_marimo_workbench_consistency(self) -> None:
        with DagsterInstance.ephemeral() as instance:
            res = materialize(_dagster_assets(), instance=instance)
        assert res.success is True
        for spec in defs.resolve_all_asset_specs():
            assert res.output_for_node(spec.key.to_user_string()) is not None
        _assert_dagster_metadata(res)

        proc = subprocess.run(
            [sys.executable, str(REPO_ROOT / "notebooks" / "convergence_workbench.py")],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr or proc.stdout

    def test_tier3_inspect_eval_and_ratchet_mandatory_gates_alignment(self, tmp_path: Path) -> None:
        task = convergence_governance_eval()
        _assert_inspect_eval_coverage(task)
        logs = inspect_eval(
            task,
            model="mockllm/model",
            log_dir=str(tmp_path / "inspect-logs"),
        )
        assert len(logs) == 1
        assert logs[0].status == "success"
        assert logs[0].results is not None
        assert logs[0].results.completed_samples == len(task.dataset)
        assert logs[0].results.completed_samples >= 8
        assert logs[0].results.scores[0].metrics["mean"].value == pytest.approx(1.0)

    def test_tier3_security_gates_synergy(self) -> None:
        ast_grep_bin = _require_bin("ast-grep")
        shellcheck_bin = _require_bin("shellcheck")
        trivy_bin = _require_bin("trivy")
        zizmor_bin = _require_bin("zizmor")
        gitleaks_bin = _require_bin("gitleaks")

        shell_scripts = sorted(str(p) for p in (REPO_ROOT / "scripts").glob("*.sh"))
        commands: list[list[str]] = [
            [ast_grep_bin, "scan"],
            [shellcheck_bin, *shell_scripts],
            [
                trivy_bin,
                "config",
                "--exit-code",
                "1",
                "--severity",
                "CRITICAL,HIGH,MEDIUM",
                "docker/",
            ],
            [zizmor_bin, "--offline", ".github/workflows/convergence-ci.yml"],
            [gitleaks_bin, "dir", "--redact", "."],
        ]
        for cmd in commands:
            proc = subprocess.run(
                cmd,
                cwd=str(REPO_ROOT),
                capture_output=True,
                text=True,
                check=False,
            )
            assert proc.returncode == 0, f"{cmd} failed:\n{proc.stdout}\n{proc.stderr}"

    def test_tier3_skills_lock_and_orca_multi_model_failover(self) -> None:
        lock = json.loads((REPO_ROOT / "UPSTREAM_SKILLS_LOCK.json").read_text(encoding="utf-8"))
        locked_skills = {entry["skill"] for entry in lock["skills"]}
        orca = _load_orca(REPO_ROOT)

        failover = orca["runtime_resilience"]["cross_vendor_failover"]
        assert failover
        agents = orca["agents"]
        assert len(agents) >= 2
        for lane in orca["lanes"]:
            assert set(lane["skills"]).issubset(locked_skills)
            assert lane["agent"] in agents
            assert lane["review_agent"] in agents
            assert lane["agent"] != lane["review_agent"]

    def test_tier3_compose_offline_schema_and_sandbox_validation(self) -> None:
        compose = _load_compose(REPO_ROOT)
        services = compose["services"]
        assert "evolution-sandbox" in services
        for svc_name, cfg in services.items():
            for port_entry in cfg.get("ports", []):
                assert str(port_entry).startswith("127.0.0.1:"), svc_name
        assert len(verify_convergence_manifest(REPO_ROOT)) == 0

    @pytest.mark.skipif(shutil.which("docker") is None, reason="docker CLI absent on Mac")
    def test_tier3_docker_compose_config_quiet_when_available(self) -> None:
        docker_bin = _require_bin("docker")
        proc = subprocess.run(
            [docker_bin, "compose", "-f", "docker/compose.convergence.yml", "config", "--quiet"],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr or proc.stdout

    def test_tier3_adr_catalog_zensical_nav_and_manifest_parity(self) -> None:
        manifest = _load_manifest(REPO_ROOT)
        catalog_text = (REPO_ROOT / "docs" / "adr" / "CATALOG.md").read_text(encoding="utf-8")
        zensical_text = (REPO_ROOT / "zensical.toml").read_text(encoding="utf-8")
        for adr_filename in manifest["adrs"]["files"]:
            assert adr_filename in catalog_text
            assert adr_filename in zensical_text

    def test_tier3_atlas_license_firewall_and_upstream_md_parity(self) -> None:
        atlas_path = REPO_ROOT / "docs" / "STARRED_AND_BEYOND_ATLAS.md"
        atlas_text = atlas_path.read_text(encoding="utf-8")
        assert "BSL-1.1" in atlas_text and "ELv2" in atlas_text
        buckets = _extract_atlas_buckets(atlas_text)
        all_bucket_slugs = [slug for slugs in buckets.values() for slug in slugs]
        assert len(all_bucket_slugs) == len(set(all_bucket_slugs)) == 223
        assert len(buckets["ACTIVE_WINNER"]) == 52

        active_block = atlas_text.split("### Active Converged Winners (`ACTIVE_WINNER`)", 1)[
            1
        ].split("### ", 1)[0]
        md_rows = _parse_upstream_md_matrix(REPO_ROOT)
        md_slugs = {
            match.group(1).lower()
            for _, _, repo_ref, _ in md_rows
            if (match := re.search(r"\[([A-Za-z0-9._-]+/[A-Za-z0-9._-]+)\]", repo_ref))
        }
        assert buckets["ACTIVE_WINNER"] == md_slugs
        for _, winner, _, license_id in md_rows:
            assert winner in active_block
            assert license_id not in DISALLOWED_ACTIVE_LICENSES

    def test_tier3_convergence_audit_and_seal_manifest_sha256_agreement(self) -> None:
        manifest = _load_manifest(REPO_ROOT)
        short_sha = manifest["manifest_sha256"][:16]
        seal_proc = subprocess.run(
            [sys.executable, str(REPO_ROOT / "scripts" / "seal_manifest.py"), "--check"],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            check=False,
        )
        audit_proc = subprocess.run(
            [sys.executable, str(REPO_ROOT / "scripts" / "convergence_audit.py")],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            check=False,
        )
        assert seal_proc.returncode == 0, seal_proc.stderr
        assert audit_proc.returncode == 0, audit_proc.stderr
        assert manifest["manifest_sha256"] in seal_proc.stdout
        assert short_sha in audit_proc.stdout

    @pytest.mark.skipif(
        sys.platform != "darwin",
        reason="Mac-local Noesis checkout",
    )
    def test_tier3_mac_local_noesis_sibling_reference(self) -> None:
        manifest_path = NOESIS_ROOT / "ARCHITECTURE_MANIFEST.json"
        pit_adr = NOESIS_ROOT / "docs/adr/ADR-0003.md"
        try:
            if not NOESIS_ROOT.exists():
                pytest.skip(f"Sibling noesis workspace absent at {NOESIS_ROOT}")
            if manifest_path.is_file():
                manifest_path.read_bytes()
            data_py = NOESIS_ROOT / "src" / "tier0_sota" / "discovery.py"
            if data_py.is_file():
                data_py.read_text(encoding="utf-8")
        except OSError as exc:
            pytest.skip(f"Sibling noesis workspace unreadable in sandbox: {exc}")
        assert manifest_path.exists()
        assert pit_adr.is_file()

    def test_tier3_trading_track_read_only_noesis_and_pit_contract(self) -> None:
        trading = TRACK_REGISTRY[ConvergenceTrack.TRADING]
        assert trading.reference_repo == "noesis"
        assert "pit_causal_wall_2026_10_15" in trading.mandatory_gates
        assert "mac_broker_ports_zero" in trading.mandatory_gates
        with DagsterInstance.ephemeral() as instance:
            res = materialize(_dagster_assets(), instance=instance)
        assert res.success is True
        trading_meta = _dagster_asset_metadata(res, "trading_track_gate_asset")
        assert trading_meta["reference_repo"] == "noesis"
        assert trading_meta["pit_wall"] == "<= 2026-10-15"
        assert trading_meta["mandatory_gates"] == 7

    def test_tier3_dual_memory_duckdb_and_polars_query_parity(self, tmp_path: Path) -> None:
        ledger = DualMemoryLedger(tmp_path / "memory")
        ledger.append(
            MemoryRecord(
                record_id="idea-1",
                kind=MemoryKind.IDEATION,
                track=ConvergenceTrack.GENERAL_RESEARCH,
                hypothesis_summary="Explore sparse attention",
                outcome=RatchetAction.KEEP,
                fingerprint_tags=("attention",),
            )
        )
        ledger.append(
            MemoryRecord(
                record_id="exp-1",
                kind=MemoryKind.EXPERIMENTATION,
                track=ConvergenceTrack.TRADING,
                hypothesis_summary="CPCV sample probe",
                outcome=RatchetAction.REVERT,
                fingerprint_tags=("cpcv",),
            )
        )
        exp_path = ledger.path_for(MemoryKind.EXPERIMENTATION)
        df = pl.read_ndjson(exp_path)
        assert df.height == 1
        row = duckdb.execute(
            "SELECT record_id, outcome FROM read_json_auto(?)",
            [exp_path.as_posix()],
        ).fetchone()
        assert row == ("exp-1", RatchetAction.REVERT.value)


# =============================================================================
# TIER 4: Real-World Multi-Step Convergence Workflows
# =============================================================================


class TestTier4RealWorldWorkflows:
    """Seven multi-step end-to-end workflows exercising real CLIs, DBs, and HTTP endpoints."""

    def test_tier4_workflow_1_general_research_convergence_loop(self, tmp_path: Path) -> None:
        ledger = DualMemoryLedger(tmp_path / "memory")
        mlflow_db = tmp_path / "mlflow.db"
        optuna_db = tmp_path / "optuna.db"
        mlflow.set_tracking_uri(f"sqlite:///{mlflow_db.as_posix()}")
        mlflow.set_experiment("general-research-e2e")

        study = optuna.create_study(
            study_name="monty-convergence-study",
            storage=f"sqlite:///{optuna_db.as_posix()}",
            direction="maximize",
        )

        def objective(trial: optuna.Trial) -> float:
            alpha = trial.suggest_int("alpha", 2, 3)
            val = float(run_monty_sandbox("a * a + 1", inputs={"a": alpha}))
            with mlflow.start_run(run_name=f"trial-{trial.number + 1}"):
                mlflow.log_param("alpha", alpha)
                mlflow.log_metric("sandbox_score", val)
            return val

        study.optimize(objective, n_trials=2)
        best_score = float(study.best_value)
        assert best_score >= 5.0

        keep_outcome = evaluate_ratchet(
            candidate_id="gen-res-optuna-best",
            track_name=ConvergenceTrack.GENERAL_RESEARCH.value,
            trial_number=2,
            baseline_score=4.0,
            candidate_score=best_score,
            verdicts=_make_passing_verdicts(ConvergenceTrack.GENERAL_RESEARCH),
        )
        assert keep_outcome.action == RatchetAction.KEEP
        ledger.append(
            MemoryRecord(
                record_id="gen-idea-1",
                kind=MemoryKind.IDEATION,
                track=ConvergenceTrack.GENERAL_RESEARCH,
                hypothesis_summary="Quadratic sandbox parameter sweep",
                outcome=RatchetAction.KEEP,
                fingerprint_tags=("monty", "optuna"),
            )
        )
        ledger.append(
            MemoryRecord(
                record_id="gen-exp-revert-1",
                kind=MemoryKind.EXPERIMENTATION,
                track=ConvergenceTrack.GENERAL_RESEARCH,
                hypothesis_summary="Over-regularized candidate failed eval",
                outcome=RatchetAction.REVERT,
                fingerprint_tags=("OverReg", "EvalFail"),
            )
        )
        assert ledger.has_prior_failure_fingerprint(("evalfail", "overreg")) is True

    def test_tier4_workflow_2_trading_pit_wall_and_noesis_bridge(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        pre_parquet = tmp_path / "pre_wall.parquet"
        post_parquet = tmp_path / "post_wall.parquet"
        pl.DataFrame({"dt": ["2026-10-14", "2026-10-15"], "pnl": [12.5, 18.0]}).write_parquet(
            pre_parquet
        )
        pl.DataFrame({"dt": ["2026-10-15", "2026-10-16"], "pnl": [18.0, 99.0]}).write_parquet(
            post_parquet
        )

        # Bare all-PASS trading receipt cannot promote trading_track_gate_asset to KEEP (ADR-0011).
        bare_receipt = tmp_path / "bare_trading_receipt.json"
        bare_receipt.write_text(
            json.dumps(
                {
                    "pit_parquet": str(pre_parquet),
                    "gates": {
                        g: "PASS" for g in TRACK_REGISTRY[ConvergenceTrack.TRADING].mandatory_gates
                    },
                }
            ),
            encoding="utf-8",
        )
        monkeypatch.setenv("CONVERGENCE_TRADING_RECEIPT", str(bare_receipt))
        monkeypatch.setenv("CONVERGENCE_GATE_RECEIPT_PATH", str(bare_receipt))
        with DagsterInstance.ephemeral() as instance:
            dag_res = materialize(_dagster_assets(), instance=instance)
        assert dag_res.success is True
        trading_meta = _dagster_asset_metadata(dag_res, "trading_track_gate_asset")
        assert trading_meta["reference_repo"] == "noesis"
        assert trading_meta["pit_wall"] == "<= 2026-10-15"
        assert trading_meta["mandatory_gates"] == 7
        assert trading_meta["ratchet_action"] == RatchetAction.REVERT.value
        assert float(trading_meta["candidate_score"]) <= float(trading_meta["baseline_score"])
        for gid in TRACK_REGISTRY[ConvergenceTrack.TRADING].mandatory_gates:
            if gid != "mac_broker_ports_zero":
                assert (
                    f"{gid}:{GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value}"
                    in trading_meta["failed_gates"]
                )

        pre_row = duckdb.execute(
            "SELECT MAX(dt) FROM read_parquet(?)",
            [pre_parquet.as_posix()],
        ).fetchone()
        post_row = duckdb.execute(
            "SELECT MAX(dt) FROM read_parquet(?)",
            [post_parquet.as_posix()],
        ).fetchone()
        assert pre_row is not None and post_row is not None
        pre_max = str(pre_row[0])
        post_max = str(post_row[0])
        assert pre_max <= "2026-10-15"
        assert post_max > "2026-10-15"

        # ADR-0011 S1: caller-supplied all-PASS verdicts cannot promote TRADING to KEEP/HITL.
        for cid, hitl in (("trading-pre-wall", None), ("trading-pre-wall-hitl", 1.5)):
            blocked_res = evaluate_ratchet(
                candidate_id=cid,
                track_name=ConvergenceTrack.TRADING.value,
                trial_number=1,
                baseline_score=1.1,
                candidate_score=1.8,
                verdicts=_make_passing_verdicts(ConvergenceTrack.TRADING),
                escalate_hitl_above=hitl,
            )
            assert blocked_res.action == RatchetAction.REVERT
            assert "adr0011_manifest_verifier_required" in blocked_res.failed_gates
            assert "ADR-0011" in blocked_res.reason

        post_verdicts = tuple(
            GateVerdict(
                gate_id=g,
                status=(GateStatus.FAIL if g == "pit_causal_wall_2026_10_15" else GateStatus.PASS),
                metric_name=g,
            )
            for g in TRACK_REGISTRY[ConvergenceTrack.TRADING].mandatory_gates
        )
        revert_res = evaluate_ratchet(
            candidate_id="trading-post-wall",
            track_name=ConvergenceTrack.TRADING.value,
            trial_number=2,
            baseline_score=1.1,
            candidate_score=2.5,
            verdicts=post_verdicts,
        )
        assert revert_res.action == RatchetAction.REVERT

        missing_pit_res = evaluate_ratchet(
            candidate_id="trading-missing-pit-gate",
            track_name=ConvergenceTrack.TRADING.value,
            trial_number=3,
            baseline_score=1.1,
            candidate_score=2.5,
            verdicts=tuple(
                v
                for v in _make_passing_verdicts(ConvergenceTrack.TRADING)
                if v.gate_id != "pit_causal_wall_2026_10_15"
            ),
        )
        assert missing_pit_res.action == RatchetAction.REVERT

    def test_tier4_workflow_3_architecture_adr_governance_workflow(self) -> None:
        adrs = discover_adrs(REPO_ROOT / "docs" / "adr")
        assert 1 <= len(adrs) <= 12
        assert verify_convergence_manifest(REPO_ROOT) == []

        lanes_mod = _load_lanes_module()
        summary, lane_violations = lanes_mod.load_and_validate_orca(REPO_ROOT)
        assert isinstance(summary, dict)
        assert lane_violations == []

        outcome = evaluate_ratchet(
            candidate_id="arch-adr-governance-pass",
            track_name=ConvergenceTrack.ARCHITECTURE_ADR.value,
            trial_number=1,
            baseline_score=0.9,
            candidate_score=1.0,
            verdicts=_make_passing_verdicts(ConvergenceTrack.ARCHITECTURE_ADR),
        )
        assert outcome.action == RatchetAction.KEEP

    def test_tier4_workflow_4_cli_governance_and_security_suite(self, tmp_path: Path) -> None:
        repo_copy = _copy_repo_for_mutation(tmp_path)
        _reseal_manifest_in_copy(repo_copy)

        zensical_bin = _require_bin("zensical")
        ast_grep_bin = _require_bin("ast-grep")
        shellcheck_bin = _require_bin("shellcheck")
        trivy_bin = _require_bin("trivy")
        zizmor_bin = _require_bin("zizmor")
        gitleaks_bin = _require_bin("gitleaks")

        seal_script = str(REPO_ROOT / "scripts" / "seal_manifest.py")
        audit_script = str(REPO_ROOT / "scripts" / "convergence_audit.py")
        shell_scripts = sorted(str(p) for p in (REPO_ROOT / "scripts").glob("*.sh"))
        checks: list[tuple[list[str], Path]] = [
            ([sys.executable, seal_script, "--check"], REPO_ROOT),
            ([sys.executable, audit_script], REPO_ROOT),
            ([ast_grep_bin, "scan"], REPO_ROOT),
            ([shellcheck_bin, *shell_scripts], REPO_ROOT),
            ([zensical_bin, "build", "--clean", "--strict"], repo_copy),
            (
                [
                    trivy_bin,
                    "config",
                    "--exit-code",
                    "1",
                    "--severity",
                    "CRITICAL,HIGH,MEDIUM",
                    "docker/",
                ],
                REPO_ROOT,
            ),
            ([zizmor_bin, "--offline", ".github/workflows/convergence-ci.yml"], REPO_ROOT),
            ([gitleaks_bin, "dir", "--redact", "."], REPO_ROOT),
        ]
        for cmd, workdir in checks:
            proc = subprocess.run(
                cmd,
                cwd=str(workdir),
                capture_output=True,
                text=True,
                check=False,
            )
            assert proc.returncode == 0, f"Command {cmd} failed:\n{proc.stdout}\n{proc.stderr}"

    def test_tier4_workflow_5_inspect_eval_cli_and_marimo_workbench(self, tmp_path: Path) -> None:
        inspect_bin = _require_bin("inspect")
        marimo_bin = _require_bin("marimo")
        log_dir = tmp_path / "inspect-logs"
        log_dir.mkdir(parents=True, exist_ok=True)

        eval_proc = subprocess.run(
            [
                inspect_bin,
                "eval",
                str(REPO_ROOT / "evals" / "convergence_eval.py"),
                "--model",
                "mockllm/model",
                "--log-dir",
                str(log_dir),
                "--display",
                "none",
            ],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            check=False,
        )
        assert eval_proc.returncode == 0, eval_proc.stderr or eval_proc.stdout
        eval_files = list(log_dir.glob("*.eval"))
        assert len(eval_files) == 1
        parsed_log = read_eval_log(eval_files[0])
        assert parsed_log.status == "success"
        assert parsed_log.results is not None
        assert parsed_log.results.completed_samples >= 8
        assert parsed_log.results.completed_samples == len(convergence_governance_eval().dataset)
        assert parsed_log.results.scores[0].metrics["mean"].value == pytest.approx(1.0)

        workbench_path = str(REPO_ROOT / "notebooks" / "convergence_workbench.py")
        marimo_check = subprocess.run(
            [marimo_bin, "check", "--strict", workbench_path],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            check=False,
        )
        assert marimo_check.returncode == 0, marimo_check.stderr or marimo_check.stdout

        marimo_run = subprocess.run(
            [sys.executable, str(REPO_ROOT / "notebooks" / "convergence_workbench.py")],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            check=False,
        )
        assert marimo_run.returncode == 0, marimo_run.stderr or marimo_run.stdout

        from notebooks.convergence_workbench import app as workbench_app

        wb_outputs, wb_defs = workbench_app.run()
        rendered_html = "\n".join(
            getattr(out, "text", str(out)) for out in wb_outputs if out is not None
        )
        assert "SOTA Research Convergence Workbench" in rendered_html
        assert "Practice Track Contracts" in rendered_html
        assert wb_defs["violations"] == []
        assert wb_defs["planes_df"].height == 7
        assert len(wb_defs["track_rows"]) == 3
        wb_src = (REPO_ROOT / "notebooks" / "convergence_workbench.py").read_text(encoding="utf-8")
        assert "duckdb" in wb_src and "polars" in wb_src
        for lane in _load_orca(REPO_ROOT)["lanes"]:
            assert lane["id"] in rendered_html, f"Lane {lane['id']} missing from Marimo workbench"

    def test_tier4_workflow_6_live_prometheus_http_and_dagster_materialize(self) -> None:
        port = _free_loopback_port()
        env = dict(os.environ)
        env["CONVERGENCE_REPO_ROOT"] = str(REPO_ROOT)
        env["CONVERGENCE_METRICS_HOST"] = "127.0.0.1"
        env["CONVERGENCE_METRICS_PORT"] = str(port)
        env["PYTHONPATH"] = str(REPO_ROOT / "src")

        proc = subprocess.Popen(
            [sys.executable, "-m", "sota_convergence.telemetry"],
            cwd=str(REPO_ROOT),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            body = ""
            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    err_msg = proc.stderr.read() if proc.stderr else ""
                    pytest.fail(f"Telemetry exporter exited early: {err_msg}")
                try:
                    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=1.0)
                    conn.request("GET", "/metrics")
                    resp = conn.getresponse()
                    if resp.status == 200:
                        body = resp.read().decode("utf-8")
                        conn.close()
                        break
                    conn.close()
                except OSError:
                    time.sleep(0.2)
            assert body, "Prometheus /metrics endpoint did not respond with HTTP 200"
            for metric_name in EXPECTED_METRICS:
                assert metric_name in body

            with DagsterInstance.ephemeral() as instance:
                result = materialize(_dagster_assets(), instance=instance)
            assert result.success is True
            _assert_dagster_metadata(result)

            telemetry_src = (REPO_ROOT / "src" / "sota_convergence" / "telemetry.py").read_text(
                encoding="utf-8"
            )
            assert "opentelemetry" in telemetry_src
            snapshot = collect_convergence_metrics(REPO_ROOT, registry=CollectorRegistry())
            otel_reader = InMemoryMetricReader()
            meter_provider = MeterProvider(metric_readers=[otel_reader])
            meter = meter_provider.get_meter("sota_convergence.e2e")
            valid_gauge = meter.create_gauge("convergence.manifest.valid")
            valid_gauge.set(snapshot["manifest_valid"], {"repo": "sota-research-convergence"})
            metrics_data = otel_reader.get_metrics_data()
            assert metrics_data is not None and len(metrics_data.resource_metrics) >= 1

            span_exporter = InMemorySpanExporter()
            tracer_provider = TracerProvider()
            tracer_provider.add_span_processor(SimpleSpanProcessor(span_exporter))
            tracer = tracer_provider.get_tracer("sota_convergence.e2e")
            with tracer.start_as_current_span("convergence.telemetry.collect") as span:
                span.set_attribute("manifest_valid", snapshot["manifest_valid"])
                span.set_attribute("adr_count", snapshot["adr_count"])
            finished_spans = span_exporter.get_finished_spans()
            assert len(finished_spans) == 1
            assert finished_spans[0].name == "convergence.telemetry.collect"
            meter_provider.shutdown()
            tracer_provider.shutdown()
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)

    @pytest.mark.skipif(
        sys.platform != "darwin",
        reason="Mac host coexistence test requires macOS launch/lsof environment",
    )
    def test_tier4_workflow_7_safe_mac_host_coexistence(self, tmp_path: Path) -> None:
        src_host_script = REPO_ROOT / "scripts" / "convergence_host.sh"
        _assert_mac_host_coexistence_preflight(src_host_script)

        offset = 100
        base_ports = list(MAC_PORTAL_BASE_PORTS.values())
        shifted_ports = [p + offset for name, p in MAC_PORTAL_BASE_PORTS.items() if name != "xerj"]
        for shifted in shifted_ports:
            assert not _is_port_open(shifted), f"Offset port {shifted} already in use before test"

        pre_pids = _listening_pids(base_ports)
        had_repo_host_artifacts = (REPO_ROOT / "artifacts" / "convergence-hosts").exists()

        host_repo = tmp_path / "host_repo"
        (host_repo / "scripts").mkdir(parents=True, exist_ok=True)
        dst_host_script = host_repo / "scripts" / "convergence_host.sh"
        shutil.copy2(src_host_script, dst_host_script)
        shutil.copy2(REPO_ROOT / "zensical.toml", host_repo / "zensical.toml")
        shutil.copytree(REPO_ROOT / "docs", host_repo / "docs")
        _make_tree_writable(host_repo / "docs")
        (host_repo / "zensical.toml").chmod(
            (host_repo / "zensical.toml").stat().st_mode | stat.S_IWUSR
        )
        for rel in (
            ".venv",
            "scripts/export_conviction_rank.py",
            "scripts/export_conviction_rank.py.lock",
            "scripts/backtest_manifest_types.py",
            "scripts/backtest_manifest_schema.py",
            "scripts/backtest_manifest_io.py",
            "scripts/backtest_manifest_pit.py",
            "scripts/backtest_manifest_gates.py",
            "scripts/backtest_manifest_stats.py",
            "scripts/backtest_manifest_eval.py",
            "scripts/backtest_manifest_pair.py",
            "scripts/backtest_manifest_prereg.py",
            "scripts/backtest_receipt_store.py",
            "scripts/verify_backtest_manifest.py",
            "configs",
            "src",
            "notebooks",
            "upstream-map.toml",
            "UPSTREAM.md",
            "AGENTS.md",
            "CLAUDE.md",
            "GEMINI.md",
            "prek.toml",
            "UPSTREAM_SKILLS_LOCK.json",
            "orca.yaml",
            "convergence-lanes.yaml",
            "pyproject.toml",
            "uv.lock",
            "SOTA_CONVERGENCE_MANIFEST.json",
            "docker",
            "rules",
            "evals",
            "topics",
            ".agents",
            "templates",
        ):
            src_item = REPO_ROOT / rel
            assert src_item.exists(), f"Missing required repo path: {src_item}"
            os.symlink(src_item, host_repo / rel)

        bash_bin = _require_bin("bash")
        _require_bin("xerj")
        env = dict(os.environ)
        env["CONVERGENCE_PORT_OFFSET"] = str(offset)
        env["CONVERGENCE_SHARED_XERJ"] = "1"
        env["CONVERGENCE_XERJ_PREFIX"] = "convergence"
        env["MAC_BROKER_PORTS"] = "0"
        env["XERJ_NO_AUTOSTART"] = "1"

        host_script = str(host_repo / "scripts" / "convergence_host.sh")
        try:
            start_proc = subprocess.run(
                [bash_bin, host_script, "start"],
                cwd=str(host_repo),
                env=env,
                capture_output=True,
                text=True,
                timeout=90,
                check=False,
            )
            assert start_proc.returncode == 0, start_proc.stderr or start_proc.stdout
            assert "MAC_BROKER_PORTS=0" in start_proc.stdout

            status_proc = subprocess.CompletedProcess(args=[], returncode=1, stdout="", stderr="")
            for _ in range(6):
                status_proc = subprocess.run(
                    [bash_bin, host_script, "status"],
                    cwd=str(host_repo),
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=30,
                    check=False,
                )
                if status_proc.returncode == 0:
                    break
                time.sleep(0.5)
            assert status_proc.returncode == 0, status_proc.stderr or status_proc.stdout
            for shifted in shifted_ports:
                assert f":{shifted}/" in status_proc.stdout

            assert _is_port_open(9200), (
                "Shared XERJ (:9200) must be reachable when CONVERGENCE_SHARED_XERJ=1"
            )
            assert not _is_port_open(9200 + offset), (
                f"CONVERGENCE_SHARED_XERJ=1 must reuse :9200 and not bind {9200 + offset}"
            )
            assert not (host_repo / "artifacts" / "convergence-hosts" / "xerj.pid").exists(), (
                "CONVERGENCE_SHARED_XERJ=1 must not create or own xerj.pid"
            )

            index_repo = tmp_path / "index_repo"
            (index_repo / "scripts").mkdir(parents=True, exist_ok=True)
            index_script = index_repo / "scripts" / "convergence_host.sh"
            shutil.copy2(src_host_script, index_script)
            assert not (index_repo / "artifacts" / "convergence-hosts").exists()

            xerj_state_dir = tmp_path / "xerj-state"
            xerj_state_dir.mkdir(parents=True, exist_ok=True)
            test_prefix = f"convergence-e2e-{uuid.uuid4().hex[:8]}"
            index_env = {**env, "CONVERGENCE_XERJ_PREFIX": test_prefix}
            index_proc = subprocess.run(
                [
                    bash_bin,
                    str(index_script),
                    "index-xerj",
                    "--dry-run",
                    "--state-dir",
                    str(xerj_state_dir),
                ],
                cwd=str(index_repo),
                env=index_env,
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            assert index_proc.returncode == 0, index_proc.stderr or index_proc.stdout
            index_out = index_proc.stdout + "\n" + index_proc.stderr
            assert "dry run" in index_out.lower()
            assert f"{test_prefix}-docs" in index_out
            assert not (index_repo / "artifacts" / "convergence-hosts").exists()

            real_xerj_state_dir = tmp_path / "real-xerj-state"
            real_xerj_state_dir.mkdir(parents=True, exist_ok=True)
            real_index_proc = subprocess.run(
                [
                    bash_bin,
                    str(src_host_script),
                    "index-xerj",
                    "--dry-run",
                    "--state-dir",
                    str(real_xerj_state_dir),
                ],
                cwd=str(REPO_ROOT),
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            real_index_out = real_index_proc.stdout + "\n" + real_index_proc.stderr
            if real_index_proc.returncode != 0 and "already indexes a different folder" in (
                real_index_out
            ):
                wt_prefix = f"convergence-wt-{uuid.uuid4().hex[:8]}"
                wt_index_proc = subprocess.run(
                    [
                        bash_bin,
                        str(src_host_script),
                        "index-xerj",
                        "--dry-run",
                        "--state-dir",
                        str(real_xerj_state_dir),
                    ],
                    cwd=str(REPO_ROOT),
                    env={**env, "CONVERGENCE_XERJ_PREFIX": wt_prefix},
                    capture_output=True,
                    text=True,
                    timeout=30,
                    check=False,
                )
                assert wt_index_proc.returncode == 0, wt_index_proc.stderr or wt_index_proc.stdout
                wt_out = wt_index_proc.stdout + "\n" + wt_index_proc.stderr
                assert "dry run" in wt_out.lower()
                assert f"{wt_prefix}-docs" in wt_out
            else:
                assert real_index_proc.returncode == 0, real_index_out
                assert "dry run" in real_index_out.lower()
                assert "convergence-docs" in real_index_out
            assert (REPO_ROOT / "artifacts" / "convergence-hosts").exists() == (
                had_repo_host_artifacts
            )
        finally:
            stop_proc = subprocess.run(
                [bash_bin, host_script, "stop"],
                cwd=str(host_repo),
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            post_pids = _listening_pids(base_ports)
            post_shifted_pids = _listening_pids(shifted_ports)
            _reap_pid_dir(host_repo / "artifacts" / "convergence-hosts")
            for port, pids in pre_pids.items():
                assert pids.issubset(post_pids[port]), (
                    f"Pre-existing process on port {port} disappeared: {pids - post_pids[port]}"
                )
            assert stop_proc.returncode == 0, stop_proc.stderr or stop_proc.stdout
            assert post_shifted_pids == {p: set() for p in shifted_ports}, (
                f"Orphaned processes left on shifted ports after stop: {post_shifted_pids}"
            )
            for shifted in shifted_ports:
                assert not _is_port_open(shifted), f"Shifted port {shifted} still open after stop"
