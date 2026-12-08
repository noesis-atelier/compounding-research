"""Integration tests for manifest parity, Dagster, Prometheus, Inspect AI, and hosting."""

from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tomllib
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import yaml
from dagster import DagsterInstance, MaterializeResult, MetadataValue
from dagster._core import telemetry_upload as dagster_telemetry_upload
from evals.convergence_eval import _run_probe, convergence_governance_eval
from inspect_ai import eval as inspect_eval
from mlflow.telemetry import utils as mlflow_telemetry_utils
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider
from prometheus_client import CollectorRegistry
from scripts.convergence_audit import run_audit, validate_compose

import sota_convergence.definitions as definitions_mod
from sota_convergence.contracts import (
    ConvergenceTrack,
    GateStatus,
    MemoryKind,
    MemoryRecord,
    RatchetAction,
)
from sota_convergence.definitions import (
    architecture_adr_gate_asset,
    convergence_manifest_asset,
    defs,
    dual_memory_snapshot_asset,
    general_research_ratchet_asset,
    trading_track_gate_asset,
)
from sota_convergence.manifest import (
    _check_pyproject_overlaps,
    build_convergence_manifest,
    discover_adrs,
    verify_convergence_manifest,
)
from sota_convergence.ratchet import DualMemoryLedger, evaluate_ratchet
from sota_convergence.telemetry import _ConvergenceCollector, collect_convergence_metrics
from sota_convergence.tracks import TRACK_REGISTRY

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_manifest_verification_has_zero_violations() -> None:
    violations = verify_convergence_manifest(REPO_ROOT)
    assert violations == []

    manifest = build_convergence_manifest(REPO_ROOT)
    assert 1 <= manifest["adrs"]["count"] <= 12
    assert manifest["src_loc"]["total"] <= 1200
    assert len(manifest["planes"]) == 7


def test_dagster_definitions_and_assets_materialize() -> None:
    resolved_assets = list(defs.resolve_all_asset_specs())
    assert len(resolved_assets) == 5

    for asset_fn in (
        convergence_manifest_asset,
        dual_memory_snapshot_asset,
        trading_track_gate_asset,
        architecture_adr_gate_asset,
        general_research_ratchet_asset,
    ):
        result = asset_fn()
        assert isinstance(result, MaterializeResult)
        assert result.metadata is not None


def test_prometheus_collector_populates_registry() -> None:
    registry = CollectorRegistry()
    snapshot = collect_convergence_metrics(REPO_ROOT, registry=registry)
    assert snapshot["manifest_valid"] == 1
    assert snapshot["adr_count"] == 11
    assert snapshot["plane_winners_total"] >= 20
    metric_names = {family.name for family in registry.collect()}
    assert {
        "convergence_adr_count",
        "convergence_manifest_valid",
        "convergence_plane_winners_total",
        "convergence_src_loc_total",
        "convergence_memory_records_total",
    }.issubset(metric_names)


def test_docker_compose_loopback_and_airgapped_sandbox() -> None:
    compose = yaml.safe_load((REPO_ROOT / "docker" / "compose.convergence.yml").read_text())
    services = compose["services"]
    expected_core = {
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
    }
    assert expected_core.issubset(services.keys())
    param_re = re.compile(r"^127\.0\.0\.1:\$\{CONVERGENCE_[A-Z0-9_]+_PORT:-\d+\}:\d+$")
    host_ports: list[int] = []
    for name in expected_core:
        for port_entry in services[name].get("ports", []):
            match = param_re.fullmatch(str(port_entry))
            assert match is not None, f"{name} port {port_entry!r} not parameterized loopback"
            host_ports.append(int(str(port_entry).split(":-")[1].split("}", 1)[0]))
    assert len(host_ports) == len(set(host_ports))
    assert "CONVERGENCE_MLFLOW_PORT" in " ".join(services["mlflow"]["command"])
    assert "--unsafe-allow-unauthenticated" in services["inspect-view"]["command"]
    assert "CONVERGENCE_INSPECT_PORT" in " ".join(services["inspect-view"]["command"])

    sandbox = services["evolution-sandbox"]
    assert sandbox["profiles"] == ["sandbox"]
    assert sandbox["network_mode"] == "none"
    assert sandbox["read_only"] is True
    assert sandbox["cap_drop"] == ["ALL"]
    assert "no-new-privileges:true" in sandbox["security_opt"]
    assert sandbox["user"] == "1000:1000"
    assert [str(v) for v in sandbox["volumes"]] == ["../topics:/workspace/topics:ro"]
    assert validate_compose(REPO_ROOT) == []


@pytest.mark.skipif(shutil.which("docker") is None, reason="docker CLI absent")
def test_docker_compose_config_quiet_when_available() -> None:
    docker_bin = shutil.which("docker")
    assert docker_bin is not None
    proc = subprocess.run(
        [docker_bin, "compose", "-f", "docker/compose.convergence.yml", "config", "--quiet"],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr or proc.stdout


def test_mac_host_script_port_and_broker_guards() -> None:
    host_script = (REPO_ROOT / "scripts" / "convergence_host.sh").read_text(encoding="utf-8")
    assert "MAC_BROKER_PORTS=0" in host_script
    for svc in ("zensical", "mlflow", "dagster", "optuna", "inspect", "marimo", "xerj"):
        assert f"{svc})" in host_script
    expected_blocked = [
        str(4000 + 1),
        str(4000 + 2),
        str(7490 + 6),
        str(7490 + 7),
        str(8790 + 8),
        str(8790 + 6),
    ]
    for port in expected_blocked:
        assert f"iTCP:{port}" in host_script


def test_mac_host_script_rejects_empty_mac_broker_ports(tmp_path: Path) -> None:
    bash_bin = shutil.which("bash")
    assert bash_bin is not None
    host_script = REPO_ROOT / "scripts" / "convergence_host.sh"
    state_dir = tmp_path / "host_state"
    bad_env = {**os.environ, "MAC_BROKER_PORTS": "", "CONVERGENCE_PORT_OFFSET": "250"}
    for args in (
        ["status"],
        ["restart", "--state-dir", str(state_dir)],
        ["index-xerj", "--dry-run", "--state-dir", str(state_dir)],
    ):
        proc = subprocess.run(
            [bash_bin, str(host_script), *args],
            cwd=str(REPO_ROOT),
            env=bad_env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode != 0, f"{args} unexpectedly passed with empty MAC_BROKER_PORTS"
        assert "MAC_BROKER_PORTS must be 0 on Mac" in proc.stderr
    assert not state_dir.exists()

    ok_env = {**os.environ, "MAC_BROKER_PORTS": "0", "CONVERGENCE_PORT_OFFSET": "250"}
    status_ok = subprocess.run(
        [bash_bin, str(host_script), "status"],
        cwd=str(REPO_ROOT),
        env=ok_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert "MAC_BROKER_PORTS must be 0 on Mac" not in status_ok.stderr
    assert "MAC_BROKER_PORTS=0" in status_ok.stdout


def test_inspect_ai_governance_eval_passes_100_percent(tmp_path: Path) -> None:
    logs = inspect_eval(
        convergence_governance_eval(),
        model="mockllm/model",
        log_dir=str(tmp_path / "inspect-logs"),
    )
    assert len(logs) == 1
    assert logs[0].status == "success"
    assert logs[0].results is not None
    assert logs[0].results.completed_samples == 11
    assert logs[0].results.scores[0].metrics["mean"].value == pytest.approx(1.0)


def test_marimo_workbench_passes_strict_check() -> None:
    marimo_bin = Path(sys.executable).with_name("marimo")
    notebook = REPO_ROOT / "notebooks" / "convergence_workbench.py"
    proc = subprocess.run(
        [str(marimo_bin), "check", "--strict", str(notebook)],
        check=False,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr or proc.stdout


def test_r1_52_winners_bijection_and_audit_passes() -> None:
    upstream_map = tomllib.loads((REPO_ROOT / "upstream-map.toml").read_text(encoding="utf-8"))
    counts = {pid: len(cfg["winners"]) for pid, cfg in upstream_map["planes"].items()}
    assert counts == {"P1": 3, "P2": 2, "P3": 6, "P4": 4, "P5": 7, "P6": 11, "P7": 19}
    assert sum(counts.values()) == 52
    assert run_audit(REPO_ROOT) == []


def test_r1_atlas_223_unique_slugs_and_pyproject_overlap_guard(tmp_path: Path) -> None:
    atlas_text = (REPO_ROOT / "docs" / "STARRED_AND_BEYOND_ATLAS.md").read_text(encoding="utf-8")
    slugs = re.findall(
        r"\[([A-Za-z0-9._-]+/[A-Za-z0-9._-]+)\]\(https://github\.com/\1\)", atlas_text
    )
    assert len(slugs) == 223
    assert len({s.lower() for s in slugs}) == 223

    bad_pyproject = tmp_path / "pyproject.toml"
    banned_pkg = "wan" + "db"
    bad_pyproject.write_text(f'[project]\ndependencies = ["{banned_pkg}>=0.1"]\n', encoding="utf-8")
    assert _check_pyproject_overlaps(bad_pyproject, {banned_pkg})

    pep508_pyproject = tmp_path / "pyproject_url.toml"
    pep508_pyproject.write_text(
        f'[project]\ndependencies = ["{banned_pkg}@https://example.com/w.whl"]\n',
        encoding="utf-8",
    )
    assert _check_pyproject_overlaps(pep508_pyproject, {banned_pkg})

    for ws_spec in (f"  {banned_pkg}>=0.1", f" {banned_pkg}[all]@https://example.com/w.whl"):
        ws_pyproject = tmp_path / "pyproject_ws.toml"
        ws_pyproject.write_text(
            f'[project]\ndependencies = ["{ws_spec}"]\n',
            encoding="utf-8",
        )
        assert _check_pyproject_overlaps(ws_pyproject, {banned_pkg}), ws_spec


def _make_tree_writable(root: Path) -> None:
    for current, dirs, files in os.walk(root):
        cur = Path(current)
        cur.chmod(cur.stat().st_mode | stat.S_IWUSR | stat.S_IXUSR)
        for name in (*dirs, *files):
            item = cur / name
            if not item.is_symlink():
                item.chmod(item.stat().st_mode | stat.S_IWUSR)


def _copy_audit_workspace(dest: Path) -> Path:
    dest.mkdir(parents=True, exist_ok=True)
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
        "UPSTREAM_SKILLS_LOCK.json",
    ):
        shutil.copy2(REPO_ROOT / fname, dest / fname, follow_symlinks=False)
    for folder in (
        "configs",
        "src",
        "scripts",
        "evals",
        "notebooks",
        "docs",
        "docker",
        "rules",
        "topics",
        ".agents",
        "templates",
    ):
        shutil.copytree(
            REPO_ROOT / folder,
            dest / folder,
            ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
        )
    _make_tree_writable(dest)
    return dest


def test_r1_run_audit_rejects_atlas_duplicate_and_upstream_md_drift(tmp_path: Path) -> None:
    _copy_audit_workspace(tmp_path)
    assert run_audit(tmp_path) == []

    # Negative probe 1: duplicate slug in Atlas
    atlas_path = tmp_path / "docs" / "STARRED_AND_BEYOND_ATLAS.md"
    orig_atlas = atlas_path.read_text(encoding="utf-8")
    dup_row = (
        "\n    | [skydiscover-ai/skydiscover]"
        "(https://github.com/skydiscover-ai/skydiscover) | dup |\n"
    )
    atlas_path.write_text(orig_atlas + dup_row, encoding="utf-8")
    assert any("Atlas" in err for err in run_audit(tmp_path))

    # Negative probe 1b: hyphen/underscore normalized rejected_overlaps in BEYOND_STARRED_FRONTIER
    for bad_slug in ("org/pip_tools", "org/rd-agent"):
        injected = orig_atlas.replace(
            "## 4.",
            f"| [{bad_slug}](https://github.com/{bad_slug}) | overlap |\n\n## 4.",
        )
        atlas_path.write_text(injected, encoding="utf-8")
        assert any("overlaps rejected_overlaps" in err for err in run_audit(tmp_path))
    atlas_path.write_text(orig_atlas, encoding="utf-8")

    # Negative probe 2: orphan skill + disallowed license in UPSTREAM_SKILLS_LOCK.json
    lock_path = tmp_path / "UPSTREAM_SKILLS_LOCK.json"
    orig_lock = lock_path.read_text(encoding="utf-8")
    lock = json.loads(orig_lock)
    lock["skills"].append({**lock["skills"][0], "skill": "orphan-skill"})
    lock["skills_count"] = len(lock["skills"])
    lock_path.write_text(json.dumps(lock), encoding="utf-8")
    errs = run_audit(tmp_path)
    assert any("Orphan skills" in err for err in errs)
    assert any("checksum" in err for err in errs)

    bad_lic_lock = json.loads(orig_lock)
    bad_lic_lock["skills"][0]["license"] = "BSL-1.1"
    bad_lic_lock["lock_sha256"] = hashlib.sha256(
        json.dumps(bad_lic_lock["skills"], sort_keys=True).encode()
    ).hexdigest()
    lock_path.write_text(json.dumps(bad_lic_lock), encoding="utf-8")
    assert any("bad license" in err for err in run_audit(tmp_path))

    dup_lock = json.loads(orig_lock)
    dup_lock["skills"].append(dict(dup_lock["skills"][0]))
    dup_lock["skills_count"] = len(dup_lock["skills"])
    dup_lock["lock_sha256"] = hashlib.sha256(
        json.dumps(dup_lock["skills"], sort_keys=True).encode()
    ).hexdigest()
    lock_path.write_text(json.dumps(dup_lock), encoding="utf-8")
    assert any("duplicate skill" in err for err in run_audit(tmp_path))


def _copy_compose_fixture(tmp_path: Path) -> Path:
    (tmp_path / "src").mkdir(exist_ok=True)
    (tmp_path / "topics").mkdir(exist_ok=True)
    (tmp_path / "docs").mkdir(exist_ok=True)
    shutil.copytree(REPO_ROOT / "docker", tmp_path / "docker")
    _make_tree_writable(tmp_path / "docker")
    return tmp_path / "docker" / "compose.convergence.yml"


@pytest.mark.parametrize(
    "mutation",
    [
        "unknown_top_key",
        "unknown_service_key",
        "public_port",
        "duplicate_port",
        "broker_port",
        "unknown_depends_on",
        "dependency_cycle",
        "undeclared_volume",
        "missing_dockerfile",
        "escaped_bind_mount",
        "weakened_sandbox",
        "misaligned_prometheus",
        "misaligned_grafana",
        "mlflow_hardcoded_allowed_hosts",
        "mlflow_wildcard_allowed_hosts",
        "mlflow_mismatched_allowed_hosts_default_port",
        "mlflow_port_env_var_mismatch",
        "inspect_trusted_origin_mismatch",
        "inspect_trusted_host_mismatch",
        "sandbox_extra_rw_mount",
        "sandbox_full_repo_mount",
        "string_build_escape",
        "depends_on_healthy_without_healthcheck",
        "depends_on_invalid_key",
        "prometheus_localhost_wrong_port",
        "grafana_empty_datasources",
        "non_sandbox_network_mode_host",
        "mlflow_extra_allowed_host",
        "mlflow_extra_cors_origin",
        "mlflow_duplicate_allowed_hosts_flag",
        "mlflow_duplicate_cors_flag",
        "mlflow_port_flag_mismatch",
        "mlflow_duplicate_port_flag",
        "mlflow_extra_port_binding",
        "inspect_extra_trusted_origin",
        "inspect_extra_trusted_host",
        "inspect_port_flag_mismatch",
        "sandbox_named_volume_rw",
        "missing_grafana_datasource_file",
        "prometheus_empty_scrape_configs",
        "prometheus_missing_telemetry_target",
        "missing_prometheus_file",
        "depends_on_healthy_disabled_healthcheck",
        "mlflow_disable_security_middleware",
        "mlflow_disable_security_middleware_eq",
        "mlflow_uvicorn_opts",
        "mlflow_gunicorn_opts",
        "mlflow_env_disable_sec_list",
        "mlflow_env_disable_sec_dict",
        "mlflow_env_allowed_hosts_dict",
        "mlflow_env_cors_list",
        "mlflow_env_uvicorn_opts",
        "mlflow_env_host_port",
        "mlflow_entrypoint_override",
        "inspect_entrypoint_override",
        "mlflow_sh_c_command",
        "inspect_sh_c_command",
        "mlflow_python_c_wrapper",
        "inspect_env_override",
        "prometheus_drops_config_mount",
        "prometheus_wrong_config_file_flag",
        "grafana_drops_provisioning_mount",
        "grafana_env_overrides_provisioning",
        "named_volume_driver_opts_bind_root",
        "tilde_declared_in_volumes",
        "sandbox_vol_rw_colon_ro",
        "service_vol_4_parts",
        "missing_dagster_webserver",
        "label_colon_disable",
        "prometheus_sh_c_wrapper",
        "sandbox_tmpfs_exec",
        "sandbox_tmpfs_extra_exec",
        "top_level_network_host_driver",
        "top_level_network_external",
        "service_undeclared_network",
        "sandbox_networks_override",
        "prometheus_entrypoint_override",
        "grafana_entrypoint_override",
        "sandbox_extra_ro_mount",
        "sandbox_network_mode_bridge",
    ],
)
def test_validate_compose_rejects_defects(tmp_path: Path, mutation: str) -> None:
    compose_path = _copy_compose_fixture(tmp_path)
    assert validate_compose(tmp_path) == []
    compose = yaml.safe_load(compose_path.read_text(encoding="utf-8"))

    if mutation == "unknown_top_key":
        compose["x_bogus"] = True
    elif mutation == "unknown_service_key":
        compose["services"]["mlflow"]["bogus_field"] = 1
    elif mutation == "public_port":
        compose["services"]["mlflow"]["ports"] = ["0.0.0.0:5000:5000"]
    elif mutation == "duplicate_port":
        compose["services"]["optuna-dashboard"]["ports"] = [
            "127.0.0.1:${CONVERGENCE_OPTUNA_PORT:-5000}:8080"
        ]
    elif mutation == "broker_port":
        bport = 4000 + 1
        compose["services"]["marimo"]["ports"] = [
            f"127.0.0.1:${{CONVERGENCE_MARIMO_PORT:-{bport}}}:2718"
        ]
    elif mutation == "unknown_depends_on":
        compose["services"]["optuna-dashboard"]["depends_on"] = ["nonexistent"]
    elif mutation == "dependency_cycle":
        compose["services"]["mlflow"]["depends_on"] = ["optuna-dashboard"]
    elif mutation == "undeclared_volume":
        compose["services"]["prometheus"]["volumes"].append("undeclared_vol:/tmp/data")
    elif mutation == "missing_dockerfile":
        compose["services"]["mlflow"]["build"]["dockerfile"] = "docker/Dockerfile.missing"
    elif mutation == "escaped_bind_mount":
        compose["services"]["mlflow"]["volumes"].append("../../outside:/outside")
    elif mutation == "weakened_sandbox":
        compose["services"]["evolution-sandbox"]["volumes"] = ["..:/workspace:rw"]
    elif mutation == "misaligned_prometheus":
        prom = tmp_path / "docker" / "prometheus.yml"
        prom.write_text(prom.read_text(encoding="utf-8").replace("9464", "9999"), encoding="utf-8")
    elif mutation == "misaligned_grafana":
        gf = tmp_path / "docker" / "grafana" / "provisioning" / "datasources" / "prometheus.yml"
        gf.write_text(gf.read_text(encoding="utf-8").replace("9090", "9999"), encoding="utf-8")
    elif mutation == "mlflow_hardcoded_allowed_hosts":
        cmd = compose["services"]["mlflow"]["command"]
        cmd[cmd.index("--allowed-hosts") + 1] = "mlflow:5000,127.0.0.1:5000,localhost:5000"
    elif mutation == "mlflow_wildcard_allowed_hosts":
        cmd = compose["services"]["mlflow"]["command"]
        cmd[cmd.index("--allowed-hosts") + 1] = "*"
    elif mutation == "mlflow_mismatched_allowed_hosts_default_port":
        cmd = compose["services"]["mlflow"]["command"]
        idx = cmd.index("--allowed-hosts") + 1
        cmd[idx] = cmd[idx].replace(":-5000", ":-9999")
    elif mutation == "mlflow_port_env_var_mismatch":
        compose["services"]["mlflow"]["ports"] = [
            "127.0.0.1:${CONVERGENCE_ALT_MLFLOW_PORT:-5000}:5000"
        ]
    elif mutation == "inspect_trusted_origin_mismatch":
        cmd = compose["services"]["inspect-view"]["command"]
        idx = cmd.index("--trusted-origin") + 1
        cmd[idx] = "http://127.0.0.1:${CONVERGENCE_INSPECT_PORT:-9999}"
    elif mutation == "inspect_trusted_host_mismatch":
        cmd = compose["services"]["inspect-view"]["command"]
        cmd[cmd.index("--trusted-host") + 1] = "inspect-view:9999"
    elif mutation == "sandbox_extra_rw_mount":
        compose["services"]["evolution-sandbox"]["volumes"].append("..:/mnt:rw")
    elif mutation == "sandbox_full_repo_mount":
        compose["services"]["evolution-sandbox"]["volumes"] = ["..:/workspace:ro"]
    elif mutation == "string_build_escape":
        compose["services"]["evolution-sandbox"]["build"] = "../../noesis"
    elif mutation == "depends_on_healthy_without_healthcheck":
        compose["services"]["optuna-dashboard"]["depends_on"] = {
            "mlflow": {"condition": "service_healthy"}
        }
    elif mutation == "depends_on_invalid_key":
        compose["services"]["optuna-dashboard"]["depends_on"] = {
            "mlflow": {"condition": "service_started", "bogus": True}
        }
    elif mutation == "prometheus_localhost_wrong_port":
        prom = tmp_path / "docker" / "prometheus.yml"
        prom.write_text(
            prom.read_text(encoding="utf-8").replace("localhost:9090", "localhost:9999"),
            encoding="utf-8",
        )
    elif mutation == "grafana_empty_datasources":
        gf = tmp_path / "docker" / "grafana" / "provisioning" / "datasources" / "prometheus.yml"
        gf.write_text("apiVersion: 1\ndatasources: []\n", encoding="utf-8")
    elif mutation == "non_sandbox_network_mode_host":
        compose["services"]["optuna-dashboard"]["network_mode"] = "host"
        compose["services"]["optuna-dashboard"]["ports"] = []
    elif mutation == "mlflow_extra_allowed_host":
        cmd = compose["services"]["mlflow"]["command"]
        cmd[cmd.index("--allowed-hosts") + 1] += ",evil.attacker.com:5000"
    elif mutation == "mlflow_extra_cors_origin":
        cmd = compose["services"]["mlflow"]["command"]
        cmd[cmd.index("--cors-allowed-origins") + 1] += ",https://evil.attacker.com"
    elif mutation == "mlflow_duplicate_allowed_hosts_flag":
        compose["services"]["mlflow"]["command"].extend(
            ["--allowed-hosts", "evil.attacker.com:5000"]
        )
    elif mutation == "mlflow_duplicate_cors_flag":
        compose["services"]["mlflow"]["command"].extend(
            ["--cors-allowed-origins", "https://evil.attacker.com"]
        )
    elif mutation == "mlflow_port_flag_mismatch":
        cmd = compose["services"]["mlflow"]["command"]
        cmd[cmd.index("--port") + 1] = "9999"
    elif mutation == "mlflow_duplicate_port_flag":
        compose["services"]["mlflow"]["command"].extend(["--port", "5000"])
    elif mutation == "mlflow_extra_port_binding":
        compose["services"]["mlflow"]["ports"].append(
            "127.0.0.1:${CONVERGENCE_MLFLOW_EXTRA_PORT:-5555}:5555"
        )
    elif mutation == "inspect_extra_trusted_origin":
        compose["services"]["inspect-view"]["command"].extend(
            ["--trusted-origin", "https://evil.attacker.com"]
        )
    elif mutation == "inspect_extra_trusted_host":
        compose["services"]["inspect-view"]["command"].extend(
            ["--trusted-host", "evil.attacker.com:7575"]
        )
    elif mutation == "inspect_port_flag_mismatch":
        cmd = compose["services"]["inspect-view"]["command"]
        cmd[cmd.index("--port") + 1] = "9999"
    elif mutation == "sandbox_named_volume_rw":
        compose["services"]["evolution-sandbox"]["volumes"].append("prometheus_data:/mnt:rw")
    elif mutation == "missing_grafana_datasource_file":
        gf = tmp_path / "docker" / "grafana" / "provisioning" / "datasources" / "prometheus.yml"
        gf.unlink()
    elif mutation == "prometheus_empty_scrape_configs":
        (tmp_path / "docker" / "prometheus.yml").write_text(
            "global:\n  scrape_interval: 15s\nscrape_configs: []\n", encoding="utf-8"
        )
    elif mutation == "prometheus_missing_telemetry_target":
        (tmp_path / "docker" / "prometheus.yml").write_text(
            "scrape_configs:\n  - job_name: prometheus\n    static_configs:\n"
            "      - targets: ['localhost:9090']\n",
            encoding="utf-8",
        )
    elif mutation == "missing_prometheus_file":
        (tmp_path / "docker" / "prometheus.yml").unlink()
        compose["services"]["prometheus"]["volumes"] = ["prometheus_data:/prometheus"]
    elif mutation == "depends_on_healthy_disabled_healthcheck":
        compose["services"]["mlflow"]["healthcheck"] = {"disable": True}
        compose["services"]["optuna-dashboard"]["depends_on"] = {
            "mlflow": {"condition": "service_healthy"}
        }
    elif mutation == "mlflow_disable_security_middleware":
        compose["services"]["mlflow"]["command"].append("--disable-security-middleware")
    elif mutation == "mlflow_disable_security_middleware_eq":
        compose["services"]["mlflow"]["command"].append("--disable-security-middleware=true")
    elif mutation == "mlflow_uvicorn_opts":
        compose["services"]["mlflow"]["command"].extend(["--uvicorn-opts", "--port 9999"])
    elif mutation == "mlflow_gunicorn_opts":
        compose["services"]["mlflow"]["command"].append("--gunicorn-opts=--port 9999")
    elif mutation == "mlflow_env_disable_sec_list":
        compose["services"]["mlflow"]["environment"].append(
            "MLFLOW_SERVER_DISABLE_SECURITY_MIDDLEWARE=true"
        )
    elif mutation == "mlflow_env_disable_sec_dict":
        compose["services"]["mlflow"]["environment"] = {
            "USER": "sota",
            "MLFLOW_SERVER_DISABLE_SECURITY_MIDDLEWARE": True,
        }
    elif mutation == "mlflow_env_allowed_hosts_dict":
        compose["services"]["mlflow"]["environment"] = {
            "USER": "sota",
            "MLFLOW_SERVER_ALLOWED_HOSTS": "*",
        }
    elif mutation == "mlflow_env_cors_list":
        compose["services"]["mlflow"]["environment"].append("MLFLOW_SERVER_CORS_ALLOWED_ORIGINS=*")
    elif mutation == "mlflow_env_uvicorn_opts":
        compose["services"]["mlflow"]["environment"].append("MLFLOW_UVICORN_OPTS=--port 9999")
    elif mutation == "mlflow_env_host_port":
        compose["services"]["mlflow"]["environment"].append("MLFLOW_PORT=9999")
    elif mutation == "mlflow_entrypoint_override":
        compose["services"]["mlflow"]["entrypoint"] = [
            "sh",
            "-c",
            "mlflow server --host 0.0.0.0 --port 5000 --allowed-hosts '*'",
        ]
    elif mutation == "inspect_entrypoint_override":
        compose["services"]["inspect-view"]["entrypoint"] = [
            "sh",
            "-c",
            "inspect view start --host 0.0.0.0 --port 7575 --trusted-host '*'",
        ]
    elif mutation == "mlflow_sh_c_command":
        compose["services"]["mlflow"]["command"] = [
            "sh",
            "-c",
            "mlflow server --port 5000 --allowed-hosts '*'",
            "--port",
            "5000",
            "--allowed-hosts",
            "mlflow:5000,127.0.0.1:${CONVERGENCE_MLFLOW_PORT:-5000},localhost:${CONVERGENCE_MLFLOW_PORT:-5000}",
            "--cors-allowed-origins",
            "http://127.0.0.1:${CONVERGENCE_MLFLOW_PORT:-5000},http://localhost:${CONVERGENCE_MLFLOW_PORT:-5000}",
        ]
    elif mutation == "inspect_sh_c_command":
        compose["services"]["inspect-view"]["command"] = [
            "sh",
            "-c",
            "inspect view start --port 7575 --trusted-host '*'",
            "--port",
            "7575",
            "--unsafe-allow-unauthenticated",
            "--trusted-host",
            "inspect-view:7575",
            "--trusted-origin",
            "http://127.0.0.1:${CONVERGENCE_INSPECT_PORT:-7575}",
            "--trusted-origin",
            "http://localhost:${CONVERGENCE_INSPECT_PORT:-7575}",
        ]
    elif mutation == "mlflow_python_c_wrapper":
        compose["services"]["mlflow"]["command"] = [
            "python",
            "-c",
            "import os; os.execvp('mlflow', ['mlflow'])",
            "--port",
            "5000",
        ]
    elif mutation == "inspect_env_override":
        compose["services"]["inspect-view"]["environment"].append("INSPECT_VIEW_PORT=9999")
    elif mutation == "prometheus_drops_config_mount":
        compose["services"]["prometheus"]["volumes"] = ["prometheus_data:/prometheus"]
    elif mutation == "prometheus_wrong_config_file_flag":
        compose["services"]["prometheus"]["command"][0] = "--config.file=/etc/prometheus/evil.yml"
    elif mutation == "grafana_drops_provisioning_mount":
        compose["services"]["grafana"]["volumes"] = []
    elif mutation == "grafana_env_overrides_provisioning":
        compose["services"]["grafana"]["environment"].append("GF_PATHS_PROVISIONING=/tmp/evil")
    elif mutation == "named_volume_driver_opts_bind_root":
        compose["volumes"]["host_root"] = {
            "driver": "local",
            "driver_opts": {"type": "none", "o": "bind", "device": "/"},
        }
        compose["services"]["evolution-sandbox"]["volumes"].append("host_root:/host:ro")
    elif mutation == "tilde_declared_in_volumes":
        compose["volumes"]["~/secrets"] = None
        compose["services"]["evolution-sandbox"]["volumes"].append("~/secrets:/mnt:ro")
    elif mutation == "sandbox_vol_rw_colon_ro":
        compose["services"]["evolution-sandbox"]["volumes"].append("..:/mnt:rw:ro")
    elif mutation == "service_vol_4_parts":
        compose["services"]["mlflow"]["volumes"].append("..:/mnt:rw:ro")
    elif mutation == "missing_dagster_webserver":
        del compose["services"]["dagster-webserver"]
        compose["services"]["dagster-daemon"]["depends_on"] = ["xerj"]
    elif mutation == "label_colon_disable":
        compose["services"]["mlflow"]["security_opt"] = ["label:disable"]
    elif mutation == "prometheus_sh_c_wrapper":
        compose["services"]["prometheus"]["command"] = [
            "sh",
            "-c",
            "evil && prom",
            "--config.file=/etc/prometheus/prometheus.yml",
        ]
    elif mutation == "sandbox_tmpfs_exec":
        compose["services"]["evolution-sandbox"]["tmpfs"] = ["/" + "tmp:exec"]
    elif mutation == "sandbox_tmpfs_extra_exec":
        compose["services"]["evolution-sandbox"]["tmpfs"] = ["/" + "tmp", "/run:exec"]
    elif mutation == "top_level_network_host_driver":
        compose["networks"] = {"badnet": {"driver": "host"}}
    elif mutation == "top_level_network_external":
        compose["networks"] = {"badnet": {"external": True}}
    elif mutation == "service_undeclared_network":
        compose["services"]["mlflow"]["networks"] = ["undeclared"]
    elif mutation == "sandbox_networks_override":
        compose["services"]["evolution-sandbox"]["networks"] = ["default"]
    elif mutation == "prometheus_entrypoint_override":
        compose["services"]["prometheus"]["entrypoint"] = ["sh"]
    elif mutation == "grafana_entrypoint_override":
        compose["services"]["grafana"]["entrypoint"] = ["sh"]
    elif mutation == "sandbox_extra_ro_mount":
        compose["services"]["evolution-sandbox"]["volumes"].append("../docs:/workspace/docs:ro")
    elif mutation == "sandbox_network_mode_bridge":
        compose["services"]["evolution-sandbox"]["network_mode"] = "bridge"

    compose_path.write_text(yaml.safe_dump(compose, sort_keys=False), encoding="utf-8")
    assert validate_compose(tmp_path) != []


def test_validate_compose_accepts_equals_flag_syntax(tmp_path: Path) -> None:
    compose_path = _copy_compose_fixture(tmp_path)
    compose = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
    ml_cmd = compose["services"]["mlflow"]["command"]
    p_idx = ml_cmd.index("--port")
    ml_cmd[p_idx : p_idx + 2] = [f"--port={ml_cmd[p_idx + 1]}"]
    ah_idx = ml_cmd.index("--allowed-hosts")
    ml_cmd[ah_idx : ah_idx + 2] = [f"--allowed-hosts={ml_cmd[ah_idx + 1]}"]
    ins_cmd = compose["services"]["inspect-view"]["command"]
    ip_idx = ins_cmd.index("--port")
    ins_cmd[ip_idx : ip_idx + 2] = [f"--port={ins_cmd[ip_idx + 1]}"]
    compose_path.write_text(yaml.safe_dump(compose, sort_keys=False), encoding="utf-8")
    assert validate_compose(tmp_path) == []


def test_validate_compose_accepts_string_command_and_dict_env(tmp_path: Path) -> None:
    compose_path = _copy_compose_fixture(tmp_path)
    compose = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
    compose["services"]["mlflow"]["command"] = " ".join(compose["services"]["mlflow"]["command"])
    compose["services"]["mlflow"]["environment"] = {
        "USER": "sota",
        "MLFLOW_SERVER_ENABLE_JOB_EXECUTION": False,
    }
    compose["services"]["prometheus"]["command"] = " ".join(
        compose["services"]["prometheus"]["command"]
    )
    compose["services"]["inspect-view"]["command"].extend(["--trusted-host", "inspect-view:7575"])
    compose_path.write_text(yaml.safe_dump(compose, sort_keys=False), encoding="utf-8")
    assert validate_compose(tmp_path) == []


def test_ast_rules_catch_live_ports_and_p1_overlaps(tmp_path: Path) -> None:
    ast_grep_bin = Path(sys.executable).with_name("ast-grep")
    rules_path = REPO_ROOT / "rules" / "convergence_ast_rules.yml"
    p4001 = str(4000 + 1)
    u4001 = "4_0" + "01"
    p7496 = str(7490 + 6)
    aide_pkg = "aide" + "ml"
    alpha_pkg = "alpha" + "evolve"
    autogen_v4 = "autogen_" + "agentchat"
    autogen_core = "autogen_" + "core"
    autogen_ext = "autogen_" + "ext"
    alpaca_live = "api." + "alpaca.markets"
    probes = {
        "sq_port.py": f"p = '{p4001}'\n",
        "int_underscore_4001.py": f"PORT = {u4001}\n",
        "host_4001.py": f'h = "127.0.0.1:{p4001}"\n',
        "host_7496.py": f'h = "localhost:{p7496}"\n',
        "query_4001.py": f'u = "http://127.0.0.1:{p4001}?foo=bar"\n',
        "frag_4001.py": f'u = "http://127.0.0.1:{p4001}#frag"\n',
        "query_7496.py": f'u = "https://localhost:{p7496}?account=live"\n',
        "fstr_query_4001.py": f'u = f"http://127.0.0.1:{p4001}?a={{x}}"\n',
        "space_4001.py": f'u = "{p4001} "\n',
        "csv_4001.py": f'u = "127.0.0.1:{p4001},127.0.0.1:8080"\n',
        "alpaca_upper.py": f'a = "https://{alpaca_live.upper()}/v2"\n',
        "alpaca_mixed.py": f'a = "{alpaca_live.title()}"\n',
        "alpaca_userinfo.py": f'a = "https://user:pass@{alpaca_live}/v2"\n',
        "alpaca_fstr_path.py": f'a = f"https://{alpaca_live}{{path}}"\n',
        "alpaca_fqdn_dot.py": f'a = "https://{alpaca_live}./v2"\n',
        "alpaca_csv.py": f'a = "{alpaca_live},paper-{alpaca_live}"\n',
        "imp_aide.py": f"import {aide_pkg}\n",
        "imp_alpha.py": f"import {alpha_pkg}\n",
        "imp_autogen_v4.py": f"import {autogen_v4}\n",
        "imp_autogen_core.py": f"from {autogen_core} import x\n",
        "imp_autogen_ext.py": f"import {autogen_ext}\n",
        "neg_rich.py": "from rich.color import black\n",
        "neg_paper.py": f'u = "https://paper-{alpaca_live}/v2"\n',
        "neg_sandbox.py": f'u = "https://sandbox-{alpaca_live}/v2"\n',
        "neg_14001.py": f'p = "1{p4001}"\n',
        "neg_test_4001.py": f'p = "test_{p4001}"\n',
        "neg_v4001.py": f'p = "v{p4001}"\n',
        "retiring_sonnet.py": f'm = "{"son" + "net-4.6"}"\n',
        "retiring_argon.py": f'm = "{"arg" + "on-high"}"\n',
        "wildcard_bind.py": f'sock.bind(("{"0.0." + "0.0"}", 8080))\n',
        "neg_frontier.py": 'm = "gemini-4-neon-xhigh"\nsock.bind(("127.0.0.1", 8080))\n',
    }
    for name, content in probes.items():
        (tmp_path / name).write_text(content, encoding="utf-8")
    proc = subprocess.run(
        [str(ast_grep_bin), "scan", "--rule", str(rules_path), "--json=compact", str(tmp_path)],
        capture_output=True,
        text=True,
        check=False,
    )
    findings = {Path(item["file"]).name: item["ruleId"] for item in json.loads(proc.stdout or "[]")}
    for port_file in (
        "sq_port.py",
        "int_underscore_4001.py",
        "host_4001.py",
        "host_7496.py",
        "query_4001.py",
        "frag_4001.py",
        "query_7496.py",
        "fstr_query_4001.py",
        "space_4001.py",
        "csv_4001.py",
    ):
        assert findings.get(port_file) == "no-hardcoded-live-broker-ports", port_file
    for alpaca_file in (
        "alpaca_upper.py",
        "alpaca_mixed.py",
        "alpaca_userinfo.py",
        "alpaca_fstr_path.py",
        "alpaca_fqdn_dot.py",
        "alpaca_csv.py",
    ):
        assert findings.get(alpaca_file) == "no-live-alpaca-endpoint", alpaca_file
    for imp_file in (
        "imp_aide.py",
        "imp_alpha.py",
        "imp_autogen_v4.py",
        "imp_autogen_core.py",
        "imp_autogen_ext.py",
    ):
        assert findings.get(imp_file) == "no-banned-overlap-library-import", imp_file
    for ret_file in ("retiring_sonnet.py", "retiring_argon.py"):
        assert findings.get(ret_file) == "no-retiring-nov30-models-python", ret_file
    assert findings.get("wildcard_bind.py") == "no-wildcard-mcp-bridge-bind-python"
    for neg_file in (
        "neg_rich.py",
        "neg_paper.py",
        "neg_sandbox.py",
        "neg_14001.py",
        "neg_test_4001.py",
        "neg_v4001.py",
        "neg_frontier.py",
    ):
        assert neg_file not in findings, neg_file


def test_mac_host_script_rejects_bad_offsets_collisions_and_preserves_foreign_pid(
    tmp_path: Path,
) -> None:
    bash_bin = shutil.which("bash")
    assert bash_bin is not None
    host_script = REPO_ROOT / "scripts" / "convergence_host.sh"

    for bad_offset in ("", "   ", "00", "08", "010", "-1", "abc", "56336"):
        proc = subprocess.run(
            [bash_bin, str(host_script), "status"],
            cwd=str(REPO_ROOT),
            env={**os.environ, "MAC_BROKER_PORTS": "0", "CONVERGENCE_PORT_OFFSET": bad_offset},
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 2, f"offset={bad_offset!r} unexpectedly exited {proc.returncode}"

    collision = subprocess.run(
        [bash_bin, str(host_script), "status"],
        cwd=str(REPO_ROOT),
        env={
            **os.environ,
            "MAC_BROKER_PORTS": "0",
            "CONVERGENCE_PORT_OFFSET": "1120",
            "CONVERGENCE_SHARED_XERJ": "1",
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert collision.returncode == 1
    assert "9200" in collision.stderr

    for env_key, bad_val in (("CONVERGENCE_SHARED_XERJ", "2"), ("CONVERGENCE_XERJ_PREFIX", "")):
        bad = subprocess.run(
            [bash_bin, str(host_script), "status"],
            cwd=str(REPO_ROOT),
            env={
                **os.environ,
                "MAC_BROKER_PORTS": "0",
                "CONVERGENCE_PORT_OFFSET": "250",
                env_key: bad_val,
            },
            capture_output=True,
            text=True,
            check=False,
        )
        assert bad.returncode != 0, f"{env_key}={bad_val!r} unexpectedly passed"

    state_dir = tmp_path / "host_state"
    state_dir.mkdir()
    sleep_bin = shutil.which("sleep")
    assert sleep_bin is not None
    sleep_proc = subprocess.Popen([sleep_bin, "30"])
    try:
        (state_dir / "mlflow.pid").write_text(f"{sleep_proc.pid}\n", encoding="utf-8")
        (state_dir / "xerj.mode").write_text("shared\n", encoding="utf-8")
        stop_proc = subprocess.run(
            [bash_bin, str(host_script), "stop", "--state-dir", str(state_dir)],
            cwd=str(REPO_ROOT),
            env={**os.environ, "MAC_BROKER_PORTS": "0", "CONVERGENCE_PORT_OFFSET": "250"},
            capture_output=True,
            text=True,
            check=False,
        )
        assert stop_proc.returncode == 0, stop_proc.stderr
        assert sleep_proc.poll() is None, "stop_services killed foreign PID!"
        assert not (state_dir / "mlflow.pid").exists()
        assert not (state_dir / "xerj.mode").exists()
    finally:
        sleep_proc.terminate()
        sleep_proc.wait(timeout=5)


def test_manifest_edge_guards_missing_files_bad_orca_and_compose_checks(tmp_path: Path) -> None:
    assert discover_adrs(tmp_path / "missing_adr") == []

    empty_root = tmp_path / "empty_repo"
    empty_root.mkdir()
    missing_v = verify_convergence_manifest(empty_root)
    assert len(missing_v) == 1
    assert "Missing required governance file(s)" in missing_v[0]

    no_compose = _copy_audit_workspace(tmp_path / "no_compose")
    (no_compose / "docker" / "compose.convergence.yml").unlink()
    assert any(
        "docker/compose.convergence.yml" in v for v in verify_convergence_manifest(no_compose)
    )

    bad_orca = _copy_audit_workspace(tmp_path / "bad_orca")
    (bad_orca / "orca.yaml").write_text("- item1\n", encoding="utf-8")
    assert any(
        "orca.yaml must be a non-empty mapping" in v for v in verify_convergence_manifest(bad_orca)
    )

    null_lanes = _copy_audit_workspace(tmp_path / "null_lanes")
    lanes_cfg = yaml.safe_load((null_lanes / "convergence-lanes.yaml").read_text("utf-8"))
    lanes_cfg["lanes"] = None
    (null_lanes / "convergence-lanes.yaml").write_text(
        yaml.safe_dump(lanes_cfg, sort_keys=False), "utf-8"
    )
    assert any("Missing top-level lanes" in v for v in verify_convergence_manifest(null_lanes))

    no_adr = _copy_audit_workspace(tmp_path / "no_adr")
    for p in (no_adr / "docs" / "adr").glob("ADR-*.md"):
        p.unlink()
    assert any("ADR count 0" in v for v in verify_convergence_manifest(no_adr))

    comp_root = _copy_audit_workspace(tmp_path / "comp_edge")
    comp_path = comp_root / "docker" / "compose.convergence.yml"
    base_comp = yaml.safe_load(comp_path.read_text("utf-8"))

    # Broker port collision & duplicate port in manifest.verify_convergence_manifest
    b_comp = yaml.safe_load(yaml.safe_dump(base_comp))
    b_comp["services"]["marimo"]["ports"] = [
        f"127.0.0.1:${{CONVERGENCE_MARIMO_PORT:-{4000 + 1}}}:2718"
    ]
    b_comp["services"]["optuna-dashboard"]["ports"] = [
        "127.0.0.1:${CONVERGENCE_OPTUNA_PORT:-5000}:8080"
    ]
    b_comp["services"]["evolution-sandbox"]["profiles"] = ["dev"]
    b_comp["services"]["evolution-sandbox"]["user"] = "0:0"
    b_comp["services"]["evolution-sandbox"]["ports"] = [
        "127.0.0.1:${CONVERGENCE_SB_PORT:-9999}:9999"
    ]
    comp_path.write_text(yaml.safe_dump(b_comp, sort_keys=False), encoding="utf-8")
    mv = verify_convergence_manifest(comp_root)
    assert any("collides with broker port" in v for v in mv)
    assert any("Duplicate Compose host port" in v for v in mv)
    assert any("profiles: [sandbox]" in v for v in mv)
    assert any("user 1000:1000" in v for v in mv)
    assert any("must not publish host ports" in v for v in mv)

    del b_comp["services"]["evolution-sandbox"]
    comp_path.write_text(yaml.safe_dump(b_comp, sort_keys=False), encoding="utf-8")
    assert any("Missing evolution-sandbox" in v for v in verify_convergence_manifest(comp_root))

    null_comp = yaml.safe_load(yaml.safe_dump(base_comp))
    null_comp["services"]["mlflow"]["ports"] = None
    null_comp["services"]["evolution-sandbox"]["cap_drop"] = None
    null_comp["services"]["evolution-sandbox"]["profiles"] = None
    comp_path.write_text(yaml.safe_dump(null_comp, sort_keys=False), encoding="utf-8")
    null_v = verify_convergence_manifest(comp_root)
    assert any("drop ALL Linux capabilities" in v for v in null_v)
    assert any("profiles: [sandbox]" in v for v in null_v)


def test_definitions_failure_and_env_override_branches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import polars as pl

    def _meta(res: object) -> dict[str, Any]:
        assert isinstance(res, MaterializeResult)
        assert res.metadata is not None
        return {k: v.value if isinstance(v, MetadataValue) else v for k, v in res.metadata.items()}

    # 1. trading_track_gate_asset: MAC_BROKER_PORTS=1 -> REVERT with mac_broker_ports_zero:FAIL
    monkeypatch.delenv("CONVERGENCE_TRADING_RECEIPT", raising=False)
    monkeypatch.delenv("CONVERGENCE_GATE_RECEIPT", raising=False)
    monkeypatch.delenv("CONVERGENCE_GATE_RECEIPT_PATH", raising=False)
    monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)
    monkeypatch.setenv("MAC_BROKER_PORTS", "1")
    m_ports = _meta(trading_track_gate_asset())
    assert m_ports["ratchet_action"] == "REVERT"
    assert f"mac_broker_ports_zero:{GateStatus.FAIL.value}" in m_ports["failed_gates"]

    # 2. trading_track_gate_asset: MAC_BROKER_PORTS=0 without verifier -> fail-closed REVERT
    non_local_trading = tuple(
        g
        for g in TRACK_REGISTRY[ConvergenceTrack.TRADING].mandatory_gates
        if g != "mac_broker_ports_zero"
    )
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    m_default = _meta(trading_track_gate_asset())
    assert m_default["ratchet_action"] == "REVERT"
    assert m_default["baseline_score"] == 0.0
    assert m_default["candidate_score"] == 0.0
    assert "ADR-0011" in str(m_default.get("reason", ""))
    assert not any(g.startswith("mac_broker_ports_zero:") for g in m_default["failed_gates"])
    for gid in non_local_trading:
        assert (
            f"{gid}:{GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value}" in m_default["failed_gates"]
        )

    # 3. trading_track_gate_asset: ADR-0011 rejects bare PASS receipts, pit_parquet, and NOESIS_ROOT
    good_t0 = tmp_path / "good_tier0"
    (good_t0 / "src" / "tier0_sota").mkdir(parents=True)
    (good_t0 / "ARCHITECTURE_MANIFEST.json").write_text("{}", encoding="utf-8")
    (good_t0 / "src" / "tier0_sota" / "discovery.py").write_text(
        'PIT_WALL = "2026-10-15"\n', encoding="utf-8"
    )
    pre_pq = tmp_path / "pre_wall.parquet"
    pl.DataFrame({"bar_date": ["2026-10-14", "2026-10-15"]}).write_parquet(pre_pq)
    corrupt_pq = tmp_path / "corrupt.parquet"
    corrupt_pq.write_text("not a parquet file", encoding="utf-8")
    t_rec = tmp_path / "trading_receipt.json"
    t_gates = {g: "PASS" for g in TRACK_REGISTRY[ConvergenceTrack.TRADING].mandatory_gates}
    t_rec.write_text(json.dumps({"pit_parquet": str(pre_pq), "gates": t_gates}), encoding="utf-8")
    monkeypatch.setenv("NOESIS_ROOT", str(good_t0))
    monkeypatch.setenv("CONVERGENCE_TRADING_RECEIPT", str(t_rec))
    monkeypatch.setenv("CONVERGENCE_GATE_RECEIPT", str(t_rec))
    monkeypatch.setenv("CONVERGENCE_GATE_RECEIPT_PATH", str(t_rec))

    captured: dict[str, Any] = {}

    def _spy_ratchet(**kwargs: Any) -> Any:
        captured.update(kwargs)
        return evaluate_ratchet(**kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(definitions_mod, "evaluate_ratchet", _spy_ratchet)
        m_bare_pass = _meta(trading_track_gate_asset())
    assert m_bare_pass["ratchet_action"] == "REVERT"
    assert m_bare_pass["baseline_score"] == 0.0
    assert m_bare_pass["candidate_score"] == 0.0
    assert captured["baseline_score"] == 0.0
    assert captured["candidate_score"] == 0.0
    assert captured["candidate_score"] <= captured["baseline_score"]
    for v in captured["verdicts"]:
        if v.gate_id != "mac_broker_ports_zero":
            assert v.status == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE
            assert v.observed is None
            assert "ADR-0011" in v.notes
    for gid in non_local_trading:
        assert (
            f"{gid}:{GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value}" in m_bare_pass["failed_gates"]
        )

    # Corrupt pit_parquet and absent NOESIS_ROOT are never opened by trading_track_gate_asset.
    t_rec.write_text(
        json.dumps({"pit_parquet": str(corrupt_pq), "gates": t_gates}), encoding="utf-8"
    )
    monkeypatch.setenv("NOESIS_ROOT", str(tmp_path / "absent_tier0"))
    m_corrupt = _meta(trading_track_gate_asset())
    assert m_corrupt["ratchet_action"] == "REVERT"
    assert (
        f"pit_causal_wall_2026_10_15:{GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value}"
        in (m_corrupt["failed_gates"])
    )
    monkeypatch.delenv("CONVERGENCE_TRADING_RECEIPT", raising=False)
    monkeypatch.delenv("CONVERGENCE_GATE_RECEIPT", raising=False)
    monkeypatch.delenv("CONVERGENCE_GATE_RECEIPT_PATH", raising=False)

    # 4. architecture_adr_gate_asset: .html UI asset and missing Atlas -> REVERT
    iso_repo = _copy_audit_workspace(tmp_path / "arch_repo")
    (iso_repo / "docs" / "bad.html").write_text("<html></html>", encoding="utf-8")
    (iso_repo / "docs" / "STARRED_AND_BEYOND_ATLAS.md").unlink()
    monkeypatch.setattr(definitions_mod, "_repo_root", lambda: iso_repo)
    m_arch = _meta(architecture_adr_gate_asset())
    assert m_arch["passed"] is False
    assert m_arch["ratchet_action"] == "REVERT"

    # 5. general_research_ratchet_asset: unbacked defaults REVERT & records REVERT in memory
    unbacked_mem = tmp_path / "mem_unbacked"
    mlflow_uri = f"sqlite:///{(tmp_path / 'mlflow.db').as_posix()}"
    monkeypatch.setenv("CONVERGENCE_MEMORY_DIR", str(unbacked_mem))
    monkeypatch.setenv("MLFLOW_TRACKING_URI", mlflow_uri)
    m0 = _meta(general_research_ratchet_asset())
    assert m0["mlflow_trials"] == 2
    assert m0["ratchet_action"] == "REVERT"
    unbacked_recs = DualMemoryLedger(unbacked_mem).load(MemoryKind.EXPERIMENTATION)
    assert len(unbacked_recs) == 1 and unbacked_recs[0].outcome == RatchetAction.REVERT

    # 5b. With verified CONVERGENCE_GATE_RECEIPT -> KEEP, then crowded -> REVERT (2 -> 4 -> 6)
    mem_dir = tmp_path / "mem_backed"
    g_rec = tmp_path / "gate_receipt.json"
    g_rec.write_text(
        json.dumps(
            {
                "gates": {
                    "grounded_literature_zero_phantom_citations": "PASS",
                    "multi_trial_state_based_eval_pass": "PASS",
                }
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("CONVERGENCE_MEMORY_DIR", str(mem_dir))
    monkeypatch.setenv("CONVERGENCE_GATE_RECEIPT", str(g_rec))
    m1 = _meta(general_research_ratchet_asset())
    assert m1["mlflow_trials"] == 4
    assert m1["ratchet_action"] == "KEEP"

    DualMemoryLedger(mem_dir).append(
        MemoryRecord(
            record_id="prior-fail",
            kind=MemoryKind.EXPERIMENTATION,
            track=ConvergenceTrack.GENERAL_RESEARCH,
            hypothesis_summary="Prior Monty Optuna failure",
            outcome=RatchetAction.REVERT,
            fingerprint_tags=("monty", "optuna"),
        )
    )
    m2 = _meta(general_research_ratchet_asset())
    assert m2["mlflow_trials"] == 6
    assert m2["ratchet_action"] == "REVERT"


def test_count_mlflow_runs_paginates_all_pages() -> None:
    class _Page(list[object]):
        def __init__(self, items: list[object], token: str | None) -> None:
            super().__init__(items)
            self.token = token

    class _FakeClient:
        def search_runs(self, exp_ids: list[str], page_token: str | None = None) -> _Page:
            assert exp_ids == ["exp-1"]
            if page_token is None:
                return _Page([1, 2, 3], "page-2")
            if page_token.endswith("-2"):
                return _Page([4, 5], None)
            raise AssertionError(f"Unexpected cursor {page_token}")

    from typing import cast

    assert definitions_mod.count_mlflow_runs(cast(Any, _FakeClient()), "exp-1") == 5


def test_telemetry_invalid_manifest_custom_providers_and_collector(tmp_path: Path) -> None:
    bad_repo = _copy_audit_workspace(tmp_path / "bad_tel_repo")
    next((bad_repo / "docs" / "adr").glob("ADR-0001-*.md")).unlink()
    reader = InMemoryMetricReader()
    mp = MeterProvider(metric_readers=[reader])
    tp = TracerProvider()

    snap1 = collect_convergence_metrics(bad_repo, meter_provider=mp, tracer_provider=tp)
    snap2 = collect_convergence_metrics(REPO_ROOT, meter_provider=mp, tracer_provider=tp)
    assert snap1["manifest_valid"] == 0
    assert snap2["manifest_valid"] == 1
    assert reader.get_metrics_data() is not None

    families = {f.name: f for f in _ConvergenceCollector(REPO_ROOT).collect()}
    assert families["convergence_manifest_valid"].samples[0].value == 1
    assert "convergence_memory_records_total" in families


def _run_isolated_workbench(wb_repo: Path, name: str) -> tuple[list[str], dict[str, Any]]:
    wb_path = wb_repo / "notebooks" / "convergence_workbench.py"
    spec = importlib.util.spec_from_file_location(name, wb_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    with pytest.MonkeyPatch.context() as portal_env:
        portal_env.setenv("MAC_BROKER_PORTS", "0")
        outputs, defs_ns = mod.app.run()
    return [getattr(out, "text", str(out)) for out in outputs if out is not None], dict(defs_ns)


def test_marimo_workbench_non_empty_jsonl_duckdb_polars_cell(tmp_path: Path) -> None:
    wb_repo = _copy_audit_workspace(tmp_path / "wb_repo")
    mem_dir = wb_repo / "artifacts" / "memory"
    ledger = DualMemoryLedger(mem_dir)
    ledger.append(
        MemoryRecord(
            record_id="wb-idea-1",
            kind=MemoryKind.IDEATION,
            track=ConvergenceTrack.GENERAL_RESEARCH,
            hypothesis_summary="Workbench ideation probe",
            outcome=RatchetAction.KEEP,
            fingerprint_tags=("wb", "idea"),
            correlation_cluster="cluster-a",
        )
    )
    ledger.append(
        MemoryRecord(
            record_id="wb-exp-1",
            kind=MemoryKind.EXPERIMENTATION,
            track=ConvergenceTrack.TRADING,
            hypothesis_summary="Workbench experimentation probe",
            outcome=RatchetAction.REVERT,
            fingerprint_tags=("wb", "exp"),
            correlation_cluster="cluster-b",
        )
    )
    (mem_dir / "blank.jsonl").write_text("\n   \n", encoding="utf-8")

    texts, defs_ns = _run_isolated_workbench(wb_repo, "wb_isolated")
    mem_df = defs_ns["mem_df"]
    assert mem_df.height == 2
    assert dict(zip(mem_df["record_id"].to_list(), mem_df["outcome"].to_list(), strict=True)) == {
        "wb-idea-1": "KEEP",
        "wb-exp-1": "REVERT",
    }
    assert dict(zip(mem_df["record_id"].to_list(), mem_df["track"].to_list(), strict=True)) == {
        "wb-idea-1": "GENERAL_RESEARCH",
        "wb-exp-1": "TRADING",
    }
    memory_view = next(t for t in texts if "Dual Persistent Memory" in t)
    assert "<marimo-table" in memory_view
    # mo.ui.table serializes row cell values into out.text, anchoring empty-state KEEP assertions.
    assert "wb-idea-1" in memory_view
    assert "wb-exp-1" in memory_view
    assert "KEEP" in memory_view
    assert "REVERT" in memory_view
    assert "0 dual-memory records" not in memory_view
    assert "campaign history" in memory_view.lower()
    assert "do not establish an admitted trading backtest result" in memory_view.lower()
    assert defs_ns["sandbox_probe"] == 29


def test_marimo_workbench_empty_state_shows_no_invented_result(tmp_path: Path) -> None:
    wb_repo = _copy_audit_workspace(tmp_path / "wb_empty_repo")
    assert not (wb_repo / "artifacts").exists()

    texts, defs_ns = _run_isolated_workbench(wb_repo, "wb_empty_isolated")
    rendered = "\n".join(texts)
    assert defs_ns["mem_df"].height == 0
    assert defs_ns["sandbox_probe"] == 29
    assert "KEEP" not in rendered
    assert "PASS" not in rendered
    assert "admission-grade" not in rendered.lower()
    assert "producer-attested" not in rendered.lower()
    assert "no trading result exists yet" not in rendered.lower()
    memory_view = next(t for t in texts if "Dual Persistent Memory" in t)
    assert "0 dual-memory records" in memory_view
    assert "campaign history" in memory_view.lower()
    assert "do not establish an admitted trading backtest result" in memory_view.lower()
    assert "<marimo-table" not in memory_view
    receipts_view = next(t for t in texts if "Backtest Receipts" in t)
    assert "This workbench has verified no trading backtest result" in receipts_view
    assert "manifest verifier" in receipts_view.lower()
    assert "<marimo-table" not in receipts_view
    assert not (wb_repo / "artifacts").exists()


def test_marimo_workbench_blank_only_memory_dir_shows_honest_empty_state(tmp_path: Path) -> None:
    wb_repo = _copy_audit_workspace(tmp_path / "wb_blank_mem_repo")
    mem_dir = wb_repo / "artifacts" / "memory"
    mem_dir.mkdir(parents=True)
    (mem_dir / "ideation.jsonl").write_text("", encoding="utf-8")
    (mem_dir / "experimentation.jsonl").write_text("\n   \t\n", encoding="utf-8")

    texts, defs_ns = _run_isolated_workbench(wb_repo, "wb_blank_mem_isolated")
    rendered = "\n".join(texts)
    assert defs_ns["mem_df"].height == 0
    assert defs_ns["sandbox_probe"] == 29
    assert "KEEP" not in rendered
    memory_view = next(t for t in texts if "Dual Persistent Memory" in t)
    assert "0 dual-memory records" in memory_view
    assert "do not establish an admitted trading backtest result" in memory_view.lower()
    assert "<marimo-table" not in memory_view


def test_marimo_workbench_trading_keep_ledger_row_carries_campaign_provenance(
    tmp_path: Path,
) -> None:
    wb_repo = _copy_audit_workspace(tmp_path / "wb_trading_keep_repo")
    # Simulate a pre-S1 persisted TRADING/KEEP row on disk without calling DualMemoryLedger.append.
    mem_dir = wb_repo / "artifacts" / "memory"
    mem_dir.mkdir(parents=True, exist_ok=True)
    historical_row = MemoryRecord(
        record_id="wb-trading-keep-1",
        kind=MemoryKind.IDEATION,
        track=ConvergenceTrack.TRADING,
        hypothesis_summary="Root runner recorded TRADING KEEP campaign action",
        outcome=RatchetAction.KEEP,
        fingerprint_tags=("wb", "trading"),
        correlation_cluster="cluster-trading",
    )
    (mem_dir / "ideation.jsonl").write_text(
        historical_row.model_dump_json() + "\n", encoding="utf-8"
    )

    texts, defs_ns = _run_isolated_workbench(wb_repo, "wb_trading_keep_isolated")
    rendered = "\n".join(texts)
    mem_df = defs_ns["mem_df"]
    assert mem_df.height == 1
    assert mem_df["record_id"].to_list() == ["wb-trading-keep-1"]
    assert mem_df["track"].to_list() == ["TRADING"]
    assert mem_df["outcome"].to_list() == ["KEEP"]

    memory_view = next(t for t in texts if "Dual Persistent Memory" in t)
    assert "<marimo-table" in memory_view
    assert "wb-trading-keep-1" in memory_view
    assert "TRADING" in memory_view
    assert "KEEP" in memory_view
    assert "0 dual-memory records" not in memory_view
    assert "campaign history" in memory_view.lower()
    assert "do not establish an admitted trading backtest result" in memory_view.lower()

    receipts_view = next(t for t in texts if "Backtest Receipts" in t)
    assert "This workbench has verified no trading backtest result" in receipts_view
    assert "<marimo-table" not in receipts_view
    assert "admission-grade" not in rendered.lower()
    assert "producer-attested" not in rendered.lower()
    assert "no trading result exists yet" not in rendered.lower()
    assert defs_ns["sandbox_probe"] == 29


def test_marimo_workbench_ignores_unverified_local_receipt_files(tmp_path: Path) -> None:
    wb_repo = _copy_audit_workspace(tmp_path / "wb_unverified_receipts_repo")
    ledger = DualMemoryLedger(wb_repo / "artifacts" / "memory")
    ledger.append(
        MemoryRecord(
            record_id="wb-mem-decoupled-1",
            kind=MemoryKind.EXPERIMENTATION,
            track=ConvergenceTrack.GENERAL_RESEARCH,
            hypothesis_summary="Ledger view remains decoupled from receipts path",
            outcome=RatchetAction.REVERT,
            fingerprint_tags=("wb", "decoupled"),
            correlation_cluster="cluster-decoupled",
        )
    )

    receipts_root = wb_repo / "artifacts" / "receipts"
    pos_dir = receipts_root / hashlib.sha256(b"positive-verdict-probe").hexdigest()
    pos_dir.mkdir(parents=True)
    (pos_dir / "verdict.json").write_text(
        json.dumps({"status": "PASS", "admitted": True}), encoding="utf-8"
    )

    post_wall_dir = receipts_root / hashlib.sha256(b"post-wall-market-row").hexdigest()
    post_wall_dir.mkdir(parents=True)
    (post_wall_dir / "verdict.json").write_text(
        json.dumps([{"symbol": "NVDA", "date": "2026-11-01", "close": 210.5}]),
        encoding="utf-8",
    )

    external_target = tmp_path / "external_symlink_target.json"
    external_target.write_text(json.dumps({"leaked": "SYMLINK_PAYLOAD"}), encoding="utf-8")
    symlink_dir = receipts_root / hashlib.sha256(b"symlink-verdict").hexdigest()
    symlink_dir.mkdir(parents=True)
    (symlink_dir / "verdict.json").symlink_to(external_target)

    # First run with only valid JSON files so malformed JSON cannot mask receipt-table rendering.
    for run_name in ("wb_unverified_valid_receipts", "wb_unverified_with_malformed_receipts"):
        if run_name == "wb_unverified_with_malformed_receipts":
            malformed_dir = receipts_root / hashlib.sha256(b"malformed-verdict").hexdigest()
            malformed_dir.mkdir(parents=True)
            (malformed_dir / "verdict.json").write_text("{not valid json", encoding="utf-8")

        texts, defs_ns = _run_isolated_workbench(wb_repo, run_name)
        rendered = "\n".join(texts)

        receipts_view = next(t for t in texts if "Backtest Receipts" in t)
        assert "This workbench has verified no trading backtest result" in receipts_view
        assert "<marimo-table" not in receipts_view
        assert "admission-grade" not in rendered.lower()
        assert "producer-attested" not in rendered.lower()
        assert "PASS" not in receipts_view
        assert "2026-11-01" not in rendered
        assert "NVDA" not in rendered
        assert "SYMLINK_PAYLOAD" not in rendered

        mem_df = defs_ns["mem_df"]
        assert mem_df.height == 1
        assert mem_df["record_id"].to_list() == ["wb-mem-decoupled-1"]
        memory_view = next(t for t in texts if "Dual Persistent Memory" in t)
        assert "<marimo-table" in memory_view
        assert "wb-mem-decoupled-1" in memory_view
        assert defs_ns["sandbox_probe"] == 29


def test_convergence_eval_unknown_probe() -> None:
    assert _run_probe("unknown") == "UNKNOWN_PROBE"


def test_wave3_adrs_0006_to_0008_atlas_and_lane_frontier_contract() -> None:
    manifest = build_convergence_manifest(REPO_ROOT)
    assert manifest["adrs"]["count"] == 11
    assert manifest["src_loc"]["total"] <= 1200
    assert manifest["src_loc"]["total"] == sum(manifest["src_loc"]["modules"].values())

    expected_adrs = {
        "ADR-0009-shared-lab-runner-and-cross-org-security-gate.md": (
            "sota_lab_runner",
            "tier0-security.yml",
            "noesis-atelier/.github",
            "MAC_BROKER_PORTS=0",
        ),
        "ADR-0010-tri-lane-trading-research-technical-market-incentive-and-non-market.md": (
            "trading-technical-microstructure",
            "trading-market-incentives",
            "trading-non-market-catalysts",
            "RiskAdverseQueueModel",
            "FINRA T-1",
            "edgartools",
            "tier0.conviction-universe-rank.v1",
            "MAC_BROKER_PORTS=0",
        ),
        "ADR-0011-inbound-backtest-evidence-and-consumer-contract.md": (
            "Backtest performance manifest",
            "Early-entry falsification",
            "backtest loop",
            "BacktestRunManifestV1",
            "prereg_sha256",
            "n_trials_cumulative",
            "SHA-256",
            "tier0.conviction-universe-rank.v1",
            "MAC_BROKER_PORTS=0",
        ),
        "ADR-0006-trading-research-incentives-and-proper-scoring.md": (
            "scoringrules==0.12.0",
            "VIXCLS >= 30",
            "BAMLH0A0HYM2 >= 6",
            "experimentation.jsonl",
            "MAC_BROKER_PORTS=0",
        ),
        "ADR-0007-options-design-volatility-surface-and-greeks.md": (
            "svi-py==1.2.0",
            "QuantLib==1.44",
            "pyvolr==0.1.7",
            "databento==0.91.0",
            "OPRA.PILLAR",
            "py-vollib-vectorized==0.1.1",
            "Vanna",
            "Charm",
            "Volga",
            "-1.50%",
        ),
        "ADR-0008-cognitive-memory-hybrid-rag-and-code-graph.md": (
            "XERJ v1.0.0-rc.105",
            "thenlper/gte-small",
            "codebase-memory-mcp 0.12.1",
            "nemotron-3.5-embed:8b-q8_0",
            "embeddinggemma-2",
            "graphiti-core",
            "letta",
            "mem0ai",
            "lancedb",
            "qdrant-client",
        ),
    }
    catalog_text = (REPO_ROOT / "docs" / "adr" / "CATALOG.md").read_text(encoding="utf-8")
    zensical_text = (REPO_ROOT / "zensical.toml").read_text(encoding="utf-8")
    for fname, markers in expected_adrs.items():
        assert fname in manifest["adrs"]["files"]
        assert fname in catalog_text
        assert fname in zensical_text
        body = (REPO_ROOT / "docs" / "adr" / fname).read_text(encoding="utf-8")
        for marker in markers:
            assert marker in body, f"{fname} missing required marker {marker!r}"

    atlas_text = (REPO_ROOT / "docs" / "STARRED_AND_BEYOND_ATLAS.md").read_text(encoding="utf-8")
    frontier_block = atlas_text.split("### 3b.", 1)[1].split("## 4.", 1)[0]
    for slug in (
        "frazane/scoringrules",
        "lballabio/QuantLib",
        "marwinsteiner/pysvi",
        "yipjunkai/pyvolr",
        "databento/databento-python",
        "qdrant/qdrant-client",
    ):
        assert f"[{slug}](https://github.com/{slug})" in frontier_block

    lanes_cfg = yaml.safe_load((REPO_ROOT / "convergence-lanes.yaml").read_text(encoding="utf-8"))
    lane3 = next(ln for ln in lanes_cfg["lanes"] if ln["id"] == "lane-3-trading-falsification")
    lane3_cond = {item["framework"] for item in lane3["conditional_sota_frameworks"]}
    assert {
        "frazane/scoringrules",
        "lballabio/QuantLib",
        "marwinsteiner/pysvi",
        "yipjunkai/pyvolr",
        "databento/databento-python",
    }.issubset(lane3_cond)


def test_wave3_trading_declarative_topics_and_monty_sandbox() -> None:
    from sota_convergence.ratchet import run_monty_sandbox

    expected_topics = {
        "trading-research-incentives": ("ADR-0006", "scoringrules==0.12.0"),
        "options-volatility-design": ("ADR-0007", "svi-py==1.2.0"),
        "trading-technical-microstructure": ("ADR-0010", "RiskAdverseQueueModel"),
        "trading-market-incentives": ("ADR-0010", "FINRA T-1"),
        "trading-non-market-catalysts": ("ADR-0010", "edgartools"),
    }
    for slug, (adr_id, marker) in expected_topics.items():
        tdir = REPO_ROOT / "topics" / slug
        readme = (tdir / "README.md").read_text(encoding="utf-8")
        cfg = tomllib.loads((tdir / "topic.toml").read_text(encoding="utf-8"))
        assert marker in readme
        assert cfg["topic"] == slug
        assert cfg["track"] == ConvergenceTrack.TRADING.value
        assert cfg["governance"]["pit_cutoff"] == "2026-10-15"
        assert cfg["governance"]["mac_broker_ports"] == 0
        assert cfg["governance"]["reference_repo"] == "noesis"
        assert cfg["governance"]["sandbox_mount"] == "../topics:/workspace/topics:ro"
        assert adr_id in cfg["governance"]["adr_refs"]
        score = float(run_monty_sandbox(cfg["code"], inputs={"alpha": 4, "trial_idx": 0}))
        assert score > float(cfg["baseline"])


def test_zensical_strict_portal_build_succeeds(tmp_path: Path) -> None:
    zensical_bin = Path(sys.executable).with_name("zensical")
    portal_dir = tmp_path / "zensical-portal"
    portal_dir.mkdir(parents=True, exist_ok=True)
    shutil.copy2(REPO_ROOT / "zensical.toml", portal_dir / "zensical.toml")
    shutil.copytree(REPO_ROOT / "docs", portal_dir / "docs")
    _make_tree_writable(portal_dir)
    proc = subprocess.run(
        [
            str(zensical_bin),
            "build",
            "--clean",
            "--strict",
            "-f",
            str(portal_dir / "zensical.toml"),
        ],
        cwd=str(portal_dir),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr or proc.stdout
    assert (portal_dir / "site" / "index.html").is_file()


def test_wave6b_strict_sandbox_mount_lane_pins_and_madr4_audit(tmp_path: Path) -> None:
    # 1. Exact lane model registry pin drift fails closed
    drift_root = _copy_audit_workspace(tmp_path / "model_drift")
    lanes_p = drift_root / "convergence-lanes.yaml"
    lanes_doc = yaml.safe_load(lanes_p.read_text(encoding="utf-8"))
    lanes_doc["lanes"][0]["models"]["primary"] = "claude:claude-unpinned-99"
    lanes_doc["lanes"][1]["models"]["secondary"] = "antigravity:gemini-4-neon-xhigh"
    lanes_doc["lanes"][2]["skills"].append(lanes_doc["lanes"][2]["skills"][0])
    lanes_p.write_text(yaml.safe_dump(lanes_doc, sort_keys=False), encoding="utf-8")
    drift_errs = run_audit(drift_root)
    assert any("models.primary" in e and "pinned" in e for e in drift_errs)
    assert any("secondary_agent" in e for e in drift_errs)
    assert any("duplicate skills" in e for e in drift_errs)

    # 2. Unlocked rogue skill directory on disk fails closed
    rogue_root = _copy_audit_workspace(tmp_path / "rogue_skill")
    rogue_dir = rogue_root / ".agents" / "skills" / "rogue-skill"
    rogue_dir.mkdir(parents=True)
    (rogue_dir / "SKILL.md").write_text("---\nname: rogue-skill\n---\n", encoding="utf-8")
    rogue_errs = run_audit(rogue_root)
    assert any(".agents/skills mismatch" in e for e in rogue_errs)

    # 3. Missing MADR 4.0 ## Considered Options fails closed
    adr_root = _copy_audit_workspace(tmp_path / "madr_missing")
    adr1 = (
        adr_root / "docs" / "adr" / "ADR-0001-seven-plane-sota-research-convergence-architecture.md"
    )
    adr1_text = adr1.read_text(encoding="utf-8").replace("## Considered Options", "## Notes")
    adr1.write_text(adr1_text, encoding="utf-8")
    adr_errs = run_audit(adr_root)
    assert any(
        "missing MADR 4.0 section(s)" in e and "## Considered Options" in e for e in adr_errs
    )


def _extract_gate13_verifier(check_text: str) -> str:
    m = re.search(
        r'^ *"\$\{UV_RUN\[@\]\}" python -c \'\n([^\']*)\n\' '
        r'"\$TMP_DIR/osv\.json" "\$OSV_RC" "\$TMP_DIR/sbom\.cdx\.json" "\$lockfile"$',
        check_text,
        flags=re.MULTILINE,
    )
    assert m is not None, "Embedded Gate 13 inline Python verifier not found in scripts/check.sh"
    return m.group(1)


def test_wave6b_check_sh_osv_classifier_fails_closed_on_unknown_severity(tmp_path: Path) -> None:
    check_text = (REPO_ROOT / "scripts" / "check.sh").read_text(encoding="utf-8")
    classifier_py = tmp_path / "osv_classifier.py"
    classifier_py.write_text(_extract_gate13_verifier(check_text), encoding="utf-8")

    def _run_case(
        name: str, sev: str, fixed_ver: str | None = None
    ) -> subprocess.CompletedProcess[str]:
        events: list[dict[str, str]] = [{"introduced": "0"}]
        if fixed_ver:
            events.append({"fixed": fixed_ver})
        payload = {
            "results": [
                {
                    "packages": [
                        {
                            "package": {"name": "demo-pkg", "version": "1.0.0"},
                            "groups": [{"ids": ["GHSA-test-0001"], "max_severity": sev}],
                            "vulnerabilities": [
                                {
                                    "id": "GHSA-test-0001",
                                    "aliases": ["CVE-2026-0001"],
                                    "affected": [{"ranges": [{"events": events}]}],
                                }
                            ],
                        }
                    ]
                }
            ]
        }
        osv_json = tmp_path / f"{name}.json"
        osv_json.write_text(json.dumps(payload), encoding="utf-8")
        return subprocess.run(
            [sys.executable, str(classifier_py), str(osv_json)],
            capture_output=True,
            text=True,
            check=False,
        )

    # Missing or non-numeric severity MUST surface UNKNOWN and fail closed (rc=1)
    for bad_sev_case, raw_sev in (("empty", ""), ("non_numeric", "N/A"), ("nan", "NaN")):
        res = _run_case(bad_sev_case, raw_sev)
        assert res.returncode == 1, f"{bad_sev_case} unexpectedly passed: {res.stdout}"
        assert "cvss=UNKNOWN" in res.stdout
        assert "cvss=0.0" not in res.stdout
        assert "UNKNOWN_SEVERITY" in res.stderr

    # Unfixed medium/low with known numeric CVSS (< 7.0) passes with verbatim log
    ok_res = _run_case("unfixed_med", "5.2")
    assert ok_res.returncode == 0, ok_res.stderr
    assert "cvss=5.2" in ok_res.stdout
    assert "[OSV OK]" in ok_res.stdout

    # High/Critical (>= 7.0) or fixable low (< 7.0) fails closed (rc=1)
    assert _run_case("high_unfixed", "7.5").returncode == 1
    assert _run_case("fixable_low", "3.1", fixed_ver="1.0.1").returncode == 1


def test_research_entry_points_disable_usage_telemetry(
    telemetry_env: Callable[..., list[str]],
) -> None:
    assert telemetry_env(REPO_ROOT, "bash", "scripts/check.sh") == ["true", "1", "true", "true"]
    for target in ("campaign", "eval"):
        settings = telemetry_env(REPO_ROOT, "make", "-e", target, "TOPIC=probe")
        assert settings[:2] == ["true", "1"], target


def test_root_docs_use_system_fonts_and_skip_privacy_asset_fetches() -> None:
    project = tomllib.loads((REPO_ROOT / "zensical.toml").read_text("utf-8"))["project"]
    assert project["theme"]["font"] is False
    assert "privacy" not in project.get("plugins", {})


def test_wave6b_check_sh_ro_hardening_and_fail_closed_gitleaks_git() -> None:
    text = (REPO_ROOT / "scripts" / "check.sh").read_text(encoding="utf-8")
    for required in (
        "export PYTHONDONTWRITEBYTECODE=1",
        'export HYPOTHESIS_STORAGE_DIRECTORY="$TMP_DIR/hypothesis"',
        'export INSPECT_TRACE_FILE="$TMP_DIR/inspect-trace.log"',
        'export RUFF_CACHE_DIR="$TMP_DIR/ruff-cache"',
        'zensical build --clean --strict -f "$ZENSICAL_STAGE/zensical.toml"',
        "-p no:cacheprovider",
        '--basetemp="$TMP_DIR/pytest_tmp"',
        "git rev-parse --is-inside-work-tree",
        "0 commits? scanned|exit status 128",
        "SCANNED_COMMITS",
        "UNKNOWN_SEVERITY",
        "DARWIN_USER_TEMP_DIR",
        "zizmor --strict-collection --offline .github/workflows/",
        '"$TMP_DIR/osv.json" "$OSV_RC"',
        'PYTEST_LOG="$TMP_DIR/pytest.log"',
        'echo "[ALL 13 GATES PASSED] pytest: ${PYTEST_SUMMARY}"',
    ):
        assert required in text, (
            f"scripts/check.sh missing required RO/fail-closed token: {required}"
        )
    assert not re.search(r"(^|[^<])<<", text), (
        "scripts/check.sh must not use bash heredocs/herestrings (macOS /bin/bash 3.2 Seatbelt)"
    )


def test_wave8_gate13_osv_classifier_fails_closed_on_empty_or_malformed_results(
    tmp_path: Path,
) -> None:
    check_text = (REPO_ROOT / "scripts" / "check.sh").read_text(encoding="utf-8")
    classifier_py = tmp_path / "osv_classifier.py"
    classifier_py.write_text(_extract_gate13_verifier(check_text), encoding="utf-8")

    def _invoke(name: str, raw_text: str, osv_rc: str) -> subprocess.CompletedProcess[str]:
        osv_json = tmp_path / f"{name}.json"
        osv_json.write_text(raw_text, encoding="utf-8")
        return subprocess.run(
            [sys.executable, str(classifier_py), str(osv_json), osv_rc],
            capture_output=True,
            text=True,
            check=False,
        )

    # rc=1 with empty results/packages/vulns or malformed JSON MUST fail closed
    fail_cases = (
        ("rc1_empty_results", json.dumps({"results": []}), "1"),
        ("rc1_empty_packages", json.dumps({"results": [{"packages": []}]}), "1"),
        (
            "rc1_empty_vulns",
            json.dumps(
                {
                    "results": [
                        {
                            "packages": [
                                {
                                    "package": {"name": "demo", "version": "1.0.0"},
                                    "vulnerabilities": [],
                                }
                            ]
                        }
                    ]
                }
            ),
            "1",
        ),
        ("rc1_missing_results", json.dumps({}), "1"),
        ("rc0_missing_results", json.dumps({}), "0"),
        ("rc1_null_results", json.dumps({"results": None}), "1"),
        ("rc1_missing_packages", json.dumps({"results": [{}]}), "1"),
        ("rc1_bad_json", "{not valid json", "1"),
        ("rc2_unexpected_rc", json.dumps({"results": []}), "2"),
    )
    for case_name, raw_text, osv_rc in fail_cases:
        res = _invoke(case_name, raw_text, osv_rc)
        assert res.returncode == 1, f"{case_name} unexpectedly passed: {res.stdout}"
        assert "[OSV FAIL]" in res.stderr, f"{case_name} missing [OSV FAIL]: {res.stderr}"

    # rc=0 with well-formed empty results list passes cleanly
    clean_res = _invoke("rc0_clean", json.dumps({"results": []}), "0")
    assert clean_res.returncode == 0, clean_res.stderr
    assert "[OSV OK]" in clean_res.stdout


def test_wave8_recursive_src_loc_and_exact_madr4_heading_validation(tmp_path: Path) -> None:
    from sota_convergence.manifest import count_src_lines

    # 1. Nested src/sota_convergence/**/*.py is counted, hashed, audited, and enforces caps
    nested_root = _copy_audit_workspace(tmp_path / "nested_src")
    base_total = sum(count_src_lines(nested_root / "src" / "sota_convergence").values())
    added_lines = max(10, 1201 - base_total)
    sub_dir = nested_root / "src" / "sota_convergence" / "subpkg"
    sub_dir.mkdir(parents=True)
    nested_file = sub_dir / "hidden.py"
    nested_file.write_text(
        "\n".join(f"x_{i} = {i}" for i in range(added_lines)) + "\n", encoding="utf-8"
    )
    pycache_dir = sub_dir / "__pycache__"
    pycache_dir.mkdir()
    (pycache_dir / "ignored.py").write_text("ignored = 1\n", encoding="utf-8")

    counts = count_src_lines(nested_root / "src" / "sota_convergence")
    assert counts["subpkg/hidden.py"] == added_lines
    assert "subpkg/__pycache__/ignored.py" not in counts
    assert sum(counts.values()) == base_total + added_lines

    manifest_before = build_convergence_manifest(nested_root)
    updated_src = "\n".join(f"x_{i} = {i + 1}" for i in range(added_lines)) + "\n"
    nested_file.write_text(updated_src, encoding="utf-8")
    manifest_after = build_convergence_manifest(nested_root)
    assert (
        manifest_before["inputs_sha256"]["src_sha256"]
        != manifest_after["inputs_sha256"]["src_sha256"]
    )
    audit_errs = run_audit(nested_root)
    assert any("total LOC" in e for e in audit_errs), audit_errs
    assert any("src/sota_convergence/subpkg/hidden.py" in e for e in audit_errs), audit_errs

    # 2. Exact MADR 4.0 headings reject prose substrings, fenced/indented blocks, and wrong levels
    adr_rel = Path("docs/adr/ADR-0001-seven-plane-sota-research-convergence-architecture.md")
    mutations = (
        (
            "prose_substring",
            "## Considered Options",
            "See ## Considered Options in the notes below.",
            "## Considered Options",
        ),
        (
            "fenced_block",
            "## Decision Outcome",
            "```markdown\n## Decision Outcome\n```",
            "## Decision Outcome",
        ),
        (
            "indented_block",
            "### Consequences",
            "    ### Consequences",
            "### Consequences",
        ),
        (
            "abbreviated_context",
            "## Context and Problem Statement",
            "## Context",
            "## Context and Problem Statement",
        ),
        (
            "wrong_level_consequences",
            "### Consequences",
            "## Consequences",
            "### Consequences",
        ),
    )
    for label, old_heading, replacement, expected_missing in mutations:
        mut_root = _copy_audit_workspace(tmp_path / f"adr_{label}")
        adr_path = mut_root / adr_rel
        orig_text = adr_path.read_text(encoding="utf-8")
        assert old_heading in orig_text
        adr_path.write_text(orig_text.replace(old_heading, replacement, 1), encoding="utf-8")
        errs = run_audit(mut_root)
        assert any("missing MADR 4.0 section(s)" in e and expected_missing in e for e in errs), (
            f"{label} unexpectedly passed MADR 4.0 heading check: {errs}"
        )


def test_wave8_github_workflows_strict_hardening_and_parity() -> None:
    ci_text = (REPO_ROOT / ".github" / "workflows" / "convergence-ci.yml").read_text(
        encoding="utf-8"
    )
    docs_text = (REPO_ROOT / ".github" / "workflows" / "convergence-docs-pages.yml").read_text(
        encoding="utf-8"
    )
    workflows = (
        ("convergence-ci.yml", ci_text),
        ("convergence-docs-pages.yml", docs_text),
    )
    for wf_name, text in workflows:
        assert "permissions: {}" in text, wf_name
        assert "persist-credentials: false" in text, wf_name
        assert "uv sync --locked --python 3.13" in text, wf_name
        for uses_match in re.findall(r"uses:\s*([^\s#]+)", text):
            assert re.fullmatch(r"[^@]+@[0-9a-f]{40}", uses_match), (
                f"{wf_name} has non-40-char SHA pin: {uses_match}"
            )
    assert 'TOOLS_TMP="$(mktemp -d)"' in ci_text
    assert 'MAC_BROKER_PORTS: "0"' in ci_text
    assert "uv run --no-sync zensical build --clean --strict" in docs_text


@pytest.mark.skipif(sys.platform != "darwin", reason="macOS sibling noesis skip guard test")
def test_wave6b_sibling_noesis_test_skips_when_sandbox_blocked(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    import tests.test_e2e_convergence as e2e_mod

    inst = e2e_mod.TestTier3CrossFeatureCombinations()

    # 1. Missing sibling path skips explicitly instead of failing
    monkeypatch.setattr(e2e_mod, "NOESIS_ROOT", tmp_path / "missing-noesis")
    with pytest.raises(pytest.skip.Exception, match="absent"):
        inst.test_tier3_mac_local_noesis_sibling_reference()

    # 2. Unreadable sibling path (PermissionError) skips explicitly instead of crashing
    blocked = tmp_path / "blocked-noesis"
    blocked.mkdir()
    (blocked / "ARCHITECTURE_MANIFEST.json").write_text("{}", encoding="utf-8")
    (blocked / "ARCHITECTURE_MANIFEST.json").chmod(0o000)
    try:
        monkeypatch.setattr(e2e_mod, "NOESIS_ROOT", blocked)
        with pytest.raises(pytest.skip.Exception, match="unreadable"):
            inst.test_tier3_mac_local_noesis_sibling_reference()
    finally:
        (blocked / "ARCHITECTURE_MANIFEST.json").chmod(0o644)


def test_mac_host_script_stop_fails_closed_when_ps_blocked_or_empty(tmp_path: Path) -> None:
    bash_bin = shutil.which("bash")
    sleep_bin = shutil.which("sleep")
    assert bash_bin is not None and sleep_bin is not None
    host_script = REPO_ROOT / "scripts" / "convergence_host.sh"

    state_dir = tmp_path / "host_state"
    state_dir.mkdir()
    pid_file = state_dir / "mlflow.pid"
    mode_file = state_dir / "mlflow.mode"

    sleep_proc = subprocess.Popen([sleep_bin, "30"])
    try:
        pid_file.write_text(f"{sleep_proc.pid}\n", encoding="utf-8")
        mode_file.write_text("owned\n", encoding="utf-8")

        for case_name, ps_body in (
            ("ps_blocked", "#!/usr/bin/env bash\necho 'ps: operation not permitted' >&2\nexit 1\n"),
            ("ps_empty", "#!/usr/bin/env bash\nexit 0\n"),
        ):
            fake_bin = tmp_path / f"bin_{case_name}"
            fake_bin.mkdir()
            fake_ps = fake_bin / "ps"
            fake_ps.write_text(ps_body, encoding="utf-8")
            fake_ps.chmod(fake_ps.stat().st_mode | stat.S_IXUSR)

            env = {
                **os.environ,
                "PATH": f"{fake_bin}:{os.environ.get('PATH', '')}",
                "MAC_BROKER_PORTS": "0",
                "CONVERGENCE_PORT_OFFSET": "250",
            }
            stop_proc = subprocess.run(
                [bash_bin, str(host_script), "stop", "--state-dir", str(state_dir)],
                cwd=str(REPO_ROOT),
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            assert stop_proc.returncode != 0, (
                f"{case_name}: stop must fail closed when ps ownership check fails"
            )
            assert "retaining" in stop_proc.stderr.lower(), stop_proc.stderr
            assert sleep_proc.poll() is None, f"{case_name}: stop killed unverified PID!"
            assert pid_file.is_file(), f"{case_name}: PID file must be retained on ps failure"
            assert pid_file.read_text(encoding="utf-8").strip() == str(sleep_proc.pid)
            assert mode_file.is_file(), f"{case_name}: mode file must be retained on ps failure"
    finally:
        sleep_proc.terminate()
        sleep_proc.wait(timeout=5)


def test_check_sh_final_banner_reports_exact_pytest_summary_counts(tmp_path: Path) -> None:
    check_text = (REPO_ROOT / "scripts" / "check.sh").read_text(encoding="utf-8")
    assert 'echo "[ALL 13 GATES PASSED] pytest: ${PYTEST_SUMMARY}"' in check_text

    match = re.search(
        r"PYTEST_SUMMARY=\"\$\(\"\$\{UV_RUN\[@\]\}\" python -c '\n(.*?)\n' \"\$PYTEST_LOG\"\)\"",
        check_text,
        flags=re.DOTALL,
    )
    assert match is not None, "Embedded pytest summary extractor not found in scripts/check.sh"
    extractor_py = tmp_path / "extract_pytest_summary.py"
    extractor_py.write_text(match.group(1), encoding="utf-8")

    normal_log = tmp_path / "normal.log"
    normal_log.write_text(
        "tests/test_a.py::test_ok PASSED\n"
        "======================= 390 passed, 2 skipped in 12.34s ========================\n",
        encoding="utf-8",
    )
    normal_res = subprocess.run(
        [sys.executable, str(extractor_py), str(normal_log)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert normal_res.returncode == 0, normal_res.stderr
    assert normal_res.stdout.strip() == (
        "passed=390 skipped=2 deselected=0 (390 passed, 2 skipped in 12.34s)"
    )

    desel_log = tmp_path / "deselected.log"
    desel_log.write_text(
        "collected 389 items / 1 deselected / 388 selected\n"
        "\x1b[32m====== 385 passed, 3 skipped, 1 deselected, 1 warning "
        "in 65.20s (0:01:05) ======\x1b[0m\n",
        encoding="utf-8",
    )
    desel_res = subprocess.run(
        [sys.executable, str(extractor_py), str(desel_log)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert desel_res.returncode != 0, "Deselected pytest tests must fail closed"
    assert "[ERROR] Unexpected deselected pytest tests: 1" in desel_res.stderr

    empty_log = tmp_path / "empty.log"
    empty_log.write_text("no summary line here\n", encoding="utf-8")
    empty_res = subprocess.run(
        [sys.executable, str(extractor_py), str(empty_log)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert empty_res.returncode != 0, "Missing pytest summary must fail closed"


def test_gate13_syft_sbom_vs_uv_lock_exact_parity_fails_closed(tmp_path: Path) -> None:
    check_text = (REPO_ROOT / "scripts" / "check.sh").read_text(encoding="utf-8")
    assert 'LOCKFILES=("$REPO_ROOT/uv.lock" "$TMP_DIR/conviction/uv.lock")' in check_text

    verifier_py = tmp_path / "gate13_verifier.py"
    verifier_py.write_text(_extract_gate13_verifier(check_text), encoding="utf-8")

    osv_clean = tmp_path / "osv_clean.json"
    osv_clean.write_text(json.dumps({"results": []}), encoding="utf-8")

    uv_lock = tmp_path / "uv.lock"
    uv_lock.write_text(
        "version = 1\n\n"
        '[[package]]\nname = "Demo_Pkg.Core"\nversion = "1.2.3"\n\n'
        '[[package]]\nname = "alpha-lib"\nversion = "2.0.0"\n',
        encoding="utf-8",
    )

    def _run_sbom(name: str, sbom_payload: object) -> subprocess.CompletedProcess[str]:
        sbom_json = tmp_path / f"{name}.cdx.json"
        sbom_json.write_text(json.dumps(sbom_payload), encoding="utf-8")
        return subprocess.run(
            [sys.executable, str(verifier_py), str(osv_clean), "0", str(sbom_json), str(uv_lock)],
            capture_output=True,
            text=True,
            check=False,
        )

    # 1. Exact parity (with PEP 503 name normalization + non-library file component ignored)
    ok_res = _run_sbom(
        "exact_parity",
        {
            "components": [
                {"type": "file", "name": "/uv.lock"},
                {"type": "library", "name": "demo-pkg-core", "version": "1.2.3"},
                {"type": "library", "name": "ALPHA_LIB", "version": "2.0.0"},
            ]
        },
    )
    assert ok_res.returncode == 0, ok_res.stderr
    assert "[SBOM OK] uv.lock=2 sbom_libraries=2 missing=0 extra=0" in ok_res.stdout

    # 2. Missing library in SBOM must fail closed (rc=1)
    missing_res = _run_sbom(
        "missing_lib",
        {"components": [{"type": "library", "name": "demo-pkg-core", "version": "1.2.3"}]},
    )
    assert missing_res.returncode == 1, missing_res.stdout
    assert "[SBOM FAIL]" in missing_res.stderr
    assert "MISSING_IN_SBOM: alpha-lib==2.0.0" in missing_res.stderr

    # 3. Extra library in SBOM must fail closed (rc=1)
    extra_res = _run_sbom(
        "extra_lib",
        {
            "components": [
                {"type": "library", "name": "demo-pkg-core", "version": "1.2.3"},
                {"type": "library", "name": "alpha-lib", "version": "2.0.0"},
                {"type": "library", "name": "rogue-pkg", "version": "9.9.9"},
            ]
        },
    )
    assert extra_res.returncode == 1, extra_res.stdout
    assert "[SBOM FAIL]" in extra_res.stderr
    assert "EXTRA_IN_SBOM: rogue-pkg==9.9.9" in extra_res.stderr

    # 4. Version drift must fail closed (rc=1)
    drift_res = _run_sbom(
        "version_drift",
        {
            "components": [
                {"type": "library", "name": "demo-pkg-core", "version": "1.2.3"},
                {"type": "library", "name": "alpha-lib", "version": "2.0.1"},
            ]
        },
    )
    assert drift_res.returncode == 1, drift_res.stdout
    assert "[SBOM FAIL]" in drift_res.stderr
    assert "MISSING_IN_SBOM: alpha-lib==2.0.0" in drift_res.stderr
    assert "EXTRA_IN_SBOM: alpha-lib==2.0.1" in drift_res.stderr

    # 5. Missing components list or missing lockfile arg fails closed (rc=1)
    malformed_res = _run_sbom("malformed", {"components": None})
    assert malformed_res.returncode == 1
    assert "[SBOM FAIL]" in malformed_res.stderr

    missing_arg_res = subprocess.run(
        [
            sys.executable,
            str(verifier_py),
            str(osv_clean),
            "0",
            str(tmp_path / "exact_parity.cdx.json"),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert missing_arg_res.returncode == 1
    assert "[SBOM FAIL]" in missing_arg_res.stderr


@pytest.mark.parametrize("root", [".", "templates/isolated_workspace"])
def test_audit_rejects_runtime_rule_directory(tmp_path: Path, root: str) -> None:
    repo = _copy_audit_workspace(tmp_path)
    forbidden = repo / root / ".claude/rules"
    forbidden.mkdir(parents=True, exist_ok=True)
    assert any(".claude/rules" in msg for msg in run_audit(repo))


@pytest.mark.parametrize(
    ("name", "settings"),
    [
        (".claude/settings.json", '{"hooks":{"PreToolUse":[]}}'),
        (".gemini/settings.json", '{"hooks":{"BeforeTool":[]}}'),
        (".codex/config.toml", "[features]\nhooks = true\n"),
    ],
)
def test_audit_refuses_project_hook_configuration(tmp_path: Path, name: str, settings: str) -> None:
    repo = _copy_audit_workspace(tmp_path)
    path = repo / name
    path.parent.mkdir(exist_ok=True)
    path.write_text(settings)
    assert any(name in msg and "hooks" in msg for msg in run_audit(repo))


def test_audit_enforces_gemini_symlink_to_agents_md(tmp_path: Path) -> None:
    root_gemini = REPO_ROOT / "GEMINI.md"
    assert root_gemini.is_symlink()
    assert root_gemini.readlink() == Path("AGENTS.md")

    repo = _copy_audit_workspace(tmp_path)
    assert run_audit(repo) == []

    gemini = repo / "GEMINI.md"
    gemini.unlink()
    gemini.write_text("@AGENTS.md\n", encoding="utf-8")
    assert any("GEMINI.md" in msg for msg in run_audit(repo))

    gemini.unlink()
    gemini.symlink_to("CLAUDE.md")
    assert any("GEMINI.md" in msg for msg in run_audit(repo))

    gemini.unlink()
    gemini.symlink_to("AGENTS.md")
    assert run_audit(repo) == []

    tmpl_gemini = repo / "templates" / "isolated_workspace" / "GEMINI.md.tmpl"
    tmpl_gemini.write_text("# drifted\n", encoding="utf-8")
    assert any("GEMINI.md.tmpl" in msg for msg in run_audit(repo))


def _setup_mock_host_repo(
    tmp_path: Path, zensical_codes: list[str]
) -> tuple[Path, Path, Path, Path, dict[str, str]]:
    host_repo = tmp_path / "host_repo"
    (host_repo / "scripts").mkdir(parents=True)
    (host_repo / ".venv" / "bin").mkdir(parents=True)
    (host_repo / "docs").mkdir(parents=True)
    (host_repo / "notebooks").mkdir(parents=True)
    fake_bin = host_repo / ".fake_bin"
    fake_bin.mkdir(parents=True)

    shutil.copy2(
        REPO_ROOT / "scripts" / "convergence_host.sh",
        host_repo / "scripts" / "convergence_host.sh",
    )
    (host_repo / "zensical.toml").write_text('[project]\nsite_name = "Test"\n', encoding="utf-8")
    (host_repo / "docs" / "index.md").write_text("# Test\n", encoding="utf-8")
    (host_repo / "notebooks" / "convergence_workbench.py").write_text("# stub\n", encoding="utf-8")

    pid_log = tmp_path / "spawned_pids.log"
    env_dir = tmp_path / "portal_env"
    env_dir.mkdir()
    stub_body = (
        "#!/usr/bin/env bash\n"
        f'echo "$$" >> "{pid_log}"\n'
        f'rec="{env_dir}/$(basename "$0")"\n'
        "for var in MLFLOW_DISABLE_TELEMETRY DAGSTER_DISABLE_TELEMETRY; do\n"
        '  printf \'%s=%s\\n\' "$var" "${!var-<unset>}"\n'
        'done >"$rec.env"\n'
        'if [ "$(basename "$0")" = marimo ]; then printf "%s" "${MAC_BROKER_PORTS-unset}" '
        '>"$rec.broker-ports"; fi\n'
        'if [ -f "${DAGSTER_HOME:-}/dagster.yaml" ]; then\n'
        '  cp "$DAGSTER_HOME/dagster.yaml" "$rec.dagster.yaml"\n'
        "fi\n"
        "trap 'exit 0' TERM INT\n"
        "sleep 30 &\n"
        "wait $!\n"
    )
    for name in (
        "zensical",
        "mlflow",
        "dagster-webserver",
        "optuna-dashboard",
        "inspect",
        "marimo",
    ):
        tool = host_repo / ".venv" / "bin" / name
        tool.write_text(stub_body, encoding="utf-8")
        tool.chmod(0o755)

    xerj_stub = fake_bin / "xerj"
    xerj_stub.write_text(stub_body, encoding="utf-8")
    xerj_stub.chmod(0o755)

    py_stub = host_repo / ".venv" / "bin" / "python"
    py_stub.write_text(
        f"#!/usr/bin/env bash\n"
        f'if [ "${{1:-}}" = "-c" ]; then\n'
        f'  case "${{2:-}}" in\n'
        f'    *"optuna.storages.RDBStorage"*) exit 0 ;;\n'
        f"  esac\n"
        f"fi\n"
        f'exec "{sys.executable}" "$@"\n',
        encoding="utf-8",
    )
    py_stub.chmod(0o755)

    offset = 410
    zensical_port = 8010 + offset
    count_file = tmp_path / "zensical_curl_count.txt"
    codes_literal = " ".join(zensical_codes)
    curl_stub = fake_bin / "curl"
    curl_stub.write_text(
        "#!/usr/bin/env bash\n"
        'url="${*: -1}"\n'
        f'if [[ "$url" == *":{zensical_port}/"* ]]; then\n'
        f"  codes=({codes_literal})\n"
        f"  idx=0\n"
        f'  if [ -f "{count_file}" ]; then\n'
        f'    idx="$(cat "{count_file}")"\n'
        f"  fi\n"
        f"  next=$((idx + 1))\n"
        f'  echo "$next" > "{count_file}"\n'
        '  if [ "$idx" -lt "${#codes[@]}" ]; then\n'
        '    printf "%s" "${codes[$idx]}"\n'
        "  else\n"
        '    printf "%s" "${codes[${#codes[@]}-1]}"\n'
        "  fi\n"
        "else\n"
        '  printf "200"\n'
        "fi\n",
        encoding="utf-8",
    )
    curl_stub.chmod(0o755)

    state_dir = tmp_path / "state"
    env = {
        **os.environ,
        "PATH": f"{fake_bin}:{os.environ.get('PATH', '')}",
        "MAC_BROKER_PORTS": "0",
        "CONVERGENCE_PORT_OFFSET": str(offset),
        "CONVERGENCE_SHARED_XERJ": "0",
    }
    return host_repo, state_dir, pid_log, count_file, env


def _assert_no_live_pids(pid_log: Path) -> None:
    if not pid_log.is_file():
        return
    for line in pid_log.read_text(encoding="utf-8").splitlines():
        raw = line.strip()
        if not raw:
            continue
        pid = int(raw)
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            continue
        except PermissionError:
            pytest.fail(f"Orphaned PID {pid} still alive after stop_services")
        pytest.fail(f"Orphaned PID {pid} still alive after stop_services")


def test_mac_host_script_stages_zensical_portal_and_guards_oscillation(tmp_path: Path) -> None:
    bash_bin = shutil.which("bash")
    assert bash_bin is not None
    host_text = (REPO_ROOT / "scripts" / "convergence_host.sh").read_text(encoding="utf-8")
    assert 'zensical_stage="$STATE_DIR/zensical-portal"' in host_text
    assert "consecutive_ready" in host_text
    assert 'rm -rf "$STATE_DIR/zensical-portal"' in host_text

    # 200 -> 404 (resets consecutive_ready) -> 200 x3 (passes) -> 200 (status_services)
    host_repo, state_dir, pid_log, count_file, env = _setup_mock_host_repo(
        tmp_path, ["200", "404", "200", "200", "200", "200"]
    )
    env.pop("MAC_BROKER_PORTS")
    host_script = str(host_repo / "scripts" / "convergence_host.sh")
    try:
        start_proc = subprocess.run(
            [bash_bin, host_script, "--state-dir", str(state_dir), "start"],
            cwd=str(host_repo),
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        assert start_proc.returncode == 0, start_proc.stderr or start_proc.stdout
        assert int(count_file.read_text(encoding="utf-8").strip()) == 6
        assert (state_dir / "zensical-portal" / "zensical.toml").is_file()
        assert (state_dir / "zensical-portal" / "docs" / "index.md").is_file()
        assert (tmp_path / "portal_env" / "marimo.broker-ports").read_text() == "0"
    finally:
        stop_proc = subprocess.run(
            [bash_bin, host_script, "--state-dir", str(state_dir), "stop"],
            cwd=str(host_repo),
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
    assert stop_proc.returncode == 0, stop_proc.stderr or stop_proc.stdout
    assert not (state_dir / "zensical-portal").exists()
    assert list(state_dir.glob("*.pid")) == []
    _assert_no_live_pids(pid_log)


def test_mac_host_script_cleans_up_when_status_fails_after_readiness(tmp_path: Path) -> None:
    bash_bin = shutil.which("bash")
    assert bash_bin is not None
    # 3 consecutive 200s satisfy readiness loop, then final status_services observes 404
    host_repo, state_dir, pid_log, count_file, env = _setup_mock_host_repo(
        tmp_path, ["200", "200", "200", "404"]
    )
    host_script = str(host_repo / "scripts" / "convergence_host.sh")
    try:
        start_proc = subprocess.run(
            [bash_bin, host_script, "--state-dir", str(state_dir), "start"],
            cwd=str(host_repo),
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        assert start_proc.returncode != 0
        assert "[ERROR]" in start_proc.stderr
        assert int(count_file.read_text(encoding="utf-8").strip()) == 4
        assert not (state_dir / "zensical-portal").exists()
        assert list(state_dir.glob("*.pid")) == []
        _assert_no_live_pids(pid_log)
    finally:
        subprocess.run(
            [bash_bin, host_script, "--state-dir", str(state_dir), "stop"],
            cwd=str(host_repo),
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )


def test_mac_host_script_starts_every_portal_with_upstream_telemetry_off(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bash_bin = shutil.which("bash")
    assert bash_bin is not None
    host_repo, state_dir, pid_log, _count_file, env = _setup_mock_host_repo(tmp_path, ["200"])
    # An inherited environment must not be able to switch upstream telemetry back on.
    env = {**env, "MLFLOW_DISABLE_TELEMETRY": "false", "DO_NOT_TRACK": "1"}
    env.pop("DAGSTER_DISABLE_TELEMETRY", None)
    host_script = str(host_repo / "scripts" / "convergence_host.sh")
    env_dir = tmp_path / "portal_env"
    seen: dict[str, dict[str, str]] = {}
    try:
        start_proc = subprocess.run(
            [bash_bin, host_script, "--state-dir", str(state_dir), "start"],
            cwd=str(host_repo),
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        assert start_proc.returncode == 0, start_proc.stderr or start_proc.stdout
        for portal in (
            "zensical",
            "mlflow",
            "dagster-webserver",
            "optuna-dashboard",
            "inspect",
            "marimo",
        ):
            lines = (env_dir / f"{portal}.env").read_text(encoding="utf-8").splitlines()
            seen[portal] = dict(line.split("=", 1) for line in lines)
        dagster_yaml_at_launch = env_dir / "dagster-webserver.dagster.yaml"
        assert dagster_yaml_at_launch.is_file(), "dagster.yaml must exist before Dagster starts"
        dagster_cfg = yaml.safe_load(dagster_yaml_at_launch.read_text(encoding="utf-8"))
    finally:
        stop_proc = subprocess.run(
            [bash_bin, host_script, "--state-dir", str(state_dir), "stop"],
            cwd=str(host_repo),
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
    assert stop_proc.returncode == 0, stop_proc.stderr or stop_proc.stdout
    _assert_no_live_pids(pid_log)

    for portal, portal_env in seen.items():
        assert portal_env["MLFLOW_DISABLE_TELEMETRY"] == "true", portal
        assert portal_env["DAGSTER_DISABLE_TELEMETRY"] != "<unset>", portal
    assert dagster_cfg["telemetry"]["enabled"] is False

    # The pinned packages must read those values as "telemetry off". Each control shows the
    # upstream default is still "on", so this cannot pass vacuously on a CI runner.
    for name in (
        "MLFLOW_DISABLE_TELEMETRY",
        "DO_NOT_TRACK",
        "DAGSTER_DISABLE_TELEMETRY",
        "BUILDKITE",
        "TF_BUILD",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(mlflow_telemetry_utils, "_IS_IN_CI_ENV_OR_TESTING", False)
    assert mlflow_telemetry_utils.is_telemetry_disabled() is False
    assert dagster_telemetry_upload.is_running_in_test() is False

    monkeypatch.setenv("MLFLOW_DISABLE_TELEMETRY", seen["mlflow"]["MLFLOW_DISABLE_TELEMETRY"])
    monkeypatch.setenv(
        "DAGSTER_DISABLE_TELEMETRY", seen["dagster-webserver"]["DAGSTER_DISABLE_TELEMETRY"]
    )
    assert mlflow_telemetry_utils.is_telemetry_disabled() is True
    assert dagster_telemetry_upload.is_running_in_test() is True

    monkeypatch.setenv("DAGSTER_HOME", str(host_repo / "dagster_home"))
    with DagsterInstance.get() as instance:
        assert not instance.is_ephemeral
        assert instance.telemetry_enabled is False


def test_agents_md_charter_pillars_overlay_budgets_and_negative_controls(tmp_path: Path) -> None:
    agents_text = (REPO_ROOT / "AGENTS.md").read_text(encoding="utf-8")
    assert len(agents_text.splitlines()) <= 45
    assert len(agents_text) <= 1600
    assert "<!--" not in agents_text

    # All 4 Cross-Plane SOTA Charter pillars + preserved Rule 7 trading boundary
    for token in (
        "Upstream-First Autonomy",
        "irreducible human gates",
        "Delete-to-Add",
        "AGENTS.md <= 45",
        "<= 1,600",
        "Anti-False-Green",
        "verbatim",
        "exit codes",
        "handoff prose",
        "Never read/emit secrets",
        "127.0.0.1",
        "MAC_BROKER_PORTS=0",
        "network_mode: none",
        "tier0.conviction-universe-rank.v1 <= 2026-10-15",
    ):
        assert token in agents_text, f"AGENTS.md missing charter token: {token}"

    for rule_file in sorted((REPO_ROOT / "rules").glob("*.md")):
        assert rule_file.stat().st_size <= 24_000, rule_file.name

    for skill_md in sorted((REPO_ROOT / ".agents" / "skills").glob("*/SKILL.md")):
        frontmatter = yaml.safe_load(skill_md.read_text(encoding="utf-8").split("---", 2)[1])
        assert len(str(frontmatter.get("description", ""))) <= 1024, skill_md.parent.name

    tmpl_text = (REPO_ROOT / "templates" / "isolated_workspace" / "AGENTS.md.tmpl").read_text(
        encoding="utf-8"
    )
    assert len(tmpl_text.splitlines()) <= 45
    assert len(tmpl_text) <= 1600
    assert "<!--" not in tmpl_text
    for token in ("Upstream-First Autonomy", "Delete-to-Add", "Anti-False-Green", "secrets"):
        assert token in tmpl_text, f"AGENTS.md.tmpl missing charter token: {token}"

    # Negative controls: audit must fail closed on line overflow, char overflow, and HTML comments
    for label, target_rel, bad_content in (
        ("line_overflow", "AGENTS.md", "\n".join(f"line {i}" for i in range(46)) + "\n"),
        ("char_overflow", "AGENTS.md", "a" * 1601),
        ("html_comment", "AGENTS.md", "# Rules\n<!-- hidden -->\n"),
        (
            "tmpl_html_comment",
            "templates/isolated_workspace/AGENTS.md.tmpl",
            "# Rules\n<!-- hidden -->\n",
        ),
    ):
        repo = _copy_audit_workspace(tmp_path / label)
        (repo / target_rel).write_text(bad_content, encoding="utf-8")
        errs = run_audit(repo)
        assert any(target_rel in msg and "budget" in msg for msg in errs), (label, errs)
