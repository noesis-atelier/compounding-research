"""Integration tests for manifest parity, Dagster, Prometheus, Inspect AI, and hosting."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest
import yaml
from dagster import MaterializeResult
from evals.convergence_eval import convergence_governance_eval
from inspect_ai import eval as inspect_eval
from prometheus_client import CollectorRegistry

from sota_convergence.definitions import (
    architecture_adr_gate_asset,
    convergence_manifest_asset,
    defs,
    dual_memory_snapshot_asset,
    general_research_ratchet_asset,
    trading_track_gate_asset,
)
from sota_convergence.manifest import build_convergence_manifest, verify_convergence_manifest
from sota_convergence.telemetry import collect_convergence_metrics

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
    assert snapshot["adr_count"] == 4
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
    for name in expected_core:
        for port_entry in services[name].get("ports", []):
            assert str(port_entry).startswith("127.0.0.1:")

    sandbox = services["evolution-sandbox"]
    assert sandbox["profiles"] == ["sandbox"]
    assert sandbox["network_mode"] == "none"
    assert sandbox["read_only"] is True
    assert sandbox["cap_drop"] == ["ALL"]
    assert "no-new-privileges:true" in sandbox["security_opt"]
    assert sandbox["user"] == "1000:1000"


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


def test_inspect_ai_governance_eval_passes_100_percent(tmp_path: Path) -> None:
    logs = inspect_eval(
        convergence_governance_eval(),
        model="mockllm/model",
        log_dir=str(tmp_path / "inspect-logs"),
    )
    assert len(logs) == 1
    assert logs[0].status == "success"
    assert logs[0].results is not None
    assert logs[0].results.completed_samples == 4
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
