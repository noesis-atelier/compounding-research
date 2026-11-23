"""Official Prometheus client exporter for hosted convergence governance metrics."""

from __future__ import annotations

import os
import threading
from collections.abc import Iterator
from pathlib import Path

from prometheus_client import CollectorRegistry, Gauge, start_http_server
from prometheus_client.core import GaugeMetricFamily
from prometheus_client.registry import Collector

from sota_convergence.contracts import MemoryKind
from sota_convergence.manifest import build_convergence_manifest, verify_convergence_manifest
from sota_convergence.ratchet import DualMemoryLedger


def collect_convergence_metrics(
    repo_root: Path,
    registry: CollectorRegistry | None = None,
) -> dict[str, int]:
    """Collect structural, ADR, LOC, and dual-memory metrics into a Prometheus registry."""
    reg = registry if registry is not None else CollectorRegistry()
    manifest = build_convergence_manifest(repo_root)
    violations = verify_convergence_manifest(repo_root)
    ledger = DualMemoryLedger(repo_root / "artifacts" / "memory")

    adr_count = int(manifest["adrs"]["count"])
    src_loc = int(manifest["src_loc"]["total"])
    winners_total = sum(len(p["winners"]) for p in manifest["planes"].values())
    manifest_valid = 1 if len(violations) == 0 else 0
    ideation_count = len(ledger.load(MemoryKind.IDEATION))
    experimentation_count = len(ledger.load(MemoryKind.EXPERIMENTATION))

    Gauge("convergence_adr_count", "Bounded MADR 4.0 ADR count", registry=reg).set(adr_count)
    Gauge("convergence_manifest_valid", "1 if manifest valid else 0", registry=reg).set(
        manifest_valid
    )
    Gauge(
        "convergence_plane_winners_total",
        "Disjoint winners across P1-P7 convergence planes",
        registry=reg,
    ).set(winners_total)
    Gauge("convergence_src_loc_total", "Production Python LOC under ratchet", registry=reg).set(
        src_loc
    )
    mem_gauge = Gauge(
        "convergence_memory_records_total",
        "Dual persistent memory records by kind",
        ["kind"],
        registry=reg,
    )
    mem_gauge.labels(kind=MemoryKind.IDEATION.value).set(ideation_count)
    mem_gauge.labels(kind=MemoryKind.EXPERIMENTATION.value).set(experimentation_count)

    return {
        "adr_count": adr_count,
        "manifest_valid": manifest_valid,
        "plane_winners_total": winners_total,
        "src_loc_total": src_loc,
        "ideation_records": ideation_count,
        "experimentation_records": experimentation_count,
    }


class _ConvergenceCollector(Collector):
    def __init__(self, repo_root: Path) -> None:
        self.repo_root = repo_root

    def collect(self) -> Iterator[GaugeMetricFamily]:
        snapshot = collect_convergence_metrics(self.repo_root)
        yield GaugeMetricFamily(
            "convergence_adr_count",
            "Bounded MADR 4.0 ADR count",
            value=snapshot["adr_count"],
        )
        yield GaugeMetricFamily(
            "convergence_manifest_valid",
            "1 if manifest valid else 0",
            value=snapshot["manifest_valid"],
        )
        yield GaugeMetricFamily(
            "convergence_plane_winners_total",
            "Disjoint winners across P1-P7 convergence planes",
            value=snapshot["plane_winners_total"],
        )
        yield GaugeMetricFamily(
            "convergence_src_loc_total",
            "Production Python LOC under ratchet",
            value=snapshot["src_loc_total"],
        )
        mem = GaugeMetricFamily(
            "convergence_memory_records_total",
            "Dual persistent memory records by kind",
            labels=["kind"],
        )
        mem.add_metric([MemoryKind.IDEATION.value], snapshot["ideation_records"])
        mem.add_metric([MemoryKind.EXPERIMENTATION.value], snapshot["experimentation_records"])
        yield mem


def main() -> None:
    """Serve convergence telemetry over Prometheus HTTP exporter."""
    repo_root = Path(os.environ.get("CONVERGENCE_REPO_ROOT", Path(__file__).resolve().parents[2]))
    host = os.environ.get("CONVERGENCE_METRICS_HOST", "127.0.0.1")
    port = int(os.environ.get("CONVERGENCE_METRICS_PORT", "9464"))
    registry = CollectorRegistry()
    registry.register(_ConvergenceCollector(repo_root))
    start_http_server(port=port, addr=host, registry=registry)
    threading.Event().wait()


if __name__ == "__main__":
    main()
