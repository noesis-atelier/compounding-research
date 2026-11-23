"""Official Prometheus client & OpenTelemetry SDK exporter for convergence telemetry."""

from __future__ import annotations

import os
import threading
from collections.abc import Iterator
from pathlib import Path

from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider
from prometheus_client import CollectorRegistry, Gauge, start_http_server
from prometheus_client.core import GaugeMetricFamily
from prometheus_client.registry import Collector

from sota_convergence.contracts import MemoryKind
from sota_convergence.manifest import build_convergence_manifest, verify_convergence_manifest
from sota_convergence.ratchet import DualMemoryLedger

_OTEL_READER = InMemoryMetricReader()
_OTEL_METER_PROVIDER = MeterProvider(metric_readers=[_OTEL_READER])
_OTEL_TRACER_PROVIDER = TracerProvider()
_PROM_SPECS = (
    ("convergence_adr_count", "Bounded MADR 4.0 ADR count", "adr_count"),
    ("convergence_manifest_valid", "1 if manifest valid else 0", "manifest_valid"),
    ("convergence_plane_winners_total", "Disjoint winners across P1-P7", "plane_winners_total"),
    ("convergence_src_loc_total", "Production Python LOC under ratchet", "src_loc_total"),
)


def _create_otel_gauges(provider: MeterProvider):
    meter = provider.get_meter("sota_convergence.telemetry")
    return (
        meter.create_gauge("convergence.adr.count"),
        meter.create_gauge("convergence.manifest.valid"),
        meter.create_gauge("convergence.plane.winners.total"),
        meter.create_gauge("convergence.src.loc.total"),
        meter.create_gauge("convergence.memory.records.total"),
    )


_DEFAULT_OTEL_GAUGES = _create_otel_gauges(_OTEL_METER_PROVIDER)


def collect_convergence_metrics(
    repo_root: Path,
    registry: CollectorRegistry | None = None,
    *,
    meter_provider: MeterProvider | None = None,
    tracer_provider: TracerProvider | None = None,
) -> dict[str, int]:
    """Collect structural, ADR, LOC, and dual-memory metrics into Prometheus and OTel."""
    reg = registry if registry is not None else CollectorRegistry()
    tracer = (tracer_provider or _OTEL_TRACER_PROVIDER).get_tracer("sota_convergence.telemetry")
    with tracer.start_as_current_span("convergence.telemetry.collect") as span:
        manifest = build_convergence_manifest(repo_root)
        violations = verify_convergence_manifest(repo_root)
        ledger = DualMemoryLedger(repo_root / "artifacts" / "memory")
        snap = {
            "adr_count": int(manifest["adrs"]["count"]),
            "manifest_valid": 1 if not violations else 0,
            "plane_winners_total": sum(len(p["winners"]) for p in manifest["planes"].values()),
            "src_loc_total": int(manifest["src_loc"]["total"]),
            "ideation_records": len(ledger.load(MemoryKind.IDEATION)),
            "experimentation_records": len(ledger.load(MemoryKind.EXPERIMENTATION)),
        }
        span.set_attribute("convergence.adr_count", snap["adr_count"])
        span.set_attribute("convergence.manifest_valid", snap["manifest_valid"])
        span.set_attribute("convergence.src_loc_total", snap["src_loc_total"])

        adr_g, val_g, win_g, loc_g, mem_g = (
            _DEFAULT_OTEL_GAUGES if meter_provider is None else _create_otel_gauges(meter_provider)
        )
        adr_g.set(snap["adr_count"])
        val_g.set(snap["manifest_valid"])
        win_g.set(snap["plane_winners_total"])
        loc_g.set(snap["src_loc_total"])
        mem_g.set(snap["ideation_records"], {"kind": MemoryKind.IDEATION.value})
        mem_g.set(snap["experimentation_records"], {"kind": MemoryKind.EXPERIMENTATION.value})

        for prom_name, doc, key in _PROM_SPECS:
            Gauge(prom_name, doc, registry=reg).set(snap[key])
        mem_gauge = Gauge(
            "convergence_memory_records_total",
            "Dual persistent memory records by kind",
            ["kind"],
            registry=reg,
        )
        mem_gauge.labels(kind=MemoryKind.IDEATION.value).set(snap["ideation_records"])
        mem_gauge.labels(kind=MemoryKind.EXPERIMENTATION.value).set(snap["experimentation_records"])
    return snap


class _ConvergenceCollector(Collector):
    def __init__(self, repo_root: Path) -> None:
        self.repo_root = repo_root

    def collect(self) -> Iterator[GaugeMetricFamily]:
        snap = collect_convergence_metrics(self.repo_root)
        for prom_name, doc, key in _PROM_SPECS:
            yield GaugeMetricFamily(prom_name, doc, value=snap[key])
        mem = GaugeMetricFamily(
            "convergence_memory_records_total",
            "Dual persistent memory records by kind",
            labels=["kind"],
        )
        mem.add_metric([MemoryKind.IDEATION.value], snap["ideation_records"])
        mem.add_metric([MemoryKind.EXPERIMENTATION.value], snap["experimentation_records"])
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
