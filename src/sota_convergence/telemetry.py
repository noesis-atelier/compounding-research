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
_SPECS = (
    ("convergence_adr_count", "convergence.adr.count", "adr_count"),
    ("convergence_manifest_valid", "convergence.manifest.valid", "manifest_valid"),
    ("convergence_plane_winners_total", "convergence.plane.winners.total", "plane_winners_total"),
    ("convergence_src_loc_total", "convergence.src.loc.total", "src_loc_total"),
)
_MEM_KINDS = (
    (MemoryKind.IDEATION.value, "ideation_records"),
    (MemoryKind.EXPERIMENTATION.value, "experimentation_records"),
)


def _create_otel_gauges(provider: MeterProvider):
    m = provider.get_meter("sota_convergence.telemetry")
    return tuple(m.create_gauge(ot) for _, ot, _ in _SPECS) + (
        m.create_gauge("convergence.memory.records.total"),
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
        m, v = build_convergence_manifest(repo_root), verify_convergence_manifest(repo_root)
        ledger = DualMemoryLedger(repo_root / "artifacts" / "memory")
        snap = {
            "adr_count": int(m["adrs"]["count"]),
            "manifest_valid": 1 if not v else 0,
            "plane_winners_total": sum(len(p["winners"]) for p in m["planes"].values()),
            "src_loc_total": int(m["src_loc"]["total"]),
            "ideation_records": len(ledger.load(MemoryKind.IDEATION)),
            "experimentation_records": len(ledger.load(MemoryKind.EXPERIMENTATION)),
        }
        for attr in ("adr_count", "manifest_valid", "src_loc_total"):
            span.set_attribute(f"convergence.{attr}", snap[attr])
        gs = _DEFAULT_OTEL_GAUGES if meter_provider is None else _create_otel_gauges(meter_provider)
        for g, (prom_name, _, key) in zip(gs[:4], _SPECS, strict=True):
            g.set(snap[key])
            Gauge(prom_name, prom_name, registry=reg).set(snap[key])
        mg = Gauge("convergence_memory_records_total", "Dual memory", ["kind"], registry=reg)
        for kind, key in _MEM_KINDS:
            gs[4].set(snap[key], {"kind": kind})
            mg.labels(kind=kind).set(snap[key])
    return snap


class _ConvergenceCollector(Collector):
    def __init__(self, repo_root: Path) -> None:
        self.repo_root = repo_root

    def collect(self) -> Iterator[GaugeMetricFamily]:
        snap = collect_convergence_metrics(self.repo_root)
        for prom_name, _, key in _SPECS:
            yield GaugeMetricFamily(prom_name, prom_name, value=snap[key])
        mem = GaugeMetricFamily("convergence_memory_records_total", "Dual memory", labels=["kind"])
        for kind, key in _MEM_KINDS:
            mem.add_metric([kind], snap[key])
        yield mem


def main() -> None:
    """Serve convergence telemetry over Prometheus HTTP exporter."""
    repo_root = Path(os.environ.get("CONVERGENCE_REPO_ROOT", Path(__file__).resolve().parents[2]))
    host = os.environ.get("CONVERGENCE_METRICS_HOST", "127.0.0.1")
    port = int(os.environ.get("CONVERGENCE_METRICS_PORT", "9464"))
    reg = CollectorRegistry()
    reg.register(_ConvergenceCollector(repo_root))
    start_http_server(port=port, addr=host, registry=reg)
    threading.Event().wait()


if __name__ == "__main__":
    main()
