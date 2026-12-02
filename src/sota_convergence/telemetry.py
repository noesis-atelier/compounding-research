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
_KEYS = ("adr_count", "manifest_valid", "plane_winners_total", "src_loc_total")
_SPECS = tuple((f"convergence_{k}", f"convergence.{k.replace('_', '.')}", k) for k in _KEYS)
_MEM_KINDS = tuple((k.value, f"{k.value.lower()}_records") for k in MemoryKind)


def _create_otel_gauges(provider: MeterProvider):
    m = provider.get_meter("sota_convergence.telemetry")
    return (
        *(m.create_gauge(ot) for _, ot, _ in _SPECS),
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
    tr = (tracer_provider or _OTEL_TRACER_PROVIDER).get_tracer("sota_convergence.telemetry")
    with tr.start_as_current_span("convergence.telemetry.collect") as span:
        m, v = build_convergence_manifest(repo_root), verify_convergence_manifest(repo_root)
        lg = DualMemoryLedger(repo_root / "artifacts/memory")
        snap = {
            "adr_count": int(m["adrs"]["count"]),
            "manifest_valid": int(not v),
            "plane_winners_total": sum(len(p["winners"]) for p in m["planes"].values()),
            "src_loc_total": int(m["src_loc"]["total"]),
            "ideation_records": len(lg.load(MemoryKind.IDEATION)),
            "experimentation_records": len(lg.load(MemoryKind.EXPERIMENTATION)),
        }
        for a in ("adr_count", "manifest_valid", "src_loc_total"):
            span.set_attribute(f"convergence.{a}", snap[a])
        gs = _DEFAULT_OTEL_GAUGES if meter_provider is None else _create_otel_gauges(meter_provider)
        for g, (pn, _, key) in zip(gs[:4], _SPECS, strict=True):
            g.set(snap[key])
            Gauge(pn, pn, registry=reg).set(snap[key])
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
        for pn, _, key in _SPECS:
            yield GaugeMetricFamily(pn, pn, value=snap[key])
        mem = GaugeMetricFamily("convergence_memory_records_total", "Dual memory", labels=["kind"])
        for kind, key in _MEM_KINDS:
            mem.add_metric([kind], snap[key])
        yield mem


def main() -> None:
    """Serve convergence telemetry over Prometheus HTTP exporter."""
    root = Path(os.environ.get("CONVERGENCE_REPO_ROOT", Path(__file__).resolve().parents[2]))
    host, port = (
        os.environ.get("CONVERGENCE_METRICS_HOST", "127.0.0.1"),
        int(os.environ.get("CONVERGENCE_METRICS_PORT", "9464")),
    )
    reg = CollectorRegistry()
    reg.register(_ConvergenceCollector(root))
    start_http_server(port=port, addr=host, registry=reg)
    threading.Event().wait()


if __name__ == "__main__":
    main()
