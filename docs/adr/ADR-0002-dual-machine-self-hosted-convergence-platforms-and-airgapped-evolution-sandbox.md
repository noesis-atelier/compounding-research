# ADR-0002: Dual-Machine Self-Hosted Convergence Platforms & Air-Gapped Evolution Sandbox

- **Status:** Accepted
- **Date:** 2026-11-22
- **Extends:** [ADR-0001](ADR-0001-seven-plane-sota-research-convergence-architecture.md)

## Context and Problem Statement

Hosting a modern convergence stack requires real self-hosted infrastructure for experiment tracking, asset orchestration, interactive notebooks, ADR publishing, RAG memory, and telemetry—while protecting workstation security and ensuring portable laptops never open trading broker ports.

## Considered Options

- **Option 1 (Rejected):** Cloud-only SaaS hosting or unisolated host-network execution — leaks private research telemetry, breaks Mac/Noesis parity, and risks host privilege escalation during evolutionary code search.
- **Option 2 (Rejected):** Custom web portals built with `fastapi`/`streamlit`/`gradio` — violates `P6.rejected_overlaps` and bloats repository LOC with bespoke UI maintenance.
- **Option 3 (Chosen):** Parity-checked **Dual-Machine Self-Hosted Topology** (`docker/compose.convergence.yml` loopback-only portals + air-gapped `evolution-sandbox` with `network_mode: "none"` and exact `../topics:/workspace/topics:ro` mount, paired with native Mac `scripts/convergence_host.sh` enforcing `MAC_BROKER_PORTS=0`).

## Decision Outcome

Provide **two parity-checked self-hosted topologies**:

1. **Containerized Linux/Noesis Topology (`docker/compose.convergence.yml`):**
   - Hosts **10 published loopback-only (`127.0.0.1`) portals** (`mlflow`, `optuna-dashboard`, `dagster-webserver`, `inspect-view`, `marimo`, `zensical`, `telemetry-exporter`, `prometheus`, `grafana`, `xerj`) plus **1 internal portless daemon** (`dagster-daemon`) running unmodified upstream software as non-root `1000:1000`.
   - Isolates evolutionary search (`shinka-evolve`, `skydiscover`, `gepa`, `pydantic-monty`) inside the `--profile sandbox` `evolution-sandbox` service configured with `network_mode: "none"`, `read_only: true`, `cap_drop: ["ALL"]`, `security_opt: ["no-new-privileges:true"]`, narrowed read-only mount `../topics:/workspace/topics:ro`, and ephemeral `/tmp` tmpfs.
2. **Native Mac Loopback Topology (`scripts/convergence_host.sh`):**
   - Hosts 7 native loopback portals (`zensical :8010`, `mlflow :5050`, `dagster :3000`, `optuna :8080`, `inspect :7575`, `marimo :2718`, `xerj :9200`) with thread-pool clamping and a fail-closed `MAC_BROKER_PORTS=0` check across broker TCP ports.

### Consequences

- **Positive:** Identical workflow visibility across headless Linux servers and macOS Apple Silicon workstations with zero custom HTML/JS server code.
- **Safeguards:** `verify_convergence_manifest` mechanically asserts loopback port bindings, `evolution-sandbox` air-gapping, and the `MAC_BROKER_PORTS=0` check.
