# Dual-Machine Self-Hosted Convergence Topology

This repository natively hosts the convergence portals across **two workstation profiles** while banning public binds (`0.0.0.0` host-exposed ports) and banning all broker listeners on the portable Mac (`MAC_BROKER_PORTS=0`).

## 1. Stationary Linux / Noesis Docker Compose (`docker/compose.convergence.yml`)

Brings up **11 loopback-bound portals (`127.0.0.1`)** plus the **`--profile sandbox` air-gapped evolutionary runner**:

```bash
docker compose -f docker/compose.convergence.yml up -d
docker compose -f docker/compose.convergence.yml --profile sandbox run --rm evolution-sandbox
```

Security posture of `evolution-sandbox`:
- `network_mode: "none"`
- `read_only: true` with `tmpfs: ["/tmp"]`
- `cap_drop: ["ALL"]` and `security_opt: ["no-new-privileges:true"]`
- Non-root UID/GID `1000:1000`
- Pre-installed `shinka-evolve`, `skydiscover`, `gepa`, and `pydantic-monty`

## 2. Portable Mac M5 Max Loopback Host (`scripts/convergence_host.sh`)

Manages **7 native portals** directly inside the `uv` Python 3.13 environment without requiring Docker Desktop:

```bash
bash scripts/convergence_host.sh start
bash scripts/convergence_host.sh status
bash scripts/convergence_host.sh stop
```

Guardrails enforced on every `start` and `status`:
- Verifies zero TCP listeners across broker ports (`MAC_BROKER_PORTS=0`).
- Clamps BLAS/Rayon/Polars/Tokio thread pools to avoid oversubscription.
- Serves `mlflow` on `127.0.0.1:5050` (avoiding macOS AirPlay on `:5000`).
- Serves `zensical (:8010)`, `dagster (:3000)`, `optuna (:8080)`, `inspect (:7575)`, `marimo (:2718)`, and `xerj (:9200)`.
