# Dual-Machine Self-Hosted Convergence Topology

This repository hosts the convergence portals across **two workstation profiles** while banning public binds (`0.0.0.0` host-exposed ports) and banning all broker listeners on the portable Mac (`MAC_BROKER_PORTS=0`).

## 1. Stationary Linux / Noesis Docker Compose (`docker/compose.convergence.yml`)

Brings up **10 published loopback-bound portals (`127.0.0.1`)** plus **1 internal background coordinator** (`dagster-daemon`, zero published ports) and the **`--profile sandbox` air-gapped evolutionary runner** (`evolution-sandbox`). Every published host port is parameterized as `127.0.0.1:${CONVERGENCE_<SVC>_PORT:-<default>}:<container_port>`:

| Compose Service | Host Port Env Var | Default Host Port | Container Port | Notes |
|---|---|---:|---:|---|
| `mlflow` | `CONVERGENCE_MLFLOW_PORT` | `5000` | `5000` | Parameterized `--allowed-hosts` & `--cors-allowed-origins` |
| `optuna-dashboard` | `CONVERGENCE_OPTUNA_PORT` | `8080` | `8080` | Depends on `mlflow` |
| `dagster-webserver` | `CONVERGENCE_DAGSTER_PORT` | `3000` | `3000` | Connects internally to `http://mlflow:5000` and `http://xerj:9200` |
| `dagster-daemon` | — | — | — | Background coordinator; zero published ports |
| `inspect-view` | `CONVERGENCE_INSPECT_PORT` | `7575` | `7575` | Uses `--unsafe-allow-unauthenticated`, `--trusted-host inspect-view:7575`, and parameterized `--trusted-origin` for loopback host access |
| `marimo` | `CONVERGENCE_MARIMO_PORT` | `2718` | `2718` | Reactive Marimo workbench |
| `zensical` | `CONVERGENCE_ZENSICAL_PORT` | `8010` | `8000` | Strict documentation portal |
| `telemetry-exporter` | `CONVERGENCE_TELEMETRY_PORT` | `9464` | `9464` | Scraped by `prometheus` (`telemetry-exporter:9464`) |
| `prometheus` | `CONVERGENCE_PROMETHEUS_PORT` | `9090` | `9090` | Configured via `docker/prometheus.yml` |
| `grafana` | `CONVERGENCE_GRAFANA_PORT` | `3001` | `3000` | Provisioned Prometheus datasource `http://prometheus:9090` |
| `xerj` | `CONVERGENCE_XERJ_PORT` | `9200` | `9200` | Stores data in `../artifacts/xerj-data` |
| `evolution-sandbox` | — | — | — | `--profile sandbox`, zero published ports |

```bash
docker compose -f docker/compose.convergence.yml up -d
docker compose -f docker/compose.convergence.yml --profile sandbox run --rm evolution-sandbox
```

Security posture of `evolution-sandbox`:
- `profiles: ["sandbox"]`
- `network_mode: "none"`
- `read_only: true` with `tmpfs: ["/tmp"]`
- `cap_drop: ["ALL"]` and `security_opt: ["no-new-privileges:true"]`
- Non-root UID/GID `1000:1000` and narrowed read-only topics mount `../topics:/workspace/topics:ro`
- Pre-installed locked `uv.lock` evolution extra (`shinka-evolve`, `skydiscover`, `gepa`, `pydantic-monty`)

### Offline & CI Compose Validation

- **Local offline validation** (`scripts/convergence_audit.py::validate_compose` + `src/sota_convergence/manifest.py`): validates Compose YAML via `PyYAML` + `Pydantic v2` (`extra="forbid"`), `depends_on` acyclic targets, declared volumes, bind-mount confinement and `Dockerfile.*` presence, parameterized `127.0.0.1:` port uniqueness and broker-port exclusion, `evolution-sandbox` air-gap flags, and cross-file alignment across `mlflow`, `inspect-view`, `docker/prometheus.yml`, and `docker/grafana/provisioning/datasources/prometheus.yml`.
- **CI validation** (`.github/workflows/convergence-ci.yml`): runs `docker compose -f docker/compose.convergence.yml config --quiet` under both default and overridden (`CONVERGENCE_MLFLOW_PORT=5150 CONVERGENCE_INSPECT_PORT=7675`) port settings.

## 2. Portable Mac M5 Max Loopback Host (`scripts/convergence_host.sh`)

Manages **7 native portals** directly inside the `uv` Python 3.13 environment without requiring Docker Desktop, and coexists cleanly alongside live `tier0-quant` portals:

```bash
CONVERGENCE_PORT_OFFSET=100 bash scripts/convergence_host.sh start
CONVERGENCE_PORT_OFFSET=100 bash scripts/convergence_host.sh status
CONVERGENCE_PORT_OFFSET=100 bash scripts/convergence_host.sh index-xerj --yes
CONVERGENCE_PORT_OFFSET=100 bash scripts/convergence_host.sh stop
```

Coexistence controls & guardrails:
- `CONVERGENCE_PORT_OFFSET` (default `0`, integer `0..56335`): shifts `zensical` (`8010`), `mlflow` (`5050`), `dagster` (`3000`), `optuna` (`8080`), `inspect` (`7575`), and `marimo` (`2718`). Rejects broker ports (`4001, 4002, 7496, 7497, 8796, 8798`), macOS AirPlay ports (`5000, 7000`), duplicate ports, and occupied non-shared ports before creating state files.
- `CONVERGENCE_SHARED_XERJ` (default `1`): reuses an already-healthy shared `XERJ` daemon on `127.0.0.1:9200` without owning or killing its PID (`CONVERGENCE_SHARED_XERJ=0` binds `9200 + CONVERGENCE_PORT_OFFSET`).
- `CONVERGENCE_XERJ_PREFIX` (default `convergence`): namespaces indexed convergence corpora under `convergence-*` via `index-xerj` (forwarding `"$@"` directly to `xerj autoindex` without creating `$STATE_DIR`).
- `CONVERGENCE_STATE_DIR` / `--state-dir`: overrides the host PID/log directory (default `artifacts/convergence-hosts`).
- `MAC_BROKER_PORTS=0`: verifies zero TCP listeners across broker ports on every `start`, `status`, and `index-xerj`.
- Safe shutdown (`stop`): stops **only** processes whose `$STATE_DIR/<svc>.pid` is verified via `ps` command ownership against the repository root (plus their child worker processes), never port-wide kills.
- Pre-initializes `optuna.db` schema via `optuna.storages.RDBStorage` prior to launching `optuna-dashboard` and clamps BLAS/Rayon/Polars/Tokio thread pools.
