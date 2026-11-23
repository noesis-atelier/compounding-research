Manage dual-machine self-hosted convergence portals safely:

- **Mac M5 Max Coexistence (`OFFSET=200` default, `MAC_BROKER_PORTS=0`):**
  - `make up`: Start all `7` loopback portals (`zensical :8210`, `mlflow :5250`, `dagster :3200`, `optuna :8280`, `inspect :7775`, `marimo :2918`, shared `xerj :9200`) without disrupting `tier0-quant` or test offsets.
  - `make status`: Check HTTP health across all `7` portals and verify `MAC_BROKER_PORTS=0`.
  - `make index`: Autoindex repository into `XERJ :9200` under `--prefix convergence`.
  - `make down`: Stop only `sota-research-convergence` PIDs tracked under `artifacts/convergence-hosts/`.
- **Linux / Noesis Container Stack (`docker/compose.convergence.yml`):**
  - `docker compose -f docker/compose.convergence.yml up -d` (`11` loopback portals incl. Prometheus `:9090` + Grafana `:3001`).
  - `docker compose -f docker/compose.convergence.yml --profile sandbox run --rm evolution-sandbox` (`network_mode: none`, `read_only: true`, `cap_drop: [ALL]`).
