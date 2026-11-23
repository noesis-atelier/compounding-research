#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export PATH="$HOME/.local/bin:$PATH"

if [ "${CONVERGENCE_UNBOUNDED_THREADS:-0}" != "1" ]; then
  _conv_clamp_int() {
    case "${1:-}" in
      ''|*[!0-9]*) printf '%s' "$2" ;;
      *)
        if [ "$1" -le 0 ] || [ "$1" -gt "$3" ]; then
          printf '%s' "$2"
        else
          printf '%s' "$1"
        fi
        ;;
    esac
  }

  OMP_NUM_THREADS="$(_conv_clamp_int "${OMP_NUM_THREADS:-}" 4 8)"
  OPENBLAS_NUM_THREADS="$(_conv_clamp_int "${OPENBLAS_NUM_THREADS:-}" 4 8)"
  MKL_NUM_THREADS="$(_conv_clamp_int "${MKL_NUM_THREADS:-}" 4 8)"
  NUMEXPR_NUM_THREADS="$(_conv_clamp_int "${NUMEXPR_NUM_THREADS:-}" 4 8)"
  TOKIO_WORKER_THREADS="$(_conv_clamp_int "${TOKIO_WORKER_THREADS:-}" 4 8)"
  GOMAXPROCS="$(_conv_clamp_int "${GOMAXPROCS:-}" 4 8)"
  UV_THREADPOOL_SIZE="$(_conv_clamp_int "${UV_THREADPOOL_SIZE:-}" 4 8)"
  NUMBA_NUM_THREADS="$(_conv_clamp_int "${NUMBA_NUM_THREADS:-}" 4 8)"
  POLARS_MAX_THREADS="$(_conv_clamp_int "${POLARS_MAX_THREADS:-}" 8 12)"
  RAYON_NUM_THREADS="$(_conv_clamp_int "${RAYON_NUM_THREADS:-}" 8 12)"
  export OMP_NUM_THREADS OPENBLAS_NUM_THREADS MKL_NUM_THREADS NUMEXPR_NUM_THREADS \
    TOKIO_WORKER_THREADS GOMAXPROCS UV_THREADPOOL_SIZE NUMBA_NUM_THREADS \
    POLARS_MAX_THREADS RAYON_NUM_THREADS
  unset -f _conv_clamp_int
fi

export OMP_WAIT_POLICY="${OMP_WAIT_POLICY:-PASSIVE}"
export GOMP_SPINCOUNT="${GOMP_SPINCOUNT:-0}"
export MLFLOW_SERVER_ENABLE_JOB_EXECUTION="${MLFLOW_SERVER_ENABLE_JOB_EXECUTION:-false}"
export TOKENIZERS_PARALLELISM="${TOKENIZERS_PARALLELISM:-false}"

STATE_DIR="$REPO_ROOT/artifacts/convergence-hosts"
SERVICES="zensical mlflow dagster optuna inspect marimo xerj"

service_port() {
  case "$1" in
    zensical) echo "8010" ;;
    mlflow) echo "5050" ;;
    dagster) echo "3000" ;;
    optuna) echo "8080" ;;
    inspect) echo "7575" ;;
    marimo) echo "2718" ;;
    xerj) echo "9200" ;;
    *) return 1 ;;
  esac
}

check_broker_ports() {
  local active rc=0
  if ! command -v lsof >/dev/null 2>&1; then
    echo "[ERROR] lsof missing; refusing unverified MAC_BROKER_PORTS=0" >&2
    return 1
  fi
  active="$(lsof -nP -iTCP:4001 -iTCP:4002 -iTCP:7496 -iTCP:7497 -iTCP:8798 -iTCP:8796 -sTCP:LISTEN 2>/dev/null)" || rc=$?
  if [ "$rc" -gt 1 ]; then
    echo "[ERROR] lsof failed (rc=$rc); refusing unverified MAC_BROKER_PORTS=0" >&2
    return 1
  fi
  if [ -n "$active" ]; then
    echo "[ERROR] MAC_BROKER_PORTS != 0 (refusing non-zero broker port listeners on Mac):" >&2
    echo "$active" >&2
    return 1
  fi
  return 0
}

port_pids() {
  local port="$1"
  lsof -tiTCP:"$port" -sTCP:LISTEN 2>/dev/null || true
}

http_code() {
  local port="$1"
  curl -sL -o /dev/null -w "%{http_code}" --max-time 1 "http://127.0.0.1:${port}/" 2>/dev/null || echo "000"
}

stop_services() {
  local svc port pid pids attempt
  mkdir -p "$STATE_DIR"
  for svc in $SERVICES; do
    if [ -f "$STATE_DIR/${svc}.pid" ]; then
      pid="$(cat "$STATE_DIR/${svc}.pid" 2>/dev/null || true)"
      if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
        kill "$pid" 2>/dev/null || true
      fi
      rm -f "$STATE_DIR/${svc}.pid"
    fi
    port="$(service_port "$svc")"
    pids="$(port_pids "$port")"
    if [ -n "$pids" ]; then
      # shellcheck disable=SC2086
      kill $pids 2>/dev/null || true
    fi
  done

  attempt=0
  while [ "$attempt" -lt 20 ]; do
    local busy=0
    for svc in $SERVICES; do
      port="$(service_port "$svc")"
      if [ -n "$(port_pids "$port")" ]; then
        busy=1
      fi
    done
    if [ "$busy" -eq 0 ]; then
      return 0
    fi
    sleep 0.25
    attempt=$((attempt + 1))
  done

  for svc in $SERVICES; do
    port="$(service_port "$svc")"
    pids="$(port_pids "$port")"
    if [ -n "$pids" ]; then
      # shellcheck disable=SC2086
      kill -9 $pids 2>/dev/null || true
    fi
  done
}

launch_service() {
  local svc="$1"
  local port log_file pid_file
  port="$(service_port "$svc")"
  if [ -n "$(port_pids "$port")" ]; then
    return 0
  fi
  log_file="$STATE_DIR/${svc}.log"
  pid_file="$STATE_DIR/${svc}.pid"
  cd "$REPO_ROOT"
  case "$svc" in
    zensical)
      nohup "$REPO_ROOT/.venv/bin/zensical" serve --dev-addr 127.0.0.1:8010 \
        </dev/null >>"$log_file" 2>&1 &
      ;;
    mlflow)
      nohup "$REPO_ROOT/.venv/bin/mlflow" ui --backend-store-uri sqlite:///mlflow.db \
        --host 127.0.0.1 --port 5050 --workers 2 </dev/null >>"$log_file" 2>&1 &
      ;;
    dagster)
      DAGSTER_HOME="$REPO_ROOT/dagster_home" PYTHONPATH="$REPO_ROOT/src:$REPO_ROOT" \
        nohup "$REPO_ROOT/.venv/bin/dagster-webserver" -m sota_convergence.definitions \
        -h 127.0.0.1 -p 3000 </dev/null >>"$log_file" 2>&1 &
      ;;
    optuna)
      nohup "$REPO_ROOT/.venv/bin/optuna-dashboard" sqlite:///optuna.db \
        --host 127.0.0.1 --port 8080 </dev/null >>"$log_file" 2>&1 &
      ;;
    inspect)
      nohup "$REPO_ROOT/.venv/bin/inspect" view start --host 127.0.0.1 --port 7575 \
        --log-dir "$REPO_ROOT/artifacts/inspect-logs" </dev/null >>"$log_file" 2>&1 &
      ;;
    marimo)
      PYTHONPATH="$REPO_ROOT/src:$REPO_ROOT" \
        nohup "$REPO_ROOT/.venv/bin/marimo" run "$REPO_ROOT/notebooks/convergence_workbench.py" \
        --host 127.0.0.1 --port 2718 --headless </dev/null >>"$log_file" 2>&1 &
      ;;
    xerj)
      local xerj_bin
      xerj_bin="$(command -v xerj || echo "$HOME/.local/bin/xerj")"
      XERJ_BIND_ADDRESS=127.0.0.1 XERJ_DISABLE_FEEDBACK=true \
        nohup "$xerj_bin" --insecure --bind 127.0.0.1 --port 9200 \
        --data-dir "$REPO_ROOT/artifacts/xerj-data" </dev/null >>"$log_file" 2>&1 &
      ;;
  esac
  echo "$!" >"$pid_file"
}

start_services() {
  local svc port code attempt ready
  check_broker_ports
  mkdir -p "$STATE_DIR" "$REPO_ROOT/dagster_home" "$REPO_ROOT/artifacts/inspect-logs" \
    "$REPO_ROOT/artifacts/xerj-data" "$REPO_ROOT/artifacts/memory"
  for svc in $SERVICES; do
    launch_service "$svc"
  done

  attempt=0
  while [ "$attempt" -lt 30 ]; do
    ready=1
    for svc in $SERVICES; do
      port="$(service_port "$svc")"
      code="$(http_code "$port")"
      if [ "$code" != "200" ] && [ "$code" != "302" ]; then
        ready=0
      fi
    done
    if [ "$ready" -eq 1 ]; then
      status_services
      return 0
    fi
    sleep 0.5
    attempt=$((attempt + 1))
  done

  echo "[ERROR] Timed out waiting for one or more convergence portals to become ready:" >&2
  status_services || true
  return 1
}

status_services() {
  local svc port pid code ok=0
  check_broker_ports
  printf "%-10s %-22s %-8s %-6s\n" "SERVICE" "URL" "PID" "HTTP"
  for svc in $SERVICES; do
    port="$(service_port "$svc")"
    pid="$(port_pids "$port" | head -n 1 || true)"
    [ -n "$pid" ] || pid="NONE"
    code="$(http_code "$port")"
    printf "%-10s %-22s %-8s %-6s\n" "$svc" "http://127.0.0.1:${port}/" "$pid" "$code"
    if [ "$code" != "200" ] && [ "$code" != "302" ]; then
      ok=1
    fi
  done
  echo "MAC_BROKER_PORTS=0"
  return "$ok"
}

cmd="${1:-status}"
case "$cmd" in
  start) start_services ;;
  stop) stop_services ;;
  restart)
    stop_services
    start_services
    ;;
  status) status_services ;;
  *)
    echo "Usage: $0 {start|stop|restart|status}" >&2
    exit 2
    ;;
esac
