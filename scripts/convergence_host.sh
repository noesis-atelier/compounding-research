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
export MLFLOW_DISABLE_AGENT_HINT="${MLFLOW_DISABLE_AGENT_HINT:-1}"
export TOKENIZERS_PARALLELISM="${TOKENIZERS_PARALLELISM:-false}"
# Upstream usage telemetry stays off for every portal, whatever the caller exports. MLflow reads
# DO_NOT_TRACK only as the literal "true". Dagster needs both switches: this variable stops the
# log uploader; dagster_home/dagster.yaml (start_services) stops collection and the UI script.
export MLFLOW_DISABLE_TELEMETRY=true
export DAGSTER_DISABLE_TELEMETRY=1

CONVERGENCE_PORT_OFFSET="${CONVERGENCE_PORT_OFFSET-0}"
CONVERGENCE_SHARED_XERJ="${CONVERGENCE_SHARED_XERJ-1}"
CONVERGENCE_XERJ_PREFIX="${CONVERGENCE_XERJ_PREFIX-convergence}"
STATE_DIR="${CONVERGENCE_STATE_DIR-$REPO_ROOT/artifacts/convergence-hosts}"
SERVICES="zensical mlflow dagster optuna inspect marimo xerj"

usage() {
  echo "Usage: $0 [--state-dir PATH] {start|stop|restart|status|index-xerj [xerj-autoindex-args...]}" >&2
}

validate_config() {
  case "$CONVERGENCE_PORT_OFFSET" in
    ''|*[!0-9]*)
      echo "[ERROR] CONVERGENCE_PORT_OFFSET must be a non-negative integer (got '$CONVERGENCE_PORT_OFFSET')" >&2
      exit 2
      ;;
  esac
  case "$CONVERGENCE_PORT_OFFSET" in
    0?*)
      echo "[ERROR] CONVERGENCE_PORT_OFFSET must not have leading zeros (got '$CONVERGENCE_PORT_OFFSET')" >&2
      exit 2
      ;;
  esac
  if [ "$CONVERGENCE_PORT_OFFSET" -gt 56335 ]; then
    echo "[ERROR] CONVERGENCE_PORT_OFFSET=$CONVERGENCE_PORT_OFFSET exceeds max port range (<= 56335)" >&2
    exit 2
  fi
  case "$CONVERGENCE_SHARED_XERJ" in
    0|1) ;;
    *)
      echo "[ERROR] CONVERGENCE_SHARED_XERJ must be 0 or 1 (got '$CONVERGENCE_SHARED_XERJ')" >&2
      exit 2
      ;;
  esac
  case "$CONVERGENCE_XERJ_PREFIX" in
    *[![:space:]]*) ;;
    *)
      echo "[ERROR] CONVERGENCE_XERJ_PREFIX must not be empty or whitespace" >&2
      exit 2
      ;;
  esac
  case "$STATE_DIR" in
    *[![:space:]]*) ;;
    *)
      echo "[ERROR] STATE_DIR must not be empty" >&2
      exit 2
      ;;
  esac
}

service_port() {
  case "$1" in
    zensical) echo "$((8010 + CONVERGENCE_PORT_OFFSET))" ;;
    mlflow) echo "$((5050 + CONVERGENCE_PORT_OFFSET))" ;;
    dagster) echo "$((3000 + CONVERGENCE_PORT_OFFSET))" ;;
    optuna) echo "$((8080 + CONVERGENCE_PORT_OFFSET))" ;;
    inspect) echo "$((7575 + CONVERGENCE_PORT_OFFSET))" ;;
    marimo) echo "$((2718 + CONVERGENCE_PORT_OFFSET))" ;;
    xerj)
      if [ "$CONVERGENCE_SHARED_XERJ" = "1" ]; then
        echo "9200"
      else
        echo "$((9200 + CONVERGENCE_PORT_OFFSET))"
      fi
      ;;
    *) return 1 ;;
  esac
}

check_broker_ports() {
  local active rc=0
  if [ "${MAC_BROKER_PORTS-0}" != "0" ]; then
    echo "[ERROR] MAC_BROKER_PORTS must be 0 on Mac (got '${MAC_BROKER_PORTS-}')" >&2
    return 1
  fi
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

validate_service_ports() {
  local svc port seen_ports=""
  for svc in $SERVICES; do
    port="$(service_port "$svc")"
    case "$port" in
      4001|4002|7496|7497|8796|8798)
        echo "[ERROR] Refusing to bind $svc on MAC_BROKER_PORTS=0 blocked broker port $port (CONVERGENCE_PORT_OFFSET=$CONVERGENCE_PORT_OFFSET)" >&2
        return 1
        ;;
      5000|7000)
        echo "[ERROR] Refusing to bind $svc on macOS AirPlay/ControlCenter port $port (CONVERGENCE_PORT_OFFSET=$CONVERGENCE_PORT_OFFSET)" >&2
        return 1
        ;;
    esac
    if [ "$port" -lt 1024 ] || [ "$port" -gt 65535 ]; then
      echo "[ERROR] Computed port $port for $svc is outside unprivileged range 1024..65535" >&2
      return 1
    fi
    case " $seen_ports " in
      *" $port "*)
        echo "[ERROR] Duplicate service port $port computed for $svc (CONVERGENCE_PORT_OFFSET=$CONVERGENCE_PORT_OFFSET, CONVERGENCE_SHARED_XERJ=$CONVERGENCE_SHARED_XERJ)" >&2
        return 1
        ;;
    esac
    seen_ports="$seen_ports $port"
  done
  return 0
}

port_pids() {
  local port="$1"
  lsof -tiTCP:"$port" -sTCP:LISTEN 2>/dev/null || true
}

http_code() {
  local port="$1" code
  code="$(curl -sL -o /dev/null -w "%{http_code}" --max-time 1 "http://127.0.0.1:${port}/" 2>/dev/null)" || true
  printf '%s\n' "${code:-000}"
}

is_xerj_identity() {
  local port="$1" body
  body="$(curl -fsS --max-time 2 "http://127.0.0.1:${port}/" 2>/dev/null || true)"
  case "$body" in
    *'"cluster_name":"xerj"'*|*'"cluster_name": "xerj"'*|*'xerj-cluster-'*) return 0 ;;
    *) return 1 ;;
  esac
}

_seatbelt_python_bin() {
  if [ -x "$REPO_ROOT/.venv/bin/python" ]; then
    printf '%s\n' "$REPO_ROOT/.venv/bin/python"
  elif command -v python >/dev/null 2>&1; then
    command -v python
  elif command -v python3 >/dev/null 2>&1; then
    command -v python3
  fi
}

is_owned_pid() {
  local pid="$1" svc="$2" cmd_line="" ps_rc=0 py_bin=""
  kill -0 "$pid" 2>/dev/null || return 1
  if ! command -v ps >/dev/null 2>&1; then
    return 2
  fi
  cmd_line="$(ps -p "$pid" -o command= 2>/dev/null)" || ps_rc=$?
  if [ "$ps_rc" -eq 126 ]; then
    # macOS Seatbelt blocks execve() of setuid /bin/ps (rc=126); inspect via Darwin sysctl/psutil.
    py_bin="$(_seatbelt_python_bin)"
    if [ -n "$py_bin" ]; then
      ps_rc=0
      cmd_line="$("$py_bin" -c 'import sys, psutil; p = psutil.Process(int(sys.argv[1])); print(" ".join(p.cmdline()))' "$pid" 2>/dev/null)" || ps_rc=$?
    fi
  fi
  if [ "$ps_rc" -ne 0 ] || [ -z "$cmd_line" ]; then
    if kill -0 "$pid" 2>/dev/null; then
      return 2
    fi
    return 1
  fi
  case "$cmd_line" in
    *"$REPO_ROOT/"*|*"$REPO_ROOT "*|*"$REPO_ROOT") ;;
    *) return 1 ;;
  esac
  case "$svc" in
    zensical) case "$cmd_line" in *zensical*) return 0 ;; esac ;;
    mlflow) case "$cmd_line" in *mlflow*|*uvicorn*|*gunicorn*) return 0 ;; esac ;;
    dagster) case "$cmd_line" in *dagster*) return 0 ;; esac ;;
    optuna) case "$cmd_line" in *optuna-dashboard*|*gunicorn*) return 0 ;; esac ;;
    inspect) case "$cmd_line" in *inspect*) return 0 ;; esac ;;
    marimo) case "$cmd_line" in *marimo*) return 0 ;; esac ;;
    xerj) case "$cmd_line" in *xerj*) return 0 ;; esac ;;
  esac
  return 1
}

descendant_pids() {
  local root_pid="$1" ps_out="" ps_rc=0 py_bin=""
  ps_out="$(ps -eo pid=,ppid= 2>/dev/null)" || ps_rc=$?
  if [ "$ps_rc" -eq 126 ]; then
    py_bin="$(_seatbelt_python_bin)"
    if [ -n "$py_bin" ]; then
      "$py_bin" -c 'import sys, psutil; print("\n".join(str(c.pid) for c in psutil.Process(int(sys.argv[1])).children(recursive=True)))' "$root_pid" 2>/dev/null || true
    fi
    return 0
  fi
  [ "$ps_rc" -eq 0 ] || return 0
  printf '%s\n' "$ps_out" | awk -v root="$root_pid" '
    { children[$2] = children[$2] " " $1 }
    END {
      q[1] = root; head = 1; tail = 1
      while (head <= tail) {
        cur = q[head++]
        n = split(children[cur], arr, " ")
        for (i = 1; i <= n; i++) {
          c = arr[i]
          if (c != "" && !seen[c]++) {
            print c
            q[++tail] = c
          }
        }
      }
    }'
}

stop_services() {
  local svc pid_file pid own_rc descendants cpid tracked_pids="" attempt alive tpid stop_rc=0 zensical_portal_retained=0
  [ -d "$STATE_DIR" ] || return 0
  for svc in $SERVICES; do
    pid_file="$STATE_DIR/${svc}.pid"
    if [ -f "$pid_file" ]; then
      pid="$(tr -d '[:space:]' <"$pid_file" 2>/dev/null || true)"
      case "$pid" in
        ''|*[!0-9]*) pid="" ;;
      esac
      if [ -n "$pid" ]; then
        own_rc=0
        is_owned_pid "$pid" "$svc" || own_rc=$?
        if [ "$own_rc" -eq 0 ]; then
          descendants="$(descendant_pids "$pid" || true)"
          kill -TERM "$pid" 2>/dev/null || true
          tracked_pids="$tracked_pids $pid"
          if [ -n "$descendants" ]; then
            for cpid in $descendants; do
              case "$cpid" in
                ''|*[!0-9]*) continue ;;
              esac
              kill -TERM "$cpid" 2>/dev/null || true
              tracked_pids="$tracked_pids $cpid"
            done
          fi
          rm -f "$pid_file" "$STATE_DIR/${svc}.mode"
        elif [ "$own_rc" -eq 2 ]; then
          echo "[ERROR] Cannot verify ownership of live PID $pid for service '$svc' (ps blocked or failed); retaining $pid_file" >&2
          if [ "$svc" = "zensical" ]; then
            zensical_portal_retained=1
          fi
          stop_rc=1
        else
          rm -f "$pid_file" "$STATE_DIR/${svc}.mode"
        fi
      else
        rm -f "$pid_file" "$STATE_DIR/${svc}.mode"
      fi
    elif [ -f "$STATE_DIR/${svc}.mode" ]; then
      rm -f "$STATE_DIR/${svc}.mode"
    fi
  done

  if [ -n "$tracked_pids" ]; then
    attempt=0
    while [ "$attempt" -lt 20 ]; do
      alive=0
      for tpid in $tracked_pids; do
        if kill -0 "$tpid" 2>/dev/null; then
          alive=1
          break
        fi
      done
      if [ "$alive" -eq 0 ]; then
        break
      fi
      sleep 0.25
      attempt=$((attempt + 1))
    done

    for tpid in $tracked_pids; do
      if kill -0 "$tpid" 2>/dev/null; then
        kill -KILL "$tpid" 2>/dev/null || true
      fi
    done
  fi
  if [ "$zensical_portal_retained" -eq 0 ]; then
    rm -rf "$STATE_DIR/zensical-portal"
  fi
  return "$stop_rc"
}

preflight_ports() {
  local svc port pid_file pid own_rc pids code
  for svc in $SERVICES; do
    port="$(service_port "$svc")"
    pid_file="$STATE_DIR/${svc}.pid"
    if [ -f "$pid_file" ]; then
      pid="$(tr -d '[:space:]' <"$pid_file" 2>/dev/null || true)"
      case "$pid" in
        ''|*[!0-9]*) pid="" ;;
      esac
      if [ -n "$pid" ]; then
        own_rc=0
        is_owned_pid "$pid" "$svc" || own_rc=$?
        if [ "$own_rc" -eq 0 ]; then
          continue
        elif [ "$own_rc" -eq 2 ]; then
          echo "[ERROR] Cannot verify ownership of live PID $pid for service '$svc' (ps blocked or failed)" >&2
          return 1
        fi
      fi
    fi
    pids="$(port_pids "$port")"
    if [ -n "$pids" ]; then
      if [ "$svc" = "xerj" ] && [ "$CONVERGENCE_SHARED_XERJ" = "1" ]; then
        code="$(http_code "$port")"
        if [ "$code" != "200" ] || ! is_xerj_identity "$port"; then
          echo "[ERROR] Shared XERJ port $port is occupied (PIDs: $pids) but failed XERJ identity/HTTP 200 verification (HTTP $code)" >&2
          return 1
        fi
      else
        echo "[ERROR] Port $port for service '$svc' is already in use by PID(s): $pids; set CONVERGENCE_PORT_OFFSET=<offset> (e.g. 100) to coexist." >&2
        return 1
      fi
    elif [ "$svc" = "xerj" ] && [ "${XERJ_NO_AUTOSTART:-0}" = "1" ]; then
      echo "[ERROR] XERJ_NO_AUTOSTART=1 and xerj port $port is not reachable." >&2
      return 1
    fi
  done
  return 0
}

launch_service() {
  local svc="$1"
  local port log_file pid_file existing_pid own_rc pids code
  port="$(service_port "$svc")"
  log_file="$STATE_DIR/${svc}.log"
  pid_file="$STATE_DIR/${svc}.pid"

  if [ -f "$pid_file" ]; then
    existing_pid="$(tr -d '[:space:]' <"$pid_file" 2>/dev/null || true)"
    case "$existing_pid" in
      ''|*[!0-9]*) existing_pid="" ;;
    esac
    if [ -n "$existing_pid" ]; then
      own_rc=0
      is_owned_pid "$existing_pid" "$svc" || own_rc=$?
      if [ "$own_rc" -eq 0 ]; then
        return 0
      elif [ "$own_rc" -eq 2 ]; then
        echo "[ERROR] Cannot verify ownership of live PID $existing_pid for service '$svc' (ps blocked or failed); retaining $pid_file" >&2
        return 1
      fi
    fi
    rm -f "$pid_file"
  fi

  pids="$(port_pids "$port")"
  if [ "$svc" = "xerj" ] && [ "$CONVERGENCE_SHARED_XERJ" = "1" ] && [ -n "$pids" ]; then
    code="$(http_code "$port")"
    if [ "$code" != "200" ] || ! is_xerj_identity "$port"; then
      echo "[ERROR] Shared XERJ port $port is occupied but failed XERJ identity check (HTTP $code)" >&2
      return 1
    fi
    echo "shared" >"$STATE_DIR/xerj.mode"
    return 0
  fi
  if [ -n "$pids" ]; then
    echo "[ERROR] Port $port for service '$svc' is already occupied by PID(s): $pids" >&2
    return 1
  fi
  if [ "$svc" = "xerj" ] && [ "${XERJ_NO_AUTOSTART:-0}" = "1" ]; then
    echo "[ERROR] XERJ_NO_AUTOSTART=1 prevents launching xerj on port $port" >&2
    return 1
  fi

  cd "$REPO_ROOT" || return 1
  local launch_pid=""
  case "$svc" in
    zensical)
      local zensical_stage="$STATE_DIR/zensical-portal"
      local zensical_log="$log_file"
      case "$zensical_log" in
        /*) ;;
        *) zensical_log="$PWD/$zensical_log" ;;
      esac
      rm -rf "$zensical_stage"
      mkdir -p "$zensical_stage"
      zensical_stage="$(cd "$zensical_stage" && pwd)"
      cp "$REPO_ROOT/zensical.toml" "$zensical_stage/zensical.toml"
      cp -R "$REPO_ROOT/docs" "$zensical_stage/docs"
      chmod -R u+w "$zensical_stage"
      sleep 2
      cd "$zensical_stage" || return 1
      nohup "$REPO_ROOT/.venv/bin/zensical" serve -f "$zensical_stage/zensical.toml" \
        --dev-addr "127.0.0.1:${port}" </dev/null >>"$zensical_log" 2>&1 &
      launch_pid=$!
      cd "$REPO_ROOT" || return 1
      ;;
    mlflow)
      nohup "$REPO_ROOT/.venv/bin/mlflow" server \
        --backend-store-uri "sqlite:///$REPO_ROOT/mlflow.db" \
        --default-artifact-root "$REPO_ROOT/mlartifacts" \
        --host 127.0.0.1 --port "$port" --workers 2 </dev/null >>"$log_file" 2>&1 &
      ;;
    dagster)
      DAGSTER_HOME="$REPO_ROOT/dagster_home" PYTHONPATH="$REPO_ROOT/src:$REPO_ROOT" \
        MLFLOW_TRACKING_URI="http://127.0.0.1:$(service_port mlflow)" \
        XERJ_URL="http://127.0.0.1:$(service_port xerj)" \
        nohup "$REPO_ROOT/.venv/bin/dagster-webserver" -m sota_convergence.definitions \
        -d "$REPO_ROOT" -h 127.0.0.1 -p "$port" </dev/null >>"$log_file" 2>&1 &
      ;;
    optuna)
      "$REPO_ROOT/.venv/bin/python" -c \
        "import pathlib, sys, optuna; optuna.storages.RDBStorage(f'sqlite:///{pathlib.Path(sys.argv[1]).as_posix()}')" \
        "$REPO_ROOT/optuna.db" >>"$log_file" 2>&1 || return 1
      nohup "$REPO_ROOT/.venv/bin/optuna-dashboard" "sqlite:///$REPO_ROOT/optuna.db" \
        --host 127.0.0.1 --port "$port" </dev/null >>"$log_file" 2>&1 &
      ;;
    inspect)
      nohup "$REPO_ROOT/.venv/bin/inspect" view start --host 127.0.0.1 --port "$port" \
        --log-dir "$REPO_ROOT/artifacts/inspect-logs" </dev/null >>"$log_file" 2>&1 &
      ;;
    marimo)
      MAC_BROKER_PORTS=0 PYTHONPATH="$REPO_ROOT/src:$REPO_ROOT" \
        MLFLOW_TRACKING_URI="http://127.0.0.1:$(service_port mlflow)" \
        XERJ_URL="http://127.0.0.1:$(service_port xerj)" \
        nohup "$REPO_ROOT/.venv/bin/marimo" run "$REPO_ROOT/notebooks/convergence_workbench.py" \
        --host 127.0.0.1 --port "$port" --headless --no-token </dev/null >>"$log_file" 2>&1 &
      ;;
    xerj)
      local xerj_bin
      xerj_bin="$(command -v xerj || echo "$HOME/.local/bin/xerj")"
      XERJ_BIND_ADDRESS=127.0.0.1 XERJ_DISABLE_FEEDBACK=true \
        XERJ_EMBED_MODE="${XERJ_EMBED_MODE:-neural}" \
        nohup "$xerj_bin" --insecure --bind 127.0.0.1 --port "$port" \
        --data-dir "$REPO_ROOT/artifacts/xerj-data" </dev/null >>"$log_file" 2>&1 &
      ;;
  esac
  [ -n "$launch_pid" ] || launch_pid=$!
  echo "$launch_pid" >"$pid_file"
}

start_services() {
  local svc port code attempt ready consecutive_ready=0
  validate_config
  check_broker_ports
  validate_service_ports
  preflight_ports
  mkdir -p "$STATE_DIR" "$REPO_ROOT/dagster_home" "$REPO_ROOT/mlartifacts" \
    "$REPO_ROOT/artifacts/inspect-logs" "$REPO_ROOT/artifacts/xerj-data" \
    "$REPO_ROOT/artifacts/memory"
  if [ ! -f "$REPO_ROOT/dagster_home/dagster.yaml" ]; then
    printf 'telemetry:\n  enabled: false\n' >"$REPO_ROOT/dagster_home/dagster.yaml"
  fi
  for svc in $SERVICES; do
    if ! launch_service "$svc"; then
      stop_services || true
      return 1
    fi
  done

  attempt=0
  while [ "$attempt" -lt 90 ]; do
    ready=1
    for svc in $SERVICES; do
      port="$(service_port "$svc")"
      code="$(http_code "$port")"
      if [ "$code" != "200" ] && [ "$code" != "302" ]; then
        ready=0
      fi
    done
    if [ "$ready" -eq 1 ]; then
      consecutive_ready=$((consecutive_ready + 1))
      if [ "$consecutive_ready" -ge 3 ]; then
        if status_services; then
          return 0
        fi
        echo "[ERROR] Convergence portal stability check failed during final status verification:" >&2
        break
      fi
    else
      consecutive_ready=0
    fi
    sleep 0.5
    attempt=$((attempt + 1))
  done

  if [ "$attempt" -ge 90 ]; then
    echo "[ERROR] Timed out waiting for one or more convergence portals to become ready:" >&2
    status_services || true
  fi
  for svc in $SERVICES; do
    if [ -f "$STATE_DIR/${svc}.log" ]; then
      echo "--- ${svc}.log tail ---" >&2
      tail -n 10 "$STATE_DIR/${svc}.log" >&2 || true
    fi
  done
  stop_services || true
  return 1
}

status_services() {
  local svc port pid code ok=0
  validate_config
  check_broker_ports
  validate_service_ports
  printf "%-10s %-26s %-8s %-6s\n" "SERVICE" "URL" "PID" "HTTP"
  for svc in $SERVICES; do
    port="$(service_port "$svc")"
    pid="$(port_pids "$port" | head -n 1 || true)"
    [ -n "$pid" ] || pid="NONE"
    code="$(http_code "$port")"
    printf "%-10s %-26s %-8s %-6s\n" "$svc" "http://127.0.0.1:${port}/" "$pid" "$code"
    if [ "$code" != "200" ] && [ "$code" != "302" ]; then
      ok=1
    fi
  done
  echo "MAC_BROKER_PORTS=0"
  return "$ok"
}

index_xerj() {
  local xerj_port code xerj_bin
  validate_config
  check_broker_ports
  validate_service_ports
  xerj_port="$(service_port xerj)"
  code="$(http_code "$xerj_port")"
  if [ "$code" != "200" ] || ! is_xerj_identity "$xerj_port"; then
    echo "[ERROR] Verified XERJ node at http://127.0.0.1:${xerj_port}/ is not reachable (HTTP $code)" >&2
    return 1
  fi
  xerj_bin="$(command -v xerj || echo "$HOME/.local/bin/xerj")"
  if [ ! -x "$xerj_bin" ]; then
    echo "[ERROR] xerj binary not found or not executable: $xerj_bin" >&2
    return 1
  fi
  XERJ_DISABLE_FEEDBACK="${XERJ_DISABLE_FEEDBACK:-true}" \
    "$xerj_bin" autoindex "$REPO_ROOT" \
    --url "http://127.0.0.1:${xerj_port}" \
    --prefix "$CONVERGENCE_XERJ_PREFIX" \
    "$@"
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --state-dir)
      [ "$#" -ge 2 ] || { usage; exit 2; }
      STATE_DIR="$2"
      shift 2
      ;;
    --state-dir=*)
      STATE_DIR="${1#*=}"
      shift
      ;;
    *)
      break
      ;;
  esac
done

cmd="${1:-status}"
case "$cmd" in
  start|stop|restart|status)
    [ "$#" -eq 0 ] || shift
    while [ "$#" -gt 0 ]; do
      case "$1" in
        --state-dir)
          [ "$#" -ge 2 ] || { usage; exit 2; }
          STATE_DIR="$2"
          shift 2
          ;;
        --state-dir=*)
          STATE_DIR="${1#*=}"
          shift
          ;;
        *)
          usage
          exit 2
          ;;
      esac
    done
    case "$cmd" in
      start) start_services ;;
      stop)
        validate_config
        stop_services
        ;;
      restart)
        validate_config
        check_broker_ports
        validate_service_ports
        stop_services
        start_services
        ;;
      status) status_services ;;
    esac
    ;;
  index-xerj)
    shift
    index_xerj "$@"
    ;;
  *)
    usage
    exit 2
    ;;
esac
