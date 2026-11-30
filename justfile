set shell := ["bash", "-euo", "pipefail", "-c"]

default:
    @just --list

check:
    bash scripts/check.sh

seal:
    uv run python scripts/seal_manifest.py --write

eval:
    make eval

up offset="200":
    CONVERGENCE_PORT_OFFSET={{offset}} bash scripts/convergence_host.sh start

down offset="200":
    CONVERGENCE_PORT_OFFSET={{offset}} bash scripts/convergence_host.sh stop

status offset="200":
    CONVERGENCE_PORT_OFFSET={{offset}} bash scripts/convergence_host.sh status
