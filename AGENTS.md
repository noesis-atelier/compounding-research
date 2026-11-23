# Agent Governance Rules (`sota-research-convergence`)

1. **Zero Paper Self-Invention & Zero Overlap:** Every tool must declare an SPDX-verified upstream in `upstream-map.toml` and `UPSTREAM.md`. Never introduce overlapping trackers (`wandb`, `clearml`), backtesters (`backtrader`, `vectorbt`), or hand-written HTML/JS UIs (`streamlit`, `dash`, `fastapi`).
2. **Strict LOC & Bounded ADR Caps:** Keep `src/sota_convergence/` total `<= 1,200` LOC (every module `<= 350` LOC) and `docs/adr/ADR-*.md` strictly `1..12` sequential MADR 4.0 records.
3. **Fail-Closed Verification:** After any edit to Python, docs, manifests, or hosting files, run `uv run python scripts/seal_manifest.py --write` (when manifest inputs change) followed by `bash scripts/check.sh`.
4. **Security & Broker Isolation:** Never store secrets or live broker endpoints in this repository; `MAC_BROKER_PORTS=0` and `evolution-sandbox` `network_mode: none` are invariant.
