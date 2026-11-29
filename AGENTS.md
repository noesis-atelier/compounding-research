# Agent Governance Rules (`compounding-research`)

1. **Zero Paper Self-Invention & Zero Overlap:** Every tool must declare an SPDX-verified upstream in `upstream-map.toml` and `UPSTREAM.md`. Never introduce overlapping trackers (`wandb`, `clearml`), backtesters (`backtrader`, `vectorbt`), or hand-written HTML/JS UIs (`streamlit`, `dash`, `fastapi`).
2. **Strict LOC & Bounded ADR Caps:** Keep `src/sota_convergence/` total `<= 1,200` LOC (every module `<= 350` LOC) and `docs/adr/ADR-*.md` strictly `1..12` sequential MADR 4.0 records.
3. **Fail-Closed Verification:** After any edit to Python, docs, manifests, or hosting files, run `uv run python scripts/seal_manifest.py --write` (when manifest inputs change) followed by `bash scripts/check.sh`.
4. **Security & Broker Isolation:** Never store secrets or live broker endpoints in this repository; `MAC_BROKER_PORTS=0` and `evolution-sandbox` `network_mode: none` are invariant.
5. **Research workflow:** Start any topic with `make topic TOPIC=<slug>`. Search the workspace code graph, XERJ and trial ledgers before changing a hypothesis. Follow the lane contracts in `rules/` and `convergence-lanes.yaml`, including independent review.
6. **One instruction source:** Both `CLAUDE.md` and `GEMINI.md` import this file with `@AGENTS.md`. Keep custom runtime hooks and secondary runtime rule directories out of the repository and workspace templates.
7. **Trading handoff:** Noesis owns simulation and execution. Export only SEC-backed research signals through its pinned ADR-0035 ranker, with the pre-wall cutoff and zero broker ports enforced.
