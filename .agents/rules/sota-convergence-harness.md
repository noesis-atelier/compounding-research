---
trigger: model_decision
description: Apply when editing code, lanes, ADRs, campaigns, or governance manifests in sota-research-convergence.
---

# SOTA Convergence Harness Rules

1. **Search-SOTA-First:** Query `codebase-memory-mcp` (this repo's workspace project ID) and `xerj` (`prefix: "convergence"`) for prior art, lane rules, and `DualMemoryLedger` failure fingerprints before modifying code or starting a campaign.
2. **Respect Lane Contracts:** Follow `rules/lane-1-literature-memory.md` through `rules/lane-4-architecture-adr-gates.md` and `convergence-lanes.yaml` author/reviewer separation (`agent` != `review_agent`), keeping `orca.yaml` limited to Orca `1.4.280` parsed lifecycle keys.
3. **Zero Overlap & Zero Custom UI:** Every dependency must fit cleanly into `P1`–`P7` in `upstream-map.toml` without touching `rejected_overlaps`. Never write `.html`, `.js`, or `.css` files or custom web UI servers (`fastapi`, `flask`, `streamlit`, `dash`).
4. **Budget & Manifest Discipline:** Keep `src/sota_convergence/` `<= 1,200` total LOC (`<= 350` per module) and `docs/adr/ADR-*.md` strictly `1..12` sequential MADR 4.0 ADRs. Declare every new `.py` file under `src/`, `scripts/`, `evals/`, or `notebooks/` in `upstream-map.toml [files]`.
5. **Broker & Sandbox Isolation:** Enforce `MAC_BROKER_PORTS=0` on Mac (active successor `noesis` and archived baseline `tier0-quant` remain read-only and untouched) and execute untrusted candidate code strictly inside `pydantic-monty` or `evolution-sandbox` (`network_mode: none`).
6. **Fail-Closed Verification:** Whenever governance inputs change, run `make seal` followed by `make check` (`bash scripts/check.sh`, all `13` gates) before committing.
