# ADR-0009: Shared Private-Lab Campaign Runner & Cross-Org Security Gate

- **Status:** Accepted
- **Date:** 2026-11-29
- **Decision Makers:** Compounding Research & Tier-0 Foundation Leads
- **Track & Plane Integrity:** `P1`–`P7`, Track B/C (`src/sota_convergence/` sealed `<= 1,200` LOC)

## Context and Problem Statement

Sibling privacy-isolated research workspaces (`ai-systems-lab` and `systems-design-lab`) share identical Optuna + MLflow 3 + `pydantic-monty` + `DualMemoryLedger` campaign orchestration glue (`run_campaign.py`, `427` LOC each), while `noesis-atelier/compounding-research` enforces a strict `<= 1,200` LOC ceiling on core `src/sota_convergence/` (`1,197` LOC) and hosts the `noesis-atelier/.github` reusable security gate architecture.

## Considered Options

1. **Duplicate `run_campaign.py` (`427` LOC) inside each sibling lab:** Rejected — violates DRY / Tier-0 upstream convergence.
2. **Add shared lab runner code inside `src/sota_convergence/`:** Rejected — breaches the `<= 1,200` LOC ceiling (`1,197` LOC).
3. **Add `src/sota_lab_runner/` alongside `src/sota_convergence/` and wire `tier0-security.yml` to `noesis-atelier/.github`:** Chosen — preserves `src_loc == 1,197` while enabling single-source sibling lab upgrades and reusable org security CI.

## Decision Outcome

1. **Shared `sota_lab_runner` Package (`packages = ["src/sota_convergence", "src/sota_lab_runner"]`):** Expose reusable private-lab campaign runner primitives (`run_private_lab_campaign`, URI/root confinement checks, Optuna + MLflow 3 + Monty loop) in `src/sota_lab_runner/` so sibling air-gapped labs stay thin topic configs (`0` remotes, `.git/hooks/pre-push`, `MAC_BROKER_PORTS=0`) without increasing `src/sota_convergence/` above `1,197` LOC.
2. **Cross-Org Reusable Security Gate (`.github/workflows/tier0-security.yml`):** Pin `.github/workflows/tier0-security.yml` (`permissions: {}`, `concurrency:`) to `noesis-atelier/.github/.github/workflows/_tier0-security-gate.yml@f5e09ab77dd67173f4f2ea8ef534543fc667c7ad` (40-char commit SHA), passing `zizmor --persona pedantic --strict-collection --offline`.
3. **Live `noesis` Bridge Parity (`ADR-0035` / Wave D):** Keep `scripts/export_conviction_rank.py` strictly `MAC_BROKER_PORTS=0` and PIT-guarded (`sec_accepted_ns <= as_of_ns <= 2026-10-15`), feeding verified `tier0.conviction-universe-rank.v1` JSON directly into `noesis` `conviction_universe_bridge_snapshot`.

### Consequences

- Sibling isolated labs can upgrade shared runner behavior via a single pinned `compounding-research` revision without duplicating `427` LOC per workspace.
- Public CI in `noesis-atelier/compounding-research` enforces both the local 13-gate `check.sh` and the shared `noesis-atelier/.github` `_tier0-security-gate.yml` workflow (`gitleaks`, `zizmor`, `trivy`).
- `src/sota_convergence/` stays sealed at `1,197` LOC (`<= 1,200`).
