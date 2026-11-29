---
paths:
  - upstream-map.toml
  - UPSTREAM.md
  - docs/STARRED_AND_BEYOND_ATLAS.md
  - docs/adr/**
  - rules/**
  - orca.yaml
  - convergence-lanes.yaml
---

# Lane 4 Rule: Bounded MADR 4.0 ADRs, Zero-Overlap Atlas & Supply-Chain Security

1. Maintain 1-to-1 bijection across all `52` disjoint winners (`P1`–`P7`) in `upstream-map.toml`, `UPSTREAM.md`, and `docs/STARRED_AND_BEYOND_ATLAS.md` with zero `rejected_overlaps` intersection and zero custom HTML/JS/CSS.
2. Enforce `src/sota_convergence/` total `<= 1,200` LOC (`<= 350` LOC/module) and bounded `1..12` sequential MADR 4.0 ADRs hosted on `Zensical :8010`.
3. Pass `ruff`, `ty`, `ast-grep`, `shellcheck`, `trivy` (`config` + `fs`), `osv-scanner`, `syft`, `skillevaluator`, `zizmor`, `gitleaks`, `seal_manifest.py --check`, and `convergence_audit.py` before completion.
