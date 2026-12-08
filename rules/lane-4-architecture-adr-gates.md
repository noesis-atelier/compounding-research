---
paths:
  - AGENTS.md
  - upstream-map.toml
  - UPSTREAM.md
  - docs/STARRED_AND_BEYOND_ATLAS.md
  - docs/adr/**
  - rules/**
  - orca.yaml
  - convergence-lanes.yaml
---

# Lane 4 Rule: Bounded ADRs, Delete-to-Add Charter & Supply-Chain Gates

1. Maintain 1-to-1 bijection across `52` disjoint OSI winners (`P1`–`P7`) in `upstream-map.toml`, `UPSTREAM.md`, and `docs/STARRED_AND_BEYOND_ATLAS.md` with zero `rejected_overlaps` and zero custom HTML/JS/CSS.
2. Enforce Delete-to-Add caps: `AGENTS.md <= 45` lines, `<= 1,600` chars, `0` HTML comments; `src/sota_convergence/ <= 1,200` LOC (`<= 350`/module); bounded `1..12` MADR 4.0 ADRs on `Zensical :8010`.
3. Pass all `13` `scripts/check.sh` gates (`ruff`, `ty`, `ast-grep`, `shellcheck`, `seal_manifest.py --check`, `convergence_audit.py`, `marimo`, `zensical`, `pytest`, `gitleaks`, `zizmor`, `trivy`, `skillevaluator`, `syft` + `osv-scanner`) and report verbatim output, exit codes, and pass/skip/deselect counts.
