# Track B: Architecture, Repositories & Bounded ADRs (`ARCHITECTURE_ADR`)

`Track B` governs multi-repository architecture hygiene, dependency selection, LOC discipline, and evolvable documentation so systems never rot into overlapping wrapper bloat.

## Contract Summary (`TRACK_REGISTRY[ConvergenceTrack.ARCHITECTURE_ADR]`)

- **Zero-Overlap Single-Winner Bijection:** Every plane (`P1`–`P7`) in `upstream-map.toml` selects strictly disjoint active winners (`52` total, cataloged in the [Starred & Beyond SOTA Atlas](../STARRED_AND_BEYOND_ATLAS.md)). No active winner may appear twice or intersect `rejected_overlaps`.
- **Delete-to-Add LOC Ratchet:** Total `src/sota_convergence/` code stays `<= 1,200` LOC and every module stays `<= 350` LOC.
- **Bounded Evolvable MADR 4.0 ADRs (`1 <= count <= 12`):** Consolidate architectural evolution into `ADR-0001`..`ADR-0012` indexed via [ADR Catalog](../adr/CATALOG.md), served on `Zensical :8010`, and indexed in `XERJ :9200`.
- **Automated Verification Oracles:**
  - `ruff check` (including Bandit `S` security rules) & `ruff format --check`
  - `ty check` static type verification
  - `ast-grep scan` structural AST bans against overlapping frameworks and hardcoded live broker ports
  - `shellcheck` across all shell scripts
  - `seal_manifest.py --check` SHA-256 parity
  - `zensical build --clean --strict` documentation integrity
  - `gitleaks` working-tree and Git history secret scans
