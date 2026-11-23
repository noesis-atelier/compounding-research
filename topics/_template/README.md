# Topic Brief Template (`<topic-slug>`)

- **Track:** `GENERAL_RESEARCH` | `ARCHITECTURE_ADR` | `TRADING`
- **Correlation / Topic Cluster:** `<cluster-name>`
- **Owner / Orca Lane:** `lane-1-literature-memory` -> `lane-2-evolution-sandbox` -> `lane-3` / `lane-4`

## 1. Grounded Research Question & Prior Memory Check (`P3`)
- Query `xerj` (`--prefix convergence`) and `artifacts/memory/experimentation.jsonl` for prior `REVERT` fingerprints before designing trials.
- Cite primary literature (`PaperQA2` / `OpenScholar`) or authoritative ADRs; zero phantom references.

## 2. Mutable Surface vs. Immutable Oracle
- **Mutable Surface (Search Allowed):** Describe the bounded config, prompt, skill, or pure-Python objective allowed to vary.
- **Immutable Oracle (Read-Only to Search):** Specify the tests, statistical falsification gates, or sandbox/container checks that gate `KEEP` vs. `REVERT`.

## 3. Success Threshold & Promotion Criteria
- **Baseline Score:** `<numeric baseline>`
- **Mandatory Gates:** List track gates (`TRACK_REGISTRY[track].mandatory_gates`).
- **Disposition:** Only promote methodology/ADR changes into `main` after passing `make check`.
