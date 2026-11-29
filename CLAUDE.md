@AGENTS.md

# SOTA Convergence Practice Hub (`sota-research-convergence`)

- **7 Orthogonal Planes (`P1`–`P7`) & `52` Disjoint Winners:** Governed by [upstream-map.toml](upstream-map.toml), [UPSTREAM.md](UPSTREAM.md), [docs/STARRED_AND_BEYOND_ATLAS.md](docs/STARRED_AND_BEYOND_ATLAS.md) (`223` disjoint slugs), [UPSTREAM_SKILLS_LOCK.json](UPSTREAM_SKILLS_LOCK.json) (`4` on-disk verified skills in `.agents/skills/`), and sealed by [SOTA_CONVERGENCE_MANIFEST.json](SOTA_CONVERGENCE_MANIFEST.json).
- **4-Lane Multi-Model DAG:** Minimal Orca `1.4.280` lifecycle in [orca.yaml](orca.yaml) + full lane/DAG topology in [convergence-lanes.yaml](convergence-lanes.yaml), validated fail-closed via `src/sota_convergence/lanes.py`. Follow `.claude/rules/` and `.claude/commands/` (`converge-topic`, `converge-check`, `converge-host`).
- **Search-SOTA-First:** Always query `codebase-memory` (this repo's workspace project ID) and `xerj` (`--prefix convergence`) before authoring or refactoring; refresh via `make index` after governance/doc changes.
- **One-Command Practice (`Makefile`):**
  - `make up` / `make status` / `make down` / `make index` (`OFFSET=200` default -> `:8210`, `:5250`, `:3200`, `:8280`, `:7775`, `:2918`, shared `xerj :9200`, `MAC_BROKER_PORTS=0`; coexists concurrently with both `tier0-quant` and `make check`)
  - `make topic TOPIC=<slug>` (scaffolds `topics/<slug>/` from `topics/_template/`)
  - `make campaign TOPIC=<slug> CLUSTER=<cluster> ...` (runs Optuna + `pydantic-monty` + `MLflow 3` + `DualMemoryLedger` ratchet)
  - `make check` / `make seal` / `make eval`
- **Hard Boundaries:** Keep `src/sota_convergence/` `<= 1,200` total LOC (`<= 350` per module), `docs/adr/ADR-*.md` bounded at `1..12` MADR 4.0 ADRs, zero custom HTML/JS/CSS dashboards, `MAC_BROKER_PORTS=0` on Mac, and delegate trading execution/pre-wall proof strictly to active public successor `noesis` (archived historical baseline `tier0-quant`, read-only reference).
