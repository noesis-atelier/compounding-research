# Agent Governance Rules (`compounding-research`)

1. **Upstream-First Autonomy & Zero Overlap:** Resolve routine choices via OSI upstreams (`upstream-map.toml`, `UPSTREAM.md`) and evidence; escalate only irreducible human gates (credentials, billing, destructive restarts, physical consent, owner merge/branch-delete). One tool per job; remove overlap (`wandb`, `backtrader`, `vectorbt`, custom UIs).
2. **Delete-to-Add & Caps:** Prune redundant text on edits; keep `AGENTS.md <= 45` lines, `<= 1,600` chars, `0` HTML comments, `src/sota_convergence/ <= 1,200` LOC (`<= 350`/module), `docs/adr/ADR-*.md` `1..12` MADR 4.0.
3. **Anti-False-Green Gates:** Run `make seal` (on sealed edits) and `bash scripts/check.sh`. Report verbatim output, exit codes, and pass/skip/deselect counts; never infer green from cached logs, skips, missing probes, or unverified handoff prose.
4. **Hygiene & Isolation:** Never read/emit secrets (`.env*`, keys, tokens, `config.json`). Bind portals to `127.0.0.1` (+200 offset, stopped on-demand); enforce `MAC_BROKER_PORTS=0` and `evolution-sandbox` `network_mode: none`.
5. **Research:** Start via `make topic TOPIC=<slug>`; search code graph, XERJ, and trial ledgers first; follow `rules/` and `convergence-lanes.yaml` with independent review.
6. **Single Source:** `CLAUDE.md` imports `@AGENTS.md`; `GEMINI.md` symlinks `AGENTS.md`; zero hooks or secondary rule dirs.
7. **Trading:** Noesis owns simulation/execution; export only SEC-backed `tier0.conviction-universe-rank.v1 <= 2026-10-15` via ADR-0035, zero live/Studio crossover.
