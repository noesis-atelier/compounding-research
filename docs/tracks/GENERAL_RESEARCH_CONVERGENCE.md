# Track C: General-Purpose Autonomous Research (`GENERAL_RESEARCH`)

`Track C` provides the universal late-2026 closed-loop recipe for algorithmic optimization, systems synthesis, prompt/skill evolution, and scientific discovery outside financial markets.

## Convergence Loop Stages

1. **Grounded Literature & World Model (`P3`):** Synthesize prior evidence using `PaperQA2` / `OpenScholar` and query `XERJ :9200` ideation & experimentation memory to avoid redundant dead ends and eliminate phantom citations.
2. **Sample-Efficient Search & Reflective Optimization (`P1` + `P2`):**
   - Run `SkyDiscover` (`AdaEvolve` / `EvoX`) or `ShinkaEvolve` over a tightly bounded mutable surface under Karpathy's fixed-budget Git ratchet discipline.
   - Optimize cognitive harnesses, prompts, and skill instructions via `DSPy` + `GEPA` (`Genetic-Pareto` reflection over full failure traces logged to `MLflow 3`).
3. **Zero-Trust Execution & State-Based Grading (`P5`):**
   - Evaluate pure-Python candidate snippets inside `pydantic-monty` (`MontySession.feed_run` with strict memory/time caps and zero host FS/OS access).
   - Run container-level mutations inside `evolution-sandbox` (`network_mode: none`, `read_only: true`, `cap_drop: ALL`) or `microsandbox` (`libkrun`), graded across multiple trials via `Harbor` and `Inspect AI` (`:7575`).
4. **Lineage & Interactive Review (`P6`):** Track every trial in `MLflow 3`, orchestrate reproducible pipelines in `Dagster :3000`, inspect Pareto frontiers in `Optuna :8080`, and review convergence state in `Marimo :2718`.
