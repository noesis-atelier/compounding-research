"""Declarative contracts for Trading, Architecture/ADR, and General Research convergence."""

from __future__ import annotations

from sota_convergence.contracts import ConvergencePlane, ConvergenceTrack, TrackContract

ALL_SEVEN_PLANES: tuple[ConvergencePlane, ...] = tuple(ConvergencePlane)

TRACK_REGISTRY: dict[ConvergenceTrack, TrackContract] = {
    ConvergenceTrack.TRADING: TrackContract(
        track=ConvergenceTrack.TRADING,
        title="Quantitative Trading & Pre-Wall Statistical Falsification",
        mutable_surface=(
            "tier0-quant candidate discovery hypotheses & feature specifications",
            "NautilusTrader v2 declarative strategy parameters (bounded dataclasses.replace)",
        ),
        immutable_oracle=(
            "Polars + DuckDB + Pandera pre-wall PIT lake (cutoff <= 2026-10-15, t_ns + 60s)",
            "NautilusTrader v2 + Rust hftbacktest RiskAdverseQueueModel (1x and 2x costs)",
            "skfolio CombinatorialPurgedCV (MIN_CPCV_SAMPLES = 16)",
            "ml4t-diagnostic DSR / PBO / MinTRL at true cumulative MLflow 3 trial N",
            "arch Hansen SPA + statsmodels Newey-West HAC across long and short legs",
            "Decimal Rule-612 stop quantization (<= 2.00% cap) & -1.50% session drawdown fuse",
        ),
        mandatory_gates=(
            "pit_causal_wall_2026_10_15",
            "hftbacktest_1x_2x_cost_parity",
            "cpcv_min_16_samples",
            "dsr_pbo_mintrl_true_trial_n",
            "hansen_spa_and_newey_west_hac",
            "decimal_rule612_and_drawdown_invariants",
            "mac_broker_ports_zero",
        ),
        hosted_planes=ALL_SEVEN_PLANES,
        memory_policy=(
            "Index every rejected alpha fingerprint and correlation cluster in XERJ "
            "experimentation memory to prevent Correlation Red Sea crowding."
        ),
        fail_closed_invariants=(
            "Zero post-wall reads past 2026-10-15.",
            "paper_live_deployed stays False until all 6 falsification gates pass on both legs.",
            "Portable Mac runs 0 broker ports (MAC_BROKER_PORTS=0); execution in tier0-quant.",
        ),
        reference_repo="tier0-quant",
    ),
    ConvergenceTrack.ARCHITECTURE_ADR: TrackContract(
        track=ConvergenceTrack.ARCHITECTURE_ADR,
        title="Architecture, Repositories & Bounded Evolvable MADR 4.0 ADRs",
        mutable_surface=(
            "upstream-map.toml plane assignments & UPSTREAM.md provenance ledger",
            "docs/adr/ADR-0001..ADR-0012 bounded MADR 4.0 records & CATALOG.md",
            "src/, scripts/, docker/, rules/, evals/ under strict delete-to-add LOC ratchet",
        ),
        immutable_oracle=(
            "ruff (incl. Bandit S) + ty static type checker + shellcheck",
            "ast-grep structural AST rules banning overlapping/unsafe frameworks",
            "seal_manifest.py deterministic SHA-256 verification",
            "convergence_audit.py LOC ratchet & 1..12 sequential ADR count gate",
            "zensical build --clean --strict + gitleaks secret scan + Inspect AI governance eval",
        ),
        mandatory_gates=(
            "zero_overlap_plane_bijection",
            "delete_to_add_loc_ratchet",
            "bounded_1_to_12_madr4_adrs",
            "deterministic_sha256_manifest_parity",
            "ast_grep_ruff_ty_shellcheck_gitleaks",
            "zensical_strict_portal_build",
        ),
        hosted_planes=(
            ConvergencePlane.P2_REFLECTIVE_OPTIMIZATION,
            ConvergencePlane.P3_WORLD_MODEL_MEMORY,
            ConvergencePlane.P5_EVAL_AND_SANDBOX,
            ConvergencePlane.P6_LINEAGE_AND_LEDGER,
            ConvergencePlane.P7_FALSIFICATION_ORACLE,
        ),
        memory_policy=(
            "Consolidate decisions inside 1..12 bounded MADR 4.0 ADRs hosted on Zensical :8010 "
            "and indexed in XERJ :9200; supersede rather than proliferating unbounded ADR sprawl."
        ),
        fail_closed_invariants=(
            "1 <= ADR count <= 12 sequential MADR 4.0 records.",
            "Zero overlap between active winners and rejected_overlaps in upstream-map.toml.",
            "Every hosted portal runs unmodified upstream software with zero hand-written HTML/JS.",
        ),
        reference_repo="sota-research-convergence",
    ),
    ConvergenceTrack.GENERAL_RESEARCH: TrackContract(
        track=ConvergenceTrack.GENERAL_RESEARCH,
        title="General-Purpose Autonomous Scientific & Engineering Convergence",
        mutable_surface=(
            "Bounded target algorithm, prompt/skill artifact, or hypothesis configuration",
            "GEPA textual parameters / SkyDiscover & ShinkaEvolve candidate programs",
        ),
        immutable_oracle=(
            "PaperQA2 / OpenScholar citation-verified literature grounding",
            "pydantic-monty sub-ms Rust sandbox & Docker network_mode=none container isolation",
            "Harbor multi-trial state-based container grading & Inspect AI deterministic evals",
            "MLflow 3 cumulative trial N tracking & Optuna / Dagster lineage verification",
            "Marimo reactive convergence workbench reproducibility checks",
        ),
        mandatory_gates=(
            "grounded_literature_zero_phantom_citations",
            "zero_trust_sandbox_isolation",
            "multi_trial_state_based_eval_pass",
            "novelty_anti_crowding_memory_check",
            "mlflow_cumulative_trial_logged",
        ),
        hosted_planes=ALL_SEVEN_PLANES,
        memory_policy=(
            "Distill every multi-trial trace into XERJ dual ideation and experimentation JSONL "
            "records before launching the next SkyDiscover/ShinkaEvolve or GEPA generation."
        ),
        fail_closed_invariants=(
            "Search agent cannot edit evaluators, test suites, or sandbox policies.",
            "Untrusted evolved Python code executes inside pydantic-monty or network=none.",
            "Improvements revert automatically unless beating baseline under fixed budget.",
        ),
        reference_repo="sota-research-convergence",
    ),
}
