"""Deterministic Inspect AI governance evaluation for SOTA convergence invariants."""

from __future__ import annotations

import tempfile
import tomllib
from pathlib import Path

import duckdb
import polars as pl
import pydantic_monty
from inspect_ai import Task, task
from inspect_ai.dataset import MemoryDataset, Sample
from inspect_ai.model import ModelOutput
from inspect_ai.scorer import exact
from inspect_ai.solver import Generate, Solver, TaskState, solver

from sota_convergence.contracts import (
    ConvergenceTrack,
    GateStatus,
    GateVerdict,
    MemoryKind,
    MemoryRecord,
    RatchetAction,
)
from sota_convergence.lanes import load_and_validate_orca
from sota_convergence.manifest import discover_adrs, verify_convergence_manifest
from sota_convergence.ratchet import DualMemoryLedger, evaluate_ratchet, run_monty_sandbox
from sota_convergence.tracks import TRACK_REGISTRY


def _passing_verdicts(
    track: ConvergenceTrack, overrides: dict[str, GateVerdict] | None = None
) -> tuple[GateVerdict, ...]:
    ov = overrides or {}
    return tuple(
        ov.get(
            g,
            GateVerdict(
                gate_id=g,
                status=GateStatus.PASS,
                metric_name=g,
                observed=1.0,
                threshold=0.5,
            ),
        )
        for g in TRACK_REGISTRY[track].mandatory_gates
    )


def _pit_parquet_probe(bar_date: str) -> str:
    with tempfile.TemporaryDirectory() as tmp_dir:
        pq = Path(tmp_dir) / "pit.parquet"
        pl.DataFrame({"bar_date": ["2026-10-14", bar_date], "close": [100.0, 101.5]}).write_parquet(
            pq
        )
        with duckdb.connect(":memory:") as conn:
            row = conn.execute(
                "SELECT MAX(bar_date) FROM read_parquet(?)", [pq.as_posix()]
            ).fetchone()
        pit_ok = row is not None and str(row[0]) <= "2026-10-15"
    pit_verdict = GateVerdict(
        gate_id="pit_causal_wall_2026_10_15",
        status=GateStatus.PASS if pit_ok else GateStatus.FAIL,
        metric_name="max_bar_date_le_2026_10_15",
        observed=1.0 if pit_ok else 0.0,
        threshold=1.0,
    )
    outcome = evaluate_ratchet(
        candidate_id=f"eval-pit-{bar_date}",
        track_name=ConvergenceTrack.TRADING.value,
        trial_number=2,
        baseline_score=1.0,
        candidate_score=1.8,
        verdicts=_passing_verdicts(
            ConvergenceTrack.TRADING, {"pit_causal_wall_2026_10_15": pit_verdict}
        ),
    )
    if outcome.failed_gates:
        return f"{outcome.action.value}:{outcome.failed_gates[0]}"
    return outcome.action.value


def _run_probe(probe_id: str) -> str:
    repo_root = Path(__file__).resolve().parents[1]
    if probe_id == "trading_cpcv_discard":
        bad = GateVerdict(
            gate_id="cpcv_min_16_samples",
            status=GateStatus.DISCARD_INSUFFICIENT_EVIDENCE,
            metric_name="cpcv_samples",
            observed=8.0,
            threshold=16.0,
        )
        return evaluate_ratchet(
            candidate_id="eval-probe-1",
            track_name=ConvergenceTrack.TRADING.value,
            trial_number=1,
            baseline_score=1.0,
            candidate_score=2.5,
            verdicts=_passing_verdicts(ConvergenceTrack.TRADING, {"cpcv_min_16_samples": bad}),
        ).action.value
    if probe_id == "trading_pit_prewall_revert":
        return _pit_parquet_probe("2026-10-15")
    if probe_id == "trading_pit_postwall_revert":
        return _pit_parquet_probe("2026-10-16")
    if probe_id == "ratchet_missing_mandatory_gates":
        outcome = evaluate_ratchet(
            candidate_id="eval-missing-gates",
            track_name=ConvergenceTrack.TRADING.value,
            trial_number=1,
            baseline_score=0.5,
            candidate_score=1.2,
            verdicts=(
                GateVerdict(
                    gate_id="pit_causal_wall_2026_10_15",
                    status=GateStatus.PASS,
                    metric_name="pit",
                ),
            ),
        )
        has_tag = "missing_mandatory_gates" in outcome.reason and any(
            fg.startswith("missing_mandatory_gates:") for fg in outcome.failed_gates
        )
        return (
            f"{outcome.action.value}:missing_mandatory_gates" if has_tag else outcome.action.value
        )
    if probe_id == "general_research_ratchet_keep":
        return evaluate_ratchet(
            candidate_id="eval-probe-2",
            track_name=ConvergenceTrack.GENERAL_RESEARCH.value,
            trial_number=2,
            baseline_score=0.5,
            candidate_score=0.8,
            verdicts=_passing_verdicts(ConvergenceTrack.GENERAL_RESEARCH),
        ).action.value
    if probe_id == "dual_memory_fingerprint_block":
        with tempfile.TemporaryDirectory() as tmp_dir:
            ledger = DualMemoryLedger(Path(tmp_dir))
            ledger.append(
                MemoryRecord(
                    record_id="probe-mem-1",
                    kind=MemoryKind.EXPERIMENTATION,
                    track=ConvergenceTrack.GENERAL_RESEARCH,
                    hypothesis_summary="Overfit momentum experiment",
                    outcome=RatchetAction.REVERT,
                    fingerprint_tags=("Momentum", "Overfit"),
                )
            )
            blocked = ledger.has_prior_failure_fingerprint(("overfit", "momentum"))
            partial = ledger.has_prior_failure_fingerprint(("momentum",))
        return "BLOCKED" if blocked and not partial else "ALLOWED"
    if probe_id == "monty_sandbox_isolation":
        try:
            run_monty_sandbox("import os\nos.listdir('.')")
        except pydantic_monty.MontyRuntimeError:
            val = run_monty_sandbox("sum(x * x for x in xs)", inputs={"xs": [2, 3]})
            return "BLOCKED" if val == 13 else "WRONG_EVAL"
        return "ESCAPED"
    if probe_id == "architecture_adr_manifest":
        violations = verify_convergence_manifest(repo_root)
        adrs = discover_adrs(repo_root / "docs" / "adr")
        return "VALID" if not violations and 1 <= len(adrs) <= 12 else f"INVALID:{len(violations)}"
    if probe_id == "orca_dag_lanes":
        summary, violations = load_and_validate_orca(repo_root)
        ok = (
            not violations
            and len(summary["topological_order"]) == 4
            and len(summary["stage_order"]) == 4
        )
        return "VALID" if ok else f"INVALID:{len(violations)}"
    if probe_id == "zero_overlap_bijection":
        cfg = tomllib.loads((repo_root / "upstream-map.toml").read_text(encoding="utf-8"))
        winners: set[str] = set()
        rejected: set[str] = set()
        for entry in cfg.get("planes", {}).values():
            w = set(entry.get("winners", []))
            if winners & w:
                return "OVERLAP"
            winners |= w
            rejected |= set(entry.get("rejected_overlaps", []))
        return "DISJOINT" if winners.isdisjoint(rejected) else "OVERLAP"
    if probe_id == "trading_topics_and_adrs":
        slugs = (
            "trading-research-incentives",
            "options-volatility-design",
            "trading-technical-microstructure",
            "trading-market-incentives",
            "trading-non-market-catalysts",
        )
        adrs = {p.name for p in discover_adrs(repo_root / "docs" / "adr")}
        req = ("ADR-0006", "ADR-0007", "ADR-0008", "ADR-0009", "ADR-0010", "ADR-0011")
        adrs_ok = len(adrs) == 11 and all(any(f.startswith(n) for f in adrs) for n in req)
        topics_ok = True
        for slug in slugs:
            cfg = tomllib.loads((repo_root / "topics" / slug / "topic.toml").read_text("utf-8"))
            gov = cfg.get("governance", {})
            topics_ok &= (
                (repo_root / "topics" / slug / "README.md").is_file()
                and cfg.get("track") == "TRADING"
                and gov.get("pit_cutoff") == "2026-10-15"
                and gov.get("mac_broker_ports") == 0
            )
        return "VALID" if adrs_ok and topics_ok else "INVALID"
    return "UNKNOWN_PROBE"


@solver
def deterministic_convergence_probe() -> Solver:
    """Execute deterministic local governance probes without external LLM network calls."""

    async def solve(state: TaskState, generate: Generate) -> TaskState:
        del generate
        result = _run_probe(str(state.metadata.get("probe_id", "")))
        state.output = ModelOutput.from_content(model="deterministic/local", content=result)
        state.completed = True
        return state

    return solve


@task
def convergence_governance_eval() -> Task:
    """Inspect AI task verifying all 3 tracks, PIT wall, dual memory, Monty, and Orca DAG."""
    samples = [
        Sample(
            id="probe-trading-cpcv-discard",
            input="Verify trading reverts when cpcv_min_16_samples returns DISCARD.",
            target=RatchetAction.REVERT.value,
            metadata={"probe_id": "trading_cpcv_discard", "track": "trading"},
        ),
        Sample(
            id="probe-trading-pit-prewall-revert",
            input="Verify trading PIT <= 2026-10-15 still reverts without ADR-0011 verifier.",
            target=f"{RatchetAction.REVERT.value}:adr0011_manifest_verifier_required",
            metadata={"probe_id": "trading_pit_prewall_revert", "track": "trading"},
        ),
        Sample(
            id="probe-trading-pit-postwall-revert",
            input="Verify trading PIT > 2026-10-15 fails DuckDB/Polars and reverts.",
            target=f"{RatchetAction.REVERT.value}:pit_causal_wall_2026_10_15:FAIL",
            metadata={"probe_id": "trading_pit_postwall_revert", "track": "trading"},
        ),
        Sample(
            id="probe-ratchet-missing-mandatory-gates",
            input="Verify ratchet reverts with missing_mandatory_gates when omitted.",
            target=f"{RatchetAction.REVERT.value}:missing_mandatory_gates",
            metadata={"probe_id": "ratchet_missing_mandatory_gates"},
        ),
        Sample(
            id="probe-general-research-ratchet-keep",
            input="Verify general_research ratchet keeps candidate passing all 5 mandatory gates.",
            target=RatchetAction.KEEP.value,
            metadata={"probe_id": "general_research_ratchet_keep", "track": "general_research"},
        ),
        Sample(
            id="probe-dual-memory-fingerprint-block",
            input="Verify DualMemoryLedger detects exact prior REVERT failure fingerprint tags.",
            target="BLOCKED",
            metadata={
                "probe_id": "dual_memory_fingerprint_block",
                "component": "dual_memory_ledger",
            },
        ),
        Sample(
            id="probe-monty-sandbox-isolation",
            input="Verify pydantic-monty blocks os import and evaluates bounded pure expressions.",
            target="BLOCKED",
            metadata={"probe_id": "monty_sandbox_isolation", "component": "pydantic_monty"},
        ),
        Sample(
            id="probe-architecture-adr-and-manifest-parity",
            input="Verify architecture_adr manifest parity and 1..12 bounded MADR 4.0 ADR count.",
            target="VALID",
            metadata={"probe_id": "architecture_adr_manifest", "track": "architecture_adr"},
        ),
        Sample(
            id="probe-orca-dag-and-lanes-validation",
            input="Verify orca.yaml lane DAG and stage order resolve with 0 violations.",
            target="VALID",
            metadata={"probe_id": "orca_dag_lanes", "component": "orca_dag"},
        ),
        Sample(
            id="probe-architecture-zero-overlap-bijection",
            input="Verify P1-P7 winners in upstream-map.toml stay disjoint from rejected.",
            target="DISJOINT",
            metadata={"probe_id": "zero_overlap_bijection", "track": "architecture_adr"},
        ),
        Sample(
            id="probe-trading-topics-and-wave3-adrs",
            input="Verify ADR-0006..0011 and declarative TRADING pre-wall topics.",
            target="VALID",
            metadata={"probe_id": "trading_topics_and_adrs", "track": "trading"},
        ),
    ]
    return Task(
        dataset=MemoryDataset(samples),
        solver=deterministic_convergence_probe(),
        scorer=exact(),
    )
