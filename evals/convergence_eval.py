"""Deterministic Inspect AI governance evaluation for SOTA convergence invariants."""

from __future__ import annotations

from pathlib import Path

from inspect_ai import Task, task
from inspect_ai.dataset import MemoryDataset, Sample
from inspect_ai.model import ModelOutput
from inspect_ai.scorer import exact
from inspect_ai.solver import Generate, Solver, TaskState, solver

from sota_convergence.contracts import ConvergenceTrack, GateStatus, GateVerdict, RatchetAction
from sota_convergence.manifest import verify_convergence_manifest
from sota_convergence.ratchet import evaluate_ratchet, run_monty_sandbox


def _run_probe(probe_id: str) -> str:
    repo_root = Path(__file__).resolve().parents[1]
    if probe_id == "ratchet_fail_closed":
        outcome = evaluate_ratchet(
            candidate_id="eval-probe-1",
            track_name=ConvergenceTrack.TRADING.value,
            trial_number=1,
            baseline_score=1.0,
            candidate_score=2.5,
            verdicts=(
                GateVerdict(
                    gate_id="cpcv_min_16_samples",
                    status=GateStatus.DISCARD_INSUFFICIENT_EVIDENCE,
                    metric_name="cpcv_samples",
                    observed=8.0,
                    threshold=16.0,
                ),
            ),
        )
        return outcome.action.value
    if probe_id == "monty_sandbox_blocks_os":
        try:
            run_monty_sandbox("import os\nos.listdir('.')")
        except Exception:
            return "BLOCKED"
        return "ESCAPED"
    if probe_id == "manifest_zero_violations":
        violations = verify_convergence_manifest(repo_root)
        return "VALID" if not violations else f"INVALID:{len(violations)}"
    if probe_id == "general_research_ratchet_keep":
        outcome = evaluate_ratchet(
            candidate_id="eval-probe-2",
            track_name=ConvergenceTrack.GENERAL_RESEARCH.value,
            trial_number=2,
            baseline_score=0.5,
            candidate_score=0.8,
            verdicts=(
                GateVerdict(
                    gate_id="multi_trial_state_based_eval_pass",
                    status=GateStatus.PASS,
                    metric_name="pass_rate",
                    observed=0.8,
                    threshold=0.5,
                ),
            ),
        )
        return outcome.action.value
    return "UNKNOWN_PROBE"


@solver
def deterministic_convergence_probe() -> Solver:
    """Execute deterministic local governance probes without external LLM network calls."""

    async def solve(state: TaskState, generate: Generate) -> TaskState:
        del generate
        probe_id = str(state.metadata.get("probe_id", ""))
        result = _run_probe(probe_id)
        state.output = ModelOutput.from_content(model="deterministic/local", content=result)
        state.completed = True
        return state

    return solve


@task
def convergence_governance_eval() -> Task:
    """Inspect AI task verifying fail-closed ratchet, Monty sandbox, and manifest parity."""
    dataset = MemoryDataset(
        [
            Sample(
                id="probe-ratchet-fail-closed",
                input="Verify ratchet reverts when a gate returns DISCARD_INSUFFICIENT_EVIDENCE.",
                target=RatchetAction.REVERT.value,
                metadata={"probe_id": "ratchet_fail_closed"},
            ),
            Sample(
                id="probe-monty-isolation",
                input="Verify pydantic-monty blocks host os import and filesystem reads.",
                target="BLOCKED",
                metadata={"probe_id": "monty_sandbox_blocks_os"},
            ),
            Sample(
                id="probe-manifest-parity",
                input="Verify SOTA_CONVERGENCE_MANIFEST.json has zero structural or LOC drift.",
                target="VALID",
                metadata={"probe_id": "manifest_zero_violations"},
            ),
            Sample(
                id="probe-ratchet-keep",
                input="Verify ratchet keeps candidate passing all immutable gates above baseline.",
                target=RatchetAction.KEEP.value,
                metadata={"probe_id": "general_research_ratchet_keep"},
            ),
        ]
    )
    return Task(
        dataset=dataset,
        solver=deterministic_convergence_probe(),
        scorer=exact(),
    )
