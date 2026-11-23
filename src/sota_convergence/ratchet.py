"""Fail-closed Git ratchet decision logic, dual persistent memory ledger, and Monty sandbox."""

from __future__ import annotations

import json
import math
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pydantic_monty

from sota_convergence.contracts import (
    GateStatus,
    GateVerdict,
    MemoryKind,
    MemoryRecord,
    RatchetAction,
    RatchetOutcome,
)
from sota_convergence.tracks import TRACK_REGISTRY

DEFAULT_MONTY_LIMITS: pydantic_monty.ResourceLimits = {
    "max_feed_duration_secs": 2.0,
    "max_turn_duration_secs": 2.0,
    "max_memory": 64 * 1024 * 1024,
    "max_recursion_depth": 128,
}


def evaluate_ratchet(
    *,
    candidate_id: str,
    track_name: str,
    trial_number: int,
    baseline_score: float,
    candidate_score: float,
    verdicts: Sequence[GateVerdict],
    min_improvement: float = 0.0,
    escalate_hitl_above: float | None = None,
) -> RatchetOutcome:
    """Apply fail-closed Karpathy/GEPA ratchet rules against immutable oracle verdicts."""
    from sota_convergence.contracts import ConvergenceTrack

    track = ConvergenceTrack(track_name)
    contract = TRACK_REGISTRY[track]

    if trial_number < 1:
        return RatchetOutcome(
            candidate_id=candidate_id,
            track=track,
            action=RatchetAction.REVERT,
            trial_number=trial_number,
            baseline_score=baseline_score,
            candidate_score=candidate_score,
            failed_gates=("invalid_trial_number",),
            reason="trial_number must be >= 1 for MLflow cumulative accounting.",
        )

    if not (math.isfinite(baseline_score) and math.isfinite(candidate_score)):
        return RatchetOutcome(
            candidate_id=candidate_id,
            track=track,
            action=RatchetAction.REVERT,
            trial_number=trial_number,
            baseline_score=baseline_score,
            candidate_score=candidate_score,
            failed_gates=("non_finite_score",),
            reason="Scores must be finite real numbers.",
        )

    if not verdicts:
        return RatchetOutcome(
            candidate_id=candidate_id,
            track=track,
            action=RatchetAction.REVERT,
            trial_number=trial_number,
            baseline_score=baseline_score,
            candidate_score=candidate_score,
            failed_gates=("empty_verdicts",),
            reason=f"Track {contract.track.value} requires at least one immutable oracle verdict.",
        )

    failed_gates: list[str] = []
    for verdict in verdicts:
        if not verdict.immutable_oracle:
            failed_gates.append(f"{verdict.gate_id}:mutable_oracle")
        elif verdict.status != GateStatus.PASS:
            failed_gates.append(f"{verdict.gate_id}:{verdict.status.value}")

    if failed_gates:
        return RatchetOutcome(
            candidate_id=candidate_id,
            track=track,
            action=RatchetAction.REVERT,
            trial_number=trial_number,
            baseline_score=baseline_score,
            candidate_score=candidate_score,
            failed_gates=tuple(failed_gates),
            reason="One or more immutable oracle gates failed or lacked evidence.",
        )

    if candidate_score <= baseline_score + min_improvement:
        return RatchetOutcome(
            candidate_id=candidate_id,
            track=track,
            action=RatchetAction.REVERT,
            trial_number=trial_number,
            baseline_score=baseline_score,
            candidate_score=candidate_score,
            failed_gates=("no_strict_improvement",),
            reason=(
                f"Candidate score {candidate_score:.6g} did not exceed baseline "
                f"{baseline_score:.6g} + {min_improvement:.6g}."
            ),
        )

    if escalate_hitl_above is not None and candidate_score >= escalate_hitl_above:
        return RatchetOutcome(
            candidate_id=candidate_id,
            track=track,
            action=RatchetAction.ESCALATE_HITL,
            trial_number=trial_number,
            baseline_score=baseline_score,
            candidate_score=candidate_score,
            failed_gates=(),
            reason=(
                f"Passed all {len(verdicts)} oracle gates and crossed HITL promotion "
                f"threshold {escalate_hitl_above:.6g}."
            ),
        )

    return RatchetOutcome(
        candidate_id=candidate_id,
        track=track,
        action=RatchetAction.KEEP,
        trial_number=trial_number,
        baseline_score=baseline_score,
        candidate_score=candidate_score,
        failed_gates=(),
        reason=f"Passed all {len(verdicts)} immutable oracle gates with strict improvement.",
    )


class DualMemoryLedger:
    """Append-only JSONL persistence for ideation and experimentation memory (XERJ-ready)."""

    def __init__(self, memory_dir: Path) -> None:
        self.memory_dir = memory_dir
        self.memory_dir.mkdir(parents=True, exist_ok=True)

    def path_for(self, kind: MemoryKind) -> Path:
        filename = "ideation.jsonl" if kind == MemoryKind.IDEATION else "experimentation.jsonl"
        return self.memory_dir / filename

    def append(self, record: MemoryRecord) -> Path:
        target = self.path_for(record.kind)
        with target.open("a", encoding="utf-8") as handle:
            handle.write(record.model_dump_json() + "\n")
        return target

    def load(self, kind: MemoryKind | None = None) -> list[MemoryRecord]:
        kinds = (kind,) if kind is not None else (MemoryKind.IDEATION, MemoryKind.EXPERIMENTATION)
        records: list[MemoryRecord] = []
        for item_kind in kinds:
            target = self.path_for(item_kind)
            if not target.exists():
                continue
            for raw_line in target.read_text(encoding="utf-8").splitlines():
                line = raw_line.strip()
                if line:
                    records.append(MemoryRecord.model_validate(json.loads(line)))
        return records

    def has_prior_failure_fingerprint(self, tags: Sequence[str]) -> bool:
        """Detect exact tag-set overlap with prior reverted experiments (anti-crowding)."""
        query_tags = frozenset(t.strip().lower() for t in tags if t.strip())
        if not query_tags:
            return False
        for record in self.load(MemoryKind.EXPERIMENTATION):
            if record.outcome == RatchetAction.REVERT:
                existing = frozenset(
                    t.strip().lower() for t in record.fingerprint_tags if t.strip()
                )
                if query_tags == existing:
                    return True
        return False


def run_monty_sandbox(
    code: str,
    inputs: dict[str, Any] | None = None,
    *,
    limits: pydantic_monty.ResourceLimits | None = None,
) -> Any:
    """Execute untrusted Python expressions inside pydantic-monty's isolated Rust sandbox."""
    effective_limits: pydantic_monty.ResourceLimits = (
        DEFAULT_MONTY_LIMITS if limits is None else {**DEFAULT_MONTY_LIMITS, **limits}
    )
    with pydantic_monty.Monty() as monty, monty.checkout(limits=effective_limits) as session:
        return session.feed_run(code, inputs=inputs)
