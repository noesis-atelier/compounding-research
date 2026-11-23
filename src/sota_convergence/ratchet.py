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

    def _revert(gate: str, reason: str) -> RatchetOutcome:
        return RatchetOutcome(
            candidate_id=candidate_id,
            track=track,
            action=RatchetAction.REVERT,
            trial_number=trial_number,
            baseline_score=baseline_score,
            candidate_score=candidate_score,
            failed_gates=(gate,),
            reason=reason,
        )

    if trial_number < 1:
        return _revert(
            "invalid_trial_number", "trial_number must be >= 1 for MLflow cumulative accounting."
        )

    vals = (baseline_score, candidate_score, min_improvement, escalate_hitl_above)
    if not all(math.isfinite(v) for v in vals if v is not None):
        return _revert("non_finite_score", "Scores must be finite real numbers.")

    if min_improvement < 0:
        return _revert(
            "invalid_min_improvement", "min_improvement must be >= 0 for fail-closed ratchet."
        )

    if not verdicts:
        return _revert(
            "empty_verdicts",
            f"Track {contract.track.value} requires at least one immutable oracle verdict.",
        )

    seen_gates = {verdict.gate_id for verdict in verdicts}
    missing_gates = sorted(set(contract.mandatory_gates) - seen_gates)
    failed_gates: list[str] = [f"missing_mandatory_gates:{gate}" for gate in missing_gates]
    for verdict in verdicts:
        if not verdict.immutable_oracle:
            failed_gates.append(f"{verdict.gate_id}:mutable_oracle")
        elif verdict.status != GateStatus.PASS:
            failed_gates.append(f"{verdict.gate_id}:{verdict.status.value}")

    if failed_gates:
        reason = (
            f"missing_mandatory_gates: {', '.join(missing_gates)}"
            if missing_gates
            else "One or more immutable oracle gates failed or lacked evidence."
        )
        return RatchetOutcome(
            candidate_id=candidate_id,
            track=track,
            action=RatchetAction.REVERT,
            trial_number=trial_number,
            baseline_score=baseline_score,
            candidate_score=candidate_score,
            failed_gates=tuple(failed_gates),
            reason=reason,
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
    cfg = DEFAULT_MONTY_LIMITS if limits is None else {**DEFAULT_MONTY_LIMITS, **limits}
    with pydantic_monty.Monty() as monty, monty.checkout(limits=cfg) as session:
        return session.feed_run(code, inputs=inputs)
