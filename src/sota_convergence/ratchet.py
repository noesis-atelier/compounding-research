"""Fail-closed Git ratchet decision logic, dual persistent memory ledger, and Monty sandbox."""

from __future__ import annotations

import json
import math
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pydantic_monty

import sota_convergence.contracts as sc
from sota_convergence.tracks import TRACK_REGISTRY

DEFAULT_MONTY_LIMITS: pydantic_monty.ResourceLimits = {
    "max_feed_duration_secs": 2.0,
    "max_turn_duration_secs": 2.0,
    "max_memory": 64 * 1024 * 1024,
    "max_recursion_depth": 128,
}
_TRADING = sc.ConvergenceTrack.TRADING
_TRADING_VERIFIER_MSG = "TRADING promotion requires ADR-0011 manifest verifier."


def evaluate_ratchet(
    *,
    candidate_id: str,
    track_name: str,
    trial_number: int,
    baseline_score: float,
    candidate_score: float,
    verdicts: Sequence[sc.GateVerdict],
    min_improvement: float = 0.0,
    escalate_hitl_above: float | None = None,
) -> sc.RatchetOutcome:
    """Apply fail-closed Karpathy/GEPA ratchet rules against immutable oracle verdicts."""
    track = sc.ConvergenceTrack(track_name)
    contract = TRACK_REGISTRY[track]

    def _out(act: sc.RatchetAction, gates: tuple[str, ...], reason: str) -> sc.RatchetOutcome:
        return sc.RatchetOutcome(
            candidate_id=candidate_id,
            track=track,
            action=act,
            trial_number=trial_number,
            baseline_score=baseline_score,
            candidate_score=candidate_score,
            failed_gates=gates,
            reason=reason,
        )

    rev = sc.RatchetAction.REVERT
    if trial_number < 1:
        return _out(rev, ("invalid_trial_number",), "trial_number must be >= 1.")
    vals = (baseline_score, candidate_score, min_improvement, escalate_hitl_above)
    if not all(math.isfinite(v) for v in vals if v is not None):
        return _out(rev, ("non_finite_score",), "Scores must be finite reals.")
    if min_improvement < 0:
        return _out(rev, ("invalid_min_improvement",), "min_improvement >= 0.")
    if not verdicts:
        return _out(rev, ("empty_verdicts",), f"{contract.track.value} requires oracle verdicts.")

    missing = sorted(set(contract.mandatory_gates) - {v.gate_id for v in verdicts})
    failed = [f"missing_mandatory_gates:{g}" for g in missing]
    for v in verdicts:
        if not v.immutable_oracle:
            failed.append(f"{v.gate_id}:mutable_oracle")
        elif v.status != sc.GateStatus.PASS:
            failed.append(f"{v.gate_id}:{v.status.value}")
    if failed:
        msg = (
            f"missing_mandatory_gates: {', '.join(missing)}"
            if missing
            else "One or more immutable oracle gates failed or lacked evidence."
        )
        return _out(rev, tuple(failed), msg)

    if candidate_score <= baseline_score + min_improvement:
        msg = (
            f"Candidate {candidate_score:.6g} <= baseline {baseline_score:.6g}"
            f" + {min_improvement:.6g}."
        )
        return _out(rev, ("no_strict_improvement",), msg)
    if track == _TRADING:
        return _out(rev, ("adr0011_manifest_verifier_required",), _TRADING_VERIFIER_MSG)
    if escalate_hitl_above is not None and candidate_score >= escalate_hitl_above:
        msg = f"Passed all {len(verdicts)} oracle gates and crossed HITL {escalate_hitl_above:.6g}."
        return _out(sc.RatchetAction.ESCALATE_HITL, (), msg)
    return _out(sc.RatchetAction.KEEP, (), f"Passed all {len(verdicts)} immutable oracle gates.")


class DualMemoryLedger:
    """Append-only JSONL persistence for ideation and experimentation memory (XERJ-ready)."""

    def __init__(self, memory_dir: Path) -> None:
        self.memory_dir = memory_dir

    def path_for(self, kind: sc.MemoryKind) -> Path:
        name = "ideation.jsonl" if kind == sc.MemoryKind.IDEATION else "experimentation.jsonl"
        return self.memory_dir / name

    def append(self, record: sc.MemoryRecord) -> Path:
        if record.track == _TRADING and record.outcome != sc.RatchetAction.REVERT:
            raise ValueError(_TRADING_VERIFIER_MSG)
        self.memory_dir.mkdir(parents=True, exist_ok=True)
        target = self.path_for(record.kind)
        with target.open("a", encoding="utf-8") as handle:
            handle.write(record.model_dump_json() + "\n")
        return target

    def load(self, kind: sc.MemoryKind | None = None) -> list[sc.MemoryRecord]:
        kinds = (kind,) if kind is not None else tuple(sc.MemoryKind)
        records: list[sc.MemoryRecord] = []
        for item_kind in kinds:
            if not (target := self.path_for(item_kind)).exists():
                continue
            for raw_line in target.read_text(encoding="utf-8").splitlines():
                if line := raw_line.strip():
                    records.append(sc.MemoryRecord.model_validate(json.loads(line)))
        return records

    def has_prior_failure_fingerprint(self, tags: Sequence[str]) -> bool:
        """Detect exact tag-set overlap with prior reverted experiments (anti-crowding)."""
        q = frozenset(t.strip().lower() for t in tags if t.strip())
        if not q:
            return False
        return any(
            rec.outcome == sc.RatchetAction.REVERT
            and q == frozenset(t.strip().lower() for t in rec.fingerprint_tags if t.strip())
            for rec in self.load(sc.MemoryKind.EXPERIMENTATION)
        )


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
