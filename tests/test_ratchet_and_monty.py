"""Empirical tests for pydantic-monty isolation, ratchet escalation, and dual memory."""

from __future__ import annotations

from pathlib import Path

import pydantic_monty
import pytest

from sota_convergence.contracts import (
    ConvergenceTrack,
    GateStatus,
    GateVerdict,
    MemoryKind,
    MemoryRecord,
    RatchetAction,
)
from sota_convergence.ratchet import DualMemoryLedger, evaluate_ratchet, run_monty_sandbox


def test_monty_sandbox_executes_pure_math_and_blocks_host_escape() -> None:
    result = run_monty_sandbox(
        "sum(w * x for w, x in zip(weights, scores))",
        inputs={"weights": [0.25, 0.75], "scores": [0.8, 1.2]},
    )
    assert result == pytest.approx(1.1)

    with pytest.raises(pydantic_monty.MontyRuntimeError):
        run_monty_sandbox("import os\nos.listdir('.')")

    with pytest.raises(pydantic_monty.MontyRuntimeError):
        run_monty_sandbox("open('/etc/passwd').read()")


def test_ratchet_keep_escalate_and_edge_guards() -> None:
    passing_verdict = (GateVerdict(gate_id="gate_a", status=GateStatus.PASS, metric_name="m"),)

    kept = evaluate_ratchet(
        candidate_id="cand-keep",
        track_name=ConvergenceTrack.GENERAL_RESEARCH.value,
        trial_number=3,
        baseline_score=0.50,
        candidate_score=0.72,
        verdicts=passing_verdict,
    )
    assert kept.action == RatchetAction.KEEP
    assert kept.failed_gates == ()

    escalated = evaluate_ratchet(
        candidate_id="cand-hitl",
        track_name=ConvergenceTrack.TRADING.value,
        trial_number=16,
        baseline_score=0.60,
        candidate_score=0.96,
        verdicts=passing_verdict,
        escalate_hitl_above=0.95,
    )
    assert escalated.action == RatchetAction.ESCALATE_HITL

    empty_verdicts = evaluate_ratchet(
        candidate_id="cand-empty",
        track_name=ConvergenceTrack.ARCHITECTURE_ADR.value,
        trial_number=1,
        baseline_score=0.1,
        candidate_score=0.9,
        verdicts=(),
    )
    assert empty_verdicts.action == RatchetAction.REVERT
    assert "empty_verdicts" in empty_verdicts.failed_gates


def test_dual_memory_ledger_persistence_and_anti_crowding(tmp_path: Path) -> None:
    ledger = DualMemoryLedger(tmp_path / "memory")
    idea = MemoryRecord(
        record_id="idea-001",
        kind=MemoryKind.IDEATION,
        track=ConvergenceTrack.GENERAL_RESEARCH,
        hypothesis_summary="Replace static tree search with AdaEvolve island scheduling.",
        outcome=RatchetAction.KEEP,
        fingerprint_tags=("adaevolve", "island_bandit"),
        correlation_cluster="search-p1",
    )
    failed_exp = MemoryRecord(
        record_id="exp-001",
        kind=MemoryKind.EXPERIMENTATION,
        track=ConvergenceTrack.TRADING,
        hypothesis_summary="Short-window RSI reversion without 2x NBBO cost guard.",
        outcome=RatchetAction.REVERT,
        fingerprint_tags=("rsi_reversion", "1m_bar", "no_cost_guard"),
        failed_gates=("hftbacktest_1x_2x_cost_parity",),
        correlation_cluster="intraday-mean-reversion",
    )

    ledger.append(idea)
    ledger.append(failed_exp)

    assert len(ledger.load(MemoryKind.IDEATION)) == 1
    assert len(ledger.load(MemoryKind.EXPERIMENTATION)) == 1
    assert len(ledger.load()) == 2
    assert ledger.has_prior_failure_fingerprint(("1m_bar", "RSI_REVERSION", "no_cost_guard"))
    assert not ledger.has_prior_failure_fingerprint(("adaevolve", "island_bandit"))
