"""Empirical tests for pydantic-monty isolation, ratchet escalation, and dual memory."""

from __future__ import annotations

import json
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
from sota_convergence.tracks import TRACK_REGISTRY


def _passing_verdicts(track: ConvergenceTrack) -> tuple[GateVerdict, ...]:
    return tuple(
        GateVerdict(gate_id=gate_id, status=GateStatus.PASS, metric_name=gate_id)
        for gate_id in TRACK_REGISTRY[track].mandatory_gates
    )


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
    kept = evaluate_ratchet(
        candidate_id="cand-keep",
        track_name=ConvergenceTrack.GENERAL_RESEARCH.value,
        trial_number=3,
        baseline_score=0.50,
        candidate_score=0.72,
        verdicts=_passing_verdicts(ConvergenceTrack.GENERAL_RESEARCH),
    )
    assert kept.action == RatchetAction.KEEP
    assert kept.failed_gates == ()

    arch_kept = evaluate_ratchet(
        candidate_id="cand-arch-keep",
        track_name=ConvergenceTrack.ARCHITECTURE_ADR.value,
        trial_number=2,
        baseline_score=0.50,
        candidate_score=0.72,
        verdicts=_passing_verdicts(ConvergenceTrack.ARCHITECTURE_ADR),
    )
    assert arch_kept.action == RatchetAction.KEEP
    assert arch_kept.failed_gates == ()

    escalated = evaluate_ratchet(
        candidate_id="cand-hitl",
        track_name=ConvergenceTrack.GENERAL_RESEARCH.value,
        trial_number=16,
        baseline_score=0.60,
        candidate_score=0.96,
        verdicts=_passing_verdicts(ConvergenceTrack.GENERAL_RESEARCH),
        escalate_hitl_above=0.95,
    )
    assert escalated.action == RatchetAction.ESCALATE_HITL

    # ADR-0011 S1: TRADING refuses caller-supplied PASS promotion (neither KEEP nor ESCALATE_HITL).
    for cid, score, hitl in (
        ("cand-trading-keep", 0.90, None),
        ("cand-trading-hitl", 0.96, 0.95),
    ):
        trading_out = evaluate_ratchet(
            candidate_id=cid,
            track_name=ConvergenceTrack.TRADING.value,
            trial_number=16,
            baseline_score=0.60,
            candidate_score=score,
            verdicts=_passing_verdicts(ConvergenceTrack.TRADING),
            escalate_hitl_above=hitl,
        )
        assert trading_out.action == RatchetAction.REVERT
        assert "adr0011_manifest_verifier_required" in trading_out.failed_gates
        assert "ADR-0011" in trading_out.reason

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

    for min_imp, hitl in (
        (float("nan"), None),
        (float("inf"), None),
        (0.0, float("nan")),
    ):
        non_finite = evaluate_ratchet(
            candidate_id="cand-nan",
            track_name=ConvergenceTrack.GENERAL_RESEARCH.value,
            trial_number=1,
            baseline_score=0.5,
            candidate_score=0.9,
            verdicts=_passing_verdicts(ConvergenceTrack.GENERAL_RESEARCH),
            min_improvement=min_imp,
            escalate_hitl_above=hitl,
        )
        assert non_finite.action == RatchetAction.REVERT
        assert "non_finite_score" in non_finite.failed_gates


@pytest.mark.parametrize("track", list(ConvergenceTrack))
def test_ratchet_reverts_when_mandatory_gates_missing(track: ConvergenceTrack) -> None:
    first_gate = TRACK_REGISTRY[track].mandatory_gates[0]
    outcome = evaluate_ratchet(
        candidate_id="cand-incomplete",
        track_name=track.value,
        trial_number=1,
        baseline_score=0.50,
        candidate_score=0.90,
        verdicts=(GateVerdict(gate_id=first_gate, status=GateStatus.PASS, metric_name=first_gate),),
    )
    assert outcome.action == RatchetAction.REVERT
    assert "missing_mandatory_gates" in outcome.reason
    assert any(fg.startswith("missing_mandatory_gates:") for fg in outcome.failed_gates)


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


def test_ratchet_rejects_negative_min_improvement_even_with_hitl_threshold() -> None:
    regressed = evaluate_ratchet(
        candidate_id="cand-neg-min",
        track_name=ConvergenceTrack.GENERAL_RESEARCH.value,
        trial_number=2,
        baseline_score=1.0,
        candidate_score=0.6,
        min_improvement=-0.5,
        verdicts=_passing_verdicts(ConvergenceTrack.GENERAL_RESEARCH),
    )
    assert regressed.action == RatchetAction.REVERT
    assert "invalid_min_improvement" in regressed.failed_gates

    hitl_bypass_attempt = evaluate_ratchet(
        candidate_id="cand-neg-hitl",
        track_name=ConvergenceTrack.TRADING.value,
        trial_number=16,
        baseline_score=1.0,
        candidate_score=0.5,
        min_improvement=-1.0,
        escalate_hitl_above=0.4,
        verdicts=_passing_verdicts(ConvergenceTrack.TRADING),
    )
    assert hitl_bypass_attempt.action == RatchetAction.REVERT
    assert "invalid_min_improvement" in hitl_bypass_attempt.failed_gates


def test_ratchet_exact_tie_default_min_improvement_and_duplicate_gate_fail() -> None:
    tie = evaluate_ratchet(
        candidate_id="cand-tie",
        track_name=ConvergenceTrack.GENERAL_RESEARCH.value,
        trial_number=2,
        baseline_score=0.8,
        candidate_score=0.8,
        verdicts=_passing_verdicts(ConvergenceTrack.GENERAL_RESEARCH),
    )
    assert tie.action == RatchetAction.REVERT
    assert "no_strict_improvement" in tie.failed_gates

    gates = TRACK_REGISTRY[ConvergenceTrack.GENERAL_RESEARCH].mandatory_gates
    dup_verdicts = (
        *_passing_verdicts(ConvergenceTrack.GENERAL_RESEARCH),
        GateVerdict(gate_id=gates[0], status=GateStatus.FAIL, metric_name=gates[0]),
    )
    dup_outcome = evaluate_ratchet(
        candidate_id="cand-dup-fail",
        track_name=ConvergenceTrack.GENERAL_RESEARCH.value,
        trial_number=3,
        baseline_score=0.5,
        candidate_score=0.9,
        verdicts=dup_verdicts,
    )
    assert dup_outcome.action == RatchetAction.REVERT
    assert f"{gates[0]}:{GateStatus.FAIL.value}" in dup_outcome.failed_gates


def test_dual_memory_ledger_empty_blank_lines_and_corrupt_jsonl(tmp_path: Path) -> None:
    ledger = DualMemoryLedger(tmp_path / "memory")
    assert ledger.load() == []
    assert not ledger.has_prior_failure_fingerprint(("any_tag",))
    assert not ledger.has_prior_failure_fingerprint(("", "   "))

    ledger.append(
        MemoryRecord(
            record_id="exp-empty-tags",
            kind=MemoryKind.EXPERIMENTATION,
            track=ConvergenceTrack.GENERAL_RESEARCH,
            hypothesis_summary="Revert with empty tags",
            outcome=RatchetAction.REVERT,
            fingerprint_tags=(),
        )
    )
    assert not ledger.has_prior_failure_fingerprint(("any_tag",))

    idea_path = ledger.path_for(MemoryKind.IDEATION)
    idea_rec = MemoryRecord(
        record_id="idea-blank-test",
        kind=MemoryKind.IDEATION,
        track=ConvergenceTrack.GENERAL_RESEARCH,
        hypothesis_summary="Blank lines around JSONL",
        outcome=RatchetAction.KEEP,
        fingerprint_tags=("blank_ok",),
    )
    idea_path.write_text(f"\n   \n{idea_rec.model_dump_json()}\n\n", encoding="utf-8")
    loaded_ideas = ledger.load(MemoryKind.IDEATION)
    assert len(loaded_ideas) == 1
    assert loaded_ideas[0].record_id == "idea-blank-test"

    exp_path = ledger.path_for(MemoryKind.EXPERIMENTATION)
    with exp_path.open("a", encoding="utf-8") as handle:
        handle.write("{corrupt-json\n")
    with pytest.raises(json.JSONDecodeError):
        ledger.load(MemoryKind.EXPERIMENTATION)


def test_dual_memory_ledger_rejects_trading_promotion_records(tmp_path: Path) -> None:
    ledger = DualMemoryLedger(tmp_path / "memory")
    for kind in (MemoryKind.IDEATION, MemoryKind.EXPERIMENTATION):
        for outcome in (RatchetAction.KEEP, RatchetAction.ESCALATE_HITL):
            rec = MemoryRecord(
                record_id=f"bad-{kind.value.lower()}-{outcome.value.lower()}",
                kind=kind,
                track=ConvergenceTrack.TRADING,
                hypothesis_summary="Unadmitted trading promotion attempt.",
                outcome=outcome,
                fingerprint_tags=("trading", "unadmitted"),
            )
            with pytest.raises(ValueError, match="ADR-0011"):
                ledger.append(rec)
    assert not (tmp_path / "memory").exists()
    assert ledger.load() == []

    # TRADING REVERT and non-trading KEEP/ESCALATE_HITL remain allowed.
    allowed = (
        MemoryRecord(
            record_id="trading-idea-revert",
            kind=MemoryKind.IDEATION,
            track=ConvergenceTrack.TRADING,
            hypothesis_summary="Reverted trading hypothesis.",
            outcome=RatchetAction.REVERT,
            fingerprint_tags=("trading", "revert"),
        ),
        MemoryRecord(
            record_id="trading-exp-revert",
            kind=MemoryKind.EXPERIMENTATION,
            track=ConvergenceTrack.TRADING,
            hypothesis_summary="Reverted trading experiment.",
            outcome=RatchetAction.REVERT,
            fingerprint_tags=("trading", "revert"),
        ),
        MemoryRecord(
            record_id="gen-keep",
            kind=MemoryKind.IDEATION,
            track=ConvergenceTrack.GENERAL_RESEARCH,
            hypothesis_summary="General research KEEP.",
            outcome=RatchetAction.KEEP,
            fingerprint_tags=("general", "keep"),
        ),
        MemoryRecord(
            record_id="arch-keep",
            kind=MemoryKind.EXPERIMENTATION,
            track=ConvergenceTrack.ARCHITECTURE_ADR,
            hypothesis_summary="Architecture ADR KEEP.",
            outcome=RatchetAction.KEEP,
            fingerprint_tags=("arch", "keep"),
        ),
    )
    for rec in allowed:
        ledger.append(rec)
    assert len(ledger.load(MemoryKind.IDEATION)) == 2
    assert len(ledger.load(MemoryKind.EXPERIMENTATION)) == 2
