"""Contract and Hypothesis property tests across Trading, Architecture/ADR, and General Research."""

from __future__ import annotations

from hypothesis import given
from hypothesis import strategies as st

from sota_convergence.contracts import (
    ConvergencePlane,
    ConvergenceTrack,
    GateStatus,
    GateVerdict,
    RatchetAction,
)
from sota_convergence.ratchet import evaluate_ratchet
from sota_convergence.tracks import TRACK_REGISTRY


def test_all_three_tracks_registered_with_required_invariants() -> None:
    assert set(TRACK_REGISTRY) == set(ConvergenceTrack)

    trading = TRACK_REGISTRY[ConvergenceTrack.TRADING]
    assert trading.reference_repo == "tier0-quant"
    assert "pit_causal_wall_2026_10_15" in trading.mandatory_gates
    assert any("2026-10-15" in item for item in trading.immutable_oracle)
    assert any("MIN_CPCV_SAMPLES = 16" in item for item in trading.immutable_oracle)
    assert any("MAC_BROKER_PORTS=0" in inv for inv in trading.fail_closed_invariants)

    arch = TRACK_REGISTRY[ConvergenceTrack.ARCHITECTURE_ADR]
    assert "bounded_1_to_12_madr4_adrs" in arch.mandatory_gates
    assert "zero_overlap_plane_bijection" in arch.mandatory_gates
    assert any("1 <= ADR count <= 12" in inv for inv in arch.fail_closed_invariants)

    general = TRACK_REGISTRY[ConvergenceTrack.GENERAL_RESEARCH]
    assert set(general.hosted_planes) == set(ConvergencePlane)
    assert "zero_trust_sandbox_isolation" in general.mandatory_gates
    assert "multi_trial_state_based_eval_pass" in general.mandatory_gates


def _track_verdicts(
    track: ConvergenceTrack,
    *,
    first_status: GateStatus = GateStatus.PASS,
    first_immutable: bool = True,
) -> tuple[GateVerdict, ...]:
    gates = TRACK_REGISTRY[track].mandatory_gates
    return tuple(
        GateVerdict(
            gate_id=gate_id,
            status=first_status if idx == 0 else GateStatus.PASS,
            metric_name=gate_id,
            immutable_oracle=first_immutable if idx == 0 else True,
        )
        for idx, gate_id in enumerate(gates)
    )


@given(
    track=st.sampled_from(list(ConvergenceTrack)),
    trial_number=st.integers(min_value=1, max_value=10_000),
    baseline=st.floats(min_value=-100.0, max_value=100.0, allow_nan=False, allow_infinity=False),
    delta=st.floats(min_value=0.01, max_value=50.0, allow_nan=False, allow_infinity=False),
    bad_status=st.sampled_from([GateStatus.FAIL, GateStatus.DISCARD_INSUFFICIENT_EVIDENCE]),
)
def test_ratchet_never_keeps_when_any_gate_fails(
    track: ConvergenceTrack,
    trial_number: int,
    baseline: float,
    delta: float,
    bad_status: GateStatus,
) -> None:
    first_gate = TRACK_REGISTRY[track].mandatory_gates[0]
    verdicts = _track_verdicts(track, first_status=bad_status)
    outcome = evaluate_ratchet(
        candidate_id="prop-cand",
        track_name=track.value,
        trial_number=trial_number,
        baseline_score=baseline,
        candidate_score=baseline + delta,
        verdicts=verdicts,
    )
    assert outcome.action == RatchetAction.REVERT
    assert any(item.startswith(f"{first_gate}:") for item in outcome.failed_gates)


@given(
    track=st.sampled_from(list(ConvergenceTrack)),
    baseline=st.floats(min_value=-100.0, max_value=100.0, allow_nan=False, allow_infinity=False),
    delta=st.floats(min_value=0.01, max_value=50.0, allow_nan=False, allow_infinity=False),
)
def test_ratchet_never_keeps_with_mutable_oracle(
    track: ConvergenceTrack,
    baseline: float,
    delta: float,
) -> None:
    first_gate = TRACK_REGISTRY[track].mandatory_gates[0]
    verdicts = _track_verdicts(track, first_immutable=False)
    outcome = evaluate_ratchet(
        candidate_id="prop-mut",
        track_name=track.value,
        trial_number=1,
        baseline_score=baseline,
        candidate_score=baseline + delta,
        verdicts=verdicts,
    )
    assert outcome.action == RatchetAction.REVERT
    assert f"{first_gate}:mutable_oracle" in outcome.failed_gates


@given(
    track=st.sampled_from(list(ConvergenceTrack)),
    baseline=st.floats(min_value=-100.0, max_value=100.0, allow_nan=False, allow_infinity=False),
    non_gain=st.floats(min_value=-50.0, max_value=0.0, allow_nan=False, allow_infinity=False),
)
def test_ratchet_never_keeps_non_improving_candidate(
    track: ConvergenceTrack,
    baseline: float,
    non_gain: float,
) -> None:
    verdicts = _track_verdicts(track)
    outcome = evaluate_ratchet(
        candidate_id="prop-flat",
        track_name=track.value,
        trial_number=1,
        baseline_score=baseline,
        candidate_score=baseline + non_gain,
        verdicts=verdicts,
    )
    assert outcome.action == RatchetAction.REVERT
    assert "no_strict_improvement" in outcome.failed_gates
