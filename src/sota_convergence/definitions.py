"""Dagster software-defined assets orchestrating the 3 convergence practice tracks."""

from __future__ import annotations

from pathlib import Path

from dagster import Definitions, MaterializeResult, MetadataValue, asset

from sota_convergence.contracts import ConvergenceTrack, GateStatus, GateVerdict, MemoryKind
from sota_convergence.manifest import build_convergence_manifest, verify_convergence_manifest
from sota_convergence.ratchet import DualMemoryLedger, evaluate_ratchet, run_monty_sandbox
from sota_convergence.tracks import TRACK_REGISTRY


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


@asset(group_name="convergence_governance")
def convergence_manifest_asset() -> MaterializeResult:
    """Materialize and verify the sealed 7-plane convergence manifest."""
    root = _repo_root()
    manifest = build_convergence_manifest(root)
    violations = verify_convergence_manifest(root)
    return MaterializeResult(
        metadata={
            "manifest_sha256": MetadataValue.text(str(manifest["manifest_sha256"])),
            "adr_count": MetadataValue.int(int(manifest["adrs"]["count"])),
            "src_loc_total": MetadataValue.int(int(manifest["src_loc"]["total"])),
            "violations_count": MetadataValue.int(len(violations)),
        }
    )


@asset(group_name="convergence_memory", deps=[convergence_manifest_asset])
def dual_memory_snapshot_asset() -> MaterializeResult:
    """Summarize XERJ-ready ideation and experimentation JSONL records."""
    ledger = DualMemoryLedger(_repo_root() / "artifacts" / "memory")
    ideation = ledger.load(MemoryKind.IDEATION)
    experimentation = ledger.load(MemoryKind.EXPERIMENTATION)
    return MaterializeResult(
        metadata={
            "ideation_records": MetadataValue.int(len(ideation)),
            "experimentation_records": MetadataValue.int(len(experimentation)),
        }
    )


@asset(group_name="convergence_tracks", deps=[dual_memory_snapshot_asset])
def trading_track_gate_asset() -> MaterializeResult:
    """Verify Trading track contract references tier0-quant without duplicating execution."""
    contract = TRACK_REGISTRY[ConvergenceTrack.TRADING]
    return MaterializeResult(
        metadata={
            "reference_repo": MetadataValue.text(contract.reference_repo),
            "mandatory_gates": MetadataValue.int(len(contract.mandatory_gates)),
            "pit_wall": MetadataValue.text("<= 2026-10-15"),
        }
    )


@asset(group_name="convergence_tracks", deps=[convergence_manifest_asset])
def architecture_adr_gate_asset() -> MaterializeResult:
    """Materialize bounded MADR 4.0 ADR & zero-overlap plane governance metrics."""
    violations = verify_convergence_manifest(_repo_root())
    return MaterializeResult(
        metadata={
            "passed": MetadataValue.bool(len(violations) == 0),
            "violations": MetadataValue.json(violations),
        }
    )


@asset(group_name="convergence_tracks", deps=[dual_memory_snapshot_asset])
def general_research_ratchet_asset() -> MaterializeResult:
    """Run deterministic pydantic-monty sandbox probe through the fail-closed ratchet."""
    sandbox_score = float(
        run_monty_sandbox("sum(x * x for x in values)", inputs={"values": [1, 2]})
    )
    outcome = evaluate_ratchet(
        candidate_id="dagster-smoke-candidate",
        track_name=ConvergenceTrack.GENERAL_RESEARCH.value,
        trial_number=1,
        baseline_score=4.0,
        candidate_score=sandbox_score,
        verdicts=(
            GateVerdict(
                gate_id="zero_trust_sandbox_isolation",
                status=GateStatus.PASS,
                metric_name="monty_eval",
                observed=sandbox_score,
                threshold=4.0,
            ),
        ),
    )
    return MaterializeResult(
        metadata={
            "ratchet_action": MetadataValue.text(outcome.action.value),
            "candidate_score": MetadataValue.float(outcome.candidate_score),
        }
    )


defs = Definitions(
    assets=[
        convergence_manifest_asset,
        dual_memory_snapshot_asset,
        trading_track_gate_asset,
        architecture_adr_gate_asset,
        general_research_ratchet_asset,
    ]
)
