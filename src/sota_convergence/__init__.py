"""Public surface for the 7-plane, 3-track SOTA research convergence package."""

from sota_convergence.contracts import (
    ConvergencePlane,
    ConvergenceTrack,
    GateStatus,
    GateVerdict,
    MemoryKind,
    MemoryRecord,
    RatchetAction,
    RatchetDecision,
    RatchetOutcome,
    TrackContract,
    VerifiedPairedReceipt,
)
from sota_convergence.manifest import build_convergence_manifest, verify_convergence_manifest
from sota_convergence.ratchet import DualMemoryLedger, evaluate_ratchet, run_monty_sandbox
from sota_convergence.tracks import TRACK_REGISTRY

__all__ = [
    "ConvergencePlane",
    "ConvergenceTrack",
    "DualMemoryLedger",
    "GateStatus",
    "GateVerdict",
    "MemoryKind",
    "MemoryRecord",
    "RatchetAction",
    "RatchetDecision",
    "RatchetOutcome",
    "TRACK_REGISTRY",
    "TrackContract",
    "VerifiedPairedReceipt",
    "build_convergence_manifest",
    "evaluate_ratchet",
    "run_monty_sandbox",
    "verify_convergence_manifest",
]
